"""共享 WAL 主备接管演练（FastAPI）。

协议要点：
  * 只有携带"当前有效任期"的主机可以追加日志；
  * 备库按自己看到的任期申请接管：任期已变 -> 409 冲突；
    任期匹配 -> 产生新任期，返回新任期与重放截止位置（含已落盘未回执的记录）；
  * 停在落盘前的旧写不阻塞接管，放行后必须拒绝追加；
  * 备库可按截止位置读回旧日志，新任期可继续写；
  * 后续追加不能改变任何一次交接记录里的截止位置；
  * 重启后仍能查询最近一次交接位置，并按当前任期继续写。
"""

from __future__ import annotations

import os
from typing import Any, Optional

from fastapi import FastAPI, Header, HTTPException, Query
from pydantic import BaseModel, Field

from .faults import STAGES, FaultGate
from .storage import Handoff, WalStore

DATA_DIR = os.environ.get("WAL_DATA_DIR", "/data")

app = FastAPI(
    title="Shared-WAL failover drill",
    version="1.0.0",
    description="共享预写日志 + 任期租约的本地主备接管演练",
)

store = WalStore(DATA_DIR)
faults = FaultGate()


# ----------------------------------------------------------------- schemas
class AppendRequest(BaseModel):
    term: int = Field(..., ge=0, description="主机自己持有的任期")
    payload: dict[str, Any] = Field(default_factory=dict, description="日志业务内容")


class TakeoverRequest(BaseModel):
    term: int = Field(..., ge=0, description="备库看到（缓存）的任期")
    candidate: Optional[str] = Field(default=None, description="接管方标识，仅记录用")


class FaultArmBody(BaseModel):
    stage: str


class FaultReleaseBody(BaseModel):
    stage: str


# ------------------------------------------------------------- 工具函数
def _conflict(
    detail: str,
    *,
    supplied_term: int,
    durable_lsn: Optional[int] = None,
    entry: Optional[dict] = None,
) -> HTTPException:
    body: dict[str, Any] = {
        "error": "term_conflict",
        "detail": detail,
        "supplied_term": supplied_term,
        "current_term": store.current_term,
    }
    if durable_lsn is not None:
        body["durable_lsn"] = durable_lsn
    if entry is not None:
        body["entry"] = entry
    return HTTPException(status_code=409, detail=body)


def _handoff_dict(h: Handoff) -> dict[str, Any]:
    return {
        "term": h.term,
        "from_term": h.from_term,
        "cutoff_lsn": h.cutoff_lsn,
        "reason": h.reason,
    }


# ----------------------------------------------------------------- 路由
@app.get("/health")
def health() -> dict[str, Any]:
    return {"status": "ok", **store.snapshot()}


@app.get("/state")
def get_state() -> dict[str, Any]:
    snap = store.snapshot()
    snap["handoffs"] = [_handoff_dict(h) for h in store.handoffs]
    return snap


@app.post("/log", status_code=201)
async def append_log(
    req: AppendRequest,
    x_fault_pause: Optional[str] = Header(default=None, alias="X-Fault-Pause"),
    x_fault_id: Optional[str] = Header(default=None, alias="X-Fault-Id"),
) -> dict[str, Any]:
    """追加一条日志。仅当前任期持有者可用；可在两个阶段注入暂停。"""
    if x_fault_pause is not None and x_fault_pause not in STAGES + ("none", ""):
        raise HTTPException(
            status_code=400,
            detail=f"X-Fault-Pause 必须是 {STAGES} 之一",
        )

    # 入口任期校验：旧任期主机的新写直接拒绝
    if req.term != store.current_term:
        raise _conflict(
            "拒绝追加：持有的任期已失效",
            supplied_term=req.term,
            durable_lsn=store.durable_index,
        )

    paused_req = None
    if x_fault_pause in STAGES:
        try:
            paused_req = faults.register_request(x_fault_pause, x_fault_id)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    try:
        # 阶段一：落盘前暂停（记录此时只存在于请求内存里）
        if x_fault_pause == "pre_fsync":
            await faults.wait_request(paused_req)  # type: ignore[union-attr]
        await faults.maybe_wait_gate("pre_fsync")

        # 放行后复核任期：停在落盘前的旧写不能落盘
        if req.term != store.current_term:
            raise _conflict(
                "接管已发生：落盘前挂起的旧写被拒绝，未写入 WAL",
                supplied_term=req.term,
                durable_lsn=store.durable_index,
            )

        # 临界区只覆盖"分配下标 + 帧写入 + fsync"，挂起都在锁外，接管不会被拖住
        with store.lock:
            # 双检：拿锁瞬间可能正好有接管完成
            if req.term != store.current_term:
                raise _conflict(
                    "接管已发生：旧写在落盘临界区前被拒绝",
                    supplied_term=req.term,
                    durable_lsn=store.durable_index,
                )
            entry = store.append_frame(term=req.term, payload=req.payload)

        # 阶段二：回执前暂停（记录已经 durable，必须计入接管截止位置）
        if x_fault_pause == "pre_ack":
            await faults.wait_request(paused_req)  # type: ignore[union-attr]
        await faults.maybe_wait_gate("pre_ack")

        entry_dict = {
            "index": entry.index,
            "lsn": entry.lsn,
            "term": entry.term,
            "payload": entry.payload,
        }

        # 回执前再复核：数据已落盘并保留，但调用方拿不到成功回执
        if req.term != store.current_term:
            raise _conflict(
                "记录已落盘但回执前发生接管：数据保留并已计入 durable LSN，"
                "调用方应按新任期去重/读回确认",
                supplied_term=req.term,
                durable_lsn=store.durable_index,
                entry=entry_dict,
            )

        return {
            "status": "acked",
            "entry": entry_dict,
            "current_term": store.current_term,
            "durable_lsn": store.durable_index,
        }
    finally:
        if paused_req is not None:
            faults.remove_request(paused_req.req_id)


@app.post("/takeover")
def takeover(req: TakeoverRequest) -> dict[str, Any]:
    """备库申请接管。任期匹配才成功，返回新任期与重放截止位置。"""
    latest = store.latest_handoff()
    current = store.current_term

    if req.term != current:
        raise HTTPException(
            status_code=409,
            detail={
                "error": "term_conflict",
                "detail": "接管冲突：备库看到的任期已过期，集群已产生更新任期",
                "supplied_term": req.term,
                "current_term": current,
                "durable_lsn": store.durable_index,
                "latest_handoff": _handoff_dict(latest) if latest else None,
            },
        )

    # 截止位置 = 当前全部 durable 记录；挂在回执前的记录早已 fsync，天然包含在内；
    # 挂在落盘前的记录从未进入 WAL，无需也无法等待 —— 接管不被旧写拖住。
    handoff = store.bump_term_and_record_handoff(from_term=req.term)
    return {
        "status": "leader_transferred",
        "new_term": handoff.term,
        "from_term": handoff.from_term,
        "cutoff_lsn": handoff.cutoff_lsn,
        "replay": [
            {"index": e.index, "lsn": e.lsn, "term": e.term, "payload": e.payload}
            for e in store.read_entries(1, handoff.cutoff_lsn)
        ],
        "candidate": req.candidate,
    }


@app.get("/handoff/latest")
def latest_handoff() -> dict[str, Any]:
    """重启后仍可查询最近一次交接位置。"""
    h = store.latest_handoff()
    if h is None:
        return {
            "status": "no_handoff",
            "latest_handoff": None,
            "current_term": store.current_term,
        }
    return {"status": "ok", "latest_handoff": _handoff_dict(h)}


@app.get("/handoffs")
def list_handoffs() -> dict[str, Any]:
    return {"handoffs": [_handoff_dict(h) for h in store.handoffs]}


@app.get("/log")
def read_log(
    from_lsn: int = Query(default=1, ge=1, alias="from"),
    to_lsn: Optional[int] = Query(default=None, ge=1, alias="to"),
) -> dict[str, Any]:
    """按 LSN 闭区间读回已落盘日志（备库重放/读旧日志用）。"""
    entries = store.read_entries(from_lsn, to_lsn)
    return {
        "from_lsn": from_lsn,
        "to_lsn": to_lsn,
        "entries": [
            {"index": e.index, "lsn": e.lsn, "term": e.term, "payload": e.payload}
            for e in entries
        ],
        "durable_lsn": store.durable_index,
    }


# ------------------------------------------------------------- 故障注入 API
@app.get("/fault")
def fault_status() -> dict[str, Any]:
    return faults.status()


@app.post("/fault/arm")
def fault_arm(body: FaultArmBody) -> dict[str, Any]:
    if body.stage not in STAGES:
        raise HTTPException(status_code=400, detail=f"stage 必须是 {STAGES} 之一")
    faults.arm(body.stage)
    return {"status": "armed", **faults.status()}


@app.post("/fault/release")
def fault_release(body: FaultReleaseBody) -> dict[str, Any]:
    if body.stage not in STAGES:
        raise HTTPException(status_code=400, detail=f"stage 必须是 {STAGES} 之一")
    released = faults.release(body.stage)
    return {"status": "released", "stage": body.stage, "released_waiters": released,
            **faults.status()}


@app.post("/fault/release-all")
def fault_release_all() -> dict[str, Any]:
    faults.release_all()
    return {"status": "released_all", **faults.status()}


@app.post("/fault/requests/{req_id}/release")
def fault_release_request(req_id: str) -> dict[str, Any]:
    try:
        req = faults.release_request(req_id)
    except KeyError:
        raise HTTPException(status_code=404, detail=f"未找到挂起请求: {req_id}")
    return {"status": "released", "id": req.req_id, "stage": req.stage}
