"""共享 WAL 主备接管演练（FastAPI）。

协议要点：
  * 只有携带"当前有效任期"的主机可以追加日志；
  * 备库按自己看到的任期申请接管：任期已变 -> 409 冲突；
    任期匹配 -> 产生新任期，返回新任期与重放截止位置（含已落盘未回执的记录）；
  * 停在落盘前的旧写不阻塞接管，放行后必须拒绝追加；
  * 备库可按截止位置读回旧日志，新任期可继续写；
  * 后续追加不能改变任何一次交接记录里的截止位置；
  * 重启后仍能查询最近一次交接位置，并按当前任期继续写。

发布号（pub_id）撤回协议（在上述接管协议之上叠加）：
  * 追加请求可选携带 pub_id；带号追加在落盘前可被 POST /log/withdraw 撤回；
  * 撤回可先于追加到达，也可直接撤回停在落盘前（pre_fsync 挂起）的追加；
  * 撤回成功后，迟到或重发的同号追加一律 410 拒绝，接管换任期后同样拒绝；
  * 撤回不产生 WAL 帧、不占用 LSN，撤回号随 state.json 原子固化；
  * 变更已落盘时（哪怕回执还没发）撤回不删除记录，回 200 告知 already_durable
    并带原 LSN；
  * 有效任期内同号重发：内容相同 -> 幂等返回原 LSN；内容不同 -> 409 冲突；
  * 不带 pub_id 的请求与旧数据卷完全按原有语义工作。
"""

from __future__ import annotations

import os
from typing import Any, Optional

from fastapi import FastAPI, Header, HTTPException, Query, Response
from pydantic import BaseModel, Field

from .faults import STAGES, FaultGate
from .storage import Handoff, LogEntry, WalStore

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
    pub_id: Optional[int] = Field(
        default=None,
        ge=0,
        description="客户端发布号；携带后支持按号撤回/幂等重试，不带则保持旧语义",
    )


class WithdrawRequest(BaseModel):
    pub_id: int = Field(..., ge=0, description="要撤回的发布号")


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


def _entry_dict(e: LogEntry) -> dict[str, Any]:
    return {
        "index": e.index,
        "lsn": e.lsn,
        "term": e.term,
        "payload": e.payload,
        "pub_id": e.pub_id,
    }


def _pub_withdrawn(pub_id: int) -> HTTPException:
    """发布号已撤回（对应追加从未落盘）：迟到/重发的同号追加一律拒绝。"""
    return HTTPException(
        status_code=410,
        detail={
            "error": "pub_withdrawn",
            "detail": "该发布号已撤回且对应变更从未落盘，同号追加一律拒绝",
            "pub_id": pub_id,
            "durable_lsn": store.durable_index,
        },
    )


def _pub_conflict(pub_id: int, existing: LogEntry) -> HTTPException:
    """同号追加已落盘，但重发内容与原内容不一致。"""
    return HTTPException(
        status_code=409,
        detail={
            "error": "pub_conflict",
            "detail": "同发布号的追加已落盘，但本次 payload 与原记录不一致",
            "pub_id": pub_id,
            "original_lsn": existing.lsn,
            "original_entry": _entry_dict(existing),
            "durable_lsn": store.durable_index,
        },
    )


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
    response: Response,
    x_fault_pause: Optional[str] = Header(default=None, alias="X-Fault-Pause"),
    x_fault_id: Optional[str] = Header(default=None, alias="X-Fault-Id"),
) -> dict[str, Any]:
    """追加一条日志。仅当前任期持有者可用；可在两个阶段注入暂停。

    携带 pub_id 时叠加发布号语义：
      * 已撤回的号 -> 410，永不落盘（接管换任期后同样拒绝）；
      * 已落盘的号 + 相同 payload -> 幂等重放，200 返回原 LSN，不新增 WAL 帧；
      * 已落盘的号 + 不同 payload -> 409 pub_conflict，原记录保留。
    """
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

    # 入口先查撤回：撤回可先于追加到达，命中后连挂起都不注册
    if req.pub_id is not None and store.is_pub_withdrawn(req.pub_id):
        raise _pub_withdrawn(req.pub_id)

    # 已落盘的同号追加：有效任期内按内容做幂等/冲突判定（不经过故障暂停点）
    if req.pub_id is not None:
        existing = store.durable_pub(req.pub_id)
        if existing is not None:
            if existing.payload != req.payload:
                raise _pub_conflict(req.pub_id, existing)
            response.status_code = 200  # 幂等重放不是新建，用 200 与 201 区分
            return {
                "status": "idempotent_replay",
                "entry": _entry_dict(existing),
                "current_term": store.current_term,
                "durable_lsn": store.durable_index,
            }

    paused_req = None
    if x_fault_pause in STAGES:
        try:
            paused_req = faults.register_request(
                x_fault_pause, x_fault_id, pub_id=req.pub_id
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    try:
        # 阶段一：落盘前暂停（记录此时只存在于请求内存里）
        if x_fault_pause == "pre_fsync":
            await faults.wait_request(paused_req)  # type: ignore[union-attr]
        await faults.maybe_wait_gate("pre_fsync")

        # 撤回可直接打断停在落盘前的挂起请求：被取消的写永不落盘
        if paused_req is not None and paused_req.cancelled:
            raise _pub_withdrawn(req.pub_id)  # type: ignore[arg-type]

        # 放行后复核任期：停在落盘前的旧写不能落盘
        if req.term != store.current_term:
            raise _conflict(
                "接管已发生：落盘前挂起的旧写被拒绝，未写入 WAL",
                supplied_term=req.term,
                durable_lsn=store.durable_index,
            )

        # 临界区只覆盖"分配下标 + 帧写入 + fsync"，挂起都在锁外，接管不会被拖住
        with store.lock:
            # 双检：拿锁瞬间可能正好有接管完成，或撤回正好在此刻固化
            if req.term != store.current_term:
                raise _conflict(
                    "接管已发生：旧写在落盘临界区前被拒绝",
                    supplied_term=req.term,
                    durable_lsn=store.durable_index,
                )
            if req.pub_id is not None and store.is_pub_withdrawn(req.pub_id):
                raise _pub_withdrawn(req.pub_id)
            # 并发同号追加：进锁后再查一次，先到者落盘后到者走幂等/冲突
            if req.pub_id is not None:
                raced = store.durable_pub(req.pub_id)
                if raced is not None:
                    if raced.payload != req.payload:
                        raise _pub_conflict(req.pub_id, raced)
                    response.status_code = 200
                    return {
                        "status": "idempotent_replay",
                        "entry": _entry_dict(raced),
                        "current_term": store.current_term,
                        "durable_lsn": store.durable_index,
                    }
            entry = store.append_frame(
                term=req.term, payload=req.payload, pub_id=req.pub_id
            )

        # 阶段二：回执前暂停（记录已经 durable，必须计入接管截止位置）
        if x_fault_pause == "pre_ack":
            await faults.wait_request(paused_req)  # type: ignore[union-attr]
        await faults.maybe_wait_gate("pre_ack")

        entry_dict = _entry_dict(entry)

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
        "replay": [_entry_dict(e) for e in store.read_entries(1, handoff.cutoff_lsn)],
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
        "entries": [_entry_dict(e) for e in entries],
        "durable_lsn": store.durable_index,
    }


# ------------------------------------------------------------- 发布号撤回
@app.post("/log/withdraw")
def withdraw_log(req: WithdrawRequest) -> dict[str, Any]:
    """按发布号撤回一条还没记入 WAL 的变更。

    三种结果（HTTP 均为 200，用 status 区分；撤回与任期无关、不占 LSN）：
      * withdrawn       ：首次撤回成功。若同号追加正停在落盘前，会被一并取消，
                          其放行后收到 410；撤回号固化到 state.json。
      * repeated        ：该号之前已撤回且从未落盘，幂等应答。
      * already_durable ：变更已落盘（哪怕客户端回执还没发），不删除记录，
                          回带原 LSN/原记录，调用方应据此放弃撤回。
    """
    # 先打断停在落盘前的同号挂起请求（只影响带 X-Fault-Id 的单请求门控；
    # 全局门里的请求在进入临界区前还会再查一次撤回集合，同样不会落盘）
    cancelled = faults.cancel_requests_by_pub_id(req.pub_id, "pre_fsync")

    status, entry = store.withdraw_pub(req.pub_id)

    if status == "durable":
        return {
            "status": "already_durable",
            "pub_id": req.pub_id,
            "detail": "变更已落盘，撤回不生效，记录保留；请使用返回的原 LSN",
            "durable_lsn": store.durable_index,
            "original_lsn": entry.lsn,  # type: ignore[union-attr]
            "entry": _entry_dict(entry),  # type: ignore[arg-type]
            "cancelled_inflight": cancelled,
        }

    return {
        "status": status,  # withdrawn | repeated
        "pub_id": req.pub_id,
        "detail": "撤回已生效：同号追加（含迟到/重发/接管后）一律拒绝，且不占 LSN",
        "durable_lsn": store.durable_index,  # 撤回前后不变
        "cancelled_inflight": cancelled,
    }


@app.get("/log/pub/{pub_id}")
def pub_status(pub_id: int) -> dict[str, Any]:
    """查询一个发布号的当前状态（排障/演示用）。"""
    entry = store.durable_pub(pub_id)
    if entry is not None:
        return {
            "pub_id": pub_id,
            "status": "durable",
            "lsn": entry.lsn,
            "entry": _entry_dict(entry),
        }
    if store.is_pub_withdrawn(pub_id):
        return {"pub_id": pub_id, "status": "withdrawn", "lsn": None}
    return {"pub_id": pub_id, "status": "unknown", "lsn": None}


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
