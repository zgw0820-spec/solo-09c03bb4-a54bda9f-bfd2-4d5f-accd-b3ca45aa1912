"""故障注入门控。

追加一条日志分两个可独立暂停的阶段：

  pre_fsync（落盘前）：记录还在内存里，尚未写 WAL / fsync
  pre_ack（回执前）  ：记录已完整落盘（计入 durable LSN），但客户端还没收到回执

两种使用方式，可组合：

1. 单次请求：POST /log 时带请求头
       X-Fault-Pause: pre_fsync | pre_ack
   并可选 X-Fault-Id: <自定义ID>。该请求会在对应阶段挂起，
   直到 POST /fault/requests/{id}/release 放行（默认 ID 为 latest）。
2. 全局门控：POST /fault/arm {"stage": "..."} 关门，之后所有追加都在该阶段
   等待，直到 POST /fault/release {"stage": "..."} 整批放行。

放行后的处理由主流程再做一次任期复核：
  - 落盘前挂起的写，放行时若已发生接管（任期变了），直接拒绝，永不落盘；
  - 回执前挂起的写，记录保留在日志里（计入交接截止位置），但客户端收到冲突回执。
"""

from __future__ import annotations

import asyncio
import itertools
import threading
from dataclasses import dataclass, field

STAGES = ("pre_fsync", "pre_ack")


@dataclass
class _Gate:
    event: threading.Event = field(default_factory=threading.Event)
    armed: bool = False
    waiters: int = 0
    releases: int = 0


@dataclass
class _PausedRequest:
    req_id: str
    stage: str
    event: threading.Event
    released: bool = False
    pub_id: int | None = None
    cancelled: bool = False  # 被撤回 API 取消：放行后由主流程拒绝，不落盘


class FaultGate:
    """同步阻塞全部走线程 Event（asyncio.to_thread），不卡住事件循环。"""

    def __init__(self) -> None:
        self._gates = {stage: _Gate() for stage in STAGES}
        self._paused: dict[str, _PausedRequest] = {}
        self._id_seq = itertools.count(1)
        self._lock = threading.RLock()

    # ------------------------------------------------------------- 全局门控
    def arm(self, stage: str) -> None:
        with self._lock:
            gate = self._gates[stage]
            gate.armed = True
            gate.event.clear()

    def release(self, stage: str) -> int:
        """放行某阶段所有等待者（含挂在同阶段的单次请求），返回放行数量。"""
        with self._lock:
            gate = self._gates[stage]
            gate.armed = False
            gate.releases += 1
            gate.event.set()
            reqs = [r for r in self._paused.values() if r.stage == stage]
            for req in reqs:
                req.event.set()
                req.released = True
            return gate.waiters + len(reqs)

    def release_all(self) -> None:
        for stage in STAGES:
            self.release(stage)

    # ------------------------------------------------------------- 单次请求
    def register_request(
        self, stage: str, req_id: str | None, pub_id: int | None = None
    ) -> _PausedRequest:
        with self._lock:
            if req_id is None:
                req_id = f"req-{next(self._id_seq)}"
            if req_id in self._paused:
                raise ValueError(f"fault id already exists: {req_id}")
            req = _PausedRequest(
                req_id=req_id, stage=stage, event=threading.Event(), pub_id=pub_id
            )
            self._paused[req_id] = req
            return req

    def cancel_requests_by_pub_id(self, pub_id: int, stage: str) -> list[str]:
        """撤回指定发布号在某阶段挂起的单请求，放行其等待线程。返回被取消的请求 ID。"""
        with self._lock:
            ids = [
                r.req_id
                for r in self._paused.values()
                if r.pub_id == pub_id and r.stage == stage
            ]
            for rid in ids:
                req = self._paused[rid]
                req.cancelled = True
                req.event.set()
            return ids

    def release_request(self, req_id: str) -> _PausedRequest:
        with self._lock:
            if req_id not in self._paused:
                raise KeyError(req_id)
            req = self._paused.pop(req_id)
            req.event.set()
            req.released = True
            return req

    def remove_request(self, req_id: str) -> None:
        with self._lock:
            self._paused.pop(req_id, None)

    async def wait_request(self, req: _PausedRequest) -> None:
        await asyncio.to_thread(req.event.wait)

    async def maybe_wait_gate(self, stage: str) -> bool:
        """全局门：若该阶段处于 armed 则等待，返回是否发生过等待。"""
        gate = self._gates[stage]
        if not gate.armed:
            return False
        with self._lock:
            gate.waiters += 1
        try:
            await asyncio.to_thread(gate.event.wait)
        finally:
            with self._lock:
                gate.waiters -= 1
        return True

    def status(self) -> dict:
        with self._lock:
            return {
                "gates": {
                    stage: {
                        "armed": g.armed,
                        "waiters": g.waiters,
                        "release_batches": g.releases,
                    }
                    for stage, g in self._gates.items()
                },
                "paused_requests": [
                    {
                        "id": r.req_id,
                        "stage": r.stage,
                        "released": r.released,
                        "pub_id": r.pub_id,
                        "cancelled": r.cancelled,
                    }
                    for r in self._paused.values()
                ],
            }
