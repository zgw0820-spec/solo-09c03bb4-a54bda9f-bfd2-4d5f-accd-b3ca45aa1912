"""WAL 与交接状态的持久化层。

磁盘布局（DATA_DIR 下）：
  wal.log            共享预写日志，长度前缀帧格式（见下）
  wal.log.tear       上次崩溃时被截断的不完整帧（诊断用，不参与重放）
  state.json         当前任期 + 历次交接记录，原子替换写入

WAL 帧格式（单条记录一帧）：
  MAGIC(4B) | payload_len(4B, big-endian) | payload(payload_len B JSON)

只写入完整帧并 fsync 的记录才算 durable；末尾不完整帧在重启时截断，
模拟"停在落盘前的旧写"不会进入日志，也不会拖住接管。
"""

from __future__ import annotations

import io
import json
import os
import threading
from dataclasses import asdict, dataclass, field
from typing import Optional

MAGIC = b"WAL1"
HEADER_LEN = 8


@dataclass
class LogEntry:
    index: int          # 日志下标（从 1 开始，单调递增）
    term: int           # 该记录由哪个任期的主机追加
    payload: dict       # 业务内容
    lsn: int            # 日志序列号；本演练中 lsn == index，即重放截止位置
    pub_id: Optional[int] = None  # 客户端发布号；不带发布号的旧请求为 None


@dataclass
class Handoff:
    """一次成功接管（交接）的记录。"""

    term: int                       # 交接产生的新一届任期
    cutoff_lsn: int                 # 重放截止位置（含已 fsync 未回执的记录）
    from_term: int                  # 接管方看到的旧任期
    reason: str = "takeover"


@dataclass
class PersistedState:
    current_term: int = 0
    handoffs: list[Handoff] = field(default_factory=list)
    # 已撤回、且对应追加从未落盘的发布号；重启后继续拒绝同号追加
    withdrawn_pub_ids: list[int] = field(default_factory=list)


class WalStore:
    """线程安全的 WAL + 状态存储。所有公开方法内部持有同一把锁。"""

    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        os.makedirs(self.data_dir, exist_ok=True)
        self.wal_path = os.path.join(self.data_dir, "wal.log")
        self.tear_path = os.path.join(self.data_dir, "wal.log.tear")
        self.state_path = os.path.join(self.data_dir, "state.json")
        self.tmp_state_path = os.path.join(self.data_dir, "state.json.tmp")

        self._lock = threading.RLock()
        self._entries: list[LogEntry] = []
        self._state = PersistedState()
        self._wal_file: Optional[io.BufferedRandom] = None
        # pub_id -> LSN 的内存索引，启动时从 WAL 重建；只收录已落盘的发布号
        self._pub_index: dict[int, int] = {}

        self._recover_wal()
        self._load_state()

    def close(self) -> None:
        """关闭 WAL 文件句柄（测试/优雅停机用）。"""
        with self._lock:
            if self._wal_file is not None and not self._wal_file.closed:
                self._wal_file.flush()
                os.fsync(self._wal_file.fileno())
                self._wal_file.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass

    # ------------------------------------------------------------------ WAL
    def _recover_wal(self) -> None:
        """启动时重放 WAL；截断末尾不完整帧（停在落盘前的写）。"""
        if not os.path.exists(self.wal_path):
            self._wal_file = open(self.wal_path, "a+b")
            return

        with open(self.wal_path, "rb") as f:
            raw = f.read()

        entries: list[LogEntry] = []
        offset = 0
        good_end = 0
        while offset < len(raw):
            if len(raw) - offset < HEADER_LEN or raw[offset:offset + 4] != MAGIC:
                break
            payload_len = int.from_bytes(raw[offset + 4:offset + 8], "big")
            frame_end = offset + HEADER_LEN + payload_len
            if frame_end > len(raw):  # 尾部半帧：写进程没走完落盘
                break
            try:
                payload = json.loads(raw[offset + HEADER_LEN:frame_end].decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                break
            # 旧版本写出的帧没有 pub_id 字段，dataclass 默认补 None，向后兼容
            entry = LogEntry(**payload)
            entries.append(entry)
            if entry.pub_id is not None:
                self._pub_index[entry.pub_id] = entry.lsn
            offset = frame_end
            good_end = frame_end

        if good_end < len(raw):
            # 保留被截断的残帧供演练排查，主 WAL 截到最后一条完整记录
            with open(self.tear_path, "ab") as tear:
                tear.write(raw[good_end:])
                tear.flush()
                os.fsync(tear.fileno())
            with open(self.wal_path, "r+b") as f:
                f.truncate(good_end)
                f.flush()
                os.fsync(f.fileno())

        self._entries = entries
        self._wal_file = open(self.wal_path, "a+b")

    @property
    def lock(self) -> threading.RLock:
        return self._lock

    @property
    def durable_index(self) -> int:
        with self._lock:
            return len(self._entries)

    def append_frame(
        self, term: int, payload: dict, pub_id: Optional[int] = None
    ) -> LogEntry:
        """追加一帧并 fsync。调用方必须持有 lock（保证 index 分配与落盘串行）。"""
        next_lsn = len(self._entries) + 1
        entry = LogEntry(
            index=next_lsn,
            term=term,
            payload=payload,
            lsn=next_lsn,
            pub_id=pub_id,
        )
        body = json.dumps(asdict(entry), ensure_ascii=False).encode("utf-8")
        frame = MAGIC + len(body).to_bytes(4, "big") + body
        assert self._wal_file is not None
        self._wal_file.write(frame)
        self._wal_file.flush()
        os.fsync(self._wal_file.fileno())
        self._entries.append(entry)
        if pub_id is not None:
            self._pub_index[pub_id] = entry.lsn
        return entry

    # ------------------------------------------------------------- 发布号索引
    def durable_pub(self, pub_id: int) -> Optional[LogEntry]:
        """按发布号查已落盘记录；未带发布号或未落盘返回 None。"""
        with self._lock:
            lsn = self._pub_index.get(pub_id)
            if lsn is None:
                return None
            return self._entries[lsn - 1]

    def is_pub_withdrawn(self, pub_id: int) -> bool:
        with self._lock:
            return pub_id in self._state.withdrawn_pub_ids

    def withdraw_pub(self, pub_id: int) -> tuple[str, Optional[LogEntry]]:
        """撤回一个发布号。调用方必须先做任期无关的入口处理，本方法内部拿锁。

        返回 (状态, 已落盘记录或 None)：
          * "durable"   ：发布号对应的追加已经落盘（可能回执还没发），
                           记录保留，调用方应回原 LSN；
          * "withdrawn" ：本次新撤回，撤回号固化到 state.json，不占 LSN；
          * "repeated"  ：该号之前已撤回且从未落盘，幂等返回。
        """
        with self._lock:
            existing = self._pub_index.get(pub_id)
            if existing is not None:
                return "durable", self._entries[existing - 1]
            if pub_id in self._state.withdrawn_pub_ids:
                return "repeated", None
            self._state.withdrawn_pub_ids.append(pub_id)
            self._persist_state_locked()
            return "withdrawn", None

    def read_entries(self, start_lsn: int = 1, end_lsn: Optional[int] = None) -> list[LogEntry]:
        """按 LSN 区间读回已落盘日志，区间为闭区间，下标从 1 开始。"""
        with self._lock:
            total = len(self._entries)
            start = max(1, start_lsn)
            stop = total if end_lsn is None else min(end_lsn, total)
            if start > stop:
                return []
            return [e for e in self._entries[start - 1:stop]]

    # ---------------------------------------------------------------- state
    def _load_state(self) -> None:
        if not os.path.exists(self.state_path):
            self._state = PersistedState()
            return
        with open(self.state_path, "rb") as f:
            raw = f.read()
        if not raw:  # 状态文件自身写了一半：回退到初始任期，WAL 仍完整
            self._state = PersistedState()
            return
        data = json.loads(raw.decode("utf-8"))
        self._state = PersistedState(
            current_term=data.get("current_term", 0),
            handoffs=[Handoff(**h) for h in data.get("handoffs", [])],
            # 旧版本 state.json 没有该字段，默认空列表，老数据卷平滑升级
            withdrawn_pub_ids=list(data.get("withdrawn_pub_ids", [])),
        )

    def _persist_state_locked(self) -> None:
        data = {
            "current_term": self._state.current_term,
            "handoffs": [asdict(h) for h in self._state.handoffs],
            "withdrawn_pub_ids": list(self._state.withdrawn_pub_ids),
        }
        body = json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")
        with open(self.tmp_state_path, "wb") as f:
            f.write(body)
            f.flush()
            os.fsync(f.fileno())
        os.replace(self.tmp_state_path, self.state_path)
        # fsync 目录，保证 rename 落盘
        dir_fd = os.open(self.data_dir, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)

    @property
    def current_term(self) -> int:
        with self._lock:
            return self._state.current_term

    @property
    def handoffs(self) -> list[Handoff]:
        with self._lock:
            return list(self._state.handoffs)

    def latest_handoff(self) -> Optional[Handoff]:
        with self._lock:
            return self._state.handoffs[-1] if self._state.handoffs else None

    def bump_term_and_record_handoff(self, from_term: int) -> Handoff:
        """接管成功：任期 +1，固化交接记录，截止位置取当前 durable LSN。"""
        with self._lock:
            new_term = self._state.current_term + 1
            handoff = Handoff(
                term=new_term,
                cutoff_lsn=len(self._entries),
                from_term=from_term,
            )
            self._state.current_term = new_term
            self._state.handoffs.append(handoff)
            self._persist_state_locked()
            return handoff

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "current_term": self._state.current_term,
                "durable_lsn": len(self._entries),
                "entry_count": len(self._entries),
                "latest_handoff": asdict(self._state.handoffs[-1])
                if self._state.handoffs
                else None,
                "handoff_count": len(self._state.handoffs),
                "withdrawn_pub_count": len(self._state.withdrawn_pub_ids),
                "durable_pub_count": len(self._pub_index),
            }
