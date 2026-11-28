"""接管演练自测。

覆盖需求：
  1. 只有当前任期持有者能追加，旧任期追加被拒
  2. 备库按看到的任期申请接管，任期已变 -> 409
  3. 接管成功返回新任期 + 重放截止位置，已落盘未回执的记录计入
  4. 停在落盘前的旧写不拖住接管，放行后拒绝追加
  5. 按截止位置读回旧日志，新任期继续写
  6. 后续追加不改变历史交接位置
  7. 重启后可查最近交接位置，并按当前任期继续写
  8. WAL 尾部半帧在重启时被截断
"""

import os
import threading

import pytest


def _append(client, term, payload=None, **headers):
    return client.post(
        "/log", json={"term": term, "payload": payload or {}}, headers=headers
    )


# ----------------------------------------------------------- 基础追加与任期
def test_initial_state(client):
    r = client.get("/state")
    assert r.status_code == 200
    body = r.json()
    assert body["current_term"] == 0
    assert body["durable_lsn"] == 0
    assert body["latest_handoff"] is None


def test_append_with_current_term_and_lsn_monotonic(client):
    r1 = _append(client, 0, {"k": "a"})
    assert r1.status_code == 201
    assert r1.json()["entry"]["lsn"] == 1
    assert r1.json()["entry"]["term"] == 0

    r2 = _append(client, 0, {"k": "b"})
    assert r2.json()["entry"]["lsn"] == 2
    assert client.get("/state").json()["durable_lsn"] == 2


def test_append_with_wrong_term_rejected(client):
    _append(client, 0, {"k": "a"})
    r = _append(client, 99, {"k": "old"})
    assert r.status_code == 409
    detail = r.json()["detail"]
    assert detail["error"] == "term_conflict"
    assert detail["current_term"] == 0
    assert detail["supplied_term"] == 99
    # 被拒的写没有进入日志
    assert client.get("/state").json()["durable_lsn"] == 1


# ----------------------------------------------------------- 接管与冲突
def test_takeover_succeeds_and_returns_cutoff(client):
    _append(client, 0, {"seq": 1})
    _append(client, 0, {"seq": 2})

    r = client.post("/takeover", json={"term": 0, "candidate": "standby-1"})
    assert r.status_code == 200
    body = r.json()
    assert body["new_term"] == 1
    assert body["from_term"] == 0
    assert body["cutoff_lsn"] == 2
    assert [e["lsn"] for e in body["replay"]] == [1, 2]

    # 交接记录可查
    h = client.get("/handoff/latest").json()["latest_handoff"]
    assert h == {"term": 1, "from_term": 0, "cutoff_lsn": 2, "reason": "takeover"}


def test_takeover_with_stale_term_conflicts(client):
    client.post("/takeover", json={"term": 0})  # 任期推进到 1
    r = client.post("/takeover", json={"term": 0})  # 备库还拿着旧任期
    assert r.status_code == 409
    detail = r.json()["detail"]
    assert detail["current_term"] == 1
    assert detail["supplied_term"] == 0


def test_new_term_leader_can_write_after_takeover(client):
    client.post("/takeover", json={"term": 0})
    # 旧任期写被拒
    assert _append(client, 0).status_code == 409
    # 新任期写成功，LSN 接着旧日志往后排
    r = _append(client, 1, {"k": "new-era"})
    assert r.status_code == 201
    assert r.json()["entry"]["lsn"] == 1
    # 上面接管时 cutoff=0，这条是新任期第一条
    client.post("/takeover", json={"term": 1})
    r2 = _append(client, 2, {"k": "new-era-2"})
    assert r2.json()["entry"]["lsn"] == 2


def test_read_old_log_by_cutoff(client):
    _append(client, 0, {"seq": 1})
    _append(client, 0, {"seq": 2})
    _append(client, 0, {"seq": 3})
    client.post("/takeover", json={"term": 0})  # cutoff_lsn = 3, term -> 1

    # 备库按截止位置读回旧日志
    r = client.get("/log", params={"from": 1, "to": 3})
    assert r.status_code == 200
    entries = r.json()["entries"]
    assert len(entries) == 3
    assert [e["payload"]["seq"] for e in entries] == [1, 2, 3]
    assert all(e["term"] == 0 for e in entries)

    # 区间读取
    r = client.get("/log", params={"from": 2, "to": 2})
    assert r.json()["entries"][0]["payload"] == {"seq": 2}


def test_later_appends_do_not_change_handoff_cutoff(client):
    _append(client, 0)
    client.post("/takeover", json={"term": 0})  # cutoff 固定为 1
    _append(client, 1)
    _append(client, 1)
    client.post("/takeover", json={"term": 1})  # 第二次交接 cutoff=3

    handoffs = client.get("/handoffs").json()["handoffs"]
    assert handoffs[0]["cutoff_lsn"] == 1  # 第一次交接位置不变
    assert handoffs[1]["cutoff_lsn"] == 3
    assert [h["term"] for h in handoffs] == [1, 2]


# ----------------------------------------------- 故障：落盘前暂停 + 接管
def test_pre_fsync_paused_write_does_not_block_takeover_and_rejected_after(client):
    main = client._main_module

    # 全局门：在落盘前拦住
    assert client.post("/fault/arm", json={"stage": "pre_fsync"}).status_code == 200

    box = {}

    def old_write():
        box["resp"] = _append(client, 0, {"k": "stuck-before-fsync"})

    t = threading.Thread(target=old_write)
    t.start()

    # 等请求挂到门上
    _wait_until(lambda: main.faults.status()["gates"]["pre_fsync"]["waiters"] == 1)

    # 记录尚未落盘
    assert client.get("/state").json()["durable_lsn"] == 0

    # 接管立即成功，不被旧写拖住；截止位置为 0
    r = client.post("/takeover", json={"term": 0, "candidate": "standby-2"})
    assert r.status_code == 200
    assert r.json()["cutoff_lsn"] == 0
    assert r.json()["new_term"] == 1

    # 放行旧写
    client.post("/fault/release", json={"stage": "pre_fsync"})
    t.join(timeout=5)

    resp = box["resp"]
    assert resp.status_code == 409
    detail = resp.json()["detail"]
    assert "未写入 WAL" in detail["detail"]
    assert detail["current_term"] == 1

    # 旧写确实没落盘，新任期可以正常写
    assert client.get("/state").json()["durable_lsn"] == 0
    r = _append(client, 1, {"k": "new-leader"})
    assert r.status_code == 201
    assert r.json()["entry"]["lsn"] == 1


def test_pre_fsync_per_request_header(client):
    """用请求头做单次挂起，不影响其他请求。"""
    main = client._main_module

    box = {}

    def paused_write():
        box["resp"] = _append(
            client, 0, {"k": "hdr"},
            **{"X-Fault-Pause": "pre_fsync", "X-Fault-Id": "w1"},
        )

    t = threading.Thread(target=paused_write)
    t.start()
    _wait_until(
        lambda: any(
            p["id"] == "w1" for p in main.faults.status()["paused_requests"]
        )
    )

    # 其他请求不受影响（此时还没有全局门）
    assert _append(client, 0, {"k": "normal"}).status_code == 201

    # 接管后再放行单次挂起
    client.post("/takeover", json={"term": 0})
    client.post("/fault/requests/w1/release")
    t.join(timeout=5)
    assert box["resp"].status_code == 409

    # 被挂起的写没落盘，正常写的那条在
    assert client.get("/state").json()["durable_lsn"] == 1


# ----------------------------------------------- 故障：回执前暂停 + 接管
def test_pre_ack_paused_durable_entry_counts_in_cutoff(client):
    main = client._main_module
    _append(client, 0, {"seq": 0})  # LSN 1 正常落盘

    client.post("/fault/arm", json={"stage": "pre_ack"})
    box = {}

    def unacked_write():
        box["resp"] = _append(client, 0, {"k": "durable-but-unacked"})

    t = threading.Thread(target=unacked_write)
    t.start()
    _wait_until(lambda: main.faults.status()["gates"]["pre_ack"]["waiters"] == 1)

    # 已落盘但没回执：durable LSN 已经推进
    assert client.get("/state").json()["durable_lsn"] == 2

    # 接管截止位置必须包含这条记录
    r = client.post("/takeover", json={"term": 0})
    assert r.status_code == 200
    assert r.json()["cutoff_lsn"] == 2
    assert len(r.json()["replay"]) == 2

    # 放行后调用方收到冲突回执，但数据保留
    client.post("/fault/release", json={"stage": "pre_ack"})
    t.join(timeout=5)
    resp = box["resp"]
    assert resp.status_code == 409
    detail = resp.json()["detail"]
    assert detail["durable_lsn"] == 2
    assert detail["entry"]["lsn"] == 2
    assert "已落盘" in detail["detail"]

    # 备库按截止位置能读回这条"没回执"的记录
    entries = client.get("/log", params={"from": 1, "to": 2}).json()["entries"]
    assert entries[1]["payload"] == {"k": "durable-but-unacked"}

    # 新任期继续写，LSN 接续
    r = _append(client, 1, {"k": "after"})
    assert r.status_code == 201
    assert r.json()["entry"]["lsn"] == 3


def test_pre_ack_no_takeover_still_acks_on_release(client):
    """回执前暂停但期间没发生接管：放行后正常 201。"""
    main = client._main_module
    client.post("/fault/arm", json={"stage": "pre_ack"})
    box = {}
    t = threading.Thread(target=lambda: box.update(resp=_append(client, 0)))
    t.start()
    _wait_until(lambda: main.faults.status()["gates"]["pre_ack"]["waiters"] == 1)
    client.post("/fault/release", json={"stage": "pre_ack"})
    t.join(timeout=5)
    assert box["resp"].status_code == 201


# ----------------------------------------------------------- 重启恢复
def _make_client(data_dir):
    """在指定 DATA_DIR 上构造一份全新的 app（模拟一次进程启动）。"""
    import importlib
    import app.main as main
    from fastapi.testclient import TestClient

    os.environ["WAL_DATA_DIR"] = str(data_dir)
    importlib.reload(main)
    return TestClient(main.app), main


def test_restart_keeps_handoff_and_allows_writes(tmp_path):
    data_dir = tmp_path / "data"
    c, main = _make_client(data_dir)
    with c:
        _append(c, 0, {"seq": 1})
        _append(c, 0, {"seq": 2})
        c.post("/takeover", json={"term": 0})  # term=1, cutoff=2
        _append(c, 1, {"seq": 3})
    main.store.close()

    # 模拟进程重启：用同一数据目录重新构造存储与 app
    c2, main2 = _make_client(data_dir)
    with c2:
        snap = c2.get("/state").json()
        assert snap["current_term"] == 1
        assert snap["durable_lsn"] == 3

        h = c2.get("/handoff/latest").json()["latest_handoff"]
        assert h["cutoff_lsn"] == 2 and h["term"] == 1

        # 旧任期写被拒，按当前任期继续写
        assert _append(c2, 0).status_code == 409
        r = _append(c2, 1, {"seq": 4})
        assert r.status_code == 201
        assert r.json()["entry"]["lsn"] == 4

        # 历史日志都能读回
        entries = c2.get("/log", params={"from": 1}).json()["entries"]
        assert [e["payload"]["seq"] for e in entries] == [1, 2, 3, 4]
    main2.store.close()


def test_restart_truncates_half_written_frame(tmp_path):
    data_dir = tmp_path / "data"
    c, main = _make_client(data_dir)
    with c:
        _append(c, 0, {"seq": 1})
        _append(c, 0, {"seq": 2})
    main.store.close()

    # 手动在 WAL 尾部追加半帧，模拟落盘前崩溃
    wal = data_dir / "wal.log"
    raw = wal.read_bytes()
    wal.write_bytes(raw + b"WAL1\x00\x00\x00\x20{\"half-frame")

    c2, main2 = _make_client(data_dir)
    with c2:
        assert c2.get("/state").json()["durable_lsn"] == 2
        entries = c2.get("/log").json()["entries"]
        assert [e["payload"]["seq"] for e in entries] == [1, 2]
        # 残帧被隔离保存
        assert (data_dir / "wal.log.tear").read_bytes().startswith(b"WAL1")

        # 恢复后仍可继续追加，下标正确
        r = _append(c2, 0, {"seq": 3})
        assert r.json()["entry"]["lsn"] == 3
    main2.store.close()


def test_concurrent_appends_are_serialized(client):
    results = []
    errors = []

    def worker(i):
        try:
            r = _append(client, 0, {"i": i})
            results.append(r.status_code)
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)

    assert not errors
    assert results.count(201) == 10
    assert client.get("/state").json()["durable_lsn"] == 10


def test_duplicate_fault_id_rejected(client):
    main = client._main_module
    box = {}

    def paused_write():
        box["r1"] = _append(
            client, 0, {"k": 1},
            **{"X-Fault-Pause": "pre_fsync", "X-Fault-Id": "dup"},
        )

    t = threading.Thread(target=paused_write)
    t.start()
    _wait_until(
        lambda: any(p["id"] == "dup" for p in main.faults.status()["paused_requests"])
    )
    # 同名挂起请求还在，第二次注册应得到 400 而不是 500
    r = _append(
        client, 0, {"k": 2},
        **{"X-Fault-Pause": "pre_fsync", "X-Fault-Id": "dup"},
    )
    assert r.status_code == 400

    client.post("/fault/requests/dup/release")
    t.join(timeout=5)
    assert box["r1"].status_code == 201


def test_invalid_fault_header_rejected(client):
    r = _append(client, 0, {}, **{"X-Fault-Pause": "bogus"})
    assert r.status_code == 400


def test_bootstrap_on_empty_dir_and_handoff_query(tmp_path):
    data_dir = tmp_path / "fresh"
    c, main = _make_client(data_dir)
    with c:
        assert c.get("/handoff/latest").json()["status"] == "no_handoff"
        assert c.get("/handoffs").json() == {"handoffs": []}
        assert c.get("/log").json()["entries"] == []
    main.store.close()


# ----------------------------------------------------------- 辅助
def _wait_until(predicate, timeout=5.0):
    import time

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    pytest.fail("condition not reached before timeout")
