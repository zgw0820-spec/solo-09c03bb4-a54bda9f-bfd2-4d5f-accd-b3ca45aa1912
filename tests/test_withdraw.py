"""发布号（pub_id）撤回协议自测。

覆盖需求：
  1. 追加可携带发布号；撤回 API 按号撤回落盘前的变更
  2. 撤回可先于追加到达：先撤回、后追加 -> 追加 410，且不占 LSN
  3. 撤回可直接打断停在落盘前（pre_fsync）的挂起追加，放行后 410、不落盘
  4. 撤回成功后迟到/重发的同号追加一律 410，接管换任期后同样拒绝
  5. 撤回不占 LSN
  6. 已落盘（含回执前挂起）的变更被撤回时告知 already_durable 并回原 LSN，记录保留
  7. 有效任期内同号重发：相同 payload 幂等返回原 LSN；不同 payload 报 409 冲突
  8. 重启后撤回与幂等/冲突语义保持不变（state.json 固化撤回号，WAL 重建 pub 索引）
  9. 不带 pub_id 的请求与旧 WAL/旧 state 数据卷照常工作
"""

import os
import threading

import pytest


def _append(client, term, payload=None, pub_id=None, **headers):
    body = {"term": term, "payload": payload or {}}
    if pub_id is not None:
        body["pub_id"] = pub_id
    return client.post("/log", json=body, headers=headers)


def _withdraw(client, pub_id):
    return client.post("/log/withdraw", json={"pub_id": pub_id})


def _wait_until(predicate, timeout=5.0):
    import time

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    pytest.fail("condition not reached before timeout")


def _make_client(data_dir):
    import importlib

    import app.main as main
    from fastapi.testclient import TestClient

    os.environ["WAL_DATA_DIR"] = str(data_dir)
    importlib.reload(main)
    return TestClient(main.app), main


# ----------------------------------------------------------- 基础：带号追加与撤回
def test_append_with_pub_id_echoes_field_and_occupies_lsn(client):
    r = _append(client, 0, {"cfg": "v1"}, pub_id=42)
    assert r.status_code == 201
    body = r.json()
    assert body["entry"]["pub_id"] == 42
    assert body["entry"]["lsn"] == 1
    assert client.get("/log/pub/42").json()["status"] == "durable"


def test_withdraw_before_append_rejects_later_append_without_lsn(client):
    """撤回先于追加到达。"""
    r = _withdraw(client, 7)
    assert r.status_code == 200
    assert r.json()["status"] == "withdrawn"
    before = client.get("/state").json()["durable_lsn"]
    assert before == 0  # 撤回本身不占 LSN

    # 迟到的同号追加被拒
    r = _append(client, 0, {"cfg": "late"}, pub_id=7)
    assert r.status_code == 410
    detail = r.json()["detail"]
    assert detail["error"] == "pub_withdrawn"
    assert detail["pub_id"] == 7

    # 重发同样拒绝，LSN 纹丝不动
    assert _append(client, 0, {"cfg": "late-again"}, pub_id=7).status_code == 410
    assert client.get("/state").json()["durable_lsn"] == 0

    # 撤回查询与撤回列表可见
    assert client.get("/log/pub/7").json()["status"] == "withdrawn"
    assert client.get("/state").json()["withdrawn_pub_count"] == 1


def test_withdraw_is_idempotent_and_never_consumes_lsn(client):
    assert _withdraw(client, 9).json()["status"] == "withdrawn"
    r = _withdraw(client, 9)
    assert r.json()["status"] == "repeated"
    assert r.json()["durable_lsn"] == 0
    # 别的发布号不受影响，正常落盘
    assert _append(client, 0, {"k": 1}, pub_id=10).status_code == 201
    r = _withdraw(client, 9)
    assert r.json()["status"] == "repeated"
    assert r.json()["durable_lsn"] == 1


def test_withdraw_cancels_pre_fsync_paused_append(client):
    """撤回直接打断停在落盘前的追加。"""
    main = client._main_module
    box = {}

    def paused_write():
        box["resp"] = _append(
            client, 0, {"cfg": "wrong-version"},
            pub_id=77,
            **{"X-Fault-Pause": "pre_fsync", "X-Fault-Id": "w77"},
        )

    t = threading.Thread(target=paused_write)
    t.start()
    _wait_until(
        lambda: any(p["id"] == "w77" for p in main.faults.status()["paused_requests"])
    )
    # 挂起期间没有任何落盘
    assert client.get("/state").json()["durable_lsn"] == 0

    r = _withdraw(client, 77)
    assert r.status_code == 200
    assert r.json()["status"] == "withdrawn"
    assert r.json()["cancelled_inflight"] == ["w77"]

    t.join(timeout=5)
    assert box["resp"].status_code == 410
    # 确认从未落盘，后续 LSN 从 1 开始
    assert client.get("/state").json()["durable_lsn"] == 0
    r = _append(client, 0, {"cfg": "good"}, pub_id=78)
    assert r.status_code == 201
    assert r.json()["entry"]["lsn"] == 1


def test_withdrawn_append_still_rejected_after_takeover(client):
    """接管换任期后，已撤回的同号追加照样拒绝。"""
    _withdraw(client, 5)
    client.post("/takeover", json={"term": 0})  # term -> 1
    assert client.get("/state").json()["current_term"] == 1

    r = _append(client, 1, {"cfg": "after-takeover"}, pub_id=5)
    assert r.status_code == 410
    assert r.json()["detail"]["error"] == "pub_withdrawn"

    # 新任期的其他发布号正常写，撤回没占 LSN
    r = _append(client, 1, {"cfg": "new"}, pub_id=6)
    assert r.status_code == 201
    assert r.json()["entry"]["lsn"] == 1


# ----------------------------------------------------------- 已落盘：撤回保留记录
def test_withdraw_after_durable_returns_original_lsn_and_keeps_record(client):
    r = _append(client, 0, {"cfg": "v1"}, pub_id=3)
    assert r.status_code == 201
    assert r.json()["entry"]["lsn"] == 1

    r = _withdraw(client, 3)
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "already_durable"
    assert body["original_lsn"] == 1
    assert body["entry"]["payload"] == {"cfg": "v1"}
    assert body["entry"]["pub_id"] == 3
    # 记录保留，WAL 仍可读回，撤回号没有被写进撤回集合
    assert client.get("/state").json()["durable_lsn"] == 1
    assert client.get("/log/pub/3").json()["status"] == "durable"
    entries = client.get("/log").json()["entries"]
    assert [e["pub_id"] for e in entries] == [3]


def test_withdraw_during_pre_ack_pause_reports_durable_with_original_lsn(client):
    """回执还没发，但 fsync 已完成：撤回必须告知已落盘。"""
    main = client._main_module
    client.post("/fault/arm", json={"stage": "pre_ack"})
    box = {}

    def unacked_write():
        box["resp"] = _append(client, 0, {"k": "unacked"}, pub_id=11)

    t = threading.Thread(target=unacked_write)
    t.start()
    _wait_until(lambda: main.faults.status()["gates"]["pre_ack"]["waiters"] == 1)
    assert client.get("/state").json()["durable_lsn"] == 1

    r = _withdraw(client, 11)
    assert r.json()["status"] == "already_durable"
    assert r.json()["original_lsn"] == 1

    client.post("/fault/release", json={"stage": "pre_ack"})
    t.join(timeout=5)
    assert box["resp"].status_code == 201  # 原请求随后正常拿到回执
    assert client.get("/state").json()["durable_lsn"] == 1


# ----------------------------------------------------------- 幂等重试与内容冲突
def test_same_pub_retry_same_payload_returns_original_lsn(client):
    r1 = _append(client, 0, {"cfg": "v1"}, pub_id=20)
    assert r1.status_code == 201
    lsn1 = r1.json()["entry"]["lsn"]

    r2 = _append(client, 0, {"cfg": "v1"}, pub_id=20)
    assert r2.status_code == 200  # 幂等重放用 200，区别于新建 201
    body = r2.json()
    assert body["status"] == "idempotent_replay"
    assert body["entry"]["lsn"] == lsn1
    # 没有新增 WAL 帧
    assert client.get("/state").json()["durable_lsn"] == 1


def test_same_pub_retry_different_payload_conflicts(client):
    _append(client, 0, {"cfg": "v1"}, pub_id=21)
    r = _append(client, 0, {"cfg": "v2-tampered"}, pub_id=21)
    assert r.status_code == 409
    detail = r.json()["detail"]
    assert detail["error"] == "pub_conflict"
    assert detail["original_lsn"] == 1
    assert detail["original_entry"]["payload"] == {"cfg": "v1"}
    # 原记录保留，没有新增
    assert client.get("/state").json()["durable_lsn"] == 1
    entries = client.get("/log").json()["entries"]
    assert entries[0]["payload"] == {"cfg": "v1"}


def test_pub_id_dedup_works_concurrently(client):
    """并发同号同内容：恰好一条落盘，其余全部幂等返回同一 LSN。"""
    results = []
    lock = threading.Lock()

    def worker():
        r = _append(client, 0, {"cfg": "same"}, pub_id=30)
        with lock:
            results.append((r.status_code, r.json()["entry"]["lsn"]))

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)

    assert len(results) == 8
    assert sorted(code for code, _ in results) == [200] * 7 + [201]
    assert {lsn for _, lsn in results} == {1}
    assert client.get("/state").json()["durable_lsn"] == 1


# ----------------------------------------------------------- 重启持久化
def test_restart_preserves_withdrawn_set_and_idempotency(tmp_path):
    data_dir = tmp_path / "data"
    c, main = _make_client(data_dir)
    with c:
        _append(c, 0, {"cfg": "keep"}, pub_id=1)       # LSN 1 落盘
        _withdraw(c, 2)                                  # 撤回但从未落盘
        assert c.get("/state").json()["durable_lsn"] == 1
    main.store.close()

    c2, main2 = _make_client(data_dir)
    with c2:
        # 撤回号仍生效
        r = _append(c2, 0, {"cfg": "late"}, pub_id=2)
        assert r.status_code == 410
        # 再撤回还是 repeated
        assert _withdraw(c2, 2).json()["status"] == "repeated"

        # 已落盘的同号同内容重试 -> 原 LSN；不同内容 -> 冲突
        r = _append(c2, 0, {"cfg": "keep"}, pub_id=1)
        assert r.status_code == 200
        assert r.json()["entry"]["lsn"] == 1
        assert _append(c2, 0, {"cfg": "changed"}, pub_id=1).status_code == 409

        # 新发布号继续写，LSN 接续
        r = _append(c2, 0, {"cfg": "new"}, pub_id=3)
        assert r.status_code == 201
        assert r.json()["entry"]["lsn"] == 2
    main2.store.close()


# ----------------------------------------------------------- 向后兼容
def test_requests_without_pub_id_keep_legacy_behavior(client):
    r1 = client.post("/log", json={"term": 0, "payload": {"k": "a"}})
    r2 = client.post("/log", json={"term": 0, "payload": {"k": "b"}})
    assert r1.status_code == 201 and r2.status_code == 201
    entries = client.get("/log").json()["entries"]
    assert [e["pub_id"] for e in entries] == [None, None]
    # 撤回接口不影响无号请求的路径
    assert client.get("/state").json()["durable_lsn"] == 2


def test_legacy_wal_frame_without_pub_id_replays(tmp_path):
    """旧版本写出的 WAL 帧（无 pub_id 字段）与旧 state.json 必须能直接启动。"""
    import json as _json

    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True)

    # 手工构造一帧旧格式记录（字段集与 LogEntry 去掉 pub_id 后一致）
    legacy = {"index": 1, "term": 0, "payload": {"old": True}, "lsn": 1}
    body = _json.dumps(legacy, ensure_ascii=False).encode("utf-8")
    frame = b"WAL1" + len(body).to_bytes(4, "big") + body
    (data_dir / "wal.log").write_bytes(frame)
    # 旧版 state.json 不含 withdrawn_pub_ids
    (data_dir / "state.json").write_text(
        _json.dumps({"current_term": 0, "handoffs": []}), encoding="utf-8"
    )

    c, main = _make_client(data_dir)
    with c:
        entries = c.get("/log").json()["entries"]
        assert len(entries) == 1
        assert entries[0]["pub_id"] is None
        assert entries[0]["payload"] == {"old": True}
        # 新请求（含带号请求）照常工作
        r = _append(c, 0, {"new": True}, pub_id=1)
        assert r.status_code == 201
        assert r.json()["entry"]["lsn"] == 2
    main.store.close()
