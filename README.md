# 共享 WAL 主备接管演练（FastAPI）

模拟"主库失联后，备库依据共享预写日志（WAL）和任期（term/租约）完成本地接管"的演练服务。

## 协议语义与需求对照

| 需求 | 实现方式 |
| --- | --- |
| 只有当前主机（持有效任期）才能追加日志 | `POST /log` 校验 `term == current_term`，否则 `409 term_conflict` |
| 备库按看到的任期申请接管，任期已变报冲突 | `POST /takeover`：`term != current_term` 返回 `409`，并回带当前任期与最近交接 |
| 接管成功返回新任期和重放截止位置 | 任期 +1 并固化交接记录；`cutoff_lsn` = 接管瞬间全部 durable 记录 |
| 已落盘但没回执的记录也算在内 | 回执前暂停发生在 fsync 之后，记录已在 WAL 中，天然计入 `cutoff_lsn` |
| 停在落盘前的旧写不能拖住接管，放行后拒绝追加 | 挂起点在锁外、写 WAL 之前；接管不等待挂起写，放行后二次任期校验，拒绝且不落盘 |
| 备库可按截止位置读回旧日志，新任期继续写 | `GET /log?from=&to=` 闭区间读回；新任期追加 LSN 接续 |
| 后续追加不能改变交接位置 | 交接记录只追加、永不修改，`GET /handoffs` 可核对历次 cutoff |
| 重启后仍可查最近交接，并按当前任期继续写 | `state.json` 原子落盘 + WAL 帧重放；`GET /handoff/latest` 重启可查 |
| 可分别暂停落盘和回执的 API | `X-Fault-Pause` 单请求门控 + `/fault/arm`、`/fault/release` 全局门控 |

## 目录结构

```
app/
  main.py       FastAPI 路由与接管/追加协议
  storage.py    WAL 帧读写、崩溃截断、state.json 原子持久化
  faults.py     两阶段故障门控（pre_fsync / pre_ack）
tests/          15 个 pytest 用例
scripts/demo.sh 端到端演练脚本
Dockerfile / docker-compose.yml
```

## 用 Docker Compose 启动

```bash
docker compose up -d --build
docker compose ps
curl -s localhost:8000/health
./scripts/demo.sh           # 一键完整演练（需要本机有 curl/python3）
```

数据放在命名卷 `wal_data`（容器内 `/data`）：

- `wal.log`：长度前缀帧 `MAGIC(4B)|len(4B)|JSON payload`，每条记录写完即 `fsync`
- `state.json`：当前任期 + 历次交接，临时文件 + `os.replace` 原子替换
- `wal.log.tear`：重启时发现的尾部半帧（停在落盘前的写），隔离保存便于排查

重启验证：

```bash
docker compose restart
curl -s localhost:8000/handoff/latest
curl -s -XPOST localhost:8000/log -H 'Content-Type: application/json' \
  -d '{"term":<当前任期>,"payload":{"k":"after-restart"}}'
```

## API 一览

### 追加日志 `POST /log`

请求体：`{"term": <主机持有任期>, "payload": {...}}`

- 成功 `201`：`{"status":"acked","entry":{"index","lsn","term","payload"},...}`
- 任期失效 `409`：响应体 `detail` 带 `current_term`、`supplied_term`、`durable_lsn`
- 回执前发生接管的 `409` 额外带 `entry`（记录已落盘，调用方应读回去重，不能盲重试）

可选请求头（单请求故障注入）：

| 头 | 含义 |
| --- | --- |
| `X-Fault-Pause: pre_fsync` | 该请求在写 WAL/fsync 之前挂起，直到显式放行 |
| `X-Fault-Pause: pre_ack` | 该请求在 fsync 之后、发回执之前挂起 |
| `X-Fault-Id: <id>` | 挂起请求的自定义 ID，用于放行；不传则自动生成 |

### 接管 `POST /takeover`

请求体：`{"term": <备库看到的任期>, "candidate": "可选标识"}`

- 成功 `200`：`new_term`、`from_term`、`cutoff_lsn`、`replay`（截止位置内全部日志）
- 冲突 `409`：备库任期已过期，响应回带 `current_term` 与 `latest_handoff`

### 读取与状态

| 接口 | 说明 |
| --- | --- |
| `GET /log?from=1&to=N` | 按 LSN 闭区间读回已落盘日志（`to` 省略读到末尾） |
| `GET /handoff/latest` | 最近一次交接（新任期 + 重放截止位置），重启可查 |
| `GET /handoffs` | 全部交接记录（用于核对 cutoff 不可变） |
| `GET /state` | 当前任期、durable LSN、交接概览 |
| `GET /health` | 健康检查 + 状态摘要 |

### 故障注入（可分别暂停落盘与回执）

全局门控（影响之后所有 `/log` 请求）：

```bash
# 暂停"落盘"：所有追加停在写 WAL 之前
curl -XPOST localhost:8000/fault/arm    -H 'Content-Type: application/json' -d '{"stage":"pre_fsync"}'
curl -XPOST localhost:8000/fault/release -H 'Content-Type: application/json' -d '{"stage":"pre_fsync"}'

# 暂停"回执"：记录已 fsync，但客户端收不到响应
curl -XPOST localhost:8000/fault/arm    -H 'Content-Type: application/json' -d '{"stage":"pre_ack"}'
curl -XPOST localhost:8000/fault/release -H 'Content-Type: application/json' -d '{"stage":"pre_ack"}'

curl localhost:8000/fault            # 查看各门状态与等待者
curl -XPOST localhost:8000/fault/release-all   # 两阶段全部放行
```

单请求门控（只影响这一次追加）：

```bash
# 终端 A：挂起一条落盘前的写
curl -XPOST localhost:8000/log -H 'Content-Type: application/json' \
  -H 'X-Fault-Pause: pre_fsync' -H 'X-Fault-Id: w1' \
  -d '{"term":0,"payload":{"k":"x"}}'

# 终端 B：接管，然后放行
curl -XPOST localhost:8000/takeover -H 'Content-Type: application/json' -d '{"term":0}'
curl -XPOST localhost:8000/fault/requests/w1/release
# 终端 A 收到 409，且该记录从未进入 WAL
```

## 关键设计说明

1. **挂起都在锁外**：暂停点位于临界区（分配下标 + 帧写入 + fsync）之外，接管路径只需瞬时拿锁读状态，旧写挂起不会拖住接管。
2. **放行后双重任期校验**：落盘前挂起的写在放行后、进临界区前各校验一次任期；已变化则拒绝，永不写盘。
3. **durable 与 ack 解耦**：fsync 完成即推进 durable LSN；回执前挂起的记录对后续接管可见，避免"已落盘数据在交接时丢失"。
4. **崩溃恢复**：WAL 只承认完整帧，尾部半帧截断到 `wal.log.tear`；state 用原子替换，半写状态回退到初始任期而 WAL 仍完整。
5. **单进程模型**：门控与任期状态在进程内，因此 Compose 只起一个 uvicorn 单进程服务（未开多 worker）。

## 本地自测（不用 Docker）

```bash
pip install -r requirements.txt pytest httpx
python3 -m pytest tests/ -v
```

## 已知边界（演练范围外）

- 单进程内存态，不模拟多节点网络分区/脑裂，仅靠任期号体现租约语义；
- 无真实备库回放线程，`replay` 数据在接管响应中直接给出、也可用 `GET /log` 拉取；
- 不做日志压缩/快照，WAL 无限增长，适合演练不适合长期运行。
