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
| 追加可带发布号，落盘前可按号撤回 | `POST /log` 可选 `pub_id`；`POST /log/withdraw {"pub_id":N}` 撤回，撤回不占 LSN |
| 撤回可先于追加、也可撤回落盘前挂起的追加 | 撤回号先固化；挂在 `pre_fsync` 的同号请求被直接取消，放行后收 `410` |
| 撤回后迟到/重发/接管后的同号追加一律拒绝 | 撤回号持久化在 `state.json`，追加入口、进锁前双检，`410 pub_withdrawn` |
| 已落盘（含未回执）的撤回告知原 LSN 并保留记录 | 撤回命中 pub 索引时返回 `already_durable` + `original_lsn`，不删 WAL |
| 有效任期同号重试：同内容幂等、异内容冲突 | 同 payload 返回 `200 idempotent_replay` 与原 LSN；异 payload 返回 `409 pub_conflict` |
| 重启后撤回/幂等结果不变，旧数据卷与无号请求照常 | WAL 重放重建 pub 索引；旧帧无 `pub_id` 字段默认 `None`；旧 state 缺字段默认空 |

## 目录结构

```
app/
  main.py       FastAPI 路由与接管/追加/撤回协议
  storage.py    WAL 帧读写、崩溃截断、state.json 原子持久化、pub_id 索引
  faults.py     两阶段故障门控（pre_fsync / pre_ack），支持按发布号取消挂起请求
tests/          31 个 pytest 用例（18 接管 + 13 撤回）
scripts/demo.sh 端到端演练脚本（含撤回全流程）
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

- `wal.log`：长度前缀帧 `MAGIC(4B)|len(4B)|JSON payload`，每条记录写完即 `fsync`；帧内新增可选 `pub_id` 字段，旧帧没有该字段时按 `null` 处理
- `state.json`：当前任期 + 历次交接 + 已撤回发布号列表（`withdrawn_pub_ids`），临时文件 + `os.replace` 原子替换；旧版文件缺该字段时按空列表处理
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

请求体：`{"term": <主机持有任期>, "payload": {...}, "pub_id": <可选非负整数>}`

- 成功 `201`：`{"status":"acked","entry":{"index","lsn","term","payload","pub_id"},...}`
- 任期失效 `409`：响应体 `detail` 带 `current_term`、`supplied_term`、`durable_lsn`
- 回执前发生接管的 `409` 额外带 `entry`（记录已落盘，调用方应读回去重，不能盲重试）

携带 `pub_id` 时的发布号语义：

| 情形 | 状态码 | 响应 |
| --- | --- | --- |
| 该号已撤回（含接管后、迟到、重发） | `410` | `detail.error = pub_withdrawn`，永不落盘 |
| 该号已落盘、payload 相同（幂等重试） | `200` | `status=idempotent_replay`，回原 LSN，不新增 WAL |
| 该号已落盘、payload 不同 | `409` | `detail.error = pub_conflict`，带 `original_lsn` 与原记录 |
| 不带 `pub_id` | 与旧版完全一致 | 不参与撤回/去重 |

### 按发布号撤回 `POST /log/withdraw`

请求体：`{"pub_id": <非负整数>}`。撤回与任期无关，HTTP 统一 `200`，用 `status` 区分：

- `withdrawn`：首次撤回成功，撤回号原子固化到 `state.json`，**不产生 WAL 帧、不占 LSN**；
  若同号追加正挂在 `pre_fsync`，会被一并取消（`cancelled_inflight` 回带请求 ID），其放行后收到 `410`
- `repeated`：该号之前已撤回且从未落盘，幂等应答
- `already_durable`：变更已落盘（哪怕回执还没发），记录保留，回带 `original_lsn` 与原 `entry`

```bash
# 撤回可以先于追加到达
curl -XPOST localhost:8000/log/withdraw -H 'Content-Type: application/json' -d '{"pub_id":1001}'
# 之后任何同号追加都得到 410
curl -XPOST localhost:8000/log -H 'Content-Type: application/json' \
  -d '{"term":0,"payload":{"cfg":"late"},"pub_id":1001}'
```

### 发布号状态查询 `GET /log/pub/{pub_id}`

返回 `durable`（带 `lsn` 与记录）、`withdrawn` 或 `unknown`，供排障与演示核对。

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
6. **撤回不占 LSN**：撤回只写 `state.json` 的 `withdrawn_pub_ids`（原子替换 + fsync），不追加 WAL 帧；pub_id → LSN 索引是纯内存态，启动时由 WAL 重放重建，与撤回集合天然互斥。
7. **撤回与追加线性化**：追加在入口、挂起放行后、进锁后三处检查撤回集合；撤回先取消 `pre_fsync` 挂起请求再固化撤回号，保证"撤回先到/后到、接管前后"结果一致。全局门（`/fault/arm`）中的请求不按 ID 取消，但进临界区前的双检同样拦住，不会落盘。
8. **向后兼容**：无 `pub_id` 的请求路径与旧版逐行一致；旧 WAL 帧反序列化时 `pub_id` 缺省为 `None`，旧 `state.json` 缺 `withdrawn_pub_ids` 时按空列表加载，已有数据卷可直接挂载启动。

## 本地自测（不用 Docker）

```bash
pip install -r requirements.txt pytest httpx
python3 -m pytest tests/ -v
```

## 已知边界（演练范围外）

- 单进程内存态，不模拟多节点网络分区/脑裂，仅靠任期号体现租约语义；
- 无真实备库回放线程，`replay` 数据在接管响应中直接给出、也可用 `GET /log` 拉取；
- 不做日志压缩/快照，WAL 无限增长，适合演练不适合长期运行；
- 撤回是"落盘前撤销"语义：已 fsync 的记录不可物理删除（WAL 仅追加），撤回只会告知 `already_durable` 并保留记录；
- 撤回不校验任期（配置脚本可在主库失联、备库接管前后随时发起），幂等且无副作用；pub_id 去重以单存储实例为界，不跨集群。
