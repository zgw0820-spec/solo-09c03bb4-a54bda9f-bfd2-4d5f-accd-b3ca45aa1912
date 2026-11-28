#!/usr/bin/env bash
# 端到端接管演练：在 http://localhost:8000 上跑完整主备切换流程。
# 用法：先 docker compose up -d，再 ./scripts/demo.sh
set -euo pipefail

B="${BASE_URL:-http://localhost:8000}"
J='-sS -H Content-Type:application/json'

say() { printf '\n\033[1;36m== %s ==\033[0m\n' "$*"; }
code() { curl -sS -o /tmp/demo-body.json -w '%{http_code}' "$@"; }

say "0. 初始状态"
curl $J "$B/health"; echo

say "1. 当前主机（term=0）追加两条日志"
curl $J -XPOST "$B/log" -d '{"term":0,"payload":{"seq":1}}'; echo
curl $J -XPOST "$B/log" -d '{"term":0,"payload":{"seq":2}}'; echo

say "2. 非当前任期（term=9）追加 -> 期望 409"
c=$(code $J -XPOST "$B/log" -d '{"term":9,"payload":{"x":1}}')
echo "HTTP $c"; cat /tmp/demo-body.json; echo
[ "$c" = "409" ]

say "3. 故障注入 A：落盘前暂停（X-Fault-Pause: pre_fsync），后台挂起"
curl $J -XPOST "$B/log" \
  -H 'X-Fault-Pause: pre_fsync' -H 'X-Fault-Id: demo-fsync' \
  -d '{"term":0,"payload":{"k":"stuck-before-fsync"}}' > /tmp/demo-fsync.json &
FSYNC_PID=$!
sleep 1
curl -sS "$B/fault"; echo
echo "durable_lsn 仍为 2：$(curl -sS "$B/state" | python3 -c 'import sys,json;print(json.load(sys.stdin)["durable_lsn"])')"

say "4. 备库按看到的 term=0 申请接管（旧写挂在落盘前，不能拖住接管）"
curl $J -XPOST "$B/takeover" -d '{"term":0,"candidate":"standby-1"}' | python3 -m json.tool

say "5. 放行落盘前挂起的旧写 -> 期望 409，且未进入 WAL"
curl $J -XPOST "$B/fault/requests/demo-fsync/release" > /dev/null
wait "$FSYNC_PID" || true
cat /tmp/demo-fsync.json; echo
echo "WAL 记录数仍为 2：$(curl -sS "$B/state" | python3 -c 'import sys,json;print(json.load(sys.stdin)["durable_lsn"])')"

say "6. 故障注入 B：全局关闭回执前门，新主机（term=1）写一条已落盘但没回执的记录"
curl $J -XPOST "$B/fault/arm" -d '{"stage":"pre_ack"}' > /dev/null
curl $J -XPOST "$B/log" -d '{"term":1,"payload":{"k":"durable-but-unacked"}}' > /tmp/demo-ack.json &
ACK_PID=$!
sleep 1
echo "记录已 fsync，durable_lsn=3：$(curl -sS "$B/state" | python3 -c 'import sys,json;print(json.load(sys.stdin)["durable_lsn"])')"

say "7. 备库按 term=1 接管：截止位置 cutoff_lsn 必须=3（含未回执记录）"
curl $J -XPOST "$B/takeover" -d '{"term":1,"candidate":"standby-2"}' | python3 -m json.tool

say "8. 放行回执前门：调用方拿 409，但数据保留"
curl $J -XPOST "$B/fault/release" -d '{"stage":"pre_ack"}' > /dev/null
wait "$ACK_PID" || true
cat /tmp/demo-ack.json; echo

say "9. 备库按截止位置读回全部旧日志"
curl -sS "$B/log?from=1&to=3" | python3 -m json.tool

say "10. 新任期 term=2 继续写；旧 term=1 的写被拒"
curl $J -XPOST "$B/log" -d '{"term":2,"payload":{"k":"new-term-write"}}'; echo
c=$(code $J -XPOST "$B/log" -d '{"term":1,"payload":{"k":"stale"}}')
echo "旧任期追加 HTTP $c（期望409）"; [ "$c" = "409" ]

say "11. 历史交接位置不可变（两次 handoff 的 cutoff 分别是 2 和 3）"
curl -sS "$B/handoffs" | python3 -m json.tool

say "演练完成。可用 docker compose restart 后再查 /handoff/latest 验证重启恢复。"
