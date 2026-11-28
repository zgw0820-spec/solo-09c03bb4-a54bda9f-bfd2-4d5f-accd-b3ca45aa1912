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

say "12. 发布号撤回：撤回先于追加到达，迟到同号追加 -> 期望 410，且不占 LSN"
curl $J -XPOST "$B/log/withdraw" -d '{"pub_id":1001}' | python3 -m json.tool
lsn_before=$(curl -sS "$B/state" | python3 -c 'import sys,json;print(json.load(sys.stdin)["durable_lsn"])')
c=$(code $J -XPOST "$B/log" -d '{"term":2,"payload":{"cfg":"late"},"pub_id":1001}')
echo "迟到追加 HTTP $c（期望410）"; cat /tmp/demo-body.json; echo; [ "$c" = "410" ]
lsn_after=$(curl -sS "$B/state" | python3 -c 'import sys,json;print(json.load(sys.stdin)["durable_lsn"])')
echo "撤回不占 LSN：$lsn_before -> $lsn_after"; [ "$lsn_before" = "$lsn_after" ]

say "13. 撤回停在落盘前的挂起追加（pre_fsync）"
curl $J -XPOST "$B/log" \
  -H 'X-Fault-Pause: pre_fsync' -H 'X-Fault-Id: demo-withdraw' \
  -d '{"term":2,"payload":{"cfg":"wrong-version"},"pub_id":1002}' > /tmp/demo-wd.json &
WD_PID=$!
sleep 1
curl $J -XPOST "$B/log/withdraw" -d '{"pub_id":1002}' | python3 -m json.tool
wait "$WD_PID" || true
echo "被撤回的挂起追加回执："; cat /tmp/demo-wd.json; echo
echo "重发同号追加仍拒绝："
c=$(code $J -XPOST "$B/log" -d '{"term":2,"payload":{"cfg":"retry"},"pub_id":1002}')
echo "HTTP $c（期望410）"; [ "$c" = "410" ]

say "14. 已落盘的撤回：告知 already_durable 并回原 LSN，记录保留"
curl $J -XPOST "$B/log" -d '{"term":2,"payload":{"cfg":"v1"},"pub_id":1003}' > /dev/null
curl $J -XPOST "$B/log/withdraw" -d '{"pub_id":1003}' | python3 -m json.tool

say "15. 有效任期内同号重发：相同内容幂等返回原 LSN（200），不同内容冲突（409）"
c=$(code $J -XPOST "$B/log" -d '{"term":2,"payload":{"cfg":"v1"},"pub_id":1003}')
echo "相同内容重发 HTTP $c（期望200）"; cat /tmp/demo-body.json | python3 -m json.tool; [ "$c" = "200" ]
c=$(code $J -XPOST "$B/log" -d '{"term":2,"payload":{"cfg":"v2-tampered"},"pub_id":1003}')
echo "不同内容重发 HTTP $c（期望409）"; [ "$c" = "409" ]

say "16. 发布号状态查询"
curl -sS "$B/log/pub/1001"; echo
curl -sS "$B/log/pub/1003"; echo

say "演练完成。可用 docker compose restart 后再查 /handoff/latest 验证重启恢复；"
say "重启后 pub_id=1001 的追加仍会 410，pub_id=1003 同内容重试仍返回原 LSN。"
