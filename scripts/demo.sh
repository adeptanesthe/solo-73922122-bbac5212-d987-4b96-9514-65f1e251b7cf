#!/usr/bin/env bash
# 演示脚本: 与 README 的 /docs 步骤一致。
# 用 Docker Compose 起两个进程(8000 / 8001)共用同一个账本, 重放:
#   并发撞单(卖出 vs 转仓)、两笔转仓同时申报、核对期间转入方卖出。
# 用法: ./scripts/demo.sh [BASE_1] [BASE_2]
#   默认 http://localhost:8000 http://localhost:8001
set -euo pipefail
BASE1="${1:-http://localhost:8000}"
BASE2="${2:-http://localhost:8001}"

pp() { python3 -m json.tool 2>/dev/null || cat; }
step() { printf '\n\033[1m== %s ==\033[0m\n' "$1"; }
# 并发发出两个 POST, 各自记录 HTTP 码与响应体
pair() {  # pair <name1> <url1> <body1> <name2> <url2> <body2>
  curl -s -o "/tmp/demo_$1.json" -w '%{http_code}' -X POST "$2" -H 'Content-Type: application/json' -d "$3" > "/tmp/demo_$1.code" &
  curl -s -o "/tmp/demo_$4.json" -w '%{http_code}' -X POST "$5" -H 'Content-Type: application/json' -d "$6" > "/tmp/demo_$4.code" &
  wait
  printf '%s -> HTTP %s\n' "$1" "$(cat "/tmp/demo_$1.code")"; pp < "/tmp/demo_$1.json"
  printf '%s -> HTTP %s\n' "$4" "$(cat "/tmp/demo_$4.code")"; pp < "/tmp/demo_$4.json"
}
lot() {
  curl -s -X POST "$1/accounts/$2/lots" -H 'Content-Type: application/json' \
    -d "{\"buy_date\":\"$3\",\"batch_no\":$4,\"qty\":$5,\"cost_cents\":$6}" >/dev/null
}
inflight() {  # 当前在途单号
  curl -s "$BASE1/transfers" | python3 -c \
    'import json,sys; ts=json.load(sys.stdin); print(next((t["transfer_id"] for t in ts if t["status"]=="IN_FLIGHT"), ""))'
}

step "0. 两个进程都在读同一个账本"
curl -s -o /dev/null -w 'api-1 /docs: HTTP %{http_code}\n' "$BASE1/docs"
curl -s -o /dev/null -w 'api-2 /docs: HTTP %{http_code}\n' "$BASE2/docs"

step "1. 重置演示账本(可选, 默认不删任何数据; 需要重跑演示时设 DEMO_RESET=1)"
if [ "${DEMO_RESET:-0}" = "1" ]; then
  docker compose run --rm --no-deps --entrypoint sh api-1 -c 'rm -f /data/simu.db /data/simu.db-*'
  docker compose restart api-1 api-2 >/dev/null
  sleep 2
else
  echo "跳过重置(保留现有账本); 若账上已有持仓, 开账会叠加, 演示结果可能不同"
fi

step "2. 开账: A 只有 100 股; B 先有 50 股(用于核对期间卖出演示)"
lot "$BASE1" A 2024-01-05 1 100 1000
lot "$BASE1" B 2023-12-20 1 50 1500

step "3. 撞单: 进程1 卖 60 股, 进程2 同时申请转仓 60 股(账上只有 100 股)"
pair sell "$BASE1/accounts/A/sells" '{"qty":60}' transfer "$BASE2/transfers" \
  '{"from_account":"A","to_account":"B","qty":60}'
curl -s "$BASE2/accounts/A/position" | pp
echo "-> 只有一笔按 100 股受理, 另一笔 409; 可用股数不会变成负数"

step "4. 两笔转仓同时申报: 进程1 与进程2 各报一笔(股数够用, 也只挂一笔在途)"
# 先撤销撞单演示留下的在途单(若有), 并补足 A 到 100 股, 让两笔都不缺股
tid=$(inflight); [ -n "$tid" ] && curl -s -X POST "$BASE2/transfers/$tid/receipt" \
  -H 'Content-Type: application/json' -d '{"received_qty":0}' >/dev/null
avail=$(curl -s "$BASE1/accounts/A/position" | python3 -c 'import json,sys; print(json.load(sys.stdin)["total_available"])')
if [ "$avail" -lt 50 ]; then lot "$BASE1" A 2024-03-01 1 "$((50 - avail))" 1000; fi
pair t1 "$BASE1/transfers" '{"from_account":"A","to_account":"B","qty":50}' t2 "$BASE2/transfers" \
  '{"from_account":"A","to_account":"B","qty":50}'
curl -s "$BASE1/transfers" | pp
echo "-> 两笔同时到达也只受理一笔, 另一笔 409"

step "5. 核对期间转入方仍可卖出已到账股份: 进程1 发起核对(耗时 2 秒), 进程2 同时卖 B 的 50 股"
tid=$(inflight)
if [ -z "$tid" ]; then echo "没有在途单, 跳过"; exit 0; fi
curl -s -X POST "$BASE1/transfers/$tid/check" -H 'Content-Type: application/json' \
  -d '{"hold_ms":2000}' > /tmp/demo_check.json &
check_pid=$!
sleep 0.3
start=$(date +%s%N)
sell2=$(curl -s -o /tmp/demo_bsell.json -w '%{http_code}' -X POST "$BASE2/accounts/B/sells" \
  -H 'Content-Type: application/json' -d '{"qty":50}')
elapsed_ms=$(( ( $(date +%s%N) - start ) / 1000000 ))
wait $check_pid
printf '核对期间 B 卖出 50 -> HTTP %s(耗时 %s ms, 未被 2 秒核对阻塞)\n' "$sell2" "$elapsed_ms"
pp < /tmp/demo_bsell.json
pp < /tmp/demo_check.json

step "6. 核对后签收该在途单, 再查 A/B 持仓"
if [ -n "$tid" ]; then
  curl -s -X POST "$BASE2/transfers/$tid/receipt" -H 'Content-Type: application/json' -d '{"received_qty":50}' | pp
fi
curl -s "$BASE1/accounts/A/position" | pp
curl -s "$BASE2/accounts/B/position" | pp
