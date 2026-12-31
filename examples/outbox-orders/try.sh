#!/usr/bin/env bash
# Orders from several clients while each part stops, then the accounts: one receipt for each order, nothing without an order.
set -euo pipefail
cd "$(dirname "$0")"
sql() { docker compose exec -T database psql -XAt -U postgres postgres -c "$1"; }
said() { sort "$answers" | uniq -c | tr '\n' ' '; }

docker compose up -d --build --quiet-pull
for _ in $(seq 60); do ! curl -s -o /dev/null http://127.0.0.1:4567/orders/0 || break; sleep 0.5; done
curl -sS -o /dev/null http://127.0.0.1:4567/orders/0
before=$(sql 'SELECT count(*) FROM app.orders')
work=$(mktemp -d)
answers=$work/answers
trap 'touch "$work/stop"; wait; rm -r "$work"' EXIT

echo "Orders of 8 clients. Meanwhile: engine killed, worker killed, database killed, engine killed"
client() {
  until [ -e "$work/stop" ]; do
    curl -s -o /dev/null -w '%{http_code}\n' -d "product_id=1&email=client$1@example.com" http://127.0.0.1:4567/orders || true
    sleep 0.05
  done
}
for n in $(seq 8); do client "$n" >> "$answers" & done
for part in engine worker database engine; do
  sleep 1
  docker compose kill -s KILL "$part" 2> /dev/null
  sleep 0.5
  docker compose up -d "$part" 2> /dev/null
done
sleep 2
touch "$work/stop"
wait
echo "answers: $(said)"

# Three pens for eight clients: a refused order leaves no job.
seq 8 | xargs -P 8 -I{} curl -s -o /dev/null -w '%{http_code}\n' -d 'product_id=2&email=pen@example.com' http://127.0.0.1:4567/orders > "$answers"
echo "pens: $(said)"

for _ in $(seq 120); do
  [ "$(sql 'SELECT count(*) FROM app.orders LEFT JOIN app.receipts ON order_id = id WHERE order_id IS NULL')" != 0 ] || break
  sleep 0.5
done
sql "SELECT format('%s new orders, %s orders, %s receipts, %s rows in the outbox, %s executions', count(*) - $before, count(*),
  (SELECT count(*) FROM app.receipts), (SELECT count(*) FROM app.solid_engine_outbox), (SELECT count(*) FROM app.executions)) FROM app.orders"
wrong=$(sql "SELECT count(*) FROM app.orders o FULL JOIN app.receipts r ON r.order_id = o.id
  FULL JOIN (SELECT (convert_from(payload, 'UTF8')::json -> 'arguments' ->> 0)::bigint AS id FROM app.solid_engine_outbox) j ON j.id = o.id
  WHERE o.id IS NULL OR r.order_id IS NULL OR j.id IS NULL")
sold=$(sql "SELECT count(*) FROM app.products p WHERE p.id = 2 AND p.stock = 3 - (SELECT coalesce(sum(quantity), 0) FROM app.orders WHERE product_id = 2)")
[ "$wrong" = 0 ] && [ "$sold" = 1 ] && echo "ok" || { echo "WRONG: $wrong orders without their receipt or their job, or the reverse; stock right: $sold"; exit 1; }
