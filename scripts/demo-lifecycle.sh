#!/usr/bin/env bash
# Day 4 demo: create -> confirm -> ship one order, try an invalid move, then print the consumer projection.
# Usage: bash scripts/demo-lifecycle.sh [orderId]
set -euo pipefail

API="${API_URL:-http://localhost:8080}"
ID="${1:-lifecycle-$(date +%s)}"
JSON="Content-Type: application/json"

status() {
  curl -s -w "  -> HTTP %{http_code}\n" -X PATCH "$API/api/orders/$ID/status" -H "$JSON" -d "{\"status\":\"$1\"}"
}

echo "== create $ID"
curl -s -w "  -> HTTP %{http_code}\n" -X POST "$API/api/createOrder" -H "$JSON" \
  -d "{\"orderId\":\"$ID\",\"productName\":\"Laptop\",\"price\":999.99}"

echo "== invalid: CREATED -> SHIPPED (expect 409)"
status SHIPPED

echo "== confirm";  status CONFIRMED
echo "== ship";     status SHIPPED

echo "== invalid: SHIPPED -> CANCELLED (expect 409)"
status CANCELLED

echo "== waiting for the consumer"
sleep 3

docker exec kafka-postgres psql -U postgres -d processing_db \
  -c "select order_id, status, last_version, updated_at from order_projection where order_id = '$ID';"