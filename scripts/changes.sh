#!/usr/bin/env bash
# Apply a fixed sequence of changes to the development database.
# Useful for checking pgcurrent's output against known input.
#
# Usage: make changes      (PAUSE=<seconds> sets the delay between groups)
set -euo pipefail
cd "$(dirname "$0")/.."

q() {
  printf '\n>>> %s\n' "$1"
  docker compose exec -T postgres psql -U postgres -d app -qc "$2"
  sleep "${PAUSE:-2}"
}

q "1. insert"                   "INSERT INTO orders (user_id, item, amount) VALUES ('alice', 'Pen', 2.00);"
q "2. insert"                   "INSERT INTO orders (user_id, item, amount) VALUES ('bob', 'Notebook', 4.50);"
q "3. update"                   "UPDATE orders SET status = 'shipped', updated_at = now() WHERE id = 1;"
q "4. delete"                   "DELETE FROM orders WHERE item = 'Pen';"
q "5. transaction (3 changes)"  "BEGIN; INSERT INTO orders (user_id, item, amount) VALUES ('alice', 'Mouse', 25.00); UPDATE orders SET status = 'delivered' WHERE id = 2; DELETE FROM orders WHERE item = 'Notebook'; COMMIT;"
q "6. rolled-back transaction"  "BEGIN; INSERT INTO orders (user_id, item, amount) VALUES ('bob', 'Ghost item', 1.00); ROLLBACK;"
q "7. multi-row update"         "UPDATE orders SET updated_at = now() WHERE user_id = 'alice';"
q "8. jsonb with a large number" "INSERT INTO orders (user_id, item, amount, meta) VALUES ('carol', 'Gift card', 50.00, '{\"ref\": 9007199254740993, \"price\": 1.10}');"

printf '\nReplication slots:\n'
docker compose exec -T postgres psql -U postgres -d app -c "SELECT slot_name, temporary, active FROM pg_replication_slots;"
