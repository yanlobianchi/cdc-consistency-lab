#!/usr/bin/env bash
# End-to-end demo: out-of-order events, a lost event, and reconciliation through Debezium signals.
set -euo pipefail
cd "$(dirname "$0")/.."

legacy() { docker compose exec -T legacy psql -U postgres -d "$1" -qAt -c "$2"; }
target() { docker compose exec -T target psql -U postgres -d target -qAt -c "$1"; }
step()   { printf '\n== %s\n' "$*"; }

wait_for() { # wait_for "<description>" "<sql on target>" "<expected>"
  for _ in $(seq 1 60); do
    [ "$(target "$2")" = "$3" ] && { echo "ok: $1"; return; }
    sleep 2
  done
  echo "timeout: $1 (got '$(target "$2")', expected '$3')"; exit 1
}

step "Starting the stack"
docker compose up -d --wait legacy target kafka
docker compose up -d connect app
until curl -fsS localhost:8083/connectors >/dev/null 2>&1; do sleep 2; done
./connectors/register.sh

step "A claim arrives before its batch (they are different tables, so Kafka gives no order between them)"
legacy legacy_a "INSERT INTO claim (id, insurer, batch_number, patient, amount) VALUES (10, 'ACME', 'B-1', 'Ana', 100.00)"
wait_for "claim is parked in pending_claim" "SELECT count(*) FROM pending_claim" "1"

step "The batch arrives and releases the waiting claim"
legacy legacy_a "INSERT INTO batch (id, insurer, number) VALUES (1, 'ACME', 'B-1')"
legacy legacy_a "INSERT INTO claim_item (id, claim_id, description, amount) VALUES (100, 10, 'X-ray', 40.00)"
wait_for "claim written with a real FK to its batch" "SELECT count(*) FROM claim" "1"
wait_for "waiting area is empty" "SELECT count(*) FROM pending_claim" "0"

step "Tenant B uses the same legacy ids without clashing"
legacy legacy_b "INSERT INTO batch (id, insurer, number) VALUES (1, 'ACME', 'B-1')"
legacy legacy_b "INSERT INTO claim (id, insurer, batch_number, patient, amount) VALUES (10, 'ACME', 'B-1', 'Bia', 50.00)"
wait_for "two tenants, two claims" "SELECT count(*) FROM claim" "2"

step "Simulating a lost event: the claim row disappears from the target, its item stays orphaned"
target "DELETE FROM claim WHERE tenant_id = 'tenant_a' AND legacy_id = 10"
target "SELECT tenant_id, legacy_id, claim_legacy_id FROM claim_item WHERE tenant_id = 'tenant_a'"

step "Reconciler finds the orphan and inserts a signal; Debezium runs an incremental snapshot of that claim"
docker compose run --rm app reconcile
wait_for "claim restored by the snapshot" "SELECT count(*) FROM claim" "2"

step "Final state"
target "SELECT c.tenant_id, c.legacy_id, c.patient, c.amount, b.number FROM claim c JOIN batch b ON b.id = c.batch_id ORDER BY 1, 2"
echo
echo "Done. Stop with: docker compose down -v"
