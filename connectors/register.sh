#!/usr/bin/env bash
# Registers one Debezium PostgreSQL connector per tenant (legacy database).
set -euo pipefail
CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"

register() {
  local tenant="$1" database="$2"
  curl -fsS -X PUT -H 'Content-Type: application/json' \
    "$CONNECT_URL/connectors/legacy-$tenant/config" -d @- <<JSON
{
  "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
  "plugin.name": "pgoutput",
  "database.hostname": "legacy",
  "database.port": "5432",
  "database.user": "postgres",
  "database.password": "postgres",
  "database.dbname": "$database",
  "topic.prefix": "$tenant",
  "slot.name": "$tenant",
  "publication.name": "dbz_$tenant",
  "publication.autocreate.mode": "filtered",
  "table.include.list": "public.batch,public.claim,public.claim_item,public.debezium_signal",
  "signal.data.collection": "public.debezium_signal",
  "decimal.handling.mode": "string",
  "key.converter": "org.apache.kafka.connect.json.JsonConverter",
  "key.converter.schemas.enable": "false",
  "value.converter": "org.apache.kafka.connect.json.JsonConverter",
  "value.converter.schemas.enable": "false"
}
JSON
  echo
}

register tenant_a legacy_a
register tenant_b legacy_b
