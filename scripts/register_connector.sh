#!/usr/bin/env bash
# Register the Debezium PostgreSQL connector with Kafka Connect.
#
# Prereqs: docker compose up -d postgres kafka connect
#   and the services are healthy.
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
CONNECTOR_FILE="${1:-debezium/connectors/postgres-retail.json}"
CONNECTOR_NAME="retailsync-postgres"

echo "Waiting for Kafka Connect at ${CONNECT_URL}..."
for i in $(seq 1 60); do
  if curl -sf "${CONNECT_URL}/" >/dev/null 2>&1; then
    echo "Kafka Connect is up."
    break
  fi
  sleep 2
done

# Delete existing connector if present (idempotent re-registration).
if curl -sf "${CONNECT_URL}/connectors/${CONNECTOR_NAME}" >/dev/null 2>&1; then
  echo "Connector ${CONNECTOR_NAME} already exists — deleting first."
  curl -s -X DELETE "${CONNECT_URL}/connectors/${CONNECTOR_NAME}" >/dev/null
  sleep 2
fi

echo "Registering connector from ${CONNECTOR_FILE}..."
response=$(curl -s -w "\n%{http_code}" -X POST "${CONNECT_URL}/connectors" \
  -H 'Content-Type: application/json' \
  --data @"${CONNECTOR_FILE}")

http_code="${response##*$'\n'}"
body="${response%$'\n'*}"

if [[ "${http_code}" == "201" || "${http_code}" == "200" ]]; then
  echo "Connector ${CONNECTOR_NAME} registered successfully."
else
  echo "Failed to register connector (HTTP ${http_code}):"
  echo "${body}" | python -m json.tool 2>/dev/null || echo "${body}"
  exit 1
fi

echo "Connector status:"
curl -s "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" | python -m json.tool 2>/dev/null || true
