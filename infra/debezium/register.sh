#!/usr/bin/env bash
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://connect:8083}"
CONFIG_PATH="${CONFIG_PATH:-/config/register-connector.json}"

echo "Waiting for Debezium Connect at ${CONNECT_URL}..."
for i in $(seq 1 60); do
  if curl -fsS "${CONNECT_URL}/connectors" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

python3 - "${CONNECT_URL}" "${CONFIG_PATH}" <<'PY'
import json
import os
import sys
import urllib.request

connect_url = sys.argv[1].rstrip("/")
config_path = sys.argv[2]

with open(config_path, "r", encoding="utf-8") as fh:
    raw = fh.read()
raw = raw.replace("${CDC_PASSWORD}", os.environ["CDC_PASSWORD"])
payload = json.loads(raw)
name = payload["name"]
config = payload["config"]

req = urllib.request.Request(
    f"{connect_url}/connectors/{name}/config",
    data=json.dumps(config).encode("utf-8"),
    headers={"Content-Type": "application/json"},
    method="PUT",
)
with urllib.request.urlopen(req, timeout=20) as resp:
    body = resp.read().decode("utf-8")
    print(f"Registered connector {name}: status={resp.status} body={body[:300]}")
PY

