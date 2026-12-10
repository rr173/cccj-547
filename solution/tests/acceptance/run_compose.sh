#!/usr/bin/env bash
# Compose-based acceptance run: source/target JetStream containers, access
# layer, two workload clients and the analyzer; orchestrated from the host.
set -euo pipefail

SOLUTION_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
REPO_ROOT="$(cd "${SOLUTION_DIR}/.." && pwd)"
DEPLOY_DIR="${SOLUTION_DIR}/deploy"
RUN_DIR="${DEPLOY_DIR}/run"
COMPOSE=(docker compose -f "${DEPLOY_DIR}/docker-compose.yml")
PYTHON="${PYTHON:-${REPO_ROOT}/.venv/bin/python}"

export PYTHONPATH="${SOLUTION_DIR}:${REPO_ROOT}/nats/src"

rm -rf "${RUN_DIR}"
mkdir -p "${RUN_DIR}/config"
cp "${DEPLOY_DIR}/config/routing.json" "${RUN_DIR}/config/routing.json"

cleanup() {
  "${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "== building and starting containers =="
"${COMPOSE[@]}" up -d --build

echo "== running orchestrator from the host =="
set +e
"${PYTHON}" "${SOLUTION_DIR}/tests/acceptance/orchestrate.py" \
  --access-url "http://127.0.0.1:8080" \
  --source-servers nats://127.0.0.1:4222 \
  --target-servers nats://127.0.0.1:4223 \
  --run-dir "${RUN_DIR}" \
  --source-stop-cmd "${COMPOSE[*]} stop nats-source" \
  --clients-stop-cmd "${COMPOSE[*]} stop client-a client-b" \
  --analyzer-stop-cmd "${COMPOSE[*]} stop analyzer"
RC=$?
set -e

echo "orchestrator exit code: ${RC} (artifacts in ${RUN_DIR})"
exit "${RC}"
