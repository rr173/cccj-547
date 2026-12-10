#!/usr/bin/env bash
# Local acceptance run: two real JetStream instances + access layer + two
# workload clients + one analyzer, all as local processes (no docker).
set -euo pipefail

SOLUTION_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
REPO_ROOT="$(cd "${SOLUTION_DIR}/.." && pwd)"
NATS_SERVER="${NATS_SERVER:-${REPO_ROOT}/.tools/nats-server/nats-server-v2.10.26-linux-amd64/nats-server}"
PYTHON="${PYTHON:-${REPO_ROOT}/.venv/bin/python}"
RUN_DIR="${RUN_DIR:-${SOLUTION_DIR}/run}"
CONFIG_DIR="${RUN_DIR}/config"

export PYTHONPATH="${SOLUTION_DIR}:${REPO_ROOT}/nats/src"
export ACCESS_URL="http://127.0.0.1:8080"

rm -rf "${RUN_DIR}"
mkdir -p "${RUN_DIR}" "${CONFIG_DIR}" "${RUN_DIR}/jetstream-source" "${RUN_DIR}/jetstream-target"
cp "${SOLUTION_DIR}/deploy/config/routing.local.json" "${CONFIG_DIR}/routing.json"

# Run everything from a neutral working directory so that `import nats`
# resolves to the real nats-py package on PYTHONPATH (the repository root
# contains a same-named directory that would otherwise shadow it).
cd "${RUN_DIR}"

PIDS=()
cleanup() {
  for pid in "${PIDS[@]:-}"; do
    [[ -n "${pid}" ]] && kill "${pid}" 2>/dev/null || true
  done
  wait 2>/dev/null || true
}
trap cleanup EXIT

echo "== starting source (4222) and target (4223) JetStream instances =="
"${NATS_SERVER}" -js -p 4222 -sd "${RUN_DIR}/jetstream-source" >"${RUN_DIR}/nats-source.log" 2>&1 &
PIDS+=($!)
SOURCE_PID=$!
echo "${SOURCE_PID}" > "${RUN_DIR}/nats-source.pid"
"${NATS_SERVER}" -js -p 4223 -sd "${RUN_DIR}/jetstream-target" >"${RUN_DIR}/nats-target.log" 2>&1 &
PIDS+=($!)

sleep 1.5

echo "== starting access layer =="
"${PYTHON}" -m calib_access --config "${CONFIG_DIR}/routing.json" --port 8080 >"${RUN_DIR}/access.log" 2>&1 &
PIDS+=($!)

echo "== starting workload clients and analyzer =="
ACCESS_URL="${ACCESS_URL}" SITE=site-a KEYS=probe-1,probe-2,probe-3,probe-4,probe-5,probe-8,probe-9 \
  RATE_PER_SEC=6 CLIENT_ID=client-a \
  LOG_FILE="${RUN_DIR}/client-a.jsonl" EXPECTED_FILE="${RUN_DIR}/expected-site-a.json" \
  "${PYTHON}" "${SOLUTION_DIR}/clients/workload.py" >"${RUN_DIR}/client-a.log" 2>&1 &
PIDS+=($!)
CLIENT_A_PID=$!

ACCESS_URL="${ACCESS_URL}" SITE=site-b KEYS=probe-1,probe-2,probe-3,probe-7,probe-8 \
  RATE_PER_SEC=6 CLIENT_ID=client-b \
  LOG_FILE="${RUN_DIR}/client-b.jsonl" EXPECTED_FILE="${RUN_DIR}/expected-site-b.json" \
  "${PYTHON}" "${SOLUTION_DIR}/clients/workload.py" >"${RUN_DIR}/client-b.log" 2>&1 &
PIDS+=($!)
CLIENT_B_PID=$!

ACCESS_URL="${ACCESS_URL}" SITE=site-a OFFLINE_AFTER_SEC=6 OFFLINE_FOR_SEC=22 \
  LOG_FILE="${RUN_DIR}/analyzer.jsonl" CURSOR_FILE="${RUN_DIR}/analyzer.cursor" \
  "${PYTHON}" "${SOLUTION_DIR}/clients/analyzer.py" >"${RUN_DIR}/analyzer.log" 2>&1 &
PIDS+=($!)
ANALYZER_PID=$!

echo "== running orchestrator =="
set +e
"${PYTHON}" "${SOLUTION_DIR}/tests/acceptance/orchestrate.py" \
  --access-url "${ACCESS_URL}" \
  --source-servers nats://127.0.0.1:4222 \
  --target-servers nats://127.0.0.1:4223 \
  --run-dir "${RUN_DIR}" \
  --source-stop-cmd "kill ${SOURCE_PID}" \
  --clients-stop-cmd "kill ${CLIENT_A_PID} ${CLIENT_B_PID}" \
  --analyzer-stop-cmd "kill ${ANALYZER_PID}" \
  >"${RUN_DIR}/orchestrator.log" 2>&1
RC=$?
set -e

tail -n 40 "${RUN_DIR}/orchestrator.log"
echo "orchestrator exit code: ${RC} (logs in ${RUN_DIR})"
exit "${RC}"
