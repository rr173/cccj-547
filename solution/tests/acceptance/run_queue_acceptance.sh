#!/usr/bin/env bash
# Full acceptance for the restartable field outgoing queue.
#
# Runs a real bundled nats-server (JetStream, file storage), creates the
# persistent FIELD_GATEWAY stream (subjects field.gateway.>, 5 s dedup window),
# drives the fieldqueue gateway subprocess through the exact acceptance
# scenarios (512 x 96 KiB two-source interleaved load, two frozen handover
# lists, reclaim under progress, ack-loss / dedup-window / SIGKILL restart,
# offline acceptance, crash storms, <= 12 MiB allocated disk) and writes
# queue_acceptance_report.json.
#
#   ./tests/acceptance/run_queue_acceptance.sh          # full spec load
#   SMOKE=1 ./tests/acceptance/run_queue_acceptance.sh  # fast development run
#   SAMPLES=128 VALUE_SIZE=16384 ./...                  # custom load
set -euo pipefail

SOLUTION_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
WORKSPACE_DIR="$(cd "${SOLUTION_DIR}/.." && pwd)"
WORKDIR="${WORKDIR:-${SOLUTION_DIR}/run-queue}"
PYTHON="${PYTHON:-python3}"
NATS_SERVER="${NATS_SERVER:-${WORKSPACE_DIR}/.tools/nats-server/nats-server-v2.10.26-linux-amd64/nats-server}"

mkdir -p "${WORKDIR}/logs"
export PYTHONPATH="${SOLUTION_DIR}:${WORKSPACE_DIR}/nats/src${PYTHONPATH:+:${PYTHONPATH}}"
export PYTHONUNBUFFERED=1

echo "== field outgoing queue acceptance =="
echo "solution   : ${SOLUTION_DIR}"
echo "python     : $(${PYTHON} --version 2>&1)"
echo "workdir    : ${WORKDIR}"
echo "nats-server: ${NATS_SERVER}"
echo

ARGS=(--workdir "${WORKDIR}" --nats-server "${NATS_SERVER}")
if [ "${SMOKE:-0}" = "1" ]; then
  ARGS+=(--smoke)
fi
if [ -n "${SAMPLES:-}" ]; then
  ARGS+=(--samples "${SAMPLES}")
fi
if [ -n "${VALUE_SIZE:-}" ]; then
  ARGS+=(--value-size "${VALUE_SIZE}")
fi

set +e
"${PYTHON}" -u "${SOLUTION_DIR}/tests/acceptance/queue_acceptance.py" "${ARGS[@]}" \
  2>&1 | tee "${WORKDIR}/acceptance.log"
RC=${PIPESTATUS[0]}
set -e

echo
echo "acceptance exit code: ${RC}"
echo "report: ${WORKDIR}/queue_acceptance_report.json"
exit "${RC}"
