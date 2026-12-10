#!/usr/bin/env bash
# Full release-workspace acceptance: 8 probes x 2 stations, 1024 batches of
# independent incompressible 16 KiB values, two v32 sessions, GC under
# interleaving, SIGKILL crash/restart cycles and the <= 8 MiB disk bound.
#
# Stdlib-only: any Python 3.11+ works (the sealed image has /usr/bin/python3).
set -euo pipefail

SOLUTION_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PYTHON="${PYTHON:-python3}"
WORKDIR="${WORKDIR:-${SOLUTION_DIR}/run-workspace}"
PORT="${PORT:-0}"
BATCHES="${BATCHES:-1024}"
VALUE_SIZE="${VALUE_SIZE:-16384}"

mkdir -p "${WORKDIR}/logs"
export PYTHONPATH="${SOLUTION_DIR}${PYTHONPATH:+:${PYTHONPATH}}"

echo "== calib release-workspace acceptance =="
echo "solution : ${SOLUTION_DIR}"
echo "python   : $(${PYTHON} --version 2>&1)"
echo "workdir  : ${WORKDIR}"
echo "batches  : ${BATCHES} (value_size=${VALUE_SIZE})"
echo

set +e
"${PYTHON}" "${SOLUTION_DIR}/tests/acceptance/workspace_acceptance.py" \
  --workdir "${WORKDIR}" \
  --port "${PORT}" \
  --batches "${BATCHES}" \
  --value-size "${VALUE_SIZE}" \
  2>&1 | tee "${WORKDIR}/acceptance.log"
RC=${PIPESTATUS[0]}
set -e

echo
echo "acceptance exit code: ${RC}"
echo "report: ${WORKDIR}/workspace_acceptance_report.json"
exit "${RC}"
