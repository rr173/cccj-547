#!/usr/bin/env bash
# Convenience launcher for the restartable field outgoing queue gateway.
# Sets PYTHONPATH to the solution package and the workspace nats-py checkout,
# then forwards all arguments to `python3 -m fieldqueue`.
#
# Example:
#   ./run_queue_gateway.sh --data-dir ./run-queue/queue-disk \
#       --nats-url nats://127.0.0.1:4222 --stream FIELD_GATEWAY \
#       --subject-prefix field.gateway --port 8097
set -euo pipefail

SOLUTION_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORKSPACE_DIR="$(cd "${SOLUTION_DIR}/.." && pwd)"
export PYTHONPATH="${SOLUTION_DIR}:${WORKSPACE_DIR}/nats/src${PYTHONPATH:+:${PYTHONPATH}}"
export PYTHONUNBUFFERED=1

exec python3 -m fieldqueue "$@"
