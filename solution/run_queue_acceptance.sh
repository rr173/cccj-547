#!/usr/bin/env bash
# Convenience entry point: runs the full field-queue acceptance suite.
# Delegates to tests/acceptance/run_queue_acceptance.sh.
#
#   ./run_queue_acceptance.sh            # full 512 x 96 KiB spec load
#   SMOKE=1 ./run_queue_acceptance.sh   # fast development smoke run
set -euo pipefail
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec "${DIR}/tests/acceptance/run_queue_acceptance.sh" "$@"
