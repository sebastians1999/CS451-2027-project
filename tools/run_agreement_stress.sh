#!/bin/bash
# Run a lattice agreement stress test, then check the output files.
# Edit the settings below. You do not pass arguments.

set -euo pipefail

cd "$(dirname "$0")"

PROCESSES=5
PROPOSALS=5000
MAX_VALUES=5
DISTINCT_VALUES=20
LOG_DIR="../example/output/stress-agreement"

rm -rf "$LOG_DIR"
mkdir -p "$LOG_DIR"

echo "Stress test: ${PROCESSES} processes, ${PROPOSALS} proposals, vs=${MAX_VALUES}, ds=${DISTINCT_VALUES}"
echo "Logs: ${LOG_DIR}"
echo "When the prompt appears, wait, then press Enter to stop the processes."
echo

python3 stress.py agreement \
    -r ../template_java/run.sh \
    -l "$LOG_DIR" \
    -p "$PROCESSES" \
    -n "$PROPOSALS" \
    -v "$MAX_VALUES" \
    -d "$DISTINCT_VALUES"

echo
python3 validate_agreement.py "$LOG_DIR"
