#!/bin/bash
# SCRATCH (observe pilot): run arms A B C D of one module one after another, for one round label.
# Usage: round.sh <module> <label> [select-file]   (env TESTS_FILE passes through)
O=<scratch>/observe
for arm in ${ARMS:-A B C D}; do
  echo "== $1 $arm $2 $(date -u +%H:%M:%S) load $(cut -d' ' -f1-3 /proc/loadavg)"
  "$O/${ARM_SCRIPT:-arm_run.sh}" "$1" "$arm" "$2" "${3:-}"
done
echo "== done $(date -u +%H:%M:%S)"
