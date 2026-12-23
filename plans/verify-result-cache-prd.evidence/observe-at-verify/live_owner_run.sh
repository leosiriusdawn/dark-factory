#!/bin/bash
# SCRATCH (observe pilot, optional part): one recording session of a module as built, under the
# module's own worker layout (-n 3, its addopts' --dist), with the clone's scratch trace switched on
# at unlimited stack depth, so every collection-time refusal carries its whole stack.
# Usage: live_owner_run.sh <module> <label>
set -u
MOD="$1"; LABEL="$2"
S=<scratch>; T=$S/clone; O=$S/observe
OUT=$O/live/$MOD-$LABEL
REC=$T/.df-verify-cache-record/observe-live-$MOD-$LABEL/record/$MOD
[ -e "$OUT" ] || [ -e "$REC" ] && { echo "refusing: output exists"; exit 3; }
mkdir -p "$OUT" "$REC/coverage"
printf '[run]\ncore = ctrace\ninclude = %s/*\nomit = %s/.venv/*\ndata_file = %s/coverage/.coverage\nparallel = true\n' "$T" "$T" "$REC" > "$REC/coverage.rc"
CMD=$(grep -m1 '^test_command:' "$T/$MOD/orchestrator.yaml" | sed -e 's/^test_command: *"//' -e 's/"$//')
CMD="$CMD -n 3 -p no:cacheprovider"
cd "$T" || exit 2
env -u VIRTUAL_ENV -u DF_TRACE_ONLY \
  PYTHONUNBUFFERED=1 DF_VERIFY_ROLE=merge DF_REQUIRE_SANDBOX_TESTS=1 DF_VERIFY_CACHE=off \
  DF_VERIFY_CACHE_RECORD=1 DF_VERIFY_CACHE_RECORD_DIR="$REC" COVERAGE_PROCESS_START="$REC/coverage.rc" \
  DF_TRACE_DIR="$OUT" DF_TRACE_DEPTH=100000 \
  /usr/bin/time -v -o "$OUT/time.txt" nice -n 19 bash -c "$CMD" > "$OUT/pytest.log" 2>&1
echo "rc=$?" >> "$OUT/pytest.log"
tail -3 "$OUT/pytest.log"
