#!/bin/bash
# Orchestrator's subprocess-starting tests, recorder ON, each test's working folder moved to its temp dir.
S=<scratch>; T=$S/clone; MOD=orchestrator
REC=$T/.df-verify-cache-record/scratch-cwdpilot/record/$MOD; OUT=$S/cwdpilot/$MOD
rm -rf "$REC" "$OUT"; mkdir -p "$REC/coverage" "$OUT"
printf '[run]\ncore = ctrace\ninclude = %s/*\nomit = %s/.venv/*\ndata_file = %s/coverage/.coverage\nparallel = true\n' "$T" "$T" "$REC" > "$REC/coverage.rc"
cd $T/$MOD || exit 2
env -u VIRTUAL_ENV PYTHONPATH=$S/pilotplug PYTHONUNBUFFERED=1 DF_VERIFY_ROLE=merge DF_REQUIRE_SANDBOX_TESTS=1 DF_VERIFY_CACHE=off \
  DF_VERIFY_CACHE_RECORD=1 DF_VERIFY_CACHE_RECORD_DIR="$REC" COVERAGE_PROCESS_START="$REC/coverage.rc" \
  DF_TRACE_DIR="$OUT" DF_PILOT_ONLY=<tmp-scratch>/wanted-orchestrator.txt DF_PILOT_PREFIX=orchestrator/ \
  nice -n 19 ../.venv/bin/pytest tests/ -p cwdpilot -n 3 -q --timeout=300 --tb=line -p no:cacheprovider > "$OUT/pytest.log" 2>&1
echo "rc=$?" >> "$OUT/pytest.log"
cp "$REC"/shard-*.json "$OUT"/ 2>/dev/null
tail -3 "$OUT/pytest.log" | cut -c1-200
