#!/bin/bash
# usage: run_arm.sh <arm: plain|strace|interpose> <wanted-list> <run-name> [workers]
# Scratch clone only. Recording on (as the first pilot), DF_PILOT_CHDIR=1, nice 19.
S=<scratch>; T=$S/clone; H=$S/tracing2
ARM=$1; LIST=$2; RUN=$3; N=${4:-3}
OUT=$H/runs/$RUN/$ARM; REC=$T/.df-verify-cache-record/scratch-t2-$RUN-$ARM/record/scripts
[ -e "$OUT" ] && { echo "refusing: $OUT exists"; exit 2; }
mkdir -p "$OUT/st" "$REC/coverage"
printf '[run]\ncore = ctrace\ninclude = %s/*\nomit = %s/.venv/*\ndata_file = %s/coverage/.coverage\nparallel = true\n' "$T" "$T" "$REC" > "$REC/coverage.rc"
WRAP=""; [ "$ARM" != plain ] && WRAP="DF_WRAP=$ARM"
cd $T || exit 2
XD="-n $N --dist loadgroup"; [ "$N" = 0 ] && XD="-p no:xdist"
/usr/bin/time -f "arm=$ARM wall=%e user=%U sys=%S" -o "$OUT/time.txt" env -u VIRTUAL_ENV \
  PYTHONPATH=$S/pilotplug:$H/plug PYTHONUNBUFFERED=1 DF_VERIFY_ROLE=merge DF_REQUIRE_SANDBOX_TESTS=1 DF_VERIFY_CACHE=off \
  DF_VERIFY_CACHE_RECORD=1 DF_VERIFY_CACHE_RECORD_DIR="$REC" COVERAGE_PROCESS_START="$REC/coverage.rc" \
  DF_PILOT_ONLY=$LIST DF_PILOT_CHDIR=1 DF_WRAP_DIR=$OUT $WRAP \
  nice -n 19 .venv/bin/pytest tests/scripts/ scripts/tests/ -p cwdpilot -p tracewrap --import-mode=importlib $XD -q --timeout=300 --tb=line -p no:cacheprovider --junitxml="$OUT/junit.xml" > "$OUT/pytest.log" 2>&1
echo "rc=$?" >> "$OUT/pytest.log"
tail -2 "$OUT/pytest.log" | cut -c1-200; cat "$OUT/time.txt"
