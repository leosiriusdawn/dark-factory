#!/bin/bash
# SCRATCH (observe pilot). One arm of one module on the clone, under /usr/bin/time.
# Usage: arm_run.sh <module> <arm A|B|C|D> <run-label> [select-file] [extra pytest args, e.g. test files]
# A plain; B as built (coverage ctrace + per-test contexts + access observer, DF_TRACE_DIR unset);
# C function tracer alone; D function tracer + access observer, coverage not started.
# E (agreement check only, not a cost arm): B and C together in one run.
set -u
MOD="$1"; ARM="$2"; LABEL="$3"; SELECT="${4:-}"; shift 4 2>/dev/null || shift $#
S=<scratch>; T=$S/clone; O=$S/observe
OUT=$O/runs/$MOD/$ARM-$LABEL
[ -e "$OUT" ] && { echo "refusing: $OUT exists"; exit 3; }
mkdir -p "$OUT"
CMD=$(grep -m1 '^test_command:' "$T/$MOD/orchestrator.yaml" | sed -e 's/^test_command: *"//' -e 's/"$//')
if [ -n "${TESTS_FILE:-}" ]; then  # replace the command's tests/ argument with the listed test files
  CMD="${CMD/ tests\/ / $(tr '\n' ' ' < "$TESTS_FILE")}"
fi
CMD="$CMD -n 3 -p no:cacheprovider --junitxml=$OUT/junit.xml"
PLUGPATH=$O/plug
ENVS=(env -u VIRTUAL_ENV -u DF_TRACE_DIR -u DF_TRACE_ONLY -u DF_STRACE_DIR -u COVERAGE_PROCESS_START
      PYTHONUNBUFFERED=1 DF_VERIFY_ROLE=merge DF_REQUIRE_SANDBOX_TESTS=1 DF_VERIFY_CACHE=off)
PLUGS=""
if [ -n "$SELECT" ]; then PLUGS="$PLUGS -p dfselect"; ENVS+=(DF_SELECT_FILE="$SELECT"); fi
case "$ARM" in
  A) ;;
  B|E) REC=$T/.df-verify-cache-record/observe-$MOD-$ARM-$LABEL/record/$MOD
     [ -e "$REC" ] && { echo "refusing: $REC exists"; exit 3; }
     mkdir -p "$REC/coverage"
     printf '[run]\ncore = ctrace\ninclude = %s/*\nomit = %s/.venv/*\ndata_file = %s/coverage/.coverage\nparallel = true\n' "$T" "$T" "$REC" > "$REC/coverage.rc"
     ENVS+=(DF_VERIFY_CACHE_RECORD=1 DF_VERIFY_CACHE_RECORD_DIR="$REC" COVERAGE_PROCESS_START="$REC/coverage.rc")
     [ "$ARM" = E ] && { PLUGS="$PLUGS -p dfobserve"; ENVS+=(DF_OBSERVE_ROOT="$T" DF_OBSERVE_OUT="$OUT/functions"); }
     echo "$REC" > "$OUT/record_dir" ;;
  C) PLUGS="$PLUGS -p dfobserve"; ENVS+=(DF_OBSERVE_ROOT="$T" DF_OBSERVE_OUT="$OUT/functions") ;;
  D) REC=$T/.df-verify-cache-record/observe-$MOD-D-$LABEL/record/$MOD
     [ -e "$REC" ] && { echo "refusing: $REC exists"; exit 3; }
     mkdir -p "$REC"
     PLUGS="$PLUGS -p dfobserve"
     ENVS+=(DF_OBSERVE_ROOT="$T" DF_OBSERVE_OUT="$OUT/functions" DF_VERIFY_CACHE_RECORD=1 DF_VERIFY_CACHE_RECORD_DIR="$REC" DF_SCRATCH_NO_COVERAGE=1)
     echo "$REC" > "$OUT/record_dir" ;;
  *) echo "bad arm"; exit 2 ;;
esac
[ -n "$PLUGS" ] && ENVS+=(PYTHONPATH="$PLUGPATH")
FULL="$CMD$PLUGS $*"
cd "$T" || exit 2
printf '%q ' "${ENVS[@]}" > "$OUT/command.txt"; printf '\n/usr/bin/time -v -o %s nice -n 19 bash -c %q\n' "$OUT/time.txt" "$FULL" >> "$OUT/command.txt"
"${ENVS[@]}" /usr/bin/time -v -o "$OUT/time.txt" nice -n 19 bash -c "$FULL" > "$OUT/pytest.log" 2>&1
echo "rc=$?" >> "$OUT/pytest.log"
tail -3 "$OUT/pytest.log"
grep -E 'User time|System time|Elapsed' "$OUT/time.txt"
