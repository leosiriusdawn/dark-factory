#!/bin/bash
# Pilot for "record each test file in its own process": run random test files alone (no xdist, no recording)
# and note outcome + time. Output: module file rc summary wall_s user_s sys_s
S=<scratch>; T=$S/clone
out=$S/isolation_pilot.tsv; : > $out
pick() { (cd $T/$1 && git ls-files "tests/test_*.py" "tests/**/test_*.py" | sort | awk -v n=$2 'BEGIN{srand(23)} {a[NR]=$0} END{for(i=1;i<=n;i++){print a[int(1+rand()*NR)]}}' | sort -u); }
for spec in "orchestrator 30" "shared 10" "fused-memory 10" "escalation 5"; do
  set -- $spec; mod=$1; n=$2
  for f in $(pick $mod $n); do
    cd $T/$mod
    t=$( { /usr/bin/time -f "%e %U %S" env -u VIRTUAL_ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 DF_VERIFY_ROLE=merge DF_REQUIRE_SANDBOX_TESTS=1 DF_VERIFY_CACHE=off nice -n 19 ../.venv/bin/pytest "$f" -q -n 0 -p no:cacheprovider --timeout=300 --tb=line > <tmp-scratch>/iso.out 2>&1; echo "rc=$?" >> <tmp-scratch>/iso.out; } 2>&1 | tail -1 )
    rc=$(grep -o 'rc=[0-9]*' <tmp-scratch>/iso.out | tail -1)
    summ=$(grep -E '^[0-9]+ (passed|failed|error|skipped)|passed|failed|no tests ran' <tmp-scratch>/iso.out | tail -1 | cut -c1-90)
    echo -e "$mod\t$f\t$rc\t$summ\t$t" >> $out
    [ "$rc" != "rc=0" ] && { echo "### $mod $f"; grep -E "^(FAILED|ERROR)|Error|error" <tmp-scratch>/iso.out | head -6; } >> $S/isolation_pilot.fail.txt
  done
done
echo PILOT_DONE; cat $out
