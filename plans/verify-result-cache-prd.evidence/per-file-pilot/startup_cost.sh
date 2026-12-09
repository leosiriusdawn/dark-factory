#!/bin/bash
# Per-test-file process start-up cost: collect-only one test file in a fresh pytest process (no xdist).
# Output: module file wall_s user_s sys_s ntests
S=<scratch>; T=$S/clone
out=$S/startup_cost.tsv; : > $out
pick() { (cd $T/$1 && git ls-files "tests/test_*.py" "tests/**/test_*.py" | sort | awk -v n=$2 'BEGIN{srand(7)} {a[NR]=$0} END{for(i=1;i<=n;i++){print a[int(1+rand()*NR)]}}'); }
for spec in "orchestrator 12" "fused-memory 8" "shared 6" "escalation 4" "dashboard 4"; do
  set -- $spec; mod=$1; n=$2
  for f in $(pick $mod $n); do
    cd $T/$mod
    res=$( { /usr/bin/time -f "%e %U %S" env -u VIRTUAL_ENV PYTHONDONTWRITEBYTECODE=1 nice -n 19 ../.venv/bin/pytest "$f" --collect-only -q -n 0 -p no:cacheprovider 2>&1 ><tmp-scratch>/co.out | tail -1; } 2>&1 )
    nt=$(grep -c '::' <tmp-scratch>/co.out)
    echo -e "$mod\t$f\t$res\t$nt" >> $out
  done
done
cat $out
