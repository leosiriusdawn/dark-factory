#!/bin/bash
# Cost of recording ONE test file in its own process (recorder on) versus running it plain, same files.
# Output: module file ntests plain(wall user sys) recorded(wall user sys) rc_plain rc_rec
S=<scratch>; T=$S/clone
out=$S/perfile_record_cost.tsv; : > $out
pick() { (cd $T/$1 && git ls-files "tests/test_*.py" "tests/**/test_*.py" | sort | awk -v n=$2 'BEGIN{srand(23)} {a[NR]=$0} END{for(i=1;i<=n;i++){print a[int(1+rand()*NR)]}}' | sort -u); }
i=0
for spec in "orchestrator 14" "fused-memory 6" "shared 4"; do
  set -- $spec; mod=$1; n=$2
  for f in $(pick $mod $n); do
    i=$((i+1)); cd $T/$mod
    /usr/bin/time -f "%e %U %S" -o <tmp-scratch>/t.plain env -u VIRTUAL_ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 DF_VERIFY_ROLE=merge DF_REQUIRE_SANDBOX_TESTS=1 DF_VERIFY_CACHE=off nice -n 19 ../.venv/bin/pytest "$f" -q -n 0 -p no:cacheprovider --timeout=300 --tb=line > <tmp-scratch>/b3.plain.out 2>&1; rcp=$?
    REC=$T/.df-verify-cache-record/scratch-b3/$i; rm -rf $REC; mkdir -p $REC/coverage
    printf '[run]\ncore = ctrace\ninclude = %s/*\nomit = %s/.venv/*\ndata_file = %s/coverage/.coverage\nparallel = true\n' "$T" "$T" "$REC" > $REC/coverage.rc
    /usr/bin/time -f "%e %U %S" -o <tmp-scratch>/t.rec env -u VIRTUAL_ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 DF_VERIFY_ROLE=merge DF_REQUIRE_SANDBOX_TESTS=1 DF_VERIFY_CACHE=off DF_VERIFY_CACHE_RECORD=1 DF_VERIFY_CACHE_RECORD_DIR=$REC COVERAGE_PROCESS_START=$REC/coverage.rc nice -n 19 ../.venv/bin/pytest "$f" -q -n 0 -p no:cacheprovider --timeout=300 --tb=line > <tmp-scratch>/b3.rec.out 2>&1; rcr=$?
    nt=$(grep -oE '^[0-9]+ passed|[0-9]+ passed' <tmp-scratch>/b3.plain.out | tail -1 | grep -oE '[0-9]+')
    sess=$(python3 -c "import json,glob;d=[json.load(open(p)) for p in glob.glob('$REC/shard-*.json')];print(len(d[0]['session_reads']) if d else -1, len(d[0]['import_time']) if d else -1, len(d[0]['session_unkeyable']) if d else -1)")
    echo -e "$mod\t$f\t${nt:-?}\t$(tail -1 <tmp-scratch>/t.plain)\t$(tail -1 <tmp-scratch>/t.rec)\t$rcp\t$rcr\t$sess" >> $out
  done
done
echo B3COST_DONE; cat $out
