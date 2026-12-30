# Evidence scripts for `plans/warm-lane-gc-post-cutover-remeasure.md` (task 7866)

The scripts here are one-off evidence, not maintained code. Each carries a
`.py.txt` extension so it stays outside lint and whole-tree `.py` scans, the
same convention as `plans/3190-deep-canary-few-verifies-2026-10-29/`
(`gc-study/`, `seed-study/`, `acquire-study/`). Run one with
`python3 -I <file>`. They need only the standard library.

Every script reads the frozen extracts in `/tmp/7866-*`, listed below, and
writes nothing outside `/tmp/7866-*`. The raw extracts are not committed: they
are large, host-specific, and can be regenerated with the commands below
while the journal and syslog still retain the windows. `/tmp` on this host is
emptied at boot and ages files out after 30 days.

| script | report section |
|---|---|
| `gc_arms.py.txt` | GC arms: resets, freed share, CPU, pass length |
| `between_phase.py.txt` | Between-phase resets of live tasks |
| `free_space.py.txt` | Free space: trend, floors, plateau |
| `seed_cost.py.txt` | Seed cost |
| `reuse_warmth.py.txt` | Reuse-route warmth: own target vs GC clone |

`gc_arms.py.txt` also writes `/tmp/7866-gc.json` (pass intervals and the
parsed free-space series), which `between_phase`, `free_space` and
`reuse_warmth` read. Run it first.

## Windows

- PRE = [2026-12-08T16:57:15Z, 2026-12-15T16:57:15Z), epoch 1796749035.
- POST = [2026-12-15T19:55:28Z, 2026-12-22T19:55:28Z), epoch 1797364528.
- Snapshot: 2026-12-23T10:26:59Z (`/tmp/7866-snapshot.txt`).

## Regenerating the extracts (all read-only)

Every extract was run as `cmd > /tmp/7866-<name>.log 2>&1; echo "rc=$?"` or
with the rc appended to a sibling `.err` file, never through a pipe into
`head` or `tail`.

(a) Orchestrator arm, `orchestrator-reify` only. A single 7-day `journalctl
-g` call ran at about 1.2 to 3 journal-hours per wall-minute on the loaded host
(load average about 350 on 32 cores), so each window was read as seven
parallel one-day chunks with `/tmp/7866-bin/orch_chunks.sh <win>
<start-epoch> 7`, which runs, for k = 0..6:

```bash
G='reclaim pass|no reclaim ran this tick|_run_warm_lane_gc_reclaim|_run_warm_lane_soft_guard|disk-pressure|acquire_warm_lane|_reuse_warm_lane|acquire_spec_lane|cold|seed|stole|lane-lock|lock wait|release_warm_lane|release_lane_for_terminal_task'
s=$((START + k*86400)); e=$((s + 86400))
journalctl --user -u orchestrator-reify --since "@$s" --until "@$e" -o short-iso -g "$G" \
  > /tmp/7866-orch-$WIN-$k.log 2>/tmp/7866-orch-$WIN-$k.err; echo "rc=$?" >> /tmp/7866-orch-$WIN-$k.err
```

The pattern is the plan's pre-1 pattern with `cold fallback` widened to `cold`
and five alternatives added (`stole`, `lane-lock`, `lock wait`,
`release_warm_lane`, `release_lane_for_terminal_task`), which the
between-phase and seed-lock counts need. The chunks are concatenated in order
to `/tmp/7866-orch-pre.log` and `/tmp/7866-orch-post.log`.

(b) Timer arm, the whole unit, both windows and on to the snapshot:

```bash
journalctl --user -u reify-warm-lane-gc.service --since '2026-12-08 16:57:15 UTC' \
  --until '2026-12-23 10:26:59 UTC' -o short-iso > /tmp/7866-timer.log
```

(c) Syslog, fixed-string greps, oldest file first:

```bash
( zcat /var/log/syslog.2.gz; cat /var/log/syslog.1 /var/log/syslog ) \
  | grep -a -F -e 'reify-pool-health-alert.sh' -e 'REIFY_SEED_TIMING' -e 'acquire_warm_lane: route=' \
  > /tmp/7866-syslog-all.log
```

(d) The verify ledger, frozen because it is still appended:

```bash
cp /home/leo/src/reify/data/verify-logs/verify-runs.jsonl /tmp/7866-verify-runs.jsonl
```

(e) reify `runs.db` is read in place, only through
`file:/home/leo/src/reify/data/orchestrator/runs.db?mode=ro`, and never copied.
The kernel-accounted consumer CPU series is read the same way from
`file:/home/leo/src/dark-factory/data/load-samples.db?mode=ro`.

(f) Snapshot: `date -u` and `df -BG /home/leo/src/warm-lanes`, into
`/tmp/7866-snapshot.txt`.

Seed records (`REIFY_SEED_TIMING`) are read only through
`python3 /home/leo/src/reify/scripts/seed_timing_record.py extract <file>`,
whose exit status is checked: it exits 1 when it meets a malformed record.

(g) Syslog sweep lines, which recover the timer runs whose output the unit
journal did not attribute (49 of 671 in POST):

```bash
cat /var/log/syslog.1 /var/log/syslog | grep -a -F 'warm-lane-gc-sweep' > /tmp/7866-syslog-sweep.log
```

(h) Seed records and the base generation's entry count, which
`seed_cost.py.txt` reads:

```bash
for x in timer syslog-all orch-pre orch-post; do
  python3 /home/leo/src/reify/scripts/seed_timing_record.py extract /tmp/7866-$x.log \
    > /tmp/7866-seedrec-${x%-all}.jsonl 2>/tmp/7866-seedrec-${x%-all}.err; echo "$x rc=$?"
done
find /home/leo/src/warm-lanes/base/target.gen.670 -mindepth 1 > /tmp/7866-gen670-find.txt
```

At the snapshot the rcs were timer 0, syslog 1 (3 malformed), orch-pre 1
(1 malformed) and orch-post 0, and gen.670 was the only generation on disk.
