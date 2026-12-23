# Warm-lane GC and seed cost, one week after the cutover (2026-12-23)

Task 7866. On 2026-10-30 Leo ruled: B + F + logging + cutover, "then wait a week
and re-measure and then reassess (including considering A+)"
(`plans/3190-deep-canary-few-verifies-2026-10-29.md` Round 7). This is the
re-measure. It feeds human gate 7867: keep, A+, change the 14-day bound or the
emergency floor, or roll back.

The work was read-only. Nothing in reify, the warm-lane pool, the base, the
units, runs.db, tasks.db, the verify ledger or the load-sample store was
written, and nothing was restarted. The inputs were frozen into `/tmp/7866-*`
at the snapshot, 2026-12-23T10:26:59Z. The evidence scripts are in
`plans/warm-lane-gc-post-cutover-remeasure/` (README there).

Tags: [m] measured here from the frozen inputs, [r] read from a record,
[i] inferred.

## Windows and data

### Three columns

| column | bounds | source |
|---|---|---|
| OCT | about 5.5 days ending 10-30 (Round 3, item 1) | Rounds 4–5 of `plans/3190-deep-canary-few-verifies-2026-10-29.md`, quoted, not recomputed [r] |
| PRE | [2026-12-08T16:57:15Z, 2026-12-15T16:57:15Z), 7 days | the same instruments as POST [m] |
| POST | [2026-12-15T19:55:28Z, 2026-12-22T19:55:28Z), 7 days | both arms on dark-factory's script [m] |

The free-space series runs on past POST to the snapshot, for the trend.

The cutover instants are from esc-7865-1's resolution [r]:

- **Arm A, the orchestrator arm** (harness BackgroundService →
  `orchestrator/src/orchestrator/git_ops.py::GitOps._run_warm_lane_gc_reclaim`).
  reify e8c71d9346 landed at 12-15 16:56Z, and orchestrator-reify restarted at
  16:57:15Z. The first `resolved warm-lane-gc.sh -> .../dark-factory/orchestrator/scripts/warm-lane/warm-lane-gc.sh (dark-factory)`
  line is at 17:07:27Z. PRE ends at the restart.
- **Arm B, the timer arm** (`reify-warm-lane-gc.service`, every 15 min). The
  last old-script oneshot finished at 19:50:05Z (reset=42, 41 min 35 s CPU).
  The flip was resolved at 19:55:28Z with 2,461 GiB free. POST starts there.

The 2 h 58 min between PRE and POST is excluded: arm A was on dark-factory's
copy and arm B still on reify's.

### What each window ran

- **OCT** [r]: reify's script copy, no skip-unchanged gate (B), no record
  gate. The timer did full reclaim. The orchestrator arm ran the same script,
  but its output was discarded, so Round 4 saw one arm only.
- **PRE** [m]: reify's copy in both arms, both resetting, with no record gate.
  Task 7857's per-pass `reclaim pass` line was live in the orchestrator arm.
  **B was not live in PRE.** reify 9611 (B in reify's copy) merged at
  2026-12-15T12:55:55Z (`git log` in reify, "Merge task/9611 into main"),
  4 h before PRE ended. None of PRE's 72 orchestrator passes or 105 timer
  summaries carries a `skipped_unchanged` field. The first timer summary that
  does is the 19:50:05Z oneshot, inside the excluded gap. So PRE is a
  "before" column for B, the record gate and the timer reduction together. It
  cannot separate B from the rest.
- **POST** [m]: dark-factory's copy in both arms. It has the record gate:
  assigned lanes are preserved up to 14 days, then counted
  `downgraded_assigned` and reseeded. It also has B and F (task 7859). The
  timer runs `REIFY_WARM_LANE_GC_SWEEP_MODE=trash-and-emergency` with the
  emergency floor at 200 GiB
  (`~/.config/systemd/user/reify-warm-lane-gc.service.d/df-sweep.conf`, read
  at the snapshot). The orchestrator's soft floor is 500 GiB and its hard
  floor 50 GiB (reify `dark-factory-orchestrator.yaml`,
  `warm_lane_pool.soft_free_gib` and `min_free_gib`).

### Sources

All extracts are read-only. The exact commands are in the README and in
"Queries" at the end.

| source | path | coverage | extract rc, lines |
|---|---|---|---|
| orchestrator-reify journal | `journalctl --user -u orchestrator-reify -g …`, 7 one-day chunks per window | PRE and POST exactly; journal retained from 12-07 12:19Z | 14 chunks, all rc=0; PRE 2,782 lines, POST 4,227 |
| timer unit journal | `journalctl --user -u reify-warm-lane-gc.service` | 12-08T16:57:15Z → snapshot | rc=0, 180,921 lines |
| syslog | `/var/log/syslog.2.gz` (12-06 00:01 → 12-13 00:00), `syslog.1` (12-13 00:00 → 12-20 00:01), `syslog` (12-20 00:01 → now) | 12-06 → snapshot | rc=0, 6,515 lines: 5,015 pool-health, 370 `REIFY_SEED_TIMING`, 1,130 `acquire_warm_lane: route=` |
| syslog, sweep lines | `grep -a -F warm-lane-gc-sweep` over `syslog.1` and `syslog` | 12-13 → snapshot | rc=0, 38,461 lines |
| verify ledger | `/tmp/7866-verify-runs.jsonl`, a copy of reify `data/verify-logs/verify-runs.jsonl` taken at the snapshot | from 10-14 | 6,123 lines, 1 unparseable |
| reify runs.db | `file:/home/leo/src/reify/data/orchestrator/runs.db?mode=ro` | events 04-03 → 12-23T10:31Z | read in place, never copied |
| load-sample store | `file:/home/leo/src/dark-factory/data/load-samples.db?mode=ro`, `consumer_cpu_usec` | consumer rows from 11-23 | read in place |
| snapshot | `date -u`; `df -BG /home/leo/src/warm-lanes` | 2026-12-23T10:26:59Z | rc=0; 1,959 GiB available, 4,184 of 6,143 GiB used |

The pool-health `free=NNNGiB` value is `df -BG --output=avail` of the pool
mount (`~/.local/bin/reify-pool-health-alert.sh`), so it is the same
instrument as the snapshot `df`. The 5,013 samples up to the snapshot run from
12-06T00:03Z to 12-23T10:25Z.

The orchestrator journal is attributed by unit, never by a syslog grep. The
dark-factory orchestrator also logs `reclaim pass` lines to syslog, so a grep
would mix the arms.

### Known gaps, as measured

- **The orchestrator arm logs per-pass counts only** [m].
  `orchestrator/src/orchestrator/warm_lane_gc_summary.py::log_reclaim_outcome`
  writes one `reclaim pass … name=N` line for an rc=0 pass. There are no
  per-lane lines and no per-lane bytes. The pass runs inside
  orchestrator-reify's own cgroup, so the consumer recording (task 10456)
  holds it only pooled into `service@df-reify.slice` with the whole daemon.
  The timer arm has its own consumer, `shared@reify-warm-lane-gc.service`.
- **Post-cutover seed timing records** [m]. `seed_timing_record.py extract`
  finds 371 records in the syslog extract (rc=1, 3 malformed records reported)
  and 46 in the PRE orchestrator extract (rc=1, 1 malformed). It finds 0 in the
  POST orchestrator extract (rc=0). Every syslog record started between
  12-14 and 12-15T19:44:44Z, so none falls in POST. The 46 come from one PRE
  pass that the 12-15 16:57Z restart killed (rc=−15, 16:56:44Z), whose
  repr'd stderr block was logged. Four reasons leave POST without records. The
  timer arm does not seed in trash-and-emergency mode. The orchestrator arm
  drops a pass's stderr on rc=0. The acquire path keeps only `[warn]` and
  `[error]` seed lines. Dark-factory task 7858, which would log per-seed
  records, is still pending. POST's two killed passes (12-18 14:06:52Z and
  12-19 20:47:21Z) carried no record.
- **The ledger sees only seeds that a verify followed in the same lane** [r]
  (reify `docs/notes/verify-instrumentation-ledger.md`, "`lane_seed` block").
  A seed the lane's next acquire threw away, or one never verified, is
  invisible to it.
- **The timer journal lost 49 POST runs' output** [m]. 671 timer runs ended in
  POST. Syslog holds exactly 671 `mode trash-and-emergency … not invoked`
  lines in the window, but the unit journal holds 622. Each of the other 49
  runs has a Started/Finished pair with no message attributed to the unit.
  Hypothesis: journald did not attribute these short-lived processes' lines
  to the unit. Timer-arm POST counts therefore come from syslog where the two
  disagree.
