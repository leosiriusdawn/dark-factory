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

## Bottom line

| measure | OCT [r] | PRE [m] | POST [m] |
|---|---|---|---|
| timer resets/day | 390 | 834 | **0** |
| orchestrator resets/day | not logged | 568 | **17.7** |
| freed per reset (share freeing) | 8% freed about 19.6 GiB, so a mean of about 1.26 GiB [i] | +0.6 ± 1.2 (timer), +2.0 ± 1.3 (orchestrator) GiB; CIs span 0 | +8.4 ± 1.1 GiB (about 43–52% freeing [i]) |
| GC CPU-h/day | 5.5 (timer) | 8.67 timer + 5.9–7.5 orchestrator [i] | 0.003 timer + 0.18–1.07 orchestrator [i] |
| busy % | 97 (timer) | 99.0 timer, 83.4 orchestrator | 0.4 timer, 11.9 orchestrator |
| between-phase resets of live tasks/day | about 20 | 0.29 lower bound (2 in the week); 685 upper bound (resets of assigned lanes) | **0** (mechanism and outcome) |
| free-space slope; minimum | 3.2 TB (2,980 GiB) free; minimum since 08-17 1,603 GiB | −120 GiB/day [−210, −31]; 2,100 GiB | −93 GiB/day [−203, +17]; 1,172 GiB (12-20 14:51Z) |
| floor events | emergency arm 0 (floor 2 GiB) | 0 | 0 (soft 500, emergency 200) |
| whole seed p50 / p99 | 148 / 899 s | 319 / 1,722 s | 635 / 2,479 s |
| seed-lock timeouts/day | 4 lock timeouts in the window, forcing cold verifies | 0 | 0.29 (2, neither fell back cold) |
| cold fallbacks/day: runs.db `cold_build_fallback`; unseeded `_merge-<hex>` verifies | 4 cold verifies in the window (the same 4), not split by source | 0; 0.29 (2) | 0.43 (3, all killed by orchestrator stops); 0.29 (2) |

OCT sources: task 7866's text (timer 390/day, 92% freeing nothing,
5.5 CPU-h/day, busy 97%, 3.2 TB) and Rounds 3–5 of
`plans/3190-deep-canary-few-verifies-2026-10-29.md`: the freed split, about
20/day between phases, the minimum since 08-17, the emergency arm, the seed
p50/p99, and the 4 lock timeouts forcing cold verifies.

- **Most resets stopped** [m]. Across both arms, resets fell from 1,402/day
  to 17.7/day (−98.7%). The timer arm did no reclaim at all: 671 of 671 runs
  printed `not invoked`. The record gate preserves 51.4 assigned lanes per
  pass, and B skips 4.9 more.
- **No live task's lane was reseeded in POST** [m]. Downgrades and
  `--disk-pressure` passes were both 0, and all 70 same-task, same-lane
  verify pairs kept their seed. PRE had 2 such reseeds by the same method.
- **Free space fell in both weeks, at rates that cannot be told apart** [i].
  POST lost 93 GiB/day [−203, +17] against PRE's 120 [−210, −31] [m], and
  the CIs overlap almost entirely. The decline predates the cutover, so the
  cutover is not its sole cause. Whether the record gate adds to it is not
  separated. POST reached 1,172 GiB on 12-20, then recovered to 1,959 GiB at
  the snapshot [m]. No floor was reached. The plateau is not identifiable
  from one week [i], and large steps of up to +485 GiB are unexplained by
  either GC arm [m].
- **Seed cost doubled for reasons this report cannot attribute** [m].
  Whole-seed p50 went from 319 to 635 s, and POST is slower in each loaded
  concurrency stratum (1, 2, ≥3; stratum 0 is inconclusive at n = 8 and 5).
  POST has no clone split, because no seed record survives (task 7858).
- **A+ would buy little now** [i]. At most 17.7 resets/day and about
  1 CPU-h/day remain to remove. Its cost is the GC-clone seeds it moves onto
  task starts, each at the 854 s task-lane seed p50:
  - 0.43/day classified [m], about 6 minutes a day;
  - about 2.1/day as a scaled estimate, not a bound [i], about 30 minutes;
  - at most 17.7/day, one per GC delete [i], about 4.2 hours.

  It also needs a two-repo lock design. Task 7867's text assumes about
  15 seeds/day at about 167 s [r]. The seed time is off by a factor of 5. The
  seed count is above the scaled estimate, though under the ceiling.
- **The 14-day bound is untested** [m]. No lane reached it in the week. Its
  first effect is due about 12-29, 14 days after the flip [i].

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

## GC arms: resets, freed share, CPU, pass length

Script: `gc_arms.py.txt`. The orchestrator arm is attributed by
`-u orchestrator-reify` only. Fields are read by name with the grammar of
`orchestrator/src/orchestrator/warm_lane_gc_summary.py::parse_reclaim_summary`,
because PRE's reify copy and POST's dark-factory copy emit different field
sets. Every PRE pass has `reset removed preserved preserved_live_ref
reset_cold`. Every POST pass adds `preserved_assigned downgraded_assigned
skipped_unchanged`.

| row | timer OCT [r] | timer PRE [m] | timer POST [m] | orch OCT | orch PRE [m] | orch POST [m] |
|---|---:|---:|---:|---|---:|---:|
| runs or passes/day | – | 15.0 | 95.9 (671) | not logged | 10.3 (72) | 98.4 (689) |
| resets/day | 390 | 834 (5,838) | **0** | not logged | 568 (3,976) | **17.7** (124) |
| mean `skipped_unchanged`/pass (B) | – | field absent | – | – | field absent | 4.90 (max 12) |
| mean `preserved_assigned`/pass | – | field absent | – | – | field absent | 51.4 (max 57) |
| `downgraded_assigned` | – | field absent | – | – | field absent | 0 in all 689 passes |
| `reset_cold` | – | 0 | – | – | 0 | 0 |
| mean `preserved`/pass | – | 117.6 | – | – | 117.9 | 176.3 |
| `removed` (Pass 2) | 0 | 0 | – | – | 0 | 0 |
| pass length p50 / p90 / max, s | – | 1,878 / 13,154 / 29,416 | 0 / 1 / 1,174 | – | 1,856 / 20,288 / 36,473 | 9 / 111 / 5,207 |
| busy % (union of pass intervals) | 97 | 99.0 | 0.4 | – | 83.4 | 11.9 |
| deferred ticks/day | – | – | – | – | 0 | 26.6 (186) |
| killed passes (rc −15) | – | – | – | – | 5 | 2 |
| CPU-h/day | 5.5 (task text; Round 3: 4–7) | **8.67** `Consumed` | **0.003** | – | [i] 5.9–7.5 | [i] 0.18–1.07 |

Notes on the rows:

- **Timer POST** [m]. In all 671 POST runs, syslog shows
  `mode trash-and-emergency: free space … above the 200 GiB floor … not invoked`.
  It shows no `running: …warm-lane-gc.sh` line and no `disk-pressure` line.
  The only work done was 5 reaps of stale `.reseed-trash` entries. The 1,174 s
  run (12-19 20:54Z) used 10.1 s of CPU. The unit journal attributes the mode
  line to 622 of the runs (see Windows and data).
- **The orchestrator arm's resets fell 97%** [m], from 568 to 17.7/day. Of the
  689 POST passes, 68 reset anything, at most 9 lanes each. Across both arms,
  resets went from 1,402/day in PRE to 17.7/day in POST, −98.7%.
- **The record gate is doing the work** [m]. A POST pass preserves 51.4
  assigned lanes on average and judges 4.9 lanes unchanged (B). No lane
  reached the 14-day bound in the week: `downgraded_assigned` is 0 in every
  pass.
- **Deferred ticks** [m]. All 186 POST deferrals give the same cause, the
  preceding line `_run_warm_lane_gc_reclaim: merge-verify in flight (lease
  held) — deferring reclaim`. None says the script was not found or the pool
  storage was absent, so the GC never stopped. PRE has no deferrals. Its passes
  averaged 7,049 s, so few ticks came due.
- **Killed passes** [m]. All 7 are rc=−15, each at an orchestrator restart:
  PRE 12-09 02:22, 12-09 17:32, 12-12 19:30, 12-14 06:24 and 12-15 16:56
  (the cutover restart); POST 12-18 14:06:52 and 12-19 20:47:21Z.
- **Timer CPU** [m]. `Consumed` gives 60.68 CPU-h over PRE (105 runs),
  8.67 CPU-h/day. The kernel-accounted consumer
  `shared@reify-warm-lane-gc.service` (`consumer_cpu_usec`, task 10456) gives
  60.91 CPU-h, 8.70 CPU-h/day. In POST: `Consumed` 0.02 CPU-h for the week,
  kernel 0.01 CPU-h.
- **Orchestrator-arm CPU is inferred** [i]. The arm's processes run in
  orchestrator-reify's cgroup, so the only kernel-accounted record is
  `service@df-reify.slice`, which pools the whole daemon: 127.1 CPU-h/day in
  PRE, 92.2 in POST [m]. Two models, both calibrated on the timer arm's PRE
  runs, which ran the same script family:
  - model 1, CPU per reset: 37.4 CPU-s per reset (60.68 h / 5,838 resets).
    That gives PRE 3,976 resets → 5.90 CPU-h/day and POST 124 → 0.18 CPU-h/day.
  - model 2, CPU per busy wall-second: 0.370. That gives PRE 141.0 pass-hours
    → 7.45 CPU-h/day and POST 20.2 → 1.07 CPU-h/day. POST passes spend most of
    their time enumerating and checking stamps rather than resetting, so
    model 1 is the floor and model 2 the likelier ceiling.
  A fixed-plus-per-reset fit is not usable. Every PRE timer run reset about
  55–60 lanes, so the reset count has no leverage, and the fit gives a
  negative slope.
- **Both arms PRE vs OCT.** PRE's timer arm alone (834/day, 99.0% busy) ran
  more than OCT's 390/day at 97% busy. Round 4 already found a concurrent
  orchestrator arm that it could not count. PRE shows that arm at 568/day.

### Share of resets that freed bytes

Per-lane bytes are not logged. So each pass is bracketed by the last
pool-health `free=` sample at or before its start and the first at or after
its end, with brackets longer than the pass plus 15 min dropped. Then Δfree
(GiB, positive = freed) is regressed on the pass's reset count, by OLS. A
second fit adds the bracket length in hours, which absorbs accretion from
concurrent builds [m].

| arm, window | passes | resets | GiB freed per reset ± SE | with hours covariate | reset=0 passes, mean Δfree |
|---|---:|---:|---|---|---|
| orchestrator PRE | 72 | 3,976 | +2.05 ± 1.27 | +1.56 ± 1.41 | none had 0 resets |
| timer PRE | 105 | 5,833 | +0.59 ± 1.23 | −1.29 ± 1.43 | none had 0 resets |
| orchestrator POST | 689 | 124 | **+8.36 ± 1.12** | +10.26 ± 1.64 | n=621, −1.57 GiB |

- **OCT** [r]: 175 of 2,144 timer resets (8%) followed lane activity and
  freed about 19.6 GiB each, and 92% freed nothing (mean −0.34 GiB, SE 0.87).
  The implied mean is 0.08 × 19.6 + 0.92 × (−0.34) ≈ 1.26 GiB per reset [i],
  and both PRE arms are consistent with it.
- **POST** [i]: a reset now frees about 8–10 GiB on average, against 0.6–2
  in PRE. If a freeing reset still frees about 19.6 GiB, as in OCT, about
  43–52% of POST resets freed bytes, against roughly 3–10% in PRE. That fits
  the mechanism: B skips a lane unchanged since its seed (4.9 per pass), and
  the record gate shields the assigned lanes, so what is left to reset is
  mostly lanes that were built in.
- **Noise** [m]. A PRE pass is long (p50 31 min, p90 5.6 h), so its bracket
  takes in hours of accretion from concurrent builds. That is why both PRE
  slopes have CIs that span 0. POST passes are short (p50 9 s), so their
  brackets are short too (p50 5 min, p90 10 min, against PRE's p50 40 min and
  p90 5.7 h) and the fit is tighter. Those 621 reset=0 POST passes
  show −1.57 GiB per bracket, which is accretion and sampling noise alone.

## Between-phase resets of live tasks

Script: `between_phase.py.txt`. OCT's figure is "about 20/day between
phases" (Round 4) [r]. Round 4 counted timer resets with build-agent activity
on the lane within 6 h before and after. The agent-invocation lines it used
are not in this task's extracts, so that exact count is not repeated here.
Two independent counts are made instead, plus two cross-checks.

### (1) Mechanism count [m]

Dark-factory's copy resets an assigned lane in only two ways.

- **Past the 14-day bound, counted `downgraded_assigned`.** It is 0 in all
  689 POST passes.
- **A `--disk-pressure` pass.** POST had none:
  - The timer's emergency mode never engaged. All 671 POST runs printed
    `not invoked`. Syslog shows no `running:` and no `disk-pressure` line,
    and the timer journal has no `reset lane (disk-pressure)` line.
  - The orchestrator never passes `--disk-pressure`.
    `orchestrator/src/orchestrator/git_ops.py::GitOps._run_warm_lane_gc_reclaim`
    builds `reclaim --mount <pool>`, plus `--seed-script` when the project has
    one, and nothing else. The soft guard
    (`GitOps._run_warm_lane_soft_guard`, under
    `GitOps._warm_lane_soft_pressure_defer`) only defers new allocations; it
    runs no reclaim. The hard-floor path (`GitOps._warm_lane_disk_admission_blocked`)
    runs a plain reclaim. Neither could fire anyway: the POST minimum of the
    pool-health series is 1,172 GiB (PRE 2,100 GiB), far above the 500 GiB
    soft floor.

So the POST mechanism count is **0/day**. There is no disk-pressure
invocation to list.

The 124 POST resets are lanes the record gate did not class as assigned
[m, by the gate's contract in `orchestrator/scripts/warm-lane/warm-lane-gc.sh::_do_reclaim`].

### (2) Outcome count from the frozen ledger [m]

Method: ledger rows on `task/<id>` branches in `_lane-N` lanes, grouped by
(task, lane) and ordered by run start. Each consecutive pair is assigned to
the window holding the second row's start. A pair whose
`lane_seed.seed.seed_id` changed is excluded when the orchestrator journal
shows, between the two rows, a seeding acquire for that task and lane: route
`recycle`, `create_once_fresh` or `create_once_reattach`, or a steal. These
are the seeding members of
`orchestrator/src/orchestrator/lane_lifecycle.py::AcquireRoute`. The other
routes never seed. Whatever is left is a reseed between phases.

| window | pairs | same seed | no stamp | seed changed | by design | remainder |
|---|---:|---:|---:|---:|---:|---:|
| PRE | 93 | 90 | 0 | 3 | 0 | 3 (0.43/day) |
| POST | 70 | 70 | 0 | 0 | 0 | **0** |

The three PRE cases, read individually (runs.db events read-only):

| task | lane | first row ends | second row starts | gap | new seed started | live between? |
|---|---|---|---|---:|---|---|
| 8015 | `_lane-25` | 12-13 04:26:13Z | 12-13 05:07:02Z | 0.68 h | 04:40:34Z, inside a GC pass; one timer `[ok] reset lane` of `_lane-25` in between | yes: no task_completed or task_started in between |
| 11868 | `_lane-24` | 12-13 22:17:39Z | 12-14 04:56:13Z | 6.64 h | 23:48:31Z, inside a GC pass; one timer reset in between | yes, same test |
| 9751 | `_lane-43` | 12-11 09:10:50Z | 12-14 18:17:02Z | 81.1 h | 12-14 09:53:35Z, inside a GC pass; 66 timer resets in between | **no**: task_completed 12-11 10:09Z, task_started again 12-14 13:27Z, which then took the lane by `route=reuse` |

So PRE has **2 live-task reseeds in the week (0.29/day)** by this method, and
POST has none. No POST case exists to list.

### Cross-checks, and where the counts disagree

- **(3b) Round 4's shape, with verifies as the activity proxy** [m]. These are
  PRE timer resets of a lane that had a verify of the same task in that lane
  within 6 h before and within 6 h after. There are 2 (0.29/day), and they are
  the same two tasks, 8015 and 11868. This agrees with (2).
- **(3) Resets while the lane held an assignment** [m]. These are PRE timer
  resets that fell between an `acquire_warm_lane: route=` line for the lane
  and its next `release_warm_lane` or `release_lane_for_terminal_task` line.
  There are **4,795 of 5,558 (685/day)**. This does **not** agree with (2),
  and it is not reconciled here. The two count different things. reify keeps
  a lane assigned to its task across long idle stretches (Round 4: "All 56
  records say `assigned`"). So (3) counts every reset of a held lane, whether
  or not the task worked on both sides of it. (2) and (3b) count only resets
  with work visible on both sides, and they see only phases that ended in a
  verify. (3) is the upper bound on harm, and (2) and (3b) are the lower
  bound. OCT's ~20/day, which used agent activity rather than verifies, would
  fall between them [i].
- **For POST, the bound collapses** [m]. Mechanism (1) allows no reset of a
  record-assigned lane in POST, and none occurred. The lower bound (2) is 0
  of 70 pairs. So under the record gate the upper bound is 0 too, short of a
  stale record. That would be a lane that is live but whose record does not
  say assigned (task 7863 freshened the record on reuse), and nothing here
  shows one: every POST reset is accounted for by the gate.

## Free space: trend, floors, plateau

Script: `free_space.py.txt`. The source is the pool-health `free=NNNGiB`
5-minute series, from 12-08 to the snapshot, plus the snapshot `df`.

**Units.** df and pool-health print GiB (2^30 bytes). The task's "3.2 TB"
OCT figure is decimal: 3.2 × 10^12 bytes is 2,980 GiB [i, arithmetic]. The
anchors are esc-7865-1's flip-time figures [r]: 2,412 GiB at the 14:00–14:20Z
evidence check and 2,461 GiB at 19:55Z. The first POST sample reads 2,453 GiB
[m].

### Daily series [m]

| day (UTC) | PRE min / mean / max | | day (UTC) | POST min / mean / max |
|---|---|---|---|---|
| 12-08 (from 16:57) | 3,220 / 3,302 / 3,381 | | 12-15 (from 19:55) | 2,286 / 2,405 / 2,524 |
| 12-09 | 2,879 / 3,183 / 3,312 | | 12-16 | 2,074 / 2,313 / 2,477 |
| 12-10 | 2,798 / 3,012 / 3,178 | | 12-17 | 1,739 / 2,004 / 2,239 |
| 12-11 | 2,873 / 3,048 / 3,129 | | 12-18 | 1,680 / 1,869 / 2,040 |
| 12-12 | 2,793 / 3,069 / 3,129 | | 12-19 | 1,334 / 1,543 / 1,661 |
| 12-13 | 2,781 / 3,004 / 3,124 | | 12-20 | **1,172** / 1,525 / 1,898 |
| 12-14 | 2,100 / 2,574 / 3,013 | | 12-21 | 1,527 / 1,814 / 1,939 |
| 12-15 (to 16:57) | 2,120 / 2,328 / 2,511 | | 12-22 (to 19:55) | 1,600 / 1,794 / 2,096 |

- **POST minimum: 1,172 GiB at 2026-12-20T14:51Z** [m]. The PRE minimum was
  2,100 GiB at 12-14T20:00Z. At the snapshot, `df` read 1,959 GiB.
- **The series is not monotone** [m]. After the minimum, free space rose
  in steps. Seven 5-minute intervals in POST+ gained 150 GiB or more:
  12-18 02:15Z +169, 12-20 16:01Z +162, 12-20 17:37Z **+485**,
  12-20 21:27Z +174, 12-20 22:12Z +258, 12-21 00:28Z +153 and
  12-22 18:28Z +151. The largest, +485 GiB at 12-20 17:32→17:37Z, overlaps
  no orchestrator pass that reset anything (the passes at 17:31:08Z and
  17:41:56Z reset 0). The timer did nothing but print `not invoked`, and
  runs.db holds no worktree event in that interval. Its cause is not
  attributed here. Something other than the two GC arms frees, and consumes,
  hundreds of GiB on this pool.

### Slope [m]

| window | 5-min OLS (naive SE) | daily-mean OLS, 95% CI (t, n−2 df) |
|---|---|---|
| PRE | −119.4 GiB/day (2.2) | −120.4 [−210.4, −30.5], 7 days |
| POST | −92.0 GiB/day (2.4) | −92.9 [−202.7, +16.9], 7 days |
| POST+ (flip → snapshot) | −61.9 GiB/day (2.4) | – |

The 5-minute samples are strongly autocorrelated, so the naive SE is far too
small. The daily-mean CI is the honest one.

**The PRE and POST slopes cannot be told apart** [i]. The point estimates
are −120 GiB/day in PRE, with both arms resetting about 1,400 lanes/day, and
−93 in POST. But the CIs overlap almost entirely, and the POST CI includes
zero [m]. PRE's slope rests largely on its last two days. Its calendar-day
means held between 3,004 and 3,302 GiB through 12-13, then fell to 2,574 on
12-14 and 2,328 on 12-15 [m]. The decline predates the cutover, so the
cutover is not its sole cause. This data does not separate whether the
record gate contributes [i]. "Open / unverified" names one way it could.

### Floor events [m]

None. No sample in PRE, POST or POST+ is below 500 GiB (soft floor) or
200 GiB (emergency floor). The timer printed `not invoked` on all 671 POST
runs (see GC arms). The orchestrator's soft guard could not have reported
soft pressure, since free space never went below 1,172 GiB. Its defer line
is not in this task's extract pattern, so this rests on the series, not on
a log count.

### Plateau

**(a) Turnover-bounded accretion** [i]. Inputs, all from POST:

- lanes accreting: `preserved_assigned` averages 51.4 per pass. It was 51.6
  on the first day and 52.4 on the last [m].
- re-key rate: 278 acquires gave a `_lane-N` to a different task than its
  previous acquirer, 39.7/day over 57 lanes. Routes: recycle 241, reuse 173,
  reset_in_place_reattach 32, disk_backstop_reuse 2 [m]. (OCT: 32 of 56
  records re-keyed in 1.5 days, Round 7 [r].)
- lane lifetime: a tenure is one task's hold on a lane, from its acquire to
  the next acquire by another task. 278 tenures started in POST, censored at
  POST end. Mean 1.02 days, p50 0.54 days, steady-state mean age
  E[T²]/(2E[T]) = 1.24 days [m].
- per-lane accretion: the POST slope over the lanes accreting,
  92.9 / 51.4 = 1.81 GiB per lane-day [i]. That is net of what the GC and the
  recycle reseeds free.
- the 14-day bound: no lane reached it (`downgraded_assigned` = 0) [m].

Arithmetic, plateau ≈ free at the flip − lanes × accretion × lifetime:

- With the measured lifetime (mean age 1.24 d): 51.4 × 1.81 × 1.24 = 115 GiB,
  so the plateau would be about 2,461 − 115 = 2,346 GiB. **The data refute
  this variant.** The observed POST minimum, 1,172 GiB, is 1,174 GiB below
  it. Re-keyed lanes turn over in about a day, so whatever drove the 5-day
  decline is not bounded by their turnover.
- With the lifetime capped at 14 days: 51.4 × 1.81 × 14 = 1,302 GiB, a
  plateau of about 1,159 GiB. Because the per-lane rate was derived from the
  slope, this is the same as "decline at the POST slope for 14 days, then
  stop". It is a bound, not an independent estimate.
- esc-7865-1's projections [r]: at 62 GiB/lane × 43 lanes, about 640 GiB
  left; at the 122 GB historical mean, 1,580 GiB short. The POST minimum is
  1,289 GiB below the flip figure. That is about 25 GiB per preserved lane,
  under half the 62 GiB/lane assumption, and free space then recovered.

**(b) Saturating fit** [m], free(t) = F∞ + (F0 − F∞)·e^(−t/τ), on the 8
POST+ daily means (2,352, 2,062, 1,873, 1,611, 1,482, 1,784, 1,801 and
2,025 GiB). The best fit is τ = 1.0 d, F∞ = 1,750 GiB (SSE 194,421, AIC
86.8). The linear fit gives 2,072 − 49.8·t (SSE 422,444, AIC 91.0). The
saturating form is preferred by ΔAIC 4.2. But saturating fits at least as
good as the linear one span τ from 0.1 to 59.9 days and F∞ from −1,202 to
1,805 GiB, and the best fit is carried by the unattributed steps after 12-20.
**The plateau is not yet identifiable from one week.**

### Projections from the snapshot (1,959 GiB) [i], not predictions

| model | days to 500 GiB (soft) | days to 200 GiB (emergency) |
|---|---:|---:|
| linear, POST daily-mean slope −92.9/day | 15.7 | 18.9 |
| linear, the CI's steep end −202.7/day | 7.2 | 8.7 |
| linear, the CI's shallow end +16.9/day | never | never |
| linear, POST+ 5-min slope −61.9/day | 23.6 | 28.4 |
| linear, PRE slope −120.4/day | 12.1 | 14.6 |
| saturating best fit, F∞ 1,750 | never | never |
| turnover with the 14-day cap, plateau about 1,159 | never | never |

At the soft floor, the orchestrator only throttles new allocations. At the
emergency floor, the timer's `--disk-pressure` pass removes `target/` from
assigned lanes with no live process, as Leo accepted at 7865.

## Seed cost

Script: `seed_cost.py.txt`.

### (1) Whole-seed duration [m]

The method is Round 3's: distinct `lane_seed.seed.seed_id` in the frozen
ledger, `exited_at − started_at`, with seeds selected by `exited_at` in the
window. Every seed in both windows has mode `fresh-checkout`.

| lane class | PRE n, p50 / p99 (s) | POST n, p50 / p99 (s) |
|---|---|---|
| all | 139, **319 / 1,722** | 88, **635 / 2,479** |
| `_lane-N` | 73, 289 / 1,880 | 43, 854 / 2,502 |
| `_spec-N` | 22, 292 / 899 | 13, 541 / 2,077 |
| `_mainprobe-*` | 29, 400 / 1,415 | 32, 448 / 1,848 |
| other | 15, 402 / 1,256 | 0 |

OCT [r]: Round 3's whole-seed p50 was 148 s and p99 899 s (n=401,
10-15 → 10-30). Round 5's clone p50 was 118.6 s in W44.

**Whole-seed time roughly doubled from PRE to POST** [m]. The rise holds
within each concurrency stratum, so it is not a shift in load mix (see (3)).
The two windows sample different seeds, though. The ledger sees only seeds a
verify followed in the same lane. In PRE that includes the occasional timer
sweep seed that a reuse kept. In POST every seed is an acquire-path or
orchestrator-pass seed. The cause of the rise is not established here; see
"Open / unverified".

### (2) Clone vs post-clone [m]

These come from `REIFY_SEED_TIMING` records, deduped on (lane, started_at)
as reify `docs/notes/pruned-warm-base-seed-time-2026-12.md` §11 directs.
The records per source:

- timer journal: 363 (extract rc=0);
- syslog: 371 (rc=1, 3 malformed);
- PRE orchestrator journal: 46 (rc=1, 1 malformed);
- POST orchestrator journal: 0 (rc=0).

That is 409 distinct records.

- **PRE**: 378 records, all started between 12-14 09:29Z and 12-15 16:50Z.
  Task 11508's record began on 12-14, so this covers 31 h of PRE, not the
  week. 363 are `_lane-N` and 15 `_spec-N`, from base gens 661–663. Most
  (332) came from the timer arm's sweep.
  - clone: p50 **173 s**, p99 1,375 s;
  - post-clone (`seed_secs − clone_secs`): p50 **75 s**, p99 769 s;
  - whole: p50 256 s, p99 1,902 s.
- **POST: 0 records.** The 31 records outside both windows all started in
  the 2 h 58 min gap, the last at 19:44:44Z. The POST split is not measurable
  beyond the records found, which is none, and it is not imputed. The reasons:
  - the timer arm does not seed in trash-and-emergency mode;
  - the orchestrator arm drops a pass's stderr on rc=0
    (`orchestrator/src/orchestrator/warm_lane_gc_summary.py::log_reclaim_outcome`);
  - the acquire path keeps only `[warn]` and `[error]` seed lines;
  - POST's two killed passes carried no record;
  - dark-factory task 7858, which would log per-seed records, is pending.
- OCT [r]: Round 5's W44 clone p50 was 118.6 s, and Round 3's whole-seed p50
  148 s and p99 899 s. PRE's 31-hour sample has a slower clone (173 s) than
  W44 had.

### (3) ms per entry at equal verify concurrency

**Entries per generation** [m]. At the snapshot only `target.gen.670`
exists, with 30,583 entries (`find … -mindepth 1`, rc=0, no errors). By
comparison, gen.602 had 164,254 (Round 5) and gen.658/659 had 107,996 (reify
note §9) [r]. Missing, so not estimated:

- the gens that served POST seeds: 664 (6 seeds), 665 (32), 666 (20),
  667 (13), 668 (1) and 669 (12);
- gen 663 (2 PRE seeds);
- the gen of the other 137 PRE ledger seeds, whose stamps carry no
  `base_gen` because they predate reify 9611.

**Concurrency** is the number of ledger verify runs whose interval overlaps
the seed's own [m]:

| stratum | PRE n, whole p50 / p99 (s) | POST n, whole p50 / p99 (s) |
|---|---|---|
| 0 | 8, 27 / 329 | 5, 31 / 138 |
| 1 | 22, 444 / 1,716 | 9, 587 / 2,012 |
| 2 | 59, 259 / 1,428 | 35, 549 / 2,294 |
| ≥3 | 50, 392 / 1,735 | 39, 1,096 / 2,504 |

- **ms per entry** is measurable for 4 seeds only: the POST seeds from
  gen.670, all in stratum 0, at about 1 ms per entry for the whole seed
  (p50 31 s / 30,583). No PRE seed has a known entry count. So ms/entry
  cannot be compared across windows within any stratum, and no clone ms/entry
  exists, since no record has a gen still present.
- **Within each stratum with work in it, POST is slower** [m]: ×1.3 in
  stratum 1, ×2.1 in stratum 2 and ×2.8 at ≥3. Stratum 0 is flat (27 → 31 s)
  but has n = 8 and 5, which is inconclusive.
- **Cross-check against runs.db `verify_admission_heartbeat`** [m]. For the
  139 seeds with a heartbeat within 5 min of their midpoint, the heartbeat
  lists exactly 1 holder every time, whatever the ledger stratum. It records
  the local admission slot, not overall verify concurrency, so it cannot
  confirm or refute the ledger strata.

### (4) Seed-lock timeouts [m]

| window | rc=124 seed-lock timeouts | acquire lane-lock refusals (30 s, requeue) | steal-retry `lane_lock_contended` |
|---|---|---|---|
| PRE | 0 | 45 (6.4/day), 13 lanes | 4 |
| POST | **2** (0.29/day) | 56 (8.0/day), 12 lanes | 0 |

- **The two POST timeouts** were both `acquire_spec_lane` on `_spec-0`, at
  12-17 13:42:31Z and 12-19 21:14:56Z. Each is logged twice:
  `_seed_warm_lane: timed out after 30.0s waiting for …/_spec-0.lock (rc=124)`,
  then `seed waited 30.0s … — releasing it; trying another FREE _spec- lane`.
  Neither led to a `cold_build_fallback` event.
- **Earlier rc=124 events** [m]: runs.db's `spec_lane` / `seed_failed`
  rc=124 fallbacks at 12-06 20:12Z and 12-08 06:16Z both predate PRE.
- **Overlap with GC passes** [m]. All 2 POST timeouts and all 56 POST
  refusals fell inside an orchestrator GC pass, against a pass duty cycle of
  11.9%. **Inference** [i]: the GC pass holds lane locks long enough to make
  acquires wait out their 30 s. The lines name the kernel flock holder by pid
  only, and that pid was not resolved to a process, so this stays an
  inference. In PRE both arms were busy about 99% of the time, so the 100%
  overlap there carries no information.

### (5) Cold-fallback verifies [m]

| window | runs.db `cold_build_fallback` | ledger rows in unseeded `_merge-<hex>` lanes |
|---|---|---|
| PRE | 0 | 2 (0.29/day) |
| POST | 3 (0.43/day): `main_probe_seed` / `seed_failed` / "warm seed failed (rc=-15)" at 12-18 14:06:54Z (×2) and 17:59:07Z | 2 (0.29/day) |

**None of the three POST fallbacks was GC contention** [m]. rc=−15 is
SIGTERM, and each coincides with an orchestrator-reify stop:

- 14:06:52Z: the same instant the GC pass in flight was killed with rc=−15;
- 17:59:07Z: `systemd[2626]: Stopping orchestrator-reify.service` and
  `SIGTERM received — cancelling main task`.

In each case the main-probe seed was killed by the shutdown.

## Reuse-route warmth: own target vs GC clone

Script: `reuse_warmth.py.txt`. This sizes A+ (delete instead of reseed, plus
seed-if-absent in `GitOps._reuse_warm_lane`).

### Step 1: routes [m]

| route | PRE total, /day | POST total, /day | OCT [r] (Round 4, syslog, total over its window) |
|---|---|---|---|
| recycle (seeds) | 334, 47.7 | 241, 34.4 | 65 |
| reuse | 135, 19.3 | 173, 24.7 | 30 |
| reset_in_place_reattach | 38, 5.4 | 32, 4.6 | 54 |
| disk_backstop_reuse | 0 | 2, 0.3 | – |
| `_reuse_warm_lane: reused` lines | 173 | 207 | – |

No `create_once_*` route occurred in either window. The seeding routes are
recycle and create_once_* (`orchestrator/src/orchestrator/lane_lifecycle.py::AcquireRoute`).
The non-seeding reuses total 173 in PRE and 207 in POST, matching the
`reused` lines.

### Step 2: what `target/` each reuse found [m]

For each non-seeding reuse, take the first ledger verify by the same task in
the same lane after it, before another task acquires the lane. Its seed is
classed as:

- **OWN_TARGET**: the same `seed_id` as the task's previous verify in that
  lane.
- **OWN_ACQUIRE_SEED**: seeded by this task's own earlier seeding acquire.
  The route line is logged when the acquire returns, after its seed, so the
  match spans the seed's interval ±15 min. The lane was preserved across the
  task's phases, which is the record gate working as meant.
- **ACQUIRE_SEED**: seeded by another task's seeding acquire, for example a
  reattach onto a lane another task had recycled.
- **GC_CLONE**: not an acquire seed, and started inside a GC pass or run that
  reset at least one lane.
- **UNATTRIBUTED**: none of the above.
- **UNKNOWN**: no such ledger row exists.

| class | PRE events, distinct seeds | POST events, distinct seeds |
|---|---:|---:|
| OWN_TARGET | 1, 1 | 3, 2 |
| OWN_ACQUIRE_SEED | 5, 5 | 21, 14 |
| ACQUIRE_SEED | 3, 2 | 7, 4 |
| **GC_CLONE** | **36, 26 (3.7 seeds/day)** | **5, 3 (0.43 seeds/day)** |
| UNATTRIBUTED | 0, – | 6, 1 |
| UNKNOWN (no ledger row) | 128, – | 165, – |

Events and seeds differ because a task that reuses a lane several times
before its next verify maps every one of those reuses to the same first
verify, and so to the same seed. In every class the distinct seeds equal the
distinct first-verify rows, keyed on (lane path, `started_at`).

- The PRE GC_CLONE attribution is loose. Resetting passes of the two arms
  together covered 307.7 pass-hours in the 168-hour window, so almost any
  seed starts inside one. The rule still holds: these seeds came from no
  acquire, and the GC was the only other seeder. In POST, resetting passes
  covered 17.1 h, so the attribution is tight.
- Most reuses (128 PRE, 165 POST) have no later ledger row in that lane. The
  task's next verify ran elsewhere, on the remote runner or in another lane,
  or never ran.

### Step 3: warmth per class [m]

Every row with a first build has `basis` `verify-step-end`, and there are no
`fingerprint-mtime` rows. The agent cargo shim is off while agent CPU
governance is off (reify `docs/notes/verify-instrumentation-ledger.md`), so
nothing is pooled across bases. Each class's figures are taken once per
distinct first-verify row, so a row reached by several reuses counts once;
the reference block follows the same rule.

| class | PRE n, seed→first-build p50 / p90 (s), units written p50 | POST n, s→fb p50 / p90 (s), units p50 |
|---|---|---|
| OWN_TARGET | 1, 7,207, 1,703 | 2, 222,210 / 365,797, 3,442 |
| OWN_ACQUIRE_SEED | 5, 12,349 / 27,362, 888 | 14, 59,421 / 145,417, **891** |
| ACQUIRE_SEED | 2, 14,630 / 17,762, 1,662 | 3, 194,151 / 280,646, 1,161 (plus 1 row with no first build) |
| GC_CLONE | 26, 14,906 / 26,349, **886** | 3, 36,960 / 74,657, 1,069 |
| UNATTRIBUTED | – | 1, 18,135, 1,381 |
| reference: first verify after a seeding acquire | 58, 12,761 / 24,590, **844** | 37, 29,027 / 118,625, 904 |

- **seed_to_first_build_secs** under `verify-step-end` runs from the seed's
  exit to the end of the first verify cargo step. That is mostly agent time
  and idle time between the seed and the verify, hours to days, so it does
  not measure warmth. It is longer in POST for every class because preserved
  lanes keep their seeds across phases.
- **units_written_since_seed** is the closer warmth proxy. It counts every
  build since the seed, so it grows with work done, not only with coldness.
  In PRE a GC clone (886, 26 rows) is no different from a task's own acquire
  seed (888, 5 rows) or a fresh acquire seed (844, 58 rows). In POST, the 3
  GC-clone rows read 1,069, against 891 for own acquire seeds (14 rows) and
  904 for a fresh acquire seed (37 rows). Three rows are too few to tell
  apart.
- **What a GC clone is worth over no target at all** cannot be measured from
  these rows. No reuse in either window found an empty `target/`, so there
  is no cold arm to compare.

### Step 4: A+ inputs

- **GC-clone seeds** [m]: 3 distinct seeds from 5 reuse events in POST
  (0.43/day), against 26 from 36 in PRE (3.7/day). These are what would
  become seed-if-absent acquires under A+: a GC reset becomes a delete, and
  only the first reuse after it would seed, because later reuses of the lane
  find the target.
- **Scaled estimate** [i], not a bound: distinct GC-clone seeds per
  classified reuse event, times every non-seeding reuse event, over 7 days:
  3 × 207 / 42 / 7 = 2.1/day. The 207 include the 42 classified reuses. It
  applies two rates taken from the 42 classified reuses to the 165 reuses
  with no ledger row: the GC-clone share (5 of 42) and the seed sharing
  (3 seeds per 5 events). Either rate can be higher among those 165, so
  2.1/day can be exceeded.
- **Ceiling** [i], from a measured count: under A+, only a GC delete leaves
  a lane without a target, since no `--disk-pressure` pass ran in POST. Each
  delete is followed by at most one seed-if-absent. So A+ seeds cannot
  exceed POST's resets: 124 in the week, 17.7/day [m]. This assumes A+
  deletes the lanes POST reset.
- So A+'s cost base is 0.43 GC-clone seeds/day classified, about 2.1/day
  scaled, and at most 17.7/day.
- **Task-lane whole-seed p50** [m]: 854 s (p99 2,502 s, n=43, POST; see Seed
  cost). It covers every `_lane-N` seed, from acquires and orchestrator
  passes alike, so it is not an acquire-path-only figure. PRE was 289 s. At
  the three figures above, the seed time a day is [i]:
  - classified: 3/7 × 854 = 366 s, about 6 minutes;
  - scaled: 3 × 207 / 42 / 7 × 854 = 1,804 s, about 30 minutes;
  - ceiling: 124 / 7 × 854 = 15,128 s, about 4.2 hours.
- **Gate 7867's assumption** [r], from task 7867's text: A+ "moves about 15
  seeds/day onto task acquire at about 167 s each". Measured against it:
  - the GC-clone seeds are 0.43/day classified and about 2.1/day scaled, not
    about 15. Only the 17.7/day ceiling admits 15;
  - the task-lane seed p50 is 854 s in POST, not 167.
  - The seeding acquires already on task critical paths run 34.4/day in POST,
    all recycle.
- **Warmth difference, own target vs GC clone** [m]: none detectable. In PRE
  a GC clone wrote 886 units (26 rows) against 888 for a task's own acquire
  seed (5 rows). POST has only 3 GC-clone rows (1,069 against 891, 14 rows).
  Under A+, a GC-clone reuse would get a fresh acquire seed instead, and a
  fresh acquire seed wrote the same units (844 PRE, 904 POST). The cost of A+ is the seed time it adds to
  the critical path. On this proxy, warmth is no reason against it.

## What the numbers say about A+

A+ means: delete a lane's `target/` instead of reseeding it, and seed if
absent in `GitOps._reuse_warm_lane`. Only figures from the sections above
are used.

**Benefit: what delete would remove from the orchestrator arm in POST.**
Task 7867's text says A+ "would shrink passes to minutes" [r]. POST passes
are already p50 9 s and p90 111 s [m], so that benefit has largely been
delivered by the record gate and B.


- 17.7 resets/day, each a reseed under the lane lock [m].
- 0.18–1.07 CPU-h/day [i] (GC arms, two models).
- A pass length of p50 9 s, p90 111 s, max 5,207 s, and 11.9% busy [m].
  Most of that time is enumeration and stamp checks, which delete would not
  remove.
- Lock holds. All 56 POST acquire lane-lock refusals and both rc=124 seed
  timeouts fell inside an orchestrator pass [m]. Delete would end each lock
  hold without a seed, which shortens it [i].
- **Bytes.** A reset frees +8.4 ± 1.1 GiB on average in POST, and that
  figure is net of the reseed's clone [m]. Delete would also free the clone's
  own unique bytes. A reflink clone shares its data extents with the base, so
  that is metadata-scale [i]. It is not measured here: no instrument
  separates it, and the regression's SE (1.1 GiB per reset) is larger than
  it could plausibly be.

**Cost: what A+ moves onto the task's critical path.**

- GC-clone seeds added to task starts, each at the task-lane whole-seed p50
  of 854 s (all `_lane-N` seeds; Reuse warmth, step 4):
  - classified: the 3 distinct GC-clone seeds found in the week,
    3/7 = 0.43/day [m]. That is 3/7 × 854 = 366 s, about 6 minutes a day.
  - scaled estimate, not a bound: the classified rates applied to the 165
    unclassified reuses, 3 × 207 / 42 / 7 = 2.1/day [i]. That is
    3 × 207 / 42 / 7 × 854 = 1,804 s, about 30 minutes a day, and it can be
    exceeded.
  - ceiling: each GC delete leaves at most one lane to seed if absent, so at
    most POST's 124 resets, 17.7/day [i]. That is 124 / 7 × 854 = 15,128 s,
    about 4.2 hours a day.
- Warmth is not a cost. A fresh acquire seed wrote as many units after it as
  a GC clone did (Reuse warmth, step 3) [m].
- The lock design 7867's text names: seed-if-absent in `_reuse_warm_lane`
  must take the lane lock and coordinate with gc's delete in both repos. That
  is design work, not a measured cost.

**Disk.** The plateau is not identifiable (Free space), and the decline is
not bounded by lane turnover [m]. A+ changes neither of the two things the
disk depends on here. The 51.4 preserved assigned lanes are untouched by A+,
and the clone bytes a delete would add back are metadata-scale. So the
plateau question is not expected to move under A+ [i].

**What POST already removed** (OCT → PRE → POST; [r] → [m] → [m]):

| measure | OCT | PRE | POST |
|---|---|---|---|
| timer resets/day | 390 | 834 | 0 |
| orchestrator resets/day | not logged | 568 | 17.7 |
| GC CPU-h/day | 5.5 (timer only) | 8.67 timer + [i] 5.9–7.5 | 0.003 timer + [i] 0.18–1.07 |
| busy % | 97 (timer) | 99.0 timer, 83.4 orchestrator | 0.4 timer, 11.9 orchestrator |
| distinct GC-clone seeds/day (classified; the lower bound of A+'s cost base) | – | 3.7 | 0.43 |
| live-task reseeds/day, lower bound | about 20 (other method) | 0.29 | 0 |

**Evidence verdict for gate 7867.** The decision is Leo's. What the numbers
support:

- **They favour keep.** The cutover removed 98.7% of resets: 1,402/day in
  PRE, 17.7/day in POST. It removed nearly all GC CPU: about 15 CPU-h/day in
  PRE (8.67 measured plus the 5.9–7.5 inferred), at most about 1.1 in POST.
  No live task's lane was reseeded in POST. A+'s remaining benefit is at most
  17.7 resets/day and about 1 CPU-h/day. Its cost is the seed time it adds
  to task starts, at 854 s a seed [i]:
  - about 6 minutes a day at the 0.43 GC-clone seeds/day classified;
  - about 30 minutes at the scaled estimate of 2.1/day;
  - at most about 4.2 hours at the ceiling of 17.7/day.

  A+ also needs a lock design in two repos. Nothing here makes that trade
  favourable. The direction rests on how little is left to remove, not on a
  measured A+ cost. At the classified figure the margin is narrow, and a
  higher true cost would only strengthen keep.

  The status quo already puts lock waits on task acquires: the 56 POST
  lane-lock refusals, each a 30 s wait inside a GC pass, cost at least
  8.0 × 30 = 240 s, about 4 minutes, a day [i] (Seed cost, (4)). A+ would
  shorten those lock holds by an amount no figure here sizes.
- **The 14-day bound cannot be judged yet.** No lane reached it in the
  week: `downgraded_assigned` is 0 in all 689 passes. Its first effect is due
  about 12-29, 14 days after the flip.
- **The floors were not exercised.** The POST minimum was 1,172 GiB, above
  the 500 GiB soft floor and the 200 GiB emergency floor. The decline,
  −93 GiB/day in POST with a CI that includes 0, predates the cutover:
  PRE was −120 GiB/day, and the two slopes cannot be told apart. Its cause
  is not established, nor is whether the record gate adds to it. The plateau
  is not identifiable from one week. The linear projection to the soft floor is
  15.7 days from the snapshot, 7.2 days at the CI's steep end and never at
  its shallow end. That is a reason to re-measure free space at the 14-day
  mark (gate 3078's soak), not evidence for changing a floor now.
- **Seed cost moved, but not because of the GC.** Whole-seed p50 doubled
  (319 → 635 s), within every concurrency stratum with work in it. POST's
  only runs.db cold fallbacks were the three killed by orchestrator stops.
  Its 2 verifies in unseeded `_merge-<hex>` lanes equal PRE's 2. The two
  seed-lock timeouts did not fall back cold. Neither A+ nor a rollback
  addresses the doubling, whose cause is open.

## Open / unverified

- **POST clone/post-clone split.** No POST seed record exists. The timer
  arm does not seed in trash-and-emergency mode, the orchestrator arm drops
  stderr on rc=0, and the acquire path keeps only warn/error lines.
  Dark-factory task 7858 is pending. Until it lands, POST seed cost is
  whole-seed only.
- **Orchestrator-arm CPU is inferred**, from 0.18 to 1.07 CPU-h/day in POST.
  Its processes share `service@df-reify.slice` with the whole daemon.
- **The freed-bytes regression is noisy.** Long PRE passes take in hours of
  concurrent accretion, so both PRE CIs span 0. The POST fit (n=689) is
  tight, but its implied "43–52% freed" assumes OCT's 19.6 GiB per freeing
  reset still holds.
- **The plateau is not identifiable yet.** The decline's driver is unknown.
  Seven POST+ steps of +150 GiB or more were seen, the largest +485 GiB at
  12-20 17:32→17:37Z, which neither GC arm explains. Something else on the
  pool frees and consumes hundreds of GiB.
  - One candidate is not separated: base-generation churn together with
    longer lane retention. Seven base generations (664–670) served POST's
    88 ledger seeds in one week [m] (Seed cost, (3)): 84 from 664–669 and 4
    from gen.670.
  - A reflink lane shares extents with the generation it was cloned from.
    So a lane the record gate now keeps longer could keep an older
    generation's extents allocated after the base has moved on [i]. That is
    a way the gate could feed the decline.
  - No instrument here measures the bytes a retired generation still pins.
    PRE's generation churn is unknown, because 137 of its ledger seeds carry
    no `base_gen`. So this candidate is neither confirmed nor excluded.
- **Between-phase counts disagree in PRE.** The ledger and verify-bracketed
  counts give 2 cases (0.29/day). The assigned-interval count gives 685/day.
  They measure different things (Between-phase resets), and they are not
  reconciled here. Round 4's agent-activity count was not repeated: its input
  lines are not in this task's extracts.
- **Whole-seed doubling, PRE → POST.** It holds at equal ledger concurrency.
  Candidates not separated include device load, base generation (only
  gen.670's 30,583 entries are known), and the different seed populations
  each window samples.
- **Lane-lock refusals and GC passes.** All 56 POST refusals overlap an
  orchestrator pass, against an 11.9% duty cycle. The flock holder is logged
  by pid only and was not resolved to a process.
- **PRE had no B** (reify 9611 landed 4 h before PRE ended). So no
  PRE → POST change is attributable to B alone.
- **The timer journal lost the lines of 49 POST runs.** Syslog was used for
  the timer's POST counts.

## Queries (all read-only)

Snapshot 2026-12-23T10:26:59Z. Scripts are in
`plans/warm-lane-gc-post-cutover-remeasure/`, run with `python3 -I <file>`
from any directory. `gc_arms.py.txt` runs first, because it writes
`/tmp/7866-gc.json`.

| what | command | rc | count |
|---|---|---|---|
| snapshot | `date -u; df -BG /home/leo/src/warm-lanes` | 0 | 1,959 GiB available |
| orchestrator journal, PRE | `/tmp/7866-bin/orch_chunks.sh pre 1796749035 7` (README (a)), then `cat` of the 7 chunks | 0 for every chunk | 2,782 lines |
| orchestrator journal, POST | `/tmp/7866-bin/orch_chunks.sh post 1797364528 7` | 0 for every chunk | 4,227 lines |
| timer journal | `journalctl --user -u reify-warm-lane-gc.service --since '2026-12-08 16:57:15 UTC' --until '2026-12-23 10:26:59 UTC' -o short-iso` | 0 | 180,921 lines |
| syslog | `( zcat /var/log/syslog.2.gz; cat /var/log/syslog.1 /var/log/syslog ) \| grep -a -F -e reify-pool-health-alert.sh -e REIFY_SEED_TIMING -e 'acquire_warm_lane: route='` | 0 (PIPESTATUS 0 0) | 6,515 lines |
| syslog sweep lines | `cat /var/log/syslog.1 /var/log/syslog \| grep -a -F warm-lane-gc-sweep` | 0 (0 0) | 38,461 lines |
| ledger | `cp /home/leo/src/reify/data/verify-logs/verify-runs.jsonl /tmp/7866-verify-runs.jsonl` | 0 | 6,123 lines, 1 unparseable |
| seed records, timer journal | `python3 /home/leo/src/reify/scripts/seed_timing_record.py extract /tmp/7866-timer.log` | 0 | 363 |
| seed records, syslog | same, on `/tmp/7866-syslog-all.log` | 1 | 371, 3 malformed reported |
| seed records, orchestrator PRE | same, on `/tmp/7866-orch-pre.log` | 1 | 46, 1 malformed |
| seed records, orchestrator POST | same, on `/tmp/7866-orch-post.log` | 0 | 0 |
| base gen entries | `find /home/leo/src/warm-lanes/base/target.gen.670 -mindepth 1` | 0, empty stderr | 30,583 |
| runs.db events | `sqlite3` via `file:/home/leo/src/reify/data/orchestrator/runs.db?mode=ro`: `cold_build_fallback`, `verify_admission_heartbeat`, and `task_completed`/`task_started` for the between-phase cases, in `seed_cost.py.txt` and `between_phase.py.txt` | 0 | cold_build_fallback: PRE 0, POST 3; heartbeats 1,840 |
| consumer CPU | `file:/home/leo/src/dark-factory/data/load-samples.db?mode=ro`, `consumer_cpu_usec` for `shared@reify-warm-lane-gc.service` and `service@df-reify.slice`, in `gc_arms.py.txt` | 0 | 19,085 PRE and 64 POST rows for the timer unit |
| reify history | `git -C /home/leo/src/reify log --grep=9611` | 0 | "Merge task/9611 into main" at 2026-12-15T12:55:55Z |
| timer drop-in | `systemctl --user cat reify-warm-lane-gc.service` | 0 | `df-sweep.conf`: trash-and-emergency, floor 200 |

Script outputs, reproducible while the extracts exist: `/tmp/7866-gc-arms.out`,
`/tmp/7866-between.out`, `/tmp/7866-free.out`, `/tmp/7866-seed.out`,
`/tmp/7866-reuse.out`.
