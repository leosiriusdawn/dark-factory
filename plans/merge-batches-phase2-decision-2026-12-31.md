# Merge batches, phase 2: what is built and what is not

**Status:** decided. Leo's ruling of 2026-12-31 on gate task 11058 (escalation esc-11058-1). This note is the
gate's deliverable: the readout's numbers, the parts of phase 2 that are not built, and the measurement that
reopens each one. The ruling record is `data/escalations/rulings-2026-12-31.md`, section "11058 phase 2".

Phase 1 (`plans/merge-pool-batches-prd.md`) finds the culprit of a failed batch by re-running only the failing
checks. Its section 9 left three things to a design gate: what a merge request is built on when the work ahead
of it fails, a statistical fallback for failed batches that cannot be scanned, and larger batch caps. The
structural redesign of `plans/merge-lane-verify-base-class-2026-12-08.md` (its option C) was sent to the same
gate.

## How it was measured

A team of five read-only seats, 2026-12-30, on dark-factory's and reify's `runs.db`. Window unless a line says
otherwise: 2026-12-16 20:00Z to 12-30 20:00Z. Neither merge lane ran from 12-27 17:14Z to 12-29 16:39Z, so the
window holds 12.0 days of lane activity. Code read at main d8cd185dc6.

Counting rules. A verify is one `merge_verify` row (seconds in `data.duration_ms`) or one
`merge_verify_cancelled` row (`data.elapsed_ms`), attributed by its end time. "Verify seconds" is the sum of
both: 931,641 s on dark-factory and 668,832 s on reify. A landing is a `merge_finalized` row with state `done`.
Waiting is measured per landed request, keyed by request id, from its first `merge_queued` row. The host of an
adoption cancel is not on its row; it was recovered from `merge_heartbeat` leases.

## What the lane looks like

| | dark-factory | reify |
|---|---|---|
| Landings a day | 45 | 27 |
| Verifies with one request | 85.6% | 93.5% |
| Largest batch (caps: 12 new, 24 in all) | 10; one of 12 on 12-16 | 4 |
| Only one request waiting at dispatch | 85.5% | 92.7% |
| Queued to first verify start, p50 / p90 (12-15 to 12-29) | 0.9 / 32 min | 0.3 / 21 min |
| Queued to landed, p50 / p90 (12-15 to 12-29) | 36 / 105 min | 36 / 83 min |
| Merge-verify hours per landing | 0.48 | 0.58 |
| Verify seconds stopped by adoption | 20.3% | 16.3% |
| Verify seconds cancelled behind a failure | 2.4% | 2.5% |
| Failed batches | 11, all scanned, 5 scans settled nothing | 6, none scannable |
| Scanned tree cost, share of a verify | 0.097 | no scans |
| Chained builds cut short | 0 of 56 | 0 of 22 |

Batches are small because few requests wait: a free host takes each arrival at once, and the batch rule took
every waiting request in 684 of 686 dispatches. The long waits in the window were on 12-16 to 12-18, when a
docs-only landing held the merger while remote hosts sat idle; task 14035 fixed that on 12-22.

The older figure "median queue wait 0" does not measure waiting. It ends when the merger picks a request up,
before any host or verify, and it leaves out requests taken into a batch as followers.

## The eight questions and the ruling

1. **What a request is built on when work ahead fails: nothing is built.** In the 14 days to 12-29, 27 verifies
   started on a request that had already failed: 19,965 s, 1.2% of verify time on both projects. Refusing such a
   base saves nothing by itself, because when a failed request reaches the front the lane tears down every
   verify behind it, whatever it was built on (`merge_lane/worker.py::SpeculativeMergeWorker._verifier_loop`).
   Reify showed it on 12-18: a request rebuilt on a good base was cancelled one second after that base landed.
   Narrowing the tear-down first and then changing the base rule recovers at most 0.63%. The whole redesign is
   10 to 14 source files and 20 to 30 test files for an upper bound of 0.84% on dark-factory and 2.27% on
   reify, most of the reify figure being one incident on 12-29. Tasks 7358, 8977 and 9039 were closed as
   overtaken; 12568 stays open pending one test scene; gate 12425 stays open.
2. **Two lane bugs are promoted.** Task 9341: a front request whose verdict is in is not landed until another
   verify ends or a request arrives. 13 to 15 stalls on dark-factory and 8 to 14 on reify in 14 days, about 3.5
   and 3 hours of delay, the worst 68 minutes with a host free. Task 12864: a request answered `blocked` can
   have its commit land during an adoption's teardown.
3. **The workstation takes a merge verify only when no remote host is reachable.** The adoption figure is the
   workstation losing races: it takes the overflow and runs a verify in 63 minutes at the median, against 24 on
   the remote server and 28 on the laptop. 58 of dark-factory's 78 stops and 80% of the seconds were workstation
   runs; of its 96 merge verifies, 20 landed on their own verdict. Adoption itself is a saving (letting those
   verifies finish would add 9.6%), and building requests side by side again would cost more than today, so the
   always-stack ruling of task 11002 stands. Two independent replays put verify host-seconds about a fifth lower
   and the average landing 2 to 5 minutes sooner with the workstation out; about 7% of requests land over 10
   minutes later, and the gain disappears if remote verifies become about 10% slower. Built as task 15764,
   switched on for dark-factory by tasks 15773 and 15775, read after a week by task 15778, which files reify's
   switch if the week is no worse.
4. **The measurement-only lineage rule (task 13293) stays in service**, as the instrument for question 1. It
   judges docs-only requests that ride the pipeline (task 15766), and its follow-ups 14966, 14967 and 15438 were
   promoted.
5. **The statistical fallback is dropped; reify's failed batches are made scannable.** Reify's 6 failed batches
   cost 26,059 s of follow-up verifies. A perfect oracle would save about 3% of reify's verify time. All six
   failed on named shell tests that the orchestrator already receives by name, so the scan can run them: tasks
   15765 and 15772 here, 13310 and 13311 in reify.
6. **Not built:** larger caps, skipping a request that does not merge into a batch, a binary search when
   scanned trees are expensive, two scans at a time, and scans on the laptop. Triggers below.
7. **The dashboard's Chain rounds panel will show what followed a failed batch.** Planned as revision 6 of
   `plans/merge-chain-visibility-prd.md` (task 15777).
8. **One self-renewing re-read checks the triggers, tied to load** (task 15776). Three instrument fixes come
   first: tasks 15767 and 15768 (the lane records the right host) and 15769 (the readout measures waiting to the
   first verify, counts finished verifies thrown away, and prints the trigger figures).

## What reopens each part that was not built

Read per project on a 7-day window with at least 5 days of lane activity.

| Part | Reopened when |
|---|---|
| Narrow the tear-down to requests built on the failure | cancelled-behind-a-failure plus thrown-away passed verifies reach 5% of verify seconds, or a request not built on the failure is cancelled on 3 or more days |
| Larger caps | 10% of dispatches reach the cap |
| Skip a request that does not merge into a batch | 10% of chained builds are cut short |
| Binary search for expensive trees | scanned tree cost reaches 0.15 of a verify |
| Two scans at a time, or scans off the workstation | scan queue wait p90 over 5 minutes, or a batch falls back because the scan lane is busy |
| Scans on the laptop | 2 laptop-verified failures not reproduced in 14 days |
| Why scans do not settle | over 30% of at least 10 scans settle nothing |

The sign that load has arrived is two or more requests available at 30% of dispatches. From then the re-read
runs weekly.

## What a deeper queue would change

Leo intends to raise merge load. A model replayed the window's real requests at higher arrival rates, with a
scan that settles 85% of failed batches at no cost. At today's load it reproduces the lane's verify hours per
landing (0.49 against 0.48) and the workstation's share. It understates waits, and it leaves out scan time,
slower remote hosts under load, and the cancelling of requests not built on a failure.

| Load | Average batch | Failed batches a day | Verify time lost behind a failure: today's hosts / workstation last | Average wait for an answer: today's hosts / workstation last |
|---|---|---|---|---|
| today | 1.2 | 0.6 | 4% / 1% | 35 / 32 min |
| 2 times | 1.5 | 2.3 | 5% / 3% | 39 / 40 min |
| 3 times | 2.1 | 4.0 | 8% / 3% | 47 / 44 min |
| 5 times | 3.7 | 7.1 | 12% / 4% | 89 / 69 min |
| 8 times | 6.1 | 11.3 | 17% / 6% | 548 / 401 min |

The cap of 12 is reached on 3% of dispatches at 3 times the load, 15% at 5 times and 38% at 8 times. Reify
without a scan gains nothing from batching: at twice the load its verify hours per answered request rise from
0.56 to 0.62 and the average wait from 40 to 125 minutes; with a scan settling 70% of failures it holds 3 times
the load at 53 minutes. How often a scan settles is the most sensitive factor: at 3 times the load, 55% instead
of 85% takes dark-factory's average wait from 44 to 81 minutes.

## Found on the way

- Task 15705: since the 2026-12-26 deploy, 113 of 166 dark-factory task verifies failed to start on a remote
  host and ran on the workstation, because the verify spec is passed as one command-line argument and exceeds
  the 131,072-byte limit. Each failure also benches the remote host for merges for about a minute.
- The task concurrency cap (36) is never reached: in-flight tasks ran at a median of 6 and a maximum of 29. A
  startable task was held by the host load gate in 22% of scheduler ticks. The workstation ran 27 to 31 of its
  32 threads; verifies took about 10 cores of that.
- The remote verify server is the likely next limit at about twice today's load (an estimate from average CPU).

## Not verified

- The effect of the workstation-last policy beyond the row check comes from two models, not a live run.
- The stall of task 9341 is confirmed on three cases from rows and code, not reproduced outside its own test.
- That narrowing the tear-down is safe by itself was read from the code, not tested; the operator-halt path
  needs the full tear-down.
- Projects other than dark-factory and reify were not measured.
