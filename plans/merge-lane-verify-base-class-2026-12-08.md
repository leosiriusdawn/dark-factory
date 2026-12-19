# Merge lane: verifies on the wrong base. Root cause, class, options

For Leo, 2026-12-08. Session `team-dark_factory-3706635`. Third draft, corrected after two critic passes.
The investigation was read-only. Leo ruled on it the same day; his rulings and what was filed are in the
next section. The body below is the report as he read it, so where it says "nothing is filed" or
"recommendation", read it against the rulings.

## Rulings (Leo, 2026-12-08) and what was filed

| Question (section 8) | Ruling | Carried out as |
|---|---|---|
| 1. The live loop bug of section 2 | "File it critical and pin it at the front" | Task 13291, critical, pinned first in the pin queue |
| 2. The withdrawn request that can be picked again | "yes" | Task 13292, low |
| 3. The structural change (option C) | "in the gate" | Recorded on gate task 11058 (batches phase 2 design), with the design questions of section 8 |
| 4. The shadow measurement | "yes, high, or roll it into a suitable task" | Task 13293, high, filed on its own; gate 11058 now depends on it |
| 5. Hit -30 closes as a false alarm covered by task 9482 | "yes" | Specimen appended to task 9482; the reify watcher closes records -29 and -30 |

Also recorded: gate task 12425 stays open, with this run's findings and these rulings appended to its
brief. Tasks 9482 and 12569 proceed as already ruled. No further round of point fixes on this seam.

The reify escalation this started from is `esc-__merge_verify_base_divergence__-30`, with its twin -29:
the detector's record and the watcher's re-file of the same hit.

This session also carries out the brief of dark-factory task 12425, the human gate you set on
2026-12-02: "revisit this after the review-all capstone ... Also revisit if there's another new bug
found in this area." It is the second time that early clause has been used: the first, on 2026-12-02,
produced `plans/merge-lane-base-choice-early-trigger-2026-12-02.md` and task 12569. Strictly, hit -30
does not meet the gate's written test (its verify was cancelled, so no row records how its base was
chosen), but the investigation found new defects in the area the gate names.

Words used here:
- **Front request**: the request at the head of the merge queue (the code says "head").
- **Merger**: the part of the lane that takes the next request from the queue and builds its merge
  ahead of time, before a verify host is free.
- **Batch**: one request plus further waiting requests merged on top of it and verified as one tree (the
  code says "deep chain"). Its last commit is the batch tip. When the batch passes, its members land in
  order; if one member cannot land, the ones after it do not land either.
- **Base**: the commit a request's merge is built on: main, or another request's unlanded merge.
- **Live tip**: the newest unlanded merge that can still land. New work should be built on it.
- **The base rule**: the function that picks the live tip (`remerge_base.py::choose_remerge_base`).
- **The safety rule** (INV-3): a verdict taken on a base that has died is thrown away when the request
  reaches the front. This is why nothing wrong lands.
- **The cascade**: when the front request fails or its verdict is thrown away, every verify behind it is
  cancelled and rebuilt.
- **Re-verify gate**: when main has moved under a request that already passed, the lane rebases it and,
  because dark-factory and reify verify the whole tree, verifies it again in full.
- **Batches phase 1 and phase 2**: the planned work on larger batches (`plans/merge-pool-batches-prd.md`).
  Phase 1 is tasks 11051 to 11056, pinned and next to run: when a batch goes red, a scan finds the
  member that broke it and clears the others. Phase 2 is a design gate, task 11058, that fires a week
  after phase 1 lands.
- **The detector**: files the `__merge_verify_base_divergence__` escalations. It looks once, when a
  verify starts.
- **Verify time**: all seconds merge verifies ran, finished or cancelled.
- **The fixed window**: the time each project has run code containing all three earlier fixes:
  2026-12-04 21:30Z (reify) and 23:26Z (dark-factory) to 12-08 14:18Z, about 88 hours each.

## 1. Short answers to your six questions

1. **Root cause of hit -30.** Two things happened in one reify episode on 2026-12-07.
   - *The alarm was false.* When request 11424's verify started on main, main was the right base under
     any rule: the only other candidate (request 6795's merge) had gone red 15 seconds earlier. The
     detector compares against the newest in-flight merge whether or not it can still land, so it
     expected the red one. The detector fix you already ruled (task 9482) silences this.
   - *The real cost was elsewhere.* Request 11422 verified for two hours on top of a batch one of whose
     members had been withdrawn by its submitter. Its base could not land for the last 91 of those 119
     minutes. Nothing tells a running verify that its base has died. The verdict was thrown away, and
     the cascade then cancelled everything else in flight, including work that had nothing to do with
     the dead base. The episode lost about 3 hours of verify time.
2. **Is it a class?** Yes. 66 recorded hits on three projects since 2026-11-08 (dark-factory 49, reify 15,
   solar-challenge-platform 2). The records undercount: the detector files nothing while one of its
   alarms is still open.
3. **Is the origin structural?** In the code, yes. The requests in flight form a tree: each is built on
   main or on another request. The lane's rules treat them as one line in queue order: the base rule
   judges a request by its position, and when the front request fails the cascade cancels everything
   behind it, whatever it was built on. The question "what is this built on, and can that still land?"
   has no single owner: about ten places choose a base, about nine rules define "live", and a base's
   death is reported only to the merger. Each of the three fixes added another place that asks the
   question.
   In cost, today, it is small: 1.3% of verify time on dark-factory and up to 2.9% on reify, and two
   verifies make up most of the reify figure.
4. **Fix options.** Six, in section 6: accept; another round of point fixes (about 17); one structural
   change; two others that I do not recommend; and leaving it to the batches phase 2 design.
5. **Already queued?** The detector fix (task 9482) and one point fix (task 12569) are queued at high
   priority and not started. Half of the structural change ("a cascade that tears down only what was
   built on the failed entry") is already listed as a question for the batches phase 2 gate (task
   11058, pinned), which is weeks away. Nothing else is filed.
6. **Recommendation.** Fix two bugs now (sections 2 and 7). Let the two queued tasks run. Design the
   structural change as part of the batches phase 2 gate, with this report as its input, unless you
   want to design it with me now. Do not start another round of point fixes. There is no cheap first
   slice of the structural change that saves verify time on its own; I looked for one and the second
   critic refuted it (section 6, option C).

Your reasoning of 2026-12-02 holds. You left the dequeue-time source fix because a wrong choice there
"saves only a throw-away merge per occurrence". Measured: about 20% of early builds are rebuilt before
they verify, and one rebuild costs 3 to 7 seconds (dark-factory's slowest tenth: about 40 seconds).

## 2. A separate live bug found on the way (the one decision that should not wait)

This is not a base-choice defect, but it is the largest loss the team found, and it is live.

When a later request's verify passes and its tree contains the front request, the lane lands the front
request on that verdict and cancels the front request's own verify (task 10995, landed 2026-12-05). If
the front request was verifying on a remote host, the cancel kills its ssh session and the lane reads
its own cancel as "remote runner unavailable". It rebuilds the front request's merge, with identical
content but a new commit id, and the later request's green verdict is thrown away as "built on a dead
base". The later request verifies again and the cycle repeats.

- **Seen** (service log and event store, read by me): today 13:21Z to 14:28Z, task 4700 behind task
  12697 went round five times, 17 minutes each. On 12-07, task 13119 behind task 5270 verified green
  three times for one landing; the old and new front commits have the same parents and the same tree.
- **Size** (pricing seat's rows; denominator re-measured by me): the repeating loop began 2026-12-07
  12:45Z. From then to 12-08 14:18Z it took 37,000 to 48,600 of dark-factory's 175,400 verify-seconds, a
  fifth to over a quarter. Green verdicts thrown away with nothing changed underneath: 5 on 12-07 and 13
  on 12-08 up to 14:28Z.
- **Why it began then is not established.** It coincides with the first verify on the new third host
  (verify-trial) and with a deploy at 12:00Z that day. The misreading itself has been in the code since
  October.
- **Reify is exposed** since today (newer code since 08:34Z, verify-trial since 11:13Z). No occurrence
  there yet.
- **Site** (read by me): `orchestrator/src/orchestrator/verify_runner.py::RemoteRunner._verify_exit_unavailable`
  knows the lane cancelled the verify and still reports "runner unavailable";
  `merge_lane/worker.py::SpeculativeMergeWorker._finalize_inflight` then takes its runner-unavailable
  branch without reading the note that this request was to land on another verdict. The same misreading
  benches the laptop as unreachable on other lane-initiated cancels.
- **No stop-gap switch.** Preferring local verifies is hot-reloadable but only reduces it. Dropping a
  host from the roster needs a restart and costs throughput.
- **No task exists** (task store searched by two seats). Nearest: 12858, 12864, 12922.

## 3. What happened in hit -30

Reify, 2026-12-07, UTC. The running code contained all three earlier fixes. Events and log lines were
rebuilt by a seat; the critic re-checked the timeline against the event store; I re-read the key rows.

| Time | What happened |
|---|---|
| 20:18 | A batch is built: front request "contract-sort-record", then 11424 (first submission), then 8970. Its verify starts on the laptop. |
| 20:18 | Request 11422 had just been rebuilt on the front request's own commit. Four seconds after the batch is built, the second check added by task 12567 moves it up onto the batch tip. Its verify starts on the workstation at 20:24. |
| 20:52 | 11424's first submission is withdrawn and a newer branch is submitted. From here the batch tip can never land, and neither can anything built on it. Nothing in the lane reacts. |
| 21:32 | The batch's verify passes. The front request lands at 21:36. Landing stops at the withdrawn member, so 8970's green is unused. The tip is now recorded dead. 11422's verify keeps running. |
| 21:38 | Request 6795, whose own base had died earlier, is rebuilt. The base rule finds no live tip, because 11422 stands on a dead base. 6795 goes on main; its verify starts on the laptop. |
| 21:38 | The new 11424 is taken from the queue. The base rule again finds no live tip: 6795, on main and unrelated to 11422, is refused because 11422 sits before it in the queue. 11424 is built on main and waits 31 minutes for a host. (Inferred from log order, not logged: the merger had first picked the withdrawn submission, which used up its offer to build on 6795.) |
| 22:09:27 | 6795's verify fails. |
| 22:09:42 | 11424's verify starts on main. The detector expects 6795's red commit and files the alarm. |
| 22:23 | 11422's verify passes after 119 minutes. The safety rule throws the verdict away. The cascade cancels 11424's verify (on main, nothing dead under it) and discards 6795's red verdict (also taken on main). |
| 23:23 | 11422 lands after a second, 59-minute verify. |
| 23:27 | 6795, rebuilt into a batch of three, goes red again. 11424, stacked behind it, is cancelled again at 23:41. |
| 00:48 | 11424 lands. |

Lost verify time: 11422's 7,140 s; 6795's first red, 1,864 s, valid but discarded; 11424's two cancelled
verifies, 843 s and 1,017 s. Total 10,864 s, about 3.0 hours.

Decisions that mattered:

| Decision | What a different one would have changed | Touched by the three fixes? |
|---|---|---|
| The detector expects the newest in-flight merge even when it is red | no alarm | no; task 9482, queued, covers it |
| 11422 was moved onto a batch tip, which lands only if every member lands | on the front request's own commit it would have stood on what landed at 21:36, but would then have paid a full re-verify if the whole batch had landed | this step is task 12567 |
| Nothing reacts when a batch member is withdrawn | 11422 stops at 28 minutes instead of 119 | no |
| Nothing stops a running verify when its base is recorded dead | 11422 stops at 72 minutes | no |
| The cascade cancels everything behind the front request | 11424's first verify and 6795's red verdict survive | no |
| The base rule judges by queue position | 11424 would have been built on 6795 at 21:38; that changes nothing here, because 6795 then went red | no (the check dates from task 8524) |
| A withdrawn request is put back in the queue and can be picked again | the merger's offer is not used up | no |

## 4. The class: every recorded hit, by path

66 hits, each recorded twice. Grouping is by the archive seat from the watcher's notes. About 40 notes
call a hit a "phantom tip" while their own evidence shows the first shape below; the seat regrouped
those, and the critic re-derived the counts from the seat's table. Nobody re-traced all 66 in the event
store.

| Shape | dark-factory | reify | solar-challenge-platform | Last seen |
|---|---|---|---|---|
| Verified on main while unlanded work was in flight | 31 | 11 | 0 | 2026-12-01 |
| Built on an unlanded commit whose request had been requeued or dropped | 8 | 1 | 0 | before 11-21 |
| Detector expected a commit of a front request that was parked in its re-verify gate or already rebased | 6 | 0 | 2 | 2026-12-06 |
| Rebuilt onto a front request's own commit just before its batch was built on top | 1 | 2 | 0 | 2026-12-03 |
| Other (expected commit already on main; front request already requeued) | 3 | 0 | 0 | November |
| Hit -29/-30 (section 3) | 0 | 1 | 0 | 2026-12-07 |

What each fix closed, and what came next:

| Fix | What it closed | What came next |
|---|---|---|
| Task 8933 (done 11-21) | The second shape. 9 hits before, none since. | It did not cover the first shape, a different defect. |
| Task 10851 (done 11-24, running from 11-26) | Three ways a freshly dequeued request missed the live tip. 38 first-shape hits before it. | 4 more first-shape hits by ways it did not cover (a dequeue seconds after the merger's newest build died; a batch member torn down by a re-verify gate and dequeued again). |
| Task 11002 (done 12-02) | One base rule, and a rebuild onto the live tip just before a verify starts. No first-shape hit recorded in the six days since. | Its rebuild read the front request's own commit seconds before the batch was built on it: 3 hits of a new shape. In each the base was alive and landed, but the tree lacked the batch's later members, so when the batch landed the re-verify gate forced a second full verify: 75 to 148 minutes lost per hit. |
| Task 12567 (done 12-04) | A second check after that rebuild, which moves the request up onto the batch tip. | Two hits. Dark-factory -96: a false alarm about the tip, plus 28 minutes lost on a stale main base. Reify -30: section 3, where being on the batch tip is what exposed 11422 to the withdrawn member. |
| Task 12569 (pending, high) | The remaining window of the 11002 shape: wait for a batch that is reserved but not built yet. | Not started. |

Tasks 12567 and 12569 are a priced trade, not a mistake. Below the batch tip, a request pays a full
second verify whenever the batch lands (three hits in two days before 12567). On the tip, it loses its
verify only when a member fails to land (on reify, 3 of 29 green batches in the fixed window did not
land every member; counted by the design seat and recounted by the second critic).

Detector hits on dark-factory fell from 30 in the 14 days before the fixes to 1 in the 3.6 days since
(one data point). Section 5 says what happened to the cost.

## 5. Root cause, and what it costs

### What the code shows (read by the code-map seat; the first five re-read by me)

- **The base rule judges a line.** `remerge_base.py::_owner_refusal` refuses a tip when any older entry
  in the queue stands on a dead base (`frontier[:at + 1]`). Each entry already records what it is
  really built on (its base, its root on main and its members; task 11048), and the plan for that
  record says "resolved by commit, never by position in the frontier". The base rule does not read it.
- **The cascade tears down a line.** Every verify behind the front request is cancelled, whether or not
  it was built on the failed work. The two agree with each other: because the cascade works by queue
  position, a request behind a doomed one really is not a safe tip today.
- **A base's death goes to one listener.** `worker.py::_record_dead_base` writes a ledger and tells the
  merger. A built request waiting for a host finds out when its verify is about to start, and that
  check looks one link down, not at the whole lineage. A running verify is never told: the eight cancel
  causes have none for "base died".
- **A red verdict is not acted on until it reaches the front.** Work built on a red request keeps
  verifying, and new verifies are started on it. Reify task 8693 started 3.5 minutes after its base went
  red, ran 45 minutes, and was cancelled when the red request reached the front (event store, read by
  me).
- **"The tip" has several definitions.** The detector and the conflict check for waiting branches use
  `worker.py::frozen_prefix_tip`, the newest in-flight merge with no test of whether it can land. The
  base rule uses another; the merger keeps two more. In the episode, reify task 8985 was blocked for a
  conflict against 6795's commit, which then went red and never landed.
- **No single owner.** The code-map seat listed 43 sites: about 10 that choose a base (6 with their own
  rule), 13 that hold one between steps, and the rest judging liveness or computing a tip, under 9
  definitions of "live". It read about 2,800 of `worker.py`'s 16,269 lines, so this is a lower bound.
- **What the fixes did to the structure** (from their diffs). 10851 added a candidate tip and a liveness
  rule at the earliest choice. 11002 merged three choosers into one rule and added a later repair plus a
  second definition of "contains". 12567 added a repair of that repair.

### Judged against `docs/code-quality.md`

- **Heuristic 11, SPOT**: violated. Liveness, "the tip" and "contains" each have several homes.
- **Heuristic 10, clear invariants, informatively, redundantly, uniformly enforced**: violated on
  "uniformly". Verify start enforces one predicate, the detector checks another, adoption enforces a
  third.
- **Heuristic 7, prefer stateless interactions between modules**: violated. The merger holds a base and
  is corrected by a callback from every place a base can die.
- **Heuristic 5, minimum data access scopes and lifetimes**: violated. A base chosen once lives for up
  to hours on the merger, on the built item and on the entry.
- **Heuristic 1, informative names**: `frozen_prefix_tip` is no longer the tip things should be on, and
  the alarm kind `reanchor_onto_dead_tip` fires for a tip that was alive.
- **Heuristic 14, no file too large**: 19 of the 43 sites sit in `worker.py`, which is far past that
  heuristic's alarm. The alarm is a trigger to measure a partition, and that measurement is the open
  extraction plan (tasks 5041, 5042, 5306); it was not redone here.

### The invariant the lane lacks

*Every request that holds a verify host, and every built request waiting for one, is built only on
commits that are on main or belong to an in-flight request that can still land. "Can still land" has one
definition. A request that stops meeting it is torn down or rebuilt at once.*

Today part of this is enforced at verify start, the safety rule backstops it at adoption, and the
detector checks a different definition.

### The case against "structural"

- Since task 11002 every real request passes one choke point before its verify starts, which calls one
  rule and rebuilds.
- Three of the five older hits on fixed code are one site, now fixed or queued (12567, 12569).
- Of the two hits on code with all three fixes, both alarms were false; the costs behind them (28
  minutes, and section 3) came from other causes.
- The measured cost is small, and concentrated in a few verifies.

My reading: the code is structured wrongly for this question, and that is why each fix exposed the next
case. The cost today does not by itself justify a large change.

### What it costs

Counting rule (pricing seat; re-derived from its rows by the critic; two rows traced by me): in the
fixed window, take every verify whose verdict was thrown away or that was cancelled for a base reason.
Find the earliest event showing that a commit under it could no longer land. Count the seconds the
verify ran after that. Percentages are of all verify time in the window (reify 528,471 s, dark-factory
553,620 s).

| Why the base could no longer land | reify | dark-factory | Of which: already so when the verify started |
|---|---|---|---|
| The request under it had gone red | 5,872 s (1.1%) | 3,750 s (0.7%) | reify 4,608 s; dark-factory 1,713 s |
| A member of the batch under it was withdrawn | 5,437 s (1.0%) | 0 | none (this is 11422) |
| The front request under it was rebased by a re-verify gate | 45 s | 3,054 s (0.6%) | dark-factory 2,839 s |
| Other | 9 s | 164 s | |
| **Total run on a base that could not land** | **11,363 s (2.2%)** | **6,968 s (1.3%)** | reify 4,608 s; dark-factory 4,552 s |
| Verifies with nothing dead under them, cancelled by the cascade anyway (upper bound) | 4,069 s (0.8%) | none found | |

- That is about 1.2 host-hours a day on reify (upper bound) and 0.5 on dark-factory.
- It is concentrated: two verifies (11422 and 8693) are 72% of the reify total.
- In the 14 days before the fixes the totals were similar (reify 2.1%, dark-factory 1.2%), and then 76%
  and 82% of it was verifies started on a base that was already unlandable.
- **Catching those at verify start does not save them on its own.** Every one of the 12 such verifies
  in the fixed window was ended by the cascade, when the red request ahead of it reached the front
  (pricing seat's rows, read by the second critic; I re-read two). A verify rebuilt on a good base
  would have sat behind the same red request and been cancelled by the same cascade. The seconds are
  recovered only when the cascade stops cancelling work that was not built on the failed request.

The wider measure (waste seat: every voided verdict plus every cascade or gate cancel) reads reify 6.4%
before the fixes and 6.3% now; dark-factory 14.7% before and about 11% now with the loop of section 2
taken out. Most of that is not avoidable by any base rule: work behind a genuinely red front request,
and second verifies after main moved (dark-factory: 39,758 s of thrown-away verify time in the fixed
window sat behind a gate-rebased front request).

Looking forward: the phase 1 batches (tasks 11051 to 11055, pinned, next to run) raise batch sizes to 12
and 24. The batches plan's own simulation says 18 to 21% of verify time is then discarded behind red
batches, and lists "what an entry is built on, and a cascade that tears down only what was built on the
failed entry" as a phase 2 question. I did not re-check that simulation.

## 6. Options and their ramifications

### A. Accept: rely on the safety rule, finish the detector fix

- **What changes:** only the detector (task 9482, as you ruled it): it alarms only for a base that is
  unlanded and not live; a base on main is a recorded fact. That silences -30 and -96.
- **Cost and risk:** one task, about five files. No new risk.
- **Throughput:** nothing saved. The 1.3 to 2.9% stays, and grows with batch size.
- **What it leaves:** the alarm goes quiet while the loss continues, and the next defect on this seam is
  found the way the last four were.
- **Queued:** yes, 9482 (high, unblocked, not started).

### B. Another round of point fixes

- **What changes:** each known defect gets its own fix. The design seat lists 10 unfiled ones (the loop
  of section 2; the withdrawn request that is picked again; the queue-position check; no reaction to a
  withdrawn batch member; no stop for a running verify whose base died; the cascade cancelling unrelated
  verifies; the conflict check using a tip that may not land; the merger reading its base before a wait
  and not re-checking; a rebuilt front request invisible to a fresh dequeue; a lost runner rebuilding
  an unchanged tree) plus 7 queued tasks (12569, 12568, 11616, 11545 with two items, 9404, 12922 with
  two items).
- **Cost and risk:** about 17 changes, nearly all in `worker.py`, `verify_dispatch.py` and
  `remerge_base.py`, serialised behind the pinned batches tasks. Each one records a raise against the
  merge-lane ratchet (the test that stops complexity in these files from growing unreviewed). Three
  rounds have each exposed the next case.
- **Interactions:** the queue-position check cannot be fixed alone. With only that fix, 11424 would
  have been built on 6795 and its verify started on 6795's red commit, because a red that has not
  reached the front is not yet treated as dead. The fixes come in dependent groups.
- **Throughput:** each closes its own path; the total is the table above at most.
- **Queued:** 7 of the 17.

### C. The structural change: one lineage rule, one death event, a cascade for dependents only

- **What it is:** one small function answers three questions from what each request is really built on:
  what is the live tip; can this base still land; what does this tree contain. Verify start, adoption,
  the base rule and the detector all call it. A red verdict kills its commit when it is returned, not
  when it reaches the front. When a commit dies, everything built on it is found at that moment and
  handled in one place: the merger is re-pointed, waiting builds are rebuilt, running verifies are
  cancelled. The cascade tears down only what was built on the failed work. A withdrawn batch member
  counts as a death when it happens.
- **What disappears:** the queue-position check; the second definition of "contains"; the tip with no
  liveness test (the detector and the conflict check use the live tip); the tear-down of everything
  behind the front. Four or five notions of "the tip" become one.
- **In hit -30:** 11422 stops at 28 minutes, not 119. 6795's valid red verdict is kept and 11424's first
  verify is not cancelled, so the second hour-long red batch does not happen.
- **Throughput today:** up to the whole table in section 5: reify 2.2% (2.9% with the unrelated verifies
  the cascade cancelled), dark-factory 1.3%. More as batches grow, by the batches plan's simulation.
- **It does not split into a cheap first slice.** I tried one in the previous draft: "a red is final at
  once, and the dead-base test walks the whole lineage, at verify start only". The second critic
  refuted it on three counts, and I checked the first in the code.
  - It saves about nothing alone. The cascade cancels everything in flight behind the front request
    (`worker.py::SpeculativeMergeWorker._verifier_loop`, `_downstream = list(self._inflight)`), so a
    verify rebuilt on a good base is cancelled with the rest when the red request reaches the front.
  - The dead-base test is not only used at verify start. It also decides voids at adoption and whether
    the cascade parks or rebuilds an entry, and the base rule has its own copy. Changing one without the
    others makes them disagree.
  - Recording a red as dead does not by itself stop a later green verify from landing that red request
    (task 10995's adoption does not read the dead-base ledger).
  So the narrower cascade, the red that is final at once, the lineage tip and the death event have to
  switch together.
- **Risks and open design points:**
  - *A batch with a dead member still lands the members before it.* In -30 the batch verify, with the
    withdrawn 11424 inside it, still landed the front request. So a death must kill what is built **on**
    the dead commit, not the batch's own verify.
  - *A red that is final at once ends a rescue.* Today a later green verify can land a red request its
    tree contains. Measured: zero such landings in the fixed window on either project (design seat;
    recounted by the second critic as 0 of 61 and 0 of 108).
  - *Correctness rests on the new function.* The safety rule stays, but it would call the same function,
    so that function needs property tests.
  - *Liveness.* No verify is ever refused, so your 2026-08-10 ruling against refusing at dispatch
    (escalation esc-3206-3) holds. The new risk is a request whose base keeps dying and which is rebuilt
    again and again. It needs a bound, and any bound has to be priced before it is adopted.
  - *A lost runner is not a death.* Today it is treated as one and fires the full cascade.
  - *Restart, and who owns "red".* The dead-base ledger is in memory. Batches phase 1 persists its own
    state (`batch_state.py::BatchState`, task 11051), and task 11052 rewrites the very place a batch's
    red verdict is handled. (A red batch's tip is already recorded dead when its verdict returns; a
    single red request's commit is not.) The lineage function must read that state, not restate it.
- **Size:** large, on the scale of task 11002 (30 files). The cascade appears on 67 lines of
  `worker.py` and in about 80 test files; `frozen_prefix_tip` is also used by three other modules.
- **Sequencing:** it changes the files, and the meaning of "red", that the pinned phase 1 tasks 11051
  and 11052 are about to change. It should be designed against their contract and land after them, and
  before the planned extraction of the speculation code (task 5041) so that moves less. A first step
  that is safe at any time: the function alone, run beside today's rules and recording where they
  differ, which measures what the switch would change.
- **Makes closable or moot:** 12922 (second item), 12599, 7358, 11545 (first item), reviewer items 8977
  and 9039. It answers half of the phase 2 gate's question.
- **Queued:** no. The phase 2 gate (11058) lists the cascade half as a question.

### D. Choose the base only when the verify starts

- **What it is:** early builds stay as a cache and an early conflict check. At verify start the tree's
  base must equal the base rule's answer at that moment, with no exceptions; otherwise it is rebuilt.
  Today there are four exceptions: no speculation permit free (a permit is the lane's cap on how many
  requests may be built on unlanded work); "main moved" is not checked while another verify runs; a
  batch not built yet; a red not yet at the front.
- **Throughput:** saves verifies that start on a stale main and then pay a second full verify
  (dark-factory -96, 28 minutes). Task 12569 already takes the "batch not built yet" exception and
  option C the "red not yet at the front" one.
- **Already judged in part:** for the no-permit exception, the brief of your dated gate of 2026-12-10
  (task 12424) records that rebuilding on current main "gains nothing" under whole-tree verification,
  and that holding the request until a permit frees was rejected in tasks 10851 and 11002. That gate
  does not cover the "main moved" exception.
- **Size:** two tasks. Removing early builds outright is dominated: it loses the early conflict signal
  for no gain.
- **Queued:** no.

### E. Identify a tested tree by its content, not by its commit id

- **What it is:** a verdict stays valid when a request under it is rebuilt with unchanged content.
- **Measured:** in the fixed window 17 green verdicts were lost this way on dark-factory up to 14:18Z,
  all inside the loop of section 2; outside it, 2 (1,942 s). Reify: none of any size.
- **Verdict:** not needed once the loop is fixed. It would add a second definition of "same tree".

### F. Leave it all to the batches phase 2 design gate (task 11058)

- **What changes:** nothing until it fires: seven days after tasks 11054 to 11056 land, and 11051 has not
  started.
- **For:** one design, with batch data in hand and the new meaning of "red" in place. The gate already
  lists the cascade half of option C as its question.
- **Against:** weeks of the present loss, and phase 1 itself runs on the cascade that cancels
  everything, at batch sizes of 12 and 24. You accepted that order when the batches plan was approved
  on 2026-11-20.

### How the options fit together

The two bug fixes and A are independent of everything else. C is the structural fix and does not split
usefully. D is a separate, smaller question. E is not needed. F is a place and a time to decide C, not
a different design.

## 7. Recommendation

1. **Now, as ordinary tasks:**
   - File the loop of section 2 as a high-priority bug, fleet-wide.
   - File the withdrawn request that can be picked again (small).
   - Tasks 9482 (detector) and 12569 (wait for an unbuilt batch) proceed as you already ruled. 12569
     is still right: on reify 26 of 29 green batches landed every member, so the batch tip is the right
     base nine times in ten.
2. **Option C, designed in the batches phase 2 gate (task 11058), with this report as its input.**
   Reasons: its prize today is 1.3 to 2.9% of verify time, mostly two verifies on reify; it has to read
   the batch state that tasks 11051 and 11052 introduce; it is a task-11002-sized change to files those
   pinned tasks are about to edit; and the gate already owns half of it. Until then, the one piece worth
   doing early is the function run beside today's rules, recording differences, so the gate has
   measurements instead of a simulation. I would not file even that without your say.
3. **If you would rather design C with me now**, it can be written against the batches contract, with
   its tasks made to depend on task 11052. The cost is designing against a meaning of "red" that is not
   built yet.
4. **Gate 12425 stays open.** It still owes you the review after the whole-project review, and the
   older options on how the merger chooses a base at dequeue, which are not in gate 11058's subject. I
   would add a pointer to this report in its brief and in gate 11058's.
5. **Not B, not D now, not E.**

What I am least sure of: whether C should wait. Waiting costs 1 to 3% of verify time at current batch
sizes, more once phase 1 raises them, and leaves about ten known defects open on this seam. After task
9482 the alarms stop reaching you for the false cases, so the cost of waiting is throughput, not your
attention.

## 8. What I need from you

1. **The loop bug (section 2):** file it now as high priority? Pin it?
2. **The withdrawn-request pick bug:** file it (small, low priority)?
3. **Option C:** design it inside the batches phase 2 gate (my recommendation), or with me now?
4. **The shadow measurement** (the lineage function run beside today's rules, no behaviour change):
   file it now so gate 11058 has data, or leave it for the gate?
5. **Hit -30 itself:** agreed that it closes as a false alarm covered by task 9482, with the loss in
   that episode recorded against option C? The reify watcher closes the record; I do not.

If you choose to design C now, these are what the design turns on:
- Is a red verdict final for the work built on it as soon as it is returned? Today it is final only
  when the red request reaches the front, and until then a later green verify may land it.
- When a batch member is withdrawn, does the batch tip die at once, with whatever is built on it, while
  the batch's own verify runs on for the members that can still land?
- Should a verify that lost its runner keep its commit and simply run again elsewhere?
- What stops a request whose base keeps dying from being rebuilt for ever, and what does that bound
  cost?
- How does "can still land" read the cleared and convicted states of batches phase 1, and who owns them?

One thing I am not asking: whether a verify may run on main beside a live batch on purpose. That would
reopen your 2026-11-20 "always stack" ruling (task 11002), and gate 11058 already owns it. Option C
works either way.

## 9. How this was produced, and what is not verified

Ten seats in four waves, all read-only; 2.4M subagent tokens. Scratch and scripts are under
`/tmp/bd-team/`; the seat reports are `/tmp/bd-team/lead/*.md`.

| Seat | Model / effort | Tokens | Outcome |
|---|---|---|---|
| Archive | sonnet / medium | wave 1, six seats: 1.35M | 131 records, 66 hits, grouped by path and by which fixes were running |
| Specimen: reify | opus / high | | Minute-by-minute reconstruction of hit -30 |
| Specimen: dark-factory | opus / high | | Five other hits on fixed code: two paths, not one |
| Code map | fable / high | | 43 sites; nine liveness rules; judgement against the heuristics |
| Waste | sonnet / high | | Verify time thrown away per project and code window |
| Queued work | sonnet / medium | | Open tasks, plans and your dated rulings on this ground |
| Pricing | opus / high | wave 2, two seats: 0.55M | Seconds run on an unlandable base, by cause; the loop's size |
| Design | fable / high | | Options, interactions; found the loop's cause |
| Critic | opus / high | 0.26M | 20 findings on the first draft, 6 answer-changing |
| Second critic | opus / high | 0.20M | 9 findings on the second draft, 1 answer-changing |

What the critics changed. The first: the cost table (two rows mislabelled or overlapping; the
dark-factory figure was double what the rows support); the loop's rate, onset and site; the cause of
the alarm; and my claim that the structural change could land ahead of the batches tasks. The second:
it refuted a small first step I had added in response to the first (it saves nothing while the cascade
cancels everything), and my proposal to close gate 12425.

The last edits, made after the second critic, removed that step and its recommendation; they added no
new claim and were not checked by a third reader.

Routing notes: every sonnet seat's own facts held; the errors were in my joins of their figures and in
the two options I added myself, both caught by opus critics.

Not verified, or inferred:
- The merger's pick of the withdrawn 11424 submission at 21:38 is inferred from log order.
- Who withdrew 11424's first submission at 20:52.
- The grouping of the 66 hits rests on the watcher's notes, not on a per-hit event trace.
- The counts of choosers and liveness rules are a lower bound from a partial read of `worker.py`.
- The loop's total is a range because the first cancel of each round is a cost the design intends.
- Why the loop began on 12-07 (new host or that day's deploy).
- The batches plan's 18 to 21% simulation was not re-checked.
- The record of escalation esc-3206-3 is not on disk; its ruling is quoted from task 5302 and the
  two-layer merge queue plan.
- Verifies cut off by an orchestrator restart leave no row and are in none of the figures.
- The detector files nothing while one of its alarms is open, so "no first-shape hit in six days" is
  weaker than it reads.
