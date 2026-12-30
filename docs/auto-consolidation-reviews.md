# Auto-consolidation reviews

One dated entry per review, appended and never rewritten: ρ1, ρ3 and any later review write here.
PRD: `plans/consolidation-adjudicator-prd.md` §10 ρ1 and ρ3, §6 E12.

## 2026-12-14 — ρ1, first review (task 10613)

### Window and sources

The window starts at switch-on, commit `a868ea85dd` (2026-12-03 01:25Z), and ends at
2026-12-14 06:11:55Z. Every figure below was read from the main checkout's live ledger
(`data/reconciliation/reconciliation.db`) and recon queue (`data/reconciliation/escalations/`).
The reads were read-only, through task worktree `.worktrees/10613`'s own `.venv/bin/python`.

| Command | Exit | Result |
|---|---|---|
| `scripts/report_auto_consolidations.py --project-id dark_factory --since 2026-12-03T00:00:00+00:00 --until 2026-12-14T06:11:55+00:00 --json` | 0 (rows listed) | 1 proposal row, 2 calibration records |
| `scripts/check_auto_consolidation.py live-clean` | 0 | `pass`, `live_and_clean`, `open_records: []` |
| `scripts/check_auto_consolidation.py rejections` (thresholds before this review) | 0 | `pass`, `too_few_ruled`: ruled 1, rejected 0, `open_blocking_records: ["esc-auto-consolidation-1"]` |
| `scripts/check_auto_consolidation.py rejections` (thresholds set below) | 0 | `pass`, `too_few_ruled`: ruled 1 < 3, same digest |
| `scripts/check_auto_consolidation.py::read_stage1_summaries(conn, 'dark_factory', limit=None)` over `open_ledger_readonly(<ledger>)` | 0 | 94 Stage 1 summaries since switch-on |
| read `data/reconciliation/escalations/esc-auto-consolidation-1.json` | — | pending, L1, blocking |

### Timeline

| From (UTC) | To (UTC) | Mode | Cycles | What happened |
|---|---|---|---|---|
| 12-03 01:50 | 12-03 05:51 | `unstaged` | 2 | Switch-on had landed, but these cycles still reported the project unstaged (`auto_consolidations_skipped_project` 1 each). |
| 12-03 09:19 | 12-07 01:57 | `uncalibrated` | 31 | Identity `ffc01af6…` ran calibration: `fail_first_run` at 09:19, then `fail` on the pooled second run at 11:16. That run filed `esc-auto-consolidation-1` at 11:13Z. The next 28 cycles were skipped as `adjudicator_calibration_failed`. Task 13020 revised the prompt, giving identity `51c8b9d1…`, which calibrated `pass` in cycle `b224c23b` at 12-07 01:57. |
| 12-07 05:43 | 12-14 05:49 | `live` | 46 live + 15 backstop | Live on `51c8b9d1…`. 15 summaries are degraded backstops, whose stats carry only `stage1_cycle_summary_degraded_backstop`: 8 from 12-08 12:50 to 12-09 02:53, 3 from 12-11 19:15 to 21:19, and 4 from 12-13 15:05 to 16:36. |

The first backstop run was the usage-pool cap outage, named in esc-10613-1's triage
(esc-infra-18). Hypothesis: the two later runs had the same cause. This review did not check them.

The executor was off for about 4 days (12-03 09:19 → 12-07 05:43), while one identity's
calibration failure waited for a prompt revision.

### Counts

Rows the report listed since switch-on, by state:

| State | Rows | Reason codes |
|---|---|---|
| `addressed` (executed, canonical minted) | 1 | adjudication `proceed` / `same_lesson`; predicate `pass`, no closure codes |
| `addressed`, tag-only (incumbent shown) | 0 | — |
| executed with a waiver | 0 | — |
| `refused` | 0 | — |
| `dropped` | 0 | — |
| `unresolved` | 0 | — |
| `reverted` | 0 | — |
| `dry_run`, `proposed`, `superseded`, `gated` | 0 | — |

Sums of the Stage 1 stats since switch-on: `auto_consolidation_proposals_listed` 1,
`auto_consolidation_adjudications` 1, `auto_consolidations` 1, `auto_consolidation_adjudicator_failures` 0,
`auto_consolidation_closure_failures` 0, `auto_consolidation_memo_hits` 0,
`auto_consolidation_proposals_expired` 0, `auto_consolidation_proposals_superseded` 0.
Adjudication cost was $0.003902 for the whole window.

### Calibration records

| Identity | State | Attempt | contaminated false-keep (≤ 6/45) | fold rate (≥ 32/45) | must-not-merge test (≤ 15/30) | must-not-merge dev (≤ 5/13) | real-proposal folds (≥ 5/6) | invalid replies (≤ 5%) | Cost |
|---|---|---|---|---|---|---|---|---|---|
| `ffc01af6b5ea…` | fail | 2 (pooled) | 16/90 ✗ | 62/90 ✗ | 17/60 | 8/26 | 12/12 | 0/352 | $1.16 |
| `51c8b9d1feaf…` | pass | 1 | 6/45 | 33/45 | 4/30 | 4/13 | 6/6 | 1/176 | $1.22 |

The pass has no margin on contaminated false-keep (6 of a bound of 6) and one case of margin on
fold rate (33 against 32). So any recalibration after an identity change could fail and switch the
executor off for days, as it did from 12-03 to 12-07. Task 9700 is one such change: it moves the
adjudicators' model route into the role table. Both identities ran on `gpt-6.1-sol`.

### Each row judged

**`consolidation_proposal/ruff-isort-missing-first-party-module/c05f53e5-e681-41db-8c25-6ca63a252286`.**
Executed 2026-12-09 11:31Z. It minted canonical `82447775-2596-4a4e-91d2-d222320e56c0` and kept
and tagged both members, with no waivers.

- `ead86845-870a-402e-a01a-be774e272878` (task 6488), as shown to the adjudicator: a RED import of a
  not-yet-written first-party module gets I001, so do not reorder. Once GREEN creates the module,
  the original order is correct.
- `03747418-5df1-4637-ba2d-edd2f99ee536` (task 12332), as shown: ruff classes the import by whether
  the file exists, so re-run `ruff check --fix` in the impl step.

Verdict: **the fold was right.** Both teach that ruff's isort reclassifies a first-party module once
the file exists, so a RED step's I001 is transient. They differ only in the response: leave the
order alone, or re-sort after GREEN. `same_lesson` is the correct code. The adjudicator's
replacement claim is accurate but drops the actionable instruction. Nothing was lost, because both
members were kept as tagged peers. The proposal's rationale also named two amendment children of
`ead86845` (`7486527e`, `3c30bdc6`) that restate the lesson again. They were excluded and kept,
which is correct.

Since the execution, on 2026-12-10, curator run `curator-13527-20261210` (task 13527) rewrote
canonical `82447775` into the rule that holds after task 13522: `known-first-party` makes a member's
own not-yet-written module first-party, so no I001 arises. It also rewrote both members and three
amendment children as historical records carrying `x_superseded_by` = `82447775`. The canonical the
fold minted became the topic's index entry, and the correction landed on it a day later.

No tag-only or waiver execution occurred, so there is no extrapolated input to read (E7).

### Patterns

- **Volume.** 1 proposal in 46 live cycles over 7 days: about one a week, or about 4 per 30 days.
  §10 φ assumed "about once a day". Hypothesis: the curated topics had already absorbed most
  duplicate clusters before switch-on, so Stage 1 finds few. Not measured.
- **Lost cycles.** 15 of 61 cycles since going live were backstops, and the executor did not run in
  them.
- **Re-proposals.** None: nothing was rejected, and `auto_consolidation_memo_hits` is 0.
- **Rejection classes or missing capabilities.** None observed.
- **Adjudicator failures.** None. There was one invalid reply in the 176 calibration cases, and
  none live.
- **Calibration records.** Two: one fail, superseded, and one zero-margin pass, above.

### Wrong folds and wrong rejections

None. There were no rejections, and the one fold was right.

The undo path for an executed row is
`.venv/bin/python scripts/report_auto_consolidations.py --revert <ledger_key>`, for example
`--revert consolidation_proposal/ruff-isort-missing-first-party-module/c05f53e5-e681-41db-8c25-6ca63a252286`.

**Do not run it on this row.**
`fused-memory/src/fused_memory/reconciliation/consolidation_auto_executor.py::revert_auto_consolidation`
deletes a run-minted canonical without checking whether it changed since. Here it would delete the
curator's 12-10 correction and leave five records with `x_superseded_by` pointing at a deleted id.
This comes from reading the code, not from a run. It is filed as ticket
`tkt_0RY454K1DMF8XGYERTCSN888WP` (task 13931).

### Thresholds (`fused-memory/config/consolidation-review.yaml`)

| Key | Before | After | Reasoning |
|---|---|---|---|
| `window_days` | 30 | 30 | Matches the ρ2 chain's 2592000 s interval. |
| `min_ruled_proposals` | 20 | 3 | At about 4 rulings a month, 20 is never reached: `rejections()` answers `too_few_ruled` every month and all four alarms stay silent, including the absolute ones. 3 is the smallest sample in which a share is not one ruling. At a Poisson mean of 4, about 24% of months still fall below 3 (see task 13930, recommendation 2). |
| `rejected_share_alarm` | 0.60 | 0.75 | Offline base rate before the adjudicator: 2 of 7 rejected (p ≈ 0.29). At 0.75, a normal month fires with P(3 of 3) ≈ 2%, P(≥ 3 of 4) ≈ 7% or P(≥ 4 of 5) ≈ 3%. At 0.60 with n = 3 (2 of 3), it would fire in about 20% of months. So the alarm means "most of a month's rulings were rejected". |
| `reason_code_original_rejections_alarm` | 25 | 5 | 25 could never be reached. 5 is more than a whole normal month's rulings, so it fires only when one failure class piles up beyond normal volume. |
| `members_key_fresh_rejections_alarm` | 3 | 3 | Three fresh rejections of one member set take about 60 days of re-proposal across 30-day memo windows. That fits the 90-day row retention and is a real Stage 1 loop. Nothing observed argues for moving it. |
| `open_blocking_records_alarm` | 1 | 1 | Any open blocking executor record is real. The one exception is the stale `esc-auto-consolidation-1` (below), which must be closed. |

All of these rest on one live ruling. ρ3 (task 10614) owns the next revision.
`scripts/tests/test_check_auto_consolidation.py::TestCommittedThresholds` runs the committed values
over three ledgers at the observed volume: a normal month holds, a mostly-rejected month fires, and an
open blocking record fires. When ρ3 changes the values, those scenarios change with them.

### Recommendations

1. **Close `esc-auto-consolidation-1` before ρ2's first run (seeded 2027-01-20).** It is the
   `adjudicator_calibration_failed` record for the superseded identity `ffc01af6…`, pending at L1
   since 2026-12-03 11:13Z. `rejections` counts it as an open blocking record, and with the new
   minimum the first month with 3 or more rulings will fail on it. Reported to Leo as `esc-10613-2`.
   This review did not resolve it.
2. **Fix the alarm's two code gaps**, filed as ticket `tkt_0RY454B3RG48Z4HT7WD6YTR9XD` (task 13930):
   - Low volume should silence only the share alarm, not the absolute alarms.
   - A superseded identity's calibration-failure record should not count as open.

   PRD ρ2's "fewer than 20 proposals" is already stale as of this review: the committed minimum is
   `min_ruled_proposals` in `fused-memory/config/consolidation-review.yaml`, now 3. Task 13930
   should replace the literal with a pointer to that key, not with a new number, along with the
   "Filing values, to be replaced by ρ1" clause.
3. **Guard `--revert` against a canonical changed after minting.** Filed as ticket
   `tkt_0RY454K1DMF8XGYERTCSN888WP` (task 13931).
4. **Do not stage reify yet.** One live ruling says nothing about fold or rejection quality. The pass
   calibration has no margin, and an identity change already cost about 4 days of downtime. ρ2 and
   these reviews read dark_factory only, so staging reify now would run without the review that
   E8's accepted risk depends on. The alarm itself goes live only with this change. ρ3 (task 10614)
   decides with a month of data. No staging task is filed.
5. **ρ3 should re-measure the proposal rate.** If it stays near one a week, the thresholds above
   stand. Otherwise they move with it.
