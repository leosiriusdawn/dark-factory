# Follow-up filing shape observation, 2026-12-17 (θ, 14 days after the integration gate)

The θ report of plans/follow-up-filing-shape-prd.md §6 row θ and §3 decision 17: per project, what
each follow-up filing shape producer (α..η) wrote in the 14 days after the integration gate ι
(task 8420) landed, with every series that no producer has written marked as such, a state distinct
from a measured zero. Task 8421. Read-only over the four projects' stores. Times are UTC.

- Script: `scripts/followup_filing_shape_report.py`. Its module docstring holds every definition the
  figures below use: window, producer census, each series' rule, the baselines with their citations,
  and the exit codes.
- Window: `2026-12-02T23:48:42+00:00` (ι's landing: the dark-factory runs.db `merge_finalized`
  done for task 8420) to `2026-12-17T00:38:19.074927+00:00` (the run time). That is 14.03 days,
  since inclusive and until exclusive.
- Code measured: main at `23c573f88a70227ff6310143da7180c6da0fd38d`. The script ran from the
  task/8421 branch at its step-12 commit ("followup_filing_shape_report: the curator-fold series"),
  because it was not on main yet.
- Command, from the task/8421 worktree root:

```
uv run --project shared python scripts/followup_filing_shape_report.py \
  --project-root /home/leo/src/dark-factory --project-root /home/leo/src/reify \
  --project-root /home/leo/src/solar-challenge --project-root /home/leo/src/solar-challenge-platform \
  --since 2026-12-02T23:48:42+00:00 --combine-audit /home/leo/src/dark-factory/data/combine_audit.jsonl
```

The script's output follows verbatim, from its own `# Follow-up filing shape report` heading to the
end of the solar_challenge_platform section.

# Follow-up filing shape report

Window: `2026-12-02T23:48:42+00:00` to `2026-12-17T00:38:19.074927+00:00` (since inclusive, until exclusive).

## dark_factory

Root: `/home/leo/src/dark-factory`

### Producer census

| producer | leaf | writes | records (all time) |
|---|---|---|---|
| declared_scope_stamps | α | tasks.db metadata.declared_scope stamps | 5730 |
| followup_items | β | tasks.db metadata.followup_items lists | 1453 |
| combine_item_fields | γ | combine-audit rows carrying items_before | 625 |
| batch_internal_folds | δ | combine-audit rows with batch_internal true | 54 |
| followup_hold_records | ε | tasks.db metadata.followup_holder markers and metadata.followup_hold records | 4968 |
| followup_hold_promotions | ζ | tasks.db metadata.followup_hold.promoted records | 37 |
| declared_scope_outcome_events | η | runs.db declared_scope_outcome events | 597 |
| merge_finalized_events | merge lane | runs.db merge_finalized events | 8033 |

Tasks with undecodable metadata: 0

### Bundles filed

Producer: followup_items (β), 1453 records all time.

| bundles filed | items filed | items/bundle p50 | items/bundle p90 | filing time unknown (all time) | undecodable (all time) |
|---|---|---|---|---|---|
| 482 | 644 | 1 | 2 | 224 | 0 |

### Landings and verifies

Producer: merge_finalized_events (merge lane), 8033 records all time.

Low-FU landings in window: 23; scaled to S5's 31.5-day window: 51.6; S5 baseline: 230.
Bundle landings in window: 61, carrying 79 items.

| landings | n | task verifies / landing | merge verifies / landing | total / landing |
|---|---|---|---|---|
| low-FU | 23 | 0.52 | 0.91 | 1.43 |
| bundle | 61 | 0.11 | 0.64 | 0.75 |
| S4 baseline | - | 2.58 | 1.36 | 3.94 |

S5 counted landings that landed files, read from git; a landing here is the first merge_finalized done, which is S4's rule.

### Held population

Producer: followup_hold_records (ε), 4968 records all time.

| held now | of which pending | §2 backfill baseline | newly held in window | undecodable hold records (all time) |
|---|---|---|---|---|
| 4899 | 4898 | 1332 | 1266 | 0 |

### Promotions by cause

Producer: followup_hold_promotions (ζ), 37 records all time.

| cause | all time | in window |
|---|---|---|
| dependent | 7 | 5 |
| citation | 0 | 0 |
| combine | 16 | 13 |
| pack | 0 | 0 |
| rider | 0 | 0 |
| human | 14 | 7 |

### Declared-scope confusion table

Producer: declared_scope_outcome_events (η), 597 records all time.

| declared | n | <= 20 | 21-300 | > 300 | unmeasured | median non-test lines |
|---|---|---|---|---|---|---|
| narrow | 99 | 35 | 51 | 13 | 0 | 44 |
| moderate (3-5 files) | 109 | 15 | 54 | 40 | 0 | 184 |
| moderate (1-2 files, text >= 6000) | 1 | 0 | 1 | 0 | 0 | 112 |
| broad | 105 | 9 | 19 | 77 | 0 | 593 |
| undeclared | 155 | 98 | 52 | 5 | 0 | 2 |
| unstamped | 128 | 10 | 58 | 60 | 0 | 275 |

Outcome events with an unrecognised band: 0.

### Curator combines

Producer: combine_item_fields (γ), 625 records all time.

| applied combines | refused combines | items folded | undecodable audit lines (file-wide) |
|---|---|---|---|
| 216 | 5 | 58 | 0 |

### Within-batch folds

Producer: batch_internal_folds (δ), 54 records all time.

| within-batch combines | within-batch drops |
|---|---|
| 33 | 1 |

## reify

Root: `/home/leo/src/reify`

### Producer census

| producer | leaf | writes | records (all time) |
|---|---|---|---|
| declared_scope_stamps | α | tasks.db metadata.declared_scope stamps | 2441 |
| followup_items | β | tasks.db metadata.followup_items lists | 847 |
| combine_item_fields | γ | combine-audit rows carrying items_before | 284 |
| batch_internal_folds | δ | combine-audit rows with batch_internal true | 22 |
| followup_hold_records | ε | tasks.db metadata.followup_holder markers and metadata.followup_hold records | 2710 |
| followup_hold_promotions | ζ | tasks.db metadata.followup_hold.promoted records | 21 |
| declared_scope_outcome_events | η | runs.db declared_scope_outcome events | 462 |
| merge_finalized_events | merge lane | runs.db merge_finalized events | 6104 |

Tasks with undecodable metadata: 0

### Bundles filed

Producer: followup_items (β), 847 records all time.

| bundles filed | items filed | items/bundle p50 | items/bundle p90 | filing time unknown (all time) | undecodable (all time) |
|---|---|---|---|---|---|
| 423 | 651 | 1 | 3 | 55 | 0 |

### Landings and verifies

Producer: merge_finalized_events (merge lane), 6104 records all time.

Low-FU landings in window: 17; scaled to S5's 31.5-day window: 38.2; S5 baseline: 151.
Bundle landings in window: 19, carrying 24 items.

| landings | n | task verifies / landing | merge verifies / landing | total / landing |
|---|---|---|---|---|
| low-FU | 17 | 0.65 | 0.94 | 1.59 |
| bundle | 19 | 0.47 | 0.68 | 1.16 |
| S4 baseline | - | 2.38 | 1.14 | 3.52 |

S5 counted landings that landed files, read from git; a landing here is the first merge_finalized done, which is S4's rule.

### Held population

Producer: followup_hold_records (ε), 2710 records all time.

| held now | of which pending | §2 backfill baseline | newly held in window | undecodable hold records (all time) |
|---|---|---|---|---|
| 2631 | 2631 | 6 | 933 | 0 |

### Promotions by cause

Producer: followup_hold_promotions (ζ), 21 records all time.

| cause | all time | in window |
|---|---|---|
| dependent | 6 | 3 |
| citation | 3 | 3 |
| combine | 8 | 6 |
| pack | 0 | 0 |
| rider | 0 | 0 |
| human | 4 | 3 |

### Declared-scope confusion table

Producer: declared_scope_outcome_events (η), 462 records all time.

| declared | n | <= 20 | 21-300 | > 300 | unmeasured | median non-test lines |
|---|---|---|---|---|---|---|
| narrow | 38 | 18 | 12 | 8 | 0 | 21 |
| moderate (3-5 files) | 53 | 11 | 24 | 18 | 0 | 157 |
| moderate (1-2 files, text >= 6000) | 15 | 1 | 5 | 9 | 0 | 476 |
| broad | 24 | 2 | 13 | 9 | 0 | 246 |
| undeclared | 32 | 16 | 13 | 3 | 0 | 20 |
| unstamped | 284 | 28 | 96 | 160 | 0 | 377 |

Outcome events with an unrecognised band: 0.

### Curator combines

Producer: combine_item_fields (γ), 284 records all time.

| applied combines | refused combines | items folded | undecodable audit lines (file-wide) |
|---|---|---|---|
| 155 | 3 | 37 | 0 |

### Within-batch folds

Producer: batch_internal_folds (δ), 22 records all time.

| within-batch combines | within-batch drops |
|---|---|
| 17 | 2 |

## solar_challenge

Root: `/home/leo/src/solar-challenge`

### Producer census

| producer | leaf | writes | records (all time) |
|---|---|---|---|
| declared_scope_stamps | α | tasks.db metadata.declared_scope stamps | 459 |
| followup_items | β | tasks.db metadata.followup_items lists | 144 |
| combine_item_fields | γ | combine-audit rows carrying items_before | 23 |
| batch_internal_folds | δ | combine-audit rows with batch_internal true | 5 |
| followup_hold_records | ε | tasks.db metadata.followup_holder markers and metadata.followup_hold records | 247 |
| followup_hold_promotions | ζ | tasks.db metadata.followup_hold.promoted records | 2 |
| declared_scope_outcome_events | η | runs.db declared_scope_outcome events | 5 |
| merge_finalized_events | merge lane | runs.db merge_finalized events | 1920 |

Tasks with undecodable metadata: 0

### Bundles filed

Producer: followup_items (β), 144 records all time.

| bundles filed | items filed | items/bundle p50 | items/bundle p90 | filing time unknown (all time) | undecodable (all time) |
|---|---|---|---|---|---|
| 1 | 1 | 1 | 1 | 9 | 0 |

### Landings and verifies

Producer: merge_finalized_events (merge lane), 1920 records all time.

Low-FU landings in window: 0; scaled to S5's 31.5-day window: 0.0; S5 baseline: 553.
Bundle landings in window: 0, carrying 0 items.

| landings | n | task verifies / landing | merge verifies / landing | total / landing |
|---|---|---|---|---|
| low-FU | 0 | - | - | - |
| bundle | 0 | - | - | - |
| S4 baseline | - | 2.59 | 1.01 | 3.6 |

S5 counted landings that landed files, read from git; a landing here is the first merge_finalized done, which is S4's rule.

### Held population

Producer: followup_hold_records (ε), 247 records all time.

| held now | of which pending | §2 backfill baseline | newly held in window | undecodable hold records (all time) |
|---|---|---|---|---|
| 242 | 242 | 26 | 3 | 0 |

### Promotions by cause

Producer: followup_hold_promotions (ζ), 2 records all time.

| cause | all time | in window |
|---|---|---|
| dependent | 2 | 0 |
| citation | 0 | 0 |
| combine | 0 | 0 |
| pack | 0 | 0 |
| rider | 0 | 0 |
| human | 0 | 0 |

### Declared-scope confusion table

Producer: declared_scope_outcome_events (η), 5 records all time.

| declared | n | <= 20 | 21-300 | > 300 | unmeasured | median non-test lines |
|---|---|---|---|---|---|---|
| narrow | 1 | 1 | 0 | 0 | 0 | 4 |
| moderate (3-5 files) | 0 | 0 | 0 | 0 | 0 | - |
| moderate (1-2 files, text >= 6000) | 0 | 0 | 0 | 0 | 0 | - |
| broad | 0 | 0 | 0 | 0 | 0 | - |
| undeclared | 3 | 3 | 0 | 0 | 0 | 13 |
| unstamped | 0 | 0 | 0 | 0 | 0 | - |

Outcome events with an unrecognised band: 0.

### Curator combines

Producer: combine_item_fields (γ), 23 records all time.

| applied combines | refused combines | items folded | undecodable audit lines (file-wide) |
|---|---|---|---|
| 0 | 0 | 0 | 0 |

### Within-batch folds

Producer: batch_internal_folds (δ), 5 records all time.

| within-batch combines | within-batch drops |
|---|---|
| 0 | 0 |

## solar_challenge_platform

Root: `/home/leo/src/solar-challenge-platform`

### Producer census

| producer | leaf | writes | records (all time) |
|---|---|---|---|
| declared_scope_stamps | α | tasks.db metadata.declared_scope stamps | 1239 |
| followup_items | β | tasks.db metadata.followup_items lists | 436 |
| combine_item_fields | γ | combine-audit rows carrying items_before | 122 |
| batch_internal_folds | δ | combine-audit rows with batch_internal true | 13 |
| followup_hold_records | ε | tasks.db metadata.followup_holder markers and metadata.followup_hold records | 1021 |
| followup_hold_promotions | ζ | tasks.db metadata.followup_hold.promoted records | 7 |
| declared_scope_outcome_events | η | runs.db declared_scope_outcome events | 138 |
| merge_finalized_events | merge lane | runs.db merge_finalized events | 1939 |

Tasks with undecodable metadata: 0

### Bundles filed

Producer: followup_items (β), 436 records all time.

| bundles filed | items filed | items/bundle p50 | items/bundle p90 | filing time unknown (all time) | undecodable (all time) |
|---|---|---|---|---|---|
| 123 | 156 | 1 | 2 | 24 | 0 |

### Landings and verifies

Producer: merge_finalized_events (merge lane), 1939 records all time.

Low-FU landings in window: 2; scaled to S5's 31.5-day window: 4.5; S5 baseline: 402.
Bundle landings in window: 6, carrying 11 items.

| landings | n | task verifies / landing | merge verifies / landing | total / landing |
|---|---|---|---|---|
| low-FU | 2 | 0.5 | 1.0 | 1.5 |
| bundle | 6 | 1.67 | 1.17 | 2.83 |
| S4 baseline | - | 2.36 | 1.04 | 3.4 |

S5 counted landings that landed files, read from git; a landing here is the first merge_finalized done, which is S4's rule.

### Held population

Producer: followup_hold_records (ε), 1021 records all time.

| held now | of which pending | §2 backfill baseline | newly held in window | undecodable hold records (all time) |
|---|---|---|---|---|
| 1012 | 1012 | 91 | 301 | 0 |

### Promotions by cause

Producer: followup_hold_promotions (ζ), 7 records all time.

| cause | all time | in window |
|---|---|---|
| dependent | 5 | 0 |
| citation | 0 | 0 |
| combine | 2 | 0 |
| pack | 0 | 0 |
| rider | 0 | 0 |
| human | 0 | 0 |

### Declared-scope confusion table

Producer: declared_scope_outcome_events (η), 138 records all time.

| declared | n | <= 20 | 21-300 | > 300 | unmeasured | median non-test lines |
|---|---|---|---|---|---|---|
| narrow | 14 | 4 | 9 | 1 | 0 | 33 |
| moderate (3-5 files) | 23 | 6 | 5 | 12 | 0 | 306 |
| moderate (1-2 files, text >= 6000) | 0 | 0 | 0 | 0 | 0 | - |
| broad | 10 | 1 | 2 | 7 | 0 | 602 |
| undeclared | 10 | 6 | 3 | 1 | 0 | 13 |
| unstamped | 81 | 2 | 21 | 58 | 0 | 547 |

Outcome events with an unrecognised band: 0.

### Curator combines

Producer: combine_item_fields (γ), 122 records all time.

| applied combines | refused combines | items folded | undecodable audit lines (file-wide) |
|---|---|---|---|
| 28 | 1 | 7 | 0 |

### Within-batch folds

Producer: batch_internal_folds (δ), 13 records all time.

| within-batch combines | within-batch drops |
|---|---|
| 6 | 0 |

# Reading, per series

Observations are the figures above unless a line says otherwise. A causal reading is on its own line
marked `Hypothesis:`; none of those was tested here.

## Producer census

Every producer wrote in every project: α..η and the merge lane's `merge_finalized` all count above
zero in dark_factory, reify, solar_challenge and solar_challenge_platform. **No series reads "producer
has not written"** in any project, so θ's INV-13 proof holds for all four. The thinnest producers are
solar_challenge's: η wrote 5 outcome events all time and ζ 2 promotions. In all four projects the
undecodable counts are 0: task metadata, bundles, hold records and combine-audit lines.

## Bundles filed (β)

- dark_factory filed 482 bundles carrying 644 items (1.34 items a bundle). reify filed 423 with 651
  (1.54), solar_challenge_platform 123 with 156 (1.27), and solar_challenge 1 with 1.
- Items per bundle: p50 is 1 in every project; p90 is 2 in dark_factory and solar_challenge_platform
  and 3 in reify. Most bundles carry one observation.
- Bundles with no `created_at`, all time, are counted apart and never treated as filed in the window:
  dark_factory 224, reify 55, solar_challenge 9, solar_challenge_platform 24.

## Landings and verifies (merge_finalized)

- Low-FU landings, scaled to S5's 31.5-day window, against the S5 baseline:

  | project | low-FU landings in window | scaled to 31.5 days | S5 baseline | share of baseline |
  |---|---|---|---|---|
  | dark_factory | 23 | 51.6 | 230 | 22% |
  | reify | 17 | 38.2 | 151 | 25% |
  | solar_challenge | 0 | 0.0 | 553 | 0% |
  | solar_challenge_platform | 2 | 4.5 | 402 | 1% |

- Bundle landings: dark_factory 61 carrying 79 items; reify 19 carrying 24; solar_challenge_platform 6
  carrying 11; solar_challenge 0.
- Verifies per landing, against S4's task + merge: dark_factory low-FU 0.52 + 0.91 = 1.43 against
  3.94, and bundle 0.11 + 0.64 = 0.75. reify low-FU 1.59 and bundle 1.16, against 3.52.
  solar_challenge_platform low-FU 1.5 (n = 2) and bundle 2.83, against 3.4.
- **Event coverage bounds these means.** It was measured separately, with a read-only probe that
  reused the script's own loaders and rules over the same window. It counts how many of the window's
  landed tasks have ANY `verify_admission_plan` row, and how many ANY `merge_verify` row, in runs.db:

  | project | population | landings | with a verify_admission_plan row | with a merge_verify row |
  |---|---|---|---|---|
  | dark_factory | all | 651 | 62 | 368 |
  | dark_factory | low-FU | 23 | 6 | 14 |
  | dark_factory | bundle | 61 | 7 | 30 |
  | reify | all | 480 | 185 | 355 |
  | reify | low-FU | 17 | 7 | 14 |
  | reify | bundle | 19 | 8 | 13 |
  | solar_challenge | all | 4 | 1 | 4 |
  | solar_challenge_platform | all | 140 | 95 | 140 |
  | solar_challenge_platform | low-FU | 2 | 1 | 2 |
  | solar_challenge_platform | bundle | 6 | 4 | 6 |

  A landing with no event counts as zero verifies under S4's rule. So the dark_factory means are a
  floor on the events the rule sees, not a count of the verifies run, and they do not compare with S4
  like for like. That holds most for task verifies: 62 of 651 dark_factory landings have any
  admission-plan row.
- Hypothesis: most dark_factory task verifies in this window ran without emitting a
  `verify_admission_plan` row (for example, served by the verify-result cache, or on a path that skips
  the admission gate). A merge verify of a chain is recorded once, under one task_id, with the others
  listed in `data.chain_task_ids`. Whichever holds, S4's rule needs re-deriving before this comparison
  can carry a decision.
- Hypothesis: the low-FU landing rate is 22–25% of S5's in dark_factory and reify because the hold (ε)
  parks new low follow-ups behind the holder (see the held population below), so few of them dispatch.

## Held population (ε)

| project | held now | of which pending | §2 backfill baseline | newly held in window |
|---|---|---|---|---|
| dark_factory | 4,899 | 4,898 | 1,332 | 1,266 |
| reify | 2,631 | 2,631 | 6 | 933 |
| solar_challenge | 242 | 242 | 26 | 3 |
| solar_challenge_platform | 1,012 | 1,012 | 91 | 301 |

- dark_factory holds 4,899 tasks now, 3.7 times the §2 backfill baseline of 1,332.
- The §2 baselines count only tasks that were READY at the backfill (PRD §2: pending, no unmet local
  dependency, no deferred_watch, no milestone, not deterministic). Held now counts every ACTIVE task
  with an edge on the holder, including those held at filing since. reify's 6 against 2,631 is the
  extreme case: §2 records 742 reify tasks then waiting on Ω alone, which were not ready and so were
  not in its 6. The ratio is therefore not like for like, least of all in reify.

## Promotions by cause (ζ)

- In the window, dark_factory promoted 25: dependent 5, combine 13, human 7. reify promoted 15:
  dependent 3, citation 3, combine 6, human 3. solar_challenge and solar_challenge_platform promoted
  none in the window; all time they hold 2 (dependent) and 7 (dependent 5, combine 2).
- `pack` and `rider` are 0 all time in every project.
- Hypothesis: neither drain the ε waiver names, the packing sweep or the riders, has promoted a held
  task yet in any project.

## Declared-scope confusion table (η)

- In dark_factory and solar_challenge_platform, narrow, moderate (3–5 files) and broad land in
  increasing non-test medians:
  - dark_factory: 44, 184 and 593 lines (n 99, 109, 105);
  - solar_challenge_platform: 33, 306 and 602 (n 14, 23, 10).
- reify does not order broad above moderate: narrow 21, moderate (3–5 files) 157, broad 246
  (n 38, 53, 24).
- Narrow tasks that landed more than 300 non-test lines: dark_factory 13 of 99 (13%), reify 8 of 38
  (21%), solar_challenge_platform 1 of 14.
- No outcome event in any project has a null `lines_nontest` (unmeasured 0 everywhere), and none has
  an unrecognised band.
- Unstamped tasks (filed before α) are still landing: dark_factory 128, reify 284,
  solar_challenge_platform 81.
- solar_challenge has 4 outcome events in the window (narrow 1, undeclared 3), too few to read.

## Curator combines (γ) and within-batch folds (δ)

- Applied combines in the window: dark_factory 216 (5 refused, 58 items folded), reify 155 (3
  refused, 37 items), solar_challenge_platform 28 (1 refused, 7 items), solar_challenge 0.
- Within-batch combines and drops: dark_factory 33 and 1, reify 17 and 2, solar_challenge_platform
  6 and 0, solar_challenge 0 and 0.
- Items folded per applied combine: dark_factory 0.27, reify 0.24, solar_challenge_platform 0.25.
- Hypothesis: most applied combines add no new item to the target, because the candidate's items
  repeat keys the target already holds.

# Reopenable questions

1. **The held population, for the no-age-out ruling (decision 15; the ε row's G7 waiver).**
   - Held now against the §2 baseline: dark_factory 4,899 against 1,332; reify 2,631 against 6;
     solar_challenge 242 against 26; solar_challenge_platform 1,012 against 91. The §2 caveat above
     applies: those baselines counted ready tasks only.
   - Net flow in the window, newly held less promoted in the window:
     - dark_factory: +1,241 (1,266 held, 25 promoted), about 88 a day;
     - reify: +918 (933 held, 15 promoted), about 65 a day;
     - solar_challenge: +3;
     - solar_challenge_platform: +301 (301 held, 0 promoted), about 21 a day.
   - Promotions by cause in the window: dark_factory dependent 5, combine 13, human 7; reify
     dependent 3, citation 3, combine 6, human 3; none in solar_challenge or
     solar_challenge_platform. `pack` and `rider` are 0 all time everywhere.
   - The ruling bounds the pool by supervision: the held series, this report, and the packing-sweep
     and riders drains. In this window the pool grew in every project and neither drain promoted
     anything.
   - Question for the ruling's owner: is the pool still bounded in the sense the waiver meant, or does
     decision 15 need reopening until a drain runs? This report measures the growth; it does not
     decide.
2. **The v2 band thresholds (open questions 3 and 4).**
   - Open question 3, the 6,000-character text term. Compare "moderate (1–2 files, text ≥ 6000)" with
     narrow:
     - dark_factory: n = 1 (median 112) against narrow's 99 (median 44). Too small to decide.
     - reify: n = 15, median 476, 9 of 15 (60%) over 300 lines, against narrow's 38, median 21,
       8 of 38 (21%) over 300. In reify the text term picked out tasks that landed larger than narrow
       ones, but n = 15 is small.
     - solar_challenge and solar_challenge_platform: n = 0. Nothing to read.
     - Pooled, the row holds 16 events in 14 days. At that rate a second fortnight adds about 16
       more, still few to decide on.
   - Open question 4, undeclared as its own population. Compare undeclared with narrow:
     - dark_factory: n = 155, median 2, with 98 (63%) at 20 lines or fewer, against narrow's 99,
       median 44, 35 (35%) at 20 or fewer. In dark_factory, undeclared tasks land smaller than
       narrow ones, and n is large enough to read.
     - reify: n = 32, median 20, against narrow's 38, median 21. About the same size.
     - solar_challenge_platform: n = 10, median 13, against narrow's 14, median 33. Too small to
       decide.
     - solar_challenge: n = 3 against 1. Too small.
     - On this evidence, undeclared is not a hidden "large" population. In dark_factory it is the
       smallest one.
