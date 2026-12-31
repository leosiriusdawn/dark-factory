# Write-triage judge accuracy report

## Per-class accuracy

| class | n | correct | accuracy |
|---|---|---|---|
| duplicate | 75 | 43 | 0.5733 |
| distinct | 3 | 0 | 0.0 |
| pseudo_contradiction | 6 | 3 | 0.5 |
| distractor | 18 | 18 | 1.0 |

## Confusion — expected class by observed verdict

| class | amended | contested | restated | stored |
|---|---|---|---|---|
| duplicate | 10 | 29 | 33 | 3 |
| distinct | 0 | 1 | 2 | 0 |
| pseudo_contradiction | 0 | 3 | 3 | 0 |
| distractor | 0 | 0 | 0 | 18 |

## Where the writes attached, and which band answered

- duplicates attaching to their OWN canonical (strict): 72/75 = `0.96`
- duplicates attaching to ANYTHING: 72/75 = `0.96`
- attaches landing on a record that is NOT the case's canonical: 0/81 of all attaches = `0.0`
- attaches on a `distinct`/`pseudo_contradiction`/`distractor` case: 9/27 = `0.3333`
- the case's canonical was ON the slate: 84/102 = `0.8235`
- cases whose canonical is no longer in the corpus: `0`
- judge accuracy restricted to the cosine MIDDLE band [t_low, t_high): 64/102 = `0.6275`
- LLM calls made: `102`, tokens: `402647`

### Band split — expected class by the cosine band (`decide_band`) it fell in

| class | restated | judge | stored |
|---|---|---|---|
| duplicate | 0 | 75 | 0 |
| distinct | 0 | 3 | 0 |
| pseudo_contradiction | 0 | 6 | 0 |
| distractor | 0 | 18 | 0 |

## Routing — what `route_band` sent the judge

- restate-band (cosine >= t_high) writes sent to the judge: 0/0; kept `restated` as near-verbatim repeats of their band winner: 0/0
- judge accuracy on the restate-band writes it was sent: 0/0 = `None`
- judge accuracy on every case it saw: 64/102 = `0.6275`

### Route split — expected class by the route `route_band` took

| class | restated | judge | stored |
|---|---|---|---|
| duplicate | 0 | 75 | 0 |
| distinct | 0 | 3 | 0 |
| pseudo_contradiction | 0 | 6 | 0 |
| distractor | 0 | 18 | 0 |

## Duplicate attach split (a distribution, not an error term)

- `restated`: 33
- `amended`: 10

## Contested

- contested verdicts observed: **33**, all of which are FALSE POSITIVES.
- ground truth available: `False`
- `no_positive_contested_labels: the fixture carries 6 pseudo_contradiction records, every one curator-adjudicated NOT a contradiction, and 0 records labelled as a genuine contradiction. Contested recall and precision are therefore unmeasurable against this corpus; only the false-positive count below is a measurement.`

## Caveats

- No accuracy floor is asserted anywhere in this script or its tests (PRD D10). This artifact is evidence for a human decision, not a gate.
- false_contested counts EVERY contested verdict, and every one of them is a false positive — see contested_ground_truth. A judge structurally incapable of ever answering `contested` would score identically to a perfect one here, so a low number is not evidence that the contradiction detector works.
- The duplicate class accepts BOTH `restated` and `amended`, because the curator's labels do not separate a verbatim restatement from a rediscovery carrying a novel fragment. The split between them is reported as a distribution and is not scored as error. NOT SCORED IS NOT THE SAME AS NOT CONSEQUENTIAL: `_TRIAGE_ATTACH_KINDS` in `server/tools.py` files a `restated` verdict as a SIGHTING, which `grouped_read` only counts, and an `amended` one as an AMENDMENT, whose text is digested into the canonical's grouped read. A swing between the two therefore changes what an operator reads while leaving every accuracy above unmoved, so read this split as a behaviour selector rather than as noise.
- The distractor class is a control this script constructs, not a curator label: one case per cluster whose slate carries no correct attach target at all. It is what distinguishes a judge that classifies from a judge that attaches to whatever it is shown.
- Every accuracy here is measured over the WHOLE labelled corpus, not over the [t_low, t_high) middle band the production judge is actually responsible for. `build_judge_cases` emits a case for every non-canonical record and `run_judge_eval` calls the judge on each one directly — `decide_band`, `t_high` and `t_low` never enter the picture, and the band decision handed to `judge_write` is SYNTHESIZED as a middle-band one. So these figures include records that in production are answered deterministically without the judge ever seeing them, and whether the middle band alone would score higher or lower is not measured here. Filtering the cases to the band would need real per-record similarities and is deliberately not done.
- Under the shipped `contests` definition — the entry says any part of a candidate is wrong, outdated or different (Leo's ruling 2026-09-30, plans/write-triage-flip-readiness-prd.md §11.3 C1'', read of any part since task 15751) — the judge answered `contested` on 3 of 6 pseudo_contradiction cases (of the 6 the judge saw); all outcomes: `amended` 0, `contested` 3, `restated` 3, `stored` 0. These records were adjudicated NOT contradictions under the EARLIER definition ("cannot be true at the same time"), and this report still scores `contested` on them as wrong and counts it in false_contested. The fixture is deliberately not relabelled, so this reports how the new definition reads them without asserting which reading is right.
- The judge, `gpt-6.1-sol`, answered `contested` on 29 of 75 duplicate cases (of the 75 the judge saw). The curator labelled each duplicate the same claim as its canonical, so this report scores `contested` on one as wrong; with triage enabled, each is a write this judge would flag `contested` for a human to read. The `contests` definition was settled on a frontier reasoning judge: its live boundary test, fused-memory/tests/server/test_write_triage_judge.py::TestTheShippedWordingLive, pins one, because gpt-4o-mini answers that test's outdated cases `contested` under the earlier wording too. Where this judge is not the model that test pins, the figure measures the wording on a judge it was not settled on: read it beside a run on that model before deciding which judge the flip ships.

## Provenance

- `fixture_path`: `tests/fixtures/write_triage_calibration.jsonl`
- `judge_provider`: `openai`
- `judge_model`: `gpt-6.1-sol`
- `judge_system_prompt_sha256`: `ec895da68a9a35542cf6880f3594da1b21dd245c5ed47141ec9735ef5c6c7296`
- `limit`: `None`
- `canonical_aliases_path`: `tests/fixtures/write_triage_calibration.canonical_aliases.json`
- `canonical_aliases_count`: `3`
- `cases_path`: `calibration/write_triage_a1_ship/shipped__seeded.cases.jsonl`
- `slate_mode`: `seeded`
- `field_chars`: `4000`
- `record_count`: `104`
- `case_count`: `102`
- `candidate_count`: `5`
- `candidate_count_min`: `5`
- `distractor_count`: `4`
- `distractor_count_requested`: `4`
- `judge_candidate_count`: `5`
- `judge_enabled`: `True`
- `project_id`: `None`
- `t_high`: `None`
- `t_low`: `None`
- `candidate_k`: `None`
- `canonical_absent`: `None`
- `degraded_retrievals`: `None`
- `self_retrieved`: `None`
