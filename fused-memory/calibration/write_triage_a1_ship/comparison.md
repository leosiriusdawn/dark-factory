# Write-triage judge arms: prompt by model

Baseline arm: `shipped` x `gpt-6.1-sol`. Every arm judged the same population:

- `fixture_path`: `tests/fixtures/write_triage_calibration.jsonl`
- `slate_mode`: `retrieved`
- `project_id`: `reify`
- `t_high`: `0.8868282526657318`
- `t_low`: `0.5229672433064231`
- `candidate_k`: `20`
- `judge_candidate_count`: `5`
- `field_chars`: `4000`
- `case_count`: `84`
- `canonical_aliases_path`: `tests/fixtures/write_triage_calibration.canonical_aliases.json`

## Arms

| wording | model | cosine middle band | judged restate band | every judged case | false contested | pseudo_contradiction contested | duplicate contested | duplicate attach strict | duplicate attach any |
|---|---|---|---|---|---|---|---|---|---|
| shipped | gpt-6.1-sol | 23/73 = `0.3151` | 4/11 = `0.3636` | 27/84 = `0.3214` | 52 | 5 | 47 | 17/75 | 73/75 |
| f3p | gpt-6.1-sol | 32/73 = `0.4384` | 6/11 = `0.5455` | 38/84 = `0.4524` | 40 | 5 | 35 | 18/75 | 72/75 |

## Prompt effect at each model (arm minus the `shipped` arm)

| model | wording | middle_band_accuracy | restate_band_accuracy | judged_accuracy | false_contested | pseudo_contradiction_contested | duplicate_contested | duplicate_attach_strict | duplicate_attach_any |
|---|---|---|---|---|---|---|---|---|---|
| gpt-6.1-sol | f3p | 0.1233 | 0.1819 | 0.131 | -12 | 0 | -12 | 1 | -1 |

## Model effect at each prompt (arm minus the `gpt-6.1-sol` arm)

| wording | model | middle_band_accuracy | restate_band_accuracy | judged_accuracy | false_contested | pseudo_contradiction_contested | duplicate_contested | duplicate_attach_strict | duplicate_attach_any |
|---|---|---|---|---|---|---|---|---|---|
