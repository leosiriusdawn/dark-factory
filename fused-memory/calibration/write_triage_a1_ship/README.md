# Shipping lever a1 as the judge prompt: the re-run and its acceptance rule

Task 15751 ships lever a1 of `plans/write-triage-m3-levers.md` as the
write-triage judge prompt: a note that adds to a record and disputes any part
of it is filed `contested`. This directory holds the live re-run that decides
whether the change is accepted. The prompt before it is F3′, selectable as
`f3p` in `scripts/write_triage_judge_wording.py`.

The rule below was committed before any run, so it cannot follow the numbers.

## The acceptance rule

All four are required, on one run each.

1. **Distractor control.** `per_class.distractor.correct` in
   `shipped__seeded.json` is at least that of `f3p__seeded.json`.
2. **Attach accuracy.** `production_shape.duplicate_attach.strict` and `.any`
   in the retrieved `shipped` arbiter
   (`calibration/write_triage_judge_accuracy_report.json`) are each at least
   those of `f3p__retrieved.json`, which judged the same slates.
3. **Hidden corrections (M3).** `a1-e1-combined`'s paired `m3_delta` against
   the study's committed `f3p` rows is at most -0.110.
4. **False contests.** The same arm's `false_conflict_change.population` is at
   most +72. Leo widened this limit from +60 on 2026-12-31, before any run, by
   one amended-sample verdict (12.24), rounded down.

Reported but not deciding: `f3p-repeat`'s delta, which shows drift and
transport effects since the study (it predates the plan proxy); duplicate
accuracy; and the number of duplicates answered contested.

- A run that dies on a transport error is resumed (M3) or restarted from the
  slate snapshot (arbiter). That is not a second roll.
- A finished run is never repeated to get a better number, and the prompt is
  not tuned.
- A miss is escalated with its numbers.

For context, the study read -0.2005 on criterion 3 and +59.47 on criterion 4.
One amended-sample write is worth 12.24 on criterion 4, so the study's own
result is one verdict inside the limit.

The distractor control needs its own two runs because the arbiter's retrieved
slates have no distractor class.

## The result, and the exception Leo granted

One run each, 2026-12-31. The rule above is unchanged.

| criterion | value | limit | result |
|---|---|---|---|
| 1. distractor control | 18/18 | 18/18 | pass |
| 2. attach accuracy, strict | 17/75 | 18/75 | **miss** |
| 2. attach accuracy, any | 73/75 | 72/75 | met |
| 3. hidden corrections | -0.2323 | -0.110 | pass |
| 4. false contests | +60.97 | +72 | pass (over the original +60) |

Criterion 2 is not met. Leo accepted the prompt anyway on 2026-12-31
(escalation esc-15751-5), as an exception to this rule and not as a pass. The
miss is one duplicate, case index 2: F3′ called it `restated` and linked it to
its canonical record, and a1 calls it `contested` and links it to
`288805b3-c2e2-4af5-ade1-ef3968fb1b60`, a live record outside the labelled
fixture. The other 74 agree on this measure.

The price Leo was shown: on the same slates a1 answers 47 of the 75 duplicates
`contested`, against 35 for F3′. The week of live filings rated by task 15752,
before task 3131 is released, is the check on what this costs in use.

The other figures the rule reports without deciding on:

- `f3p-repeat`'s `m3_delta` is +0.0444 [-0.0062, +0.1108].
- Duplicate accuracy is 26/75 on the retrieved slates against 37/75 for F3′,
  and 43/75 on the seeded slates against 49/75.

Two labels in the committed files name the wrong prompt. The figures and the
`judge_system_prompt_sha256` values beside them are right:

- The `pseudo_contradiction` caveat in `f3p__retrieved.{json,md}` and
  `f3p__seeded.{json,md}` gives the new any-part definition of `contests`. Those
  runs sent F3′, which does not contain it.
- `shipped_prompt_commit` and `shipped_prompt_sha256` in `m3_report.{json,md}`
  name the baseline arm's prompt, which is F3′, not the prompt shipped here.

One step differed from the runbook. The slates were snapshotted by the
arbiter's own retrieval in a separate step and checked before any judge call,
so the arbiter run also read them with `--slates-in`, not `--slates-out`.

## Runbook

Run every command from `fused-memory/`. Scratch output goes under `../data/`,
which is gitignored: it holds memory texts, so it is never committed, and it is
deleted at the end.

### Credentials

The judge is reached only through the ChatGPT-plan proxy: set
`OPENAI_PLAN_PROXY_URL` and `OPENAI_PLAN_PROXY_KEY` as
`calibration/write_triage_judge_arms/README.md` section 0 says. The arbiter's
retrieval also embeds the fixture records with `OPENAI_API_KEY`. Agent shells
are not given these keys, so who runs this, and with what, is a human ruling.
Leo ruled on 2026-12-31 (escalation esc-15751-5) that the interactive L2
watcher session runs sections 1 and 2 through its own sub-agent. No task agent
does, and no credential is granted to the task.

Unsetting the variables does not prevent a live call from pytest.
`graphiti_core` calls `load_dotenv()` at import, which from a task worktree
finds the main checkout's `.env` (task 10728). Set `PYTHON_DOTENV_DISABLED=1`
on every fused-memory pytest run that is not meant to call the judge, and do
not run the live tests of section 2 without that ruling.

### 1. The M3 re-run

Rebuild the cases:

```bash
DATA=/home/leo/src/dark-factory/data
python scripts/write_triage_m3_replay_cases.py build \
    --items calibration/write_triage_v2_soak_items.jsonl \
    --texts $DATA/write-triage-v21-rebase-2026-10-21/texts.json \
    --key $DATA/write-triage-v21-rebase-2026-10-21/key.json \
    --hoist $DATA/write-triage-soak-2026-10-19/correctness/hoist.json \
    --adjudications $DATA/write-triage-soak-2026-10-19/correctness/adjudications.jsonl \
    --attaches $DATA/write-triage-soak-2026-10-19/correctness/attaches_soak.json \
    --cases-out ../data/write-triage-m3-levers/cases.jsonl \
    --features-out ../data/write-triage-m3-levers/features.jsonl
sha256sum ../data/write-triage-m3-levers/cases.jsonl
```

The digest must be
`c145d76ffc73d4b4ffcecc43c1895b94ec19cd797528b6305909adef073a621c`, the one on
the study's rows. Stop if it is not.

Replay the arms. The first two make 591 judge calls each, the third none. Run
it again until it exits 0:

```bash
python scripts/run_write_triage_m3_levers.py run \
    --cases ../data/write-triage-m3-levers/cases.jsonl \
    --arms f3p-repeat,a1-partial-dispute,a1-e1-combined \
    --arms-dir ../data/write-triage-a1-ship/arms --budget-usd 10
```

Score them against the study's `f3p` rows, and commit the fresh rows only:

```bash
cp calibration/write_triage_m3_lever_arms/f3p.jsonl ../data/write-triage-a1-ship/arms/
python scripts/score_write_triage_m3_levers.py report \
    --arms-dir ../data/write-triage-a1-ship/arms \
    --arms f3p,f3p-repeat,a1-partial-dispute,a1-e1-combined \
    --prompt-commit 326b773226 \
    --out-json calibration/write_triage_a1_ship/m3_report.json \
    --out-md calibration/write_triage_a1_ship/m3_report.md
mkdir -p calibration/write_triage_a1_ship/m3_arms
cp ../data/write-triage-a1-ship/arms/{f3p-repeat,a1-partial-dispute,a1-e1-combined}.jsonl \
    calibration/write_triage_a1_ship/m3_arms/
```

### 2. The arbiter, its paired F3′ run and the distractor control

No command here takes `--limit`, `--field-chars`, `--judge-model` or
`--judge-candidate-count`.

The arbiter retrieves once and snapshots the slates.
`provenance.degraded_retrievals` must be 0:

```bash
ALIASES=tests/fixtures/write_triage_calibration.canonical_aliases.json
OUT=calibration/write_triage_a1_ship
mkdir -p ../data/write-triage-a1-ship
python scripts/eval_write_triage_judge.py --slate-mode retrieved --project-id reify \
    --canonical-aliases $ALIASES \
    --report-path calibration/write_triage_judge_accuracy_report.json \
    --cases-path calibration/write_triage_judge_accuracy_report.cases.jsonl \
    --slates-out ../data/write-triage-a1-ship/slates.json
```

F3′ on the same slates, then the distractor control under each prompt:

```bash
python scripts/eval_write_triage_judge.py --slate-mode retrieved \
    --slates-in ../data/write-triage-a1-ship/slates.json --wording f3p \
    --canonical-aliases $ALIASES \
    --report-path $OUT/f3p__retrieved.json --cases-path $OUT/f3p__retrieved.cases.jsonl
python scripts/eval_write_triage_judge.py --slate-mode seeded \
    --canonical-aliases $ALIASES \
    --report-path $OUT/shipped__seeded.json --cases-path $OUT/shipped__seeded.cases.jsonl
python scripts/eval_write_triage_judge.py --slate-mode seeded --wording f3p \
    --canonical-aliases $ALIASES \
    --report-path $OUT/f3p__seeded.json --cases-path $OUT/f3p__seeded.cases.jsonl
```

The comparison, then the live wording tests. A skipped test is not a pass:

```bash
python scripts/compare_write_triage_judge_arms.py \
    --arm calibration/write_triage_judge_accuracy_report.json \
    --arm $OUT/f3p__retrieved.json --out $OUT/comparison.json
python -m pytest -n 0 -rs -m integration \
    tests/server/test_write_triage_judge.py::TestTheShippedWordingLive
```

The arbiter does not retry a case. If a run dies on a timeout, restart that
run, from the snapshot once it exists.

### 3. Clean up

```bash
rm -r ../data/write-triage-m3-levers ../data/write-triage-a1-ship
```
