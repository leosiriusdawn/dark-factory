# Provenance — `shadow_report_golden` fixtures

Rendered by task 5392, and by task 11779 with the all-in section, from the store `orchestrator/tests/_shadow_full_report_seed.py::seed_golden_store`
seeds into a fresh project. Every cell and task id in that store is explicit
and every timestamp derives from `_shadow_report_seed.OPENED_AT`, so the text
does not depend on test order or on the seed module's id counter. The runs.db
path is replaced by `<runs.db>` and the results directory by `<results>`.

| File | Producing code site | Checked by |
|---|---|---|
| `full_report.txt` | `orchestrator/src/orchestrator/evals/shadow_full_report.py::render_full_text` over `read_full_report` for the four phase shapes, control `implementer-opus-xhigh-control`, n_min 3, priced by `_shadow_full_report_seed.py::GOLDEN_PRICING` (a test-local price sheet of round placeholder prices, path `/sheets/eval-price-sheet.yaml`) | `orchestrator/tests/test_shadow_report_golden.py` |
| `consequence_view.txt` | `orchestrator/src/orchestrator/evals/shadow_consequence_view.py::render_consequence_view` over `read_consequence_view`, arm `architect-fable52-max` against `architect-opus-max`, n_min 3 | `orchestrator/tests/test_shadow_report_golden.py` |

The same test validates both reports' `to_dict()` against
`orchestrator/src/orchestrator/evals/shadow_report.schema.json`, the single
home of their machine form.

What the store exercises: the control and a metered candidate (a re-run with
measured abandoned spend, judged against the control), a subscription
candidate whose dollars are `[imputed]` (a stuck cell, an unreviewed cell)
and its `@one-step` variant (a cell lost to restarts, a `no_credentials`
arm skip), two strata, the Fable and Opus architect chains (declines and a
leg-1 cap_excluded), end-to-end cells and production spend. The end-to-end
cells run under the metered implementer candidate's name, as a real slate
requires (`config.py::ShadowEvalConfig.end_to_end_candidates` must be a subset
of `candidates`), so the all-settled section shows one name in two shapes.
The implementer cells record per-role usage, dispatched models and verify
time, so the all-in section prices every arm on both bases: the control on
the Claude seat, the metered candidate pay-as-you-go, and the subscription
candidates on their credit plan, whose list dollars are `[imputed]`.

## Regenerating

From the checkout root:

    .venv/bin/python orchestrator/tests/test_shadow_report_golden.py --write

It prints both golden paths and the `shadow_report` module file it rendered
from, so you can see which tree it came from.

## Policy

If you change the report's text on purpose, regenerate both files in the
same commit and say so in the commit message. Read the diff before
committing: each section present, every imputed dollar tagged `[imputed]`.
A diff nobody can explain is a regression: fix the code, not the golden.
