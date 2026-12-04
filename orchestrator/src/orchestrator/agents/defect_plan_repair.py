"""The architect's defect plan-repair section, rendered from a failed plan check (plans/defect-tests-prd.md leaf ε)."""

from __future__ import annotations

from shared.defects import PlanCheck, PlanCheckOutcome

_REMEDIES = {
    PlanCheckOutcome.MISSING: """\
No test step added since these defects were declared reproduces them. For each
listed ref, either:

- add a pending `test` step whose `reproduces` lists the ref, ahead of the
  first pending `impl` step. `add_plan_step` appends, so turn the first pending
  impl step into the test with `replace_plan_step` and re-add that impl step
  after it, or remove the pending steps with `remove_plan_step` and re-add them
  in test-first order; or
- close the defect on the plan: `declare_not_reproducible` when no test can
  prove it, `declare_withdrawn` when it is not a defect to prove.""",
    PlanCheckOutcome.REPRODUCES_AFTER_FIX: """\
A test step reproduces each listed ref, but only after the first pending `impl`
step, so the fix would run before the test that proves the defect. Reorder the
pending steps: turn the first pending impl step into the reproducing test with
`replace_plan_step` (its `reproduces` listing the ref) and re-add that impl
step after it, or remove the pending steps with `remove_plan_step` and re-add
them with `add_plan_step` in test-first order. Done steps stay where they are.""",
    PlanCheckOutcome.UNKNOWN_REF: """\
A step's `reproduces` names a ref this task does not declare. Correct that step
with `replace_plan_step`, giving `reproduces` only refs from the task's
declared defects.""",
}


def render_defect_plan_repair(check: PlanCheck) -> str:
    """The repair section for a failed *check*; an ``ok`` check has nothing to repair and raises ValueError."""
    remedy = _REMEDIES.get(check.outcome)
    if remedy is None:
        raise ValueError(f'a {check.outcome} plan check has nothing to repair')
    refs = ', '.join(f'`{ref}`' for ref in check.defect_refs)
    return f"""\
# Defect Plan Repair

The plan at `.task/plan.json` does not reproduce this task's declared defects:
the plan check reported `{check.outcome}` for {refs}. It is NOT reproduced
here — read the file in full.

{remedy}

`replace_plan_step` resets a step's `reproduces` to empty unless you pass it.

## Action

1. Read `.task/plan.json` in full.
2. Apply the remedy above for every listed ref. Change only what it needs:
   keep the analysis, the decisions and every other step.
3. Do not call `create_plan` — it replaces the document wholesale and would
   discard the plan you are repairing.
4. Call `confirm_plan()` as your FINAL action. Without it the repaired plan is
   treated as incomplete and the task is blocked.
"""
