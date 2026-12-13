"""The architect's defect plan-repair section, rendered from a failed plan check (plans/defect-tests-prd.md leaf ε)."""

from __future__ import annotations

from shared.defects import PlanCheck, PlanCheckOutcome

_TEST_FIRST_ORDER = """\
`add_plan_step` always appends at the end of the plan. When the first pending
`impl` step is the plan's last pending step, turn it into the test with
`replace_plan_step` (its `reproduces` listing the ref), then re-add it with
`add_plan_step`. When pending steps follow it, re-adding only that step would
land it after them and silently reorder the plan: remove every pending step
from it on with `remove_plan_step`, then re-add them with `add_plan_step`, the
test first and the removed steps after it in their original order. Done steps
stay where they are."""

_REMEDIES = {
    PlanCheckOutcome.MISSING: f"""\
No test step added since these defects were declared reproduces them. For each
listed ref, either:

- add a pending `test` step whose `reproduces` lists the ref, ahead of the
  first pending `impl` step, as below; or
- close the defect on the plan: `declare_not_reproducible` when no test can
  prove it, `declare_withdrawn` when it is not a defect to prove.

{_TEST_FIRST_ORDER}""",
    PlanCheckOutcome.REPRODUCES_AFTER_FIX: f"""\
A test step reproduces each listed ref, but only after the first pending `impl`
step, so the fix would run before the test that proves the defect. Move the
reproducing test ahead of that step.

{_TEST_FIRST_ORDER}""",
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
