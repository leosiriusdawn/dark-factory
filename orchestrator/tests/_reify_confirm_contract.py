"""reify's numeric confirm contract, spelled literally for the offline lane's tests (task 14288).

reify task 12226 defines it (reify ``scripts/reify_verify/confirm.py`` module
docstring and ``::_refuse``): a confirm that exits 0 or 100 leaves an outcome
record in the worktree, and an exit-64 refusal prints one ``confirm refused:``
line. These spellings are deliberately independent of Dark Factory's own
``orchestrator/src/orchestrator/offline_lane_confirm.py::NUMERIC_CONFIRM_OUTCOME_RECORD``
and ``::_REIFY_CONFIRM_REFUSED_RE``, so a Dark Factory constant that disagrees
with reify fails a test. Both ``test_offline_lane_confirm.py`` and
``test_offline_lane_ledger_and_outage_integration.py`` import them, so a change
to reify's contract is made here once.
"""

from __future__ import annotations

# The prefix of the one line an exit-64 refusal prints (em dash).
REIFY_REFUSED_PREFIX = 'verify.sh: ERROR — confirm refused: '
# A sample refusal reason: an unnamed red, naming the step that recorded no ids.
UNNAMED_RED = (
    'unnamed red — the detect run exited 1 and recorded no test ids: '
    'step 5 (gui_node, scripts/gui-vitest-run.sh) exited 1'
)
REIFY_REFUSED_LINE = f'{REIFY_REFUSED_PREFIX}{UNNAMED_RED}'
# The outcome record of a confirm that exited 0 or 100: the default of reify's
# REIFY_VERIFY_CONFIRM_OUTCOME knob, relative to the worktree.
REIFY_OUTCOME_RECORD = 'target/reify-confirm-failed-outcome.json'
