"""Standing guard: the operator's interim `verify_admission_pytest_n` cap is
DEPLOYED, and reaches exactly the roles it is meant to reach (task 4456).

WHY THE DEPLOYED VALUE IS WHAT IT IS: the comment block directly above
``verify_admission_pytest_n`` in ``dark-factory-orchestrator.yaml`` is the
SINGLE SOURCE OF TRUTH for that decision — its interim status, the task 3589
pairing, the measured basis, and the T6-report recommendation it overrides.
Deliberately NOT restated here or in the assertion messages below: four
paraphrases of one rationale drift apart silently, which is the same failure
mode this guard exists to prevent, relocated into prose. Read the yaml block
before changing anything; this docstring records only what is local to this
module.

Three facts this module pins, none of which any other test covers:

1. The committed ``dark-factory-orchestrator.yaml`` actually carries the cap.
   The knob is inert unless an operator sets it (the SHIPPED CODE DEFAULT is
   ``'auto'``, and stays ``'auto'`` — task 4456 changed no source), so nothing
   in the config or wiring suites can notice the deployed value going missing.
2. The cap reaches roles ``{task, background}``.
3. The cap NEVER reaches ``merge`` — deliberately, because merge bypasses
   admission slot-counting and is latency-critical.

A ROLLBACK TO ``'auto'`` IS EXACTLY TWO EDITS IN ONE COMMIT: the yaml value
and ``EXPECTED_COMMITTED_PYTEST_N`` below, which are two halves of one
decision. The role test derives its expectation from the LOADED config and
asserts the NO-OP contract (no ``-n`` injected at all) whenever that value is
the ``''``/``'auto'`` sentinel, so both regimes stay covered and stay green. A
retune to ANOTHER NUMERAL also moves the orchestrator and fused-memory addopts
literal (task 3589), which
``tests/scripts/test_merge_gate_parallelism_config.py::test_task_3589_members_pin_a_literal_worker_count_matching_the_cap``
holds equal to a numeric knob.

``_load_committed_config`` is module-local rather than shared with
``test_warm_lane_bash_bucket_placement``: that copy takes no constructor
overrides, and this module needs one (``verify_admission_slots_dir``
redirected at ``tmp_path``).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Literal
from unittest.mock import patch

import pytest
from _orch_helpers import admission_leg_for_cmd, admission_module_config
from _verify_leg_argv import inner_pytest_argv

from orchestrator.config import OrchestratorConfig
from orchestrator.verify import run_verification

pytestmark = pytest.mark.medium

REPO_ROOT = Path(__file__).resolve().parents[2]
DF_CONFIG_PATH = REPO_ROOT / 'dark-factory-orchestrator.yaml'

#: The value the committed yaml is expected to carry.
#:
#: Move this literal in the SAME COMMIT as the yaml value — they are two halves
#: of one decision, and a commit moving only one of them is the failure this
#: constant exists to make loud. Rolling back means setting BOTH to ``'auto'``
#: (or deleting the yaml key and setting this to ``'auto'``); the role tests
#: below cover that no-op regime too, so no third edit is needed. A retune to
#: another numeral is a third edit: the orchestrator and fused-memory addopts
#: literal moves with it (see the module docstring). Rationale for the value
#: lives in the yaml comment block, not here.
EXPECTED_COMMITTED_PYTEST_N = '8'


def _load_committed_config(
    monkeypatch: pytest.MonkeyPatch, **overrides: Any
) -> OrchestratorConfig:
    """Load the COMMITTED dark-factory-orchestrator.yaml through the real model.

    Deliberately not a hand-parse of the YAML text: config layering means the
    LOADED ATTRIBUTE — not the file text — is what the daemon acts on, so a
    value that fails validation or is shadowed by a later layer must FAIL here
    rather than pass a naive text match. Same rationale as
    ``test_warm_lane_bash_bucket_placement._load_committed_config``.

    *overrides* are passed as constructor kwargs (the highest-priority settings
    layer), so a caller can redirect e.g. ``verify_admission_slots_dir`` at a
    tmp_path while every other value still comes from the committed file.
    """
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(DF_CONFIG_PATH))
    return OrchestratorConfig(**overrides)


async def _captured_test_leg(
    config: OrchestratorConfig,
    worktree: Path,
    role: Literal['merge', 'task', 'background'],
) -> list[str]:
    """Drive ``run_verification`` for *role* and return the INNER test-leg argv.

    Unwrapped and positively controlled by ``_verify_leg_argv.inner_pytest_argv``,
    whose docstring says why every ``-n`` assertion reads those tokens.

    The leg-label guard below and that positive control exist so that a drift
    in the leg-labelling heuristic or in the wrapper nesting fails LOUDLY and
    legibly here, instead of surfacing
    downstream as an unintelligible ``RuntimeError: coroutine raised
    StopIteration`` or — worse — as a negative ``-n`` assertion passing
    vacuously against a string that was never pytest's argv at all.
    """
    captured_cmds: list[str] = []

    async def spy_run_cmd(cmd, cwd, timeout, env=None, log_path=None, **kwargs):
        captured_cmds.append(cmd)
        return 0, '', False

    with patch('orchestrator.verify._run_cmd', side_effect=spy_run_cmd):
        await run_verification(
            worktree=worktree,
            config=config,
            module_config=admission_module_config(),
            role=role,
            attempt_id=None,
        )

    test_cmd = next((c for c in captured_cmds if admission_leg_for_cmd(c) == 'test'), None)
    assert test_cmd is not None, (
        f'no test leg captured for role={role!r}; captured={captured_cmds!r}. '
        f'Either the test leg was skipped, or admission_leg_for_cmd no longer labels it '
        f'(it matches "pytest" and "tests/" as SEPARATE substrings precisely '
        f'because the -n cap splices tokens between them).'
    )

    return inner_pytest_argv(test_cmd)


def test_committed_config_carries_the_operator_cap(monkeypatch):
    config = _load_committed_config(monkeypatch)
    assert config.verify_admission_pytest_n == EXPECTED_COMMITTED_PYTEST_N, (
        f'{DF_CONFIG_PATH.name} must set verify_admission_pytest_n to '
        f'{EXPECTED_COMMITTED_PYTEST_N!r}; loaded '
        f'{config.verify_admission_pytest_n!r}.\n'
        '\n'
        'This value is a DELIBERATE OPERATOR DECISION, not a default that '
        'drifted. Its full rationale — interim status, the task 3589 pairing, '
        'the measured basis, and the contrary T6 report it overrides — lives '
        'in the comment block directly above the key in '
        f'{DF_CONFIG_PATH.name}, which is the single source of truth. Read it '
        'before changing the value.\n'
        '\n'
        'The change is EXACTLY TWO EDITS IN ONE COMMIT: this module\'s '
        'EXPECTED_COMMITTED_PYTEST_N and the yaml value. If you are seeing '
        'this failure, you probably moved one without the other.'
    )


@pytest.mark.real_verify_admission
@pytest.mark.asyncio
@pytest.mark.parametrize('role', ['task', 'background'])
async def test_committed_cap_reaches_task_and_background_roles(monkeypatch, tmp_path, role):
    # slots_dir under tmp_path so concurrent xdist workers never contend on the
    # shared operator slots directory (same rationale as
    # test_verify_admission_pytest_n.py::TestPytestNWiring).
    config = _load_committed_config(
        monkeypatch, verify_admission_slots_dir=str(tmp_path / 'slots')
    )
    worktree = tmp_path / 'wt'
    worktree.mkdir()

    tokens = await _captured_test_leg(config, worktree, role)

    # Asserted against the LOADED config, never against
    # EXPECTED_COMMITTED_PYTEST_N, and BOTH regimes are covered: this stays a
    # real statement about wiring under any retune of the value, including a
    # rollback to the 'auto' no-op. That is what keeps the reversion two edits
    # rather than three (a numeric-only assertion here would go red on
    # rollback, leaving the whole orchestrator suite failing).
    expected_n = config.verify_admission_pytest_n

    if expected_n in {'', 'auto'}:
        assert '-n' not in tokens, (
            f'verify_admission_pytest_n is {expected_n!r} — the no-op '
            f'sentinel — so role={role!r} must get NO -n spliced into its '
            f'pytest test leg at all (verify.py skips the rewrite entirely, '
            f'leaving whatever the pyproject addopts already carry). Inner '
            f'argv was {tokens!r}.'
        )
        return

    assert '-n' in tokens, (
        f'role={role!r} must carry the committed cap -n {expected_n} in its '
        f'pytest test leg; inner argv was {tokens!r}. The cap is what keeps a '
        f'fleet-wide verify from spawning ~32 workers per module at ~446 MB '
        f'RSS each.'
    )
    assert tokens[tokens.index('-n') + 1] == expected_n, (
        f'role={role!r} carries -n but with the wrong value: expected '
        f'{expected_n!r} from the committed config, got '
        f'{tokens[tokens.index("-n") + 1]!r}'
    )


@pytest.mark.real_verify_admission
@pytest.mark.asyncio
async def test_committed_cap_never_reaches_the_merge_role(monkeypatch, tmp_path):
    config = _load_committed_config(
        monkeypatch, verify_admission_slots_dir=str(tmp_path / 'slots')
    )
    worktree = tmp_path / 'wt'
    worktree.mkdir()

    # _captured_test_leg has already positively controlled that `tokens` IS
    # pytest's argv, so the negative assertion below cannot pass vacuously
    # against a wrapper string that merely happens to lack '-n'.
    tokens = await _captured_test_leg(config, worktree, 'merge')

    assert '-n' not in tokens, (
        f"merge's test leg must NEVER be -n-capped — it bypasses admission "
        f'slot-counting and is latency-critical — but the inner argv was '
        f'{tokens!r}. (Merge\'s worker count is verify_env\'s '
        f'PYTEST_XDIST_AUTO_NUM_WORKERS, which verify.py re-pins over an '
        f'ini-literal -n (task 3589), NOT this knob: verify.py gates the cap on '
        f"role in {{'task','background'}}.)"
    )
