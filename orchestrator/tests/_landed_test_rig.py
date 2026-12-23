"""A real git repo for the landed-test check: one landed task, a control tip and a candidate tip.

Shared by the landed-test test modules (``test_landed_test_*.py``). A module
rather than ``conftest.py`` for the reason ``_briefing_helpers.py`` gives.

The repo is built in a directory the caller names, conventionally
``tmp_path / RIG_DIR``. Never ``tmp_path / PROJECT_ID``:
``_shadow_report_seed.py::make_project`` makes that the seeded project root.

- base: ``pkg/pytest.ini`` puts ``pkg`` on the path, ``pkg/calc.py`` defines
  ``add``, and ``pkg/tests/conftest.py`` exists.
- production's task branch adds ``mul`` to ``calc.py`` (the non-test change),
  adds the production tests and the helper ``pkg/tests/_calc_helpers.py``,
  and modifies the conftest. It is merged into main with ``--no-ff`` as
  ``Merge task/<id> into main``; that merge is the reference.
- the control tip implements ``mul`` its own way; the candidate tip
  implements ``multiply`` instead, carries its own ``test_calc.py``, and its
  commit message names a model. Each tip is kept under its cell's ref, as
  ``evals/shadow_cell.py::keep_cell_tip`` keeps it.

It also holds the LLM doubles the driver's tests inject: :class:`ScriptedAdapter`
answers each adapter round from a script and :class:`ScriptedAuditor` marks each
audit item; both record what they were asked.
"""

from __future__ import annotations

import subprocess
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType

from _orch_helpers import git_env_with_ceiling

from orchestrator.evals.landed_test_llm import (
    AdapterAnswer,
    AdaptRequest,
    AuditAnswer,
    AuditRequest,
)
from orchestrator.evals.landed_test_records import AuditMark, AuditVerdict
from orchestrator.evals.measurement import Scored, Unmeasured
from orchestrator.evals.shadow_cell import CELL_TIP_REF_NAMESPACE

RIG_DIR = 'landed-rig'
TASK_ID = '4242'
MODULE_PREFIX = 'pkg'

CALC_PATH = 'pkg/calc.py'
TEST_PATH = 'pkg/tests/test_calc.py'
HELPER_PATH = 'pkg/tests/_calc_helpers.py'
CONFTEST_PATH = 'pkg/tests/conftest.py'
TEST_MUL = f'{TEST_PATH}::test_mul'

CONTROL = 'implementer-opus-xhigh-control'
CONTROL_CELL = 'cell-control-4d1e'
CANDIDATE = 'implementer-rig-candidate'
CANDIDATE_CELL = 'cell-candidate-9b7c'
CANDIDATE_MODEL = 'Some Model'
CANDIDATE_MESSAGE = f'Implement multiply\n\nCo-Authored-By: {CANDIDATE_MODEL} <noreply@example.com>\n'

BASE_CALC = 'def add(a, b):\n    return a + b\n'
LANDED_CALC = BASE_CALC + '\n\ndef mul(a, b):\n    return a * b\n'
CONTROL_CALC = BASE_CALC + '\n\ndef mul(x, y):\n    return x * y\n'
CANDIDATE_CALC = BASE_CALC + '\n\ndef multiply(a, b):\n    return a * b\n'

PRODUCTION_TEST = 'from calc import mul\n\n\ndef test_mul():\n    assert mul(2, 3) == 6\n'
CANDIDATE_OWN_TEST = 'from calc import multiply\n\n\ndef test_multiply():\n    assert multiply(2, 3) == 6\n'
HELPER = 'SIX = 6\n'
BASE_CONFTEST = '# base conftest\n'
LANDED_CONFTEST = 'import pytest\n\n\n@pytest.fixture\ndef two():\n    return 2\n'

_AUTHOR = ('-c', 'user.name=Rig Author', '-c', 'user.email=rig@example.com', '-c', 'commit.gpgsign=false')


@dataclass(frozen=True)
class LandedRig:
    root: Path
    base_sha: str
    reference_sha: str
    control_tip: str
    candidate_tip: str


def git(root: Path, *args: str) -> str:
    result = subprocess.run(
        ['git', *_AUTHOR, *args], cwd=root, env=git_env_with_ceiling(root),
        check=True, capture_output=True, text=True,
    )
    return result.stdout.strip()


def committed_bytes(root: Path, sha: str, path: str) -> bytes:
    result = subprocess.run(
        ['git', 'show', f'{sha}:{path}'], cwd=root, env=git_env_with_ceiling(root), check=True, capture_output=True,
    )
    return result.stdout


def _write(root: Path, files: Mapping[str, str | None]) -> None:
    for relpath, text in files.items():
        path = root / relpath
        if text is None:
            path.unlink()
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding='utf-8')


def _commit(root: Path, files: Mapping[str, str | None], message: str) -> str:
    _write(root, files)
    git(root, 'add', '-A')
    git(root, 'commit', '-q', '-m', message)
    return git(root, 'rev-parse', 'HEAD')


def land_task(root: Path, task_id: str, start: str, files: Mapping[str, str | None]) -> str:
    """Branch ``task/<task_id>`` from *start*, commit *files* (``None`` deletes), merge it into main; the merge sha."""
    git(root, 'checkout', '-q', '-b', f'task/{task_id}', start)
    _commit(root, files, f'task {task_id}')
    git(root, 'checkout', '-q', 'main')
    git(root, 'merge', '-q', '--no-ff', '-m', f'Merge task/{task_id} into main', f'task/{task_id}')
    return git(root, 'rev-parse', 'HEAD')


def advance_main(root: Path, files: Mapping[str, str | None], message: str) -> str:
    git(root, 'checkout', '-q', 'main')
    return _commit(root, files, message)


def keep_tip(root: Path, cell_id: str, start: str, files: Mapping[str, str | None], message: str) -> str:
    """Commit *files* on a detached HEAD off *start* and keep it under *cell_id*'s tip ref; the tip sha."""
    git(root, 'checkout', '-q', '--detach', start)
    tip = _commit(root, files, message)
    git(root, 'update-ref', f'{CELL_TIP_REF_NAMESPACE}{cell_id}', tip)
    git(root, 'checkout', '-q', 'main')
    return tip


def build_landed_rig(
    root: Path,
    *,
    production_tests: Mapping[str, str] | None = None,
    control_files: Mapping[str, str | None] | None = None,
    candidate_files: Mapping[str, str | None] | None = None,
) -> LandedRig:
    """Build the rig at *root*; each mapping replaces its default file set (``None`` deletes a file)."""
    root.mkdir(parents=True)
    git(root, 'init', '-q', '-b', 'main')
    base_sha = _commit(
        root,
        {'pkg/pytest.ini': '[pytest]\npythonpath = .\n', CALC_PATH: BASE_CALC, CONFTEST_PATH: BASE_CONFTEST},
        'base',
    )
    tests = {TEST_PATH: PRODUCTION_TEST} if production_tests is None else production_tests
    reference_sha = land_task(
        root, TASK_ID, base_sha,
        {CALC_PATH: LANDED_CALC, HELPER_PATH: HELPER, CONFTEST_PATH: LANDED_CONFTEST, **tests},
    )
    control_tip = keep_tip(
        root, CONTROL_CELL, base_sha,
        {CALC_PATH: CONTROL_CALC} if control_files is None else control_files,
        'Implement mul',
    )
    candidate_tip = keep_tip(
        root, CANDIDATE_CELL, base_sha,
        {CALC_PATH: CANDIDATE_CALC, TEST_PATH: CANDIDATE_OWN_TEST} if candidate_files is None else candidate_files,
        CANDIDATE_MESSAGE,
    )
    return LandedRig(root, base_sha, reference_sha, control_tip, candidate_tip)


ADAPTER_ROUND_COST_USD = 0.25


class ScriptedAdapter:
    """A ``TestAdapter`` double: answers round N with ``script[N]`` and records every request.

    A scripted :class:`AdapterAnswer` is returned scored at
    :data:`ADAPTER_ROUND_COST_USD`; a scripted ``Unmeasured`` is returned as is.
    """

    def __init__(self, script: Mapping[int, AdapterAnswer | Unmeasured] | None = None) -> None:
        self.script = dict(script or {})
        self.requests: list[AdaptRequest] = []

    async def adapt(self, request: AdaptRequest) -> Scored[AdapterAnswer] | Unmeasured:
        self.requests.append(request)
        answer = self.script[request.round]
        if isinstance(answer, Unmeasured):
            return answer
        return Scored(answer, ADAPTER_ROUND_COST_USD)


class UnusedAuditor:
    """A ``TestAuditor`` double for a step that must not audit."""

    async def audit(self, request: AuditRequest) -> Scored[AuditAnswer] | Unmeasured:
        raise AssertionError(f'the auditor was not expected to be called (got {request!r})')


AUDIT_REQUEST_COST_USD = 0.125
SCRIPTED_AUDIT_REASON = 'scripted mark'


class ScriptedAuditor:
    """A ``TestAuditor`` double: marks each item from *verdicts* (not weakened by default) and records every request.

    Given *unmeasured*, it answers every request with it instead. A scored
    answer costs :data:`AUDIT_REQUEST_COST_USD`.
    """

    def __init__(
        self, verdicts: Mapping[str, AuditVerdict] | None = None, *, unmeasured: Unmeasured | None = None,
    ) -> None:
        self.verdicts = dict(verdicts or {})
        self.unmeasured = unmeasured
        self.requests: list[AuditRequest] = []

    async def audit(self, request: AuditRequest) -> Scored[AuditAnswer] | Unmeasured:
        self.requests.append(request)
        if self.unmeasured is not None:
            return self.unmeasured
        marks = {
            item.node_id: AuditMark(self.verdicts.get(item.node_id, AuditVerdict.NOT_WEAKENED), SCRIPTED_AUDIT_REASON)
            for item in request.items
        }
        return Scored(AuditAnswer(MappingProxyType(marks)), AUDIT_REQUEST_COST_USD)
