"""Contract for ``orchestrator/scripts/warm-lane/lib_plan_sync.sh``.

The lib answers, for one lane, what ``warm-lane-audit.sh`` prints as
``plan_sync``: does the lane's ref still hold the work its ``.task/plan.json``
says it committed?  These cases source the SHIPPED lib in a fresh bash, under
the ``set -euo pipefail`` its caller runs with, and call it on lanes built in
``tmp_path``.  What the audit does with the answer is the bash suite's
(``warm-lane/test_warm_lane_audit_plan_sync.sh``), which runs post-merge only.
"""
from __future__ import annotations

import json
import os
import shlex
import subprocess
import sys
from pathlib import Path
from typing import Any, NamedTuple

import pytest
from _golden_plan import GOLDEN_PLAN, SHAPES, GoldenPlanError, golden_plan
from test_warm_lane_scripts_shipped import _BASH, WARM_LANE_SCRIPT_DIR, _sanitized_env

pytestmark = pytest.mark.medium

LIB = WARM_LANE_SCRIPT_DIR / 'lib_plan_sync.sh'
READER = WARM_LANE_SCRIPT_DIR / 'read_plan_record.py'

A_SHA = 'a1' * 20
B_SHA = 'b2' * 20


class PlanSync(NamedTuple):
    """The six globals ``plan_sync_read`` publishes, in declaration order."""

    state: str
    cause: str
    detail: str
    anchor_id: str
    anchor_commit: str
    task_id: str


_NOTHING_RECORDED = PlanSync('-', '', '', '', '', '')

_PUBLISH = (
    r"printf '%s\0' "
    '"$PLAN_SYNC_STATE" "$PLAN_SYNC_CAUSE" "$PLAN_SYNC_DETAIL" '
    '"$PLAN_ANCHOR_ID" "$PLAN_ANCHOR_COMMIT" "$PLAN_TASK_ID"'
)


def _run_lib(snippet: str, *, env: dict[str, str] | None = None) -> str:
    """Run *snippet* against the sourced lib; a non-zero exit fails the test."""
    proc = subprocess.run(
        [_BASH, '-c', f'set -euo pipefail\nsource {shlex.quote(str(LIB))}\n{snippet}\n'],
        capture_output=True,
        text=True,
        timeout=60,
        env=_sanitized_env() if env is None else env,
    )
    assert proc.returncode == 0, f'rc={proc.returncode} stderr={proc.stderr!r}'
    assert proc.stderr == '', 'the lib reports through its globals, never on stderr'
    return proc.stdout


def _plan_sync(*lanes: Path, env: dict[str, str] | None = None) -> PlanSync:
    """Read *lanes* in order in one shell; the globals after the last read."""
    reads = '\n'.join(f'plan_sync_read {shlex.quote(str(lane))}' for lane in lanes)
    return PlanSync(*_run_lib(f'{reads}\n{_PUBLISH}', env=env).split('\0')[:-1])


def _write_plan(lane: Path, plan: str | bytes) -> Path:
    record = lane / '.task' / 'plan.json'
    record.parent.mkdir(parents=True, exist_ok=True)
    record.write_bytes(plan.encode() if isinstance(plan, str) else plan)
    return record


def _edited_plan(**changes: Any) -> str:
    """The golden plan with top-level keys replaced by values of any type."""
    return json.dumps({**json.loads(GOLDEN_PLAN.read_bytes()), **changes})


def _tree(root: Path) -> list[str]:
    return sorted(str(path.relative_to(root)) for path in root.rglob('*'))


class TestNothingRecordedYet:
    """``-``: the lane's plan records no committed work, which is not a failure."""

    def test_a_lane_without_a_task_dir(self, tmp_path: Path) -> None:
        assert _plan_sync(tmp_path) == _NOTHING_RECORDED
        assert _tree(tmp_path) == []

    def test_a_task_dir_without_a_plan(self, tmp_path: Path) -> None:
        (tmp_path / '.task').mkdir()
        assert _plan_sync(tmp_path) == _NOTHING_RECORDED
        assert _tree(tmp_path) == ['.task']

    def test_a_dangling_plan_symlink(self, tmp_path: Path) -> None:
        """The shape of a lane whose architect has not written the plan yet."""
        link = tmp_path / '.task' / 'plan.json'
        link.parent.mkdir()
        link.symlink_to(tmp_path / 'task-meta' / 'plan.json')
        assert _plan_sync(tmp_path) == _NOTHING_RECORDED
        assert _tree(tmp_path) == ['.task', '.task/plan.json']
        assert link.is_symlink()

    @pytest.mark.skipif(os.geteuid() == 0, reason='mode 000 does not stop root reading')
    def test_an_unreadable_plan(self, tmp_path: Path) -> None:
        record = _write_plan(tmp_path, golden_plan('77', [f'step:step-1:done:{A_SHA}']))
        record.chmod(0)
        assert _plan_sync(tmp_path) == _NOTHING_RECORDED

    def test_an_all_pending_plan_still_publishes_its_task_id(self, tmp_path: Path) -> None:
        _write_plan(tmp_path, golden_plan('77', ['prereq:pre-1:pending:', 'step:step-1:pending:']))
        assert _plan_sync(tmp_path) == _NOTHING_RECORDED._replace(task_id='77')


class TestAnchor:
    """The anchor is the LAST done entry with a commit, prerequisites then steps."""

    @pytest.mark.parametrize('shape', SHAPES)
    def test_is_the_last_committed_done_entry_in_any_layout(
        self, tmp_path: Path, shape: str,
    ) -> None:
        plan = golden_plan(
            '77',
            [
                f'prereq:pre-1:done:{A_SHA}',
                f'step:step-1:done:{B_SHA}',
                'step:step-2:done:',
                'step:step-3:pending:',
            ],
            shape,
        )
        prose = json.dumps('quotes "status": "done", "commit": "deadbeef0123"')
        before = json.dumps(json.loads(GOLDEN_PLAN.read_bytes())['steps'][0]['description'])
        assert before in plan
        _write_plan(tmp_path, plan.replace(before, prose))

        read = _plan_sync(tmp_path)

        assert (read.task_id, read.anchor_id, read.anchor_commit) == ('77', 'step-1', B_SHA)

    def test_is_a_prerequisite_when_no_step_is_done(self, tmp_path: Path) -> None:
        _write_plan(
            tmp_path,
            golden_plan('77', [f'prereq:pre-1:done:{A_SHA}', 'step:step-1:pending:']),
        )
        read = _plan_sync(tmp_path)
        assert (read.anchor_id, read.anchor_commit) == ('pre-1', A_SHA)

    def test_an_absent_task_id_shifts_no_field(self, tmp_path: Path) -> None:
        plan = json.loads(golden_plan('77', [f'step:step-1:done:{A_SHA}']))
        del plan['task_id']
        _write_plan(tmp_path, json.dumps(plan))
        read = _plan_sync(tmp_path)
        assert (read.task_id, read.anchor_id, read.anchor_commit) == ('', 'step-1', A_SHA)

    def test_of_the_unmodified_producer_bytes(self, tmp_path: Path) -> None:
        _write_plan(tmp_path, GOLDEN_PLAN.read_bytes())
        read = _plan_sync(tmp_path)
        assert (read.task_id, read.anchor_id, read.anchor_commit) == ('4242', 'step-1', B_SHA)

    def test_is_not_inherited_from_the_previous_lane(self, tmp_path: Path) -> None:
        anchored, bare, corrupt = (tmp_path / name for name in ('anchored', 'bare', 'corrupt'))
        _write_plan(anchored, golden_plan('77', [f'step:step-1:done:{A_SHA}']))
        bare.mkdir()
        _write_plan(corrupt, 'not json')

        assert _plan_sync(anchored).anchor_commit == A_SHA
        assert _plan_sync(corrupt, anchored, bare) == _NOTHING_RECORDED
        after_corrupt = _plan_sync(anchored, corrupt)
        assert (after_corrupt.anchor_id, after_corrupt.anchor_commit, after_corrupt.task_id) == (
            '', '', '',
        )


class TestUnreadableRecordIsUnknown:
    """A plan that is present but cannot be judged reads UNKNOWN, naming why."""

    @pytest.mark.parametrize(
        ('plan', 'message'),
        [
            pytest.param(golden_plan('77')[:-20], 'Expecting', id='truncated'),
            pytest.param(b'\xff\xfe\x00not json', "can't decode", id='not-json'),
            pytest.param('[]', 'not a JSON object', id='top-level-list'),
            pytest.param(_edited_plan(steps={}), "'steps' is not a list", id='steps-not-a-list'),
            pytest.param(
                _edited_plan(prerequisites=['pre-1']), "'prerequisites' is not an object",
                id='entry-not-an-object',
            ),
            pytest.param(_edited_plan(task_id=4242), "'task_id' is a int", id='integer-task-id'),
            pytest.param(
                _edited_plan(steps=[{'id': 'step-1', 'status': 'done', 'commit': 12345}]),
                "'commit' is a int",
                id='integer-commit',
            ),
            pytest.param(_edited_plan(task_id='42\n43'), 'control character', id='newline-in-field'),
        ],
    )
    def test_an_unparseable_plan_names_the_readers_message(
        self, tmp_path: Path, plan: str | bytes, message: str,
    ) -> None:
        record = _write_plan(tmp_path, plan)
        read = _plan_sync(tmp_path)
        assert (read.state, read.cause) == ('UNKNOWN', 'unparseable-record')
        assert read.detail.startswith(f'read_plan_record.py: {record}: ')
        assert message in read.detail
        assert (read.anchor_id, read.anchor_commit, read.task_id) == ('', '', '')

    def test_a_host_without_python3_says_the_record_was_never_judged(
        self, tmp_path: Path,
    ) -> None:
        lane, no_binaries = tmp_path / 'lane', tmp_path / 'empty-path'
        no_binaries.mkdir()
        _write_plan(lane, golden_plan('77', [f'step:step-1:done:{A_SHA}']))
        read = _plan_sync(lane, env=_sanitized_env(extra={'PATH': str(no_binaries)}))
        assert (read.state, read.cause) == ('UNKNOWN', 'reader-unavailable')
        assert 'python3' in read.detail

    def test_the_reader_reports_a_record_it_cannot_open(self, tmp_path: Path) -> None:
        missing = tmp_path / 'plan.json'
        proc = subprocess.run(
            [sys.executable, '-I', '-S', str(READER), str(missing)],
            capture_output=True, text=True, timeout=60,
        )
        assert (proc.returncode, proc.stdout) == (4, '')
        assert proc.stderr == f'read_plan_record.py: {missing}: No such file or directory\n'


class TestGoldenPlanBuilder:
    """``_golden_plan.py`` refuses rather than building a fixture nobody asked for."""

    @pytest.mark.parametrize('spec', ['step:step-1:done', 'phase:step-1:done:', 'step::done:'])
    def test_refuses_a_malformed_spec(self, spec: str) -> None:
        with pytest.raises(GoldenPlanError, match='malformed SPEC'):
            golden_plan('77', [spec])

    def test_refuses_an_unknown_shape(self) -> None:
        with pytest.raises(GoldenPlanError, match="unknown shape 'yaml'"):
            golden_plan('77', shape='yaml')
