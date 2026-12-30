"""The merge gate's isolated re-run, end to end, against a REAL pytest.

The ONE file in this area whose tests let ``confirm_isolated_rerun_verdict`` reach a
real ``run_verification`` and a real pytest subprocess. Every sibling suite —
test_flake_discriminator.py, test_verify_merge_flake_suppression.py,
test_verify_preexisting_main_break.py — patches ``run_verification`` out, which
is precisely the layer this file exists to cover: the merge gate rewrites its
scoped command as a STRING twice, once in the discriminator
(``_with_pytest_timeout_str``) and once inside ``run_verification``
(``_with_junitxml_str``), and the second rewrite RE-PARSES the first one's
output. Nothing below that seam and nothing above it can observe a splice
between them.

That gap was not hypothetical. On main 8f088c1455 the merge_gate call site had
350 ``fails_in_isolation`` observations, 4 ``unconfirmable`` and ZERO
``passes_in_isolation`` over its whole recorded history (2026-08-30 ->
2026-09-17), because the re-run argv came out as::

    pytest -p no:xdist -o addopts= --timeout --junitxml <path> 300 <node>
    pytest: error: argument --timeout: expected one argument      (rc=4)

— pytest rejected the command without running a test, and the gate recorded
that as "the test really is red" (task 5580). The whole fleet's flake
suppression was off, and every unit test in the area was green.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import shlex
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

import pytest
from _flake_ledger_fakes import FakeLedgerTaskClient
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT
from _serial_recovery_helpers import effective_worker_count
from escalation.queue import EscalationQueue

from orchestrator import flake_recorder
from orchestrator import verify as verify_module
from orchestrator.config import GitConfig, ModuleConfig, OrchestratorConfig
from orchestrator.flake_debt_drain import run_drain_pass
from orchestrator.flake_ledger import FlakeVerdict, ledger_db_path, read_occurrences
from orchestrator.verify import VerifyResult, confirm_isolated_rerun_verdict, parse_pytest_failures
from orchestrator.verify_runner import result_from_json, result_to_json

pytestmark = pytest.mark.large

#: The one probe test the isolated re-run is pointed at. It PASSES, so the
#: only way the gate can answer anything but ``passes_in_isolation`` is if the
#: command it built never ran it.
PROBE_REL = 'pkg/tests/test_probe.py'
PROBE_NODE_ID = f'{PROBE_REL}::test_ok'

#: A probe that requests xdist's ``worker_id`` fixture.
WORKER_ID_PROBE_REL = 'pkg/tests/test_probe_worker_id.py'
WORKER_ID_PROBE_NODE_ID = f'{WORKER_ID_PROBE_REL}::test_uses_worker_id'


def _make_worktree(tmp_path: Path) -> Path:
    """A minimal on-disk worktree carrying one PASSING test.

    The layout is what ``_group_node_ids_by_subproject`` probes: the node-id's
    file component is already worktree-root-relative and starts with the
    module prefix, so ``<worktree>/pkg/tests/test_probe.py`` existing is what
    maps it to the ``pkg`` group.
    """
    probe = tmp_path / PROBE_REL
    probe.parent.mkdir(parents=True, exist_ok=True)
    probe.write_text('def test_ok():\n    assert True\n', encoding='utf-8')
    return tmp_path


def _make_config(worktree: Path, *, test_command: str | None = None) -> OrchestratorConfig:
    """A real OrchestratorConfig calibrated to the MERGE gate's own path.

    ``merge_verify_breadth='full'`` is load-bearing: it is the condition under
    which ``run_verification`` computes a junit path for ``role='merge'`` and
    performs the SECOND string rewrite. Without it there is one rewrite, no
    re-parse, and no splice to find.

    ``verify_env``'s PATH entry is equally load-bearing, and is a real config
    field rather than a patch of verify internals:
    ``verify._target_subprocess_env`` deliberately scrubs ``VIRTUAL_ENV`` and
    the venv's bin off PATH so a target resolves its OWN environment, then
    overlays ``verify_env`` LAST — so putting this interpreter's bin back is
    the supported way to make the rendered bare ``pytest`` resolve.

    *test_command*, where given, is the root test_command and outranks the
    operational yaml's.
    """
    config = OrchestratorConfig(
        project_root=worktree,
        max_concurrent_tasks=1,
        git=GitConfig(
            main_branch='main',
            branch_prefix='task/',
            remote='origin',
            worktree_dir='.worktrees',
        ),
        merge_verify_breadth='full',
        verify_admission_enabled=False,
        verify_cold_preprovision_command='',
        verify_env={
            'PATH': f'{Path(sys.executable).parent}{os.pathsep}{os.environ["PATH"]}',
        },
    )
    return config if test_command is None else config.model_copy(update={'test_command': test_command})


def _module_config() -> ModuleConfig:
    """One subproject whose test_command is a bare ``pytest``.

    Bare ``pytest`` parses to ``ToolKind.PYTEST`` and renders back as
    ``pytest``, which is what keeps the assertion about argv readable.
    ``python -m pytest`` and an absolute interpreter path both parse OPAQUE,
    where every structured mutator is a no-op (P1) — so neither would exercise
    the rewrite seam at all.
    """
    return ModuleConfig(
        prefix='pkg',
        test_command='pytest',
        lint_command=None,
        type_check_command=None,
    )


def _failing_result(*, node_id: str = PROBE_NODE_ID, kind: str = 'FAILED') -> VerifyResult:
    """The load-shed failure the merge gate is asking the discriminator about."""
    return VerifyResult(
        passed=False,
        test_output=f'{kind} {node_id}\n',
        lint_output='',
        type_output='',
        summary='fail',
        category='test_failure',
        cause_hint=f'{kind} {node_id}',
        failing_leg_categories=['test_failure'],
        # Stamped with this machine, as LocalRunner.run_merge_verify stamps a real
        # merge-gate red: the gate re-runs only on the red's own host (task 10240).
        ran_on_host=verify_module.this_verify_host(),
    )


@contextmanager
def _seen_commands() -> Iterator[list[str]]:
    """Every command verify runs inside the block, in order; each still runs for real."""
    real_run_cmd = verify_module._run_cmd
    seen: list[str] = []

    async def spy(cmd, *args, **kwargs):
        seen.append(cmd)
        return await real_run_cmd(cmd, *args, **kwargs)

    with patch.object(verify_module, '_run_cmd', spy):
        yield seen


def _write_worker_id_probe(worktree: Path) -> None:
    probe = worktree / WORKER_ID_PROBE_REL
    probe.parent.mkdir(parents=True, exist_ok=True)
    probe.write_text('def test_uses_worker_id(worker_id):\n    assert worker_id\n', encoding='utf-8')


# Grouped so this file's real-subprocess probe lands on ONE xdist worker
# rather than competing with its siblings, and marked with the VERIFY CLI
# BUDGET itself rather than a number chosen to sit just above the run's
# expected wall clock — a timeout marker is a two-way override, so any value
# under that budget would TIGHTEN the merge-gating run instead of loosening
# this slow probe (the inversion test_timeout_marker_inversion_guard.py
# ratchets). Mirrors test_verify_cmd.py::TestSerialPytest's real-pytest probe.
@pytest.mark.xdist_group('merge_gate_rerun_real_pytest')
@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
def test_merge_gate_isolated_rerun_actually_runs_the_test(tmp_path):
    """A passing test, re-run in isolation by the merge gate, must pass.

    The assertion an operator cares about is the VERDICT; the argv assertion
    below it is there so a regression names the splice instead of leaving a
    bare ``fails_in_isolation`` to be re-diagnosed by hand — which is what it
    cost the first time.

    MEASURED RED before task 5580: ``fails_in_isolation``, with the captured
    argv ``pytest -p no:xdist -o addopts= --timeout --junitxml
    <wt>/.df-verify-junit/report.pkg.xml 300 pkg/tests/test_probe.py::test_ok``.
    """
    worktree = _make_worktree(tmp_path)
    config = _make_config(worktree)
    with _seen_commands() as seen:
        suppression = asyncio.run(confirm_isolated_rerun_verdict(
            worktree, config, [_module_config()], _failing_result(),
            call_site='merge_gate', role='merge',
        ))

    pytest_argvs = [c for c in seen if 'pytest' in c]
    assert pytest_argvs, f'no pytest command was ever run; commands seen: {seen}'
    rendered = pytest_argvs[-1]
    tokens = shlex.split(rendered)
    assert suppression.verdict is FlakeVerdict.passes_in_isolation, (
        f'the merge gate could not confirm a test that passes when run alone; '
        f'verdict={suppression.verdict} reason={suppression.unconfirmable_reason!r}\n'
        f'the command it actually ran was: {rendered!r}'
    )
    assert tokens[tokens.index('--timeout') + 1].isdigit(), (
        f'--timeout was severed from its value by the junitxml rewrite: {rendered!r}'
    )


@pytest.mark.xdist_group('merge_gate_rerun_real_pytest')
@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
def test_merge_gate_rerun_that_only_errors_at_setup_is_unconfirmable(tmp_path):
    """Under xdist this body runs and ``worker_id`` is ``'gw<N>'``. This tree
    configures no xdist, so the confirm takes the recovery form, whose
    ``-p no:xdist`` unregisters the fixture: it ERRORs at setup with
    "fixture 'worker_id' not found".  MEASURED before task 3880:
    ``fails_in_isolation``.
    """
    _write_worker_id_probe(tmp_path)

    suppression = asyncio.run(confirm_isolated_rerun_verdict(
        tmp_path, _make_config(tmp_path), [_module_config()],
        _failing_result(node_id=WORKER_ID_PROBE_NODE_ID),
        call_site='merge_gate', role='merge',
    ))

    rendered = f'verdict={suppression.verdict} reason={suppression.unconfirmable_reason!r}'
    assert suppression.verdict is FlakeVerdict.unconfirmable, rendered
    assert (suppression.unconfirmable_reason or '').startswith('rerun_setup_errors_only:'), rendered
    assert suppression.test_ids == (WORKER_ID_PROBE_NODE_ID,), suppression.test_ids


@pytest.mark.xdist_group('merge_gate_rerun_real_pytest')
@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
def test_merge_gate_confirms_a_worker_id_test_where_the_config_runs_xdist(tmp_path):
    """Task 6650: the confirm's ``-n 0`` keeps xdist loaded, so ``worker_id`` resolves.

    MEASURED RED before task 6650: ``unconfirmable``, reason
    ``rerun_setup_errors_only:...``.
    """
    _write_worker_id_probe(tmp_path)
    (tmp_path / 'pyproject.toml').write_text(
        '[tool.pytest.ini_options]\naddopts = "-n auto --dist loadgroup"\n', encoding='utf-8',
    )
    with _seen_commands() as seen:
        suppression = asyncio.run(confirm_isolated_rerun_verdict(
            tmp_path, _make_config(tmp_path), [_module_config()],
            _failing_result(node_id=WORKER_ID_PROBE_NODE_ID),
            call_site='merge_gate', role='merge',
        ))

    pytest_argvs = [c for c in seen if 'pytest' in c]
    assert pytest_argvs, f'no pytest command was ever run; commands seen: {seen}'
    rendered = pytest_argvs[-1]
    assert suppression.verdict is FlakeVerdict.passes_in_isolation, (
        f'verdict={suppression.verdict} reason={suppression.unconfirmable_reason!r}\n'
        f'the command it actually ran was: {rendered!r}'
    )
    tokens = shlex.split(rendered)
    assert effective_worker_count(tokens) == '0', rendered
    assert 'no:xdist' not in tokens, rendered


@pytest.mark.xdist_group('merge_gate_rerun_real_pytest')
@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
def test_merge_gate_rerun_setup_error_reproduces_an_original_error(tmp_path, caplog):
    """The control: an original that ERRORed too is reproduced, although it
    names the test relative to the module and the re-run relative to the root.
    The fail-closed exception path also answers ``fails_in_isolation``, so it
    is ruled out by its WARNING."""
    _write_worker_id_probe(tmp_path)
    module_relative_id = WORKER_ID_PROBE_NODE_ID.removeprefix('pkg/')

    with caplog.at_level(logging.WARNING, logger=verify_module.logger.name):
        suppression = asyncio.run(confirm_isolated_rerun_verdict(
            tmp_path, _make_config(tmp_path), [_module_config()],
            _failing_result(node_id=module_relative_id, kind='ERROR'),
            call_site='merge_gate', role='merge',
        ))

    rendered = f'verdict={suppression.verdict} reason={suppression.unconfirmable_reason!r}'
    assert suppression.verdict is FlakeVerdict.fails_in_isolation, rendered
    unexpected = [r.getMessage() for r in caplog.records if 'unexpected error' in r.getMessage()]
    assert not unexpected, unexpected


GROUPED_PROBE_REL = 'pkg/tests/test_grouped_probe.py'
_GROUPED_PROBE = '''\
import os

import pytest

pytestmark = pytest.mark.xdist_group('probe_group')


@pytest.mark.parametrize('p', ['1', 'a@b'])
def test_ok(p):
    assert os.environ.get('PROBE_FAIL') != '1'
'''


def _detect_output(worktree: Path, *pytest_args: str) -> str:
    """Real ``-q`` pytest output of *pytest_args* in *worktree*, failing because PROBE_FAIL is set.

    The explicit ``--basetemp`` keeps the probe hermetic: it skips the xdist
    controller's exit-time sweep of the host-shared ``/tmp/pytest-of-<user>``.
    """
    env = {key: value for key, value in os.environ.items() if not key.startswith('PYTEST_')}
    env['PROBE_FAIL'] = '1'
    completed = subprocess.run(
        [
            sys.executable, '-m', 'pytest', '-o', 'addopts=',
            '-p', 'no:cacheprovider', '--rootdir', str(worktree),
            '--basetemp', str(worktree / '.probe-basetemp'), '-q', *pytest_args,
        ],
        cwd=worktree, env=env, capture_output=True, text=True, check=False,
    )
    return completed.stdout + completed.stderr


@pytest.mark.xdist_group('merge_gate_rerun_real_pytest')
@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
def test_merge_gate_reruns_xdist_loadgroup_failures_by_their_plain_node_ids(tmp_path):
    """Task 7091: a loadgroup run names each failure ``<id>@<group>``, which plain pytest reports 'not found'.

    MEASURED RED before task 7091: ``fails_in_isolation``, the shape of all 52
    suffixed merge_gate rows in the flake ledger.
    """
    worktree = _make_worktree(tmp_path)
    (worktree / GROUPED_PROBE_REL).write_text(_GROUPED_PROBE, encoding='utf-8')
    detect_output = _detect_output(worktree, '-n', '2', '--dist', 'loadgroup', GROUPED_PROBE_REL)
    assert '@probe_group' in detect_output, (
        f'xdist no longer suffixes loadgroup node ids as this test assumes:\n{detect_output}'
    )
    failing = replace(_failing_result(), test_output=detect_output)

    suppression = asyncio.run(confirm_isolated_rerun_verdict(
        worktree, _make_config(worktree), [_module_config()], failing,
        call_site='merge_gate', role='merge',
    ))

    assert suppression.verdict is FlakeVerdict.passes_in_isolation, (
        f'verdict={suppression.verdict} reason={suppression.unconfirmable_reason!r}'
    )
    assert suppression.test_ids == (
        f'{GROUPED_PROBE_REL}::test_ok[1]', f'{GROUPED_PROBE_REL}::test_ok[a@b]',
    ), suppression.test_ids


FLAKY_PROBE_REL = 'pkg/tests/test_flaky_probe.py'
_FLAKY_PROBE = """\
import os


def test_flaky():
    assert os.environ.get('PROBE_FAIL') != '1', 'PROBE_FAIL is set'
"""


@pytest.mark.xdist_group('merge_gate_rerun_real_pytest')
@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
def test_a_suppressed_reds_failure_text_reaches_its_deflake_task(tmp_path):
    """The real failure text of a red the merge gate suppressed reaches the de-flake task.

    One join from real pytest output through ``apply_merge_flake_suppression``, the
    runner wire, the dispatcher's recorder and one drain pass.  The detect run is
    pytest's own ``-q`` output, whose short summary trims the reason to the terminal
    width, so the expected first line is whatever the parse gives, compared verbatim.
    The failing source line, which pytest prints on the FAILURES section's ``>`` line
    and not as the first line, reaches the task and the row through the report.
    """
    worktree = tmp_path / 'worktree'
    worktree.mkdir()
    (worktree / FLAKY_PROBE_REL).parent.mkdir(parents=True)
    (worktree / FLAKY_PROBE_REL).write_text(_FLAKY_PROBE, encoding='utf-8')
    detect_output = _detect_output(worktree, FLAKY_PROBE_REL)
    (expected,) = parse_pytest_failures(detect_output)
    assert expected.first_line.startswith('AssertionError: PROBE_FAIL'), detect_output
    failing = replace(_failing_result(), test_output=detect_output)

    suppressed = asyncio.run(verify_module.apply_merge_flake_suppression(
        failing, worktree=worktree, config=_make_config(worktree),
        module_configs=[_module_config()],
    ))
    wired = result_from_json(result_to_json(suppressed))
    suppression = wired.flake_suppression
    assert suppression is not None
    assert suppression.verdict == FlakeVerdict.passes_in_isolation, (
        f'verdict={suppression.verdict} reason={suppression.unconfirmable_reason!r}'
    )

    project_root = tmp_path / 'dispatcher'
    project_root.mkdir()
    merge_sha = 'a' * 40
    client = FakeLedgerTaskClient()

    async def record_and_drain() -> None:
        await flake_recorder.record_merge_flake_suppression(
            wired, project_root=project_root, project_id='dark_factory',
            merge_sha=merge_sha, task_id='6869',
        )
        await run_drain_pass(
            ledger_db_path(project_root), 'dark_factory', task_client=client, git=None,
            escalation_queue=EscalationQueue(project_root / 'queue'),
        )

    asyncio.run(record_and_drain())

    (block,) = client.submit_calls
    assert f'failed: {expected.first_line}' in block['description'], block['description']
    (row,) = [
        r for r in read_occurrences(ledger_db_path(project_root))
        if r.call_site == 'merge_gate'
    ]
    assert row.test_id == expected.node_id
    evidence = json.loads(row.detail)['evidence']
    assert (evidence['kind'], evidence['first_line']) == ('failed', expected.first_line)
    failing_source = "assert os.environ.get('PROBE_FAIL') != '1'"
    assert f'>       {failing_source}' in detect_output, detect_output
    assert failing_source in block['description'], block['description']
    assert failing_source in evidence['report'], evidence['report']



#: Task 10240: one test marked security_invariant and one not, both PASSING alone,
#: in a tree whose config registers the marker.
SECURITY_PROBE_REL = 'pkg/tests/test_security_probe.py'
SECURITY_MARKED_NODE_ID = f'{SECURITY_PROBE_REL}::test_guarded'
SECURITY_UNMARKED_NODE_ID = f'{SECURITY_PROBE_REL}::test_plain'
_SECURITY_PROBE = """\
import pytest


@pytest.mark.security_invariant
def test_guarded():
    assert True


def test_plain():
    assert True
"""


def _make_security_worktree(tmp_path: Path) -> Path:
    worktree = tmp_path / 'worktree'
    (worktree / SECURITY_PROBE_REL).parent.mkdir(parents=True)
    (worktree / SECURITY_PROBE_REL).write_text(_SECURITY_PROBE, encoding='utf-8')
    (worktree / 'pyproject.toml').write_text(
        '[tool.pytest.ini_options]\n'
        'markers = ["security_invariant: guards a security invariant"]\n',
        encoding='utf-8',
    )
    return worktree


@pytest.mark.xdist_group('merge_gate_rerun_real_pytest')
@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
def test_a_security_invariant_red_that_passes_alone_is_never_suppressed(tmp_path):
    """Real pytest collects the marker: exit 0 for the marked id is a refusal."""
    worktree = _make_security_worktree(tmp_path)
    failing = _failing_result(node_id=SECURITY_MARKED_NODE_ID)

    suppression = asyncio.run(confirm_isolated_rerun_verdict(
        worktree, _make_config(worktree), [_module_config()], failing,
        call_site='merge_gate', role='merge',
    ))
    rendered = f'verdict={suppression.verdict} reason={suppression.unconfirmable_reason!r}'
    assert suppression.verdict is FlakeVerdict.unconfirmable, rendered
    assert suppression.unconfirmable_reason == 'security_invariant', rendered

    applied = asyncio.run(verify_module.apply_merge_flake_suppression(
        failing, worktree=worktree, config=_make_config(worktree),
        module_configs=[_module_config()],
    ))
    assert applied.passed is False, applied
    assert applied.category != 'merge_flake_suppressed', applied


@pytest.mark.xdist_group('merge_gate_rerun_real_pytest')
@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
def test_an_unmarked_red_beside_it_is_still_suppressed_and_records_both_hosts(tmp_path):
    """Exit 5 for the unmarked id (nothing selected) still suppresses, and the
    recorded ledger row names the same host for the red and its re-run."""
    worktree = _make_security_worktree(tmp_path)

    suppressed = asyncio.run(verify_module.apply_merge_flake_suppression(
        _failing_result(node_id=SECURITY_UNMARKED_NODE_ID),
        worktree=worktree, config=_make_config(worktree), module_configs=[_module_config()],
    ))
    wired = result_from_json(result_to_json(suppressed))
    suppression = wired.flake_suppression
    assert suppression is not None
    assert suppression.verdict == FlakeVerdict.passes_in_isolation, (
        f'verdict={suppression.verdict} reason={suppression.unconfirmable_reason!r}'
    )
    assert wired.passed is True

    project_root = tmp_path / 'dispatcher'
    project_root.mkdir()
    asyncio.run(flake_recorder.record_merge_flake_suppression(
        wired, project_root=project_root, project_id='dark_factory',
        merge_sha='b' * 40, task_id='10240',
    ))
    (row,) = [
        r for r in read_occurrences(ledger_db_path(project_root))
        if r.call_site == 'merge_gate'
    ]
    assert row.test_id == SECURITY_UNMARKED_NODE_ID
    assert (row.failing_host, row.rerun_host) == (verify_module.this_verify_host(), verify_module.this_verify_host())



@pytest.mark.xdist_group('merge_gate_rerun_real_pytest')
@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
def test_a_collection_that_refuses_the_id_reads_unknown_not_none(tmp_path):
    """Real pytest exits 4 for an id naming no test in a tree that registers the
    marker. That is no answer about the marker, so the gate fails closed: UNKNOWN,
    never NONE, which would let a security_invariant red be suppressed."""
    worktree = _make_security_worktree(tmp_path)
    with _seen_commands() as seen:
        answer = asyncio.run(verify_module.marker_selects_any(
            worktree, _make_config(worktree), _module_config(),
            [f'{SECURITY_PROBE_REL}::test_does_not_exist'], marker='security_invariant',
        ))

    assert answer is verify_module.MarkerSelection.UNKNOWN, seen
    assert len(seen) == 1 and '--collect-only' in seen[0], seen


@pytest.mark.parametrize('test_command', ['make test', 'timeout 600 pytest', 'python -m pytest'])
@pytest.mark.parametrize('registers', [True, False], ids=['registered', 'no-pytest-config'])
def test_an_unformable_probe_reads_unknown_whatever_the_registration(
    tmp_path, test_command: str, registers: bool,
):
    """A module command the scoper cannot structure forms no probe, and the
    registration gate cannot rule on it either, so the answer is UNKNOWN with no
    subprocess, even in a tree whose pytest config never registered the marker:
    the residual ``verify.marker_selects_any``'s docstring names."""
    worktree = _make_security_worktree(tmp_path)
    if not registers:
        (worktree / 'pyproject.toml').unlink()
    module = replace(_module_config(), test_command=test_command)
    with _seen_commands() as seen:
        answer = asyncio.run(verify_module.marker_selects_any(
            worktree, _make_config(worktree), module,
            [SECURITY_MARKED_NODE_ID], marker='security_invariant',
        ))

    assert answer is verify_module.MarkerSelection.UNKNOWN
    assert seen == []


ROOT_PROBE_REL = 'tests/test_root_probe.py'
ROOT_PROBE_NODE_ID = f'{ROOT_PROBE_REL}::test_ok'


def _confirm_module_less_root_probe(tmp_path: Path) -> tuple[list[str], str]:
    """Re-run a passing root probe for a project with no module configs; return its tokens and argv.

    The project's root test_command is a bare ``pytest``. The verdict must be
    ``passes_in_isolation``; its failure message names the commands seen.
    """
    probe = tmp_path / ROOT_PROBE_REL
    probe.parent.mkdir(parents=True, exist_ok=True)
    probe.write_text('def test_ok():\n    assert True\n', encoding='utf-8')
    config = _make_config(tmp_path, test_command='pytest')
    with _seen_commands() as seen:
        suppression = asyncio.run(confirm_isolated_rerun_verdict(
            tmp_path, config, [], _failing_result(node_id=ROOT_PROBE_NODE_ID),
            call_site='merge_gate', role='merge',
        ))

    pytest_argvs = [c for c in seen if 'pytest' in c]
    rendered = pytest_argvs[-1] if pytest_argvs else ''
    assert suppression.verdict is FlakeVerdict.passes_in_isolation, (
        f'verdict={suppression.verdict} reason={suppression.unconfirmable_reason!r}\n'
        f'commands seen: {seen}'
    )
    tokens = shlex.split(rendered)
    assert ROOT_PROBE_NODE_ID in tokens, rendered
    return tokens, rendered


@pytest.mark.xdist_group('merge_gate_rerun_real_pytest')
@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
def test_merge_gate_reruns_a_module_less_projects_failure_from_the_worktree_root(tmp_path):
    """A project with no module configs re-runs its root ``pytest``, scoped to the failure.

    MEASURED RED before task 8410: ``unconfirmable``, reason
    ``node_ids_unmapped_to_subproject``, with no re-run.
    """
    tokens, rendered = _confirm_module_less_root_probe(tmp_path)

    assert tokens[tokens.index('--timeout') + 1].isdigit(), rendered


@pytest.mark.xdist_group('merge_gate_rerun_real_pytest')
@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
def test_merge_gate_reruns_a_failure_where_pytest_timeout_is_not_loaded(tmp_path):
    """A re-run where pytest-timeout is blocked carries no ``--timeout``.

    The root addopts ``-p no:timeout`` stand in for scp's, sc's and si's
    plugin-less venvs inside dark-factory's own: the serial form re-supplies
    them, so the plugin really is unloaded. MEASURED RED before task 8410's
    review fix: ``unconfirmable``, reason
    ``rerun_command_rejected:pytest_usage_error``, from the argv
    ``pytest -p no:xdist -o 'addopts=-p no:timeout' --timeout 300 --junitxml
    <path> tests/test_root_probe.py::test_ok``.
    """
    (tmp_path / 'pyproject.toml').write_text(
        '[tool.pytest.ini_options]\naddopts = "-p no:timeout"\n', encoding='utf-8',
    )

    tokens, rendered = _confirm_module_less_root_probe(tmp_path)

    assert '--timeout' not in tokens, rendered
