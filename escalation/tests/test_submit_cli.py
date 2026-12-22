"""Tests for escalation.submit CLI module."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest
from _external_submit_producers import EXTERNAL_SUBMIT_PRODUCERS, ExternalSubmitProducer
from _submit_callers import record_submit_callers

from escalation import submit
from escalation.models import HARNESS_SENTINEL_ROLE_PREFIXES
from escalation.queue import EscalationQueue

pytestmark = pytest.mark.medium


class TestSubmitCli:
    """In-process tests for submit.main() and subprocess `python -m escalation submit`."""

    def test_submit_main_writes_pending_l2(self, tmp_path: Path):
        """Happy path: submit.main() writes a born-at-L2 escalation to the queue.

        Verifies:
        - return code is 0
        - exactly one pending escalation exists in the queue
        - level == 2 (the filer's born-at-L2 rule for a sentinel role)
        - task_id, severity, category, summary, detail are passed through
        - status == 'pending'
        - agent_role starts with 'orchestrator-' (default sentinel role)
        - severity is NOT downgraded (the role is a sentinel role)
        """
        rc = submit.main([
            'submit',
            '--queue-dir', str(tmp_path),
            '--task', '4242',
            '--severity', 'critical',
            '--category', 'infra_issue',
            '--summary', 'self-restart OnFailure',
            '--detail', 'unit failed',
        ])

        assert rc == 0

        pending = EscalationQueue(tmp_path).get_pending()
        assert len(pending) == 1

        esc = pending[0]
        assert esc.level == 2, f'Expected level=2 (born-at-L2), got {esc.level}'
        assert esc.task_id == '4242'
        assert esc.severity == 'critical', 'Severity must NOT be downgraded by CLI'
        assert esc.category == 'infra_issue'
        assert esc.summary == 'self-restart OnFailure'
        assert esc.detail == 'unit failed'
        assert esc.status == 'pending'
        assert esc.agent_role.startswith('orchestrator-'), (
            f'Expected sentinel role starting with orchestrator-, got {esc.agent_role!r}'
        )

    def test_submit_main_files_through_the_filing_door(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ):
        """Row 11: the CLI's one write is the filer's, not a direct queue.submit."""
        callers = record_submit_callers(monkeypatch)

        rc = submit.main([
            'submit',
            '--queue-dir', str(tmp_path),
            '--task', '4242',
            '--severity', 'urgent',
            '--category', 'infra_issue',
            '--summary', 'self-restart OnFailure',
        ])

        assert rc == 0
        assert callers == ['escalation.filing']
        [esc] = EscalationQueue(tmp_path).get_pending()
        assert (esc.level, esc.severity, esc.summary) == (2, 'urgent', 'self-restart OnFailure')
        assert esc.filing_claimant_run_id is None

    def test_a_contained_filing_is_not_logged_as_submitted(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ):
        """An eval-fixture --task is written resolved close_only, and the log line says so."""
        with caplog.at_level('INFO', logger=submit.__name__):
            rc = submit.main([
                'submit',
                '--queue-dir', str(tmp_path),
                '--task', 'df_task_7',
                '--severity', 'critical',
                '--category', 'infra_issue',
                '--summary', 'an eval fixture filing',
            ])

        assert rc == 0
        queue = EscalationQueue(tmp_path)
        assert queue.get_pending() == []
        [esc] = queue.get_by_task('df_task_7')
        assert esc.status != 'pending'
        lines = [r.getMessage() for r in caplog.records if r.name == submit.__name__]
        assert not [line for line in lines if line.startswith('Submitted')]
        [line] = [line for line in lines if line.startswith('Contained born-at-L2 escalation')]
        assert esc.id in line and 'fixture-task-id:df_task_7' in line

    @pytest.mark.parametrize(
        ('flag', 'value'),
        [('--category', 'no_such_category'), ('--task', '__no_such_sentinel__')],
    )
    def test_a_draft_refusal_exits_2_before_any_write(
        self, tmp_path: Path, capsys, flag: str, value: str,
    ):
        """An unregistered category or dunder task id is refused at the argument boundary."""
        args = {
            '--queue-dir': str(tmp_path), '--task': '5', '--severity': 'critical',
            '--category': 'infra_issue', '--summary': 's',
        } | {flag: value}
        with pytest.raises(SystemExit) as exc:
            submit.main(['submit', *(token for pair in args.items() for token in pair)])

        assert exc.value.code == 2
        assert repr(value) in capsys.readouterr().err
        assert EscalationQueue(tmp_path).get_pending() == []
        assert list(tmp_path.glob('*.json')) == []

    def test_submit_rejects_non_sentinel_agent_role(self, tmp_path: Path, capsys):
        """Non-sentinel --agent-role is rejected before any disk write.

        The filer would downgrade a non-sentinel role's critical/urgent severity to
        a blocking L1, defeating the CLI's one purpose, so submit.py rejects a role
        that is not harness-* or orchestrator-* via parser.error() (exit code 2)
        before any disk write.
        """
        with pytest.raises(SystemExit) as exc:
            submit.main([
                'submit',
                '--queue-dir', str(tmp_path),
                '--task', '5',
                '--severity', 'critical',
                '--category', 'infra_issue',
                '--summary', 's',
                '--agent-role', 'some-agent',  # not harness-* or orchestrator-*
            ])
        assert exc.value.code == 2, (
            f'Expected SystemExit(2) for non-sentinel agent_role, got {exc.value.code}'
        )
        err = capsys.readouterr().err
        assert "'some-agent'" in err
        assert str(HARNESS_SENTINEL_ROLE_PREFIXES) in err
        # Nothing should have been written to the queue
        assert EscalationQueue(tmp_path).get_pending() == [], (
            'No escalation should be written when agent_role is rejected'
        )

    def test_non_l2_severity_refusal_names_plain_values(self, tmp_path: Path, capsys):
        """argparse's refusal lists critical/urgent as plain words, never enum reprs."""
        with pytest.raises(SystemExit) as exc:
            submit.main([
                'submit',
                '--queue-dir', str(tmp_path),
                '--task', '5',
                '--severity', 'blocking',
                '--category', 'infra_issue',
                '--summary', 's',
            ])
        assert exc.value.code == 2
        err = capsys.readouterr().err
        assert 'critical' in err
        assert 'urgent' in err
        assert 'Severity.' not in err

    def test_submit_rejects_non_l2_severity(self, tmp_path: Path):
        """Non-BORN_AT_L2_SEVERITIES severity is rejected before any disk write.

        The CLI exists to produce born-at-L2 records; a non-L2 severity (e.g.
        'blocking') would silently write an L0 record and defeat the purpose.
        Argparse choices= restriction gives exit code 2 before any file is created.
        """
        with pytest.raises(SystemExit) as exc:
            submit.main([
                'submit',
                '--queue-dir', str(tmp_path),
                '--task', '5',
                '--severity', 'blocking',
                '--category', 'infra_issue',
                '--summary', 's',
            ])

        assert exc.value.code == 2, (
            f'Expected SystemExit(2) from argparse choices rejection, got {exc.value.code}'
        )
        # Nothing should have been written to the queue
        assert EscalationQueue(tmp_path).get_pending() == [], (
            'No escalation should be written when severity is rejected'
        )

    def test_python_dash_m_escalation_submit_signal(self, tmp_path: Path):
        """User-observable signal: `python -m escalation submit ...` writes a born-at-L2 record.

        Uses a subprocess with PYTHONPATH pointing at the worktree src so the
        in-tree escalation package (with __main__.py and submit.py) wins over any
        editable install in the main checkout that might lack these new files.
        """
        import escalation
        src_dir = Path(escalation.__file__).resolve().parents[1]

        proc = subprocess.run(
            [
                sys.executable, '-m', 'escalation',
                'submit',
                '--queue-dir', str(tmp_path),
                '--task', '7',
                '--severity', 'urgent',
                '--category', 'infra_issue',
                '--summary', 's',
            ],
            env={**os.environ, 'PYTHONPATH': str(src_dir)},
            capture_output=True,
        )

        assert proc.returncode == 0, (
            f'Expected returncode=0; stderr={proc.stderr.decode()!r}'
        )

        pending = EscalationQueue(tmp_path).get_pending()
        assert len(pending) == 1
        esc = pending[0]
        assert esc.level == 2
        assert esc.severity == 'urgent'

    def test_pyproject_registers_escalation_console_entrypoint(self):
        """Seam-contract: escalation/pyproject.toml declares the console-script entrypoint.

        Protects task ε's systemd-run --on-failure target (`escalation submit ...`).
        Fails if the [project.scripts] table is missing, the 'escalation' key is absent,
        or the configured module:attr does not resolve to a callable.

        The exact string is intentionally NOT pinned: we verify the entry point
        resolves to a callable rather than asserting a literal, so benign moves
        (e.g. main() renamed or relocated) don't produce false failures.
        """
        import importlib
        import tomllib

        import escalation
        pyproject_path = Path(escalation.__file__).resolve().parents[2] / 'pyproject.toml'
        assert pyproject_path.exists(), f'pyproject.toml not found at {pyproject_path}'

        with open(pyproject_path, 'rb') as f:
            data = tomllib.load(f)

        scripts = data.get('project', {}).get('scripts', {})
        ep_value = scripts.get('escalation', '')
        assert ep_value, (
            "Expected [project.scripts] to declare an 'escalation' console-script entry point"
        )
        # Verify the entry point is in 'module:attr' format and resolves to a callable.
        assert ':' in ep_value, (
            f"Entry point must be 'module:attr' format, got {ep_value!r}"
        )
        ep_module_name, ep_attr_name = ep_value.rsplit(':', 1)
        ep_mod = importlib.import_module(ep_module_name)
        ep_fn = getattr(ep_mod, ep_attr_name, None)
        assert callable(ep_fn), (
            f"Entry point {ep_value!r} must resolve to a callable, got {ep_fn!r}"
        )

    def test_console_script_form_if_installed(self, tmp_path: Path):
        """Behavioral test of the `escalation submit ...` console-script form.

        Exercises task ε's production seam: the systemd-run --on-failure target.
        Skipped when the console script is not installed in PATH (common in
        worktree dev environments before `uv sync --reinstall`).
        """
        import shutil
        escalation_script = shutil.which('escalation')
        if not escalation_script:
            pytest.skip('escalation console script not installed in PATH')

        proc = subprocess.run(
            [
                escalation_script,
                'submit',
                '--queue-dir', str(tmp_path),
                '--task', '99',
                '--severity', 'critical',
                '--category', 'infra_issue',
                '--summary', 'console-script behavioral test',
            ],
            capture_output=True,
        )
        assert proc.returncode == 0, (
            f'Expected returncode=0; stderr={proc.stderr.decode()!r}'
        )
        pending = EscalationQueue(tmp_path).get_pending()
        assert len(pending) == 1
        assert pending[0].level == 2
        assert pending[0].severity == 'critical'


class TestExternalSubmitProducers:
    @pytest.mark.parametrize('producer', EXTERNAL_SUBMIT_PRODUCERS, ids=lambda p: p.locator)
    def test_the_producers_whole_call_files_one_pending_l2(
        self, tmp_path: Path, producer: ExternalSubmitProducer,
    ):
        """Another repository's exact `escalation submit` call is accepted unchanged."""
        rc = submit.main(producer.submit_argv(tmp_path))
        assert rc == 0

        (filed,) = EscalationQueue(tmp_path).get_pending()
        assert (filed.status, filed.level) == ('pending', 2)
        assert (
            filed.task_id,
            filed.severity,
            filed.category,
            filed.agent_role,
            filed.summary,
            filed.detail,
        ) == (
            producer.task,
            producer.severity,
            producer.category,
            producer.agent_role,
            producer.summary,
            producer.detail,
        )
