"""The unlocked-scan seam: ``escalation.scan``.

States what only the module's own seam can state: that it is a leaf (so no
reader of record files has to load the queue), how ``iter_all_escalation_paths``
orders and deduplicates the two tiers, and the tri-state contract of
``read_escalation_for_scan`` driven directly rather than through a queue scan.
"""

from __future__ import annotations

import json
import logging
import sys
from pathlib import Path
from unittest.mock import patch

import pytest
from _scan_race_helpers import unreadable_read_text
from df_pytest_child_env import workspace_child_env
from shared.testing_own_time import run_on_own_time

from escalation.models import Escalation
from escalation.scan import iter_all_escalation_paths, read_escalation_for_scan

pytestmark = pytest.mark.medium

_SCAN_LOGGER = 'escalation.scan'

#: CPU-time budget for the fresh-interpreter import probe, bounded by the
#: child's own time so a loaded host cannot expire it.
_IMPORT_PROBE_BUDGET_S = 120.0


def _make_escalation(esc_id: str, task_id: str = '1') -> Escalation:
    """A real, minimal ``escalation.models.Escalation`` record."""
    return Escalation(
        id=esc_id,
        task_id=task_id,
        agent_role='orchestrator',
        severity='blocking',
        category='task_failure',
        summary='Something failed',
    )


def _scan_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [r for r in caplog.records if r.name == _SCAN_LOGGER]


class TestScanModuleIsALeaf:
    """No reader of record files has to load the queue to enumerate or read them."""

    def test_importing_scan_pulls_in_only_models(self):
        """Fresh-interpreter probe: the sys.modules delta is scan and models.

        models brings the category vocabulary, escalation.categories, which
        imports nothing from the package (task 9687).  The archive layout comes
        from ``shared.escalation_layout``, so archive is not loaded (task 9177):
        archive.py imports the queue, and a reader of record files must not.

        Leaf-ness is a runtime property, so it is probed at runtime: a source
        scan is defeated by relative imports and ``importlib.import_module``,
        and falsely tripped by prose.
        """
        probe = (
            'import json\n'
            'import sys\n'
            'import escalation\n'
            "before = {m for m in sys.modules if m.startswith('escalation')}\n"
            'import escalation.scan\n'
            "after = {m for m in sys.modules if m.startswith('escalation')}\n"
            'print(json.dumps(sorted(after - before)))\n'
        )
        proc = run_on_own_time(
            [sys.executable, '-c', probe],
            budget=_IMPORT_PROBE_BUDGET_S,
            env=workspace_child_env(),
        )
        # A probe that dies during import reports nothing and would otherwise
        # pass vacuously, so survival is asserted first.
        assert proc.returncode == 0, (
            f'leaf-ness probe failed to run (rc={proc.returncode}).\n'
            f'stdout: {proc.stdout}\nstderr: {proc.stderr}'
        )
        delta = json.loads(proc.stdout)
        expected = ['escalation.categories', 'escalation.models', 'escalation.scan']
        assert delta == expected, (
            'escalation.scan must import nothing from the escalation package but '
            'escalation.models (with its leaf vocabulary escalation.categories) — '
            'never archive, never queue — so a reader '
            f'of record files does not load the queue. Delta differs: {delta}'
        )


class TestIterAllEscalationPaths:
    """iter_all_escalation_paths(escalations_dir) yields all esc-*.json paths,
    scanning queue root first then archive subtree, deduplicating by stem with
    queue root taking precedence over archive on id collisions.
    """

    def test_missing_dir_returns_empty(self, tmp_path: Path):
        """(a) Non-existent escalations_dir -> empty iterator, no raise."""
        result = list(iter_all_escalation_paths(tmp_path / 'does_not_exist'))
        assert result == []

    def test_empty_dir_returns_empty(self, tmp_path: Path):
        """(b) Empty escalations_dir (exists, no files) -> empty iterator."""
        esc_dir = tmp_path / 'escalations'
        esc_dir.mkdir()
        result = list(iter_all_escalation_paths(esc_dir))
        assert result == []

    def test_root_only_yields_matching_files(self, tmp_path: Path):
        """(c) Root-only: two esc-*.json in root, non-matching file not yielded."""
        esc_dir = tmp_path / 'escalations'
        esc_dir.mkdir()

        esc1 = _make_escalation('esc-1-1', task_id='1')
        esc2 = _make_escalation('esc-2-1', task_id='2')
        (esc_dir / 'esc-1-1.json').write_text(esc1.to_json())
        (esc_dir / 'esc-2-1.json').write_text(esc2.to_json())
        (esc_dir / 'other.json').write_text('{"not": "an escalation"}')

        result = list(iter_all_escalation_paths(esc_dir))
        stems = {p.stem for p in result}
        assert stems == {'esc-1-1', 'esc-2-1'}, (
            f'Expected only esc-1-1 and esc-2-1, got: {stems}'
        )
        assert all(p.parent == esc_dir for p in result), (
            'Root-only files should have parent == esc_dir'
        )

    def test_archive_only_yields_archived_files(self, tmp_path: Path):
        """(d) archive-only: files under archive/YYYY-MM-DD/ are yielded."""
        esc_dir = tmp_path / 'escalations'
        esc_dir.mkdir()

        arc1_dir = esc_dir / 'archive' / '2026-04-20'
        arc2_dir = esc_dir / 'archive' / '2026-04-21'
        arc1_dir.mkdir(parents=True)
        arc2_dir.mkdir(parents=True)

        esc1 = _make_escalation('esc-1-1', task_id='1')
        esc2 = _make_escalation('esc-2-1', task_id='2')
        (arc1_dir / 'esc-1-1.json').write_text(esc1.to_json())
        (arc2_dir / 'esc-2-1.json').write_text(esc2.to_json())

        result = list(iter_all_escalation_paths(esc_dir))
        stems = {p.stem for p in result}
        assert stems == {'esc-1-1', 'esc-2-1'}, (
            f'Expected esc-1-1 and esc-2-1 from archive, got: {stems}'
        )

    def test_dedup_root_wins_over_archive(self, tmp_path: Path):
        """(e) Same esc id in root and archive: root path is yielded (root wins)."""
        esc_dir = tmp_path / 'escalations'
        esc_dir.mkdir()

        arc_dir = esc_dir / 'archive' / '2026-04-20'
        arc_dir.mkdir(parents=True)

        esc = _make_escalation('esc-42-1', task_id='42')
        (esc_dir / 'esc-42-1.json').write_text(esc.to_json())
        (arc_dir / 'esc-42-1.json').write_text(esc.to_json())

        result = list(iter_all_escalation_paths(esc_dir))
        stems = [p.stem for p in result]
        assert stems.count('esc-42-1') == 1, (
            f'Expected exactly one esc-42-1 in results, got {stems}'
        )
        # The yielded path must be the root copy (its parent is esc_dir)
        yielded = next(p for p in result if p.stem == 'esc-42-1')
        assert yielded.parent == esc_dir, (
            f'Root copy must win; expected parent={esc_dir}, got {yielded.parent}'
        )

    def test_archive_only_multidate_dedup(self, tmp_path: Path):
        """(f) Same stem in two archive dated subdirs (no root copy): yielded exactly once."""
        esc_dir = tmp_path / 'escalations'
        esc_dir.mkdir()

        arc1_dir = esc_dir / 'archive' / '2026-04-20'
        arc2_dir = esc_dir / 'archive' / '2026-04-21'
        arc1_dir.mkdir(parents=True)
        arc2_dir.mkdir(parents=True)

        esc = _make_escalation('esc-42-1', task_id='42')
        (arc1_dir / 'esc-42-1.json').write_text(esc.to_json())
        (arc2_dir / 'esc-42-1.json').write_text(esc.to_json())

        # Confirm no root copy
        assert not (esc_dir / 'esc-42-1.json').exists()

        result = list(iter_all_escalation_paths(esc_dir))
        stems = [p.stem for p in result]
        assert stems.count('esc-42-1') == 1, (
            f'Archive-only multi-date duplicate must be yielded exactly once, got: {stems}'
        )


class TestReadEscalationForScan:
    """The (record, reason) tri-state, driven directly on real files."""

    def test_valid_record_returns_the_record_and_ok(self, tmp_path: Path):
        esc = _make_escalation('esc-7-1', task_id='7')
        path = tmp_path / 'esc-7-1.json'
        path.write_text(esc.to_json())

        record, reason = read_escalation_for_scan(path, context='test.ok')

        assert reason == 'ok'
        assert record is not None
        assert record.id == 'esc-7-1'
        assert record.task_id == '7'

    def test_missing_path_is_vanished_and_logs_debug(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ):
        path = tmp_path / 'esc-gone-1.json'

        with caplog.at_level(logging.DEBUG, logger=_SCAN_LOGGER):
            record, reason = read_escalation_for_scan(path, context='test.vanish')

        assert (record, reason) == (None, 'vanished')
        debug = [r for r in _scan_records(caplog) if r.levelno == logging.DEBUG]
        assert len(debug) == 1, f'expected one DEBUG record; got {_scan_records(caplog)}'
        message = debug[0].getMessage()
        assert 'test.vanish' in message
        assert str(path) in message

    def test_present_but_unreadable_file_is_unreadable_and_warns(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ):
        esc = _make_escalation('esc-8-1', task_id='8')
        path = tmp_path / 'esc-8-1.json'
        path.write_text(esc.to_json())

        with (
            caplog.at_level(logging.WARNING, logger=_SCAN_LOGGER),
            patch.object(Path, 'read_text', unreadable_read_text(path)),
        ):
            record, reason = read_escalation_for_scan(path, context='test.eacces')

        assert (record, reason) == (None, 'unreadable')
        assert path.exists(), 'an unreadable file is left where it was'
        warnings = [r for r in _scan_records(caplog) if r.levelno == logging.WARNING]
        assert len(warnings) == 1, f'expected one WARNING; got {_scan_records(caplog)}'
        message = warnings[0].getMessage()
        assert message.startswith('test.eacces:')
        assert 'Failed to parse' not in message, (
            'an I/O fault must not read as a parse failure'
        )

    def test_invalid_json_is_unparsable_and_warns_with_context(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ):
        path = tmp_path / 'esc-9-1.json'
        path.write_text('{not valid json')

        with caplog.at_level(logging.WARNING, logger=_SCAN_LOGGER):
            record, reason = read_escalation_for_scan(path, context='test.parse')

        assert (record, reason) == (None, 'unparsable')
        warnings = [r for r in _scan_records(caplog) if r.levelno == logging.WARNING]
        assert len(warnings) == 1, f'expected one WARNING; got {_scan_records(caplog)}'
        message = warnings[0].getMessage()
        assert message.startswith('test.parse:')
        assert 'Failed to parse' in message

    def test_decode_fault_propagates_under_the_default_parse_errors(self, tmp_path: Path):
        path = tmp_path / 'esc-10-1.json'
        path.write_bytes(b'\xff\xfe\x00not utf-8 \xc3\x28')

        with pytest.raises(UnicodeDecodeError):
            read_escalation_for_scan(path, context='test.decode.default')

    def test_decode_fault_is_unparsable_when_the_callers_tuple_covers_it(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ):
        path = tmp_path / 'esc-11-1.json'
        path.write_bytes(b'\xff\xfe\x00not utf-8 \xc3\x28')
        wider = (json.JSONDecodeError, KeyError, TypeError, ValueError)

        with caplog.at_level(logging.WARNING, logger=_SCAN_LOGGER):
            record, reason = read_escalation_for_scan(
                path, context='test.decode.wide', parse_errors=wider,
            )

        assert (record, reason) == (None, 'unparsable')
        warnings = [r for r in _scan_records(caplog) if r.levelno == logging.WARNING]
        assert len(warnings) == 1, f'expected one WARNING; got {_scan_records(caplog)}'
        assert warnings[0].getMessage().startswith('test.decode.wide:')
