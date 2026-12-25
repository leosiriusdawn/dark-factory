"""Tests for scripts/member-chain-sweep.py — members labelled by sitting.gates.classify_member (task 6770)."""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType

import pytest
from sitting_escalation_records import write_escalation

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

SCRIPTS_DIR = Path(__file__).resolve().parents[1]
ARCHIVE = 'archive/2026-12-01'


def _load_sweep() -> ModuleType:
    spec = importlib.util.spec_from_file_location('member_chain_sweep', SCRIPTS_DIR / 'member-chain-sweep.py')
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def queue(tmp_path) -> Path:
    q = tmp_path / 'escalations'
    write_escalation(q, 'esc-50-1', level=2, members=['esc-50-2', 'esc-50-3', 'esc-50-4', 'esc-50-5'])
    write_escalation(q, 'esc-50-2', subdir=ARCHIVE, status='dismissed', duplicate_of='esc-50-1', resolution='folded')
    write_escalation(q, 'esc-50-3', subdir=ARCHIVE, status='dismissed', cascade_parent_id='esc-50-9', resolution='cascade')
    write_escalation(q, 'esc-50-9', subdir=ARCHIVE, level=2, status='dismissed', duplicate_of='esc-50-1',
           resolution='duplicate')
    write_escalation(q, 'esc-50-4', subdir=ARCHIVE, status='resolved',
           resolution='DUPLICATE of esc-50-1 (survivor, stays open)')
    write_escalation(q, 'esc-50-5', subdir=ARCHIVE, status='dismissed', cascade_parent_id='esc-50-8', resolution='cascade')
    return q


def _member_line(out: str, esc_id: str) -> str:
    return next(line for line in out.splitlines() if line.strip().startswith(f'member {esc_id} '))


class TestMemberLabels:
    def test_each_member_is_labelled_from_duplicate_of_on_itself_or_its_cascade_parent(self, queue, capsys):
        assert _load_sweep().main([str(queue)]) == 0
        out = capsys.readouterr().out

        assert '[DEDUP-SURVIVOR]' in _member_line(out, 'esc-50-2')
        assert '[DEDUP-SURVIVOR]' in _member_line(out, 'esc-50-3')
        assert '[RULED]' in _member_line(out, 'esc-50-4')
        assert '[UNKNOWN]' in _member_line(out, 'esc-50-5')

    def test_the_summary_still_counts_the_pending_l2_with_terminal_members(self, queue, capsys):
        _load_sweep().main([str(queue)])
        out = capsys.readouterr().out

        assert f'== {queue}: 1 pending L2s with members, 1 with terminal members' in out
        assert '== total: 1 pending L2(s) with terminal members across 1 queue(s)' in out


class TestMemberLookup:
    def test_a_pending_member_is_not_reported(self, queue, capsys):
        write_escalation(queue, 'esc-50-6', status='pending')
        write_escalation(queue, 'esc-50-1', level=2, members=['esc-50-6'])

        _load_sweep().main([str(queue)])
        out = capsys.readouterr().out

        assert 'member esc-50-6 ' not in out
        assert f'== {queue}: 1 pending L2s with members, 0 with terminal members' in out

    def test_a_member_in_both_root_and_archive_is_reported_once_from_the_root_copy(self, queue, capsys):
        write_escalation(queue, 'esc-50-1', level=2, members=['esc-50-7'])
        write_escalation(queue, 'esc-50-7', subdir=ARCHIVE, status='dismissed', duplicate_of='esc-50-1',
                         resolution='archive copy')
        write_escalation(queue, 'esc-50-7', status='resolved', resolution='root copy')

        _load_sweep().main([str(queue)])
        lines = [line for line in capsys.readouterr().out.splitlines()
                 if line.strip().startswith('member esc-50-7 ')]

        assert len(lines) == 1
        assert '[RULED]' in lines[0] and 'root copy' in lines[0]

    @pytest.mark.parametrize('present', [False, True], ids=['missing', 'corrupt'])
    def test_an_unreadable_member_is_reported_unknown(self, queue, capsys, present):
        write_escalation(queue, 'esc-50-1', level=2, members=['esc-50-8'])
        if present:
            (queue / ARCHIVE / 'esc-50-8.json').write_text('{not json')

        _load_sweep().main([str(queue)])
        line = _member_line(capsys.readouterr().out, 'esc-50-8')

        assert '[UNKNOWN]' in line and 'not readable' in line
