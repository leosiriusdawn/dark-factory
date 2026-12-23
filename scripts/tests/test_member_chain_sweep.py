"""Tests for scripts/member-chain-sweep.py — members labelled by sitting.gates.classify_member (task 6770)."""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType

import pytest
from escalation.models import Escalation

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


def _write(queue: Path, esc_id: str, *, subdir: str = '', **fields) -> None:
    fields.setdefault('task_id', esc_id.split('-')[1])
    fields.setdefault('agent_role', 'escalation-watcher-auto')
    fields.setdefault('severity', 'blocking')
    fields.setdefault('category', 'design_concern')
    fields.setdefault('summary', f'summary of {esc_id}')
    fields.setdefault('level', 1)
    target = queue / subdir if subdir else queue
    target.mkdir(parents=True, exist_ok=True)
    (target / f'{esc_id}.json').write_text(Escalation(id=esc_id, **fields).to_json())


@pytest.fixture
def queue(tmp_path) -> Path:
    q = tmp_path / 'escalations'
    _write(q, 'esc-50-1', level=2, members=['esc-50-2', 'esc-50-3', 'esc-50-4', 'esc-50-5'])
    _write(q, 'esc-50-2', subdir=ARCHIVE, status='dismissed', duplicate_of='esc-50-1', resolution='folded')
    _write(q, 'esc-50-3', subdir=ARCHIVE, status='dismissed', cascade_parent_id='esc-50-9', resolution='cascade')
    _write(q, 'esc-50-9', subdir=ARCHIVE, level=2, status='dismissed', duplicate_of='esc-50-1',
           resolution='duplicate')
    _write(q, 'esc-50-4', subdir=ARCHIVE, status='resolved',
           resolution='DUPLICATE of esc-50-1 (survivor, stays open)')
    _write(q, 'esc-50-5', subdir=ARCHIVE, status='dismissed', cascade_parent_id='esc-50-8', resolution='cascade')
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
