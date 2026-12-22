"""The committed dark-factory-orchestrator.yaml runs scripts/cost_class_cadence.py as the
'cost-class-cadence' offline-lane entry, with arguments the cadence's own parser accepts.

It reads the committed config, so it is a whole-tree guard: a config diff can break it
without touching anything it imports."""
from __future__ import annotations

import shlex
from pathlib import Path

import cost_class_cadence as cadence
import pytest
import yaml

pytestmark = pytest.mark.whole_tree_guard

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = 'scripts/cost_class_cadence.py'


@pytest.fixture
def entry() -> dict:
    config = yaml.safe_load((REPO_ROOT / 'dark-factory-orchestrator.yaml').read_text(encoding='utf-8'))
    [entry] = [lane for lane in config['git']['offline_lane_commands'] if lane['name'] == 'cost-class-cadence']
    return entry


def test_the_entry_is_enabled_and_runs_the_cadence_from_the_tree_root(entry):
    assert entry.get('enabled', True) is True
    assert entry['cwd'] == '.'
    assert SCRIPT in shlex.split(entry['command'])


def test_the_entrys_arguments_parse_with_the_cadences_own_parser(entry):
    words = shlex.split(entry['command'])
    args = cadence.argument_parser().parse_args(words[words.index(SCRIPT) + 1:])
    assert args.every_days == 7
    assert (REPO_ROOT / entry['cwd'] / args.config).is_file()
