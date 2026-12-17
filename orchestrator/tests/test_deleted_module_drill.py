"""The deleted-module drill: no running orchestrator imports first-party code from disk (task 7098).

The drill simulates deleting from the checkout every first-party module the
process has not loaded, then runs each import a loaded module makes inside a
function. It runs in a FRESH interpreter: this pytest process's ``sys.modules``
is polluted by sibling tests, the same reason as test_chronic_flake_imports.py.
"""

import json
import os
import sys
from collections.abc import Sequence
from pathlib import Path

import pytest
from shared.testing_own_time import run_on_own_time

pytestmark = pytest.mark.medium

DRILL_PATH = Path(__file__).with_name('_deleted_module_drill.py')
#: The real-tree drill measured 27 s of wall clock at host loadavg ~120, an upper bound on its own time.
_DRILL_OWN_TIME_BUDGET_SECS = 120.0

_TOY_ROOTS = ('drilltoy',)
_TOY_ENTRY_SOURCE = '''\
from typing import TYPE_CHECKING

import drilltoy.eager


def uses_eager():
    from drilltoy.eager import X
    return X


def uses_lazy():
    from drilltoy.lazy import Y
    return Y


def uses_submodule_via_package():
    from drilltoy import lazysub
    return lazysub.Z


def uses_plain_import():
    import drilltoy.lazyplain
    return drilltoy.lazyplain.W


def uses_relative():
    from . import lazyrel
    return lazyrel.V


def annotated_only():
    if TYPE_CHECKING:
        from drilltoy.typeonly import T
'''


def _run_drill(entry: str, roots: Sequence[str] = (), *, extra_pythonpath: str | None = None) -> dict:
    env = dict(os.environ)
    if extra_pythonpath is not None:
        inherited = env.get('PYTHONPATH', '')
        env['PYTHONPATH'] = os.pathsep.join(p for p in (extra_pythonpath, inherited) if p)
    result = run_on_own_time(
        [sys.executable, str(DRILL_PATH), '--entry', entry, *(['--roots', *roots] if roots else [])],
        budget=_DRILL_OWN_TIME_BUDGET_SECS,
        env=env,
    )
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def _line_of(source: str, statement: str) -> int:
    lines = [n for n, text in enumerate(source.splitlines(), start=1) if text.strip() == statement]
    assert len(lines) == 1, (statement, lines)
    return lines[0]


@pytest.fixture
def toy_report(tmp_path: Path) -> dict:
    package = tmp_path / 'drilltoy'
    package.mkdir()
    (package / '__init__.py').write_text('')
    (package / 'eager.py').write_text('X = 1\n')
    (package / 'lazy.py').write_text('Y = 2\n')
    (package / 'lazysub.py').write_text('Z = 3\n')
    (package / 'lazyplain.py').write_text('W = 4\n')
    (package / 'lazyrel.py').write_text('V = 5\n')
    (package / 'entry.py').write_text(_TOY_ENTRY_SOURCE)
    return _run_drill('drilltoy.entry', _TOY_ROOTS, extra_pythonpath=str(tmp_path))


def test_drill_flags_a_deferred_import_of_a_module_the_entry_import_did_not_load(toy_report):
    violations = toy_report['violations']
    assert {(v['importer'], v['missing']) for v in violations} == {
        ('drilltoy.entry', 'drilltoy.lazy'),
        ('drilltoy.entry', 'drilltoy.lazysub'),
        ('drilltoy.entry', 'drilltoy.lazyplain'),
        ('drilltoy.entry', 'drilltoy.lazyrel'),
    }
    expected_lines = {
        'drilltoy.lazy': _line_of(_TOY_ENTRY_SOURCE, 'from drilltoy.lazy import Y'),
        'drilltoy.lazysub': _line_of(_TOY_ENTRY_SOURCE, 'from drilltoy import lazysub'),
        'drilltoy.lazyplain': _line_of(_TOY_ENTRY_SOURCE, 'import drilltoy.lazyplain'),
        'drilltoy.lazyrel': _line_of(_TOY_ENTRY_SOURCE, 'from . import lazyrel'),
    }
    assert {v['missing']: v['line'] for v in violations} == expected_lines


def test_drill_spares_resident_and_type_checking_only_imports(toy_report):
    assert toy_report['exercised'] == 5
    named = {v['missing'] for v in toy_report['violations']}
    assert not named & {'drilltoy.eager', 'drilltoy.typeonly'}


def test_no_running_orchestrator_imports_first_party_code_from_disk_after_startup():
    from orchestrator.deployed_sha import RUN_STARTUP_MODULE

    report = _run_drill(RUN_STARTUP_MODULE)
    assert report['exercised'] > 0
    found = [f"{v['importer']}:{v['line']} imports {v['missing']}" for v in report['violations']]
    assert found == [], (
        '\n'.join(found)
        + '\nHoist each import to module level, or make the startup import load the module.'
    )
