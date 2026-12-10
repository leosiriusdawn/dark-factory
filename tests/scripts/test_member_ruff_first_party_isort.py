"""Every workspace member's ruff classes its OWN not-yet-written modules first-party.

Task 13522. ruff's isort decides first-party by finding a module ON DISK under
the member's ``src`` roots. A TDD RED test that imports a module the GREEN step
has yet to write therefore got that import classed third-party, and I001 asked
for it to be merged into the ``import pytest`` block. The correct grouping was
flagged and the wrong one passed, so every RED commit needed a hand-applied
override of a gate, re-explained in a long cluster of memory entries. Measured
at base ``ce8c8587a0`` with ruff 0.15.9: probe (a) below reported I001 in all
eight members, and probe (b) was clean in all eight.

The fix is ``[tool.ruff.lint.isort].known-first-party`` naming the member's own
package. Siblings (``shared``, ``escalation`` ... imported from another member)
are deliberately left out: they are third-party by today's convention, and
listing them would re-sort existing import blocks across the repo.

A DISCRIMINATING PAIR, NOT A TOML READ. Probe (a), the first-party grouping,
must raise no I001. Alone it passes vacuously if isort is not selected for a
member, so probe (b), the same import merged into the third-party block, must
raise I001: that only happens when ruff really classes the module first-party.
Both are fed on stdin with ``--stdin-filename`` (``ruff_probe.py``), so ruff
resolves the member's own config and nothing is written to disk.

THE EXPECTED PACKAGE COMES FROM WHAT THE MEMBER SHIPS,
``[tool.hatch.build.targets.wheel].packages``, never from the isort list under
test, so a misspelt or stale ``known-first-party`` fails here. Members come
from ``[tool.uv.workspace].members`` (``pytest_config_discovery.py``), so a new
member is swept with no edit.

Placement and marks follow ``test_nonmember_ruff_config.py``: in tests/scripts/
so merge full-verify runs it, and never skipping when ruff is unavailable.
"""
from __future__ import annotations

import pathlib
import tomllib

import pytest
from pytest_config_discovery import workspace_members
from ruff_probe import resolved_rule_codes

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

REPO_ROOT = pathlib.Path(__file__).parents[2]

ABSENT_MODULE = '_ruff_first_party_probe_absent'

PROBE_BASENAME = '_ruff_first_party_probe.py'

FIRST_PARTY_GROUPED = (
    'import pytest\n'
    '\n'
    'from {package}.{absent} import probe\n'
    '\n'
    'print(pytest, probe)\n'
)

THIRD_PARTY_GROUPED = (
    'import pytest\n'
    'from {package}.{absent} import probe\n'
    '\n'
    'print(pytest, probe)\n'
)

_HATCH_PACKAGES_KEY = '[tool.hatch.build.targets.wheel].packages'


def _shipped_packages(member: str) -> list[str]:
    data = tomllib.loads((REPO_ROOT / member / 'pyproject.toml').read_text(encoding='utf-8'))
    wheel = data.get('tool', {}).get('hatch', {}).get('build', {}).get('targets', {}).get('wheel', {})
    entries = wheel.get('packages', [])
    assert entries, (
        f'workspace member {member!r} declares no {_HATCH_PACKAGES_KEY} in '
        f'{member}/pyproject.toml, so this guard cannot tell which package the member '
        'ships and would check nothing for it. Declare the shipped package there.'
    )
    return [pathlib.PurePosixPath(entry).name for entry in entries]


def _member_packages() -> list[tuple[str, str]]:
    pairs = [
        (member, package)
        for member in workspace_members(REPO_ROOT)
        for package in _shipped_packages(member)
    ]
    assert pairs, (
        'no (workspace member, shipped package) pair was derived, so every probe '
        'below would pass vacuously.'
    )
    return pairs


_MEMBER_PACKAGES = _member_packages()


@pytest.mark.parametrize(
    ('member', 'package'), _MEMBER_PACKAGES, ids=[member for member, _ in _MEMBER_PACKAGES],
)
def test_a_not_yet_written_own_module_sorts_first_party(member: str, package: str) -> None:
    absent = REPO_ROOT / member / 'src' / package / ABSENT_MODULE
    assert not absent.with_suffix('.py').exists() and not absent.exists(), (
        f'{absent} exists, so the probe no longer imports a not-yet-written module and '
        f'cannot show how ruff classes one. Remove it or rename ABSENT_MODULE.'
    )
    probe_path = f'{member}/tests/{PROBE_BASENAME}'

    first_party = resolved_rule_codes(
        FIRST_PARTY_GROUPED.format(package=package, absent=ABSENT_MODULE), probe_path,
    )
    assert 'I001' not in first_party, (
        f'In member {member!r}, ruff flagged I001 on `from {package}.{ABSENT_MODULE} import '
        'probe` grouped as first-party. ruff classed the not-yet-written module third-party, '
        f'because [tool.ruff.lint.isort].known-first-party in {member}/pyproject.toml does '
        f'not list {package!r}, and a TDD RED test importing a module its GREEN step will '
        f'write gets the correct grouping flagged. Fix: declare known-first-party = '
        f'["{package}"] there.'
    )

    third_party = resolved_rule_codes(
        THIRD_PARTY_GROUPED.format(package=package, absent=ABSENT_MODULE), probe_path,
    )
    assert 'I001' in third_party, (
        f'In member {member!r}, ruff accepted `from {package}.{ABSENT_MODULE} import probe` '
        'merged into the third-party `import pytest` block. So either ruff is not classing '
        f'{package!r} first-party, or isort ("I") is not selected for the member, and the '
        'first-party probe above passed vacuously.'
    )
