"""The layering guard of the usage gate's leaves (S20 ε; PRD B3, B17 and D10).

D10 moves three parts out of ``shared.usage_gate``: the account vocabulary
(``shared.account_state``), the probe (``shared.account_probe``) and the
per-scope cap overlay (``shared.scope_caps``).  Each leaf sits BELOW the gate:
importing one loads neither the gate, ``shared.cli_invoke`` nor a sibling leaf.

B17 governs the transitional re-export block in ``shared.usage_gate`` (D8):
every name in it resolves to its new home's identical object, and the files
still importing or patching a moved name through ``shared.usage_gate`` are
exactly the allow-lists below, each entry owned by the leaf that repoints it.
The lists only shrink; ο3 (task 9898) empties them and deletes the block.
"""

from __future__ import annotations

import ast
import functools
import sys
from pathlib import Path

import pytest
from _layering_scan import (
    OMICRON1,
    OMICRON2,
    OMICRON3,
    XI1,
    XI2,
    XI3,
    XI4,
    MovedNameUse,
    Owner,
    allowlist_failures,
    moved_name_uses,
    reexport_block_names,
    resolve,
    source_path,
    tracked_python_files,
)

from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT
from shared.testing_own_time import run_on_own_time

pytestmark = [
    pytest.mark.whole_tree_guard,
    pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT),
    pytest.mark.medium,
]

_REPO_ROOT = Path(__file__).resolve().parents[2]
OLD_MODULE = 'shared.usage_gate'

#: A fresh-interpreter import of a stdlib-only leaf costs well under a second
#: of CPU; bounded by the child's own time, as in test_cli_invoke_layering.py.
_PROBE_OWN_TIME_BUDGET_SECS = 60.0

_GATE_AND_ABOVE = ('shared.usage_gate', 'shared.cli_invoke')

#: Each leaf, and the modules importing it must leave unloaded.
LEAF_FORBIDDEN: dict[str, tuple[str, ...]] = {
    'shared.account_state': (*_GATE_AND_ABOVE, 'shared.account_probe', 'shared.scope_caps'),
    'shared.account_probe': (*_GATE_AND_ABOVE, 'shared.scope_caps'),
    'shared.scope_caps': (*_GATE_AND_ABOVE, 'shared.account_probe'),
}


@pytest.mark.parametrize(('leaf', 'forbidden'), sorted(LEAF_FORBIDDEN.items()))
def test_a_leaf_loads_neither_the_gate_nor_a_sibling(leaf: str, forbidden: tuple[str, ...]) -> None:
    probe = (
        f'import sys, {leaf}; '
        f'print(sorted(m for m in {forbidden!r} if m in sys.modules))'
    )
    completed = run_on_own_time([sys.executable, '-c', probe], budget=_PROBE_OWN_TIME_BUDGET_SECS)
    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == '[]', (
        f'importing {leaf} loads {completed.stdout.strip()}: it must sit below the usage gate'
    )


def test_pool_backends_have_one_definition() -> None:
    import shared.account_state as account_state
    import shared.cli_invoke as cli_invoke

    assert cli_invoke.ACCOUNT_POOL_BACKENDS is account_state.ACCOUNT_POOL_BACKENDS
    assert frozenset({'claude', 'pi'}) == account_state.ACCOUNT_POOL_BACKENDS


# ── B17: governed transitional re-exports (D8) ──────────────────────────────

#: Each name the re-export block in shared.usage_gate keeps importable, mapped
#: to the dotted path of the object it must be.
MOVED: dict[str, str] = {
    name: f'shared.account_state.{name}'
    for name in (
        'AccountPhase',
        '_LEGAL_TRANSITIONS',
        'IllegalTransitionError',
        'ProbeSpawnError',
        'ScopeCap',
        'AccountState',
        'AccountLease',
        'SessionBudgetExhausted',
        'PoolFrozen',
        'scope_for',
    )
}

#: The modules the block's redundant-alias imports come from.
HOME_MODULES = frozenset({'shared.account_state'})

#: Files still importing a moved name through shared.usage_gate, keyed by
#: repo-relative path.  Owners follow test_cli_invoke_layering.py's rule: the
#: leaf whose file list (plans/review-all-s20-cli-invocation-and-usage-gate-prd.md)
#: names the file, else its directory's leaf.
IMPORT_ALLOWLIST: dict[str, Owner] = {
    # shared tests (ξ1)
    'shared/tests/_usage_gate_test_helpers.py': XI1,
    'shared/tests/test_cap_retry.py': XI1,
    'shared/tests/test_cap_retry_cost_rows.py': XI1,
    'shared/tests/test_concurrency.py': XI1,
    'shared/tests/test_failover_integration.py': XI1,
    'shared/tests/test_invocation_outcome_boundary.py': XI1,
    'shared/tests/test_model_not_found.py': XI1,
    'shared/tests/test_park_free_invocation.py': XI1,
    'shared/tests/test_server_error.py': XI1,
    'shared/tests/test_usage_gate.py': XI1,
    'shared/tests/test_usage_gate_exhaustive.py': XI1,
    'shared/tests/test_usage_gate_park_visibility.py': XI1,
    'shared/tests/test_usage_gate_reserve.py': XI1,
    'shared/tests/test_usage_gate_scope.py': XI1,
    'shared/tests/test_usage_gate_scope_attribution.py': XI1,
    'shared/tests/test_usage_gate_scope_boundary.py': XI1,
    'shared/tests/test_usage_gate_scope_selection.py': XI1,
    'shared/tests/test_usage_gate_test_helpers.py': XI1,
    'shared/tests/test_usage_gate_try_lease.py': XI1,
    # fused-memory and scripts outside ο1 (ξ2)
    'fused-memory/src/fused_memory/middleware/curation_deferral.py': XI2,
    'fused-memory/tests/test_curation_deferral.py': XI2,
    'fused-memory/tests/test_curator_pool_deferral.py': XI2,
    'fused-memory/tests/test_pack_judge.py': XI2,
    'scripts/legibility/session_runner.py': XI2,
    'scripts/sitting/nightly_prepare.py': XI2,
    # orchestrator tests no wave-2 task holds (ξ3)
    'orchestrator/tests/_shadow_live_rig.py': XI3,
    'orchestrator/tests/test_scope_capacity_gate_integration.py': XI3,
    'orchestrator/tests/test_usage_gate.py': XI3,
    'orchestrator/tests/test_workflow_e2e.py': XI3,
    # orchestrator tests wave-2 tasks also hold (ξ4)
    'orchestrator/tests/test_block_disposition.py': XI4,
    'orchestrator/tests/test_reviewer_verdict_routing.py': XI4,
    # fused-memory files wave-2 tasks hold (ο1)
    'fused-memory/tests/test_ticket_parking.py': OMICRON1,
    # orchestrator production importers (ο2)
    'orchestrator/src/orchestrator/evals/shadow_cell_pricing.py': OMICRON2,
    'orchestrator/src/orchestrator/workflow.py': OMICRON2,
    'orchestrator/src/orchestrator/workflow_types.py': OMICRON2,
    # ο3, which deletes the block itself
    'orchestrator/tests/_orch_helpers.py': OMICRON3,
    'orchestrator/tests/test_invoke.py': OMICRON3,
    'orchestrator/tests/test_steward.py': OMICRON3,
}

#: Files still patching a moved name through shared.usage_gate.  None was
#: measured when the block landed; the test stays to catch a regression.
PATCH_ALLOWLIST: dict[str, Owner] = {}

_EXCLUDED = frozenset({
    'shared/src/shared/usage_gate.py',
    'shared/tests/test_usage_gate_layering.py',
    'shared/tests/test_layering_scan.py',  # the kit's fixtures name moved targets
})


@functools.cache
def _live_uses() -> tuple[MovedNameUse, ...]:
    """Every moved-name use in the tracked tree; computed once per session."""
    leaf = OLD_MODULE.rpartition('.')[2]
    uses: list[MovedNameUse] = []
    for path in tracked_python_files(_REPO_ROOT):
        if path in _EXCLUDED:
            continue
        source = (_REPO_ROOT / path).read_text(encoding='utf-8', errors='replace')
        if leaf not in source:
            continue
        uses.extend(moved_name_uses(path, source, old_module=OLD_MODULE, moved=MOVED))
    return tuple(uses)


def test_every_moved_name_is_its_homes_object() -> None:
    import shared.usage_gate as usage_gate

    block = reexport_block_names(source_path(OLD_MODULE).read_text(), HOME_MODULES, MOVED)
    assert block == set(MOVED), (
        'the re-export block in shared/src/shared/usage_gate.py and MOVED disagree'
    )
    not_identical = [
        f'shared.usage_gate.{name} is not {home}'
        for name, home in MOVED.items()
        if getattr(usage_gate, name) is not resolve(home)
    ]
    assert not not_identical, '\n'.join(not_identical)


def test_moved_name_importers_are_exactly_the_allowlist() -> None:
    uses = [u for u in _live_uses() if u.kind == 'import']
    failures = allowlist_failures(uses, IMPORT_ALLOWLIST, 'IMPORT_ALLOWLIST', old_module=OLD_MODULE)
    assert not failures, '\n'.join(failures)


def test_moved_name_patchers_are_exactly_the_allowlist() -> None:
    uses = [u for u in _live_uses() if u.kind == 'patch']
    failures = allowlist_failures(uses, PATCH_ALLOWLIST, 'PATCH_ALLOWLIST', old_module=OLD_MODULE)
    assert not failures, '\n'.join(failures)


def test_no_path_sits_under_two_owners() -> None:
    """A repeated key in an allow-list literal would silently drop one owner."""
    tree = ast.parse(Path(__file__).read_text())
    repeated: list[str] = []
    for node in tree.body:
        if (
            isinstance(node, ast.AnnAssign)
            and isinstance(node.target, ast.Name)
            and node.target.id in {'IMPORT_ALLOWLIST', 'PATCH_ALLOWLIST'}
            and isinstance(node.value, ast.Dict)
        ):
            keys = [
                k.value for k in node.value.keys
                if isinstance(k, ast.Constant) and isinstance(k.value, str)
            ]
            repeated += sorted({k for k in keys if keys.count(k) > 1})
    assert not repeated, f'paths listed twice: {repeated}'
