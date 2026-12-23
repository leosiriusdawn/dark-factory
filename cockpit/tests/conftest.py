"""pytest configuration for the cockpit suite — tests-dir import path, git isolation and the Hypothesis settings profile.

This subproject has no git-invoking test today.  It is wired anyway: task 3355
exists to close a defect CLASS, not today's instances, and the anti-drift guard
(``tests/scripts/test_basetemp_git_isolation.py``) requires uniform coverage
precisely so the first git-touching test added here inherits the defence instead
of having to remember it.

``cockpit/tests/smoke/conftest.py`` needs no wiring of its own: pytest loads
conftests hierarchically, so the smoke suite inherits everything below.

The cockpit depends on ``shared`` only, yet the workspace venv installs
orchestrator for other members, so a meta-path finder makes ``import
orchestrator`` raise for the whole suite (B8); every cockpit test is then
evidence of the contract, and ``test_cockpit_depends_on_shared_only.py``
proves the blocker is live.
"""
import importlib.abc
import sys
from pathlib import Path

import pytest
from hypothesis import settings

# Sibling helpers (`_cockpit_*.py`) import by bare name; enforced by
# tests/scripts/test_pytest_workspace_collection.py::_SUBPROJECTS_WITH_CONFTEST.
if str(_TESTS_DIR := Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(_TESTS_DIR))

# Suite-wide git isolation (task 3355, incident esc-3072-3).  The verify lane
# runs `cd cockpit && uv run pytest tests/`, which makes rootdir the SUBPROJECT —
# the repo-root conftest.py is never loaded, so each test-root conftest wires the
# defence itself.  APPEND the repo root, never insert(0, ...): at sys.path[0] it
# would make the subproject directories resolve as namespace packages pointing at
# the project folder instead of src/<pkg>/.
if str(REPO_ROOT := Path(__file__).resolve().parents[2]) not in sys.path:
    sys.path.append(str(REPO_ROOT))

from df_pytest_cost_class import arm_cost_class_enforcement
from df_pytest_isolation import (
    arm_leaked_drain_process_guard,
    arm_test_root_isolation,
    reject_unsafe_basetemp,
)
from df_pytest_stable_ids import arm_stable_node_id_guard
from df_test_environment import arm_test_environment
from df_verify_cache_plugin import arm_verify_cache_plugin
from shared.pytest_fake_clock import fake_clock as fake_clock
from shared.pytest_secret_env import scrub_secret_env as scrub_secret_env
from shared.pytest_timeout_delivery import arm_timeout_delivery


class _OrchestratorBlocker(importlib.abc.MetaPathFinder):
    """Refuse ``orchestrator`` and its submodules: the cockpit depends on ``shared`` only."""

    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'orchestrator' or fullname.startswith('orchestrator.'):
            raise ImportError(
                f'{fullname}: cockpit depends on shared only (cockpit/pyproject.toml; '
                'plans/review-all-s19-package-layering-and-private-seams-prd.md B8)',
                name=fullname,
            )
        return None


if 'orchestrator' in sys.modules:
    raise pytest.UsageError(
        'orchestrator was imported before cockpit/tests/conftest.py could block it '
        '(a plugin or one of the imports above pulled it in); '
        'the cockpit depends on shared only (B8), so this suite cannot prove it'
    )
sys.meta_path.insert(0, _OrchestratorBlocker())


def pytest_configure(config):
    """Refuse a --basetemp aimed inside a live task worktree (esc-3072-3); arm the suite-wide defences."""
    reject_unsafe_basetemp(config)
    arm_test_root_isolation(config)
    arm_cost_class_enforcement(config)
    arm_stable_node_id_guard(config)
    arm_verify_cache_plugin(config)
    arm_test_environment(config)
    arm_leaked_drain_process_guard(config)
    arm_timeout_delivery(config)


# The stock 200ms deadline measures host load, not these pure-arithmetic properties (esc-5449-2).
settings.register_profile("cockpit", deadline=None)
settings.load_profile("cockpit")
