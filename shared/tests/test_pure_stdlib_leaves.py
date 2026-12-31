"""Per-module purity guard: designated leaves import no third-party package.

THE CONTRACT. The names in ``PURE_STDLIB_LEAVES`` are a DELIBERATE list, not
an observation. Each names a ``shared.<leaf>`` module whose *transitive
module-level* import closure is stdlib-only, and importing it must never pull
a third-party package into ``sys.modules``. Adding a third-party import to one
of these modules is allowed — but it requires REMOVING that module from this
list in the SAME change, so the loss of purity is a visible, reviewed edit
rather than a silent regression.

WHY IT REGRESSED BEFORE. Python executes a package's ``__init__.py`` before any
submodule import, so while ``shared/__init__.py`` eagerly re-exported from
``config_models``/``usage_gate``/``cli_invoke``/``async_sqlite_base``, every
one of these leaves dragged in pydantic, yaml, aiosqlite, dotenv and aiohttp —
18 third-party top-level packages — no matter how pure the leaf itself was.
``shared/__init__.py`` is now a PEP 562 lazy package, guarded against
re-coupling from two directions: ``test_bare_package_import_binds_no_
submodules`` measures the property in a fresh interpreter (unevadable, but
names no line) and ``test_init_has_no_runtime_submodule_imports`` scans the
AST (names the offending line, but only sees what it can parse).

DESIGN.
  - Pure stdlib (``ast``, ``json``, ``subprocess``) — no third-party deps.
  - ``run_python_child`` is the single home of the child-runner invariant;
    ``test_lazy_public_api.py`` imports it rather than keeping a second copy.
  - The leakage check runs in a SUBPROCESS: ``sys.modules`` is process-global
    and pytest has already imported pydantic/aiosqlite/yaml/dotenv by
    collection time, so an in-process assertion is impossible. A before/after
    diff of ``sys.modules`` is immune to whatever the harness preloaded (only
    NEWLY added modules count) and needs no hand-maintained blocklist, so it
    catches a future dependency nobody remembered to list.
  - ``sys.stdlib_module_names`` supplies the exact stdlib set (it includes
    private stdlib modules like ``_abc``), so no underscore heuristic is
    needed. A pydantic-injected ``cython_runtime`` is correctly flagged.
  - One child, ``leading_pure_leaves``, vouches for every leaf before the first
    impure one. It drops each loaded ``shared`` module between leaves, so each
    leaf is imported with no other ``shared`` module loaded, and one that cannot
    be, because of an import cycle, is still caught. Stdlib modules stay loaded,
    so a leaf that uses a stdlib submodule it never imports is NOT caught once
    an earlier leaf has imported that submodule. The child stops at the first
    leaf that leaks or fails to import: what that leaf loaded stays loaded, and
    would hide the same leak in a later one.
  - Parametrized per leaf, so a regression names the offending module rather
    than failing the package as a whole. A leaf that child did not vouch for is
    measured in a child of its own. A leaf that breaks the shared child itself,
    by printing, exiting or hanging at import, leaves every leaf unvouched for,
    so its own case still names it.

References:
  - shared/tests/test_verify_admission.py:188 (``python -c`` child pattern)
  - tests/repo_guards/silent_fallthrough_scan.py (stdlib AST scanner + contract)
"""

from __future__ import annotations

import ast
import json
import os
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest

pytestmark = pytest.mark.medium

# Same src-root expression as shared/tests/conftest.py and
# test_public_api.py:255 — read the LOCAL tree, never an installed copy.
_SRC = Path(__file__).resolve().parent.parent / 'src'

#: Modules whose transitive module-level import closure is stdlib-only.
#: See the module docstring: this list is a contract, not a snapshot.
PURE_STDLIB_LEAVES = (
    'agent_result',
    'agentic_turns',
    'asyncio_tasks',
    'backends',
    'branch_names',
    'cgroup_slice',
    'cgroup_stats',
    'chain_telemetry',
    'claude_executable',
    'cli_boundary',
    'config_dir',
    'durability',
    'escalation_layout',
    'eval_lane',
    'fleet_coordination',
    'git_async',
    'governed_exceptions',
    'host_half',
    'invocation_attempts',
    'junit_cases',
    'locking',
    'mcp_envelope',
    'mcp_idempotency',
    'merge_subject',
    'neutral_cwd',
    'pidfd',
    'plan_deviation',
    'proc_group',
    'proc_liveness',
    'process_cost',
    'process_identity',
    'project_id',
    'project_layout',
    'psi',
    'pytest_mark_grammar',
    'python_env',
    'quality_series',
    'quality_series.cli',
    'quality_series.git_lines',
    'quality_series.landings',
    'quality_series.rows',
    'quality_series.stats',
    'quality_series.summary',
    'ratchet',
    'reify_checkout',
    'route_rejection',
    'runs_read',
    'runs_read.events',
    'runs_read.fixture',
    'runs_read.flake',
    'runs_read.markers',
    'runs_read.quality',
    'runs_read.query',
    'runs_read.scheduler',
    'runs_read.task_results',
    'safe_io',
    'sandbox',
    'sandbox.backends',
    'sandbox.bwrap',
    'sandbox.landlock',
    'sandbox.landlock_exec',
    'secret_env',
    'secret_redaction',
    'session',
    'session.decisions',
    'session.fleet_files',
    'session.identity',
    'session.leases',
    'session.liveness',
    'session.reaper',
    'session.records',
    'session.windows',
    'spawned_from',
    'sqlite_durability',
    'streak',
    'task_claimant',
    'task_created_at',
    'task_fields',
    'task_metadata_wire',
    'task_statuses',
    'task_store_schema',
    'task_text_fingerprint',
    'task_timestamp',
    'task_transitions',
    'tasks_db_readonly',
    'testing_ceiling_anchors',
    'testing_code_writer_contract',
    'testing_fake_claude',
    'testing_fake_clock',
    'testing_fsync',
    'testing_held_loop_clock',
    'testing_mcp_stub',
    'testing_own_time',
    'testing_repo_wide_tests',
    'testing_sandbox',
    'testing_sockets',
    'testing_streams',
    'testing_timeout_headroom',
    'testing_timeout_markers',
    'testing_virtual_clock',
    'timestamps',
    'train_merged',
    'transcript',
    'transcript_archive',
    'transcript_fields',
    'verify_admission',
    'verify_scope_tag',
    'wait_ledger',
    'watchdog_bounds',
    'whole_tree_guard_family',
    'write_queue_statuses',
)

# The head of both child programs below: snapshot sys.modules, import a target,
# return the top-level names that appeared and are neither stdlib nor `shared`.
_THIRD_PARTY_ADDED_BY_SRC = """
import importlib
import json
import sys


def third_party_added_by(target):
    before = set(sys.modules)
    importlib.import_module(target)
    added = {name.split('.')[0] for name in set(sys.modules) - before}
    return sorted(added - set(sys.stdlib_module_names) - {'shared'})


"""

# Child program: report what importing argv[1] adds, as JSON.
_CHILD_SRC = _THIRD_PARTY_ADDED_BY_SRC + """
print(json.dumps(third_party_added_by(sys.argv[1])))
"""

# Child program: import each of argv[1:] with no `shared` module loaded, and
# report, as JSON, those before the first that adds a third-party name or fails.
_LEADING_PURE_CHILD_SRC = _THIRD_PARTY_ADDED_BY_SRC + """
pure = []
for target in sys.argv[1:]:
    for name in [name for name in sys.modules if name.split('.')[0] == 'shared']:
        del sys.modules[name]
    try:
        if third_party_added_by(target):
            break
    except BaseException:
        break
    pure.append(target)
print(json.dumps(pure))
"""

# Child program: import `shared` and report which `shared.<submodule>` modules it
# loaded as a side effect. This MEASURES the property the AST guard below can
# only approximate syntactically, so it holds regardless of how an eager import
# is spelled (nested in try/if/with, or triggered by a module-level call).
_BOUND_SUBMODULES_CHILD_SRC = """
import json
import sys

import shared  # the ONLY import: this measures its side effects

print(json.dumps(sorted(n for n in sys.modules if n.startswith('shared.'))))
"""


def run_python_child(src: str, *argv: str) -> Any:
    """Run ``src`` in a fresh interpreter against the LOCAL src tree; parse its JSON.

    THE SINGLE HOME of the child-runner invariant. ``test_lazy_public_api.py``
    imports this rather than keeping a second copy (bare-module import — the
    tests dir is on ``sys.path`` via conftest, the same shape as
    ``test_usage_gate.py``'s ``from test_config_dir import ...``). It lives in a
    test module rather than a helper module of its own only because task 3896's
    lock charter covers these test files and not a new one.

    The PYTHONPATH prepend is load-bearing, not boilerplate: a bare
    ``python -c 'import shared'`` inside a task worktree resolves to the MAIN
    checkout's installed editable copy, so every assertion built on this runner
    would silently measure the wrong tree.
    """
    env = {
        **os.environ,
        'PYTHONPATH': f'{_SRC}{os.pathsep}' + os.environ.get('PYTHONPATH', ''),
    }
    proc = subprocess.run(
        [sys.executable, '-c', src, *argv],
        capture_output=True,
        text=True,
        env=env,
        timeout=60,
    )
    assert proc.returncode == 0, (
        f'child exited {proc.returncode} (argv={list(argv)})\n'
        f'--- stdout ---\n{proc.stdout}\n--- stderr ---\n{proc.stderr}'
    )
    return json.loads(proc.stdout)


def _third_party_after_import(target: str) -> list[str]:
    """Return the third-party top-level packages ``import <target>`` pulls in."""
    return run_python_child(_CHILD_SRC, target)


def leading_pure_leaves(leaves: Sequence[str]) -> list[str]:
    """The *leaves*, in order, that one fresh interpreter proves pure, up to the first that is not.

    None of them when that interpreter dies, hangs or garbles its report.
    """
    try:
        pure = run_python_child(_LEADING_PURE_CHILD_SRC, *(f'shared.{leaf}' for leaf in leaves))
    except (AssertionError, subprocess.TimeoutExpired, json.JSONDecodeError):
        return []
    return [target.removeprefix('shared.') for target in pure]


@pytest.fixture(scope='module')
def leaves_vouched_for() -> frozenset[str]:
    return frozenset(leading_pure_leaves(PURE_STDLIB_LEAVES))


@pytest.mark.parametrize(('leaves', 'vouched_for'), [
    pytest.param(['locking', 'psi'], ['locking', 'psi'], id='all-pure'),
    pytest.param(['locking', 'config_models', 'psi'], ['locking'], id='stops-at-a-leak'),
    pytest.param(['locking', 'no_such_leaf', 'psi'], ['locking'], id='stops-at-a-failed-import'),
])
def test_one_interpreter_vouches_for_the_leaves_before_the_first_impure_one(leaves, vouched_for):
    """``config_models`` imports pydantic, which stays loaded, so nothing after it is vouched for."""
    assert leading_pure_leaves(leaves) == vouched_for


@pytest.mark.parametrize('import_time_code', [
    pytest.param('print("hello")', id='prints'),
    pytest.param('import os; os._exit(0)', id='exits-clean'),
    pytest.param('import os; os._exit(3)', id='exits-nonzero'),
])
def test_no_leaf_is_vouched_for_when_one_breaks_the_shared_interpreter(import_time_code, tmp_path, monkeypatch):
    """Raising here would fail every leaf's case at setup and name none of them."""
    package = tmp_path / 'shared'
    package.mkdir()
    for name, source in {'__init__': '', 'quiet': '', 'breaks_the_child': import_time_code}.items():
        (package / f'{name}.py').write_text(source, encoding='utf-8')
    monkeypatch.setattr(sys.modules[__name__], '_SRC', tmp_path)

    assert leading_pure_leaves(['quiet']) == ['quiet']
    assert leading_pure_leaves(['quiet', 'breaks_the_child']) == []


@pytest.mark.parametrize('leaf', PURE_STDLIB_LEAVES)
def test_leaf_imports_without_third_party(leaf, leaves_vouched_for):
    """`import shared.<leaf>` must load zero third-party packages."""
    if leaf in leaves_vouched_for:
        return
    leaked = _third_party_after_import(f'shared.{leaf}')
    assert leaked == [], (
        f'shared.{leaf} is designated a pure-stdlib leaf but importing it '
        f'loaded {len(leaked)} third-party package(s): {", ".join(leaked)}.\n'
        f'Either drop the new dependency, or remove {leaf!r} from '
        f'PURE_STDLIB_LEAVES in this file as part of the same change.'
    )


def test_bare_package_import_loads_no_third_party():
    """`import shared` itself must stay inert — it is what coupled the leaves."""
    leaked = _third_party_after_import('shared')
    assert leaked == [], (
        f'`import shared` loaded {len(leaked)} third-party package(s): '
        f'{", ".join(leaked)}.\nshared/__init__.py must stay lazy (PEP 562); '
        f'anything it imports eagerly is paid by EVERY shared.* consumer.'
    )


def test_bare_package_import_binds_no_submodules():
    """`import shared` must load no `shared.<submodule>` at all.

    The behavioural half of the re-coupling guard, and the stronger half: it
    measures the actual property rather than inspecting syntax, so it holds
    however an eager import is spelled — nested in ``try:``/``if:``/``with:``,
    or triggered indirectly by a module-level call the AST scan cannot follow.
    Re-importing a *pure* leaf eagerly leaks no third-party package, so
    ``test_bare_package_import_loads_no_third_party`` would stay green while
    the coupling silently returned; this is what catches that.
    """
    bound = run_python_child(_BOUND_SUBMODULES_CHILD_SRC)
    assert bound == [], (
        f'`import shared` eagerly loaded {len(bound)} submodule(s): '
        f'{", ".join(bound)}.\nshared/__init__.py must stay lazy (PEP 562) — '
        'every one of these runs on EVERY `import shared.<anything>`. Resolve '
        'them in __getattr__ instead.'
    )


def _is_type_checking_test(test: ast.expr) -> bool:
    """True for `TYPE_CHECKING` / `typing.TYPE_CHECKING`, and nothing else.

    `if not TYPE_CHECKING:` is an ``ast.UnaryOp`` and deliberately does NOT
    match: its body executes at import time, which is exactly the evasion this
    guard exists to catch.
    """
    if isinstance(test, ast.Name):
        return test.id == 'TYPE_CHECKING'
    if isinstance(test, ast.Attribute):
        return test.attr == 'TYPE_CHECKING'
    return False


def _import_time_unreachable_ids(tree: ast.Module) -> set[int]:
    """ids of the AST nodes that cannot execute when the module is imported.

    Two families, and only these two:

      - the ``body`` of an ``if TYPE_CHECKING:`` — False at runtime, so those
        imports exist purely for pyright/ruff. The ``orelse`` is NOT excluded:
        an ``else:`` branch does run.
      - the body of a ``def``/``async def`` — a deferred import inside
        ``__getattr__`` is the lazy pattern this guard exists to encourage.
        Class bodies are deliberately NOT excluded: they execute at import time.

    Everything else — including a ``try:``, ``if:``, or ``with:`` block at
    module level — stays in scope, so one level of indentation no longer hides
    a re-coupling regression.
    """
    unreachable: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) or (
            isinstance(node, ast.If) and _is_type_checking_test(node.test)
        ):
            # `.body` only — never `.orelse`, and never the `if` test itself.
            for statement in node.body:
                unreachable.update(id(n) for n in ast.walk(statement))
    return unreachable


def test_init_has_no_runtime_submodule_imports():
    """shared/__init__.py must import no `shared.*` submodule at import time.

    Walks the WHOLE tree, excluding only what cannot run at import time (see
    ``_import_time_unreachable_ids``). Scanning just ``tree.body`` would let any
    nesting through — ``try: from shared.locking import ...``, ``if not
    TYPE_CHECKING: ...``, ``if sys.version_info >= (3, 12): ...`` — since each
    is an ``ast.Try``/``ast.If`` node that is itself neither ``ast.Import`` nor
    ``ast.ImportFrom``.

    This is the syntactic half of the guard; ``test_bare_package_import_binds_
    no_submodules`` above is the behavioural half. Both are kept: the runtime
    check is impossible to evade, this one names the offending line.
    """
    init_path = _SRC / 'shared' / '__init__.py'
    tree = ast.parse(init_path.read_text(), filename=str(init_path))
    unreachable = _import_time_unreachable_ids(tree)

    offenders: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if id(node) in unreachable:
            continue
        if isinstance(node, ast.Import):
            offenders += [
                (node.lineno, f'line {node.lineno}: import {a.name}')
                for a in node.names
                if a.name.split('.')[0] == 'shared'
            ]
        # level > 0 is a relative import (`from . import locking`), which names
        # a shared.* submodule just as surely as an absolute one.
        elif isinstance(node, ast.ImportFrom) and (
            node.level > 0 or (node.module or '').split('.')[0] == 'shared'
        ):
            dots = '.' * node.level
            offenders.append(
                (
                    node.lineno,
                    f'line {node.lineno}: from {dots}{node.module or ""} import '
                    + ', '.join(a.name for a in node.names),
                )
            )

    # ast.walk is breadth-first, so sort back into source order for the message.
    rendered = [text for _, text in sorted(offenders)]
    assert rendered == [], (
        'shared/__init__.py imports shared.* submodule(s) at import time:\n  '
        + '\n  '.join(rendered)
        + '\nThese run on EVERY `import shared.<anything>`. Move them under '
        '`if TYPE_CHECKING:` and resolve them lazily in __getattr__.'
    )


def _leaf_source(leaf: str) -> Path:
    """The file defining ``shared.<leaf>``: a dotted leaf is a subpackage module, a package its __init__."""
    module = _SRC.joinpath('shared', *leaf.split('.'))
    return module / '__init__.py' if module.is_dir() else module.with_suffix('.py')


def test_designated_leaves_exist():
    """Every name in PURE_STDLIB_LEAVES names a real module (rename hygiene)."""
    missing = [leaf for leaf in PURE_STDLIB_LEAVES if not _leaf_source(leaf).is_file()]
    assert missing == [], (
        f'PURE_STDLIB_LEAVES names module(s) that do not exist: {missing}.\n'
        'Update the list when a module is renamed or removed.'
    )
