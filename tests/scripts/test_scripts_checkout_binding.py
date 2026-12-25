"""``scripts/_checkout.py`` binds the importing script's own checkout.

Contract: ``plans/review-all-s25-scripts-instruments-prd.md`` C1/D2/D3, B1 and
B2. Every binding probe runs a real interpreter with decoy member packages on
``PYTHONPATH`` outside the checkout. Most run a COPY of the module laid out as a
checkout under ``tmp_path``; the per-script probes run each script from this
checkout's own ``scripts/``. In-process, ``_checkout`` is imported only for
``workspace_members``, the one reader of a root's member list, which the
uniform-binding guard (B2) uses to learn which imports are member imports.
"""
from __future__ import annotations

import ast
import functools
import itertools
import json
import os
import posixpath
import shutil
import subprocess
import sys
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Final

import _checkout as _checkout
import pytest
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT
from source_measures import ImportStatement, import_statements_in_tree

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT), pytest.mark.medium]

REPO_ROOT = Path(__file__).resolve().parents[2]

_REAL_PYPROJECT = (REPO_ROOT / 'pyproject.toml').read_text(encoding='utf-8')
_STUB_MEMBERS: Mapping[str, str] = MappingProxyType({'shared': 'shared', 'sampler': 'sampler'})
_DECOY_PACKAGES = ('shared', 'sampler', 'fused_memory')
_DECOY = 'decoy'
_BIND = 'import _checkout as _checkout\n'
_PRINT_MEMBER_FILES = 'import sampler, shared\nprint(shared.__file__)\nprint(sampler.__file__)\n'


def _decoy(tmp_path: Path, packages: Iterable[str] = _DECOY_PACKAGES) -> Path:
    decoy = tmp_path / _DECOY
    for package in packages:
        (decoy / package).mkdir(parents=True)
        (decoy / package / '__init__.py').write_text('', encoding='utf-8')
    return decoy


def _layout(
    tmp_path: Path,
    *,
    pyproject: str | None = _REAL_PYPROJECT,
    scripts: tuple[str, ...] = ('_checkout.py',),
    member_pkgs: Mapping[str, str] = _STUB_MEMBERS,
) -> Path:
    checkout = tmp_path / 'checkout'
    (checkout / 'scripts').mkdir(parents=True)
    if pyproject is not None:
        (checkout / 'pyproject.toml').write_text(pyproject, encoding='utf-8')
    for name in scripts:
        shutil.copy2(REPO_ROOT / 'scripts' / name, checkout / 'scripts' / name)
    for member, package in member_pkgs.items():
        package_dir = checkout / member / 'src' / package
        package_dir.mkdir(parents=True)
        (package_dir / '__init__.py').write_text('', encoding='utf-8')
    _decoy(tmp_path)
    return checkout


def _env(decoy: Path, overrides: Mapping[str, str]) -> dict[str, str]:
    dropped = {'PYTHONPATH', 'PYTHONSAFEPATH', 'VIRTUAL_ENV'}
    env = {key: value for key, value in os.environ.items() if key not in dropped}
    env['PYTHONPATH'] = str(decoy)
    env['PYTHONNOUSERSITE'] = '1'
    env.update(overrides)
    return env


def _python(
    args: list[str],
    *,
    decoy: Path,
    cwd: Path | None = None,
    env: Mapping[str, str] = MappingProxyType({}),
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, '-s', *args],
        cwd=cwd,
        env=_env(decoy, env),
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )


def _run_probe(checkout: Path, source: str, *argv: str) -> subprocess.CompletedProcess[str]:
    probe = checkout / 'scripts' / 'probe.py'
    probe.write_text(source, encoding='utf-8')
    return _python([str(probe), *argv], decoy=checkout.parent / _DECOY)


def _lies_under(path: str, directory: Path) -> bool:
    return Path(path).resolve().is_relative_to(directory.resolve())


@pytest.mark.parametrize('bound', [True, False], ids=['bound', 'unbound-control'])
def test_binding_beats_a_decoy_the_environment_resolves(tmp_path: Path, bound: bool) -> None:
    checkout = _layout(tmp_path)
    proc = _run_probe(checkout, (_BIND if bound else '') + _PRINT_MEMBER_FILES)

    assert proc.returncode == 0, proc.stderr
    shared_file, sampler_file = proc.stdout.splitlines()
    if bound:
        assert _lies_under(shared_file, checkout / 'shared' / 'src'), shared_file
        assert _lies_under(sampler_file, checkout / 'sampler' / 'src'), sampler_file
    else:
        assert _lies_under(shared_file, tmp_path / _DECOY), shared_file
        assert _lies_under(sampler_file, tmp_path / _DECOY), sampler_file


_MEMBERS_ONE_WITHOUT_SRC = '[tool.uv.workspace]\nmembers = ["shared", "no-src", "sampler"]\n'


def test_member_src_is_the_declared_members_with_a_src_in_order_and_prefixes_sys_path(
    tmp_path: Path,
) -> None:
    checkout = _layout(tmp_path, pyproject=_MEMBERS_ONE_WITHOUT_SRC)
    proc = _run_probe(
        checkout,
        'import json, sys\n'
        + _BIND
        + 'member_src = [str(p) for p in _checkout.MEMBER_SRC]\n'
        "print(json.dumps({'root': str(_checkout.ROOT), 'member_src': member_src,"
        " 'prefix': sys.path[:len(member_src)]}))\n",
    )

    assert proc.returncode == 0, proc.stderr
    reported = json.loads(proc.stdout)
    root = checkout.resolve()
    assert reported['root'] == str(root)
    assert reported['member_src'] == [str(root / 'shared' / 'src'), str(root / 'sampler' / 'src')]
    assert reported['prefix'] == reported['member_src']


def test_reloading_the_binding_leaves_sys_path_unchanged(tmp_path: Path) -> None:
    checkout = _layout(tmp_path)
    proc = _run_probe(
        checkout,
        'import importlib, sys\n'
        + _BIND
        + 'before = list(sys.path)\n'
        'importlib.reload(_checkout)\n'
        'print(sys.path == before)\n',
    )

    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.strip() == 'True'


_UNBINDABLE_PYPROJECTS = {
    'absent': None,
    'invalid-toml': 'members = [',
    'no-workspace-table': '[project]\nname = "x"\n',
    'empty-members': '[tool.uv.workspace]\nmembers = []\n',
    'members-not-a-list': '[tool.uv.workspace]\nmembers = "shared"\n',
    'glob-member': '[tool.uv.workspace]\nmembers = ["pkgs/*", "shared"]\n',
    'non-string-member': '[tool.uv.workspace]\nmembers = ["shared", 1]\n',
    'empty-string-member': '[tool.uv.workspace]\nmembers = ["shared", ""]\n',
}

_REPORT_BINDING_FAILURE = (
    'import json, sys\n'
    'try:\n'
    '    import _checkout as _checkout\n'
    'except ImportError as exc:\n'
    "    print(json.dumps({'name': type(exc).__name__,"
    " 'runtime_error': isinstance(exc, RuntimeError), 'path': exc.path, 'message': str(exc)}))\n"
    '    sys.exit(3)\n'
)


@pytest.mark.parametrize(
    'pyproject', _UNBINDABLE_PYPROJECTS.values(), ids=_UNBINDABLE_PYPROJECTS.keys()
)
def test_an_unbindable_checkout_refuses_to_import(tmp_path: Path, pyproject: str | None) -> None:
    checkout = _layout(tmp_path, pyproject=pyproject)
    proc = _run_probe(checkout, _REPORT_BINDING_FAILURE)

    assert proc.returncode == 3, (proc.stdout, proc.stderr)
    reported = json.loads(proc.stdout)
    pyproject_path = str(checkout.resolve() / 'pyproject.toml')
    assert reported['name'] == 'CheckoutBindingError'
    assert reported['runtime_error'] is True
    assert reported['path'] == pyproject_path
    assert pyproject_path in reported['message']


_REPORT_WORKSPACE_MEMBERS = (
    'import json, sys\n'
    'from pathlib import Path\n'
    + _BIND
    + 'try:\n'
    '    members = _checkout.workspace_members(Path(sys.argv[1]))\n'
    'except _checkout.CheckoutBindingError as exc:\n'
    "    print(json.dumps({'refused': type(exc).__name__, 'path': exc.path,"
    " 'message': str(exc)}))\n"
    'else:\n'
    "    print(json.dumps({'members': list(members), 'is_tuple': type(members) is tuple}))\n"
)


def _read_members(tmp_path: Path, pyproject: str | None) -> tuple[Path, dict[str, object]]:
    checkout = _layout(tmp_path)
    other = tmp_path / 'other'
    other.mkdir()
    if pyproject is not None:
        (other / 'pyproject.toml').write_text(pyproject, encoding='utf-8')
    proc = _run_probe(checkout, _REPORT_WORKSPACE_MEMBERS, str(other))

    assert proc.returncode == 0, proc.stderr
    return other, json.loads(proc.stdout)


def test_workspace_members_reads_any_roots_declared_members_in_declared_order(
    tmp_path: Path,
) -> None:
    _, reported = _read_members(
        tmp_path, '[tool.uv.workspace]\nmembers = ["sampler", "no-src", "shared"]\n'
    )

    assert reported == {'members': ['sampler', 'no-src', 'shared'], 'is_tuple': True}


@pytest.mark.parametrize(
    'pyproject', _UNBINDABLE_PYPROJECTS.values(), ids=_UNBINDABLE_PYPROJECTS.keys()
)
def test_workspace_members_refuses_each_unbindable_member_list_naming_its_pyproject(
    tmp_path: Path, pyproject: str | None
) -> None:
    other, reported = _read_members(tmp_path, pyproject)

    pyproject_path = str(other / 'pyproject.toml')
    assert reported['refused'] == 'CheckoutBindingError'
    assert reported['path'] == pyproject_path
    assert pyproject_path in str(reported['message'])


def test_a_glob_refusal_names_only_the_glob_entries(tmp_path: Path) -> None:
    _, reported = _read_members(
        tmp_path, '[tool.uv.workspace]\nmembers = ["pkgs/*", "shared", "a?b"]\n'
    )

    assert "['pkgs/*', 'a?b']" in str(reported['message'])


_BOUND_SCRIPTS = (
    'merge_lane_metrics',
    'merge_lane_ratchet',
    'quality_metrics_snapshot',
    'inline_suppression_classify',
    'inline_suppressions',
    'gen_dashboard_task_vocab',
    'suite_census',
    'audit_combine_gate_marker_loss',
    'audit_delivered_checks',
    'audit_manifest_descriptor_drift',
    'check_consolidation_closure',
    'migrate_metadata_modules_to_files',
    'mint_hard_v2_fixtures',
    'repair_wiped_metadata_files',
    'scan_task_toolcall_leaks',
    'sweep_toolcall_markup',
    '_eval_results_io',
    'run_fable_trial_v2_campaign',
    'run_judge_ofat_pilot',
    'backfill_decision_queue_stamp',
    'reviewer_redundancy_diagnostic',
    'run_vllm_eval',
    'inline_suppression_refusal',
    'scan_plan_decision_pairing',
    'user_timers',
    'list_eval_cells',
    'clear_leaked_claimants',
    'exception_register',
    '_merge_queue_landing',
    'lock_charter_drift_heal',
    'remap_declared_files_after_move',
    'transcript_secret_sweep',
)

_IMPORT_THEN_PRINT_MEMBER_FILES = (
    'import importlib, sys; importlib.import_module(sys.argv[1]); '
    'import fused_memory, sampler, shared; '
    'print(shared.__file__); print(sampler.__file__); print(fused_memory.__file__)'
)

# The ``shared`` entry is a decoy member on the toolkit path: run_vllm_eval puts
# RUNPOD_TOOLKIT_PATH on sys.path BEFORE ``import _checkout``, so the member srcs
# stay ahead of the toolkit, and reversing that order makes its probe resolve it.
_STUB_RUNPOD_TOOLKIT: Mapping[str, str] = MappingProxyType({
    'runpod_toolkit/__init__.py': '',
    'runpod_toolkit/compute.py': 'class PodStatus:\n    pass\n\n\nclass RunPodClient:\n    pass\n',
    'runpod_toolkit/config.py': 'class RunPodConfig:\n    pass\n',
    'shared/__init__.py': '',
})


def _stub_runpod_toolkit(tmp_path: Path) -> Path:
    toolkit = tmp_path / 'runpod-toolkit'
    for relative, source in _STUB_RUNPOD_TOOLKIT.items():
        (toolkit / relative).parent.mkdir(parents=True, exist_ok=True)
        (toolkit / relative).write_text(source, encoding='utf-8')
    return toolkit


@pytest.mark.parametrize('module', _BOUND_SCRIPTS)
def test_a_script_imports_the_members_of_its_own_checkout(tmp_path: Path, module: str) -> None:
    proc = _python(
        ['-c', _IMPORT_THEN_PRINT_MEMBER_FILES, module],
        decoy=_decoy(tmp_path),
        cwd=REPO_ROOT / 'scripts',
        env={'RUNPOD_TOOLKIT_PATH': str(_stub_runpod_toolkit(tmp_path))},
    )

    assert proc.returncode == 0, proc.stderr
    shared_file, sampler_file, fused_memory_file = proc.stdout.splitlines()[-3:]
    assert _lies_under(shared_file, REPO_ROOT / 'shared' / 'src'), shared_file
    assert _lies_under(sampler_file, REPO_ROOT / 'sampler' / 'src'), sampler_file
    assert _lies_under(fused_memory_file, REPO_ROOT / 'fused-memory' / 'src'), fused_memory_file


_LOAD_THE_RELOAD_TRANSPORT = (
    'import sys\n'
    'import _config_reload_gate\n'
    "print('_checkout' in sys.modules)\n"
    'mcp_session, _httpx = _config_reload_gate.load_transport()\n'
    'import sampler\n'
    'print(mcp_session.__file__)\n'
    'print(sampler.__file__)\n'
)


def test_the_reload_transport_binds_its_own_checkout_only_when_loaded(tmp_path: Path) -> None:
    proc = _python(
        ['-c', _LOAD_THE_RELOAD_TRANSPORT], decoy=_decoy(tmp_path), cwd=REPO_ROOT / 'scripts'
    )

    assert proc.returncode == 0, proc.stderr
    bound_at_import, session_file, sampler_file = proc.stdout.splitlines()
    assert bound_at_import == 'False'
    assert _lies_under(session_file, REPO_ROOT / 'shared' / 'src'), session_file
    assert _lies_under(sampler_file, REPO_ROOT / 'sampler' / 'src'), sampler_file


_SAFE_IO_REPORTS_ITS_FILE = "import sys\nprint('safe_io:' + __file__, file=sys.stderr)\n"


def test_merge_lane_metrics_run_from_a_copy_uses_the_copys_shared(tmp_path: Path) -> None:
    checkout = _layout(
        tmp_path,
        scripts=(
            '_checkout.py',
            'merge_lane_metrics.py',
            'merge_lane_ratchet.py',
            'merge_lane_cluster.py',
            'source_measures.py',
        ),
    )
    for shared_package in (checkout / 'shared' / 'src' / 'shared', tmp_path / _DECOY / 'shared'):
        (shared_package / 'safe_io.py').write_text(_SAFE_IO_REPORTS_ITS_FILE, encoding='utf-8')

    proc = _python(
        [str(checkout / 'scripts' / 'merge_lane_metrics.py'), '--help'], decoy=tmp_path / _DECOY
    )

    assert proc.returncode == 0, proc.stderr
    loaded = [
        line.removeprefix('safe_io:')
        for line in proc.stderr.splitlines()
        if line.startswith('safe_io:')
    ]
    assert len(loaded) == 1, proc.stderr
    assert _lies_under(loaded[0], checkout / 'shared' / 'src'), loaded[0]


@pytest.mark.parametrize(
    ('gate', 'revisions'),
    [
        pytest.param('check_staged_ratchet_raise.py', (), id='commit-gate'),
        pytest.param('check_ratchet_advance.py', ('HEAD', 'HEAD'), id='advance-gate'),
    ],
)
def test_each_ratchet_gate_reports_an_unbindable_checkout_as_an_instrument_failure(
    tmp_path: Path, gate: str, revisions: tuple[str, ...]
) -> None:
    gate_scripts = (
        '_checkout.py',
        'merge_lane_ratchet.py',
        'merge_lane_cluster.py',
        'source_measures.py',
        'ratchet_revisions.py',
        gate,
    )
    checkout = _layout(tmp_path, pyproject=None, scripts=gate_scripts)

    proc = _python(
        [str(checkout / 'scripts' / gate), '--root', str(checkout), *revisions],
        decoy=tmp_path / _DECOY,
    )

    assert proc.returncode == 2, proc.stderr
    assert 'Traceback' not in proc.stderr
    assert 'CheckoutBindingError' in proc.stderr
    assert str(checkout.resolve() / 'pyproject.toml') in proc.stderr
    assert 'scripts/_checkout.py' in proc.stderr


# --- B2: every non-test script binds its member imports through _checkout ---

SCRIPTS_DIR_LINE: Final = 'sys.path.insert(0, str(Path(__file__).resolve().parents[1]))'


class BindingRule(StrEnum):
    UNBOUND_MEMBER_IMPORT = 'a workspace-member import runs before any import of _checkout'
    MEMBER_SRC_INSERT = "a sys.path mutation binds a workspace member's src outside _checkout.py"
    SCRIPTS_DIR_FORM = (
        'scripts/ is bound other than by the module-level D3 one-liner of a subdirectory script'
    )
    UNREACHABLE_CHECKOUT = (
        'a subdirectory script with a __main__ block imports _checkout with no D3 one-liner'
        ' ahead of it'
    )


@dataclass(frozen=True)
class BindingViolation:
    path: str
    line: int
    rule: BindingRule
    statement: str

    def __str__(self) -> str:
        return f'{self.path}:{self.line}: {self.rule}: {self.statement}'


def member_packages(root: Path) -> frozenset[str]:
    """The package directories under the ``src/`` of each member *root* declares."""
    srcs = (root / member / 'src' for member in _checkout.workspace_members(root))
    return frozenset(
        package.name
        for src in srcs
        if src.is_dir()
        for package in src.iterdir()
        if (package / '__init__.py').is_file()
    )


def _scanned(root: Path) -> Iterator[Path]:
    scripts = root / 'scripts'
    for path in sorted(scripts.rglob('*.py')):
        directories = path.relative_to(scripts).parts[:-1]
        if '__pycache__' in directories or 'tests' in directories:
            continue
        if path.name.startswith('test_') or path.name == 'conftest.py':
            continue
        yield path


_SCOPES: Final = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)
_Scope = ast.AST | None


def _is_main_block(node: ast.AST) -> bool:
    if not isinstance(node, ast.If) or not isinstance(node.test, ast.Compare):
        return False
    test = node.test
    if len(test.ops) != 1 or not isinstance(test.ops[0], ast.Eq):
        return False
    return {ast.unparse(side) for side in (test.left, *test.comparators)} == {
        '__name__',
        "'__main__'",
    }


def _scoped_nodes(tree: ast.Module) -> Iterator[tuple[ast.AST, _Scope]]:
    """Each node under *tree* with its innermost def, class or ``__main__`` block; None: module."""
    stack: list[tuple[ast.AST, _Scope]] = [(tree, None)]
    while stack:
        node, scope = stack.pop()
        inner = node if isinstance(node, _SCOPES) or _is_main_block(node) else scope
        for child in ast.iter_child_nodes(node):
            yield child, inner
            stack.append((child, inner))


def _dotted(node: ast.AST) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        base = _dotted(node.value)
        return None if base is None else f'{base}.{node.attr}'
    return None


def _imported_tops(node: ast.AST) -> frozenset[str]:
    if isinstance(node, ast.Import):
        return frozenset(alias.name.partition('.')[0] for alias in node.names)
    if isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
        return frozenset({node.module.partition('.')[0]})
    return frozenset()


def _first_unbound_member_import(
    imports: Iterable[ImportStatement], scopes: Mapping[int, _Scope], members: frozenset[str]
) -> ast.stmt | None:
    binds: list[_Scope] = []
    for statement in imports:
        tops = _imported_tops(statement.node)
        scope = scopes[id(statement.node)]
        if tops & members and not any(bind is None or bind is scope for bind in binds):
            return statement.node
        if '_checkout' in tops:
            binds.append(scope)
    return None


def _unreachable_bind(tree: ast.Module, imports: Iterable[ImportStatement]) -> ast.stmt | None:
    """A ``__main__`` script's first ``_checkout`` import when no D3 one-liner precedes it."""
    if not any(_is_main_block(statement) for statement in tree.body):
        return None
    bind = next((s.node for s in imports if '_checkout' in _imported_tops(s.node)), None)
    one_liners = (
        statement.lineno
        for statement in tree.body
        if isinstance(statement, ast.Expr) and ast.unparse(statement.value) == SCRIPTS_DIR_LINE
    )
    if bind is None or any(line < bind.lineno for line in one_liners):
        return None
    return bind


_IDENTITY_CALLS: Final = frozenset(
    {'str', 'os.fspath', 'os.path.abspath', 'os.path.realpath', 'os.path.normpath'}
)
_JOIN_CALLS: Final = frozenset({'Path', 'pathlib.Path', 'os.path.join'})
_RESOLVE_DEPTH: Final = 16


def _parents(paths: frozenset[str], levels: int) -> frozenset[str]:
    found: set[str] = set()
    for path in paths:
        for _ in range(levels):
            path = os.path.dirname(os.path.normpath(path))
        found.add(path)
    return frozenset(found)


def _joined(*parts: frozenset[str]) -> frozenset[str]:
    if not parts:
        return frozenset()
    return frozenset(os.path.join(*combination) for combination in itertools.product(*parts))


def _bound_values(node: ast.AST) -> Iterator[tuple[str, ast.expr]]:
    if isinstance(node, ast.Assign):
        for target in node.targets:
            if isinstance(target, ast.Name):
                yield target.id, node.value
    elif isinstance(node, ast.AnnAssign | ast.NamedExpr):
        if isinstance(node.target, ast.Name) and node.value is not None:
            yield node.target.id, node.value
    elif isinstance(node, ast.For | ast.AsyncFor) and isinstance(node.target, ast.Name):
        elements = node.iter.elts if isinstance(node.iter, ast.Tuple | ast.List) else []
        for element in elements:
            yield node.target.id, element


def _name_bindings(tree: ast.Module) -> Mapping[str, list[ast.expr]]:
    found: defaultdict[str, list[ast.expr]] = defaultdict(list)
    for node in ast.walk(tree):
        for name, value in _bound_values(node):
            found[name].append(value)
    return found


class _PathEvaluator:
    """The absolute paths an expression can evaluate to, read statically; empty if unreadable."""

    def __init__(self, tree: ast.Module, module: Path) -> None:
        self._file = str(module.resolve())
        self._bindings = _name_bindings(tree)

    def __call__(self, node: ast.expr) -> frozenset[str]:
        return frozenset(os.path.normpath(path) for path in self._paths(node, 0))

    def _paths(self, node: ast.expr, depth: int) -> frozenset[str]:
        deeper = depth + 1
        if depth > _RESOLVE_DEPTH:
            return frozenset()
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return frozenset({node.value})
        if isinstance(node, ast.Name):
            if node.id == '__file__':
                return frozenset({self._file})
            bound = self._bindings.get(node.id, [])
            return frozenset().union(*(self._paths(value, deeper) for value in bound))
        if isinstance(node, ast.NamedExpr):
            return self._paths(node.value, deeper)
        if isinstance(node, ast.Attribute) and node.attr == 'parent':
            return _parents(self._paths(node.value, deeper), 1)
        if (
            isinstance(node, ast.Subscript)
            and isinstance(node.value, ast.Attribute)
            and node.value.attr == 'parents'
            and isinstance(node.slice, ast.Constant)
            and type(node.slice.value) is int
        ):
            return _parents(self._paths(node.value.value, deeper), node.slice.value + 1)
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div):
            return _joined(self._paths(node.left, deeper), self._paths(node.right, deeper))
        if isinstance(node, ast.Call):
            return self._called(node, deeper)
        return frozenset()

    def _called(self, node: ast.Call, depth: int) -> frozenset[str]:
        func = node.func
        if isinstance(func, ast.Attribute) and func.attr in ('resolve', 'absolute'):
            return frozenset() if node.args else self._paths(func.value, depth)
        name = _dotted(func)
        arguments = [self._paths(argument, depth) for argument in node.args]
        if name in _JOIN_CALLS:
            return _joined(*arguments)
        if name in _IDENTITY_CALLS and len(arguments) == 1:
            return arguments[0]
        if name == 'os.path.dirname' and len(arguments) == 1:
            return _parents(arguments[0], 1)
        return frozenset()


_PATH_MUTATORS: Final = MappingProxyType(
    {'insert': slice(1, 2), 'append': slice(0, 1), 'extend': slice(0, 1)}
)


def _is_sys_path(node: ast.AST) -> bool:
    if isinstance(node, ast.Subscript):
        node = node.value
    return _dotted(node) == 'sys.path'


def _elements(node: ast.expr) -> list[ast.expr]:
    if isinstance(node, ast.List | ast.Tuple | ast.Set):
        return [
            item
            for element in node.elts
            for item in (_elements(element.value) if isinstance(element, ast.Starred) else [element])
        ]
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return [*_elements(node.left), *_elements(node.right)]
    return [node]


def _mutated_values(node: ast.AST) -> list[ast.expr] | None:
    """The entries a ``sys.path`` mutation adds, or None if *node* is no such mutation."""
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
        taken = _PATH_MUTATORS.get(node.func.attr)
        if taken is None or not _is_sys_path(node.func.value):
            return None
        return [item for argument in node.args[taken] for item in _elements(argument)]
    if isinstance(node, ast.Assign) and any(_is_sys_path(target) for target in node.targets):
        return _elements(node.value)
    if isinstance(node, ast.AugAssign) and _is_sys_path(node.target):
        return _elements(node.value)
    return None


def _module_violations(
    root: Path, path: Path, members: frozenset[str], member_srcs: frozenset[str]
) -> list[BindingViolation]:
    relpath = path.relative_to(root).as_posix()
    tree = ast.parse(path.read_text(encoding='utf-8'), filename=relpath)
    nodes = list(_scoped_nodes(tree))
    scopes = {id(node): scope for node, scope in nodes if isinstance(node, ast.Import | ast.ImportFrom)}
    imports = [statement for statement in import_statements_in_tree(tree) if statement.runtime]
    subdirectory = path.parent != root / 'scripts'
    found: list[BindingViolation] = []

    def report(node: ast.AST, rule: BindingRule) -> None:
        found.append(BindingViolation(relpath, getattr(node, 'lineno', 0), rule, ast.unparse(node)))

    unbound = _first_unbound_member_import(imports, scopes, members)
    if unbound is not None:
        report(unbound, BindingRule.UNBOUND_MEMBER_IMPORT)
    unreachable = _unreachable_bind(tree, imports) if subdirectory else None
    if unreachable is not None:
        report(unreachable, BindingRule.UNREACHABLE_CHECKOUT)
    may_bind_members = relpath == 'scripts/_checkout.py'
    scripts_dir = os.path.normpath(root / 'scripts')
    module_level = {id(stmt.value) for stmt in tree.body if isinstance(stmt, ast.Expr)}
    evaluate: _PathEvaluator | None = None
    for node, _scope in nodes:
        values = _mutated_values(node)
        if values is None:
            continue
        if evaluate is None:
            evaluate = _PathEvaluator(tree, path)
        targets = frozenset().union(*(evaluate(value) for value in values))
        statement = ast.unparse(node)
        if targets & member_srcs and not may_bind_members:
            report(node, BindingRule.MEMBER_SRC_INSERT)
        canonical = id(node) in module_level and statement == SCRIPTS_DIR_LINE
        if (subdirectory and scripts_dir in targets and not canonical) or (
            not subdirectory and statement == SCRIPTS_DIR_LINE
        ):
            report(node, BindingRule.SCRIPTS_DIR_FORM)
    rule_order = list(BindingRule)
    return sorted(found, key=lambda violation: (violation.line, rule_order.index(violation.rule)))


def binding_violations(root: Path) -> list[BindingViolation]:
    """Every B2 violation in *root*'s non-test ``scripts/**/*.py``, by path then line."""
    root = root.resolve()
    members = member_packages(root)
    member_srcs = frozenset(
        os.path.normpath(root / member / 'src') for member in _checkout.workspace_members(root)
    )
    return [
        violation
        for path in _scanned(root)
        for violation in _module_violations(root, path, members, member_srcs)
    ]


_IMPORTS_SYS_AND_PATH = 'import sys\nfrom pathlib import Path\n\n'
_D3_PAIR = SCRIPTS_DIR_LINE + '\n' + _BIND
_SHARED_SRC = "str(Path(__file__).resolve().parents[1] / 'shared' / 'src')"
_MAIN_BLOCK = "\nif __name__ == '__main__':\n    sys.exit(0)\n"
_UNBOUND = BindingRule.UNBOUND_MEMBER_IMPORT
_INSERT = BindingRule.MEMBER_SRC_INSERT
_FORM = BindingRule.SCRIPTS_DIR_FORM
_UNREACHABLE = BindingRule.UNREACHABLE_CHECKOUT


def _refused(
    relpath: str, source: str, *found: tuple[int, BindingRule], id: str
) -> object:
    return pytest.param(relpath, source, [(relpath, line, rule) for line, rule in found], id=id)


def _accepted(relpath: str, source: str, *, id: str) -> object:
    return pytest.param(relpath, source, [], id=id)


_BINDING_FORMS = [
    _refused('scripts/unbound.py', 'import shared\n', (1, _UNBOUND), id='unbound-member-import'),
    _refused(
        'scripts/late.py',
        'import shared\n' + _BIND,
        (1, _UNBOUND),
        id='member-import-before-the-bind',
    ),
    _refused(
        'scripts/unbound_from.py', 'from sampler.x import y\n', (1, _UNBOUND), id='unbound-from'
    ),
    _refused(
        'scripts/two_functions.py',
        'def first():\n    import _checkout as _checkout\n    import shared\n\n\n'
        'def second():\n    import sampler\n',
        (7, _UNBOUND),
        id='bound-in-another-function-only',
    ),
    _refused(
        'scripts/direct_insert.py',
        _IMPORTS_SYS_AND_PATH
        + "sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'shared' / 'src'))\n"
        + _BIND
        + 'import shared\n',
        (4, _INSERT),
        id='member-src-insert-direct',
    ),
    _refused(
        'scripts/named_insert.py',
        _IMPORTS_SYS_AND_PATH
        + "_SHARED_SRC = Path(__file__).resolve().parents[1] / 'shared' / 'src'\n"
        'if str(_SHARED_SRC) not in sys.path:\n'
        '    sys.path.insert(0, str(_SHARED_SRC))\n'
        + _BIND
        + 'import shared\n',
        (6, _INSERT),
        id='member-src-insert-via-name',
    ),
    _refused(
        'scripts/walrus_insert.py',
        _IMPORTS_SYS_AND_PATH
        + "if (_SRC := str(Path(__file__).resolve().parents[1] / 'sampler' / 'src')) not in sys.path:\n"
        '    sys.path.insert(0, _SRC)\n'
        + _BIND
        + 'import sampler\n',
        (5, _INSERT),
        id='member-src-insert-via-walrus',
    ),
    _refused(
        'scripts/sub/loop_insert.py',
        _IMPORTS_SYS_AND_PATH
        + _D3_PAIR
        + 'ROOT = Path(__file__).resolve().parents[2]\n'
        "for p in (ROOT / 'shared' / 'src', ROOT / 'scripts'):\n"
        '    sys.path.insert(0, str(p))\n'
        'import shared\n',
        (8, _INSERT),
        (8, _FORM),
        id='member-src-insert-via-for-loop-in-a-subdirectory',
    ),
    _refused(
        'scripts/append.py',
        _IMPORTS_SYS_AND_PATH + f'sys.path.append({_SHARED_SRC})\n',
        (4, _INSERT),
        id='member-src-append',
    ),
    _refused(
        'scripts/extend.py',
        _IMPORTS_SYS_AND_PATH + f'sys.path.extend([{_SHARED_SRC}])\n',
        (4, _INSERT),
        id='member-src-extend',
    ),
    _refused(
        'scripts/aug_assign.py',
        _IMPORTS_SYS_AND_PATH + f'sys.path += [{_SHARED_SRC}]\n',
        (4, _INSERT),
        id='member-src-augmented-assignment',
    ),
    _refused(
        'scripts/slice_assign.py',
        _IMPORTS_SYS_AND_PATH + f"sys.path[0:0] = ['/opt/elsewhere'] + [*({_SHARED_SRC},)]\n",
        (4, _INSERT),
        id='member-src-slice-assignment-of-a-sum-with-a-starred-element',
    ),
    _refused(
        'scripts/os_path.py',
        'import os\nimport sys\n\n'
        "sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'shared', 'src'))\n",
        (4, _INSERT),
        id='member-src-os-path-join-of-dirname',
    ),
    _refused(
        'scripts/main_bound.py',
        "if __name__ == '__main__':\n    import _checkout as _checkout\nimport shared\n",
        (3, _UNBOUND),
        id='bound-only-under-a-main-guard',
    ),
    _refused(
        'scripts/sub/cli_without_one_liner.py',
        _IMPORTS_SYS_AND_PATH + _BIND + 'import shared\n' + _MAIN_BLOCK,
        (4, _UNREACHABLE),
        id='subdirectory-cli-without-the-one-liner',
    ),
    _refused(
        'scripts/sub/cli_late_one_liner.py',
        _IMPORTS_SYS_AND_PATH + _BIND + SCRIPTS_DIR_LINE + '\nimport shared\n' + _MAIN_BLOCK,
        (4, _UNREACHABLE),
        id='subdirectory-cli-with-the-one-liner-after-the-bind',
    ),
    _refused(
        'scripts/sub/parent_parent.py',
        _IMPORTS_SYS_AND_PATH
        + 'sys.path.insert(0, str(Path(__file__).resolve().parent.parent))\n'
        + _BIND
        + 'import shared\n',
        (4, _FORM),
        id='subdirectory-parent-parent-spelling',
    ),
    _refused(
        'scripts/sub/main_guarded.py',
        _IMPORTS_SYS_AND_PATH
        + "if __name__ == '__main__':\n    "
        + SCRIPTS_DIR_LINE
        + '\n'
        + _BIND
        + 'import shared\n',
        (5, _FORM),
        (6, _UNREACHABLE),
        id='subdirectory-one-liner-under-main-guard',
    ),
    _refused(
        'scripts/sub/root_scripts.py',
        _IMPORTS_SYS_AND_PATH
        + "sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'scripts'))\n"
        + _BIND
        + 'import shared\n',
        (4, _FORM),
        id='subdirectory-parents-2-scripts',
    ),
    _refused(
        'scripts/top_level_one_liner.py',
        _IMPORTS_SYS_AND_PATH + _D3_PAIR + 'import shared\n',
        (4, _FORM),
        id='one-liner-in-a-top-level-script',
    ),
    _accepted('scripts/bound.py', _BIND + 'import shared\n', id='bound'),
    _accepted(
        'scripts/type_checking.py',
        'import typing\nimport typing as t\nfrom typing import TYPE_CHECKING\n\n'
        'if TYPE_CHECKING:\n    import sampler\n'
        'if typing.TYPE_CHECKING:\n    from shared import x\n'
        'if t.TYPE_CHECKING:\n    from shared import y\n',
        id='type-checking-only-imports',
    ),
    _accepted(
        'scripts/main_both.py',
        "if __name__ == '__main__':\n    import _checkout as _checkout\n    import shared\n",
        id='bound-inside-the-same-main-guard',
    ),
    _accepted(
        'scripts/cli.py',
        'import sys\n\n' + _BIND + 'import shared\n' + _MAIN_BLOCK,
        id='top-level-cli-binds-without-the-one-liner',
    ),
    _accepted(
        'scripts/sub/cli.py',
        _IMPORTS_SYS_AND_PATH + _D3_PAIR + 'import shared\n' + _MAIN_BLOCK,
        id='subdirectory-cli-with-the-d3-pair',
    ),
    _accepted(
        'scripts/sub/library.py',
        _BIND + 'import shared\n',
        id='subdirectory-library-binds-without-the-one-liner',
    ),
    _accepted(
        'scripts/sub/stdlib_cli.py',
        'import sys\n' + _MAIN_BLOCK,
        id='subdirectory-stdlib-cli-needs-no-one-liner',
    ),
    _accepted(
        'scripts/lazy.py',
        'def load():\n    import _checkout as _checkout\n    import shared\n\n    return shared\n',
        id='bound-inside-the-same-function',
    ),
    _accepted(
        'scripts/remedy_route.py',
        'import sys\n\ntry:\n    import _checkout as _checkout\n    import shared\n'
        "except ImportError as exc:\n    sys.exit(f'remedy: {exc}')\n",
        id='bound-first-inside-a-remedy-try',
    ),
    _accepted(
        'scripts/sub/d3_pair.py',
        _IMPORTS_SYS_AND_PATH + _D3_PAIR + 'import shared\n',
        id='d3-pair-in-a-subdirectory',
    ),
    _accepted(
        'scripts/sub/own_dir.py',
        _IMPORTS_SYS_AND_PATH + 'sys.path.insert(0, str(Path(__file__).resolve().parent))\n',
        id='own-dir-insert-in-a-subdirectory',
    ),
    _accepted(
        'scripts/own_dir.py',
        'import os\nimport sys\n\nsys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))\n',
        id='own-dir-insert-top-level',
    ),
    _accepted(
        'scripts/env_insert.py',
        "import os\nimport sys\n\nsys.path.insert(0, os.environ.get('TOOLKIT', '/opt/toolkit'))\n",
        id='env-var-insert',
    ),
    _accepted(
        'scripts/front_load.py',
        'import sys\n\n\ndef front_load(front):\n'
        '    rest = [entry for entry in sys.path if entry not in front]\n'
        '    sys.path[:] = [*front, *rest]\n',
        id='unresolvable-slice-assignment',
    ),
    _accepted('scripts/tests/helper.py', 'import shared\n', id='under-scripts-tests'),
    _accepted('scripts/sub/tests/helper.py', 'import shared\n', id='under-a-subdirectory-tests'),
    _accepted('scripts/sub/test_thing.py', 'import shared\n', id='test-module'),
    _accepted('scripts/conftest.py', 'import shared\n', id='conftest'),
    _accepted(
        'scripts/_checkout.py',
        (REPO_ROOT / 'scripts' / '_checkout.py').read_text(encoding='utf-8'),
        id='the-copied-checkout-module',
    ),
]


@pytest.mark.parametrize(('relpath', 'source', 'expected'), _BINDING_FORMS)
def test_the_guard_judges_each_binding_form(
    tmp_path: Path, relpath: str, source: str, expected: list[tuple[str, int, BindingRule]]
) -> None:
    checkout = _layout(tmp_path)
    (checkout / relpath).parent.mkdir(parents=True, exist_ok=True)
    (checkout / relpath).write_text(source, encoding='utf-8')

    found = binding_violations(checkout)

    assert [(v.path, v.line, v.rule) for v in found] == expected, [str(v) for v in found]


def test_member_packages_come_from_each_declared_members_src(tmp_path: Path) -> None:
    checkout = _layout(
        tmp_path,
        pyproject='[tool.uv.workspace]\nmembers = ["shared", "fused-memory", "no-src"]\n',
        member_pkgs={'shared': 'shared', 'fused-memory': 'fused_memory'},
    )
    (checkout / 'scripts' / 'unbound.py').write_text('import fused_memory\n', encoding='utf-8')

    assert member_packages(checkout) == {'shared', 'fused_memory'}
    assert [(v.path, v.line, v.rule) for v in binding_violations(checkout)] == [
        ('scripts/unbound.py', 1, BindingRule.UNBOUND_MEMBER_IMPORT)
    ]


@pytest.mark.parametrize('one_liner', [True, False], ids=['bound', 'no-one-liner'])
def test_the_d3_one_liner_binds_a_subdirectory_script_run_directly(
    tmp_path: Path, one_liner: bool
) -> None:
    checkout = _layout(tmp_path)
    probe = checkout / 'scripts' / 'sub' / 'probe.py'
    probe.parent.mkdir()
    head = _IMPORTS_SYS_AND_PATH + (SCRIPTS_DIR_LINE + '\n' if one_liner else '')
    probe.write_text(head + _BIND + _PRINT_MEMBER_FILES, encoding='utf-8')

    proc = _python([str(probe)], decoy=tmp_path / _DECOY)

    if one_liner:
        assert proc.returncode == 0, proc.stderr
        shared_file, sampler_file = proc.stdout.splitlines()
        assert _lies_under(shared_file, checkout / 'shared' / 'src'), shared_file
        assert _lies_under(sampler_file, checkout / 'sampler' / 'src'), sampler_file
    else:
        assert proc.returncode != 0, proc.stdout
        assert "No module named '_checkout'" in proc.stderr, proc.stderr


@functools.cache
def _live_violations() -> tuple[BindingViolation, ...]:
    return tuple(binding_violations(REPO_ROOT))


_LIVE_DIRECTORIES = sorted(
    {path.parent.relative_to(REPO_ROOT).as_posix() for path in _scanned(REPO_ROOT)}
)


@pytest.mark.parametrize('directory', _LIVE_DIRECTORIES)
def test_the_live_scripts_tree_binds_every_member_import_through_checkout(directory: str) -> None:
    found = [v for v in _live_violations() if posixpath.dirname(v.path) == directory]

    assert not found, (
        'bind with `import _checkout as _checkout` before the first member import; in a'
        f' subdirectory put `{SCRIPTS_DIR_LINE}` first; never insert a member\'s src (C1/D3):\n'
        + '\n'.join(str(violation) for violation in found)
    )


def subdirectory_argparse_clis(root: Path) -> list[str]:
    """Each subdirectory script with a ``__main__`` block that imports argparse and binds ``_checkout``.

    Named ``<dir>/<module>`` relative to ``scripts/``. argparse is what makes
    ``--help`` a safe run that answers with usage; a CLI that parses its own argv
    is left to the static rule alone.
    """
    scripts = root / 'scripts'
    found = []
    for path in _scanned(root):
        if path.parent == scripts:
            continue
        tree = ast.parse(path.read_text(encoding='utf-8'), filename=str(path))
        runtime = (s.node for s in import_statements_in_tree(tree) if s.runtime)
        tops = frozenset().union(*(_imported_tops(node) for node in runtime))
        if {'_checkout', 'argparse'} <= tops and any(_is_main_block(s) for s in tree.body):
            found.append(path.relative_to(scripts).with_suffix('').as_posix())
    return found


def test_the_direct_run_probe_takes_each_bound_argparse_cli_in_a_subdirectory(
    tmp_path: Path,
) -> None:
    checkout = _layout(tmp_path)
    argparse_cli = 'import argparse\nimport sys\n' + _D3_PAIR + _MAIN_BLOCK
    modules = {
        'sub/cli.py': argparse_cli,
        'sub/own_argv.py': _IMPORTS_SYS_AND_PATH + _D3_PAIR + _MAIN_BLOCK,
        'sub/library.py': 'import argparse\n' + _BIND,
        'sub/stdlib_cli.py': 'import argparse\nimport sys\n' + _MAIN_BLOCK,
        'top_level_cli.py': argparse_cli,
    }
    for relative, source in modules.items():
        (checkout / 'scripts' / relative).parent.mkdir(exist_ok=True)
        (checkout / 'scripts' / relative).write_text(source, encoding='utf-8')

    assert subdirectory_argparse_clis(checkout) == ['sub/cli']


@pytest.mark.parametrize('cli', subdirectory_argparse_clis(REPO_ROOT))
def test_a_subdirectory_cli_run_directly_imports_its_own_checkouts_members(
    tmp_path: Path, cli: str
) -> None:
    proc = _python(
        [str(REPO_ROOT / 'scripts' / f'{cli}.py'), '--help'],
        decoy=_decoy(tmp_path, member_packages(REPO_ROOT)),
        cwd=tmp_path,
    )

    assert proc.returncode == 0, proc.stderr
    assert 'usage:' in proc.stdout, proc.stdout
