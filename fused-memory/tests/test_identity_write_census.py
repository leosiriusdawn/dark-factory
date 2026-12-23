"""Pinned AST census: every identity-class graph write in operator code runs under the MAINTENANCE identity lock.

Scope is plans/fm-cross-process-identity-exclusion-prd.md, open-question answer 6: identity-class writes
on registered graphs take ``GraphitiBackend.bounded_identity_locks`` as ``IdentityCaller.MAINTENANCE``.
Every other write site in operator code names why it is not one.

A SITE is a call shaped ``<receiver>.query(...)`` or ``<receiver>.delete(...)`` (a GraphHandle write, or
a raw falkordb or Qdrant call), or ``<receiver>.<m>(...)`` for a service identity mutator ``m``. The
mutators are derived from ``services/graph_mutations.py::GraphMutations``: its public async methods that
take ``bounded_identity_locks``. Detection is by call shape only, never by Cypher text, so prose naming a
call is not a site.

Each site is pinned to a count and a disposition, so a new or moved site fails until it is dispositioned
in ``PINNED``. An ``UnderMaintenanceLock`` disposition is proven structurally: each named holder holds
the MAINTENANCE lock in an ``async with``, and every same-file path into the site runs inside one of
those holds.
"""

from __future__ import annotations

import ast
import pathlib
import textwrap
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from typing import NamedTuple, TypeGuard

import pytest
from _ast_guard import calls_named, parse_python_module
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

pytestmark = [
    pytest.mark.whole_tree_guard, pytest.mark.medium, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT),
]

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
ROOTS = (
    REPO_ROOT / 'fused-memory' / 'scripts',
    REPO_ROOT / 'scripts',
    REPO_ROOT / 'fused-memory' / 'src' / 'fused_memory' / 'maintenance',
)
GRAPH_MUTATIONS = REPO_ROOT / 'fused-memory' / 'src' / 'fused_memory' / 'services' / 'graph_mutations.py'
RAW_WRITE_ATTRS = frozenset({'query', 'delete'})
MODULE_SCOPE = '<module>'
MIN_REASON_WORDS = 4


class SiteKey(NamedTuple):
    path: str
    scope: str
    attr: str


@dataclass(frozen=True)
class UnderMaintenanceLock:
    holders: tuple[str, ...]


@dataclass(frozen=True)
class NotIdentity:
    reason: str

    def __post_init__(self) -> None:
        if len(self.reason.split()) < MIN_REASON_WORDS:
            raise ValueError(
                f'a NotIdentity reason says why the site is not an identity write, in at least '
                f'{MIN_REASON_WORDS} words: {self.reason!r}'
            )


Disposition = UnderMaintenanceLock | NotIdentity


def service_identity_mutators(source: pathlib.Path = GRAPH_MUTATIONS) -> frozenset[str]:
    """The public async ``GraphMutations`` methods that take ``bounded_identity_locks``."""
    module = parse_python_module(source)
    mutations = next(
        node for node in module.body if isinstance(node, ast.ClassDef) and node.name == 'GraphMutations'
    )
    return frozenset(
        method.name
        for method in mutations.body
        if isinstance(method, ast.AsyncFunctionDef)
        and not method.name.startswith('_')
        and calls_named(method, 'bounded_identity_locks')
    )


SERVICE_IDENTITY_MUTATORS = service_identity_mutators()

_CGM = 'fused-memory/src/fused_memory/maintenance/cross_graph_move.py'
_SCRIPTS = 'fused-memory/scripts'
_PHASE_B = 'recreate_subgraph_relationships'
_SCRATCH_ONLY = 'raw falkordb write to a throwaway graph on a server the script refuses to run against production'

PINNED: dict[SiteKey, tuple[int, Disposition]] = {
    SiteKey(_CGM, '_create_entity_in_target', 'query'): (
        1, UnderMaintenanceLock(('create_moved_node', 'move_entity_across_graphs')),
    ),
    SiteKey(_CGM, '_create_edge_copy', 'query'): (
        1, UnderMaintenanceLock(('move_entity_across_graphs', _PHASE_B, 'merge_foreign_duplicate')),
    ),
    SiteKey(_CGM, 'move_entity_across_graphs', 'query'): (
        2, UnderMaintenanceLock(('move_entity_across_graphs',)),
    ),
    SiteKey(_CGM, '_recreate_mention', 'query'): (1, UnderMaintenanceLock((_PHASE_B,))),
    SiteKey(_CGM, '_fold_mention', 'query'): (1, UnderMaintenanceLock((_PHASE_B,))),
    SiteKey(_CGM, 'delete_source_node', 'query'): (1, UnderMaintenanceLock(('delete_source_node',))),
    SiteKey(_CGM, 'rekey_node_in_place', 'query'): (3, UnderMaintenanceLock(('rekey_node_in_place',))),
    SiteKey(_CGM, 'create_moved_episode', 'query'): (1, UnderMaintenanceLock(('create_moved_episode',))),
    SiteKey(_CGM, 'delete_source_episode', 'query'): (1, UnderMaintenanceLock(('delete_source_episode',))),
    SiteKey(_CGM, 'merge_foreign_duplicate', 'query'): (
        1, UnderMaintenanceLock(('merge_foreign_duplicate',)),
    ),
    SiteKey(f'{_SCRIPTS}/consolidate_namespace_families.py', 'delete_junk_key', 'delete'): (
        1, UnderMaintenanceLock(('delete_junk_key',)),
    ),
    SiteKey(f'{_SCRIPTS}/purge_knowlive_namespace.py', 'purge_graphiti_namespace', 'query'): (
        1, UnderMaintenanceLock(('purge_graphiti_namespace',)),
    ),
    SiteKey(f'{_SCRIPTS}/cleanup_litter_graphs.py', 'FalkorGraphServer.delete', 'delete'): (
        1, NotIdentity('GRAPH.DELETE of an allowlisted litter graph (PRD answer 6: litter graphs are out of scope)'),
    ),
    SiteKey(f'{_SCRIPTS}/cleanup_litter_graphs.py', '_delete_paced', 'delete'): (
        1, NotIdentity('calls the GraphServer.delete of a litter-allowlisted name (PRD answer 6: out of scope)'),
    ),
    SiteKey(f'{_SCRIPTS}/cleanup_pin_queue_edges.py', 'scan', 'query'): (
        3, NotIdentity('raw falkordb read: the scan pages audit episodes and RELATES_TO edges and writes nothing'),
    ),
    SiteKey(f'{_SCRIPTS}/clear_malformed_empty_memory.py', 'delete_point', 'delete'): (
        1, NotIdentity('Qdrant point delete of one malformed Mem0 record (PRD answer 6: Mem0 and Qdrant are out of scope)'),
    ),
    SiteKey(f'{_SCRIPTS}/falkordb_soak_shapes.py', 'seed_aof_shape', 'query'): (
        2, NotIdentity(f'scratch soak graph: {_SCRATCH_ONLY}'),
    ),
    SiteKey(f'{_SCRIPTS}/falkordb_soak_shapes.py', 'seed_aof_shape', 'delete'): (
        1, NotIdentity(f'scratch soak graph: {_SCRATCH_ONLY}'),
    ),
    SiteKey(f'{_SCRIPTS}/falkordb_soak_shapes.py', 'probe_string_range', 'query'): (
        2, NotIdentity(f'scratch probe graph: {_SCRATCH_ONLY}'),
    ),
    SiteKey(f'{_SCRIPTS}/falkordb_soak_shapes.py', 'probe_string_range', 'delete'): (
        1, NotIdentity(f'scratch probe graph: {_SCRATCH_ONLY}'),
    ),
    SiteKey(f'{_SCRIPTS}/falkordb_soak_probes.py', '_provision_fresh', 'query'): (
        2, NotIdentity(f'scratch in-list probe graph: {_SCRATCH_ONLY}'),
    ),
    SiteKey(f'{_SCRIPTS}/falkordb_soak_probes.py', 'probe_in_list', 'delete'): (
        1, NotIdentity(f'scratch in-list probe graph: {_SCRATCH_ONLY}'),
    ),
    SiteKey(f'{_SCRIPTS}/lane_dependency_probe.py', 'check_falkordb', 'query'): (
        2, NotIdentity('lane probe: one LaneProbe node in a per-pid graph on the scratch server, written then read back'),
    ),
    SiteKey(f'{_SCRIPTS}/seed_scratch_reference_graph.py', '_delete_unverified_copy', 'delete'): (
        1, NotIdentity('scratch copy: deletes the evalmem_ copy it just restored onto the scratch server'),
    ),
    SiteKey('fused-memory/src/fused_memory/maintenance/reembed/graph_writes.py', 'write_graph_vectors', 'query'): (
        1, NotIdentity(
            'reembed apply: an in-place SET of name_embedding or fact_embedding on records matched by uuid, '
            'creating, deleting and rekeying nothing'
        ),
    ),
}


# ---------------------------------------------------------------------------
# The census
# ---------------------------------------------------------------------------

_SCOPES = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
_Function = ast.FunctionDef | ast.AsyncFunctionDef


@dataclass(frozen=True)
class ScopedCall:
    node: ast.Call
    scope: str
    held: bool


def _takes_maintenance_lock(expr: ast.expr) -> bool:
    return (
        isinstance(expr, ast.Call)
        and isinstance(expr.func, ast.Attribute)
        and expr.func.attr == 'bounded_identity_locks'
        and any(
            keyword.arg == 'caller'
            and isinstance(keyword.value, ast.Attribute)
            and keyword.value.attr == 'MAINTENANCE'
            and isinstance(keyword.value.value, ast.Name)
            and keyword.value.value.id == 'IdentityCaller'
            for keyword in expr.keywords
        )
    )


def _is_maintenance_hold(node: ast.AST) -> TypeGuard[ast.AsyncWith]:
    return isinstance(node, ast.AsyncWith) and any(_takes_maintenance_lock(item.context_expr) for item in node.items)


def scoped_calls(
    nodes: Iterable[ast.AST], scope: tuple[str, ...] = (), *, held: bool = False,
) -> Iterator[ScopedCall]:
    """Every call under *nodes*, with its enclosing def or class qualname and whether a MAINTENANCE hold encloses it.

    *held* is lexical and per function: a nested def's body starts unheld.
    """
    for node in nodes:
        if isinstance(node, _SCOPES):
            yield from scoped_calls(
                (child for child in ast.iter_child_nodes(node) if child not in node.body), scope, held=held,
            )
            yield from scoped_calls(node.body, (*scope, node.name), held=False)
            continue
        if isinstance(node, ast.Call):
            yield ScopedCall(node, '.'.join(scope) or MODULE_SCOPE, held)
        if _is_maintenance_hold(node):
            yield from scoped_calls(node.items, scope, held=held)
            yield from scoped_calls(node.body, scope, held=True)
            continue
        yield from scoped_calls(ast.iter_child_nodes(node), scope, held=held)


def _site_attr(call: ast.Call, mutators: frozenset[str]) -> str | None:
    func = call.func
    if isinstance(func, ast.Attribute) and (func.attr in RAW_WRITE_ATTRS or func.attr in mutators):
        return func.attr
    return None


def census(
    paths: Iterable[pathlib.Path], *, relative_to: pathlib.Path, mutators: frozenset[str],
) -> Counter[SiteKey]:
    sites: Counter[SiteKey] = Counter()
    for path in paths:
        relative = path.relative_to(relative_to).as_posix()
        for call in scoped_calls(parse_python_module(path).body):
            attr = _site_attr(call.node, mutators)
            if attr is not None:
                sites[SiteKey(relative, call.scope, attr)] += 1
    return sites


def operator_files() -> list[pathlib.Path]:
    return sorted(
        path
        for root in ROOTS
        for path in root.rglob('*.py')
        if not {'tests', '__pycache__'} & set(path.relative_to(REPO_ROOT).parts)
    )


@dataclass(frozen=True)
class CensusDrift:
    undispositioned: Mapping[SiteKey, int]
    stale: tuple[SiteKey, ...]
    recounted: Mapping[SiteKey, tuple[int, int]]

    @property
    def clean(self) -> bool:
        return not (self.undispositioned or self.stale or self.recounted)

    def describe(self) -> str:
        lines = [f'undispositioned site {key} x{count}: pin it in PINNED' for key, count in self.undispositioned.items()]
        lines += [f'stale pin {key}: no such site in the tree' for key in self.stale]
        lines += [
            f'recounted site {key}: pinned x{pinned}, found x{found}'
            for key, (pinned, found) in self.recounted.items()
        ]
        return '\n'.join(lines)


def census_drift(live: Mapping[SiteKey, int], pinned: Mapping[SiteKey, tuple[int, Disposition]]) -> CensusDrift:
    return CensusDrift(
        undispositioned={key: count for key, count in sorted(live.items()) if key not in pinned},
        stale=tuple(sorted(key for key in pinned if key not in live)),
        recounted={
            key: (pinned[key][0], count)
            for key, count in sorted(live.items())
            if key in pinned and pinned[key][0] != count
        },
    )


# ---------------------------------------------------------------------------
# The holder check
# ---------------------------------------------------------------------------


def _functions(module: ast.Module) -> dict[str, _Function]:
    found: dict[str, _Function] = {}

    def visit(body: list[ast.stmt], prefix: str) -> None:
        for node in body:
            if isinstance(node, _SCOPES):
                qualname = f'{prefix}{node.name}'
                if not isinstance(node, ast.ClassDef):
                    found[qualname] = node
                visit(node.body, f'{qualname}.')

    visit(module.body, '')
    return found


def holder_violations(key: SiteKey, disposition: UnderMaintenanceLock, module: ast.Module) -> list[str]:
    """Why *disposition* does not hold for site *key* in *module*; empty when every path into it is held.

    Each holder must be a function of the file with a MAINTENANCE ``async with``. Walking up from
    the site, each call is either inside a named holder's hold, or inside a private module-level
    function whose own callers are walked in turn. Every named holder must be reached.
    """
    functions = _functions(module)
    missing = [holder for holder in disposition.holders if holder not in functions]
    if missing:
        return [f'{key}: holder {holder!r} is not a function of {key.path}' for holder in missing]
    unheld = [
        holder for holder in disposition.holders
        if not any(_is_maintenance_hold(node) for node in ast.walk(functions[holder]))
    ]
    if unheld:
        return [f'{key}: holder {holder!r} takes no MAINTENANCE bounded_identity_locks hold' for holder in unheld]

    calls = list(scoped_calls(module.body))
    entries = [
        call for call in calls
        if call.scope == key.scope and isinstance(call.node.func, ast.Attribute) and call.node.func.attr == key.attr
    ]
    reached: set[str] = set()
    problems: list[str] = []
    seen: set[str] = set()
    while entries:
        call = entries.pop()
        if call.scope in disposition.holders and call.held:
            reached.add(call.scope)
            continue
        if call.scope in seen:
            continue
        seen.add(call.scope)
        if call.scope == MODULE_SCOPE or '.' in call.scope or not call.scope.startswith('_'):
            problems.append(f'{key}: reached outside any named holder\'s hold, in {call.scope}')
            continue
        callers = [
            caller for caller in calls
            if isinstance(caller.node.func, ast.Name) and caller.node.func.id == call.scope
        ]
        if not callers:
            problems.append(f'{key}: {call.scope} has no caller in its file, so no holder reaches it')
        entries.extend(callers)
    problems += [
        f'{key}: holder {holder!r} does not reach the site under its hold'
        for holder in disposition.holders if holder not in reached
    ]
    return problems


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


def _write(directory: pathlib.Path, name: str, source: str) -> pathlib.Path:
    path = directory / name
    path.write_text(textwrap.dedent(source))
    return path


class TestLiveTree:
    def test_live_census_matches_pinned(self) -> None:
        live = census(operator_files(), relative_to=REPO_ROOT, mutators=SERVICE_IDENTITY_MUTATORS)
        drift = census_drift(live, PINNED)
        assert drift.clean, drift.describe()

    def test_every_maintenance_disposition_is_held_on_every_path(self) -> None:
        problems = [
            problem
            for key, (_count, disposition) in PINNED.items()
            if isinstance(disposition, UnderMaintenanceLock)
            for problem in holder_violations(key, disposition, parse_python_module(REPO_ROOT / key.path))
        ]
        assert not problems, '\n'.join(problems)

    def test_every_root_exists_and_parses_a_file(self) -> None:
        files = operator_files()
        for root in ROOTS:
            assert root.is_dir(), root
            assert any(path.is_relative_to(root) for path in files), f'no Python file under {root}'

    def test_service_identity_mutators_are_derived_from_graph_mutations(self) -> None:
        assert 'merge_entities' in SERVICE_IDENTITY_MUTATORS

    @pytest.mark.parametrize('path', [
        _CGM,
        f'{_SCRIPTS}/consolidate_namespace_families.py',
        f'{_SCRIPTS}/purge_knowlive_namespace.py',
    ])
    def test_each_locked_file_pins_a_maintenance_site(self, path: str) -> None:
        assert any(
            key.path == path and isinstance(disposition, UnderMaintenanceLock)
            for key, (_count, disposition) in PINNED.items()
        )


class TestSeededSites:
    """The detector and the holder check on synthetic sources, so they cannot rot unseen."""

    def test_a_not_identity_reason_too_short_to_say_why_is_refused(self) -> None:
        with pytest.raises(ValueError, match="'scratch graph'"):
            NotIdentity('scratch graph')

    def test_a_new_raw_write_is_an_undispositioned_site(self, tmp_path: pathlib.Path) -> None:
        path = _write(tmp_path, 'seeded.py', """\
            async def known(graph):
                await graph.query('MATCH (n) RETURN n', op='read')

            async def wipe(graph):
                await graph.query('MATCH (n) DETACH DELETE n', op='x')
        """)
        known = SiteKey('seeded.py', 'known', 'query')
        pinned: dict[SiteKey, tuple[int, Disposition]] = {known: (1, NotIdentity('a seeded read for this test'))}

        drift = census_drift(census([path], relative_to=tmp_path, mutators=SERVICE_IDENTITY_MUTATORS), pinned)

        assert drift.undispositioned == {SiteKey('seeded.py', 'wipe', 'query'): 1}
        assert drift.stale == ()
        assert drift.recounted == {}

    def test_a_pin_with_no_site_is_stale_and_a_changed_count_is_recounted(self, tmp_path: pathlib.Path) -> None:
        path = _write(tmp_path, 'seeded.py', """\
            async def twice(graph):
                await graph.delete(op='a')
                await graph.delete(op='b')
        """)
        twice = SiteKey('seeded.py', 'twice', 'delete')
        gone = SiteKey('seeded.py', 'gone', 'query')
        pinned: dict[SiteKey, tuple[int, Disposition]] = {
            twice: (1, NotIdentity('a seeded delete for this test')),
            gone: (1, NotIdentity('a seeded pin with no site')),
        }

        drift = census_drift(census([path], relative_to=tmp_path, mutators=SERVICE_IDENTITY_MUTATORS), pinned)

        assert drift.stale == (gone,)
        assert drift.recounted == {twice: (1, 2)}

    def test_prose_naming_a_call_is_not_a_site(self, tmp_path: pathlib.Path) -> None:
        path = _write(tmp_path, 'prose.py', '''\
            """Calls graph.query('MATCH (n) DETACH DELETE n', op='x') and memory.merge_entities(a, b)."""

            # graph.delete(op='x')
            def describe():
                """See graph.query( and graph.delete(."""
                return "graph.query('MATCH (n) DETACH DELETE n')"
        ''')

        assert census([path], relative_to=tmp_path, mutators=SERVICE_IDENTITY_MUTATORS) == Counter()

    def test_a_service_identity_mutator_call_is_a_site(self, tmp_path: pathlib.Path) -> None:
        path = _write(tmp_path, 'service.py', """\
            class Fixer:
                async def run(self, memory):
                    await memory.merge_entities('a', 'b', project_id='p')
        """)

        sites = census([path], relative_to=tmp_path, mutators=SERVICE_IDENTITY_MUTATORS)

        assert sites == Counter({SiteKey('service.py', 'Fixer.run', 'merge_entities'): 1})

    @pytest.mark.parametrize('caller', ['IdentityCaller.INTERACTIVE', 'IdentityCaller.QUEUE_WORKER'])
    def test_a_holder_without_the_maintenance_hold_fails(self, tmp_path: pathlib.Path, caller: str) -> None:
        path = _write(tmp_path, 'held.py', f"""\
            async def wipe(graphiti, graph):
                async with graphiti.bounded_identity_locks(('g',), caller={caller}):
                    await graph.query('MATCH (n) DETACH DELETE n', op='x')
        """)
        key = SiteKey('held.py', 'wipe', 'query')

        problems = holder_violations(key, UnderMaintenanceLock(('wipe',)), parse_python_module(path))

        assert problems == [f"{key}: holder 'wipe' takes no MAINTENANCE bounded_identity_locks hold"]

    def test_a_holder_with_the_maintenance_hold_around_its_own_site_passes(self, tmp_path: pathlib.Path) -> None:
        path = _write(tmp_path, 'held.py', """\
            async def wipe(graphiti, graph):
                async with graphiti.bounded_identity_locks(('g',), caller=IdentityCaller.MAINTENANCE):
                    await graph.query('MATCH (n) DETACH DELETE n', op='x')
        """)

        assert holder_violations(
            SiteKey('held.py', 'wipe', 'query'), UnderMaintenanceLock(('wipe',)), parse_python_module(path),
        ) == []

    def test_a_site_outside_its_holders_hold_fails(self, tmp_path: pathlib.Path) -> None:
        path = _write(tmp_path, 'held.py', """\
            async def wipe(graphiti, graph):
                async with graphiti.bounded_identity_locks(('g',), caller=IdentityCaller.MAINTENANCE):
                    pass
                await graph.query('MATCH (n) DETACH DELETE n', op='x')
        """)
        key = SiteKey('held.py', 'wipe', 'query')

        problems = holder_violations(key, UnderMaintenanceLock(('wipe',)), parse_python_module(path))

        assert f"{key}: reached outside any named holder's hold, in wipe" in problems

    def test_a_private_helper_is_held_only_when_every_caller_holds(self, tmp_path: pathlib.Path) -> None:
        path = _write(tmp_path, 'helper.py', """\
            async def _write_edge(graph):
                await graph.query('CREATE ()-[:R]->()', op='x')

            async def _via(graph):
                await _write_edge(graph)

            async def locked(graphiti, graph):
                async with graphiti.bounded_identity_locks(('g',), caller=IdentityCaller.MAINTENANCE):
                    await _via(graph)

            async def unlocked(graph):
                await _write_edge(graph)
        """)
        key = SiteKey('helper.py', '_write_edge', 'query')

        problems = holder_violations(key, UnderMaintenanceLock(('locked',)), parse_python_module(path))

        assert problems == [f"{key}: reached outside any named holder's hold, in unlocked"]

    def test_a_named_holder_that_never_reaches_the_site_fails(self, tmp_path: pathlib.Path) -> None:
        path = _write(tmp_path, 'helper.py', """\
            async def _write_edge(graph):
                await graph.query('CREATE ()-[:R]->()', op='x')

            async def locked(graphiti, graph):
                async with graphiti.bounded_identity_locks(('g',), caller=IdentityCaller.MAINTENANCE):
                    await _write_edge(graph)

            async def bystander(graphiti):
                async with graphiti.bounded_identity_locks(('g',), caller=IdentityCaller.MAINTENANCE):
                    pass
        """)
        key = SiteKey('helper.py', '_write_edge', 'query')

        problems = holder_violations(key, UnderMaintenanceLock(('locked', 'bystander')), parse_python_module(path))

        assert problems == [f"{key}: holder 'bystander' does not reach the site under its hold"]

    def test_a_nested_function_inside_a_hold_starts_unheld(self, tmp_path: pathlib.Path) -> None:
        path = _write(tmp_path, 'nested.py', """\
            async def wipe(graphiti, graph):
                async with graphiti.bounded_identity_locks(('g',), caller=IdentityCaller.MAINTENANCE):
                    async def later():
                        await graph.query('MATCH (n) DETACH DELETE n', op='x')
                    return later
        """)

        calls = [call for call in scoped_calls(parse_python_module(path).body) if _site_attr(call.node, frozenset())]

        assert [(call.scope, call.held) for call in calls] == [('wipe.later', False)]
