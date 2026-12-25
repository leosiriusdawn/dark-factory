"""Matchers for a shared-leaf fact spelled a second time outside its home.

The S14 leaves (``plans/review-all-s14-shared-leaves-prd.md``) gave each shared
fact one home module under ``shared/src/shared/``. A :class:`Family` names one
such fact, and :data:`HOMES` names the module allowed to spell it. Everything
else derives the fact from that home, so a second literal spelling is a copy
that drifts the day the home changes.

The spellings this module looks for are themselves derived from the homes at
import (``shared.project_layout``, ``shared.merge_subject``,
``shared.agent_identity``, ``shared.capability_manifest``,
``shared.fleet_coordination``), so renaming a store, a prefix, a suffix or a
fleet-state file there moves the guard with it.

Pure ``ast``: no I/O, and it never parses. :func:`python_findings` takes an
already-parsed module, so the gate walks the trees the session's
``first_party_tree`` fixture built (CONTRIBUTING.md §2).

What counts, and what is silent
-------------------------------
A finding needs a LITERAL trigger. Every string that is not a docstring is
judged once, as its template: a plain string's template is its value, and an
f-string's template is its constant parts joined with ``{}`` for each
placeholder. The parts of an f-string are never judged alone, so
``f'{root}/data/escalations'`` is one finding, not one per part. A value the
scanner cannot read statically produces no finding: ``startswith(NAME)``,
``error_type == NAME``, a path built from parts (``Path(root) / 'data' /
'escalations'``) and a dict built key by key are all silent. A false RED in a
whole-tree gate blocks every merge and trains reviewers to bless rows unread,
so doubt resolves to silence (the task 4891 convention); the seeded fixtures in
``test_shared_leaf_spellings.py`` prove each family still fires on its literal
form.

Shell files are read as literal lines, see :func:`shell_findings`. Each family
keeps its line pattern beside its Python matcher in one family table, so adding
a family is one row.
"""

from __future__ import annotations

import ast
import re
from collections.abc import Callable, Iterable, Mapping
from enum import StrEnum
from pathlib import PurePosixPath
from types import MappingProxyType
from typing import NamedTuple

from occurrence_keys import occurrence_keys
from shared.agent_identity import AGENT_KIND_PREFIXES, AgentKind
from shared.capability_manifest import MD_TWIN_SUFFIX, SIDECAR_SUFFIX
from shared.fleet_coordination import HEARTBEAT_DIR, PROTECTED_FILES
from shared.merge_subject import format_merge_subject
from shared.project_layout import (
    ESCALATION_QUEUE_RELPATH,
    RECONCILIATION_ESCALATION_QUEUE_RELPATH,
    StrPath,
    park_eviction_requests_db,
    runs_db,
    scheduler_overrides_db,
    scheduler_state_json,
    tasks_db,
)

__all__ = [
    'HOMES',
    'Family',
    'Finding',
    'describe',
    'finding_keys',
    'in_scope',
    'python_findings',
    'shell_findings',
]


class Family(StrEnum):
    """One shared-leaf fact whose spelling has a single home."""

    ESCALATION_QUEUE_PATH = 'escalation-queue-path'
    RECONCILIATION_ESCALATION_QUEUE_PATH = 'reconciliation-escalation-queue-path'
    RUNS_DB_PATH = 'runs-db-path'
    TASKS_DB_PATH = 'tasks-db-path'
    SCHEDULER_STATE_JSON_PATH = 'scheduler-state-json-path'
    SCHEDULER_OVERRIDES_DB_PATH = 'scheduler-overrides-db-path'
    PARK_EVICTION_REQUESTS_DB_PATH = 'park-eviction-requests-db-path'
    MERGE_SUBJECT = 'merge-subject'
    RECON_STAGE_PREFIX = 'recon-stage-prefix'
    ERROR_TYPE_LITERAL = 'error-type-literal'
    MCP_INITIALIZE_HANDSHAKE = 'mcp-initialize-handshake'
    OVERRIDE_STORE_DDL = 'override-store-ddl'
    CAPABILITY_MANIFEST_SIDECAR_SUFFIX = 'capability-manifest-sidecar-suffix'
    CAPABILITY_MANIFEST_MD_TWIN_SUFFIX = 'capability-manifest-md-twin-suffix'
    FLEET_STATE_PATH = 'fleet-state-path'


class Finding(NamedTuple):
    relpath: str
    line: int
    family: Family
    literal: str


# --------------------------------------------------------------------------- #
# Spellings, derived from their homes
# --------------------------------------------------------------------------- #

_SHARED = 'shared/src/shared/'
_SENTINEL_ROOT = PurePosixPath('/sentinel-root')


def _store_name(store: Callable[[StrPath], object]) -> str:
    return PurePosixPath(str(store(_SENTINEL_ROOT))).name


def _merge_head_and_joiner() -> tuple[str, str]:
    branch, main = 'branch-sentinel', 'main-sentinel'
    head, found, rest = format_merge_subject(branch, main).partition(branch)
    if not (found and head and rest.endswith(main) and rest != main):
        raise RuntimeError(f'shared.merge_subject no longer renders <head><branch><joiner><main>: {head + found + rest!r}')
    return head, rest.removesuffix(main)


def _recon_stage_prefixes() -> tuple[str, ...]:
    prefixes = tuple(prefix for prefix, kind in AGENT_KIND_PREFIXES if kind is AgentKind.RECON_STAGE)
    if not prefixes:
        # An empty alternation compiles to a pattern that matches every shell line.
        raise RuntimeError(
            f'shared.agent_identity.AGENT_KIND_PREFIXES has no {AgentKind.RECON_STAGE.value!r} row; '
            'the recon-stage-prefix family has nothing to match'
        )
    return prefixes


def _fleet_state_relpaths() -> tuple[str, ...]:
    relpaths = tuple(sorted({file.relpath for file in (*PROTECTED_FILES, HEARTBEAT_DIR)}))
    if not relpaths:
        # An empty alternation compiles to a pattern that matches every shell line.
        raise RuntimeError('shared.fleet_coordination exposes no fleet-state file; the fleet-state-path family has nothing to match')
    return relpaths


_MERGE_HEAD, _MERGE_JOINER = _merge_head_and_joiner()
_RECON_STAGE_PREFIXES = _recon_stage_prefixes()
_FLEET_STATE_RELPATHS = _fleet_state_relpaths()

_WHITESPACE = re.compile(r'\s')
_CLASS_NAME = re.compile(r'[A-Z][a-z0-9]+(?:[A-Z][a-z0-9]*)+')
_DDL = re.compile(r'CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:overrides|park_eviction_requests)\b', re.IGNORECASE)
_MERGE_TEMPLATE = re.compile(
    r'(?:--grep=)?\^?' + re.escape(_MERGE_HEAD) + r'(?:[\w.-]+/|\{\w*\}' + re.escape(_MERGE_JOINER) + ')'
)
_PATH_CONSTRUCTORS = frozenset({'Path', 'PurePath', 'PurePosixPath'})
_HANDSHAKE_KEYS = frozenset({'protocolVersion', 'clientInfo'})
_HANDSHAKE_LITERAL = 'protocolVersion'
_ERROR_TYPE = 'error_type'
_COMPARE_OPS = (ast.Eq, ast.NotEq, ast.In, ast.NotIn)


# --------------------------------------------------------------------------- #
# The module being scanned
# --------------------------------------------------------------------------- #

class _Module:
    """A parsed module, with a parent map built only when a matcher asks for one."""

    def __init__(self, tree: ast.Module) -> None:
        self._tree = tree
        self._parents: dict[int, ast.AST] | None = None

    def parent(self, node: ast.AST) -> ast.AST | None:
        if self._parents is None:
            self._parents = {
                id(child): owner for owner in ast.walk(self._tree) for child in ast.iter_child_nodes(owner)
            }
        return self._parents.get(id(node))


def _str_values(node: ast.AST) -> list[str]:
    """The str constants of *node*: itself, or the elements of a tuple/list/set display."""
    elements = node.elts if isinstance(node, ast.Tuple | ast.List | ast.Set) else [node]
    return [element.value for element in elements if isinstance(element, ast.Constant) and isinstance(element.value, str)]


def _joined(values: Iterable[str]) -> str | None:
    """One site, one finding: the literals one call or comparison spells, joined with ', '."""
    return ', '.join(dict.fromkeys(values)) or None


def _terminal_name(node: ast.expr) -> str | None:
    """The id of a Name, the attr of an Attribute, otherwise None."""
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    return None


def _is_path_construction(node: ast.AST, owner: ast.AST | None) -> bool:
    """True when *node* is an operand of ``/`` or an argument that joins a path."""
    if isinstance(owner, ast.BinOp):
        return isinstance(owner.op, ast.Div)
    if not (isinstance(owner, ast.Call) and any(arg is node for arg in owner.args)):
        return False
    func = owner.func
    if _terminal_name(func) in _PATH_CONSTRUCTORS:
        return True
    if isinstance(func, ast.Attribute) and func.attr == 'joinpath':
        return True
    return isinstance(func, ast.Attribute) and func.attr == 'join' and _terminal_name(func.value) == 'path'


# --------------------------------------------------------------------------- #
# Template matchers: a judged string's template in, the finding's literal out
# --------------------------------------------------------------------------- #

TemplateMatcher = Callable[[str, ast.expr, _Module], str | None]
NodeMatcher = Callable[[ast.AST], str | None]


def _path_components(*relpaths: str) -> TemplateMatcher:
    """A whitespace-free template holding any of *relpaths* as whole path components."""
    pattern = re.compile(r'(?:^|/)(?:' + '|'.join(map(re.escape, relpaths)) + r')(?:/|$)')

    def match(template: str, node: ast.expr, module: _Module) -> str | None:
        if _WHITESPACE.search(template) or not pattern.search(template):
            return None
        return template

    return match


def _file_store_boundary(name: str) -> re.Pattern[str]:
    """'/<name>' not followed by a word character or '.': a WAL sidecar or URI query still counts.

    The one boundary both a Python template and a shell line are judged by.
    """
    return re.compile('/' + re.escape(name) + r'(?![\w.])')


def _file_store(name: str, boundary: re.Pattern[str]) -> TemplateMatcher:
    def match(template: str, node: ast.expr, module: _Module) -> str | None:
        if _WHITESPACE.search(template):
            return None
        if boundary.search(template):
            return template
        if template == name and _is_path_construction(node, module.parent(node)):
            return template
        return None

    return match


def _merge_subject(template: str, node: ast.expr, module: _Module) -> str | None:
    return template if _MERGE_TEMPLATE.match(template) else None


def _override_store_ddl(template: str, node: ast.expr, module: _Module) -> str | None:
    match = _DDL.search(template)
    return None if match is None else match.group(0)


def _suffix(suffix: str) -> TemplateMatcher:
    def match(template: str, node: ast.expr, module: _Module) -> str | None:
        if _WHITESPACE.search(template) or suffix not in template:
            return None
        return template

    return match


# --------------------------------------------------------------------------- #
# Node matchers: a call, comparison or dict display in, the literal out
# --------------------------------------------------------------------------- #

def _recon_stage_prefix(node: ast.AST) -> str | None:
    if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == 'startswith'):
        return None
    if not node.args:
        return None
    return _joined(value for value in _str_values(node.args[0]) if value.startswith(_RECON_STAGE_PREFIXES))


def _is_error_type_key(node: ast.expr) -> bool:
    return isinstance(node, ast.Constant) and node.value == _ERROR_TYPE


def _is_error_type_operand(node: ast.expr) -> bool:
    """``error_type``, ``x.error_type``, ``x['error_type']`` or ``x.get('error_type', ...)``."""
    if isinstance(node, ast.Name | ast.Attribute):
        return _terminal_name(node) == _ERROR_TYPE
    if isinstance(node, ast.Subscript):
        return _is_error_type_key(node.slice)
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == 'get':
        return bool(node.args) and _is_error_type_key(node.args[0])
    return False


def _error_type_literal(node: ast.AST) -> str | None:
    if not isinstance(node, ast.Compare):
        return None
    operands = [node.left, *node.comparators]
    codes: list[str] = []
    for op, left, right in zip(node.ops, operands[:-1], operands[1:], strict=True):
        if not isinstance(op, _COMPARE_OPS):
            continue
        for subject, value in ((left, right), (right, left)):
            if _is_error_type_operand(subject):
                codes.extend(code for code in _str_values(value) if _CLASS_NAME.fullmatch(code))
    return _joined(codes)


def _mcp_initialize_handshake(node: ast.AST) -> str | None:
    if not isinstance(node, ast.Dict):
        return None
    keys = {key.value for key in node.keys if isinstance(key, ast.Constant) and isinstance(key.value, str)}
    return _HANDSHAKE_LITERAL if keys >= _HANDSHAKE_KEYS else None


# --------------------------------------------------------------------------- #
# The family table: one row per family
# --------------------------------------------------------------------------- #

class _OnTemplate(NamedTuple):
    """Judge every non-docstring string by its template."""

    match: TemplateMatcher


class _OnNode(NamedTuple):
    """Judge every node of one type."""

    node_type: type[ast.AST]
    match: NodeMatcher


class _Rule(NamedTuple):
    home: str
    python: _OnTemplate | _OnNode
    shell: re.Pattern[str]


_PROJECT_LAYOUT_HOME = _SHARED + 'project_layout.py'
_CAPABILITY_MANIFEST_HOME = _SHARED + 'capability_manifest.py'


def _path_components_rule(*relpaths: str, home: str = _PROJECT_LAYOUT_HOME) -> _Rule:
    """In a shell line: any of *relpaths* after the line start, '/', a quote, '=', ':' or a blank."""
    alternation = '|'.join(map(re.escape, relpaths))
    line = re.compile(r'(?:^|[/\'"=:\s])(?:' + alternation + r')(?![\w.-])')
    return _Rule(home, _OnTemplate(_path_components(*relpaths)), line)


def _suffix_rule(suffix: str) -> _Rule:
    """A whitespace-free template, or any shell line, holding *suffix*."""
    return _Rule(_CAPABILITY_MANIFEST_HOME, _OnTemplate(_suffix(suffix)), re.compile(re.escape(suffix)))


def _file_store_rule(store: Callable[[StrPath], object]) -> _Rule:
    """A Python template and a shell line share one boundary, see :func:`_file_store_boundary`."""
    name = _store_name(store)
    boundary = _file_store_boundary(name)
    return _Rule(_PROJECT_LAYOUT_HOME, _OnTemplate(_file_store(name, boundary)), boundary)


_MERGE_LINE = re.compile(re.escape(_MERGE_HEAD) + r'(?:[\w.-]+/|\$\{?\w+\}?' + re.escape(_MERGE_JOINER) + ')')
_RECON_STAGE_LINE = re.compile(
    '|'.join(rf'\^{re.escape(prefix)}|{re.escape(prefix)}\*' for prefix in _RECON_STAGE_PREFIXES)
)
_QUOTE = r'\\?["\']'
_ERROR_TYPE_LINE = re.compile(
    re.escape(_ERROR_TYPE) + r'["\'\]]*\s*[!=]=\s*' + _QUOTE + _CLASS_NAME.pattern + _QUOTE
)
_HANDSHAKE_LINE = re.compile(''.join(rf'(?=.*\b{key}\b)' for key in sorted(_HANDSHAKE_KEYS)))

_RULES: Mapping[Family, _Rule] = MappingProxyType({
    Family.ESCALATION_QUEUE_PATH: _path_components_rule(ESCALATION_QUEUE_RELPATH),
    Family.RECONCILIATION_ESCALATION_QUEUE_PATH: _path_components_rule(RECONCILIATION_ESCALATION_QUEUE_RELPATH),
    Family.RUNS_DB_PATH: _file_store_rule(runs_db),
    Family.TASKS_DB_PATH: _file_store_rule(tasks_db),
    Family.SCHEDULER_STATE_JSON_PATH: _file_store_rule(scheduler_state_json),
    Family.SCHEDULER_OVERRIDES_DB_PATH: _file_store_rule(scheduler_overrides_db),
    Family.PARK_EVICTION_REQUESTS_DB_PATH: _file_store_rule(park_eviction_requests_db),
    Family.MERGE_SUBJECT: _Rule(_SHARED + 'merge_subject.py', _OnTemplate(_merge_subject), _MERGE_LINE),
    Family.RECON_STAGE_PREFIX: _Rule(
        _SHARED + 'agent_identity.py', _OnNode(ast.Call, _recon_stage_prefix), _RECON_STAGE_LINE
    ),
    Family.ERROR_TYPE_LITERAL: _Rule(
        _SHARED + 'mcp_envelope.py', _OnNode(ast.Compare, _error_type_literal), _ERROR_TYPE_LINE
    ),
    Family.MCP_INITIALIZE_HANDSHAKE: _Rule(
        _SHARED + 'mcp_session.py', _OnNode(ast.Dict, _mcp_initialize_handshake), _HANDSHAKE_LINE
    ),
    Family.OVERRIDE_STORE_DDL: _Rule(_SHARED + 'scheduler_overrides.py', _OnTemplate(_override_store_ddl), _DDL),
    Family.CAPABILITY_MANIFEST_SIDECAR_SUFFIX: _suffix_rule(SIDECAR_SUFFIX),
    Family.CAPABILITY_MANIFEST_MD_TWIN_SUFFIX: _suffix_rule(MD_TWIN_SUFFIX),
    Family.FLEET_STATE_PATH: _path_components_rule(*_FLEET_STATE_RELPATHS, home=_SHARED + 'fleet_coordination.py'),
})

#: Each family's home: the one module allowed to spell its fact.
HOMES: Mapping[Family, str] = MappingProxyType({family: rule.home for family, rule in _RULES.items()})

_TEMPLATE_RULES: tuple[tuple[Family, TemplateMatcher], ...] = tuple(
    (family, rule.python.match) for family, rule in _RULES.items() if isinstance(rule.python, _OnTemplate)
)
_NODE_RULES: Mapping[type[ast.AST], tuple[tuple[Family, NodeMatcher], ...]] = MappingProxyType({
    node_type: tuple(
        (family, rule.python.match)
        for family, rule in _RULES.items()
        if isinstance(rule.python, _OnNode) and rule.python.node_type is node_type
    )
    for node_type in {rule.python.node_type for rule in _RULES.values() if isinstance(rule.python, _OnNode)}
})
_FAMILY_ORDER: Mapping[Family, int] = MappingProxyType({family: index for index, family in enumerate(Family)})


# --------------------------------------------------------------------------- #
# Walking a module
# --------------------------------------------------------------------------- #

_DOCSTRING_OWNERS = (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)


def _docstring(owner: ast.AST) -> ast.AST | None:
    body = owner.body if isinstance(owner, _DOCSTRING_OWNERS) else []
    first = body[0] if body else None
    if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant) and isinstance(first.value.value, str):
        return first.value
    return None


def _fstring_parts(node: ast.JoinedStr) -> Iterable[ast.AST]:
    for value in node.values:
        if isinstance(value, ast.Constant):
            yield value
        elif isinstance(value, ast.FormattedValue) and isinstance(value.format_spec, ast.JoinedStr):
            yield value.format_spec
            yield from _fstring_parts(value.format_spec)


def _template(node: ast.AST) -> str | None:
    """A string's template: a str constant's value, or an f-string's constant parts with ``{}`` per placeholder."""
    if isinstance(node, ast.Constant):
        return node.value if isinstance(node.value, str) else None
    if isinstance(node, ast.JoinedStr):
        return ''.join(
            value.value if isinstance(value, ast.Constant) and isinstance(value.value, str) else '{}'
            for value in node.values
        )
    return None


def python_findings(relpath: str, tree: ast.Module) -> list[Finding]:
    """Every second spelling *tree* holds, in source order; *relpath* is posix, repo-relative."""
    module = _Module(tree)
    not_judged: set[int] = set()
    found: list[tuple[int, int, int, Finding]] = []

    def add(node: ast.AST, family: Family, literal: str | None) -> None:
        if literal is not None and relpath != HOMES[family]:
            line, col = getattr(node, 'lineno', 0), getattr(node, 'col_offset', 0)
            found.append((line, col, _FAMILY_ORDER[family], Finding(relpath, line, family, literal)))

    # ast.walk is breadth-first, so a docstring or an f-string part is marked
    # before it is visited. Dispatch on the exact node type: this loop visits
    # every node of the tree.
    for node in ast.walk(tree):
        node_type = type(node)
        if node_type is ast.Constant or node_type is ast.JoinedStr:
            if id(node) in not_judged:
                continue
            if isinstance(node, ast.JoinedStr):
                not_judged.update(id(part) for part in _fstring_parts(node))
            template = _template(node)
            if template is not None and isinstance(node, ast.expr):
                for family, template_match in _TEMPLATE_RULES:
                    add(node, family, template_match(template, node, module))
        elif node_type in _DOCSTRING_OWNERS:
            docstring = _docstring(node)
            if docstring is not None:
                not_judged.add(id(docstring))
        else:
            for family, node_match in _NODE_RULES.get(node_type, ()):
                add(node, family, node_match(node))
    return [entry[-1] for entry in sorted(found, key=lambda entry: entry[:3])]


def shell_findings(relpath: str, text: str) -> list[Finding]:
    """Every second spelling in a shell script's lines; a line whose first non-blank is '#' is skipped.

    A line matching a family's pattern is one finding of that family however
    often it matches, and the finding's literal is the stripped line.
    """
    findings: list[Finding] = []
    for number, line in enumerate(text.splitlines(), start=1):
        stripped = line.strip()
        if not stripped or stripped.startswith('#'):
            continue
        for family, rule in _RULES.items():
            if relpath != rule.home and rule.shell.search(line):
                findings.append(Finding(relpath, number, family, stripped))
    return findings


# --------------------------------------------------------------------------- #
# Scope, keys and messages
# --------------------------------------------------------------------------- #

_SCANNED_SUFFIXES = frozenset({'.py', '.sh'})
_TEST_DIRS = frozenset({'tests', 'test'})
_EXCLUDED_TOP = 'plans'


def in_scope(relpath: str) -> bool:
    """True for a tracked non-test ``.py`` or ``.sh`` file outside ``plans/``.

    A file under a ``tests`` or ``test`` directory is a test file. Outside one,
    only a ``.py`` is a test file by its name (``test_*.py``, ``*_test.py``,
    ``conftest.py``); a ``test_*.sh`` scaffold there is scanned.
    """
    path = PurePosixPath(relpath)
    if path.suffix not in _SCANNED_SUFFIXES or path.parts[0] == _EXCLUDED_TOP:
        return False
    if _TEST_DIRS.intersection(path.parts[:-1]):
        return False
    is_test_module = path.name == 'conftest.py' or path.name.startswith('test_') or path.stem.endswith('_test')
    return not (path.suffix == '.py' and is_test_module)


def finding_keys(findings: Iterable[Finding]) -> list[str]:
    """``<relpath>::<family>::<literal>`` per finding, the n-th repeat suffixed ``#<n>``; no line numbers.

    Built by :func:`occurrence_keys.occurrence_keys`, the helper
    test_repo_guards_governed_lists.py builds its other governed lists' keys
    with, so every key in this directory has one shape.
    """
    return occurrence_keys((finding.relpath, finding.family, finding.literal) for finding in findings)


def describe(finding: Finding) -> str:
    return (
        f'{finding.relpath}:{finding.line}: [{finding.family}] {finding.literal!r} '
        f'is spelled outside its home {HOMES[finding.family]}'
    )
