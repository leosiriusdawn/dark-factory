"""No reconciliation or recon_state module matches ``flag_type`` against an ad-hoc vocabulary.

``flag_type`` is LLM-authored, so every vocabulary a recon filter acts on is a
``FlagTypeFamily``: its matching rule is declared data, and its misses are
logged as drift.  This guard (PRD S13 C2, task 9734) scans both packages'
syntax for the forms that bypass that.  It flags any of these as a vocabulary
operand: a str constant, a set/tuple/list literal of str constants (bare or
wrapped in ``frozenset``/``set``/``tuple``/``list``), or a module-level name
bound to one.  The forms are:

- ``compare``: ``==``, ``!=``, ``in`` or ``not in`` between a vocabulary
  operand and a flag_type expression, either side;
- ``module_constant``: the same compare where the operand is a module-level
  name;
- ``any_loop``: ``any(tok in <flag_type expr> for tok in <collection>)``, or
  the same loop calling a ``str_method`` per token;
- ``helper_call``: a call passed both a flag_type expression and a collection
  operand, such as ``contains_any_casefolded(flag.get('flag_type'), STEMS)``;
- ``str_method``: a ``startswith``/``endswith``/``find``/``rfind``/``index``/
  ``rindex``/``count`` call on a flag_type expression passed a vocabulary
  operand;
- ``match_case``: a ``match`` statement on a flag_type expression with a
  str-constant ``case`` pattern.

A flag_type expression is one containing a name or attribute whose identifier
contains ``flag_type``, an ``X.get('flag_type')`` or an ``X['flag_type']``.  A
bare ``'flag_type'`` constant is a key name, not a value.

The module that defines ``FlagTypeFamily`` is skipped by its own path, never
by a name list: it is the mechanism every other module calls.
"""

from __future__ import annotations

import ast
import inspect
import textwrap
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

import pytest
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

import fused_memory.recon_state
import fused_memory.reconciliation
from fused_memory.recon_state.flag_identity import FlagTypeFamily

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT), pytest.mark.medium]

ViolationForm = Literal[
    'compare',
    'module_constant',
    'any_loop',
    'helper_call',
    'str_method',
    'match_case',
]

_COMPARE_OPS = (ast.Eq, ast.NotEq, ast.In, ast.NotIn)
_COLLECTION_BUILDERS = frozenset({'frozenset', 'set', 'tuple', 'list'})
_STR_SEARCH_METHODS = frozenset(
    {'startswith', 'endswith', 'find', 'rfind', 'index', 'rindex', 'count'}
)
_KEY = 'flag_type'


@dataclass(frozen=True)
class Violation:
    path: Path
    line: int
    form: ViolationForm
    source: str

    def __str__(self) -> str:
        return f'{self.path}:{self.line} {self.form} {self.source}'


def _is_str(node: ast.AST) -> bool:
    return isinstance(node, ast.Constant) and isinstance(node.value, str)


def _is_key(node: ast.AST) -> bool:
    return isinstance(node, ast.Constant) and node.value == _KEY


def _is_collection_literal(node: ast.AST) -> bool:
    if isinstance(node, (ast.Set, ast.Tuple, ast.List)):
        return bool(node.elts) and all(_is_str(e) for e in node.elts)
    return (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id in _COLLECTION_BUILDERS
        and len(node.args) == 1
        and not node.keywords
        and _is_collection_literal(node.args[0])
    )


@dataclass(frozen=True)
class _ModuleVocabularies:
    """The module-level names bound to a vocabulary literal, by kind."""

    strings: frozenset[str]
    collections: frozenset[str]

    @classmethod
    def of(cls, tree: ast.Module) -> _ModuleVocabularies:
        strings: set[str] = set()
        collections: set[str] = set()
        for stmt in tree.body:
            if isinstance(stmt, ast.Assign):
                targets, value = stmt.targets, stmt.value
            elif isinstance(stmt, ast.AnnAssign) and stmt.value is not None:
                targets, value = [stmt.target], stmt.value
            else:
                continue
            names = {t.id for t in targets if isinstance(t, ast.Name)}
            if _is_str(value):
                strings |= names
            elif _is_collection_literal(value):
                collections |= names
        return cls(frozenset(strings), frozenset(collections))

    def is_collection(self, node: ast.AST) -> bool:
        return _is_collection_literal(node) or (
            isinstance(node, ast.Name) and node.id in self.collections
        )

    def is_operand(self, node: ast.AST) -> bool:
        return _is_str(node) or self.is_collection(node) or (
            isinstance(node, ast.Name) and node.id in self.strings
        )


def _is_flag_type_expr(node: ast.AST) -> bool:
    for sub in ast.walk(node):
        if isinstance(sub, ast.Name) and _KEY in sub.id:
            return True
        if isinstance(sub, ast.Attribute) and _KEY in sub.attr:
            return True
        if (
            isinstance(sub, ast.Call)
            and isinstance(sub.func, ast.Attribute)
            and sub.func.attr == 'get'
            and sub.args
            and _is_key(sub.args[0])
        ):
            return True
        if isinstance(sub, ast.Subscript) and _is_key(sub.slice):
            return True
    return False


def _compare_form(node: ast.Compare, vocab: _ModuleVocabularies) -> ViolationForm | None:
    operands = [node.left, *node.comparators]
    for op, left, right in zip(node.ops, operands, operands[1:], strict=False):
        if not isinstance(op, _COMPARE_OPS):
            continue
        for operand, other in ((left, right), (right, left)):
            if vocab.is_operand(operand) and _is_flag_type_expr(other):
                return 'module_constant' if isinstance(operand, ast.Name) else 'compare'
    return None


def _is_flag_type_str_search(node: ast.AST) -> bool:
    return (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr in _STR_SEARCH_METHODS
        and _is_flag_type_expr(node.func.value)
    )


def _is_any_loop(node: ast.Call, vocab: _ModuleVocabularies) -> bool:
    if not (isinstance(node.func, ast.Name) and node.func.id == 'any' and len(node.args) == 1):
        return False
    gen = node.args[0]
    if not isinstance(gen, ast.GeneratorExp):
        return False
    elt = gen.elt
    tests_each_token = _is_flag_type_str_search(elt) or (
        isinstance(elt, ast.Compare)
        and [type(op) for op in elt.ops] == [ast.In]
        and _is_flag_type_expr(elt.comparators[0])
    )
    return tests_each_token and any(vocab.is_collection(g.iter) for g in gen.generators)


def _is_str_method(node: ast.Call, vocab: _ModuleVocabularies) -> bool:
    return _is_flag_type_str_search(node) and any(vocab.is_operand(a) for a in node.args)


def _is_helper_call(node: ast.Call, vocab: _ModuleVocabularies) -> bool:
    arguments = [*node.args, *(kw.value for kw in node.keywords)]
    return any(_is_flag_type_expr(a) for a in arguments) and any(
        vocab.is_collection(a) for a in arguments
    )


def _call_form(node: ast.Call, vocab: _ModuleVocabularies) -> ViolationForm | None:
    if _is_any_loop(node, vocab):
        return 'any_loop'
    if _is_str_method(node, vocab):
        return 'str_method'
    if _is_helper_call(node, vocab):
        return 'helper_call'
    return None


def _expression_form(
    node: ast.Compare | ast.Call, vocab: _ModuleVocabularies,
) -> ViolationForm | None:
    if isinstance(node, ast.Compare):
        return _compare_form(node, vocab)
    return _call_form(node, vocab)


def _is_vocabulary_match(node: ast.Match) -> bool:
    return _is_flag_type_expr(node.subject) and any(
        isinstance(pattern, ast.MatchValue) and _is_str(pattern.value)
        for case in node.cases
        for pattern in ast.walk(case.pattern)
    )


def scan_source(text: str, path: Path) -> list[Violation]:
    """Every ad-hoc flag_type vocabulary test in *text*, in line order."""
    tree = ast.parse(text, filename=str(path))
    vocab = _ModuleVocabularies.of(tree)

    def segment(node: ast.AST) -> str:
        return ast.get_source_segment(text, node) or ''

    found: list[Violation] = []
    for node in ast.walk(tree):
        if isinstance(node, (ast.Compare, ast.Call)) and (form := _expression_form(node, vocab)):
            found.append(Violation(path, node.lineno, form, segment(node)))
        elif isinstance(node, ast.Match) and _is_vocabulary_match(node):
            found.append(
                Violation(path, node.lineno, 'match_case', f'match {segment(node.subject)}')
            )
    return sorted(found, key=lambda v: v.line)


def scan_package(root: Path, *, mechanism_module: Path) -> list[Violation]:
    """Every violation under *root*, skipping exactly the file at *mechanism_module*."""
    skipped = mechanism_module.resolve()
    return [
        violation
        for path in sorted(root.rglob('*.py'))
        if path.resolve() != skipped
        for violation in scan_source(path.read_text(), path)
    ]


def _mechanism_module() -> Path:
    source = inspect.getsourcefile(FlagTypeFamily)
    if source is None:
        raise AssertionError('FlagTypeFamily has no source file to exclude')
    return Path(source)


def _report(violations: list[Violation]) -> str:
    return '\n'.join(str(v) for v in violations)


def _scan(source: str) -> list[Violation]:
    return scan_source(textwrap.dedent(source), Path('seeded.py'))


_B5_MODULE = """\
_TYPES = frozenset({'a', 'b'})
_STEMS = ('a', 'b')


def classify(flag_type):
    if flag_type == 'x':
        return 1
    if flag_type in {'a', 'b'}:
        return 2
    if 'strand' in flag_type:
        return 3
    if flag_type in _TYPES:
        return 4
    return any(tok in flag_type for tok in _STEMS)
"""


def test_a_seeded_module_is_reported_form_by_form_and_line_by_line(tmp_path):
    (tmp_path / 'seeded.py').write_text(_B5_MODULE)

    violations = scan_package(tmp_path, mechanism_module=_mechanism_module())

    assert [(v.line, v.form) for v in violations] == [
        (6, 'compare'),
        (8, 'compare'),
        (10, 'compare'),
        (12, 'module_constant'),
        (14, 'any_loop'),
    ], _report(violations)


_PRE_GAMMA_LIVE_SHAPES = {
    'absence': (
        """
        ABSENCE_FLAG_TYPES: frozenset[str] = frozenset({
            'task_absent',
            'phantom_task',
            'orphaned_knowledge',
        })

        def check(flag):
            flag_type = flag.get('flag_type')
            if flag_type in ABSENCE_FLAG_TYPES and flag.get('task_id') is not None:
                return True
        """,
        'module_constant',
        'flag_type in ABSENCE_FLAG_TYPES',
    ),
    'phantom_creation': (
        """
        PHANTOM_TASK_CREATION_FLAG_TYPES: frozenset[str] = frozenset({
            'phantom_tasks_created',
            'tasks_created_phantom',
        })

        def check(flags):
            for flag in flags:
                if flag.get('flag_type') not in PHANTOM_TASK_CREATION_FLAG_TYPES:
                    continue
        """,
        'module_constant',
        "flag.get('flag_type') not in PHANTOM_TASK_CREATION_FLAG_TYPES",
    ),
    'systemic_pattern': (
        """
        def check(flag):
            category = flag.get('category')
            flag_type = flag.get('flag_type')
            if category != 'systemic_pattern' and flag_type != 'systemic_pattern':
                return False
        """,
        'compare',
        "flag_type != 'systemic_pattern'",
    ),
    'cross_project': (
        """
        def check(finding):
            flag_type = finding.get('flag_type')
            category = finding.get('category')
            if flag_type != 'cross_project' and category != 'cross_project_routing':
                return False
        """,
        'compare',
        "flag_type != 'cross_project'",
    ),
    'stranded': (
        """
        STRANDED_FLAG_TOKEN_FAMILY: tuple[str, ...] = ('strand',)

        def check(flag):
            if contains_any_casefolded(flag.get('flag_type'), STRANDED_FLAG_TOKEN_FAMILY):
                return True
        """,
        'helper_call',
        "contains_any_casefolded(flag.get('flag_type'), STRANDED_FLAG_TOKEN_FAMILY)",
    ),
    'annotated_constant': (
        """
        _KINDS: frozenset[str] = frozenset({'a'})

        def check(flag_type):
            return flag_type in _KINDS
        """,
        'module_constant',
        'flag_type in _KINDS',
    ),
    'subscript_key': (
        "flag['flag_type'] == 'x'\n",
        'compare',
        "flag['flag_type'] == 'x'",
    ),
    'attribute': (
        "row.flag_type != 'x'\n",
        'compare',
        "row.flag_type != 'x'",
    ),
}


@pytest.mark.parametrize(
    ('source', 'form', 'reported'),
    list(_PRE_GAMMA_LIVE_SHAPES.values()),
    ids=list(_PRE_GAMMA_LIVE_SHAPES),
)
def test_each_pre_gamma_live_shape_is_reported(source, form, reported):
    violations = _scan(source)

    assert [(v.form, v.source) for v in violations] == [(form, reported)], _report(violations)


_IN_MODULE_EVASIONS = {
    'startswith_str': (
        "flag_type.startswith('phantom')\n",
        'str_method',
        "flag_type.startswith('phantom')",
    ),
    'startswith_tuple_on_get': (
        "flag.get('flag_type', '').startswith(('a', 'b'))\n",
        'str_method',
        "flag.get('flag_type', '').startswith(('a', 'b'))",
    ),
    'find_module_constant': (
        "_STEM = 'absen'\nflag_type.casefold().find(_STEM)\n",
        'str_method',
        'flag_type.casefold().find(_STEM)',
    ),
    'any_startswith_loop': (
        "any(flag_type.startswith(p) for p in ('a', 'b'))\n",
        'any_loop',
        "any(flag_type.startswith(p) for p in ('a', 'b'))",
    ),
    'match_statement': (
        """
        match flag.get('flag_type'):
            case 'task_absent' | 'phantom_task':
                pass
        """,
        'match_case',
        "match flag.get('flag_type')",
    ),
}


@pytest.mark.parametrize(
    ('source', 'form', 'reported'),
    list(_IN_MODULE_EVASIONS.values()),
    ids=list(_IN_MODULE_EVASIONS),
)
def test_each_in_module_evasion_is_reported(source, form, reported):
    violations = _scan(source)

    assert [(v.form, v.source) for v in violations] == [(form, reported)], _report(violations)


@pytest.mark.parametrize(
    'source',
    [
        "FAMILY.matches(flag.get('flag_type'))\n",
        'canonical_flag_type_family(row.flag_type) == flag_family\n',
        "logger.info('flag_type=%s', flag.get('flag_type'))\n",
        "category == 'systemic_pattern'\n",
        "'flag_type' in metadata\n",
        "FlagTypeFamily(name='x', spellings=frozenset({'a'}), drift_tokens=frozenset({'a'}))\n",
        'flag_type.startswith(prefix)\n',
        "description.startswith('phantom')\n",
        "match flag.get('category'):\n    case 'systemic_pattern':\n        pass\n",
        'match flag.get(\'flag_type\'):\n    case str(text):\n        pass\n',
    ],
    ids=[
        'family_matches',
        'ledger_row_canonical_compare',
        'logger_call',
        'category_compare',
        'key_membership',
        'family_construction',
        'str_method_on_a_parameter',
        'str_method_on_another_field',
        'match_on_another_field',
        'match_capturing_flag_type',
    ],
)
def test_an_allowed_form_is_not_reported(source):
    assert _scan(source) == []


def test_a_module_merely_named_like_the_mechanism_is_still_scanned(tmp_path):
    (tmp_path / 'flag_identity.py').write_text("flag_type == 'x'\n")

    violations = scan_package(tmp_path, mechanism_module=_mechanism_module())

    assert [v.path.name for v in violations] == ['flag_identity.py']


def test_only_the_file_at_the_mechanism_path_is_skipped(tmp_path):
    (tmp_path / 'mechanism.py').write_text("flag_type == 'x'\n")
    (tmp_path / 'other.py').write_text("flag_type == 'x'\n")

    violations = scan_package(tmp_path, mechanism_module=tmp_path / 'mechanism.py')

    assert [v.path.name for v in violations] == ['other.py']


@pytest.mark.parametrize(
    'package',
    [fused_memory.reconciliation, fused_memory.recon_state],
    ids=['reconciliation', 'recon_state'],
)
def test_a_recon_package_matches_flag_type_only_through_families(package):
    root = Path(package.__file__).parent

    violations = scan_package(root, mechanism_module=_mechanism_module())

    assert violations == [], _report(violations)
