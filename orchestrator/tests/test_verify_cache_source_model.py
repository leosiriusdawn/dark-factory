"""The verify cache's per-file source model: statements, digests, references, scopes and fall-back places (task 13307)."""

from __future__ import annotations

import json
import types
from collections.abc import Iterator
from typing import Any

import pytest
from _verify_cache_source_fixtures import dedent_source

from orchestrator.verify_cache import source_model
from orchestrator.verify_cache.source_model import (
    FallbackReason,
    ImportBinding,
    Place,
    Reference,
    Scope,
    ScopeKind,
    SourceModel,
    StarImport,
    Statement,
    StatementKind,
    fallback_places,
    from_wire,
    model,
    to_wire,
)


def _model(text: str) -> SourceModel:
    return model(dedent_source(text))


def _binding(m: SourceModel, name: str) -> Statement:
    found = [statement for statement in m.statements if name in statement.binds]
    assert len(found) == 1, f'{name!r} is bound by {len(found)} statements'
    return found[0]


def _digest(text: str, name: str) -> str:
    return _binding(_model(text), name).digest


class TestStatements:
    @pytest.mark.parametrize(
        ('text', 'kind', 'binds'),
        [
            ('def f():\n    return 1\n', StatementKind.DEFINITION, ('f',)),
            ('async def f():\n    return 1\n', StatementKind.DEFINITION, ('f',)),
            ('class C:\n    pass\n', StatementKind.DEFINITION, ('C',)),
            ('x = 1\n', StatementKind.DEFINITION, ('x',)),
            ('x: int = 1\n', StatementKind.DEFINITION, ('x',)),
            ('x: int\n', StatementKind.DEFINITION, ('x',)),
            ('a, b = 1, 2\n', StatementKind.DEFINITION, ('a', 'b')),
            ('type X = int\n', StatementKind.DEFINITION, ('X',)),
            ('import a.b.c\n', StatementKind.IMPORT, ('a',)),
            ('from m import x as y, z\n', StatementKind.IMPORT, ('y', 'z')),
            ('if X:\n    def f():\n        pass\n', StatementKind.SIDE, ('f',)),
            ('try:\n    import a\nexcept ImportError:\n    a = None\n', StatementKind.SIDE, ('a',)),
            ('for i in range(3):\n    pass\n', StatementKind.SIDE, ('i',)),
            ('with open(p) as fh:\n    pass\n', StatementKind.SIDE, ('fh',)),
            ('print(1)\n', StatementKind.SIDE, ()),
            ('x += 1\n', StatementKind.SIDE, ('x',)),
            ('obj.attr = 1\n', StatementKind.SIDE, ()),
            ("d['k'] = 1\n", StatementKind.SIDE, ()),
            ('del x\n', StatementKind.SIDE, ()),
            ('assert x\n', StatementKind.SIDE, ()),
        ],
    )
    def test_classification_and_binds(self, text: str, kind: StatementKind, binds: tuple[str, ...]) -> None:
        (statement,) = _model(text).statements
        assert statement.kind is kind
        assert statement.binds == binds

    def test_statements_are_in_source_order(self) -> None:
        m = _model('import os\nx = 1\nprint(x)\ndef f():\n    pass\n')
        assert [s.kind for s in m.statements] == [
            StatementKind.IMPORT,
            StatementKind.DEFINITION,
            StatementKind.SIDE,
            StatementKind.DEFINITION,
        ]

    def test_function_digest_holds_for_a_body_edit(self) -> None:
        base = 'def f(a, b=1):\n    """Doc."""\n    return a + b\n'
        assert _digest(base, 'f') == _digest(base.replace('a + b', 'a - b'), 'f')

    @pytest.mark.parametrize(
        'edited',
        [
            '@cached\ndef f(a, b=1):\n    """Doc."""\n    return a + b\n',
            'def f(a, c=1):\n    """Doc."""\n    return a + c\n',
            'def f(a, b=2):\n    """Doc."""\n    return a + b\n',
            'def f(a, b=1) -> int:\n    """Doc."""\n    return a + b\n',
            'def f(a, b=1):\n    """Other doc."""\n    return a + b\n',
        ],
        ids=['decorator', 'signature', 'default', 'returns', 'docstring'],
    )
    def test_function_digest_moves_for_an_interface_edit(self, edited: str) -> None:
        base = 'def f(a, b=1):\n    """Doc."""\n    return a + b\n'
        assert _digest(base, 'f') != _digest(edited, 'f')

    _CLASS = (
        'class C(Base):\n'
        '    x: int = 0\n'
        '    def m(self, y: int) -> int:\n'
        '        return y\n'
        '    if FLAG:\n'
        '        def n(self):\n'
        '            return 1\n'
        '    class Inner:\n'
        '        def k(self):\n'
        '            return 2\n'
    )

    @pytest.mark.parametrize(
        ('old', 'new'),
        [('return y', 'return y + 1'), ('return 1', 'return 10'), ('return 2', 'return 20')],
        ids=['method', 'method-in-if', 'nested-class-method'],
    )
    def test_class_digest_holds_for_a_method_body_edit(self, old: str, new: str) -> None:
        assert _digest(self._CLASS, 'C') == _digest(self._CLASS.replace(old, new), 'C')

    @pytest.mark.parametrize(
        ('old', 'new'),
        [
            ('x: int = 0', 'x: int = 1'),
            ('def m(self, y: int)', 'def m(self, y: str)'),
            ('class C(Base):', '@dataclass\nclass C(Base):'),
            ('class C(Base):', 'class C(Other):'),
        ],
        ids=['field', 'method-signature', 'decorator', 'base'],
    )
    def test_class_digest_moves_for_an_interface_edit(self, old: str, new: str) -> None:
        assert _digest(self._CLASS, 'C') != _digest(self._CLASS.replace(old, new), 'C')

    def test_assignment_digest_moves_for_a_value_edit(self) -> None:
        assert _digest('x = compute(1)\n', 'x') != _digest('x = compute(2)\n', 'x')

    def test_side_statement_digest_holds_for_a_body_edit_of_a_function_inside_it(self) -> None:
        base = 'if FLAG:\n    def f():\n        return 1\n'
        assert _digest(base, 'f') == _digest(base.replace('return 1', 'return 2'), 'f')

    def test_side_statement_digest_moves_for_any_other_edit(self) -> None:
        base = 'if FLAG:\n    def f():\n        return 1\n'
        assert _digest(base, 'f') != _digest(base.replace('FLAG', 'OTHER'), 'f')

    def test_digests_hold_across_formatting_comments_and_line_shifts(self) -> None:
        base = 'def f(a, b=1):\n    return a + b\n\nX = [1, 2]\n'
        reformatted = '# a comment\nimport os\n\n\ndef f(a,\n      b = 1):  # trailing\n    return a+b\nX = [\n    1,\n    2,\n]\n'
        for name in ('f', 'X'):
            assert _digest(base, name) == _digest(reformatted, name)

    @pytest.mark.parametrize('source', [b'def f(:\n', b'x = 1\x00\n', b'\xff\xfe = 1\n'])
    def test_unparsable_source_gives_an_empty_model_naming_the_error(self, source: bytes) -> None:
        m = model(source)
        assert m.syntax_error
        assert m.statements == ()

    def test_parsable_source_has_no_syntax_error(self) -> None:
        assert _model('x = 1\n').syntax_error is None

    def test_source_that_parses_but_nests_too_deeply_to_model_names_modelling(self) -> None:
        m = model(('x = ' + '+'.join(['1'] * 3000) + '\n').encode())
        assert m.syntax_error is not None
        assert m.syntax_error.startswith('modelling failed: RecursionError')
        assert m.statements == ()

    def test_a_value_error_raised_while_modelling_is_not_recorded_as_unparsable(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def broken_digest(node: object, *, cut: bool) -> str:
            raise ValueError('modelling bug')

        monkeypatch.setattr(source_model, 'digest_of', broken_digest)
        with pytest.raises(ValueError, match='modelling bug'):
            model(b'x = 1\n')


def _refs(text: str, name: str) -> set[Reference]:
    return set(_binding(_model(text), name).references)


def _imports(text: str) -> dict[str, ImportBinding]:
    return {binding.name: binding for statement in _model(text).statements for binding in statement.imports}


class TestReferencesAndImports:
    def test_a_signature_refers_to_its_annotations_and_defaults_and_not_its_body(self) -> None:
        text = 'def g(x: c.T = DEFAULT) -> R:\n    return hidden(x)\n'
        assert _refs(text, 'g') == {Reference('c', ('T',)), Reference('DEFAULT', ()), Reference('R', ())}

    @pytest.mark.parametrize(
        ('text', 'expected'),
        [
            ('X = a.b(1).c\n', {Reference('a', ('b',))}),
            ('X = a.b[0]\n', {Reference('a', ('b',))}),
            ('X = a.b.c\n', {Reference('a', ('b', 'c'))}),
            ('X: T = V\n', {Reference('T', ()), Reference('V', ())}),
            ('class X(B):\n    f: T = V\n    def m(self, y: U) -> W:\n        return hidden\n',
             {Reference('B', ()), Reference('T', ()), Reference('V', ()), Reference('U', ()), Reference('W', ())}),
        ],
        ids=['call-stops-chain', 'subscript-stops-chain', 'chain', 'module-annotation', 'class-annotations'],
    )
    def test_references_are_attribute_chains_of_loaded_names(self, text: str, expected: set[Reference]) -> None:
        assert _refs(text, 'X') == expected

    def test_string_annotations_are_not_references(self) -> None:
        assert _refs("def h(x: 'Foo') -> 'Bar':\n    pass\n", 'h') == set()

    def test_each_imported_name_is_its_own_binding(self) -> None:
        one = _imports('from b import g\n')
        two = _imports('from b import g, h\n')
        assert set(two) == {'g', 'h'}
        assert two['g'].digest != two['h'].digest
        assert one['g'].digest == two['g'].digest

    def test_binding_shapes(self) -> None:
        plain = _imports('import a.b.c\n')['a']
        assert (plain.module, plain.level, plain.imported, plain.bound_module) == ('a.b.c', 0, None, 'a')
        aliased = _imports('import a.b as m\n')['m']
        assert (aliased.module, aliased.imported, aliased.bound_module) == ('a.b', None, 'a.b')
        from_ = _imports('from x.y import z as w\n')['w']
        assert (from_.module, from_.level, from_.imported) == ('x.y', 0, 'z')

    def test_relative_imports_record_level_and_module(self) -> None:
        bindings = _imports('from .. import q\nfrom .sib import r\n')
        assert (bindings['q'].module, bindings['q'].level, bindings['q'].imported) == ('', 2, 'q')
        assert (bindings['r'].module, bindings['r'].level, bindings['r'].imported) == ('sib', 1, 'r')

    @pytest.mark.parametrize('guard', ['TYPE_CHECKING', 'typing.TYPE_CHECKING'])
    def test_type_checking_imports_are_flagged_side_bindings(self, guard: str) -> None:
        m = _model(f'if {guard}:\n    if True:\n        import guarded\nelse:\n    import runtime\n')
        (statement,) = m.statements
        assert statement.kind is StatementKind.SIDE
        flags = {binding.name: binding.type_checking for binding in statement.imports}
        assert flags == {'guarded': True, 'runtime': False}

    def test_try_imports_are_not_flagged(self) -> None:
        bindings = _imports('try:\n    import fast\nexcept ImportError:\n    fast = None\n')
        assert bindings['fast'].type_checking is False

    def test_uses_are_the_chains_rooted_at_each_imported_name(self) -> None:
        m = _model('import a.b\nimport unused\nfrom m import k\n\ndef f():\n    a.b.f()\n    return a.b.K, k\n')
        assert m.uses == {'a': frozenset({('b', 'f'), ('b', 'K')}), 'unused': frozenset(), 'k': frozenset({()})}

    def test_star_imports_are_recorded_and_bind_nothing(self) -> None:
        (statement,) = _model('from .pkg import *\n').statements
        assert statement.binds == ()
        assert statement.imports == ()
        assert statement.stars == (StarImport(module='pkg', level=1, type_checking=False),)


_SCOPE_CORPUS = '''\
def top(a):
    def inner(b):
        return lambda c: c + b
    class Local:
        def method(self):
            return [x for x in range(3)]
    return inner, Local, (y for y in a)


class C:
    attr = (lambda: 1)()

    def m(self):
        return {k: v for k, v in {}.items()}

    @property
    def p(self):
        return 1

    @p.setter
    def p(self, value):
        self._p = value

    class Nested:
        def k(self):
            return {s for s in ()}


if True:
    def conditional():
        return sum(z for z in ())

square = lambda n: n * n
'''


def _code_qualnames(code: types.CodeType) -> Iterator[str]:
    yield code.co_qualname
    for const in code.co_consts:
        if isinstance(const, types.CodeType):
            yield from _code_qualnames(const)


class TestFunctionsAndNaming:
    def test_every_code_object_of_the_interpreter_names_a_scope(self) -> None:
        m = _model(_SCOPE_CORPUS)
        qualnames = set(_code_qualnames(compile(_SCOPE_CORPUS, 'corpus.py', 'exec')))
        unnamed = sorted(q for q in qualnames if m.scope_of(q) is None)
        assert unnamed == []

    @pytest.mark.parametrize(
        ('code_qualname', 'kind', 'qualname'),
        [
            ('<module>', ScopeKind.MODULE, '<module>'),
            ('<lambda>', ScopeKind.MODULE, '<module>'),
            ('top', ScopeKind.FUNCTION, 'top'),
            ('top.<locals>.inner', ScopeKind.FUNCTION, 'top.<locals>.inner'),
            ('top.<locals>.inner.<locals>.<lambda>', ScopeKind.FUNCTION, 'top.<locals>.inner'),
            ('top.<locals>.<genexpr>', ScopeKind.FUNCTION, 'top'),
            ('top.<locals>.Local', ScopeKind.CLASS, 'top.<locals>.Local'),
            ('top.<locals>.Local.method', ScopeKind.FUNCTION, 'top.<locals>.Local.method'),
            ('C', ScopeKind.CLASS, 'C'),
            ('C.<lambda>', ScopeKind.CLASS, 'C'),
            ('C.m', ScopeKind.FUNCTION, 'C.m'),
            ('C.p', ScopeKind.FUNCTION, 'C.p'),
            ('C.Nested', ScopeKind.CLASS, 'C.Nested'),
            ('C.Nested.k', ScopeKind.FUNCTION, 'C.Nested.k'),
            ('conditional', ScopeKind.FUNCTION, 'conditional'),
            ('conditional.<locals>.<genexpr>', ScopeKind.FUNCTION, 'conditional'),
            ('C.m.<locals>.<dictcomp>', ScopeKind.FUNCTION, 'C.m'),
        ],
    )
    def test_scope_of_folds_anonymous_code_into_its_named_scope(
        self, code_qualname: str, kind: ScopeKind, qualname: str
    ) -> None:
        assert _model(_SCOPE_CORPUS).scope_of(code_qualname) == Scope(kind, qualname)

    def test_an_unknown_qualname_names_no_scope(self) -> None:
        assert _model(_SCOPE_CORPUS).scope_of('nowhere') is None
        assert _model(_SCOPE_CORPUS).scope_of('top.<locals>.missing') is None

    def test_classes_are_listed_by_qualname(self) -> None:
        assert set(_model(_SCOPE_CORPUS).classes) == {'C', 'C.Nested', 'top.<locals>.Local'}

    def test_top_level_is_the_first_qualname_component(self) -> None:
        functions = _model(_SCOPE_CORPUS).functions
        assert functions['C.m'].top_level == 'C'
        assert functions['top.<locals>.inner'].top_level == 'top'
        assert functions['conditional'].top_level == 'conditional'

    @pytest.mark.parametrize(
        ('qualname', 'old', 'new'),
        [
            ('C.m', '{k: v for k, v in {}.items()}', '{}'),
            ('C.p', 'return 1\n', 'return 2\n'),
            ('C.p', 'self._p = value', 'self._q = value'),
            ('top.<locals>.inner', 'c + b', 'c - b'),
        ],
        ids=['method', 'property-getter', 'property-setter', 'nested-function'],
    )
    def test_body_digest_moves_for_a_body_edit(self, qualname: str, old: str, new: str) -> None:
        edited = _SCOPE_CORPUS.replace(old, new)
        assert edited != _SCOPE_CORPUS
        before = _model(_SCOPE_CORPUS).functions[qualname].body_digest
        assert _model(edited).functions[qualname].body_digest != before

    def test_body_digest_holds_for_an_edit_elsewhere(self) -> None:
        edited = _SCOPE_CORPUS.replace('return 1\n', 'return 2\n')
        assert _model(edited).functions['C.m'].body_digest == _model(_SCOPE_CORPUS).functions['C.m'].body_digest

    def test_function_references_are_loaded_names_it_does_not_bind(self) -> None:
        text = '''\
def f(p, *args, q=DEFAULT, **kw):
    global G
    G = 1
    local = helper(p)
    for i in items:
        pass
    with ctx() as w:
        pass
    try:
        pass
    except Err as e:
        pass
    if (n := compute()):
        pass
    match subject:
        case Point(x=mx):
            pass
    import os
    from pkg import thing
    def nested(z=NESTED_DEFAULT):
        return deep_inside
    @deco
    class K:
        pass
    fn = lambda lp: lp + lam_free
    return local, i, w, e, n, mx, os, thing, nested, K, fn, mod.attr.chain, args, kw, q
'''
        assert set(_model(text).functions['f'].references) == {
            Reference('G', ()),
            Reference('helper', ()),
            Reference('items', ()),
            Reference('ctx', ()),
            Reference('Err', ()),
            Reference('compute', ()),
            Reference('subject', ()),
            Reference('Point', ()),
            Reference('NESTED_DEFAULT', ()),
            Reference('deco', ()),
            Reference('lam_free', ()),
            Reference('mod', ('attr', 'chain')),
        }

    def test_local_imports_pair_each_import_with_the_chains_used_on_it(self) -> None:
        text = '''\
def f():
    import a.b
    from c import d
    import unused
    def g():
        import inner_only
    return a.b.x(), d.y
'''
        pairs = {(binding.name, rest) for binding, rest in _model(text).functions['f'].local_imports}
        assert pairs == {('a', ('b', 'x')), ('d', ('y',)), ('unused', ())}


def _places(text: str, path: str = 'pkg/mod.py') -> tuple[Place, ...]:
    return fallback_places(_model(text), path)


class TestFallbackPlaces:
    @pytest.mark.parametrize(
        ('call', 'reason'),
        [
            ('getattr(o, name)', FallbackReason.COMPUTED_GETATTR),
            ("getattr(o, f'x_{n}')", FallbackReason.COMPUTED_GETATTR),
            ('getattr(*pair)', FallbackReason.COMPUTED_GETATTR),
            ('hasattr(o, name)', FallbackReason.COMPUTED_HASATTR),
            ('setattr(o, name, 1)', FallbackReason.COMPUTED_SETATTR),
            ('delattr(o, name)', FallbackReason.COMPUTED_DELATTR),
            ('o.__dict__', FallbackReason.DUNDER_DICT),
            ("vars(o)['k']", FallbackReason.VARS),
            ('vars()', FallbackReason.VARS),
            ('globals()', FallbackReason.GLOBALS),
            ('locals()', FallbackReason.LOCALS),
            ('eval(text)', FallbackReason.EVAL),
            ('exec(text)', FallbackReason.EXEC),
            ('importlib.import_module(name)', FallbackReason.COMPUTED_IMPORT),
            ('import_module(name)', FallbackReason.COMPUTED_IMPORT),
            ('__import__(name)', FallbackReason.COMPUTED_IMPORT),
        ],
    )
    def test_each_reason_is_listed_under_its_function(self, call: str, reason: FallbackReason) -> None:
        assert _places(f'def f(o, name, n, pair, text):\n    return {call}\n') == (Place('pkg/mod.py', 'f', reason),)

    def test_a_dunder_dict_store_is_listed(self) -> None:
        text = 'class C:\n    def m(self):\n        self.__dict__[\'k\'] = 1\n'
        assert _places(text) == (Place('pkg/mod.py', 'C.m', FallbackReason.DUNDER_DICT),)

    def test_a_loop_variable_over_a_literal_tuple_is_still_computed(self) -> None:
        text = "def f(row):\n    for column in ('a', 'b'):\n        getattr(row, column)\n"
        assert _places(text) == (Place('pkg/mod.py', 'f', FallbackReason.COMPUTED_GETATTR),)

    def test_a_post_init_getattr_is_listed_under_the_method(self) -> None:
        text = 'class C:\n    def __post_init__(self):\n        for name in self.names:\n            getattr(self, name)\n'
        assert _places(text) == (Place('pkg/mod.py', 'C.__post_init__', FallbackReason.COMPUTED_GETATTR),)

    def test_a_module_getattr_is_listed(self) -> None:
        text = 'def __getattr__(name):\n    raise AttributeError(name)\n'
        assert _places(text) == (Place('pkg/mod.py', '__getattr__', FallbackReason.MODULE_GETATTR),)

    def test_a_method_named_getattr_is_not_a_module_getattr(self) -> None:
        assert _places('class C:\n    def __getattr__(self, name):\n        return 1\n') == ()

    @pytest.mark.parametrize(
        'call',
        [
            "getattr(o, 'x')",
            "getattr(o, 'x', None)",
            "hasattr(o, 'x')",
            "setattr(o, 'x', 1)",
            "importlib.import_module('pkg.mod')",
            "__import__('pkg')",
            'operator.attrgetter(name)',
            'self.vars()',
            'self.eval(text)',
        ],
    )
    def test_literal_or_unrelated_calls_are_not_listed(self, call: str) -> None:
        assert _places(f'def f(self, o, name, text):\n    return {call}\n') == ()

    def test_the_place_is_the_enclosing_scope(self) -> None:
        text = '''\
X = globals()


class C:
    Y = vars()

    def m(self):
        return locals()


def f():
    def g(name):
        return getattr(f, name)
    return lambda name: getattr(g, name)
'''
        assert _places(text) == (
            Place('pkg/mod.py', '<module>', FallbackReason.GLOBALS),
            Place('pkg/mod.py', 'C', FallbackReason.VARS),
            Place('pkg/mod.py', 'C.m', FallbackReason.LOCALS),
            Place('pkg/mod.py', 'f', FallbackReason.COMPUTED_GETATTR),
            Place('pkg/mod.py', 'f.<locals>.g', FallbackReason.COMPUTED_GETATTR),
        )

    def test_places_are_sorted_and_distinct(self) -> None:
        text = 'def f(o, a, b):\n    getattr(o, a)\n    getattr(o, b)\n    return eval(a)\n'
        places = _places(text)
        assert places == tuple(sorted(set(places)))
        assert len(places) == 2

    def test_unparsed_source_lists_nothing(self) -> None:
        assert fallback_places(model(b'def f(:\n'), 'x.py') == ()

    def test_every_place_carries_the_path_given(self) -> None:
        assert {place.path for place in _places('X = globals()\nY = eval(s)\n', 'other/path.py')} == {'other/path.py'}


_WIRE_CORPUS = '''\
"""Corpus."""
import os.path as osp
from . import sibling
from . pkg import *
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from heavy import Thing

X: int = osp.join('a', 'b')
counter = 0
counter += 1


class C(sibling.Base):
    field: Thing = None

    def method(self, name):
        import json
        return getattr(self, name), json.dumps(self.__dict__)


def __getattr__(name):
    return globals()[name]


square = lambda n: n * n
'''


def _plain(value: object) -> bool:
    if isinstance(value, dict):
        return all(isinstance(key, str) and _plain(item) for key, item in value.items())
    if isinstance(value, list):
        return all(_plain(item) for item in value)
    return value is None or isinstance(value, str | int | bool)


class TestWireForm:
    @pytest.mark.parametrize('source', [dedent_source(_WIRE_CORPUS), b'def f(:\n'], ids=['corpus', 'unparsed'])
    def test_round_trip(self, source: bytes) -> None:
        original = model(source)
        wire = to_wire(original)
        assert _plain(wire)
        assert json.loads(json.dumps(wire)) == wire
        assert from_wire(wire) == original

    def test_queries_answer_the_same_on_the_decoded_model(self) -> None:
        original = model(dedent_source(_WIRE_CORPUS))
        decoded = from_wire(json.loads(json.dumps(to_wire(original))))
        for qualname in ('<module>', 'C', 'C.method', 'C.method.<locals>.<genexpr>', '<lambda>', 'nowhere'):
            assert decoded.scope_of(qualname) == original.scope_of(qualname)
        for name in ('osp', 'sibling', 'Thing', 'X', 'counter', 'C', '__getattr__', 'square', 'absent'):
            assert decoded.binders(name) == original.binders(name)
        assert fallback_places(decoded, 'p.py') == fallback_places(original, 'p.py')
        assert len(fallback_places(original, 'p.py')) == 4

    def _wire(self) -> dict[str, Any]:
        wire = to_wire(model(dedent_source(_WIRE_CORPUS)))
        assert isinstance(wire, dict)
        return json.loads(json.dumps(wire))

    def test_a_missing_key_is_named(self) -> None:
        wire = self._wire()
        del wire['statements']
        with pytest.raises(TypeError, match='statements'):
            from_wire(wire)

    def test_an_extra_key_is_named(self) -> None:
        wire = self._wire()
        wire['bogus'] = 1
        with pytest.raises(TypeError, match='bogus'):
            from_wire(wire)

    def test_a_wrong_type_is_named(self) -> None:
        wire = self._wire()
        wire['syntax_error'] = 5
        with pytest.raises(TypeError, match='syntax_error'):
            from_wire(wire)

    def test_a_nested_wrong_type_is_named(self) -> None:
        wire = self._wire()
        wire['statements'][0]['digest'] = ['not', 'a', 'string']
        with pytest.raises(TypeError, match='digest'):
            from_wire(wire)

    def test_an_unknown_statement_kind_is_named(self) -> None:
        wire = self._wire()
        wire['statements'][0]['kind'] = 'nonsense'
        with pytest.raises(TypeError, match='kind'):
            from_wire(wire)

    def test_an_unknown_fallback_reason_is_named(self) -> None:
        wire = self._wire()
        wire['places'][0]['reason'] = 'nonsense'
        with pytest.raises(TypeError, match='reason'):
            from_wire(wire)
