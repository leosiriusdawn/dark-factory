"""The verify cache's per-file source model: statements, digests, references, scopes and fall-back places (task 13307)."""

from __future__ import annotations

import pytest
from _verify_cache_source_fixtures import dedent_source

from orchestrator.verify_cache.source_model import (
    ImportBinding,
    Reference,
    SourceModel,
    StarImport,
    Statement,
    StatementKind,
    model,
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
