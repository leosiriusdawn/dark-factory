"""The verify cache's per-file source model: statements, digests, references, scopes and fall-back places (task 13307)."""

from __future__ import annotations

import pytest
from _verify_cache_source_fixtures import dedent_source

from orchestrator.verify_cache.source_model import SourceModel, Statement, StatementKind, model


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
