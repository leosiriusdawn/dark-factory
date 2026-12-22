"""The ordered, pure refusal gates of ``resolve_issue`` and ``promote_to_l2``.

Pins ``escalation/src/escalation/ladder_gates.py``: the ``Refusal`` value and
``first_refusal`` contract, then each gate over an in-memory input with no
queue, then each table's order (its one home).
"""

from __future__ import annotations

from dataclasses import FrozenInstanceError

import pytest

from escalation.ladder_gates import Refusal, first_refusal


class TestRefusal:
    def test_response_is_facts_plus_code_and_gate(self) -> None:
        refusal = Refusal(gate='g', code='c', facts={'error': 'm', 'k': [1]})
        assert refusal.response() == {'error': 'm', 'k': [1], 'code': 'c', 'gate': 'g'}

    @pytest.mark.parametrize(
        ('kwargs', 'named'),
        [
            ({'gate': '', 'code': 'c', 'facts': {}}, 'gate'),
            ({'gate': 'g', 'code': '', 'facts': {}}, 'code'),
            ({'gate': 'g', 'code': 'c', 'facts': {'code': 'x'}}, "'code'"),
            ({'gate': 'g', 'code': 'c', 'facts': {'gate': 'x'}}, "'gate'"),
        ],
    )
    def test_construction_refuses_a_malformed_shape(self, kwargs, named) -> None:
        with pytest.raises(ValueError, match='Refusal') as info:
            Refusal(**kwargs)
        assert named in str(info.value)

    def test_is_frozen(self) -> None:
        refusal = Refusal(gate='g', code='c', facts={'error': 'm'})
        with pytest.raises(FrozenInstanceError):
            refusal.code = 'other'  # type: ignore[misc]

    def test_facts_cannot_be_changed_through_it_or_its_source(self) -> None:
        source = {'error': 'm'}
        refusal = Refusal(gate='g', code='c', facts=source)
        with pytest.raises(TypeError):
            refusal.facts['error'] = 'changed'  # type: ignore[index]
        source['error'] = 'changed'
        source['extra'] = 1
        assert refusal.response() == {'error': 'm', 'code': 'c', 'gate': 'g'}

    def test_from_response_splits_code_off_a_wire_dict(self) -> None:
        refusal = Refusal.from_response('g', {'error': 'm', 'code': 'c', 'x': 1})
        assert refusal == Refusal('g', 'c', {'error': 'm', 'x': 1})

    def test_from_response_refuses_a_payload_without_a_code(self) -> None:
        with pytest.raises(ValueError, match='my_gate'):
            Refusal.from_response('my_gate', {'error': 'm'})


class TestFirstRefusal:
    def test_an_empty_table_admits(self) -> None:
        assert first_refusal((), object()) is None

    def test_every_admitting_gate_is_asked_once_in_order(self) -> None:
        ctx = object()
        calls: list[tuple[str, object]] = []

        def recorder(name: str):
            def gate(seen: object) -> Refusal | None:
                calls.append((name, seen))
                return None
            return gate

        assert first_refusal((recorder('a'), recorder('b'), recorder('c')), ctx) is None
        assert calls == [('a', ctx), ('b', ctx), ('c', ctx)]

    def test_the_first_refusal_answers_and_later_gates_are_not_asked(self) -> None:
        calls: list[str] = []
        refused = Refusal(gate='b', code='no', facts={'error': 'no'})

        def admit_a(_ctx: object) -> Refusal | None:
            calls.append('a')
            return None

        def refuse_b(_ctx: object) -> Refusal | None:
            calls.append('b')
            return refused

        def admit_c(_ctx: object) -> Refusal | None:
            calls.append('c')
            return None

        assert first_refusal((admit_a, refuse_b, admit_c), object()) is refused
        assert calls == ['a', 'b']
