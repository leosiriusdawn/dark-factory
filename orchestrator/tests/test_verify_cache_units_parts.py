"""The parts a test-unit recording is made of (``verify_cache.units.parts``): a set of observations as
one value, and the tables a document writes its repeated parts through."""

from __future__ import annotations

from dataclasses import replace

import pytest
from _verify_cache_test_units import OBSERVATIONS, run

from orchestrator.verify_cache.units.parts import ObservationSet, PartsReader, PartsWriter

#: What a store already keeps OBSERVATIONS under: the sha256 of their canonical JSON.
_STORED_DIGEST = 'e761be06d9687c94e622ec3cf264a50720cab5aee1fdfd70ab59f2f991c57347'


def _read(writer: PartsWriter) -> PartsReader:
    return PartsReader(writer.to_wire(), 'parts')


class TestObservationSet:
    def test_a_set_equals_and_hashes_as_the_tuple_of_its_observations(self) -> None:
        observations = ObservationSet.of(OBSERVATIONS)

        assert observations == OBSERVATIONS and hash(observations) == hash(OBSERVATIONS)
        assert {OBSERVATIONS: 'found'}[observations] == 'found'
        assert ObservationSet.of(observations) is observations

    def test_equal_sets_have_one_digest_and_sets_differing_in_one_answer_two(self) -> None:
        first, *rest = OBSERVATIONS
        changed = (replace(first, answer='blob:2f 100644'), *rest)

        digest = ObservationSet.of(OBSERVATIONS).digest

        assert digest == ObservationSet.of(list(OBSERVATIONS)).digest
        assert digest != ObservationSet.of(changed).digest

    def test_a_digest_is_the_one_a_store_already_keeps_the_set_under(self) -> None:
        assert ObservationSet.of(OBSERVATIONS).digest == _STORED_DIGEST

    def test_a_dumped_set_loads_back_equal(self) -> None:
        observations = ObservationSet.of(OBSERVATIONS)

        assert ObservationSet.load(observations.dump(), 'a set') == observations

    @pytest.mark.parametrize('text', ['{}', '[{"kind": "smell", "path": "a", "answer": "b"}]', '[1]', '['],
                             ids=['no-list', 'unknown-kind', 'no-observation', 'no-json'])
    def test_text_that_is_no_set_is_refused(self, text: str) -> None:
        with pytest.raises((TypeError, ValueError)):
            ObservationSet.load(text, 'a set')


class TestTheTables:
    def test_a_part_written_twice_gets_one_number_and_is_written_once(self) -> None:
        writer = PartsWriter()
        first, second = run(), run()

        assert writer.observations(first.observations) == writer.observations(second.observations) == 0
        assert writer.observations(OBSERVATIONS[:1]) == 1
        assert writer.launch(first.launch) == writer.launch(second.launch) == 0
        assert writer.command(first.command) == writer.command(second.command)

        wire = writer.to_wire()
        assert {name: len(table) for name, table in wire.items()} == {
            'observations': 2, 'observation_sets': 2, 'variables': 1, 'launches': 1,
        }

    def test_a_part_is_read_back_by_its_number_as_one_object(self) -> None:
        writer = PartsWriter()
        recorded = run()
        observations, launch = writer.observations(recorded.observations), writer.launch(recorded.launch)
        command = writer.command(recorded.command)

        reader = _read(writer)

        assert reader.observations(observations, 'a run') == recorded.observations
        assert reader.observations(observations, 'a run') is reader.observations(observations, 'another run')
        assert reader.launch(launch, 'a run') == recorded.launch
        assert reader.command(command, 'a run.command') == recorded.command

    @pytest.mark.parametrize('number', [1, -1, True, '0', None])
    def test_a_number_the_tables_do_not_hold_is_refused_naming_the_field(self, number: object) -> None:
        writer = PartsWriter()
        writer.observations(OBSERVATIONS)
        writer.launch(run().launch)
        reader = _read(writer)

        with pytest.raises((TypeError, ValueError), match='run.observations'):
            reader.observations(number, 'run.observations')
        with pytest.raises((TypeError, ValueError), match='run.launch'):
            reader.launch(number, 'run.launch')

    @pytest.mark.parametrize(('table', 'entry', 'named'), [
        ('observations', {'kind': 'tracked', 'path': 'a'}, 'observations[0]'),
        ('observation_sets', [7], 'observation_sets[0]'),
        ('observation_sets', 0, 'observation_sets[0]'),
        ('variables', ['PATH'], 'variables[0]'),
        ('variables', ['PATH', 1], 'variables[0]'),
        ('launches', {'files': {}, 'facts': {}}, 'launches[0]'),
    ])
    def test_a_table_entry_of_the_wrong_shape_is_refused_naming_it(self, table: str, entry: object, named: str) -> None:
        wire = {**PartsWriter().to_wire(), table: [entry]}

        with pytest.raises((TypeError, ValueError)) as caught:
            PartsReader(wire, 'parts')

        assert f'parts.{named}' in str(caught.value), str(caught.value)


class TestAStartInAHash:
    def test_equal_launches_hash_alike_and_one_changed_variable_does_not(self) -> None:
        first, second = run().launch, run().launch
        moved = replace(first, start=replace(first.start, env={'PATH': '/bin'}))

        assert hash(first) == hash(replace(second, start=replace(second.start, env=dict(second.start.env))))
        assert len({first, second, moved}) == 2
