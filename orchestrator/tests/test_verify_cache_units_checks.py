"""`orchestrator verify-cache units check`: what a waiting task is answered
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.6 Checks for a waiting task). The command lines are
those of reify's predicate tasks 12938 to 12940."""
from __future__ import annotations

import asyncio
import dataclasses
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import yaml
from _verify_cache_test_units import PROGRAM, rust_unit
from _verify_cache_units_sessions import report, reported, unit_report, verify_record
from click.testing import CliRunner, Result

from orchestrator.cli import main
from orchestrator.verify_cache import registry
from orchestrator.verify_cache.modes import VerifyRole
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import state
from orchestrator.verify_cache.units.store import TestUnitStore

RUST, INFRA = docs.TestUnitClass.RUST, docs.TestUnitClass.INFRA
LOG, ON = docs.ClassState.LOG, docs.ClassState.ON
NOT_YET = os.EX_TEMPFAIL
_HOUR, _DAY = timedelta(hours=1), timedelta(days=1)
_UNIT_OF = {RUST: rust_unit('beam::cantilever'), INFRA: 'scripts/check.sh'}
_LEFT_OUT = docs.LeftOutProgram(PROGRAM, ('beam::cantilever',), docs.BuildCitation(1, 7))


class _Project:
    """A project at tmp_path whose classes *allowed* are at auto, its store seeded as verifies leave it."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.now = datetime.now(UTC)
        self.allowed = (RUST,)

    def check(self, *words: str) -> Result:
        config = self.root / 'dark-factory-orchestrator.yaml'
        switches = {f'units_{unit_class}': 'auto' for unit_class in self.allowed}
        config.write_text(yaml.dump({'project_root': str(self.root), 'verify_cache': switches}))
        return CliRunner().invoke(main, ['verify-cache', 'units', 'check', *words, '--config', str(config)])

    def store(self, ago: timedelta = timedelta(0)) -> TestUnitStore:
        return TestUnitStore(registry.registry_db_path(self.root), clock=lambda: self.now - ago)

    def verify(
        self, unit_class: docs.TestUnitClass | None = RUST, *, ago: timedelta = _HOUR, host: str = 'runner-1',
        role: VerifyRole = 'merge', decision: docs.TestUnitDecision = docs.TestUnitDecision.WOULD_REPLAY,
        left_out: tuple[docs.LeftOutProgram, ...] = (), event: int = 7,
    ) -> None:
        """A verify admitted *ago* that decided one unit of *unit_class* so, or none."""
        shown = () if unit_class is None else (
            unit_report(_UNIT_OF[unit_class], unit_class=unit_class, decision=decision, cites=docs.Citation(1, 1)),)
        record = verify_record(
            reported(report(units=shown, left_out=left_out)), role=role, host=host, classes=frozenset(self.allowed))
        asyncio.run(self.store(ago).note_hosts(record))
        asyncio.run(self.store(ago).count_verify(record, evidence_event_id=event))

    def put(self, unit_class: docs.TestUnitClass, state_: docs.ClassState, *, ago: timedelta) -> None:
        """*unit_class* in *state_* since *ago*."""
        started = state.ClassRecord.started(unit_class, self.now - ago)
        asyncio.run(self.store().write_class_record(dataclasses.replace(started, state=state_)))


@pytest.fixture
def project(tmp_path: Path) -> _Project:
    return _Project(tmp_path)


class TestLive:
    def test_every_allowed_class_held_on_every_merge_host_is_a_yes_naming_each_event(self, project):
        project.allowed = (RUST, INFRA)
        for event, (unit_class, host) in enumerate(
            ((unit_class, host) for unit_class in project.allowed for host in ('runner-1', 'runner-2')), 20,
        ):
            project.verify(unit_class, host=host, event=event)

        answered = project.check('live')

        assert answered.exit_code == 0, answered.output
        for unit_class, host, event in ((RUST, 'runner-1', 20), (RUST, 'runner-2', 21), (INFRA, 'runner-1', 22), (INFRA, 'runner-2', 23)):
            assert any(unit_class in line and host in line and str(event) in line for line in answered.output.splitlines())

    def test_a_class_not_seen_held_on_one_merge_host_is_not_yet_naming_both(self, project):
        project.allowed = (RUST, INFRA)
        project.verify(RUST)
        project.verify(INFRA)
        project.verify(RUST, host='runner-2')

        answered = project.check('live')

        assert answered.exit_code == NOT_YET, answered.output
        [missing] = [line for line in answered.output.splitlines() if 'not' in line]
        assert 'infra' in missing and 'runner-2' in missing

    def test_a_host_whose_last_merge_verify_is_over_a_day_old_is_not_asked_about(self, project):
        project.verify(RUST)
        project.verify(None, host='runner-2', ago=_DAY + _HOUR)
        project.verify(None, host='runner-3', role='task')

        assert project.check('live').exit_code == 0

    def test_a_class_that_is_off_is_not_asked_about(self, project):
        project.verify(RUST)

        assert 'infra' not in project.check('live').output

    def test_no_merge_verify_in_the_last_day_is_not_yet(self, project):
        project.verify(RUST, ago=_DAY + _HOUR)

        answered = project.check('live')

        assert answered.exit_code == NOT_YET and 'merge verify' in answered.output

    def test_no_class_allowed_is_not_yet(self, project):
        project.verify(RUST)
        project.allowed = ()

        answered = project.check('live')

        assert answered.exit_code == NOT_YET and 'allow' in answered.output


class TestOn:
    _REPLAY = docs.TestUnitDecision.REPLAY

    def test_rust_on_with_a_replay_and_a_program_left_out_since_is_a_yes(self, project):
        project.put(RUST, ON, ago=2 * _HOUR)
        project.verify(RUST, decision=self._REPLAY, left_out=(_LEFT_OUT,), role='task', event=31)

        answered = project.check('on', 'rust')

        assert answered.exit_code == 0, answered.output
        assert '31' in answered.output

    @pytest.mark.parametrize(('since', 'before', 'missing'), [
        ({'decision': _REPLAY}, {}, 'left out'),
        ({'unit_class': None, 'left_out': (_LEFT_OUT,)}, {}, 'replayed'),
        ({'decision': _REPLAY}, {'left_out': (_LEFT_OUT,)}, 'left out'),
        ({'unit_class': None, 'left_out': (_LEFT_OUT,)}, {'decision': _REPLAY}, 'replayed'),
    ], ids=['nothing-left-out', 'nothing-replayed', 'left-out-only-before', 'replayed-only-before'])
    def test_rust_on_without_one_of_them_since_is_not_yet_naming_it(self, project, since, before, missing):
        if before:
            project.verify(**{'unit_class': None if 'left_out' in before else RUST, **before}, ago=3 * _HOUR)
        project.put(RUST, ON, ago=2 * _HOUR)
        project.verify(**since)

        answered = project.check('on', 'rust')

        assert answered.exit_code == NOT_YET, answered.output
        assert any(missing in line and 'no' in line for line in answered.output.splitlines()), answered.output

    def test_infra_needs_no_program_left_out(self, project):
        project.allowed = (INFRA,)
        project.put(INFRA, ON, ago=2 * _HOUR)
        project.verify(INFRA, decision=self._REPLAY)

        assert project.check('on', 'infra').exit_code == 0

    def test_a_class_in_log_is_not_yet_with_every_unmet_condition(self, project):
        project.put(RUST, LOG, ago=2 * _DAY)
        project.verify(RUST)

        answered = project.check('on', 'rust')

        assert answered.exit_code == NOT_YET, answered.output
        named = {condition for condition in state.Condition if f'{condition}: ' in answered.output}
        assert named == {state.Condition.MERGE_VERIFIES, state.Condition.CHECKS, state.Condition.CANARY}

    def test_a_class_the_configuration_does_not_allow_is_not_yet_saying_so(self, project):
        project.put(INFRA, ON, ago=2 * _HOUR)

        answered = project.check('on', 'infra')

        assert answered.exit_code == NOT_YET and 'units_infra' in answered.output


@pytest.mark.parametrize('words', [('live',), ('on', 'rust')], ids=' '.join)
class TestEitherCheck:
    def test_an_unreadable_registry_could_not_be_told(self, project, words):
        db_path = registry.registry_db_path(project.root)
        db_path.parent.mkdir(parents=True)
        db_path.write_bytes(b'this is not a sqlite database' * 64)

        answered = project.check(*words)

        assert answered.exit_code == 1 and 'not a database' in answered.output

    def test_a_missing_registry_is_not_yet_and_is_not_created(self, project, words):
        answered = project.check(*words)

        assert answered.exit_code == NOT_YET and 'nothing recorded yet' in answered.output
        assert not (project.root / 'data').exists()
