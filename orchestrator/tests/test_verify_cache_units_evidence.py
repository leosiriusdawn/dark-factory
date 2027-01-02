"""What is kept of a site's latest divergence, and what a task says of it (units/evidence.py;
plans/verify-result-cache-prd-a8-recorded-runs.md A8.6 step 3)."""
from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path

import pytest
from _verify_cache_test_units import NOW, OBSERVATIONS, PROGRAM, rust_unit
from _verify_cache_units_sessions import RUST

from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import evidence as ev
from orchestrator.verify_cache.units import parts

K = docs.DivergenceKind
_UNIT = rust_unit('beam::cantilever')
_NAME = 'fk-0123456789ab'
_FAILED, _PASSED = docs.LaterRunOutcome.FAILED, docs.LaterRunOutcome.PASSED


def _file(path: str, answer: str = 'sha256:aa 100644') -> parts.Observation:
    return parts.Observation(parts.ObservationKind.FILE, path, answer)


def _evidence(
    recorded: tuple[parts.Observation, ...] | None = OBSERVATIONS, ran: tuple[parts.Observation, ...] | None = OBSERVATIONS,
    later_runs: tuple[docs.LaterRunOutcome, ...] = (_FAILED, _FAILED), *, kind: docs.DivergenceKind = K.MISSED_INPUT,
) -> ev.Evidence:
    subject = PROGRAM if kind is K.WRONG_BUILD else _UNIT
    return ev.Evidence(docs.Divergence(
        kind, subject, RUST, None if recorded is None else parts.ObservationSet(recorded),
        None if ran is None else parts.ObservationSet(ran), later_runs), NOW)


def _wrong_build(recorded: docs.BuildOutcome, built: docs.BuildOutcome) -> ev.Evidence:
    evidence = _evidence(later_runs=(), kind=K.WRONG_BUILD)
    return replace(evidence, divergence=replace(evidence.divergence, outcomes=docs.OutcomesDiffer(recorded, built)))


@pytest.fixture
def files(tmp_path: Path) -> ev.EvidenceFiles:
    return ev.EvidenceFiles(tmp_path / 'divergences')


class TestKeeping:
    @pytest.mark.parametrize('evidence', [
        _evidence(), _evidence(None, None, (), kind=K.WRONG_BUILD), _evidence(ran=None, later_runs=(), kind=K.SHARED_PATH),
        _evidence((), (_file('/usr/lib/libé.so'),)),
        _wrong_build(docs.BuildOutcome('id-1', frozenset({'a', 'b'})), docs.BuildOutcome('id-2', frozenset())),
    ], ids=['both-observed', 'neither-exists', 'no-run', 'nothing-recorded', 'wrong-build'])
    def test_what_is_kept_is_read_back(self, files: ev.EvidenceFiles, evidence: ev.Evidence):
        files.keep(_NAME, evidence)

        assert files.read(_NAME) == evidence

    def test_a_sites_next_divergence_takes_the_place_of_the_one_before(self, files: ev.EvidenceFiles):
        files.keep(_NAME, _evidence())
        files.keep(_NAME, _evidence(later_runs=()))

        assert files.read(_NAME) == _evidence(later_runs=())
        assert [path.name for path in files.directory.iterdir()] == [f'{_NAME}.json']

    def test_each_observation_is_on_a_line_of_its_own(self, files: ev.EvidenceFiles):
        files.keep(_NAME, _evidence())

        text = files.path(_NAME).read_text()
        assert json.loads(text)['subject'] == _UNIT
        for observation in OBSERVATIONS:
            assert sum(observation.path in line for line in text.splitlines()) == 2

    def test_a_site_with_nothing_kept_says_so(self, files: ev.EvidenceFiles):
        assert files.read(_NAME) == ev.NoEvidence(f'{files.path(_NAME)} does not exist')

    @pytest.mark.parametrize(('text', 'named'), [
        ('{"half":', 'Expecting value'), ('{}', 'schema'), ('[]', 'divergence'),
    ])
    def test_a_file_that_is_no_evidence_says_why(self, files: ev.EvidenceFiles, text: str, named: str):
        files.directory.mkdir(parents=True)
        files.path(_NAME).write_text(text)

        found = files.read(_NAME)

        assert isinstance(found, ev.NoEvidence)
        assert named in found.reason

    def test_what_is_removed_is_gone_and_removing_nothing_is_no_fault(self, files: ev.EvidenceFiles):
        files.keep(_NAME, _evidence())

        files.remove(_NAME)
        files.remove(_NAME)

        assert not files.path(_NAME).exists()


class TestTelling:
    def test_it_names_the_unit_the_later_runs_both_sizes_and_the_file(self, files: ev.EvidenceFiles):
        files.keep(_NAME, _evidence(OBSERVATIONS, OBSERVATIONS[:1], (_PASSED, _FAILED, docs.LaterRunOutcome.STOPPED)))

        told = files.told(_NAME)

        assert _UNIT in told
        assert NOW.isoformat() in told
        assert 'passed, failed, stopped' in told
        assert 'recording observed 2' in told
        assert 'run observed 1' in told
        assert str(files.path(_NAME)) in told

    def test_it_tells_what_one_side_alone_observed_and_what_was_answered_differently(self, files: ev.EvidenceFiles):
        files.keep(_NAME, _evidence(
            (_file('/etc/both'), _file('/etc/recorded'), _file('/etc/moved', 'sha256:01')),
            (_file('/etc/both'), _file('/etc/ran'), _file('/etc/moved', 'sha256:02')),
        ))

        told = files.told(_NAME)

        assert '/etc/both' not in told
        only_recorded, only_ran = told.index('/etc/recorded'), told.index('/etc/ran')
        assert told.index('Only the recording') < only_recorded < told.index('Only the run') < only_ran
        [moved] = [line for line in told.splitlines() if '/etc/moved' in line]
        assert 'sha256:01' in moved and 'sha256:02' in moved

    def test_two_sides_that_observed_the_same_are_said_to(self, files: ev.EvidenceFiles):
        files.keep(_NAME, _evidence())

        assert 'observed the same' in files.told(_NAME)

    def test_a_checkout_path_is_told_beneath_the_checkout_and_a_host_path_as_it_is(self, files: ev.EvidenceFiles):
        """fused-memory's path guard reads a repo-relative path in a task's text as a claim on that path."""
        files.keep(_NAME, _evidence((), (_file('crates/reify-eval/data/beam.json'), _file('/usr/lib/libc.so.6'))))

        told = files.told(_NAME)

        assert '`<checkout>/crates/reify-eval/data/beam.json`' in told
        assert '`/usr/lib/libc.so.6`' in told

    def test_a_long_list_and_a_long_answer_are_cut_and_the_cut_is_counted(self, files: ev.EvidenceFiles):
        many = tuple(_file(f'/etc/{number:03}', 'x' * 5000) for number in range(200))
        files.keep(_NAME, _evidence((), many))

        told = files.told(_NAME)

        assert told.count('`/etc/') == ev.DIFFERENCES_TOLD
        assert f'and {200 - ev.DIFFERENCES_TOLD} more' in told
        assert len(told) < 10_000

    @pytest.mark.parametrize(('evidence', 'missing', 'other'), [
        (_evidence(recorded=None), 'no recording', 'run observed 2'),
        (_evidence(ran=None, later_runs=(), kind=K.SHARED_PATH), 'no run', 'recording observed 2'),
    ], ids=['no-recording', 'no-run'])
    def test_it_says_which_of_the_two_does_not_exist(
        self, files: ev.EvidenceFiles, evidence: ev.Evidence, missing: str, other: str,
    ):
        files.keep(_NAME, evidence)

        told = files.told(_NAME)

        assert missing in told
        assert other in told
        assert 'Only the' not in told

    def test_a_wrong_build_tells_both_contents_and_the_tests_one_side_alone_lists(self, files: ev.EvidenceFiles):
        files.keep(_NAME, _wrong_build(
            docs.BuildOutcome('id-1', frozenset({'kept', 'gone'})), docs.BuildOutcome('id-2', frozenset({'kept', 'new'}))))

        told = files.told(_NAME)

        assert PROGRAM in told
        [content] = [line for line in told.splitlines() if 'id-1' in line]
        assert 'id-2' in content
        assert '`kept`' not in told
        assert told.index('Only the recording lists') < told.index('`gone`') < told.index('Only the build lists') < told.index('`new`')
        assert 'the inputs of the two builds' in told

    def test_a_wrong_build_of_the_same_content_says_so_and_cuts_a_long_list_of_tests(self, files: ev.EvidenceFiles):
        files.keep(_NAME, _wrong_build(
            docs.BuildOutcome('id-1', frozenset()), docs.BuildOutcome('id-1', frozenset(f'case_{n}' for n in range(200)))))

        told = files.told(_NAME)

        assert 'content came out as recorded' in told
        assert told.count('`case_') == ev.DIFFERENCES_TOLD
        assert f'and {200 - ev.DIFFERENCES_TOLD} more' in told

    def test_evidence_that_cannot_be_read_is_told_as_its_reason(self, files: ev.EvidenceFiles):
        assert f'{files.path(_NAME)} does not exist' in files.told(_NAME)
