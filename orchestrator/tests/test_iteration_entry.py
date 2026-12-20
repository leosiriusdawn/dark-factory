"""The typed iterations.jsonl ledger: ``IterationEntry`` kinds, writer-decided
``is_work``, and the one parser every reader goes through (task 9178, S9 γ).

Drives the public seams ``TaskArtifacts.append_iteration_entry`` and
``TaskArtifacts.read_iteration_entries`` on a real ``TaskArtifacts``. The
readers that consume what they return are tested beside their own subjects:
the completion judge's prompt in test_briefing_judge.py, the workflow's
prior-implementation guard in test_workflow_merge_provenance.py and its
infra-thrash guard in test_workflow_infra_thrash.py. Lines a test needs to
hand-make (legacy orchestrator lines, agent-appended lines, corrupt lines)
are written straight into the log file.
"""

from __future__ import annotations

import dataclasses
import json
import logging
import re
from operator import methodcaller
from pathlib import Path

import pytest
from _iteration_log_fixtures import disk_lines, write_raw_lines

from orchestrator.artifacts import (
    AgentAuthored,
    Amendment,
    DebuggerAttempt,
    ExecuteSkipped,
    ImplementerIteration,
    InterIterationRebase,
    JudgeEarlyExit,
    PlanStepRederive,
    StaleBaseReverify,
    TaskArtifacts,
)


@pytest.fixture
def artifacts(tmp_path: Path) -> TaskArtifacts:
    worktree = tmp_path / 'worktree'
    worktree.mkdir()
    ta = TaskArtifacts(worktree)
    ta.init('task-1', 'Test Task', 'A test task description')
    return ta


def _log_path(artifacts: TaskArtifacts) -> Path:
    return artifacts.artifact_path('iterations.jsonl')


# One value of every orchestrator kind, each built the way its writer builds it.
_ONE_OF_EACH_ORCHESTRATOR_KIND = (
    ImplementerIteration(
        iteration=1, steps_attempted=('step-1',), steps_completed=('step-1',),
        commit='a' * 40, committed=True, summary='did step-1',
    ),
    DebuggerAttempt(
        verify_attempt=2, commit=None, committed=False, dirty=True,
        summary='Debug fix for: lint',
    ),
    JudgeEarlyExit(
        iteration=3, complete=True, substantive_work=True,
        uncovered_plan_steps=('step-9',), summary='judge says done',
    ),
    ExecuteSkipped(iteration=0, steps_completed=('step-1', 'step-2'), summary='skipped'),
    Amendment(
        iteration=4, amendment_round=1, findings='review', suggestions_count=3,
        commit='b' * 40, committed=True, summary='Amendment round 1',
    ),
    InterIterationRebase(
        iteration=5, event_label='verify_phase_rebase', old_base='c' * 40,
        new_base='d' * 40, files_changed_on_main=('x.py',), distance_commits=2,
        cohort='continuous', summary='Rebased onto main',
    ),
    PlanStepRederive(iteration=6, rederived_steps=('step-3',), summary='re-derived'),
    StaleBaseReverify(
        verify_attempt=7, old_base='e' * 40, main='f' * 40, distance_commits=4,
        harness_files=('orchestrator/x.py',), summary='stale base',
    ),
)


class TestIsWorkPerKind:
    """C2's table: each kind decides ``is_work`` from its own fields."""

    @pytest.mark.parametrize(('entry', 'expected'), [
        (ImplementerIteration(iteration=1, steps_completed=('s',), committed=True, summary=''), True),
        (ImplementerIteration(iteration=1, steps_completed=('s',), committed=None, summary=''), True),
        (ImplementerIteration(iteration=1, steps_completed=('s',), committed=False, summary=''), False),
        (ImplementerIteration(iteration=1, steps_completed=(), committed=True, summary=''), False),
        (DebuggerAttempt(verify_attempt=1, commit='a', committed=True, dirty=False, summary=''), True),
        (DebuggerAttempt(verify_attempt=1, commit=None, committed=None, dirty=False, summary=''), True),
        (DebuggerAttempt(verify_attempt=1, commit=None, committed=False, dirty=True, summary=''), False),
        (Amendment(
            iteration=1, amendment_round=1, findings='review', suggestions_count=1,
            commit='a', committed=True, dirty=False, summary='',
        ), True),
        (Amendment(
            iteration=1, amendment_round=1, findings='review', suggestions_count=1,
            commit=None, committed=None, dirty=False, summary='',
        ), True),
        (Amendment(
            iteration=1, amendment_round=1, findings='review', suggestions_count=1,
            commit=None, committed=False, dirty=False, summary='',
        ), False),
        (JudgeEarlyExit(iteration=1, complete=True, substantive_work=True, summary=''), True),
        (JudgeEarlyExit(iteration=1, complete=True, substantive_work=False, summary=''), False),
        (ExecuteSkipped(iteration=0, steps_completed=('s',), summary=''), True),
        (ExecuteSkipped(iteration=0, steps_completed=(), summary=''), False),
        (InterIterationRebase(
            iteration=1, event_label='rebase', old_base='a', new_base='b',
            distance_commits=1, cohort='continuous', summary='',
        ), False),
        (PlanStepRederive(iteration=1, rederived_steps=('s',), summary=''), False),
        (StaleBaseReverify(
            verify_attempt=1, old_base='a', main='b', distance_commits=1, summary='',
        ), False),
        (AgentAuthored(raw={'agent': 'implementer', 'steps_completed': ['s']}), False),
    ])
    def test_is_work(self, entry, expected):
        assert entry.is_work is expected

    def test_kinds_are_frozen(self):
        entry = ImplementerIteration(iteration=1, steps_completed=('s',), summary='')
        pytest.raises(dataclasses.FrozenInstanceError, setattr, entry, 'steps_completed', ())

    def test_agent_authored_cannot_be_constructed_as_work(self):
        with pytest.raises(TypeError):
            AgentAuthored(raw={}, **{'is_work': True})


class TestAppendWritesTaggedLines:
    """Row 7: every orchestrator line on disk carries ``kind`` and ``is_work``."""

    def test_one_line_per_entry_with_kind_source_is_work_and_fields(self, artifacts):
        for entry in _ONE_OF_EACH_ORCHESTRATOR_KIND:
            artifacts.append_iteration_entry(entry)

        lines = disk_lines(artifacts)
        assert len(lines) == len(_ONE_OF_EACH_ORCHESTRATOR_KIND)
        for entry, line in zip(_ONE_OF_EACH_ORCHESTRATOR_KIND, lines, strict=True):
            assert line['kind'] == entry.kind
            assert line['is_work'] is entry.is_work
            assert line['source'] == ('amendment' if isinstance(entry, Amendment) else 'orchestrator')
            assert isinstance(line['timestamp'], str) and line['timestamp']
            for f in dataclasses.fields(entry):
                if f.name in ('timestamp', 'is_work'):
                    continue
                value = getattr(entry, f.name)
                expected = list(value) if isinstance(value, tuple) else value
                assert line[f.name] == expected, f.name

    def test_kind_tags_are_distinct(self):
        tags = [entry.kind for entry in _ONE_OF_EACH_ORCHESTRATOR_KIND]
        assert len(set(tags)) == len(tags)
        assert AgentAuthored.kind not in tags

    @pytest.mark.parametrize('entry', [
        e for e in _ONE_OF_EACH_ORCHESTRATOR_KIND if isinstance(e, DebuggerAttempt | StaleBaseReverify)
    ])
    def test_verify_attempt_kinds_write_verify_attempt_not_iteration(
        self, artifacts, entry: DebuggerAttempt | StaleBaseReverify,
    ):
        artifacts.append_iteration_entry(entry)

        (line,) = disk_lines(artifacts)
        assert line['verify_attempt'] == entry.verify_attempt
        assert 'iteration' not in line

    def test_round_trip_returns_equal_kinds_with_timestamp(self, artifacts):
        for entry in _ONE_OF_EACH_ORCHESTRATOR_KIND:
            artifacts.append_iteration_entry(entry)

        entries, corrupt = artifacts.read_iteration_entries()

        assert corrupt == []
        assert len(entries) == len(_ONE_OF_EACH_ORCHESTRATOR_KIND)
        for written, read in zip(_ONE_OF_EACH_ORCHESTRATOR_KIND, entries, strict=True):
            assert type(read) is type(written)
            assert read.timestamp
            assert dataclasses.replace(written, timestamp=read.timestamp) == read

    def test_on_disk_is_work_is_not_trusted(self, artifacts):
        """A hand-edited ``is_work: true`` cannot make a line count as work."""
        artifacts.append_iteration_entry(
            ImplementerIteration(iteration=1, steps_completed=(), summary='nothing'),
        )
        (line,) = disk_lines(artifacts)
        line['is_work'] = True
        _log_path(artifacts).write_text(json.dumps(line) + '\n')

        (entry,), _ = artifacts.read_iteration_entries()
        assert isinstance(entry, ImplementerIteration)
        assert entry.is_work is False

    # The writer's parameter type already refuses AgentAuthored for the type
    # checker. These call it through operator.methodcaller, which is untyped as
    # a caller outside the type checker is, to reach the runtime refusal behind it.
    def test_agent_authored_is_refused(self, artifacts):
        append = methodcaller('append_iteration_entry', AgentAuthored(raw={'agent': 'implementer'}))
        with pytest.raises(TypeError, match='agent_authored|AgentAuthored'):
            append(artifacts)

        assert not _log_path(artifacts).exists()
        assert artifacts.read_iteration_entries() == ([], [])

    def test_agent_authored_refusal_leaves_existing_log_unchanged(self, artifacts):
        artifacts.append_iteration_entry(_ONE_OF_EACH_ORCHESTRATOR_KIND[0])
        before = _log_path(artifacts).read_text()

        with pytest.raises(TypeError):
            methodcaller('append_iteration_entry', AgentAuthored(raw={}))(artifacts)

        assert _log_path(artifacts).read_text() == before


# Row 8: untagged lines in the shapes the writers produced before task 9178.
# The last column is the answer the pre-9178 label classifier in workflow.py
# gave for the line, written out by hand.
_LEGACY_TABLE = [
    pytest.param(
        {'iteration': 1, 'agent': 'implementer', 'steps_attempted': ['s1'],
         'steps_completed': ['s1'], 'commit': 'a' * 40, 'committed': True,
         'summary': 'did s1', 'source': 'orchestrator'},
        ImplementerIteration, True, id='implementer-steps-committed',
    ),
    pytest.param(
        {'iteration': 1, 'agent': 'implementer', 'steps_completed': ['s1'],
         'summary': 'did s1', 'source': 'orchestrator'},
        ImplementerIteration, True, id='implementer-steps-committed-absent',
    ),
    pytest.param(
        {'iteration': 1, 'agent': 'implementer', 'steps_completed': ['s1'],
         'commit': None, 'committed': False, 'dirty': True,
         'summary': 'died', 'source': 'orchestrator'},
        ImplementerIteration, False, id='implementer-steps-not-committed',
    ),
    pytest.param(
        {'iteration': 2, 'agent': 'implementer', 'steps_attempted': [],
         'steps_completed': [], 'commit': 'a' * 40, 'committed': True,
         'summary': 'No new steps completed', 'source': 'orchestrator'},
        ImplementerIteration, False, id='implementer-no-steps',
    ),
    pytest.param(
        {'iteration': 3, 'agent': 'debugger', 'steps_attempted': [],
         'steps_completed': [], 'summary': 'Debug fix for: x', 'source': 'orchestrator'},
        DebuggerAttempt, True, id='debugger-committed-absent',
    ),
    pytest.param(
        {'iteration': 3, 'agent': 'debugger', 'steps_attempted': [],
         'steps_completed': [], 'commit': None, 'committed': False, 'dirty': False,
         'summary': 'Debug fix for: x', 'source': 'orchestrator'},
        DebuggerAttempt, False, id='debugger-not-committed',
    ),
    pytest.param(
        {'iteration': 4, 'agent': 'implementer', 'source': 'amendment',
         'amendment_round': 1, 'findings': 'review', 'suggestions_count': 2,
         'summary': 'Amendment round 1 (2 suggestions)'},
        Amendment, True, id='amendment-committed-absent',
    ),
    pytest.param(
        {'iteration': 4, 'agent': 'implementer', 'source': 'amendment',
         'amendment_round': 1, 'findings': 'review', 'suggestions_count': 2,
         'commit': None, 'committed': False, 'dirty': True,
         'summary': 'Amendment round 1 (2 suggestions)'},
        Amendment, False, id='amendment-not-committed',
    ),
    pytest.param(
        {'iteration': 5, 'agent': 'judge', 'event': 'early_exit', 'complete': True,
         'substantive_work': True, 'uncovered_plan_steps': [],
         'summary': 'complete', 'source': 'orchestrator'},
        JudgeEarlyExit, True, id='judge-substantive',
    ),
    pytest.param(
        {'iteration': 5, 'agent': 'judge', 'event': 'early_exit', 'complete': True,
         'substantive_work': False, 'summary': 'complete', 'source': 'orchestrator'},
        JudgeEarlyExit, False, id='judge-not-substantive',
    ),
    pytest.param(
        {'iteration': 0, 'agent': 'architect', 'event': 'execute_skipped',
         'steps_completed': ['s1', 's2'], 'committed': True,
         'summary': 'EXECUTE skipped', 'source': 'orchestrator'},
        ExecuteSkipped, True, id='execute-skipped-with-steps',
    ),
    pytest.param(
        {'iteration': 2, 'agent': 'orchestrator', 'event': 'plan_step_rederive',
         'rederived_steps': ['s1'], 'source': 'orchestrator', 'summary': 're-derived'},
        PlanStepRederive, False, id='plan-step-rederive',
    ),
    pytest.param(
        {'iteration': 2, 'agent': 'orchestrator', 'event': 'rebase',
         'old_base': 'a' * 40, 'new_base': 'b' * 40, 'files_changed_on_main': ['x.py'],
         'distance_commits': 3, 'cohort': 'continuous', 'source': 'orchestrator',
         'summary': 'Rebased'},
        InterIterationRebase, False, id='rebase',
    ),
    pytest.param(
        {'iteration': 2, 'agent': 'orchestrator', 'event': 'verify_phase_rebase',
         'old_base': 'a' * 40, 'new_base': 'b' * 40, 'files_changed_on_main': [],
         'distance_commits': -1, 'cohort': 'unknown', 'source': 'orchestrator',
         'summary': 'Rebased'},
        InterIterationRebase, False, id='verify-phase-rebase',
    ),
    pytest.param(
        {'iteration': 3, 'agent': 'orchestrator', 'event': 'stale_base_reverify',
         'old_base': 'a' * 40, 'main': 'b' * 40, 'distance_commits': 2,
         'harness_files': ['orchestrator/x.py'], 'source': 'orchestrator',
         'summary': 'stale'},
        StaleBaseReverify, False, id='stale-base-reverify',
    ),
]


class TestLegacyLines:
    """Row 8: untagged orchestrator lines route to the kind their labels name."""

    @pytest.mark.parametrize(('line', 'kind', 'old_is_work'), _LEGACY_TABLE)
    def test_routes_to_kind_with_old_is_work(self, artifacts, line, kind, old_is_work):
        write_raw_lines(artifacts, line)

        (entry,), corrupt = artifacts.read_iteration_entries()

        assert corrupt == []
        assert type(entry) is kind
        assert entry.is_work is old_is_work
        assert entry.summary == line['summary']

    def test_debugger_iteration_becomes_verify_attempt(self, artifacts):
        write_raw_lines(artifacts, {
            'iteration': 3, 'agent': 'debugger', 'steps_completed': [],
            'summary': 'Debug fix', 'source': 'orchestrator',
        })

        (entry,), _ = artifacts.read_iteration_entries()
        assert isinstance(entry, DebuggerAttempt)
        assert entry.verify_attempt == 3

    def test_rebase_label_is_kept(self, artifacts):
        rebase_lines = [p.values[0] for p in _LEGACY_TABLE if p.id in ('rebase', 'verify-phase-rebase')]
        write_raw_lines(artifacts, *rebase_lines)

        entries, _ = artifacts.read_iteration_entries()
        assert [e.event_label for e in entries] == ['rebase', 'verify_phase_rebase']
        assert entries[0].files_changed_on_main == ('x.py',)

    def test_legacy_fields_carry_over(self, artifacts):
        write_raw_lines(artifacts, {
            'iteration': 7, 'agent': 'implementer', 'steps_attempted': ['s1'],
            'steps_completed': ['s1'], 'commit': 'a' * 40, 'committed': True,
            'summary': 'did s1', 'source': 'orchestrator', 'timestamp': '2026-01-01T00:00:00+00:00',
        })

        (entry,), _ = artifacts.read_iteration_entries()
        assert entry == ImplementerIteration(
            iteration=7, steps_attempted=('s1',), steps_completed=('s1',),
            commit='a' * 40, committed=True, summary='did s1',
            timestamp='2026-01-01T00:00:00+00:00',
        )

    def test_mixed_legacy_and_tagged_log(self, artifacts):
        write_raw_lines(artifacts, _LEGACY_TABLE[0].values[0])
        artifacts.append_iteration_entry(
            DebuggerAttempt(verify_attempt=1, commit='c' * 40, committed=True, dirty=False, summary='fix'),
        )

        entries, corrupt = artifacts.read_iteration_entries()
        assert corrupt == []
        assert [type(e) for e in entries] == [ImplementerIteration, DebuggerAttempt]
        assert all(e.is_work for e in entries)


_AGENT_LINES = [
    pytest.param(
        {'iteration': 1, 'agent': 'implementer', 'steps_completed': ['s1'], 'summary': 'mine'},
        id='implementer-with-steps-no-source',
    ),
    pytest.param(
        {'iteration': 1, 'agent': 'implementer', 'steps_completed': ['s1'],
         'committed': True, 'source': 'agent', 'summary': 'mine'},
        id='source-agent',
    ),
    pytest.param(['not', 'an', 'object'], id='non-object-json'),
    pytest.param(
        {'kind': 'telepathy', 'source': 'orchestrator', 'is_work': True, 'summary': 'x'},
        id='tagged-unknown-kind',
    ),
    pytest.param(
        {'kind': 'implementer', 'source': 'orchestrator', 'is_work': True,
         'steps_completed': ['s1'], 'committed': True, 'summary': 'x'},
        id='tagged-missing-required-field',
    ),
    pytest.param(
        {'iteration': 1, 'agent': 'reviewer', 'steps_completed': ['s1'],
         'source': 'orchestrator', 'summary': 'x'},
        id='untagged-orchestrator-matching-no-branch',
    ),
    pytest.param(
        {'iteration': 1, 'agent': 'judge', 'event': 'early_exit', 'substantive_work': True,
         'committed': False, 'source': 'orchestrator', 'summary': 'x'},
        id='untagged-committed-false-on-kind-without-committed',
    ),
]


class TestAgentLines:
    """Anything the orchestrator did not write parses as AgentAuthored."""

    @pytest.mark.parametrize('line', _AGENT_LINES)
    def test_parses_as_agent_authored(self, artifacts, line):
        write_raw_lines(artifacts, line)

        (entry,), corrupt = artifacts.read_iteration_entries()

        assert corrupt == []
        assert isinstance(entry, AgentAuthored)
        assert entry.is_work is False
        assert entry.raw == line


_DEFECT_TAGGED_DEMOTION = 'review:9178:bd9500072e7c'
_AGENT_LINE_BY_ID = {param.id: param.values[0] for param in _AGENT_LINES}
_AMENDMENT_UNDER_ORCHESTRATOR_SOURCE = {
    'kind': 'amendment', 'source': 'orchestrator', 'is_work': True,
    'timestamp': '2026-12-20T00:00:00+00:00', 'iteration': 1, 'amendment_round': 1,
    'findings': 'suggestions', 'suggestions_count': 1, 'commit': None,
    'committed': True, 'dirty': False, 'summary': 'x',
}


def _artifacts_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage() for r in caplog.records
        if r.name == 'orchestrator.artifacts' and r.levelno == logging.WARNING
    ]


class TestTaggedLineThatDoesNotParse:
    """An orchestrator-source tagged line that does not parse as its kind is
    rejected loudly, still fails closed for work evidence, and the tagged path
    tolerates extra keys exactly as the legacy path does."""

    @pytest.mark.defect(_DEFECT_TAGGED_DEMOTION)
    @pytest.mark.parametrize(('line', 'reason_fragments'), [
        pytest.param(_AGENT_LINE_BY_ID['tagged-unknown-kind'], (), id='unknown-kind'),
        pytest.param(
            _AGENT_LINE_BY_ID['tagged-missing-required-field'], ('missing', "'iteration'"),
            id='missing-required-field',
        ),
        pytest.param(_AMENDMENT_UNDER_ORCHESTRATOR_SOURCE, (), id='source-mismatch'),
    ])
    def test_is_rejected_loudly_and_reads_as_agent_authored(
        self, artifacts, caplog, line, reason_fragments,
    ):
        caplog.set_level(logging.WARNING, logger='orchestrator.artifacts')
        write_raw_lines(artifacts, line)

        (entry,), corrupt = artifacts.read_iteration_entries()

        assert corrupt == []
        assert isinstance(entry, AgentAuthored)
        assert entry.is_work is False
        naming = [
            message for message in _artifacts_warnings(caplog)
            if line['kind'] in message and json.dumps(line)[:60] in message
        ]
        assert naming, f'no WARNING names {line["kind"]!r} and the line: {caplog.records}'
        for fragment in reason_fragments:
            assert any(fragment in message for message in naming), (fragment, naming)

    @pytest.mark.defect(_DEFECT_TAGGED_DEMOTION)
    def test_one_read_summarises_how_many_lines_did_not_parse(self, artifacts, caplog):
        caplog.set_level(logging.DEBUG, logger='orchestrator.artifacts')
        write_raw_lines(
            artifacts,
            _AGENT_LINE_BY_ID['tagged-unknown-kind'],
            _LEGACY_TABLE[0].values[0],
            _AGENT_LINE_BY_ID['tagged-missing-required-field'],
        )

        artifacts.read_iteration_entries()

        records = [r for r in caplog.records if r.name == 'orchestrator.artifacts']
        [summary] = [r for r in records if re.search(r'\b2 orchestrator line\(s\) did not parse', r.getMessage())]
        assert summary.levelno == logging.WARNING
        assert len([r for r in records if 'classified 1 untagged legacy' in r.getMessage()]) == 1

    def test_a_rejected_line_is_warned_about_once_per_process(self, artifacts, caplog):
        """Every EXECUTE iteration and dashboard snapshot re-reads the log, so a
        rejected line is WARNED about on its first read only; later reads still
        log it, and the read's count, at DEBUG."""
        caplog.set_level(logging.DEBUG, logger='orchestrator.artifacts')
        line = _AGENT_LINE_BY_ID['tagged-missing-required-field']
        write_raw_lines(artifacts, line)

        artifacts.read_iteration_entries()
        first_warnings = _artifacts_warnings(caplog)
        caplog.clear()
        (entry,), _ = artifacts.read_iteration_entries()

        assert len(first_warnings) == 2, first_warnings
        assert isinstance(entry, AgentAuthored)
        assert _artifacts_warnings(caplog) == []
        debug = [r.getMessage() for r in caplog.records if r.levelno == logging.DEBUG]
        assert any(json.dumps(line)[:60] in message for message in debug), debug
        assert any(re.search(r'\b1 orchestrator line\(s\) did not parse', m) for m in debug), debug

    def test_the_same_line_in_another_log_is_warned_about_again(self, tmp_path, artifacts, caplog):
        caplog.set_level(logging.WARNING, logger='orchestrator.artifacts')
        other_worktree = tmp_path / 'other'
        other_worktree.mkdir()
        other = TaskArtifacts(other_worktree)
        other.init('task-2', 'Other', 'd')
        line = _AGENT_LINE_BY_ID['tagged-unknown-kind']
        write_raw_lines(artifacts, line)
        write_raw_lines(other, line)

        artifacts.read_iteration_entries()
        other.read_iteration_entries()

        naming = [m for m in _artifacts_warnings(caplog) if json.dumps(line)[:60] in m]
        assert len(naming) == 2, naming

    @pytest.mark.defect(_DEFECT_TAGGED_DEMOTION)
    def test_an_extra_key_on_a_tagged_line_is_tolerated(self, artifacts, caplog):
        caplog.set_level(logging.WARNING, logger='orchestrator.artifacts')
        appended = ImplementerIteration(
            iteration=1, steps_attempted=('s1',), steps_completed=('s1',),
            committed=True, summary='x',
        )
        artifacts.append_iteration_entry(appended)
        (line,) = disk_lines(artifacts)
        line['x_field_from_a_later_writer'] = 1
        _log_path(artifacts).write_text(json.dumps(line) + '\n')

        (entry,), corrupt = artifacts.read_iteration_entries()

        assert corrupt == []
        assert entry == dataclasses.replace(appended, timestamp=line['timestamp'])
        assert entry.is_work is True
        assert _artifacts_warnings(caplog) == []


# Lines that reach a kind's constructor but not in its shape: only a forged or
# corrupt line looks like this, since no writer ever produced one.
_LEGACY_REBASE_WITHOUT_BASES = {
    'iteration': 2, 'agent': 'orchestrator', 'event': 'rebase', 'distance_commits': 3,
    'cohort': 'continuous', 'source': 'orchestrator', 'summary': 'Rebased',
}


class TestLineInTheWrongShape:
    """A sequence field must hold a list of str and a bool field a bool,
    whatever the line's form: a non-empty string is truthy, so a kind built
    from one would count as work."""

    @pytest.mark.parametrize(('line', 'field_name'), [
        pytest.param(
            {'kind': 'implementer', 'source': 'orchestrator', 'iteration': 1,
             'steps_completed': 'step-1', 'committed': True, 'summary': 'x'},
            'steps_completed', id='tagged-steps-as-string',
        ),
        pytest.param(
            {'kind': 'execute_skipped', 'source': 'orchestrator', 'iteration': 0,
             'steps_completed': ['step-1', 7], 'summary': 'x'},
            'steps_completed', id='tagged-step-id-not-a-string',
        ),
        pytest.param(
            {'kind': 'debugger', 'source': 'orchestrator', 'verify_attempt': 1,
             'committed': 'yes', 'summary': 'x'},
            'committed', id='tagged-committed-as-string',
        ),
        pytest.param(
            {'kind': 'judge_early_exit', 'source': 'orchestrator', 'iteration': 1,
             'complete': True, 'substantive_work': 'false', 'summary': 'x'},
            'substantive_work', id='tagged-substantive-work-as-string',
        ),
        pytest.param(
            {'iteration': 1, 'agent': 'implementer', 'steps_completed': 'step-1',
             'source': 'orchestrator', 'summary': 'x'},
            'steps_completed', id='legacy-steps-as-string',
        ),
    ])
    def test_is_rejected_loudly_and_is_not_work(self, artifacts, caplog, line, field_name):
        caplog.set_level(logging.WARNING, logger='orchestrator.artifacts')
        write_raw_lines(artifacts, line)

        (entry,), corrupt = artifacts.read_iteration_entries()

        assert corrupt == []
        assert isinstance(entry, AgentAuthored)
        assert entry.is_work is False
        naming = [m for m in _artifacts_warnings(caplog) if json.dumps(line)[:60] in m]
        assert naming and repr(field_name) in naming[0], (field_name, caplog.records)

    def test_a_list_of_str_and_a_none_committed_still_parse(self, artifacts, caplog):
        caplog.set_level(logging.WARNING, logger='orchestrator.artifacts')
        write_raw_lines(artifacts, {
            'kind': 'implementer', 'source': 'orchestrator', 'iteration': 1,
            'steps_completed': ['step-1'], 'committed': None, 'summary': 'x',
        })

        (entry,), _ = artifacts.read_iteration_entries()

        assert isinstance(entry, ImplementerIteration)
        assert entry.steps_completed == ('step-1',)
        assert entry.is_work is True
        assert _artifacts_warnings(caplog) == []


class TestLegacyLineThatDoesNotBuild:
    """An untagged orchestrator line its labels route to a kind, but which
    lacks a field that kind requires, is rejected on the tagged line's loud
    path rather than read silently as an agent's line."""

    def test_is_rejected_loudly_naming_the_routed_kind(self, artifacts, caplog):
        caplog.set_level(logging.WARNING, logger='orchestrator.artifacts')
        write_raw_lines(artifacts, _LEGACY_REBASE_WITHOUT_BASES)

        (entry,), corrupt = artifacts.read_iteration_entries()

        assert corrupt == []
        assert isinstance(entry, AgentAuthored)
        assert entry.is_work is False
        naming = [
            m for m in _artifacts_warnings(caplog)
            if json.dumps(_LEGACY_REBASE_WITHOUT_BASES)[:60] in m
        ]
        assert naming, caplog.records
        assert 'untagged legacy' in naming[0]
        assert repr(InterIterationRebase.kind) in naming[0]
        assert 'missing' in naming[0]

    def test_is_counted_as_rejected_not_as_legacy(self, artifacts, caplog):
        caplog.set_level(logging.DEBUG, logger='orchestrator.artifacts')
        write_raw_lines(artifacts, _LEGACY_REBASE_WITHOUT_BASES, _LEGACY_TABLE[0].values[0])

        artifacts.read_iteration_entries()

        messages = [r.getMessage() for r in caplog.records if r.name == 'orchestrator.artifacts']
        assert any(re.search(r'\b1 orchestrator line\(s\) did not parse', m) for m in messages)
        assert any('classified 1 untagged legacy' in m for m in messages)


class TestCorruptAndMissing:
    def test_missing_file(self, artifacts):
        assert artifacts.read_iteration_entries() == ([], [])

    def test_non_json_lines_are_corrupt_not_entries(self, artifacts):
        write_raw_lines(
            artifacts,
            _LEGACY_TABLE[0].values[0],
            r'{"iteration": 2, "summary": "has bad escape \!"}',
            'not json at all',
        )

        entries, corrupt = artifacts.read_iteration_entries()

        assert [type(e) for e in entries] == [ImplementerIteration]
        assert corrupt == [r'{"iteration": 2, "summary": "has bad escape \!"}', 'not json at all']

    def test_blank_lines_are_skipped(self, artifacts):
        write_raw_lines(artifacts, '', _LEGACY_TABLE[0].values[0], '   ')

        entries, corrupt = artifacts.read_iteration_entries()
        assert len(entries) == 1
        assert corrupt == []

