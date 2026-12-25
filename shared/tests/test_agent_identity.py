"""Tests for shared.agent_identity — the parsed caller identity (S14 μ).

Contract: ``plans/review-all-s14-shared-leaves-prd.md`` decision 8 and
invariant I5. Every gate that classifies a caller by its self-reported
``agent_id`` asks one parser, so both recon-stage spellings
(``recon-stage-*`` and ``reconciliation-stage*``) are one RECON_STAGE kind
everywhere, and the ActorClass the transition authority sees agrees with the
kind every gate sees.

The parse table below is the I5 table literally: it carries every row of the
retired ``shared.task_transitions.derive_actor_class`` parity table, so each
ActorClass verdict that function gave is pinned here after its deletion.
"""
from __future__ import annotations

import dataclasses
import enum

import pytest

from shared.agent_identity import (
    AGENT_KIND_ACTOR_CLASS,
    AGENT_KIND_PREFIXES,
    AgentIdentity,
    AgentKind,
    describe_agent_kinds,
    parse_agent_identity,
    recon_stage_agent_id,
)
from shared.task_transitions import ActorClass

_K = AgentKind
_A = ActorClass

# (input, kind, recon_stage, actor_class)
_PARSE_CASES = [
    # -- the retired derive_actor_class table, row for row --
    (None, _K.ABSENT, None, _A.HUMAN),
    ('', _K.ABSENT, None, _A.HUMAN),
    ('recon-stage-memory_consolidator', _K.RECON_STAGE, 'memory_consolidator', _A.RECONCILIATION),
    ('recon-stage-task_knowledge_sync', _K.RECON_STAGE, 'task_knowledge_sync', _A.RECONCILIATION),
    ('reconciliation-stage-1', _K.RECON_STAGE, '1', _A.RECONCILIATION),
    ('orchestrator-deterministic', _K.DETERMINISTIC, None, _A.DETERMINISTIC),
    ('orchestrator-deterministic-7', _K.DETERMINISTIC, None, _A.DETERMINISTIC),
    ('orchestrator', _K.ORCHESTRATOR, None, _A.ORCHESTRATOR),
    ('orchestrator-escalation-watcher-auto', _K.ORCHESTRATOR, None, _A.ORCHESTRATOR),
    ('harness-abc', _K.ORCHESTRATOR, None, _A.ORCHESTRATOR),
    ('steward', _K.ORCHESTRATOR, None, _A.ORCHESTRATOR),
    ('steward-9', _K.ORCHESTRATOR, None, _A.ORCHESTRATOR),
    ('escalation-server', _K.ESCALATION, None, _A.ESCALATION),
    ('claude-task-2168-architect', _K.TASK_AGENT, None, _A.HUMAN),
    # -- additions --
    ('reconciliation-stage1', _K.RECON_STAGE, '1', _A.RECONCILIATION),
    ('reconciliation-stage-memory_consolidator', _K.RECON_STAGE, 'memory_consolidator', _A.RECONCILIATION),
    ('recon-stage', _K.OTHER, None, _A.HUMAN),
    ('orchestrator-deterministic-x', _K.DETERMINISTIC, None, _A.DETERMINISTIC),
    ('orchestrator-task-7', _K.ORCHESTRATOR, None, _A.ORCHESTRATOR),
    ('claude-task-9', _K.TASK_AGENT, None, _A.HUMAN),
    ('claude-interactive', _K.INTERACTIVE, None, _A.HUMAN),
    ('attacker-xyz', _K.OTHER, None, _A.HUMAN),
    (42, _K.ABSENT, None, _A.HUMAN),
    # -- grammar edges: the kind is decided by the prefix alone, and the stage
    # is whatever follows it, unvalidated (S12 inherits these verdicts) --
    ('recon-stage-', _K.RECON_STAGE, '', _A.RECONCILIATION),
    ('reconciliation-stage', _K.RECON_STAGE, '', _A.RECONCILIATION),
    ('reconciliation-stage-', _K.RECON_STAGE, '', _A.RECONCILIATION),
    ('reconciliation-stages-x', _K.RECON_STAGE, 's-x', _A.RECONCILIATION),
]


def _expected_raw(value: object) -> str | None:
    return value if isinstance(value, str) else None


class TestParseTable:
    @pytest.mark.parametrize('value, kind, recon_stage, actor_class', _PARSE_CASES)
    def test_parse(self, value, kind, recon_stage, actor_class):
        identity = parse_agent_identity(value)
        assert identity.kind is kind
        assert identity.recon_stage == recon_stage
        assert identity.actor_class is actor_class
        assert identity.raw == _expected_raw(value)

    def test_object_input_parses_absent(self):
        identity = parse_agent_identity(object())
        assert identity.kind is AgentKind.ABSENT
        assert identity.raw is None
        assert identity.recon_stage is None
        assert identity.actor_class is ActorClass.HUMAN

    @pytest.mark.parametrize('value', [row[0] for row in _PARSE_CASES] + [object(), 3.5, b'recon-stage-x'])
    def test_never_raises(self, value):
        assert isinstance(parse_agent_identity(value), AgentIdentity)

    def test_bytes_are_not_parsed_as_a_str(self):
        assert parse_agent_identity(b'recon-stage-x').kind is AgentKind.ABSENT


class TestIsReconStage:
    @pytest.mark.parametrize('value, kind, recon_stage, actor_class', _PARSE_CASES)
    def test_true_exactly_for_recon_stage(self, value, kind, recon_stage, actor_class):
        assert parse_agent_identity(value).is_recon_stage is (kind is AgentKind.RECON_STAGE)

    @pytest.mark.parametrize('stage', ['memory_consolidator', 'task_knowledge_sync', '1', '2'])
    def test_both_spellings_agree_on_stage(self, stage):
        canonical = parse_agent_identity(f'recon-stage-{stage}')
        alias = parse_agent_identity(f'reconciliation-stage-{stage}')
        assert canonical.is_recon_stage and alias.is_recon_stage
        assert canonical.recon_stage == alias.recon_stage == stage
        assert canonical.actor_class is alias.actor_class is ActorClass.RECONCILIATION


class TestMatchesPrefix:
    _PREFIXES = ('recon-stage-', 'curator-')

    @pytest.mark.parametrize('value', ['curator-x', 'recon-stage-a'])
    def test_matches(self, value):
        assert parse_agent_identity(value).matches_prefix(self._PREFIXES) is True

    def test_alias_spelling_does_not_match_raw_allowlist(self):
        # Operator allowlists stay raw-prefix lists (PRD decision 8).
        assert parse_agent_identity('reconciliation-stage-1').matches_prefix(self._PREFIXES) is False

    @pytest.mark.parametrize('value', [None, '', 42, object()])
    def test_absent_never_matches(self, value):
        assert parse_agent_identity(value).matches_prefix(self._PREFIXES) is False

    def test_empty_prefix_tuple_never_matches(self):
        assert parse_agent_identity('curator-x').matches_prefix(()) is False

    def test_empty_string_prefix_does_not_admit_absent(self):
        assert parse_agent_identity(None).matches_prefix(('',)) is False


class _StageLike(enum.StrEnum):
    memory_consolidator = 'memory_consolidator'
    task_knowledge_sync = 'task_knowledge_sync'
    integrity_check = 'integrity_check'


class TestReconStageAgentId:
    @pytest.mark.parametrize('stage', ['memory_consolidator', 'x', '1'])
    def test_plain_string(self, stage):
        assert recon_stage_agent_id(stage) == f'recon-stage-{stage}'
        assert parse_agent_identity(recon_stage_agent_id(stage)).recon_stage == stage

    @pytest.mark.parametrize('stage', list(_StageLike))
    def test_strenum_member_renders_its_value(self, stage):
        rendered = recon_stage_agent_id(stage)
        assert rendered == f'recon-stage-{stage.value}'
        assert type(rendered) is str
        assert parse_agent_identity(rendered).recon_stage == stage.value


class TestAgentIdentityInvariants:
    def test_frozen(self):
        identity = parse_agent_identity('claude-task-9')
        field_name = 'kind'
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(identity, field_name, AgentKind.RECON_STAGE)

    def test_recon_stage_kind_requires_stage(self):
        with pytest.raises(ValueError) as excinfo:
            AgentIdentity(raw='x', kind=AgentKind.RECON_STAGE, recon_stage=None)
        message = str(excinfo.value)
        assert 'recon_stage' in message
        assert AgentKind.RECON_STAGE.value in message

    @pytest.mark.parametrize('raw', [None, ''])
    def test_non_absent_kind_requires_non_empty_raw(self, raw):
        with pytest.raises(ValueError) as excinfo:
            AgentIdentity(raw=raw, kind=AgentKind.RECON_STAGE, recon_stage='x')
        message = str(excinfo.value)
        assert 'raw' in message
        assert AgentKind.RECON_STAGE.value in message

    def test_absent_kind_rejects_non_empty_raw(self):
        with pytest.raises(ValueError) as excinfo:
            AgentIdentity(raw='recon-stage-x', kind=AgentKind.ABSENT)
        message = str(excinfo.value)
        assert 'raw' in message
        assert AgentKind.ABSENT.value in message

    @pytest.mark.parametrize('raw', [None, ''])
    def test_absent_kind_accepts_none_or_empty_raw(self, raw):
        assert AgentIdentity(raw=raw, kind=AgentKind.ABSENT).raw == raw

    def test_non_recon_kind_rejects_stage(self):
        with pytest.raises(ValueError) as excinfo:
            AgentIdentity(raw='claude-task-9', kind=AgentKind.TASK_AGENT, recon_stage='1')
        message = str(excinfo.value)
        assert 'recon_stage' in message
        assert AgentKind.TASK_AGENT.value in message


class TestDescribeAgentKinds:
    def test_interactive_only(self):
        assert '`claude-interactive`' in describe_agent_kinds({AgentKind.INTERACTIVE})

    def test_internal_writer_set_names_prefixes_and_exclusion(self):
        kinds = {AgentKind.RECON_STAGE, AgentKind.ORCHESTRATOR, AgentKind.TASK_AGENT, AgentKind.INTERACTIVE}
        note = describe_agent_kinds(kinds)
        for prefix, kind in AGENT_KIND_PREFIXES:
            if kind in kinds:
                assert f'`{prefix}`' in note, prefix
        assert '`orchestrator-deterministic`' in note
        assert 'except' in note or 'exclud' in note

    @pytest.mark.parametrize(
        'kinds', [set(), {AgentKind.OTHER}, {AgentKind.ABSENT}, {AgentKind.OTHER, AgentKind.ABSENT}]
    )
    def test_kind_set_without_prefixes_raises(self, kinds):
        with pytest.raises(ValueError, match='no kind'):
            describe_agent_kinds(kinds)

    def test_prefixless_kinds_alongside_a_prefixed_one_are_ignored(self):
        assert describe_agent_kinds({AgentKind.INTERACTIVE, AgentKind.OTHER}) == describe_agent_kinds(
            {AgentKind.INTERACTIVE}
        )

    def test_no_exclusion_when_nothing_shadowed(self):
        note = describe_agent_kinds({AgentKind.INTERACTIVE})
        assert 'orchestrator-deterministic' not in note


class TestActorClassTable:
    def test_every_kind_has_an_actor_class(self):
        # actor_class indexes the table, so a kind without a row would raise
        # inside the transition authority's legality gate.
        assert set(AGENT_KIND_ACTOR_CLASS) == set(AgentKind)


class TestPrefixTable:
    def test_every_prefix_is_reachable(self):
        # First match wins, so a prefix that an earlier entry already
        # covers would be dead.
        seen: list[str] = []
        for prefix, _kind in AGENT_KIND_PREFIXES:
            assert not any(prefix.startswith(earlier) for earlier in seen), prefix
            seen.append(prefix)

    def test_parser_kinds_absent_from_table(self):
        kinds = {kind for _prefix, kind in AGENT_KIND_PREFIXES}
        assert AgentKind.OTHER not in kinds
        assert AgentKind.ABSENT not in kinds
