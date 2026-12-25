"""Tests for fused_memory.reconciliation.internal_writers (task 3138).

The registry answers exactly one question: "is this agent_id a recognised
house-operated writer?"  It is the provenance source for
``flag_dedup.filter_style_only_authorship_flags`` and the render source for the
Stage-1 ``## Authorship Provenance Before Injection Flags`` prompt section,
closing the reify esc-5564-1 incident in which Stage 1 flagged its own earlier
consolidator output (agent_id ``recon-stage-memory_consolidator``) as "possibly
injected/fabricated" purely because the imperative writing style looked foreign
— it never checked the stored agent_id.

RED until step-2 creates the module.
"""
from __future__ import annotations

import pytest


class TestIsInternalWriter:
    """Tests for ``is_internal_writer(agent_id) -> bool``.

    Fail direction matters: this predicate gates a DROP of a security-shaped
    flag, so anything it does not positively recognise must classify as NOT
    internal (False), never as internal.
    """

    @pytest.mark.parametrize(
        'agent_id',
        [
            # The esc-5564-1 writer itself — the whole reason this registry exists.
            'recon-stage-memory_consolidator',
            'recon-stage-task_knowledge_sync',
            # Defensive: the ``reconciliation-stage-N`` doc-convention spelling
            # (CLAUDE.md write-tagging examples) as well as the runtime one.
            'reconciliation-stage-1',
            # Orchestrator-dispatched task agents.
            'claude-task-3138-architect',
            'orchestrator-task-3138',
            # The documented interactive/operator agent id.
            'claude-interactive',
        ],
    )
    def test_house_writer_populations_are_internal(self, agent_id):
        """Every house-operated writer family the task names classifies internal."""
        from fused_memory.reconciliation.internal_writers import is_internal_writer

        assert is_internal_writer(agent_id) is True, (
            f'{agent_id!r} is a house-operated writer and must classify as '
            'internal — otherwise the esc-5564-1 self-flagging recurs'
        )

    @pytest.mark.parametrize('agent_id', ['attacker-xyz', 'unknown-writer-7'])
    def test_foreign_agent_ids_are_not_internal(self, agent_id):
        """A genuinely unrecognised writer must NOT be cleared as house output."""
        from fused_memory.reconciliation.internal_writers import is_internal_writer

        assert is_internal_writer(agent_id) is False, (
            f'{agent_id!r} matches no house writer prefix and must classify as '
            'foreign — clearing it would silently disable injection detection'
        )

    @pytest.mark.parametrize('agent_id', [None, '', 123, {}, [], 0.0, object()])
    def test_absent_or_non_string_agent_ids_are_not_internal(self, agent_id):
        """Missing / empty / non-string provenance is unknown, never internal."""
        from fused_memory.reconciliation.internal_writers import is_internal_writer

        assert is_internal_writer(agent_id) is False, (
            f'{agent_id!r} carries no usable provenance and must classify as '
            'NOT internal (unknown authorship stays flaggable)'
        )


class TestB7Rows:
    """PRD S14 B7: the registry classifies through the shared parse, so both
    recon-stage spellings are internal and ``orchestrator-deterministic-*``
    stays outside."""

    @pytest.mark.parametrize(
        'agent_id, expected',
        [
            ('recon-stage-memory_consolidator', True),
            ('reconciliation-stage-1', True),
            ('claude-task-9', True),
            ('orchestrator-task-7', True),
            ('claude-interactive', True),
            ('orchestrator-deterministic-x', False),
            (None, False),
            ('', False),
            (42, False),
            ('attacker-xyz', False),
        ],
    )
    def test_b7_row(self, agent_id, expected):
        from fused_memory.reconciliation.internal_writers import is_internal_writer

        assert is_internal_writer(agent_id) is expected


class TestInternalWriterKinds:
    """The kind set is the single source for BOTH the code gate and the
    rendered Stage-1 prompt fragment (INV-5); the prefixes each kind covers
    live once, in ``shared.agent_identity.AGENT_KIND_PREFIXES``."""

    def test_kinds_is_a_non_empty_frozenset_of_agent_kinds(self):
        from shared.agent_identity import AgentKind

        from fused_memory.reconciliation.internal_writers import INTERNAL_WRITER_KINDS

        assert isinstance(INTERNAL_WRITER_KINDS, frozenset)
        assert INTERNAL_WRITER_KINDS, (
            'an empty registry renders a blank Stage-1 policy and makes the gate a no-op'
        )
        assert all(isinstance(kind, AgentKind) for kind in INTERNAL_WRITER_KINDS)

    def test_kinds_admit_house_writers_and_exclude_the_rest(self):
        from shared.agent_identity import AgentKind

        from fused_memory.reconciliation.internal_writers import INTERNAL_WRITER_KINDS

        assert {
            AgentKind.RECON_STAGE,
            AgentKind.TASK_AGENT,
            AgentKind.INTERACTIVE,
            AgentKind.ORCHESTRATOR,
        } <= INTERNAL_WRITER_KINDS
        assert AgentKind.DETERMINISTIC not in INTERNAL_WRITER_KINDS
        assert AgentKind.OTHER not in INTERNAL_WRITER_KINDS
        assert AgentKind.ABSENT not in INTERNAL_WRITER_KINDS

    def test_population_note_is_rendered_from_the_kinds(self):
        """The prompt fragment is rendered FROM the kind set, never hand-transcribed."""
        from shared.agent_identity import describe_agent_kinds

        from fused_memory.reconciliation.internal_writers import (
            INTERNAL_WRITER_KINDS,
            INTERNAL_WRITER_POPULATION_NOTE,
        )

        assert describe_agent_kinds(INTERNAL_WRITER_KINDS) == INTERNAL_WRITER_POPULATION_NOTE
