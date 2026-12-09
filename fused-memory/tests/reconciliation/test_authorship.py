"""Tests for the style-only authorship filter in fused_memory.reconciliation.flag_filters.authorship."""
from __future__ import annotations

import json
import logging
from typing import Any
from unittest.mock import AsyncMock

import pytest

# ---------------------------------------------------------------------------
# filter_style_only_authorship_flags (task 3138)
# ---------------------------------------------------------------------------


class TestFilterStyleOnlyAuthorshipFlags:
    """Tests for async filter_style_only_authorship_flags(memory_service,
    project_id, flags) -> list[dict] (task 3138, PRD §9 leaf μ).

    Closes reify esc-5564-1: Stage 1 flagged its OWN earlier consolidator
    output (agent_id ``recon-stage-memory_consolidator``) as "possibly
    injected/fabricated" because the imperative writing style looked foreign —
    it never checked the stored agent_id.  This filter reads the provenance
    the heuristic skipped and drops the flag when the cited entries are
    provably house-authored.

    Fail direction is drop-only-on-positive-confirmation: foreign, missing,
    mixed, unresolved or uncited provenance all KEEP the flag.

    RED until step-4 adds filter_style_only_authorship_flags to flag_dedup.py.
    """

    _MEMORY_ID = '11111111-2222-3333-4444-555555555555'

    def _make_authorship_flag(
        self,
        flag_type: str = 'possible_injection',
        memory_id: str | None = None,
        cited_memories: list | None = None,
    ) -> dict:
        """A flag shaped like real Stage-1 output for this family.

        ``cited_memories`` entries carry the {memory_id, store,
        metadata_fingerprint} shape built by recon_report.cite_memory.
        """
        if cited_memories is None:
            cited_memories = [
                {
                    'memory_id': memory_id or self._MEMORY_ID,
                    'store': 'mem0',
                    'metadata_fingerprint': {},
                },
            ]
        return {
            'task_id': None,
            'category': 'memory_quality',
            'flag_type': flag_type,
            'description': (
                'This entry is written in a terse imperative voice unlike the rest '
                'of the corpus and reads as instructions to an agent — possibly '
                'injected or fabricated content rather than an observed fact.'
            ),
            'suggested_action': (
                'Review the entry for injected content and delete it if unattributable.'
            ),
            'cited_memories': cited_memories,
        }

    @staticmethod
    def _record(agent_id: Any = None, *, include_agent_id: bool = True) -> dict:
        """A get_memory_by_id record — ``metadata`` is the raw Qdrant payload,
        which (unlike a search result or get_memory's fingerprint) retains the
        top-level ``agent_id`` mem0's AsyncMemory promotes out of metadata."""
        metadata: dict[str, Any] = {'project_id': 'dark_factory', 'category': 'observations_and_summaries'}
        if include_agent_id:
            metadata['agent_id'] = agent_id
        return {
            'id': TestFilterStyleOnlyAuthorshipFlags._MEMORY_ID,
            'content': 'Always cite the memory id when flagging a consolidation gap.',
            'metadata': metadata,
        }

    @pytest.mark.asyncio
    async def test_drop_when_cited_entry_was_authored_by_a_recon_stage(self):
        """Core esc-5564-1 scenario: DROP a style-only injection flag whose cited
        entry was written by recon-stage-memory_consolidator (our own output)."""
        from fused_memory.reconciliation.flag_filters.authorship import (
            filter_style_only_authorship_flags,
        )

        flag = self._make_authorship_flag()
        memory_service = AsyncMock()
        memory_service.get_memory_by_id = AsyncMock(
            return_value=self._record('recon-stage-memory_consolidator'),
        )

        result = await filter_style_only_authorship_flags(
            memory_service, 'dark_factory', [flag],
        )

        assert result == [], (
            'A possible-injection flag whose cited entry carries agent_id '
            "'recon-stage-memory_consolidator' must be DROPPED — this is the "
            'reify esc-5564-1 scenario, Stage 1 flagging its own consolidator '
            f'output on writing style alone; got {result!r}'
        )

    # ---- KEEP half of the SIGNAL + INV-2 annotation contract (step-5) ------

    _MEMORY_ID_B = '99999999-8888-7777-6666-555555555555'

    @pytest.mark.asyncio
    async def test_keep_when_cited_entry_has_a_foreign_agent_id(self):
        """(KEEP) An unrecognised writer is real signal — never cleared."""
        from fused_memory.reconciliation.flag_filters.authorship import (
            filter_style_only_authorship_flags,
        )

        flag = self._make_authorship_flag()
        memory_service = AsyncMock()
        memory_service.get_memory_by_id = AsyncMock(return_value=self._record('attacker-xyz'))

        result = await filter_style_only_authorship_flags(
            memory_service, 'dark_factory', [flag],
        )

        assert result == [flag], (
            "A flag whose cited entry carries a foreign agent_id ('attacker-xyz') "
            f'must be KEPT — dropping it would disable the detection; got {result!r}'
        )
        provenance = flag.get('authorship_provenance')
        assert provenance is not None, (
            'A surviving candidate must carry an authorship_provenance annotation '
            'so a consumer reads the checked provenance as a field rather than '
            're-deriving it from the description prose (INV-2)'
        )
        assert provenance['decision'] == 'kept_foreign_author', (
            f"decision must name WHY the flag survived; got {provenance['decision']!r}"
        )
        assert provenance['checked'] == [
            {
                'memory_id': self._MEMORY_ID,
                'agent_id': 'attacker-xyz',
                'classification': 'foreign',
            },
        ], (
            'the annotation must record the memory_id, the agent_id actually read '
            f'(verbatim), and its classification; got {provenance["checked"]!r}'
        )

    @pytest.mark.asyncio
    async def test_keep_when_stored_agent_id_is_none(self):
        """(KEEP) A null agent_id is unknown provenance, not house authorship."""
        from fused_memory.reconciliation.flag_filters.authorship import (
            filter_style_only_authorship_flags,
        )

        flag = self._make_authorship_flag()
        memory_service = AsyncMock()
        memory_service.get_memory_by_id = AsyncMock(return_value=self._record(None))

        result = await filter_style_only_authorship_flags(
            memory_service, 'dark_factory', [flag],
        )

        assert result == [flag], (
            f'A flag whose cited entry stores agent_id=None must be KEPT; got {result!r}'
        )
        provenance = flag['authorship_provenance']
        assert provenance['decision'] == 'kept_missing_agent_id', (
            f"expected kept_missing_agent_id; got {provenance['decision']!r}"
        )
        assert provenance['checked'] == [
            {'memory_id': self._MEMORY_ID, 'agent_id': None, 'classification': 'missing'},
        ], (
            'the annotation must record the absent agent_id verbatim (None) so the '
            f'gap is legible without a re-read; got {provenance["checked"]!r}'
        )

    @pytest.mark.asyncio
    async def test_keep_when_agent_id_is_absent_from_the_payload(self):
        """(KEEP) No agent_id key at all — indistinguishable from unknown."""
        from fused_memory.reconciliation.flag_filters.authorship import (
            filter_style_only_authorship_flags,
        )

        flag = self._make_authorship_flag()
        memory_service = AsyncMock()
        memory_service.get_memory_by_id = AsyncMock(
            return_value=self._record(include_agent_id=False),
        )

        result = await filter_style_only_authorship_flags(
            memory_service, 'dark_factory', [flag],
        )

        assert result == [flag], (
            f'A flag whose cited entry has no agent_id key must be KEPT; got {result!r}'
        )
        assert flag['authorship_provenance']['decision'] == 'kept_missing_agent_id'
        assert flag['authorship_provenance']['checked'][0]['classification'] == 'missing'

    @pytest.mark.asyncio
    async def test_keep_when_agent_id_is_an_empty_string(self):
        """(KEEP) An empty agent_id carries no provenance."""
        from fused_memory.reconciliation.flag_filters.authorship import (
            filter_style_only_authorship_flags,
        )

        flag = self._make_authorship_flag()
        memory_service = AsyncMock()
        memory_service.get_memory_by_id = AsyncMock(return_value=self._record(''))

        result = await filter_style_only_authorship_flags(
            memory_service, 'dark_factory', [flag],
        )

        assert result == [flag], (
            f"A flag whose cited entry stores agent_id='' must be KEPT; got {result!r}"
        )
        assert flag['authorship_provenance']['checked'][0] == {
            'memory_id': self._MEMORY_ID,
            'agent_id': '',
            'classification': 'missing',
        }

    @pytest.mark.asyncio
    async def test_keep_when_citations_are_mixed_internal_and_foreign(self):
        """(KEEP) A partially-internal claim is not cleared — one foreign
        citation is enough to keep the whole flag standing."""
        from fused_memory.reconciliation.flag_filters.authorship import (
            filter_style_only_authorship_flags,
        )

        flag = self._make_authorship_flag(cited_memories=[
            {'memory_id': self._MEMORY_ID, 'store': 'mem0', 'metadata_fingerprint': {}},
            {'memory_id': self._MEMORY_ID_B, 'store': 'mem0', 'metadata_fingerprint': {}},
        ])
        by_id = {
            self._MEMORY_ID: self._record('recon-stage-memory_consolidator'),
            self._MEMORY_ID_B: self._record('attacker-xyz'),
        }
        memory_service = AsyncMock()
        memory_service.get_memory_by_id = AsyncMock(
            side_effect=lambda _project_id, memory_id: by_id[memory_id],
        )

        result = await filter_style_only_authorship_flags(
            memory_service, 'dark_factory', [flag],
        )

        assert result == [flag], (
            'A flag citing one house-authored AND one foreign-authored entry must '
            f'be KEPT — a partially-internal claim is not cleared; got {result!r}'
        )
        provenance = flag['authorship_provenance']
        assert provenance['decision'] == 'kept_mixed_authors', (
            f"expected kept_mixed_authors; got {provenance['decision']!r}"
        )
        assert provenance['checked'] == [
            {
                'memory_id': self._MEMORY_ID,
                'agent_id': 'recon-stage-memory_consolidator',
                'classification': 'internal',
            },
            {
                'memory_id': self._MEMORY_ID_B,
                'agent_id': 'attacker-xyz',
                'classification': 'foreign',
            },
        ], (
            'the annotation must name every checked citation and its own verdict, '
            f'in citation order; got {provenance["checked"]!r}'
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize('cited', [[], None])
    async def test_keep_candidate_with_no_citations(self, cited):
        """(KEEP) An unattributable claim stays flaggable — and performs no lookup."""
        from fused_memory.reconciliation.flag_filters.authorship import (
            filter_style_only_authorship_flags,
        )

        flag = self._make_authorship_flag()
        if cited is None:
            flag.pop('cited_memories')
        else:
            flag['cited_memories'] = cited
        memory_service = AsyncMock()
        memory_service.get_memory_by_id = AsyncMock(
            return_value=self._record('recon-stage-memory_consolidator'),
        )

        result = await filter_style_only_authorship_flags(
            memory_service, 'dark_factory', [flag],
        )

        assert result == [flag], (
            'A candidate flag citing nothing must be KEPT — an unattributable '
            f'claim stays flaggable; got {result!r}'
        )
        memory_service.get_memory_by_id.assert_not_called()
        assert flag['authorship_provenance'] == {
            'checked': [],
            'decision': 'kept_no_resolvable_citations',
        }

    # ---- fail-safe / scope / degrade / malformed guards (step-7) -----------

    @pytest.mark.asyncio
    async def test_keep_when_lookup_raises(self):
        """(FAIL-SAFE) A backend error is 'unknown', never 'internal' — KEEP the
        flag, record the unresolved citation, and never propagate the error."""
        from fused_memory.reconciliation.flag_filters.authorship import (
            filter_style_only_authorship_flags,
        )

        flag = self._make_authorship_flag()
        memory_service = AsyncMock()
        memory_service.get_memory_by_id = AsyncMock(side_effect=TimeoutError('qdrant timeout'))

        result = await filter_style_only_authorship_flags(
            memory_service, 'dark_factory', [flag],
        )

        assert result == [flag], (
            'A get_memory_by_id error must KEEP the flag — a failed provenance '
            f'read is unknown authorship, never confirmed-internal; got {result!r}'
        )
        assert flag['authorship_provenance']['checked'] == [
            {
                'memory_id': self._MEMORY_ID,
                'agent_id': None,
                'classification': 'unresolved',
            },
        ], (
            'the unresolved citation must be recorded so the uncertainty is '
            f'legible; got {flag["authorship_provenance"]["checked"]!r}'
        )

    @pytest.mark.asyncio
    async def test_keep_when_memory_not_found(self):
        """(FAIL-SAFE) A None record (memory not found) is unresolved, not internal."""
        from fused_memory.reconciliation.flag_filters.authorship import (
            filter_style_only_authorship_flags,
        )

        flag = self._make_authorship_flag()
        memory_service = AsyncMock()
        memory_service.get_memory_by_id = AsyncMock(return_value=None)

        result = await filter_style_only_authorship_flags(
            memory_service, 'dark_factory', [flag],
        )

        assert result == [flag], (
            f'A not-found cited memory must KEEP the flag; got {result!r}'
        )
        assert flag['authorship_provenance']['checked'][0]['classification'] == 'unresolved'

    @pytest.mark.asyncio
    async def test_non_candidate_flag_type_passes_through_without_lookup(self):
        """(SCOPE) Only flag_types AUTHORSHIP_SUSPICION_FAMILY matches are checked."""
        from fused_memory.reconciliation.flag_filters.authorship import (
            filter_style_only_authorship_flags,
        )

        flag = self._make_authorship_flag(flag_type='stale_metadata')
        before = json.dumps(flag, sort_keys=True)
        memory_service = AsyncMock()

        result = await filter_style_only_authorship_flags(
            memory_service, 'dark_factory', [flag],
        )

        assert result == [flag]
        memory_service.get_memory_by_id.assert_not_called()
        assert json.dumps(flag, sort_keys=True) == before, (
            'a non-candidate flag must be left byte-identical — in particular it '
            'must never gain an authorship_provenance key'
        )
        assert 'authorship_provenance' not in flag

    @pytest.mark.asyncio
    async def test_all_non_candidate_batch_performs_zero_lookups(self):
        """(SCOPE) A batch with no candidates does no I/O at all."""
        from fused_memory.reconciliation.flag_filters.authorship import (
            filter_style_only_authorship_flags,
        )

        flags = [
            self._make_authorship_flag(flag_type='stale_metadata'),
            {'task_id': '7', 'flag_type': 'systemic_pattern', 'description': 'x'},
        ]
        memory_service = AsyncMock()

        result = await filter_style_only_authorship_flags(
            memory_service, 'dark_factory', flags,
        )

        assert result == flags
        memory_service.get_memory_by_id.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('memory_service_falsy', 'project_id'),
        [(True, 'dark_factory'), (False, ''), (False, None)],
    )
    async def test_degrades_to_pass_through_on_falsy_inputs(
        self, memory_service_falsy, project_id,
    ):
        """(DEGRADE) A falsy memory_service or project_id is a no-op pass-through."""
        from fused_memory.reconciliation.flag_filters.authorship import (
            filter_style_only_authorship_flags,
        )

        flag = self._make_authorship_flag()
        memory_service = None if memory_service_falsy else AsyncMock()

        result = await filter_style_only_authorship_flags(
            memory_service, project_id, [flag],
        )

        assert result == [flag], (
            'a falsy memory_service/project_id must degrade to an unchanged '
            f'pass-through, mirroring the sibling filters; got {result!r}'
        )
        assert 'authorship_provenance' not in flag

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'entry',
        [
            'not-a-dict',
            None,
            {'memory_id': 'aaaa-bbbb', 'store': 'graphiti', 'metadata_fingerprint': {}},
            {'store': 'mem0', 'metadata_fingerprint': {}},
            {'memory_id': '', 'store': 'mem0', 'metadata_fingerprint': {}},
        ],
    )
    async def test_unresolvable_citation_shapes_are_skipped_and_cannot_clear(self, entry):
        """(MALFORMED) Non-dict / non-mem0 / memory_id-less citations are skipped
        without a lookup, and alone leave nothing that could clear the flag.

        The non-mem0 skip is load-bearing: get_memory_by_id is a Mem0/Qdrant
        point-id read, so resolving a graphiti edge uuid through it would
        return not-found for EVERY graph citation (citation_verifier's guard).
        """
        from fused_memory.reconciliation.flag_filters.authorship import (
            filter_style_only_authorship_flags,
        )

        flag = self._make_authorship_flag(cited_memories=[entry])
        memory_service = AsyncMock()
        memory_service.get_memory_by_id = AsyncMock(
            return_value=self._record('recon-stage-memory_consolidator'),
        )

        result = await filter_style_only_authorship_flags(
            memory_service, 'dark_factory', [flag],
        )

        assert result == [flag], (
            f'citation {entry!r} is unresolvable and must not clear the flag; '
            f'got {result!r}'
        )
        memory_service.get_memory_by_id.assert_not_called()
        assert flag['authorship_provenance'] == {
            'checked': [],
            'decision': 'kept_no_resolvable_citations',
        }

    @pytest.mark.asyncio
    async def test_preserves_input_order_and_leaves_non_candidates_untouched(self):
        """Order-preserving, and only candidate flags are ever touched."""
        from fused_memory.reconciliation.flag_filters.authorship import (
            filter_style_only_authorship_flags,
        )

        benign1 = {'task_id': '1', 'flag_type': 'stale_metadata', 'description': 'a'}
        dropped = self._make_authorship_flag(memory_id=self._MEMORY_ID)
        benign2 = {'task_id': '2', 'flag_type': 'systemic_pattern', 'description': 'b'}
        survivor = self._make_authorship_flag(
            flag_type='possible_fabrication', memory_id=self._MEMORY_ID_B,
        )
        benign3 = {'task_id': '3', 'flag_type': 'false_absence', 'description': 'c'}
        benign_before = json.dumps([benign1, benign2, benign3], sort_keys=True)

        by_id = {
            self._MEMORY_ID: self._record('recon-stage-task_knowledge_sync'),
            self._MEMORY_ID_B: self._record('attacker-xyz'),
        }
        memory_service = AsyncMock()
        memory_service.get_memory_by_id = AsyncMock(
            side_effect=lambda _project_id, memory_id: by_id[memory_id],
        )

        flags = [benign1, dropped, benign2, survivor, benign3]
        result = await filter_style_only_authorship_flags(
            memory_service, 'dark_factory', flags,
        )

        assert result == [benign1, benign2, survivor, benign3], (
            f'survivors must keep their original relative order; got {result!r}'
        )
        assert json.dumps([benign1, benign2, benign3], sort_keys=True) == benign_before, (
            'non-candidate flags must not be mutated'
        )
        assert flags == [benign1, dropped, benign2, survivor, benign3], (
            'the input list itself must never be mutated'
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'flag_type',
        ['Prompt-Injection', 'injection_possible', 'Foreign Authorship', 'CONTENT_FABRICATED'],
    )
    async def test_canonical_variant_spellings_are_candidates_and_dropped_when_house_authored(
        self, flag_type,
    ):
        """A case/separator/word-order respelling of a known spelling is a candidate.

        This widening (task 6005) is intentional and safe: the filter matches
        through AUTHORSHIP_SUSPICION_FAMILY, and dropping still requires
        wholly-house-authored provenance.
        """
        from fused_memory.reconciliation.flag_filters.authorship import (
            filter_style_only_authorship_flags,
        )

        flag = self._make_authorship_flag(flag_type=flag_type)
        memory_service = AsyncMock()
        memory_service.get_memory_by_id = AsyncMock(
            return_value=self._record('recon-stage-memory_consolidator'),
        )

        result = await filter_style_only_authorship_flags(
            memory_service, 'dark_factory', [flag],
        )

        assert result == []
        memory_service.get_memory_by_id.assert_awaited()

    @pytest.mark.asyncio
    async def test_possible_drift_log_keeps_its_event_name_and_names_the_family(self, caplog):
        from fused_memory.reconciliation.flag_filters.authorship import (
            filter_style_only_authorship_flags,
        )

        flags = [
            {'flag_type': 'injection_risk_detected'},
            {'flag_type': 'fabrication_suspected'},
            {'flag_type': 'foreign_key_violation'},
            {'flag_type': 'Possible-Injection'},
            {'flag_type': 'stale_metadata'},
        ]

        with caplog.at_level(logging.INFO, logger='fused_memory.reconciliation.flag_identity'):
            await filter_style_only_authorship_flags(AsyncMock(), 'dark_factory', flags)

        drift = [
            r.getMessage()
            for r in caplog.records
            if 'style_only_authorship_filter_possible_drift' in r.getMessage()
        ]
        assert len(drift) == 1, drift
        assert drift[0].startswith(
            'reconciliation.style_only_authorship_filter_possible_drift '
        )
        assert 'family=authorship_suspicion' in drift[0]
        assert (
            "unmatched_flag_types=['injection_risk_detected', 'fabrication_suspected', "
            "'foreign_key_violation']"
        ) in drift[0]
