"""Unit tests for the Mem0 write-metadata policy helpers, called directly."""

import pathlib

from _ast_guard import imported_names_from, parse_python_module
from _leaf_import_guard import imported_modules

from fused_memory.services import memory_metadata_policy
from fused_memory.services.memory_metadata_policy import (
    cycle_summary_run_id_backfill,
    infer_recon_pool,
    missing_cycle_summary_keys,
    normalize_task_id_metadata,
)

MEMORY_METADATA_POLICY = (
    pathlib.Path(__file__).parents[1]
    / 'src'
    / 'fused_memory'
    / 'services'
    / 'memory_metadata_policy.py'
)


class TestReconPoolAutoTag:
    """Module-level infer_recon_pool helper + CYCLE_SUMMARY_STAGE_TO_RECON_POOL map.

    recon_pool is the only key the pool-cap trim and prune script filter on
    (reconciliation/summary_pool.py, scripts/prune_recon_cycle_summaries.py).
    infer_recon_pool derives it server-side from metadata.stage for
    kind == 'cycle_summary' writes only, so tagging no longer depends on LLM
    prompt compliance (task 2077).
    """

    def test_memory_consolidator_stage_maps_to_stage1_pool(self):
        meta = {'kind': 'cycle_summary', 'stage': 'memory_consolidator'}
        assert infer_recon_pool(meta) == 'stage1_cycle_summary'

    def test_task_knowledge_sync_stage_maps_to_stage2_pool(self):
        meta = {'kind': 'cycle_summary', 'stage': 'task_knowledge_sync'}
        assert infer_recon_pool(meta) == 'stage2_cycle_summary'

    def test_missing_stage_returns_none(self):
        """stage absent -> cannot infer; add_memory must leave any caller recon_pool alone."""
        meta = {'kind': 'cycle_summary'}
        assert infer_recon_pool(meta) is None

    def test_unknown_stage_returns_none(self):
        meta = {'kind': 'cycle_summary', 'stage': 'unknown_stage'}
        assert infer_recon_pool(meta) is None

    def test_non_cycle_summary_kind_returns_none(self):
        """Only kind == 'cycle_summary' writes are touched; other kinds pass through untouched."""
        meta = {'kind': 'note', 'stage': 'memory_consolidator'}
        assert infer_recon_pool(meta) is None

    def test_empty_metadata_returns_none(self):
        assert infer_recon_pool({}) is None

    def test_map_matches_canonical_per_stage_constants(self):
        """Sanity check: the per-stage constants and the map's values must be
        the SAME object (identity) as the leaf-module source of truth
        (recon_pool_map.py, task 2140) — i.e. every site aliases those
        objects today rather than defining its own copy.

        Caveat: 'stage1_cycle_summary' / 'stage2_cycle_summary' are
        identifier-like literals that CPython typically interns, so `is`
        can still hold even if a stage re-introduced its own literal
        definition — this assertion alone does not prove duplication is
        impossible. The real duplication guards are the
        `== 'stage1_cycle_summary'` / `== 'stage2_cycle_summary'` pins on
        the stage constants plus TestReconPoolMapImportOrder's fresh-
        subprocess import-order check; this test only pins that today's
        objects are aliased, not redefined."""
        from fused_memory.reconciliation.recon_pool_map import (
            STAGE1_CYCLE_SUMMARY_RECON_POOL,
            STAGE2_CYCLE_SUMMARY_RECON_POOL,
        )
        from fused_memory.reconciliation.stages.memory_consolidator import (
            _STAGE1_CYCLE_SUMMARY_RECON_POOL,
        )
        from fused_memory.reconciliation.stages.task_knowledge_sync import (
            _STAGE2_CYCLE_SUMMARY_RECON_POOL,
        )
        assert _STAGE1_CYCLE_SUMMARY_RECON_POOL is STAGE1_CYCLE_SUMMARY_RECON_POOL
        assert _STAGE2_CYCLE_SUMMARY_RECON_POOL is STAGE2_CYCLE_SUMMARY_RECON_POOL
        assert (
            memory_metadata_policy.CYCLE_SUMMARY_STAGE_TO_RECON_POOL['memory_consolidator']
            is _STAGE1_CYCLE_SUMMARY_RECON_POOL
        )
        assert (
            memory_metadata_policy.CYCLE_SUMMARY_STAGE_TO_RECON_POOL['task_knowledge_sync']
            is _STAGE2_CYCLE_SUMMARY_RECON_POOL
        )

    def test_map_is_the_shared_recon_pool_map_object(self):
        """CYCLE_SUMMARY_STAGE_TO_RECON_POOL is imported from, not a copy of,
        the leaf module's canonical dict (task 2140)."""
        from fused_memory.reconciliation.recon_pool_map import (
            CYCLE_SUMMARY_STAGE_TO_RECON_POOL,
        )
        assert memory_metadata_policy.CYCLE_SUMMARY_STAGE_TO_RECON_POOL is CYCLE_SUMMARY_STAGE_TO_RECON_POOL


class TestMissingCycleSummaryKeys:
    """Module-level missing_cycle_summary_keys helper (task 2094).

    Returns which required keys among ('stage', 'run_id') are missing/invalid
    on a cycle_summary write, else []. stage is invalid when absent, non-str,
    or not a known key in CYCLE_SUMMARY_STAGE_TO_RECON_POOL. run_id is
    invalid when absent, non-str, or empty/whitespace-only. Non-cycle_summary
    kinds (and empty metadata) are never flagged.
    """

    def test_known_stage1_and_run_id_present_returns_empty(self):
        meta = {'kind': 'cycle_summary', 'stage': 'memory_consolidator', 'run_id': 'r1'}
        assert missing_cycle_summary_keys(meta) == []

    def test_known_stage2_and_run_id_present_returns_empty(self):
        meta = {'kind': 'cycle_summary', 'stage': 'task_knowledge_sync', 'run_id': 'r1'}
        assert missing_cycle_summary_keys(meta) == []

    def test_valid_stage_missing_run_id_flags_run_id(self):
        meta = {'kind': 'cycle_summary', 'stage': 'memory_consolidator'}
        assert missing_cycle_summary_keys(meta) == ['run_id']

    def test_valid_stage_empty_run_id_flags_run_id(self):
        meta = {
            'kind': 'cycle_summary',
            'stage': 'memory_consolidator',
            'run_id': '',
        }
        assert missing_cycle_summary_keys(meta) == ['run_id']

    def test_valid_stage_whitespace_run_id_flags_run_id(self):
        meta = {
            'kind': 'cycle_summary',
            'stage': 'memory_consolidator',
            'run_id': '   ',
        }
        assert missing_cycle_summary_keys(meta) == ['run_id']

    def test_missing_stage_present_run_id_flags_stage(self):
        meta = {'kind': 'cycle_summary', 'run_id': 'r1'}
        assert missing_cycle_summary_keys(meta) == ['stage']

    def test_unknown_stage_present_run_id_flags_stage(self):
        meta = {'kind': 'cycle_summary', 'stage': 'unknown_stage', 'run_id': 'r1'}
        assert missing_cycle_summary_keys(meta) == ['stage']

    def test_both_missing_returns_stable_order(self):
        """Both absent -> ['stage', 'run_id'], deterministic order."""
        meta = {'kind': 'cycle_summary'}
        assert missing_cycle_summary_keys(meta) == ['stage', 'run_id']

    def test_non_cycle_summary_kind_returns_empty(self):
        meta = {'kind': 'note'}
        assert missing_cycle_summary_keys(meta) == []

    def test_empty_metadata_returns_empty(self):
        assert missing_cycle_summary_keys({}) == []


class TestCycleSummaryRunIdBackfillHelper:
    """Module-level cycle_summary_run_id_backfill pure helper (task 2109).

    Auto-backfills a missing/invalid cycle_summary run_id from an
    authoritative causation id, server-side, independent of LLM prompt
    compliance — mirrors the infer_recon_pool precedent (task 2077).

    Two candidate sources are checked, in order:
      1. meta['_causation_id'] — the task's literal wording; also what a
         direct in-process caller would set.
      2. the causation_id parameter — the production MCP-boundary path:
         server/tools.py::_extract_causation pops '_causation_id' out of the
         metadata dict into this parameter before MemoryService.add_memory
         runs, so on the real reconciliation stage-agent path
         meta['_causation_id'] is always absent and the run_id value lives
         only in this parameter.

    RED: the helper does not exist yet (ImportError).
    """

    def test_missing_run_id_backfills_from_meta_causation_id(self):
        meta = {
            'kind': 'cycle_summary',
            'stage': 'memory_consolidator',
            '_causation_id': 'run-a',
        }
        assert cycle_summary_run_id_backfill(meta, None) == 'run-a'

    def test_missing_run_id_backfills_from_causation_id_param(self):
        """The production MCP-boundary path: _extract_causation already
        popped _causation_id out of metadata into the causation_id
        parameter, so meta has no '_causation_id' key at all."""
        meta = {'kind': 'cycle_summary', 'stage': 'memory_consolidator'}
        assert cycle_summary_run_id_backfill(meta, 'run-b') == 'run-b'

    def test_both_sources_present_prefers_meta_causation_id(self):
        meta = {
            'kind': 'cycle_summary',
            'stage': 'memory_consolidator',
            '_causation_id': 'run-a',
        }
        assert cycle_summary_run_id_backfill(meta, 'run-b') == 'run-a'

    def test_run_id_already_valid_returns_none(self):
        """Nothing to repair — must not clobber a valid caller-supplied run_id."""
        meta = {
            'kind': 'cycle_summary',
            'stage': 'memory_consolidator',
            'run_id': 'r1',
            '_causation_id': 'run-a',
        }
        assert cycle_summary_run_id_backfill(meta, 'run-b') is None

    def test_empty_or_whitespace_run_id_backfills_stripped_value(self):
        """run_id present but empty/whitespace-only is treated as missing,
        and the backfilled value is stripped."""
        meta = {
            'kind': 'cycle_summary',
            'stage': 'memory_consolidator',
            'run_id': '   ',
        }
        assert cycle_summary_run_id_backfill(meta, '  run-c  ') == 'run-c'

    def test_no_source_available_returns_none(self):
        """run_id absent AND no causation source anywhere -> unrepairable, None."""
        meta = {'kind': 'cycle_summary', 'stage': 'memory_consolidator'}
        assert cycle_summary_run_id_backfill(meta, None) is None

    def test_non_cycle_summary_kind_returns_none(self):
        """Only kind == 'cycle_summary' writes are ever touched, even when a
        causation source is available."""
        meta = {'kind': 'note'}
        assert cycle_summary_run_id_backfill(meta, 'run-b') is None


# ---------------------------------------------------------------------------
# Task 2620 amendment: normalize_task_id_metadata helper tests (extracted
# shared helper, sibling of apply_cycle_summary_metadata_tagging above)
# ---------------------------------------------------------------------------

class TestNormalizeTaskIdMetadata:
    """Module-level normalize_task_id_metadata helper (task 2620 amendment).

    Extracted from add_memory's inline task_id coercion so add_system_record
    (a parallel Mem0-only write path sharing the same exact-match read
    filters) gets identical treatment — see normalize_task_id_metadata's
    docstring for the full false-negative rationale.
    """

    def test_int_task_id_normalized_to_str(self):
        meta = {'task_id': 2614}
        normalize_task_id_metadata(meta)
        assert meta['task_id'] == '2614'

    def test_str_task_id_unaffected(self):
        meta = {'task_id': '2614'}
        normalize_task_id_metadata(meta)
        assert meta['task_id'] == '2614'

    def test_missing_task_id_key_unaffected(self):
        meta = {'other_key': 'value'}
        normalize_task_id_metadata(meta)
        assert 'task_id' not in meta

    def test_none_task_id_value_unaffected(self):
        """A present-but-None task_id (distinct from a missing key) must not
        be coerced to the string 'None'."""
        meta = {'task_id': None}
        normalize_task_id_metadata(meta)
        assert meta['task_id'] is None


def test_memory_metadata_policy_imports_nothing_from_memory_service():
    tree = parse_python_module(MEMORY_METADATA_POLICY)
    imported = imported_modules(tree)
    assert imported, 'no import scanned; this guard has lost its subject.'
    assert 'fused_memory.services.memory_service' not in imported
    assert 'memory_service' not in imported_names_from(tree, 'fused_memory.services')
