"""Unit tests for the store codec: backend records and store failures rendered into fused-memory's shapes."""

import ast
import asyncio
import pathlib
from datetime import UTC, datetime

import pytest
from _ast_guard import imported_names_from, parse_python_module
from _fm_helpers import _make_rate_limit_error, make_insufficient_quota_error, wrap_like_graphiti
from _leaf_import_guard import imported_modules

from fused_memory.models.enums import SourceStore
from fused_memory.services import store_records
from fused_memory.services.store_records import (
    edge_to_dict,
    is_rate_limit_or_quota_error,
    metadata_row_text,
    serialize_temporal,
    store_failure_diagnostics,
)
from fused_memory.utils.mem0_content_keys import MEM0_CONTENT_KEYS

STORE_RECORDS = pathlib.Path(store_records.__file__)


class TestIsRateLimitOrQuotaError:
    """Classification contract for is_rate_limit_or_quota_error (task 2448).

    Pins which exceptions count as an embedding-provider rate-limit/quota
    error (and therefore trigger get_entity's degraded fallback) versus
    which must keep propagating as hard errors. Note the predicate matches
    ANY openai.RateLimitError or duck-typed status_code==429 — it does not
    distinguish hard quota exhaustion (insufficient_quota) from a transient,
    retryable too-many-requests rate limit; both degrade get_entity the same
    way since it has no retry loop of its own.
    """

    def test_real_openai_rate_limit_error_matches(self):
        """A real openai.RateLimitError (429, code=insufficient_quota) matches."""
        exc = _make_rate_limit_error()
        assert is_rate_limit_or_quota_error(exc) is True

    def test_duck_typed_status_code_429_matches(self):
        """A non-openai exception with a duck-typed status_code == 429 matches,
        even with no insufficient_quota code/message — this predicate matches
        transient/retryable 429s too, not just hard quota exhaustion."""

        class FakeQuotaError(Exception):
            status_code = 429

        assert is_rate_limit_or_quota_error(FakeQuotaError('rate limited')) is True

    def test_message_containing_insufficient_quota_matches(self):
        """An exception whose str() contains 'insufficient_quota' matches."""
        exc = Exception('insufficient_quota: no credits left')
        assert is_rate_limit_or_quota_error(exc) is True

    def test_runtime_error_does_not_match(self):
        """A plain RuntimeError unrelated to rate-limits/quota does not match."""
        assert is_rate_limit_or_quota_error(RuntimeError('search failed')) is False

    def test_value_error_does_not_match(self):
        """A plain ValueError unrelated to rate-limits/quota does not match."""
        assert is_rate_limit_or_quota_error(ValueError('nope')) is False

    def test_cancelled_error_does_not_match(self):
        """asyncio.CancelledError (a BaseException, not an Exception) never matches.

        Cancellation signals must never be classified as a rate-limit/quota
        error — they are structured-concurrency shutdown signals, not
        application failures.
        """
        assert is_rate_limit_or_quota_error(asyncio.CancelledError()) is False

    def test_message_substring_does_not_match_when_status_code_contradicts(self):
        """A message merely quoting 'insufficient_quota' must NOT match when the
        exception also carries a concrete, non-429 status_code — a definitive
        status code contradicts the fuzzy message-substring fallback (e.g. a
        wrapped/log-echo error that quotes an upstream message verbatim but is
        itself a distinct, non-rate-limit failure) (task 2448 review)."""

        class WrappedError(Exception):
            status_code = 500

        exc = WrappedError('upstream said: insufficient_quota, but this is a 500')
        assert is_rate_limit_or_quota_error(exc) is False

    def test_message_substring_does_not_match_when_code_attribute_present(self):
        """A message merely quoting 'insufficient_quota' must NOT match when the
        exception already carries an unrelated, non-empty `code` attribute — a
        concrete (even if non-matching) code classification takes precedence
        over the fuzzy message-substring fallback (task 2448 review)."""

        class WrappedError(Exception):
            code = 'some_other_code'

        exc = WrappedError('upstream said: insufficient_quota, but this is unrelated')
        assert is_rate_limit_or_quota_error(exc) is False

    def test_graphiti_wrapped_insufficient_quota_matches(self):
        """graphiti_core re-raises the provider 429 as its own unstructured
        RateLimitError, so the quota code is reachable only on __cause__
        (task 10922)."""
        exc = wrap_like_graphiti(make_insufficient_quota_error())
        assert is_rate_limit_or_quota_error(exc) is True


class TestEdgeToDict:
    """Unit tests for the module-level edge_to_dict helper."""

    def test_edge_to_dict_normalizes_dict_shape(self):
        """A plain EdgeDict (from get_valid_edges_for_node) normalizes uuid/fact,
        drops 'name', and yields temporal=None (EdgeDict carries no valid_at/invalid_at).
        """
        result = edge_to_dict({'uuid': 'e-1', 'fact': 'F', 'name': 'N'})
        assert result == {'uuid': 'e-1', 'fact': 'F', 'temporal': None}

    def test_edge_to_dict_dict_shape_with_temporal_serializes(self):
        """A dict input that DOES carry valid_at/invalid_at still serializes them via
        serialize_temporal, locking in the docstring's forward-compatibility claim
        that the dict branch stays correct if EdgeDict is later enriched with
        temporal fields.
        """
        dt_valid = datetime(2024, 3, 1, 10, 0, 0, tzinfo=UTC)
        result = edge_to_dict(
            {'uuid': 'e-1', 'fact': 'F', 'valid_at': dt_valid, 'invalid_at': None}
        )
        assert result == {
            'uuid': 'e-1',
            'fact': 'F',
            'temporal': {'valid_at': '2024-03-01T10:00:00+00:00', 'invalid_at': None},
        }


class TestSerializeTemporal:
    """Unit tests for the serialize_temporal module-level helper."""

    def test_both_none_returns_none(self):
        """When both valid_at and invalid_at are None, returns None."""
        result = serialize_temporal(None, None)
        assert result is None

    def test_both_set_returns_isoformat_dict(self):
        """When both are set, returns dict with ISO 8601 strings."""
        dt_valid = datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC)
        dt_invalid = datetime(2024, 6, 15, 12, 0, 0, tzinfo=UTC)
        result = serialize_temporal(dt_valid, dt_invalid)
        assert result is not None
        assert result['valid_at'] == '2024-01-15T12:00:00+00:00'
        assert result['invalid_at'] == '2024-06-15T12:00:00+00:00'

    def test_only_valid_at(self):
        """When only valid_at is set, returns dict with valid_at string and invalid_at=None."""
        dt = datetime(2024, 3, 1, 0, 0, 0, tzinfo=UTC)
        result = serialize_temporal(dt, None)
        assert result is not None
        assert result['valid_at'] == '2024-03-01T00:00:00+00:00'
        assert result['invalid_at'] is None

    def test_only_invalid_at(self):
        """When only invalid_at is set, returns dict with valid_at=None and invalid_at string.

        This covers the old truthiness bug: the original code used `if not valid_at and
        not invalid_at` as the outer guard — which would return None for falsy-but-not-None
        values. The fix uses identity checks (`is None`) for correctness.
        """
        dt = datetime(2024, 9, 1, 0, 0, 0, tzinfo=UTC)
        result = serialize_temporal(None, dt)
        assert result is not None
        assert result['valid_at'] is None
        assert result['invalid_at'] == '2024-09-01T00:00:00+00:00'

    def test_string_input_uses_str_fallback(self):
        """Raw ISO 8601 strings pass through str() instead of raising AttributeError.

        Graphiti may return temporal values as pre-serialized strings rather than
        datetime objects. serialize_temporal must not call .isoformat() on a string.
        """
        iso_valid = '2024-01-15T12:00:00+00:00'
        iso_invalid = '2024-06-15T12:00:00+00:00'
        result = serialize_temporal(iso_valid, iso_invalid)
        assert result is not None
        assert result['valid_at'] == iso_valid
        assert result['invalid_at'] == iso_invalid

    def test_integer_timestamp_uses_str_fallback(self):
        """Integer timestamps pass through str() instead of raising AttributeError.

        If a caller passes an integer Unix timestamp, serialize_temporal must not
        call .isoformat() on it. str(int) is returned as the fallback.
        """
        ts = 1705320000
        result = serialize_temporal(ts, None)
        assert result is not None
        assert result['valid_at'] == str(ts)
        assert result['invalid_at'] is None


class TestMetadataRowText:
    """metadata_row_text: the text of one get_memories_by_metadata row.

    Rows take the real scroll shape ``{'id', 'created_at', 'metadata'}`` of
    backends/mem0_client.py::Mem0Backend._normalise_point, where ``metadata``
    is the full payload.
    """

    def test_reads_the_text_from_the_payload_under_metadata(self):
        row = {
            'id': 'u',
            'created_at': '2026-01-01T00:00:00+00:00',
            'metadata': {'data': 'the text', 'topic': 't', 'created_at': '2026-01-01T00:00:00+00:00'},
        }

        assert metadata_row_text(row) == 'the text'

    def test_a_top_level_content_key_is_not_the_rows_text(self):
        row = {'id': 'u', 'content': 'stray', 'created_at': None, 'metadata': {'topic': 't'}}

        assert metadata_row_text(row) == ''

    @pytest.mark.parametrize(
        'row',
        [{'id': 'u'}, {'id': 'u', 'metadata': None}, {'id': 'u', 'metadata': 'not-a-dict'}],
        ids=['no-metadata-key', 'metadata-none', 'metadata-not-a-dict'],
    )
    def test_a_row_without_a_payload_dict_reads_as_empty(self, row):
        assert metadata_row_text(row) == ''


class TestStoreFailureDiagnosticsHelper:
    """store_failure_diagnostics builds the diagnostic dict for one failed store read (task 2653)."""

    def test_exception_variant_fields(self):
        diag = store_failure_diagnostics(
            SourceStore.graphiti,
            RuntimeError('cypher boom'),
            query='dup nodes q',
            project_id='reify',
            reason='exception',
        )

        assert diag['store'] == 'graphiti'
        assert diag['reason'] == 'exception'
        assert diag['error_type'] == 'RuntimeError'
        assert 'cypher boom' in diag['error']
        assert diag['query_len'] == len('dup nodes q')
        assert diag['project_id'] == 'reify'


def test_store_records_imports_nothing_from_memory_service():
    tree = parse_python_module(STORE_RECORDS)
    imported = imported_modules(tree)
    assert imported, 'no import scanned; this guard has lost its subject.'
    assert 'fused_memory.services.memory_service' not in imported
    assert 'memory_service' not in imported_names_from(tree, 'fused_memory.services')


def _module_level_sequence_literals(tree: ast.Module) -> list[tuple[object, ...]]:
    literals = []
    for node in tree.body:
        value = node.value if isinstance(node, (ast.Assign, ast.AnnAssign)) else None
        if isinstance(value, (ast.Tuple, ast.List)):
            try:
                literals.append(tuple(ast.literal_eval(value)))
            except ValueError:
                continue
    return literals


def test_store_records_reads_the_shared_content_keys_and_restates_none():
    tree = parse_python_module(STORE_RECORDS)
    assert 'mem0_payload_text' in imported_names_from(tree, 'fused_memory.utils.mem0_content_keys')
    assert tuple(MEM0_CONTENT_KEYS) not in _module_level_sequence_literals(tree)
    for key in MEM0_CONTENT_KEYS:
        assert metadata_row_text({'metadata': {key: 't'}}) == 't'
