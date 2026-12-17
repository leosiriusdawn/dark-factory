"""Tests for orchestrator.build_cache_facts: the typed ``build_cache`` facts of a
verify (plans/canonical-build-path-shared-cache-prd.md C6, C9 and C10).

The parse tests read reify's real producer bytes from
``fixtures/reify_verify_event_channel/build_cache.events.jsonl`` (see its
PROVENANCE.md).
"""

from __future__ import annotations

import dataclasses
import json
import logging
from collections.abc import Mapping
from pathlib import Path
from typing import cast

import pytest

from orchestrator.build_cache_facts import (
    BuildCacheFacts,
    BuildMode,
    CacheBackend,
    CacheHealth,
    CachePolicy,
    CacheReason,
    build_cache_from_wire,
    fold,
    from_event,
)
from orchestrator.verify import VerifyResult
from orchestrator.verify_runner import result_from_dict, result_to_dict

FIXTURE = Path(__file__).parent / 'fixtures' / 'reify_verify_event_channel' / 'build_cache.events.jsonl'

WIRE_KEYS = {
    'mode', 'backend', 'policy', 'reason', 'hits', 'misses', 'write_errors',
    'uncached_machine_flags', 'detached_server', 'wall_secs', 'cpu_secs', 'expect_canon',
}


def sample_record() -> dict[str, object]:
    return json.loads(FIXTURE.read_text())


def facts(
    mode: BuildMode = BuildMode.CANON,
    reason: CacheReason = CacheReason.NONE,
    backend: CacheBackend = CacheBackend.SHARED,
    policy: CachePolicy = CachePolicy.SHARED,
    *,
    expect_canon: bool = False,
    hits: int = 0,
    misses: int = 0,
    write_errors: int = 0,
    uncached_machine_flags: int = 0,
    detached_server: int = 0,
    wall_secs: float = 0.0,
    cpu_secs: float = 0.0,
) -> BuildCacheFacts:
    return BuildCacheFacts(
        mode=mode, backend=backend, policy=policy, reason=reason, hits=hits, misses=misses,
        write_errors=write_errors, uncached_machine_flags=uncached_machine_flags,
        detached_server=detached_server, wall_secs=wall_secs, cpu_secs=cpu_secs,
        expect_canon=expect_canon,
    )


class TestFromEvent:
    def test_reads_reify_sample(self) -> None:
        assert from_event(sample_record()) == BuildCacheFacts(
            mode=BuildMode.CANON,
            backend=CacheBackend.SHARED,
            policy=CachePolicy.SHARED,
            reason=CacheReason.NONE,
            hits=1150,
            misses=0,
            write_errors=0,
            uncached_machine_flags=0,
            detached_server=0,
            wall_secs=412.5,
            cpu_secs=2964.25,
            expect_canon=False,
        )

    def test_reason_none_is_the_empty_string(self) -> None:
        assert CacheReason.NONE == ''

    @pytest.mark.parametrize('key', ['mode', 'backend', 'policy', 'reason'])
    def test_missing_vocabulary_field_drops_the_record(self, key: str) -> None:
        record = sample_record()
        del record[key]
        assert from_event(record) is None

    @pytest.mark.parametrize(
        ('key', 'value'),
        [
            ('mode', 'sideways'),
            ('backend', 'bogus'),
            ('policy', 'lazy'),
            ('reason', 'cosmic_rays'),
            ('mode', None),
            ('backend', 3),
        ],
    )
    def test_out_of_vocabulary_field_drops_the_record(self, key: str, value: object) -> None:
        record = sample_record()
        record[key] = value
        assert from_event(record) is None

    def test_not_a_mapping_is_dropped(self) -> None:
        assert from_event(cast('Mapping[str, object]', ['build_cache'])) is None

    @pytest.mark.parametrize('bad', [None, True, False, 'seven', [1], {'n': 1}])
    @pytest.mark.parametrize(
        'key',
        ['hits', 'misses', 'write_errors', 'uncached_machine_flags', 'detached_server',
         'wall_secs', 'cpu_secs'],
    )
    def test_bad_number_adds_nothing(self, key: str, bad: object) -> None:
        record = sample_record()
        record[key] = bad
        parsed = from_event(record)
        assert parsed is not None
        assert getattr(parsed, key) == 0
        expected = from_event(sample_record())
        assert expected is not None
        assert parsed == dataclasses.replace(expected, **{key: 0})

    def test_counters_are_ints_and_seconds_are_floats(self) -> None:
        record = sample_record()
        record['wall_secs'] = 3
        parsed = from_event(record)
        assert parsed is not None
        assert type(parsed.hits) is int
        assert type(parsed.wall_secs) is float
        assert parsed.wall_secs == 3.0

    def test_store_attempts_and_subcommand_are_ignored(self) -> None:
        record = sample_record()
        record['store_attempts'] = 99
        record['subcommand'] = 'build'
        assert from_event(record) == from_event(sample_record())


class TestFold:
    def test_empty_is_none(self) -> None:
        assert fold([]) is None
        assert fold(iter(())) is None

    def test_one_fact_is_returned_unchanged(self) -> None:
        only = facts(BuildMode.REAL_PATH, backend=CacheBackend.NONE, hits=3, expect_canon=True)
        assert fold([only]) is only

    def test_counters_and_seconds_sum(self) -> None:
        a = facts(hits=1, misses=2, write_errors=3, uncached_machine_flags=4,
                  detached_server=5, wall_secs=1.5, cpu_secs=2.25)
        b = facts(hits=10, misses=20, write_errors=30, uncached_machine_flags=40,
                  detached_server=50, wall_secs=0.5, cpu_secs=0.75)
        assert fold([a, b]) == facts(
            hits=11, misses=22, write_errors=33, uncached_machine_flags=44,
            detached_server=55, wall_secs=2.0, cpu_secs=3.0,
        )

    @pytest.mark.parametrize('order', [(0, 1), (1, 0)])
    def test_mode_is_the_worst(self, order: tuple[int, int]) -> None:
        pair = [facts(BuildMode.CANON), facts(BuildMode.REAL_PATH)]
        folded = fold([pair[i] for i in order])
        assert folded is not None
        assert folded.mode is BuildMode.REAL_PATH

    @pytest.mark.parametrize(
        ('backends', 'worst'),
        [
            ((CacheBackend.SHARED, CacheBackend.LOCAL_FALLBACK), CacheBackend.LOCAL_FALLBACK),
            ((CacheBackend.LOCAL_FALLBACK, CacheBackend.SHARED), CacheBackend.LOCAL_FALLBACK),
            ((CacheBackend.SHARED, CacheBackend.NONE), CacheBackend.NONE),
            ((CacheBackend.NONE, CacheBackend.SHARED), CacheBackend.NONE),
            ((CacheBackend.NONE, CacheBackend.LOCAL_FALLBACK), CacheBackend.LOCAL_FALLBACK),
            ((CacheBackend.SHARED, CacheBackend.NONE, CacheBackend.LOCAL_FALLBACK, CacheBackend.SHARED),
             CacheBackend.LOCAL_FALLBACK),
            ((CacheBackend.SHARED, CacheBackend.SHARED), CacheBackend.SHARED),
        ],
    )
    def test_backend_is_the_worst(self, backends: tuple[CacheBackend, ...], worst: CacheBackend) -> None:
        folded = fold([facts(backend=b) for b in backends])
        assert folded is not None
        assert folded.backend is worst

    def test_reason_is_the_first_non_empty(self) -> None:
        folded = fold([
            facts(),
            facts(reason=CacheReason.STORE_LOST),
            facts(reason=CacheReason.READ_ONLY_SERVER),
        ])
        assert folded is not None
        assert folded.reason is CacheReason.STORE_LOST

    def test_reason_stays_empty_when_every_reason_is(self) -> None:
        folded = fold([facts(), facts()])
        assert folded is not None
        assert folded.reason is CacheReason.NONE

    def test_policy_is_the_first_facts(self) -> None:
        folded = fold([facts(policy=CachePolicy.MIXED), facts(policy=CachePolicy.INCREMENTAL)])
        assert folded is not None
        assert folded.policy is CachePolicy.MIXED

    @pytest.mark.parametrize(
        ('flags', 'expected'),
        [((False, False), False), ((False, True), True), ((True, False), True), ((True, True), True)],
    )
    def test_expect_canon_is_any(self, flags: tuple[bool, bool], expected: bool) -> None:
        folded = fold([facts(expect_canon=flag) for flag in flags])
        assert folded is not None
        assert folded.expect_canon is expected


class TestHealth:
    @pytest.mark.parametrize(
        'case',
        [
            facts(BuildMode.CANON, CacheReason.STORE_UNREACHABLE, CacheBackend.LOCAL_FALLBACK),
            facts(BuildMode.CANON, CacheReason.NONE, CacheBackend.LOCAL_FALLBACK),
            facts(BuildMode.REAL_PATH, CacheReason.NONE, CacheBackend.LOCAL_FALLBACK),
            facts(BuildMode.CANON, CacheReason.READ_ONLY_SERVER, CacheBackend.LOCAL_FALLBACK),
            facts(BuildMode.CANON, CacheReason.READ_ONLY_SERVER, CacheBackend.SHARED),
            facts(BuildMode.REAL_PATH, CacheReason.NONE, CacheBackend.NONE, expect_canon=True),
            facts(BuildMode.REAL_PATH, CacheReason.LEGACY_BUILD_DIR, CacheBackend.NONE,
                  expect_canon=True),
        ],
        ids=repr,
    )
    def test_degraded(self, case: BuildCacheFacts) -> None:
        assert case.health() is CacheHealth.DEGRADED

    @pytest.mark.parametrize(
        'case',
        [
            facts(BuildMode.CANON, CacheReason.NONE, CacheBackend.SHARED, CachePolicy.SHARED),
            facts(BuildMode.CANON, CacheReason.NONE, CacheBackend.SHARED, CachePolicy.MIXED),
            facts(BuildMode.CANON, CacheReason.NONE, CacheBackend.NONE, CachePolicy.INCREMENTAL),
            facts(BuildMode.CANON, CacheReason.NONE, CacheBackend.SHARED, CachePolicy.SHARED,
                  expect_canon=True),
        ],
        ids=repr,
    )
    def test_healthy(self, case: BuildCacheFacts) -> None:
        assert case.health() is CacheHealth.HEALTHY

    @pytest.mark.parametrize(
        'case',
        [
            facts(BuildMode.REAL_PATH, CacheReason.NONE, CacheBackend.NONE, expect_canon=False),
            facts(BuildMode.REAL_PATH, CacheReason.CANON_UNAVAILABLE, CacheBackend.NONE),
            facts(BuildMode.CANON, CacheReason.NONE, CacheBackend.NONE, CachePolicy.SHARED),
            facts(BuildMode.CANON, CacheReason.STORE_LOST, CacheBackend.SHARED),
        ],
        ids=repr,
    )
    def test_neutral(self, case: BuildCacheFacts) -> None:
        assert case.health() is CacheHealth.NEUTRAL


class TestWire:
    def test_to_wire_is_json_native_with_exact_keys(self) -> None:
        original = from_event(sample_record())
        assert original is not None
        wire = original.to_wire()
        assert set(wire) == WIRE_KEYS
        assert json.loads(json.dumps(wire)) == wire
        for key in ('mode', 'backend', 'policy', 'reason'):
            assert type(wire[key]) is str
        assert wire['mode'] == 'canon'
        assert wire['reason'] == ''
        assert wire['hits'] == 1150
        assert wire['wall_secs'] == 412.5
        assert wire['expect_canon'] is False

    @pytest.mark.parametrize(
        'original',
        [
            facts(hits=3, misses=4, wall_secs=1.5, cpu_secs=9.0),
            facts(BuildMode.REAL_PATH, CacheReason.CANON_UNAVAILABLE, CacheBackend.NONE,
                  CachePolicy.INCREMENTAL, expect_canon=True),
            facts(reason=CacheReason.STORE_UNREACHABLE, backend=CacheBackend.LOCAL_FALLBACK,
                  policy=CachePolicy.MIXED, detached_server=1),
        ],
        ids=repr,
    )
    def test_round_trips(self, original: BuildCacheFacts) -> None:
        rebuilt = build_cache_from_wire(json.loads(json.dumps(original.to_wire())))
        assert rebuilt == original
        assert rebuilt is not None
        assert type(rebuilt.mode) is BuildMode
        assert type(rebuilt.backend) is CacheBackend

    def _missing_key(self) -> dict[str, object]:
        wire = facts().to_wire()
        del wire['backend']
        return wire

    def _unknown_backend(self) -> dict[str, object]:
        return {**facts().to_wire(), 'backend': 'bogus'}

    @pytest.mark.parametrize('shape', ['list', 'missing_key', 'unknown_backend', 'string'])
    def test_malformed_payload_is_none_with_a_warning(
        self, shape: str, caplog: pytest.LogCaptureFixture,
    ) -> None:
        payload: object = {
            'list': [facts().to_wire()],
            'missing_key': self._missing_key(),
            'unknown_backend': self._unknown_backend(),
            'string': 'canon',
        }[shape]
        with caplog.at_level(logging.WARNING, logger='orchestrator.build_cache_facts'):
            assert build_cache_from_wire(payload) is None
        assert any(r.levelno == logging.WARNING for r in caplog.records)


class TestVerifyResultCodec:
    """VerifyResult.build_cache through verify_runner's wire codec (PRD C9)."""

    @staticmethod
    def _result(build_cache: BuildCacheFacts | None) -> VerifyResult:
        return VerifyResult(
            passed=True, test_output='ok', lint_output='', type_output='', summary='All checks passed',
            duration_secs=3.5, build_cache=build_cache,
        )

    @staticmethod
    def _over_the_wire(payload: dict[str, object]) -> VerifyResult:
        return result_from_dict(json.loads(json.dumps(payload)))

    def test_round_trips_typed(self) -> None:
        original = facts(
            reason=CacheReason.STORE_UNREACHABLE, backend=CacheBackend.LOCAL_FALLBACK,
            hits=7, cpu_secs=1.25, expect_canon=True,
        )
        sent = self._result(original)

        received = self._over_the_wire(result_to_dict(sent))

        assert received.build_cache == original
        assert isinstance(received.build_cache, BuildCacheFacts)
        assert type(received.build_cache.backend) is CacheBackend
        assert received == sent
        assert received.summary == 'All checks passed'
        assert received.duration_secs == 3.5

    def test_malformed_build_cache_decodes_to_none_with_a_warning(
        self, caplog: pytest.LogCaptureFixture,
    ) -> None:
        payload = result_to_dict(self._result(facts()))
        payload['build_cache'] = {**facts().to_wire(), 'backend': 'bogus'}

        with caplog.at_level(logging.WARNING, logger='orchestrator.build_cache_facts'):
            received = self._over_the_wire(payload)

        assert received.build_cache is None
        assert received.passed is True
        assert received.test_output == 'ok'
        assert any(r.levelno == logging.WARNING for r in caplog.records)

    def test_a_payload_without_build_cache_decodes_to_none(self) -> None:
        payload = result_to_dict(self._result(facts()))
        del payload['build_cache']

        assert self._over_the_wire(payload).build_cache is None
