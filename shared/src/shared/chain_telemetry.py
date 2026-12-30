"""Deep merge-ahead chain telemetry: the chain histogram and rates, and the canary's chain share, landing sources and red mains.

Pure aggregation over already-parsed ``merge_verify``, ``merge_finalized``,
``merge_observation`` and ``merge_attempt`` payloads (task 3188, PRD ε of
plans/deep-merge-ahead-prd.md; the deep-merge canary measures, task 7925).
The fields it reads are defined by the payload contracts on
shared/src/shared/run_events.py::EventType; this module consumes them and
does not restate them.
Windowing and I/O belong to the read model's one windowed reader,
shared/src/shared/runs_read/merge_lane.py::chain_telemetry_in_window, which
the operator digest and the dashboard's chains panel both run.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from shared.merge_outcomes import OutcomeKind

_DEEP_CHAIN_ITEMS = 2


@dataclass(frozen=True)
class ChainBucket:
    """Verifies that exercised one chain length, and how many of them passed."""

    passed: int = 0
    total: int = 0

    @property
    def rate(self) -> float | None:
        return self.passed / self.total if self.total else None


@dataclass(frozen=True)
class ChainShare:
    """How many chain-eligible dispatches built a chain, and how many planned builds fell back."""

    eligible_dispatches: int = 0
    chain_builds: int = 0
    build_fallbacks: int = 0
    unreadable: int = 0

    @property
    def rate(self) -> float | None:
        return self.chain_builds / self.eligible_dispatches if self.eligible_dispatches else None


@dataclass(frozen=True)
class ChainLandingSources:
    """Chain landings counted by the source their merge_finalized row recorded."""

    by_source: Mapping[str, int] = field(default_factory=dict)
    null_source: int = 0
    unrecorded: int = 0


@dataclass(frozen=True)
class RedMainAttribution:
    """Distinct red main SHAs, and how many of them a chain landing put on main."""

    red_mains: int = 0
    chain_attributed: int = 0
    unrecorded_sha_rows: int = 0


@dataclass(frozen=True)
class ChainTelemetry:
    """Chain telemetry for one window; ``ChainTelemetry()`` is the no-data value."""

    chain_items_histogram: Mapping[int, ChainBucket] = field(default_factory=dict)
    deep_verifies: int = 0
    deep_failures: int = 0
    deep_fail_rate: float | None = None
    items_landed_via_chain: int = 0
    items_landed_per_deep_verify: float | None = None
    excluded_legacy_depth: int = 0
    chain_share: ChainShare = field(default_factory=ChainShare)
    chain_landing_sources: ChainLandingSources = field(default_factory=ChainLandingSources)
    red_main_attribution: RedMainAttribution = field(default_factory=RedMainAttribution)


def _usable_positive_int(value: object) -> int | None:
    return value if type(value) is int and value >= 1 else None


def usable_chain_items(data: Mapping[str, Any]) -> int | None:
    """``chain_items`` when it honours its emitter contract, else None.

    The single producer is orchestrator/src/orchestrator/verify_runner.py::VerifyRunner.dispatch.
    """
    return _usable_positive_int(data.get('chain_items'))


def is_deep_chain(chain_items: int | None) -> bool:
    """True when a verify exercised a deep chain (``chain_items >= 2``)."""
    return chain_items is not None and chain_items >= _DEEP_CHAIN_ITEMS


def _is_legacy_deep_label(data: Mapping[str, Any]) -> bool:
    """True for a row whose only depth signal is a legacy ``depth >= 2`` label.

    Both the native-int and the str spelling count, defensively, for
    foreign or legacy runs.db rows; the merge_verify producer emits an int.
    """
    depth = data.get('depth')
    if usable_chain_items(data) is not None or not isinstance(depth, (int, str)):
        return False
    try:
        return is_deep_chain(int(depth))
    except ValueError:
        return False


def _readable_build(data: Mapping[str, Any]) -> tuple[int, int] | None:
    """``(reserved, built)`` of a merge_observation's chain_build, when both are trusted and consistent."""
    build = data.get('chain_build')
    if not isinstance(build, Mapping):
        return None
    reserved = _usable_positive_int(build.get('reserved'))
    built = _usable_positive_int(build.get('built'))
    if reserved is None or built is None or built > reserved:
        return None
    return reserved, built


def _has_readable_rule_plan(data: Mapping[str, Any]) -> bool:
    return 'rule_plan' in data and (data['rule_plan'] is None or isinstance(data['rule_plan'], Mapping))


def _chain_share(merge_observation_data: Iterable[Mapping[str, Any]]) -> ChainShare:
    eligible: list[tuple[int, int]] = []
    unreadable = 0
    for data in merge_observation_data:
        if not _has_readable_rule_plan(data):
            unreadable += 1
        elif data['rule_plan'] is not None:
            build = _readable_build(data)
            if build is None:
                unreadable += 1
            else:
                eligible.append(build)
    return ChainShare(
        eligible_dispatches=len(eligible),
        chain_builds=sum(built >= _DEEP_CHAIN_ITEMS for _, built in eligible),
        build_fallbacks=sum(
            reserved >= _DEEP_CHAIN_ITEMS and built == 1 for reserved, built in eligible
        ),
        unreadable=unreadable,
    )


def _chain_landing_sources(chain_landings: Sequence[Mapping[str, Any]]) -> ChainLandingSources:
    by_source: dict[str, int] = {}
    null_source = unrecorded = 0
    for data in chain_landings:
        source = data.get('source')
        if isinstance(source, str):
            by_source[source] = by_source.get(source, 0) + 1
        elif source is None and 'source' in data:
            null_source += 1
        else:
            unrecorded += 1
    return ChainLandingSources(
        by_source=dict(sorted(by_source.items())),
        null_source=null_source,
        unrecorded=unrecorded,
    )


def _red_main_attribution(
    merge_attempt_data: Iterable[Mapping[str, Any]], chain_landings: Sequence[Mapping[str, Any]],
) -> RedMainAttribution:
    red_shas: set[str] = set()
    unrecorded_sha_rows = 0
    for data in merge_attempt_data:
        if data.get('outcome') != OutcomeKind.main_health_red:
            continue
        main_sha = data.get('main_sha')
        if isinstance(main_sha, str) and main_sha:
            red_shas.add(main_sha)
        else:
            unrecorded_sha_rows += 1
    chain_landed_shas = {
        data['merge_sha'] for data in chain_landings if isinstance(data.get('merge_sha'), str)
    }
    return RedMainAttribution(
        red_mains=len(red_shas),
        chain_attributed=len(red_shas & chain_landed_shas),
        unrecorded_sha_rows=unrecorded_sha_rows,
    )


def summarize_chain_telemetry(
    merge_verify_data: Iterable[Mapping[str, Any]],
    merge_finalized_data: Iterable[Mapping[str, Any]],
    *,
    merge_observation_data: Iterable[Mapping[str, Any]] = (),
    merge_attempt_data: Iterable[Mapping[str, Any]] = (),
) -> ChainTelemetry:
    """Aggregate chain telemetry from ``merge_verify``, ``merge_finalized``, ``merge_observation`` and ``merge_attempt`` payloads.

    The rules, stated once for every chain-telemetry reader in the repo:

    - Trust guard: a ``chain_items`` or ``landed_via_chain`` value counts only
      when it is a native int >= 1.  None, str, bool, float and values < 1
      are skipped, never coerced.
    - Deep threshold: a verify is deep when ``chain_items >= 2``; that is the
      denominator of both rates.  A missing ``passed`` counts as a failure.
    - No signal is None: with zero deep verifies both rates are None, never
      0.0, so a window that exercised no chains cannot read as perfect health.
    - Legacy label: a row with no usable ``chain_items`` and a ``depth >= 2``
      (int or str) is counted in ``excluded_legacy_depth`` and bucketed
      nowhere.  A row with both keys is classified by ``chain_items`` alone.
    - Chain share: a ``merge_observation`` row, whose shape is written by
      orchestrator/src/orchestrator/merge_lane/observation.py::merge_observation_data,
      is a chain-eligible dispatch when its ``rule_plan`` is a mapping: the
      deep policy let it chain and the batch rule answered.  A row whose
      ``rule_plan`` is None is readable and not eligible, whatever its
      ``chain_build``.  A row is ``unreadable``, and counted rather than
      dropped, when ``rule_plan`` is absent or neither None nor a mapping,
      or when it is eligible and its ``chain_build`` does not hold trusted
      ``reserved`` and ``built`` with ``built <= reserved``.  So rows
      written before task 11053 recorded ``rule_plan``, and eligible rows
      written before task 11056 recorded ``chain_build``, read as
      unreadable.  Among eligible rows a chain build has ``built >= 2`` and
      a fallback has ``reserved >= 2`` with ``built == 1``.  With no
      eligible dispatch the share's ``rate`` is None, by the no-signal rule.
    - Chain landing sources: a ``merge_finalized`` row with a trusted
      ``landed_via_chain`` counts under its str ``source``.  A null source
      is an ordinary workflow merge phase
      (orchestrator/src/orchestrator/merge_lane/types.py::MergeRequest.route).
      A request recovered at start-up reports ``restart-recovery``, so its
      original door is unknown.  An absent key (a row written before task
      7925) or a non-str value counts as unrecorded.
    - Red-main attribution: a ``main_health_red`` ``merge_attempt`` row's
      ``main_sha`` is the bare-main SHA it judged red, and each distinct SHA
      counts once.  It is chain-attributed when it is the ``merge_sha`` of a
      chain landing in the same window.  The attribution over-counts a main
      already red before a chain landed on it, and misses a chain landing
      before the window.  A red row with no ``main_sha`` (every row written
      before task 7925) counts in ``unrecorded_sha_rows``, not as clean.

    ``landed_via_chain`` is summed as emitted; its 1-per-landed-item unit is
    pinned by orchestrator/src/orchestrator/merge_lane/types.py::MergeOutcome.

    Known divergences of other readers, deliberately not reconciled here:
    scripts/merge-deep-canary-predicate.sh admits bool ``True`` as
    ``landed_via_chain == 1`` (``isinstance``), and its window compares an
    ISO ``T``-separated timestamp against ``datetime('now', '-N days')``'s
    space-separated form, so an N-day window admits up to N+1 days of rows;
    scripts/merge_lane_throughput.py::compute_chains coerces floats and sums
    ``landed_via_chain`` only on ``state == 'done'`` rows.
    scripts/tests/test_chain_telemetry_agreement.py is the mechanical lock
    that keeps every reader agreeing on realistic payloads.
    """
    counts: dict[int, list[int]] = {}
    excluded_legacy_depth = 0
    for data in merge_verify_data:
        excluded_legacy_depth += _is_legacy_deep_label(data)
        chain_items = usable_chain_items(data)
        if chain_items is None:
            continue
        bucket = counts.setdefault(chain_items, [0, 0])
        bucket[0] += bool(data.get('passed'))
        bucket[1] += 1

    chain_landings = [
        data for data in merge_finalized_data
        if _usable_positive_int(data.get('landed_via_chain')) is not None
    ]
    items_landed_via_chain = sum(data['landed_via_chain'] for data in chain_landings)
    histogram = {
        chain_items: ChainBucket(passed=passed, total=total)
        for chain_items, (passed, total) in sorted(counts.items())
    }
    deep_buckets = [
        bucket for chain_items, bucket in histogram.items() if is_deep_chain(chain_items)
    ]
    deep_verifies = sum(bucket.total for bucket in deep_buckets)
    deep_failures = sum(bucket.total - bucket.passed for bucket in deep_buckets)
    return ChainTelemetry(
        chain_items_histogram=histogram,
        deep_verifies=deep_verifies,
        deep_failures=deep_failures,
        deep_fail_rate=deep_failures / deep_verifies if deep_verifies else None,
        items_landed_via_chain=items_landed_via_chain,
        items_landed_per_deep_verify=(
            items_landed_via_chain / deep_verifies if deep_verifies else None
        ),
        excluded_legacy_depth=excluded_legacy_depth,
        chain_share=_chain_share(merge_observation_data),
        chain_landing_sources=_chain_landing_sources(chain_landings),
        red_main_attribution=_red_main_attribution(merge_attempt_data, chain_landings),
    )
