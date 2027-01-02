"""Builders of test-unit recordings, shared by the store's and the status command's tests (task 15444)."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from types import MappingProxyType

from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import parts
from orchestrator.verify_cache.units.collector import output_placeholder

NOW = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
PROGRAM = 'reify-eval::harness_modal@debug'

_START = parts.ProcessStart(env={'PATH': '/usr/bin'}, cpus=4, affinity=(0, 1, 2, 3), limits={'nofile': (1024, 4096)})
_LAUNCH = parts.RecordedLaunch(_START, files={'.config/nextest.toml': 'sha256:aa'}, facts={'nextest': '0.9.136'})
OBSERVATIONS = (
    parts.Observation(parts.ObservationKind.TRACKED, 'crates/reify-eval/data/beam.json', 'blob:1f 100644'),
    parts.Observation(parts.ObservationKind.ABSENT, 'target/debug/libfoo.so', 'absent'),
)


def rust_unit(test: str, program: str = PROGRAM) -> str:
    return docs.rust_unit_id(program, test)


def run(
    test_unit: str = rust_unit('beam::cantilever'), *, unit_class: docs.TestUnitClass = docs.TestUnitClass.RUST,
    ran_at: datetime = NOW, observations: tuple[parts.Observation, ...] = OBSERVATIONS, cpu_seconds: float = 0.5,
    code: tuple[str, ...] = ('identity-1',),
) -> docs.RecordedRun:
    """A recording of *test_unit* that ran at *ran_at*."""
    return docs.RecordedRun(
        test_unit=test_unit,
        unit_class=unit_class,
        code=code,
        command=parts.TestUnitCommand(
            ('target/debug/deps/harness_modal-0123', '--exact', test_unit), '@DF_CHECKOUT@', _START,
        ),
        launch=_LAUNCH,
        observations=parts.ObservationSet(observations),
        outputs=(parts.RecordedOutput(output_placeholder(1), b'counts: 1\n'),),
        cpu_seconds=cpu_seconds,
        wall_seconds=cpu_seconds * 2,
        ran_at=ran_at,
    )


#: What build states a program was built with.
BUILD_FACTS: Mapping[str, str] = MappingProxyType({'rustc': '1.92.0', 'packages': 'workspace'})


def build(
    program: str = PROGRAM, *, selection: str = 'sel-1', built_at: datetime = NOW,
    facts: Mapping[str, str] = BUILD_FACTS,
) -> docs.RecordedBuild:
    """A build recording of *program* under *selection*, built at *built_at* with *facts*."""
    return docs.RecordedBuild(
        program=program,
        unit_class=docs.TestUnitClass.RUST,
        selection=selection,
        identity='identity-1',
        tests=('beam::cantilever', 'beam::plate'),
        inputs=parts.ObservationSet((
            parts.Observation(parts.ObservationKind.TRACKED, 'crates/reify-eval/src/lib.rs', 'blob:2e 100644'),
        )),
        input_env={'RUSTFLAGS': None},
        facts=dict(facts),
        built_at=built_at,
    )


def session(
    *, retry: bool = False, classes: Mapping[docs.TestUnitClass, docs.ClassState] | None = None,
    recordings: str = 'recordings.json', pinned_units: frozenset[str] = frozenset(),
    pinned_programs: frozenset[str] = frozenset(), flake_debt: docs.FlakeDebt | None = None,
    canary: docs.CanaryState = docs.CanaryState.NOT_DUE,
) -> docs.Session:
    """A session of the task role, by default with no pins, readable, empty flake debt and no canary due, every
    class in *classes* (default: rust in log)."""
    return docs.Session(
        role='task', retry=retry, warm_base=False,
        classes=classes if classes is not None else {docs.TestUnitClass.RUST: docs.ClassState.LOG},
        pinned_units=pinned_units, pinned_programs=pinned_programs,
        flake_debt=flake_debt if flake_debt is not None else docs.FlakeDebt(True, frozenset()),
        spot_check=docs.SpotCheck(0.0, 'seed'), canary=canary, stop_at=NOW + timedelta(hours=24),
        recordings=recordings,
    )
