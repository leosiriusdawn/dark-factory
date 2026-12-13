"""The width guard's policy: scope, single-flight cache, three outcomes, unknown backoff, storm escape (task 6800)."""

from __future__ import annotations

import asyncio
import logging

import pytest
from shared.project_layout import KNOWN_PROJECT_ROOTS_ENV

from fused_memory.config.embedder_scope import EmbedderScopeConfig, ExcludedContainerPattern
from fused_memory.config.schema import FusedMemoryConfig, Mem0BackendConfig
from fused_memory.embedder.scope import ProjectRegistry, ScopeRules
from fused_memory.embedder.width import (
    ContainerFamily,
    EmbedderWidthMismatch,
    EmbedderWidthUnverified,
)
from fused_memory.embedder.width_guard import (
    Access,
    EmbedderWidthGuard,
    RegistryCompleteness,
    UnknownBackoff,
    WidthVerdict,
)
from fused_memory.embedder.width_probes import ProbeOutcome, WidthProbeResult

WIDTH = 768
IN_SCOPE_GRAPH = 'in_scope_graph'
BACKOFF = UnknownBackoff(base_s=10.0, cap_s=40.0)
GRAPH = ContainerFamily.GRAPH


class VirtualClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class ScriptedProbe:
    """A probe answering its script in order (the last answer repeats); an Exception answer is raised."""

    def __init__(self, *answers: WidthProbeResult | Exception, gate: asyncio.Event | None = None) -> None:
        self.answers = list(answers)
        self.calls = 0
        self.gate = gate

    async def __call__(self) -> WidthProbeResult:
        self.calls += 1
        if self.gate is not None:
            await self.gate.wait()
        answer = self.answers[min(self.calls, len(self.answers)) - 1]
        if isinstance(answer, Exception):
            raise answer
        return answer


OK = WidthProbeResult(ProbeOutcome.OK)
MISMATCH = WidthProbeResult(ProbeOutcome.MISMATCH, live=1536)


def _rules(registry: ProjectRegistry | None = None) -> ScopeRules:
    config = FusedMemoryConfig(
        mem0=Mem0BackendConfig(collection_prefix='fused'),
        embedder_scope=EmbedderScopeConfig(
            extra_projects=[IN_SCOPE_GRAPH],
            excluded=[ExcludedContainerPattern(pattern='_test_*', reason='test fixtures')],
        ),
    )
    return ScopeRules.from_config(config, registry or ProjectRegistry(primary_root=''))


def _guard(clock: VirtualClock | None = None, *, streak_threshold: int = 3) -> EmbedderWidthGuard:
    return EmbedderWidthGuard(
        _rules(), configured_width=WIDTH, backoff=BACKOFF,
        streak_threshold=streak_threshold, clock=clock or VirtualClock(),
    )


class TestScope:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('access', list(Access))
    @pytest.mark.parametrize(
        ('family', 'name'),
        [
            (GRAPH, '_test_fixture'),
            (GRAPH, 'unregistered'),
            (ContainerFamily.QDRANT_CURATOR, f'task_curator_{IN_SCOPE_GRAPH}'),
            (ContainerFamily.QDRANT_MEM0, 'not_the_prefix_x'),
        ],
        ids=['excluded', 'unregistered', 'unrooted-curator', 'foreign-collection'],
    )
    async def test_a_complete_registry_guard_never_probes_an_out_of_scope_container(self, access, family, name):
        probe = ScriptedProbe(MISMATCH)

        await _guard().require(family, name, access, probe)

        assert probe.calls == 0


def _partial_registry_guard(rules: ScopeRules) -> EmbedderWidthGuard:
    return EmbedderWidthGuard(
        rules, configured_width=WIDTH, backoff=BACKOFF, clock=VirtualClock(),
        registry_completeness=RegistryCompleteness.MAY_BE_PARTIAL,
    )


class TestPartialRegistry:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('answer', 'refusal_type'),
        [(MISMATCH, EmbedderWidthMismatch), (TimeoutError('slow'), EmbedderWidthUnverified)],
        ids=['mismatch', 'unknown'],
    )
    @pytest.mark.parametrize('unvouched', ['leftover', 'phantom'])
    async def test_a_write_to_an_unvouched_graph_is_probed_and_refused(
        self, unvouched, answer, refusal_type, tmp_path,
    ):
        if unvouched == 'leftover':
            rules, name = _rules(), 'unregistered'
        else:
            registry = ProjectRegistry(primary_root='', extra_roots=(str(tmp_path / 'absent_root'),))
            rules, name = _rules(registry), 'absent_root'
        probe = ScriptedProbe(answer)

        with pytest.raises(refusal_type) as caught:
            await _partial_registry_guard(rules).require(GRAPH, name, Access.WRITE, probe)

        refusal = caught.value
        assert (refusal.family, refusal.container, refusal.configured) == (GRAPH, name, WIDTH)
        if isinstance(refusal, EmbedderWidthMismatch):
            assert refusal.live == 1536
        assert probe.calls == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('family', 'name', 'access'),
        [
            (GRAPH, 'unregistered', Access.SEARCH),
            (GRAPH, '_test_fixture', Access.WRITE),
            (ContainerFamily.QDRANT_CURATOR, f'task_curator_{IN_SCOPE_GRAPH}', Access.WRITE),
            (ContainerFamily.QDRANT_MEM0, 'not_the_prefix_x', Access.WRITE),
        ],
        ids=['unvouched-graph-search', 'excluded-graph-write', 'unrooted-curator-write', 'foreign-collection-write'],
    )
    async def test_searches_of_unvouched_graphs_and_writes_outside_graph_scope_are_not_probed(
        self, family, name, access,
    ):
        probe = ScriptedProbe(MISMATCH)

        await _partial_registry_guard(_rules()).require(family, name, access, probe)

        assert probe.calls == 0


class TestOk:
    @pytest.mark.asyncio
    async def test_an_ok_verdict_is_cached_across_sequential_calls(self):
        guard = _guard()
        probe = ScriptedProbe(OK)

        for _ in range(5):
            await guard.require(GRAPH, IN_SCOPE_GRAPH, Access.WRITE, probe)

        assert probe.calls == 1

    @pytest.mark.asyncio
    async def test_concurrent_calls_share_one_probe(self):
        guard = _guard()
        gate = asyncio.Event()
        probe = ScriptedProbe(OK, gate=gate)

        calls = [
            asyncio.create_task(guard.require(GRAPH, IN_SCOPE_GRAPH, Access.SEARCH, probe)) for _ in range(5)
        ]
        await asyncio.sleep(0)
        gate.set()
        await asyncio.gather(*calls)

        assert probe.calls == 1


class TestMismatch:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('access', list(Access))
    async def test_a_mismatch_refuses_searches_and_writes_and_is_never_reprobed(self, access):
        clock = VirtualClock()
        guard = _guard(clock)
        probe = ScriptedProbe(MISMATCH, OK)

        for _ in range(2):
            with pytest.raises(EmbedderWidthMismatch) as caught:
                await guard.require(GRAPH, IN_SCOPE_GRAPH, access, probe)
            clock.now += 10_000

        refusal = caught.value
        assert (refusal.family, refusal.container, refusal.configured, refusal.live) == (
            GRAPH, IN_SCOPE_GRAPH, WIDTH, 1536,
        )
        assert probe.calls == 1


class TestUnknown:
    @pytest.mark.asyncio
    async def test_a_timed_out_probe_lets_searches_through_refuses_writes_and_backs_off(self):
        clock = VirtualClock()
        guard = _guard(clock)
        probe = ScriptedProbe(TimeoutError('probe timed out'), TimeoutError('probe timed out'), OK)

        await guard.require(GRAPH, IN_SCOPE_GRAPH, Access.SEARCH, probe)
        with pytest.raises(EmbedderWidthUnverified) as caught:
            await guard.require(GRAPH, IN_SCOPE_GRAPH, Access.WRITE, probe)
        assert 'TimeoutError' in caught.value.cause
        assert probe.calls == 1

        clock.now += BACKOFF.base_s - 0.1
        with pytest.raises(EmbedderWidthUnverified):
            await guard.require(GRAPH, IN_SCOPE_GRAPH, Access.WRITE, probe)
        assert probe.calls == 1

        clock.now += 0.1
        with pytest.raises(EmbedderWidthUnverified):
            await guard.require(GRAPH, IN_SCOPE_GRAPH, Access.WRITE, probe)
        assert probe.calls == 2

        clock.now += BACKOFF.base_s * 2 - 0.1
        await guard.require(GRAPH, IN_SCOPE_GRAPH, Access.SEARCH, probe)
        assert probe.calls == 2

        clock.now += 0.1
        await guard.require(GRAPH, IN_SCOPE_GRAPH, Access.WRITE, probe)
        assert probe.calls == 3
        await guard.require(GRAPH, IN_SCOPE_GRAPH, Access.WRITE, probe)
        assert probe.calls == 3

    def test_the_delay_doubles_per_consecutive_unknown_up_to_the_cap(self):
        assert [BACKOFF.delay(n) for n in (1, 2, 3, 4, 5)] == [10.0, 20.0, 40.0, 40.0, 40.0]

    @pytest.mark.asyncio
    async def test_a_timeout_is_never_reported_as_a_mismatch(self):
        guard = _guard()

        verdict = await guard.check(GRAPH, IN_SCOPE_GRAPH, ScriptedProbe(TimeoutError('slow')))

        assert verdict.outcome is ProbeOutcome.UNKNOWN


class TestStormEscape:
    @pytest.mark.asyncio
    async def test_a_streak_of_unknowns_logs_one_error_naming_the_container_and_cause(self, caplog):
        clock = VirtualClock()
        guard = _guard(clock, streak_threshold=3)
        probe = ScriptedProbe(ConnectionError('refused'))

        with caplog.at_level(logging.ERROR, logger='fused_memory.embedder.width_guard'):
            for _ in range(6):
                await guard.check(GRAPH, IN_SCOPE_GRAPH, probe)
                clock.now += BACKOFF.cap_s

        errors = [r for r in caplog.records if r.levelno >= logging.ERROR]
        assert len(errors) == 1
        assert IN_SCOPE_GRAPH in errors[0].getMessage()
        assert 'refused' in errors[0].getMessage()
        (verdict,) = guard.cached_result()
        assert verdict.unknown_streak == 6


class TestCheckAndCachedResult:
    @pytest.mark.asyncio
    async def test_check_records_a_mismatch_without_raising(self):
        guard = _guard()

        verdict = await guard.check(GRAPH, 'any_graph', ScriptedProbe(MISMATCH))

        assert verdict.outcome is ProbeOutcome.MISMATCH
        assert guard.cached_result() == (verdict,)

    @pytest.mark.asyncio
    async def test_cached_result_lists_one_verdict_per_probed_container(self):
        clock = VirtualClock()
        guard = _guard(clock)

        await guard.check(GRAPH, 'a', ScriptedProbe(OK))
        await guard.check(ContainerFamily.QDRANT_MEM0, 'fused_b', ScriptedProbe(MISMATCH))

        assert guard.cached_result() == (
            WidthVerdict(
                family=GRAPH, container='a', outcome=ProbeOutcome.OK, configured=WIDTH,
                live=None, cause=None, probed_at=clock.now, unknown_streak=0,
            ),
            WidthVerdict(
                family=ContainerFamily.QDRANT_MEM0, container='fused_b', outcome=ProbeOutcome.MISMATCH,
                configured=WIDTH, live=1536, cause=None, probed_at=clock.now, unknown_streak=0,
            ),
        )


class TestForConfig:
    def test_for_config_does_no_io_at_construction(self, monkeypatch):
        def refuse(*_args, **_kwargs):
            raise AssertionError('the registry must be resolved on first use, not at construction')

        monkeypatch.setattr(ProjectRegistry, 'from_environment', classmethod(refuse))

        EmbedderWidthGuard.for_config(FusedMemoryConfig())

    @pytest.mark.asyncio
    async def test_a_registry_with_no_extra_roots_is_reported_loudly_on_first_use(self, monkeypatch, caplog):
        monkeypatch.delenv(KNOWN_PROJECT_ROOTS_ENV, raising=False)
        guard = EmbedderWidthGuard.for_config(FusedMemoryConfig())
        probe = ScriptedProbe(OK)

        with caplog.at_level(logging.WARNING, logger='fused_memory.embedder.width_guard'):
            await guard.require(GRAPH, 'another_projects_graph', Access.WRITE, probe)
            await guard.require(GRAPH, 'another_projects_graph', Access.WRITE, probe)

        warnings = [r for r in caplog.records if KNOWN_PROJECT_ROOTS_ENV in r.getMessage()]
        assert len(warnings) == 1
        assert probe.calls == 1

    @pytest.mark.asyncio
    async def test_a_for_config_guard_refuses_a_write_to_another_projects_graph_of_another_width(self, monkeypatch):
        monkeypatch.delenv(KNOWN_PROJECT_ROOTS_ENV, raising=False)
        guard = EmbedderWidthGuard.for_config(FusedMemoryConfig())

        with pytest.raises(EmbedderWidthMismatch) as caught:
            await guard.require(GRAPH, 'another_projects_graph', Access.WRITE, ScriptedProbe(MISMATCH))

        assert caught.value.configured == guard.configured_width

    @pytest.mark.asyncio
    async def test_a_registry_with_extra_roots_is_not_reported(self, tmp_path, monkeypatch, caplog):
        monkeypatch.setenv(KNOWN_PROJECT_ROOTS_ENV, str(tmp_path))
        guard = EmbedderWidthGuard.for_config(FusedMemoryConfig())

        with caplog.at_level(logging.WARNING, logger='fused_memory.embedder.width_guard'):
            await guard.require(GRAPH, 'another_projects_graph', Access.WRITE, ScriptedProbe(OK))

        assert not [r for r in caplog.records if KNOWN_PROJECT_ROOTS_ENV in r.getMessage()]
