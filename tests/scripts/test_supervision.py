"""scripts/_supervision.py's passes, driven through tests/scripts/fake_watchdog_host.py's FakeHost.

Each test builds its own fm-like TierSpec, so these pin the engine's behaviour
rather than the watchdog's fm row (which tests/scripts/test_orchestrator_watchdog.py
pins). Boundary rows 15, 15b and 16 of
plans/review-all-s24-fleet-watchdog-and-redeploy-coordination-prd.md.
"""
from __future__ import annotations

import dataclasses

import pytest
from _supervision import (
    SKIP_LOG_INTERVAL_SECS,
    CrashLoopPolicy,
    HttpOk,
    InstalledSockets,
    LivenessPolicy,
    PortAndActiveState,
    PortAndHttp,
    Probe,
    Revive,
    ReviveCap,
    StaticUnits,
    StormEscape,
    Streak,
    TierSpec,
    UnitDecision,
    UnitOutcome,
    UnitState,
    liveness_pass,
)
from _systemd import Phase, ReviveOutcome
from fake_watchdog_host import FakeHost, held_lease
from shared.fleet_coordination import SUPERVISION_STATE, LeaseState, Tier

TIER = "fused-memory"
FM_UNIT = "fused-memory.service"
ALIVE = "http://127.0.0.1:8002/alive"
PORT = 8002
TICK_SECS = 60
FM_PROBE = PortAndHttp(ALIVE, 15)
FM_STREAK = Streak(3, 300)
FM_CAP = ReviveCap(3600)
FM_REVIVE = Revive(no_block=True, reset_socket=True)
INSTANT = Streak(1, 300)


def liveness_spec(
    *,
    units: tuple[str, ...] = (FM_UNIT,),
    probe: Probe = FM_PROBE,
    streak: Streak = FM_STREAK,
    cap: ReviveCap = FM_CAP,
    revive: Revive = FM_REVIVE,
    storm_escape: StormEscape | None = None,
    crash_loop: CrashLoopPolicy | None = None,
    startup_grace_secs: int = 120,
) -> TierSpec:
    return TierSpec(
        name=TIER,
        units=StaticUnits(units),
        startup_grace_secs=startup_grace_secs,
        state_file=SUPERVISION_STATE[TIER],
        lease_tier=Tier.FUSED_MEMORY,
        liveness=LivenessPolicy(
            probe=probe,
            streak=streak,
            revive=revive,
            revive_cap=cap,
            storm_escape=storm_escape,
            crash_loop=crash_loop,
        ),
        staleness=None,
    )


def running_host(*units: str) -> FakeHost:
    host = FakeHost()
    for unit in units or (FM_UNIT,):
        host.start_unit(unit, ago_secs=3600)
    return host


def wedge(host: FakeHost) -> None:
    host.statuses[ALIVE] = None


def tick(spec: TierSpec, host: FakeHost) -> UnitDecision:
    (decision,) = liveness_pass(spec, host)
    host.advance(TICK_SECS)
    return decision


def unit_state(host: FakeHost, unit: str = FM_UNIT) -> UnitState:
    return host.states[TIER].units[unit]


class TestDeadUnitStreakRow15:
    def test_two_unhealthy_checks_do_not_revive_and_the_third_revives_once(self) -> None:
        spec, host = liveness_spec(), running_host()
        wedge(host)

        first, second = tick(spec, host), tick(spec, host)
        revive_epoch = host.now()
        third = tick(spec, host)

        assert [first.kind, second.kind] == [UnitOutcome.STREAK_PENDING] * 2
        assert third.kind is UnitOutcome.REVIVED
        assert host.systemd.revives == [(FM_UNIT, True, True)]
        assert unit_state(host).last_revive == revive_epoch

    def test_spec_revive_flags_reach_systemd(self) -> None:
        spec = liveness_spec(revive=Revive(no_block=False, reset_socket=False))
        host = running_host()
        wedge(host)

        for _ in range(3):
            tick(spec, host)

        assert host.systemd.revives == [(FM_UNIT, False, False)]

    def test_inside_the_cap_the_revive_is_withheld_and_the_streak_kept(self) -> None:
        spec, host = liveness_spec(), running_host()
        wedge(host)
        for _ in range(3):
            tick(spec, host)
        first_revive = unit_state(host).last_revive
        assert first_revive is not None

        decisions = []
        while host.now() < first_revive + 3600:
            decisions.append(tick(spec, host))
        after_cap = tick(spec, host)

        assert [d.kind for d in decisions[:2]] == [UnitOutcome.STREAK_PENDING] * 2
        assert {d.kind for d in decisions[2:]} == {UnitOutcome.CAPPED}
        assert len(host.systemd.revives) == 2
        assert after_cap.kind is UnitOutcome.REVIVED
        assert f"{len(decisions) + 1}/3" in after_cap.detail

    def test_a_healthy_check_clears_the_streak(self) -> None:
        spec, host = liveness_spec(), running_host()
        wedge(host)
        tick(spec, host)
        tick(spec, host)

        host.statuses[ALIVE] = 200
        healthy = tick(spec, host)
        wedge(host)
        after = tick(spec, host)

        assert healthy.kind is UnitOutcome.HEALTHY
        assert after.kind is UnitOutcome.STREAK_PENDING
        assert "1/3" in after.detail
        assert host.systemd.revives == []

    def test_a_new_instance_expires_the_prior_streak(self) -> None:
        spec, host = liveness_spec(), running_host()
        wedge(host)
        tick(spec, host)
        tick(spec, host)

        host.start_unit(FM_UNIT, ago_secs=600)
        after = tick(spec, host)

        assert after.kind is UnitOutcome.STREAK_PENDING
        assert "1/3" in after.detail
        assert host.systemd.revives == []

    def test_a_gap_longer_than_max_age_restarts_the_count(self) -> None:
        spec, host = liveness_spec(), running_host()
        wedge(host)
        tick(spec, host)
        tick(spec, host)

        host.advance(301)
        after = tick(spec, host)

        assert "1/3" in after.detail
        assert host.systemd.revives == []

    def test_a_gap_of_exactly_max_age_keeps_the_count(self) -> None:
        spec, host = liveness_spec(), running_host()
        wedge(host)
        tick(spec, host)
        host.advance(300 - TICK_SECS)
        after = tick(spec, host)

        assert "2/3" in after.detail

    def test_max_age_zero_disables_the_gap_expiry(self) -> None:
        spec, host = liveness_spec(streak=Streak(3, 0)), running_host()
        wedge(host)
        tick(spec, host)
        host.advance(100_000)
        tick(spec, host)
        host.advance(100_000)
        third = tick(spec, host)

        assert third.kind is UnitOutcome.REVIVED

    def test_max_age_zero_keeps_the_instance_boundary(self) -> None:
        spec, host = liveness_spec(streak=Streak(3, 0)), running_host()
        wedge(host)
        tick(spec, host)
        tick(spec, host)

        host.start_unit(FM_UNIT, ago_secs=600)
        after = tick(spec, host)

        assert "1/3" in after.detail

    def test_an_unknown_instance_leaves_only_the_gap_expiry(self) -> None:
        spec, host = liveness_spec(), running_host()
        del host.systemd.props[FM_UNIT]["ExecMainStartTimestampMonotonic"]
        wedge(host)

        decisions = [tick(spec, host) for _ in range(3)]

        assert decisions[-1].kind is UnitOutcome.REVIVED

    def test_a_raising_revive_still_records_the_cap_and_consumes_the_streak(self) -> None:
        spec, host = liveness_spec(), running_host()
        host.systemd.revive_result = RuntimeError("systemctl exploded")
        wedge(host)
        tick(spec, host)
        tick(spec, host)
        revive_epoch = host.now()

        failed = tick(spec, host)
        later = [tick(spec, host) for _ in range(5)]

        assert failed.kind is UnitOutcome.ERROR
        assert failed.gate == "revive"
        assert "systemctl exploded" in failed.detail
        assert unit_state(host).last_revive == revive_epoch
        assert [d.kind for d in later[:2]] == [UnitOutcome.STREAK_PENDING] * 2
        assert {d.kind for d in later[2:]} == {UnitOutcome.CAPPED}
        assert len(host.systemd.revives) == 1

    def test_revive_cap_zero_disables_the_cap(self) -> None:
        spec, host = liveness_spec(cap=ReviveCap(0)), running_host()
        wedge(host)

        decisions = [tick(spec, host) for _ in range(6)]

        assert [d.kind for d in decisions].count(UnitOutcome.REVIVED) == 2

    def test_streak_threshold_below_one_is_refused_naming_the_value(self) -> None:
        with pytest.raises(ValueError, match="0"):
            Streak(0, 300)


class TestProbeVerdicts:
    def test_port_down_is_port_down_without_an_http_fetch(self) -> None:
        spec, host = liveness_spec(), running_host()
        host.listening[PORT] = False

        decision = tick(spec, host)

        assert decision.kind is UnitOutcome.STREAK_PENDING
        assert "port-down" in decision.detail
        assert host.called("http_status") == []

    def test_an_http_503_is_healthy(self) -> None:
        spec, host = liveness_spec(), running_host()
        host.statuses[ALIVE] = 503

        assert tick(spec, host).kind is UnitOutcome.HEALTHY

    def test_no_http_response_is_wedged(self) -> None:
        spec, host = liveness_spec(), running_host()
        wedge(host)

        decision = tick(spec, host)

        assert "wedged" in decision.detail
        assert host.called("http_status") == [(ALIVE, 15)]

    def test_a_port_probe_that_cannot_run_counts_as_up(self) -> None:
        spec, host = liveness_spec(), running_host()
        host.listening[PORT] = None

        assert tick(spec, host).kind is UnitOutcome.HEALTHY
        assert host.called("http_status") == [(ALIVE, 15)]

    def test_the_probe_port_comes_from_the_url(self) -> None:
        assert PortAndHttp("http://127.0.0.1:8123/alive", 5).port == 8123


class TestLivenessGates:
    def test_a_disabled_unit_is_skipped_without_a_probe_or_state_change(self) -> None:
        spec = liveness_spec()
        host = FakeHost()
        host.start_unit(FM_UNIT, ago_secs=3600, enabled=False)
        wedge(host)

        decision = tick(spec, host)

        assert decision.kind is UnitOutcome.SKIPPED_DISABLED
        assert host.called("port_listening") == host.called("http_status") == []
        assert host.called("write_state") == []

    def test_inside_startup_grace_there_is_no_probe_and_the_streak_resets(self) -> None:
        spec, host = liveness_spec(), running_host()
        wedge(host)
        tick(spec, host)
        tick(spec, host)
        host.start_unit(FM_UNIT, ago_secs=30)
        probes_before = len(host.called("port_listening"))

        decision = tick(spec, host)

        assert decision.kind is UnitOutcome.IN_GRACE
        assert len(host.called("port_listening")) == probes_before
        assert unit_state(host).streak == 0

    @pytest.mark.parametrize("state", [LeaseState.LIVE, LeaseState.OVERRUN])
    def test_a_unit_in_a_held_leases_current_units_is_not_revived(
        self, state: LeaseState
    ) -> None:
        spec, host = liveness_spec(streak=INSTANT), running_host()
        host.leases[Tier.FUSED_MEMORY] = held_lease(FM_UNIT, state=state, started_ts=host.now())
        wedge(host)

        decision = tick(spec, host)

        assert decision.kind is UnitOutcome.LEASED
        assert host.systemd.revives == []

    def test_a_unit_outside_the_held_leases_current_units_is_revived(self) -> None:
        spec, host = liveness_spec(streak=INSTANT), running_host()
        host.leases[Tier.FUSED_MEMORY] = held_lease("other.service", started_ts=host.now())
        wedge(host)

        assert tick(spec, host).kind is UnitOutcome.REVIVED

    def test_a_lease_that_is_not_held_does_not_skip(self) -> None:
        spec, host = liveness_spec(streak=INSTANT), running_host()
        reading = held_lease(FM_UNIT, state=LeaseState.HOLDER_GONE)
        host.leases[Tier.FUSED_MEMORY] = reading._replace(held=False)
        wedge(host)

        assert tick(spec, host).kind is UnitOutcome.REVIVED


class TestIsolationAndRefusal:
    def test_an_exception_in_one_unit_is_an_error_and_the_next_unit_still_runs(self) -> None:
        spec = liveness_spec(units=("a.service", "b.service"))
        host = running_host("a.service", "b.service")
        host.systemd.failing_units["a.service"] = RuntimeError("show broke")

        first, second = liveness_pass(spec, host)

        assert first == UnitDecision(
            TIER, "a.service", UnitOutcome.ERROR, "enabled", first.detail
        )
        assert "show broke" in first.detail
        assert second.unit == "b.service"
        assert second.kind is UnitOutcome.HEALTHY

    @pytest.mark.parametrize(
        ("element", "spec"),
        [
            (
                "StormEscape",
                liveness_spec(
                    streak=INSTANT,
                    storm_escape=StormEscape(3, 3600, True, "ceiling", "orchestrator-watchdog"),
                ),
            ),
            ("CrashLoopPolicy", liveness_spec(streak=INSTANT, crash_loop=CrashLoopPolicy(5, 1800, "crash-loop-"))),
            ("PortAndActiveState", liveness_spec(streak=INSTANT, probe=PortAndActiveState())),
            ("HttpOk", liveness_spec(streak=INSTANT, probe=HttpOk("http://127.0.0.1:8080/health", 5))),
        ],
    )
    def test_a_policy_the_engine_does_not_implement_is_refused(
        self, element: str, spec: TierSpec
    ) -> None:
        host = running_host()
        wedge(host)

        (decision,) = liveness_pass(spec, host)

        assert decision.kind is UnitOutcome.ERROR
        assert element in decision.detail
        assert host.mutating_calls == 0
        assert host.systemd.revives == []
        assert len(host.lines) == 1

    def test_an_installed_sockets_unit_source_is_refused(self) -> None:
        spec = dataclasses.replace(liveness_spec(), units=InstalledSockets("orchestrator-*.socket"))
        host = running_host()

        decisions = liveness_pass(spec, host)

        assert [d.kind for d in decisions] == [UnitOutcome.ERROR]
        assert "InstalledSockets" in decisions[0].detail
        assert host.mutating_calls == 0

    def test_liveness_never_reads_a_clock_or_delegates(self) -> None:
        spec, host = liveness_spec(), running_host()
        wedge(host)

        for _ in range(8):
            tick(spec, host)

        assert host.systemd.revives
        assert host.called("read_clock") == []
        assert host.called("register_transient") == []


class TestLivenessJournalRow15b:
    def test_a_healthy_tick_writes_no_line_and_no_state(self) -> None:
        spec, host = liveness_spec(), running_host()

        for _ in range(5):
            tick(spec, host)

        assert host.lines == []
        assert host.called("write_state") == []

    def test_a_disabled_unit_writes_no_line(self) -> None:
        spec = liveness_spec()
        host = FakeHost()
        host.start_unit(FM_UNIT, ago_secs=3600, enabled=False)

        tick(spec, host)

        assert host.lines == []

    def test_in_grace_writes_at_most_one_line_per_skip_log_interval(self) -> None:
        spec = liveness_spec(startup_grace_secs=10 * SKIP_LOG_INTERVAL_SECS)
        host = FakeHost()
        host.start_unit(FM_UNIT, ago_secs=0)
        ticks = 2 * SKIP_LOG_INTERVAL_SECS // TICK_SECS

        decisions = [tick(spec, host) for _ in range(ticks)]

        assert {d.kind for d in decisions} == {UnitOutcome.IN_GRACE}
        assert len(host.lines) == 2
        assert all(TIER in line and FM_UNIT in line for line in host.lines)

    def test_each_failing_check_below_the_threshold_writes_one_line(self) -> None:
        spec, host = liveness_spec(), running_host()
        wedge(host)

        tick(spec, host)

        (line,) = host.lines
        assert TIER in line and FM_UNIT in line
        assert "streak" in line and "1/3" in line and "wedged" in line

    def test_a_capped_check_writes_one_line_naming_the_remaining_seconds(self) -> None:
        spec, host = liveness_spec(streak=INSTANT), running_host()
        wedge(host)
        tick(spec, host)
        host.lines.clear()

        decision = tick(spec, host)

        (line,) = host.lines
        assert decision.kind is UnitOutcome.CAPPED
        assert TIER in line and FM_UNIT in line and "revive-cap" in line
        assert f"{3600 - TICK_SECS}s remain" in line

    def test_a_lease_skip_writes_one_line_naming_the_holder(self) -> None:
        spec, host = liveness_spec(), running_host()
        host.leases[Tier.FUSED_MEMORY] = held_lease(FM_UNIT, pid=777, started_ts=host.now() - 30)

        tick(spec, host)

        (line,) = host.lines
        assert TIER in line and FM_UNIT in line and "lease" in line
        assert "pid 777" in line and "age 30s" in line

    def test_a_revive_writes_one_line_carrying_the_revive_outcome(self) -> None:
        spec, host = liveness_spec(streak=INSTANT), running_host()
        host.systemd.revive_result = lambda unit: ReviveOutcome(
            unit=unit, timed_out=(Phase.RESTART,), failed=()
        )
        wedge(host)

        tick(spec, host)

        (line,) = host.lines
        assert TIER in line and FM_UNIT in line and "revive" in line and "1/1" in line
        assert "restart timed out; unit state unconfirmed" in line

    def test_an_error_writes_one_line_naming_the_gate(self) -> None:
        spec, host = liveness_spec(), running_host()
        host.raising["http_status"] = OSError("socket gone")

        decision = tick(spec, host)

        (line,) = host.lines
        assert decision.kind is UnitOutcome.ERROR
        assert TIER in line and FM_UNIT in line and "probe" in line and "socket gone" in line

    def test_a_failed_state_write_after_a_revive_says_the_cap_is_unarmed(self) -> None:
        spec, host = liveness_spec(streak=INSTANT), running_host()
        host.write_fails = True
        wedge(host)

        tick(spec, host)

        assert len(host.lines) == 2
        assert "revive cap" in host.lines[1] and "unarmed" in host.lines[1]
        assert TIER in host.lines[1] and FM_UNIT in host.lines[1]

    def test_state_is_read_once_and_written_once_per_pass(self) -> None:
        spec = liveness_spec(units=("a.service", "b.service"))
        host = running_host("a.service", "b.service")
        wedge(host)

        liveness_pass(spec, host)

        assert len(host.called("read_state")) == 1
        assert len(host.called("write_state")) == 1
