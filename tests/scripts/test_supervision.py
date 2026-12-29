"""scripts/_supervision.py's passes, driven through tests/scripts/fake_watchdog_host.py's FakeHost.

Each test builds its own fm-like TierSpec, so these pin the engine's behaviour
rather than the watchdog's fm row (which tests/scripts/test_orchestrator_watchdog.py
pins). Boundary rows 15, 15b, 16, 22, 22b and 22c of
plans/review-all-s24-fleet-watchdog-and-redeploy-coordination-prd.md.
"""
from __future__ import annotations

import dataclasses
import io
from functools import partial
from itertools import pairwise

import pytest
from _supervision import (
    SKIP_LOG_INTERVAL_SECS,
    CrashLoopPolicy,
    Gate,
    HeartbeatProbe,
    HttpOk,
    InstalledSockets,
    LivenessCoverage,
    LivenessPolicy,
    Page,
    PortAndActiveState,
    PortAndHttp,
    Probe,
    RawStaleness,
    Redeploy,
    RemovalProbe,
    RemovalWaiver,
    Revive,
    ReviveCap,
    StalenessOutcome,
    StalenessPolicy,
    StalenessView,
    StartProperty,
    StaticUnits,
    StormEscape,
    Streak,
    TierDecision,
    TierSpec,
    TierState,
    UnitCoverage,
    UnitDecision,
    UnitOutcome,
    UnitStaleness,
    UnitState,
    liveness_coverage,
    liveness_pass,
    report,
    staleness_pass,
    staleness_view,
)
from _systemd import Phase, Registration, ReviveOutcome
from _watchdog_crash_loop import AlarmKind, CrashLoopAlarm
from _watched_module_removals import ModuleRemovals
from fake_watchdog_host import NO_LEASE, Answers, FakeHost, held_lease
from shared.fleet_coordination import (
    FLEET_DEPLOY_CLOCK,
    FM_DEPLOY_CLOCK,
    SUPERVISION_STATE,
    WATCH_CLOSURE,
    LeaseState,
    Tier,
    describe,
)

pytestmark = pytest.mark.whole_tree_guard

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


FLEET = Tier.ORCHESTRATOR_FLEET.value
FLEET_GLOB = "orchestrator-*.socket"
FLEET_A, FLEET_B, FLEET_C, FLEET_D = (
    f"orchestrator-{name}.service" for name in ("alpha", "bravo", "charlie", "delta")
)
FLEET_PORTS = {FLEET_A: 8201, FLEET_B: 8202, FLEET_C: 8203, FLEET_D: 8204}

_TIER_FIELDS = frozenset(field.name for field in dataclasses.fields(TierSpec))


def fleet_liveness_spec(**overrides: object) -> TierSpec:
    """An orchestrator-fleet-shaped liveness spec; each override replaces a TierSpec or LivenessPolicy field."""
    liveness = LivenessPolicy(probe=PortAndActiveState(), streak=INSTANT, revive=FM_REVIVE)
    spec = TierSpec(
        name=FLEET,
        units=InstalledSockets(FLEET_GLOB),
        startup_grace_secs=120,
        state_file=SUPERVISION_STATE[FLEET],
        lease_tier=Tier.ORCHESTRATOR_FLEET,
        liveness=liveness,
        staleness=None,
    )
    tier_fields = {key: value for key, value in overrides.items() if key in _TIER_FIELDS}
    policy_fields = {key: value for key, value in overrides.items() if key not in _TIER_FIELDS}
    return dataclasses.replace(
        spec, **tier_fields, liveness=dataclasses.replace(liveness, **policy_fields)
    )


FLEET_MIN_INTERVAL_SECS = 259200
FLEET_HEAD_START_SECS = 1800
FLEET_REDEPLOY_UNIT = "orch-fleet-staleness-redeploy.service"
FLEET_REDEPLOY_ARGV = ("/repo/scripts/restart-all-orchestrators.sh", "--drain")


def fleet_staleness_spec(*, removal_waiver: RemovalWaiver | None = None) -> TierSpec:
    """An orchestrator-fleet-shaped staleness spec over the installed sockets' running services."""
    return TierSpec(
        name=FLEET,
        units=InstalledSockets(FLEET_GLOB),
        startup_grace_secs=120,
        state_file=SUPERVISION_STATE[FLEET],
        lease_tier=Tier.ORCHESTRATOR_FLEET,
        liveness=None,
        staleness=StalenessPolicy(
            start_property=StartProperty.EXEC_MAIN_START,
            watched_paths=WATCH_CLOSURE[Tier.ORCHESTRATOR_FLEET],
            clock=FLEET_DEPLOY_CLOCK,
            min_interval_secs=FLEET_MIN_INTERVAL_SECS,
            head_start_secs=FLEET_HEAD_START_SECS,
            redeploy=Redeploy(FLEET_REDEPLOY_UNIT, FLEET_REDEPLOY_ARGV),
            removal_waiver=removal_waiver,
        ),
    )


def fleet_host(*units: str, disabled: tuple[str, ...] = ()) -> FakeHost:
    host = FakeHost()
    for unit in units:
        host.install_socket(unit, FLEET_PORTS[unit], enabled=unit not in disabled)
    return host


def fleet_stale_host(*units: str) -> FakeHost:
    """Each unit's socket installed and its service started an hour ago, before a watched commit past its grace."""
    host = fleet_host(*units)
    host.commit_epoch = int(host.now()) - 2000
    return host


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


DASH = "dashboard"
DASH_UNIT = "dash.service"
DASH_URL = "http://127.0.0.1:8080/api/health"
DASH_TICK_SECS = 30


def http_ok_spec(*, storm_escape: StormEscape | None = None, **overrides: object) -> TierSpec:
    """A dashboard-shaped TierSpec: one static unit probed by HttpOk; each override replaces a TierSpec field."""
    spec = TierSpec(
        name=DASH,
        units=StaticUnits((DASH_UNIT,)),
        startup_grace_secs=60,
        state_file=SUPERVISION_STATE[DASH],
        lease_tier=None,
        liveness=LivenessPolicy(
            probe=HttpOk(DASH_URL, 5),
            streak=Streak(3, 0),
            revive=Revive(no_block=False, reset_socket=False),
            storm_escape=storm_escape,
        ),
        staleness=None,
    )
    return dataclasses.replace(spec, **overrides)


def dash_host() -> FakeHost:
    host = FakeHost()
    host.start_unit(DASH_UNIT, ago_secs=3600)
    return host


def dash_tick(spec: TierSpec, host: FakeHost, status: int | None = None) -> UnitDecision:
    """One dashboard pass with the probe answering *status* (None: no answer), then 30 s pass."""
    host.statuses[DASH_URL] = status
    (decision,) = liveness_pass(spec, host)
    host.advance(DASH_TICK_SECS)
    return decision


def dash_state(host: FakeHost) -> UnitState:
    return host.states.get(DASH, TierState.empty()).units.get(DASH_UNIT, UnitState())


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

    def test_mixed_non_healthy_verdicts_share_one_streak(self) -> None:
        spec, host = liveness_spec(), running_host()
        host.listening[PORT] = Answers(False, True, False)
        host.statuses[ALIVE] = None

        decisions = [tick(spec, host) for _ in range(3)]

        assert ["port-down" in d.detail for d in decisions] == [True, False, True]
        assert decisions[-1].kind is UnitOutcome.REVIVED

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
        assert failed.gate is Gate.REVIVE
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


class TestHttpOkProbe:
    def test_a_200_is_healthy_and_no_port_is_probed(self) -> None:
        spec, host = http_ok_spec(), dash_host()

        assert dash_tick(spec, host, 200).kind is UnitOutcome.HEALTHY
        assert host.called("http_status") == [(DASH_URL, 5)]
        assert host.called("port_listening") == []

    @pytest.mark.parametrize("status", [503, 404, 500])
    def test_any_other_status_is_not_ok_naming_the_status(self, status: int) -> None:
        spec, host = http_ok_spec(), dash_host()

        decision = dash_tick(spec, host, status)

        assert decision.kind is UnitOutcome.STREAK_PENDING
        assert decision.gate is Gate.STREAK
        assert "not-ok" in decision.detail
        assert str(status) in decision.detail

    def test_no_answer_is_not_ok_naming_no_response(self) -> None:
        spec, host = http_ok_spec(), dash_host()

        decision = dash_tick(spec, host, None)

        assert decision.kind is UnitOutcome.STREAK_PENDING
        assert "not-ok" in decision.detail
        assert "no HTTP response" in decision.detail

    def test_three_not_ok_checks_revive_once(self) -> None:
        spec, host = http_ok_spec(), dash_host()

        kinds = [dash_tick(spec, host, status).kind for status in (503, None, 500)]

        assert kinds[-1] is UnitOutcome.REVIVED
        assert host.systemd.revives == [(DASH_UNIT, False, False)]


ESCAPE = StormEscape(3, 3600, True, "dash-ceiling", "harness-dash")


def fail_streak(spec: TierSpec, host: FakeHost) -> UnitDecision:
    """Three not-ok ticks; the third's decision."""
    for _ in range(2):
        assert dash_tick(spec, host, 503).kind is UnitOutcome.STREAK_PENDING
    return dash_tick(spec, host, 503)


def revive_three_times(spec: TierSpec, host: FakeHost) -> None:
    for _ in range(3):
        assert fail_streak(spec, host).kind is UnitOutcome.REVIVED


def open_episode(spec: TierSpec, host: FakeHost) -> UnitDecision:
    revive_three_times(spec, host)
    return fail_streak(spec, host)


def recover(spec: TierSpec, host: FakeHost) -> None:
    assert dash_tick(spec, host, 200).kind is UnitOutcome.HEALTHY


class TestStormEscape:
    def test_each_revive_records_its_epoch(self) -> None:
        spec, host = http_ok_spec(storm_escape=ESCAPE), dash_host()

        for _ in range(2):
            dash_tick(spec, host, 503)
        revived_at = host.now()
        assert dash_tick(spec, host, 503).kind is UnitOutcome.REVIVED
        second_at = host.now()
        fail_streak(spec, host)

        assert dash_state(host).revive_epochs == (revived_at, second_at + 60)

    def test_a_raising_revive_still_records_its_epoch(self) -> None:
        spec, host = http_ok_spec(storm_escape=ESCAPE), dash_host()
        host.systemd.revive_result = RuntimeError("systemctl broke")

        for _ in range(2):
            dash_tick(spec, host, 503)
        revived_at = host.now()
        decision = dash_tick(spec, host, 503)

        assert decision.kind is UnitOutcome.ERROR
        assert dash_state(host).revive_epochs == (revived_at,)

    def test_a_row_without_a_storm_escape_records_no_revive_epochs(self) -> None:
        spec, host = http_ok_spec(), dash_host()
        assert fail_streak(spec, host).kind is UnitOutcome.REVIVED
        assert dash_state(host).revive_epochs == ()

        fm_spec, fm_host = liveness_spec(), running_host()
        wedge(fm_host)
        assert [tick(fm_spec, fm_host).kind for _ in range(3)][-1] is UnitOutcome.REVIVED
        assert unit_state(fm_host).revive_epochs == ()

    def test_the_streak_past_the_ceiling_opens_the_episode_pages_once_and_does_not_revive(
        self,
    ) -> None:
        spec, host = http_ok_spec(storm_escape=ESCAPE), dash_host()

        decision = open_episode(spec, host)

        assert decision.kind is UnitOutcome.ESCAPE_OPEN
        assert decision.gate is Gate.STORM_ESCAPE
        assert len(host.systemd.revives) == 3
        (page,) = host.pages
        assert (page.sentinel, page.agent_role, page.severity, page.category) == (
            "dash-ceiling", "harness-dash", "critical", "infra_issue",
        )
        assert "\n" not in page.summary and len(page.summary) <= 400
        assert DASH_UNIT in page.summary
        assert "revived 3 times" in page.summary and "ceiling of 3;" in page.summary
        assert DASH_URL in page.detail
        assert dash_state(host).escape_open is True
        assert dash_state(host).streak == 0

    def test_an_open_episode_holds_every_failing_tick_with_one_line_and_no_streak(self) -> None:
        spec, host = http_ok_spec(storm_escape=ESCAPE), dash_host()
        open_episode(spec, host)

        for _ in range(20):
            lines_before = len(host.lines)
            decision = dash_tick(spec, host, None)
            assert decision.kind is UnitOutcome.ESCAPE_OPEN
            assert decision.gate is Gate.STORM_ESCAPE
            (line,) = host.lines[lines_before:]
            assert DASH in line and DASH_UNIT in line and "gate storm-escape" in line
            assert dash_state(host).streak == 0

        assert len(host.systemd.revives) == 3
        assert len(host.pages) == 1

    def test_an_open_episode_outlives_its_window_while_the_probe_fails(self) -> None:
        spec, host = http_ok_spec(storm_escape=ESCAPE), dash_host()
        open_episode(spec, host)

        host.advance(3700)
        for _ in range(6):
            assert dash_tick(spec, host, 503).kind is UnitOutcome.ESCAPE_OPEN

        assert len(host.systemd.revives) == 3

    def test_the_first_200_closes_the_episode_with_one_line_and_keeps_the_epochs(self) -> None:
        spec, host = http_ok_spec(storm_escape=ESCAPE), dash_host()
        open_episode(spec, host)
        epochs = dash_state(host).revive_epochs
        lines_before = len(host.lines)

        recover(spec, host)

        assert dash_state(host).escape_open is False
        assert dash_state(host).revive_epochs == epochs
        (line,) = host.lines[lines_before:]
        assert DASH_UNIT in line and "closed" in line
        recover(spec, host)
        assert len(host.lines) == lines_before + 1

    def test_a_reopening_inside_the_window_pages_nothing_and_after_it_pages_again(
        self,
    ) -> None:
        spec, host = http_ok_spec(storm_escape=ESCAPE), dash_host()
        open_episode(spec, host)
        recover(spec, host)

        assert fail_streak(spec, host).kind is UnitOutcome.ESCAPE_OPEN
        assert len(host.pages) == 1
        assert len(host.systemd.revives) == 3

        recover(spec, host)
        host.advance(3600)
        assert open_episode(spec, host).kind is UnitOutcome.ESCAPE_OPEN
        assert len(host.pages) == 2
        assert len(host.systemd.revives) == 6

    def test_epochs_older_than_the_window_are_pruned(self) -> None:
        spec, host = http_ok_spec(storm_escape=ESCAPE), dash_host()
        now = host.now()
        aged = (now - 4000, now - 3900, now - 3700)
        host.states[DASH] = TierState(units={DASH_UNIT: UnitState(revive_epochs=aged)})

        for _ in range(2):
            dash_tick(spec, host, 503)
        revived_at = host.now()
        assert dash_tick(spec, host, 503).kind is UnitOutcome.REVIVED

        assert dash_state(host).revive_epochs == (revived_at,)

    def test_two_recent_epochs_still_revive(self) -> None:
        spec, host = http_ok_spec(storm_escape=ESCAPE), dash_host()
        now = host.now()
        recent = (now - 600, now - 300)
        host.states[DASH] = TierState(units={DASH_UNIT: UnitState(revive_epochs=recent)})

        assert fail_streak(spec, host).kind is UnitOutcome.REVIVED
        assert len(dash_state(host).revive_epochs) == 3

    def test_a_failed_page_still_opens_the_episode_and_is_not_retried_inside_the_window(
        self,
    ) -> None:
        spec, host = http_ok_spec(storm_escape=ESCAPE), dash_host()
        host.page_fails = True

        assert open_episode(spec, host).kind is UnitOutcome.ESCAPE_OPEN
        assert any("NOT filed" in line for line in host.lines)
        assert dash_state(host).last_page["dash-ceiling"] > 0
        recover(spec, host)
        assert fail_streak(spec, host).kind is UnitOutcome.ESCAPE_OPEN

        assert len(host.pages) == 1
        assert len(host.systemd.revives) == 3

    def test_without_stop_reviving_the_episode_pages_once_and_revives_continue(self) -> None:
        escape = dataclasses.replace(ESCAPE, stop_reviving=False)
        spec, host = http_ok_spec(storm_escape=escape), dash_host()

        assert open_episode(spec, host).kind is UnitOutcome.REVIVED
        assert dash_state(host).escape_open is True
        assert len(host.pages) == 1
        assert len(host.systemd.revives) == 4

        for _ in range(3):
            assert fail_streak(spec, host).kind is UnitOutcome.REVIVED
        assert len(host.pages) == 1
        assert len(host.systemd.revives) == 7

    @pytest.mark.parametrize(
        ("max_revives", "window_secs", "named"),
        [(0, 3600, "max_revives.*0"), (3, 0, "window_secs.*0")],
    )
    def test_a_ceiling_or_window_below_one_is_refused_naming_the_value(
        self, max_revives: int, window_secs: int, named: str
    ) -> None:
        with pytest.raises(ValueError, match=named):
            StormEscape(max_revives, window_secs, True, "dash-ceiling", "harness-dash")

    @pytest.mark.parametrize("cap_secs", [0, -1, 1799])
    def test_a_cap_whose_revives_fit_inside_the_window_is_accepted(self, cap_secs: int) -> None:
        policy = fleet_liveness_spec(revive_cap=ReviveCap(cap_secs), storm_escape=ESCAPE).liveness

        assert policy is not None and policy.storm_escape is ESCAPE

    @pytest.mark.parametrize("cap_secs", [1800, 3600])
    def test_a_cap_too_wide_for_the_ceiling_to_open_is_refused_naming_both_values(
        self, cap_secs: int
    ) -> None:
        with pytest.raises(ValueError) as refused:
            LivenessPolicy(
                probe=PortAndActiveState(), streak=INSTANT, revive=FM_REVIVE,
                revive_cap=ReviveCap(cap_secs), storm_escape=ESCAPE,
            )

        message = str(refused.value)
        assert ESCAPE.page_sentinel in message
        assert f"{cap_secs}s revive cap" in message and "3600s window" in message

    def test_a_failed_state_write_on_the_paging_tick_says_page_spacing_is_unarmed(
        self,
    ) -> None:
        spec, host = http_ok_spec(storm_escape=ESCAPE), dash_host()
        revive_three_times(spec, host)
        for _ in range(2):
            dash_tick(spec, host, 503)
        host.write_fails = True

        assert dash_tick(spec, host, 503).kind is UnitOutcome.ESCAPE_OPEN

        assert host.pages
        last = host.lines[-1]
        assert DASH in last and DASH_UNIT in last
        assert "page spacing" in last and "unarmed" in last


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


class TestInstalledSocketsRow17:
    def test_each_installed_sockets_service_is_checked_in_socket_order(self) -> None:
        spec = fleet_liveness_spec()
        host = fleet_host(FLEET_A, FLEET_B, FLEET_C, disabled=(FLEET_C,))

        decisions = liveness_pass(spec, host)

        assert [(d.tier, d.unit, d.kind) for d in decisions] == [
            (FLEET, FLEET_A, UnitOutcome.HEALTHY),
            (FLEET, FLEET_B, UnitOutcome.HEALTHY),
            (FLEET, FLEET_C, UnitOutcome.SKIPPED_DISABLED),
        ]
        assert host.called("installed_sockets") == [(FLEET_GLOB,)]

    def test_a_socket_installed_between_passes_is_checked_on_the_next_pass(self) -> None:
        spec = fleet_liveness_spec()
        host = fleet_host(FLEET_A, FLEET_B, FLEET_C)
        first = liveness_pass(spec, host)

        host.install_socket(FLEET_D, FLEET_PORTS[FLEET_D])
        second = liveness_pass(spec, host)

        assert [d.unit for d in first] == [FLEET_A, FLEET_B, FLEET_C]
        assert [(d.unit, d.kind) for d in second][-1] == (FLEET_D, UnitOutcome.HEALTHY)
        assert len(host.called("installed_sockets")) == 2

    def test_a_raising_enumeration_is_one_error_at_the_units_gate_and_acts_on_nothing(
        self,
    ) -> None:
        spec = fleet_liveness_spec()
        host = fleet_host(FLEET_A)
        host.raising["installed_sockets"] = OSError("systemctl list-unit-files broke")

        decisions = liveness_pass(spec, host)

        assert [(d.unit, d.kind, d.gate) for d in decisions] == [
            (FLEET_GLOB, UnitOutcome.ERROR, Gate.UNITS)
        ]
        assert "list-unit-files broke" in decisions[0].detail
        assert host.mutating_calls == 0
        (line,) = host.lines
        assert FLEET in line and FLEET_GLOB in line

    def test_an_empty_enumeration_journals_one_tier_line_naming_the_glob_and_acts_on_nothing(
        self,
    ) -> None:
        """The real Systemd never raises: a failed list-unit-files arrives here as no sockets."""
        spec, host = fleet_liveness_spec(), FakeHost()
        host.systemd.sockets = []

        assert liveness_pass(spec, host) == ()

        (line,) = host.lines
        assert line.startswith("WARNING: ") and FLEET in line and FLEET_GLOB in line
        assert "no installed socket" in line
        assert host.mutating_calls == 0


def uninstall(host: FakeHost, unit: str) -> None:
    host.systemd.sockets = [socket for socket in host.systemd.sockets if socket.service != unit]


class TestUninstalledUnitState:
    """A unit gone from the enumeration keeps its state until every window the row reads has passed."""

    RETENTION_SECS = SKIP_LOG_INTERVAL_SECS

    def revived_then_uninstalled(self) -> tuple[TierSpec, FakeHost]:
        spec = crash_loop_spec(revive_cap=ReviveCap(900))
        host = fleet_host(FLEET_A, FLEET_B)
        restarts(host, FLEET_A, 0)
        restarts(host, FLEET_B, 0)
        host.listening[FLEET_PORTS[FLEET_B]] = False
        liveness_pass(spec, host)
        assert host.states[FLEET].units[FLEET_B].last_revive == host.now()
        uninstall(host, FLEET_B)
        return spec, host

    def test_it_is_kept_while_any_window_it_feeds_is_open(self) -> None:
        spec, host = self.revived_then_uninstalled()
        host.advance(self.RETENTION_SECS)

        decisions = liveness_pass(spec, host)

        assert [d.unit for d in decisions] == [FLEET_A]
        assert FLEET_B in host.states[FLEET].units

    def test_it_is_forgotten_once_every_window_has_passed(self) -> None:
        spec, host = self.revived_then_uninstalled()
        host.advance(self.RETENTION_SECS + TICK_SECS)

        liveness_pass(spec, host)

        assert set(host.states[FLEET].units) == {FLEET_A}

    def test_an_empty_enumeration_forgets_nothing(self) -> None:
        spec, host = self.revived_then_uninstalled()
        host.systemd.sockets = []
        host.advance(self.RETENTION_SECS + TICK_SECS)

        assert liveness_pass(spec, host) == ()
        assert set(host.states[FLEET].units) == {FLEET_A, FLEET_B}


def active_state_reads(host: FakeHost) -> list[tuple[object, ...]]:
    return [args for args in host.called("show") if "ActiveState" in args]


class TestPortAndActiveStateProbe:
    def test_a_down_port_revives_without_reading_the_active_state(self) -> None:
        spec, host = fleet_liveness_spec(), fleet_host(FLEET_A)
        host.listening[FLEET_PORTS[FLEET_A]] = False

        (decision,) = liveness_pass(spec, host)

        assert decision.kind is UnitOutcome.REVIVED
        assert "port-down" in decision.detail
        assert str(FLEET_PORTS[FLEET_A]) in decision.detail
        assert host.systemd.revives == [(FLEET_A, True, True)]
        assert active_state_reads(host) == []

    @pytest.mark.parametrize("active_state", ["inactive", "failed"])
    def test_a_dead_active_state_behind_a_listening_port_revives(self, active_state: str) -> None:
        spec, host = fleet_liveness_spec(), fleet_host(FLEET_A)
        host.systemd.props[FLEET_A]["ActiveState"] = active_state

        (decision,) = liveness_pass(spec, host)

        assert decision.kind is UnitOutcome.REVIVED
        assert f"'{active_state}'" in decision.detail
        assert str(FLEET_PORTS[FLEET_A]) in decision.detail
        assert host.systemd.revives == [(FLEET_A, True, True)]
        assert active_state_reads(host) == [(FLEET_A, "ActiveState")]

    @pytest.mark.parametrize("active_state", ["active", "activating", "deactivating", "reloading", None])
    def test_a_live_or_transitional_active_state_is_healthy(self, active_state: str | None) -> None:
        spec, host = fleet_liveness_spec(), fleet_host(FLEET_A)
        if active_state is not None:
            host.systemd.props[FLEET_A]["ActiveState"] = active_state

        (decision,) = liveness_pass(spec, host)

        assert decision.kind is UnitOutcome.HEALTHY
        assert host.systemd.revives == []
        assert host.lines == []

    def test_a_port_probe_that_cannot_run_reads_up(self) -> None:
        spec, host = fleet_liveness_spec(), fleet_host(FLEET_A)
        host.listening[FLEET_PORTS[FLEET_A]] = None
        host.systemd.props[FLEET_A]["ActiveState"] = "active"

        (decision,) = liveness_pass(spec, host)

        assert decision.kind is UnitOutcome.HEALTHY
        assert host.systemd.revives == []

    def test_each_unit_is_probed_on_its_own_sockets_port(self) -> None:
        spec, host = fleet_liveness_spec(), fleet_host(FLEET_A, FLEET_B)

        liveness_pass(spec, host)

        assert host.called("port_listening") == [(FLEET_PORTS[FLEET_A],), (FLEET_PORTS[FLEET_B],)]

    def test_over_static_units_it_is_refused(self) -> None:
        spec = liveness_spec(streak=INSTANT, probe=PortAndActiveState())
        host = running_host()
        host.listening[PORT] = False

        (decision,) = liveness_pass(spec, host)

        assert decision.kind is UnitOutcome.ERROR
        assert decision.gate is Gate.SPEC
        assert "PortAndActiveState" in decision.detail
        assert host.mutating_calls == 0
        assert host.systemd.revives == []
        assert len(host.lines) == 1


WATCHDOG_ROLE = "orchestrator-watchdog"
WEDGE_PREFIX = "orchestrator-liveness-heartbeat-"
WEDGE_SENTINEL_A = f"{WEDGE_PREFIX}{FLEET_A}"
WEDGE_SIGNAL = HeartbeatProbe(900, 3, WEDGE_PREFIX, WATCHDOG_ROLE)
FLEET_CEILING = StormEscape(3, 3600, True, "orchestrator-liveness-ceiling", WATCHDOG_ROLE)
STALE_AGE_SECS = 950


def wedge_spec(**overrides: object) -> TierSpec:
    """The fleet-shaped spec carrying the heartbeat wedge signal, a 900 s revive cap and the fleet's storm ceiling."""
    policy = {
        "wedge_signal": WEDGE_SIGNAL,
        "revive_cap": ReviveCap(900),
        "storm_escape": FLEET_CEILING,
        **overrides,
    }
    return fleet_liveness_spec(**policy)


def answering_host(*units: str) -> FakeHost:
    """Each unit's socket listening, its service active an hour into its instance, its heartbeat fresh."""
    host = fleet_host(*(units or (FLEET_A,)))
    for unit in units or (FLEET_A,):
        host.systemd.props[unit]["ActiveState"] = "active"
    return host


def stall(host: FakeHost, unit: str = FLEET_A, age_secs: float = STALE_AGE_SECS) -> None:
    """Freeze *unit*'s heartbeat at a stamp *age_secs* old now."""
    host.heartbeats[unit] = host.now() - age_secs


def heartbeat_age(host: FakeHost, unit: str = FLEET_A) -> float:
    stamp = host.heartbeats[unit]
    assert isinstance(stamp, float)
    return host.now() - stamp


def fleet_state(host: FakeHost, unit: str = FLEET_A) -> UnitState:
    return host.states.get(FLEET, TierState.empty()).units.get(unit, UnitState())


def wedge_pages(host: FakeHost, unit: str = FLEET_A) -> list[Page]:
    return [page for page in host.pages if page.sentinel == f"{WEDGE_PREFIX}{unit}"]


def stale_streak(spec: TierSpec, host: FakeHost) -> UnitDecision:
    """Two pending stale checks; the third's decision."""
    for _ in range(2):
        assert tick(spec, host).kind is UnitOutcome.STREAK_PENDING
    return tick(spec, host)


class TestHeartbeatWedgeRow22:
    def test_third_stale_heartbeat_check_revives_once_and_escalates_once(self) -> None:
        spec, host = wedge_spec(), answering_host()
        stall(host)

        for count in (1, 2):
            lines_before, age = len(host.lines), heartbeat_age(host)
            decision = tick(spec, host)
            assert decision.kind is UnitOutcome.STREAK_PENDING
            assert decision.gate is Gate.HEARTBEAT
            (line,) = host.lines[lines_before:]
            assert FLEET in line and FLEET_A in line and "gate heartbeat" in line
            assert f"{age:.0f}s" in line and f"streak {count}/3" in line
            assert host.systemd.revives == [] and host.pages == []
        age = heartbeat_age(host)
        third = tick(spec, host)

        assert third.kind is UnitOutcome.REVIVED
        assert third.gate is Gate.HEARTBEAT
        assert host.systemd.revives == [(FLEET_A, True, True)]
        (page,) = host.pages
        assert (page.sentinel, page.severity, page.category, page.agent_role) == (
            WEDGE_SENTINEL_A, "critical", "infra_issue", WATCHDOG_ROLE,
        )
        assert "\n" not in page.summary and len(page.summary) <= 400
        assert FLEET_A in page.summary
        for named in (
            f"{age:.0f}s",
            "900s",
            f"journalctl --user -u {FLEET_A}",
            "loop_stall",
            "merge heartbeat write failed",
            "data/fleet write path (ORCH_FLEET_DIR overrides it)",
            ReviveOutcome(unit=FLEET_A, timed_out=(), failed=()).describe(),
        ):
            assert named in page.detail
        assert any(WEDGE_SENTINEL_A in line and "filed" in line for line in host.lines)

    def test_a_fresh_heartbeat_is_healthy_and_silent(self) -> None:
        spec, host = wedge_spec(), answering_host()
        host.heartbeats[FLEET_A] = lambda: host.now() - 30

        decisions = [tick(spec, host) for _ in range(6)]

        assert {d.kind for d in decisions} == {UnitOutcome.HEALTHY}
        assert host.systemd.revives == [] and host.pages == []
        assert host.lines == []

    def test_a_missing_heartbeat_is_never_stale_and_warns_once_per_skip_log_interval(
        self,
    ) -> None:
        spec, host = wedge_spec(), answering_host()
        host.heartbeats[FLEET_A] = None
        ticks = 2 * SKIP_LOG_INTERVAL_SECS // TICK_SECS

        decisions = [tick(spec, host) for _ in range(ticks)]

        assert {d.kind for d in decisions} == {UnitOutcome.HEALTHY}
        assert host.systemd.revives == [] and host.pages == []
        assert len(host.lines) == 2
        for line in host.lines:
            assert line.startswith("WARNING:")
            assert FLEET_A in line and "heartbeat" in line
            assert "data/fleet (ORCH_FLEET_DIR overrides)" in line

    def test_a_previous_instances_stamp_is_aged_from_the_instance_start(self) -> None:
        spec, host = wedge_spec(), answering_host()
        stall(host)
        host.start_unit(FLEET_A, ago_secs=200)
        host.systemd.props[FLEET_A]["ActiveState"] = "active"

        decisions = [tick(spec, host) for _ in range(4)]

        assert {d.kind for d in decisions} == {UnitOutcome.HEALTHY}
        assert host.systemd.revives == []

    def test_a_wedge_revive_consumes_both_streaks(self) -> None:
        spec, host = wedge_spec(), answering_host()
        stall(host)

        assert stale_streak(spec, host).kind is UnitOutcome.REVIVED

        state = fleet_state(host)
        assert (state.streak, state.heartbeat_streak) == (0, 0)

    def test_a_stale_check_zeroes_the_dead_streak_and_a_dead_verdict_the_heartbeat_streak(
        self,
    ) -> None:
        spec, host = wedge_spec(streak=Streak(3, 300)), answering_host()
        port = FLEET_PORTS[FLEET_A]

        host.listening[port] = False
        assert tick(spec, host).gate is Gate.STREAK
        assert (fleet_state(host).streak, fleet_state(host).heartbeat_streak) == (1, 0)

        host.listening[port] = True
        stall(host)
        assert tick(spec, host).gate is Gate.HEARTBEAT
        assert (fleet_state(host).streak, fleet_state(host).heartbeat_streak) == (0, 1)

        host.listening[port] = False
        assert tick(spec, host).gate is Gate.STREAK
        assert (fleet_state(host).streak, fleet_state(host).heartbeat_streak) == (1, 0)
        assert host.systemd.revives == []

    def test_startup_grace_resets_the_heartbeat_streak(self) -> None:
        spec, host = wedge_spec(), answering_host()
        stall(host)
        tick(spec, host)
        tick(spec, host)
        assert fleet_state(host).heartbeat_streak == 2
        host.start_unit(FLEET_A, ago_secs=30)

        assert tick(spec, host).kind is UnitOutcome.IN_GRACE

        assert fleet_state(host).heartbeat_streak == 0

    def test_an_open_episode_holds_a_stale_heartbeat_without_a_revive_or_an_escalation(
        self,
    ) -> None:
        spec, host = wedge_spec(), answering_host()
        host.states[FLEET] = TierState(
            units={FLEET_A: UnitState(escape_open=True, heartbeat_streak=2)}
        )
        stall(host)

        decision = tick(spec, host)

        assert decision.kind is UnitOutcome.ESCAPE_OPEN
        assert decision.gate is Gate.STORM_ESCAPE
        assert "heartbeat" in decision.detail
        assert host.systemd.revives == [] and host.pages == []
        assert fleet_state(host).heartbeat_streak == 0

    def test_a_spec_without_a_wedge_signal_never_reads_the_heartbeat(self) -> None:
        spec, host = fleet_liveness_spec(), answering_host()
        stall(host)

        decisions = [tick(spec, host) for _ in range(4)]

        assert {d.kind for d in decisions} == {UnitOutcome.HEALTHY}
        assert host.called("heartbeat_epoch") == []

    @pytest.mark.parametrize(
        ("max_age_secs", "streak", "named"),
        [(0, 3, "max_age_secs.*0"), (900, 0, "streak.*0")],
    )
    def test_a_threshold_or_streak_below_one_is_refused_naming_the_value(
        self, max_age_secs: int, streak: int, named: str
    ) -> None:
        with pytest.raises(ValueError, match=named):
            HeartbeatProbe(max_age_secs, streak, WEDGE_PREFIX, WATCHDOG_ROLE)


class TestWedgeEscalationRow22b:
    def test_wedge_escalation_is_filed_when_the_restart_raises(self) -> None:
        spec, host = wedge_spec(), answering_host()
        host.systemd.revive_result = RuntimeError("systemctl broke")
        stall(host)
        tick(spec, host)
        tick(spec, host)
        revive_epoch = host.now()

        decision = tick(spec, host)

        assert decision.kind is UnitOutcome.ERROR
        assert decision.gate is Gate.HEARTBEAT
        (page,) = wedge_pages(host)
        assert "RuntimeError: systemctl broke" in page.detail
        state = fleet_state(host)
        assert state.last_revive == revive_epoch
        assert state.revive_epochs == (revive_epoch,)
        assert (state.streak, state.heartbeat_streak) == (0, 0)

    def test_a_timed_out_restart_revives_and_the_escalation_says_it_timed_out(self) -> None:
        spec, host = wedge_spec(), answering_host()
        host.systemd.revive_result = lambda unit: ReviveOutcome(
            unit=unit, timed_out=(Phase.RESTART,), failed=()
        )
        stall(host)

        assert stale_streak(spec, host).kind is UnitOutcome.REVIVED

        (page,) = wedge_pages(host)
        assert "restart timed out" in page.detail

    @pytest.mark.parametrize("failure", ["refused", "raised"])
    def test_a_failed_wedge_escalation_leaves_the_revive_standing(self, failure: str) -> None:
        spec, host = wedge_spec(), answering_host()
        if failure == "refused":
            host.page_fails = True
        else:
            host.raising["file_page"] = RuntimeError("escalation server down")
        stall(host)
        tick(spec, host)
        tick(spec, host)
        revive_epoch, lines_before = host.now(), len(host.lines)

        decision = tick(spec, host)

        assert decision.kind is UnitOutcome.REVIVED
        assert host.systemd.revives == [(FLEET_A, True, True)]
        assert fleet_state(host).last_revive == revive_epoch
        (line,) = [line for line in host.lines[lines_before:] if "NOT filed" in line]
        assert WEDGE_SENTINEL_A in line

    def test_a_revive_that_leaves_the_same_wedged_instance_is_capped_without_a_second_escalation(
        self,
    ) -> None:
        """The default fake revive starts no new instance, so the heartbeat streak re-completes inside the 900 s cap."""
        spec, host = wedge_spec(), answering_host()
        stall(host)

        run = run_checks(spec, host, 18, WEDGE_SENTINEL_A)

        first, second = (run.times.index(revived) for revived in run.revive_times)
        assert run.times[second] - run.times[first] >= 900
        assert [(d.kind, d.gate) for d in run.decisions[first + 1 : first + 3]] == [
            (UnitOutcome.STREAK_PENDING, Gate.HEARTBEAT)
        ] * 2
        capped = run.decisions[first + 3 : second]
        assert capped
        assert {(d.kind, d.gate) for d in capped} == {(UnitOutcome.CAPPED, Gate.REVIVE_CAP)}
        assert (run.decisions[second].kind, run.decisions[second].gate) == (
            UnitOutcome.REVIVED, Gate.HEARTBEAT,
        )
        assert run.page_times == run.revive_times
        assert len(wedge_pages(host)) == 2


FLEET_CEILING_SENTINEL = FLEET_CEILING.page_sentinel
FM_CEILING = StormEscape(3, 21600, False, "fused-memory-liveness-ceiling", WATCHDOG_ROLE)


def restart_fresh(host: FakeHost, unit: str) -> ReviveOutcome:
    """A clean revive that starts a new instance of *unit* now."""
    host.start_unit(unit, ago_secs=0)
    return ReviveOutcome(unit=unit, timed_out=(), failed=())


@dataclasses.dataclass
class Run:
    """Each check's decision and start time, the times of the checks that revived, and of those that paged *sentinel*."""

    decisions: list[UnitDecision] = dataclasses.field(default_factory=list)
    times: list[float] = dataclasses.field(default_factory=list)
    revive_times: list[float] = dataclasses.field(default_factory=list)
    page_times: list[float] = dataclasses.field(default_factory=list)


def run_checks(spec: TierSpec, host: FakeHost, checks: int, sentinel: str) -> Run:
    run = Run()
    for _ in range(checks):
        revives = len(host.systemd.revives)
        pages = sum(1 for page in host.pages if page.sentinel == sentinel)
        run.times.append(host.now())
        run.decisions.append(tick(spec, host))
        if len(host.systemd.revives) > revives:
            run.revive_times.append(run.times[-1])
        if sum(1 for page in host.pages if page.sentinel == sentinel) > pages:
            run.page_times.append(run.times[-1])
    return run


def stay_wedged(host: FakeHost, checks: int) -> Run:
    """*checks* one-minute fleet checks of FLEET_A whose heartbeat stays frozen 950 s old at check 1, each revive starting a fresh instance."""
    stall(host)
    host.systemd.revive_result = partial(restart_fresh, host)
    return run_checks(wedge_spec(), host, checks, FLEET_CEILING_SENTINEL)


def ceiling_pages(host: FakeHost, sentinel: str = FLEET_CEILING_SENTINEL) -> list[Page]:
    return [page for page in host.pages if page.sentinel == sentinel]


class TestStormCeilingsRow22c:
    def test_a_unit_that_stays_wedged_is_escalated_once_per_revive_and_stops_at_the_ceiling(
        self,
    ) -> None:
        host = answering_host()

        run = stay_wedged(host, 60)

        assert len(run.revive_times) == 3
        assert all(b - a >= 900 for a, b in pairwise(run.revive_times))
        assert len(wedge_pages(host)) == 3
        assert len(ceiling_pages(host)) == 1
        (paged_at,) = run.page_times
        opened = run.times.index(paged_at)
        assert paged_at > run.revive_times[-1]
        before = run.decisions[opened - 2 : opened]
        assert [(d.kind, d.gate) for d in before] == [
            (UnitOutcome.STREAK_PENDING, Gate.HEARTBEAT)
        ] * 2
        assert {d.kind for d in run.decisions[opened:]} == {UnitOutcome.ESCAPE_OPEN}
        assert run.decisions[opened].gate is Gate.STORM_ESCAPE

    def test_a_ceiling_opened_by_the_wedge_signal_names_the_stale_heartbeat(self) -> None:
        host = answering_host()

        run = stay_wedged(host, 60)

        (page,) = ceiling_pages(host)
        (paged_at,) = run.page_times
        age = paged_at - run.revive_times[-1]
        assert "heartbeat" in page.detail
        assert f"{age:.0f}s" in page.detail and "900s" in page.detail
        assert "consecutive checks again" not in page.detail
        assert "failed" not in page.detail
        assert FLEET_A in page.detail

    def test_a_dead_path_ceiling_names_the_probe_verdict_and_the_url(self) -> None:
        spec, host = http_ok_spec(storm_escape=ESCAPE), dash_host()

        open_episode(spec, host)

        (page,) = host.pages
        assert "verdict not-ok" in page.detail
        assert "streak 3/3" in page.detail
        assert DASH_URL in page.detail

    def test_the_fm_ceiling_pages_once_and_revives_continue_under_the_cap(self) -> None:
        spec, host = liveness_spec(storm_escape=FM_CEILING), running_host()
        wedge(host)

        run = run_checks(spec, host, 5 * 3600 // TICK_SECS, FM_CEILING.page_sentinel)

        assert len(ceiling_pages(host, FM_CEILING.page_sentinel)) == 1
        (paged_at,) = run.page_times
        assert any(revived > paged_at for revived in run.revive_times)
        assert all(b - a >= 3600 for a, b in pairwise(run.revive_times))
        assert len(run.revive_times) >= 4


CRASH_LOOP = CrashLoopPolicy(
    count=5,
    window_secs=1800,
    page_sentinel="orchestrator-crash-loop-",
    agent_role="crash-loop-test-role",
    severity="crash-loop-test-severity",
    category="crash-loop-test-category",
)
CRASH_SENTINEL_A = f"orchestrator-crash-loop-{FLEET_A}"


def crash_loop_spec(**overrides: object) -> TierSpec:
    return fleet_liveness_spec(crash_loop=CRASH_LOOP, **overrides)


def restarts(host: FakeHost, unit: str, n_restarts: int, result: str = "success") -> None:
    host.systemd.props[unit].update({"NRestarts": str(n_restarts), "Result": result})


def crash_pass(spec: TierSpec, host: FakeHost, *, advance: float = 600) -> UnitDecision:
    (decision,) = liveness_pass(spec, host)
    host.advance(advance)
    return decision


class TestCrashLoopGateRows20:
    def test_a_restart_burst_inside_the_window_pages_once(self) -> None:
        spec, host = crash_loop_spec(), fleet_host(FLEET_A)
        restarts(host, FLEET_A, 0)
        first = crash_pass(spec, host)
        restarts(host, FLEET_A, 5)
        second = crash_pass(spec, host)
        third = crash_pass(spec, host)

        alarm = CrashLoopAlarm(FLEET_A, AlarmKind.RESTART_RATE, 5, 1800)
        assert host.pages == [
            Page(
                sentinel=CRASH_SENTINEL_A,
                severity=CRASH_LOOP.severity,
                category=CRASH_LOOP.category,
                agent_role=CRASH_LOOP.agent_role,
                summary=alarm.summary(),
                detail=alarm.detail(),
            )
        ]
        assert [first.kind, second.kind, third.kind] == [UnitOutcome.HEALTHY] * 3
        assert len(host.called("port_listening")) == 3
        assert any("filed" in line and CRASH_SENTINEL_A in line for line in host.lines)

    def test_a_burst_inside_the_startup_grace_still_pages_once_row_20b(self) -> None:
        spec = crash_loop_spec()
        host = FakeHost()
        host.install_socket(FLEET_A, FLEET_PORTS[FLEET_A], ago_secs=30)
        restarts(host, FLEET_A, 0)
        crash_pass(spec, host)
        host.start_unit(FLEET_A, ago_secs=30)
        restarts(host, FLEET_A, 5)

        decision = crash_pass(spec, host)

        assert decision.kind is UnitOutcome.IN_GRACE
        assert [page.sentinel for page in host.pages] == [CRASH_SENTINEL_A]

    def test_start_limit_hit_pages_once_and_is_never_revived(self) -> None:
        spec, host = crash_loop_spec(), fleet_host(FLEET_A)
        host.listening[FLEET_PORTS[FLEET_A]] = False
        restarts(host, FLEET_A, 0, "start-limit-hit")

        first = crash_pass(spec, host, advance=TICK_SECS)
        second = crash_pass(spec, host, advance=TICK_SECS)

        assert first.kind is second.kind is UnitOutcome.CRASH_LOOP_PAGED
        assert first.gate is Gate.CRASH_LOOP
        assert "start-limit-hit" in first.detail and CRASH_SENTINEL_A in first.detail
        assert [page.sentinel for page in host.pages] == [CRASH_SENTINEL_A]
        assert host.pages[0].summary == CrashLoopAlarm(
            FLEET_A, AlarmKind.START_LIMIT_HIT, 0, 1800
        ).summary()
        assert host.called("revive") == []

    def test_start_limit_hit_hold_line_is_journaled_once_per_skip_log_interval(self) -> None:
        spec, host = crash_loop_spec(), fleet_host(FLEET_A)
        host.listening[FLEET_PORTS[FLEET_A]] = False
        restarts(host, FLEET_A, 0, "start-limit-hit")

        crash_pass(spec, host, advance=TICK_SECS)
        paging_lines = list(host.lines)
        host.lines.clear()
        for _ in range(SKIP_LOG_INTERVAL_SECS // TICK_SECS - 1):
            crash_pass(spec, host, advance=TICK_SECS)
        inside_interval = list(host.lines)
        crash_pass(spec, host, advance=TICK_SECS)

        assert len(paging_lines) == 2
        assert any(UnitOutcome.CRASH_LOOP_PAGED.value in line for line in paging_lines)
        assert inside_interval == []
        (line,) = host.lines
        assert UnitOutcome.CRASH_LOOP_PAGED.value in line and FLEET_A in line
        assert host.called("revive") == []

    def test_a_result_other_than_start_limit_hit_revives_a_down_port(self) -> None:
        spec, host = crash_loop_spec(), fleet_host(FLEET_A)
        host.listening[FLEET_PORTS[FLEET_A]] = False
        restarts(host, FLEET_A, 0, "exit-code")

        assert crash_pass(spec, host).kind is UnitOutcome.REVIVED
        assert host.pages == []

    def test_a_disabled_unit_is_still_sampled_and_paged(self) -> None:
        spec, host = crash_loop_spec(), fleet_host(FLEET_A, disabled=(FLEET_A,))
        restarts(host, FLEET_A, 0)
        crash_pass(spec, host)
        restarts(host, FLEET_A, 5)

        decision = crash_pass(spec, host)

        assert decision.kind is UnitOutcome.SKIPPED_DISABLED
        assert [page.sentinel for page in host.pages] == [CRASH_SENTINEL_A]

    def test_a_failed_start_limit_hit_page_retries_after_the_window_not_before(self) -> None:
        spec, host = crash_loop_spec(), fleet_host(FLEET_A)
        restarts(host, FLEET_A, 0, "start-limit-hit")
        host.page_fails = True
        first_attempt = host.now()

        crash_pass(spec, host, advance=TICK_SECS)
        assert any("NOT filed" in line for line in host.lines)
        while host.now() - first_attempt < CRASH_LOOP.window_secs:
            crash_pass(spec, host, advance=TICK_SECS)
        pages_inside_window = len(host.pages)
        crash_pass(spec, host, advance=TICK_SECS)

        assert pages_inside_window == 1
        assert len(host.pages) == 2

    def test_a_raising_page_still_persists_the_attempt(self) -> None:
        spec, host = crash_loop_spec(), fleet_host(FLEET_A)
        restarts(host, FLEET_A, 0, "start-limit-hit")
        host.raising["file_page"] = OSError("escalation submit exploded")
        attempted_at = int(host.now())

        first = crash_pass(spec, host, advance=TICK_SECS)
        lines_after_first = list(host.lines)
        crash_pass(spec, host, advance=TICK_SECS)

        assert first.kind is UnitOutcome.ERROR and first.gate is Gate.CRASH_LOOP
        (line,) = lines_after_first
        assert "escalation submit exploded" in line
        assert len(host.called("file_page")) == 1
        history = host.states[FLEET].units[FLEET_A].restart_history
        assert history.last_escalation_epoch == attempted_at

    @pytest.mark.parametrize("unknown_to_show", [False, True])
    def test_an_unreadable_restart_status_samples_nothing_and_pages_nothing(
        self, unknown_to_show: bool
    ) -> None:
        spec, host = crash_loop_spec(), fleet_host(FLEET_A)
        if unknown_to_show:
            del host.systemd.props[FLEET_A]

        for _ in range(3):
            crash_pass(spec, host)

        assert host.pages == []
        assert FLEET_A not in host.states.get(FLEET, TierState()).units

    def test_the_samples_persist_in_the_tier_state_between_passes(self) -> None:
        spec, host = crash_loop_spec(), fleet_host(FLEET_A)
        restarts(host, FLEET_A, 3)
        sampled_at = int(host.now())
        crash_pass(spec, host)
        restarts(host, FLEET_A, 4)
        crash_pass(spec, host)

        history = host.states[FLEET].units[FLEET_A].restart_history
        assert history.samples == ((sampled_at, 3), (sampled_at + 600, 4))
        assert history.sampling_since == sampled_at
        assert host.pages == []


def coverage_of(host: FakeHost) -> list[tuple[str, LivenessCoverage]]:
    covered = liveness_coverage(crash_loop_spec(), host)
    assert all(isinstance(entry, UnitCoverage) for entry in covered)
    return [(entry.unit, entry.coverage) for entry in covered]


def assert_read_only(host: FakeHost) -> None:
    assert host.mutating_calls == 0
    assert host.called("read_state") == []
    assert host.called("port_listening") == host.called("http_status") == []
    assert active_state_reads(host) == []


class TestLivenessCoverageRow17:
    def test_each_installed_unit_is_probed_or_disabled_in_socket_order(self) -> None:
        host = fleet_host(FLEET_A, FLEET_B, FLEET_C, disabled=(FLEET_C,))

        first = coverage_of(host)
        host.install_socket(FLEET_D, FLEET_PORTS[FLEET_D])
        second = coverage_of(host)

        assert first == [
            (FLEET_A, LivenessCoverage.PROBED),
            (FLEET_B, LivenessCoverage.PROBED),
            (FLEET_C, LivenessCoverage.DISABLED),
        ]
        assert second[-1] == (FLEET_D, LivenessCoverage.PROBED)
        assert_read_only(host)

    def test_a_unit_inside_its_startup_grace_is_in_grace(self) -> None:
        host = FakeHost()
        host.install_socket(FLEET_A, FLEET_PORTS[FLEET_A], ago_secs=30)

        assert coverage_of(host) == [(FLEET_A, LivenessCoverage.IN_GRACE)]
        assert_read_only(host)

    @pytest.mark.parametrize("state", [LeaseState.LIVE, LeaseState.OVERRUN])
    def test_a_unit_in_the_held_fleet_lease_is_leased(self, state: LeaseState) -> None:
        host = fleet_host(FLEET_A, FLEET_B)
        host.leases[Tier.ORCHESTRATOR_FLEET] = held_lease(
            FLEET_A, tier=Tier.ORCHESTRATOR_FLEET, state=state, started_ts=host.now()
        )

        assert coverage_of(host) == [
            (FLEET_A, LivenessCoverage.LEASED),
            (FLEET_B, LivenessCoverage.PROBED),
        ]
        assert_read_only(host)

    def test_a_start_limit_hit_unit_is_start_limit_hit(self) -> None:
        host = fleet_host(FLEET_A, FLEET_B)
        restarts(host, FLEET_A, 0, "start-limit-hit")

        assert coverage_of(host) == [
            (FLEET_A, LivenessCoverage.START_LIMIT_HIT),
            (FLEET_B, LivenessCoverage.PROBED),
        ]
        assert_read_only(host)

    def test_a_unit_whose_reads_raise_is_unknown_with_one_warning(self) -> None:
        host = fleet_host(FLEET_A, FLEET_B)
        host.systemd.failing_units[FLEET_A] = RuntimeError("is-enabled broke")

        covered = coverage_of(host)

        assert covered == [
            (FLEET_A, LivenessCoverage.UNKNOWN),
            (FLEET_B, LivenessCoverage.PROBED),
        ]
        (line,) = host.lines
        assert line.startswith("WARNING:") and FLEET_A in line and "is-enabled broke" in line
        assert_read_only(host)

    def test_an_empty_enumeration_covers_nothing_with_one_warning_naming_the_glob(self) -> None:
        host = FakeHost()
        host.systemd.sockets = []

        assert coverage_of(host) == []
        (line,) = host.lines
        assert line.startswith("WARNING: ") and FLEET_GLOB in line
        assert "no installed socket" in line
        assert_read_only(host)

    def test_a_raising_enumeration_covers_nothing_with_one_warning_naming_the_error(self) -> None:
        host = fleet_host(FLEET_A)
        host.raising["installed_sockets"] = OSError("systemctl list-unit-files broke")

        assert coverage_of(host) == []
        (line,) = host.lines
        assert line.startswith("WARNING: ") and "list-unit-files broke" in line
        assert_read_only(host)


PARITY_SPEC = crash_loop_spec(revive_cap=ReviveCap(900))
PROBED_GATES = frozenset({Gate.PROBE, Gate.STREAK, Gate.REVIVE_CAP, Gate.REVIVE})
COVERAGE_OF_A_SKIP_AT = {
    Gate.CRASH_LOOP: LivenessCoverage.START_LIMIT_HIT,
    Gate.ENABLED: LivenessCoverage.DISABLED,
    Gate.STARTUP_GRACE: LivenessCoverage.IN_GRACE,
    Gate.LEASE: LivenessCoverage.LEASED,
}


def _disabled(host: FakeHost) -> None:
    host.systemd.enabled.discard(FLEET_A)


def _young(host: FakeHost) -> None:
    host.start_unit(FLEET_A, ago_secs=30)


def _leased(host: FakeHost) -> None:
    host.leases[Tier.ORCHESTRATOR_FLEET] = held_lease(
        FLEET_A, tier=Tier.ORCHESTRATOR_FLEET, started_ts=host.now()
    )


def _start_limit_hit(host: FakeHost) -> None:
    restarts(host, FLEET_A, 0, "start-limit-hit")


def _port_down(host: FakeHost) -> None:
    host.listening[FLEET_PORTS[FLEET_A]] = False


def _dead_behind_its_socket(host: FakeHost) -> None:
    host.systemd.props[FLEET_A]["ActiveState"] = "failed"


def _recently_revived(host: FakeHost) -> None:
    host.states[FLEET] = TierState(units={FLEET_A: UnitState(last_revive=host.now() - 60)})


PARITY_SCENARIOS = {
    "healthy": ((), Gate.PROBE),
    "disabled": ((_disabled,), Gate.ENABLED),
    "in-grace": ((_young,), Gate.STARTUP_GRACE),
    "leased": ((_leased,), Gate.LEASE),
    "start-limit-hit": ((_start_limit_hit,), Gate.CRASH_LOOP),
    "start-limit-hit-and-disabled": ((_start_limit_hit, _disabled), Gate.CRASH_LOOP),
    "leased-and-disabled": ((_leased, _disabled), Gate.ENABLED),
    "port-down": ((_port_down,), Gate.REVIVE),
    "dead-behind-its-socket": ((_dead_behind_its_socket,), Gate.REVIVE),
    "dead-and-capped": ((_port_down, _recently_revived), Gate.REVIVE_CAP),
}


class TestCoverageMatchesThePass:
    """liveness_coverage restates the pass's gate order; this is what fails when the two drift."""

    @pytest.mark.parametrize("scenario", list(PARITY_SCENARIOS))
    def test_coverage_names_the_gate_this_ticks_pass_stops_at(self, scenario: str) -> None:
        arrange, stopped_at = PARITY_SCENARIOS[scenario]
        host = fleet_host(FLEET_A)
        for step in arrange:
            step(host)

        (covered,) = liveness_coverage(PARITY_SPEC, host)
        (decision,) = liveness_pass(PARITY_SPEC, host)

        assert decision.gate is stopped_at, decision
        expected = (
            LivenessCoverage.PROBED
            if decision.gate in PROBED_GATES
            else COVERAGE_OF_A_SKIP_AT[decision.gate]
        )
        assert covered == UnitCoverage(FLEET_A, expected)


class TestIsolationAndRefusal:
    def test_an_exception_in_one_unit_is_an_error_and_the_next_unit_still_runs(self) -> None:
        spec = liveness_spec(units=("a.service", "b.service"))
        host = running_host("a.service", "b.service")
        host.systemd.failing_units["a.service"] = RuntimeError("show broke")

        first, second = liveness_pass(spec, host)

        assert first == UnitDecision(
            TIER, "a.service", UnitOutcome.ERROR, Gate.ENABLED, first.detail
        )
        assert "show broke" in first.detail
        assert second.unit == "b.service"
        assert second.kind is UnitOutcome.HEALTHY

    def test_a_raising_state_read_is_an_error_for_every_unit_and_acts_on_nothing(self) -> None:
        spec = liveness_spec(units=("a.service", "b.service"), streak=INSTANT)
        host = running_host("a.service", "b.service")
        host.raising["read_state"] = OverflowError("int too large to convert to float")
        wedge(host)

        decisions = liveness_pass(spec, host)

        assert [(d.unit, d.kind, d.gate) for d in decisions] == [
            ("a.service", UnitOutcome.ERROR, Gate.STATE),
            ("b.service", UnitOutcome.ERROR, Gate.STATE),
        ]
        assert host.mutating_calls == 0
        assert host.called("http_status") == []
        assert len(host.lines) == 2
        assert all("int too large" in line for line in host.lines)

    def test_a_raising_state_write_after_a_revive_is_a_failed_write(self) -> None:
        spec, host = liveness_spec(streak=INSTANT), running_host()
        host.raising["write_state"] = OSError("disk gone")
        wedge(host)

        decision = tick(spec, host)

        assert decision.kind is UnitOutcome.REVIVED
        assert any(line.startswith("WARNING:") and "disk gone" in line for line in host.lines)
        assert "revive cap" in host.lines[-1] and "unarmed" in host.lines[-1]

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

    def test_a_raising_revive_with_a_failed_state_write_still_says_the_cap_is_unarmed(
        self,
    ) -> None:
        spec, host = liveness_spec(streak=INSTANT), running_host()
        host.systemd.revive_result = OSError("fork failed")
        host.write_fails = True
        wedge(host)

        decision = tick(spec, host)

        assert decision.kind is UnitOutcome.ERROR and decision.gate is Gate.REVIVE
        assert "revive cap" in host.lines[-1] and "unarmed" in host.lines[-1]

    def test_a_capped_check_with_a_failed_state_write_says_nothing_about_the_cap(self) -> None:
        spec, host = liveness_spec(streak=INSTANT), running_host()
        wedge(host)
        tick(spec, host)
        host.write_fails = True

        decision = tick(spec, host)

        assert decision.kind is UnitOutcome.CAPPED
        assert not any("unarmed" in line for line in host.lines)

    def test_state_is_read_once_and_written_once_per_pass(self) -> None:
        spec = liveness_spec(units=("a.service", "b.service"))
        host = running_host("a.service", "b.service")
        wedge(host)

        liveness_pass(spec, host)

        assert len(host.called("read_state")) == 1
        assert len(host.called("write_state")) == 1


MIN_INTERVAL_SECS = 28800
HEAD_START_SECS = 1800
REDEPLOY_UNIT = "fm-staleness-redeploy.service"
REDEPLOY_ARGV = ("/bin/bash", "-c", "restart-fused-memory.sh --drain && stamp")
CLOCK_PATH = "/tmp/fm-deploy-clock.json"
OVERRUN_SENTINEL = "fused-memory-lease-overrun"


def staleness_spec() -> TierSpec:
    return TierSpec(
        name=TIER,
        units=StaticUnits((FM_UNIT,)),
        startup_grace_secs=120,
        state_file=SUPERVISION_STATE[TIER],
        lease_tier=Tier.FUSED_MEMORY,
        liveness=None,
        staleness=StalenessPolicy(
            start_property=StartProperty.ACTIVE_ENTER,
            watched_paths=WATCH_CLOSURE[Tier.FUSED_MEMORY],
            clock=FM_DEPLOY_CLOCK,
            min_interval_secs=MIN_INTERVAL_SECS,
            head_start_secs=HEAD_START_SECS,
            redeploy=Redeploy(REDEPLOY_UNIT, REDEPLOY_ARGV, {"FM_DEPLOY_CLOCK": CLOCK_PATH}),
            removal_waiver=None,
        ),
    )


def stale_host() -> FakeHost:
    """fused-memory started an hour ago; the newest watched commit landed after it and is past its grace."""
    host = FakeHost()
    host.start_unit(FM_UNIT, ago_secs=3600)
    host.commit_epoch = int(host.now()) - 2000
    return host


def active_enter(host: FakeHost) -> int:
    return int(host.systemd.props[FM_UNIT]["ActiveEnterTimestamp"].removeprefix("@"))


def stale_tick(spec: TierSpec, host: FakeHost) -> TierDecision:
    decision = staleness_pass(spec, host)
    host.advance(TICK_SECS)
    return decision


class TestStalenessGatesRow16:
    def test_a_stale_unit_is_delegated_once_with_the_clock_in_setenv(self) -> None:
        spec, host = staleness_spec(), stale_host()

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.DELEGATED
        assert decision.stale_units == (FM_UNIT,)
        assert host.systemd.registrations == [
            (REDEPLOY_UNIT, REDEPLOY_ARGV, {"FM_DEPLOY_CLOCK": CLOCK_PATH})
        ]
        assert host.called("newest_commit_epoch") == [(WATCH_CLOSURE[Tier.FUSED_MEMORY],)]

    def test_inside_the_min_interval_nothing_is_delegated(self) -> None:
        spec, host = staleness_spec(), stale_host()
        host.clocks[FM_DEPLOY_CLOCK] = host.now() - 100

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.MIN_INTERVAL
        assert host.systemd.registrations == []

    def test_inside_the_head_start_nothing_is_delegated(self) -> None:
        spec, host = staleness_spec(), stale_host()
        host.clocks[FM_DEPLOY_CLOCK] = host.now() - MIN_INTERVAL_SECS - 100

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.HEAD_START
        assert host.systemd.registrations == []

    def test_past_the_head_start_a_stale_unit_is_delegated(self) -> None:
        spec, host = staleness_spec(), stale_host()
        host.clocks[FM_DEPLOY_CLOCK] = host.now() - MIN_INTERVAL_SECS - HEAD_START_SECS

        assert staleness_pass(spec, host).kind is StalenessOutcome.DELEGATED

    def test_a_held_lease_defers_the_redeploy(self) -> None:
        spec, host = staleness_spec(), stale_host()
        host.leases[Tier.FUSED_MEMORY] = held_lease(started_ts=host.now() - 30)

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.LEASED
        assert host.systemd.registrations == []

    def test_another_tiers_held_lease_does_not_defer_the_redeploy(self) -> None:
        spec, host = staleness_spec(), stale_host()
        host.leases[Tier.ORCHESTRATOR_FLEET] = held_lease(
            tier=Tier.ORCHESTRATOR_FLEET, started_ts=host.now()
        )

        assert staleness_pass(spec, host).kind is StalenessOutcome.DELEGATED
        assert host.called("lease_reading") == [(Tier.FUSED_MEMORY,)] * 2

    def test_a_clock_stamped_mid_pass_is_caught_by_the_recheck(self) -> None:
        spec, host = staleness_spec(), stale_host()
        host.clocks[FM_DEPLOY_CLOCK] = Answers(None, host.now())

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.RECHECK_HELD
        assert decision.stale_units == (FM_UNIT,)
        assert host.systemd.registrations == []

    def test_a_lease_taken_mid_pass_is_caught_by_the_recheck(self) -> None:
        spec, host = staleness_spec(), stale_host()
        host.leases[Tier.FUSED_MEMORY] = Answers(NO_LEASE, held_lease(started_ts=host.now()))

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.RECHECK_HELD
        assert host.systemd.registrations == []

    def test_a_disabled_unit_is_not_redeployed(self) -> None:
        spec, host = staleness_spec(), stale_host()
        host.systemd.enabled.clear()

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.FRESH
        assert host.systemd.registrations == []

    def test_a_unit_inside_startup_grace_is_not_redeployed(self) -> None:
        spec, host = staleness_spec(), stale_host()
        stale_entry = host.systemd.props[FM_UNIT]["ActiveEnterTimestamp"]
        host.start_unit(FM_UNIT, ago_secs=30)
        host.systemd.props[FM_UNIT]["ActiveEnterTimestamp"] = stale_entry

        assert staleness_pass(spec, host).kind is StalenessOutcome.FRESH
        assert host.systemd.registrations == []

    def test_no_commit_over_the_watched_paths_is_silent(self) -> None:
        spec, host = staleness_spec(), stale_host()
        host.commit_epoch = None

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.NO_COMMIT
        assert host.lines == []
        assert host.systemd.registrations == []

    def test_a_commit_inside_the_commit_grace_holds_the_redeploy(self) -> None:
        spec, host = staleness_spec(), stale_host()
        host.commit_epoch = int(host.now()) - HEAD_START_SECS + 1

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.HEAD_START
        assert host.systemd.registrations == []

    def test_an_unreadable_start_property_is_not_redeployed(self) -> None:
        spec, host = staleness_spec(), stale_host()
        del host.systemd.props[FM_UNIT]["ActiveEnterTimestamp"]

        assert staleness_pass(spec, host).kind is StalenessOutcome.FRESH
        assert host.systemd.registrations == []

    def test_a_unit_started_after_the_commit_is_fresh_and_silent(self) -> None:
        spec, host = staleness_spec(), stale_host()
        host.commit_epoch = active_enter(host) - 1

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.FRESH
        assert host.lines == []
        assert host.called("write_state") == []

    def test_a_failed_registration_is_delegate_failed_with_one_line(self) -> None:
        spec, host = staleness_spec(), stale_host()
        host.systemd.registration = Registration.FAILED
        host.systemd.registration_detail = "rc=1, failure=None: Failed to start transient unit"

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.DELEGATE_FAILED
        (line,) = host.lines
        assert TIER in line and "Failed to start transient unit" in line

    def test_a_redeploy_already_in_flight_reads_as_no_failure(self) -> None:
        spec, host = staleness_spec(), stale_host()
        host.systemd.registration = Registration.ALREADY_RUNNING
        host.systemd.registration_detail = "Unit fm-staleness-redeploy.service already exists."

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.DELEGATED
        (line,) = host.lines
        assert "already in flight" in line
        assert "fail" not in line.lower()

    def test_an_exception_is_an_error_with_one_line(self) -> None:
        spec, host = staleness_spec(), stale_host()
        host.raising["newest_commit_epoch"] = RuntimeError("git exploded")

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.ERROR
        (line,) = host.lines
        assert TIER in line and "git exploded" in line
        assert host.systemd.registrations == []

    def test_a_raising_state_read_is_an_error_that_acts_on_nothing(self) -> None:
        spec, host = staleness_spec(), stale_host()
        host.raising["read_state"] = OverflowError("int too large to convert to float")

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.ERROR
        (line,) = host.lines
        assert TIER in line and f"gate {Gate.STATE}" in line and "int too large" in line
        assert host.mutating_calls == 0

    def test_staleness_never_revives(self) -> None:
        spec, host = staleness_spec(), stale_host()

        for _ in range(5):
            stale_tick(spec, host)

        assert host.systemd.registrations
        assert host.called("revive") == []


WATCHDOG_SERVICE = "orchestrator-watchdog.service"


class TestInstalledSocketsStaleness:
    def test_only_the_running_installed_services_are_walked(self) -> None:
        spec, host = fleet_staleness_spec(), fleet_stale_host(FLEET_A, FLEET_B)
        host.systemd.running.remove(FLEET_B)
        host.start_unit(WATCHDOG_SERVICE, ago_secs=3600)

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.DELEGATED
        assert decision.stale_units == (FLEET_A,)
        assert host.systemd.registrations == [(FLEET_REDEPLOY_UNIT, FLEET_REDEPLOY_ARGV, {})]
        assert host.called("running_units") == [("orchestrator-*.service",)]

    def test_a_raising_unit_is_journaled_once_and_the_others_still_delegate(self) -> None:
        spec, host = fleet_staleness_spec(), fleet_stale_host(FLEET_A, FLEET_B)
        host.systemd.failing_units[FLEET_A] = RuntimeError("systemctl show broke")

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.DELEGATED
        assert decision.stale_units == (FLEET_B,)
        assert len(host.systemd.registrations) == 1
        (line,) = [line for line in host.lines if FLEET_A in line]
        assert FLEET in line and f"gate {Gate.ENABLED}" in line
        assert "RuntimeError: systemctl show broke" in line

    def test_a_start_dated_after_the_monotonic_clock_reads_as_inside_startup_grace(self) -> None:
        spec, host = fleet_staleness_spec(), fleet_stale_host(FLEET_A)
        future = int((host.monotonic() + 600) * 1_000_000)
        host.systemd.props[FLEET_A]["ExecMainStartTimestampMonotonic"] = str(future)

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.FRESH
        assert host.systemd.registrations == []

    def test_a_socket_glob_must_end_in_dot_socket(self) -> None:
        with pytest.raises(ValueError, match=r"orchestrator-\*\.service"):
            InstalledSockets("orchestrator-*.service")

    def test_the_service_glob_is_the_socket_globs_service_twin(self) -> None:
        assert InstalledSockets(FLEET_GLOB).service_glob == "orchestrator-*.service"


REMOVAL_GRACE_SECS = 600
GONE_MODULE = "orchestrator/src/orchestrator/gone.py"
FLEET_WATCHED = WATCH_CLOSURE[Tier.ORCHESTRATOR_FLEET]


def waiver_spec() -> TierSpec:
    return fleet_staleness_spec(removal_waiver=RemovalWaiver(FLEET_WATCHED, REMOVAL_GRACE_SECS))


def removal(host: FakeHost, *paths: str, landed_ago: int = REMOVAL_GRACE_SECS) -> RemovalProbe:
    return RemovalProbe(ModuleRemovals(paths or (GONE_MODULE,), int(host.now()) - landed_ago))


def exec_main_start(host: FakeHost, unit: str) -> int:
    return int(host.systemd.props[unit]["ExecMainStartTimestamp"].removeprefix("@"))


def waiver_host() -> FakeHost:
    """A stale running installed unit, the min interval held, and a removal that landed one grace ago."""
    host = fleet_stale_host(FLEET_A)
    host.clocks[FLEET_DEPLOY_CLOCK] = host.now() - 100
    host.removals = removal(host)
    return host


class TestRemovalWaiver:
    def test_a_due_removal_crosses_a_held_min_interval(self) -> None:
        """The removal predates the clock stamp, as one landing mid-sweep does: a sweep stamps the clock as it finishes."""
        spec, host = waiver_spec(), waiver_host()

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.DELEGATED
        assert decision.waived is True
        assert len(host.systemd.registrations) == 1
        (line,) = host.lines
        assert GONE_MODULE in line
        probes = host.called("removed_modules_since")
        assert probes[0] == (exec_main_start(host, FLEET_A), FLEET_WATCHED)

    def test_a_due_removal_crosses_a_held_head_start(self) -> None:
        spec, host = waiver_spec(), waiver_host()
        host.clocks[FLEET_DEPLOY_CLOCK] = host.now() - FLEET_MIN_INTERVAL_SECS - 100

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.DELEGATED
        assert decision.waived is True
        assert host.called("removed_modules_since") == [
            (exec_main_start(host, FLEET_A), FLEET_WATCHED)
        ]

    @pytest.mark.parametrize(
        ("landed_ago", "expected"),
        [
            (REMOVAL_GRACE_SECS - 1, StalenessOutcome.MIN_INTERVAL),
            (REMOVAL_GRACE_SECS, StalenessOutcome.DELEGATED),
        ],
        ids=["inside-grace", "grace-elapsed"],
    )
    def test_the_removal_is_due_once_its_grace_has_elapsed(
        self, landed_ago: int, expected: StalenessOutcome
    ) -> None:
        spec, host = waiver_spec(), waiver_host()
        host.removals = removal(host, landed_ago=landed_ago)

        decision = staleness_pass(spec, host)

        assert decision.kind is expected
        assert len(host.systemd.registrations) == (expected is StalenessOutcome.DELEGATED)

    def test_open_clock_gates_never_probe_for_removals(self) -> None:
        spec, host = waiver_spec(), waiver_host()
        del host.clocks[FLEET_DEPLOY_CLOCK]

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.DELEGATED
        assert decision.waived is False
        assert host.called("removed_modules_since") == []

    def test_a_due_removal_also_crosses_the_commit_grace(self) -> None:
        spec, host = waiver_spec(), waiver_host()
        host.commit_epoch = int(host.now()) - 60

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.DELEGATED
        assert len(host.systemd.registrations) == 1

    def test_a_due_removal_never_crosses_a_live_lease(self) -> None:
        spec, host = waiver_spec(), waiver_host()
        host.leases[Tier.ORCHESTRATOR_FLEET] = held_lease(
            FLEET_A, tier=Tier.ORCHESTRATOR_FLEET, started_ts=host.now() - 60
        )

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.LEASED
        assert decision.waived is True
        assert host.systemd.registrations == []
        assert host.pages == []

    def test_a_due_removal_never_crosses_an_overrun_lease_and_the_overrun_pages(self) -> None:
        spec, host = waiver_spec(), waiver_host()
        host.leases[Tier.ORCHESTRATOR_FLEET] = held_lease(
            FLEET_A, tier=Tier.ORCHESTRATOR_FLEET, state=LeaseState.OVERRUN,
            started_ts=host.now() - 90000,
        )

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.LEASED
        assert [page.sentinel for page in host.pages] == [f"{FLEET}-lease-overrun"]
        assert host.systemd.registrations == []

    def test_the_anchor_is_the_oldest_enabled_running_units_start(self) -> None:
        spec, host = waiver_spec(), waiver_host()
        host.install_socket(FLEET_B, FLEET_PORTS[FLEET_B], enabled=False, ago_secs=7200)

        staleness_pass(spec, host)

        assert set(host.called("removed_modules_since")) == {
            (exec_main_start(host, FLEET_A), FLEET_WATCHED)
        }, "the pre-delegation re-check re-probes from the same anchor"

    @pytest.mark.parametrize("unreadable", ["disabled", "no-start", "stopped"])
    def test_no_enabled_running_unit_with_a_start_probes_nothing(self, unreadable: str) -> None:
        spec, host = waiver_spec(), waiver_host()
        if unreadable == "disabled":
            host.systemd.enabled.discard(FLEET_A)
        elif unreadable == "no-start":
            del host.systemd.props[FLEET_A]["ExecMainStartTimestamp"]
        else:
            host.systemd.running.remove(FLEET_A)

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.MIN_INTERVAL
        assert host.called("removed_modules_since") == []
        assert host.systemd.registrations == []

    def test_a_held_min_interval_at_the_recheck_is_crossed_while_the_removal_is_still_due(
        self,
    ) -> None:
        spec, host = waiver_spec(), waiver_host()
        host.clocks[FLEET_DEPLOY_CLOCK] = Answers(
            host.now() - FLEET_MIN_INTERVAL_SECS - 100, host.now()
        )

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.DELEGATED
        assert len(host.called("removed_modules_since")) == 2
        assert len(host.systemd.registrations) == 1

    def test_units_restarted_mid_pass_cancel_the_waivers_delegation(self) -> None:
        spec, host = waiver_spec(), waiver_host()
        host.removals = Answers(removal(host), RemovalProbe(None))

        decision = staleness_pass(spec, host)

        assert decision.kind is StalenessOutcome.RECHECK_HELD
        assert host.systemd.registrations == []
        assert "no longer finds the removal due" in decision.detail

    def test_a_failing_probe_warns_once_per_skip_log_interval_and_delegates_nothing(
        self,
    ) -> None:
        spec, host = waiver_spec(), waiver_host()
        host.clocks[FLEET_DEPLOY_CLOCK] = host.now()
        host.removals = RemovalProbe(None, ("git exploded",))

        for _ in range(2 * SKIP_LOG_INTERVAL_SECS // TICK_SECS):
            stale_tick(spec, host)

        warnings = [line for line in host.lines if line.startswith("WARNING:")]
        assert len(warnings) == 2
        assert all("git exploded" in line for line in warnings)
        assert host.systemd.registrations == []

    def test_more_than_five_removed_paths_name_the_first_five_and_count_the_rest(self) -> None:
        spec, host = waiver_spec(), waiver_host()
        paths = tuple(f"orchestrator/src/orchestrator/gone_{n}.py" for n in range(7))
        host.removals = removal(host, *paths)

        staleness_pass(spec, host)

        (line,) = host.lines
        assert all(path in line for path in paths[:5])
        assert paths[5] not in line and "(+2 more)" in line


class TestLeaseOverrunPage:
    def overrun_host(self) -> FakeHost:
        host = stale_host()
        host.leases[Tier.FUSED_MEMORY] = held_lease(
            FM_UNIT, state=LeaseState.OVERRUN, started_ts=host.now() - 9000
        )
        return host

    def test_an_overrun_lease_pages_once_and_records_it(self) -> None:
        spec, host = staleness_spec(), self.overrun_host()
        holder = held_lease(FM_UNIT, state=LeaseState.OVERRUN, started_ts=host.now() - 9000)

        decision = staleness_pass(spec, host)

        (page,) = host.pages
        assert page == Page(
            sentinel=OVERRUN_SENTINEL,
            severity="critical",
            category="infra_issue",
            agent_role="orchestrator-watchdog",
            summary=page.summary,
            detail=page.detail,
        )
        assert describe(holder.lease, now=host.now()) in page.detail
        assert host.states[TIER].last_page[OVERRUN_SENTINEL] == host.now()
        assert decision.kind is StalenessOutcome.LEASED
        assert host.systemd.registrations == []

    def test_ninety_one_minute_ticks_page_once_per_hour_and_never_delegate(self) -> None:
        spec, host = staleness_spec(), self.overrun_host()

        for _ in range(90):
            stale_tick(spec, host)

        assert [page.sentinel for page in host.pages] == [OVERRUN_SENTINEL] * 2
        assert host.systemd.registrations == []

    def test_the_page_is_filed_while_the_min_interval_still_holds(self) -> None:
        spec, host = staleness_spec(), self.overrun_host()
        host.clocks[FM_DEPLOY_CLOCK] = host.now()

        decisions = [stale_tick(spec, host) for _ in range(90)]

        assert len(host.pages) == 2
        assert {d.kind for d in decisions} == {StalenessOutcome.MIN_INTERVAL}
        assert host.systemd.registrations == []

    def test_a_failed_page_is_logged_and_retried_an_hour_later(self) -> None:
        spec, host = staleness_spec(), self.overrun_host()
        host.page_fails = True

        for _ in range(90):
            stale_tick(spec, host)

        assert len(host.pages) == 2
        not_filed = [line for line in host.lines if OVERRUN_SENTINEL in line]
        assert len(not_filed) == 2
        assert all("not filed" in line.lower() for line in not_filed)

    def test_a_failed_state_write_after_a_page_says_page_spacing_is_unarmed(self) -> None:
        spec, host = staleness_spec(), self.overrun_host()
        host.write_fails = True

        staleness_pass(spec, host)

        assert len(host.pages) == 1
        unarmed = host.lines[-1]
        assert TIER in unarmed and "page spacing" in unarmed and "unarmed" in unarmed
        assert SUPERVISION_STATE[TIER].relpath in unarmed

    def test_a_failed_state_write_without_a_page_says_nothing_about_page_spacing(self) -> None:
        spec, host = staleness_spec(), stale_host()
        host.clocks[FM_DEPLOY_CLOCK] = host.now()
        host.write_fails = True

        staleness_pass(spec, host)

        assert len(host.called("write_state")) == 1
        assert not any("unarmed" in line for line in host.lines)

    def test_a_live_lease_does_not_page(self) -> None:
        spec, host = staleness_spec(), stale_host()
        host.leases[Tier.FUSED_MEMORY] = held_lease(FM_UNIT, started_ts=host.now() - 60)

        staleness_pass(spec, host)

        assert host.pages == []


class TestStalenessJournalRow15b:
    def test_a_min_interval_hold_writes_at_most_one_line_per_skip_log_interval(self) -> None:
        spec, host = staleness_spec(), stale_host()
        host.clocks[FM_DEPLOY_CLOCK] = host.now()

        for _ in range(2 * SKIP_LOG_INTERVAL_SECS // TICK_SECS):
            stale_tick(spec, host)

        assert len(host.lines) == 2
        assert all(TIER in line and str(MIN_INTERVAL_SECS) in line for line in host.lines)

    def test_a_head_start_hold_writes_at_most_one_line_per_skip_log_interval(self) -> None:
        spec, host = staleness_spec(), stale_host()
        host.clocks[FM_DEPLOY_CLOCK] = host.now() - MIN_INTERVAL_SECS

        decisions = [stale_tick(spec, host) for _ in range(HEAD_START_SECS // TICK_SECS)]

        assert {d.kind for d in decisions} == {StalenessOutcome.HEAD_START}
        assert len(host.lines) == 1
        assert TIER in host.lines[0] and str(HEAD_START_SECS) in host.lines[0]

    def test_a_delegation_line_names_the_start_and_commit_epochs(self) -> None:
        spec, host = staleness_spec(), stale_host()

        staleness_pass(spec, host)

        (line,) = host.lines
        assert TIER in line and FM_UNIT in line and REDEPLOY_UNIT in line
        assert str(active_enter(host)) in line and str(host.commit_epoch) in line

    def test_a_recheck_hold_line_names_the_clock_age_and_interval(self) -> None:
        spec, host = staleness_spec(), stale_host()
        host.clocks[FM_DEPLOY_CLOCK] = Answers(None, host.now() - 5)

        staleness_pass(spec, host)

        (line,) = host.lines
        assert TIER in line and "5s" in line and str(MIN_INTERVAL_SECS) in line

    def test_a_lease_skip_writes_one_line_every_tick_naming_the_holder(self) -> None:
        spec, host = staleness_spec(), stale_host()
        host.leases[Tier.FUSED_MEMORY] = held_lease(pid=919, started_ts=host.now())

        for _ in range(3):
            stale_tick(spec, host)

        assert len(host.lines) == 3
        assert all(TIER in line and "pid 919" in line for line in host.lines)

    def test_the_state_is_read_once_and_written_once_when_changed(self) -> None:
        spec, host = staleness_spec(), stale_host()
        host.clocks[FM_DEPLOY_CLOCK] = host.now()

        staleness_pass(spec, host)

        assert len(host.called("read_state")) == 1
        assert len(host.called("write_state")) == 1


def supervised_spec() -> TierSpec:
    return dataclasses.replace(staleness_spec(), liveness=liveness_spec().liveness)


def report_of(specs: list[TierSpec], host: FakeHost) -> tuple[int, list[str]]:
    out = io.StringIO()
    rc = report(specs, host, out)
    return rc, out.getvalue().splitlines()


class TestReport:
    def test_a_healthy_fresh_unit_with_no_history_reads_none_and_unknown(self) -> None:
        host = stale_host()
        host.commit_epoch = active_enter(host) - 1

        rc, lines = report_of([supervised_spec()], host)

        assert rc == 0
        assert lines == [
            f"{TIER}: {FM_UNIT} liveness (port {PORT} + /alive): healthy | streak: none"
            " | LIVENESS-RESTART-AGE: unknown | DEPLOY-AGE: unknown | staleness: fresh"
        ]

    def test_the_line_shows_the_persisted_streak_ages_and_a_stale_verdict(self) -> None:
        host = stale_host()
        host.states[TIER] = TierState(
            units={FM_UNIT: UnitState(streak=2, streak_updated=host.now(), last_revive=host.now() - 5400)}
        )
        host.clocks[FM_DEPLOY_CLOCK] = host.now() - 7200
        wedge(host)

        rc, (line,) = report_of([supervised_spec()], host)

        assert rc == 1
        assert ": wedged |" in line
        assert "streak: 2/3" in line
        assert "LIVENESS-RESTART-AGE: 1.5h" in line
        assert "DEPLOY-AGE: 2.0h" in line
        assert line.endswith("staleness: stale")

    def test_a_down_port_reads_port_down(self) -> None:
        host = stale_host()
        host.listening[PORT] = False

        _rc, (line,) = report_of([supervised_spec()], host)

        assert ": port-down |" in line
        assert host.called("http_status") == []

    def test_report_makes_no_mutating_call_on_a_dead_stale_unit(self) -> None:
        host = stale_host()
        host.states[TIER] = TierState(units={FM_UNIT: UnitState(streak=2, streak_updated=host.now())})
        wedge(host)

        rc, _lines = report_of([supervised_spec()], host)

        assert rc == 1
        assert host.mutating_calls == 0
        assert host.systemd.revives == host.systemd.registrations == []

    def test_an_unknown_staleness_verdict_does_not_fail_the_report(self) -> None:
        host = stale_host()
        host.commit_epoch = None

        rc, (line,) = report_of([supervised_spec()], host)

        assert rc == 0
        assert line.endswith("staleness: unknown")

    @pytest.mark.parametrize(
        ("raising", "degraded"),
        [
            ("http_status", ": unknown |"),
            ("read_state", "streak: unknown | LIVENESS-RESTART-AGE: unknown"),
            ("read_clock", "DEPLOY-AGE: unknown"),
            ("newest_commit_epoch", "staleness: unknown"),
        ],
    )
    def test_a_raising_host_call_degrades_only_its_own_field(
        self, raising: str, degraded: str
    ) -> None:
        host = stale_host()
        host.states[TIER] = TierState(
            units={FM_UNIT: UnitState(streak=1, streak_updated=host.now(), last_revive=host.now() - 60)}
        )
        host.clocks[FM_DEPLOY_CLOCK] = host.now() - 3600
        host.raising[raising] = OSError(f"{raising} broke")

        _rc, (line,) = report_of([supervised_spec()], host)

        assert degraded in line
        fields = line.split(" | ")
        assert len(fields) == 5
        assert sum("unknown" in field for field in fields) == (2 if raising == "read_state" else 1)
        assert any(f"{raising} broke" in logged for logged in host.lines)

    def test_a_spec_without_liveness_prints_nothing(self) -> None:
        host = stale_host()

        rc, lines = report_of([staleness_spec()], host)

        assert lines == []
        assert rc == 0


OTHER_SERVICE = "orchestrator-other.service"


def view_host() -> FakeHost:
    """A stale A, a fresh B, an installed C that is not running, and a running unit with no socket."""
    host = fleet_stale_host(FLEET_A, FLEET_B, FLEET_C)
    host.start_unit(FLEET_B, ago_secs=1000)
    host.systemd.running.remove(FLEET_C)
    host.start_unit(OTHER_SERVICE, ago_secs=3600)
    return host


def view_of(spec: TierSpec, host: FakeHost) -> StalenessView:
    view = staleness_view(spec, host)
    assert view is not None
    assert host.mutating_calls == 0
    return view


class TestStalenessView:
    def test_rows_are_the_running_units_then_the_installed_ones_not_running(self) -> None:
        host = view_host()

        view = view_of(fleet_staleness_spec(), host)

        start = partial(exec_main_start, host)
        assert view.units == (
            UnitStaleness(FLEET_A, start(FLEET_A), RawStaleness.STALE, True),
            UnitStaleness(FLEET_B, start(FLEET_B), RawStaleness.FRESH, True),
            UnitStaleness(OTHER_SERVICE, start(OTHER_SERVICE), RawStaleness.STALE, False),
            UnitStaleness(FLEET_C, start(FLEET_C), RawStaleness.NOT_RUNNING, True),
        )

    def test_it_carries_the_newest_commit_and_the_deploy_clock(self) -> None:
        host = view_host()
        host.clocks[FLEET_DEPLOY_CLOCK] = host.now() - 7200

        view = view_of(fleet_staleness_spec(), host)

        assert view.newest_commit == host.commit_epoch
        assert view.last_deploy == host.now() - 7200
        assert host.called("newest_commit_epoch") == [(FLEET_WATCHED,)]
        assert host.called("read_clock") == [(FLEET_DEPLOY_CLOCK,)]

    def test_any_stale_counts_only_stale_rows(self) -> None:
        host = view_host()
        assert view_of(fleet_staleness_spec(), host).any_stale is True

        host.systemd.running.remove(FLEET_A)
        host.systemd.running.remove(OTHER_SERVICE)
        del host.systemd.props[FLEET_B]["ExecMainStartTimestamp"]
        view = view_of(fleet_staleness_spec(), host)

        assert {row.verdict for row in view.units} == {
            RawStaleness.NOT_RUNNING, RawStaleness.UNKNOWN
        }
        assert view.any_stale is False

    def test_no_newest_commit_reads_every_running_row_unknown(self) -> None:
        host = view_host()
        host.commit_epoch = None

        view = view_of(fleet_staleness_spec(), host)

        assert [row.verdict for row in view.units] == [
            RawStaleness.UNKNOWN, RawStaleness.UNKNOWN, RawStaleness.UNKNOWN,
            RawStaleness.NOT_RUNNING,
        ]
        assert view.any_stale is False

    def test_a_raising_show_reads_its_row_unknown_with_one_warning(self) -> None:
        host = view_host()
        host.systemd.failing_units[FLEET_A] = RuntimeError("show broke")

        view = view_of(fleet_staleness_spec(), host)

        assert view.units[0] == UnitStaleness(FLEET_A, None, RawStaleness.UNKNOWN, True)
        assert view.units[1].verdict is RawStaleness.FRESH
        (warning,) = host.lines
        assert warning.startswith("WARNING:") and FLEET_A in warning and "show broke" in warning

    def test_a_raising_clock_read_leaves_last_deploy_unknown_with_one_warning(self) -> None:
        host = view_host()
        host.raising["read_clock"] = OSError("clock broke")

        view = view_of(fleet_staleness_spec(), host)

        assert view.last_deploy is None
        assert len(view.units) == 4
        (warning,) = host.lines
        assert warning.startswith("WARNING:") and "clock broke" in warning

    @pytest.mark.parametrize("enumeration", ["installed_sockets", "running_units"])
    def test_a_raising_enumeration_lists_no_rows_with_one_warning(self, enumeration: str) -> None:
        host = view_host()
        host.raising[enumeration] = OSError("systemctl broke")

        view = view_of(fleet_staleness_spec(), host)

        assert view.units == ()
        (warning,) = host.lines
        assert warning.startswith("WARNING:") and "systemctl broke" in warning

    def test_each_enumeration_runs_once(self) -> None:
        host = view_host()

        view_of(fleet_staleness_spec(), host)

        assert host.called("installed_sockets") == [(FLEET_GLOB,)]
        assert host.called("running_units") == [("orchestrator-*.service",)]

    def test_a_spec_without_a_staleness_policy_has_no_view(self) -> None:
        assert staleness_view(fleet_liveness_spec(), view_host()) is None

    def test_a_static_unit_is_one_supervised_row_whether_or_not_it_runs(self) -> None:
        host = stale_host()
        host.systemd.running.clear()

        view = view_of(supervised_spec(), host)

        assert view.units == (
            UnitStaleness(FM_UNIT, active_enter(host), RawStaleness.STALE, True),
        )
        assert host.called("running_units") == []
