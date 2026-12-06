"""What a two-host drift check concludes from its legs (task 11000).

``conclude`` re-runs the failing leg once on its own host at the checked
commit before a divergence counts, and treats a leg that ended without a
verdict as no result. Every rule is symmetric in which host failed, so the
scenarios are parametrized over the failing leg.
"""

from __future__ import annotations

import pytest

from orchestrator.drift_conclusion import (
    DriftFinding,
    DriftLeg,
    DriftLegRun,
    DriftOutcome,
    conclude,
    divergence_escalation,
)
from orchestrator.verify import VerifyResult

SHA = 'abc123'
HOSTS = {DriftLeg.LOCAL: 'workstation', DriftLeg.REMOTE: 'laptop'}
WIRE_RUN_KEYS = {'leg', 'host', 'sha', 'passed', 'category', 'completed', 'incomplete_causes'}
FINDING_KEYS = {
    'merge_sha', 'local_runner', 'remote_runner', 'local', 'remote', 'rerun', 'tip_run', 'reason',
}


def _result(*, passed: bool, category: str = '', incomplete_causes: list[str] | None = None) -> VerifyResult:
    return VerifyResult(
        passed=passed,
        test_output='',
        lint_output='',
        type_output='',
        summary='',
        category=category,
        incomplete_causes=incomplete_causes,
    )


PASS = _result(passed=True, incomplete_causes=[])
FAIL = _result(passed=False, category='test_failure', incomplete_causes=[])
KILLED = _result(passed=False, category='infra_kill', incomplete_causes=['killed'])


def _other(leg: DriftLeg) -> DriftLeg:
    return DriftLeg.REMOTE if leg is DriftLeg.LOCAL else DriftLeg.LOCAL


def _run(leg: DriftLeg, result: VerifyResult, sha: str = SHA) -> DriftLegRun:
    return DriftLegRun.of(leg, HOSTS[leg], sha, result)


def _first_runs(results: dict[DriftLeg, VerifyResult]) -> tuple[DriftLegRun, DriftLegRun]:
    return _run(DriftLeg.LOCAL, results[DriftLeg.LOCAL]), _run(DriftLeg.REMOTE, results[DriftLeg.REMOTE])


class _ScriptedProbe:
    """A DivergenceProbe whose re-runs are scripted per (leg, sha) and recorded."""

    def __init__(
        self,
        reruns: dict[tuple[DriftLeg, str], VerifyResult | None] | None = None,
        *,
        tip: str | None = None,
    ) -> None:
        self._reruns = reruns or {}
        self._tip = tip
        self.rerun_calls: list[tuple[DriftLeg, str]] = []
        self.tip_calls: list[str] = []

    async def rerun(self, leg: DriftLeg, sha: str) -> VerifyResult | None:
        self.rerun_calls.append((leg, sha))
        return self._reruns[(leg, sha)]

    async def descendant_tip(self, sha: str) -> str | None:
        self.tip_calls.append(sha)
        return self._tip


async def _conclude_with_failing(
    failing: DriftLeg, first: VerifyResult, probe: _ScriptedProbe,
) -> DriftFinding:
    local, remote = _first_runs({failing: first, _other(failing): PASS})
    return await conclude(SHA, local, remote, probe=probe)


@pytest.mark.asyncio
@pytest.mark.parametrize('result', [PASS, FAIL], ids=['both_pass', 'both_fail'])
async def test_legs_that_agree_conclude_agreed_without_a_rerun(result):
    probe = _ScriptedProbe()
    local, remote = _first_runs({DriftLeg.LOCAL: result, DriftLeg.REMOTE: result})

    finding = await conclude(SHA, local, remote, probe=probe)

    assert finding.outcome is DriftOutcome.AGREED
    assert finding.rerun is None
    assert probe.rerun_calls == []
    assert probe.tip_calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize('failing', list(DriftLeg))
async def test_a_failing_leg_that_passes_its_same_commit_rerun_flaked(failing):
    probe = _ScriptedProbe({(failing, SHA): PASS})

    finding = await _conclude_with_failing(failing, FAIL, probe)

    assert finding.outcome is DriftOutcome.FLAKED
    assert finding.rerun == _run(failing, PASS)
    assert probe.rerun_calls == [(failing, SHA)]


@pytest.mark.asyncio
@pytest.mark.parametrize('failing', list(DriftLeg))
async def test_a_failing_leg_that_fails_its_rerun_again_diverged(failing):
    rerun = _result(passed=False, category='lint_error', incomplete_causes=[])
    probe = _ScriptedProbe({(failing, SHA): rerun})

    finding = await _conclude_with_failing(failing, FAIL, probe)

    assert finding.outcome is DriftOutcome.DIVERGED
    assert finding.failing == _run(failing, FAIL)
    assert (finding.local, finding.remote) == _first_runs({failing: FAIL, _other(failing): PASS})
    assert finding.rerun == _run(failing, rerun)
    assert probe.rerun_calls == [(failing, SHA)]


@pytest.mark.asyncio
@pytest.mark.parametrize('failing', list(DriftLeg))
@pytest.mark.parametrize(('rerun', 'reason'), [
    (None, 'rerun_unavailable'),
    (KILLED, 'rerun_incomplete'),
], ids=['host_not_had', 'rerun_killed'])
async def test_a_rerun_that_reaches_no_verdict_is_no_result(failing, rerun, reason):
    probe = _ScriptedProbe({(failing, SHA): rerun})

    finding = await _conclude_with_failing(failing, FAIL, probe)

    assert finding.outcome is DriftOutcome.NO_RESULT
    assert finding.reason == reason
    assert probe.tip_calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize('incomplete', list(DriftLeg))
@pytest.mark.parametrize('other', [PASS, FAIL], ids=['other_passes', 'other_fails'])
async def test_an_incomplete_first_leg_is_no_result_and_reruns_nothing(incomplete, other):
    probe = _ScriptedProbe()
    local, remote = _first_runs({incomplete: KILLED, _other(incomplete): other})

    finding = await conclude(SHA, local, remote, probe=probe)

    assert finding.outcome is DriftOutcome.NO_RESULT
    assert finding.reason == 'leg_incomplete'
    assert probe.rerun_calls == []
    assert probe.tip_calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize('failing', list(DriftLeg))
async def test_an_unrecorded_completion_counts_as_completed(failing):
    unrecorded = _result(passed=False, category='test_failure', incomplete_causes=None)
    probe = _ScriptedProbe({(failing, SHA): PASS})

    finding = await _conclude_with_failing(failing, unrecorded, probe)

    assert _run(failing, unrecorded).completed is True
    assert finding.outcome is DriftOutcome.FLAKED


def test_a_passing_run_completed_and_a_killed_run_did_not():
    assert _run(DriftLeg.LOCAL, PASS).completed is True
    assert _run(DriftLeg.LOCAL, FAIL).completed is True
    assert _run(DriftLeg.LOCAL, KILLED).completed is False


@pytest.mark.asyncio
@pytest.mark.parametrize('failing', list(DriftLeg))
async def test_event_data_carries_every_run_with_its_verdict_and_completion(failing):
    rerun = _result(passed=False, category='lint_error', incomplete_causes=[])
    probe = _ScriptedProbe({(failing, SHA): rerun})

    data = (await _conclude_with_failing(failing, FAIL, probe)).event_data()

    assert set(data) == FINDING_KEYS
    assert data['merge_sha'] == SHA
    assert (data['local_runner'], data['remote_runner']) == ('workstation', 'laptop')
    assert data['tip_run'] is None
    assert data['reason'] is None
    for key in ('local', 'remote', 'rerun'):
        assert set(data[key]) == WIRE_RUN_KEYS
    assert data['rerun'] == {
        'leg': str(failing),
        'host': HOSTS[failing],
        'sha': SHA,
        'passed': False,
        'category': 'lint_error',
        'completed': True,
        'incomplete_causes': [],
    }


@pytest.mark.asyncio
async def test_event_data_records_why_a_leg_reached_no_verdict():
    local, remote = _first_runs({DriftLeg.LOCAL: KILLED, DriftLeg.REMOTE: PASS})

    data = (await conclude(SHA, local, remote, probe=_ScriptedProbe())).event_data()

    assert set(data) == FINDING_KEYS
    assert data['reason'] == 'leg_incomplete'
    assert data['rerun'] is None
    assert data['local']['completed'] is False
    assert data['local']['incomplete_causes'] == ['killed']
    assert data['remote']['completed'] is True


TIP = 'tip-sha'
FAIL_AGAIN = _result(passed=False, category='test_failure', incomplete_causes=[])


@pytest.mark.asyncio
@pytest.mark.parametrize('failing', list(DriftLeg))
async def test_a_failing_leg_that_passes_the_descendant_main_tip_was_fixed_since(failing):
    probe = _ScriptedProbe({(failing, SHA): FAIL_AGAIN, (failing, TIP): PASS}, tip=TIP)

    finding = await _conclude_with_failing(failing, FAIL, probe)

    assert finding.outcome is DriftOutcome.FIXED_SINCE
    assert finding.rerun == _run(failing, FAIL_AGAIN)
    assert finding.tip_run == _run(failing, PASS, sha=TIP)
    assert probe.tip_calls == [SHA]
    assert probe.rerun_calls == [(failing, SHA), (failing, TIP)]


@pytest.mark.asyncio
@pytest.mark.parametrize('failing', list(DriftLeg))
@pytest.mark.parametrize('tip_result', [FAIL_AGAIN, KILLED], ids=['tip_fails', 'tip_incomplete'])
async def test_a_tip_run_that_does_not_pass_leaves_the_divergence_standing(failing, tip_result):
    probe = _ScriptedProbe({(failing, SHA): FAIL_AGAIN, (failing, TIP): tip_result}, tip=TIP)

    finding = await _conclude_with_failing(failing, FAIL, probe)

    assert finding.outcome is DriftOutcome.DIVERGED
    assert finding.rerun == _run(failing, FAIL_AGAIN)
    assert finding.tip_run == _run(failing, tip_result, sha=TIP)


@pytest.mark.asyncio
@pytest.mark.parametrize('failing', list(DriftLeg))
async def test_a_tip_run_that_cannot_get_its_host_leaves_the_divergence_standing(failing):
    probe = _ScriptedProbe({(failing, SHA): FAIL_AGAIN, (failing, TIP): None}, tip=TIP)

    finding = await _conclude_with_failing(failing, FAIL, probe)

    assert finding.outcome is DriftOutcome.DIVERGED
    assert finding.rerun == _run(failing, FAIL_AGAIN)
    assert finding.tip_run is None
    assert probe.rerun_calls == [(failing, SHA), (failing, TIP)]


@pytest.mark.asyncio
@pytest.mark.parametrize('failing', list(DriftLeg))
async def test_no_descendant_tip_means_no_tip_run(failing):
    probe = _ScriptedProbe({(failing, SHA): FAIL_AGAIN}, tip=None)

    finding = await _conclude_with_failing(failing, FAIL, probe)

    assert finding.outcome is DriftOutcome.DIVERGED
    assert finding.tip_run is None
    assert probe.tip_calls == [SHA]
    assert probe.rerun_calls == [(failing, SHA)]


@pytest.mark.asyncio
@pytest.mark.parametrize('failing', list(DriftLeg))
async def test_a_same_commit_pass_is_decided_before_main_tip_is_asked(failing):
    probe = _ScriptedProbe({(failing, SHA): PASS}, tip=TIP)

    finding = await _conclude_with_failing(failing, FAIL, probe)

    assert finding.outcome is DriftOutcome.FLAKED
    assert finding.tip_run is None
    assert probe.tip_calls == []


def _diverged(failing: DriftLeg, *, passing_category: str = '') -> DriftFinding:
    """A DIVERGED finding whose failing leg failed at the checked commit, its re-run and the tip."""
    passing = _result(passed=True, category=passing_category, incomplete_causes=[])
    local, remote = _first_runs({failing: FAIL, _other(failing): passing})
    return DriftFinding(
        DriftOutcome.DIVERGED,
        SHA,
        local,
        remote,
        rerun=_run(failing, _result(passed=False, category='lint_error', incomplete_causes=[])),
        tip_run=_run(failing, _result(passed=False, category='type_error', incomplete_causes=[]), sha=TIP),
    )


@pytest.mark.parametrize('failing', list(DriftLeg))
def test_the_divergence_escalation_names_the_host_that_failed_and_how(failing):
    esc = divergence_escalation(_diverged(failing), escalation_id='esc-__drift__-1')

    failing_host, passing_host = HOSTS[failing], HOSTS[_other(failing)]
    assert failing_host in esc.summary
    assert passing_host not in esc.summary
    assert esc.detail.index(failing_host) < esc.detail.index(passing_host)
    assert failing_host in esc.suggested_action
    for text in (esc.summary, esc.detail):
        assert 'test_failure' in text
        assert 'completed' in text


@pytest.mark.parametrize('failing', list(DriftLeg))
def test_the_divergence_escalation_detail_names_every_run(failing):
    finding = _diverged(failing)

    detail = divergence_escalation(finding, escalation_id='esc-__drift__-1').detail

    for run in (finding.local, finding.remote, finding.rerun, finding.tip_run):
        assert run is not None
        assert run.host in detail
        assert run.sha in detail
        assert str(run.passed) in detail
        assert run.category in detail


@pytest.mark.parametrize(('failing', 'names_parity'), [
    (DriftLeg.REMOTE, True),
    (DriftLeg.LOCAL, False),
])
def test_only_a_failing_remote_is_sent_to_re_prove_its_environment(failing, names_parity):
    action = divergence_escalation(_diverged(failing), escalation_id='esc-__drift__-1').suggested_action

    assert ('run_verdict_parity' in action) is names_parity
    assert 'clear_quarantine' not in action


@pytest.mark.parametrize('failing', list(DriftLeg))
def test_the_divergence_escalation_keeps_its_routing(failing):
    esc = divergence_escalation(_diverged(failing), escalation_id='esc-__drift__-1')

    assert esc.id == 'esc-__drift__-1'
    assert esc.task_id == '__drift__'
    assert esc.category == 'verify_drift_divergence'
    assert esc.level == 1
    assert esc.severity == 'blocking'
    assert esc.agent_role == 'orchestrator-drift-detector'


@pytest.mark.parametrize(('passing_category', 'footnoted'), [
    ('merge_flake_suppressed', True),
    ('', False),
], ids=['suppressed_green', 'clean_green'])
def test_the_flake_suppression_footnote_appears_only_for_a_suppressed_run(passing_category, footnoted):
    finding = _diverged(DriftLeg.LOCAL, passing_category=passing_category)

    detail = divergence_escalation(finding, escalation_id='esc-__drift__-1').detail

    assert ('apply_merge_flake_suppression' in detail) is footnoted
