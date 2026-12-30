"""Contract of scripts/timeout_headroom_selfcheck.py."""

from __future__ import annotations

import dataclasses
import gzip
import json
import math
import subprocess
import textwrap
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import timeout_headroom_selfcheck as selfcheck
from escalation.queue import EscalationQueue
from fake_git_cat_file import install_fake_cat_file
from shared.junit_cases import CaseOutcome, CaseTimingTable, JunitCase
from shared.testing_ceiling_anchors import (
    WHOLE_TREE_SCAN_TEST_TIMEOUT,
    CeilingAnchor,
    Population,
    PopulationKind,
    RetiredMeasurement,
    evidence_floor_secs,
    min_leg_budget_for_ceiling,
    registered_anchors,
    registered_retirements,
)
from shared.testing_timeout_headroom import UNDER_LOAD_HEADROOM_FACTOR
from shared.testing_timeout_markers import SiteKind, TimeoutSite
from verify_budget_census import Corpus, Record, RecordPath, sanitise_prefix
from verify_log_junits import JunitRun, TreeRef, TreeSource

# Sweeps every leg tree through timeout_headroom_selfcheck.leg_ceilings; carries the sweep ceiling by need (task 9396).
pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT), pytest.mark.medium]

_SPELLED = Population(PopulationKind.SPELLED_THROUGH, constant='BIG')
_ANCHOR = CeilingAnchor(
    anchor_id='big_family',
    ceiling_secs=800,
    measured_worst_secs=60.0,
    population=_SPELLED,
    provenance='shared/src/shared/testing_ceiling_anchors.py::BIG_MEASURED_WORST_SECS',
)
_BIG_SITE = TimeoutSite('<module>', SiteKind.MODULE_PYTESTMARK, None, 3, 'BIG', 'BIG')
_OTHER_SITE = TimeoutSite('<module>', SiteKind.MODULE_PYTESTMARK, None, 3, 'OTHER', 'OTHER')


def _run(task_id: str = '7011', infix: str = 'fused-memory', *, runner: str | None = None) -> JunitRun:
    name = (
        f'attempt-1.{infix}.junit-20261120T145849Z.xml.gz'
        if runner is None
        else f'attempt-1.remote-{runner}.{infix}.timings-20261120T145849Z.json'
    )
    return JunitRun(
        task_id=task_id,
        attempt=1,
        infix=infix,
        segment=None,
        stamp=datetime(2026, 11, 20, 14, 58, 49, tzinfo=UTC),
        path=Path(f'/archive/{task_id}/{name}'),
        tree=TreeRef('a' * 40, TreeSource.TIP),
        cases=(),
        rows_below_floor=0,
        runner=runner,
    )


def _observation(
    seconds: float,
    site: TimeoutSite | None = _BIG_SITE,
    *,
    name: str = 'test_slow',
    outcome: CaseOutcome = CaseOutcome.PASSED,
    run: JunitRun | None = None,
    leg: str = 'fused-memory',
) -> selfcheck.Observation:
    return selfcheck.Observation(
        run=run or _run(),
        case=JunitCase('tests.test_m.TestScan', name, seconds, outcome),
        closest=site,
        leg=leg,
    )


def _report(
    *observations: selfcheck.Observation, retirements: tuple[RetiredMeasurement, ...] = ()
) -> selfcheck.AnchorReport:
    (report,) = selfcheck.judge_anchors((_ANCHOR,), observations, retirements)
    return report


# ---------------------------------------------------------------------------
# judge_anchors
# ---------------------------------------------------------------------------


def test_an_anchor_breaches_when_its_worst_member_exceeds_the_admissible_worst() -> None:
    report = _report(_observation(10.0), _observation(150.0, name='test_worst'))

    assert report.finding is not None
    assert report.finding.kind is selfcheck.FindingKind.PER_TEST_HEADROOM
    assert report.worst is not None
    assert report.worst.seconds == 150.0


def test_a_member_exactly_at_the_admissible_worst_does_not_breach() -> None:
    report = _report(_observation(_ANCHOR.admissible_worst_secs))

    assert report.finding is None
    assert report.members == 1


def test_non_members_are_ignored() -> None:
    report = _report(_observation(500.0, _OTHER_SITE), _observation(500.0, None), _observation(20.0))

    assert report.finding is None
    assert report.members == 1
    assert report.worst is not None
    assert report.worst.seconds == 20.0


def test_censored_members_are_excluded_from_the_worst_and_listed() -> None:
    report = _report(
        _observation(0.026, name='test_crashed', outcome=CaseOutcome.CENSORED),
        _observation(30.0),
    )

    assert report.finding is None
    assert report.worst is not None
    assert report.worst.seconds == 30.0
    assert [row.test_id for row in report.censored] == ['tests.test_m.TestScan::test_crashed']


def test_timed_out_members_are_excluded_from_the_worst_and_listed() -> None:
    """A hung test's junit time is where pytest-timeout killed it, not how long the test takes."""
    report = _report(
        _observation(452.169, name='test_hung', outcome=CaseOutcome.TIMED_OUT),
        _observation(30.0, outcome=CaseOutcome.FAILED),
    )

    assert report.finding is None
    assert report.members == 1
    assert report.worst is not None
    assert (report.worst.seconds, report.worst.outcome) == (30.0, CaseOutcome.FAILED)
    assert [(row.test_id, row.outcome) for row in report.timed_out] == [
        ('tests.test_m.TestScan::test_hung', CaseOutcome.TIMED_OUT)
    ]
    assert report.record()['timed_out'][0]['outcome'] == 'timed_out'


_RETIRED_BEFORE = datetime(2026, 11, 21, tzinfo=UTC)
_TEST_M_RETIRED = RetiredMeasurement('fused-memory', 'tests.test_m', _RETIRED_BEFORE, 'task 1')


def test_a_retired_member_is_listed_never_judged() -> None:
    report = _report(
        _observation(550.75, name='test_replaced'), _observation(30.0, leg='shared'), retirements=(_TEST_M_RETIRED,)
    )

    assert [row.test_id for row in report.retired] == ['tests.test_m.TestScan::test_replaced']
    assert report.finding is None
    assert report.members == 1
    assert report.worst is not None
    assert report.worst.seconds == 30.0
    assert [row.seconds for row in report.worst_by_runner] == [30.0]
    assert [row['test_id'] for row in report.record()['retired']] == ['tests.test_m.TestScan::test_replaced']


@pytest.mark.parametrize(
    'observation',
    [
        pytest.param(_observation(550.75, leg='shared'), id='another-leg'),
        pytest.param(
            _observation(550.75, run=dataclasses.replace(_run(), stamp=_RETIRED_BEFORE)), id='stamped-at-the-cutoff'
        ),
    ],
)
def test_a_breaching_row_no_retirement_covers_is_still_judged(observation: selfcheck.Observation) -> None:
    report = _report(observation, retirements=(_TEST_M_RETIRED,))

    assert report.retired == ()
    assert report.finding is not None
    assert report.members == 1


# ---------------------------------------------------------------------------
# RetiredLegRuns
# ---------------------------------------------------------------------------

_CUTOFF = datetime(2026, 12, 14, 23, 11, 58, tzinfo=UTC)
_ONE_SECOND = timedelta(seconds=1)


def _leg_retirement(**overrides: object) -> selfcheck.RetiredLegRuns:
    return dataclasses.replace(selfcheck.RetiredLegRuns('tests/scripts', _CUTOFF, 'task 1'), **overrides)


def test_a_leg_retirement_covers_its_legs_runs_started_before_the_cutoff() -> None:
    assert _leg_retirement().covers('tests_scripts', _CUTOFF - _ONE_SECOND)


@pytest.mark.parametrize(
    ('infix', 'started_at'),
    [
        pytest.param('tests_scripts', _CUTOFF, id='started-at-the-cutoff'),
        pytest.param('tests_scripts', _CUTOFF + _ONE_SECOND, id='started-after-the-cutoff'),
        pytest.param('shared', _CUTOFF - _ONE_SECOND, id='another-leg'),
        pytest.param('tests_scripts', None, id='unknown-start'),
    ],
)
def test_a_leg_retirement_covers_no_run_outside_its_leg_or_window(infix: str, started_at: datetime | None) -> None:
    assert not _leg_retirement().covers(infix, started_at)


@pytest.mark.parametrize(
    ('field_name', 'value'),
    [
        pytest.param('before', datetime(2026, 12, 14, 23, 11, 58), id='naive-before'),
        pytest.param('leg', '', id='empty-leg'),
        pytest.param('replaced_by', '', id='empty-replaced-by'),
    ],
)
def test_a_malformed_leg_retirement_is_refused_naming_the_field_and_value(field_name: str, value: object) -> None:
    with pytest.raises(ValueError) as raised:
        _leg_retirement(**{field_name: value})

    assert f'{field_name}={value!r}' in str(raised.value)


def test_an_anchor_with_no_members_reports_no_worst() -> None:
    report = _report(_observation(500.0, _OTHER_SITE))

    assert (report.members, report.worst, report.finding) == (0, None, None)


def test_a_per_test_finding_carries_the_anchor_and_the_worst_row() -> None:
    worst = _observation(550.75, name='test_worker_id_survives', run=_run('7011'))
    report = _report(_observation(10.0), worst)

    assert report.finding is not None
    evidence = report.finding.record()['evidence']
    assert evidence == {
        'anchor_id': 'big_family',
        'ceiling_secs': 800,
        'headroom_factor': UNDER_LOAD_HEADROOM_FACTOR,
        'recorded_worst_secs': 60.0,
        'recorded_worst_home': _ANCHOR.provenance,
        'observed_worst_secs': 550.75,
        'required_ceiling_secs': 4440,
        'worst_row': {
            'seconds': 550.75,
            'outcome': 'passed',
            'task_id': '7011',
            'attempt': 1,
            'leg': 'fused-memory',
            'test_id': 'tests.test_m.TestScan::test_worker_id_survives',
            'junit_path': '/archive/7011/attempt-1.fused-memory.junit-20261120T145849Z.xml.gz',
            'tree_sha': 'a' * 40,
            'tree_source': 'tip',
            'runner': None,
        },
    }
    assert (report.finding.subject, report.finding.bound, report.finding.required) == ('big_family', 800, 4440)


def test_each_runner_reports_its_own_worst_and_the_finding_judges_the_overall_worst() -> None:
    laptop = _observation(300.0, name='test_on_the_laptop', run=_run(runner='laptop'))
    report = _report(
        _observation(100.0, name='test_here'),
        laptop,
        _observation(20.0, name='test_quick_on_the_laptop', run=_run(runner='laptop')),
        _observation(150.0, name='test_on_the_desktop', run=_run(runner='desktop')),
    )

    assert report.worst == selfcheck.WorstRow.of(laptop)
    assert report.worst is not None
    assert report.worst.runner == 'laptop'
    assert report.finding is not None
    assert report.finding.record()['evidence']['observed_worst_secs'] == 300.0
    assert [(row.runner, row.seconds) for row in report.worst_by_runner] == [
        (None, 100.0),
        ('desktop', 150.0),
        ('laptop', 300.0),
    ]
    assert [row['runner'] for row in report.record()['worst_by_runner']] == [None, 'desktop', 'laptop']


def test_a_runners_censored_or_timed_out_rows_are_listed_never_its_worst() -> None:
    report = _report(
        _observation(30.0),
        _observation(900.0, name='test_hung', outcome=CaseOutcome.TIMED_OUT, run=_run(runner='laptop')),
        _observation(0.02, name='test_crashed', outcome=CaseOutcome.CENSORED, run=_run(runner='laptop')),
    )

    assert [(row.runner, row.seconds) for row in report.worst_by_runner] == [(None, 30.0)]
    assert [row.runner for row in report.timed_out] == ['laptop']
    assert [row.runner for row in report.censored] == ['laptop']


# ---------------------------------------------------------------------------
# green_leg_runs
# ---------------------------------------------------------------------------


def _command(
    label: str,
    duration: object,
    *,
    rc: object = 0,
    timed_out: object = False,
    cmd: str = 'pytest',
    started_at: str | None = None,
) -> dict:
    command = {'label': label, 'cmd': cmd, 'rc': rc, 'timed_out': timed_out, 'duration_secs': duration}
    if started_at is not None:
        command['started_at'] = started_at
    return command


def _worst(runs: Mapping[str, selfcheck.LegRuns], infix: str) -> selfcheck.GreenRun:
    worst = runs[infix].worst
    assert worst is not None
    return worst


def _record(
    infix: str, *commands: dict, task_id: str = '9000', role: str | None = 'merge', runner: str | None = None,
) -> Record:
    qualifier = '' if runner is None else f'.remote-{runner}'
    where = RecordPath(
        path=Path(f'/archive/{task_id}/attempt-1{qualifier}.{infix}.summary-20261120T145849Z.json'),
        task_id=task_id,
        attempt=1,
        module_prefix=infix,
        runner=runner,
        role=None,
        corpus='archive',
        archived_at='20261120T145849Z',
    )
    payload: dict = {'commands': list(commands)}
    if role is not None:
        payload['role'] = role
    return Record(where=where, payload=payload)


def test_the_worst_green_leg_is_the_longest_passing_untimed_out_test_command() -> None:
    corpus = Corpus(
        records=(
            _record('shared', _command('test', 300.0), _command('type', 900.0), task_id='1'),
            _record('shared', _command('test', 655.5, cmd='pytest tests/test_a.py'), task_id='2', role='task'),
            _record('shared', _command('test', 990.0, rc=1), task_id='3'),
            _record('shared', _command('test', 995.0, timed_out=True), task_id='4'),
            _record('shared', _command('test', True), _command('test', float('nan')), task_id='5'),
            _record('shared', _command('test', 999.0, rc=False), task_id='6'),
            _record('orchestrator', _command('test', 2000.0), task_id='7'),
        ),
        skipped=(),
    )

    runs = selfcheck.green_leg_runs(corpus, ['shared', 'tests_scripts'], ())

    assert set(runs) == {'shared'}
    worst = _worst(runs, 'shared')
    assert (worst.seconds, worst.task_id, worst.cmd) == (
        655.5,
        '2',
        'pytest tests/test_a.py',
    )
    assert worst.role == 'task'


@pytest.mark.parametrize(
    ('local_secs', 'laptop_secs', 'expected'),
    [(300.0, 900.0, (900.0, 'laptop')), (900.0, 300.0, (900.0, None))],
    ids=['remote-worst', 'local-worst'],
)
def test_the_worst_green_leg_names_the_runner_that_ran_it(
    local_secs: float, laptop_secs: float, expected: tuple[float, str | None],
) -> None:
    corpus = Corpus(
        records=(
            _record('orchestrator', _command('test', local_secs), task_id='1', role='task'),
            _record('orchestrator', _command('test', laptop_secs), task_id='2', role='task', runner='laptop'),
        ),
        skipped=(),
    )

    worst = _worst(selfcheck.green_leg_runs(corpus, ['orchestrator'], ()), 'orchestrator')

    assert (worst.seconds, worst.runner) == expected


_BEFORE_THE_CUTOFF = '2026-12-05T22:29:00+00:00'
_AFTER_THE_CUTOFF = '2026-12-18T20:04:00+00:00'
_ORCHESTRATOR_RETIRED = selfcheck.RetiredLegRuns('orchestrator', _CUTOFF, 'task 1')


def _orchestrator_runs(*commands: dict) -> selfcheck.LegRuns:
    corpus = Corpus(
        records=tuple(
            _record('orchestrator', command, task_id=str(index), role='task') for index, command in enumerate(commands)
        ),
        skipped=(),
    )
    return selfcheck.green_leg_runs(corpus, ['orchestrator'], (_ORCHESTRATOR_RETIRED,))['orchestrator']


def test_a_green_run_a_leg_retirement_covers_is_counted_retired_and_never_the_worst() -> None:
    runs = _orchestrator_runs(
        _command('test', 6535.26, started_at=_BEFORE_THE_CUTOFF),
        _command('test', 4203.15, started_at=_AFTER_THE_CUTOFF),
        _command('test', 300.0, started_at=_AFTER_THE_CUTOFF),
    )

    assert runs.worst is not None
    assert runs.worst.seconds == 4203.15
    assert (runs.judged, runs.retired) == (2, 1)
    assert runs.retired_by == (_ORCHESTRATOR_RETIRED,)


def test_a_green_run_with_no_readable_start_is_judged_not_retired() -> None:
    runs = _orchestrator_runs(
        _command('test', 6535.26),
        _command('test', 6000.0, started_at='not-a-time'),
    )

    assert runs.worst is not None
    assert runs.worst.seconds == 6535.26
    assert (runs.judged, runs.retired) == (2, 0)
    assert runs.retired_by == ()


def test_a_leg_whose_every_green_run_is_retired_has_no_worst_and_counts_them() -> None:
    runs = _orchestrator_runs(
        _command('test', 6535.26, started_at=_BEFORE_THE_CUTOFF),
        _command('test', 4282.38, started_at=_BEFORE_THE_CUTOFF),
    )

    assert runs.worst is None
    assert (runs.judged, runs.retired) == (0, 2)


def test_a_red_or_timed_out_run_is_neither_judged_nor_retired() -> None:
    runs = _orchestrator_runs(
        _command('test', 6535.26, rc=1, started_at=_BEFORE_THE_CUTOFF),
        _command('test', 7200.0, timed_out=True, started_at=_BEFORE_THE_CUTOFF),
        _command('test', 300.0, started_at=_AFTER_THE_CUTOFF),
    )

    assert (runs.judged, runs.retired) == (1, 0)


# ---------------------------------------------------------------------------
# judge_legs
# ---------------------------------------------------------------------------


def _green(infix: str, seconds: float) -> selfcheck.GreenRun:
    return selfcheck.GreenRun(
        infix=infix,
        seconds=seconds,
        task_id='9000',
        attempt=1,
        summary_path=f'/archive/9000/attempt-1.{infix}.summary-20261120T145849Z.json',
        cmd='pytest',
        role='merge',
        runner=None,
    )


def _ceiling(anchor_id: str, ceiling_secs: float) -> CeilingAnchor:
    return CeilingAnchor(
        anchor_id=anchor_id,
        ceiling_secs=ceiling_secs,
        measured_worst_secs=100.0,
        population=Population(PopulationKind.SPELLED_THROUGH, constant=f'{anchor_id.upper()}_TIMEOUT'),
        provenance=f'pkg/tests/test_x.py::{anchor_id.upper()}',
    )


_SWEEP = _ceiling('sweep', 1200)
_LONGER = _ceiling('longer', 1440)


def _runs(worst: selfcheck.GreenRun | None, *, judged: int = 1, retired: int = 0) -> selfcheck.LegRuns:
    return selfcheck.LegRuns(judged=judged, retired=retired, worst=worst)


def _legs(
    budgets: dict[str, int],
    ceilings: dict[str, CeilingAnchor | None],
    runs: Mapping[str, selfcheck.LegRuns],
) -> dict[str, selfcheck.LegReport]:
    return {report.prefix: report for report in selfcheck.judge_legs(budgets, ceilings, runs)}


def test_a_leg_breaches_iff_its_budget_is_below_the_floor_of_its_worst_and_held_ceiling() -> None:
    floor = min_leg_budget_for_ceiling(655.5, _LONGER.ceiling_secs)
    reports = _legs(
        {'shared': floor - 100, 'escalation': floor},
        {'shared': _LONGER, 'escalation': _LONGER},
        {'shared': _runs(_green('shared', 655.5)), 'escalation': _runs(_green('escalation', 655.5))},
    )

    assert reports['shared'].status is selfcheck.LegStatus.BREACH
    assert reports['shared'].finding is not None
    assert reports['shared'].required_budget_secs == floor
    assert reports['shared'].held_ceiling == _LONGER
    assert reports['escalation'].status is selfcheck.LegStatus.OK
    assert reports['escalation'].finding is None


def test_a_leg_holding_no_anchored_ceiling_is_never_judged() -> None:
    reports = _legs(
        {'cockpit': 10, 'sampler': 10},
        {'cockpit': None},
        {'cockpit': _runs(_green('cockpit', 5000.0)), 'sampler': _runs(_green('sampler', 5000.0))},
    )

    for prefix in ('cockpit', 'sampler'):
        assert reports[prefix].status is selfcheck.LegStatus.NO_ANCHORED_CEILING
        assert (reports[prefix].held_ceiling, reports[prefix].finding) == (None, None)


def test_a_judged_leg_with_no_green_run_is_reported_no_run_never_zero() -> None:
    reports = _legs({'tests/scripts': 100}, {'tests/scripts': _SWEEP}, {})

    report = reports['tests/scripts']
    assert report.status is selfcheck.LegStatus.NO_RUN
    assert (report.worst_run, report.required_budget_secs, report.finding) == (None, None, None)


def test_a_leg_is_matched_to_its_runs_through_the_sanitised_infix() -> None:
    reports = _legs({'tests/scripts': 100}, {'tests/scripts': _SWEEP}, {'tests_scripts': _runs(_green('tests_scripts', 300.0))})

    assert reports['tests/scripts'].status is selfcheck.LegStatus.BREACH


def test_a_leg_finding_cites_the_recorded_figure_without_reading_it() -> None:
    reports = _legs({'shared': 100}, {'shared': _LONGER}, {'shared': _runs(_green('shared', 655.5))})

    finding = reports['shared'].finding
    assert finding is not None
    record = finding.record()
    assert record['kind'] == 'leg_budget'
    assert record['subject'] == 'shared'
    assert record['evidence']['recorded_worst_home'] == (
        'tests/scripts/test_module_verify_budgets.py::MEASURED_MODULE_SUITE_WORST_SECS'
    )
    assert record['evidence']['observed_worst_green_secs'] == 655.5
    assert record['evidence']['required_budget_secs'] == min_leg_budget_for_ceiling(655.5, _LONGER.ceiling_secs)
    assert (record['evidence']['held_anchor_id'], record['evidence']['held_ceiling_secs']) == ('longer', 1440)


def test_a_leg_report_carries_its_judged_and_retired_run_counts() -> None:
    reports = _legs({'shared': 10_000}, {'shared': _LONGER}, {'shared': _runs(_green('shared', 655.5), judged=7, retired=3)})

    report = reports['shared']
    assert (report.judged_runs, report.retired_runs) == (7, 3)
    assert (report.record()['judged_runs'], report.record()['retired_runs']) == (7, 3)


def test_a_leg_whose_every_green_run_is_retired_is_reported_no_run_never_ok() -> None:
    reports = _legs({'orchestrator': 10_000}, {'orchestrator': _SWEEP}, {'orchestrator': selfcheck.LegRuns(0, 3, None)})

    report = reports['orchestrator']
    assert report.status is selfcheck.LegStatus.NO_RUN
    assert report.finding is None
    assert report.retired_runs == 3


def test_a_leg_report_records_the_cut_and_citation_of_each_retirement_that_covered_its_runs() -> None:
    runs = selfcheck.LegRuns(1, 3, _green('orchestrator', 300.0), (_ORCHESTRATOR_RETIRED,))

    report = _legs({'orchestrator': 10_000}, {'orchestrator': _SWEEP}, {'orchestrator': runs})['orchestrator']

    assert report.record()['retired_by'] == [
        {'leg': 'orchestrator', 'before': _CUTOFF.isoformat(), 'replaced_by': 'task 1'}
    ]


# ---------------------------------------------------------------------------
# Finding
# ---------------------------------------------------------------------------


def _any_findings() -> list[selfcheck.Finding]:
    anchor_finding = _report(_observation(550.75)).finding
    leg_finding = _legs({'shared': 100}, {'shared': _LONGER}, {'shared': _runs(_green('shared', 655.5))})['shared'].finding
    assert anchor_finding is not None
    assert leg_finding is not None
    return [anchor_finding, leg_finding]


@pytest.mark.parametrize('index', [0, 1])
def test_every_finding_record_round_trips_through_json(index: int) -> None:
    record = _any_findings()[index].record()

    assert json.loads(json.dumps(record)) == record
    assert record['slot'] == _any_findings()[index].slot()


def test_the_slot_is_equal_for_equal_kind_subject_and_bound_whatever_the_required_value() -> None:
    first = _report(_observation(550.75, name='test_one')).finding
    better = _report(_observation(300.0, name='test_two', run=_run('8000'))).finding
    worse = _report(_observation(700.0)).finding
    assert first is not None
    assert better is not None
    assert worse is not None

    assert len({first.required, better.required, worse.required}) == 3
    assert first.slot() == better.slot() == worse.slot()


def test_the_slot_changes_when_the_bound_changes() -> None:
    resized = CeilingAnchor(
        anchor_id=_ANCHOR.anchor_id,
        ceiling_secs=1200,
        measured_worst_secs=_ANCHOR.measured_worst_secs,
        population=_SPELLED,
        provenance=_ANCHOR.provenance,
    )
    before = _report(_observation(550.75)).finding
    (after_report,) = selfcheck.judge_anchors((resized,), (_observation(550.75),), ())
    assert before is not None
    assert after_report.finding is not None

    assert before.slot() != after_report.finding.slot()
    assert before.slot().startswith('timeout-headroom:per_test_headroom:big_family:')


def test_a_finding_whose_slot_is_not_one_file_name_component_is_refused_at_construction() -> None:
    spans_directories = CeilingAnchor(
        anchor_id='a/b',
        ceiling_secs=_ANCHOR.ceiling_secs,
        measured_worst_secs=_ANCHOR.measured_worst_secs,
        population=_SPELLED,
        provenance=_ANCHOR.provenance,
    )

    with pytest.raises(ValueError, match='one file-name component') as refused:
        selfcheck.judge_anchors((spans_directories,), (_observation(550.75),), ())

    assert 'timeout-headroom:per_test_headroom:a/b:' in str(refused.value)


# ---------------------------------------------------------------------------
# run -- over a tmp project: a git repo holding its own verify archive.
# ---------------------------------------------------------------------------

_NOW = datetime(2026, 11, 22, 1, 30, tzinfo=UTC)
# Scan durations judged by the real whole_tree_scan anchor, so a re-anchor moves them with it.
_SWEEP_ADMISSIBLE_SECS = next(
    anchor for anchor in registered_anchors() if anchor.anchor_id == 'whole_tree_scan'
).admissible_worst_secs
_BREACHING_SCAN_SECS = _SWEEP_ADMISSIBLE_SECS + 50
_WORSE_SCAN_SECS = _SWEEP_ADMISSIBLE_SECS + 150
_BETTER_SCAN_SECS = _SWEEP_ADMISSIBLE_SECS + 10
_CLEAN_SCAN_SECS = 20.0
# The self-check keeps no row below the real anchors' evidence floor, so a row a
# test needs kept is placed above it, and a re-anchor moves it with the floor.
_READ_FLOOR_SECS = evidence_floor_secs(registered_anchors())
_KEPT_LOCAL_SECS = float(math.ceil(_READ_FLOOR_SECS) + 10)
_COARSER_REMOTE_FLOOR_SECS = _READ_FLOOR_SECS + 50
_FAMILY_MODULE = """
    import pytest
    from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

    pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT)]

    def test_scan() -> None:
        pass
    """


def _git(root: Path, *args: str) -> str:
    return subprocess.run(
        ['git', '-C', str(root), '-c', 'user.name=t', '-c', 'user.email=t@t', '-c', 'commit.gpgsign=false', *args],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def _project(
    tmp_path: Path,
    *,
    scan_seconds: float,
    remote: bool = False,
    remote_floor_secs: float | None = None,
    leg: str = 'pkg',
    leg_budget_secs: int = 900,
) -> Path:
    """A project whose one family member, in leg *leg*, ran for *scan_seconds*, in a local junit or, *remote*, a laptop's timings table."""
    root = tmp_path / 'project'
    (root / leg / 'tests').mkdir(parents=True)
    (root / leg / 'tests' / 'test_m.py').write_text(textwrap.dedent(_FAMILY_MODULE), encoding='utf-8')
    (root / leg / 'orchestrator.yaml').write_text(
        f'test_command: "pytest {leg}/tests"\nverify_command_timeout_secs: {leg_budget_secs}\n', encoding='utf-8'
    )
    (root / 'dark-factory-orchestrator.yaml').write_text(f'project_root: {root}\n', encoding='utf-8')
    _git(root, 'init', '-q')
    _git(root, 'add', '-A')
    _git(root, 'commit', '-q', '--no-verify', '-m', 'family member')
    tip = _git(root, 'rev-parse', 'HEAD')
    task_dir = root / 'data' / 'verify-logs' / '7011'
    task_dir.mkdir(parents=True)
    infix = sanitise_prefix(leg)
    if remote:
        _write_scan_timings(task_dir, scan_seconds, infix=infix, floor_secs=remote_floor_secs)
    else:
        _write_scan_junit(task_dir, scan_seconds, infix=infix)
    (task_dir / 'attempt-1.dispatch-20261120T150000Z.json').write_text(
        json.dumps({'base_sha': tip, 'tip_sha': tip}), encoding='utf-8'
    )
    return root


def _write_scan_junit(task_dir: Path, seconds: float, *, infix: str = 'pkg') -> None:
    xml = (
        '<?xml version="1.0" encoding="utf-8"?><testsuites><testsuite name="pytest">'
        f'<testcase classname="tests.test_m" name="test_scan" time="{seconds}" />'
        '</testsuite></testsuites>'
    )
    junit = task_dir / f'attempt-1.{infix}.junit-20261120T145849_000001Z.xml.gz'
    with gzip.open(junit, 'wt', encoding='utf-8') as handle:
        handle.write(xml)


def _write_scan_timings(task_dir: Path, seconds: float, *, infix: str = 'pkg', floor_secs: float | None) -> None:
    table = CaseTimingTable(
        floor_secs=evidence_floor_secs(registered_anchors()) if floor_secs is None else floor_secs,
        rows_below_floor=0,
        cases=(JunitCase('tests.test_m', 'test_scan', seconds, CaseOutcome.PASSED),),
    )
    (task_dir / f'attempt-1.remote-laptop.{infix}.timings-20261120T145849_000002Z.json').write_text(
        json.dumps(table.to_wire()), encoding='utf-8'
    )


def _leg_summary(
    root: Path,
    *,
    infix: str,
    seconds: float,
    cmd: str,
    runner: str | None = None,
    started_at: str | None = None,
    task_id: str = '9000',
) -> None:
    task_dir = root / 'data' / 'verify-logs' / task_id
    task_dir.mkdir(parents=True, exist_ok=True)
    command = {'label': 'test', 'rc': 0, 'timed_out': False, 'duration_secs': seconds, 'cmd': cmd}
    if started_at is not None:
        command['started_at'] = started_at
    qualifier = '' if runner is None else f'.remote-{runner}'
    (task_dir / f'attempt-1{qualifier}.{infix}.summary-20261120T145849Z.json').write_text(
        json.dumps({'commands': [command]}), encoding='utf-8'
    )


@dataclass
class _Escalations:
    """A plain recording escalation port: (tool, args) -> canned answer.

    With a ``queue``, ``escalate_info`` mints its id through the real
    ``EscalationQueue.make_id``, so a slot the server cannot mint fails here as it does there.
    ``get_task_escalations`` answers the bare record list, as the real
    list-annotated tool does, unless ``history_answer`` scripts another answer.
    """

    history: Mapping[str, list[dict]] = field(default_factory=dict)
    fail_on: str | None = None
    answer_error: bool = False
    history_answer: Mapping[str, object] | None = None
    queue: EscalationQueue | None = None
    calls: list[tuple[str, dict[str, object]]] = field(default_factory=list)
    minted: list[str] = field(default_factory=list)

    def __call__(self, tool: str, args: dict[str, object]) -> object:
        self.calls.append((tool, args))
        if tool == self.fail_on:
            raise ConnectionError('escalation server unreachable')
        if self.answer_error:
            return {'error': 'boom'}
        if tool == 'get_task_escalations':
            if self.history_answer is not None:
                return self.history_answer
            return list(self.history.get(str(args['task_id']), []))
        if tool == 'escalate_info' and self.queue is not None:
            self.minted.append(self.queue.make_id(str(args['task_id'])))
            return {'id': self.minted[-1]}
        return {'id': 'esc-new-1'}

    def tools(self) -> list[str]:
        return [tool for tool, _ in self.calls]


def _minting(tmp_path: Path) -> _Escalations:
    return _Escalations(queue=EscalationQueue(tmp_path / 'escalations'))


_NO_LEGS = selfcheck.LegFacts(budgets={}, ceilings={})


def _config(root: Path, *, dry_run: bool = False) -> selfcheck.RunConfig:
    return selfcheck.RunConfig(
        project_root=root,
        archive_root=root / 'data' / 'verify-logs',
        stamp_path=root / 'data' / 'timeout-headroom-selfcheck' / 'state.json',
        dry_run=dry_run,
    )


def _selfcheck_run(
    root: Path, escalations: _Escalations, *, dry_run: bool = False, legs: selfcheck.LegFacts = _NO_LEGS
) -> selfcheck.RunResult:
    return selfcheck.run(_config(root, dry_run=dry_run), selfcheck.Ports(escalation=escalations), _NOW, legs=legs)


def test_a_breach_with_no_history_files_exactly_one_escalate_info_in_its_slot(tmp_path: Path) -> None:
    root = _project(tmp_path, scan_seconds=_BREACHING_SCAN_SECS)
    escalations = _minting(tmp_path)

    result = _selfcheck_run(root, escalations)

    assert result.ok
    (finding,) = result.findings
    assert finding.subject == 'whole_tree_scan'
    filed = [args for tool, args in escalations.calls if tool == 'escalate_info']
    assert len(filed) == 1
    (args,) = filed
    assert args['task_id'] == finding.slot()
    assert args['agent_role'] == 'timeout-headroom-selfcheck'
    assert args['category'] == 'risk_identified'
    evidence = args['evidence']
    assert isinstance(evidence, list) and evidence
    assert all(set(entry) == {'observation', 'measured_at', 'ref'} for entry in evidence)
    assert result.filed == (finding.slot(),)


def test_a_breach_on_a_remote_runner_is_filed_once_in_the_anchors_unchanged_slot(tmp_path: Path) -> None:
    local_slot = _selfcheck_run(
        _project(tmp_path / 'local', scan_seconds=_BREACHING_SCAN_SECS), _Escalations(), dry_run=True
    ).findings[0].slot()
    root = _project(tmp_path / 'remote', scan_seconds=_BREACHING_SCAN_SECS, remote=True)
    escalations = _minting(tmp_path)

    result = _selfcheck_run(root, escalations)

    assert result.ok, result.failure
    assert result.filed == (local_slot,)
    assert local_slot == f'timeout-headroom:per_test_headroom:whole_tree_scan:{WHOLE_TREE_SCAN_TEST_TIMEOUT}'
    (args,) = [args for tool, args in escalations.calls if tool == 'escalate_info']
    evidence = args['evidence']
    assert isinstance(evidence, list)
    assert 'runner laptop' in evidence[0]['observation']
    stamp = json.loads(_config(root).stamp_path.read_text(encoding='utf-8'))
    (anchor,) = [entry for entry in stamp['report']['anchors'] if entry['anchor_id'] == 'whole_tree_scan']
    assert [(row['runner'], row['seconds']) for row in anchor['worst_by_runner']] == [('laptop', _BREACHING_SCAN_SECS)]


@pytest.mark.parametrize(
    ('remote_floor_secs', 'coarse_runs'),
    [(None, 0), (_COARSER_REMOTE_FLOOR_SECS, 1)],
    ids=['at-the-read-floor', 'coarser'],
)
def test_the_corpus_tally_counts_remote_runs_and_runs_cut_coarser_than_the_read_floor(
    tmp_path: Path, remote_floor_secs: float | None, coarse_runs: int
) -> None:
    root = _project(tmp_path, scan_seconds=_BREACHING_SCAN_SECS, remote=True, remote_floor_secs=remote_floor_secs)
    _write_scan_junit(root / 'data' / 'verify-logs' / '7011', _KEPT_LOCAL_SECS)

    result = _selfcheck_run(root, _Escalations(), dry_run=True)

    assert result.report is not None
    corpus = result.report.corpus
    assert (dict(corpus.remote_runs), corpus.coarse_runs) == ({'laptop': 1}, coarse_runs)
    assert corpus.record()['remote_runs'] == {'laptop': 1}
    assert corpus.record()['coarse_runs'] == coarse_runs
    lines = result.lines()
    (anchor_line,) = [line for line in lines if line.startswith('anchor whole_tree_scan:')]
    assert f'per runner: local {_KEPT_LOCAL_SECS}s, laptop {_BREACHING_SCAN_SECS}s' in anchor_line
    (corpus_line,) = [line for line in lines if line.startswith('read ')]
    assert 'remote runs: laptop 1' in corpus_line
    assert f'{coarse_runs} cut coarser than the read floor' in corpus_line


def test_a_breaching_leg_whose_prefix_spans_directories_is_filed(tmp_path: Path) -> None:
    root = _project(tmp_path, scan_seconds=_CLEAN_SCAN_SECS)
    _leg_summary(root, infix='tests_scripts', seconds=300.0, cmd='pytest tests/scripts')
    escalations = _minting(tmp_path)
    legs = selfcheck.LegFacts(budgets={'tests/scripts': 100}, ceilings={'tests/scripts': _SWEEP})

    result = _selfcheck_run(root, escalations, legs=legs)

    assert result.ok, result.failure
    (finding,) = result.findings
    slot = finding.slot()
    assert slot in result.filed
    assert '/' not in slot
    assert escalations.minted == [f'esc-{slot}-1']
    assert finding.record()['evidence']['prefix'] == 'tests/scripts'


@pytest.mark.parametrize(('runner', 'named'), [('laptop', True), (None, False)], ids=['remote', 'local'])
def test_a_leg_breach_escalation_names_the_runner_of_its_worst_green_run(
    tmp_path: Path, runner: str | None, named: bool
) -> None:
    root = _project(tmp_path, scan_seconds=_CLEAN_SCAN_SECS)
    _leg_summary(root, infix='tests_scripts', seconds=300.0, cmd='pytest tests/scripts', runner=runner)
    escalations = _minting(tmp_path)
    legs = selfcheck.LegFacts(budgets={'tests/scripts': 100}, ceilings={'tests/scripts': _SWEEP})

    result = _selfcheck_run(root, escalations, legs=legs)

    assert result.ok, result.failure
    (args,) = [args for tool, args in escalations.calls if tool == 'escalate_info']
    evidence = args['evidence']
    assert isinstance(evidence, list)
    (entry,) = evidence
    assert ('on runner laptop' in entry['observation']) is named
    assert entry['observation'].endswith(': pytest tests/scripts')


def test_the_dry_run_report_names_the_ceiling_each_leg_holds(tmp_path: Path) -> None:
    root = _project(tmp_path, scan_seconds=_CLEAN_SCAN_SECS)
    _leg_summary(root, infix='tests_scripts', seconds=300.0, cmd='pytest tests/scripts')
    legs = selfcheck.LegFacts(budgets={'tests/scripts': 100, 'cockpit': 600}, ceilings={'tests/scripts': _LONGER})

    result = _selfcheck_run(root, _Escalations(), dry_run=True, legs=legs)

    assert result.report is not None, result.failure
    lines = result.lines()
    (judged,) = [line for line in lines if line.startswith('leg tests/scripts:')]
    assert 'holds longer 1440s' in judged
    (unjudged,) = [line for line in lines if line.startswith('leg cockpit:')]
    assert 'no anchored ceiling' in unjudged


@pytest.mark.parametrize(
    ('laptop_secs', 'expected_runner', 'expected_label'),
    [(900.0, 'laptop', 'W 900.00s (laptop)'), (None, None, 'W 300.00s (local)')],
    ids=['remote-worst', 'local-worst'],
)
def test_the_dry_run_report_names_the_runner_of_each_legs_worst_run(
    tmp_path: Path, laptop_secs: float | None, expected_runner: str | None, expected_label: str,
) -> None:
    root = _project(tmp_path, scan_seconds=_CLEAN_SCAN_SECS)
    _leg_summary(root, infix='tests_scripts', seconds=300.0, cmd='pytest tests/scripts')
    if laptop_secs is not None:
        _leg_summary(root, infix='tests_scripts', seconds=laptop_secs, cmd='pytest tests/scripts', runner='laptop')
    legs = selfcheck.LegFacts(budgets={'tests/scripts': 100}, ceilings={'tests/scripts': _LONGER})

    result = _selfcheck_run(root, _Escalations(), dry_run=True, legs=legs)

    assert result.report is not None, result.failure
    (leg,) = result.report.legs
    assert leg.record()['worst_run']['runner'] == expected_runner
    (line,) = [line for line in result.lines() if line.startswith('leg tests/scripts:')]
    assert expected_label in line


_TESTS_SCRIPTS_RETIRED = selfcheck.RetiredLegRuns('tests/scripts', datetime(2026, 11, 20, tzinfo=UTC), 'task 1')


def _retirement_project(tmp_path: Path, *summaries: tuple[float, str]) -> Path:
    root = _project(tmp_path, scan_seconds=_CLEAN_SCAN_SECS)
    for index, (seconds, started_at) in enumerate(summaries):
        _leg_summary(
            root, infix='tests_scripts', seconds=seconds, cmd='pytest tests/scripts', started_at=started_at,
            task_id=str(9000 + index),
        )
    return root


def _tests_scripts_facts(*retirements: selfcheck.RetiredLegRuns) -> selfcheck.LegFacts:
    return selfcheck.LegFacts(
        budgets={'tests/scripts': min_leg_budget_for_ceiling(300.0, _SWEEP.ceiling_secs)},
        ceilings={'tests/scripts': _SWEEP},
        retirements=retirements,
    )


def _leg_line_of(result: selfcheck.RunResult) -> str:
    assert result.report is not None, result.failure
    (line,) = [line for line in result.lines() if line.startswith('leg tests/scripts:')]
    return line


def test_a_leg_retirement_clears_a_breach_its_pre_cutoff_run_caused_and_files_nothing(tmp_path: Path) -> None:
    root = _retirement_project(tmp_path, (2000.0, '2026-11-01T00:00:00+00:00'), (300.0, '2026-11-21T00:00:00+00:00'))
    escalations = _minting(tmp_path)

    unretired = _selfcheck_run(root, _Escalations(), dry_run=True, legs=_tests_scripts_facts())
    result = _selfcheck_run(root, escalations, legs=_tests_scripts_facts(_TESTS_SCRIPTS_RETIRED))

    assert _leg_line_of(unretired).endswith(': breach')
    assert result.ok, result.failure
    assert 'escalate_info' not in escalations.tools()
    assert result.report is not None
    (leg,) = result.report.legs
    assert leg.status is selfcheck.LegStatus.OK
    line = _leg_line_of(result)
    assert 'W 300.00s (local) of 1 judged green runs, 1 retired before 2026-11-20T00:00:00+00:00 (task 1)' in line
    assert line.endswith(': ok')


def test_the_dry_run_line_of_a_leg_whose_every_run_is_retired_says_no_run(tmp_path: Path) -> None:
    root = _retirement_project(tmp_path, (2000.0, '2026-11-01T00:00:00+00:00'))

    result = _selfcheck_run(root, _Escalations(), dry_run=True, legs=_tests_scripts_facts(_TESTS_SCRIPTS_RETIRED))

    line = _leg_line_of(result)
    assert 'no green run (0 judged, 1 retired before 2026-11-20T00:00:00+00:00 (task 1))' in line
    assert line.endswith(': no_run')


def test_a_breach_whose_slot_has_history_is_skipped_and_reported(tmp_path: Path) -> None:
    root = _project(tmp_path, scan_seconds=_BREACHING_SCAN_SECS)
    slot = _selfcheck_run(root, _Escalations(), dry_run=True).findings[0].slot()
    escalations = _Escalations(history={slot: [{'id': 'esc-7011-1', 'status': 'resolved'}]})

    result = _selfcheck_run(root, escalations)

    assert result.ok
    assert 'escalate_info' not in escalations.tools()
    assert (result.filed, result.skipped) == ((), (slot,))


@pytest.mark.parametrize('second_night_seconds', [_WORSE_SCAN_SECS, _BETTER_SCAN_SECS], ids=['worse', 'better'])
def test_an_unresized_breach_is_filed_once_across_nights_whose_worst_drifts(
    tmp_path: Path, second_night_seconds: float
) -> None:
    history: dict[str, list[dict]] = {}
    first_night = _selfcheck_run(_project(tmp_path / 'night-1', scan_seconds=_BREACHING_SCAN_SECS), _Escalations(history=history))
    for slot in first_night.filed:
        history[slot] = [{'id': f'esc-{slot}-1', 'status': 'pending'}]
    second = _Escalations(history=history)

    second_night = _selfcheck_run(_project(tmp_path / 'night-2', scan_seconds=second_night_seconds), second)

    assert first_night.findings[0].required != second_night.findings[0].required
    assert len(first_night.filed) == 1
    assert 'escalate_info' not in second.tools()
    assert second_night.skipped == first_night.filed


def test_a_row_a_registered_retirement_covers_is_listed_and_files_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _project(tmp_path, scan_seconds=_BREACHING_SCAN_SECS)
    retirement = RetiredMeasurement('pkg', 'tests.test_m', datetime(2026, 11, 21, tzinfo=UTC), 'task 1')
    monkeypatch.setattr(selfcheck, 'registered_retirements', lambda: (retirement,))

    result = _selfcheck_run(root, _Escalations(), dry_run=True)

    assert result.report is not None, result.failure
    assert result.findings == ()
    (anchor,) = [report for report in result.report.anchors if report.anchor_id == 'whole_tree_scan']
    assert [(row.test_id, row.seconds) for row in anchor.retired] == [('tests.test_m::test_scan', _BREACHING_SCAN_SECS)]
    (anchor_line,) = [line for line in result.lines() if line.startswith('anchor whole_tree_scan:')]
    assert '1 retired' in anchor_line


@pytest.mark.parametrize('remote', [False, True], ids=['local', 'remote'])
def test_a_family_member_in_another_leg_is_judged_in_that_leg(tmp_path: Path, remote: bool) -> None:
    root = _project(tmp_path, scan_seconds=_BREACHING_SCAN_SECS, remote=remote, leg='orchestrator')

    result = _selfcheck_run(root, _Escalations(), dry_run=True)

    assert result.report is not None, result.failure
    assert [finding.subject for finding in result.findings] == ['whole_tree_scan']
    assert result.report.corpus.unresolved == 0


def test_a_dry_run_calls_no_write_tool_and_writes_no_stamp(tmp_path: Path) -> None:
    root = _project(tmp_path, scan_seconds=_BREACHING_SCAN_SECS)
    escalations = _Escalations()

    result = _selfcheck_run(root, escalations, dry_run=True)

    assert result.ok
    assert len(result.findings) == 1
    assert 'escalate_info' not in escalations.tools()
    assert not _config(root).stamp_path.exists()


def test_a_completed_run_writes_the_stamp(tmp_path: Path) -> None:
    root = _project(tmp_path, scan_seconds=_BREACHING_SCAN_SECS)

    result = _selfcheck_run(root, _minting(tmp_path))

    stamp = json.loads(_config(root).stamp_path.read_text(encoding='utf-8'))
    assert stamp['ok'] is True
    assert stamp['measured_at'] == _NOW.isoformat()
    assert {entry['anchor_id'] for entry in stamp['report']['anchors']} == {
        'whole_tree_scan',
        'bare_magicmock_repo_scan',
        'ini_default',
    }
    assert stamp['report']['legs'] == []
    assert stamp['filed'] == list(result.filed)
    assert stamp['skipped'] == []


def test_a_quiet_night_files_nothing_and_still_stamps(tmp_path: Path) -> None:
    root = _project(tmp_path, scan_seconds=_CLEAN_SCAN_SECS)
    escalations = _minting(tmp_path)

    result = _selfcheck_run(root, escalations)

    assert result.ok
    assert result.findings == ()
    assert escalations.calls == []
    assert json.loads(_config(root).stamp_path.read_text(encoding='utf-8'))['ok'] is True


@pytest.mark.parametrize(
    'escalations',
    [
        _Escalations(fail_on='get_task_escalations'),
        _Escalations(answer_error=True),
        _Escalations(history_answer={'result': []}),
    ],
    ids=['unreachable', 'error-answer', 'pre-6722-wrapper'],
)
def test_an_escalation_fault_fails_the_run_at_its_stage_and_stamps_it(tmp_path: Path, escalations: _Escalations) -> None:
    root = _project(tmp_path, scan_seconds=_BREACHING_SCAN_SECS)

    result = _selfcheck_run(root, escalations)

    assert not result.ok
    assert result.failure is not None
    assert result.failure.stage is selfcheck.FailureStage.ESCALATION
    stamp = json.loads(_config(root).stamp_path.read_text(encoding='utf-8'))
    assert stamp['ok'] is False
    assert stamp['failure']['stage'] == 'escalation'


def test_a_cat_file_child_that_dies_fails_the_run_at_the_archive_stage_and_stamps_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _project(tmp_path, scan_seconds=_BREACHING_SCAN_SECS)
    install_fake_cat_file(monkeypatch, tmp_path / 'bin', answer='')

    result = _selfcheck_run(root, _minting(tmp_path))

    assert result.failure is not None
    assert result.failure.stage is selfcheck.FailureStage.ARCHIVE
    assert 'CatFileError' in result.failure.detail
    stamp = json.loads(_config(root).stamp_path.read_text(encoding='utf-8'))
    assert (stamp['ok'], stamp['failure']['stage']) == (False, 'archive')


def test_an_unforeseen_exception_replaces_the_last_good_stamp_with_an_unexpected_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _project(tmp_path, scan_seconds=_CLEAN_SCAN_SECS)
    assert _selfcheck_run(root, _minting(tmp_path)).ok

    def unreadable_registry() -> tuple[CeilingAnchor, ...]:
        raise LookupError('anchor registry unreadable')

    monkeypatch.setattr(selfcheck, 'registered_anchors', unreadable_registry)

    result = _selfcheck_run(root, _minting(tmp_path))

    assert result.failure is not None
    assert result.failure.stage is selfcheck.FailureStage.UNEXPECTED
    stamp = json.loads(_config(root).stamp_path.read_text(encoding='utf-8'))
    assert stamp['ok'] is False
    assert stamp['failure'] == {'stage': 'unexpected', 'detail': 'LookupError: anchor registry unreadable'}


def _restore_orch_config_path_after_the_test(monkeypatch: pytest.MonkeyPatch, project_root: Path) -> None:
    """``orchestrator.config.load_config`` sets ORCH_CONFIG_PATH process-wide and never unsets it.

    Setting it here first, to the yaml about to be loaded, makes teardown put back
    whatever this xdist worker had before.
    """
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(project_root / selfcheck.ORCHESTRATOR_CONFIG))


def test_main_dry_run_prints_the_structured_report(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _project(tmp_path, scan_seconds=_BREACHING_SCAN_SECS)
    _restore_orch_config_path_after_the_test(monkeypatch, root)

    code = selfcheck.main(['--project-root', str(root), '--dry-run', '--json'])

    assert code == 0
    printed = json.loads(capsys.readouterr().out)
    assert printed['ok'] is True
    assert printed['dry_run'] is True
    assert [finding['subject'] for finding in printed['findings']] == ['whole_tree_scan']
    assert [leg['prefix'] for leg in printed['report']['legs']] == ['pkg']
    assert not _config(root).stamp_path.exists()


def test_the_cli_judges_a_leg_without_the_runs_its_registered_retirement_covers(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    retirement = selfcheck.registered_leg_retirements()[0]
    root = _project(tmp_path, scan_seconds=_CLEAN_SCAN_SECS, leg=retirement.leg, leg_budget_secs=7200)
    infix = sanitise_prefix(retirement.leg)
    _leg_summary(
        root, infix=infix, seconds=9000.0, cmd='pytest', started_at=(retirement.before - timedelta(days=1)).isoformat(),
        task_id='9000',
    )
    _leg_summary(
        root, infix=infix, seconds=300.0, cmd='pytest', started_at=(retirement.before + timedelta(days=1)).isoformat(),
        task_id='9001',
    )
    _restore_orch_config_path_after_the_test(monkeypatch, root)

    code = selfcheck.main(['--project-root', str(root), '--dry-run', '--json'])

    assert code == 0
    printed = json.loads(capsys.readouterr().out)
    (leg,) = [leg for leg in printed['report']['legs'] if leg['prefix'] == retirement.leg]
    assert (leg['status'], leg['judged_runs'], leg['retired_runs']) == ('ok', 1, 1)
    assert leg['retired_by'] == [retirement.record()]
    assert leg['worst_run']['seconds'] == 300.0


def test_registered_leg_retirements_retire_each_leg_at_most_once() -> None:
    retirements = selfcheck.registered_leg_retirements()

    assert isinstance(retirements, tuple)
    assert all(isinstance(r, selfcheck.RetiredLegRuns) for r in retirements)
    legs = [r.leg for r in retirements]
    assert len(legs) == len(set(legs))


def test_no_registered_leg_retirement_is_cut_in_the_future() -> None:
    """A future ``before`` would retire every run the leg has and silently turn its budget check into ``no_run``."""
    now = datetime.now(UTC)

    assert [r for r in selfcheck.registered_leg_retirements() if r.before > now] == []


def _this_checkout() -> Path:
    return Path(_git(Path(__file__).resolve().parent, 'rev-parse', '--show-toplevel'))


@pytest.mark.host
def test_the_legs_adapters_read_this_checkouts_registered_legs(monkeypatch: pytest.MonkeyPatch) -> None:
    repo_root = _this_checkout()
    _restore_orch_config_path_after_the_test(monkeypatch, repo_root)

    budgets = selfcheck.registered_leg_budgets(repo_root)
    ceilings = selfcheck.leg_ceilings(repo_root, budgets)

    assert isinstance(budgets['shared'], int)
    assert isinstance(budgets['orchestrator'], int)
    shared = ceilings['shared']
    assert shared is not None
    assert shared.anchor_id == 'whole_tree_scan'


@pytest.mark.host
def test_every_registered_retirement_names_a_registered_verify_leg(monkeypatch: pytest.MonkeyPatch) -> None:
    repo_root = _this_checkout()
    _restore_orch_config_path_after_the_test(monkeypatch, repo_root)

    legs = set(selfcheck.registered_leg_budgets(repo_root))

    assert {r.leg for r in registered_retirements()} - legs == set()


@pytest.mark.host
def test_every_registered_leg_retirement_names_a_registered_verify_leg(monkeypatch: pytest.MonkeyPatch) -> None:
    repo_root = _this_checkout()
    _restore_orch_config_path_after_the_test(monkeypatch, repo_root)

    legs = set(selfcheck.registered_leg_budgets(repo_root))

    assert {r.leg for r in selfcheck.registered_leg_retirements()} - legs == set()


def _admitted_site(population: Population) -> TimeoutSite | None:
    if population.kind is PopulationKind.UNMARKED:
        return None
    constant = population.constant
    return TimeoutSite('<module>', SiteKind.MODULE_PYTESTMARK, None, 3, constant or '', constant)


@pytest.mark.host
def test_every_registered_leg_and_anchor_breach_has_a_slot_the_escalation_server_can_mint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _restore_orch_config_path_after_the_test(monkeypatch, _this_checkout())
    leg_reports = [
        report
        for prefix in selfcheck.registered_leg_budgets(_this_checkout())
        for report in selfcheck.judge_legs(
            {prefix: 1}, {prefix: _SWEEP}, {sanitise_prefix(prefix): _runs(_green(sanitise_prefix(prefix), 655.5))}
        )
    ]
    anchor_reports = [
        report
        for anchor in registered_anchors()
        for report in selfcheck.judge_anchors(
            (anchor,), (_observation(anchor.admissible_worst_secs + 1.0, _admitted_site(anchor.population)),), ()
        )
    ]
    findings = [report.finding for report in (*leg_reports, *anchor_reports)]
    assert None not in findings
    queue = EscalationQueue(tmp_path / 'q')

    minted = {finding.slot(): queue.make_id(finding.slot()) for finding in findings if finding is not None}

    assert {slot: esc_id for slot, esc_id in minted.items() if not esc_id.startswith(f'esc-{slot}-')} == {}
