"""The overtaken-claim adjudicator's five alarms (PRD fused-recall-relations-and-routes C7, "Alarms").

C7: each alarm has a minimum sample and is filed to the home project's
escalation queue at level 1 through ``file_folded_escalation``, under a name
no other filer uses: consecutive failed batches, the unclear share above a
ceiling, the overtaken share outside the calibration record's band, backlog
above the cap for several runs, and writes withheld because the identity
changed. The conditions are pure functions; the filer writes a tmp project's
real queue.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from escalation.queue import EscalationQueue

from fused_memory.config.schema import OvertakenClaimsConfig
from fused_memory.maintenance.overtaken_claim_adjudicator import AdjudicatorIdentity
from fused_memory.maintenance.overtaken_claim_alarms import (
    AGENT_ROLE,
    BACKLOG_ANCHOR,
    BATCH_FAILURES_ANCHOR,
    OVERTAKEN_BAND_ANCHOR,
    UNCLEAR_SHARE_ANCHOR,
    WRITES_WITHHELD_ANCHOR,
    Alarm,
    AlarmFiler,
    AlarmThresholds,
    backlog_alarm,
    batch_failure_alarm,
    overtaken_band_alarm,
    unclear_share_alarm,
    writes_withheld_alarm,
)
from fused_memory.maintenance.overtaken_claim_calibration import (
    CalibrationRecord,
    KindStanding,
    write_standing,
)
from fused_memory.maintenance.overtaken_claim_candidates import ClaimKind, ClaimVerdict

THRESHOLDS = AlarmThresholds.from_config(OvertakenClaimsConfig())
IDENTITY = AdjudicatorIdentity(model='opus', prompt_sha256='a' * 64)
RULED_IDENTITY = AdjudicatorIdentity(model='opus', prompt_sha256='b' * 64)
KIND = ClaimKind.TASK_LINK
STORM = {
    'count': 3, 'threshold': 3, 'labels': ['cli_failed'], 'model': 'opus', 'shards_total': 5,
}


def _verdicts(*, unclear: int = 0, overtaken: int = 0, holds: int = 0) -> list[ClaimVerdict]:
    return (
        [ClaimVerdict.UNCLEAR] * unclear
        + [ClaimVerdict.OVERTAKEN] * overtaken
        + [ClaimVerdict.HOLDS] * holds
    )


def _record(identity: AdjudicatorIdentity = IDENTITY) -> CalibrationRecord:
    return CalibrationRecord(
        kind=KIND, model=identity.model, prompt_sha256=identity.prompt_sha256,
        rated=60, agreement=0.9, overtaken_share=0.4, overtaken_share_band=(0.2, 0.6),
        ruled_by='leo', ruled_at='2026-12-20',
    )


def _standing(*, writes_on: bool = True, records: tuple[CalibrationRecord, ...] = ()) -> KindStanding:
    return write_standing(KIND, IDENTITY, writes_on=writes_on, records=records)


class TestThresholds:
    def test_they_come_from_the_config_block(self):
        thresholds = AlarmThresholds.from_config(OvertakenClaimsConfig(
            unclear_share_ceiling=0.4, share_alarm_min_verdicts=5, backlog_alarm_runs=2,
        ))

        assert (
            thresholds.unclear_share_ceiling,
            thresholds.share_alarm_min_verdicts,
            thresholds.backlog_alarm_runs,
        ) == (0.4, 5, 2)


class TestBatchFailures:
    def test_no_storm_no_alarm(self):
        assert batch_failure_alarm(None) is None

    def test_a_storm_is_one_alarm_naming_its_threshold(self):
        alarm = batch_failure_alarm(STORM)

        assert alarm is not None
        assert alarm.anchor == BATCH_FAILURES_ANCHOR
        assert alarm.detail['threshold'] == 3
        assert alarm.detail['labels'] == ['cli_failed']


class TestUnclearShare:
    def test_below_the_minimum_sample_nothing_fires(self):
        assert unclear_share_alarm(KIND, _verdicts(unclear=19), THRESHOLDS) is None

    def test_a_share_above_the_ceiling_fires(self):
        alarm = unclear_share_alarm(KIND, _verdicts(unclear=6, holds=14), THRESHOLDS)

        assert alarm is not None
        assert alarm.anchor == UNCLEAR_SHARE_ANCHOR
        assert alarm.detail['kind'] == 'task_link'
        assert alarm.detail['ceiling'] == 0.25
        assert alarm.detail['unclear_share'] == pytest.approx(0.3)
        assert alarm.detail['verdicts'] == 20

    def test_a_share_at_the_ceiling_does_not_fire(self):
        assert unclear_share_alarm(KIND, _verdicts(unclear=5, holds=15), THRESHOLDS) is None


class TestOvertakenBand:
    def test_no_calibration_record_no_alarm(self):
        assert overtaken_band_alarm(
            KIND, _verdicts(overtaken=20), _standing(writes_on=False, records=(_record(),)), THRESHOLDS,
        ) is None

    def test_a_share_outside_the_band_fires(self):
        alarm = overtaken_band_alarm(
            KIND, _verdicts(overtaken=15, holds=5), _standing(records=(_record(),)), THRESHOLDS,
        )

        assert alarm is not None
        assert alarm.anchor == OVERTAKEN_BAND_ANCHOR
        assert alarm.detail['band'] == [0.2, 0.6]
        assert alarm.detail['overtaken_share'] == pytest.approx(0.75)

    def test_a_share_inside_the_band_does_not_fire(self):
        assert overtaken_band_alarm(
            KIND, _verdicts(overtaken=8, holds=12), _standing(records=(_record(),)), THRESHOLDS,
        ) is None

    def test_below_the_minimum_sample_nothing_fires(self):
        assert overtaken_band_alarm(
            KIND, _verdicts(overtaken=19), _standing(records=(_record(),)), THRESHOLDS,
        ) is None


class TestBacklog:
    def test_backlog_at_the_end_of_each_of_the_last_runs_fires(self):
        alarm = backlog_alarm(KIND, [5, 3, 1], THRESHOLDS)

        assert alarm is not None
        assert alarm.anchor == BACKLOG_ANCHOR
        assert alarm.detail['runs'] == 3
        assert alarm.detail['backlogs_newest_first'] == [5, 3, 1]

    def test_one_run_that_cleared_its_backlog_does_not_fire(self):
        assert backlog_alarm(KIND, [5, 0, 1], THRESHOLDS) is None

    def test_fewer_runs_than_the_window_do_not_fire(self):
        assert backlog_alarm(KIND, [5, 3], THRESHOLDS) is None


class TestWritesWithheld:
    def test_an_identity_the_records_do_not_hold_fires_naming_both(self):
        alarm = writes_withheld_alarm(KIND, _standing(records=(_record(RULED_IDENTITY),)), IDENTITY, 2)

        assert alarm is not None
        assert alarm.anchor == WRITES_WITHHELD_ANCHOR
        assert alarm.detail['standing'] == 'identity_unmatched'
        assert alarm.detail['withheld'] == 2
        assert alarm.detail['identity'] == {'model': 'opus', 'prompt_sha256': 'a' * 64}
        assert alarm.detail['recorded_identities'] == [{'model': 'opus', 'prompt_sha256': 'b' * 64}]

    def test_an_uncalibrated_kind_that_withheld_fires(self):
        alarm = writes_withheld_alarm(KIND, _standing(), IDENTITY, 1)

        assert alarm is not None
        assert alarm.detail['standing'] == 'uncalibrated'

    def test_nothing_withheld_does_not_fire(self):
        assert writes_withheld_alarm(KIND, _standing(), IDENTITY, 0) is None

    @pytest.mark.parametrize('standing', [
        pytest.param(dict(writes_on=False), id='writes-off'),
        pytest.param(dict(records=(_record(),)), id='allowed'),
    ])
    def test_a_kind_that_is_off_or_allowed_does_not_fire(self, standing):
        assert writes_withheld_alarm(KIND, _standing(**standing), IDENTITY, 3) is None


def _pending(root: Path, anchor: str) -> list:
    return EscalationQueue(root / 'data' / 'escalations').get_by_task(
        anchor, status='pending', agent_role=AGENT_ROLE,
    )


class TestAlarmFiler:
    ALARM = Alarm(anchor=BACKLOG_ANCHOR, summary='backlog for 3 runs', detail={'kind': 'task_link', 'runs': 3})

    def test_an_alarm_lands_at_level_1_under_its_anchor(self, tmp_path):
        escalation_id = AlarmFiler(str(tmp_path))(self.ALARM)

        assert escalation_id is not None
        [record] = _pending(tmp_path, BACKLOG_ANCHOR)
        assert record.id == escalation_id
        assert (record.agent_role, record.level, record.severity) == (
            'fused-memory/overtaken-claims', 1, 'blocking',
        )
        assert record.detail.splitlines() == ['kind: task_link', 'runs: 3']
        assert 'fused-memory/scripts/overtaken_claims.py' in record.suggested_action

    def test_a_second_filing_of_the_anchor_folds_into_the_pending_record(self, tmp_path):
        filer = AlarmFiler(str(tmp_path))

        first = filer(self.ALARM)
        second = filer(Alarm(anchor=BACKLOG_ANCHOR, summary='backlog for 4 runs', detail={'runs': 4}))

        assert second == first
        assert len(_pending(tmp_path, BACKLOG_ANCHOR)) == 1

    def test_every_anchor_has_a_route(self, tmp_path):
        filer = AlarmFiler(str(tmp_path))

        for anchor in (
            BATCH_FAILURES_ANCHOR, UNCLEAR_SHARE_ANCHOR, OVERTAKEN_BAND_ANCHOR,
            BACKLOG_ANCHOR, WRITES_WITHHELD_ANCHOR,
        ):
            assert filer(Alarm(anchor=anchor, summary=anchor, detail={})) is not None, anchor

    def test_no_project_root_files_nothing_and_does_not_raise(self):
        assert AlarmFiler(None)(self.ALARM) is None
