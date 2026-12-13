"""Calibration records and per-kind write standing (PRD C7 "Shadow and switch-on").

plans/fused-recall-relations-and-routes-prd.md C7: a kind writes only when its
writes switch is on and a calibration record matches the adjudicator's current
identity. The tracked record file is created only by leaf λ, so these tests use
temporary files and never the tracked path.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from fused_memory.maintenance.overtaken_claim_adjudicator import AdjudicatorIdentity
from fused_memory.maintenance.overtaken_claim_calibration import (
    CALIBRATION_PATH,
    CalibrationFileInvalid,
    CalibrationRecord,
    WriteStanding,
    load_calibration,
    write_standing,
)
from fused_memory.maintenance.overtaken_claim_candidates import ClaimKind

# Pins the tracked calibration file's place in the repository tree.
pytestmark = pytest.mark.whole_tree_guard

IDENTITY = AdjudicatorIdentity(model='opus', prompt_sha256='a' * 64)


def _entry(**overrides: Any) -> dict[str, Any]:
    entry = {
        'kind': 'task_link',
        'model': 'opus',
        'prompt_sha256': 'a' * 64,
        'rated': 40,
        'agreement': 0.9,
        'overtaken_share': 0.35,
        'overtaken_share_band': [0.2, 0.5],
        'ruled_by': 'leo',
        'ruled_at': '2026-12-20',
    }
    entry.update(overrides)
    return entry


def _write(tmp_path: Path, document: Any) -> Path:
    path = tmp_path / 'overtaken_claims_calibration.json'
    path.write_text(document if isinstance(document, str) else json.dumps(document))
    return path


class TestLoading:
    def test_a_missing_file_holds_no_records(self, tmp_path):
        assert load_calibration(tmp_path / 'absent.json') == ()

    def test_a_valid_file_parses_into_records(self, tmp_path):
        path = _write(tmp_path, {'records': [_entry(), _entry(kind='file_marker', rated=41)]})

        records = load_calibration(path)

        assert [record.kind for record in records] == [ClaimKind.TASK_LINK, ClaimKind.FILE_MARKER]
        first = records[0]
        assert first == CalibrationRecord(
            kind=ClaimKind.TASK_LINK, model='opus', prompt_sha256='a' * 64, rated=40,
            agreement=0.9, overtaken_share=0.35, overtaken_share_band=(0.2, 0.5),
            ruled_by='leo', ruled_at='2026-12-20',
        )
        assert first.identity == IDENTITY

    @pytest.mark.parametrize(
        ('entry', 'field'),
        [
            (_entry(kind='graph_fact'), 'kind'),
            (_entry(overtaken_share_band=[0.6, 0.4]), 'overtaken_share_band'),
            (_entry(overtaken_share_band=[0.2, 1.5]), 'overtaken_share_band'),
            (_entry(overtaken_share_band=[-0.1, 0.5]), 'overtaken_share_band'),
            ({k: v for k, v in _entry().items() if k != 'ruled_by'}, 'ruled_by'),
        ],
    )
    def test_a_malformed_entry_names_the_path_the_entry_and_the_field(self, tmp_path, entry, field):
        path = _write(tmp_path, {'records': [_entry(kind='file_marker'), entry]})

        with pytest.raises(CalibrationFileInvalid) as caught:
            load_calibration(path)

        message = str(caught.value)
        assert str(path) in message
        assert 'records[1]' in message
        assert field in message
        assert caught.value.entry_index == 1
        assert caught.value.field == field

    def test_a_file_that_is_not_json_names_the_path(self, tmp_path):
        path = _write(tmp_path, '{not json')

        with pytest.raises(CalibrationFileInvalid) as caught:
            load_calibration(path)

        assert str(path) in str(caught.value)
        assert caught.value.entry_index is None


def _record(kind: ClaimKind = ClaimKind.TASK_LINK, *, sha: str = 'a' * 64) -> CalibrationRecord:
    return CalibrationRecord(
        kind=kind, model='opus', prompt_sha256=sha, rated=40, agreement=0.9,
        overtaken_share=0.35, overtaken_share_band=(0.2, 0.5), ruled_by='leo',
        ruled_at='2026-12-20',
    )


class TestWriteStanding:
    def test_writes_off_whatever_the_records(self):
        standing = write_standing(ClaimKind.TASK_LINK, IDENTITY, writes_on=False, records=[_record()])

        assert standing.standing is WriteStanding.WRITES_OFF

    def test_a_matching_record_allows_and_exposes_its_band(self):
        record = _record()

        standing = write_standing(ClaimKind.TASK_LINK, IDENTITY, writes_on=True, records=[record])

        assert standing.standing is WriteStanding.ALLOWED
        assert standing.record == record
        assert standing.record is not None
        assert standing.record.overtaken_share_band == (0.2, 0.5)

    def test_records_under_another_identity_only(self):
        other = _record(sha='b' * 64)

        standing = write_standing(ClaimKind.TASK_LINK, IDENTITY, writes_on=True, records=[other])

        assert standing.standing is WriteStanding.IDENTITY_UNMATCHED
        assert standing.record is None
        assert standing.recorded_identities == (other.identity,)

    def test_no_record_for_the_kind(self):
        standing = write_standing(ClaimKind.TASK_LINK, IDENTITY, writes_on=True, records=[])

        assert standing.standing is WriteStanding.UNCALIBRATED

    def test_the_other_kinds_record_never_allows_this_one(self):
        standing = write_standing(
            ClaimKind.FILE_MARKER, IDENTITY, writes_on=True, records=[_record(ClaimKind.TASK_LINK)],
        )

        assert standing.standing is WriteStanding.UNCALIBRATED
        assert standing.kind is ClaimKind.FILE_MARKER


class TestTrackedPath:
    def test_the_path_is_resolved_from_the_package_not_the_cwd(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        expected = Path(__file__).resolve().parents[1] / 'calibration' / 'overtaken_claims_calibration.json'

        assert CALIBRATION_PATH.is_absolute()
        assert expected == CALIBRATION_PATH
