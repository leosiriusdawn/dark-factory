"""Every exit-ladder adopter's ``--help`` shows the exit table rendered from its enum.

Cross-adopter by design, as test_sweep_clis_without_a_default_root.py is for
exit 2: each case drives an adopter's public ``main(['--help'])`` and asserts
the table that ``scripts/_exit_table.py::render_exit_table`` renders from the
adopter's meanings appears verbatim. The Tier-3 case also pins that each
audit's tier-owned entries (NO_ROOT, NOTHING_AUDITED) are the tier's own, not
a hand-spelled copy.

scan_plan_decision_pairing keeps its --help case in its own suite's exit-ladder
class; repair_wiped_metadata_files' lives here because its own suite sits in
tests/scripts/, which cannot import this directory's capture helper.
"""
from __future__ import annotations

import audit_combine_gate_marker_loss
import audit_delivered_checks
import audit_manifest_descriptor_drift
import audit_wiped_metadata_files
import pytest
import repair_wiped_metadata_files
import scan_provenance_note_log_leaks
import scan_task_toolcall_leaks
from _exit_table import never_clean, render_exit_table
from _task_db_scan import SCAN_EXIT_CODE_EPILOG, AuditExit, audit_exit_meanings
from cli_help_output import help_output
from repair_wiped_metadata_files import RepairExit


@pytest.mark.parametrize(
    "module",
    [scan_task_toolcall_leaks, scan_provenance_note_log_leaks],
    ids=lambda module: module.__name__,
)
def test_tier_2_adopter_help_shows_the_scan_exit_table(module, monkeypatch, capsys):
    assert SCAN_EXIT_CODE_EPILOG in help_output(module.main, monkeypatch, capsys)


@pytest.mark.parametrize(
    "module",
    [
        audit_wiped_metadata_files,
        audit_combine_gate_marker_loss,
        audit_delivered_checks,
        audit_manifest_descriptor_drift,
    ],
    ids=lambda module: module.__name__,
)
def test_tier_3_adopter_help_shows_its_audit_exit_table(module, monkeypatch, capsys):
    meanings = module.EXIT_MEANINGS
    tier = audit_exit_meanings(ok="", findings="")

    assert set(meanings) == set(AuditExit)
    for member in (AuditExit.NO_ROOT, AuditExit.NOTHING_AUDITED):
        assert meanings[member] == tier[member]
    assert render_exit_table(meanings) in help_output(module.main, monkeypatch, capsys)


def test_repair_help_shows_the_rendered_exit_table_and_the_never_clean_note(
    monkeypatch, capsys
):
    out = help_output(repair_wiped_metadata_files.main, monkeypatch, capsys)

    assert render_exit_table(repair_wiped_metadata_files.EXIT_MEANINGS) in out
    assert never_clean(
        RepairExit.NO_ROOT,
        RepairExit.NOTHING_SCANNED,
        RepairExit.SERVER_UNREACHABLE,
        RepairExit.LIVE_READ_FAILED,
    ) in out
