"""Tests for scripts/session_trigger_spend.py: what caused a task's agent sessions, and what each cause cost.

Each runs.db is written with shared/src/shared/runs_read/fixture.py::write_runs_db_fixture
and read only through the CLI's ``main(argv)``.
"""
from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from session_trigger_spend import EXIT_NO_SESSIONS, EXIT_OK, EXIT_UNREADABLE, main
from shared.run_events import EventType
from shared.runs_read.fixture import write_runs_db_fixture
from shared.session_trigger import SessionCause, SessionTrigger, SpawnSite, TriggerKind

TASK = "7"
_BASE = datetime(2026, 12, 1, tzinfo=UTC)

FIRST = SessionCause(TriggerKind.FIRST_ATTEMPT).at(SpawnSite.IMPLEMENTER_ITERATION)
RED = SessionCause(TriggerKind.TASK_VERIFY_RED, event_id=10).at(SpawnSite.DEBUGGER)
REPLAN = SessionCause(TriggerKind.REVIEW_ISSUES, review_cycle=1, event_id=20).at(SpawnSite.ARCHITECT_REPLAN)
ESCALATION = SessionCause(TriggerKind.ESCALATION, escalation_ids=("esc-7-1",)).at(SpawnSite.STEWARD)
MERGE_RED = SessionCause(TriggerKind.MERGE_RED, merge_request_id="req-1", event_id=30).at(SpawnSite.STEWARD)


def _session(
    index: int, trigger: SessionTrigger | None, *, role: str, cost: float, duration: int,
    tokens: int | None = None, task_id: str = TASK,
) -> dict[str, object]:
    data: dict[str, object] = {"session_id": f"sess-{index}"}
    if tokens is not None:
        data.update(
            input_tokens=tokens, output_tokens=tokens + 1,
            cache_read_tokens=tokens + 2, cache_create_tokens=tokens + 3,
        )
    if trigger is not None:
        data["trigger"] = trigger.to_event_data()
    return {
        "id": index,
        "timestamp": (_BASE + timedelta(seconds=index)).isoformat(),
        "task_id": task_id,
        "event_type": EventType.invocation_end,
        "role": role,
        "cost_usd": cost,
        "duration_ms": duration,
        "data": data,
    }


def _write_sessions_db(path: Path) -> Path:
    return write_runs_db_fixture(
        path,
        events=(
            _session(1, FIRST, role="implementer", cost=1.5, duration=1000, tokens=100),
            _session(2, RED, role="debugger", cost=2.25, duration=2000, tokens=200),
            _session(3, RED, role="debugger", cost=0.75, duration=500),
            _session(4, REPLAN, role="architect", cost=3.0, duration=4000, tokens=400),
            _session(5, ESCALATION, role="steward", cost=0.5, duration=600, tokens=500),
            _session(6, MERGE_RED, role="steward", cost=4.0, duration=7000, tokens=700),
            _session(7, None, role="implementer", cost=9.0, duration=9000, tokens=900),
            _session(8, FIRST, role="implementer", cost=8.0, duration=8000, task_id="other"),
        ),
    )


@pytest.fixture
def runs_db(tmp_path: Path) -> Path:
    return _write_sessions_db(tmp_path / "runs.db")


def _lines(text: str) -> list[str]:
    return [line for line in text.splitlines() if line.strip()]


def test_task_prints_one_line_per_trigger_kind_and_one_for_rows_without_a_trigger(runs_db, capsys):
    exit_code = main(["task", TASK, "--db", str(runs_db)])

    out = capsys.readouterr().out
    assert exit_code == EXIT_OK
    by_label = {line.split(":", 1)[0]: line for line in _lines(out) if ":" in line}
    assert "sessions=1 cost_usd=1.5000 duration_ms=1000 input_tokens=100 output_tokens=101" in by_label["first_attempt"]
    assert "sessions=2 cost_usd=3.0000 duration_ms=2500 input_tokens=200" in by_label["task_verify_red"]
    assert "sessions_without_tokens=1" in by_label["task_verify_red"]
    assert "sessions=1 cost_usd=3.0000 duration_ms=4000" in by_label["review_issues"]
    assert "sessions=1 cost_usd=0.5000" in by_label["escalation"]
    assert "sessions=1 cost_usd=4.0000" in by_label["merge_red"]
    assert "sessions=1 cost_usd=9.0000 duration_ms=9000 input_tokens=900" in by_label["not recorded"]
    assert "conflict" not in by_label


REFERENCES = {
    "event": (["--event-id", "10"], [2, 3]),
    "escalation": (["--escalation-id", "esc-7-1"], [5]),
    "merge-request": (["--merge-request-id", "req-1"], [6]),
    "review-cycle": (["--review-cycle", "1", "--task", TASK], [4]),
}


@pytest.mark.parametrize(("reference", "expected_rows"), REFERENCES.values(), ids=REFERENCES.keys())
def test_caused_by_lists_the_sessions_a_reference_caused(runs_db, capsys, reference, expected_rows):
    exit_code = main(["caused-by", *reference, "--db", str(runs_db)])

    out = capsys.readouterr().out
    assert exit_code == EXIT_OK
    lines = _lines(out)
    assert [int(line.split()[0]) for line in lines if line[0].isdigit()] == expected_rows


def test_caused_by_names_role_site_cost_tokens_and_duration(runs_db, capsys):
    main(["caused-by", "--event-id", "10", "--db", str(runs_db)])

    with_tokens, without_tokens = [line for line in _lines(capsys.readouterr().out) if line[0].isdigit()]
    for field in (
        "role=debugger", "site=debugger", "kind=task_verify_red", "cost_usd=2.2500",
        "duration_ms=2000", "input_tokens=200", "output_tokens=201",
        "cache_read_tokens=202", "cache_create_tokens=203",
    ):
        assert field in with_tokens
    assert "tokens=unreported" in without_tokens


def test_task_json_is_one_object_of_totals_per_kind(runs_db, capsys):
    exit_code = main(["task", TASK, "--db", str(runs_db), "--json"])

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == EXIT_OK
    assert payload["task_id"] == TASK
    assert list(payload["by_kind"]) == ["first_attempt", "task_verify_red", "merge_red", "review_issues", "escalation"]
    assert payload["by_kind"]["task_verify_red"]["sessions"] == 2
    assert payload["by_kind"]["task_verify_red"]["sessions_without_tokens"] == 1
    assert payload["not_recorded"]["cost_usd"] == 9.0


def test_caused_by_json_is_one_object_listing_the_sessions(runs_db, capsys):
    exit_code = main(["caused-by", "--merge-request-id", "req-1", "--db", str(runs_db), "--json"])

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == EXIT_OK
    assert payload["reference"] == {"merge_request_id": "req-1"}
    [session] = payload["sessions"]
    assert session["event_id"] == 6
    assert session["role"] == "steward"
    assert session["trigger"] == MERGE_RED.to_event_data()
    assert session["tokens"]["input_tokens"] == 700


@pytest.mark.parametrize(
    "argv",
    [
        pytest.param(["task", "404"], id="task-without-sessions"),
        pytest.param(["caused-by", "--event-id", "99"], id="event-that-caused-nothing"),
        pytest.param(["caused-by", "--review-cycle", "2", "--task", TASK], id="cycle-without-sessions"),
    ],
)
def test_no_matching_sessions_says_why_on_stderr_and_prints_nothing(runs_db, capsys, argv):
    exit_code = main([*argv, "--db", str(runs_db)])

    captured = capsys.readouterr()
    assert exit_code == EXIT_NO_SESSIONS
    assert captured.out == ""
    assert "no " in captured.err and str(runs_db) in captured.err


def test_a_missing_runs_db_is_reported_absent(tmp_path, capsys):
    missing = tmp_path / "nowhere" / "runs.db"

    exit_code = main(["task", TASK, "--db", str(missing)])

    captured = capsys.readouterr()
    assert exit_code == EXIT_UNREADABLE
    assert captured.out == ""
    assert "absent" in captured.err and str(missing) in captured.err


def test_a_file_that_is_not_a_runs_db_is_reported_unreadable(tmp_path, capsys):
    not_a_db = tmp_path / "runs.db"
    not_a_db.write_text("not a database\n")

    exit_code = main(["caused-by", "--event-id", "1", "--db", str(not_a_db)])

    captured = capsys.readouterr()
    assert exit_code == EXIT_UNREADABLE
    assert captured.out == ""
    assert "unreadable" in captured.err and str(not_a_db) in captured.err


def test_a_row_breaking_the_trigger_invariants_is_reported_unreadable(tmp_path, capsys):
    broken = _session(1, None, role="debugger", cost=1.0, duration=1)
    broken["data"] = {"trigger": {"kind": "review_issues", "review_cycle": 1, "site": "debugger"}}
    db = write_runs_db_fixture(tmp_path / "runs.db", events=(broken,))

    exit_code = main(["task", TASK, "--db", str(db)])

    captured = capsys.readouterr()
    assert exit_code == EXIT_UNREADABLE
    assert captured.out == ""
    assert "events row 1" in captured.err


def test_project_root_reads_that_checkouts_runs_db(tmp_path, capsys):
    root = tmp_path / "checkout"
    db = root / "data" / "orchestrator" / "runs.db"
    db.parent.mkdir(parents=True)
    _write_sessions_db(db)

    exit_code = main(["task", TASK, "--project-root", str(root), "--json"])

    assert exit_code == EXIT_OK
    assert json.loads(capsys.readouterr().out)["db"] == str(db.resolve())


@pytest.mark.parametrize(
    "argv",
    [
        pytest.param(["caused-by", "--review-cycle", "1", "--db", "runs.db"], id="cycle-without-task"),
        pytest.param(["caused-by", "--task", TASK, "--db", "runs.db"], id="task-without-cycle"),
        pytest.param(["caused-by", "--db", "runs.db"], id="no-reference"),
        pytest.param(["caused-by", "--event-id", "1", "--escalation-id", "e", "--db", "runs.db"], id="two-references"),
        pytest.param(["caused-by", "--event-id", "0", "--db", "runs.db"], id="event-id-below-one"),
        pytest.param(["task", TASK, "--db", "runs.db", "--project-root", "."], id="both-sources"),
        pytest.param(["task", TASK], id="no-source"),
    ],
)
def test_a_malformed_command_line_is_a_usage_error(argv):
    with pytest.raises(SystemExit) as exited:
        main(argv)

    assert exited.value.code == 2
