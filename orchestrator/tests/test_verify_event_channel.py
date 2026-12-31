"""Tests for orchestrator.verify_event_channel: DF's reader and writer of reify's
REIFY_VERIFY_EVENT_LOG verify event channel (reify PRD run-all-runner-infra-harness
§4 C2/C3, as amended by reify retro-critic ruling R1).

Every present channel is composed the way production writes it: DF's own
``channel_open`` header, then real producer bytes from
``fixtures/reify_verify_event_channel`` (see its PROVENANCE.md).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import shutil
import stat
import sys
import tempfile
import threading
from collections.abc import Callable, Coroutine
from pathlib import Path

import pytest
from _audit_stall import AuditStall, stalling_first_audit_event
from _orch_helpers import MERGE_RESULT_TIMEOUT, wait_responsive
from _poll_responsive import poll_responsive

from orchestrator.build_cache_facts import BuildCacheFacts, CacheBackend, from_event
from orchestrator.verify_categories import FailureCategory, IncompleteRunCause
from orchestrator.verify_classify import classify_failure
from orchestrator.verify_cmd import ToolKind
from orchestrator.verify_event_channel import (
    VERIFY_EVENT_LOG_ENV,
    MemberOutcome,
    VerifyEventChannel,
    VerifyEventLog,
    allocate_verify_event_log,
    allocate_verify_event_log_off_loop,
    encode_channel_open,
    parse_verify_event_channel,
    read_verify_event_channel,
)

FIXTURES = Path(__file__).parent / 'fixtures' / 'reify_verify_event_channel'
OTHER_FIXTURES = Path(__file__).parent / 'fixtures'
C2_LINE_CAP = 4000


def fixture_bytes(name: str) -> bytes:
    return (FIXTURES / name).read_bytes()


def header(verify_id: str, role: str = 'task') -> bytes:
    return encode_channel_open(role=role, verify_id=verify_id)


def record(**fields: object) -> bytes:
    return json.dumps({'v': 1, 'ts_ns': 1, 'pid': 1, **fields}).encode() + b'\n'


def run_start() -> bytes:
    return record(event='run_start', run_id='r', scope='all', branch='pool', discovered=1)


def run_finish(**overrides: object) -> bytes:
    fields: dict[str, object] = {
        'discovered': 1, 'failures': 1, 'failed': ['x.sh'], 'flaky': [], 'skipped': [],
        'interrupted': False, 'names_omitted': 0,
    }
    fields.update(overrides)
    return record(event='run_finish', **fields)


def parse(data: bytes) -> VerifyEventChannel:
    return parse_verify_event_channel(data, verify_id='V')


POOL = 'run_all-pool.events.jsonl'
SERIAL = 'run_all-serial.events.jsonl'
SLOT_FATAL = 'slot_timeout-fatal.events.jsonl'
SLOT_SOFT = 'slot_timeout-soft.events.jsonl'
BUILD_CACHE = 'build_cache.events.jsonl'


def test_env_var_name_is_reifys() -> None:
    assert VERIFY_EVENT_LOG_ENV == 'REIFY_VERIFY_EVENT_LOG'


# (a) header shape -----------------------------------------------------------


def test_channel_open_header_is_one_c2_v1_line() -> None:
    line = encode_channel_open(role='task', verify_id='abc')

    assert line.endswith(b'\n')
    assert line.count(b'\n') == 1
    assert len(line) < C2_LINE_CAP
    decoded = json.loads(line)
    assert type(decoded['v']) is int and decoded['v'] == 1
    assert decoded['event'] == 'channel_open'
    assert decoded['role'] == 'task'
    assert decoded['verify_id'] == 'abc'
    assert type(decoded['ts_ns']) is int
    assert type(decoded['pid']) is int


# (b) present captures ------------------------------------------------------


@pytest.mark.parametrize('producer', [POOL, SERIAL])
def test_header_plus_captured_run_all_channel_is_present(producer: str) -> None:
    channel = parse(header('V') + fixture_bytes(producer))

    assert channel.present is True
    assert channel.run_starts == 1
    assert channel.fatal_slot_timeouts == 0
    assert channel.soft_slot_timeouts == 0
    assert channel.skipped_lines == 0
    assert channel.failed_run_all_members() == ['test_fail.sh']


# (c) task-role shape: the header alone makes the channel present -----------


def test_header_alone_is_present_but_names_no_run_all_members() -> None:
    channel = parse(header('V'))

    assert channel.present is True
    assert channel.run_starts == 0
    assert channel.failed_run_all_members() is None


def test_header_plus_slot_record_without_run_start_counts_the_timeout() -> None:
    channel = parse(header('V') + fixture_bytes(SLOT_FATAL))

    assert channel.present is True
    assert channel.run_starts == 0
    assert channel.fatal_slot_timeouts == 1


# (d) C3 rule 1 absence -----------------------------------------------------


@pytest.mark.parametrize(
    'data',
    [
        pytest.param(b'', id='empty'),
        pytest.param(fixture_bytes(POOL), id='run_start-without-header'),
        pytest.param(fixture_bytes(SLOT_FATAL), id='slot-record-without-header'),
        pytest.param(header('OTHER') + fixture_bytes(POOL), id='another-verifys-header'),
        pytest.param(
            json.dumps({
                'v': 2, 'ts_ns': 1, 'pid': 1, 'event': 'channel_open',
                'role': 'task', 'verify_id': 'V',
            }).encode() + b'\n',
            id='header-v2',
        ),
    ],
)
def test_channel_without_this_verifys_header_is_absent(data: bytes) -> None:
    channel = parse(data)

    assert channel.present is False
    assert channel.failed_run_all_members() is None


def test_absent_channel_still_counts_the_facts_it_saw() -> None:
    assert parse(fixture_bytes(POOL)).run_starts == 1


def test_reading_a_missing_path_is_absent(tmp_path: Path) -> None:
    channel = read_verify_event_channel(tmp_path / 'nope.jsonl', verify_id='V')

    assert channel.present is False
    assert channel.failed_run_all_members() is None


def test_reading_a_directory_is_absent(tmp_path: Path) -> None:
    channel = read_verify_event_channel(tmp_path, verify_id='V')

    assert channel.present is False
    assert channel.failed_run_all_members() is None


def test_reading_a_real_file_parses_it(tmp_path: Path) -> None:
    path = tmp_path / 'channel.jsonl'
    path.write_bytes(header('V') + fixture_bytes(POOL))

    channel = read_verify_event_channel(path, verify_id='V')

    assert channel.present is True
    assert channel.failed_run_all_members() == ['test_fail.sh']


# (e) D4: torn and malformed lines are skipped, every other record honoured --


def test_torn_final_line_is_skipped_and_the_rest_honoured() -> None:
    pool = fixture_bytes(POOL)
    finish_line = pool.rstrip(b'\n').rsplit(b'\n', 1)[1]
    assert b'"run_finish"' in finish_line

    channel = parse(header('V') + pool + finish_line[:40])

    assert channel.skipped_lines == 1
    assert channel.present is True
    assert channel.failed_run_all_members() == ['test_fail.sh']


@pytest.mark.parametrize(
    'bad_line',
    [
        pytest.param(b'not json at all', id='garbage'),
        pytest.param(b'[1, 2, 3]', id='json-array'),
        pytest.param(json.dumps({'v': 2, 'event': 'run_start'}).encode(), id='v2'),
        pytest.param(json.dumps({'v': '1', 'event': 'run_start'}).encode(), id='v-string'),
        pytest.param(json.dumps({'event': 'run_start'}).encode(), id='no-v'),
    ],
)
def test_malformed_middle_line_is_skipped(bad_line: bytes) -> None:
    pool = fixture_bytes(POOL)

    channel = parse(header('V') + bad_line + b'\n' + pool)

    assert channel.skipped_lines == 1
    assert channel.present is True
    assert channel.run_starts == 1
    assert channel.failed_run_all_members() == ['test_fail.sh']


def test_blank_lines_are_not_skipped_lines() -> None:
    channel = parse(header('V') + b'\n\n' + fixture_bytes(POOL) + b'\n')

    assert channel.skipped_lines == 0
    assert channel.failed_run_all_members() == ['test_fail.sh']


# (f) slot_timeout counts: only disposition == 'fatal' / 'soft' --------------


def test_fatal_and_soft_slot_timeouts_are_counted_separately() -> None:
    channel = parse(
        header('V') + fixture_bytes(POOL) + fixture_bytes(SLOT_FATAL) + fixture_bytes(SLOT_SOFT)
    )

    assert channel.fatal_slot_timeouts == 1
    assert channel.soft_slot_timeouts == 1


@pytest.mark.parametrize(
    'disposition_fields',
    [
        pytest.param({'disposition': 'FATAL'}, id='upper-case'),
        pytest.param({}, id='missing'),
    ],
)
def test_slot_timeout_without_exact_disposition_counts_in_neither(
    disposition_fields: dict[str, str],
) -> None:
    slot = record(event='slot_timeout', reason='test_slot', slots=8, waited=1800, **disposition_fields)

    channel = parse(header('V') + slot)

    assert channel.fatal_slot_timeouts == 0
    assert channel.soft_slot_timeouts == 0


# (g) C3 rule 3 narrowing ----------------------------------------------------


@pytest.mark.parametrize(
    'producer',
    [
        pytest.param(run_start() + run_finish(interrupted=True), id='interrupted-true'),
        pytest.param(run_start() + run_finish(interrupted=None), id='interrupted-null'),
        pytest.param(run_start() + run_finish(names_omitted=1), id='names-omitted'),
        pytest.param(run_start() + run_finish(failed='x.sh'), id='failed-not-a-list'),
        pytest.param(run_start() + run_finish(failed=['x.sh', 3]), id='failed-not-all-str'),
        pytest.param(run_start(), id='run-start-without-finish'),
        pytest.param(run_finish(), id='run-finish-without-start'),
        pytest.param(run_start() + run_start() + run_finish(), id='two-starts-one-finish'),
    ],
)
def test_incomplete_run_plan_refuses_to_narrow(producer: bytes) -> None:
    assert parse(header('V') + producer).failed_run_all_members() == []


def test_two_complete_runs_union_failed_in_first_seen_order() -> None:
    producer = (
        run_start() + run_finish(failed=['b.sh', 'a.sh'])
        + run_start() + run_finish(failed=['a.sh', 'c.sh'])
    )

    assert parse(header('V') + producer).failed_run_all_members() == ['b.sh', 'a.sh', 'c.sh']


def test_complete_run_with_no_failures_gives_empty() -> None:
    producer = run_start() + run_finish(failed=[], failures=0)

    assert parse(header('V') + producer).failed_run_all_members() == []


# (h) did the run_all run complete? -------------------------------------------


def member_finish(member: str, rc: int, attempt: int = 1) -> bytes:
    verdict = 'PASS' if rc == 0 else 'FAIL'
    return record(
        event='member_finish', member=member, attempt=attempt, rc=rc, verdict=verdict,
        duration_ms=1, fail_detail=[], fail_detail_omitted=0,
    )


@pytest.mark.parametrize('rc', [124, 137], ids=['term', 'kill'])
def test_every_failed_member_killed_is_member_killed(rc: int) -> None:
    producer = (
        run_start() + member_finish('a.sh', rc) + member_finish('b.sh', 0)
        + run_finish(failed=['a.sh'])
    )

    assert parse(header('V') + producer).incomplete_run_cause() is (
        IncompleteRunCause.MEMBER_KILLED
    )


def test_one_completed_failure_beside_a_killed_member_is_a_verdict() -> None:
    producer = (
        run_start() + member_finish('a.sh', 124) + member_finish('b.sh', 1)
        + run_finish(failed=['a.sh', 'b.sh'])
    )

    assert parse(header('V') + producer).incomplete_run_cause() is None


@pytest.mark.defect('followup:11000:esc-11000-3-member-killed-truncated')
@pytest.mark.parametrize(
    'producer',
    [
        pytest.param(
            run_start() + member_finish('a.sh', 124)
            + run_finish(failed=['a.sh'], names_omitted=1),
            id='names-omitted',
        ),
        pytest.param(
            run_start() + member_finish('a.sh', 124)
            + run_finish(failed=['a.sh'], interrupted=None),
            id='interrupted-null',
        ),
        pytest.param(
            run_start() + member_finish('a.sh', 124) + run_finish(failed=['a.sh'])
            + run_start() + member_finish('a.sh', 124)
            + run_finish(failed=['a.sh'], names_omitted=1),
            id='one-of-two-runs-truncated',
        ),
        pytest.param(
            member_finish('a.sh', 124) + run_finish(failed=['a.sh']),
            id='run-finish-without-start',
        ),
    ],
)
def test_a_truncated_failed_list_never_claims_member_killed(producer: bytes) -> None:
    assert parse(header('V') + producer).incomplete_run_cause() is None


def test_the_last_attempt_decides_whether_a_member_finished() -> None:
    producer = (
        run_start()
        + member_finish('a.sh', 124, attempt=1) + member_finish('a.sh', 1, attempt=2)
        + run_finish(failed=['a.sh'])
    )

    assert parse(header('V') + producer).incomplete_run_cause() is None


@pytest.mark.parametrize(
    'producer',
    [
        pytest.param(run_start(), id='run-start-without-finish'),
        pytest.param(run_start() + run_finish(interrupted=True), id='interrupted-finish'),
    ],
)
def test_an_unfinished_or_interrupted_run_is_run_interrupted(producer: bytes) -> None:
    assert parse(header('V') + producer).incomplete_run_cause() is (
        IncompleteRunCause.RUN_INTERRUPTED
    )


@pytest.mark.parametrize(
    'data',
    [
        pytest.param(
            header('V') + run_start() + member_finish('a.sh', 1) + run_finish(failed=['a.sh']),
            id='failures-all-exited-1',
        ),
        pytest.param(header('V'), id='no-run_all-records'),
        pytest.param(
            header('OTHER') + run_start() + member_finish('a.sh', 124)
            + run_finish(failed=['a.sh']),
            id='absent-channel',
        ),
    ],
)
def test_a_completed_or_absent_run_has_no_incomplete_cause(data: bytes) -> None:
    assert parse(data).incomplete_run_cause() is None


# (i) what one named member of a run_all did ------------------------------------

A_FINISH = run_finish(failed=[], failures=0)


@pytest.mark.parametrize(
    ('producer', 'outcome'),
    [
        pytest.param(member_finish('a.sh', 0), MemberOutcome.PASSED, id='rc-0'),
        pytest.param(member_finish('a.sh', 1), MemberOutcome.FAILED, id='rc-1'),
        pytest.param(
            member_finish('a.sh', 1, attempt=1) + member_finish('a.sh', 0, attempt=2),
            MemberOutcome.PASSED, id='failed-then-passed',
        ),
        pytest.param(
            member_finish('a.sh', 0, attempt=1) + member_finish('a.sh', 1, attempt=2),
            MemberOutcome.FAILED, id='passed-then-failed',
        ),
        pytest.param(b'', MemberOutcome.ABSENT, id='no-member-ran'),
        pytest.param(member_finish('b.sh', 1), MemberOutcome.ABSENT, id='only-another-member-ran'),
        pytest.param(member_finish('a.sh', 124), MemberOutcome.NO_VERDICT, id='killed-by-term'),
        pytest.param(member_finish('a.sh', 137), MemberOutcome.NO_VERDICT, id='killed-by-kill'),
        pytest.param(b'not json\n', MemberOutcome.NO_VERDICT, id='no-record-beside-an-unparseable-line'),
        pytest.param(
            b'not json\n' + member_finish('a.sh', 1), MemberOutcome.FAILED,
            id='recorded-beside-an-unparseable-line',
        ),
    ],
)
def test_a_finished_run_says_what_its_member_did(producer: bytes, outcome: MemberOutcome) -> None:
    channel = parse(header('V') + run_start() + producer + A_FINISH)

    assert channel.member_outcome('a.sh') is outcome


@pytest.mark.parametrize(
    'data',
    [
        pytest.param(header('V') + run_start() + member_finish('a.sh', 1), id='run-start-without-finish'),
        pytest.param(
            header('V') + run_start() + member_finish('a.sh', 1) + run_finish(interrupted=True),
            id='interrupted-finish',
        ),
        pytest.param(header('V'), id='header-alone'),
        pytest.param(
            header('OTHER') + run_start() + member_finish('a.sh', 1) + A_FINISH, id='absent-channel',
        ),
    ],
)
def test_a_run_that_did_not_finish_here_says_nothing_of_a_member(data: bytes) -> None:
    assert parse(data).member_outcome('a.sh') is MemberOutcome.NO_VERDICT


def test_a_one_member_run_whose_finish_omits_names_still_shows_that_members_failure() -> None:
    channel = parse(
        header('V') + run_start() + member_finish('a.sh', 1)
        + run_finish(failed=['a.sh'], skipped=['b.sh', 'c.sh'], names_omitted=229)
    )

    assert channel.failed_run_all_members() == []
    assert channel.member_outcome('a.sh') is MemberOutcome.FAILED


# (j) build_cache records (canonical-build-path PRD C6) -----------------------


def build_cache_fact() -> BuildCacheFacts:
    parsed = from_event(json.loads(fixture_bytes(BUILD_CACHE)))
    assert parsed is not None
    return parsed


def test_header_plus_build_cache_record_carries_its_facts() -> None:
    channel = parse(header('V') + fixture_bytes(BUILD_CACHE))

    assert channel.build_cache == (build_cache_fact(),)
    assert channel.skipped_lines == 0


def test_two_build_cache_records_give_two_facts_in_order() -> None:
    second = json.loads(fixture_bytes(BUILD_CACHE))
    second['backend'] = 'local_fallback'
    second['reason'] = 'store_unreachable'
    channel = parse(header('V') + fixture_bytes(BUILD_CACHE) + fixture_bytes(BUILD_CACHE) + record(**second))

    assert channel.build_cache == (build_cache_fact(), build_cache_fact(), from_event(second))
    assert channel.build_cache[2].backend is CacheBackend.LOCAL_FALLBACK


def test_build_cache_record_outside_the_vocabulary_is_dropped_but_not_skipped() -> None:
    bad = json.loads(fixture_bytes(BUILD_CACHE))
    bad['backend'] = 'bogus'
    channel = parse(header('V') + record(**bad) + fixture_bytes(BUILD_CACHE))

    assert channel.build_cache == (build_cache_fact(),)
    assert channel.skipped_lines == 0


@pytest.mark.parametrize('producer', [POOL, SERIAL])
def test_build_cache_record_beside_run_all_changes_no_run_all_fact(producer: str) -> None:
    without = parse(header('V') + fixture_bytes(producer))
    with_it = parse(header('V') + fixture_bytes(producer) + fixture_bytes(BUILD_CACHE))

    assert with_it.run_starts == without.run_starts
    assert with_it.failed_run_all_members() == without.failed_run_all_members()
    assert with_it.incomplete_run_cause() == without.incomplete_run_cause()


def test_no_build_cache_record_gives_no_facts() -> None:
    assert parse(header('V') + fixture_bytes(POOL)).build_cache == ()
    assert VerifyEventChannel().build_cache == ()


# allocator: VerifyEventLog / allocate_verify_event_log -----------------------


def test_allocated_log_holds_only_this_verifys_header_and_is_removed_after(
    tmp_path: Path,
) -> None:
    with allocate_verify_event_log(role='task', directory=tmp_path) as log:
        assert isinstance(log, VerifyEventLog)
        assert log.path is not None
        path = log.path
        assert path.is_absolute()
        assert path.is_file()
        assert path.parent == tmp_path
        assert isinstance(log.verify_id, str) and log.verify_id

        lines = path.read_bytes().splitlines()
        assert len(lines) == 1
        written = json.loads(lines[0])
        assert written['event'] == 'channel_open'
        assert written['role'] == 'task'
        assert written['verify_id'] == log.verify_id

        channel = log.read()
        assert channel.present is True
        assert channel.run_starts == 0
        assert channel.failed_run_all_members() is None

        base = {'A': '1'}
        exported = log.export_into(base)
        assert exported is not base
        assert exported == {'A': '1', VERIFY_EVENT_LOG_ENV: str(path)}
        assert base == {'A': '1'}

    assert not path.exists()


def test_allocated_log_is_removed_when_the_block_raises(tmp_path: Path) -> None:
    with (
        pytest.raises(RuntimeError, match='boom'),
        allocate_verify_event_log(role='task', directory=tmp_path) as log,
    ):
        assert log.path is not None and log.path.is_file()
        raise RuntimeError('boom')

    assert list(tmp_path.iterdir()) == []


def test_producer_deleting_the_log_is_tolerated(tmp_path: Path) -> None:
    with allocate_verify_event_log(role='task', directory=tmp_path) as log:
        assert log.path is not None
        log.path.unlink()

        assert log.read().present is False


def test_export_overrides_an_operator_supplied_channel(tmp_path: Path) -> None:
    with allocate_verify_event_log(role='task', directory=tmp_path) as log:
        exported = log.export_into({VERIFY_EVENT_LOG_ENV: str(tmp_path / 'operator.jsonl')})

        assert exported[VERIFY_EVENT_LOG_ENV] == str(log.path)


def test_nested_allocations_are_distinct(tmp_path: Path) -> None:
    with (
        allocate_verify_event_log(role='task', directory=tmp_path) as outer,
        allocate_verify_event_log(role='task', directory=tmp_path) as inner,
    ):
        assert outer.path != inner.path
        assert outer.verify_id != inner.verify_id


def test_producer_bytes_appended_to_the_log_are_read(tmp_path: Path) -> None:
    with allocate_verify_event_log(role='task', directory=tmp_path) as log:
        assert log.path is not None
        with log.path.open('ab') as channel_file:
            channel_file.write(fixture_bytes(POOL))

        channel = log.read()

    assert channel.present is True
    assert channel.failed_run_all_members() == ['test_fail.sh']


def test_allocated_header_carries_the_role(tmp_path: Path) -> None:
    with allocate_verify_event_log(role='merge', directory=tmp_path) as log:
        assert log.path is not None
        assert json.loads(log.path.read_bytes())['role'] == 'merge'


def test_failed_allocation_fails_open_to_a_masked_channel(tmp_path: Path) -> None:
    with allocate_verify_event_log(role='task', directory=tmp_path / 'missing') as log:
        assert log.path is None
        assert log.export_into({VERIFY_EVENT_LOG_ENV: '/tmp/x', 'A': '1'}) == {
            'A': '1', VERIFY_EVENT_LOG_ENV: '',
        }
        assert log.read().present is False


def test_failed_allocation_runs_the_leg_with_no_exception_in_flight(tmp_path: Path) -> None:
    with (
        pytest.raises(RuntimeError, match='leg failed') as raised,
        allocate_verify_event_log(role='task', directory=tmp_path / 'missing') as log,
    ):
        assert log.path is None
        in_flight = sys.exc_info()
        raise RuntimeError('leg failed')

    assert in_flight == (None, None, None)
    assert raised.value.__context__ is None


@pytest.fixture
def shared_temp_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    shared = tmp_path / 'shared'
    shared.mkdir()
    monkeypatch.setattr(tempfile, 'tempdir', str(shared))
    return shared


def test_default_allocations_share_one_private_directory_under_the_temp_dir(
    shared_temp_dir: Path,
) -> None:
    with (
        allocate_verify_event_log(role='task') as a,
        allocate_verify_event_log(role='merge') as b,
    ):
        assert a.path is not None and b.path is not None
        assert a.path != b.path
        [entry] = list(shared_temp_dir.iterdir())
        assert entry.is_dir()
        assert stat.S_IMODE(entry.stat().st_mode) == 0o700
        assert a.path.parent == b.path.parent == entry
        assert a.read().present and b.read().present
        channel_dir = entry

    assert list(channel_dir.iterdir()) == []
    assert list(shared_temp_dir.iterdir()) == [channel_dir]
    with allocate_verify_event_log(role='task') as c:
        assert c.path is not None
        assert c.path.parent == channel_dir


def test_a_removed_channel_directory_is_recreated_on_the_next_allocation(
    shared_temp_dir: Path,
) -> None:
    with allocate_verify_event_log(role='task') as first:
        assert first.path is not None
        first_dir = first.path.parent
    shutil.rmtree(first_dir)

    with allocate_verify_event_log(role='task') as log:
        assert log.path is not None
        assert log.path.parent == first_dir
        assert stat.S_IMODE(first_dir.stat().st_mode) == 0o700
        assert list(shared_temp_dir.iterdir()) == [first_dir]
        assert log.read().present


def _make_world_writable(channel_dir: Path, tmp_path: Path) -> None:
    channel_dir.chmod(0o777)


def _replace_with_a_symlink_to_a_private_dir(channel_dir: Path, tmp_path: Path) -> None:
    elsewhere = tmp_path / 'elsewhere'
    elsewhere.mkdir(mode=0o700)
    channel_dir.rmdir()
    channel_dir.symlink_to(elsewhere)


@pytest.mark.parametrize(
    'squat', [_make_world_writable, _replace_with_a_symlink_to_a_private_dir],
)
def test_a_channel_directory_not_private_to_this_user_fails_open_without_writing_into_it(
    shared_temp_dir: Path, tmp_path: Path, squat: Callable[[Path, Path], None],
) -> None:
    with allocate_verify_event_log(role='task') as first:
        assert first.path is not None
        channel_dir = first.path.parent
    squat(channel_dir, tmp_path)

    with allocate_verify_event_log(role='task') as log:
        assert log.path is None
        assert log.export_into({VERIFY_EVENT_LOG_ENV: 'ambient'})[VERIFY_EVENT_LOG_ENV] == ''
        assert list(channel_dir.iterdir()) == []


def test_a_missing_temp_dir_fails_open_to_a_masked_channel(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(tempfile, 'tempdir', str(tmp_path / 'missing'))

    with allocate_verify_event_log(role='task') as log:
        assert log.path is None
        assert log.export_into({VERIFY_EVENT_LOG_ENV: 'ambient'})[VERIFY_EVENT_LOG_ENV] == ''


# allocate_verify_event_log_off_loop: every channel filesystem op off the event loop

CHANNEL_FILE_FRAGMENT = 'df-verify-events-'


async def _create(directory: Path, arm: Callable[[], None]) -> None:
    arm()
    async with allocate_verify_event_log_off_loop(role='task', directory=directory):
        pass


async def _read(directory: Path, arm: Callable[[], None]) -> None:
    async with allocate_verify_event_log_off_loop(role='task', directory=directory) as log:
        arm()
        await log.read_off_loop()


async def _remove(directory: Path, arm: Callable[[], None]) -> None:
    async with allocate_verify_event_log_off_loop(role='task', directory=directory):
        arm()


@pytest.mark.parametrize(
    ('event', 'leg'),
    [('tempfile.mkstemp', _create), ('open', _read), ('os.remove', _remove)],
    ids=['create', 'read', 'remove'],
)
@pytest.mark.asyncio
async def test_each_channel_filesystem_op_runs_off_the_event_loop(
    tmp_path: Path, event: str, leg: Callable[[Path, Callable[[], None]], Coroutine[None, None, None]],
) -> None:
    loop_thread = threading.get_ident()
    armed: list[AuditStall] = []
    with contextlib.ExitStack() as stalls:
        def arm() -> None:
            armed.append(stalls.enter_context(stalling_first_audit_event(
                event, path_fragment=CHANNEL_FILE_FRAGMENT, loop_thread=loop_thread,
            )))

        task = asyncio.create_task(leg(tmp_path, arm))
        await poll_responsive(
            lambda: bool(armed) and armed[0].reached(),
            timeout=MERGE_RESULT_TIMEOUT, label=f'the channel {event} to be reached',
        )
        [stall] = armed
        assert not stall.blocked_loop, f'the channel {event} ran on the event loop thread'
        stall.release()
        await wait_responsive(task, timeout=MERGE_RESULT_TIMEOUT, label=f'the leg to end once its {event} is released')


async def _yield_to_the_loop(times: int) -> None:
    for _ in range(times):
        await asyncio.sleep(0)


def _channel_files(directory: Path) -> list[Path]:
    return list(directory.glob(f'{CHANNEL_FILE_FRAGMENT}*'))


@pytest.mark.asyncio
async def test_a_leg_cancelled_while_its_channel_is_being_created_leaves_no_channel(
    tmp_path: Path,
) -> None:
    async def leg() -> None:
        async with allocate_verify_event_log_off_loop(role='task', directory=tmp_path):
            pytest.fail('the leg body ran although the leg was cancelled while its channel was being created')

    with stalling_first_audit_event(
        'tempfile.mkstemp', path_fragment=CHANNEL_FILE_FRAGMENT, loop_thread=threading.get_ident(),
    ) as stall:
        task = asyncio.create_task(leg())
        await poll_responsive(stall.reached, timeout=MERGE_RESULT_TIMEOUT, label='the channel create to be reached')
        assert not stall.blocked_loop, 'the channel create ran on the event loop thread'
        task.cancel()
        await _yield_to_the_loop(5)

        assert not task.done(), 'the leg ended while its channel was still being created'
        stall.release()
        await wait_responsive(asyncio.wait([task]), timeout=MERGE_RESULT_TIMEOUT, label='the cancelled leg to end')

    assert task.cancelled()
    assert _channel_files(tmp_path) == []


@pytest.mark.asyncio
async def test_a_leg_cancelled_again_while_its_channel_is_being_removed_ends_only_once_it_is_gone(
    tmp_path: Path,
) -> None:
    paths: list[Path] = []
    in_body = asyncio.Event()

    async def leg() -> None:
        async with allocate_verify_event_log_off_loop(role='task', directory=tmp_path) as log:
            assert log.path is not None
            paths.append(log.path)
            in_body.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(leg())
    await wait_responsive(in_body.wait(), timeout=MERGE_RESULT_TIMEOUT, label='the leg to reach its body')
    with stalling_first_audit_event(
        'os.remove', path_fragment=CHANNEL_FILE_FRAGMENT, loop_thread=threading.get_ident(),
    ) as stall:
        task.cancel()
        await poll_responsive(stall.reached, timeout=MERGE_RESULT_TIMEOUT, label='the channel remove to be reached')
        assert not stall.blocked_loop, 'the channel remove ran on the event loop thread'
        task.cancel()
        await _yield_to_the_loop(5)

        assert not task.done(), 'the leg ended while its channel was still being removed'
        stall.release()
        await wait_responsive(asyncio.wait([task]), timeout=MERGE_RESULT_TIMEOUT, label='the leg to end once its channel is removed')

    assert task.cancelled()
    [path] = paths
    assert not path.exists()


@pytest.mark.asyncio
async def test_the_off_loop_allocator_yields_a_headed_channel_and_removes_it_on_exit(
    tmp_path: Path,
) -> None:
    async with allocate_verify_event_log_off_loop(role='merge', directory=tmp_path) as log:
        assert isinstance(log, VerifyEventLog)
        assert log.path is not None
        path = log.path
        assert path.parent == tmp_path
        [line] = path.read_bytes().splitlines()
        written = json.loads(line)
        assert written['event'] == 'channel_open'
        assert written['role'] == 'merge'
        assert written['verify_id'] == log.verify_id
        assert (await log.read_off_loop()).present is True
        assert log.export_into({'A': '1'}) == {'A': '1', VERIFY_EVENT_LOG_ENV: str(path)}

    assert not path.exists()


@pytest.mark.asyncio
async def test_the_off_loop_allocator_fails_open_to_a_masked_channel(tmp_path: Path) -> None:
    async with allocate_verify_event_log_off_loop(role='task', directory=tmp_path / 'missing') as log:
        assert log.path is None
        assert log.export_into({VERIFY_EVENT_LOG_ENV: '/tmp/x', 'A': '1'}) == {
            'A': '1', VERIFY_EVENT_LOG_ENV: '',
        }
        assert await log.read_off_loop() == VerifyEventChannel()


# classify_failure: C3 rule 4 (present channel decides SEMAPHORE_TIMEOUT) and
# rule 2 (absent channel: the text arms, unchanged) ----------------------------

TOOLS = [ToolKind.OPAQUE, ToolKind.PYTEST, ToolKind.CARGO_TEST]
SEMAPHORE = FailureCategory.SEMAPHORE_TIMEOUT
POOL_LOG = 'run_all-pool.log'
SERIAL_LOG = 'run_all-serial.log'
ORDINARY_FAILURE = 'FAILED tests/test_x.py::test_y - AssertionError\n'
ENOSPC = 'error: No space left on device (os error 28)'


def fixture_text(name: str) -> str:
    return (FIXTURES / name).read_text()


def present(*producer_files: str) -> VerifyEventChannel:
    channel = parse(header('V') + b''.join(fixture_bytes(f) for f in producer_files))
    assert channel.present is True
    return channel


FATAL_SENTINEL = fixture_text('slot_timeout-fatal.stderr.txt').rstrip('\n')
LIVE_MARKER_LINES = {
    'fatal-sentinel': FATAL_SENTINEL,
    'lib_test_semaphore':
        'lib_test_semaphore.sh: failed to acquire test slot within 1800s (LOCK=/tmp/x, N=8)',
    'cargo-test-occt-gated':
        'ERROR: cargo-test-occt-gated.sh: failed to acquire OCCT slot within 1800s '
        '(LOCK=/tmp/x, N=1)',
    'lib_lane_x_flock':
        'lib_lane_x_flock.sh: failed to acquire Lane-X lock within 600s (LOCK=/tmp/x)',
}
LIVE_MARKERS = [pytest.param(line, id=name) for name, line in LIVE_MARKER_LINES.items()]


def splice_into_block(log: str, member: str, verdict: str, inserted: str) -> str:
    """Insert ``inserted`` as the first interior line of ``member``'s run_all block."""
    lines = log.splitlines(keepends=True)
    open_at = lines.index(f'--- Running: {member} ---\n')
    close_at = lines.index(f'  RESULT: {verdict} ({member})\n')
    assert open_at < close_at
    return ''.join([*lines[: open_at + 1], inserted + '\n', *lines[open_at + 1 :]])


def classify(
    tool: ToolKind, text: str, channel: VerifyEventChannel | None, *, rc: int = 1,
    timed_out: bool = False,
) -> FailureCategory:
    return classify_failure(tool, rc, text, timed_out, event_channel=channel)


@pytest.mark.parametrize('tool', TOOLS)
@pytest.mark.parametrize('marker', LIVE_MARKERS)
def test_live_marker_alone_is_a_semaphore_timeout_without_a_channel(
    marker: str, tool: ToolKind,
) -> None:
    assert classify_failure(tool, 1, marker + '\n', False) is SEMAPHORE


# D1 -------------------------------------------------------------------------


@pytest.mark.parametrize('tool', TOOLS)
def test_d1_sentinel_inside_a_passed_suite_is_not_a_semaphore_timeout(tool: ToolKind) -> None:
    text = splice_into_block(fixture_text(POOL_LOG), 'test_pass.sh', 'PASS', FATAL_SENTINEL)

    assert classify(tool, text, present(POOL)) is not SEMAPHORE


@pytest.mark.parametrize('tool', TOOLS)
@pytest.mark.parametrize('marker', LIVE_MARKERS)
def test_d1_marker_inside_a_failed_member_defers_to_the_present_channel(
    marker: str, tool: ToolKind,
) -> None:
    text = splice_into_block(fixture_text(POOL_LOG), 'test_fail.sh', 'FAIL', marker)

    assert classify(tool, text, None) is SEMAPHORE
    assert classify(tool, text, present(POOL)) is not SEMAPHORE
    if tool is ToolKind.OPAQUE:
        assert classify(tool, text, present(POOL)) is FailureCategory.TEST_FAILURE


@pytest.mark.parametrize('tool', TOOLS)
@pytest.mark.parametrize('marker', LIVE_MARKERS)
def test_d1_task_role_marker_with_header_only_channel_is_not_a_semaphore_timeout(
    marker: str, tool: ToolKind,
) -> None:
    text = marker + '\n' + ORDINARY_FAILURE

    assert classify(tool, text, None) is SEMAPHORE
    assert classify(tool, text, present()) is not SEMAPHORE


# D2 -------------------------------------------------------------------------


@pytest.mark.parametrize('tool', TOOLS)
def test_d2_fatal_record_in_a_present_channel_is_a_semaphore_timeout(tool: ToolKind) -> None:
    text = fixture_text(POOL_LOG)

    assert classify(tool, text, None) is not SEMAPHORE
    assert classify(tool, text, present(POOL, SLOT_FATAL)) is SEMAPHORE


@pytest.mark.parametrize('tool', TOOLS)
def test_d2_task_role_fatal_record_without_run_start_is_a_semaphore_timeout(
    tool: ToolKind,
) -> None:
    assert classify(tool, ORDINARY_FAILURE, None) is not SEMAPHORE
    assert classify(tool, ORDINARY_FAILURE, present(SLOT_FATAL)) is SEMAPHORE


@pytest.mark.parametrize('tool', TOOLS)
def test_soft_record_alone_is_not_a_semaphore_timeout(tool: ToolKind) -> None:
    assert classify(tool, fixture_text(POOL_LOG), present(POOL, SLOT_SOFT)) is not SEMAPHORE


@pytest.mark.parametrize('tool', TOOLS)
def test_fatal_record_wins_over_a_co_occurring_soft_one(tool: ToolKind) -> None:
    channel = present(POOL, SLOT_FATAL, SLOT_SOFT)

    assert classify(tool, fixture_text(POOL_LOG), channel) is SEMAPHORE


# arm ordering is unchanged with a present fatal channel ----------------------


@pytest.mark.parametrize('tool', TOOLS)
def test_disk_full_still_precedes_a_present_fatal_record(tool: ToolKind) -> None:
    text = ENOSPC + '\n' + ORDINARY_FAILURE

    assert classify(tool, text, present(SLOT_FATAL)) is FailureCategory.DISK_FULL


@pytest.mark.parametrize('tool', TOOLS)
def test_broken_worktree_still_precedes_a_present_fatal_record(tool: ToolKind) -> None:
    text = './scripts/verify.sh: No such file or directory\n'

    assert classify(tool, text, present(SLOT_FATAL)) is FailureCategory.ENV_TRANSIENT


@pytest.mark.parametrize('tool', TOOLS)
def test_guards_one_two_and_kill_still_precede_a_present_fatal_record(tool: ToolKind) -> None:
    channel = present(SLOT_FATAL)

    assert classify(tool, ORDINARY_FAILURE, channel, rc=0) is FailureCategory.PASSED
    assert classify(tool, ORDINARY_FAILURE, channel, timed_out=True) is (
        FailureCategory.INFRA_TIMEOUT
    )
    assert classify(tool, ORDINARY_FAILURE, channel, rc=-9) is FailureCategory.INFRA_KILL


# D3: every absent channel classifies exactly as no channel at all -----------

D3_CORPUS = [
    pytest.param(
        (OTHER_FIXTURES / 'verify_classify_run_all' / 'reify-5623-run-all-test-leg.log').read_text(),
        id='reify-5623-run-all-test-leg',
    ),
    pytest.param(
        (OTHER_FIXTURES / 'verify_classify_run_all' / 'run_all-failed-marker.txt').read_text(),
        id='run_all-failed-marker',
    ),
    pytest.param(fixture_text(POOL_LOG), id='run_all-pool-log'),
    pytest.param(fixture_text(SERIAL_LOG), id='run_all-serial-log'),
    *[pytest.param(line + '\n', id=f'marker-{name}') for name, line in LIVE_MARKER_LINES.items()],
    pytest.param(fixture_text('slot_timeout-soft.stderr.txt'), id='soft-sentinel'),
    pytest.param(ENOSPC + '\n', id='enospc'),
]


def absent_channels() -> list[VerifyEventChannel | None]:
    channels = [
        parse(b''),
        parse(fixture_bytes(POOL)),
        parse(header('OTHER') + fixture_bytes(SLOT_FATAL)),
    ]
    assert not any(channel.present for channel in channels)
    return [None, *channels]


@pytest.mark.parametrize('tool', TOOLS)
@pytest.mark.parametrize('text', D3_CORPUS)
def test_d3_absent_channel_classifies_as_no_channel(text: str, tool: ToolKind) -> None:
    expected = classify_failure(tool, 1, text, False)

    for channel in absent_channels():
        assert classify(tool, text, channel) is expected


@pytest.mark.parametrize('tool', TOOLS)
def test_records_of_an_absent_channel_are_not_consulted(tool: ToolKind) -> None:
    headerless = parse(fixture_bytes(SLOT_FATAL))
    assert headerless.fatal_slot_timeouts == 1

    assert classify(tool, ORDINARY_FAILURE, headerless) is not SEMAPHORE
