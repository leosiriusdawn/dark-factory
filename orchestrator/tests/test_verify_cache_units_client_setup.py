"""The test-unit cache's client setup (``verify_cache.units.client_setup``): what ``prepare`` writes for the
compiled client to read, per session and policy, and the session's first use.

Small cases on tmp_path: the tracer probe, the collector spawn, the clock and the checkout's top level are
injected, so nothing is spawned.
"""
from __future__ import annotations

import fcntl
import os
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from df_child_trace import NotTracing, Tracer, strace_template
from df_child_trace_writes import UNIT_TRACE_CALLS

from orchestrator.verify_cache.units import client_setup, journal
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units.client_setup import CanaryRun

NOW = datetime(2026, 12, 25, 19, 0, tzinfo=UTC)
POLICY = '''schema = "df.verify-policy/1"
second_roots = ["/opt/canon/ws"]

[[fix]]
name = "LANG"
value = "C.UTF-8"
reason = "messages in one language"

[[remove]]
name = "NEXTEST_RUN_ID"
reason = "new for every run"

[[never_trace]]
unit = "scripts/uses_strace.sh"
reason = "it runs strace itself"
owner = { task = 12935 }
'''


def _session(*, retry: bool) -> docs.Session:
    return docs.Session(
        role='task', retry=retry, warm_base=False, classes={docs.TestUnitClass.INFRA: docs.ClassState.LOG},
        pinned_units=frozenset(), pinned_programs=frozenset(), flake_debt=docs.FlakeDebt(True, frozenset()),
        spot_check=docs.SpotCheck(0.0, 'seed'), canary=docs.CanaryState.NOT_DUE, stop_at=NOW + timedelta(hours=24),
        recordings='recordings',
    )


class _Spawns:
    def __init__(self) -> None:
        self.sessions: list[Path] = []

    def __call__(self, session_dir: Path) -> None:
        self.sessions.append(session_dir)


@pytest.fixture
def session_dir(tmp_path: Path) -> Path:
    session = tmp_path / 'sessions' / 's1'
    session.mkdir(parents=True)
    (session / journal.SESSION_FILE).write_text(docs.dump_session(_session(retry=True)))
    return session


@pytest.fixture
def checkout(tmp_path: Path) -> Path:
    root = tmp_path / 'w'
    (root / 'ci').mkdir(parents=True)
    (root / 'ci' / 'policy.toml').write_text(POLICY)
    return root


def _tracer(tmp_path: Path) -> Tracer:
    return Tracer(tmp_path / 'strace', tmp_path / 'shim.so')


def _prepare(
    session_dir: Path, policy: Path, *, probe: Any = None, spawns: _Spawns | None = None,
    canary: Callable[[Path], CanaryRun] = lambda directory: pytest.fail(f'a canary ran in {directory}'),
) -> Path:
    return client_setup.prepare(
        session_dir, policy, shim=session_dir.parent / 'shim.so',
        probe=probe or (lambda shim: Tracer(shim.parent / 'strace', shim)),
        spawn_collector=spawns if spawns is not None else _Spawns(),
        host='h1', clock=lambda: NOW, top_level=lambda directory: directory.parent, canary=canary,
    )


class TestTheConf:
    def test_prepare_writes_the_conf_the_client_reads_for_this_session_and_policy(
        self, session_dir: Path, checkout: Path,
    ) -> None:
        policy = checkout / 'ci' / 'policy.toml'

        written = _prepare(session_dir, policy)

        assert written == session_dir / journal.CLIENT_DIR / client_setup.policy_key(str(policy))
        conf = client_setup.read_client_conf(written)
        assert conf.policy == POLICY.encode()
        assert conf.fixed == (('LANG', 'C.UTF-8'),)
        assert conf.removed == ('NEXTEST_RUN_ID',)
        assert conf.never_trace == ('scripts/uses_strace.sh',)
        assert conf.retry is True
        assert conf.root == str(checkout)
        assert conf.second_roots == ('/opt/canon/ws',)

    def test_the_conf_carries_the_strace_template_of_the_unit_trace(self, session_dir: Path, checkout: Path) -> None:
        shim = session_dir.parent / 'shim.so'
        expected = strace_template(Tracer(shim.parent / 'strace', shim), also_trace=UNIT_TRACE_CALLS, cpu_report=True)

        conf = client_setup.read_client_conf(_prepare(session_dir, checkout / 'ci' / 'policy.toml'))

        assert conf.tracer == expected

    def test_without_a_tracer_the_conf_carries_why(self, session_dir: Path, checkout: Path) -> None:
        refused = NotTracing('ptrace is refused here')

        conf = client_setup.read_client_conf(
            _prepare(session_dir, checkout / 'ci' / 'policy.toml', probe=lambda shim: refused),
        )

        assert conf.tracer == refused

    def test_a_reader_of_the_conf_still_reads_it_whole_while_prepare_rewrites_it(
        self, session_dir: Path, checkout: Path,
    ) -> None:
        policy = checkout / 'ci' / 'policy.toml'
        written = _prepare(session_dir, policy)
        before = written.read_bytes()

        with open(written, 'rb') as reader:
            policy.write_text(POLICY.replace('C.UTF-8', 'C'))
            _prepare(session_dir, policy)
            read_meanwhile = reader.read()

        assert read_meanwhile == before
        assert client_setup.read_client_conf(written).fixed == (('LANG', 'C'),)
        assert sorted(path.name for path in written.parent.iterdir()) == [written.name]


#: Where a canary is once no call has to run it.
_NOT_DUE = [state for state in docs.CanaryState if state is not docs.CanaryState.DUE]


class TestTheCanaryInTheConf:
    @pytest.mark.parametrize('canary', _NOT_DUE)
    def test_the_conf_says_whether_the_canary_failed(
        self, session_dir: Path, checkout: Path, canary: docs.CanaryState,
    ) -> None:
        (session_dir / journal.SESSION_FILE).write_text(docs.dump_session(replace(_session(retry=False), canary=canary)))

        conf = client_setup.read_client_conf(_prepare(session_dir, checkout / 'ci' / 'policy.toml'))

        assert conf.canary_failed is (canary is docs.CanaryState.FAILED)
        assert conf.retry is False


class TestTheOffClasses:
    def test_the_conf_names_every_class_the_session_does_not_list(self, session_dir: Path, checkout: Path) -> None:
        conf = client_setup.read_client_conf(_prepare(session_dir, checkout / 'ci' / 'policy.toml'))

        assert conf.off_classes == (docs.TestUnitClass.RUST, docs.TestUnitClass.GUI)

    def test_a_session_listing_every_class_names_none(self, session_dir: Path, checkout: Path) -> None:
        every = replace(_session(retry=False), classes={member: docs.ClassState.LOG for member in docs.TestUnitClass})
        (session_dir / journal.SESSION_FILE).write_text(docs.dump_session(every))

        conf = client_setup.read_client_conf(_prepare(session_dir, checkout / 'ci' / 'policy.toml'))

        assert conf.off_classes == ()

    def test_a_session_listing_no_class_names_every_class(self, session_dir: Path, checkout: Path) -> None:
        (session_dir / journal.SESSION_FILE).write_text(docs.dump_session(replace(_session(retry=False), classes={})))

        conf = client_setup.read_client_conf(_prepare(session_dir, checkout / 'ci' / 'policy.toml'))

        assert conf.off_classes == tuple(docs.TestUnitClass)


class TestTheUnobservedClasses:
    def test_the_conf_names_the_sessions(self, session_dir: Path, checkout: Path) -> None:
        handed = replace(_session(retry=False), unobserved_classes=frozenset({docs.TestUnitClass.INFRA}))
        (session_dir / journal.SESSION_FILE).write_text(docs.dump_session(handed))

        conf = client_setup.read_client_conf(_prepare(session_dir, checkout / 'ci' / 'policy.toml'))

        assert conf.unobserved_classes == (docs.TestUnitClass.INFRA,)

    def test_a_session_naming_none_leaves_none(self, session_dir: Path, checkout: Path) -> None:
        conf = client_setup.read_client_conf(_prepare(session_dir, checkout / 'ci' / 'policy.toml'))

        assert conf.unobserved_classes == ()


class TestTheDispatcherVariables:
    def test_the_conf_removes_the_sessions_dispatcher_variables_and_then_the_policys(
        self, session_dir: Path, checkout: Path,
    ) -> None:
        handed = replace(_session(retry=False), dispatcher_variables=frozenset({'REIFY_VERIFY_EVENT_LOG', 'NEXTEST_RUN_ID'}))
        (session_dir / journal.SESSION_FILE).write_text(docs.dump_session(handed))

        conf = client_setup.read_client_conf(_prepare(session_dir, checkout / 'ci' / 'policy.toml'))

        assert conf.removed == ('NEXTEST_RUN_ID', 'REIFY_VERIFY_EVENT_LOG')
        assert conf.fixed == (('LANG', 'C.UTF-8'),)


class TestSpawnCollector:
    @pytest.mark.medium
    def test_the_collector_runs_the_entry_given_with_no_python_variable_of_the_callers(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        said = tmp_path / 'said'
        os.mkfifo(said)
        entry = tmp_path / 'entry.py'
        entry.write_text(
            'import pathlib, sys\n'
            'pathlib.Path(__file__).with_name("said").write_text(repr((bool(sys.flags.ignore_environment), sys.argv[1:])))\n'
        )
        monkeypatch.setenv('PYTHONPATH', str(tmp_path / 'elsewhere'))
        session_dir = tmp_path / 's1'

        client_setup.spawn_collector(session_dir, entry=entry)

        assert said.read_text() == repr((True, ['collect', '--session', str(session_dir)]))


class TestPolicyKey:
    @pytest.mark.parametrize(('text', 'key'), [
        ('', 'cbf29ce484222325'),
        ('a', 'af63dc4c8601ec8c'),
        ('foobar', '85944171f73967e8'),
        ('/repo/policy.toml', 'fd63a98da15f01e5'),
    ])
    def test_it_is_fnv1a_64_in_hex(self, text: str, key: str) -> None:
        assert client_setup.policy_key(text) == key


class TestFirstUse:
    def test_the_first_prepare_of_a_session_journals_its_first_use_once(
        self, session_dir: Path, checkout: Path,
    ) -> None:
        other = checkout / 'ci' / 'other.toml'
        other.write_text('schema = "df.verify-policy/1"\n')

        _prepare(session_dir, checkout / 'ci' / 'policy.toml')
        _prepare(session_dir, other)

        records, _ = journal.read_journal(session_dir)
        assert records == (journal.FirstUse('h1', os.getpid(), os.getsid(0), os.getcwd(), NOW),)


@contextmanager
def _held(lock: Path) -> Iterator[None]:
    with open(lock, 'a') as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        yield


class TestCollectorSpawn:
    def test_the_collector_is_spawned_only_while_its_lock_is_free(self, session_dir: Path, checkout: Path) -> None:
        spawns = _Spawns()
        policy = checkout / 'ci' / 'policy.toml'

        with _held(session_dir / journal.COLLECTOR_LOCK):
            _prepare(session_dir, policy, spawns=spawns)
        held = list(spawns.sessions)
        _prepare(session_dir, policy, spawns=spawns)

        assert held == [] and spawns.sessions == [session_dir]


class TestRefusedPolicy:
    def test_an_invalid_policy_is_refused_with_no_conf_and_a_fault(self, session_dir: Path, checkout: Path) -> None:
        policy = checkout / 'ci' / 'policy.toml'
        policy.write_text('schema = "df.verify-policy/1"\ncolour = "blue"\n')
        with pytest.raises(docs.DocumentError) as invalid:
            docs.load_policy(policy.read_text())
        refusal = str(invalid.value)

        with pytest.raises(client_setup.PolicyRefused) as refused:
            _prepare(session_dir, policy)

        assert refusal in str(refused.value)
        assert not (session_dir / journal.CLIENT_DIR / client_setup.policy_key(str(policy))).exists()
        records, _ = journal.read_journal(session_dir)
        assert [type(record) for record in records] == [journal.Fault]
        assert isinstance(records[0], journal.Fault) and refusal in records[0].reason


class _Canary:
    """A canary that ends as *came*, or is cut off when that is None, counting where it ran and keeping
    what the session had left by then."""

    def __init__(self, came: CanaryRun | None = None) -> None:
        self.came = came
        self.ran_in: list[Path] = []
        self.before: list[tuple[journal.Record, ...]] = []
        self.confs: list[list[str]] = []

    def __call__(self, directory: Path) -> CanaryRun:
        self.ran_in.append(directory)
        self.before.append(journal.read_journal(directory.parent)[0])
        self.confs.append(sorted(path.name for path in (directory.parent / journal.CLIENT_DIR).iterdir()))
        if self.came is None:
            raise KeyboardInterrupt
        return self.came


_PASSED, _FAILED = CanaryRun(docs.CanaryState.PASSED), CanaryRun(docs.CanaryState.FAILED, 'no tracer starts here')


class TestTheCanaryOfADueSession:
    """The session's first call runs it, under prepare's lock, and session.json then says what came of it."""

    @pytest.fixture
    def due(self, session_dir: Path) -> Path:
        handed = replace(_session(retry=False), canary=docs.CanaryState.DUE)
        (session_dir / journal.SESSION_FILE).write_text(docs.dump_session(handed))
        return session_dir

    @staticmethod
    def _said(session_dir: Path) -> docs.Session:
        return docs.load_session((session_dir / journal.SESSION_FILE).read_bytes())

    @pytest.mark.parametrize('came', [_PASSED, _FAILED], ids=['passed', 'failed'])
    def test_it_runs_once_after_the_first_use_and_before_the_conf_and_the_collector(
        self, due: Path, checkout: Path, came: CanaryRun,
    ) -> None:
        other = checkout / 'ci' / 'other.toml'
        other.write_text('schema = "df.verify-policy/1"\n')
        canary, spawns = _Canary(came), _Spawns()
        before = self._said(due)

        written = _prepare(due, checkout / 'ci' / 'policy.toml', canary=canary, spawns=spawns)
        _prepare(due, other, canary=canary)

        assert canary.ran_in == [due / journal.CANARY_DIR]
        assert [type(record) for record in canary.before[0]] == [journal.FirstUse]
        assert canary.confs == [[]]
        assert self._said(due) == replace(before, canary=came.state)
        assert client_setup.read_client_conf(written).canary_failed is (came.state is docs.CanaryState.FAILED)
        assert spawns.sessions == [due]

    def test_a_failed_one_journals_why(self, due: Path, checkout: Path) -> None:
        _prepare(due, checkout / 'ci' / 'policy.toml', canary=_Canary(_FAILED))

        [fault] = [record for record in journal.read_journal(due)[0] if isinstance(record, journal.Fault)]
        assert fault.test_unit is None and 'canary' in fault.reason and 'no tracer starts here' in fault.reason

    def test_a_passed_one_journals_no_fault(self, due: Path, checkout: Path) -> None:
        _prepare(due, checkout / 'ci' / 'policy.toml', canary=_Canary(_PASSED))

        assert [type(record) for record in journal.read_journal(due)[0]] == [journal.FirstUse]

    def test_two_calls_at_once_run_it_once(self, due: Path, checkout: Path) -> None:
        canary = _Canary(_PASSED)
        with ThreadPoolExecutor(2) as pool:
            calls = [pool.submit(_prepare, due, checkout / 'ci' / 'policy.toml', canary=canary) for _ in range(2)]
            for call in calls:
                call.result()

        assert len(canary.ran_in) == 1

    @pytest.mark.parametrize('canary', _NOT_DUE)
    def test_a_session_it_is_not_due_in_never_runs_it(
        self, session_dir: Path, checkout: Path, canary: docs.CanaryState,
    ) -> None:
        (session_dir / journal.SESSION_FILE).write_text(docs.dump_session(replace(_session(retry=False), canary=canary)))

        _prepare(session_dir, checkout / 'ci' / 'policy.toml')

        assert self._said(session_dir).canary is canary

    def test_a_refused_policy_leaves_it_due(self, due: Path, checkout: Path) -> None:
        policy = checkout / 'ci' / 'policy.toml'
        policy.write_text('schema = "df.verify-policy/0"\n')

        with pytest.raises(client_setup.PolicyRefused):
            _prepare(due, policy)

        assert self._said(due).canary is docs.CanaryState.DUE

    def test_one_that_was_cut_off_is_still_due_and_the_next_call_runs_it(self, due: Path, checkout: Path) -> None:
        with pytest.raises(KeyboardInterrupt):
            _prepare(due, checkout / 'ci' / 'policy.toml', canary=_Canary())
        assert self._said(due).canary is docs.CanaryState.DUE

        _prepare(due, checkout / 'ci' / 'policy.toml', canary=_Canary(_PASSED))

        assert self._said(due).canary is docs.CanaryState.PASSED
