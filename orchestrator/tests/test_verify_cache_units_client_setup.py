"""The test-unit cache's client setup (``verify_cache.units.client_setup``): what ``prepare`` writes for the
compiled client to read, per session and policy, and the session's first use.

Small cases on tmp_path: the tracer probe, the collector spawn, the clock and the checkout's top level are
injected, so nothing is spawned.
"""
from __future__ import annotations

import fcntl
import os
from collections.abc import Iterator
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


def _prepare(session_dir: Path, policy: Path, *, probe: Any = None, spawns: _Spawns | None = None) -> Path:
    return client_setup.prepare(
        session_dir, policy, shim=session_dir.parent / 'shim.so',
        probe=probe or (lambda shim: Tracer(shim.parent / 'strace', shim)),
        spawn_collector=spawns if spawns is not None else _Spawns(),
        host='h1', clock=lambda: NOW, top_level=lambda directory: directory.parent,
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


class TestTheCanaryInTheConf:
    @pytest.mark.parametrize('canary', list(docs.CanaryState))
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
