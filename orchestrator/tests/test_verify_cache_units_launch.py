"""How a session starts its tests (A8.4 How a test is started): this process's start after the
policy, and the launch a recording keeps. No git: the tracked tree is written in the test."""
from __future__ import annotations

import os
import resource
from pathlib import Path, PurePosixPath
from types import MappingProxyType

from df_access_classes import TrackedTree

from orchestrator.verify_cache.units import launch
from orchestrator.verify_cache.units.documents import (
    FixedVariable,
    LaunchSpec,
    Policy,
    RemovedVariable,
)
from orchestrator.verify_cache.units.observations import (
    Asked,
    Asker,
    Checkout,
    CheckoutRoots,
    Moment,
)
from orchestrator.verify_cache.units.parts import ObservationKind, ProcessStart

_LIMIT_NAMES = (
    'as', 'core', 'cpu', 'data', 'fsize', 'locks', 'memlock', 'msgqueue', 'nice', 'nofile', 'nproc', 'rss',
    'rtprio', 'rttime', 'sigpending', 'stack',
)
_START = ProcessStart(MappingProxyType({'PATH': '/usr/bin'}), 2, (0, 1), MappingProxyType({}))


def _policy() -> Policy:
    return Policy(
        fix=(FixedVariable('LANG', 'C.UTF-8', 'locale'),),
        remove=(RemovedVariable('HOME', 'per user'),),
    )


class TestProcessStartNow:
    def test_the_environment_drops_session_variables_and_applies_the_policy(self) -> None:
        environ = {
            'PATH': '/usr/bin', 'HOME': '/home/someone', 'LANG': 'en_GB.UTF-8',
            'DF_VERIFY_UNITS': '/x/client', 'DF_VERIFY_UNITS_SESSION': '/x/session',
        }

        start = launch.process_start_now(_policy(), environ)

        assert dict(start.env) == {'PATH': '/usr/bin', 'LANG': 'C.UTF-8'}

    def test_cpus_affinity_and_limits_are_this_processs(self) -> None:
        start = launch.process_start_now(Policy(), {})

        assert start.cpus >= 1
        assert start.affinity == tuple(sorted(os.sched_getaffinity(0)))
        assert tuple(sorted(start.limits)) == _LIMIT_NAMES
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        assert start.limits['nofile'] == (
            None if soft == resource.RLIM_INFINITY else soft, None if hard == resource.RLIM_INFINITY else hard,
        )


def _checkout(root: Path, *tracked: str) -> Checkout:
    return Checkout(
        root=PurePosixPath(root), git_common_dir=PurePosixPath(root / '.git'),
        tree=TrackedTree(frozenset(PurePosixPath(path) for path in tracked), frozenset()),
        object_format='sha1', ignore=(), second_roots=(),
    )


def _write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)


class TestRecordedLaunch:
    def test_each_launch_file_keeps_its_answer_by_kind_and_the_facts_are_kept(self, tmp_path: Path) -> None:
        _write(tmp_path / '.config/nextest.toml', '[profile.default]\n')
        _write(tmp_path / 'local.env', 'X=1\n')
        checkout = _checkout(tmp_path, '.config/nextest.toml')
        asker = Asker(object_format='sha1')
        roots = CheckoutRoots(PurePosixPath(tmp_path), ())
        spec = LaunchSpec(('.config/nextest.toml', 'local.env'), MappingProxyType({'nextest': '0.9.136'}))

        recorded = launch.recorded_launch(spec, Moment(checkout, asker), _START)

        tracked = asker.ask(ObservationKind.TRACKED, str(tmp_path / '.config/nextest.toml'), roots)
        untracked = asker.ask(ObservationKind.FILE, str(tmp_path / 'local.env'), roots)
        assert isinstance(tracked, Asked) and isinstance(untracked, Asked)
        assert dict(recorded.files) == {'.config/nextest.toml': tracked.answer, 'local.env': untracked.answer}
        assert dict(recorded.facts) == {'nextest': '0.9.136'}
        assert recorded.start == _START

    def test_editing_a_launch_file_changes_the_launch(self, tmp_path: Path) -> None:
        _write(tmp_path / 'local.env', 'X=1\n')
        checkout = _checkout(tmp_path)
        spec = LaunchSpec(('local.env',), MappingProxyType({}))
        before = launch.recorded_launch(spec, Moment(checkout, Asker(object_format='sha1')), _START)

        _write(tmp_path / 'local.env', 'X=2\n')

        assert launch.recorded_launch(spec, Moment(checkout, Asker(object_format='sha1')), _START) != before
