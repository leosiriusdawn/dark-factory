"""How a session starts its tests (plans/verify-result-cache-prd-a8-recorded-runs.md A8.4 How a test
is started): this process's start as the policy leaves it, and the launch a recording keeps.

``open`` records a pass's launch with these, and leaf C1's ``begin`` reuses both to compare a launch
with the one a recording kept. The limit names are the ones df_verify_units_client.c writes in the
canonical command file.
"""
from __future__ import annotations

import os
import resource
from collections.abc import Collection, Mapping
from types import MappingProxyType
from typing import Final

from orchestrator.verify_cache.units.documents import SESSION_VARIABLE_PREFIX, LaunchSpec, Policy
from orchestrator.verify_cache.units.observations import Moment, input_file
from orchestrator.verify_cache.units.parts import ProcessStart, RecordedLaunch

#: Linux's RLIMIT_LOCKS, which Python's resource module does not name.
_RLIMIT_LOCKS: Final = 10
_LIMITS: Final = MappingProxyType({
    'as': resource.RLIMIT_AS, 'core': resource.RLIMIT_CORE, 'cpu': resource.RLIMIT_CPU,
    'data': resource.RLIMIT_DATA, 'fsize': resource.RLIMIT_FSIZE, 'locks': _RLIMIT_LOCKS,
    'memlock': resource.RLIMIT_MEMLOCK, 'msgqueue': resource.RLIMIT_MSGQUEUE, 'nice': resource.RLIMIT_NICE,
    'nofile': resource.RLIMIT_NOFILE, 'nproc': resource.RLIMIT_NPROC, 'rss': resource.RLIMIT_RSS,
    'rtprio': resource.RLIMIT_RTPRIO, 'rttime': resource.RLIMIT_RTTIME,
    'sigpending': resource.RLIMIT_SIGPENDING, 'stack': resource.RLIMIT_STACK,
})


def process_start_now(
    policy: Policy, environ: Mapping[str, str], *, dispatcher_variables: Collection[str] = (),
) -> ProcessStart:
    """This process's start: *environ* without the session's variables and *dispatcher_variables*,
    with the policy's removed variables removed and its fixed ones set, and this process's processor
    count, affinity and limits."""
    env = {
        name: value for name, value in environ.items()
        if not name.startswith(SESSION_VARIABLE_PREFIX) and name not in dispatcher_variables
    }
    for removed in policy.remove:
        env.pop(removed.name, None)
    env.update((fixed.name, fixed.value) for fixed in policy.fix)
    return ProcessStart(
        env=MappingProxyType(env),
        cpus=max(1, os.sysconf('SC_NPROCESSORS_ONLN')),
        affinity=tuple(sorted(os.sched_getaffinity(0))),
        limits=MappingProxyType({name: _limit(which) for name, which in _LIMITS.items()}),
    )


def recorded_launch(spec: LaunchSpec, moment: Moment, start: ProcessStart) -> RecordedLaunch:
    """The launch a recording keeps: *start*, each of *spec*'s files by its answer at *moment*, and its facts."""
    files = (input_file(path, moment) for path in spec.files)
    return RecordedLaunch(
        start, MappingProxyType({file.path: file.answer for file in files}), MappingProxyType(dict(spec.facts)),
    )


def _limit(which: int) -> tuple[int | None, int | None]:
    soft, hard = resource.getrlimit(which)
    return _bound(soft), _bound(hard)


def _bound(value: int) -> int | None:
    return None if value == resource.RLIM_INFINITY else value
