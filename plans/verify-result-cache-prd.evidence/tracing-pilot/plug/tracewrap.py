"""SCRATCH PILOT (<scratch-name>, tracing2, 2026-12-07). Never copy into the repository.

Wraps every child a test starts (setup, call or teardown phase) in a tracer, at the lowest
Python level (`subprocess._fork_exec`), so every in-process observer of `Popen` arguments
still sees the test's own argv.

  DF_WRAP=strace     /usr/bin/strace -DD -f --seccomp-bpf ... --argv0 <argv0> -- <resolved exe> <args>
                     with tracer_stdio.so preloaded into strace only, so its tracer process holds
                     /dev/null, not the test's pipes.
  DF_WRAP=interpose  argv unchanged; LD_PRELOAD=dfip.so and DFIP_OUT=<file> added to the child env.
  unset              nothing wrapped; spawns are still counted (the plain arm).

Writes DF_WRAP_DIR/spawns-<worker>-<pid>.json at session end.
"""
from __future__ import annotations

import itertools
import json
import os
import subprocess
import _posixsubprocess
import time

import pytest

MODE = os.environ.get('DF_WRAP') or None
OUT = os.environ.get('DF_WRAP_DIR')
HERE = '<scratch>/tracing2'
STRACE = b'/usr/bin/strace'
STRACE_STDIO_SHIM = f'{HERE}/stracefork/tracer_stdio.so'
STRACE_STDIO_SHIM_LOCK = f'{HERE}/stracefork/tracer_stdio2.so'
LOCKED = bool(os.environ.get('DF_WRAP_LOCK'))
INTERPOSE_SHIM = os.environ.get('DF_IP_SHIM') or f'{HERE}/interpose/dfip.so'
STRACE_OPTS = ['-DD', '-f', '--seccomp-bpf', '-q', '-y', '-s', '256',
               '-e', 'trace=%file,%process,chdir,fchdir,connect']

_seq = itertools.count()
_current: dict | None = None
_spawns: list[dict] = []
_unwrapped: list[dict] = []
_worker = os.environ.get('PYTEST_XDIST_WORKER', 'main')

if MODE is not None or OUT:
    subprocess._USE_POSIX_SPAWN = False  # every child goes through _fork_exec, in every arm


def _resolve(executable_list, cwd):
    for candidate in executable_list:
        path = os.fsencode(candidate)
        probe = path if os.path.isabs(path) or cwd is None else os.path.join(os.fsencode(cwd), path)
        if os.access(probe, os.X_OK) and not os.path.isdir(probe):
            return path if b'/' in path else b'./' + path
    return None


def _env_with(env_list, additions):
    base = list(env_list) if env_list is not None else [k + b'=' + v for k, v in os.environb.items()]
    keys = {name for name, _ in additions}
    kept = [e for e in base if e.split(b'=', 1)[0] not in keys]
    return kept + [name + b'=' + value for name, value in additions]


def _env_get(env_list, name):
    source = env_list if env_list is not None else [k + b'=' + v for k, v in os.environb.items()]
    for entry in source:
        key, _, value = entry.partition(b'=')
        if key == name:
            return value
    return None


_orig_fork_exec = subprocess._fork_exec


def _fork_exec(args, executable_list, close_fds, fds_to_keep, cwd, env_list, *rest):
    ctx = _current
    record = {
        'test': ctx and ctx['test'], 'phase': ctx and ctx['phase'], 'seq': next(_seq), 't0': time.time(),
        'argv': [os.fsdecode(a) for a in list(args)[:12]], 'cwd': None if cwd is None else os.fsdecode(cwd),
        'parent_cwd': os.getcwd(), 'wrapped': False, 'mode': MODE,
    }
    new_args, new_list, new_env = args, executable_list, env_list
    if ctx is not None and MODE is not None and OUT:
        stem = f'{OUT}/st/{_worker}-{os.getpid()}-{record["seq"]}'
        if MODE == 'strace':
            exe = _resolve(executable_list, cwd)
            if exe is not None:
                out = stem + '.st'
                original_preload = _env_get(env_list, b'LD_PRELOAD')
                restore = ['-E', 'LD_PRELOAD=' + os.fsdecode(original_preload)] if original_preload is not None else ['-E', 'LD_PRELOAD']
                if os.environ.get('DF_WRAP_NOSHIM'):
                    new_env = env_list
                elif LOCKED:
                    new_env = _env_with(env_list, [(b'LD_PRELOAD', os.fsencode(STRACE_STDIO_SHIM_LOCK)),
                                                   (b'DF_TRACER_LOCK', os.fsencode(out + '.lock'))])
                    restore = restore + ['-E', 'DF_TRACER_LOCK']
                else:
                    new_env = _env_with(env_list, [(b'LD_PRELOAD', os.fsencode(STRACE_STDIO_SHIM))])
                new_args = [STRACE, *map(os.fsencode, STRACE_OPTS), b'-o', os.fsencode(out),
                            *map(os.fsencode, restore), b'--argv0', os.fsencode(args[0]), b'--', exe,
                            *[os.fsencode(a) for a in list(args)[1:]]]
                new_list = [STRACE]
                record.update(wrapped=True, out=out, exe=os.fsdecode(exe))
            else:
                record['unwrapped_reason'] = 'no executable candidate'
        elif MODE == 'interpose':
            out = stem + '.ip'
            preload = _env_get(env_list, b'LD_PRELOAD')
            value = os.fsencode(INTERPOSE_SHIM) + (b':' + preload if preload else b'')
            new_env = _env_with(env_list, [(b'LD_PRELOAD', value), (b'DFIP_OUT', os.fsencode(out))])
            record.update(wrapped=True, out=out)
    pid = _orig_fork_exec(new_args, new_list, close_fds, fds_to_keep, cwd, new_env, *rest)
    record['pid'] = pid
    if ctx is not None:
        ctx['spawns'].append(record)
    _spawns.append(record)
    return pid


subprocess._fork_exec = _fork_exec


def _counting(name, original):
    def counted(*args, **kwargs):
        if _current is not None:
            _unwrapped.append({'test': _current['test'], 'phase': _current['phase'], 'route': name,
                               'what': repr(args[:2])[:200]})
        return original(*args, **kwargs)
    return counted


for _mod, _name in [(os, 'system'), (os, 'posix_spawn'), (os, 'posix_spawnp'), (os, 'fork'),
                    (_posixsubprocess, 'fork_exec')]:
    setattr(_mod, _name, _counting(f'{_mod.__name__}.{_name}', getattr(_mod, _name)))


def _strace_state(path):
    """(pids seen, pids with an exit or kill line, root pid, root exit status)."""
    seen, ended, root, status = set(), set(), None, None
    try:
        with open(path, 'rb') as fh:
            for raw in fh:
                head, _, rest = raw.partition(b' ')
                if not head.isdigit():
                    continue
                pid = int(head)
                if root is None:
                    root = pid
                seen.add(pid)
                if rest.startswith(b'+++ exited with ') or rest.startswith(b'+++ killed by '):
                    ended.add(pid)
                    if pid == root:
                        status = rest.strip().decode(errors='replace')
    except FileNotFoundError:
        return None
    return sorted(seen), sorted(ended), root, status


def _ip_state(path):
    """The shim records no exits, so 'unended' is not knowable here; every pid counts as ended."""
    started = set()
    try:
        with open(path, 'rb') as fh:
            for raw in fh:
                parts = raw.split(b'\t', 3)
                if len(parts) >= 2 and parts[0].isdigit():
                    started.add(int(parts[0]))
    except FileNotFoundError:
        return None
    return sorted(started), sorted(started), None, None


def _tracer_done(lock):
    import fcntl
    try:
        fd = os.open(lock, os.O_RDONLY | os.O_CLOEXEC)
    except FileNotFoundError:
        return False
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except BlockingIOError:
        return False
    finally:
        os.close(fd)


def _settle(record, limit=5.0):
    """From teardown: ms until the trace shows the root's exit, and ms until the tracer has exited."""
    start = time.monotonic()
    root_ms = done_ms = None
    while time.monotonic() - start < limit:
        elapsed = round((time.monotonic() - start) * 1000, 1)
        if root_ms is None:
            st = _strace_state(record['out'])
            if st is not None and st[3] is not None:
                root_ms = elapsed
        if done_ms is None and _tracer_done(record['out'] + '.lock'):
            done_ms = elapsed
        if root_ms is not None and done_ms is not None:
            break
        time.sleep(0.005)
    final = _state(record) if done_ms is not None else None
    return {'root_exit_ms': root_ms, 'tracer_done_ms': done_ms, 'lock_seen': os.path.exists(record['out'] + '.lock'),
            'state_when_done': final}


def _state(record):
    out = record.get('out')
    if not out:
        return None
    state = _strace_state(out) if out.endswith('.st') else _ip_state(out)
    if state is None:
        return {'present': False}
    seen, ended, root, status = state
    return {'present': True, 'pids': len(seen), 'unended': len(set(seen) - set(ended)), 'root': root,
            'root_status': status, 'root_is_popen_pid': root == record.get('pid') if root is not None else None}


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_protocol(item, nextitem):
    global _current
    _current = {'test': item.nodeid, 'phase': 'setup', 'spawns': []}
    ctx = _current
    try:
        yield
    finally:
        _current = None
        for record in ctx['spawns']:
            record['at_teardown'] = _state(record)
            record['t_teardown'] = time.time()
            if LOCKED and record.get('wrapped'):
                record['settle'] = _settle(record)


def _set_phase(phase):
    if _current is not None:
        _current['phase'] = phase


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_setup(item):
    _set_phase('setup')
    yield


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_call(item):
    _set_phase('call')
    yield


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_teardown(item, nextitem):
    _set_phase('teardown')
    yield


def pytest_sessionfinish(session):
    if not OUT:
        return
    time.sleep(2.0)
    for record in _spawns:
        record['at_session_end'] = _state(record)
    os.makedirs(OUT, exist_ok=True)
    path = f'{OUT}/spawns-{_worker}-{os.getpid()}.json'
    with open(path + '.tmp', 'w') as fh:
        json.dump({'mode': MODE, 'spawns': _spawns, 'unwrapped': _unwrapped}, fh)
    os.replace(path + '.tmp', path)
