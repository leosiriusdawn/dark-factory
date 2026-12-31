"""The child tracer (``df_child_trace``): A7.2 "Child processes" of plans/verify-result-cache-prd-a7-per-test.md.

Merge-gate cases: no strace and no compiler is spawned here. The trace parser reads RECORDED strace
output, captured on the reference host with strace 6.8 and the tracer's own option set
(``/usr/bin/strace -DD -f --seccomp-bpf -q -y -x -s 4096 -e
trace=%file,%process,chdir,fchdir,connect,bind,getdents64 -o <file> -- <command>``) in a scratch
tree at /tmp/13320-cap/repo, trimmed to the lines each case reads. GIVEN_RUN was captured the same
way, without -DD, in /tmp/15445-cap/w. The real tracer runs in test_df_child_trace_host.py.
"""
from __future__ import annotations

import errno
import fcntl
import os
import subprocess
import sys
import tempfile
from collections.abc import Callable
from pathlib import Path, PurePosixPath
from types import CodeType, FrameType

import pytest

from df_access_classes import Connection, PathAccess, PathAccessKind, UnixSocket
from df_child_trace import (
    COMMAND_TOKEN,
    CPU_ENV,
    CPU_TOKEN,
    LOCK_ENV,
    LOCK_TOKEN,
    NO_CANDIDATE,
    NOT_HOOKABLE,
    PRELOAD_TOKEN,
    STRACE_OPTIONS,
    TRACE_TOKEN,
    Compiled,
    FinishedTrace,
    GivenAccess,
    GivenConnection,
    GivenSocket,
    GivenTrace,
    NotCompiled,
    NotTracing,
    ParsedTrace,
    ShimNotBuilt,
    Sink,
    StartedChild,
    StraceTemplate,
    TracePaths,
    Tracer,
    UntracedChild,
    Unwrapped,
    build_shim,
    compile_c,
    finish,
    install,
    parse_trace,
    probe_tracer,
    program_started,
    read_given,
    read_tracer_cpu,
    resolve,
    strace_command,
    strace_template,
    wrapped_spawn,
)
from df_child_trace import main as child_trace_main
from df_observation_file import ChildTrace

pytestmark = pytest.mark.medium

P = PurePosixPath
REPO = P('/tmp/13320-cap/repo')
READ, PROBE, LISTING = PathAccessKind.READ, PathAccessKind.PROBE, PathAccessKind.LISTING

#: `/bin/sh run.sh` in REPO, run.sh being: cat data.txt; cd sub && cat inner.txt; ls . > /dev/null;
#: mkdir newdir; echo hi > out.txt; rm out.txt; mv data.txt data2.txt; cat missing.txt; (cd .. && cat data.txt).
SHELL_RUN = rb'''204124 execve("/bin/sh", ["/bin/sh", "run.sh"], 0x7ffee467da90 /* 94 vars */) = 0
204124 newfstatat(AT_FDCWD</tmp/13320-cap/repo>, "/tmp/13320-cap/repo", {st_mode=S_IFDIR|0775, st_size=4096, ...}, 0) = 0
204124 openat(AT_FDCWD</tmp/13320-cap/repo>, "run.sh", O_RDONLY) = 3</tmp/13320-cap/repo/run.sh>
204124 newfstatat(AT_FDCWD</tmp/13320-cap/repo>, "/home/leo/.cargo/bin/cat", 0x7ffff4efaf60, 0) = -1 ENOENT (No such file or directory)
204124 newfstatat(AT_FDCWD</tmp/13320-cap/repo>, "/usr/bin/cat", {st_mode=S_IFREG|0755, st_size=39384, ...}, 0) = 0
204124 vfork( <unfinished ...>
204641 execve("/usr/bin/cat", ["cat", "data.txt"], 0x5930ceb14588 /* 94 vars */ <unfinished ...>
204124 <... vfork resumed>)             = 204641
204124 wait4(-1,  <unfinished ...>
204641 <... execve resumed>)            = 0
204641 openat(AT_FDCWD</tmp/13320-cap/repo>, "data.txt", O_RDONLY) = 3</tmp/13320-cap/repo/data.txt>
204641 exit_group(0)                    = ?
204641 +++ exited with 0 +++
204124 <... wait4 resumed>[{WIFEXITED(s) && WEXITSTATUS(s) == 0}], 0, NULL) = 204641
204124 --- SIGCHLD {si_signo=SIGCHLD, si_code=CLD_EXITED, si_pid=204641, si_uid=1000, si_status=0, si_utime=0, si_stime=0} ---
204124 wait4(-1, 0x7ffff4efaebc, WNOHANG, NULL) = -1 ECHILD (No child processes)
204124 chdir("/tmp/13320-cap/repo/sub") = 0
204124 openat(AT_FDCWD</tmp/13320-cap/repo/sub>, "/dev/null", O_WRONLY|O_CREAT|O_TRUNC, 0666) = 3</dev/null>
204124 newfstatat(AT_FDCWD</tmp/13320-cap/repo/sub>, "/usr/bin/ls", {st_mode=S_IFREG|0755, st_size=142312, ...}, 0) = 0
204124 vfork( <unfinished ...>
204663 execve("/usr/bin/ls", ["ls", "."], 0x5930ceb14aa8 /* 94 vars */) = 0
204124 <... vfork resumed>)             = 204663
204124 wait4(-1,  <unfinished ...>
204663 statx(AT_FDCWD</tmp/13320-cap/repo/sub>, ".", AT_STATX_SYNC_AS_STAT|AT_NO_AUTOMOUNT, STATX_MODE, {stx_mask=STATX_TYPE|STATX_MODE|STATX_NLINK|STATX_UID|STATX_GID|STATX_ATIME|STATX_INO|STATX_SIZE|STATX_BLOCKS|STATX_MNT_ID, stx_attributes=0, stx_mode=S_IFDIR|0775, stx_size=4096, ...}) = 0
204663 openat(AT_FDCWD</tmp/13320-cap/repo/sub>, ".", O_RDONLY|O_NONBLOCK|O_CLOEXEC|O_DIRECTORY) = 3</tmp/13320-cap/repo/sub>
204663 getdents64(3</tmp/13320-cap/repo/sub>, 0x62a5a84e2d20 /* 3 entries */, 32768) = 80
204663 getdents64(3</tmp/13320-cap/repo/sub>, 0x62a5a84e2d20 /* 0 entries */, 32768) = 0
204663 exit_group(0)                    = ?
204663 +++ exited with 0 +++
204124 <... wait4 resumed>[{WIFEXITED(s) && WEXITSTATUS(s) == 0}], 0, NULL) = 204663
204124 vfork( <unfinished ...>
204727 execve("/usr/bin/mkdir", ["mkdir", "newdir"], 0x5930ceb150e8 /* 94 vars */ <unfinished ...>
204124 <... vfork resumed>)             = 204727
204727 <... execve resumed>)            = 0
204727 mkdir("newdir", 0777)            = 0
204727 exit_group(0)                    = ?
204727 +++ exited with 0 +++
204124 openat(AT_FDCWD</tmp/13320-cap/repo/sub>, "out.txt", O_WRONLY|O_CREAT|O_TRUNC, 0666) = 3</tmp/13320-cap/repo/sub/out.txt>
204124 vfork( <unfinished ...>
204750 execve("/usr/bin/rm", ["rm", "out.txt"], 0x5930ceb17558 /* 94 vars */ <unfinished ...>
204124 <... vfork resumed>)             = 204750
204750 <... execve resumed>)            = 0
204750 unlinkat(AT_FDCWD</tmp/13320-cap/repo/sub>, "out.txt", 0) = 0
204750 exit_group(0)                    = ?
204750 +++ exited with 0 +++
204124 vfork( <unfinished ...>
204755 execve("/usr/bin/mv", ["mv", "data.txt", "data2.txt"], 0x5930ceb17b98 /* 94 vars */ <unfinished ...>
204124 <... vfork resumed>)             = 204755
204755 <... execve resumed>)            = 0
204755 renameat2(AT_FDCWD</tmp/13320-cap/repo/sub>, "data.txt", AT_FDCWD</tmp/13320-cap/repo/sub>, "data2.txt", RENAME_NOREPLACE) = -1 ENOENT (No such file or directory)
204755 exit_group(1)                    = ?
204755 +++ exited with 1 +++
204124 vfork( <unfinished ...>
204789 execve("/usr/bin/cat", ["cat", "missing.txt"], 0x5930ceb18398 /* 94 vars */ <unfinished ...>
204124 <... vfork resumed>)             = 204789
204789 <... execve resumed>)            = 0
204789 openat(AT_FDCWD</tmp/13320-cap/repo/sub>, "missing.txt", O_RDONLY) = -1 ENOENT (No such file or directory)
204789 exit_group(1)                    = ?
204789 +++ exited with 1 +++
204124 clone(child_stack=NULL, flags=CLONE_CHILD_CLEARTID|CLONE_CHILD_SETTID|SIGCHLD, child_tidptr=0x7ee60f314a10) = 204794
204124 wait4(-1,  <unfinished ...>
204794 chdir("/tmp/13320-cap/repo")     = 0
204794 execve("/usr/bin/cat", ["cat", "data.txt"], 0x5930ceb187c8 /* 94 vars */) = 0
204794 openat(AT_FDCWD</tmp/13320-cap/repo>, "data.txt", O_RDONLY) = 3</tmp/13320-cap/repo/data.txt>
204794 exit_group(0)                    = ?
204794 +++ exited with 0 +++
204124 <... wait4 resumed>[{WIFEXITED(s) && WEXITSTATUS(s) == 0}], 0, NULL) = 204794
204124 exit_group(0)                    = ?
204124 +++ exited with 0 +++
'''

#: `/bin/sh -c 'cat secret.txt data.txt/x; test -r data.txt; readlink link.txt'` in REPO, secret.txt mode 000.
SHELL_PROBES = rb'''543250 execve("/bin/sh", ["/bin/sh", "-c", "cat secret.txt data.txt/x 2>/dev/null; test -r data.txt; readlink link.txt >/dev/null; true"], 0x7fff67fb95c8 /* 94 vars */) = 0
543250 vfork( <unfinished ...>
543387 execve("/usr/bin/cat", ["cat", "secret.txt", "data.txt/x"], 0x5d88e50d7a78 /* 94 vars */ <unfinished ...>
543250 <... vfork resumed>)             = 543387
543387 <... execve resumed>)            = 0
543387 openat(AT_FDCWD</tmp/13320-cap/repo>, "secret.txt", O_RDONLY) = -1 EACCES (Permission denied)
543387 openat(AT_FDCWD</tmp/13320-cap/repo>, "data.txt/x", O_RDONLY) = -1 ENOTDIR (Not a directory)
543387 exit_group(1)                    = ?
543387 +++ exited with 1 +++
543250 faccessat2(AT_FDCWD</tmp/13320-cap/repo>, "data.txt", R_OK, AT_EACCESS) = 0
543250 vfork( <unfinished ...>
543466 execve("/usr/bin/readlink", ["readlink", "link.txt"], 0x5d88e50d7e48 /* 94 vars */ <unfinished ...>
543250 <... vfork resumed>)             = 543466
543466 <... execve resumed>)            = 0
543466 readlink("link.txt", "data.txt", 64) = 8
543466 exit_group(0)                    = ?
543466 +++ exited with 0 +++
543250 exit_group(0)                    = ?
543250 +++ exited with 0 +++
'''

#: `python3 -I -c` in REPO: os.access('sub/../data.txt'); fork; the child: os.access('data.txt'),
#: os.chdir('sub'), os.access('inner.txt'), os.access('../data.txt'), os._exit(3); then os.access('data.txt').
PYTHON_FORK = rb'''543630 execve("/usr/bin/python3", ["/usr/bin/python3", "-I", "-c", "import os\nos.access(\"sub/../data.txt\", os.R_OK)\npid = os.fork()\nif pid == 0:\n    os.access(\"data.txt\", os.R_OK); os.chdir(\"sub\"); os.access(\"inner.txt\", os.R_OK); os.access(\"../data.txt\", os.F_OK); os._exit(3)\nos.waitpid(pid, 0)\nos.access(\"data.txt\", os.F_OK)"], 0x7ffe7cd03070 /* 94 vars */) = 0
543630 access("sub/../data.txt", R_OK)  = 0
543630 clone(child_stack=NULL, flags=CLONE_CHILD_CLEARTID|CLONE_CHILD_SETTID|SIGCHLD, child_tidptr=0x74855f99e350) = 543877
543630 wait4(543877,  <unfinished ...>
543877 access("data.txt", R_OK)         = 0
543877 chdir("sub")                     = 0
543877 access("inner.txt", R_OK)        = 0
543877 access("../data.txt", F_OK)      = 0
543877 exit_group(3)                    = ?
543877 +++ exited with 3 +++
543630 <... wait4 resumed>[{WIFEXITED(s) && WEXITSTATUS(s) == 3}], 0, NULL) = 543877
543630 access("data.txt", F_OK)         = 0
543630 exit_group(0)                    = ?
543630 +++ exited with 0 +++
'''

#: `python3 -I child.py` in REPO: a loopback server, connects over inet, inet6, a unix path and an
#: abstract name, stats of awkward names, an over-long open, a subprocess.run(['true']) PATH search.
PYTHON_CHILD = rb'''267301 execve("/usr/bin/python3", ["/usr/bin/python3", "-I", "child.py"], 0x7fff4f287188 /* 94 vars */) = 0
267301 readlink("/usr/bin/python3", "python3.12", 4096) = 10
267301 readlink("/usr/bin/python3.12", 0x7ffd1c8ae010, 4096) = -1 EINVAL (Invalid argument)
267301 bind(3<socket:[1484973231]>, {sa_family=AF_INET, sin_port=htons(0), sin_addr=inet_addr("127.0.0.1")}, 16) = 0
267301 connect(4<socket:[1484973232]>, {sa_family=AF_INET, sin_port=htons(36043), sin_addr=inet_addr("127.0.0.1")}, 16) = 0
267301 connect(4<socket:[1484973233]>, {sa_family=AF_INET6, sin6_port=htons(36043), sin6_flowinfo=htonl(0), inet_pton(AF_INET6, "::1", &sin6_addr), sin6_scope_id=0}, 28) = -1 ECONNREFUSED (Connection refused)
267301 connect(5<socket:[1484973234]>, {sa_family=AF_UNIX, sun_path="/tmp/13320-cap/no.sock"}, 25) = -1 ENOENT (No such file or directory)
267301 connect(6<socket:[1484973236]>, {sa_family=AF_UNIX, sun_path=@"abstract-name"}, 16) = -1 ECONNREFUSED (Connection refused)
267301 newfstatat(AT_FDCWD</tmp/13320-cap/repo>, "q\"uote\\back", 0x7ffd1c8b3290, 0) = -1 ENOENT (No such file or directory)
267301 newfstatat(AT_FDCWD</tmp/13320-cap/repo>, "\x62\x61\x64\xff\x62\x79\x74\x65", 0x7ffd1c8b32f0, 0) = -1 ENOENT (No such file or directory)
267301 newfstatat(AT_FDCWD</tmp/13320-cap/repo>, "tab\there", 0x7ffd1c8b32f0, 0) = -1 ENOENT (No such file or directory)
267301 newfstatat(AT_FDCWD</tmp/13320-cap/repo>, "\xc3\xa9", 0x7ffd1c8b32f0, 0) = -1 ENOENT (No such file or directory)
267301 openat(AT_FDCWD</tmp/13320-cap/repo>, "''' + b'a' * 4096 + rb'''"..., O_RDONLY|O_CLOEXEC) = -1 ENAMETOOLONG (File name too long)
267301 access("data.txt", R_OK)         = 0
267301 vfork( <unfinished ...>
267650 execve("/home/leo/.cargo/bin/true", ["true"], 0x7ffd1c8b3988 /* 94 vars */) = -1 ENOENT (No such file or directory)
267650 execve("/usr/local/bin/true", ["true"], 0x7ffd1c8b3988 /* 94 vars */) = -1 ENOENT (No such file or directory)
267650 execve("/usr/bin/true", ["true"], 0x7ffd1c8b3988 /* 94 vars */ <unfinished ...>
267301 <... vfork resumed>)             = 267650
267301 wait4(267650,  <unfinished ...>
267650 <... execve resumed>)            = 0
267650 exit_group(0)                    = ?
267650 +++ exited with 0 +++
267301 <... wait4 resumed>[{WIFEXITED(s) && WEXITSTATUS(s) == 0}], 0, NULL) = 267650
267301 exit_group(0)                    = ?
267301 +++ exited with 0 +++
'''

#: `python3 -I -c` in REPO: fd = os.open('sub', O_DIRECTORY); os.fchdir(fd); open('inner.txt');
#: a socket bound to ('127.0.0.1', 47613) (from a second run, spliced in); os.listdir('.').
PYTHON_FCHDIR = rb'''288862 execve("/usr/bin/python3", ["/usr/bin/python3", "-I", "-c", "..."], 0x7ffd373cc030 /* 94 vars */) = 0
288862 openat(AT_FDCWD</tmp/13320-cap/repo>, "sub", O_RDONLY|O_CLOEXEC|O_DIRECTORY) = 3</tmp/13320-cap/repo/sub>
288862 fchdir(3</tmp/13320-cap/repo/sub>) = 0
288862 readlinkat(3</tmp/13320-cap/repo/sub>, "inner.txt", 0x7ffcb109aba0, 4096) = -1 EINVAL (Invalid argument)
288862 faccessat2(3</tmp/13320-cap/repo/sub>, "inner.txt", R_OK, 0) = 0
288862 bind(3<socket:[1485718546]>, {sa_family=AF_INET, sin_port=htons(47613), sin_addr=inet_addr("127.0.0.1")}, 16) = 0
288862 bind(4<socket:[1485219247]>, {sa_family=AF_INET6, sin6_port=htons(0), sin6_flowinfo=htonl(0), inet_pton(AF_INET6, "::1", &sin6_addr), sin6_scope_id=0}, 28) = 0
288862 exit_group(0)                    = ?
288862 +++ exited with 0 +++
'''

#: `/bin/sh -c 'kill -9 $$'` in REPO.
SHELL_KILLED = rb'''288830 execve("/bin/sh", ["/bin/sh", "-c", "kill -9 $$"], 0x7ffcf7afe068 /* 94 vars */) = 0
288830 newfstatat(AT_FDCWD</tmp/13320-cap/repo>, ".", {st_mode=S_IFDIR|0775, st_size=4096, ...}, 0) = 0
288830 kill(288830, SIGKILL)            = ?
288830 +++ killed by SIGKILL +++
'''


#: `python3 -I -c` in /tmp/13320-amend: a thread, not the leader, calls os.execv('/bin/cat', ['cat',
#: '/etc/hostname']), so the kernel gives the exec'ing thread the leader's pid. Under --seccomp-bpf
#: strace 6.8 prints a bogus error on the leader's resumption; without it, ``= 0``.
THREAD_EXEC = rb'''236975 execve("/usr/bin/python3", ["/usr/bin/python3", "-I", "-c", "..."], 0x7fff2fa627f0 /* 94 vars */) = 0
236975 clone3({flags=CLONE_VM|CLONE_FS|CLONE_FILES|CLONE_SIGHAND|CLONE_THREAD|CLONE_SYSVSEM|CLONE_SETTLS|CLONE_PARENT_SETTID|CLONE_CHILD_CLEARTID, child_tid=0x772a9b9ff990, parent_tid=0x772a9b9ff990, exit_signal=0, stack=0x772a9b1ff000, stack_size=0x7fff80, tls=0x772a9b9ff6c0} => {parent_tid=[236993]}, 88) = 236993
236993 execve("/bin/cat", ["cat", "/etc/hostname"], 0x7ffffc1b0fe0 /* 94 vars */ <pid changed to 236975 ...>
236975 +++ superseded by execve in pid 236993 +++
236975 <... execve resumed>)            = -1 (errno 18446744073709551595)
236975 openat(AT_FDCWD</tmp/13320-amend>, "/etc/hostname", O_RDONLY) = 3</etc/hostname>
236975 exit_group(0)                    = ?
236975 +++ exited with 0 +++
'''
THREAD_EXEC_UNFILTERED = THREAD_EXEC.replace(b'= -1 (errno 18446744073709551595)', b'= 0')


def _parsed(data: bytes) -> ParsedTrace:
    return parse_trace(data, REPO)


def _by_program(parsed: ParsedTrace) -> dict[str | None, list[object]]:
    grouped: dict[str | None, list[object]] = {}
    for access, program in parsed.accesses:
        grouped.setdefault(program, []).append(access)
    return grouped


class TestPaths:
    def test_a_read_mode_open_is_a_read_by_the_program_its_pid_last_executed(self) -> None:
        parsed = _parsed(SHELL_RUN)

        assert (PathAccess(REPO / 'data.txt', READ, True), '/usr/bin/cat') in parsed.accesses
        assert (PathAccess(REPO / 'run.sh', READ, True), '/bin/sh') in parsed.accesses

    def test_only_a_missing_entry_is_not_found(self) -> None:
        shell = _parsed(SHELL_RUN).accesses
        probes = _parsed(SHELL_PROBES).accesses

        assert (PathAccess(REPO / 'sub/missing.txt', READ, False), '/usr/bin/cat') in shell
        assert (PathAccess(REPO / 'data.txt/x', READ, False), '/usr/bin/cat') in probes
        assert (PathAccess(REPO / 'secret.txt', READ, True), '/usr/bin/cat') in probes

    def test_the_stat_access_and_readlink_families_are_probes(self) -> None:
        shell = _parsed(SHELL_RUN).accesses
        probes = _parsed(SHELL_PROBES).accesses
        dirfd = _parsed(PYTHON_FCHDIR).accesses

        assert (PathAccess(P('/home/leo/.cargo/bin/cat'), PROBE, False), '/bin/sh') in shell
        assert (PathAccess(REPO / 'sub', PROBE, True), '/usr/bin/ls') in shell
        assert (PathAccess(REPO / 'data.txt', PROBE, True), '/bin/sh') in probes
        assert (PathAccess(REPO / 'link.txt', PROBE, True), '/usr/bin/readlink') in probes
        assert (PathAccess(REPO / 'sub/inner.txt', PROBE, True), '/usr/bin/python3') in dirfd
        assert [access for access, _ in dirfd].count(PathAccess(REPO / 'sub/inner.txt', PROBE, True)) == 1

    def test_an_exec_reads_its_program_and_a_failed_path_candidate_is_a_missing_probe(self) -> None:
        parsed = _parsed(PYTHON_CHILD)

        assert (PathAccess(P('/usr/bin/python3'), READ, True), None) in parsed.accesses
        assert (PathAccess(P('/usr/bin/true'), READ, True), '/usr/bin/python3') in parsed.accesses
        assert (PathAccess(P('/home/leo/.cargo/bin/true'), PROBE, False), '/usr/bin/python3') in parsed.accesses
        assert (PathAccess(P('/usr/local/bin/true'), PROBE, False), '/usr/bin/python3') in parsed.accesses

    def test_a_directory_open_is_a_probe_and_its_entries_a_listing(self) -> None:
        shell = _parsed(SHELL_RUN).accesses
        dirfd = _parsed(PYTHON_FCHDIR).accesses

        assert (PathAccess(REPO / 'sub', LISTING, True), '/usr/bin/ls') in shell
        assert (PathAccess(REPO / 'sub', PROBE, True), '/usr/bin/python3') in dirfd
        assert (PathAccess(REPO / 'sub', READ, True), '/usr/bin/ls') not in shell

    def test_writes_and_namespace_changes_are_not_accesses(self) -> None:
        paths = {access.path for access, _ in _parsed(SHELL_RUN).accesses if isinstance(access, PathAccess)}

        assert P('/dev/null') not in paths
        assert REPO / 'sub/out.txt' not in paths
        assert REPO / 'sub/newdir' not in paths
        assert REPO / 'sub/data.txt' not in paths
        assert REPO / 'sub/data2.txt' not in paths

    def test_a_relative_path_follows_chdir_and_a_forked_pid_starts_in_its_parents_directory(self) -> None:
        parsed = _parsed(PYTHON_FORK)

        assert [access for access, _ in parsed.accesses if isinstance(access, PathAccess)] == [
            PathAccess(P('/usr/bin/python3'), READ, True),
            PathAccess(REPO / 'data.txt', PROBE, True),
            PathAccess(REPO / 'sub', PROBE, True),
            PathAccess(REPO / 'sub/inner.txt', PROBE, True),
        ]

    def test_fchdir_moves_the_directory_of_a_later_relative_path(self) -> None:
        parsed = _parsed(PYTHON_FCHDIR + b'288862 access("later.txt", F_OK) = -1 ENOENT (No such file or directory)\n')

        assert (PathAccess(REPO / 'sub/later.txt', PROBE, False), '/usr/bin/python3') in parsed.accesses

    def test_a_hex_escaped_directory_decoration_anchors_a_relative_path(self) -> None:
        # `/usr/bin/cat f` run in the directory /tmp/13320-cap/odd>dir é.
        parsed = _parsed(
            rb'''442190 execve("/usr/bin/cat", ["/usr/bin/cat", "f"], 0x7ffc79edcfb0 /* 94 vars */) = 0
442190 openat(AT_FDCWD<\x2f\x74\x6d\x70\x2f\x31\x33\x33\x32\x30\x2d\x63\x61\x70\x2f\x6f\x64\x64\x3e\x64\x69\x72\x20\xc3\xa9>, "f", O_RDONLY) = 3<\x2f\x74\x6d\x70\x2f\x31\x33\x33\x32\x30\x2d\x63\x61\x70\x2f\x6f\x64\x64\x3e\x64\x69\x72\x20\xc3\xa9\x2f\x66>
''')

        assert (PathAccess(P('/tmp/13320-cap/odd>dir é/f'), READ, True), '/usr/bin/cat') in parsed.accesses

    def test_an_unfinished_call_and_its_resumption_are_one_access(self) -> None:
        parsed = _parsed(
            b'9 execve("/usr/bin/cat", ["cat", "a.txt"], 0x7ffd /* 3 vars */) = 0\n'
            b'9 openat(AT_FDCWD</tmp/13320-cap/repo>, "a.txt", O_RDONLY <unfinished ...>\n'
            b'10 exit_group(0) = ?\n'
            b'9 <... openat resumed>) = -1 ENOENT (No such file or directory)\n'
        )

        assert parsed.accesses == (
            (PathAccess(P('/usr/bin/cat'), READ, True), None),
            (PathAccess(REPO / 'a.txt', READ, False), '/usr/bin/cat'),
        )
        assert parsed.unparsed == ()


class TestNetwork:
    def test_connects_are_connections_or_unix_sockets(self) -> None:
        accesses = [access for access, _ in _parsed(PYTHON_CHILD).accesses]

        assert Connection('127.0.0.1', 36043) in accesses
        assert Connection('::1', 36043) in accesses
        assert UnixSocket(P('/tmp/13320-cap/no.sock')) in accesses
        assert UnixSocket(None) in accesses

    def test_an_inet_bind_to_a_named_port_is_a_bound_port(self) -> None:
        assert _parsed(PYTHON_FCHDIR).bound_ports == frozenset({47613})
        assert _parsed(PYTHON_CHILD).bound_ports == frozenset()


class TestProcesses:
    def test_exit_and_kill_lines_end_their_pids(self) -> None:
        shell = _parsed(SHELL_RUN)
        killed = _parsed(SHELL_KILLED)

        assert shell.pids == shell.ended == frozenset({204124, 204641, 204663, 204727, 204750, 204755, 204789, 204794})
        assert killed.pids == killed.ended == frozenset({288830})

    def test_a_pid_without_an_exit_line_is_seen_but_not_ended(self) -> None:
        cut = PYTHON_FORK.split(b'543877 exit_group(3)')[0]

        parsed = _parsed(cut)

        assert parsed.pids == frozenset({543630, 543877})
        assert parsed.ended == frozenset()

    @pytest.mark.parametrize('trace', [THREAD_EXEC, THREAD_EXEC_UNFILTERED], ids=['seccomp-bpf', 'unfiltered'])
    def test_a_threads_exec_ends_the_thread_and_runs_the_new_program_as_the_leader(self, trace: bytes) -> None:
        parsed = _parsed(trace)

        assert parsed.pids == parsed.ended == frozenset({236975, 236993})
        assert (PathAccess(P('/bin/cat'), READ, True), '/usr/bin/python3') in parsed.accesses
        assert (PathAccess(P('/etc/hostname'), READ, True), '/bin/cat') in parsed.accesses
        assert parsed.unparsed == ()

    @pytest.mark.parametrize(('trace', 'cloned'), [
        (SHELL_RUN, {204641, 204663, 204727, 204750, 204755, 204789, 204794}),
        (PYTHON_FORK, {543877}),
        (THREAD_EXEC, {236993}),
    ], ids=['vfork-and-clone', 'fork', 'clone3'])
    def test_cloned_names_each_pid_a_successful_clone_returned(self, trace: bytes, cloned: set[int]) -> None:
        assert read_given(trace, REPO).cloned == frozenset(cloned)

    def test_a_failed_clone_returns_no_pid(self) -> None:
        failed = (
            b'7 clone(child_stack=NULL, flags=CLONE_CHILD_CLEARTID|CLONE_CHILD_SETTID|SIGCHLD, '
            b'child_tidptr=0x7ee60f314a10) = -1 EAGAIN (Resource temporarily unavailable)\n'
            b'7 exit_group(1)                        = ?\n'
            b'7 +++ exited with 1 +++\n'
        )

        given = read_given(failed, REPO)

        assert given.cloned == frozenset()
        assert given.unparsed == ()

    def test_a_cloned_pid_without_a_line_of_its_own_is_unended_but_not_among_the_pids(self) -> None:
        given = read_given(CLONED_ONLY, REPO)

        assert given.unended == frozenset({300})
        assert given.pids == frozenset({200})

    def test_a_pid_whose_exit_the_trace_does_not_show_yet_is_unended(self) -> None:
        assert read_given(CLONED_ONLY.removesuffix(CLONER_EXITED), REPO).unended == frozenset({200, 300})

    def test_a_cloned_pid_whose_exit_the_trace_shows_is_not_unended(self) -> None:
        assert read_given(CLONED_ONLY + b'300 +++ exited with 0 +++\n', REPO).unended == frozenset()


#: The line strace prints once pid 200 of CLONED_ONLY has exited.
CLONER_EXITED = b'200 +++ exited with 0 +++\n'
#: Pid 200 clones pid 300, which makes no traced call of its own, then exits.
CLONED_ONLY = b'''200 clone(child_stack=NULL, flags=CLONE_CHILD_CLEARTID|CLONE_CHILD_SETTID|SIGCHLD, child_tidptr=0x7ee60f314a10) = 300
200 exit_group(0)                       = ?
''' + CLONER_EXITED


class TestUnreadable:
    def test_a_truncated_string_is_kept_unparsed_and_never_guessed(self) -> None:
        parsed = _parsed(PYTHON_CHILD)

        [unparsed] = [line for line in parsed.unparsed if 'ENAMETOOLONG' in line]
        assert unparsed.startswith('267301 openat(')
        assert not any(isinstance(access, PathAccess) and access.path.name.startswith('aaaa')
                       for access, _ in parsed.accesses)

    def test_an_undecodable_path_is_kept_unparsed(self) -> None:
        parsed = _parsed(PYTHON_CHILD)

        assert any(r'\xff' in line for line in parsed.unparsed)
        assert len(parsed.unparsed) == 2

    def test_escapes_decode(self) -> None:
        paths = {access.path for access, _ in _parsed(PYTHON_CHILD).accesses if isinstance(access, PathAccess)}

        assert REPO / 'q"uote\\back' in paths
        assert REPO / 'tab\there' in paths
        assert REPO / 'é' in paths

    def test_a_resumption_without_its_start_is_kept_unparsed(self) -> None:
        parsed = _parsed(b'7 <... openat resumed>) = 3\n')

        assert parsed.unparsed == ('7 <... openat resumed>) = 3',)
        assert parsed.accesses == ()


def test_each_access_of_a_program_appears_once_in_first_seen_order() -> None:
    parsed = _parsed(SHELL_RUN)

    assert len(parsed.accesses) == len(set(parsed.accesses))
    cat = _by_program(parsed)['/usr/bin/cat']
    assert cat.index(PathAccess(REPO / 'data.txt', READ, True)) < cat.index(
        PathAccess(REPO / 'sub/missing.txt', READ, False))
    assert parsed.accesses[0] == (PathAccess(P('/bin/sh'), READ, True), None)


W = '/tmp/15445-cap/w'

#: `/bin/sh run.sh` in W, run.sh being: cat sub/../f2; stat nolink/../f2 2>/dev/null; mv f3 f4;
#: echo x > out.txt; python3 -I -c 'import os; os.chdir("a/../b"); os.access("f", os.F_OK)';
#: python3 -I -c with pwd.getpwuid(0) (glibc's nscd probe) and a connect to its own loopback listener.
GIVEN_RUN = rb'''1482662 execve("/bin/sh", ["/bin/sh", "run.sh"], 0x7ffca1855d08 /* 97 vars */) = 0
1482662 openat(AT_FDCWD</tmp/15445-cap/w>, "run.sh", O_RDONLY) = 3</tmp/15445-cap/w/run.sh>
1482662 vfork( <unfinished ...>
1482665 execve("/usr/bin/cat", ["cat", "sub/../f2"], 0x6061fb5a4618 /* 97 vars */ <unfinished ...>
1482662 <... vfork resumed>)            = 1482665
1482662 wait4(-1,  <unfinished ...>
1482665 <... execve resumed>)           = 0
1482665 openat(AT_FDCWD</tmp/15445-cap/w>, "sub/../f2", O_RDONLY) = 3</tmp/15445-cap/w/f2>
1482665 exit_group(0)                   = ?
1482665 +++ exited with 0 +++
1482662 <... wait4 resumed>[{WIFEXITED(s) && WEXITSTATUS(s) == 0}], 0, NULL) = 1482665
1482662 openat(AT_FDCWD</tmp/15445-cap/w>, "/dev/null", O_WRONLY|O_CREAT|O_TRUNC, 0666) = 3</dev/null>
1482662 vfork( <unfinished ...>
1482669 execve("/usr/bin/stat", ["stat", "nolink/../f2"], 0x6061fb5a4688 /* 97 vars */) = 0
1482662 <... vfork resumed>)            = 1482669
1482662 wait4(-1,  <unfinished ...>
1482669 statx(AT_FDCWD</tmp/15445-cap/w>, "nolink/../f2", AT_STATX_SYNC_AS_STAT|AT_SYMLINK_NOFOLLOW|AT_NO_AUTOMOUNT, STATX_ALL, 0x7fffb23f6910) = -1 ENOENT (No such file or directory)
1482669 exit_group(1)                   = ?
1482669 +++ exited with 1 +++
1482662 <... wait4 resumed>[{WIFEXITED(s) && WEXITSTATUS(s) == 1}], 0, NULL) = 1482669
1482662 vfork( <unfinished ...>
1482966 execve("/usr/bin/mv", ["mv", "f3", "f4"], 0x6061fb5a4ab8 /* 97 vars */ <unfinished ...>
1482662 <... vfork resumed>)            = 1482966
1482662 wait4(-1,  <unfinished ...>
1482966 <... execve resumed>)           = 0
1482966 renameat2(AT_FDCWD</tmp/15445-cap/w>, "f3", AT_FDCWD</tmp/15445-cap/w>, "f4", RENAME_NOREPLACE) = 0
1482966 exit_group(0)                   = ?
1482966 +++ exited with 0 +++
1482662 <... wait4 resumed>[{WIFEXITED(s) && WEXITSTATUS(s) == 0}], 0, NULL) = 1482966
1482662 openat(AT_FDCWD</tmp/15445-cap/w>, "out.txt", O_WRONLY|O_CREAT|O_TRUNC, 0666) = 3</tmp/15445-cap/w/out.txt>
1482662 vfork( <unfinished ...>
1483074 execve("/usr/bin/python3", ["python3", "-I", "-c", "import os; os.chdir(\"a/../b\"); os.access(\"f\", os.F_OK)"], 0x6061fb5a7138 /* 97 vars */ <unfinished ...>
1482662 <... vfork resumed>)            = 1483074
1483074 <... execve resumed>)           = 0
1482662 wait4(-1,  <unfinished ...>
1483074 chdir("a/../b")                 = 0
1483074 access("f", F_OK)               = 0
1483074 exit_group(0)                   = ?
1483074 +++ exited with 0 +++
1482662 <... wait4 resumed>[{WIFEXITED(s) && WEXITSTATUS(s) == 0}], 0, NULL) = 1483074
1482662 vfork( <unfinished ...>
1483264 execve("/usr/bin/python3", ["python3", "-I", "-c", "\nimport socket, pwd, threading\npwd.getpwuid(0)\ns = socket.socket(); s.bind((\"127.0.0.1\", 0)); s.listen()\nc = socket.create_connection(s.getsockname()); c.close(); s.close()\n"], 0x6061fb5a7538 /* 97 vars */ <unfinished ...>
1482662 <... vfork resumed>)            = 1483264
1482662 wait4(-1,  <unfinished ...>
1483264 <... execve resumed>)           = 0
1483264 connect(3<socket:[3641338741]>, {sa_family=AF_UNIX, sun_path="/var/run/nscd/socket"}, 110) = -1 ENOENT (No such file or directory)
1483264 bind(3<socket:[3641338743]>, {sa_family=AF_INET, sin_port=htons(0), sin_addr=inet_addr("127.0.0.1")}, 16) = 0
1483264 connect(4<socket:[3641338744]>, {sa_family=AF_INET, sin_port=htons(35417), sin_addr=inet_addr("127.0.0.1")}, 16) = 0
1483264 exit_group(0)                   = ?
1483264 +++ exited with 0 +++
1482662 <... wait4 resumed>[{WIFEXITED(s) && WEXITSTATUS(s) == 0}], 0, NULL) = 1483264
1482662 exit_group(0)                   = ?
1482662 +++ exited with 0 +++
'''


def _given(data: bytes, *, also: frozenset[str] = frozenset()) -> GivenTrace:
    return read_given(data, P(W), also=also)


class TestGiven:
    def test_a_relative_open_keeps_the_given_path_and_the_kernels_resolved_one(self) -> None:
        accesses = _given(GIVEN_RUN).accesses

        assert GivenAccess(given=f'{W}/sub/../f2', kind=READ, found=True, resolved=f'{W}/f2', error=None,
                           program='/usr/bin/cat') in accesses

    def test_a_failed_probe_keeps_the_given_path_its_error_and_no_resolved_path(self) -> None:
        accesses = _given(GIVEN_RUN).accesses

        assert GivenAccess(given=f'{W}/nolink/../f2', kind=PROBE, found=False, resolved=None, error='ENOENT',
                           program='/usr/bin/stat') in accesses

    def test_a_call_without_a_directory_argument_joins_to_the_chdir_text_unnormalized(self) -> None:
        accesses = _given(GIVEN_RUN).accesses

        assert GivenAccess(given=f'{W}/a/../b', kind=PROBE, found=True, resolved=None, error=None,
                           program='/usr/bin/python3') in accesses
        assert GivenAccess(given=f'{W}/a/../b/f', kind=PROBE, found=True, resolved=None, error=None,
                           program='/usr/bin/python3') in accesses

    def test_a_call_named_in_also_comes_back_whole_with_its_pids_directory_and_program(self) -> None:
        given = _given(GIVEN_RUN, also=frozenset({'renameat2'}))

        [renamed] = [traced for traced in given.other_calls if traced.call.name == 'renameat2']
        assert renamed.call.pid == 1482966
        assert renamed.call.args[1] == '"f3"' and renamed.call.args[3] == '"f4"'
        assert renamed.call.succeeded
        assert (renamed.cwd, renamed.program) == (W, '/usr/bin/mv')
        assert given.unparsed == ()

    def test_a_call_named_nowhere_is_neither_returned_nor_unparsed_even_when_malformed(self) -> None:
        broken = GIVEN_RUN + b'1482662 renameat2(AT_FDCWD</tmp/15445-cap/w>, "f3"\n'

        plain = _given(broken)
        asked = _given(broken, also=frozenset({'renameat2'}))

        assert [traced.call.name for traced in plain.other_calls if traced.call.name == 'renameat2'] == []
        assert plain.unparsed == ()
        assert asked.unparsed == ('1482662 renameat2(AT_FDCWD</tmp/15445-cap/w>, "f3"',)

    def test_a_writing_open_comes_back_as_another_call_and_never_as_an_access(self) -> None:
        given = _given(GIVEN_RUN)

        opened = [traced for traced in given.other_calls if traced.call.name == 'openat']
        assert [traced.call.args[1] for traced in opened] == ['"/dev/null"', '"out.txt"']
        assert opened[1].call.result_path() == f'{W}/out.txt'
        assert not any(access.given in ('/dev/null', f'{W}/out.txt') for access in given.accesses)

    def test_a_connection_carries_whether_it_succeeded_and_its_error(self) -> None:
        connections = _given(GIVEN_RUN).connections

        assert connections == (
            GivenConnection(peer=GivenSocket('/var/run/nscd/socket'), succeeded=False, error='ENOENT',
                            program='/usr/bin/python3'),
            GivenConnection(peer=Connection('127.0.0.1', 35417), succeeded=True, error=None,
                            program='/usr/bin/python3'),
        )

    def test_the_ports_pids_and_endings_are_as_parse_trace_reads_them(self) -> None:
        given = _given(GIVEN_RUN)
        parsed = parse_trace(GIVEN_RUN, P(W))

        assert (given.bound_ports, given.pids, given.ended, given.unparsed) == (
            parsed.bound_ports, parsed.pids, parsed.ended, parsed.unparsed,
        )

    def test_one_relative_open_by_pids_in_different_directories_joins_to_each_pids_own(self) -> None:
        given = _given(
            b'10 clone(child_stack=NULL, flags=SIGCHLD) = 11\n'
            b'11 chdir("/x") = 0\n'
            b'10 openat(AT_FDCWD, "f", O_RDONLY) = 3\n'
            b'11 openat(AT_FDCWD, "f", O_RDONLY) = 3\n'
        )

        assert [access.given for access in given.accesses if access.kind is READ] == [f'{W}/f', '/x/f']
        assert given.unparsed == ()

    def test_one_call_before_and_after_an_exec_carries_the_program_its_pid_ran_then(self) -> None:
        given = _given(
            b'10 access("/e", F_OK) = 0\n'
            b'10 execve("/bin/p", ["p"], 0x7ffe /* 3 vars */) = 0\n'
            b'10 access("/e", F_OK) = 0\n'
        )

        assert [access.program for access in given.accesses if access.given == '/e'] == [None, '/bin/p']

    def test_one_call_in_two_traces_joins_to_each_traces_own_root(self) -> None:
        trace = b'10 access("f", F_OK) = 0\n'

        joined = [[access.given for access in read_given(trace, P(root)).accesses] for root in ('/one', '/two')]

        assert joined == [['/one/f'], ['/two/f']]

    def test_one_call_handed_back_for_two_pids_keeps_each_ones_pid_line_directory_and_program(self) -> None:
        given = _given(
            b'10 clone(child_stack=NULL, flags=SIGCHLD) = 11\n'
            b'11 chdir("/x") = 0\n'
            b'11 execve("/bin/mv", ["mv", "a", "b"], 0x7ffe /* 3 vars */) = 0\n'
            b'10 rename("a", "b") = 0\n'
            b'11 rename("a", "b") = 0\n',
            also=frozenset({'rename'}),
        )

        assert [(traced.call.pid, traced.call.line, traced.cwd, traced.program) for traced in given.other_calls] == [
            (10, '10 rename("a", "b") = 0', W, None), (11, '11 rename("a", "b") = 0', '/x', '/bin/mv'),
        ]

    @pytest.mark.parametrize('moved', [b'chdir("/x") = 0', b'fchdir(3</x>) = 0'], ids=['chdir', 'fchdir'])
    def test_a_change_of_directory_repeated_by_another_pid_moves_that_pid_too(self, moved: bytes) -> None:
        given = _given(
            b'10 clone(child_stack=NULL, flags=SIGCHLD) = 11\n'
            b'11 access("/e", F_OK) = 0\n'
            b'10 ' + moved + b'\n'
            b'11 access("before", F_OK) = 0\n'
            b'11 ' + moved + b'\n'
            b'11 access("after", F_OK) = 0\n'
        )

        assert [access.given for access in given.accesses if access.given.endswith(('before', 'after'))] == [
            f'{W}/before', '/x/after',
        ]

    @pytest.mark.parametrize('unreadable', [
        '10 openat(AT_FDCWD, "trunc"..., O_RDONLY) = 3', '10 openat(AT_FDCWD, "open',
    ], ids=['truncated-string', 'no-closing-parenthesis'])
    def test_an_unreadable_line_that_appears_twice_is_unparsed_twice(self, unreadable: str) -> None:
        given = _given(f'{unreadable}\n{unreadable}\n'.encode())

        assert given.unparsed == (unreadable, unreadable)
        assert given.accesses == ()

    @pytest.mark.parametrize('trace', [SHELL_RUN, SHELL_PROBES, PYTHON_FORK, PYTHON_FCHDIR, GIVEN_RUN],
                             ids=['shell-run', 'shell-probes', 'python-fork', 'python-fchdir', 'given-run'])
    def test_parse_trace_is_read_given_with_each_path_normalized(self, trace: bytes) -> None:
        root = REPO if trace is not GIVEN_RUN else P(W)
        given = read_given(trace, root)
        parsed = parse_trace(trace, root)

        projected = dict.fromkeys(
            (PathAccess(P(os.path.normpath(access.given)), access.kind, access.found), access.program)
            for access in given.accesses
        )
        assert [item for item in parsed.accesses if isinstance(item[0], PathAccess)] == list(projected)
        assert {item for item in parsed.accesses if not isinstance(item[0], PathAccess)} == {
            (connection.peer if isinstance(connection.peer, Connection)
             else UnixSocket(None if connection.peer.given is None else P(os.path.normpath(connection.peer.given))),
             connection.program)
            for connection in given.connections
        }


STRACE = Path('/usr/bin/strace')


def _tracer(tmp_path: Path) -> Tracer:
    return Tracer(strace=STRACE, shim=tmp_path / 'shim.so')


def _trace_paths(tmp_path: Path) -> TracePaths:
    return TracePaths(trace=tmp_path / 'c.st', lock=tmp_path / 'c.st.lock')


def _file(path: Path, *, mode: int = 0o755, text: str = '#!/bin/sh\necho ran\n') -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding='utf-8')
    path.chmod(mode)
    return path


def _expected_prefix(trace: TracePaths, preload: bytes, argv0: bytes) -> list[bytes]:
    return [
        bytes(STRACE), *(os.fsencode(option) for option in STRACE_OPTIONS), b'-o', bytes(trace.trace),
        b'-E', preload, b'-E', LOCK_ENV.encode(), b'--argv0', argv0, b'--',
    ]


def _env(env_list: list[bytes]) -> dict[bytes, bytes]:
    return {name: value for name, _, value in (entry.partition(b'=') for entry in env_list)}


def _wrapped(candidates: tuple[Path, ...], tmp_path: Path) -> tuple[list[bytes], tuple[bytes, ...], list[bytes]] | Unwrapped:
    return wrapped_spawn(['prog'], tuple(os.fsencode(candidate) for candidate in candidates), None, [],
                         _tracer(tmp_path), _trace_paths(tmp_path))


def _unexecutable_interpreter_line(tmp_path: Path, shape: str) -> str:
    """A #! line whose interpreter the kernel will not exec: missing, a directory, a file without
    execute permission, or '/bin/sh\\r' from a CRLF line."""
    interpreters = {
        'missing': '/nonexistent/interpreter',
        'directory': str(tmp_path),
        'not-executable': str(_file(tmp_path / 'interpreter', mode=0o644)),
        'carriage-return': '/bin/sh\r',
    }
    return f'#!{interpreters[shape]}\n'


def _script_chain(directory: Path, scripts: int) -> Path:
    """The outermost of *scripts* #! scripts, each the interpreter of the next, the innermost run by /bin/sh."""
    interpreter = Path('/bin/sh')
    for depth in range(1, scripts + 1):
        interpreter = _file(directory / f'script{depth}', text=f'#!{interpreter}\n')
    return interpreter


class TestWrappedSpawn:
    def test_the_child_runs_under_strace_with_its_own_argv0_and_the_first_resolving_candidate(
        self, tmp_path: Path,
    ) -> None:
        program = _file(tmp_path / 'bin2' / 'prog')
        trace = _trace_paths(tmp_path)
        candidates = (os.fsencode(tmp_path / 'bin1' / 'prog'), os.fsencode(program))

        wrapped = wrapped_spawn(['prog', 'x', 'y'], candidates, None, [b'A=1', b'LD_PRELOAD=/old.so'],
                                _tracer(tmp_path), trace)

        assert not isinstance(wrapped, Unwrapped), wrapped
        args, executable_list, env_list = wrapped
        assert args == [*_expected_prefix(trace, b'LD_PRELOAD=/old.so', b'prog'), os.fsencode(program), b'x', b'y']
        assert executable_list == (bytes(STRACE),)
        assert _env(env_list) == {
            b'A': b'1', b'LD_PRELOAD': bytes(tmp_path / 'shim.so'), LOCK_ENV.encode(): bytes(trace.lock),
        }

    def test_a_child_without_its_own_preload_has_it_unset_for_the_target(self, tmp_path: Path) -> None:
        program = _file(tmp_path / 'prog')
        trace = _trace_paths(tmp_path)

        wrapped = wrapped_spawn([b'prog'], (os.fsencode(program),), None, [b'B=2', f'{LOCK_ENV}=/stale'.encode()],
                                _tracer(tmp_path), trace)

        assert not isinstance(wrapped, Unwrapped), wrapped
        args, _, env_list = wrapped
        assert args == [*_expected_prefix(trace, b'LD_PRELOAD', b'prog'), os.fsencode(program)]
        assert _env(env_list)[LOCK_ENV.encode()] == bytes(trace.lock)
        assert [entry for entry in env_list if entry.startswith(LOCK_ENV.encode())] == [
            LOCK_ENV.encode() + b'=' + bytes(trace.lock),
        ]

    def test_a_relative_candidate_resolves_at_the_childs_directory_and_runs_from_there(self, tmp_path: Path) -> None:
        _file(tmp_path / 'work' / 'prog')
        _file(tmp_path / 'work' / 'sub' / 'tool')

        bare = wrapped_spawn(['prog'], (b'prog',), str(tmp_path / 'work'), [], _tracer(tmp_path), _trace_paths(tmp_path))
        nested = wrapped_spawn(['tool'], (b'sub/tool',), os.fsencode(tmp_path / 'work'), [], _tracer(tmp_path),
                               _trace_paths(tmp_path))

        assert not isinstance(bare, Unwrapped) and bare[0][-1] == b'./prog'
        assert not isinstance(nested, Unwrapped) and nested[0][-1] == b'sub/tool'

    def test_without_an_env_list_the_child_inherits_this_process_environment(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv('DF_CHILD_TRACE_PROBE', 'inherited')
        program = _file(tmp_path / 'prog')

        wrapped = wrapped_spawn(['prog'], (os.fsencode(program),), None, None, _tracer(tmp_path), _trace_paths(tmp_path))

        assert not isinstance(wrapped, Unwrapped), wrapped
        assert _env(wrapped[2])[b'DF_CHILD_TRACE_PROBE'] == b'inherited'

    @pytest.mark.parametrize('shape', ['missing', 'not-executable', 'directory'])
    def test_no_resolving_candidate_leaves_the_spawn_unwrapped(self, tmp_path: Path, shape: str) -> None:
        candidate = tmp_path / 'prog'
        if shape == 'not-executable':
            _file(candidate, mode=0o644)
        elif shape == 'directory':
            candidate.mkdir(mode=0o755)

        assert _wrapped((candidate,), tmp_path) == Unwrapped(NO_CANDIDATE)

    @pytest.mark.defect('review:13320:014d6f2b4242')
    @pytest.mark.parametrize('shape', ['missing', 'directory', 'not-executable', 'carriage-return'])
    def test_a_script_whose_interpreter_cannot_exec_is_passed_over_for_the_next_candidate(
        self, tmp_path: Path, shape: str,
    ) -> None:
        broken = _file(tmp_path / 'bin1' / 'prog', text=_unexecutable_interpreter_line(tmp_path, shape))
        good = _file(tmp_path / 'bin2' / 'prog')

        wrapped = _wrapped((broken, good), tmp_path)

        assert not isinstance(wrapped, Unwrapped), wrapped
        assert wrapped[0][-1] == os.fsencode(good)
        assert _wrapped((broken,), tmp_path) == Unwrapped(NO_CANDIDATE)

    def test_an_elf_candidate_is_wrapped(self, tmp_path: Path) -> None:
        elf = Path(os.path.realpath(sys.executable))

        wrapped = _wrapped((elf,), tmp_path)

        assert not isinstance(wrapped, Unwrapped), wrapped
        assert wrapped[0][-1] == os.fsencode(elf)

    @pytest.mark.parametrize('scripts', [2, 5])
    def test_a_script_whose_interpreters_are_scripts_within_execves_bound_is_wrapped(
        self, tmp_path: Path, scripts: int,
    ) -> None:
        outermost = _script_chain(tmp_path / 'chain', scripts)

        wrapped = _wrapped((outermost,), tmp_path)

        assert not isinstance(wrapped, Unwrapped), wrapped
        assert wrapped[0][-1] == os.fsencode(outermost)

    @pytest.mark.defect('review:13320:014d6f2b4242')
    def test_a_chain_of_scripts_one_past_execves_bound_leaves_the_spawn_unwrapped_naming_it(
        self, tmp_path: Path,
    ) -> None:
        outermost = _script_chain(tmp_path / 'chain', 6)
        good = _file(tmp_path / 'bin2' / 'prog')

        wrapped = _wrapped((outermost, good), tmp_path)

        assert isinstance(wrapped, Unwrapped), wrapped
        assert str(outermost) in wrapped.reason

    @pytest.mark.defect('review:13320:014d6f2b4242')
    def test_an_executable_neither_elf_nor_script_leaves_the_spawn_unwrapped_naming_it(self, tmp_path: Path) -> None:
        plain = _file(tmp_path / 'bin1' / 'prog', text='echo hi\n')
        good = _file(tmp_path / 'bin2' / 'prog')

        wrapped = _wrapped((plain, good), tmp_path)

        assert isinstance(wrapped, Unwrapped), wrapped
        assert str(plain) in wrapped.reason


Claimed = list[tuple[FrameType | None, object]]


def _claiming(claimed: Claimed, *, takes: bool = True) -> Callable[[FrameType | None], Sink | None]:
    def claim(frame: FrameType | None) -> Sink | None:
        if not takes:
            claimed.append((frame, None))
            return None
        return lambda child: claimed.append((frame, child))
    return claim


def _on_stack(frame: FrameType | None, code: CodeType) -> bool:
    while frame is not None:
        if frame.f_code is code:
            return True
        frame = frame.f_back
    return False


_FAKE_STRACE = (
    '#!/bin/sh\n'
    'unset LD_PRELOAD DF_CHILD_TRACE_LOCK\n'
    'while [ "$1" != "--" ]; do shift; done\nshift\nexec "$@"\n'
)


def _fake_tracer(tmp_path: Path) -> Tracer:
    """A Tracer whose strace runs its target untraced, by shell builtins only, so a child's PATH may be bare."""
    return Tracer(strace=_file(tmp_path / 'fake-strace', text=_FAKE_STRACE), shim=tmp_path / 'shim.so')


class TestHook:
    def test_an_untraced_install_hands_each_child_with_its_reason_and_changes_nothing_of_it(
        self, tmp_path: Path,
    ) -> None:
        script = _file(tmp_path / 'run.sh', text='#!/bin/sh\necho "ran $1"\nexit 3\n')
        claimed: Claimed = []
        uninstall = install(NotTracing('why'), _claiming(claimed)).uninstall
        try:
            completed = subprocess.run([str(script), 'it'], capture_output=True, check=False)
        finally:
            uninstall()

        assert (completed.returncode, completed.stdout) == (3, b'ran it\n')
        [(frame, child)] = claimed
        assert child == UntracedChild(command=(str(script), 'it'), reason='why')
        assert _on_stack(frame, sys._getframe().f_code)

    def test_a_claim_that_returns_no_sink_records_nothing(self, tmp_path: Path) -> None:
        script = _file(tmp_path / 'run.sh')
        claimed: Claimed = []
        uninstall = install(NotTracing('why'), _claiming(claimed, takes=False)).uninstall
        try:
            completed = subprocess.run([str(script)], capture_output=True, check=True)
        finally:
            uninstall()

        assert completed.stdout == b'ran\n'
        assert [child for _, child in claimed] == [None]

    def test_a_popen_that_keeps_its_descriptors_still_reaches_the_hook(self, tmp_path: Path) -> None:
        script = _file(tmp_path / 'run.sh')
        claimed: Claimed = []
        uninstall = install(NotTracing('why'), _claiming(claimed)).uninstall
        try:
            with subprocess.Popen([str(script)], close_fds=False, stdout=subprocess.DEVNULL) as process:
                process.wait()
        finally:
            uninstall()

        assert [child for _, child in claimed] == [UntracedChild((str(script),), 'why')]

    def test_the_newest_claiming_install_takes_the_child_and_an_older_one_hears_nothing(self, tmp_path: Path) -> None:
        script = _file(tmp_path / 'run.sh')
        older: Claimed = []
        newer: Claimed = []
        uninstall_older = install(NotTracing('older'), _claiming(older)).uninstall
        uninstall_newer = install(NotTracing('newer'), _claiming(newer)).uninstall
        try:
            subprocess.run([str(script)], capture_output=True, check=True)
        finally:
            uninstall_newer()
            uninstall_older()

        assert [child for _, child in newer] == [UntracedChild((str(script),), 'newer')]
        assert older == []

    def test_after_every_uninstall_a_spawn_reaches_no_claim_and_runs_as_before(self, tmp_path: Path) -> None:
        script = _file(tmp_path / 'run.sh')
        claimed: Claimed = []
        install(NotTracing('one'), _claiming(claimed)).uninstall()
        uninstall_a = install(NotTracing('a'), _claiming(claimed)).uninstall
        uninstall_b = install(NotTracing('b'), _claiming(claimed)).uninstall
        uninstall_a()
        uninstall_b()

        with subprocess.Popen([str(script)], close_fds=False, stdout=subprocess.PIPE) as process:
            output, _ = process.communicate()

        assert (process.returncode, output) == (0, b'ran\n')
        assert claimed == []

    def test_a_traced_install_hands_a_started_child_after_the_spawn_with_its_trace_paths(
        self, tmp_path: Path,
    ) -> None:
        fake_strace = _file(tmp_path / 'fake-strace', text=(
            '#!/bin/sh\n'
            'echo "$LD_PRELOAD|$DF_CHILD_TRACE_LOCK" > "$(dirname "$0")/fake-strace.env"\n'
            'unset LD_PRELOAD DF_CHILD_TRACE_LOCK\n'
            'while [ "$1" != "--" ]; do shift; done\nshift\nexec "$@"\n'
        ))
        _file(tmp_path / 'work' / 'run.sh', text='#!/bin/sh\necho "ran in $(pwd)"\n')
        claimed: Claimed = []
        uninstall = install(Tracer(strace=fake_strace, shim=tmp_path / 'shim.so'), _claiming(claimed)).uninstall
        try:
            completed = subprocess.run(['./run.sh'], cwd=tmp_path / 'work', capture_output=True, check=True,
                                       env={**os.environ, 'OLDPWD': '/somewhere/before'})
        finally:
            uninstall()

        assert completed.stdout == f'ran in {tmp_path / "work"}\n'.encode()
        [(_, child)] = claimed
        assert isinstance(child, StartedChild)
        assert (child.command, child.root_cwd, child.oldpwd) == (
            ('./run.sh',), PurePosixPath(tmp_path / 'work'), PurePosixPath('/somewhere/before'),
        )
        assert child.trace.lock == child.trace.trace.with_name(child.trace.trace.name + '.lock')
        assert child.trace.trace.suffix == '.st'
        assert (tmp_path / 'fake-strace.env').read_text(encoding='utf-8') == f'{tmp_path / "shim.so"}|{child.trace.lock}\n'
        assert not child.trace.trace.parent.exists()

    def test_a_spawn_that_raises_hands_nothing(self, tmp_path: Path) -> None:
        script = _file(tmp_path / 'run.sh')
        claimed: Claimed = []
        uninstall = install(NotTracing('why'), _claiming(claimed)).uninstall
        try:
            with pytest.raises(ValueError, match='null byte'):
                subprocess.run([str(script)], env={'BROKEN': 'a\x00b'}, check=False)
        finally:
            uninstall()

        assert claimed == []

    def test_a_child_whose_exec_fails_was_still_started(self, tmp_path: Path) -> None:
        claimed: Claimed = []
        uninstall = install(NotTracing('why'), _claiming(claimed)).uninstall
        try:
            with pytest.raises(FileNotFoundError):
                subprocess.run([str(tmp_path / 'missing')], check=False)
        finally:
            uninstall()

        assert [child for _, child in claimed] == [UntracedChild((str(tmp_path / 'missing'),), 'why')]

    @pytest.mark.defect('review:13320:014d6f2b4242')
    def test_a_traced_spawn_of_a_script_whose_interpreter_is_missing_fails_as_before_untraced(
        self, tmp_path: Path,
    ) -> None:
        broken = _file(tmp_path / 'broken', text='#!/nonexistent/interpreter\n')
        claimed: Claimed = []
        uninstall = install(_fake_tracer(tmp_path), _claiming(claimed)).uninstall
        try:
            with pytest.raises(FileNotFoundError):
                subprocess.run([str(broken)], capture_output=True, check=False)
        finally:
            uninstall()

        assert [child for _, child in claimed] == [UntracedChild((str(broken),), NO_CANDIDATE)]

    @pytest.mark.defect('review:13320:014d6f2b4242')
    def test_a_traced_spawn_of_an_executable_neither_elf_nor_script_fails_as_before_untraced(
        self, tmp_path: Path,
    ) -> None:
        plain = _file(tmp_path / 'plain', text='echo hi\n')
        claimed: Claimed = []
        uninstall = install(_fake_tracer(tmp_path), _claiming(claimed)).uninstall
        try:
            with pytest.raises(OSError) as raised:
                subprocess.run([str(plain)], capture_output=True, check=False)
        finally:
            uninstall()

        assert raised.value.errno == errno.ENOEXEC
        [(_, child)] = claimed
        assert isinstance(child, UntracedChild), child
        assert child.command == (str(plain),) and str(plain) in child.reason

    def test_without_a_trace_directory_the_install_is_untraced_saying_why(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        tracer = _fake_tracer(tmp_path)
        script = _file(tmp_path / 'run.sh')
        monkeypatch.setattr(tempfile, 'tempdir', str(tmp_path / 'no-such-temp'))
        claimed: Claimed = []
        installed = install(tracer, _claiming(claimed))
        try:
            completed = subprocess.run([str(script)], capture_output=True, check=False)
        finally:
            installed.uninstall()

        assert isinstance(installed.tracer, NotTracing), installed
        assert 'FileNotFoundError' in installed.tracer.reason
        assert (completed.returncode, completed.stdout) == (0, b'ran\n')
        assert [child for _, child in claimed] == [UntracedChild((str(script),), installed.tracer.reason)]

    def test_an_install_with_its_trace_directory_traces_with_the_tracer_given(self, tmp_path: Path) -> None:
        tracer = _fake_tracer(tmp_path)

        installed = install(tracer, _claiming([]))
        installed.uninstall()

        assert installed.tracer == tracer

    def test_a_removed_working_directory_changes_nothing_of_a_spawn_with_an_absolute_cwd(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        tracer = _fake_tracer(tmp_path)
        gone = tmp_path / 'gone'
        gone.mkdir()
        monkeypatch.chdir(gone)
        gone.rmdir()
        claimed: Claimed = []
        uninstall = install(tracer, _claiming(claimed)).uninstall
        try:
            absolute = subprocess.run(['/bin/true'], cwd=str(tmp_path), check=False)
            inherited = subprocess.run(['/bin/true'], check=False)
        finally:
            uninstall()

        assert (absolute.returncode, inherited.returncode) == (0, 0)
        [(_, started), (_, untraced)] = claimed
        assert isinstance(started, StartedChild) and started.root_cwd == PurePosixPath(tmp_path), started
        assert isinstance(untraced, UntracedChild) and 'FileNotFoundError' in untraced.reason, untraced

    @pytest.mark.defect('review:13320:014d6f2b4242')
    def test_a_traced_path_search_runs_the_first_candidate_that_execs(self, tmp_path: Path) -> None:
        _file(tmp_path / 'bin1' / 'prog', text='#!/nonexistent/interpreter\n')
        _file(tmp_path / 'bin2' / 'prog', text='#!/bin/sh\necho good\n')
        claimed: Claimed = []
        uninstall = install(_fake_tracer(tmp_path), _claiming(claimed)).uninstall
        try:
            completed = subprocess.run(['prog'], env={'PATH': f"{tmp_path / 'bin1'}:{tmp_path / 'bin2'}"},
                                       capture_output=True, check=False)
        finally:
            uninstall()

        assert (completed.returncode, completed.stdout) == (0, b'good\n'), completed.stderr
        [(_, child)] = claimed
        assert isinstance(child, StartedChild), child
        assert child.command == ('prog',)


class _HeldLock:
    """An exclusive flock the test holds on its own descriptor of a lock file, as a running tracer does."""

    def __init__(self, path: Path) -> None:
        self.descriptor: int | None = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
        fcntl.flock(self.descriptor, fcntl.LOCK_EX)

    def release(self) -> None:
        if self.descriptor is not None:
            os.close(self.descriptor)
            self.descriptor = None


class _Polling:
    """A pause that counts its calls and a clock that passes the deadline after *pauses_allowed* of them."""

    DEADLINE = 10.0

    def __init__(self, pauses_allowed: int, on_pause: Callable[[int], None] = lambda count: None) -> None:
        self.pauses = 0
        self.pauses_allowed = pauses_allowed
        self.on_pause = on_pause

    def clock(self) -> float:
        return self.DEADLINE + 1 if self.pauses >= self.pauses_allowed else 0.0

    def pause(self) -> None:
        self.pauses += 1
        self.on_pause(self.pauses)


def _started(tmp_path: Path, trace: bytes | None) -> StartedChild:
    paths = _trace_paths(tmp_path)
    if trace is not None:
        paths.trace.write_bytes(trace)
    return StartedChild(command=('sh',), trace=paths, root_cwd=REPO, oldpwd=None)


def _finished(child: StartedChild, polling: _Polling) -> FinishedTrace:
    return finish(child, deadline=polling.DEADLINE, clock=polling.clock, pause=polling.pause)


class TestFinish:
    def test_a_free_lock_and_every_pid_ended_is_final(self, tmp_path: Path) -> None:
        child = _started(tmp_path, SHELL_PROBES)
        child.trace.lock.write_bytes(b'')
        polling = _Polling(pauses_allowed=5)

        finished = _finished(child, polling)

        assert finished.trace is ChildTrace.FINAL
        assert finished.parsed == parse_trace(SHELL_PROBES, REPO)
        assert polling.pauses == 0

    def test_a_held_lock_is_not_final_at_the_deadline_with_the_partial_trace(self, tmp_path: Path) -> None:
        child = _started(tmp_path, SHELL_PROBES)
        lock = _HeldLock(child.trace.lock)
        polling = _Polling(pauses_allowed=3)
        try:
            finished = _finished(child, polling)
        finally:
            lock.release()

        assert finished.trace is ChildTrace.NOT_FINAL
        assert finished.parsed == parse_trace(SHELL_PROBES, REPO)
        assert polling.pauses == 3

    def test_a_lock_released_while_waiting_is_final(self, tmp_path: Path) -> None:
        child = _started(tmp_path, SHELL_PROBES)
        lock = _HeldLock(child.trace.lock)
        polling = _Polling(pauses_allowed=5, on_pause=lambda count: lock.release() if count == 2 else None)
        try:
            finished = _finished(child, polling)
        finally:
            lock.release()

        assert finished.trace is ChildTrace.FINAL
        assert polling.pauses == 2

    def test_a_free_lock_with_a_pid_that_never_ended_is_not_final_at_once(self, tmp_path: Path) -> None:
        cut = PYTHON_FORK.split(b'543877 exit_group(3)')[0]
        child = _started(tmp_path, cut)
        child.trace.lock.write_bytes(b'')
        polling = _Polling(pauses_allowed=2)

        finished = _finished(child, polling)

        assert finished.trace is ChildTrace.NOT_FINAL
        assert finished.parsed is not None and finished.parsed.pids - finished.parsed.ended == {543630, 543877}
        assert polling.pauses == 0

    def test_a_free_lock_over_a_threads_exec_is_final(self, tmp_path: Path) -> None:
        child = _started(tmp_path, THREAD_EXEC)
        child.trace.lock.write_bytes(b'')
        polling = _Polling(pauses_allowed=5)

        finished = _finished(child, polling)

        assert finished.trace is ChildTrace.FINAL
        assert polling.pauses == 0

    @pytest.mark.parametrize('lock_exists', [False, True], ids=['no-lock-file', 'lock-file'])
    def test_no_trace_file_is_missing(self, tmp_path: Path, lock_exists: bool) -> None:
        child = _started(tmp_path, None)
        if lock_exists:
            child.trace.lock.write_bytes(b'')
        polling = _Polling(pauses_allowed=1)

        finished = _finished(child, polling)

        assert finished == FinishedTrace(ChildTrace.MISSING, None)


#: The tracer's option set as A7 fixed it, which no use of the command builder may change.
A7_STRACE_OPTIONS = (
    '-DD', '-f', '--seccomp-bpf', '-q', '-y', '-x', '-s', '4096',
    '-e', 'trace=%file,%process,chdir,fchdir,connect,bind,getdents64',
)


def _with_trace_set(options: tuple[str, ...], also: str) -> list[bytes]:
    return [os.fsencode(option + also if option.startswith('trace=') else option) for option in options]


def _substituted(
    template: StraceTemplate, *, trace: Path, preload: bytes, lock: Path, cpu: Path, command: list[bytes],
) -> tuple[list[bytes], dict[bytes, bytes]]:
    """What the C client does with a template: each whole-token sentinel replaced, nothing added."""
    argv: list[bytes] = []
    for token in template.argv:
        if token == COMMAND_TOKEN:
            argv.extend(command)
        else:
            argv.append({TRACE_TOKEN: os.fsencode(trace), PRELOAD_TOKEN: preload}.get(token, os.fsencode(token)))
    values = {LOCK_TOKEN: os.fsencode(lock), CPU_TOKEN: os.fsencode(cpu)}
    return argv, {os.fsencode(name): values.get(value, os.fsencode(value)) for name, value in template.env}


class TestStraceCommand:
    def test_also_trace_widens_the_trace_set_of_this_use_only(self, tmp_path: Path) -> None:
        trace = _trace_paths(tmp_path)

        argv, added = strace_command(_tracer(tmp_path), trace, [b'/bin/true'], preload=None,
                                     also_trace=('fchmod', 'ftruncate'))

        assert argv == [
            bytes(STRACE), *_with_trace_set(A7_STRACE_OPTIONS, ',fchmod,ftruncate'), b'-o', bytes(trace.trace),
            b'-E', b'LD_PRELOAD', b'-E', LOCK_ENV.encode(), b'--', b'/bin/true',
        ]
        assert added == {b'LD_PRELOAD': bytes(tmp_path / 'shim.so'), LOCK_ENV.encode(): bytes(trace.lock)}
        assert STRACE_OPTIONS == A7_STRACE_OPTIONS

    def test_a_cpu_report_is_named_to_strace_and_unset_for_the_traced_program(self, tmp_path: Path) -> None:
        trace = _trace_paths(tmp_path)

        argv, added = strace_command(_tracer(tmp_path), trace, [b'prog', b'x'], preload=b'/old.so', argv0=b'p',
                                     cpu_report=tmp_path / 'cpu')

        assert argv == [
            bytes(STRACE), *_with_trace_set(A7_STRACE_OPTIONS, ''), b'-o', bytes(trace.trace),
            b'-E', b'LD_PRELOAD=/old.so', b'-E', LOCK_ENV.encode(), b'-E', CPU_ENV.encode(),
            b'--argv0', b'p', b'--', b'prog', b'x',
        ]
        assert added[CPU_ENV.encode()] == bytes(tmp_path / 'cpu')

    @pytest.mark.parametrize('preload', [None, b'/old.so'], ids=['no-preload', 'preload'])
    def test_the_template_substituted_is_exactly_the_command(self, tmp_path: Path, preload: bytes | None) -> None:
        trace = _trace_paths(tmp_path)
        command = [b'sh', b'-c', b'exit 0']
        restore = b'LD_PRELOAD' if preload is None else b'LD_PRELOAD=' + preload

        template = strace_template(_tracer(tmp_path), also_trace=('fchmod',), cpu_report=True)
        substituted = _substituted(template, trace=trace.trace, preload=restore, lock=trace.lock,
                                   cpu=tmp_path / 'cpu', command=command)

        assert substituted == strace_command(_tracer(tmp_path), trace, command, preload=preload,
                                             also_trace=('fchmod',), cpu_report=tmp_path / 'cpu')

    def test_a_template_without_a_cpu_report_has_no_cpu_token(self, tmp_path: Path) -> None:
        template = strace_template(_tracer(tmp_path), also_trace=(), cpu_report=False)

        assert CPU_TOKEN not in template.argv and CPU_TOKEN not in dict(template.env).values()
        assert CPU_ENV not in template.argv


class TestTracerCpu:
    @pytest.mark.parametrize(('text', 'expected'), [
        (b'4242 0.003390 0.018080\n', 0.02147),
        (b'4241 0.000100 0.000200\n4242 0.003390 0.018080\n', 0.02177),
    ], ids=['one-tracer', 'two-forks'])
    def test_the_shims_lines_give_user_plus_system_seconds(self, tmp_path: Path, text: bytes, expected: float) -> None:
        report = tmp_path / 'cpu'
        report.write_bytes(text)

        assert read_tracer_cpu(report) == pytest.approx(expected)

    @pytest.mark.parametrize('text', [None, b'', b'4242 0.0033', b'4242 0.003390 0.018080\n4243 0.00', b'4242 x y\n'],
                             ids=['absent', 'empty', 'partial', 'partial-second', 'malformed'])
    def test_no_whole_report_is_none(self, tmp_path: Path, text: bytes | None) -> None:
        report = tmp_path / 'cpu'
        if text is not None:
            report.write_bytes(text)

        assert read_tracer_cpu(report) is None


_STARTED = b'2218479 execve("/usr/bin/sh", ["sh", "-c", "exit 3"], 0x7ffd2427ab60 /* 100 vars */) = 0\n'
_NOT_EXECUTABLE = (
    b'2218694 execve("./bad", ["./bad"], 0x7ffc7bb76720 /* 100 vars */) = -1 ENOEXEC (Exec format error)\n'
    b'2218694 +++ exited with 1 +++\n'
)


class TestWhetherTheProgramStarted:
    """Over what strace 6.8 wrote on 2026-12-30: a program it cannot start exits 1, as a test that fails does."""

    @pytest.mark.parametrize('rest', [b'', b'2218479 exit_group(3) = ?\n2218479 +++ exited with 3 +++\n'])
    def test_a_first_exec_that_succeeded_started_it(self, tmp_path: Path, rest: bytes) -> None:
        trace = tmp_path / 'trace'
        trace.write_bytes(_STARTED + rest)

        assert program_started(trace)

    @pytest.mark.parametrize('text', [None, b'', _NOT_EXECUTABLE, _STARTED[:40], _STARTED[:-1], b'\xff\xfe\n'], ids=[
        'absent', 'empty', 'not-executable', 'cut-short', 'no-newline', 'no-text'])
    def test_anything_else_did_not(self, tmp_path: Path, text: bytes | None) -> None:
        trace = tmp_path / 'trace'
        if text is not None:
            trace.write_bytes(text)

        assert not program_started(trace)


class TestProbeTracer:
    @pytest.fixture
    def shim(self, tmp_path: Path) -> Path:
        return _file(tmp_path / 'shim.so', mode=0o644, text='')

    def test_a_missing_strace_or_shim_is_refused_with_its_reason(self, tmp_path: Path, shim: Path) -> None:
        locking = _file(tmp_path / 'strace', text=f'#!/bin/sh\ntouch "${LOCK_ENV}"\nexit 0\n')

        assert probe_tracer(shim, strace=tmp_path / 'no-strace') == NotTracing(
            f'{tmp_path / "no-strace"} is not an executable file')
        assert probe_tracer(tmp_path / 'no-shim.so', strace=locking) == NotTracing(
            f'the shim {tmp_path / "no-shim.so"} is not a file')

    def test_without_a_hook_point_resolve_refuses_and_the_probe_still_finds_the_tracer(
        self, tmp_path: Path, shim: Path,
    ) -> None:
        locking = _file(tmp_path / 'strace', text=f'#!/bin/sh\ntouch "${LOCK_ENV}"\nexit 0\n')

        assert resolve(shim, strace=locking, hookable=lambda: False) == NOT_HOOKABLE
        assert probe_tracer(shim, strace=locking) == Tracer(strace=locking, shim=shim)


#: A stand-in compiler: it logs each call and writes the output it is given.
_FAKE_CC = (
    '#!/bin/sh\n'
    'printf "%s\\n" "$*" >> "$(dirname "$0")/cc.log"\n'
    'while [ "$1" != "-o" ]; do shift; done\n'
    'echo built > "$2"\n'
)


class TestCompile:
    @pytest.fixture
    def fake_cc(self, tmp_path: Path) -> Path:
        _file(tmp_path / 'bin' / 'cc', text=_FAKE_CC)
        return tmp_path / 'bin'

    def test_no_compiler_on_the_path_is_not_compiled_naming_the_search(self, tmp_path: Path) -> None:
        empty = tmp_path / 'empty-bin'
        empty.mkdir()
        source = _file(tmp_path / 'prog.c', text='int main(void) { return 0; }\n')

        compiled = compile_c(source, tmp_path / 'out', flags=('-O2',), defines={}, suffix='', path=str(empty))

        assert isinstance(compiled, NotCompiled)
        assert compiled.reason.startswith('no C compiler') and str(empty) in compiled.reason

    def test_the_output_is_named_by_source_flags_and_defines_and_reused(self, tmp_path: Path, fake_cc: Path) -> None:
        source = _file(tmp_path / 'prog.c', text='int main(void) { return 0; }\n')
        out = tmp_path / 'out'

        def compiled(flags: tuple[str, ...], value: str) -> Path:
            result = compile_c(source, out, flags=flags, defines={'NAME': value}, suffix='.bin', path=str(fake_cc))
            assert isinstance(result, Compiled), result
            return result.path

        first = compiled(('-O2',), 'a')
        again = compiled(('-O2',), 'a')
        other_define = compiled(('-O2',), 'b')
        other_flags = compiled(('-O1',), 'a')
        source.write_text('int main(void) { return 1; }\n', encoding='utf-8')
        other_source = compiled(('-O2',), 'a')

        paths = [first, again, other_define, other_flags, other_source]
        assert first == again and len(set(paths)) == 4
        assert all(path.parent == out.absolute() and path.name.startswith('prog-') and path.suffix == '.bin'
                   for path in paths)
        assert len((fake_cc / 'cc.log').read_text(encoding='utf-8').splitlines()) == 4
        assert sorted(entry.name for entry in out.iterdir()) == sorted({path.name for path in paths})

    def test_a_define_reaches_the_compiler_as_a_c_string_literal(self, tmp_path: Path, fake_cc: Path) -> None:
        source = _file(tmp_path / 'prog.c', text='int main(void) { return 0; }\n')

        compile_c(source, tmp_path / 'out', flags=(), defines={'DF_PATH': '/a "b"\\c'}, suffix='', path=str(fake_cc))

        assert '-DDF_PATH="/a \\"b\\"\\\\c"' in (fake_cc / 'cc.log').read_text(encoding='utf-8')

    def test_an_int_define_reaches_the_compiler_as_an_unsigned_literal(self, tmp_path: Path, fake_cc: Path) -> None:
        source = _file(tmp_path / 'prog.c', text='int main(void) { return 0; }\n')

        compile_c(source, tmp_path / 'out', flags=(), defines={'DF_PRIME': 0x100000001B3}, suffix='',
                  path=str(fake_cc))

        assert '-DDF_PRIME=1099511628211ULL' in (fake_cc / 'cc.log').read_text(encoding='utf-8')

    def test_a_negative_int_define_is_refused(self, tmp_path: Path, fake_cc: Path) -> None:
        source = _file(tmp_path / 'prog.c', text='int main(void) { return 0; }\n')

        with pytest.raises(ValueError, match='-1'):
            compile_c(source, tmp_path / 'out', flags=(), defines={'DF_N': -1}, suffix='', path=str(fake_cc))


class TestResolve:
    """resolve's probe against fake strace programs, so each of its refusals is reached here. The
    dummy shim is preloaded into the fake, whose loader warns about it on stderr first."""

    @pytest.fixture
    def shim(self, tmp_path: Path) -> Path:
        return _file(tmp_path / 'shim.so', mode=0o644, text='')

    def test_a_probe_that_exits_non_zero_is_not_tracing_naming_its_status(self, tmp_path: Path, shim: Path) -> None:
        refused = _file(tmp_path / 'strace', text=(
            '#!/bin/sh\necho "strace: ptrace(PTRACE_TRACEME): Operation not permitted" >&2\nexit 3\n'
        ))

        resolved = resolve(shim, strace=refused)

        assert isinstance(resolved, NotTracing), resolved
        assert resolved.reason.startswith('the strace probe exited 3: '), resolved

    def test_a_probe_whose_shim_took_no_lock_is_not_tracing_naming_the_shim(self, tmp_path: Path, shim: Path) -> None:
        lockless = _file(tmp_path / 'strace', text='#!/bin/sh\nexit 0\n')

        resolved = resolve(shim, strace=lockless)

        assert resolved == NotTracing(f'the strace probe ran but the shim {shim} took no lock')

    def test_a_probe_that_exits_0_with_the_lock_taken_is_a_tracer(self, tmp_path: Path, shim: Path) -> None:
        locking = _file(tmp_path / 'strace', text=f'#!/bin/sh\ntouch "${LOCK_ENV}"\nexit 0\n')

        assert resolve(shim, strace=locking) == Tracer(strace=locking, shim=shim)

    def test_a_strace_that_is_not_an_executable_file_is_not_tracing(self, tmp_path: Path, shim: Path) -> None:
        missing = tmp_path / 'no-strace'

        assert resolve(shim, strace=missing) == NotTracing(f'{missing} is not an executable file')


class TestShimBuild:
    def test_no_compiler_on_the_path_builds_nothing_and_says_which_were_looked_for(self, tmp_path: Path) -> None:
        empty = tmp_path / 'empty-bin'
        empty.mkdir()
        out = tmp_path / 'out'
        out.mkdir()

        built = build_shim(out, path=str(empty))

        assert isinstance(built, ShimNotBuilt)
        assert 'cc' in built.reason and 'gcc' in built.reason and str(empty) in built.reason
        assert list(out.iterdir()) == []

    def test_the_command_line_reports_a_failed_build_as_one_stderr_line_and_exit_1(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    ) -> None:
        empty = tmp_path / 'empty-bin'
        empty.mkdir()
        monkeypatch.setenv('PATH', str(empty))

        status = child_trace_main(['--build-shim', str(tmp_path)])

        captured = capsys.readouterr()
        expected = build_shim(tmp_path, path=str(empty))
        assert isinstance(expected, ShimNotBuilt)
        assert status == 1
        assert captured.out == ''
        assert captured.err == expected.reason + '\n'

    @pytest.mark.parametrize('argv', [[], ['--build-shim'], ['--unknown', 'x']], ids=['nothing', 'no-dir', 'unknown'])
    def test_a_malformed_command_line_is_a_usage_error(
        self, argv: list[str], capsys: pytest.CaptureFixture[str],
    ) -> None:
        with pytest.raises(SystemExit) as exited:
            child_trace_main(argv)

        assert exited.value.code == 2
        assert 'usage' in capsys.readouterr().err
