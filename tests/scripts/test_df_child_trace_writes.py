"""The test unit's writes (``df_child_trace_writes``): A8.4 of plans/verify-result-cache-prd-a8-recorded-runs.md.

The reader reads RECORDED strace output, captured on the reference host with strace 6.8 and the
test unit's option set, STRACE_OPTIONS widened by UNIT_TRACE_CALLS, without -DD
(``env -i PATH=/usr/bin:/bin strace -f --seccomp-bpf -q -y -x -s 4096 -e
trace=%file,%process,chdir,fchdir,connect,bind,getdents64,fchmod,fchown,ftruncate,fsetxattr,fremovexattr
-o <file> -- /bin/sh writes.sh``) in a scratch tree at /tmp/15445-cap/u, trimmed to the lines the
cases read. No process is spawned here.
"""
from __future__ import annotations

from pathlib import PurePosixPath

from df_access_classes import PathAccessKind
from df_child_trace import GivenAccess, read_given
from df_child_trace_writes import UNIT_TRACE_CALLS, Write, read_unit_trace

P = PurePosixPath
U = '/tmp/15445-cap/u'
TEMP = '/tmp/15445-cap/tmp'

#: `/bin/sh writes.sh` in U, writes.sh being: echo a > f1; chmod 600 f1; mv f1 f2; ln -s f2 l1;
#: mkdir d1; rmdir d1; touch f2; ln f2 hard; rm hard l1; python3 -I -c opening f2 O_RDWR for
#: os.fchmod, os.utime(fd), os.ftruncate, os.fchown(fd, -1, -1), os.setxattr and os.removexattr on
#: the descriptor, then os.truncate('f2', 0); mkdir -p existing; rm -f absent;
#: echo t > $TEMP/t1; mv $TEMP/t1 moved.
UNIT_RUN = rb'''1818056 execve("/bin/sh", ["/bin/sh", "/tmp/15445-cap/writes.sh"], 0x7ffd2daf7648 /* 2 vars */) = 0
1818056 openat(AT_FDCWD</tmp/15445-cap/u>, "f1", O_WRONLY|O_CREAT|O_TRUNC, 0666) = 3</tmp/15445-cap/u/f1>
1818056 vfork( <unfinished ...>
1818063 execve("/usr/bin/chmod", ["chmod", "600", "f1"], 0x588157d93840 /* 3 vars */ <unfinished ...>
1818056 <... vfork resumed>)            = 1818063
1818056 wait4(-1,  <unfinished ...>
1818063 <... execve resumed>)           = 0
1818063 fchmodat(AT_FDCWD</tmp/15445-cap/u>, "f1", 0600) = 0
1818063 exit_group(0)                   = ?
1818063 +++ exited with 0 +++
1818056 <... wait4 resumed>[{WIFEXITED(s) && WEXITSTATUS(s) == 0}], 0, NULL) = 1818063
1818056 vfork( <unfinished ...>
1818066 execve("/usr/bin/mv", ["mv", "f1", "f2"], 0x588157d93840 /* 3 vars */ <unfinished ...>
1818056 <... vfork resumed>)            = 1818066
1818056 wait4(-1,  <unfinished ...>
1818066 <... execve resumed>)           = 0
1818066 renameat2(AT_FDCWD</tmp/15445-cap/u>, "f1", AT_FDCWD</tmp/15445-cap/u>, "f2", RENAME_NOREPLACE) = 0
1818066 exit_group(0)                   = ?
1818066 +++ exited with 0 +++
1818056 <... wait4 resumed>[{WIFEXITED(s) && WEXITSTATUS(s) == 0}], 0, NULL) = 1818066
1818056 vfork( <unfinished ...>
1818103 execve("/usr/bin/ln", ["ln", "-s", "f2", "l1"], 0x588157d93860 /* 3 vars */ <unfinished ...>
1818056 <... vfork resumed>)            = 1818103
1818056 wait4(-1,  <unfinished ...>
1818103 <... execve resumed>)           = 0
1818103 symlinkat("f2", AT_FDCWD</tmp/15445-cap/u>, "l1") = 0
1818103 exit_group(0)                   = ?
1818103 +++ exited with 0 +++
1818056 <... wait4 resumed>[{WIFEXITED(s) && WEXITSTATUS(s) == 0}], 0, NULL) = 1818103
1818056 vfork( <unfinished ...>
1818107 execve("/usr/bin/mkdir", ["mkdir", "d1"], 0x588157d93820 /* 3 vars */ <unfinished ...>
1818056 <... vfork resumed>)            = 1818107
1818056 wait4(-1,  <unfinished ...>
1818107 <... execve resumed>)           = 0
1818107 mkdir("d1", 0777)               = 0
1818107 exit_group(0)                   = ?
1818107 +++ exited with 0 +++
1818056 <... wait4 resumed>[{WIFEXITED(s) && WEXITSTATUS(s) == 0}], 0, NULL) = 1818107
1818056 vfork( <unfinished ...>
1818110 execve("/usr/bin/rmdir", ["rmdir", "d1"], 0x588157d93820 /* 3 vars */ <unfinished ...>
1818056 <... vfork resumed>)            = 1818110
1818056 wait4(-1,  <unfinished ...>
1818110 <... execve resumed>)           = 0
1818110 rmdir("d1")                     = 0
1818110 exit_group(0)                   = ?
1818110 +++ exited with 0 +++
1818056 <... wait4 resumed>[{WIFEXITED(s) && WEXITSTATUS(s) == 0}], 0, NULL) = 1818110
1818056 vfork( <unfinished ...>
1818112 execve("/usr/bin/touch", ["touch", "f2"], 0x588157d93820 /* 3 vars */ <unfinished ...>
1818056 <... vfork resumed>)            = 1818112
1818056 wait4(-1,  <unfinished ...>
1818112 <... execve resumed>)           = 0
1818112 openat(AT_FDCWD</tmp/15445-cap/u>, "f2", O_WRONLY|O_CREAT|O_NOCTTY|O_NONBLOCK, 0666) = 3</tmp/15445-cap/u/f2>
1818112 utimensat(0</tmp/15445-cap/u/f2>, NULL, NULL, 0) = 0
1818112 exit_group(0)                   = ?
1818112 +++ exited with 0 +++
1818056 <... wait4 resumed>[{WIFEXITED(s) && WEXITSTATUS(s) == 0}], 0, NULL) = 1818112
1818056 vfork( <unfinished ...>
1818116 execve("/usr/bin/ln", ["ln", "f2", "hard"], 0x588157d93840 /* 3 vars */ <unfinished ...>
1818056 <... vfork resumed>)            = 1818116
1818056 wait4(-1,  <unfinished ...>
1818116 <... execve resumed>)           = 0
1818116 linkat(AT_FDCWD</tmp/15445-cap/u>, "f2", AT_FDCWD</tmp/15445-cap/u>, "hard", 0) = 0
1818116 exit_group(0)                   = ?
1818116 +++ exited with 0 +++
1818056 <... wait4 resumed>[{WIFEXITED(s) && WEXITSTATUS(s) == 0}], 0, NULL) = 1818116
1818056 vfork( <unfinished ...>
1818128 execve("/usr/bin/rm", ["rm", "hard", "l1"], 0x588157d93840 /* 3 vars */ <unfinished ...>
1818056 <... vfork resumed>)            = 1818128
1818056 wait4(-1,  <unfinished ...>
1818128 <... execve resumed>)           = 0
1818128 unlinkat(AT_FDCWD</tmp/15445-cap/u>, "hard", 0) = 0
1818128 unlinkat(AT_FDCWD</tmp/15445-cap/u>, "l1", 0) = 0
1818128 exit_group(0)                   = ?
1818128 +++ exited with 0 +++
1818056 <... wait4 resumed>[{WIFEXITED(s) && WEXITSTATUS(s) == 0}], 0, NULL) = 1818128
1818056 vfork( <unfinished ...>
1818133 execve("/usr/bin/python3", ["python3", "-I", "-c", "\nimport os\nfd = os.open(\"f2\", os.O_RDWR)\nos.fchmod(fd, 0o644); os.utime(fd); os.ftruncate(fd, 0); os.fchown(fd, -1, -1)\nos.setxattr(fd, \"user.df\", b\"1\"); os.removexattr(fd, \"user.df\")\nos.close(fd)\nos.truncate(\"f2\", 0)\n"], 0x588157d93498 /* 3 vars */ <unfinished ...>
1818056 <... vfork resumed>)            = 1818133
1818056 wait4(-1,  <unfinished ...>
1818133 <... execve resumed>)           = 0
1818133 openat(AT_FDCWD</tmp/15445-cap/u>, "f2", O_RDWR|O_CLOEXEC) = 3</tmp/15445-cap/u/f2>
1818133 fchmod(3</tmp/15445-cap/u/f2>, 0644) = 0
1818133 utimensat(3</tmp/15445-cap/u/f2>, NULL, NULL, 0) = 0
1818133 ftruncate(3</tmp/15445-cap/u/f2>, 0) = 0
1818133 fchown(3</tmp/15445-cap/u/f2>, -1, -1) = 0
1818133 fsetxattr(3</tmp/15445-cap/u/f2>, "user.df", "1", 1, 0) = 0
1818133 fremovexattr(3</tmp/15445-cap/u/f2>, "user.df") = 0
1818133 truncate("f2", 0)               = 0
1818133 exit_group(0)                   = ?
1818133 +++ exited with 0 +++
1818056 <... wait4 resumed>[{WIFEXITED(s) && WEXITSTATUS(s) == 0}], 0, NULL) = 1818133
1818056 vfork( <unfinished ...>
1818160 execve("/usr/bin/mkdir", ["mkdir", "-p", "existing"], 0x58813b6a45c0 /* 3 vars */ <unfinished ...>
1818056 <... vfork resumed>)            = 1818160
1818056 wait4(-1,  <unfinished ...>
1818160 <... execve resumed>)           = 0
1818160 mkdir("existing", 0777)         = -1 EEXIST (File exists)
1818160 newfstatat(AT_FDCWD</tmp/15445-cap/u>, "existing", {st_mode=S_IFDIR|0775, st_size=4096, ...}, 0) = 0
1818160 exit_group(0)                   = ?
1818160 +++ exited with 0 +++
1818056 <... wait4 resumed>[{WIFEXITED(s) && WEXITSTATUS(s) == 0}], 0, NULL) = 1818160
1818056 vfork( <unfinished ...>
1818165 execve("/usr/bin/rm", ["rm", "-f", "absent"], 0x58813b6a45b0 /* 3 vars */ <unfinished ...>
1818056 <... vfork resumed>)            = 1818165
1818056 wait4(-1,  <unfinished ...>
1818165 <... execve resumed>)           = 0
1818165 newfstatat(AT_FDCWD</tmp/15445-cap/u>, "absent", 0x5ad120334610, AT_SYMLINK_NOFOLLOW) = -1 ENOENT (No such file or directory)
1818165 unlinkat(AT_FDCWD</tmp/15445-cap/u>, "absent", 0) = -1 ENOENT (No such file or directory)
1818165 exit_group(0)                   = ?
1818165 +++ exited with 0 +++
1818056 <... wait4 resumed>[{WIFEXITED(s) && WEXITSTATUS(s) == 0}], 0, NULL) = 1818165
1818056 openat(AT_FDCWD</tmp/15445-cap/u>, "/tmp/15445-cap/tmp/t1", O_WRONLY|O_CREAT|O_TRUNC, 0666) = 3</tmp/15445-cap/tmp/t1>
1818056 vfork( <unfinished ...>
1818171 execve("/usr/bin/mv", ["mv", "/tmp/15445-cap/tmp/t1", "moved"], 0x588157d933a0 /* 3 vars */ <unfinished ...>
1818056 <... vfork resumed>)            = 1818171
1818171 <... execve resumed>)           = 0
1818056 wait4(-1,  <unfinished ...>
1818171 renameat2(AT_FDCWD</tmp/15445-cap/u>, "/tmp/15445-cap/tmp/t1", AT_FDCWD</tmp/15445-cap/u>, "moved", RENAME_NOREPLACE) = 0
1818171 exit_group(0)                   = ?
1818171 +++ exited with 0 +++
1818056 <... wait4 resumed>[{WIFEXITED(s) && WEXITSTATUS(s) == 0}], 0, NULL) = 1818171
1818056 exit_group(0)                   = ?
1818056 +++ exited with 0 +++
'''


#: `python3 -I -c` in U binding AF_UNIX sockets to "s.sock", to U/abs.sock, to "s.sock" again
#: (EADDRINUSE) and to the abstract "\0abstract", then an AF_INET socket to port 0; recorded as
#: UNIT_RUN was, trimmed to its binds and its end.
BIND_RUN = rb'''1304790 execve("/usr/bin/python3", ["python3", "-I", "-c", "binds.py"], 0x7ffd96da6af8 /* 1 var */) = 0
1304790 bind(3<socket:[3756090741]>, {sa_family=AF_UNIX, sun_path="s.sock"}, 9) = 0
1304790 bind(3<socket:[3756090742]>, {sa_family=AF_UNIX, sun_path="/tmp/15445-cap/u/abs.sock"}, 28) = 0
1304790 bind(3<socket:[3756090743]>, {sa_family=AF_UNIX, sun_path="s.sock"}, 9) = -1 EADDRINUSE (Address already in use)
1304790 bind(3<socket:[3756090744]>, {sa_family=AF_UNIX, sun_path=@"abstract"}, 11) = 0
1304790 bind(3<socket:[3756090745]>, {sa_family=AF_INET, sin_port=htons(0), sin_addr=inet_addr("127.0.0.1")}, 16) = 0
1304790 exit_group(0)                   = ?
1304790 +++ exited with 0 +++
'''


def _calls_and_paths(data: bytes = UNIT_RUN) -> list[tuple[str, str]]:
    return [(write.call, write.path) for write in read_unit_trace(data, P(U)).writes]


def test_every_successful_write_call_is_a_write_of_its_path_as_given() -> None:
    assert _calls_and_paths() == [
        ('openat', f'{U}/f1'),
        ('fchmodat', f'{U}/f1'),
        ('renameat2', f'{U}/f1'), ('renameat2', f'{U}/f2'),
        ('symlinkat', f'{U}/l1'),
        ('mkdir', f'{U}/d1'),
        ('rmdir', f'{U}/d1'),
        ('openat', f'{U}/f2'), ('utimensat', f'{U}/f2'),
        ('linkat', f'{U}/hard'),
        ('unlinkat', f'{U}/hard'), ('unlinkat', f'{U}/l1'),
        ('openat', f'{U}/f2'), ('fchmod', f'{U}/f2'), ('utimensat', f'{U}/f2'), ('ftruncate', f'{U}/f2'),
        ('fchown', f'{U}/f2'), ('fsetxattr', f'{U}/f2'), ('fremovexattr', f'{U}/f2'), ('truncate', f'{U}/f2'),
        ('openat', f'{TEMP}/t1'),
        ('renameat2', f'{TEMP}/t1'), ('renameat2', f'{U}/moved'),
    ]


def test_a_write_carries_the_kernels_path_where_the_trace_shows_one_and_its_pid() -> None:
    writes = read_unit_trace(UNIT_RUN, P(U)).writes

    assert writes[0] == Write('openat', f'{U}/f1', f'{U}/f1', 1818056)
    assert Write('fchmodat', f'{U}/f1', None, 1818063) in writes
    assert Write('fchmod', f'{U}/f2', f'{U}/f2', 1818133) in writes
    assert Write('utimensat', f'{U}/f2', f'{U}/f2', 1818112) in writes


def test_a_symlinks_target_string_is_not_a_write() -> None:
    assert ('symlinkat', f'{U}/f2') not in _calls_and_paths()


def test_a_failed_write_call_changed_nothing_and_is_a_probe_of_its_path() -> None:
    unit = read_unit_trace(UNIT_RUN, P(U))

    assert ('mkdir', f'{U}/existing') not in _calls_and_paths()
    assert ('unlinkat', f'{U}/absent') not in _calls_and_paths()
    assert GivenAccess(f'{U}/existing', PathAccessKind.PROBE, True, None, 'EEXIST', '/usr/bin/mkdir') in unit.accesses
    assert GivenAccess(f'{U}/absent', PathAccessKind.PROBE, False, None, 'ENOENT', '/usr/bin/rm') in unit.accesses


def test_a_descriptor_write_without_its_path_and_a_truncated_write_are_unparsed() -> None:
    bare = b'1818133 fchmod(3, 0644) = 0\n'
    cut = b'1818133 unlinkat(AT_FDCWD</tmp/15445-cap/u>, "' + b'a' * 4096 + b'"..., 0) = 0\n'

    unit = read_unit_trace(UNIT_RUN.replace(b'1818133 exit_group', bare + cut + b'1818133 exit_group'), P(U))

    assert unit.unparsed == (bare.decode().rstrip('\n'), cut.decode().rstrip('\n'))
    assert len(unit.writes) == len(read_unit_trace(UNIT_RUN, P(U)).writes)


def test_a_bind_of_a_unix_socket_to_a_path_is_a_write_of_that_path() -> None:
    unit = read_unit_trace(BIND_RUN, P(U))

    assert unit.writes == (Write('bind', f'{U}/s.sock', None, 1304790), Write('bind', f'{U}/abs.sock', None, 1304790))
    assert GivenAccess(f'{U}/s.sock', PathAccessKind.PROBE, True, None, 'EADDRINUSE', '/usr/bin/python3') in unit.accesses
    assert unit.unparsed == ()


def test_reads_execs_and_listings_come_through_read_given_unchanged() -> None:
    unit = read_unit_trace(UNIT_RUN, P(U))
    given = read_given(UNIT_RUN, P(U))

    assert set(given.accesses) <= set(unit.accesses)
    assert GivenAccess('/usr/bin/mv', PathAccessKind.READ, True, None, None, '/bin/sh') in unit.accesses
    assert (unit.pids, unit.ended, unit.bound_ports) == (given.pids, given.ended, given.bound_ports)
    assert unit.unparsed == ()


#: Pid 200 clones pid 300, which makes no traced call of its own, then exits.
CLONED_ONLY = b'''200 clone(child_stack=NULL, flags=CLONE_CHILD_CLEARTID|CLONE_CHILD_SETTID|SIGCHLD, child_tidptr=0x7ee60f314a10) = 300
200 exit_group(0)                       = ?
200 +++ exited with 0 +++
'''


def test_a_cloned_pid_without_a_line_of_its_own_is_cloned_and_unended_but_not_among_the_pids() -> None:
    unit = read_unit_trace(CLONED_ONLY, P(U))

    assert unit.cloned == frozenset({300})
    assert unit.unended == frozenset({300})
    assert unit.pids == frozenset({200})


def test_a_cloned_pid_whose_exit_the_trace_shows_is_not_unended() -> None:
    unit = read_unit_trace(CLONED_ONLY + b'300 +++ exited with 0 +++\n', P(U))

    assert unit.unended == frozenset()


def test_the_calls_added_to_the_traced_set_are_the_descriptor_writes_file_does_not_cover() -> None:
    assert UNIT_TRACE_CALLS == ('fchmod', 'fchown', 'ftruncate', 'fsetxattr', 'fremovexattr')
