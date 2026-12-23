"""Scratch digest (<scratch-name> tracing2). Classifies every path a wrapped child tree touched.

usage: python3 -I digest.py <arm-dir> <out.json>
<arm-dir> holds spawns-*.json (from plug/tracewrap.py) and st/*.st or st/*.ip trace files.
Per test: the set of paths in each class, the network endpoints, completeness, and which
spawns were not wrapped.
"""
import collections
import json
import os
import re
import subprocess
import sys

REPO = '<scratch>/clone'
VENV = REPO + '/.venv'
INTERP_ROOTS = ('~/.local/share/uv/python/',)
RECORDER_DIR = REPO + '/.df-verify-cache-record'
TOOL_CACHE = re.compile(r'(^|/)(__pycache__|\.pytest_cache|\.hypothesis|\.ruff_cache|\.mypy_cache)(/|$)|\.pyc$')
TEMP_ROOTS = ('/tmp/', '/var/tmp/', '/dev/shm/')
KERNEL_ROOTS = ('/proc/', '/sys/', '/dev/')

TRACKED = set(subprocess.run(['git', '-C', REPO, 'ls-files', '-z'], capture_output=True, check=True).stdout.decode().split('\0')) - {''}
TRACKED_DIRS = {''}
for f in TRACKED:
    parts = f.split('/')
    for i in range(1, len(parts)):
        TRACKED_DIRS.add('/'.join(parts[:i]))

CLASSES = ['tracked_file', 'repo_absent', 'tracked_dir_listing', 'tracked_dir_probe', 'tool_cache', 'toolchain',
           'recorder_output', 'git_bare_probe', 'git_store', 'repo_untracked', 'temp', 'kernel', 'machine']
KEYABLE = {'tracked_file', 'repo_absent', 'tracked_dir_listing', 'tracked_dir_probe', 'tool_cache', 'toolchain',
           'recorder_output', 'git_bare_probe', 'temp', 'kernel'}


def under(path, root):
    return path == root or path.startswith(root + '/')


def classify(path, *, listing, absent):
    if under(path, REPO):
        rel = path[len(REPO) + 1:] if path != REPO else ''
        if under(path, RECORDER_DIR):
            return 'recorder_output'
        if under(path, VENV):
            return 'toolchain'
        if rel == '.git':
            return 'git_bare_probe'
        if rel.startswith('.git/'):
            return 'git_store'
        if TOOL_CACHE.search(rel):
            return 'tool_cache'
        if rel in TRACKED:
            return 'tracked_file'
        if rel in TRACKED_DIRS:
            return 'tracked_dir_listing' if listing else 'tracked_dir_probe'
        if absent:
            return 'repo_absent'
        return 'repo_untracked'
    if path.startswith(INTERP_ROOTS):
        return 'toolchain'
    if path.startswith(TEMP_ROOTS) or path in ('/tmp', '/var/tmp'):
        return 'temp'
    if path.startswith(KERNEL_ROOTS) or path in ('/proc', '/sys', '/dev'):
        return 'kernel'
    if path.startswith(PILOT_ROOTS):
        return 'pilot_artifact'
    if path in CHECKOUT_ANCESTORS:
        return 'checkout_ancestor'
    if is_platform(path):
        return 'platform'
    return 'user_or_other_checkout_absent' if absent else 'user_or_other_checkout'


PILOT_ROOTS = ('<scratch>/pilotplug', '<scratch>/tracing2/')
CHECKOUT_ANCESTORS = {'/', '/home', '~', '~/.cache', '<scratch>'}
PLATFORM_PREFIXES = ('/usr/', '/lib/', '/lib64/', '/bin/', '/sbin/', '/lib32/', '/libx32/', '/etc/ssl/',
                     '/etc/ca-certificates', '/etc/terminfo/', '/etc/ld.so.', '/etc/alternatives/')
PLATFORM_FILES = {'/usr', '/lib', '/lib64', '/bin', '/sbin', '/etc/localtime', '/etc/timezone', '/etc/nsswitch.conf',
                  '/etc/passwd', '/etc/group', '/etc/hosts', '/etc/resolv.conf', '/etc/host.conf', '/etc/gai.conf',
                  '/etc/os-release', '/etc/mime.types', '/etc/locale.alias', '/etc/locale.conf', '/etc/default/locale',
                  '/etc/ssl', '/etc/terminfo', '/etc/ld.so.cache', '/etc/ld.so.preload', '/etc/ld.so.conf',
                  '/etc/lsb-release', '/etc/inputrc', '/etc/protocols', '/etc/services', '/etc'}


def is_platform(path):
    return path in PLATFORM_FILES or path.startswith(PLATFORM_PREFIXES)


def norm(path, base):
    if not path.startswith('/'):
        path = os.path.join(base or '/?', path)
    return os.path.normpath(path)


LINE = re.compile(r'^(\d+) (.*)$')
CALL = re.compile(r'^([a-z0-9_]+)\((.*)$')
STR = re.compile(r'"((?:[^"\\]|\\.)*)"')
FDPATH = re.compile(r'^(AT_FDCWD|-?\d+)<([^>]*)>')
RET = re.compile(r'\)\s+= (-?\d+|\?)(?:<([^>]*)>)?(?: (E[A-Z]+))?')
PATH_CALLS_DIRFD = {'openat', 'openat2', 'newfstatat', 'fstatat64', 'statx', 'faccessat', 'faccessat2', 'readlinkat',
                    'mkdirat', 'unlinkat', 'renameat', 'renameat2', 'linkat', 'symlinkat', 'fchmodat', 'fchownat',
                    'utimensat', 'mknodat', 'name_to_handle_at', 'execveat', 'inotify_add_watch'}
PATH_CALLS_CWD = {'open', 'creat', 'stat', 'lstat', 'access', 'readlink', 'execve', 'chdir', 'mkdir', 'rmdir', 'unlink',
                  'rename', 'link', 'symlink', 'chmod', 'chown', 'lchown', 'truncate', 'utime', 'utimes', 'getxattr',
                  'lgetxattr', 'listxattr', 'llistxattr', 'statfs', 'chroot', 'mknod', 'acct', 'swapon', 'uselib'}
WRITE_CALLS = {'mkdir', 'mkdirat', 'rmdir', 'unlink', 'unlinkat', 'rename', 'renameat', 'renameat2', 'link', 'linkat',
               'symlink', 'symlinkat', 'chmod', 'fchmodat', 'chown', 'fchownat', 'lchown', 'truncate', 'utime',
               'utimes', 'utimensat', 'creat', 'mknod', 'mknodat'}


def unescape(s):
    try:
        return bytes(s, 'utf-8').decode('unicode_escape').encode('latin-1').decode('utf-8', 'replace')
    except Exception:
        return s


def parse_strace(path, root_cwd):
    """Yields (pid, kind, abs_path_or_endpoint, flags) where kind in path|listing|exec|connect|write."""
    cwd = {}
    pending = {}
    events = []
    pids, ended = set(), set()
    root = None
    with open(path, 'r', errors='replace') as fh:
        for raw in fh:
            m = LINE.match(raw.rstrip('\n'))
            if not m:
                continue
            pid, rest = int(m.group(1)), m.group(2)
            pids.add(pid)
            if root is None:
                root = pid
                cwd[pid] = root_cwd
            if rest.startswith('+++ exited') or rest.startswith('+++ killed'):
                ended.add(pid)
                continue
            if rest.startswith('---'):
                continue
            if rest.startswith('<... '):
                name = rest[5:].split(' ', 1)[0]
                head = pending.pop((pid, name), None)
                if head is None:
                    continue
                rest = head + rest.split('resumed>', 1)[1]
            elif rest.endswith('<unfinished ...>'):
                cm = CALL.match(rest)
                if cm:
                    pending[(pid, cm.group(1))] = rest[:-len('<unfinished ...>')]
                continue
            cm = CALL.match(rest)
            if not cm:
                continue
            name, args = cm.group(1), cm.group(2)
            rm = RET.search(rest)
            ret = rm.group(1) if rm else None
            ret_path = rm.group(2) if rm else None
            err = rm.group(3) if rm else None
            if name in ('clone', 'clone3', 'fork', 'vfork') and ret and ret.lstrip('-').isdigit() and int(ret) > 0:
                cwd[int(ret)] = cwd.get(pid)
                events.append((pid, 'fork', ret, '', name))
                continue
            if name == 'connect':
                fam = re.search(r'sa_family=(AF_[A-Z0-9]+)', args)
                fam = fam.group(1) if fam else '?'
                if fam == 'AF_UNIX':
                    sm = re.search(r'sun_path=(@?)"((?:[^"\\]|\\.)*)"', args)
                    ep = 'unix:' + ((sm.group(1) + sm.group(2)) if sm else '?')
                elif fam in ('AF_INET', 'AF_INET6'):
                    ip = re.search(r'inet_(?:addr|pton)\((?:AF_INET6, )?"([^"]+)"', args)
                    port = re.search(r'sin6?_port=htons\((\d+)\)', args)
                    ep = f'{fam}:{ip.group(1) if ip else "?"}:{port.group(1) if port else "?"}'
                else:
                    ep = fam
                events.append((pid, 'connect', ep, err or ''))
                continue
            if name == 'fchdir':
                fm = FDPATH.match(args)
                if fm and ret == '0':
                    cwd[pid] = fm.group(2)
                continue
            if name == 'getdents64' or name == 'getdents':
                fm = FDPATH.match(args)
                if fm:
                    events.append((pid, 'listing', os.path.normpath(fm.group(2)), '', name))
                continue
            sm = STR.search(args)
            if not sm:
                continue
            p = unescape(sm.group(1))
            if name in PATH_CALLS_DIRFD:
                fm = FDPATH.match(args)
                base = fm.group(2) if fm else cwd.get(pid)
                if fm and fm.group(1) == 'AT_FDCWD':
                    cwd[pid] = fm.group(2)
                if name == 'statx' or name == 'newfstatat':
                    if p == '' and 'AT_EMPTY_PATH' in args:
                        continue
                ap = norm(p, base)
            elif name in PATH_CALLS_CWD:
                ap = norm(p, cwd.get(pid))
            else:
                continue
            absent = err == 'ENOENT' or err == 'ENOTDIR'
            if name == 'chdir' and ret == '0':
                cwd[pid] = ap
            if name in ('openat', 'open', 'openat2') and 'O_DIRECTORY' in args:
                kind = 'listing'
            elif name in ('execve', 'execveat'):
                kind = 'exec'
            elif name in WRITE_CALLS or (name in ('openat', 'open', 'openat2') and re.search(r'O_(WRONLY|RDWR|CREAT|TRUNC)', args)):
                kind = 'write'
            else:
                kind = 'path'
            events.append((pid, kind, ap, 'absent' if absent else '', name))
    return events, pids, ended, root


def parse_ip(path, root_cwd):
    events, pids = [], set()
    with open(path, 'r', errors='replace') as fh:
        for raw in fh:
            parts = raw.rstrip('\n').split('\t')
            if len(parts) < 3 or not parts[0].isdigit():
                continue
            pid, kind, a = int(parts[0]), parts[1], parts[2]
            extra = parts[3] if len(parts) > 3 else ''
            pids.add(pid)
            if kind == 'O':
                if re.fullmatch(r'[0-9a-f]+', extra):
                    flags = int(extra, 16)
                    wr = bool(flags & 3) or bool(flags & 0o100)
                else:
                    wr = any(ch in extra for ch in 'wa+')
                events.append((pid, 'write' if wr else 'path', os.path.normpath(a), extra))
            elif kind == 'D':
                events.append((pid, 'listing', os.path.normpath(a), ''))
            elif kind == 'T':
                events.append((pid, 'path', os.path.normpath(a), ''))
            elif kind == 'E':
                events.append((pid, 'exec', os.path.normpath(a) if a.startswith('/') else a, extra))
            elif kind == 'C':
                events.append((pid, 'path', os.path.normpath(a), 'chdir'))
            elif kind == 'N':
                events.append((pid, 'connect', a.replace('inet:', 'AF_INET:').replace('inet6:', 'AF_INET6:'), ''))
    return events, pids, pids, None


def endpoint_class(ep):
    if ep.startswith('unix:'):
        if 'nscd' in ep:
            return 'net_unix_nscd'
        return 'net_unix'
    if ep.startswith('AF_INET:') or ep.startswith('AF_INET6:'):
        host = ep.split(':', 1)[1].rsplit(':', 1)[0]
        if host.startswith('127.') or host in ('::1', '::ffff:127.0.0.1', '0.0.0.0', '::'):
            return 'net_loopback'
        return 'net_other'
    return 'net_other_family'


def main(arm_dir, out_path):
    spawns, unwrapped = [], []
    for name in sorted(os.listdir(arm_dir)):
        if name.startswith('spawns-') and name.endswith('.json'):
            d = json.load(open(os.path.join(arm_dir, name)))
            spawns += d['spawns']
            unwrapped += d['unwrapped']
    tests = collections.defaultdict(lambda: {
        'spawns': 0, 'wrapped': 0, 'trace_missing': 0, 'unended_at_teardown': 0, 'unended_at_session_end': 0,
        'root_unexited_at_teardown': 0, 'paths': collections.defaultdict(set), 'net': collections.defaultdict(set),
        'repo_writes': set(), 'execs': set(), 'unwrapped_routes': [], 'noenv_execs': set(),
        'by_pid_exe': {}})
    for s in spawns:
        t = s.get('test')
        if not t:
            continue
        rec = tests[t]
        rec['spawns'] += 1
        if not s.get('wrapped'):
            continue
        rec['wrapped'] += 1
        td, se = s.get('at_teardown') or {}, s.get('at_session_end') or {}
        if not td.get('present'):
            rec['trace_missing'] += 1
        if td.get('unended'):
            rec['unended_at_teardown'] += 1
        if td.get('present') and td.get('root_status') is None and s['out'].endswith('.st'):
            rec['root_unexited_at_teardown'] += 1
        if se.get('unended'):
            rec['unended_at_session_end'] += 1
        out = s['out']
        if not os.path.exists(out):
            continue
        root_cwd = s['cwd'] or s['parent_cwd']
        events, pids, ended, root = (parse_strace if out.endswith('.st') else parse_ip)(out, root_cwd)
        exe_of = {}
        for pid, kind, a, extra, *call in events:
            if kind == 'fork':
                exe_of.setdefault(int(a), exe_of.get(pid, '?'))
                continue
            if kind == 'exec':
                if extra != 'absent':
                    exe_of[pid] = a
                rec['execs'].add(os.path.basename(a))
                if extra == 'noenv':
                    rec['noenv_execs'].add(os.path.basename(a))
            if kind == 'connect':
                rec['net'][endpoint_class(a)].add(a)
                continue
            if not a.startswith('/'):
                continue
            c = classify(a, listing=(kind == 'listing'), absent=(extra == 'absent'))
            rec['paths'][c].add(a)
            if kind == 'write' and under(a, REPO) and c not in ('recorder_output', 'tool_cache', 'toolchain'):
                rec['repo_writes'].add(a)
            if under(a, REPO):
                rec['by_pid_exe'].setdefault(a, [exe_of.get(pid, '?'), kind, call[0] if call else '', extra])
    for u in unwrapped:
        if u.get('test'):
            tests[u['test']]['unwrapped_routes'].append(u['route'])
    result = {}
    for t, rec in tests.items():
        result[t] = {
            k: (sorted(v) if isinstance(v, set) else v) for k, v in rec.items() if k not in ('paths', 'net')
        }
        result[t]['paths'] = {c: sorted(v) for c, v in rec['paths'].items()}
        result[t]['net'] = {c: sorted(v) for c, v in rec['net'].items()}
    json.dump(result, open(out_path, 'w'))
    print(f'{len(result)} tests with spawns, {sum(r["spawns"] for r in result.values())} spawns, '
          f'{sum(r["wrapped"] for r in result.values())} wrapped')


if __name__ == '__main__':
    main(sys.argv[1], sys.argv[2])
