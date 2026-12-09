"""Diff the kernel's record of a pytest run (strace -ff, with marker stats from
dfvc_probe) against the verify-cache shard of the same run, per test.

Usage: analyze.py <out-dir> <clone-root>
Writes <out-dir>/analysis/{misses.tsv, session_misses.tsv, outside.tsv,
audit.tsv, trouble.tsv, summary.json}.
"""
import collections
import glob
import json
import os
import re
import subprocess
import sys
from bisect import bisect_right

OUT, ROOT = sys.argv[1], os.path.normpath(sys.argv[2])
AN = os.path.join(OUT, 'analysis')
os.makedirs(AN, exist_ok=True)
HOME = os.path.expanduser('~')
MARKER = '/dfvc-probe-marker/'
INTERP_ROOTS = ('~/.local/share/uv/python/',)
EXCLUDED_OUTSIDE = ('/usr/', '/proc/', '/sys/', '/dev/', '/tmp/', '/var/tmp/', *INTERP_ROOTS,
                    '<scratch>/k/probe')
EXCLUDED_EXACT = {'/usr', '/proc', '/sys', '/dev', '/tmp', '/var/tmp', '/'}

LINE = re.compile(r'^(\d+\.\d+) (\w+)\((.*)\) += (-?\d+|\?|0x[0-9a-f]+)(.*)$')
QSTR = re.compile(r'"((?:[^"\\]|\\.)*)"')
FD_ANN = re.compile(r'^(AT_FDCWD|-?\d+)<([^>]*)>')
RET_ANN = re.compile(r'^<([^>]*)>')

READ_SYSCALLS_PATH_FIRST = {'stat': 'stat', 'lstat': 'stat', 'access': 'stat', 'readlink': 'readlink',
                            'open': 'open', 'execve': 'exec', 'chdir': 'stat', 'truncate': None}
AT_SYSCALLS = {'openat': 'open', 'openat2': 'open', 'newfstatat': 'stat', 'statx': 'stat', 'faccessat': 'stat',
               'faccessat2': 'stat', 'readlinkat': 'readlink', 'execveat': 'exec'}


def unescape(s):
    try:
        return s.encode('latin-1', 'backslashreplace').decode('unicode_escape').encode('latin-1').decode('utf-8', 'replace')
    except Exception:
        return s


tracked = frozenset(subprocess.run(['git', '-C', ROOT, 'ls-files', '-z'], capture_output=True, check=True)
                    .stdout.decode().split('\0')) - {''}


def ancestors(rel):
    out = []
    while rel and rel != '.':
        rel = os.path.dirname(rel)
        out.append(rel if rel else '.')
    return out


tracked_dirs = frozenset(a for p in tracked for a in ancestors(p))

# ---------- parse strace -----------------------------------------------------------------------
events = []        # (ts, tid, kind, abspath, ok, errno, fileref, extra)
creations = {}     # child tid -> (parent tid, ts, is_thread)
execs = collections.defaultdict(list)  # tid -> [(ts, filename)]
cwd_seen = {}
markers = {}       # tag -> (ts, tid)
for fname in sorted(glob.glob(os.path.join(OUT, 'st', 't.*'))):
    tid = int(fname.rsplit('.', 1)[1])
    with open(fname, errors='replace') as stream:
        for lineno, raw in enumerate(stream, 1):
            m = LINE.match(raw.rstrip('\n'))
            if not m:
                continue
            ts, call, args, ret, tail = float(m.group(1)), m.group(2), m.group(3), m.group(4), m.group(5)
            ok = not ret.startswith('-')
            errno = tail.split()[0] if not ok and tail.split() else ''
            ref = f'{os.path.basename(fname)}:{lineno}'
            if call in ('clone', 'clone3', 'vfork', 'fork'):
                if ok and ret not in ('?', '0'):
                    creations[int(ret)] = (tid, ts, 'CLONE_THREAD' in args)
                continue
            if call == 'stat' and args.startswith(f'"{MARKER}'):
                markers[QSTR.match(args).group(1)[len(MARKER):]] = (ts, tid, ref)
                continue
            kind = None
            path = None
            base = None
            if call in READ_SYSCALLS_PATH_FIRST:
                kind = READ_SYSCALLS_PATH_FIRST[call]
                q = QSTR.match(args)
                if not q or kind is None:
                    continue
                path = unescape(q.group(1))
                base = cwd_seen.get(tid)
                if call == 'execve':
                    if ok:
                        execs[tid].append((ts, path))
                if call == 'open':
                    flags = args[q.end():]
                    if 'O_WRONLY' in flags:
                        continue
            elif call in AT_SYSCALLS:
                kind = AT_SYSCALLS[call]
                fd = FD_ANN.match(args)
                rest = args[fd.end() + 2:] if fd else args.split(', ', 1)[-1]
                if fd:
                    base = fd.group(2)
                    if fd.group(1) == 'AT_FDCWD':
                        cwd_seen[tid] = base
                q = QSTR.match(rest)
                if not q:
                    continue
                path = unescape(q.group(1))
                if path == '' and 'AT_EMPTY_PATH' in rest:
                    continue  # fstat of an already-open fd
                flags = rest[q.end():]
                if kind == 'open':
                    if 'O_WRONLY' in flags:
                        continue
                    if 'O_DIRECTORY' in flags or 'O_PATH' in flags:
                        kind = 'diropen'
                if call == 'execveat' and ok:
                    execs[tid].append((ts, path))
            elif call == 'getdents64':
                fd = FD_ANN.match(args)
                if not fd:
                    continue
                kind, path, base = 'list', fd.group(2), None
            elif call == 'connect':
                kind, path = 'connect', args
            elif call in ('chdir',):
                pass
            else:
                continue
            if kind == 'connect':
                events.append((ts, tid, kind, path[:200], ok, errno, ref))
                continue
            if not path.startswith('/'):
                if base is None:
                    base = '?'
                path = os.path.join(base, path)
            events.append((ts, tid, kind, os.path.normpath(path), ok, errno, ref))

events.sort()

# ---------- process tree -----------------------------------------------------------------------
def tgid_of(tid, _memo={}):
    if tid in _memo:
        return _memo[tid]
    seen = tid
    while seen in creations and creations[seen][2]:
        seen = creations[seen][0]
    _memo[tid] = seen
    return seen


def parent_process(pid):
    c = creations.get(pid)
    return None if c is None else tgid_of(c[0])


test_pid = tgid_of(markers['B/0'][1]) if 'B/0' in markers else None
nodeids_doc = json.load(open(glob.glob(os.path.join(OUT, 'nodeids-*.json'))[0]))
nodeids = nodeids_doc['nodeids']
begins = []
for i in range(len(nodeids)):
    b, e = markers.get(f'B/{i}'), markers.get(f'E/{i}')
    if b and e:
        begins.append((b[0], e[0], i))
begins.sort()
starts = [b[0] for b in begins]


def window_at(ts):
    k = bisect_right(starts, ts) - 1
    if k >= 0 and begins[k][0] <= ts <= begins[k][1]:
        return begins[k][2]
    return None


def session_phase(ts):
    if 'S/collection-start' in markers and ts < markers['S/collection-start'][0]:
        return 'pre-collection'
    if 'S/collection-end' in markers and ts <= markers['S/collection-end'][0]:
        return 'collection'
    if 'S/sessionfinish' in markers and ts >= markers['S/sessionfinish'][0]:
        return 'finish'
    return 'between-tests'


def is_descendant(pid):
    seen = set()
    while pid is not None and pid not in seen:
        if pid == test_pid:
            return True
        seen.add(pid)
        pid = parent_process(pid)
    return False


proc_window = {}


def window_of_process(pid):
    """(window, created_ts) of a descendant process: the window its line of ancestry left the test process in."""
    if pid in proc_window:
        return proc_window[pid]
    chain = []
    p = pid
    while p is not None and p != test_pid:
        chain.append(p)
        p = parent_process(p)
    top = chain[-1]
    created = creations[top][1]
    proc_window[pid] = (window_at(created), created)
    return proc_window[pid]


def runs_python(pid):
    p = pid
    while p is not None and p != test_pid:
        for _ts, fn in execs.get(p, []):
            base = os.path.basename(fn)
            if re.fullmatch(r'(python[0-9.]*|uv|uvx)', base):
                return True
            try:
                with open(fn, 'rb') as stream:
                    head = stream.readline(256)
                if head.startswith(b'#!') and b'python' in head:
                    return True
            except OSError:
                pass
            return False  # exec'd something else
        p = parent_process(p)
    return True  # forked from the Python test process without exec


def proc_label(pid):
    names = [os.path.basename(fn) for _ts, fn in execs.get(pid, [])]
    return names[-1] if names else 'fork-of-parent'


ROOT_ANCESTORS = set()
for _r in (ROOT, *INTERP_ROOTS):
    _p = _r.rstrip('/')
    while _p not in ('', '/'):
        ROOT_ANCESTORS.add(_p)
        _p = os.path.dirname(_p)

# ---------- normalisation ------------------------------------------------------------------------
REC_DIR = '.df-verify-cache-record'


def repo_rel(path):
    if path == ROOT:
        return '.'
    if not path.startswith(ROOT + '/'):
        return None
    return path[len(ROOT) + 1:]


def normalise(rel):
    """None if excluded; else (bucket, rel) with bucket in repo|git."""
    if rel.startswith('.venv/') or rel == '.venv' or rel.startswith(REC_DIR):
        return None
    if rel == '.git' or rel.startswith('.git/'):
        return ('git', rel)
    parts = rel.split('/')
    if '__pycache__' in parts:
        i = parts.index('__pycache__')
        if i == len(parts) - 1:
            return ('repo', '/'.join(parts[:i]) or '.')
        name = parts[i + 1]
        mod = name.split('.', 1)[0]
        return ('repo', '/'.join(parts[:i] + [mod + '.py']))
    return ('repo', rel)


# ---------- shard ------------------------------------------------------------------------------
shard = json.load(open(glob.glob(os.path.join(OUT, 'shard-*.json'))[0]))
session_p = set(shard['session_reads']) | set(shard['import_time'])
tests_by_node = {}
for t in shard['tests']:
    tests_by_node[t['nodeid']] = t
rootpath = nodeids_doc['rootpath']
root_prefix = os.path.relpath(rootpath, ROOT)


def shard_entry(nodeid):
    return tests_by_node.get(f'{root_prefix}/{nodeid}') or tests_by_node.get(nodeid)


def p_of(entry):
    return {entry['test_file'], *entry['conftests'], *entry['covered'], *entry['reads']} | session_p


def recordable(entry):
    return entry['outcome'] == 'passed' and not entry['repo_state'] and not entry['unkeyable']


all_test_files = {t['test_file'] for t in shard['tests']} | {c for t in shard['tests'] for c in t['conftests']}

# ---------- python-level log ----------------------------------------------------------------------
pylog = collections.defaultdict(list)  # window -> list rows
for f in glob.glob(os.path.join(OUT, 'pylog-*.jsonl')):
    with open(f) as stream:
        for line in stream:
            w, event, path, extra, immediate, verdict, _cwd = json.loads(line)
            pylog[w].append((event, path, extra, immediate, verdict))


def py_index(window_key):
    """normalised repo rel -> list of (event, immediate, verdict); plus relative-path rows."""
    idx = collections.defaultdict(list)
    rel_rows = []
    for event, path, extra, immediate, verdict in pylog.get(window_key, ()):
        if not path or event in ('import', 'subprocess.Popen', 'os.exec', 'os.posix_spawn', 'socket.connect'):
            continue
        if path.startswith('/'):
            r = repo_rel(os.path.normpath(path))
            if r is None:
                continue
            n = normalise(r)
            if n:
                idx[n[1]].append((event, immediate, verdict))
        else:
            rel_rows.append((os.path.normpath(path), event, immediate, verdict))
    return idx, rel_rows


AUDIT_EVENTS = {'open', 'os.listdir', 'os.scandir', 'glob.glob', 'glob.glob/2', 'os.walk', 'sqlite3.connect',
                'mmap.__new__', 'ctypes.dlopen'}

# ---------- attribute ---------------------------------------------------------------------------------
per_test_k = collections.defaultdict(lambda: collections.defaultdict(list))  # seq -> rel -> [(kind, ok, errno, pid, ref, bucket, proc)]
session_k = collections.defaultdict(lambda: collections.defaultdict(list))   # phase -> rel -> [...]
outside = collections.defaultdict(lambda: collections.defaultdict(list))     # seq -> path -> [...]
trouble = collections.Counter()
trouble_examples = collections.defaultdict(list)
thread_created_window = {}
for tid, (parent, ts, is_thread) in creations.items():
    if is_thread and tgid_of(tid) == test_pid:
        w = window_at(ts)
        thread_created_window[tid] = w if w is not None else ('session', session_phase(ts))

window_end = {b[2]: b[1] for b in begins}
trouble_rows = []
for ts, tid, kind, path, ok, errno, ref in events:
    pid = tgid_of(tid)
    if pid == test_pid:
        win = window_at(ts)
        procinfo = 'self' if tid == test_pid else 'thread'
        if tid != test_pid:
            cw = thread_created_window.get(tid)
            if cw != win:
                key = 'thread-created-in-other-window' if win is not None else 'thread-acting-outside-tests'
                trouble[key] += 1
                trouble_rows.append((key, tid, str(cw), str(win), kind, path, ref))
                if len(trouble_examples[key]) < 5:
                    trouble_examples[key].append((ref, kind, path, f'created={cw} acting={win}'))
    elif test_pid is not None and is_descendant(pid):
        win, created = window_of_process(pid)
        procinfo = ('pychild' if runs_python(pid) else 'child') + ':' + proc_label(pid)
        if win is None and window_at(ts) is not None:
            trouble['child-created-outside-tests-acting-in-window'] += 1
            trouble_rows.append(('child-created-outside-tests-acting-in-window', pid, 'None', str(window_at(ts)), kind, path, ref))
        if win is not None and ts > window_end[win]:
            trouble['child-outlived-its-test'] += 1
            trouble_rows.append(('child-outlived-its-test', pid, str(win), str(window_at(ts)), kind, path, ref))
            if len(trouble_examples['child-outlived-its-test']) < 5:
                trouble_examples['child-outlived-its-test'].append((ref, kind, path, f'window={win}'))
        if win is None:
            # created outside any window
            pass
    else:
        continue
    if kind == 'connect':
        if win is not None:
            outside[win][path].append((kind, ok, errno, procinfo, ref))
        continue
    rel = repo_rel(path)
    if rel is None:
        if path.startswith(MARKER):
            continue
        if (win is not None and not path.startswith(EXCLUDED_OUTSIDE) and not path.startswith('?')
                and path not in EXCLUDED_EXACT and path not in ROOT_ANCESTORS):
            outside[win][path].append((kind, ok, errno, procinfo, ref))
        continue
    n = normalise(rel)
    if n is None:
        continue
    bucket, nrel = n
    rec = (kind, ok, errno, procinfo, ref, bucket, ts)
    if win is not None:
        per_test_k[win][nrel].append(rec)
    else:
        session_k[session_phase(ts)][nrel].append(rec)


def is_dir_now(rel):
    return os.path.isdir(os.path.join(ROOT, rel))


def keyed(rel, kinds, P, P_anc):
    if rel in P:
        return True
    if rel in P_anc and all(k in ('stat', 'diropen', 'readlink') for k in kinds):
        return True
    return False


LIST_EVENTS = {'os.listdir', 'os.scandir', 'glob.glob', 'glob.glob/2', 'os.walk'}


def route_for(rel, recs, pyidx, rel_rows, phase=None, unkeyable=''):
    """Route of a miss, and the Python function where one is known."""
    procs = {r[3] for r in recs}
    if unkeyable and (ROOT + '/' + rel) in unkeyable:
        return 'flagged-unkeyable-by-plugin', ''
    if all(p.startswith('pychild') for p in procs):
        return 'iv-python-child', sorted(procs)[0]
    if all(p.startswith('child') for p in procs):
        return 'iii-nonpython-child', sorted(procs)[0]
    if phase == 'pre-collection':
        return 'v-before-armed', ''
    matches = pyidx.get(rel, [])
    if not matches:
        matches = [(e, i, v) for p, e, i, v in rel_rows if (ROOT + '/' + rel).endswith('/' + p)]
    if not matches:
        return 'ii-c-level', ''
    kinds = {r[0] for r in recs}
    if 'list' in kinds:
        relevant = [m for m in matches if m[0] in LIST_EVENTS]
    elif kinds & {'open', 'exec'}:
        relevant = [m for m in matches if m[0] == 'open']
    else:
        relevant = [m for m in matches if m[0].startswith('pystat') or m[0] == 'open']
    if relevant:
        matches = relevant
    elif 'list' in kinds:
        return 'ii-c-level', 'listing unseen at Python level; other calls: ' + ','.join(sorted({m[0] for m in matches}))
    verdicts = {v for _e, _i, v in matches}
    def short(i):
        imm, _, dec = i.partition(' <= ')
        return os.path.basename(imm) + (' <= ' + os.path.relpath(dec, ROOT) if dec.startswith(ROOT) else (' <= ' + os.path.basename(dec) if dec else ''))
    fn = collections.Counter(f'{e}@{short(i)}' for e, i, _v in matches).most_common(1)[0][0]
    if 'attributed' in verdicts:
        if 'importlib' in fn:
            return 'i-python-unpatched:import-machinery', fn
        return 'i-python-unpatched', fn
    if verdicts <= {'observer'}:
        return 'vi-observer-bookkeeping', fn
    return 'vi-harness-unattributed', fn


miss_rows = []
audit_rows = []
summary_tests = 0
kstats = collections.Counter()
for seq, nodeid in enumerate(nodeids):
    entry = shard_entry(nodeid)
    if entry is None:
        trouble['no-shard-entry'] += 1
        continue
    summary_tests += 1
    P = p_of(entry)
    P_anc = {a for p in P for a in ancestors(p)}
    pyidx, rel_rows = py_index(f'T:{seq}')
    for rel, recs in per_test_k.get(seq, {}).items():
        kinds = {r[0] for r in recs}
        kstats['pairs'] += 1
        kstats['pairs_git_bucket'] += recs[0][5] == 'git'
        if rel in P:
            kstats['keyed_direct'] += 1
        if keyed(rel, kinds, P, P_anc):
            kstats['keyed_total'] += 1
            continue
        route, fn = route_for(rel, recs, pyidx, rel_rows, unkeyable=' '.join(entry['unkeyable']))
        bucket = recs[0][5]
        status = 'tracked' if rel in tracked else ('tracked-dir' if rel in tracked_dirs else ('absent' if all(not r[1] for r in recs) else 'untracked'))
        miss_rows.append((entry['nodeid'], rel, bucket, ','.join(sorted(kinds)), route, fn, status,
                          'recordable' if recordable(entry) else 'refused', recs[0][4],
                          ';'.join(sorted({r[3] for r in recs})),
                          'audit-seen' if any(e in AUDIT_EVENTS for e, _i, _v in pyidx.get(rel, [])) else 'audit-unseen'))
    # audit view: A(T)
    A = set()
    for event, path, extra, immediate, verdict in pylog.get(f'T:{seq}', ()):
        if event not in AUDIT_EVENTS or verdict == 'observer' or not path.startswith('/'):
            continue
        r = repo_rel(os.path.normpath(path))
        if r is None:
            continue
        n = normalise(r)
        if n:
            A.add((n[1], event, verdict))
    for rel, event, verdict in sorted(A):
        kinds = {'list'} if event in ('os.listdir', 'os.scandir', 'glob.glob', 'os.walk') else {'open'}
        if not keyed(rel, kinds, P, P_anc):
            audit_rows.append((entry['nodeid'], rel, event, verdict, 'recordable' if recordable(entry) else 'refused'))

with open(os.path.join(AN, 'misses.tsv'), 'w') as s:
    s.write('nodeid\tpath\tbucket\tkinds\troute\tpython_fn\tgit_status\trecordable\texample_ref\tprocs\taudit\n')
    for row in miss_rows:
        s.write('\t'.join(row) + '\n')
with open(os.path.join(AN, 'audit.tsv'), 'w') as s:
    s.write('nodeid\tpath\tevent\tverdict\trecordable\n')
    for row in audit_rows:
        s.write('\t'.join(row) + '\n')

# session-level
sess_rows = []
P_sess = session_p | all_test_files
P_sess_anc = {a for p in P_sess for a in ancestors(p)}
for phase, paths in session_k.items():
    key = {'pre-collection': 'S:configure', 'collection': 'S:collection', 'between-tests': 'S:between', 'finish': 'S:finish'}[phase]
    pyidx, rel_rows = py_index(key)
    if phase == 'pre-collection':
        for extra_key in ('S:pre-configure',):
            more, more_rel = py_index(extra_key)
            for k2, v2 in more.items():
                pyidx[k2].extend(v2)
            rel_rows.extend(more_rel)
    for rel, recs in paths.items():
        kinds = {r[0] for r in recs}
        if keyed(rel, kinds, P_sess, P_sess_anc):
            continue
        route, fn = route_for(rel, recs, pyidx, rel_rows, phase)
        status = 'tracked' if rel in tracked else ('tracked-dir' if rel in tracked_dirs else ('absent' if all(not r[1] for r in recs) else 'untracked'))
        sess_rows.append((phase, rel, recs[0][5], ','.join(sorted(kinds)), route, fn, status, recs[0][4]))
with open(os.path.join(AN, 'session_misses.tsv'), 'w') as s:
    s.write('phase\tpath\tbucket\tkinds\troute\tpython_fn\tgit_status\texample_ref\n')
    for row in sess_rows:
        s.write('\t'.join(row) + '\n')

# outside the repo
out_rows = []
for seq, paths in outside.items():
    entry = shard_entry(nodeids[seq])
    if entry is None:
        continue
    unk = ' '.join(entry['unkeyable'])
    for path, recs in paths.items():
        flagged = path in unk or entry['repo_state']
        if flagged:
            continue
        if path.startswith(HOME + '/.cache/'):
            cls = 'home-cache'
        elif path.startswith(HOME + '/.config/') or re.match(re.escape(HOME) + r'/\.[^/]+$', path):
            cls = 'home-config-dotfile'
        elif path.startswith(HOME + '/'):
            cls = 'home-other'
        elif path.startswith('/etc/'):
            cls = 'etc'
        elif path.startswith(('/lib', '/bin', '/sbin')):
            cls = 'system-lib-bin(symlinked /usr)'
        elif recs[0][0] == 'connect':
            cls = 'connect'
        elif path.startswith('/run/') or path.startswith('/var/'):
            cls = 'run-var'
        else:
            cls = 'other:' + '/'.join(path.split('/')[:2])
        out_rows.append((entry['nodeid'], cls, path, ','.join(sorted({r[0] for r in recs})),
                         ';'.join(sorted({r[3].split(':')[0] for r in recs})), recs[0][4]))
with open(os.path.join(AN, 'outside.tsv'), 'w') as s:
    s.write('nodeid\tclass\tpath\tkinds\tprocs\texample_ref\n')
    for row in out_rows:
        s.write('\t'.join(row) + '\n')

with open(os.path.join(AN, 'trouble_detail.tsv'), 'w') as s:
    s.write('trouble\ttid_or_pid\tcreated_window\tacting_window\tkind\tpath\tref\n')
    for row in trouble_rows:
        s.write('\t'.join(map(str, row)) + '\n')
with open(os.path.join(AN, 'trouble.tsv'), 'w') as s:
    for k, v in trouble.items():
        s.write(f'{k}\t{v}\t{trouble_examples.get(k, [])}\n')

summary = {
    'tests_in_nodeids': len(nodeids), 'tests_with_shard_entry': summary_tests, 'test_pid': test_pid,
    'windows': len(begins), 'events': len(events), 'processes': len({tgid_of(t) for t in creations} | {test_pid}),
    'descendant_processes': sum(1 for p in {tgid_of(t) for t in creations} if p != test_pid and is_descendant(p)),
    'trouble': dict(trouble), 'kstats': dict(kstats),
}
json.dump(summary, open(os.path.join(AN, 'summary.json'), 'w'), indent=1)
print(json.dumps(summary, indent=1))
