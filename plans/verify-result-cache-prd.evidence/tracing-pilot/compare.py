"""Scratch (<scratch-name> tracing2), Q4: repository paths the strace arm saw that the interposition arm did not.

usage: python3 -I compare.py <strace digest.json> <interpose digest.json> <wanted-list> <plain junit.xml> <out.json>
Counts per test, over tests present in both digests and in the wanted list. Repository paths are every path
under the checkout except the recorder's output, the venv and tool caches (classes tracked_file, repo_absent,
tracked_dir_listing, tracked_dir_probe, git_store, git_bare_probe, repo_untracked).
"""
import collections
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from analyze import junit

REPO_CLASSES = ('tracked_file', 'repo_absent', 'tracked_dir_listing', 'tracked_dir_probe', 'git_store',
                'git_bare_probe', 'repo_untracked')


def is_dynamic_elf(path, cache={}):
    if path in cache:
        return cache[path]
    result = None
    try:
        with open(path, 'rb') as fh:
            head = fh.read(4)
            if head == b'\x7fELF':
                fh.seek(0)
                data = fh.read(1 << 16)
                import struct
                phoff = struct.unpack_from('<Q', data, 0x20)[0]
                phentsize, phnum = struct.unpack_from('<HH', data, 0x36)
                result = 'static'
                for i in range(phnum):
                    ptype = struct.unpack_from('<I', data, phoff + i * phentsize)[0]
                    if ptype == 3:
                        result = 'dynamic'
            elif head[:2] == b'#!':
                result = 'script'
    except OSError:
        result = 'unreadable'
    cache[path] = result
    return result


def main(s_path, i_path, wanted_path, junit_path, out_path):
    S = {k.replace('::', ':'): v for k, v in json.load(open(s_path)).items()}
    I = {k.replace('::', ':'): v for k, v in json.load(open(i_path)).items()}
    wanted = {l.strip() for l in open(wanted_path) if l.strip()}
    weight = {n.replace('::', ':'): s for n, (_, s) in junit(junit_path).items()}
    both = sorted(n for n in wanted if n in S and n in I)
    per_test = {}
    reasons = collections.Counter()
    reason_tests = collections.defaultdict(set)
    tracked_missed_tests = 0
    any_missed_tests = 0
    secs_any = 0.0
    secs_tracked = 0.0
    for n in both:
        s_paths = {p: c for c in REPO_CLASSES for p in S[n]['paths'].get(c, [])}
        i_paths = {p for c in REPO_CLASSES for p in I[n]['paths'].get(c, [])}
        missed = {p: c for p, c in s_paths.items() if p not in i_paths}
        if not missed:
            continue
        any_missed_tests += 1
        secs_any += weight.get(n, 0)
        if any(c == 'tracked_file' for c in missed.values()):
            tracked_missed_tests += 1
            secs_tracked += weight.get(n, 0)
        rows = []
        for p, c in sorted(missed.items()):
            exe, kind, call, extra = S[n]['by_pid_exe'].get(p, ['?', '?', '?', ''])
            linkage = is_dynamic_elf(exe) if exe.startswith('/') else None
            if os.path.basename(exe) in I[n].get('noenv_execs', []):
                why = 'child environment dropped LD_PRELOAD'
            elif linkage == 'static':
                why = 'statically linked program'
            elif kind == 'listing' and call.startswith('getdents'):
                why = 'listing by getdents on an fd opened another way'
            elif kind == 'exec':
                why = 'exec of the path (done by the uninterposed test process or kernel #! handling)'
            elif call in ('newfstatat', 'statx', 'faccessat2', 'access', 'readlink', 'openat') and linkage == 'dynamic':
                why = f'{call} by a dynamically linked program, not seen (direct syscall or libc-internal call)'
            else:
                why = f'other ({kind}/{call}, {linkage})'
            reasons[why] += 1
            reason_tests[why].add(n)
            rows.append({'path': p, 'class': c, 'program': exe, 'kind': kind, 'call': call, 'why': why})
        per_test[n] = rows
    summary = {
        'tests_compared': len(both),
        'tests_with_any_repo_path_missed': any_missed_tests, 'secs_any': secs_any,
        'tests_with_a_tracked_file_missed': tracked_missed_tests, 'secs_tracked': secs_tracked,
        'reasons_paths': reasons.most_common(),
        'reasons_tests': [(k, len(v)) for k, v in sorted(reason_tests.items(), key=lambda kv: -len(kv[1]))],
        'programs': collections.Counter(os.path.basename(r['program']) for rows in per_test.values() for r in rows).most_common(20),
    }
    json.dump({'summary': summary, 'per_test': per_test}, open(out_path, 'w'), indent=1)
    print(json.dumps(summary, indent=1))


if __name__ == '__main__':
    main(*sys.argv[1:6])
