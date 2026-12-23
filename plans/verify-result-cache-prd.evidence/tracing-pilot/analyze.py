"""Scratch analysis (<scratch-name> tracing2): outcome diffs, CPU, spawn and trace counts, Q3 classes.

usage: python3 -I analyze.py <run-dir> <wanted-list>
<run-dir>/<arm>/ for arm in plain, strace, interpose (any subset), each with junit.xml, time.txt and a
digest.json written by digest.py.
"""
import collections
import json
import os
import re
import statistics
import sys
import xml.etree.ElementTree as ET

REPO = '<scratch>/clone'
KEYABLE = {'tracked_file', 'repo_absent', 'tracked_dir_listing', 'tracked_dir_probe', 'tool_cache', 'toolchain',
           'recorder_output', 'git_bare_probe', 'temp', 'kernel'}
# The order in which a test's first disqualifying class is chosen (stated in the result).
DISQUALIFY_ORDER = ['incomplete_record', 'unwrapped_spawn', 'git_store', 'repo_untracked', 'net_other', 'net_loopback',
                    'net_unix', 'net_unix_nscd', 'net_other_family', 'user_or_other_checkout',
                    'user_or_other_checkout_absent']


def nodeid_of(classname, name):
    parts = classname.split('.')
    for i in range(len(parts), 0, -1):
        if os.path.exists(f'{REPO}/' + '/'.join(parts[:i]) + '.py'):
            return '/'.join(parts[:i]) + '.py::' + '::'.join(parts[i:] + [name])
    return classname + '::' + name


def junit(path):
    out = {}
    for tc in ET.parse(path).iter('testcase'):
        nid = nodeid_of(tc.get('classname'), tc.get('name'))
        kinds = [ch.tag for ch in tc if ch.tag in ('failure', 'error', 'skipped')]
        state = 'passed' if not kinds else ('skipped' if kinds == ['skipped'] else '+'.join(sorted(set(k for k in kinds if k != 'skipped'))))
        prev = out.get(nid)
        secs = float(tc.get('time') or 0) + (prev[1] if prev else 0)
        if prev and prev[0] != 'passed' and state == 'passed':
            state = prev[0]
        out[nid] = (state, secs)
    return out


def cpu(path):
    text = open(path).read()
    u = float(re.search(r'user=([\d.]+)', text).group(1))
    s = float(re.search(r'sys=([\d.]+)', text).group(1))
    w = float(re.search(r'wall=([\d.]+)', text).group(1))
    return u, s, w


def family(p):
    """A path family for the user/other-checkout class: home-relative up to 3 components, else 2."""
    for root in ('<main-checkout>', '~/src/'):
        if p.startswith(root):
            if root.endswith('/'):
                return '/'.join(p.split('/')[:5]) + ' (another checkout)'
            rest = p[len(root):].lstrip('/').split('/')
            return root + '/' + '/'.join(rest[:2])
    parts = p.split('/')
    if p.startswith('~/'):
        return '/'.join(parts[:6]) if parts[3] in ('.local', '.cache', '.config') else '/'.join(parts[:4])
    if p.startswith('/etc/'):
        return '/'.join(parts[:3])
    return '/'.join(parts[:3])


def platform_entry(p):
    parts = p.split('/')
    if p.startswith('/etc/'):
        return '/'.join(parts[:3])
    if p.startswith('/usr/'):
        return '/'.join(parts[:4]) if len(parts) > 3 and parts[2] in ('share', 'local', 'lib') else '/'.join(parts[:3])
    return '/'.join(parts[:2])


def pct(a, b):
    return f'{100.0 * a / b:.1f}%' if b else 'n/a'


def main(run, wanted_path):
    wanted = {l.strip() for l in open(wanted_path) if l.strip()}
    arms = [a for a in ('plain', 'strace', 'interpose') if os.path.exists(f'{run}/{a}/junit.xml')]
    J = {a: {k.replace('::', ':'): v for k, v in junit(f'{run}/{a}/junit.xml').items()} for a in arms}
    report = {'arms': arms}
    print('== outcomes and CPU')
    for a in arms:
        c = collections.Counter(s for s, _ in J[a].values())
        u, s, w = cpu(f'{run}/{a}/time.txt')
        report[a] = {'outcomes': dict(c), 'user': u, 'sys': s, 'wall': w, 'tests': len(J[a])}
        print(f'{a:10s} tests={len(J[a])} {dict(c)} user={u} sys={s} user+sys={u + s:.1f} wall={w}')
    if 'plain' in arms:
        base = report['plain']['user'] + report['plain']['sys']
        for a in arms[1:]:
            r = (report[a]['user'] + report[a]['sys']) / base
            report[a]['cpu_ratio_vs_plain'] = r
            print(f'{a} CPU ratio vs plain = {r:.3f}')
            diffs = sorted(n for n in set(J['plain']) | set(J[a]) if J['plain'].get(n, ('missing',))[0] != J[a].get(n, ('missing',))[0])
            report[a]['outcome_diffs'] = [(n, J['plain'].get(n, ('missing',))[0], J[a].get(n, ('missing',))[0]) for n in diffs]
            print(f'  outcome differs from plain: {len(diffs)}')
            for n, p, q in report[a]['outcome_diffs']:
                print(f'    {p:>8s} -> {q:8s} {n}')
    weight = {n: s for n, (_, s) in J.get('plain', {}).items()}
    for a in arms:
        dpath = f'{run}/{a}/digest.json'
        if not os.path.exists(dpath):
            continue
        D = {k.replace('::', ':'): v for k, v in json.load(open(dpath)).items()}
        print(f'== {a}: spawns and trace files')
        spawns = sum(r['spawns'] for r in D.values())
        wrapped = sum(r['wrapped'] for r in D.values())
        missing = sum(r['trace_missing'] for r in D.values())
        un_td = sum(r['unended_at_teardown'] for r in D.values())
        root_td = sum(r['root_unexited_at_teardown'] for r in D.values())
        un_se = sum(r['unended_at_session_end'] for r in D.values())
        unwrapped_routes = collections.Counter(x for r in D.values() for x in r['unwrapped_routes'])
        print(f'tests with a spawn during setup/call/teardown: {len(D)}; spawns {spawns}; wrapped {wrapped}; '
              f'trace file missing {missing}; trace with a pid lacking its exit line at teardown {un_td} '
              f'(root lacking it: {root_td}); at session end +2 s: {un_se}; unwrapped-route calls {dict(unwrapped_routes)}')
        report[a]['spawn_counts'] = dict(tests=len(D), spawns=spawns, wrapped=wrapped, missing=missing,
                                         unended_teardown=un_td, root_unexited_teardown=root_td, unended_session_end=un_se,
                                         unwrapped_routes=dict(unwrapped_routes))
        if a == 'plain':
            continue
        in_sample = {n: r for n, r in D.items() if n in wanted}
        print(f'tests in sample with wrapped spawns: {len(in_sample)} of {len(wanted)}')
        sample_secs = sum(weight.get(n, 0) for n in wanted)
        first = collections.Counter()
        first_secs = collections.Counter()
        touched = collections.Counter()
        touched_secs = collections.Counter()
        strict_ok = []
        lenient_ok = []
        lenient_first = collections.Counter()
        lenient_first_secs = collections.Counter()
        only_user = []
        only_user_absent = []
        for n in wanted:
            r = D.get(n)
            classes = set()
            if r is None:
                classes.add('no_wrapped_spawn')
            else:
                classes |= {c for c, v in r['paths'].items() if v}
                classes |= {c for c, v in r['net'].items() if v}
                if r['trace_missing'] or r['unended_at_teardown']:
                    classes.add('incomplete_record')
                if r['unwrapped_routes'] or r['wrapped'] < r['spawns']:
                    classes.add('unwrapped_spawn')
            for c in classes:
                touched[c] += 1
                touched_secs[c] += weight.get(n, 0)
            bad = [c for c in DISQUALIFY_ORDER if c in classes]
            f = bad[0] if bad else ('recordable' if 'no_wrapped_spawn' not in classes else 'no_wrapped_spawn')
            first[f] += 1
            first_secs[f] += weight.get(n, 0)
            if f == 'recordable':
                strict_ok.append(n)
            bad2 = [c for c in DISQUALIFY_ORDER if c in classes and not c.startswith('user_or_other_checkout')]
            f2 = bad2[0] if bad2 else ('recordable_if_user_files_were_allowed' if 'no_wrapped_spawn' not in classes else 'no_wrapped_spawn')
            lenient_first[f2] += 1
            lenient_first_secs[f2] += weight.get(n, 0)
            if bad and all(c.startswith('user_or_other_checkout') for c in bad):
                only_user.append(n)
                if bad == ['user_or_other_checkout_absent']:
                    only_user_absent.append(n)
        print(f'-- {a}: share of sample tests touching each class (count; plain-arm junit seconds). sample={len(wanted)} tests, {sample_secs:.1f} s')
        for c, k in touched.most_common():
            print(f'   {c:22s} {k:5d} ({pct(k, len(wanted))})  {touched_secs[c]:8.1f} s ({pct(touched_secs[c], sample_secs)})')
        print(f'-- {a}: STRICT (machine files disqualify), first disqualifying class in order {DISQUALIFY_ORDER}')
        for c, k in first.most_common():
            print(f'   {c:26s} {k:5d} ({pct(k, len(wanted))})  {first_secs[c]:8.1f} s ({pct(first_secs[c], sample_secs)})')
        print(f'-- {a}: if files of the user or another checkout did NOT disqualify, first disqualifying class')
        for c, k in lenient_first.most_common():
            print(f'   {c:26s} {k:5d} ({pct(k, len(wanted))})  {lenient_first_secs[c]:8.1f} s ({pct(lenient_first_secs[c], sample_secs)})')
        ou_secs = sum(weight.get(n, 0) for n in only_user)
        print(f'-- {a}: tests whose ONLY disqualifier is user/other-checkout files: {len(only_user)} ({pct(len(only_user), len(wanted))}), {ou_secs:.1f} s ({pct(ou_secs, sample_secs)})')
        print(f'   of which ONLY absent-path probes (PATH searches and the like): {len(only_user_absent)}, {sum(weight.get(n, 0) for n in only_user_absent):.1f} s')
        report[a]['only_user_absent'] = only_user_absent
        fam = collections.Counter()
        fam_secs = collections.Counter()
        fam_only = collections.Counter()
        for n in wanted:
            if n not in D:
                continue
            fams = {family(p) for p in D[n]['paths'].get('user_or_other_checkout', [])} | {family(p) + ' [absent]' for p in D[n]['paths'].get('user_or_other_checkout_absent', [])}
            for f_ in fams:
                fam[f_] += 1
                fam_secs[f_] += weight.get(n, 0)
                if n in only_user:
                    fam_only[f_] += 1
        print('   user/other-checkout path families (tests touching; seconds; tests where it is the only disqualifier class):')
        for f_, k in fam.most_common(25):
            print(f'     {f_:60s} {k:5d}  {fam_secs[f_]:8.1f} s  only-class2 tests {fam_only[f_]}')
        plat = collections.Counter()
        for n in wanted:
            if n in D:
                for p in {platform_entry(p) for p in D[n]['paths'].get('platform', [])}:
                    plat[p] += 1
        print('   platform entries (tests touching):', plat.most_common())
        report[a]['q3'] = dict(touched=dict(touched), touched_secs=dict(touched_secs), strict=dict(first),
                               strict_secs=dict(first_secs), lenient=dict(lenient_first), lenient_secs=dict(lenient_first_secs),
                               sample=len(wanted), sample_secs=sample_secs, only_user=only_user, only_user_secs=ou_secs,
                               user_families=[(f_, k, fam_secs[f_], fam_only[f_]) for f_, k in fam.most_common(40)],
                               platform_entries=plat.most_common())
        tf = sorted(len(D[n]['paths'].get('tracked_file', [])) for n in wanted if n in D)
        if tf:
            q = lambda p: tf[min(len(tf) - 1, int(p * len(tf)))]
            print(f'tracked files per test (tests with wrapped spawns, n={len(tf)}): zero={tf.count(0)} median={statistics.median(tf)} p90={q(0.9)} p99={q(0.99)} max={tf[-1]} over50={sum(1 for x in tf if x > 50)}')
            report[a]['tracked_per_test'] = dict(n=len(tf), zero=tf.count(0), median=statistics.median(tf), p90=q(0.9), p99=q(0.99), max=tf[-1], over50=sum(1 for x in tf if x > 50))
        big = sorted(((len(D[n]['paths'].get('tracked_file', [])), n) for n in wanted if n in D), reverse=True)
        report[a]['over50'] = [(k, n, D[n]['execs'][:12]) for k, n in big if k > 50]
        net = collections.Counter()
        for n in wanted:
            if n in D:
                for c, v in D[n]['net'].items():
                    for ep in v:
                        net[(c, re.sub(r':\d+$', ':<port>', ep) if c == 'net_loopback' else ep)] += 1
        report[a]['net_top'] = [(list(k), v) for k, v in net.most_common(20)]
        print('net endpoints:', net.most_common(10))
        writes = sum(1 for n in wanted if n in D and D[n]['repo_writes'])
        report[a]['tests_writing_repo'] = writes
        print('tests whose children wrote inside the checkout (not recorder/tool cache/venv):', writes)
    json.dump(report, open(f'{run}/analysis.json', 'w'), indent=1, default=list)


if __name__ == '__main__':
    main(sys.argv[1], sys.argv[2])
