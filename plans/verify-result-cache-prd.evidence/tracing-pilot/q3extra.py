"""Scratch (<scratch-name> tracing2): Q3 detail. Class 2 ("files of the user or another checkout") split into
absent probes, bash's start-up probe of $OLDPWD (a launch-environment artifact), and real reads; network and
git-store detail; incomplete records.

usage: python3 -I q3extra.py <arm-dir> <wanted-list> <plain junit.xml>
"""
import collections
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from analyze import DISQUALIFY_ORDER, family, junit

OLDPWD_PROBE = '<main-checkout>'


def main(arm, wanted_path, junit_path):
    D = {k.replace('::', ':'): v for k, v in json.load(open(f'{arm}/digest.json')).items()}
    wanted = {l.strip() for l in open(wanted_path) if l.strip()}
    w = {n.replace('::', ':'): s for n, (_, s) in junit(junit_path).items()}
    total = sum(w.get(n, 0) for n in wanted)
    buckets = collections.Counter()
    bsecs = collections.Counter()
    fam = collections.Counter()
    fsecs = collections.Counter()
    fam_only = collections.Counter()
    real_only_tests = []
    detail = collections.defaultdict(list)
    for n in sorted(wanted):
        r = D.get(n)
        if r is None:
            continue
        classes = {c for c, v in r['paths'].items() if v} | {c for c, v in r['net'].items() if v}
        if r['trace_missing'] or r['unended_at_teardown']:
            classes.add('incomplete_record')
        if r['unwrapped_routes'] or r['wrapped'] < r['spawns']:
            classes.add('unwrapped_spawn')
        others = [c for c in DISQUALIFY_ORDER if c in classes and not c.startswith('user_or_other_checkout')]
        real = [p for p in r['paths'].get('user_or_other_checkout', []) if p != OLDPWD_PROBE]
        oldpwd = OLDPWD_PROBE in r['paths'].get('user_or_other_checkout', [])
        absent = bool(r['paths'].get('user_or_other_checkout_absent'))
        if others:
            continue
        if real:
            b = 'class 2: at least one real read'
            real_only_tests.append(n)
            fams = {family(p) for p in real}
            for f in fams:
                fam_only[f] += 1
        elif oldpwd:
            b = 'class 2: only absent probes and the $OLDPWD probe'
        elif absent:
            b = 'class 2: only absent probes'
        else:
            b = 'nothing disqualifying'
        buckets[b] += 1
        bsecs[b] += w.get(n, 0)
    for n in wanted:
        r = D.get(n)
        if r is None:
            continue
        for f in {family(p) for p in r['paths'].get('user_or_other_checkout', []) if p != OLDPWD_PROBE}:
            fam[f] += 1
            fsecs[f] += w.get(n, 0)
        for c in ('git_store', 'net_other', 'net_loopback', 'net_unix', 'net_unix_nscd'):
            src = r['paths'] if c == 'git_store' else r['net']
            if src.get(c):
                detail[c].append((n, src[c][:4], r['execs'][:10], round(w.get(n, 0), 1)))
        if r['trace_missing'] or r['unended_at_teardown'] or r['wrapped'] < r['spawns'] or r['unwrapped_routes']:
            detail['incomplete'].append((n, dict(spawns=r['spawns'], wrapped=r['wrapped'], missing=r['trace_missing'],
                                                 unended_td=r['unended_at_teardown'], root_td=r['root_unexited_at_teardown'],
                                                 unended_se=r['unended_at_session_end'], routes=r['unwrapped_routes']),
                                         r['execs'][:8], round(w.get(n, 0), 1)))
    print(f'sample {len(wanted)} tests, {total:.1f} s. Tests with no disqualifier other than class 2, split:')
    for b, k in buckets.most_common():
        print(f'  {b:52s} {k:4d} tests  {bsecs[b]:7.1f} s ({100 * bsecs[b] / total:.1f}%)')
    print('class 2 real reads, path families (tests touching, seconds, tests where class 2 is the only disqualifier):')
    for f, k in fam.most_common(20):
        print(f'  {f:70s} {k:4d}  {fsecs[f]:7.1f} s  only {fam_only[f]}')
    out = {'buckets': dict(buckets), 'bsecs': dict(bsecs), 'families': [(f, k, fsecs[f], fam_only[f]) for f, k in fam.most_common(40)],
           'detail': detail, 'real_only_tests': real_only_tests}
    json.dump(out, open(f'{arm}/q3extra.json', 'w'), indent=1)
    for c in ('git_store', 'net_other', 'net_unix', 'net_loopback', 'net_unix_nscd', 'incomplete'):
        print(f'== {c}: {len(detail[c])} tests')
        for row in detail[c][:12]:
            print('  ', str(row)[:330])


if __name__ == '__main__':
    main(*sys.argv[1:4])
