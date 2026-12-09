"""Landing units and name-keyed directory listing moves.

unit 'commit':  every first-parent commit is a landing (the original model).
unit 'grouped': a merge commit alone; a maximal run of consecutive
single-parent first-parent commits whose subjects carry the same
parenthesised numeric task id (`type(1234): ...`), diffed from the commit
before the run to the run's last commit; any other single-parent commit alone.

For every landing: net composed changes, and `listing_moved`: directories
whose set of (name, object type) directly inside differs between the two trees.
"""
import json
import re
import subprocess
from pathlib import Path

S = Path('<scratch>')
REPO = S / 'clone'
SIM = S / 'sim'
ZERO = '0' * 40
TASK_ID = re.compile(r'^[A-Za-z]+\((\d+)\)')


def git(*args, input_bytes=None):
    return subprocess.run(['git', '-C', str(REPO), *args], input=input_bytes, capture_output=True, check=True).stdout


def compose(commits):
    base, cur = {}, {}
    for c in commits:
        for oldmode, newmode, oldsha, newsha, _st, path in c['changes']:
            base.setdefault(path, (oldmode, oldsha))
            cur[path] = (newmode, newsha)
    out = []
    for p in cur:
        if base[p] != cur[p]:
            (om, os_), (nm, ns) = base[p], cur[p]
            st = 'A' if os_ == ZERO else 'D' if ns == ZERO else 'M'
            out.append([om, nm, os_, ns, st, p])
    return out


def kind_class(mode):
    return 'commit' if mode == '160000' else 'blob'


def main():
    G = json.load(open(SIM / 'landings.json'))
    commits = list(reversed(G['landings']))
    subj = {}
    for line in git('log', '--first-parent', '-n', '900', '--format=%H%x00%s', G['end']).decode().splitlines():
        sha, _, s = line.partition('\0')
        subj[sha] = s
    for c in commits:
        c['subject'] = subj[c['sha']]
        m = TASK_ID.match(c['subject'])
        c['task'] = m.group(1) if (m and c['nparents'] == 1) else None

    units = {'commit': [[c] for c in commits], 'grouped': []}
    for c in commits:
        g = units['grouped']
        prev = g[-1][-1] if g else None
        if (c['nparents'] == 1 and c['task'] is not None and prev is not None
                and prev['nparents'] == 1 and prev['task'] == c['task']):
            g[-1].append(c)
        else:
            g.append([c])

    # merge-verify cut: merges, same-task runs and single task-id commits; direct commits
    # in between fold into the next merge-verify landing (diff from the previous one's tree)
    units['mergeverify'], pending = [], []
    for grp in units['grouped']:
        if grp[0]['nparents'] > 1 or grp[0]['task'] is not None:
            units['mergeverify'].append(pending + grp)
            pending = []
        else:
            pending += grp
    out = {'end': G['end'], 'end_ct': G['end_ct'], 'units': {}, 'commits': commits}
    queries = []
    for name, groups in units.items():
        lands = []
        for grp in groups:
            ch = compose(grp)
            last = grp[-1]
            kind = 'merge' if last['nparents'] > 1 else ('task_run' if name == 'mergeverify' and sum(1 for c in grp if c['task'] == last['task'] and c['task']) > 1 else 'task_single') if name == 'mergeverify' else 'merge' if grp[0]['nparents'] > 1 else ('task_run' if len(grp) > 1 else ('task_single' if grp[0]['task'] else 'other_single'))
            land = {'sha': grp[-1]['sha'], 'parent': grp[0]['parent'], 'ct': grp[-1]['ct'], 'kind': kind,
                    'n_commits': len(grp), 'task': grp[0]['task'], 'commit_shas': [c['sha'] for c in grp], 'changes': ch}
            cand = set()
            for om, nm, os_, ns, st, p in ch:
                if os_ == ZERO or ns == ZERO or kind_class(om) != kind_class(nm):
                    parts = p.split('/')
                    for i in range(1, len(parts) + 1):
                        cand.add('/'.join(parts[:i]))
            land['_cand'] = sorted(cand)
            for q in land['_cand']:
                queries.append((land['parent'], q))
                queries.append((land['sha'], q))
            lands.append(land)
        out['units'][name] = lands
    uniq = list(dict.fromkeys(queries))
    answer = git('cat-file', '--batch-check=%(objecttype)', input_bytes=''.join(f'{c}:{q}\n' for c, q in uniq).encode()).decode().split('\n')
    types = {}
    for (c, q), line in zip(uniq, answer):
        types[(c, q)] = None if line.endswith('missing') else line.strip()
    assert len(answer) >= len(uniq)
    for lands in out['units'].values():
        for land in lands:
            moved = set()
            for q in land.pop('_cand'):
                if types[(land['parent'], q)] != types[(land['sha'], q)] and '/' in q:
                    moved.add(q.rpartition('/')[0])
            land['listing_moved'] = sorted(moved)
    (SIM / 'landings_units.json').write_text(json.dumps(out))
    end = G['end_ct']
    for name, lands in out['units'].items():
        win = [x for x in lands if x['ct'] > end - 7 * 86400]
        win35 = [x for x in lands if x['ct'] > end - 3.5 * 86400]
        kinds = {}
        for x in win:
            kinds[x['kind']] = kinds.get(x['kind'], 0) + 1
        print(name, '7d', len(win), kinds, 'commits', sum(x['n_commits'] for x in win), '3.5d', len(win35))


if __name__ == '__main__':
    main()
