"""SCRATCH (observe pilot, Part 1): per module, arm and round, outcomes from junit.xml and
user+system CPU seconds from /usr/bin/time -v (the whole process tree that was waited
for: uv, the xdist controller and its 3 workers); ratio to arm A of the same round.
Also lists tests whose outcome differs from arm A of the same round."""
import glob
import json
import os
import re
import xml.etree.ElementTree as ET

RUNS = '<scratch>/observe/runs'


def outcomes(run):
    result = {}
    path = os.path.join(run, 'junit.xml')
    if not os.path.exists(path):
        return None
    for case in ET.parse(path).getroot().iter('testcase'):
        name = f"{case.get('classname')}::{case.get('name')}"
        tags = {child.tag for child in case}
        if 'failure' in tags or 'error' in tags:
            outcome = 'failed'
        elif 'skipped' in tags:
            outcome = 'skipped'
        else:
            outcome = 'passed'
        result[name] = outcome
    return result


def cpu(run):
    text = open(os.path.join(run, 'time.txt')).read()
    user = float(re.search(r'User time \(seconds\): ([\d.]+)', text).group(1))
    system = float(re.search(r'System time \(seconds\): ([\d.]+)', text).group(1))
    return user, system


def main():
    table = []
    for module_dir in sorted(glob.glob(f'{RUNS}/*/')):
        module = os.path.basename(module_dir.rstrip('/'))
        rounds = sorted({os.path.basename(p).split('-', 1)[1] for p in glob.glob(f'{module_dir}?-*')})
        for label in rounds:
            base = None
            for arm in 'ABCDE':
                run = f'{module_dir}{arm}-{label}'
                if not os.path.exists(os.path.join(run, 'time.txt')) or 'User time' not in open(os.path.join(run, 'time.txt')).read():
                    continue  # absent or still running
                found = outcomes(run)
                user, system = cpu(run)
                counts = {k: sum(1 for v in (found or {}).values() if v == k) for k in ('passed', 'failed', 'skipped')}
                row = {'module': module, 'round': label, 'arm': arm, **counts,
                       'user': user, 'system': system, 'cpu': round(user + system, 2)}
                if arm == 'A':
                    base = (row['cpu'], found)
                elif base is not None:
                    row['ratio'] = round(row['cpu'] / base[0], 3)
                    if found is not None and base[1] is not None:
                        row['outcome_differs'] = sorted(
                            (name, base[1].get(name), found.get(name))
                            for name in set(base[1]) | set(found) if base[1].get(name) != found.get(name))
                table.append(row)
    json.dump(table, open(os.path.join(os.path.dirname(__file__), 'cost_table.json'), 'w'), indent=1)
    for row in table:
        differs = row.get('outcome_differs', [])
        print(f"{row['module']:13} {row['round']:6} {row['arm']} pass {row['passed']:5} fail {row['failed']:3} "
              f"skip {row['skipped']:4} user {row['user']:8.1f} sys {row['system']:6.1f} cpu {row['cpu']:8.1f} "
              f"ratio {row.get('ratio', 1.0):5.2f} differs {len(differs)}")
        for item in differs[:10]:
            print('      ', item)


if __name__ == '__main__':
    main()
