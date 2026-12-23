"""SCRATCH (observe pilot, optional part): owners of collection-time refusals in the live
escalation run (-n 3, full-depth stacks), by the same rule as owners.py."""
import glob, json, sys
sys.path.insert(0, '<scratch>/observe/analysis')
from owners import owner_of, first_party
for path in sorted(glob.glob('<scratch>/observe/live/escalation-l1/trace-*.json')):
    d = json.load(open(path))
    rows = [e for e in d['unkeyable'] if e['when'] == 'collection']
    print(path.split('/')[-1], 'collection refusals', len(rows), 'max stack', max((len(e['stack']) for e in rows), default=0))
    for e in rows:
        owner, line = owner_of(e['stack'])
        fp = [f for f in e['stack'] if first_party(f[0]) and not f[0].endswith('df_verify_cache_plugin.py')]
        print('   ', e['reason'][:110], '| owner:', owner, line, '| stack', len(e['stack']),
              '| outermost first-party frame:', fp[-1] if fp else None)
