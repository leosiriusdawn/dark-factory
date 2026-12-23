"""SCRATCH (observe pilot, Part 2): the owning first-party file of each refused
collection-time access in the existing trace data. Owner = innermost stack frame whose
function is '<module>' and whose file is inside the clone and outside .venv.
Writes owners.json: per module, one row per trace entry."""
import glob
import json
import os
import sys

TRACE = '<scratch>/trace'
ROOT = '<scratch>/clone/'
MODULES = ['client-feed', 'cockpit', 'dashboard', 'escalation', 'fused-memory', 'orchestrator',
           'sampler', 'scripts', 'shared', 'tests--scripts']


def first_party(path):
    return path.startswith(ROOT) and not path.startswith(ROOT + '.venv/')


def owner_of(stack):
    for filename, line, function in stack:
        if function == '<module>' and first_party(filename):
            return filename[len(ROOT):], line
    return None, None


def no_owner_reason(stack):
    """What made an access with no owning <module> frame: the outermost first-party frame,
    and whether the stack was cut at 60 frames."""
    fp = [f for f in stack if first_party(f[0]) and not f[0].endswith('df_verify_cache_plugin.py')]
    outer = fp[-1] if fp else None
    return {'truncated': len(stack) >= 60, 'outermost_first_party': outer,
            'outermost_frame': stack[-1] if stack else None}


out = {}
for module in MODULES:
    rows = []
    for path in sorted(glob.glob(f'{TRACE}/{module}/trace-*.json')):
        document = json.load(open(path))
        for entry in document['unkeyable']:
            if entry['when'] != 'collection':
                continue
            owner, line = owner_of(entry['stack'])
            row = {'reason': entry['reason'], 'count': entry['count'], 'owner': owner, 'owner_line': line,
                   'bucket': entry['bucket'], 'stack_len': len(entry['stack'])}
            if owner is None:
                row['no_owner'] = no_owner_reason(entry['stack'])
            rows.append(row)
    out[module] = rows
json.dump(out, open(os.path.join(os.path.dirname(__file__), 'owners.json'), 'w'), indent=1)
for module, rows in out.items():
    owners = {r['owner'] for r in rows if r['owner']}
    print(module, 'entries', len(rows), 'owned', sum(1 for r in rows if r['owner']),
          'unowned', sum(1 for r in rows if not r['owner']), 'owners', len(owners),
          'truncated', sum(1 for r in rows if r['stack_len'] >= 60))
