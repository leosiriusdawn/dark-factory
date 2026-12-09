"""Verification checks for the simulation (read-only)."""
import asyncio
import json
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

sys.argv = [sys.argv[0]]
import simulate as sim
from orchestrator.verify_cache import recording
from orchestrator.verify_cache.keys import read_import_prints

REPO = sim.S / 'clone'
END = sim.G['end']


def git(*a):
    return subprocess.run(['git', '-C', str(REPO), *a], capture_output=True, text=True, check=True).stdout


# 1. D0 input lists for 5 escalation tests vs the real recording.py rules
shards, tests, _ = sim.load_tests('escalation')
picked = [tests[i] for i in (0, 500, 1200, 2400, 3600)]
by_node = {t['nodeid']: t for t in picked}
real = {}
for f in sorted((sim.SHARDS / 'escalation').glob('shard-*.json')):
    for obs in recording._shard_observations(json.loads(f.read_text()), f.name):
        if obs.nodeid in by_node:
            present = {p: 'x' * 40 for p in (*obs.pinned, *obs.covered)}
            env = SimpleNamespace(interpreter='i', uv_lock_blob='u')
            try:
                rec = recording._recording('escalation', obs, present, env, 'sha', datetime.now(UTC))
                real[obs.nodeid] = (set(rec.inputs.paths), set(rec.inputs.import_paths))
            except Exception as exc:  # fall back to the two lines of _recording
                pinned = obs.pinned
                keyed = {*pinned, *obs.covered, *obs.reads}
                real[obs.nodeid] = (keyed, set(obs.import_time) - keyed)
                print('fallback', type(exc).__name__, exc)
for t in picked:
    mine = sim.d0_inputs(t, shards[t['shard']])
    ok = mine[0] == real[t['nodeid']][0] and mine[1] == real[t['nodeid']][1]
    print('CHECK1', ok, t['nodeid'], 'oid', len(mine[0]), 'print', len(mine[1]))
t = picked[0]
sh = shards[t['shard']]
print('HAND test', t['nodeid'])
print('  pinned', sorted(t['pinned']))
print('  covered', sorted(t['covered']))
print('  own reads', sorted(t['reads']))
print('  session_reads count', len(sh['session_reads']), 'import_time count', len(sh['import_time']),
      'import_time minus oid', len(sh['import_time'] - t['own'] - sh['session_reads']))

# 2. three landings: changed paths, one test each, D0 and D2 verdicts
win = [r for r in sim.LANDINGS if r['ct'] > sim.WIN_START['7d']]
for r in (win[10], win[200], win[400]):
    names = git('diff-tree', '-r', '--name-only', '--no-commit-id', r['parent'], r['sha']).split()
    assert set(names) == r['files'], (r['sha'], set(names) ^ r['files'])
    t = picked[1]
    sh = shards[t['shard']]
    oid, prn = sim.d0_inputs(t, sh)
    dirs_moved = {a for p in names for a in sim.ancestors(p)}
    oid_hit = sorted(p for p in oid if p in names or p in dirs_moved)
    prn_hit = sorted(p for p in prn if p in r['P'])
    own_hit = sorted(p for p in t['own'] if p in names or p in dirs_moved)
    print('CHECK2', r['sha'][:10], 'changed', names[:12], '...' if len(names) > 12 else '')
    print('   test', t['nodeid'])
    print('   D0 replay', not (oid_hit or prn_hit), 'oid moved', oid_hit[:6], 'print moved', prn_hit[:6])
    print('   D2 replay', not own_hit, 'own moved', own_hit[:6])

# 3. import_print: real read_import_prints at two commits vs simulation's prints table
path = 'orchestrator/src/orchestrator/harness.py'
cands = [r for r in win if path in r['P']]
r = cands[0]
before = asyncio.run(read_import_prints(REPO, git('rev-parse', r['parent'] + '^{tree}').strip(), [path]))[path]
after = asyncio.run(read_import_prints(REPO, git('rev-parse', r['sha'] + '^{tree}').strip(), [path]))[path]
change = next(c for c in r['changes'] if c[5] == path)
print('CHECK3', path, r['sha'][:10], before == sim.PRINTS[change[2]], after == sim.PRINTS[change[3]], before != after)
body_only = [r for r in win if path in r['files'] and path not in r['P']]
print('   landings changing', path, len([r for r in win if path in r['files']]), 'of which print moved', len(cands), 'body-only', len(body_only))
print('uv.lock in window:', git('log', '--first-parent', '--format=%h %ci', f'--since=@{sim.WIN_START["7d"]}', END, '--', 'uv.lock'))
