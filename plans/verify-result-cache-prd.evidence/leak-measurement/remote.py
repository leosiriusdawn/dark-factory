"""Stage 1b: red REMOTE (laptop) verifies archive no junit, only the pytest -q
log. Extract FAILED/ERROR node ids and their FAILURES blocks, resolve each to a
recorded module by a unique shard match, and attribute the verify (task: the
dispatch sidecar written with it; merge: the merge_verify event written with it).
Writes population_remote.json in population.json's junit-record shape."""
import glob
import json
import re
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

LOGS = Path('<main-checkout>/data/verify-logs')
RUNS = 'file:<main-checkout>/data/orchestrator/runs.db?mode=ro'
LEAK = Path('<scratch>/leak')
SHARDS = Path('<scratch>/lane-shards/record')
START, END = '20261126T112346', '20261206T190000'
FAILED = re.compile(r'^(FAILED|ERROR) (\S+?)(?: - .*)?$')
HEADER = re.compile(r'^_+ (.+?) _+$')


def stamp(s):
    return datetime.strptime(s, '%Y%m%dT%H%M%S_%f').replace(tzinfo=timezone.utc)


def shard_index():
    idx = {}
    for mdir in SHARDS.iterdir():
        for f in glob.glob(str(mdir / 'shard-*.json')):
            for t in json.load(open(f))['tests']:
                nid = t['nodeid']
                if nid.startswith(mdir.name + '/'):
                    idx.setdefault(nid[len(mdir.name) + 1:].split('::')[0], set()).add(mdir.name)
    return idx


def blocks(lines):
    out, cur, buf = {}, None, []
    for ln in lines:
        m = HEADER.match(ln)
        if m or ln.startswith('=' * 10):
            if cur is not None:
                out.setdefault(cur, '\n'.join(buf)[:4000])
            cur, buf = (re.sub(r'^ERROR at (?:setup|teardown) of ', '', m.group(1)) if m else None), []
            continue
        if cur is not None:
            buf.append(ln)
    return out


def to_junit_key(rel):
    parts = rel.split('::')
    return '.'.join([parts[0][:-3].replace('/', '.'), *parts[1:-1]]), parts[-1]


def main():
    idx = shard_index()
    c = sqlite3.connect(RUNS, uri=True)
    events = {}
    for eid, ts, tid, data in c.execute("select id, timestamp, task_id, data from events where event_type='merge_verify' and timestamp > '2026-11-25'"):
        d = json.loads(data)
        events.setdefault(tid, []).append((datetime.fromisoformat(ts), eid, d))
    gate = {}
    for (data,) in c.execute("select data from events where event_type='merge_gate_resolution' and timestamp > '2026-11-25'"):
        d = json.loads(data)
        if d.get('merge_sha'):
            gate[d['merge_sha']] = d.get('base_sha')
    recs, stats = [], {'remote_red_test_summaries': 0, 'unattributed': 0, 'tests_ambiguous_module': 0, 'tests_unrecorded_module': 0}
    for sf in sorted(glob.glob(str(LOGS / '*' / 'attempt-*.remote-laptop.summary-*.json'))):
        st = sf.split('summary-')[1][:15]
        if not (START <= st <= END):
            continue
        try:
            s = json.load(open(sf))
        except Exception:
            continue
        if s.get('category') not in ('test_failure', 'unknown_test_failure'):
            continue
        stats['remote_red_test_summaries'] += 1
        d = Path(sf).parent
        ts = stamp(sf.split('summary-')[1][:22])
        att = int(Path(sf).name.split('.')[0].split('-')[1])
        log = sf.replace('.remote-laptop.summary-', '.remote-laptop.test-').replace('.json', '.log')
        try:
            lines = open(log, errors='replace').read().splitlines()
        except OSError:
            continue
        base = {'dir': d.name, 'ts': ts.isoformat(), 'attempt': att, 'path': log, 'summary_role': s.get('role'), 'remote': True, 'task_id': d.name}
        if s.get('role') == 'task':
            disp = None
            for f in glob.glob(str(d / f'attempt-{att}.dispatch-*.json')):
                dts = stamp(f.split('dispatch-')[1][:22])
                if abs((dts - ts).total_seconds()) < 120:
                    disp = f
            if not disp:
                stats['unattributed'] += 1
                base.update(role='unmatched')
            else:
                dd = json.load(open(disp))
                base.update(role='task', tip=dd.get('tip_sha'), base_sha=dd.get('base_sha'), dispatch=disp, runner=dd.get('runner'),
                            verify_id=f'task-remote:{d.name}:{ts.isoformat()}')
        else:
            ev = next(((t, e, x) for t, e, x in events.get(d.name, ()) if abs((t - ts).total_seconds()) < 120 and x.get('runner') != 'local'), None)
            if not ev:
                stats['unattributed'] += 1
                base.update(role='unmatched')
            else:
                t, e, x = ev
                base.update(role='merge', tip=x.get('merge_sha'), verify_id=f'merge:{e}', event_id=e, chain_task_ids=x.get('chain_task_ids') or [d.name],
                            gate_base_sha=gate.get(x.get('merge_sha')), runner=x.get('runner'))
        blk = blocks(lines)
        per_mod = {}
        for ln in lines:
            m = FAILED.match(ln)
            if not m:
                continue
            rel = m.group(2)
            mods = idx.get(rel.split('::')[0], set())
            if len(mods) != 1:
                stats['tests_ambiguous_module' if mods else 'tests_unrecorded_module'] += 1
                continue
            mod = next(iter(mods))
            cls, name = to_junit_key(rel)
            leaf = rel.split('::')[-1]
            hdr = '.'.join(rel.split('::')[1:])
            text = blk.get(hdr) or blk.get(re.sub(r'@[\w.\-]+$', '', leaf)) or blk.get(re.sub(r'@[\w.\-]+$', '', hdr)) or ''
            per_mod.setdefault(mod, []).append((cls, name, 'failure' if m.group(1) == 'FAILED' else 'error', text))
        for mod, fails in per_mod.items():
            recs.append({**base, 'module': mod, 'fails': fails, 'testcases': None})
    (LEAK / 'population_remote.json').write_text(json.dumps({'junits': recs, 'stats': stats}, indent=0))
    print(stats, len(recs), file=sys.stderr)


if __name__ == '__main__':
    main()
