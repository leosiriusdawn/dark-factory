"""Stage 1: inventory archived junit reports in the window, attribute each to a
verify (role, tip sha, baseline), and extract failing testcases.

Read-only: verify-logs archive, runs.db (mode=ro). Writes $S/leak/population.json.
"""
import bisect
import gzip
import json
import re
import sqlite3
import sys
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path('<main-checkout>')
LOGS = ROOT / 'data' / 'verify-logs'
RUNS = 'file:<main-checkout>/data/orchestrator/runs.db?mode=ro'
OUT = Path('<scratch>/leak')
MODULES = ('client-feed', 'cockpit', 'dashboard', 'escalation', 'fused-memory', 'orchestrator', 'sampler')
WIN_START = datetime(2026, 11, 22, 19, 0, tzinfo=timezone.utc)
WIN_END = datetime(2026, 12, 6, 19, 0, tzinfo=timezone.utc)
NAME = re.compile(r'^attempt-(\d+)\.(?:(?P<mod>[\w\-]+)\.)?(?P<kind>junit|dispatch|plan|summary|remote-laptop\.summary)-(?P<ts>\d{8}T\d{6}_\d{6})Z(?P<rest>.*)$')


def stamp(s):
    return datetime.strptime(s, '%Y%m%dT%H%M%S_%f').replace(tzinfo=timezone.utc)


def iso(s):
    return datetime.fromisoformat(s)


def scan_dirs():
    """dir -> {'junit': [(ts, attempt, module, path)], 'dispatch': [...], 'plan': [...]}"""
    out = {}
    for d in LOGS.iterdir():
        if not d.is_dir():
            continue
        rec = {'junit': [], 'dispatch': [], 'plan': [], 'summary': []}
        for f in d.iterdir():
            m = NAME.match(f.name)
            if not m:
                continue
            kind, rest = m['kind'], m['rest']
            ts = stamp(m['ts'])
            if kind == 'junit':
                if rest != '.xml.gz':
                    continue
                rec['junit'].append((ts, int(m.group(1)), m['mod'], str(f)))
            elif kind == 'dispatch' and m['mod'] is None:
                rec['dispatch'].append((ts, int(m.group(1)), str(f)))
            elif kind == 'plan' and m['mod'] is None:
                rec['plan'].append((ts, int(m.group(1)), str(f)))
            elif kind == 'summary' and m['mod'] is not None and rest == '.json':
                rec['summary'].append((ts, int(m.group(1)), m['mod'], str(f)))
        for k in rec:
            rec[k].sort()
        if any(WIN_START - timedelta(hours=3) <= j[0] <= WIN_END for j in rec['junit']):
            out[d.name] = rec
    return out


def plan_role(path):
    try:
        runs = json.load(open(path)).get('runs', [])
    except Exception:
        return 'unreadable'
    text = ' '.join(r.get('reason', '') for r in runs)
    if 'merge role' in text or 'merge screen' in text:
        return 'merge'
    if 'task role' in text or 'file-scoped' in text:
        return 'task'
    return 'unknown'


def merge_events():
    c = sqlite3.connect(RUNS, uri=True)
    rows = []
    q = ("select id, timestamp, task_id, data from events where event_type='merge_verify' "
         "and timestamp > ? and timestamp < ?")
    for eid, ts, tid, data in c.execute(q, ((WIN_START - timedelta(days=1)).isoformat(), (WIN_END + timedelta(hours=3)).isoformat())):
        d = json.loads(data)
        end = iso(ts)
        start = end - timedelta(milliseconds=d.get('duration_ms') or 0)
        rows.append({'event_id': eid, 'ts': ts, 'start': start, 'end': end, 'task_id': tid, 'merge_sha': d.get('merge_sha'),
                     'passed': d.get('passed'), 'attempt': d.get('attempt'), 'runner': d.get('runner'),
                     'base_relation': d.get('base_relation'), 'chain_task_ids': d.get('chain_task_ids') or [tid],
                     'units': {u['unit']: u['outcome'] for u in d.get('units') or []}})
    gate = {}
    for eid, ts, tid, data in c.execute("select id, timestamp, task_id, data from events where event_type='merge_gate_resolution' and timestamp > ?", ((WIN_START - timedelta(days=1)).isoformat(),)):
        d = json.loads(data)
        if d.get('merge_sha'):
            gate[d['merge_sha']] = d.get('base_sha')
    for r in rows:
        r['gate_base_sha'] = gate.get(r['merge_sha'])
    voided = {}
    for eid, ts, tid, data in c.execute("select id, timestamp, task_id, data from events where event_type in ('verdict_voided','speculative_merge') and timestamp > ?", ((WIN_START - timedelta(days=1)).isoformat(),)):
        voided.setdefault(tid, []).append((iso(ts), json.loads(data), eid))
    cancelled = []
    for eid, ts, tid, data in c.execute("select id, timestamp, task_id, data from events where event_type='merge_verify_cancelled' and timestamp > ?", ((WIN_START - timedelta(days=1)).isoformat(),)):
        d = json.loads(data)
        end = iso(ts)
        start = end - timedelta(milliseconds=d.get('elapsed_ms') or 0)
        spec = [v for v in voided.get(tid, ()) if 'depth' in v[1] and abs((v[0] - start).total_seconds()) < 180]
        item = [v for v in voided.get(tid, ()) if v[1].get('item_commit') and start - timedelta(seconds=60) <= v[0] <= end + timedelta(minutes=10)]
        cancelled.append({'event_id': eid, 'task_id': tid, 'start': start, 'end': end, 'cause': d.get('cause'),
                          'spec_base': spec[0][1].get('base_sha') if spec else None,
                          'voided_items': [(v[1]['item_commit'], v[1].get('dead_link'), v[2]) for v in item]})
    return rows, cancelled


def failing_cases(path):
    """[(classname, name, kind, message_text)] for failure/error testcases, plus total testcase count."""
    root = ET.fromstring(gzip.open(path).read())
    fails, n = [], 0
    for tc in root.iter('testcase'):
        n += 1
        for child in tc:
            if child.tag in ('failure', 'error'):
                text = (child.get('message') or '') + '\n' + (child.text or '')
                fails.append((tc.get('classname') or '', tc.get('name') or '', child.tag, text[:4000]))
                break
    return fails, n


def main():
    dirs = scan_dirs()
    merges, cancelled = merge_events()
    by_task = {}
    for e in merges:
        for t in e['chain_task_ids']:
            by_task.setdefault(str(t), []).append(e)
    junits = []
    for dname, rec in dirs.items():
        plan_ts = [p[0] for p in rec['plan']]
        disp_ts = [d[0] for d in rec['dispatch']]
        for ts, att, mod, path in rec['junit']:
            if not (WIN_START <= ts <= WIN_END):
                continue
            j = {'dir': dname, 'ts': ts.isoformat(), 'attempt': att, 'module': mod, 'path': path}
            i = bisect.bisect_right(plan_ts, ts) - 1
            plan = rec['plan'][i] if i >= 0 else None
            j['plan_role'] = plan_role(plan[2]) if plan else 'no_plan'
            j['plan_ts'] = plan[0].isoformat() if plan else None
            next_plan = rec['plan'][i + 1][0] if i + 1 < len(rec['plan']) else None
            # task role: the dispatch sidecar written right after this verify
            k = bisect.bisect_left(disp_ts, ts)
            disp = None
            while k < len(rec['dispatch']):
                dts, datt, dpath = rec['dispatch'][k]
                if dts - ts > timedelta(hours=4) or (next_plan is not None and dts > next_plan):
                    break
                if datt == att:
                    disp = (dts, dpath)
                    break
                k += 1
            merge = None
            for e in by_task.get(dname, ()):
                if e['start'] - timedelta(seconds=90) <= ts <= e['end'] + timedelta(seconds=90):
                    merge = e
                    break
            canc = next((c for c in cancelled if c['task_id'] == dname and c['start'] - timedelta(seconds=90) <= ts <= c['end'] + timedelta(seconds=90)), None)
            summ = next((x for x in rec['summary'] if x[1] == att and x[2] == mod and timedelta(0) <= ts - x[0] <= timedelta(seconds=10)), None)
            role_s = None
            if summ:
                try:
                    role_s = json.load(open(summ[3])).get('role')
                except Exception:
                    role_s = 'unreadable'
            j['summary_role'] = role_s
            if role_s == 'merge':
                disp = None
            elif role_s == 'task':
                merge = None
            if disp and not merge:
                dd = json.load(open(disp[1]))
                j.update(role='task', tip=dd.get('tip_sha'), base_sha=dd.get('base_sha'), verify_id=f'task:{dname}:{disp[0].isoformat()}',
                         runner=dd.get('runner'), dispatch=disp[1], task_id=dname)
            elif merge and not disp:
                j.update(role='merge', tip=merge['merge_sha'], base_sha=None, verify_id=f"merge:{merge['event_id']}", runner=merge['runner'],
                         event_id=merge['event_id'], merge_passed=merge['passed'], merge_attempt=merge['attempt'],
                         base_relation=merge['base_relation'], chain_task_ids=merge['chain_task_ids'], task_id=dname,
                         gate_base_sha=merge['gate_base_sha'],
                         unit_outcome=merge['units'].get(f'module:{mod}:test'))
            elif merge and disp:
                j.update(role='ambiguous', task_id=dname)
            else:
                j.update(role='unmatched', task_id=dname, cancelled_merge=canc['event_id'] if canc else None,
                         cancel_info={k: (v.isoformat() if hasattr(v, 'isoformat') else v) for k, v in canc.items()} if canc else None)
            junits.append(j)
    # parse failures for module legs of interest
    for j in junits:
        if j['module'] not in MODULES:
            continue
        try:
            fails, n = failing_cases(j['path'])
        except Exception as exc:
            j['parse_error'] = repr(exc)
            continue
        j['testcases'] = n
        j['fails'] = fails
    (OUT / 'population.json').write_text(json.dumps({'window': [WIN_START.isoformat(), WIN_END.isoformat()], 'junits': junits}, indent=0))
    import collections
    c = collections.Counter((j['role'], j['plan_role'], j['module'] in MODULES, bool(j.get('fails'))) for j in junits)
    for k, v in sorted(c.items(), key=str):
        print(k, v, file=sys.stderr)


if __name__ == '__main__':
    main()
