"""Stage 3: tables + results.json from population.json, pairs.json,
adjudication.json, timeline.json and runs.db (read-only)."""
import collections
import json
import math
import sqlite3
from pathlib import Path

LEAK = Path('<scratch>/leak')
RUNS = 'file:<main-checkout>/data/orchestrator/runs.db?mode=ro'
DESIGNS = ('D0', 'D0x', 'D3', 'D4', 'D2')
RECORDED = ('client-feed', 'cockpit', 'dashboard', 'escalation', 'fused-memory', 'orchestrator', 'sampler')
EFFECTIVE_START = '2026-11-26T11:23:46+00:00'


def wilson(k, n, z=1.96):
    if n == 0:
        return (None, None)
    p = k / n
    d = 1 + z * z / n
    c = (p + z * z / (2 * n)) / d
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return (max(0.0, c - h), min(1.0, c + h))


def main():
    P = json.load(open(LEAK / 'pairs.json'))
    pairs, red = P['pairs'], P['red_junits']
    adj = json.load(open(LEAK / 'adjudication.json'))
    win = P['meta']['window']
    # ---------------- population
    c = sqlite3.connect(RUNS, uri=True)
    mv = collections.Counter()
    mv_red_recorded = 0
    for ts, data in c.execute("select timestamp, data from events where event_type='merge_verify' and timestamp >= ? and timestamp <= ?", (EFFECTIVE_START, win[1])):
        d = json.loads(data)
        mv['total'] += 1
        if not d.get('passed'):
            mv['failed'] += 1
            if any(u['outcome'] == 'ran_red' and u['unit'] in {f'module:{m}:test' for m in RECORDED} for u in d.get('units') or []):
                mv_red_recorded += 1
    pop = {'window_requested': win, 'window_effective': [EFFECTIVE_START, win[1]],
           'merge_verify_events_in_window': mv['total'], 'merge_verify_failed': mv['failed'],
           'merge_verify_failed_with_red_recorded_module_test_unit': mv_red_recorded}
    by_role = collections.defaultdict(lambda: collections.Counter())
    seen_v = collections.defaultdict(set)
    for j in red:
        role = j['summary_role'] or j['role']
        vid = j.get('verify_id') or f"cancelled:{(j.get('cancel_info') or {}).get('event_id')}:{j['dir']}:{j['ts'][:13]}"
        by_role[role]['red_module_junits'] += 1
        seen_v[role].add((vid, j.get('usable') is True, j.get('unusable')))
    for role, vs in seen_v.items():
        verifies = {}
        for vid, ok, why in vs:
            verifies[vid] = (ok, why)
        by_role[role]['red_verifies'] = len(verifies)
        by_role[role]['usable_verifies'] = sum(1 for ok, _ in verifies.values() if ok)
        by_role[role]['unusable_verifies'] = sum(1 for ok, _ in verifies.values() if not ok)
        for ok, why in verifies.values():
            if not ok:
                by_role[role]['unusable: ' + why] += 1
    for p in pairs:
        role = 'merge' if p['role'] in ('merge', 'unmatched') else p['role']
        by_role[role]['pairs_total'] += 1
        by_role[role]['pairs_' + p['status']] += 1
    pop['by_role'] = {k: dict(v) for k, v in by_role.items()}
    pop['B_rules'] = P['meta']['B_rules']
    pop['merge_gate_base_equals_B'] = P['meta']['merge_gate_base_equals_B']
    pop['recovered_cancelled_merge_tips'] = sum(1 for j in red if j.get('recovered_tip'))
    pop['task_dispatch_base_on_main'] = sum(1 for j in red if j['role'] == 'task' and j.get('B_rule', '').startswith('dispatch base_sha'))
    # ---------------- per design
    J = [p for p in pairs if p['status'] == 'judged']
    out = {}
    for role in ('task', 'merge', 'pooled'):
        rows = [p for p in J if role == 'pooled' or p['role'] == role]
        out[role] = {}
        for d in DESIGNS:
            cand = [p for p in rows if not p['moved'][d]]
            after1 = [p for p in cand if not (p['F1a'] or p['F1b'])]
            after2 = [p for p in after1 if not p['F2']]
            after3 = [p for p in after2 if not p['F3']]
            verdicts = collections.Counter(adj.get(f"{p['verify_id']}|{p['nodeid']}", {}).get('verdict', 'unadjudicated') for p in cand)
            verdicts_surv = collections.Counter(adj.get(f"{p['verify_id']}|{p['nodeid']}", {}).get('verdict', 'unadjudicated') for p in after3)
            n, k = len(rows), verdicts['real_leak']
            lo, hi = wilson(k, n)
            out[role][d] = {'pairs_judged': n, 'key_moved': n - len(cand), 'key_moved_by_a_file_level_input': sum(1 for p in rows if p['moved_nodir'][d]),
                            'candidate_leaks': len(cand), 'after_F1': len(after1), 'after_F2': len(after2), 'after_F3': len(after3),
                            'adjudicated_all_candidates': dict(verdicts), 'adjudicated_survivors_of_F1_F3': dict(verdicts_surv),
                            'confirmed_real_leaks_per_1000': 1000 * k / n if n else None,
                            'wilson95_per_1000': [1000 * lo, 1000 * hi] if n else None}
    # filter effects over ALL judged pairs (not only candidates)
    filt = {'F1a': sum(1 for p in J if p['F1a']), 'F1b': sum(1 for p in J if p['F1b']), 'F2': sum(1 for p in J if p['F2']),
            'F3': sum(1 for p in J if p['F3']), 'none': sum(1 for p in J if not (p['F1a'] or p['F1b'] or p['F2'] or p['F3']))}
    clean = [p for p in J if not (p['F1a'] or p['F1b'] or p['F2'] or p['F3'])]
    clean_tests = collections.Counter(p['nodeid'] for p in clean)
    results = {'population': pop, 'designs': out, 'filter_hits_over_all_judged_pairs': filt,
               'unfiltered_judged_pairs': len(clean), 'unfiltered_distinct_verifies': len({p['verify_id'] for p in clean}),
               'runs_anyway_pairs': [{'verify_id': p['verify_id'], 'nodeid_or_name': p['name'], 'edited': p['why']} for p in pairs if p['status'] == 'runs_anyway'][:0],
               'runs_anyway_count': sum(1 for p in pairs if p['status'] == 'runs_anyway'),
               'not_in_shards': [{'verify_id': p['verify_id'], 'test': p['classname'] + '::' + p['name'], 'why': p['why']} for p in pairs if p['status'] == 'not_in_shards'],
               'adjudication': adj,
               'judged_pairs': [{k: p[k] for k in ('verify_id', 'role', 'module', 'task_id', 'ts', 'tip', 'B', 'nodeid', 'diff_files', 'moved', 'moved_nodir', 'moved_by', 'F1a', 'F1b', 'F2', 'F3')} for p in J]}
    (LEAK / 'results.json').write_text(json.dumps(results, indent=1, default=str))
    print(json.dumps({'population': pop, 'filters': filt, 'clean_pairs': len(clean), 'clean_verifies': results['unfiltered_distinct_verifies']}, indent=1))
    for role in out:
        print('==', role)
        for d in DESIGNS:
            r = out[role][d]
            print(f"  {d:4} judged={r['pairs_judged']:3} moved={r['key_moved']:3} moved_file={r['key_moved_by_a_file_level_input']:3} cand={r['candidate_leaks']:2} F1={r['after_F1']:2} F2={r['after_F2']:2} F3={r['after_F3']:2} adj={r['adjudicated_all_candidates']} surv={r['adjudicated_survivors_of_F1_F3']} rate={r['confirmed_real_leaks_per_1000']:.1f} ci={[round(x, 1) for x in r['wilson95_per_1000']]}")


if __name__ == '__main__':
    main()
