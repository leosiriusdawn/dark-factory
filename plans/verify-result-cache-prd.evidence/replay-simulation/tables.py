import json
import sys
from pathlib import Path

R = json.load(open(Path(__file__).parent / 'results.json'))
mods = [m for m in R if not m.startswith('_')]
pc = lambda x: '-' if x is None else f'{100 * x:.1f}'

print('T1 replay per landing: module | win | design | variant | n | L | mean | median | >=90% | none | mean(time-wtd)')
for m in mods:
    r = R[m]
    for wn, w in r['windows'].items():
        for d, vs in w['designs'].items():
            for v, s in vs.items():
                print(f"{m} | {wn} | {d} | {v} | {r['tests_modelled']} | {s['landings']} | {pc(s['mean'])} | {pc(s['median'])} | {pc(s['share_ge90'])} | {pc(s['share_none'])} | {pc(s.get('mean_time_weighted'))}")
print()
print('T2 module level: module | win | modhit | design | variant | mean replay on miss | median on miss | executions avoided | avoided (time-wtd)')
for m in mods:
    for wn, w in R[m]['windows'].items():
        mo = w['module']
        for d in ('D0', 'D0x', 'D1', 'D3', 'D4', 'D2'):
            for v in ('UPPER', 'REALISTIC', 'STRICT_8h', 'STRICT_4h', 'STRICT_2h'):
                x = mo[d][v]
                print(f"{m} | {wn} | {pc(mo['share_module_hit'])} | {d} | {v} | {pc(x['mean_replay_on_module_miss'])} | {pc(x['median_replay_on_module_miss'])} | {pc(x['executions_avoided_share'])} | {pc(x['executions_avoided_share_time_weighted'])}")
print()
for m in mods:
    r = R[m]
    print('T3', m, [f"{x['path']} {x['key']}/{x['scope']} moves={x['moves']} tests={x['tests']}" for x in r['top_invalidation_mass_D0_7d']])
    print('T4', m, r['tests_modelled'], r['excluded'], r['sizes'], r['junit_source'], r['junit_matched'], r['module_dirs'])

import gzip, xml.etree.ElementTree as ET
print()
print('POOLED executions avoided (module hit = all tests avoided): window | design | variant | count-weighted | time-weighted(approx)')
tot = {}
for m in mods:
    tot[m] = sum(float(tc.get('time') or 0) for tc in ET.fromstring(gzip.open(R[m]['junit_source']).read()).iter('testcase'))
n = sum(R[m]['tests_modelled'] for m in mods)
T = sum(tot.values())
for wn in ('7d', '3.5d'):
    print(f"{wn} | module key alone | - | {pc(sum(R[m]['tests_modelled'] * R[m]['windows'][wn]['module']['share_module_hit'] for m in mods) / n)} | {pc(sum(tot[m] * R[m]['windows'][wn]['module']['share_module_hit'] for m in mods) / T)}")
    for d in ('D0', 'D0x', 'D3', 'D4', 'D2'):
        for v in ('UPPER', 'REALISTIC', 'STRICT_8h', 'STRICT_4h', 'STRICT_2h'):
            c = sum(R[m]['tests_modelled'] * R[m]['windows'][wn]['module'][d][v]['executions_avoided_share'] for m in mods) / n
            t = sum(tot[m] * R[m]['windows'][wn]['module'][d][v]['executions_avoided_share_time_weighted'] for m in mods) / T
            print(f'{wn} | {d} | {v} | {pc(c)} | {pc(t)}')
print('modules', mods, 'tests', n, 'junit seconds', {m: round(tot[m]) for m in mods})
