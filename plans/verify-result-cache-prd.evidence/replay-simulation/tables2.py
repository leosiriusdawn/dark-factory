import json
from pathlib import Path

R = json.load(open(Path(__file__).parent / 'results2.json'))
mods = [m for m in R if not m.startswith('_')]
OLD7 = ['escalation', 'cockpit', 'client-feed', 'dashboard', 'fused-memory', 'orchestrator', 'sampler']
pc = lambda x: '-' if x is None else f'{100 * x:.1f}'
D = ('D0', 'D0n', 'D3n', 'D4n', 'D2n')


def pooled(ms, unit, wn, d, v, key):
    n = sum(R[m]['tests_modelled'] for m in ms)
    T = sum(R[m]['junit_seconds_modelled'] for m in ms)
    get = (lambda m: R[m]['units'][unit][wn]['share_module_hit']) if d == 'module' else (lambda m: R[m]['units'][unit][wn]['designs'][d][v][key[0]])
    getT = (lambda m: R[m]['units'][unit][wn]['share_module_hit']) if d == 'module' else (lambda m: R[m]['units'][unit][wn]['designs'][d][v][key[1]])
    return sum(R[m]['tests_modelled'] * get(m) for m in ms) / n, sum(R[m]['junit_seconds_modelled'] * getT(m) for m in ms) / T


print('META', json.dumps(R['_meta']['landings']), 'modules', mods)
print('PINS', json.dumps(R['_meta']['junit_pins'], indent=0))
print('\nPER-MODULE (grouped unit) module | win | hit | design | U replay c/t | U avoided c/t | R replay c/t | R avoided c/t')
for m in mods:
    for wn in ('7d', '3.5d'):
        w = R[m]['units']['grouped'][wn]
        for d in D:
            u, r = w['designs'][d]['UPPER'], w['designs'][d]['REALISTIC']
            print(f"{m} | {wn} | {pc(w['share_module_hit'])} | {d} | {pc(u['mean'])}/{pc(u['mean_time_weighted'])} | {pc(u['avoided_count'])}/{pc(u['avoided_time'])} | {pc(r['mean'])}/{pc(r['mean_time_weighted'])} | {pc(r['avoided_count'])}/{pc(r['avoided_time'])}")
for label, ms in (('ALL', mods), ('OLD7', [m for m in OLD7 if m in mods])):
    print(f'\nPOOLED {label} executions avoided c/t: unit | win | design | UPPER | REALISTIC | STRICT 8/4/2')
    for unit in ('grouped', 'commit'):
        for wn in ('7d', '3.5d'):
            c, t = pooled(ms, unit, wn, 'module', None, None)
            print(f'{unit} | {wn} | module key | {pc(c)}/{pc(t)}')
            for d in ('D0', 'D0n', 'D3', 'D3n', 'D4', 'D4n', 'D2', 'D2n'):
                cells = []
                for v in ('UPPER', 'REALISTIC', 'STRICT_8h', 'STRICT_4h', 'STRICT_2h'):
                    if v in R[ms[0]]['units'][unit][wn]['designs'][d]:
                        c, t = pooled(ms, unit, wn, d, v, ('avoided_count', 'avoided_time'))
                        cells.append(f'{v} {pc(c)}/{pc(t)}')
                print(f'{unit} | {wn} | {d} | ' + ' | '.join(cells))
print('\nCEILING (grouped, 7d) module | tests | (a) count | (a) time | (b) replay c/t D0, D3n, D4n, D2n | all-seconds avoided D0, D3n, D4n, D2n')
for wn in ('7d', '3.5d'):
    for m in mods:
        r = R[m]
        cw = r['units']['grouped'][wn]['ceiling']
        print(f"{wn} | {m} | {r['tests_modelled']} | {pc(r['ceiling']['share_a_count'])} | {pc(r['ceiling']['share_a_time'])} | " + ' '.join(f"{d} {pc(cw[d]['b_replay_count'])}/{pc(cw[d]['b_replay_time'])}" for d in ('D0', 'D3n', 'D4n', 'D2n')) + ' | ' + ' '.join(f"{d} {pc(cw[d]['all_seconds_avoided'])}" for d in ('D0', 'D3n', 'D4n', 'D2n')))
    n = sum(R[m]['tests_modelled'] for m in mods)
    T = sum(R[m]['junit_seconds_modelled'] for m in mods)
    na = sum(R[m]['ceiling']['n_a'] for m in mods)
    Ta = sum(R[m]['junit_seconds_modelled'] * R[m]['ceiling']['share_a_time'] for m in mods)
    Tb = {m: R[m]['junit_seconds_modelled'] * (1 - R[m]['ceiling']['share_a_time']) for m in mods}
    nb = {m: R[m]['tests_modelled'] - R[m]['ceiling']['n_a'] for m in mods}
    line = []
    for d in ('D0', 'D3n', 'D4n', 'D2n'):
        bc = sum(nb[m] * R[m]['units']['grouped'][wn]['ceiling'][d]['b_replay_count'] for m in mods) / sum(nb.values())
        bt = sum(Tb[m] * R[m]['units']['grouped'][wn]['ceiling'][d]['b_replay_time'] for m in mods) / sum(Tb.values())
        av = sum(R[m]['junit_seconds_modelled'] * R[m]['units']['grouped'][wn]['ceiling'][d]['all_seconds_avoided'] for m in mods) / T
        line.append(f'{d}: (b) replay {pc(bc)}/{pc(bt)}, all-seconds avoided {pc(av)}')
    print(f'{wn} | POOLED | {n} | {pc(na / n)} | {pc(Ta / T)} | ' + ' ; '.join(line))
print('\nTOP FILES (grouped, 7d): module | file | seconds | tests | share (a) | D2n UPPER replay (time-weighted)')
for m in mods:
    for f in R[m]['units']['grouped']['7d']['top_files']:
        print(f"{m} | {f['file']} | {f['seconds']:.0f} | {f['tests']} | {pc(f['share_a'])} | {pc(f['d2n_upper_replay_time'])}")

print('\nMERGEVERIFY CUT (7d): pooled executions avoided c/t')
U = 'mergeverify'
for d in ('module', 'D0', 'D0n', 'D3n', 'D4n', 'D2n'):
    if d == 'module':
        c, t = pooled(mods, U, '7d', 'module', None, None)
        print(f'module key | {pc(c)}/{pc(t)}')
        continue
    cells = []
    for v in ('UPPER', 'REALISTIC'):
        c, t = pooled(mods, U, '7d', d, v, ('avoided_count', 'avoided_time'))
        cells.append(f'{v} {pc(c)}/{pc(t)}')
    print(f'{d} | ' + ' | '.join(cells))
print('MERGEVERIFY all-seconds avoided (UPPER, (a) never replays): module | D0 | D3n | D4n | D2n')
T = sum(R[m]['junit_seconds_modelled'] for m in mods)
for m in mods:
    cw = R[m]['units'][U]['7d']['ceiling']
    print(m + ' | ' + ' | '.join(pc(cw[d]['all_seconds_avoided']) for d in ('D0', 'D3n', 'D4n', 'D2n')))
print('POOLED | ' + ' | '.join(pc(sum(R[m]['junit_seconds_modelled'] * R[m]['units'][U]['7d']['ceiling'][d]['all_seconds_avoided'] for m in mods) / T) for d in ('D0', 'D3n', 'D4n', 'D2n')))
print('MERGEVERIFY per module: module | landings | hit | D0 U c/t R c/t | D4n | D2n')
for m in mods:
    w = R[m]['units'][U]['7d']
    print(f"{m} | {w['landings']} | {pc(w['share_module_hit'])} | " + ' | '.join(f"{d} U {pc(w['designs'][d]['UPPER']['mean'])}/{pc(w['designs'][d]['UPPER']['mean_time_weighted'])} R {pc(w['designs'][d]['REALISTIC']['mean'])}/{pc(w['designs'][d]['REALISTIC']['mean_time_weighted'])}" for d in ('D0', 'D4n', 'D2n')))

print('MERGEVERIFY ceiling pooled, (a) never replays: design | UPPER count/time | REALISTIC count/time')
n = sum(R[m]['tests_modelled'] for m in mods)
def pool(U, d, key, wt):
    if d == 'module':
        return sum(wt(m) * R[m]['units'][U]['7d']['share_module_hit'] for m in mods) / sum(wt(m) for m in mods)
    return sum(wt(m) * R[m]['units'][U]['7d']['ceiling'][d][key] for m in mods) / sum(wt(m) for m in mods)
cnt = lambda m: R[m]['tests_modelled']
sec = lambda m: R[m]['junit_seconds_modelled']
for U in ('mergeverify', 'grouped'):
    for d in ('module', 'D0', 'D0n', 'D3n', 'D4n', 'D2n'):
        print(f"{U} | {d} | U {pc(pool(U, d, 'all_tests_avoided', cnt))}/{pc(pool(U, d, 'all_seconds_avoided', sec))} | R {pc(pool(U, d, 'all_tests_avoided_realistic', cnt))}/{pc(pool(U, d, 'all_seconds_avoided_realistic', sec))}")
print('MERGEVERIFY ceiling per module (time): module | D0 U/R | D4n U/R | D2n U/R')
for m in mods:
    cw = R[m]['units']['mergeverify']['7d']['ceiling']
    print(m + ' | ' + ' | '.join(f"{d} {pc(cw[d]['all_seconds_avoided'])}/{pc(cw[d]['all_seconds_avoided_realistic'])}" for d in ('D0', 'D4n', 'D2n')))
