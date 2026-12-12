"""SCRATCH (observe pilot): per module, the arms' CPU summed over the r* rounds (smoke and e* runs
excluded), and each arm's ratio to arm A as (sum of arm CPU) / (sum of arm-A CPU) over the
same rounds; the per-round ratio range beside it. Pooled row: the same sums over the four modules.
Reads the cost_table.json that cost_table.py writes."""
import json
import os
from collections import defaultdict

rows = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'cost_table.json')))
cpu = defaultdict(float)
ratios = defaultdict(list)
rounds = defaultdict(set)
for row in rows:
    if not row['round'].startswith('r'):
        continue
    cpu[row['module'], row['arm']] += row['cpu']
    rounds[row['module']].add(row['round'])
    if row['arm'] != 'A':
        ratios[row['module'], row['arm']].append(row['ratio'])
modules = sorted({module for module, _ in cpu})
print('module        rounds  A-cpu    B/A               C/A               D/A               C/B')
pooled = defaultdict(float)
for module in modules:
    a = cpu[module, 'A']
    parts = []
    for arm in 'BCD':
        r = ratios[module, arm]
        parts.append(f"{cpu[module, arm] / a:4.2f} ({min(r):.2f}-{max(r):.2f})")
    for arm in 'ABCD':
        pooled[arm] += cpu[module, arm]
    print(f"{module:13} {len(rounds[module])}      {a:7.1f}  " + '  '.join(parts)
          + f"  {cpu[module, 'C'] / cpu[module, 'B']:.2f}")
print(f"pooled (CPU-weighted, all modules and rounds): A {pooled['A']:.1f} s; "
      f"B/A {pooled['B'] / pooled['A']:.2f}; C/A {pooled['C'] / pooled['A']:.2f}; "
      f"D/A {pooled['D'] / pooled['A']:.2f}; C/B {pooled['C'] / pooled['B']:.2f}")
