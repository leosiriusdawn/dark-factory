# Infra seat: why infra members rarely skip, and what would shorten the pool

**Short answer.** The members are less unskippable than the 1.1% whole-step rate suggests. With computed closures, 42% of member time would hit. But only 20 members (11% of time) are opted in, and most heavy members carry closures of about 1,850 paths, largely named rather than read. On verify-trial (vt), ordering and serial fixes save about as much as broad caching, with no cache risk.

Rules used throughout:
- Population: 837 merge verifies since 2026-11-24 (836 consecutive pairs), 304 members (292 pool, 12 serial; 6 host-exclusive excluded).
- Weights: each member's median time over green runs since 12-21 08:00 (46 on vt, 12 on the workstation), or an earlier median where it did not run.
- Closures are computed once, at 33b4aec90f6. (Merge, member) pairs where the member's own file did not exist are left out.

## 1. Hit rate per member

The tool accepted a manifest of bare rows, keeping the 20 real rows' extras (`all-bare.manifest`).

| DERIVED, time-weighted | vt | workstation |
|---|---|---|
| all | 42.3% | 44.6% |
| 20 rowed | 52.7% | 52.5% |
| the rest | 41.0% | 43.5% |
| all, green must have finished before this verify started | 36.8% | 39.2% |
| all, shipped rule (last green on the same host only) | 29.9% | 32.1% |

- Unweighted distribution: min 1.4, p25 33.7, median 57.6, p75 76.8, max 80.3%.
- Members at 20-40% hold 57% of vt time.
- **For the members without a row this is an upper bound**: a bare closure can be too small (section 3, spot-checks).

**Validation (MEASURED, `engine_check.py`):** replaying the shipped rule over vt's ledger matches the skips that happened in 1,000 of 1,000 rowed member-runs since 12-21 16:20. Since 12-12 it matches 79%; closures were hand-written for most of that window. Rowed members were skipped in 49% of member-runs since 12-12.

## 2. What breaks the hits

DERIVED, vt. Baseline is 41.4%: real sweeps are added to the E4 members' keys, and to E1's. Each row removes one class alone; a path counts as (a) only if the member's own walk does not also name it.

| Class removed | Gain, points | Sound to remove? |
|---|---|---|
| (a) runner's shared closure | +4.3 | Mostly, see below |
| (b) shared helpers and scripts | +1.3 | No |
| (c) reify_verify, verify pipeline | +1.5 | No |
| (d) sweeps of crates, docs, gui | +4.8 | No |
| (d) sweeps of scripts, tests, hooks | +1.9 | No |
| (f) individually named files, mostly crates and docs | **+17.8** | Not wholesale; many are never read |

- **(a)** The runner closure changed in 183 of 836 pairs. The top paths were `run-all-classification.manifest` (91), `Cargo.lock` (56), `dark-factory-orchestrator.yaml` (40) and `Cargo.toml` (29).
  - The last three enter every closure only because `skip_closures_guard.py` lists them as string constants (`FLOOR_FILES`) and its own source is walked. No other runner file names them (MEASURED, `hub.py`).
  - Dropping them is right for the runner, but re-trace the rows first: a member may rely on them by accident. The classification manifest could be keyed by the member's own row.
- **(f)** `scripts/reify_verify/selection.py` holds a table of test names. The walk treats each name as a call, enters those tests and collects their fixture strings. `crates/reify-ir/src/lib.rs` is in `test_verify_plan_cases.sh`'s closure because `test_affected_crates_lib.sh` passes it as an argument.
  - Cutting the edges from non-test files to test files, plus the runner bookkeeping, gives 51.9% (variant V4). Each cut needs trace evidence.
- **(e) Host inputs** are in no key. They bar the 36 E2 members, 32% of vt time, whose closures would otherwise hit 47%.

## 3. The audited members without a row

There are **64** records at HEAD, not 66 (MEASURED, grep).

| Reason | Members | vt time | Workstation time | Keyable? |
|---|---|---|---|---|
| E1 build outputs, cargo | 7 | 6% | 6% | Partly. The four reify-audit members sweep the tree. |
| E2 host tools, live machine | 36 | 32% | 27% | About 26 members (704 s) yes: key tool versions and capability probes. The 10 that scan `/proc` or adopt the jobserver (270 s) no; they need a fixture seam. |
| E3 live refs, untracked files | 11 | 20% | 21% | Not by keying `main`, which moves every merge. Pin the clone's `main` ref in the fixture, then 34% (45% with V4). |
| E4 tree sweeps | 10 | 10% | 12% | Fundamental. With their true path sets they hit 10%. |

The other 220 members (20% of vt time) are unaudited. 143 of them (369 of 611 s) contain a sweep or host-tool token (static regex, coarse). Of the 84 audited so far, 64 were refused.

## 4. Does skipping shorten the pool?

**Yes, by about 18 s if all 20 go, and host load hides it.** MEASURED on vt since 12-12, green runs:

| | 0 skipped (n=112) | 20 skipped (n=111) |
|---|---|---|
| Pool wall, median (IQR) | 192 s (160-263) | 204 s (147-267) |
| Time of the other members | 2,390 s | 2,739 s |
| Pool wall over (other members' time / 16) | 1.28 | 1.17 |

The skipping runs happened to be 15% more loaded; per unit of remaining work they were about 9% shorter.

What sets the wall (46 runs since 12-21):
- Width is 16. Members sum to about 3,000 s.
- The lower bound (work / 16) is about 190 s; the pool takes about 221 s. The longest member (146 s) is not the limit.
- `test_verify_sandbox_inventory.sh` (34 s) has no spawn weight, starts late and finished last in 110 of 110 green runs of the last 7 days.
- The serial phase is about 50 s, of which `test_verify_semaphore_e2e.sh` is 44 s.
- Retries average 0.3 s. No other step overlaps the pool.

**Simulator** (`sim.py`: 16 slots, manifest order, one spawner):
- With each run's own durations, pool error on vt is 0.1% mean absolute.
- With median durations scaled by the run's load, 5.2% mean absolute (p5 -14.5%, p95 +9.7%).
- On the workstation, 6.7%, with a -36% tail (11 runs).

Simulated vt pool plus serial wall, mean over the 46 runs:

| Skipped | Wall | Saved against nothing skipped |
|---|---|---|
| Nothing | 297 s | |
| 20 rowed, on their hits (today) | 284 s | 12 s |
| Plus the 220 unaudited, on their hits | 260 s | 36 s |
| **Every member, on its hits** | **202 s** | **95 s (32%)** |

The last row is an upper bound: some of those keys are unsound today.

## 5. What could shift it

DERIVED by simulation on vt, **saved against today** (284 s). Per day = per merge x 18 (MEASURED: 126 pool runs in 7 days). Member durations are assumed not to change.

| # | Change | s/merge | h/day | Risk | Depends on |
|---|---|---|---|---|---|
| 1 | Take `test_verify_semaphore_e2e.sh` out of the serial phase (pool it or split it) | 40 | 0.20 | No cache risk; flake risk, it is load-sensitive | Its shared-state reason for being serial |
| 2 | Spawn weights for every pool member of 10 s or more | 28 | 0.14 | None: order never changes a verdict | Data edit. One row for `test_verify_sandbox_inventory.sh` alone gives 21 |
| | **1 and 2 together** | **76** | **0.38** | | |
| 3 | Admit E2 members with tool-version keys, plus the unaudited, with V4 keys | 86 | 0.43 | High: 220 audits, a new host key, edge cuts | Only 43 more once 1 and 2 are done. Counts all 36 E2 members, so it overstates |
| 4 | Halve the six longest members | 25 | 0.12 | Coverage | Not scoped |
| 5 | Row all 220 unaudited members | 24 | 0.12 | High without traces | About 9 s if limited to the 77 with no flag |
| 6 | Runner bookkeeping out of the key, 20 rows only | 1.6 | 0.01 | Low | Worth it only with 3 or 5 |

- Items 1-3 together: about 119 s per merge, 0.60 h/day.
- Selecting members by diff needs the same closures and a green base; I would not expect it to beat the cache (JUDGED).
- Accepting any earlier green instead of the last green on the same host lifts all-member hits from 29.9% to at most 42.3%.

## Verification

- **Hits:** 96 random (member, consecutive merge pair) checks over 12 members against `git diff --quiet`: 96 agree.
- **Closures against strace:**
  - `test_warm_lane_ref_visibility.sh`: reads 5 tracked files; its closure has 1,843 paths. Hit rate 33.8% computed, 95.2% with the traced set plus the core runner files.
  - `test_amendment_rounds_default_restored.sh`: adequate; the only miss is a listing of the repo root.
  - `test_type_walker_adoption_ratchet.sh`: **too small**. It lists `crates/*` and reads `AGENTS.md`, neither covered.
  - `test_infra_adoption_ratchet.sh`: **too small**, about 4,600 uncovered reads across the tree.
  - `test_lock_charter_guard.sh`, `test_no_new_wallclock_upper_bounds.sh`: cut off at 200 s, inconclusive.
- **A defect in the closure rule:** glob tokens go to git as plain pathspecs. `crates/*/src` matches 0 files, and `crates/*/src/**/*.rs` matches 507 where `crates/*/src/*.rs` matches 1,511.

## Uncertain or not measured

- True closures of the 220 unaudited members.
- Whether fewer concurrent members make the others faster.
- How long `test_verify_semaphore_e2e.sh` takes inside the pool.
- Host tool versions over time; I assumed they are constant.
- The 24 h / 25-merge backstop is not in the hit rates.
- Workstation savings: 11 runs, too few to quote.

## Files

All in `/tmp/r7700/seats/infra/`: `members.csv`; `trees.py` (rerun first: its 640 MB `files.pkl` was deleted); `an.py`, `an2.py`, `v4.py` (hit rates); `hub.py`, `prov.py` (why a path is in a closure); `engine_check.py`; `timing.py`, `pool_facts.py`; `sim.py`, `lpt.py`, `scen.py` (simulation); `final.py` (spot-checks, table); `trace-*.txt`.
