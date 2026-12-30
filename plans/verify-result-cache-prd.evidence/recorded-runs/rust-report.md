# Rust seat: why the nextest steps rarely skip

Labels: **M** measured, **D** derived, **J** judged.

**Rule for every hit rate (D).** The population is all 837 `merge_verify` events from 2026-11-24 to 12-24. Failed verifies are looked up but never seed. The rate is the share of a step's summed test-seconds whose key matched an earlier passed merge verify, averaged over merges. "Strict" counts only verifies that had finished before this one started. History is unlimited and shared across hosts.

**Times (M, `times.py`).** They come from two complete merge-role logs on verify-trial:
- Debug: 12-24, 36,010 tests, 18,727 test-s.
- Release and gui-feature: 12-20, 12,923 tests (4,169 test-s) and 1,457 tests (706 test-s).
- `reify-confirm.xml` in gen.672 holds only the gui-feature pass.

**Short answer.** The step is rarely skippable because it has one key, and 58 whole-repo reader binaries (6.7% of debug time) put docs and scripts into that key. Per binary, about half the test time is skippable. After that the limit is the real compiler/eval/ir layering, not the hub.

## 1. Hit rate by granularity (D)

| Key | Debug (strict) | Release (strict) |
|---|---|---|
| a. Whole step, whole tree | 0.8% | same |
| a. Code, examples, prd-gate, designs, scripts, docs, gui | 4.8% | same |
| a. Code, examples, prd-gate | 24.1% | same |
| b. Package, compile inputs | 54.4 (49.7) | 43.8 (38.4) |
| b. Package, plus outside reads | 41.8 (38.0) | 29.5 (25.0) |
| c. Binary, source | 56.3 (51.6) | 46.2 (40.7) |
| c. Binary, source plus reads | 54.1 (49.5) | 46.0 (40.5) |
| d. Built-binary estimate, plus reads | 57.1 (52.6) | 50.2 (44.8) |
| Bound: own package plus reads, no graph | 72.7 | 77.3 |

- The gui-feature step is 39.9% per package and 42.3% per binary, with reads.
- With the 12-20 debug times, row c with reads is 60.9%, because `eval_core` was then 49.7% of debug time (30.2% on 12-24).
- Merges split into two groups: p25/p50/p75 are 31/33/93% (row c with reads, debug).

**d. The retained pair** (188 commits apart; M, `cmpbin.py`, `pair.py`)
- Debug: 108 of 821 binaries are byte-identical (1.5% of time), 84 of them never rebuilt. Another 170 (1.6%) differ only in build-id, debug and symbol sections.
- Release: 72 of 392 are byte-identical (6.1% of time).
- (b) predicts no match, because `Cargo.lock` changed. Ignoring that, it predicts 85 debug binaries (1.5%).
- Of the 537 that differ in loaded content, 533 differ in `.text`. No git sha or timestamp is baked in; both builds use the same canonical path.
- Rebuilding unchanged source is not byte-stable in debug. `eval_core`, rebuilt from the same package source in `_lane-24`, matches in every loaded section but differs in `.debug_str`: rustc puts a per-session suffix in the `.dwo` names. A raw file hash would miss that 30% of test time, so hash loaded sections without the build-id.
- A pair this far apart shows what perturbs bytes, not a per-merge rate. Row d is therefore an estimate: own sources plus the workspace crates with symbols in the binary (`linked.py`). In both pairs, only one binary it called unchanged had different loaded content (see Verification).

**e. Per test.**
- The own-package bound leaves at most about 19 points above row c, and coverage would recover only part of that (J).
- The study rejected coverage selection on reify 3768 (cancelled), a zero-precision-loss ruling and a 2% ceiling. The ceiling no longer holds. The precision objection does: coverage misses data files and build scripts (J).

## 2. Run-time reads

Static scan plus dep-info, not a trace (M, `reads.py`, `includes.py`). It over-approximates literals and can miss paths built piecewise.

| Reads | Binaries | Debug time | Release time |
|---|---|---|---|
| Anything outside own package | 230 | 46.5% | 69.2% |
| `examples/` | 119 | 29.9% | 46.3% |
| `tests/prd-gate` | 36 | 18.7% | 32.2% |
| Whole repo or all crates | 58 | 6.7% | 0.1% |

Main whole-repo readers: `reify-cli::harness_cli` (3.3%; crates, gui, examples), `reify-audit` (`git ls-files` sweeps, orphan audit), the `reify-test-support` lib (crate-tree ratchets), `reify-compiler::harness_doc_chunks` and `harness_ctor_conformance_survey`, the `reify-build-utils` ratchets (manifests, crates, scripts), `reify-eval-source::sources_that_stop_compiling` (every tracked `.ri`) and `reify-spec-conformance`.

Removing one cause at a time (D, debug, package / binary; base 41.8 / 54.1):
- Whole-repo readers: 54.1 / 56.1
- Examples reads: 42.0 / 54.3
- Dependency graph: 49.5 / 72.7
- `Cargo.lock` and other workspace inputs: 43.9 / 57.3

So whole-repo readers cause the loss per package, and the graph causes it per binary.

**Soundness finding (M).** 56 binaries (21.3% of debug time) `include_str!` files outside their whole package closure, mostly `tests/prd-gate` and `examples`. A key built from package directories is wrong for them. Cargo's `.d` files list these includes.

## 3. The graph

- September's figure holds in shape, not in cost. Among the 493 of 650 passing merges that changed a package, the median closure is 83.8% of binaries but 67.5% of debug time (D), because `reify-eval-core` (30%) sits outside the hub.
- Best single edge of 279: `reify-test-support → reify-eval`, +0.8 points (package, compile inputs).
- Hub split by requested features: +1.0 (package), +0.8 (binary with reads). Hub removed entirely: +2.6 / +2.1.
- All dev-dependency edges cut: 64.7 (package), 63.2 (binary with reads). `reify-eval`'s own dev edges give +2.4 and `reify-compiler`'s +1.7.
- The split looks feasible: only `reify-compiler`, `reify-eval` and `reify-eval-fea-tests` ask for `eval-helpers`, already a cargo feature that the workspace build unifies for everyone. Only 1 of 29 `reify-kernel-gmsh` test binaries has `reify-eval` symbols. The yield is small.

## 4. Compile versus run

Passing merge gates, last 7 days, mean seconds (M, `phases.py`). Build includes test listing.

| Step | verify-trial build / run (n) | Workstation build / run (n) |
|---|---|---|
| Debug | 86 / 649 (106) | 570 / 2,323 (15) |
| Release, when run | 120 / 146 (80) | 719 / 444 (14) |
| Gui-feature | 35 / 14 (106) | 187 / 55 (15) |

- Averaged over all 106 verify-trial merges, execution is 773 s of a 1,344 s test leg (D). That is the ceiling for skipping execution.
- Total work sets the debug wall: 18,727 test-s over 32 threads is 585 s against 594 s measured. The longest test is 139 s.
- Release is nearer its longest test: 130 s of work, 118 s longest, 156 s wall.

## 5. What could shift it

Saving on verify-trial (D, `save.py`, `save2.py`): each of the 106 merges' `exec_secs` times its own strict hit share, floored by the longest remaining test. Per day is the total over 7 days. Rows overlap; do not add them. My order of preference (J) is 3, 1, 2, then 4 and 5 if a ruling allows them, then 7, 6, 8.

| Change | s/merge | h/day |
|---|---|---|
| 1. Per-binary key: source, dep-info, declared reads | 406 | 1.71 |
| 2. Row 1, also seeded by green task-lane passes | 481 | 2.02 |
| 3. `reify-eval-core::eval_core` alone (with task seeding) | 148 (175) | 0.62 (0.74) |
| 4. Not caching: move or sample the 192 `every_candidate_of_gate_shard_*` tests | ~145 | ~0.6 |
| 5. Not caching: release pass runs only the 53 tests debug does not | ~77 | ~0.3 |
| 6. Row 1 with all dev edges cut | 460 | 1.93 |
| 7. Built-binary key instead of source | 421 | 1.77 |
| 8. Row 1 plus hub split | 408 | 1.72 |
| For comparison: per-package key | 292 | 1.23 |

1. Main risk: an undeclared read. Needs a trace or sandbox to enforce the read set.
2. Same risk, plus matching toolchains across lanes. Same-host hits only: 461 s.
3. **Best first step (J).** One binary, a three-crate closure, and no outside reads found. It also runs `trybuild`, so the toolchain and `Cargo.lock` must be in the key.
4. These shards check the test shrinker and hold 22.4% of debug time. Moving them delays detection and needs a ruling, since the config marks them gate-resident. Overlaps row 3.
5. Debug and release inputs never agree, because the profile differs, so one pass cannot stand in for the other. This drops optimised-build coverage of 12,870 tests. The 53 tests sit in 22 of 372 binaries; compile saving not measured.
6. Large refactor.
7. Needs the finished build, so it saves no compile time.
8. Not worth doing for this.

- Isolating whole-repo readers in one package matters only for a per-package key.
- 15 of the 80 release steps that ran had no changed binary under row 1's key, so their build time could go too.

## Verification

- **Closure rule, 3 merges against `git diff --stat`:** all agree. `0276ae7a4683` (compiler and eval): 17 packages same, 26 different. `8eb39096e9d0` (scripts, docs, infra tests): all 45 same. `28287f996530` (audit baseline and gui grammar): only `reify-audit` differs. `reify-config` differs in the first through `reify-kernel-occt`'s optional `reify-mesh-morph` dependency, which my graph always counts.
- **Binaries:** `sha256sum` and `cmp` confirm 5 of 5 identical and 5 of 5 different.
- **One false match:** `tree-sitter-reify::spec_purpose_example_grammar` had the same package key but different bytes, because it embeds `docs/reify-language-spec.md`.
- **Graph parser:** agrees with `cargo metadata` except one optional `reify-gui` edge, which I count.

## Uncertain or not measured

- Read sets are static. No test was traced.
- Host state (`/opt/reify-deps`, environment, toolchain install) is outside every key here.
- One day's time weights are applied to the whole month.
- Not measured: row d's true per-merge rate, per-test selection, the history length these rates need, build time saved, workstation savings.

## Files

In `/tmp/r7700/seats/rust/`: `packages.csv`; replay `gitkeys.py`, `build_keys.py`, `full.py`, `causes.py`, `graph3.py`, `cutdev.py`; reads `reads.py`, `readset.py`, `includes.py`; binaries `cmpbin.py`, `cmpbin24.py`, `pair.py`, `whydiff.py`, `linked.py`, `built.py`; times and savings `times.py`, `phases.py`, `save.py`, `save2.py`; checks `hand.py`.
