# INPUTS seat: what does a test or gate step read, and how do we know

Labels: **M** measured, **D** derived, **J** judged. Host load 170-250, so wall times are unusable; I report CPU (user+sys of reaped children).

## 1. Methods

| Method | Granularity | Sees / misses | Overhead | Who has it | Miss is |
|---|---|---|---|---|---|
| Hand-declared list: `scripts/verify-pipeline-infra-tests.txt`, closure-manifest extras | artifact to member glob | Only what an author named; sound for inclusion, not skipping (its header) | 0. 734 active rows, 368 artifacts, 173 globs (M: awk) | reify; DF root-input list | silent |
| Computed from source: `skip_closures_guard.py` (tokens, code walk, imports, absent names) | infra member | Misses variables, git objects, binaries, directory sweeps, runtime `sys.path` (its docstring). | `closures()` over 20 rows: 2.4-4.9 s wall, 1.5 s CPU (M: 5 runs, `drive2.py`) | reify (20 rows); DF `keys.py::unit_input_paths` (module tier) | silent |
| Computed from source: crate graph (`affected-crates-lib.sh`, `reify_path_attribution.py::compile_closure`), `derive_fixture_coupling` (`git grep` of fixture names in `*.rs`) | crate / named fixture | Misses runtime sweeps, `workspace_root()`, cross-crate `include_str!`. At 5d2baf07809: 64 files with `include_str!("../../../..")`, 112 with `workspace_root()`, 38 with ls-files-style sweeps (M: `git grep`, my regexes) | `cargo metadata` | reify | silent |
| strace | any process tree, per run (per test needs one process per test) | File syscalls, execs, directory opens, absent probes, git store, children. Misses paths a run does not take | plain `-f`: CPU 1.7x to 4.9x over 5 infra members, 1.33x on one Rust test (M). `--seccomp-bpf`: 3.2x vs 4.9x on the worst member (M: `seccomp_cmp.py`). DF pilot: 1.26x, tracer CPU excluded (`tracing-pilot-result.md`) | reify: `skip_closure_trace.py`, audit-time only. DF: `strace -DD --seccomp-bpf` plus a shim, in production for the observed pass | silent; DF's lock marks a trace "final" (17 of 656 incomplete) |
| bpftrace / fanotify | host-wide | bpftrace prints "only supports running as the root user"; `perf_event_paranoid`=4, `unprivileged_bpf_disabled`=2 (M). fanotify not tested (J: needs privilege) | n/a | neither | n/a |
| LD_PRELOAD | process tree | Blind to static binaries and libc-internal calls. DF shim v1 missed paths in 173 of 655 tests (42.3% of time), v2 in 27 (2.6%) (DF pilot) | CPU 0.96x-1.00x (DF) | DF pilot only | silent |
| Language-level: DF pytest observer (`sys.monitoring` plus interception layer; coverage contexts) | per test | Misses C-level opens and children (needs strace); misses are not printed (OPERATIONS.md) | 1.03x / 1.16x observer, 2.42x recorder as built (DF A7.1). Observed passes: median 6.28 CPU-h (n=10) vs one plain pass 3.96 = 1.6x (D: `pass.json` sums, `data/orchestrator/verify-cache-observations/`) | DF. Reify has nothing for Rust (no llvm-cov, tarpaulin or grcov outside docs: M `git grep`) | silent |
| rustc dep-info (`.d`) | test binary | Compile inputs incl. `include_str!`. No runtime reads | 0 | in the build tree, unused | silent |
| Hash the built artifact | test binary / `target/release/reify` | Compile-time inputs exactly; no fixtures, git, env or host | needs the build, the cost to avoid. 5 of 8 binaries byte-identical across 188 commits where the crate's closure did not change; 3 differ, undiagnosed; 3 of 3 affected differ (M: `artifact_hash.py`) | cargo/sccache keys; no verdict key | silent |
| Sandbox: undeclared read fails | per test | `copy_verify_sandbox` (8 suites) builds a tree of declared files only. Unprivileged `bwrap --ro-bind` works here (M: write got EROFS). `canon_run.py` binds RW, reads unbounded; landlock bounds writes only | a copy/bind per run | reify (fixtures only) | loud on ENOENT; silent when a sweep sees fewer files and passes |

## 2. Input kinds a "files read" view misses

| Kind | Reify has it? Example |
|---|---|
| Directory listings, files not yet existing | Yes. `tracked_ri_parse_guard` lists every tracked `.ri`. `test_await_merge_landing.py` does `rglob("*.py")` over `scripts/`: 113 files and 6 dirs read, 106 files outside its closure (M). Python import finders list `scripts/`, `tests/infra` (J, consistent with the traces) |
| Git index/objects | Yes. The sweep ran `git ls-files` and read `.git/HEAD`, `index`, `objects`, `refs` (M: `rust_sweep`). The 5 infra members read no repo `.git` (M); E3/E4 records cover the rest |
| Executables, shared objects | Yes. `test_run_all_phase_log` ran 28 host binaries (`jq`, `flock`, `shuf`...); the Rust test mapped 109 `/opt/reify-deps/lib` paths (M). `target/release/reify-audit` (4 E1 members) |
| Environment | Yes. `hermetic_env` scrubs `GIT_*` and 15 ambient vars. 11-47 failed PATH-probe execs per member; `~/.claude/rm-guard/<hash>/rm`, a per-session shim, ran in every trace (M) |
| Host state, tool versions | Yes. `~/.gitconfig` read in 2 of 5 members and the sweep. 3986 distinct `/proc` paths in `phase_log`. `cargo nextest --version` (7 records; E2 36 of 64, E3 11, E4 10, E1 7: M). `/home/leo/src/reify` probed via OLDPWD (M) |
| Time, network, randomness | Yes. Loopback stubs (`stub_escalation_mcp.py`), `shuf` in `phase_log`, `load_tolerance_lib.sh` (M/J) |
| Output of an earlier step | Yes. `target/release/reify` from the gate's own prebuild (PRD §5.1.4); `gui/dist`. 28 un-rowed, un-audited members match `target/release|REIFY_BIN` (D: regex, unverified) |
| Child process reads | Yes. Every infra member runs python and git children. DF: 38% of test time starts children |

## 3. Real traces (infra: `skip_closure_trace.py` logic via `drive2.py`, clone of main 0183b68d219; member run directly, as the tool does)

| Member (vt median) | Row | CPU untraced / traced | Reads | Closure misses | Closure tracked files: read / never read |
|---|---|---|---|---|---|
| docs_truth_sweep (8.2 s) | yes + 1 extra | 14.3, 12.5 / 23.2 | 11 files, 2 dirs | 0 files; dirs `scripts`, `tests/infra` | 11 / 38 of 49 |
| review_readme (3.9 s) | yes + 1 extra | 6.0, 6.6 / 28.4 | 7 files, 1 dir | dir `tests/infra` | 7 / 367 of 374 |
| portable_mtime (0.05 s) | yes | 0.1, 0.1 / 0.3 | 3 files | none | 3 / 28 of 31 |
| await_merge_landing (14.4 s) | none, none | 5.3, 5.5 / 13.0 | 113 files, 6 dirs | 106 files, 6 dirs | 7 / 27 of 34 |
| run_all_phase_log (22.8 s, 3rd slowest of 220 such members; median 1.2 s) | none, none | 3.0, 3.0 / 13.7 | 22 files, 2 dirs | dirs `.`, `tests/infra` | 22 / 343 of 365 |

(M: all rows.) The two un-rowed members got a bare row in a scratch manifest. Over-declaration is mostly the runner's `IMPLICIT` closure, never read when the member runs alone. The tool would exit 1 for 2 of the 3 rowed members, on listings only; naming `tests/infra` in a row would defeat skipping. DF's A7.3 keys a listing by names and entry types, which the closure engine lacks.

**Rust** (`harness_syntax_grammar-3a74b17b3c6f14d9`, `--list` 177 tests; runs unprivileged at a read-only bwrap bind of a 5d2baf07809 checkout on CANON, `LD_LIBRARY_PATH=/opt/reify-deps/...`, `target/` not mounted; M):
- `affine_map_spec_example_parses`: 1 tracked file read. CPU 0.12 s untraced, 0.18 s traced.
- `every_swept_tracked_ri_parses_cleanly...`: 860 tracked files read, 733 outside the package's test-compile closure (23 crates, 2574 files), 85% (D). They sit in reify-cli fixtures (399), `examples` (272), reify-compiler (60), reify-eval (37), tree-sitter-reify (27), `tests`, `gui`, `designs`. It also reads `.git/index` and runs `git` and `python3`. CPU 1.10 s untraced, 1.46 s traced.
- Graph reach (D: Cargo.toml closure): reify-test-support reaches 25 of 48 crates, reify-core 38.

## 4. Granularity

| Level | Key | Computed by / when | Test itself changes | Evidence |
|---|---|---|---|---|
| Whole step | ids of declared roots plus toolchain | gate, plan time | own files inside roots | Lead's 1.1% to 2.5% hits; the 60% infra figure needs only `{scripts tests/infra hooks}`, unsound for sweeping members |
| Package / DF module | crate closure; DF subtree, deps, root blobs | cargo metadata; DF `keys.py` | in closure | Reify: sweep above. DF: 22 false skips in 684 gates; 0 stale in 404 log-mode would-replays (<=0.7% at 95%) |
| Infra member | ids of computed closure plus traced extras | `run_all.sh` via `--print-closures` | own file always in closure | 20 rowed = 253 of 3240 s of member medians (8%); 64 audited = 1940 s (60%) (D: `vt.jsonl`, 321 members) |
| Single test | DF: test file, conftests, executed functions, observed reads | audit lane, recorded | voids the recording (A4) | Recorder recorded 1 module, 1.5-4.7 h/run, switched off 12-07. Key holds 46.8-67.6% (DF figures, not re-derived) |

Least machinery for a sound key: **infra** the member level (built), only where reads are nameable. **Rust** the whole step: package keys are unsound for sweeping tests, per-test is DF's costly path.

## 5. Recommendation

Smallest measurement: a **shadow mode** in the skip engine that logs `would-skip` and still runs every member, plus a trace (`--seccomp-bpf`, 3-5x CPU, candidates only) of each candidate member. Trust a row only when (a) its trace has zero uncovered tracked files under a dir-names rule, and (b) at least 300 would-skips at differing trees agree with the verdict (D: rule of three, 3/300 = 1%; DF's 404 gives 0.7%). Rust stays at step level until a per-binary trace on one gate run shows what is read.

Notice drift: the background sweep never skips (PRD §4.3), so a skipped-green that the sweep reds is a counted false skip. Re-trace rowed members on each sweep and file on any uncovered read. Treat any E1-E4 pattern as unkeyable, as DF does with `repo_state`.

## Uncertain or not measured
- Wall-clock overhead (identical untraced runs: 73.5 s vs 38.7 s).
- Whether the `tests/infra`/`scripts` listings are import finders (consistent, not isolated).
- Rust binary-to-commit mapping assumed (built 08:49, commit 07:45). Compile vs run share of `debug_nextest` not measured. One binary, two tests. Ran at a bwrap bind, not through `canon_run.py`.
- The 3 differing binaries undiagnosed. The text census is regex hits. I count 64 AUDITED-NO-ROW lines, the lead 66.
- fanotify untested. DF figures are not re-derived.

## Paths
Under `/tmp/r7700/seats/inputs/`: scripts `{drive2.py,analyze_log.py,execs_ok.py,rust_trace.sh,rust_reads.py,seccomp_cmp.py,artifact_hash.py}`; traces `out/<member>/` and `out/rust_{affine,sweep}/` (strace.log, reads.txt, closure.txt); summaries `out/*.report.txt`; clones `clone`, `tree672`.
