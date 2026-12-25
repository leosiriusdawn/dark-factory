# Evidence for amendment A8 (reify milestone #7700, 2026-12-24/25)

Four reports from the investigation of why reify's tests are rarely skippable, and two probes made while
writing A8. The skeptic's report corrects the other three; read it with them. The reports name working files
under `/tmp/r7700/`, which are not kept.

- `infra-report.md`, `rust-report.md`, `inputs-report.md`, `skeptic-report.md`: the seats' reports, as returned.
- `trace_cost.py`: CPU of a test with and without `strace -f --seccomp-bpf -e trace=file,process`, one process
  per test, on test programs built at reify `84868dd1a16`. 25 random tests each of five programs:
  added CPU per test 25 ms (`harness_syntax_grammar`), 27 ms (`harness_units`), 46 ms (`harness_geometry`),
  40 ms (`eval_core`). The fifth program's figure (`harness_corpus_gates`) is unusable: one of its traced tests
  exited 127 at once where the untraced run took 30 s. Repeated six times traced, that test passed every time.
  The one exit 127 is unexplained. The host was loaded, so only CPU was compared.
- `unit_reads.py`: what a test observes. 55 tests of five programs: median 0 repository files, about 126 host
  files (6 for `eval_core`), about 60 absent paths, one exec, no connection; at most 14 repository files; five
  distinct sets of host files. In this run `harness_geometry` listed no tests, though it listed 243 an hour
  earlier: the host's OCCT was upgraded from 7.9 to 8.0.2 in between (reify task 12857), and a program built
  against 7.9 could no longer load.
- Cargo's planner (`cargo test --no-run --unit-graph`, nothing built) at the same commit. Programs planned under
  `--workspace` with targets narrowed were identical to the full plan's in 51 of 51 cases, comparing package,
  target, mode, profile, features and dependencies recursively. Under `-p` narrowing, 1 of 2 in one selection
  and 0 of 1 in another.

## How often a Rust test really fails

From verify-trial's step ledger, seven days to 2026-12-24 20:00 UTC, debug nextest steps whose report was read:
277 task-verify runs, of which 15 had a failing test, 16 failing tests in all; 112 merge-verify runs, none.
nextest stops at the first failure, so this can undercount.

## Would function-level records skip more? (2026-12-25)

Leo asked whether coverage or another measure could cache at a finer grain than a whole program. Measured on
pairs of builds of one test program found in warm lanes, 7 to 10 hours apart (so several merges apart, not one).
Functions are compared by their instructions, with addresses, crate hashes and LLVM suffixes removed.
**Changed constants are ignored, so every figure below flatters the idea.**

| Program | Functions changed | Tests that can reach none of them (static references) | Tests that entered none of them (measured) |
|---|---|---|---|
| `harness_units` (compiler) | 0.1% and 0.2% | 1 and 2 of 42 | 4 and 4 of 42 |
| `harness_modal` (evaluator) | 0.6% and 0.7% | 0 of 7 | 0 of 7 |
| `eval_core` | 38% and 36% | 0 of 1,225 and 0 of 1,248 | 0 of 37 sampled |

In the two middle columns each figure compares neighbouring builds. In the last, the oldest build is compared with
each of the two later ones.

Few functions change, but nearly every test runs the shared pipeline, and the changes are in it: 38 of 42
compiler tests entered `compile_entity`, which one pair changed. Static references are coarser still, because dispatch tables lead almost
everywhere. Limits: three programs, small samples, builds several merges apart, and some library functions
reported as changed that probably are not.

`entered_functions.c` records which functions a run enters, with a breakpoint at every function that is removed
when first hit. It needs no special build; on one test it entered 12,247 of 104,000 functions and added about 0.35 s of CPU.
`function_compare.py` and `function_level_yield.py` are the comparison.
