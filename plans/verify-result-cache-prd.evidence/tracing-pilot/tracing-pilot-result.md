# Tracing children: pilot result (2026-12-07)

Measurement seat for the per-test verify-cache redesign. Scratch only: a scratch clone at commit 77417b
(`<scratch>/clone`), new output under `<scratch>/tracing2/`.
Every test run under `nice -n 19`, at most 4 pytest processes, each test's working folder moved to its own
temp folder (`DF_PILOT_CHDIR=1`) in every arm, recording on (as in the first pilot). Host load average
during the runs: 170 to 240 on 32 cores, so wall-clock figures are not reported as cost.

Words used below:
- **arm**: one run of the same test sample under one condition. "Plain" = no wrapper; "strace" = every child
  the test starts runs under `strace -f`; "interposition" = every child runs with a preloaded C library
  (`LD_PRELOAD`) that logs file calls.
- **child tree**: the child a test starts and all of its descendants.
- **the sample**: the 656 tests of the `scripts` module that start a child process
  (`<tmp-scratch>/wanted-strace-scripts.txt`), the same sample as the first pilot.
- **test time**: each test's seconds in the plain arm's junit file (sample total 1,642.6 s).
- **class 2**: "files of the user or of another checkout" as the lead defined it (anything under a home
  directory, another git checkout, or an `/etc` entry outside the platform list).

## 1. In short

- Yes: tracing each child's process tree with **strace** is viable as the recorder's one mechanism for children. On the 656-test sample, 0 tests changed outcome and 2,663 of 2,664 children were wrapped.
- Cost: CPU 1.26 times plain recording, a lower bound because the tracer processes' own CPU is not counted.
- The first pilot's 17 failures were all faults of its wrapper; three changes remove all of them (Q1).
- **Interposition** (`LD_PRELOAD`): no measurable CPU, but only a cheaper partial mechanism. It is blind to static programs and to calls made inside the C library, gives no "record finished" signal, and broke 1 test.
- A complete record is detectable: the tracer holds a lock for its whole life. At most 19 of 656 tests (2.9%) fail that check.
- The deciding number is not cost but files of the user. Almost every child does PATH searches through home folders or reads `~/.gitconfig`.
- With those disqualifying (as ruled), 1 of 656 tests is recordable.
- Without them, 457 tests (69.7%) and 34.7% of test time would be; 456 tests have no other disqualifier.

Headline figures re-derived with a second, independent command before return, and matching: the CPU ratio
1.256 (`awk` over both `time.txt` files, `bc`); 0 outcome differences (each arm's pytest summary line and a count
of `<failure`/`<error` elements in each junit file: 0 and 0, 656 test cases each); 456 tests whose only
disqualifier is class 2 and 1 with none (`jq` over `runs/s656/strace/digest.json`, not using `analyze.py`).

## Q1. Why 17 tests failed only under the first pilot's wrapper

Population: the 17 test ids that failed or errored in the first pilot's strace arm and passed in its plain
arm (11 failed + 6 errors, as pytest counts them; one test, `test_check_detects_a_drifted_unit`, appears twice
in pytest's error list but is one test, counted once). One cause per test.

Evidence common to all 17: rerun alone, one process, they fail again under the first pilot's wrapper (11
failed, 6 errors: run `runs/q1-oldwrapper-alone`), pass alone with no wrapper (17 passed: `runs/q1a/plain`)
and pass alone under the new wrapper (17 passed: `runs/q1a/strace`). So none is noise of the loaded host
(class (c) = 0).

| # | Test | Class | Cause | Failure text under the first pilot's wrapper | The change that alone removes it |
|---|---|---|---|---|---|
| 1 | tests/scripts/test_cost_class_enforcement.py::TestHigherClasses::test_a_relative_toolchain_path_is_classified_in_the_popen_cwd | (a) | The wrapper rewrote the command in `Popen.__init__`, so the cost-class checker saw `strace` instead of `./pytest` | `Failed: DID NOT RAISE <class 'df_pytest_cost_class.CostClassViolation'>` | Wrap at the lowest spawn call (`subprocess._fork_exec`), after every in-process check has read the test's own arguments |
| 2 | tests/scripts/test_spawn_claude.py::test_no_emulator_found_yields_126 | (a) | `strace` called by bare name; the test gives its child a restricted PATH | `FileNotFoundError: [Errno 2] No such file or directory: 'strace'` | Call `/usr/bin/strace` by absolute path |
| 3 | tests/scripts/test_systemd_unit_environment.py::test_the_operations_recipe_runs_verbatim_and_reports_the_unit | (a) | same | same | same |
| 4 | scripts/tests/test_flag_marker_check_wrapper.py::test_check_wrapper_refuses_apply | (a) | same | same | same |
| 5 | scripts/tests/test_flag_marker_check_wrapper.py::test_wrapper_fails_loud_when_uv_cannot_be_resolved | (a) | same | same | same |
| 6 | scripts/tests/test_flag_marker_check_wrapper.py::test_wrapper_resolves_uv_from_home_local_bin_when_path_omits_it | (a) | same | same | same |
| 7 | scripts/tests/test_flag_marker_sweep_wrapper.py::test_wrapper_resolves_uv_after_sourcing_dotenv_so_env_can_supply_uv_bin | (a) | same | same | same |
| 8 | scripts/tests/test_memory_metadata_coverage_census_wrapper.py::test_wrapper_refuses_to_run_either_half_when_uv_cannot_be_resolved | (a) | same | same | same |
| 9 | scripts/tests/test_memory_metadata_coverage_census_wrapper.py::test_wrapper_resolves_uv_only_for_the_half_without_a_seam[COVERAGE_CENSUS_CMD-fake-census-expected_whos0] | (a) | same | same | same |
| 10 | tests/scripts/test_spawn_claude.py::test_sibling_mode_is_fire_and_forget | (a) | The tracer process inherited the test's stdout/stderr pipes and kept them open until the detached child exited, so `communicate()` waited for it | `sibling mode must return WITHOUT waiting for the child to finish -- the done-marker must not exist yet at the moment spawn-claude.sh returns` | Give the tracer process `/dev/null` as stdin/stdout/stderr (a 20-line preloaded shim on strace only, `stracefork/tracer_stdio.so`) |
| 11 | tests/scripts/test_spawn_claude.py::test_xterm_sibling_still_detaches_via_setsid | (a) | same | `the xterm sibling lane must still be fire-and-forget -- the done-marker must not exist yet ...` | same |
| 12 | scripts/tests/test_build_cache_store.py::TestStoreInstall::test_changed_credentials_restart_the_store[recreate] | (a) | same mechanism: the fake `systemctl` really starts the store's services, which keep running; the tracer held the setup's pipes open for them | `failed on setup with "subprocess.TimeoutExpired: Command '['strace', '-DDD', ... install_build_cache_store.sh']' timed out after 120.0 seconds"` | same |
| 13 | scripts/tests/test_build_cache_store.py::TestStoreInstall::test_store_round_trips_on_both_addresses | (a) | same | same | same |
| 14 | scripts/tests/test_build_cache_store.py::TestStoreInstall::test_a_drifted_unit_is_rewritten_and_restarts_only_what_it_runs[prune-service] | (a) | same | same | same |
| 15 | scripts/tests/test_build_cache_store.py::TestStoreInstall::test_unusable_credentials_never_restart_the_store[password-line-removed] | (a) | same | same | same |
| 16 | scripts/tests/test_build_cache_store.py::TestStoreInstall::test_unusable_credentials_never_restart_the_store[password-unsafe-characters] | (a) | same | same | same |
| 17 | scripts/tests/test_build_cache_store.py::TestStoreInstall::test_check_detects_a_drifted_unit | (a) | same | same | same |

Totals: (a) wrapper artifact 17 (8 strace-not-found, 1 command rewritten too early, 8 pipes held by the
tracer); (b) inherent to ptrace 0; (c) host noise 0.

Rows 10 to 17 were also touched by the other two changes, so the shim was isolated: under the new wrapper with
only the shim switched off (`DF_WRAP_NOSHIM=1`, run `runs/q1noshim`), all 8 fail again exactly as above
(2 failed, 6 errors at setup after 120 s); with it on, all 8 pass. A small probe shows the size of the effect:
a child that starts a detached grandchild sleeping 2 s returns to the test in 0.03 s plain, 3.83 s under
`strace -D` without the shim, 0.28 s with it (`probes/ff5.py`).

## Q2. The improved wrapper on the whole sample

Conditions identical across arms: same clone, same 656-test list, `pytest -n 3 --dist loadgroup`,
`DF_PILOT_CHDIR=1`, recording on, `subprocess._USE_POSIX_SPAWN` forced off in every arm (so every child goes
through the hooked call), arms run one after the other on the same loaded host.

| Arm | Outcomes (656 tests) | CPU user + sys, `/usr/bin/time` | Ratio to plain |
|---|---|---|---|
| plain | 655 passed, 1 skipped | 494.75 + 119.15 = 613.9 s | 1.000 |
| strace | 655 passed, 1 skipped | 526.65 + 244.59 = 771.2 s | 1.256 |
| interposition, shim v1 | 645 passed, 10 failed, 1 skipped | 486.79 + 127.11 = 613.9 s | 1.000 |
| interposition, shim v2 | 654 passed, 1 failed, 1 skipped | 474.88 + 112.21 = 587.1 s | 0.956 |

Counting rule for CPU: the whole pytest session including all its workers and every child process they
waited for (`/usr/bin/time` charges reaped descendants); the tracer processes of the strace arm are
re-parented away from pytest and are NOT reaped by it, so their own CPU is not in the 771.2 s (see "What I could
not measure"). The first pilot's ratio was 1.30 on the same basis.

**Outcome differences, strace arm against plain: 0 tests.** (Count of tests whose junit outcome differs; all
656.) No test of the sample needed a class (a), (b) or (c) explanation.

Interposition arms against plain. Shim v2 (the final form): 1 test passed → failed, the file-size-limit test
below, class (a). Shim v1, 10 tests passed → failed, by class:
- 1 test, class (a), an artifact of how my shim logs: `scripts/tests/test_audit_wiped_metadata_files.py::test_main_audits_an_event_log_whose_sort_spills_when_no_file_can_be_written`.
  The test runs its child with a zero file-size limit to prove it writes no file; my shim appends its log to a
  regular file, so the child is killed by SIGXFSZ (`Run unable to write files: returncode -25`). It fails
  again alone in both reruns. Logging through a pipe or socket (which the size limit does not cover) removes
  it; any recorder that writes a file from inside the traced process has this hazard.
- 9 tests, class (c), host load: four verify-host / laptop-lane installers that time out a child at 60 s, and
  five `restart-all-orchestrators.sh` tests that time out at 15 or 20 s. Rerun alone, twice per arm
  (`runs/ipalone1`, `runs/ipalone2`): plain 10 of 10 passed both times; interposition 8 of 10 and then 9 of 10,
  the only repeat being `test_audit_wiped...` above. One test,
  `scripts/tests/test_install_laptop_task_verify_lanes.py::TestApply::test_a_second_apply_changes_nothing`,
  failed alone once (60.6 s against its 60 s budget) and passed alone once (30 s); I count it as (c) but it is
  the least certain row. The same tests passed in the strace arm, slower than plain (for example 85 s against
  49 s for `test_a_dry_run_names_each_step_and_touches_nothing`).

Spawns and trace files, strace arm (all children started during a test's setup, call or teardown):
- 2,664 children started by 655 tests; 2,663 wrapped. The unwrapped one is a test that starts a program that
  does not exist (`test_file_escalation_survives_a_missing_uv`); the wrapper leaves such a spawn alone so that
  it fails exactly as unwrapped.
- Trace files: 2,661 present for 2,663 wrapped. 2 missing, and still missing at the end of the session: in
  both the test killed the child within milliseconds, before the tracer attached
  (`test_read_proc_state_reports_an_unreaped_zombie_as_exited`, `test_the_port_is_held_before_the_child_ever_listens`).
- Incomplete at the test's teardown (a process in the trace with no exit line yet): 17 traces in 17 tests; in 12
  of them the missing exit line was the root child's own. At session end plus 2 s: 0 incomplete.
- No spawn went through `os.system`, `os.posix_spawn`, `os.fork` or a direct `_posixsubprocess` call while a
  test ran (counted by wrapping those calls; 0 calls).

## Q3. What children read, in the cache's own terms

Population: the strace arm, the 656 sample tests; every path any child tree touched (opens, stats, access
checks, readlinks, execs, chdir, directory listings, writes), classified once per test per path.
Counted as a listing: an open with `O_DIRECTORY` or a `getdents64` call. Paths are made absolute from the
tracer's own record of each process's working folder.

Classes and how many tests touch each (count of tests; share of test time; a test is in every class it touches):

| Class | Keyable or ignorable? | Tests | Test time |
|---|---|---|---|
| platform files (lead's class 1; list below) | ignorable, like the interpreter | 652 | 100.0% |
| tracked directory, probed (stat) | keyable | 644 | 99.9% |
| class 2, path that does not exist | disqualifies (as ruled) | 642 | 99.9% |
| kernel pseudo-files (/proc, /sys, /dev) | ignorable | 639 | 99.7% |
| temp folder | ignorable | 639 | 99.4% |
| class 2, file that exists | disqualifies | 548 | 91.4% |
| tracked file | keyable | 445 | 84.3% |
| tracked directory, listed | keyable | 359 | 80.4% |
| folders above the checkout (`/`, `/home`, `~`, `~/.cache`), probed | ignorable (my call; see below) | 354 | 85.3% |
| this pilot's own plugin folders (on PYTHONPATH only because of the pilot) | ignorable | 337 | 60.0% |
| toolchain (the checkout's `.venv`, uv's Python under `~/.local/share/uv/python`) | ignorable | 267 | 55.0% |
| repository path that does not exist | keyable as absent | 232 | 66.5% |
| tool cache inside the checkout | ignorable | 223 | 60.5% |
| name-service cache socket (`/var/run/nscd/socket`) | disqualifies | 79 | 29.2% |
| loopback connection (127.0.0.0/8, ::1) | disqualifies | 70 | 34.3% |
| other Unix socket (X11 display 45 tests, system D-Bus 10, journal 2) | disqualifies | 57 | 35.4% |
| git's object store or refs under `.git` | disqualifies | 30 | 8.2% |
| `.git` itself, probed | ignorable | 29 | 8.1% |
| record incomplete at teardown | disqualifies | 18 | 2.0% |
| connection off the host | disqualifies | 7 | 17.6% |
| other untracked path inside the checkout | disqualifies | 3 | 1.2% |
| recorder's own output folder | ignorable | 3 | 1.2% |

Tests that tracing makes recordable, and the rest by first disqualifying class. Priority order:
record incomplete → child not wrapped → git store or refs → other untracked path in the checkout →
connection off the host → loopback connection → other Unix socket → name-service cache socket → class 2
(file that exists) → class 2 (path that does not exist). Count of tests, share of the 656; seconds, share of
1,642.6 s.

| First disqualifying class | Tests | | Test time | |
|---|---|---|---|---|
| nothing: recordable | 1 | 0.2% | 0.3 s | 0.0% |
| class 2, a file that exists | 385 | 58.7% | 507.9 s | 30.9% |
| class 2, only paths that do not exist | 71 | 10.8% | 61.0 s | 3.7% |
| loopback connection | 61 | 9.3% | 271.3 s | 16.5% |
| name-service cache socket | 48 | 7.3% | 117.4 s | 7.1% |
| other Unix socket | 33 | 5.0% | 228.6 s | 13.9% |
| git store or refs | 30 | 4.6% | 135.1 s | 8.2% |
| record incomplete | 18 | 2.7% | 32.1 s | 2.0% |
| connection off the host | 7 | 1.1% | 289.0 s | 17.6% |
| child not wrapped | 1 | 0.2% | 0.0 s | 0.0% |
| no wrapped child (spawns nothing during the test) | 1 | 0.2% | 0.0 s | 0.0% |

**Tests whose ONLY disqualifier is class 2: 456 (69.5% of tests), 568.9 s (34.6% of test time).** If class 2
did not disqualify, those plus the 1 would be recordable: 457 tests, 569.2 s (34.7%). Split of the 456:

| What their children touched in class 2 | Tests | Test time |
|---|---|---|
| only paths that do not exist | 71 | 61.0 s (3.7%) |
| only paths that do not exist, plus bash checking `$OLDPWD` (below) | 225 | 305.3 s (18.6%) |
| at least one class 2 file that exists and was read | 160 | 202.6 s (12.3%) |

Two things a reader must know about class 2 in this pilot:
- **`$OLDPWD` is an artifact of my launch.** Bash, at start-up, checks that the folder named in `$OLDPWD`
  exists. My shell's `OLDPWD` was the production checkout `<main-checkout>`, so 388 tests' children
  "touched the production checkout" by that one existence check. A verify launched by the orchestrator has
  its own `OLDPWD`; the recorder should drop `OLDPWD` from the children's environment or ignore that probe.
- **Paths that do not exist are mostly PATH searches.** A shell looking up `sleep` tries every PATH folder in
  order (`~/.local/share/vite-plus/bin`, `~/.local/bin`, `~/bin`, `~/Android/...`, `~/.local/npm-global/bin`,
  `/usr/local/cuda-12.6/bin`, `~/.cargo/bin`, ...). They depend on the PATH the verify inherits, not on the
  test. Python children also probe `~/.local/lib/python313.zip`-style paths while finding their prefix.

Class 2, top families of files that EXIST and were read (tests touching; test time; tests for which class 2 is
the only disqualifier). Each is a candidate fix task:

| Path family | Tests | Test time | Only-class-2 tests |
|---|---|---|---|
| `~/.gitconfig` (git's user config) | 220 | 575.7 s | 137 |
| `~/.config/git/ignore` (git's user ignore file) | 179 | 413.4 s | 112 |
| `~/.local`, `~/.local/share`, `~/.local/share/uv` probed as folders (resolving the interpreter's real path; the interpreter itself is in the toolchain class) | 45 | 382.9 s | 24 |
| `~/.local/bin/env` (sourced by a shell start-up file) | 15 | 177.4 s | 0 |
| `/run/systemd/system` (a child asks whether systemd is running) | 10 | 294.5 s | 0 |
| `~/.local/bin/uv`, `~/.local/share/vite-plus/...`, `~/.cache/vite-plus`, `~/.config/vite-plus` (the verify-host tests run the real `uv` and `node`) | 9 | 293.6 s | 0 |
| `/var/lib/dpkg/...` (`dpkg-query` in the verify-host tests) | 9 | 293.6 s | 0 |
| **`<main-checkout>/config/usage-accounts.yaml` (the production checkout)** | 7 | 27.6 s | 5 |
| `/etc/gnutls/config` | 7 | 39.2 s | 0 |
| **`<main-checkout>/dark-factory-orchestrator.yaml` (the production checkout)** | 2 | 3.0 s | 2 |

Also one test reads `~/src/reify` (another checkout), one `/run/user/...`.

Class 2, top families of paths that do NOT exist (same columns): `~/bin`, `~/.cargo`, `~/Android`,
`~/.local/npm-global/bin`, `~/.local/share/vite-plus` (each 409 tests, 1,262.9 s, 276 only-class-2; one PATH
search touches them all); `~/.local/bin/bash` (343, 1,105.0 s, 234); `~/lib`, `~/.local/share/lib`,
`~/.local/share/uv` subpaths, `/home/lib` (265, 901.5 s, 154; Python prefix search); `/etc/gitconfig` (223,
636.2 s, 139; git's system config, absent here: note that the lead's rule puts `/etc/gitconfig` in class 2);
`~/.config/git/config` (220, 575.7 s, 137); `/etc/selinux`, `/selinux` (204, 978.1 s, 101; a library probe).

Platform files (the lead's class 1): distinct top-level entries and how many tests touch each:
`/etc/ld.so.cache` 652, `/etc/ld.so.preload` 652 (a probe; absent here), `/lib` 652, `/usr/lib/locale` 641,
`/usr/bin` 555, `/usr/lib/x86_64-linux-gnu` 528, `/etc/localtime` 517, `/usr/share/locale` 462,
`/usr/local/bin` 414, `/usr/local/cuda-12.6` 409, `/usr/local/sbin` 409, `/usr/sbin` 409,
`/usr/share/locale-langpack` 371, `/usr/share/git-core` 200, `/usr/local/lib` 189, `/usr/lib/python3.12` 181,
`/usr/lib/python312.zip` 181, `/usr/lib/python3` 181, `/usr/lib` 181, `/usr/pyvenv.cfg` 181,
`/usr/lib/git-core` 158, `/etc/ssl` 114, `/etc/nsswitch.conf` 79, `/usr/lib/ssl` 65, `/etc/passwd` 55,
`/usr/share/zoneinfo` 51, `/etc/hosts` 30, `/etc/resolv.conf` 30, `/etc/host.conf` 30, `/usr/lib/libnuma.so` 27,
`/usr/lib/glibc-hwcaps` 27, `/etc/group` 25, `/bin` 24, `/usr/local/etc` 8, `/etc/mime.types` 8,
`/etc/gai.conf` 7, `/usr/local/share` 6, `/usr/share/mime` 6, `/usr` 3, `/etc` 2, `/etc/os-release` 2,
`/lib64` 2, `/usr/share` 2, `/etc/terminfo` 1, `/usr/share/terminfo` 1, `/usr/local` 1, `/usr/local/games` 1,
`/usr/games` 1, `/sbin` 1.
Unsure: everything under `/usr/local` (tools installed on this host by hand, such as CUDA, not by the system:
I put it in class 1 because the lead's list says `/usr`, but it behaves like class 2); `/etc/passwd` and
`/etc/group` (they carry the user's home and shell); `/etc/ld.so.preload` (absent here; if present it would
change what every child loads). Not in the lead's list and therefore class 2 although they behave like
platform files: `/etc/selinux`, `/etc/gnutls`, `/etc/gitattributes`, `/etc/gitconfig`, `/run/systemd/system`.
"Folders above the checkout" (`/`, `/home`, `~`, `~/.cache`, `<scratch>`,
probed only) are my own ignorable class: path resolution passes through them; I did not count them as class 2.

Network detail (tests touching): `/var/run/nscd/socket` 79 (the C library asks the name-service cache when
a child looks up a user or host name); 127.0.0.1 on various ports 69 (mostly tests' own fake servers, for
example the review-all fake store); the X11 display socket 45 (`spawn_claude` tests probing the window
manager); system D-Bus 10; 127.0.0.53 port 53 (local DNS) 7; Cloudflare addresses 104.16.212.131 /
104.16.213.131 and their IPv6 forms 7 (the verify-host tests' real `node`/`npm` reaching a registry).

Git's store or refs (30 tests): `git` run on the repository itself (`ls-files`, `rev-parse`, `grep`), reading
`.git/HEAD`, `.git/config`, `.git/index`, `.git/info/attributes`, objects.

Tracked files per test (tests with a wrapped child, n = 655): 210 read none, median 2, 90th percentile 26,
99th percentile 118, maximum 5,687; 28 tests read more than 50. Those 28:
- `tests/scripts/test_hook_module_checks.py::test_every_real_screen_unit_collects_its_node_ids`: 5,687, runs
  pytest's collection over the real tree;
- `scripts/tests/test_audit_manifest_descriptor_drift_measured_corpus.py::test_identifier_anchor_names_a_definition_inside_its_certified_suite[...]`: 1,973, and
  `scripts/tests/test_lms_marker_contract.py::test_the_delivered_check_grep_finds_exactly_this_tasks_files`: 759, both a `git grep` over the repository;
- 10 verify-host tests (`test_install_laptop_task_verify_lanes`, `test_provision_verify_host`,
  `test_check_verify_host`, `test_verify_host_contract`): 116 to 120 each, a Python child importing repository
  packages;
- 7 timer-installer tests (`test_install_trickle_timer`, `test_install_trickle_health_timer`,
  `test_install_transcript_check_timer`): 77 each, the same;
- 6 `test_hook_module_checks` tests (54 to 91) and 2 `test_audit_manifest_descriptor_drift_report_cli` tests (53).

No child wrote inside the checkout (other than the recorder's own folder, tool caches and the venv): 0 tests.

## Q4. Library interposition

Built: my own minimal shim, `interpose/dfip.c` (gcc 13.3; `fsatrace` was not built). It hooks the C library's
open, stat, access, readlink, realpath, opendir/scandir, chdir/fchdir, exec, posix_spawn, fork and connect
calls and appends one line per call to a per-child log. Run as a third arm on the whole sample (all 656 tests,
not a subsample), twice: shim v1, then shim v2, which adds the hooks v1 lacked (below).

Counting rule: for each test present in both arms (655), the set of repository paths its child trees touched
(classes tracked file, repository path that does not exist, tracked directory listed or probed, `.git` and its
store, other untracked path in the checkout); a path counts as missed when the strace arm has it for that test
and the interposition arm does not. Count of tests, and test time from the plain arm.

| | Shim v1 | Shim v2 |
|---|---|---|
| Outcomes differing from plain | 10 (1 class (a), 9 class (c); Q2) | 1 (class (a)) |
| CPU ratio to plain (user + sys) | 1.000 | 0.956 |
| Tests where strace saw a repository path interposition did not | 173 (694.1 s, 42.3%) | 27 (42.6 s, 2.6%) |
| ... of which a tracked file | 156 (679.2 s, 41.4%) | 3 (6.7 s, 0.4%) |

Both CPU ratios are within run-to-run noise of 1.0: interposition's cost is not measurable here.

Why v1 missed so much: the uv-installed Python (python-build-standalone) is linked against the C library's
pre-2.33 names for stat (`__xstat`, `__xstat64`, `__lxstat64`, `__fxstatat64`); v1 hooked only the modern
names, so every stat by a Python child was invisible (12,709 path misses were Python `stat`). v2 adds those, plus
`__realpath_chk` and `fdopendir`. This is the general weakness: an interposer must cover every C library entry
point every program on the host was linked against, and it gets no error when it misses one.

What v2 still misses, per test (27 tests):
- 22 tests: `readlink` of the checkout root (and of `tests/`, `scripts/` in 4 of them) by a Python child. These
  are made inside the C library's `realpath` while Python resolves its own interpreter path; a call inside the
  library does not go through the hook. They are probes of directories, not reads of files.
- 1 test: `scripts/tests/test_audit_wiped_metadata_files.py::test_main_audits_an_event_log_whose_sort_spills_when_no_file_can_be_written`,
  8 tracked files: the child run under a zero file-size limit was killed when the shim wrote its log (Q2), so its
  record is cut short.
- 2 tests (`test_review_all_program_apply_return.py::test_b16_an_investigate_return_applies_as_one_minted_ruling`,
  `test_review_all_program_watch_sessions.py::test_a_hand_back_is_final_iff_its_outcome_is_terminal_and_its_record_exited[in-progress-exited]`),
  2 tracked files each (`skills/review-all/scripts/program/fixture/fake_store.py`, `.../store.json`): the
  fixture's fake store server is started by whichever test first needs it, which differed between the two runs'
  scheduling. Not a coverage gap of either mechanism; an attribution difference.
- 1 test (`test_repaired_delivered_check_descriptors.py::test_quality_boundary_gate_follows_the_test_file_not_the_prose[prose-only]`):
  started 6 children in the strace run and 4 in the interposition run (`git` on the repository); the test's
  own work differed between runs.
- 2 tests (`test_mock_fspath_dir_isolation.py::...[Mock-]`, `[ThreadingMock-]`): the path is named after a Python
  object id (`<Mock id='128880220853584'>`) and so differs every run.
In the other direction, interposition saw repository paths strace did not in 4 tests (2 with a tracked file),
all from the same attribution and run-to-run causes.

Causes looked for and not seen in this sample: a child whose environment drops `LD_PRELOAD` (0 execs with the
shim missing from the new environment); a program making file calls by direct system call (none attributable).
Statically linked programs run by children: `~/bin/rclone` (a Go program, 7 children, the build-cache
store tests) and `/lib64/ld-linux-x86-64.so.2` run directly (2 children); interposition sees nothing a static
program does. In this sample rclone read only temp files, so no repository read was lost to it.

Verdict: interposition is a cheaper partial mechanism, not the mechanism.
- It is not complete by construction: static programs, C library internal calls and any entry point the shim
  forgets are invisible, and nothing reports the gap (v1's 156-test hole produced no error).
- It gives no completeness signal: the shim cannot tell "this child tree is finished" (no exit record survives
  a kill; a detached grandchild keeps writing after the test). strace writes every process's exit and the
  tracer-lifetime lock (Q5) says when the record is final.
- It writes from inside the traced process, so it inherits the child's resource limits, file descriptor table
  and environment (one extra descriptor, `LD_PRELOAD` visible; one test broken).
- Its advantages are real: no measurable CPU, no ptrace (setuid and self-tracing children work).
If CPU ever mattered more than completeness, interposition could serve as a first pass with strace for
children it cannot vouch for; I did not measure that combination.

## Q5. Completeness

From the strace arm (2,663 wrapped children, 656 tests):
- A trace file never written: 2 children (2 tests), both killed by the test before the tracer attached.
- A child tree still running, or its exit not yet in the trace, at the test's teardown: 17 children in 17
  tests (12 of them the root child's own exit line). All complete by session end plus 2 s.
- Together, 19 tests (2.9% of tests, 2.0% of test time) would fail a check made at teardown with no wait.
- `strace -f` does not delay or hang the test when a grandchild is daemonised, once the tracer holds
  `/dev/null` instead of the test's pipes: the test regains control as plain (Q1 rows 10 to 17; probe: 0.28 s
  against 0.03 s plain and 3.83 s without the shim). The tracer itself keeps running, tracing the daemon,
  until the daemon exits; nothing in the test waits for it.

The wait. Right after the test's `wait()` returns, the trace can still lack the root's exit line, because the
tracer writes it after the kernel has already told the parent. To measure the wait I made the tracer hold an
exclusive lock (`flock` on `<trace>.lock`) for its whole life, taken in the tracer process by the same strace-
only shim (`stracefork/tracer_stdio2.so`). When the test side can take that lock, the tracer has exited and the
trace file is final. Rerun of the 19 tests above, alone, polling every 5 ms from teardown for up to 5 s
(run `runs/q5lock`, 52 wrapped children):
- final at teardown with no wait: 46 children (11 tests);
- final after a wait: 1 child, after 311.5 ms (`test_a_final_dependency_absent_from_the_store_is_foreign`);
  this is the only wait above 0 ms observed;
- not final after 5 s: 6 children in 6 tests: the 2 never-started traces; 2 fake store servers that a
  fixture starts in one test's setup and stops later with SIGTERM
  (`test_action_ids_stay_dense_across_returns`, `test_a_session_added_after_the_watchers_read_survives_its_update`);
  1 deliberately leaked grandchild (`test_the_drain_stays_bounded_when_the_group_kill_does_not_land[killpg_raises]`);
  1 detached child (`test_xterm_sibling_still_detaches_via_setsid`);
- 1 test spawned nothing wrapped (a program that does not exist).
Which tests are incomplete at teardown depends on timing: the same 19 tests gave 7 incomplete children at
teardown in the rerun against 19 in the sample. In that rerun `test_sibling_mode_is_fire_and_forget` failed
once (its detached child finished before the script returned, 38 s for a test that normally takes about 4 s);
rerun alone it passed 2 of 2 under the lock wrapper and 2 of 2 plain (`runs/sib1`, `runs/sib2`), so I count that
failure as host load, not the lock.

Proposed check at test teardown: for each child the test started, wait for the tracer's lock with a bound
(1 s is three times the longest wait observed; I measured only to 5 s); the child's record is complete when the
lock is taken, the trace file exists, and every process in it has an exit line. Otherwise the test is
refused for that run, named "child outlived its test" or "child record missing". Share of the sample that
would fail it: between 6 tests (0.9%; the rerun with the wait) and 19 tests (2.9%; the sample with no wait),
2.0% of test time at most. A child started by a fixture that serves several tests (the fake store) fails it for
the test whose setup started it; attributing such a child to the fixture rather than the first test is a
design question for the lead.

The lock costs nothing measurable and needs no ptrace knowledge; it relies on the tracer being the only
process holding the lock file, which holds because strace never forks after it starts tracing.

## Q6. Transparency to the test

Probes: `probes/q6/test_transparency.py`, run as a pytest file in each arm (results in
`probes/q6/out-{plain,strace,interpose}/q6.jsonl`; the strace arm with the lock in `out-strace-lock`).

Unchanged under the strace wrapper (same as plain): the child's exit status (7 → 7) and death by signal
(-15); `FileNotFoundError` and `PermissionError` for a missing or non-executable program; a relative `./true`
resolved in the given `cwd`; SIGTERM sent to `Popen.pid` reaches the program itself (its `comm` is `sleep`,
return code -15 in 0.003 s); `os.killpg` on a child started in a new session (-9); `subprocess.run(timeout=1)`
kills the child in 1.004 s; stdin to stdout and stderr byte-for-byte; the child's open file descriptors
(0, 1, 2 and its own); the child's parent pid (the test process), process group and session, under default,
`start_new_session=True` and `process_group=0`; `argv[0]` (`sh` stays `sh`, via `--argv0`); `/proc/self/exe`;
an `LD_PRELOAD` the test itself sets is passed through unchanged; a detached grandchild does not delay the
return (0.075 s against 0.006 s plain).

What a test or child can observe that differs, under strace:
- `/proc/self/status` shows a non-zero `TracerPid` in the child.
- A child that uses ptrace itself fails: `strace` inside reports `PTRACE_TRACEME: Operation not permitted`
  (exit 1). Inherent.
- A setuid child does not gain privilege: `sudo -n -l` fails with `The "no new privileges" flag is set`
  (exit 1). The flag comes from `--seccomp-bpf`; without that option ptrace still drops setuid. Inherent. No
  test in the sample hit either.
- The tracer process is a separate process outside the test's process group and session (`-DD`); a test
  that lists all processes, or all processes of the user, sees it.
- The trace is written after the child's exit becomes visible to the parent (Q5).

Under interposition: `LD_PRELOAD` in the child's environment now names the shim (prefixed to any value the
test set); the child has one extra open file descriptor (the log: Python child sees `[0, 1, 2, 3, 4]` against
`[0, 1, 2, 3]`); a child under a file-size limit is killed when the shim writes its log (Q2). No ptrace, so the
ptrace and setuid probes behave as plain.

## The wrapper as measured

This is evidence for reproduction, not code to copy. Full source: `tracing2/plug/tracewrap.py` (pytest
plugin, loaded with `-p tracewrap`), `tracing2/stracefork/tracer_stdio.c` and `tracer_stdio2.c`,
`tracing2/interpose/dfip.c` and `dfip2.c`, runner `tracing2/run_arm.sh`.

Hook point: the plugin replaces `subprocess._fork_exec` (CPython 3.13's alias of
`_posixsubprocess.fork_exec`) and sets `subprocess._USE_POSIX_SPAWN = False` in every arm. Only spawns made
while a test's setup, call or teardown runs are wrapped. The executable is resolved exactly as subprocess does
(first executable entry of the candidate list it computed, relative to the child's `cwd`); if none resolves,
the spawn is left unwrapped so that it fails exactly as unwrapped.

Strace command line the child runs instead of `<argv>`:

```
/usr/bin/strace -DD -f --seccomp-bpf -q -y -s 256 \
  -e trace=%file,%process,chdir,fchdir,connect \
  -o <out>/st/<worker>-<pid>-<seq>.st \
  -E LD_PRELOAD            # or -E LD_PRELOAD=<the value the test gave the child>
  [-E DF_TRACER_LOCK]      # lock variant only
  --argv0 <argv[0]> -- <resolved executable> <argv[1:]>
```

with, in strace's own environment only, `LD_PRELOAD=tracing2/stracefork/tracer_stdio.so` (or
`tracer_stdio2.so` with `DF_TRACER_LOCK=<out>.st.lock`). `-DD` puts the tracer in its own process group as a
grandchild, so the test's child keeps its pid, parent, group and session and a `killpg` on the child's group
does not reach the tracer.

The strace-only shim (the version with the lock; without `DF_TRACER_LOCK` it only redirects):

```c
pid_t fork(void) {
    static pid_t (*real)(void);
    if (!real) real = (pid_t (*)(void))dlsym(RTLD_NEXT, "fork");
    pid_t pid = real();
    if (pid == 0) {                       /* strace's forked tracer */
        static int locked;
        const char *lock = getenv("DF_TRACER_LOCK");
        if (lock && !locked) {
            int lfd = open(lock, O_RDWR | O_CREAT | O_CLOEXEC, 0644);
            if (lfd >= 0 && flock(lfd, LOCK_EX) == 0) locked = 1;
        }
        int fd = open("/dev/null", O_RDWR);
        if (fd >= 0) { dup2(fd, 0); dup2(fd, 1); dup2(fd, 2); if (fd > 2) close(fd); }
    }
    return pid;
}
```

The hook itself (abridged from `tracewrap.py::_fork_exec`):

```python
def _fork_exec(args, executable_list, close_fds, fds_to_keep, cwd, env_list, *rest):
    if a test is running and DF_WRAP == 'strace':
        exe = _resolve(executable_list, cwd)          # None -> leave unwrapped
        restore = ['-E', 'LD_PRELOAD=' + <child's own>] if the child env had one else ['-E', 'LD_PRELOAD']
        args = [b'/usr/bin/strace', *STRACE_OPTS, b'-o', out, *restore, b'--argv0', args[0], b'--', exe, *args[1:]]
        executable_list = [b'/usr/bin/strace']
        env_list = <child env> + LD_PRELOAD=<tracer_stdio.so> (+ DF_TRACER_LOCK=<out>.lock)
    elif DF_WRAP == 'interpose':
        env_list = <child env> + LD_PRELOAD=<dfip.so>[:<child's own>] + DFIP_OUT=<out>.ip
    return original_fork_exec(args, executable_list, close_fds, fds_to_keep, cwd, env_list, *rest)
```

## What I could not measure, and why

- **The tracers' own CPU.** With `-DD` the tracer is re-parented away from pytest, so `/usr/bin/time` does not
  include it. The 1.256 ratio counts the children's extra system time (ptrace stops) but not the strace
  processes' user time. I did not find a cheap way to charge it on this host without root (a per-run cgroup via
  `systemd-run --user -p CPUAccounting=yes` would; not done for the sample runs). The first pilot used `-DDD`
  and the same counting, so its 1.30 is comparable to my 1.256, and both are a lower bound.
- **Wall-clock cost.** Load average 170 to 240 on 32 cores throughout; wall times are in each `time.txt` but
  are not a cost.
- **Completeness waits beyond one rerun.** Q5's 311.5 ms is one observation under heavy load; I have no
  distribution.
- **Interposition logging through a pipe** (which would remove the file-size-limit failure): not built.
- **`fsatrace`**: not built; my shim stands in for it, so "interposition" here means "my shim", not that tool.
- **Directory listings by interposition** are seen only through `opendir`, `scandir` and `fdopendir`; a
  program calling `getdents64` itself (none seen) would be missed.
- **The full scripts-module list** (the optional repeat on `<tmp-scratch>/wanted-scripts.txt`): NOT done,
  for time. How the lists relate to the handoff's 4,283: that figure is the number of tests in
  `<tmp-scratch>/spawn-scripts.json` (`per_test`), the tests that actually started a child in the earlier
  recording run; 4,272 of them are in `wanted-scripts.txt`, which holds 4,550 tests (2,929 in `scripts/tests`,
  1,621 in `tests/scripts`; 278 listed tests started no child in that run, 11 started one but are not listed).
  `wanted-tests--scripts.txt` (1,640) is the `tests/scripts` part, 1,610 of them also in `wanted-scripts.txt`.
- **A question only the lead can answer:** whether the recorder should attribute a child started in a fixture's
  setup and serving several tests (the fake store server) to the fixture. As measured it fails the
  completeness check for the test whose setup started it.

## Paths

Created (all new; nothing earlier was overwritten):
- `<scratch>/tracing2/plug/tracewrap.py`: the wrapper plugin.
- `<scratch>/tracing2/stracefork/tracer_stdio.c`, `.so`; `tracer_stdio2.c`, `.so`: the strace-only shim, without and with the lock.
- `<scratch>/tracing2/interpose/dfip.c`, `dfip.so` (v1), `dfip2.c`, `dfip2.so` (v2): the interposition shim.
- `<scratch>/tracing2/run_arm.sh`: runs one arm on one list.
- `<scratch>/tracing2/digest.py`, `analyze.py`, `q3extra.py`, `compare.py`: digest of trace files, arm comparison, Q3 detail, Q4 comparison.
- `<scratch>/tracing2/failed17.txt`, `noshim8.txt`, `incomplete19.txt`, `ipfail10.txt`, `sibling1.txt`: test lists.
- `<scratch>/tracing2/probes/`: `ff*.py` (detached-grandchild probes), `q6/` (transparency probes and outputs).
- `<scratch>/tracing2/runs/`:
  - `s656/{plain,strace,interpose}/`: the sample, three arms (junit.xml, pytest.log, time.txt, spawns-*.json, st/, digest.json); `s656/analysis.json`, `analysis-all.txt`, `q3extra-strace.txt`, `q4-compare.json`; `s656/strace/q3extra.json`;
  - `s656v2/interpose/`: the interposition arm with shim v2 (`s656v2/plain` and `s656v2/strace` are links to the `s656` arms); `s656v2/q4-compare.json`;
  - `q1-oldwrapper-alone/`, `q1a/{plain,strace}/`, `q1noshim/strace/`: Q1 reruns;
  - `q5lock/strace/`: Q5 rerun with the lock;
  - `ipalone1/`, `ipalone2/` `{plain,interpose}/`: the interposition failures rerun alone;
  - `sib1/`, `sib2/` `{plain,strace}/`: the fire-and-forget test rerun alone.
- Recorder output of every arm went to the scratch clone's `.df-verify-cache-record/scratch-t2-*` folders.
