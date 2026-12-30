# Test cost classes

Every test in this repo belongs to one of four ordered cost classes:
`small < medium < large < host`. The class says what a test may do, how long
it may take, and where it runs. A test that does something its class does not
allow fails. This page is the one prose home for the taxonomy. The vocabulary,
classifiers and enforcement live in `df_pytest_cost_class.py` at the repo root.

The taxonomy is Google's test sizes, adapted. Task 8398 built it on Leo's
ruling of 2026-11-04, which adopted the taxonomy and its runtime raiser (the
test-selection follow-up of the 2026-11-01 portfolio review, §7.2 and §9
option 4).

## The four classes

| Class | May | May not | Budget | Where it runs |
|---|---|---|---|---|
| `small` (no mark) | import its module; use `tmp_path`, fakes, an in-memory store | spawn a process, sleep ≥ 50 ms, open a socket, walk the tree, read git, read outside the worktree | 1 s | every verify: task, merge and the offline lane |
| `medium` | use one shared parsed tree (a session fixture), localhost sockets the test serves itself (or that nothing serves), sqlite on tmp, one subprocess of a first-party script, git | spawn a toolchain, touch the deployed host | 10 s | every verify: task, merge and the offline lane |
| `large` | spawn any hermetic toolchain (`uv run`, pyright, npx/node, a nested pytest, bwrap); use real services on localhost | touch the deployed host | 120 s | its module's `cost-class-off-gate-<leg>` offline-lane entry, never a gate (see "Not built yet") |
| `host` | touch the deployed machine: `/etc`, systemctl, `~/.config`, cron, a non-loopback address, another checkout on the machine (one an eval fixture names by absolute path, or a ref only the operator's clone carries; a verify host has neither, so the test would skip there and run on the reference, breaking skip parity in `docs/verify-host-preflight.md`) | nothing more | n/a | its module's `cost-class-off-gate-<leg>` offline-lane entry, never a gate |

A test's class is the MAX over its cost marks and the classes its off-gate
bucket marks imply:

| Bucket mark | Implied class | Runs on |
|---|---|---|
| `integration` | host | an `-m integration` run; for fused-memory, the `qdrant-integration` offline-lane entry |
| `smoke` | host | by hand: `-m smoke` on a live X11/tmux host |
| `warm_lane_bash` | large | the `warm-lane-bash` offline-lane entry |

A bucket-marked test runs on its bucket's own lane, not on a
`cost-class-off-gate-<leg>` entry, unless it also carries a `large` or `host`
mark.

`slow` and `reads_git_history` imply nothing. Neither does `timing(reason)`, the
timing-dependence lint's marker (`fused-memory/scripts/_timing_dependence.py`).
`timing` is a correctness rule: it says WHY a real sleep is legitimate, not what
the sleep costs. So a `timing` test that really sleeps 50 ms or more is also
`medium`.

## Declaring a class

`small` is the absence of a mark, so every cost is opt-in and visible.

- A whole file: a module-level `pytestmark = pytest.mark.medium`, or add the
  mark to an existing `pytestmark` list.
- One test: `@pytest.mark.large` on the function.

Mark `medium` at module level: a medium test stays on the gate, so file-level
coarseness costs no coverage. Mark `large` and `host` per function, because
either mark takes a test off the gate, and a file-level mark would take that
file's small tests with it. The exception is a file whose every test needs the
class: mark it at module level, so `orchestrator/src/orchestrator/pytest_markers.py`
can prove the file deselected and a task-role run widens instead of collecting
nothing.

## What the raiser intercepts

`arm_cost_class_enforcement(config)` is called from every test root's
`pytest_configure`, beside `arm_test_root_isolation`. From then on, every call
below made on the test's own thread is classified and charged to the running
test:

| Call | Intercepted at | Class it requires |
|---|---|---|
| spawn | `subprocess.Popen._execute_child`, `os.system`, `os.posix_spawn[p]`, `os.fork` | `large` for a toolchain (`LARGE_EXECUTABLES`, `python -m pytest`/`pyright`); `host` for a host tool resolving outside the repo and temp root; `medium` otherwise. The classifier looks through exec wrappers (`timeout`, `nice`, `ionice`, `setsid`, `stdbuf`, `env`, `exec`, `command`; `command -v` runs nothing) and into a `<shell> [options] -c` script, unless `-n`/`-o noexec` makes the shell only parse it. In a script it reads shell keywords, grouping and newline-separated commands, and follows nested `<shell> -c` scripts. PATH assignments (a prefix, a standalone one, `export`, `env PATH=…`) steer which program a name resolves to |
| connect | `socket.socket.connect`, `connect_ex` | `medium` for AF_UNIX, and for a loopback port that nothing, or the test's own process tree, listens on: a port this process bound, otherwise a `/proc/net/tcp{,6}` listener whose socket inode the tree holds; `large` for a loopback port a stranger serves; `host` for any other address |
| sleep | `time.sleep`, `asyncio.sleep` | `medium` at 50 ms or more; nothing below. An `asyncio.sleep` on a loop that declares a virtual clock (`shared/src/shared/testing_virtual_clock.py`) costs nothing |
| walk | `os.walk`, `Path.walk`, `Path.rglob`, `Path.glob('**…')`, recursive `glob.glob`/`iglob` | nothing under the temp root or an interpreter prefix; `medium` in the repo; `host` anywhere else |

Every row is an entry point of `df_pytest_interception.py`, the one
interception layer that this raiser and the verify-result cache's per-test
observer both listen to. Each entry point is wrapped once per process, the
first time a listener asks for its kind, and never unwrapped: a test that calls
`listen` installs the wrappers of its kinds for the rest of that worker's
session, and a monkeypatch active at that moment is captured as the original.
Arguments that do not bind to an entry point's signature are left for the
original to refuse; any other parser failure propagates. A call made on a
thread while the layer parses a call or runs any listener there (any plugin's
bookkeeping) is delivered to no one. A call nested inside an entry point of the
same kind is part of that call: `subprocess.run` is one spawn, not also the
`os.posix_spawn` inside it. A new entry point is added once, as a row of that
layer's table (`df_pytest_interception.py::_ENTRY_POINTS`).

A program that cannot run, a path that names no executable file, costs a
spawn: `medium`. A toolchain or host name that resolves, through the spawn's
`PATH` or as given, to a file under the temp root is a fake, and is `medium`
too. A bare toolchain name that resolves nowhere is `large` only while its
`PATH` reaches a directory outside the temp root, because another host may have
it there; searched only under the temp root, it is `medium`.

`DF_COST_CLASS_MODE` selects what a violation does: `raise` (the default) raises
`CostClassViolation` at the call, `warn` emits a `CostClassWarning`, `off` only
records. Under `raise`, a test that catches its own violation still fails
afterwards: code under test often wraps spawns in `except Exception`.

Stated residuals, which the raiser does not see:

- calls made on threads other than the test's own, so a session poller is never
  billed to whichever test happens to run;
- calls that an asyncio task other than the test's own makes on the test's
  thread, unless the event loop happens to run them inside the test's setup or
  call. A background task the test never awaits is charged by scheduling, not
  deterministically, so stub its side effect in the test. The census names the
  coroutine of the task behind each call (`task`), which makes such a charge
  visible;
- names bound before arming, such as `from time import sleep` or
  `from asyncio import sleep`;
- multiprocessing's spawn and forkserver contexts;
- in a `-c` script, backtick command substitution and heredoc bodies;
- `env -S` strings, and tilde expansion inside a PATH assignment;
- a loopback listener the host's `/proc/net` tables do not show (another
  network namespace, NAT with no host listener), which reads as nothing
  listening;
- a server the test started but daemonised out of its process tree, which
  reads as a stranger's;
- traversals built on `os.scandir`, such as `shutil.copytree`, `shutil.rmtree`,
  `os.fwalk` and hand-written `iterdir` recursion;
- `open()`, existence probes and directory listings, which the verify-result
  cache's per-test observer ζ1 (`df_verify_cache_plugin.py`, the `repo_state`
  mark) owns; it listens to the same layer. This module resolves a spawned
  program's PATH through `os.stat` and `os.access` bound at import, and reads
  `/proc` for a loopback listener through `io.open`, `os.listdir` and
  `os.readlink` bound the same way, so a test's fake of any of them does not
  steer those lookups.

## Fixtures

The cost of a class-, module- or session-scoped fixture is recorded during its
setup, per definition and per param. It is charged to EVERY test that resolves
that definition, at that test's param. Resolution follows pytest's rule: a
definition's baseid must be one of the test's parent node ids, and the nearest
wins. A definition that requests the same-named fixture it overrides is
charged that one's cost too. A fixture got with `request.getfixturevalue` is
charged the same way, whether its setup runs then or its value is cached.
Charging only the test that happened to trigger the setup would make the
verdict depend on test order and xdist scheduling. Not charging it at all would
let a `uv run` hide in a module fixture.

Work done outside every fixture and test is charged with
`charge_to_fixture(config, argname)`. `tests/repo_guards/session_prebuild.py`
builds the `first_party_tree` parse at collection time this way, so every test
requesting `first_party_tree` reads as `medium`: "one shared parsed tree".

## Observing what a test is charged

`add_item_observer(config, factory)`, called from `pytest_configure` after
`arm_cost_class_enforcement`, feeds the classified costful calls charged to
one test on its own thread to the observer `factory(item)` made for that test,
each with its `via` (the phase or fixture it came through), before enforcement
sees it. The census uses it. The verify-result cache's observer ζ1 listens to
`df_pytest_interception.py` directly instead: it keys raw paths, cwd, env and
addresses, and attributes work a test hands to a thread or the event loop by
walking frames. A new entry point belongs in that layer's table, not here.

## Keeping large and host off the gate

Two mechanisms, the second a check on the first:

1. Every gate's `-m` deselects them: `not large and not host` in each member
   pyproject's `addopts`, in the root pyproject's mirror, and in every clause of
   `merge_gate_history_test_command`.
2. Under `DF_VERIFY_ROLE=task` or `merge`, a collected `large` or `host` test
   fails at setup, naming its class and every lane that selects it. A `large`
   or `host` mark selects its module's `cost-class-off-gate-<leg>` entry; a
   bucket mark selects that bucket's own lane (the table above). This catches
   any path past the `-m`: a CLI `-m`, blanked `addopts`, a new member without
   one.

They run on `git.offline_lane_commands` instead: one `cost-class-off-gate-<leg>`
entry per module leg holding marked tests, running `-m 'large or host'`.
`orchestrator/tests/test_cost_class_lane_placement.py` pins both directions: a
marked file with no entry "runs nowhere", an entry with no marked file is
removed. The same file pins every gate expression.

## Re-running the census

The census records, per test, every costful call and the class it required,
without enforcing anything. Run a leg's `test_command` from its
`<module>/orchestrator.yaml` verbatim from the checkout root, with:

```bash
DF_COST_CLASS_MODE=off DF_COST_CLASS_CENSUS=/tmp/census/<leg>/ <test_command>
```

Then:

```bash
uv run --project shared python scripts/cost_class_census.py summarize /tmp/census
uv run --project shared python scripts/cost_class_census.py apply /tmp/census --dry-run
```

`summarize` prints the per-package item and file counts by class (`--json` for
JSON). `apply` marks each test with the class it needs, never lowering a
declared class, and reports any test it could not locate.

Before accepting a `host` mark from `apply`, check whether the host call comes
through a collaborator that has an in-process fake: every test driving
`Harness.run` reached `systemctl` through its startup verify-scope reaper,
which `orchestrator/tests/_fake_verify_scope_reaper.py` fakes (task 12563).

Each row names its test by structured fields (`path`, `classes`, `function`,
`callspec`) and records how it ended (`outcome`, `outcome_phase`). Each call
carries the phase or fixture it came through (`via`) and the asyncio task
behind it (`task`). A test that skipped measured nothing. `summarize` counts it
as `unmeasured`, never as small, and `apply` lists it. Read what each one spawns
before leaving it unmarked: an environment skip, such as a sandbox with no
writable `/var/tmp`, hides a cost the gate host will see.

## Measuring what each class costs

`scripts/cost_class_baseline.py` prices every verify module's tests by class
from the archived verify junit. It writes
`orchestrator/tests/cost_class_baseline.json` and a dated one-page summary,
`plans/quality-metrics/cost-class-baseline-<date>.md`. The archive lives only
in the main checkout's `data/verify-logs`, so point `--root` there from any
checkout:

```bash
uv run --project shared python scripts/cost_class_baseline.py --root <main checkout> --tree <checkout> [--date YYYY-MM-DD]
```

`--tree` names the checkout whose marks class the tests. Both outputs land
under it unless `--json` and `--summary` say otherwise. The report records that
checkout's HEAD commit, so give it a checkout whose HEAD is a main commit, such
as a detached worktree of `main`. A rebase replaces a task branch's commits, so
a sha taken there names a commit main never contains.

The baseline is a report: nothing enforces it. How it is measured, the shape a
future ratchet would freeze and the questions that ratchet needs ruled are in
the JSON's `_README`.

### The weekly cadence

The offline-lane entry `cost-class-cadence` runs
`scripts/cost_class_cadence.py --every-days 7` at main's head on every lane
pass. It measures when the newest weekly baseline is seven days old, or when
there is none. Otherwise it only offers again any growth not yet settled
(below). It is a report. Leo's ruling of
2026-12-13 on gate 8399 refuses no landing for it, and any future refusal
would count tests per module × class, never seconds (Leo, 2026-12-06).

A due run prices the lane worktree's tests by the main checkout's archive. It
writes `cost-class-baseline-<date>.json` and `.md` under
`<main checkout>/data/cost_class_baseline/`. They stay uncommitted, because a
lane command cannot commit (`docs/quality-findings-contract.md` §13). The
`.md` is the baseline summary, followed by "Since the previous baseline". The
committed `orchestrator/tests/cost_class_baseline.json` stays task 8404's
2026-12-05 snapshot.

The previous baseline is the newest earlier record in that directory. Before
there is one, it is the committed JSON: the first due run copies it into the
history under its own date, and that copy is the previous. If the previous
baseline cannot be read, the week's report says why and nothing is compared.
A module whose growth has not yet settled is compared from that growth's own
base instead (below).

A cell, one module × class, is notable when it grew by at least 60 s per pass
and by at least 10% of its previous case-seconds. Growth from a zero cell
needs only the 60 s. Both thresholds are judgements, set as `GROWTH_FLOOR_S`
and `GROWTH_SHARE` in `scripts/cost_class_growth.py`:

- The floor keeps a small cell from firing on a few seconds (sampler `small`
  is about 18 s).
- The share keeps host-load noise from firing in a large cell (orchestrator
  `medium` is about 12,700 s).

A module with no timed test in the previous baseline is not compared, so an
archive gap never reads as growth.

Notable growth becomes a finding, one per verify module:

- Its primary tag is `kind:cost-class-growth`, and its anchor is the module's
  directory.
- Its seconds are the summed notable growth. Its severity is therefore `low`
  below 30 s, `medium` from 30 s and `high` from 300 s.
- Its tests are the grown cells' costliest tests now.
- At most 3 are filed per 144 hours, largest growth first. The window
  bounds reviewer load. A not-due pass also files carried growth, so a
  weekly run may find the window shut when carried growth was filed
  mid-week. Its growth is then carried, and filed when the window reopens.
  Nothing is lost, but filing can lag by days.
- A finding whose every carrying task is done is filed again, with
  `x_supersedes_task` naming the newest of those tasks. The weekly
  re-measurement is the re-verification that contract §8 step 1c asks for.
  Any other status still blocks it.

A module's growth is measured from the newest baseline at which its growth
settled: filed, keyed by a task, or dropped by the curator
(`FilingState.settled`, contract §13). A dropped finding's key lapses one
filing window (144 h) after the drop. The drop settles only the growth the
curator saw. Growth measured later, while the drop still stands, reads "not
yet filed", so it is carried and filed once the drop lapses rather than
muted. Growth not yet settled is recorded with its base date in
`<main checkout>/data/cost_class_baseline/unsettled-growth.json`. That covers
growth over the cap, a shut window, a standing drop of earlier growth, an
unanswered lookup, a ticket still open or freed for resubmission, and a
filing that did not start. Such growth is
offered again on every lane pass until it settles. At the next due run it is
compared from its base, and the week's `.md` shows it in a "Growth not yet
settled, since <date>" section.

A run that offered growth and could not file it exits 3: the filing did not
start or raised, or the task server did not answer the key lookup. So a
lasting failure reaches the lane's red path. Exit 2 still means the cadence
could not run. Exit 4 means the filing was answered but the growth not yet
settled could not be rewritten to `unsettled-growth.json`.

Since task 8398 moved `large` and `host` off the gate, the gate's junit no
longer times them. Their weekly cells therefore read zero until the offline
lane's junit is priced too (the `_README`'s open question (2)). A fall to zero
is not growth.

## Not built yet

- Task-role re-selection of touched large files. The taxonomy runs a `large`
  test at task role when the diff touches its file. That needs `verify_plan` to
  add a file-scoped run whose `-m` re-includes `large`, so for now a large test
  runs only on its module's offline-lane entry. Even once built, re-selecting a
  large test because the diff touches ITS file does not cover a change to the
  code under test: a diff to `df_pytest_isolation.py` or
  `df_pytest_cost_class.py` touches no large test file, so a regression those
  tests would catch surfaces only on the offline lane. These end-to-end guards
  are `large` and so run only off the gate:
  - `tests/scripts/test_fleet_dir_isolation.py::TestTheGuardFailsTheRunEndToEnd`
  - `tests/scripts/test_basetemp_git_isolation.py::TestArmTestRootIsolation::test_it_arms_every_required_fixture`
  - `tests/scripts/test_cost_class_pytest_wiring.py::test_a_gate_role_refuses_off_gate_items_under_xdist`
  - `orchestrator/tests/test_merge_screen_manifest_live.py`
- The once-per-tree-hash path for `large` at merge, through the verify-result
  cache's per-test tier.
