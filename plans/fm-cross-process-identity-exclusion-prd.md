# Cross-process identity exclusion for fused-memory (PRD)

Status: active. Authored 2026-12-06 in the attended design session for gate σ (task 9198, escalation
esc-9198-1), the follow-up of `plans/review-all-s26-memory-service-write-path-and-graph-client-prd.md`
(S26). It answers every open question of the committed brief
`plans/fm-cross-process-identity-exclusion-session-brief.md` (§Answers to the brief). Finding
`fk-9804ecc4567d`, out-of-process half (run `review-all-dark_factory-20261008`).

**Code anchors** are cited by symbol and were verified against main `45b697a9c9` (2026-12-06). Here
`fm/` abbreviates `fused-memory/src/fused_memory/`.

## Goal

No two fused-memory processes change entity identity in the same graph at the same time. Identity
changes are entity create, merge, rename, delete and re-key, Episodic relocation, and the deletion of a
whole graph. Today `fm/backends/graphiti_client.py::GraphitiBackend.identity_lock` serializes them
inside one process only. After this PRD the same call excludes every process on the host, per graph
group, with no human in the loop. A crash releases the hold, so no stale holder is left behind. The
server's queue worker never parks in its shared write slot waiting for a script.

What an operator observes:

- A second process's `cross_graph_move` waits its turn, or refuses with `IdentityLockBusy(group_id,
  waited_s, holder_pid)`. It never interleaves with the holder (the two-process test, β).
- `python -m fused_memory.maintenance.identity_holds status` lists every held group with its holder's
  pid. `get_queue_stats` shows a group the worker is deferring because another process holds it.
- An operator script opened through `maintenance_service` writes nothing to the graph when it opens.
- A FULL opening on a queue folder no server has ever served refuses with `QueueNotServed` before the
  script runs. It no longer strands rows in a queue that nothing drains.

## Background

The S26 public-lock task (task 9194, λ) made the in-process lock public: an `asyncio.Lock` per group in
each backend instance's registry, the holder recorded in a `ContextVar`, `IdentityLockReentry` on
re-entry, `sorted()` multi-group order, and `IdentityLockBusy` on a bounded wait (C6, D8). Every
in-process identity mutator holds it, as do `cross_graph_move`'s seven public mutators. Operator
scripts run as separate processes with their own backends, so the lock never contends across
processes.

The session (`/team --fable`, 7 seats, plus a critic of this PRD) measured the following on
2026-12-06:

- **No cross-process damage has ever been observed.** The damage class is the duplicate-node class the
  in-process lock was built for (tasks 2073 and 2081, which predate the scripts). The cross-graph scripts
  have been applied four times, on 07-11, 07-12, 07-14 and 09-16 (counted from dated apply artifacts
  under `fused-memory/data`), always with the server live. Their post-verifies check counts, not
  interleaves.
- **Actors.** The server is one: its queue worker, five MCP identity tools, and reconciliation running
  in-process. The scripts `consolidate_namespace_families.py` and `migrate_cross_graph_leak.py` are the
  others. Three raw identity writes take no lock, even in-process:
  `migrate_cross_graph_leak.py::rekey_node_in_place`, `consolidate_namespace_families.py::delete_junk_key`
  (GRAPH.DELETE), and `purge_knowlive_namespace.py`'s whole-graph DETACH DELETE. Every
  `ServiceOpen.FULL` opening runs the graph startup maintenance (dup-uuid edge repair, index
  provisioning) in the script's own process. FULL is the default, and four of the five daily or weekly
  timers use it. FalkorDB and the server bind 127.0.0.1 only.
- **Hold times.** In 7 days the worker took a group's lock 4,006 times. Holds were p50 51 s, p95 86 s,
  and at most 202 s including the post-landing reconcile. Rule: `write_journal.db` graphiti
  `add_episode` rows with a duration, 2026-11-29 to 12-06, plus the queue's completed-minus-journal tail.
  The busiest groups are held 13.7% (dark_factory) and 11.2% (reify) of wall time, in bursts with a
  median of 230 s. 82% of consecutive holds are separated by at most 5 s (p50 0.14 s).
- **The worker waits inside a shared slot.** `fm/services/durable_queue.py::DurableWriteQueue._process_item`
  enters `self._semaphore` (`queue.semaphore_limit`, 3 slots shared by every project), then
  `asyncio.timeout(write_timeout_seconds)`, then `_execute_write`. That reaches
  `fm/services/memory_service.py::MemoryService._execute_graphiti_write`, which takes
  `identity_lock(group, timeout=None)`. A script holding a group for minutes would therefore occupy
  global write capacity, and the resulting `TimeoutError` (transient) would burn attempts.
- **Lock cost is negligible.** An uncontended kernel try-lock costs about 1.5 µs against a 51 s hold. The
  kernel frees a dead holder's lock within about 2 ms of SIGKILL (n=50, /tmp benchmark).
- **Abstract sockets, probed.** A name binds up to 107 bytes and fails at 108. A connect to a listener
  that never accepts fills its backlog, and after `backlog + 1` probes every connect returns `EAGAIN`, so
  `SO_PEERCRED` is unusable for naming a holder. `/proc/net/unix` lists a listening socket with flag
  `00010000` and its inode, and `/proc/<pid>/fd` maps that inode to a pid. A `subprocess` child (fork
  then exec) does not inherit a hold. A bare `os.fork` child does, and no `os.fork` or `multiprocessing`
  appears in `fm/`, `fused-memory/scripts` or `shared/src`.
- **Server start order.** `fm/server/main.py::run_server` awaits `memory_service.initialize()`, then starts
  the event queue, the task interceptor, the reconciliation harness loop and the summary rebuild, and only
  then awaits `memory_service.start()`. Reconciliation changes identity under `INTERACTIVE` locks.
- **Task 6293's hazards are closed.** Task 9158 (S26 γ) made `initialize()` open the queue store without
  recovering or starting workers. Task 10210 anchors `queue.data_dir` at the checkout
  (`fm/config/schema.py::QueueConfig._anchor_data_dir`). The server binds `\0fused-memory-singleton`
  (`fm/server/main.py::_acquire_singleton_lock`) before `run_server`, so a second server never reaches
  `start()`. No queue database on the host holds a pending, retry, in_flight or parked row. One residue
  remains: a script run from a worktree's own environment queues into that worktree's `data/queue`, which
  no server drains.
- **A dual write can split.** `MemoryService.add_memory` logs a Graphiti enqueue failure and still
  writes the Mem0 leg. A refusal raised at enqueue time would therefore leave one half of a dual write
  landed.

## Rulings (sitting of 2026-12-06, Leo)

- **R1 — Design B.** Every process takes a kernel-released, per-group cross-process hold inside
  `identity_lock`. The worker defers a group another process holds instead of waiting in its slot, and
  maintenance callers wait with their own longer bound. Three alternatives were rejected:
  - A, scripts refuse while the server runs. It needs a stopped server and human sign-off for every run,
    and it locks the whole server rather than one group.
  - D, the server lends its own lock over a socket. A server restart mid-run drops the loan mid-write.
  - C, moves run as an in-server job. That is 12–15 tasks plus a new job system, for rare work.
- **R2 — The kernel object is an abstract unix socket name per group**, the singleton's pattern. Lock
  files were rejected. A directory, environment variable or uid that resolves differently in two
  processes silently excludes nothing, and that is design B's one silent failure mode.
- **R3 — Scope.** The seven `cross_graph_move` mutators and the three raw identity writes come under the
  lock. Graph startup maintenance becomes server-only, which settles task 4350.
- **R4 — Task 6293 closes as superseded.** No queue ownership lock with recovery or drain semantics is
  built. This PRD carries the worktree residue (ζ), 6293's own tripwire (seeded in-flight rows) and a
  disposition for task 6297.

## Sketch of approach

**α — identity holds.** A new module, `fm/backends/identity_holds.py`, has one purpose: to hold one
group's host-wide exclusion.
- `try_hold(name)` binds an `AF_UNIX` stream socket to the abstract name and listens with backlog 0.
  Python sockets are non-inheritable by default. It returns a `Hold`, or `None` on `EADDRINUSE`. Any
  other `OSError` raises `IdentityHoldUnavailable`.
- Nothing ever connects to a hold. Holders are identified only through the kernel's tables.
- `hold_name(namespace, group)` is the one naming rule, `<namespace>:identity:<group>`. Any name longer
  than 107 bytes is replaced as a whole by a fixed-length digest.
- `find_holder(name)` reads `/proc/net/unix` for the entry with the listening flag, then
  `/proc/*/fd` for its inode. It returns the pid and `/proc/<pid>/stat` state, or `None`. It reads
  files, so async callers call it through `asyncio.to_thread`, and results are cached per
  `(name, inode)`.
- `held_names(namespace=None)` lists every listening name with its holder.
- The namespace is the module constant `PRODUCTION_NAMESPACE = 'fused-memory'`, not config and not
  environment. `default_namespace()` returns it unless the test suite has entered the public
  `scoped_namespace(ns)` override.
- A `python -m fused_memory.maintenance.identity_holds` CLI offers `status`, and
  `hold <group> --for <s> --wait-seconds <w>`. On a refusal `hold` prints `held by pid N (state S)`
  and exits 1.

**β — `identity_lock` host-wide.** `GraphitiBackend` takes `hold_namespace: str` at construction,
defaulting to `identity_holds.default_namespace()`. Per group, in order:

1. Re-entry check, keyed on `(namespace, canonical group)`, so two backend instances in one process see
   the same holder.
2. Order check: refuse a group that sorts before one the task already holds (`IdentityLockOrder`).
3. The instance's `asyncio.Lock`.
4. The cross-process hold, polled with jittered `asyncio.sleep` under one deadline shared with step 3.

Release runs in reverse. A fresh socket per acquisition means two holders always exclude each other
through the kernel, even two backends in one process. `identity_locks` takes the in-process locks in
sorted order. It then takes the cross-process holds all-or-none: it tries every group in sorted order
without blocking, and on any failure releases what it took and polls again. A path-shaped id is
skipped, as `cross_graph_move._identity_locks` already does. Bounds come from one accessor that selects
by caller class, absorbing task 12812:

| Caller class | In-process wait | Cross-process wait | Callers |
|---|---|---|---|
| `QUEUE_WORKER` | none (`timeout=None`) | one poll window, then `ForeignHoldDeferred` (γ) | `_execute_graphiti_write` only, explicit at its call site |
| `INTERACTIVE` | `identity_lock.acquire_timeout_seconds` (5 s) | same deadline | MCP tools, reconciliation stages, the startup edge repair |
| `MAINTENANCE` | `identity_lock.maintenance_acquire_timeout_seconds` (300 s) | same deadline | `cross_graph_move` and the three raw sites |

`IdentityLockBusy` gains `holder_pid: int | None`. Its message names the holder and no longer blames
the queue worker unconditionally. A `MAINTENANCE` hold longer than
`identity_lock.maintenance_max_hold_seconds` logs `identity_hold_overrun` on release. That budget is
what δ sizes its chunks by; it is not enforced at runtime. β also runs a census of nested
acquisitions, so the order check is known not to break an existing site. `fused-memory/tests/conftest.py`
gains an autouse fixture that enters `scoped_namespace(f'fmtest-{pid}-{uuid8}')` for every test, and a
guard that fails any test binding a production-namespace name.

**γ — the worker never waits on a foreign hold.** `DurableWriteQueue` takes
`claim_gate: Callable[[str], bool]` (True means another process holds the group). `MemoryService` wires
it to the backend's `foreign_hold(group)`, which is a non-blocking try-bind on a group this process does
not hold, released at once.
- When the gate says held, `_worker_loop` does not claim. It waits `queue.foreign_hold_poll_seconds`
  and checks again, holding no slot and spending no attempt.
- A worker that loses the race between the gate and the acquire gets `ForeignHoldDeferred` from
  `identity_lock` after one poll window. `_process_item` maps it back to `pending`, with attempts
  unchanged and `next_retry_at` set one poll later, and releases the slot.
- The start and end of a deferral are structured events. They name the holder's pid and state via
  `find_holder`, off the loop.
- `get_queue_stats` reports `foreign_hold: {pid, state, since}` for each deferred group.
- A deferral older than `queue.foreign_hold_alarm_seconds` logs one WARNING event per deferral, naming
  the holder. A state of `T` means a stopped holder.

**δ — scope.**
- REKEY moves into `fm/maintenance/cross_graph_move.py` as a locked public mutator. `delete_junk_key` and
  the `knowlive` purge take the `MAINTENANCE` lock at their sites.
- The unit of exclusion is one mutator call. A script's apply runs in three phases (A create, B
  relationships, C delete source), and the worker may run between them. C closes the gap that matters:
  under its own hold, `delete_source_node` re-reads the source copy's incident relationship uuids and
  refuses, with a named error and nothing deleted, if any appeared after B recorded them.
- `recreate_subgraph_relationships` (Phase B) holds every touched group for the whole batch today. δ
  first establishes whether releasing between specs is safe. It uses the reason task 9194 recorded, if
  any, and a rehearsal on scratch FalkorDB (`:6380`), never production. It then chunks Phase B so one
  acquisition stays under `maintenance_max_hold_seconds`. If whole-batch atomicity is required, δ records
  why on the task and bounds the batch by spec count.
- `fused-memory/tests/test_store_mutation_conformance.py` gains a pinned AST census of `GraphHandle`
  write call sites (`.query(`, `.delete(`) and service identity-mutator calls in `fused-memory/scripts`,
  `scripts/` and `fm/maintenance`. Each entry is dispositioned identity-class (and so under the
  `MAINTENANCE` lock), or not, with a reason. A new site fails the census until it is dispositioned.

**ε — graph startup maintenance runs only in the server.**
- `GraphitiBackend.initialize()` stops running maintenance, and `skip_maintenance` goes.
- The new `MemoryService.run_startup_maintenance()` delegates to
  `GraphitiBackend.run_startup_maintenance()`, which runs index provisioning and the startup identity
  scan. `run_server` calls it immediately after `memory_service.initialize()`, before any loop or
  harness starts, which is where the scan runs today. `maintenance_service` never calls it.
- The dup-uuid edge repair takes each graph's identity lock as `INTERACTIVE`. A graph held by another
  process is skipped with a logged event naming the holder, and is repaired at the next start.
- The users of `skip_maintenance` move off it: `MemoryService.initialize_for_reads`,
  `fm/arm_harness/arm_backend.py`, task 9208's direct constructions, the measurement scripts, and
  `cgl_eta_auto_apply_impl.py`'s monkeypatches if that file still exists.
- `fm/utils/store_mutation_preflight.py`'s WHERE THIS IS ENFORCED audit records the ruling: an operator
  opening performs no graph write, so the pre-`run()` gap it attributes to tasks 4318 and 4350 is
  closed. Its two sentences naming them are rewritten.
- Lazy per-write index provisioning (`GraphitiBackend._ensure_indices`) is unchanged.
- **The served stamp.** `DurableWriteQueue.start()` writes a `queue_meta` row,
  `served_by = {pid, process start ticks, boot id, served_at, realpath(data_dir)}`, built from
  `shared/src/shared/process_identity.py::capture`. `DurableWriteQueue.served()` reads it. Nothing
  consumes the stamp until ζ. It is written first so the live folder is stamped by π's restart before
  ζ's refusal can reach a script.
- 6293's tripwire becomes literal: the existing no-worker test seeds `in_flight` rows and asserts that a
  FULL opening neither flips nor drains them.

**π — deployment, observed live.** This is an operational leaf. The running server must have the code
before the stamp exists and before scripts and server exclude each other.

**ζ — a queue folder must have been served.** `maintenance_service(open_as=FULL)` raises
`QueueNotServed(data_dir)` before it yields when `durable_queue.served()` is `None`, and closes the
service first. READS and NONE are unaffected. Refusing at opening, not at enqueue, keeps two behaviours
intact. A script's queued legs stay durable across a server restart window. A dual write is never split
by a refusal (the `add_memory` catch above). `maintenance_service`'s docstring sentence about queued legs
landing when the server next starts gains the refusal rule. Test factories that open FULL over a tmp
queue folder stamp it through the public `DurableWriteQueue.start()`/`close()` pair or a stamp helper in
`tests/conftest.py`. OPERATIONS.md gains the "Cross-process identity holds" row: reading `status`, what
`foreign_hold` means, finding a stopped holder (`T`) and resuming or killing it, and reading
`QueueNotServed`.

## Resolved design decisions

- **D1 — Lock order** per group: re-entry check, order check, in-process lock, cross-process hold.
  Release runs in reverse. Correctness comes from the per-acquisition socket; putting in-process first
  only buys fairness and cheap rejection.
- **D2 — The cross-process half of one multi-group call is all-or-none.** Nested acquisitions are
  allowed only in ascending order, and the order check refuses the rest. Every process therefore
  acquires in one global order, and no cycle can form. The worker takes one group at a time.
- **D3 — The worker never waits on a foreign hold.** The gate skips the claim, and a lost race returns
  the row to `pending` after one poll window with the attempt unspent. This changes `DurableWriteQueue`,
  not only `identity_lock`: a deliberate trade against heuristic 9, because the slot is a resource the
  lock cannot see.
- **D4 — Fairness is probabilistic, and no intent name is built.** A waiting script polls every few
  milliseconds, and the worker's inter-hold gaps (p50 0.14 s) let it win almost always. The 300 s bound
  covers more than one maximal worker hold. A refusal is benign and retryable. While a maintenance run
  holds a group, that group's queued writes wait, at most for the run, and γ makes the wait visible.
- **D5 — Bounds.** Defaults live in `fm/config/schema.py` only (S26 R22 item 5). There are no
  cross-field inequalities: D3 removed the need for them.
  - `maintenance_acquire_timeout_seconds` is 300 s. The worst worker hold observed was 202 s, tail
    included.
  - `maintenance_max_hold_seconds` is 60 s. Per-node mutators hold for seconds.
  - `foreign_hold_poll_seconds` is 1.0 s.
  - `foreign_hold_alarm_seconds` is 1800 s, one 12-minute apply plus margin.
- **D6 — Namespace.** The namespace is a module constant, injected through `GraphitiBackend`'s
  constructor. No host, port, path, uid, config value or environment variable enters a name. The suite
  isolates itself through `scoped_namespace`, with a per-test value of `fmtest-<pid>-<uuid8>`, so
  concurrent verify runs and xdist workers never meet each other or the live server.
- **D7 — A hung or stopped live holder is not stale.** Nothing breaks a live hold automatically. The
  holder is named in `IdentityLockBusy`, `get_queue_stats`, the alarm and `status`, and OPERATIONS.md
  says how to resolve it. A dead holder needs nothing: the kernel releases its hold.
- **D8 — Never a blocking lock call in a thread.** A cancelled `to_thread` wait leaks the lock to an
  orphaned thread, as was shown in /tmp. Every wait is a non-blocking try plus `asyncio.sleep`. Every
  connect-free `/proc` read runs through `to_thread`.
- **D9 — Remote actors are accepted and documented, not defended.** Holds are per network namespace on
  one host. FalkorDB binds loopback only, and no remote actor is known. Revisit if one appears.
- **D10 — Startup maintenance is a separate server-only lifecycle call** placed right after
  `initialize()`, not part of `start()`, because `run_server` starts reconciliation between the two.
- **D11 — Reconciliation and MCP callers keep λ's behaviour.** They already meet worker holds of 50–120 s
  under their 5 s bound. δ keeps maintenance holds within 60 s, so they meet nothing longer than they do
  today.

## Contracts

```python
# C1 — fm/backends/identity_holds.py (α)          graphiti_client, the CLI, conftest consume
PRODUCTION_NAMESPACE: Final = 'fused-memory'
def default_namespace() -> str                                  # the constant unless scoped_namespace is active
@contextmanager def scoped_namespace(ns: str) -> Iterator[None] # test suite only; refuses PRODUCTION_NAMESPACE
class IdentityHoldUnavailable(RuntimeError): name: str; errno: int | None # None when the OSError carried no errno
@dataclass(frozen=True) class Hold: name: str; def release(self) -> None        # idempotent
@dataclass(frozen=True) class Holder: pid: int; state: str                       # state from /proc/<pid>/stat
def hold_name(namespace: str, group: str) -> str                # whole-name digest past 107 bytes
def try_hold(name: str) -> Hold | None                          # non-blocking bind+listen(0); None on EADDRINUSE
def find_holder(name: str) -> Holder | None                     # /proc/net/unix listening entry -> /proc/*/fd; sync file reads
def held_names(namespace: str | None = None) -> list[tuple[str, Holder | None]]
```
Invariants:
- A `Hold` exists only while its socket is bound, and process death releases it.
- No function connects to a hold or blocks on another process.
- Names are a pure function of `(namespace, group)`.
- Hold sockets are non-inheritable. No code forks without exec while holding.

```python
# C2 — fm/backends/graphiti_client.py (β; γ adds ForeignHoldDeferred's use)
class IdentityCaller(StrEnum): QUEUE_WORKER = 'queue_worker'; INTERACTIVE = 'interactive'; MAINTENANCE = 'maintenance'
class GraphitiBackend:
    def __init__(self, config, *, ..., hold_namespace: str | None = None) -> None   # None -> identity_holds.default_namespace()
    def identity_lock(self, group_id: str, *, timeout: float | None) -> AbstractAsyncContextManager[None]
    def identity_locks(self, group_ids: Iterable[str], *, timeout: float | None) -> AbstractAsyncContextManager[None]
    def bounded_identity_locks(self, group_ids: Iterable[str], *, caller: IdentityCaller) -> AbstractAsyncContextManager[None]
    def identity_lock_held(self, group_id: str) -> bool
    def foreign_hold(self, group_id: str) -> bool             # non-blocking; held by another process
    async def run_startup_maintenance(self) -> None           # ε; index provisioning + identity scan
class IdentityLockBusy(Exception): group_id: str; waited_s: float; holder_pid: int | None
class IdentityLockReentry(RuntimeError): group_id: str
class IdentityLockOrder(RuntimeError): group_id: str; held: tuple[str, ...]
class ForeignHoldDeferred(Exception): group_id: str           # QUEUE_WORKER's cross-process wait expired
# fm/config/schema.py: IdentityLockConfig + maintenance_acquire_timeout_seconds, maintenance_max_hold_seconds (green);
#                      QueueConfig + foreign_hold_poll_seconds, foreign_hold_alarm_seconds
```
Invariants:
- Every identity mutator in every process holds `identity_lock`, cross-process hold included, for the
  whole mutation.
- `QUEUE_WORKER` is the only caller with an unbounded in-process wait, and it never waits on a foreign
  hold beyond one poll window.
- Acquisition is in ascending canonical order. The cross-process half of a multi-group call is
  all-or-none.
- The lock is never held across a Mem0 write (task 2202 B3).

```python
# C3 — fm/services/durable_queue.py (γ, ε) and fm/services/memory_service.py, fm/maintenance/_utils.py (ε, ζ)
class DurableWriteQueue:
    def __init__(self, ..., claim_gate: Callable[[str], bool] = lambda _g: False) -> None   # γ
    async def start(self) -> None                          # ε: writes the served stamp, then recovers and starts workers
    async def served(self) -> ServedStamp | None           # ε
# get_queue_stats per group gains foreign_hold: {pid, state, since} | None (γ)
class MemoryService:
    async def run_startup_maintenance(self) -> None        # ε; server/main.py::run_server calls it right after initialize()
class QueueNotServed(RuntimeError): data_dir: str          # ζ; raised by maintenance_service(open_as=FULL) before yield
```

## Boundary-test sketch

Each row lives in the leaf that builds its behaviour (named in the last column).
- "Process" means a real child process.
- Readiness travels as lines on pipes, never sleep-until-ready.
- Every parent wait on a child is bounded by `shared/src/shared/testing_own_time.py`.
- Timing is asserted only where a timeout is the behaviour under test, on the child's own monotonic
  clock or an injected clock.
- Every test runs in its own namespace.
- No row touches FalkorDB: a recording graph fake appends events to one append-only file.

| # | Scenario | Preconditions | Postconditions | Leaf |
|---|---|---|---|---|
| 1 | refuse | process H holds `identity_lock(g)` and prints `held`; process M runs a real `cross_graph_move` mutator under a short `MAINTENANCE` bound | M exits with `IdentityLockBusy(g, waited_s ≥ bound, holder_pid=H)`; the event file holds no M write | β |
| 2 | wait, never interleave | as row 1, with a long bound; the parent releases H only after M's `foreign wait` event arrives | the event file reads H-enter, H-exit, M-write; no M write falls between H's enter and exit | β |
| 3 | crash | H holds and prints `held`; the parent SIGKILLs H | M acquires within its bound; `held_names` no longer lists g | α, β |
| 4 | two groups, opposite order | two processes request `{g1, g2}` in opposite argument order behind a pipe barrier | both complete; a third process probing both names never sees exactly one held by a requester mid-acquire | β |
| 5 | two backends, one process | instance A holds g; instance B in the same process asks for g under a short bound | B gets `IdentityLockBusy`; a call through B by A's holder task raises `IdentityLockReentry` | β |
| 6 | order check | a task holding `b` asks for `a` | `IdentityLockOrder(a, held=(b,))`, with nothing acquired | β |
| 7 | cancelled wait | M's wait is cancelled through `asyncio.timeout` | g is free afterwards; no thread or descriptor leaks | β |
| 8 | holder named after many probes | H holds g; the parent calls `find_holder` 50 times, and α's CLI `hold g --wait-seconds 0` once | every call names H's pid; the CLI prints `held by pid H` and exits 1 | α |
| 9 | no inheritance | H holds g, then spawns a `subprocess` child that outlives it; H exits | g is free | α |
| 10 | worker defers | process H holds g; a queue with one pending row for g and one for h | h's row completes; g's row stays `pending`, attempts unchanged, no slot held; `get_queue_stats` shows `foreign_hold.pid == H`; after H releases, g's row completes | γ |
| 11 | lost race | the gate passes, then H takes g before the worker's acquire | the row returns to `pending` after one poll window, attempts unchanged, slot released | γ |
| 12 | stopped holder alarm | H holds g and is SIGSTOPped; alarm threshold small on an injected clock | one alarm event names H's pid with state `T`; `foreign_hold.state == 'T'` | γ |
| 13 | raw identity sites | REKEY, the junk-key delete and the purge each run while H holds the target group, under a short bound | each refuses with `IdentityLockBusy` and writes nothing | δ |
| 14 | phase window | after Phase B, a relationship is added to the source copy, then Phase C runs | C refuses with its named error; the source copy and the new relationship survive | δ |
| 15 | server-only maintenance | `maintenance_service(open_as=FULL)` over a recording graph fake | no graph write recorded; `MemoryService.run_startup_maintenance()` records provisioning and the scan; a graph held by H is skipped with an event naming H | ε |
| 16 | 6293 tripwire | FULL opening over a store with seeded `in_flight` and `pending` rows | rows unchanged; no worker task exists | ε |
| 17 | served stamp | `DurableWriteQueue.start()` over a tmp folder | `served()` returns this process's identity and the folder's realpath | ε |
| 18 | unserved folder refused | `maintenance_service(open_as=FULL)` over a folder never started, then over one that was started once | the first raises `QueueNotServed(data_dir)` before yield, with the service closed; the second yields | ζ |

## Pre-conditions for activating

- The S26 chain lands first. This batch edits `graphiti_client.py`, `memory_service.py`,
  `cross_graph_move.py`, the cross-graph scripts and `tests/conftest.py`, and S26 ξ → μ → ν → ρ → τ → υ
  → π → φ edit the same files in series. α depends on S26 φ (task 9252), the end of that chain.
- No novel substrate. Abstract unix sockets and `/proc/net/unix` are Linux facilities that
  `fm/server/main.py::_acquire_singleton_lock` already relies on. `shared.testing_own_time` and
  `shared.process_identity` exist.

## Cross-PRD relationship

| Other PRD / task | Direction | Seam mechanism | Owner | Status |
|---|---|---|---|---|
| S26 λ, task 9194 (done) | consumes | `identity_lock` / `IdentityLockBusy` contract (C6, D8) | S26, fixed | landed |
| S26 γ, task 9158 (done) | consumes | `initialize()`/`start()` split; `maintenance_service` never starts (C3) | S26, fixed | landed |
| S26 ν (9208), ξ (9215), μ (9203), τ (9245), φ (9252) | ordered before | same files; τ's `GraphMutations` holds the lock through β's accessor | S26 | edge: α depends on 9252 |
| Task 6293 | superseded | queue ownership question | this PRD (ε, ζ) | cancel naming ζ |
| Task 4350 | superseded | startup writes in script openings | this PRD (ε) | cancel naming ε |
| Task 6297 | superseded | the preflight paragraph 4350 never landed | this PRD (ε) | cancel naming ε |
| Task 12812 | absorbed | one bounded identity-lock accessor | this PRD (β) | cancel naming β |
| Task 11819 | adjacent | bound on the worker's post-landing tail | 11819 | unordered; D5's 300 s rests on the measured tail |
| Task 10523 | adjacent | retiring the finished CGL-η auto-apply suite | 10523 | unordered; ε edits that file only if it exists |
| Gate 6698 (next /review-all) | downstream | trigger chain | lead | depends on this batch's high leaves |

## Decomposition plan

Priority is `high` for the leaves carrying `fk-9804ecc4567d` (α, β, γ, δ, π) and `medium` for ε and ζ.
Every leaf carries `metadata.x_finding_key: ['fk-9804ecc4567d']` and
`x_finding_run: 'review-all-dark_factory-20261008'`. Leaves cite `docs/code-quality.md` heuristics by
name.

- **α — `identity_holds` module and operator CLI** (C1).
  - Files: `fm/backends/identity_holds.py` (new), `fm/maintenance/identity_holds.py` (CLI, new),
    `fused-memory/tests/test_identity_holds.py` (rows 3, 8, 9).
  - Signal: `identity_holds hold g --wait-seconds 0` against a held group prints the holder's pid and
    exits 1 (row 8). Consumed by β and γ.
  - Deps: 9252. Heuristics 6, 9; INV-8.
- **β — `identity_lock` host-wide** (C2; D1, D2, D6, D8; absorbs 12812).
  - Files: `graphiti_client.py`, `memory_service.py` (`_bounded_identity_lock` onto the accessor),
    `cross_graph_move.py` (`_identity_locks` onto `MAINTENANCE`), `fm/config/schema.py`,
    `tests/conftest.py` (scoped namespace and guard), `tests/_identity_lock_processes.py` (two-process
    harness, new), `tests/test_identity_lock_cross_process.py` (rows 1–7).
  - Signal: rows 1–7 pass. A second process's `cross_graph_move` refuses with `IdentityLockBusy` naming
    the holder's pid, or waits, and never interleaves.
  - Deps: α. Heuristics 9, 10, 1 (the busy message stops blaming the worker); INV-2, INV-7.
- **γ — the worker never waits on a foreign hold** (D3).
  - Files: `durable_queue.py`, `memory_service.py` (wiring, `get_queue_stats`), `graphiti_client.py`
    (`ForeignHoldDeferred` for `QUEUE_WORKER`), `schema.py`, `tests/test_durable_queue.py`,
    `tests/test_queue_foreign_hold.py` (rows 10–12).
  - Signal: while another process holds a group, `get_queue_stats` shows `foreign_hold` with that
    process's pid. The row completes after release, attempts unchanged.
  - Deps: β. INV-7 (owner is the named holder, the bound is the alarm), INV-11.
- **δ — the three raw identity writes, the phase window and Phase B** (R3).
  - Files: `cross_graph_move.py` (REKEY mutator, the C re-check, Phase B chunking),
    `fused-memory/scripts/migrate_cross_graph_leak.py`, `consolidate_namespace_families.py`,
    `purge_knowlive_namespace.py`, their tests, `tests/test_store_mutation_conformance.py` (AST census).
  - Signal: rows 13–14, and the census flags its seeded write site.
  - Deps: β. The Phase B rehearsal runs on scratch FalkorDB only. Heuristics 10, 11, 12; INV-7.
- **ε — server-owned startup duties: maintenance only in the server, the served stamp, 6293's tripwire**
  (R3, R4, D10; closes 4350, 6297).
  - Files: `graphiti_client.py`, `memory_service.py`, `fm/server/main.py`, `durable_queue.py`
    (`queue_meta`, `served()`), `fm/arm_harness/arm_backend.py`, `fm/utils/store_mutation_preflight.py`,
    `migrate_cross_graph_leak.py`, `measure_plural_enum_guard_recall.py`,
    `measure_stale_status_snapshot_sweep.py`, `cgl_eta_auto_apply_impl.py` if present,
    `tests/test_durable_queue.py`, `tests/test_maintenance_utils.py`, a startup-maintenance test
    (rows 15–17).
  - Signal: rows 15–17. The server log shows startup maintenance running right after `initialize()`.
  - Deps: γ and δ (shared files). Heuristics 6, 5; INV-11.
- **π — deployment: the running server has the code, observed live.** Operational leaf
  (`execution_class: operational`).
  - Steps, in order:
    1. Restart `fused-memory.service` per OPERATIONS.md's restart gate, so it runs a build containing ε.
    2. Read the start log for the startup-maintenance line.
    3. `identity_holds status` at idle lists no identity hold.
    4. In one shell, `identity_holds hold autopilot_video --for 20`. The `autopilot_video` group is busy
       0.01% of the time. While it holds, the same command with `--wait-seconds 0` in a second shell
       prints `held by pid <first>` and exits 1.
    5. A read-only `sqlite3` read of the live `write_queue.db` shows the `served_by` stamp naming the
       server's pid.
  - Signal: those observations, recorded on the task.
  - Deps: β, γ, δ, ε.
- **ζ — refuse a FULL opening on a folder never served; the runbook row** (R4).
  - Files: `fm/maintenance/_utils.py`, `tests/conftest.py` (stamp helper), `tests/test_maintenance_utils.py`,
    the test files whose FULL openings need a stamped folder (the architect re-greps
    `open_as=ServiceOpen.FULL` and default `maintenance_service(` in `fused-memory/tests`), OPERATIONS.md.
  - Signal: row 18. A script run from a worktree's environment exits with `QueueNotServed` naming the
    worktree's queue folder.
  - Deps: π, which put the stamp on the live folder first. INV-11, heuristic 10.

G7 walk (advisory now; blocking at decompose):
- INV-7: holders are named via `/proc`, waits are bounded, and γ alarms.
- INV-8: every wait is a non-blocking try plus a sleep, and `/proc` reads run through `to_thread`.
- INV-11: `IdentityHoldUnavailable`, `ForeignHoldDeferred`, `QueueNotServed` and the Phase C refusal
  are all loud.
- INV-15: deferral state is in memory and is rebuilt from the live kernel holds after a restart. That is
  its declared disposition.
- INV-2: busy, deferral and alarm records carry the group, the pid and the state.

No waivers.

## Answers to the brief

1. **Medium.** An abstract unix socket name per graph group, bound for each acquisition (R2).
   Rejected:
   - the SQLite lease, which needs a TTL or a liveness probe and has the anchor problem;
   - the Redis key, because renewal across 120 s holds breaks silently, a crashed holder blocks for the
     TTL, and it writes non-graph keys into production FalkorDB;
   - lock files, because their resolution can differ silently;
   - no lock with moves run in the server (design C).
2. **Every write pays**, about 2 µs for an uncontended bind and close against a 51 s hold. A presence
   marker checked instead of a lock races: the worker checks, then a script announces itself and mutates
   mid-write.
3. **Refusal is the outcome, not the mechanism.** `IdentityLockBusy` follows an expired bounded wait.
   Refusing whenever a server is live (design A) needs a stopped server per run (R1).
4. **Order.** Re-entry check, order check, in-process lock, cross-process hold, under one deadline, with
   the cross-process half of a multi-group call all-or-none (D1, D2). The worker never waits on a
   foreign hold (D3). All processes acquire in one global order, so neither lock can deadlock the
   other.
5. **A crashed script** releases its holds the moment its process ends (about 2 ms measured), so nothing
   has to detect it. A hung or stopped holder that is still alive is not stale. Its pid and state are
   read from `/proc`, the worker defers visibly and alarms after `foreign_hold_alarm_seconds`, and the
   operator kills or resumes it (D7).
6. **Scope.** Identity-class writes on registered graphs: the seven `cross_graph_move` mutators, REKEY,
   the junk-graph delete and the `knowlive` purge, with new write sites held to an AST census (δ).
   - The unit of exclusion is one mutator call. Phase C re-checks the one window that could destroy
     data.
   - Script startup maintenance moves into the server (ε).
   - Out of scope: `update_edge` invalidations (which take no identity lock in the server either),
     summary refresh, episode redaction, Mem0 and Qdrant writes, and scratch or litter graphs.
     `MemoryService.delete_episode` runs only in the server, and no script calls it.
7. **It does not subsume 6293; 6293 is already solved**, by 9158, 10210 and the singleton.
   - 6293 is cancelled naming ζ, which together with ε carries the worktree residue and 6293's
     tripwire.
   - 6297 and 4350 are cancelled naming ε.
   - The only cross-process ownership objects for these stores are the server singleton and α's named
     holds, which are one mechanism. The served stamp is a record, not a lock.
8. **Testing.** The boundary-test sketch: real child processes, pipes for readiness, no sleeps, timing
   only where a timeout is the behaviour, and no FalkorDB in the merge gate. β carries the signal rows.

The brief's sentence that the queue directory "is resolved relative to the working directory" is out
of date: task 10210 anchors it at the checkout.

## Out of scope

- Hosts other than the FalkorDB host, and other network namespaces (D9).
- Bounding the worker's post-landing tail (task 11819).
- Lazy per-write index provisioning in a script process (`_ensure_indices`). It is idempotent DDL on
  graphs the server has already provisioned.
- Retiring the CGL-η auto-apply suite (task 10523).
- Provable fairness (D4). Revisit only if a maintenance caller is measured refused while healthy.

## Open questions (tactical)

1. **The poll interval** for the cross-process try. The proposal is 5 ms with ±50% jitter; the measured
   handoff p50 was 4.8 ms at 5 ms. Decide in β.
2. **Phase B's chunk unit**: specs per acquisition, or a time budget checked between specs. **Decided
   in δ (task 13037): a time budget checked between specs.** A chunk's first spec always runs; each
   further spec starts only while the hold's elapsed time plus the slowest spec so far is within
   `identity_lock.maintenance_max_hold_seconds`. Rule and safety argument:
   `fused-memory/src/fused_memory/maintenance/cross_graph_move.py::recreate_subgraph_relationships`.
3. **Whether `scoped_namespace` is a `ContextVar` or a module variable.** Either meets C1. The choice
   depends on how the suite's event loops inherit context. Decide in β.
