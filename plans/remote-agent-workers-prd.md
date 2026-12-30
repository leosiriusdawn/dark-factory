# Remote workers for factory agent sessions

**30 December 2026 · Extension of remote verification · Reviewer pilot, then task writers**

The factory should be able to run a task's agent on a trusted Linux machine and continue the same workflow on the workstation. A successful review should appear in the task's usual review history. A successful implementation should reach ordinary verification with the agent's commits and plan in agreement. After a connection failure the operator should be able to locate the work, see who can still change it and recover it once.

## 1. Goal and scope

The unit of placement is one provider attempt inside a task session. Keep the task on the same worker when possible. Keep the project's scheduler, claimant, locks, account selection, budget, task and memory services, escalation queue, merge queue and authority over main on the workstation. Each project still has one orchestrator. The worker runs the CLI, its tools and their builds and tests.

The first useful slice is `reviewer_comprehensive`. Its only MCP family is verdict-tools. It exercises the real CLI, sandbox, delivery and recovery without access to shared services. The next slice is `implementer`. In the dark-factory project, the 24-hour window ending 2026-12-30 10:17 UTC in `scripts/resource_report.py costs` recorded 114,383 of 166,031 agent CPU seconds in implementer processes and descendants, across 48 of 171 measured attempts. That makes implementation a good target for freeing workstation CPU. The sample gives no guaranteed improvement in landings. Measure landings, agent allowance, transfer time, retries and local pressure during rollout.

Existing substrate checked on main `0221940b3c` on 2026-12-30. File names below are relative to the repo or the named package. `TaskWorkflow._invoke_session` in `orchestrator/src/orchestrator/workflow.py` prepares local paths before calling `shared.cli_invoke.invoke_with_cap_retry`. Its `invoke_fn` receives the prompt and selected credential per attempt. By the time `shared.claude_runner.CliRunner` runs, temporary files, tool configuration, wrappers and paths already belong to one host. Dispatch at the former boundary. Reuse the latter on the selected machine.

Adopt contracts plus two-way boundary tests (B+H). This change crosses the workflow, provider runtime, Git, shared MCP, recovery and dashboard. Apply [code quality](../docs/code-quality.md) by name. **Carefully factored orthogonal dimensions of variability** separates host placement from model routing. **SPOT — single point of truth** keeps the workstation authoritative. **Deep modules with appropriate nesting and coherent narrow interfaces** keeps transport details below workflow decisions. **Structured data instead of meaningful strings** applies to results, tool calls and diagnostics. Apply **Files make internal sense in isolation** and **No file too large** when extracting preparation from the workflow. The worker must have no dependency on the workflow composition root.

## 2. Admission, trust and deployment

All interfaces introduced here are new work assigned in §10. Existing verify policies continue to select verification only.

- **Default off.** A separate private `$XDG_CONFIG_HOME/orchestrator/agent-hosts.yaml` (default under `~/.config`, optional `ORCH_AGENT_HOSTS_FILE`) owns this operator's agent permissions. A missing default file means local. A specified but unreadable file, duplicate keys, conflicting identities, invalid paths, unknown roles or inconsistent settings fail validation. At reload retain the last good roster and report the refusal. Commit only a placeholder example. No new project YAML knob is assumed.
- **Host contract.** Each named host declares an SSH alias with a pinned server identity, expected machine identity, dedicated agent principal, absolute worker and gate roots, a Git target per project, minimum free space and a map keyed by canonical project ID. Each project grant has an explicit trust acknowledgement for source, prompts, selected provider credential and allowed task operations, an enabled flag, role set and positive slot limit. Omitted grants confer nothing. Project budgets are independent, with static allocations sized by the operator. One worker for one project must never borrow another project's grant. Keep verify hosts, their probation decisions and their credential-free users separate. A verify-only host is ineligible even after graduating. Do not infer consent from SSH reachability.
- **Platform.** Start with trusted, dedicated Linux workers supporting the configured Landlock policy, user service supervision and resource collection. Install Git, the pinned factory runtime, matching provider CLI, approved hooks and instruction files, project toolchains, submodules and the project's normal dependency preparation. Provision from the workstation, with a dry run and idempotent steps. No second scheduler, task database or backing store. A worker needs outbound provider access and project-approved build inputs. It needs no route to any factory service.
- **Proof before secrets.** Check SSH host identity, machine and principal, available slots and disk, runtime and project preparation, hook and instruction parity, sandbox operation, child containment and provider CLI support. Reuse the immutable deployed-factory checkout mechanism of `RemoteRunner.ensure_gate`. Keep the factory commit distinct from the task commit. Exchange an agent-specific schema fingerprint derived from the codec independently of the verify fingerprint. Recheck identity at execution. Reject skew before credential or prompt transfer. Active attempts retain their pinned runtime. Never silently run the host's current factory checkout.
- **Placement.** Consider only explicitly granted roles on the Claude CLI with the existing subscription route, strict MCP scoping and enforceable sandbox. Require a clean index, worktree and submodules at entry, representable project preparation and an eligible trial record (§7). Exclude machine-bound projects or tasks, host-bound hooks, arbitrary secrets or endpoint overrides, canonical build mounts, warm pools and debug-port or jobserver requirements until a profile implements their semantics. Keep the pre-existing local path available. Diagnostic reasons distinguish disabled, unsupported, dirty, busy, unqualified, unhealthy and recovery-held.
- **Choice.** After route resolution and account acquisition, before transmitting a credential, take the available eligible worker last used by that project and task, else choose the lowest occupied fraction with stable roster-name tie break. Acquire by compare-and-set and recheck task, tip, grant and health. On contention take one fresh snapshot then use local if safe. Never race two executions. Do not hold a worker slot while waiting for the account pool or for verification. Preserve ordinary task admission, priority, lock and verify limits. On restart reconstruct reservations, health, affinity and trial receipts from the journal. A failed journal read with possible outstanding attempts blocks new execution for affected tasks until reconciled.
- **Reload.** Re-read the private file on the existing reload path. Enable, disable, role and slot changes affect new grants. Removed or disabled hosts drain, keeping the old connection identity until all requests settle. Shrinking never evicts an owner. Refuse in-place machine, principal or path replacement under an occupied identity. Requalification is mandatory after identity, agent protocol, CLI or security profile changes. Ordinary disable drains. Explicit revocation stops new calls immediately and initiates cancellation and reconciliation of outstanding work.

## 3. Attempt contract

Use one frozen, strictly validated schema for both peers. The following are public responsibilities and field groups. The sidecar names the required entry points. Tests drive the production interfaces.

| Interface | Inputs and result |
|---|---|
| `execute(spec, context) -> AgentResult` | The local adapter uses existing invocation code. The remote adapter returns only after validated publication. A separate typed infrastructure disposition interrupts the workflow for unresolved ownership. It can never be interpreted as a model failure eligible for automatic retry. |
| `AgentAttemptSpec` | Protocol version and fingerprint, factory SHA, project ID, task, workflow claimant, request UUID, generation, provider session ID, optional resume ID and prior cost basis, role and profile identity, project base and tip, input manifest digest, model, effort, limits, route, prompt, system instructions, output schema, tool grants, denial policy and required server set. Include only portable environment inputs permitted by the profile. |
| `prepare / ready / start / started` | Prepare a unique workspace from immutable inputs. Ready confirms identities and the input digest. Start consumes one in-memory credential envelope bound to this request over the authenticated channel. Persist the start intent at both ends before provider launch. A duplicate start with the same identity returns status, a conflicting one fails. |
| `progress / tool_call / tool_reply / cancel / inspect` | Monotonic sequence and request identity on each frame. Include the latest transcript progress and process state independently of transport heartbeat. The worker accepts an independent authenticated inspection and cancellation after link loss. |
| `seal / collect / acknowledge / reap` | A sealed manifest names the request, input digest, base, resulting head, typed outcome, output entries with sizes and digests, process-exit proof, coverage and omissions. Collection is repeatable by request. A durable receipt permits release of the matching remote copy. |

Run the pinned worker module as a fixed SSH command with a bounded length-prefixed frame stream. Use a single writer per direction, typed control records and bounded binary chunks for objects. Set explicit finite limits for frames, files, total artifact bytes, queued calls and deadlines in one validated transport policy. Reject oversize inputs before allocation, stream to private staging and report incomplete data. Carry a typed protocol error for unsupported version, bad order, mismatched identity, duplicate key, invalid field or missing required result. Disable interactive prompts and forwarding. No shell-interpolated prompts, command strings, tokens, config directories or parent environment dumps. Never log credential frames or include secrets in diagnostics, transcripts produced by the transport, temp arguments or persistent receipts.

The controller keeps `resolve_route`, briefing refresh, provider health, usage gate, cap waiting, account failover, trigger and budget semantics. Preserve the retry loop as the sole retry owner. Generate one request per actual attempt, including retries that keep a session ID. The agent user is trusted with the one selected OAuth credential for the provider process. No stored login, pool file or credential-bearing retry spool. Retain the existing secret filter and account attribution. No automatic paid fallback.

The worker builds the linked worktree, task directories and CLI files under its own roots, selects the same role charter, resolves the actual write set there and checks the effective policies before launch. Consume the same preparation functions locally and remotely. Use the normal provider watchdog, transcript checks, role tools, permission controls, hook identities and cost parsing. The worker process group and its descendants, including tool servers, need a request-owned supervisor and a bounded stop with a verified empty group or scope. Never interpret the SSH client's PID as the remote process or attribute SSH resource use to the model. Report capture failures explicitly. Keep project-wide control hooks on the workstation.

## 4. Ownership, interruption and restart

`AgentLedger` owns a project-local durable journal under the controller's data directory. Use transactional uniqueness for request ID and active project/task generation. Store current owner, host identity, base and tip, input digests, session, deadlines, last progress, outstanding tool effects, result location and publication receipts. Keep the existing claimant, lock table and task store as their respective authorities. A lease is subordinate to the workflow claim. The worker spool owns immutable evidence until acknowledged. It confers no permission to merge or change controller state.

| State | Authorised next action | Failure rule |
|---|---|---|
| Reserved or prepared | Confirm both identities, snapshot, slot and current claim. Mark start intent durably before sending start. | A proven pre-start failure can release and run locally once. A missing reply after start intent is ambiguous. |
| Starting or running | Renew only on a valid heartbeat for this generation. Local transcript watchdog continues to enforce role limits. | On cancel, lost channel, drain timeout or expiry stop accepting tool calls and fence the attempt. Worker watchdog terminates its own children on lost renewal. |
| Reconciling | Probe the same worker and request, confirm host and boot identity, request bounded cancellation, then inspect its sealed result and tool receipts. | Expiry alone never licenses another writer. Failure to prove termination, settle a shared effect or retrieve work sends the task to an owned recovery hold. |
| Sealed and staged | Validate all members and persist the bytes, digests and receipt on the workstation before acknowledging. | Partial transfers resume by request. No partial snapshot enters the workflow. |
| Publishing | Compare expected local state under the owner lock. Journal each step and its expected before and after image. | Restart rolls forward completed steps by comparison. A third state requires recovery with the evidence preserved. |
| Settled | Deliver exactly once to local consumers, close the attempt and permit a new grant. | A repeated receipt is a no-op. An obsolete generation cannot modify Git, metadata, tools or accounting. |
| Held | A single recovery service owns a bounded retry window, then escalates with evidence and a named resolution path. | Persist a blocked successor through existing status machinery before relinquishing the workflow. Keep the durable fence until an explicit resolution. |

Use monotonic clocks for live timers, durable UTC deadlines for restart and the current boot identity to corroborate remote liveness. Start with heartbeat every 10 seconds, worker stop after three missed renewals, two bounded independent probes within a two-minute reconciliation window and a per-host circuit breaker after three consecutive infrastructure failures. These are configurable policy defaults to exercise with a virtual clock, not performance claims. Bench and emit one deduplicated escalation on the streak, require a passing recheck for readmission. An ambiguous attempt goes to recovery immediately regardless of streak. Keep the bench on repeated skew until a corrected check succeeds. A held task has an escalation owner, deadline, last observation and next action. At the deadline transfer to the operator via the existing ladder. Do not leave a dead claimant marked active.

At startup reconcile before ordinary crash adoption, lane cleanup, sidecar reaping or fresh admission. Check the fence on every launch, including local fallback, and on cleanup, resume, tool admission and publication. A warm restart or an absent roster cannot erase it. Recovery uses the captured worker identity even when that host was removed. Persist receipts outside worktrees. An outstanding request survives a controller deployment. Retain its pinned decoder or hold it with a specific version diagnostic. Never re-execute it through a new decoder.

An operator can inspect, retry collection or resolve a held request by exact project, task, request and generation. Recheck identity and ownership at use. Require evidence of process termination or irreversible isolation of the old worker plus disposition of every unknown effect and any missing work. An explicit operator abandonment records the reason and possible loss. Automatic cleanup only removes acknowledged request-owned resources after rechecking identity and liveness. Report retained bytes and failures. A full spool benches new starts. Never age away the only copy of unacknowledged work.

## 5. Workspace, evidence and publication

1. **Inputs.** Capture the expected branch, base, tip, plan owner, current task and lane inputs under the local workflow lease. Give the worker the exact project objects, required base refs, tags and reachable history via private request refs. Never push the project main branch as an output. Use a disposable linked worktree in a worker-owned repository with a private task branch. The agent cannot push back. Map logical project and workspace identities to host-local roots. Preserve canonical workstation project identity in task calls. Reject prompts or hooks that depend on unmappable workstation-only files.
2. **Task files.** Use `orchestrator/src/orchestrator/artifacts.py::ARTIFACT_ROOTS`, `TaskArtifacts` and `LANE_SYMLINKED_ARTIFACTS`. Recreate links with local targets. Send only the role's declared inputs. Never synchronise the entire .task directory, .git directory, user home, credential files, live agent session sidecar, locks, sockets, virtual environments or build caches. Reject unknown artifact kinds, duplicate members, special files, absolute or escaping paths, symlink traversal and entries outside the allowed roots. Preserve file modes and validate sizes and hashes before exposing any member. Enforce limits on the expanded contents.
3. **Return by role.** Every attempt returns the provider result, actual session ID, transcript and subagent records, timing, cost basis, resource capture, exit and MCP diagnostics, agent test records when enabled, and any markup outbox. For review return the verdict envelope for the expected role and reviewed revision. Reject source changes and stale envelopes. For writers return commits, explicit dirty-state inventory, plan changes, plan-tool declarations, pending scope requests and authorised role exits. For architects include plan and premise, already-done, unactionable and dependency exits without code edits. For simple and leaf-owner sessions include the author and writer outputs. Derive allowed families from the same profile for export and import. The controller alone appends workflow iterations, settles locks, clears sidecars and updates task state.
4. **Git handback.** Seal a dedicated result ref in the isolated repository. Fetch to a unique controller staging ref and require the supplied head to descend from the dispatched tip through authorised task commits. Initially refuse merged or rewritten history, unexpected gitlinks and out-of-scope or administrative writes. Verify paths and modes for every proposed change using existing scope rules. Preserve unverifiable work privately. Pass scope requests to the normal lock reconciliation boundary. They cannot authorise an edit retroactively.
5. **Dirty exits.** Freeze the workspace after processes stop. Capture a binary-safe index delta against the returned head, a worktree delta against that index and permitted nonignored untracked files, including deletions and modes. Keep staged and unstaged states distinct. A dirty exit takes the established WIP recovery path before further verification. Prove reconstitution in disposable staging. On incomplete coverage, oversize, unresolved index, unsafe file kind or policy conflict, record exactly what is missing, retain the worker copy and hold. Never turn a lost draft into a clean result.
6. **Publication.** Re-read the journal owner, workflow claim, branch, actual worktree status, plan generation, locks, artifact preimages and any intervening tool effects. Under exclusive publication ownership use Git's expected-old-ref checks and existing Git operations to fast-forward the checked-out task branch and update its tree and index coherently. Journal intent before each side effect, including metadata writes, restore and outbox delivery. Use the existing atomic file writers and plan mutex. A crash between Git and plan is a recoverable intermediate state hidden from the workflow. Roll forward only when the observed preimages or postimages agree. No destructive reset, stash, direct update of main or forced adoption. Other edits cause a hold.
7. **Resume and costs.** Import into the controller's session locator and durable archive before the retry loop, MCP loss detection, review salvage or archive teardown reads it. Restore with the correct worker cwd association before resume. Keep the current eligibility, session ID checks and resume spend basis. Never substitute a new run silently. If a transcript cannot safely be moved, pin resume to its validated original workspace or hold. The normal caller retains its cost-store write. Correlate by request and attempt, persist an idempotency receipt with the cost write and use it on recovery. Record unknown cost explicitly if the provider result is lost. Preserve local charging semantics, including the difference between returned and discarded attempts. No extra provider call just to reconstruct a bill.

## 6. Shared tools

Keep fused-memory and escalation bound to loopback. Use a worker-side stdio adapter per authorised server multiplexed over the controller-initiated authenticated channel. The controller alone reaches the existing MCP clients. Avoid general port forwarding. The reviewer profile has no bridge. The worker runs the plan and verdict servers against its own worktree with strict per-invocation configuration. It passes real grants and delivers markup through the existing sandbox outbox path.

The broker accepts typed server, method, tool, call ID and arguments. Use the role's current `AgentRole.visible_tools`, explicit denies, tool catalogue and a closed remote-method profile. Filter both catalogue and calls. A new tool needs a tested argument scope policy before being remotely eligible. Refuse unsupported profiles at placement. Bind caller, project, root, task and escalation identity at the workstation, rejecting conflicting input. Only permit cross-task references explicitly allowed by a tool's contract, in the same project. No arbitrary URL, path, header, administrative control or unscoped proxy. Do not infer authorisation from the CLI's own tool filter. Validate again against the active generation before each forwarded call.

Persist the identity and argument digest of each mutation before forwarding. Use the upstream idempotency key when supported. Return the prior response for the same completed call. Reject changed arguments with a reused ID. If the outcome is unknown, stop new effects and reconcile by authoritative read, or hold for an operator. Never replay an uncertain, non-idempotent mutation. An expired or revoked lease closes tool access. Wait for effects already accepted before settlement. Keep sensitive tool contents out of general telemetry and erase private response material after its recovery obligation ends.

## 7. Operator surface, activation and rollback

New CLI family under `orchestrator agent-host`. Commands select the project by existing explicit config resolution. Use `--json` for bounded structured output and return a nonzero exit for a failed check, incomplete exercise, ambiguous resolution or invalid command. The CLI reads the same roster and journal as the service. A mutating operator request goes through the current owner using a private local control channel or, with the service stopped, the same exclusive ownership lock. Never create a second scheduler.

| Command | Observable result |
|---|---|
| `check --host NAME` | Per-requirement observed and required values, machine, deployment, protocol, sandbox, tools and refusal reasons. No model invocation. |
| `status` | Per-host eligibility, held and free slots, bench reason, draining, trial evidence, live and recovering attempts, last observation time and retained evidence. No worker contact required to read the last observation. |
| `recover --request ID --generation N` | Re-probe and collect for the exact fenced request, report the recorded resolution or what is still missing. A separate explicit abandonment action requires the evidence and reason in §4. |
| `trial --host NAME --role ROLE` | Opt-in real SSH trial in a disposable project workspace with the actual provider and selected account. Report evidence and spend. Cannot land code, write production tasks or grant additional roles. |
| `exercise` | Run the isolated acceptance suite against separate repositories through the production worker process and test CLI. Report each scenario, omitted coverage and the observed Git, verdict, runtime and recovery facts. Label the transport and provider as fixtures. |
| `exercise --host NAME` | Exercise the real SSH and provisioned runtime path with disposable fixtures on the explicitly authorised host. Identify the fixture provider and keep this evidence separate from a paid or subscription trial. |

Trial runs are explicit operations under the service's usage gate, reported separately from delivered work. Allow qualification on a trusted, prepared but disabled entry. A review trial must write and consume a fresh verdict from an actual task-shaped diff. A writer trial requires the review receipt, a fresh plan and disposable Git task, a scoped tool against isolated services, a commit fetched back, and a passing local check on those bytes. Erase the scratch branch only after collecting evidence. Persist success by project, machine, runtime/security profile and class. Require the corresponding profile trial for later role families, including their specific exits. An invalidated receipt stops new starts. No fleet grant, provision, live trial or credential distribution is authorised by merging this PRD or by running its CI.

Roll out one trusted host with one review slot first. Inspect verdict parity, transfer time, cost attribution, memory peaks and recovery before opting in writers. Start writers with one slot. Raise capacity only after observing normal landings, agent CPU, queue wait, cap time and verification throughput under load. Distinguish a measured zero from an unavailable reading. Disable the project grant and reload to roll back, drain and recover outstanding attempts, verify local selection, then retire the entry. Keep local operation and remote verification available throughout.

**Runtime view.** The controller records structured placement and transition observations with project, task, role, request, generation, session, host, phase, observed time, reason, capture state and terminal disposition. The journal is authoritative for outstanding work. Expose an additive optional `agent_placement` facet from the actual dispatch through `Harness.task_runtime_snapshot`, `get_task_runtime_state`, the dashboard tasks API and Task Detail. Include host, role, state, freshness and reason. Never equate an existing worktree or a remote PID with liveness. Preserve offline, stale, unsupported producer, no attempts, idle and partial error states. Do not backfill a host for historic rows. Surface recovery holds via status even without a worktree. Only render successful activity from actual dispatch records.

## 8. Cross-PRD relationship

All extensions below belong to this batch. Existing producers retain their existing public contracts. No outstanding external prerequisite or reciprocal handoff was found.

| Existing plan under plans/ | Direction and boundary | Integration owner here |
|---|---|---|
| verify-host-roster-and-rented-trial-prd.md and remote-task-leg-verify-prd.md | Consume deployment and transport patterns. Keep the verify user, slots, eligibility, fingerprint and fallback independent. | β, ε |
| review-all-s20-cli-invocation-and-usage-gate-prd.md | Consume per-attempt selection, classification and accounting. | α, η |
| os-sandbox-worktree-containment-prd.md and task-meta-task-keying-prd.md | Consume host-local write sets and artifact roots. | δ, ι |
| agent-transcript-archival-prd.md and session-resume-eligibility-seam-prd.md | Supply collected transcripts before the existing consumers and fence recovery. | ε, ζ, η |
| spawn-t3-lane-mcp-and-host-registry-prd.md | Consume host-qualified identity. Keep interactive registry ownership separate. | γ, ζ |
| mcp-network-exposure-prd.md | Own authenticated off-host tool calls without changing binds. | θ |
| dashboard-task-runtime-endpoint-prd.md and per-consumer-resource-recording-prd.md | Extend live runtime projection and preserve process measurement provenance. | δ, η, λ |
| Architecture, setup and operator guidance | Update the current operating instructions and execute the documented procedure. | μ |

## 9. Boundary-test contract

The integration owner μ must exercise both producer and consumer for every row. Use temporary separate Git repositories, an actual worker child, a controlled provider executable, isolated MCP peers, injected time and explicit fault injection. Exercise the production composition end to end. Never use production credentials, private roster, live task store or backing services in tests.

| ID | Situation and precondition | Observations at both ends |
|---|---|---|
| B1 | Absent roster, invalid reload, unsupported route, busy worker or dirty source | Local result unchanged with reason. Invalid reload preserves the active policy. No remote start. |
| B2 | Wrong host, gate or protocol, unsupported sandbox, absent required tool, malformed frame | Refusal before sending secrets or launching. Redacted controller reason. A subsequent good check can qualify. |
| B3 | Two claimants, duplicate start, lost start reply, lease expiry | One execution. Inspect resolves ambiguity. Superseded generation cannot publish, mutate or cancel a replacement. |
| B4 | Clean review with verdict-tools only, then stale, partial, mismatched or timed-out verdict | Correct envelope and outbox reach existing consumers. No central MCP traffic. Existing failure and salvage policy applies. |
| B5 | Transcript stalls, disconnect while running, cancel with child alive, exit before ACK | Worker stops the correct tree or retains an unresolved claim. Controller recovers evidence, separates unavailable readings and never charges replay twice. |
| B6 | Restart the controller in each nonterminal state, including a missing roster, disk full and a corrupt journal | Admission and teardown respect the recovered fence. Recovery either publishes once or produces an owned, bounded, visible escalation. |
| B7 | Allowed read, denied tool, spoofed project or identity, replay of a mutation and loss during the upstream call | Upstream sees only authorised calls. Known replay returns the receipt. Ambiguous effects block further mutations and redispatch. |
| B8 | Clean writer commit, dirty interruption, partial publication, changed local tip, hostile or incomplete manifest | Correct Git and plan advance together from the workflow's perspective. Recover permitted WIP. Preserve divergent work, with no overwrite and no false verify. |
| B9 | Architect exit, scope request, implementer, debugger and single-session paths | Plans and exits drive the original consumers. Lock expansion remains central. Ordinary verify reads the returned tip. |
| B10 | Account cap, MCP loss, retry, drain, role revocation, multiple hosts and projects | Existing retry and spend rules hold, no stale credential is reused, slots and affinity recover, revocation fences effects and disable drains. |
| B11 | Actual attempt through runtime MCP and dashboard, then stale, offline, unavailable and legacy responses | Display identifies the worker and recovery state. Missing evidence never becomes a healthy local task. |
| B12 | Published examples on clean and failing fixtures, trial class and identity changes | Documented invocations run. Missing coverage fails the exercise. Fixture success cannot authorise live dispatch. Rollback restores local selection. |

## 10. Decomposition and acceptance

The document landing releases α. Three independent producers feed ε. After η the operator view can proceed alongside the tool relay and writers. μ owns end-to-end acceptance and is the signal leaf. The companion capability manifest records the evidence and mechanical delivery checks. The public behaviours below must also pass.

- **α · Define the invocation contract and run it locally** (after the documents land, orchestrator). Introduce the frozen attempt specification, transport frames and outcomes in §3. Extract the worker-local preparation interface from the existing session path. Exercise the local executor at the production call site with dispatch disabled. Preserve all backends and existing local retries, budgets, sidecar and artifact semantics. Keep host-dependent data out of the codec.

  **Completion.** An ordinary local invocation still delivers its verdict. The protocol round trip preserves the fields used for classification, accounting and resume, and refuses unknown versions before launch.

  **Consumer.** β, γ and δ consume the same attempt identity, frame types and local executor.

  **Proof.** B1, B2. Drive TaskWorkflow through a fake CLI executable and real task artifacts. Cover schema drift, extra keys, bad lengths, invalid transitions, redaction and a representative non-Claude local role. Prove no host IO when disabled.

- **β · Provision and qualify explicitly trusted agent hosts** (after α, orchestrator, scripts, config). Own the private host roster, safe bootstrap and agent-host check command (§2, §3). Factor only the shared Git and pinned gate preparation from verification. Keep the verify contract and wire stable. Provide a credential-free dry run and an explicit provisioning operation for a separate agent principal. Test against isolated temporary roots.

  **Completion.** The operator can dry-run provisioning and run agent-host check. It reports the exact deployment and readiness reasons per host and refuses an untrusted principal or mismatched runtime before credential delivery.

  **Consumer.** ε consumes the bootstrap and health proof. ζ reads the validated roster. μ runs the check in the acceptance procedure.

  **Proof.** B1, B2. Simulate a wrong machine, schema, CLI, hook, Landlock, disk floor, missing tools, bad or duplicate roster fields, and a verify-only host. Re-run the verify bootstrap contract tests. Never contact a real host in the suite.

- **γ · Persist exclusive attempt ownership and recovery decisions** (after α, orchestrator). Implement the workstation attempt journal and transition API in §4. Enforce one active remote owner per project and task, unique requests, monotonic generations, durable compare-and-set transitions, bounded deadlines, effect receipts, host health and restart reconstruction. Provide a read snapshot and a single decision function for admission, recovery and cleanup.

  **Completion.** The public journal can be reopened after interruption and reports the same owner, deadlines and outstanding effects. Concurrent acquisition has a single winner and an obsolete generation cannot publish.

  **Consumer.** ε, ζ, θ and ι use ownership checks and persisted transitions. κ and λ consume the snapshots.

  **Proof.** B3, B6, B8. Race independent clients on an actual temporary database, inject a clock, restart at each transition, and exercise all terminal and held states including unavailable or corrupt storage. Keep blocking IO off the loop.

- **δ · Run a supervised agent in an isolated worker checkout** (after α, orchestrator). Implement the worker process and its private spool in §3–§5. Prepare an isolated linked worktree, environment, task roots and sandbox from typed inputs, launch one existing backend attempt, supervise the process tree, report progress, seal the result, and retain it through acknowledgement. Ship the reviewer profile first. Supply the worker module entry point for pinned Python.

  **Completion.** An isolated worker process runs a real CLI fixture with verdict-tools, exports its verdict, outbox, process measurements and transcript, and can return the sealed result after the transport closes without relaunching.

  **Consumer.** ε drives this worker. η uses the reviewer profile. ι extends its workspace for writing.

  **Proof.** B2–B5. Use separate Git roots and a real subprocess. Cover no credential in argv or spool, wrong checkout, missing sandbox, envelope corruption, no progress, cancellation of descendants, replay and receipt-guided cleanup. Test backend refusal before launch.

- **ε · Transport and collect remote attempts over SSH** (after β, γ, δ, orchestrator). Connect the journal, pinned worker and controller via the framed SSH protocol in §3–§5. Implement preflight, request-scoped Git inputs, ordered progress, cancellation, independent reconnect/probe, bounded data transfer, transcript restoration and staged collection. Preserve failure artifacts and acknowledge only durably staged data. Expose an extension point for θ tool frames and ι writer payloads.

  **Completion.** Closing the transport after a verdict is sealed allows the dispatcher to retrieve the identical request, validate its result and restore its transcript. Duplicate, partial and mismatched replies cannot be published.

  **Consumer.** ζ supervises transport ownership. η consumes the staged reviewer result. θ and ι extend the channel.

  **Proof.** B2–B6. Drive the real worker over a replaceable SSH executable and separate local Git remotes. Drop frames before and after start, after sealing and after receipt. Bound buffers and handle truncated payloads, timeout, full disks, path escapes, missing transcript and delayed cancellation.

- **ζ · Reconcile lost workers before restart, retry or cleanup** (after ε, orchestrator). Wire the journal, host slots, admission check, bounded reconciler, startup ordering, drain, cleanup, status and operator resolution in §§2,4,7. Guard local redispatch and task teardown against unresolved ownership. Route recovery through existing workflow status and escalation owners. Support review-only admission first. Do not expose a runnable role until η wires its consumer.

  **Completion.** After a controller restart, agent-host status identifies a held task and the unresolved attempt. A stale result stays fenced, cleanup preserves unresolved work and an unavailable worker produces one bounded escalation.

  **Consumer.** η and ι consume admission and recovery. κ adds policy. λ reads the same runtime snapshot.

  **Proof.** B3, B5–B6, B8, B10. Restart a public harness fixture with a claimed task, lost host, queued and completed replies. Exercise unavailable storage, sticky bench, kill switch, disable while busy, failed cancel, L1 resolution, draining and reaping with a virtual clock.

- **η · Dispatch comprehensive reviews and consume their verdicts** (after ζ, orchestrator, shared). Deliver the first production path in §§3–5. Resolve placement inside the existing retry loop after fresh briefing and account selection. Use the reviewer profile without remote access to any shared MCP. Publish the verified envelope, outbox and transcript before the local consumers run. Connect the same publisher to recovery. Implement the review trial and persisted qualification receipt in §7. Inject the optional placement snapshot from Harness into task_runtime for λ and test that callback with a real remote attempt. Keep the existing caller's cost write and persist the request receipt atomically with it. Exercise recovery across that write.

  **Completion.** The real review workflow accepts a worker verdict for its selected revision, reports the executing host and archives the transcript. An interrupted or missing verdict follows existing review failure rules. A successful trial qualifies that host for the writer trial.

  **Consumer.** Operators can opt a project into remote reviews. θ and λ build on this dispatch path.

  **Proof.** B1–B6, B10. Exercise verdict-tools on a real worktree, clean and dirty inputs, stale role or revision, timeout versus salvage, cap retry and resume, local fallback before start, outbox delivery and one charge per accepted attempt. Prove no central tool bridge for review.

- **θ · Relay authorised task tools over the active worker channel** (after η, orchestrator). Build §6 on the established connection. Worker stdio MCP adapters forward typed calls to a workstation broker bound to the request, declared role surface, project and task. Keep plan and verdict tools local to the remote worktree. Implement method-specific argument and identity checks, receipts for effects and fail-closed handling of unknown outcomes.

  **Completion.** The real broker fixture reads through the permitted project route and submits one authorised effect across a lost reply. Cross-project, ungranted and expired calls are refused before the upstream receives them.

  **Consumer.** ι uses this for implementers. κ extends the same tested profiles.

  **Proof.** B6–B7. Exercise list, call and close through a stdio MCP client and recording loopback services. Test mismatched caller identity, role catalogue drift, spoofed root and project ID, replay with changed arguments, denial after revocation and crash during a non-idempotent call. Keep production binds unchanged.

- **ι · Return writer commits and recover work without duplicate edits** (after θ, orchestrator). Enable implementers under §§4–7. Fetch the scoped result ref into quarantine, validate history, write set and artifacts against the dispatch snapshot and publish with a restartable receipt. Capture tracked, staged and untracked WIP on every exit. Wire recovery, plan ownership, scope requests, iteration and normal verify consumers. Add the writer trial and require it for production writing.

  **Completion.** An implementer commit reaches the workstation task branch and ordinary verification reads that tip and its matching plan. Interrupting an edit recovers its dirty files or yields an explicit unresolved hold, without a duplicate writer.

  **Consumer.** Operators get opt-in remote implementation. κ uses the same publisher. μ proves restart and normal verification.

  **Proof.** B3, B5–B10. Kill before commit, after commit, during import and after the last write but before acknowledgement. Race local branch movement and a changed plan. Test staged and unstaged edits, untracked binary, deletions, bad path, merge commit refusal, lock expansion and lost worker. Observe the real verify input.

- **κ · Place additional eligible task roles and drain hosts safely** (after ι, orchestrator). Extend §§2–7 to architect, debugger, simple_task and leaf_owner with validated role-specific workspace outputs, tool grants and trial requirements. Activate per-project multi-host placement with durable affinity, separate slot limits, health checks, deterministic choice and hot disable. Keep unsupported backends, machine-bound tasks and operational roles local. Report the placement reason on each path.

  **Completion.** Two eligible hosts accept task sessions up to their own limits. A task returns to the same available host across iterations, a disabled host drains, and incompatible work runs locally with an explicit reason.

  **Consumer.** The operator can spread eligible sessions across machines. μ verifies placement and supported roles using the dashboard shipped by λ.

  **Proof.** B1–B3, B6–B10. Exercise each role through the production dispatcher, including an architect premise exit, debugger retry, simple and leaf-owner plan completion. Cover an extra project, warm and canonical path exclusions, role removal in flight, restart, oversubscription and absent roster.

- **λ · Show live worker placement and recovery on the dashboard** (after η, orchestrator, shared, dashboard). Expose the §7 runtime projection from the existing attempt snapshot through get_task_runtime_state, the typed shared entry, task API and task detail. Preserve existing client behaviour and distinguish unavailable, never observed, idle, local, executing remotely and recovering. Preserve host and request provenance for a disconnected attempt. Keep the raw transport, secrets and worker paths private. η supplies the snapshot callback, so this task owns only its runtime projection and downstream surfaces.

  **Completion.** The dashboard shows which machine owns a real active session, its role, progress freshness and any recovery reason. The offline and pre-producer views display uncertainty explicitly.

  **Consumer.** Operators and μ consume the dashboard and API while a worker runs and after an interruption.

  **Proof.** B5–B6, B10–B11. Populate via the actual dispatch trigger under an isolated harness, read through MCP and the served dashboard route and render the view. Exercise legacy, missing, malformed and offline entries with intact siblings. No direct insertion of successful fixture rows.

- **μ · Exercise both ends and publish the rollout and recovery runbook** (after κ, λ, orchestrator, scripts, operating docs). Ship the operator acceptance command and isolated workflow in §7. Walk every boundary row B1–B12 against both ends with real Git, child processes, MCP, workflow, restart and dashboard surfaces. Provide the explicit live-host mode and runbook. Update the existing architecture, setup and recovery guidance with working commands, prerequisites, evidence, failure handling, operator opt-in and rollback.

  **Completion.** agent-host exercise emits a per-scenario report and exits successfully only on a complete isolated review, edit, interruption, recovery and verification. The dashboard and returned branch agree. The operator can separately run a real SSH trial with an explicitly selected host.

  **Consumer.** The operator who provisions a worker, qualifies a project, diagnoses a lost session or returns the fleet to local execution.

  **Proof.** B1–B12. Exercise the installed entry point, forced worker loss and a failed preflight. Require the isolated suite in CI. Refuse a false live result when no real host was selected. Prove the documented commands against disposable roots and ensure no production endpoints, machines or subscriptions are touched by automated tests.

## 11. Design checks

Walked all twelve tasks against the [design invariants](../docs/legibility/design-invariants.md). No waivers.

- **α, β, δ and ε.** Version and validate payloads at both ends. Use the same codec and hook requirements for provisioning, checking and launch. The sender records what it attempted, the receiver what it observed. Record the stage, reason, identities, observed time, capture state and redacted evidence at failure. Test refusal by driving real inputs through the public adapters. Never turn an unavailable reading into a measurement.
- **γ, ζ and κ.** The journal is the one durable home for scheduling decisions about worker attempts. Re-read owner and generation before effects. Enforce bounded retries and bench a failing host. Recover holds before new admission. A hold has an owner, deadline, disposition and an operator path. Escalation ends unattended retry but preserves the fence. Keep blocking filesystem, subprocess launch, Git, hashing, transfer and journal work off the event loop. Bound each drain, queue and batch. Prove a stalled peer and a large transfer leave the controller responsive.
- **η, θ and ι.** One workflow owns retries and publication. A lost acknowledgement requires durable evidence before acting again. Keep an interrupted writer fenced through WIP recovery even on an account-cap exit. A retry requires a resolved predecessor and a fresh admission decision. Errors at the broker, cost store, archive or publisher are visible to their owner. Exercise faults on both sides of each effect. No new policy suppressions or duplicate role tables.
- **λ and μ.** Test actual production of a placement before rendering it, including old producers and failed reads. Drive the operator's commands through the production entry points. The exercise reports the observation behind each verdict. The suite must fail when a necessary link is removed. No new sampler vocabulary, task metadata projection or verify-lane budget is required.

## 12. Out of scope

Interactive sessions (including `/spawn` and T3), moving a running process between machines, alternate provider backends, remote reconciliation, merge and operational agents, sharing workstation homes, untrusted compute, transparent remote access to local services, additional verify capacity and any live fleet changes are outside this delivery. No purchase or credential installation is part of the batch.

## Open questions

Only implementation tuning remains. Use the isolated exercise to select initial bounded chunk sizes and transfer concurrency. Measure the slow path before tuning the documented safe defaults. These choices cannot relax the ownership, eligibility or recovery rules.
