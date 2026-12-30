# Capability manifest for remote agent workers

[PRD](remote-agent-workers-prd.md) · [Dispatch checks](remote-agent-workers-prd.capability-manifest.yaml) · 30 December 2026

The existing boundaries were checked against main `0221940b3c`. PASS means the premise has evidence or an assigned producer in the dependency graph. Delivery still requires the changes and behavioural tests. Each upstream label below names a direct prerequisite in §10. Each mechanical check identifies a required production symbol, call site or file. The tests establish its effect. μ owns the observable end-to-end result. No design waivers or unresolved bindings.

## α · Define the invocation contract and run it locally

An ordinary local invocation still delivers its verdict. The protocol round trip preserves the fields used for classification, accounting and resume, and refuses unknown versions before launch.

- **alpha-existing-boundary** · `grep:orchestrator/src/orchestrator/workflow.py::TaskWorkflow._invoke_session` builds the role invocation and gives invoke_agent to the retry loop
- **attempt-codec** · Built here. Match `class AgentAttemptSpec` in `orchestrator/src/orchestrator/agent_execution.py`.
- **local-entry** · Built here. Match `agent_execution` in `orchestrator/src/orchestrator/workflow.py`.
- **alpha-behaviour** · Built here. Local equivalence needs the public workflow and process fixture.

**Behavioural proof.** B1, B2. Drive TaskWorkflow through a fake CLI executable and real task artifacts. Cover schema drift, extra keys, bad lengths, invalid transitions, redaction and a representative non-Claude local role. Prove no host IO when disabled.

## β · Provision and qualify explicitly trusted agent hosts

The operator can dry-run provisioning and run agent-host check. It reports the exact deployment and readiness reasons per host and refuses an untrusted principal or mismatched runtime before credential delivery.

- **beta-existing-boundary** · `grep:orchestrator/src/orchestrator/verify_runner.py::RemoteRunner._dispatch` ensures the deployed gate before pushing the project revision
- **alpha-available** · producer:task-α upstream
- **agent-host-check** · Built here. Match `agent_host_cli` in `orchestrator/src/orchestrator/cli.py`.
- **agent-host-bootstrap** · Built here. Match `def ensure_agent_host` in `orchestrator/src/orchestrator/agent_bootstrap.py`.
- **agent-provisioner** · Built here. Require `scripts/deploy/provision_agent_host.sh` and `config/agent-hosts.example.yaml`.
- **beta-behaviour** · Built here. A command against independent checkouts must demonstrate host admission and refusal.

**Behavioural proof.** B1, B2. Simulate a wrong machine, schema, CLI, hook, Landlock, disk floor, missing tools, bad or duplicate roster fields, and a verify-only host. Re-run the verify bootstrap contract tests. Never contact a real host in the suite.

## γ · Persist exclusive attempt ownership and recovery decisions

The public journal can be reopened after interruption and reports the same owner, deadlines and outstanding effects. Concurrent acquisition has a single winner and an obsolete generation cannot publish.

- **gamma-existing-boundary** · `grep:orchestrator/src/orchestrator/invocation_sidecar.py::InvocationSidecar.record_start` records the running provider session separately from the proposed remote lease
- **alpha-available** · producer:task-α upstream
- **durable-attempts** · Built here. Match `class AgentLedger` in `orchestrator/src/orchestrator/agent_ledger.py`.
- **lease-transitions** · Built here. Match `class AttemptState` in `orchestrator/src/orchestrator/agent_attempt_state.py`.
- **gamma-behaviour** · Built here. Concurrent admission, stale effects and restart equivalence require behavioural tests.

**Behavioural proof.** B3, B6, B8. Race independent clients on an actual temporary database, inject a clock, restart at each transition, and exercise all terminal and held states including unavailable or corrupt storage. Keep blocking IO off the loop.

## δ · Run a supervised agent in an isolated worker checkout

An isolated worker process runs a real CLI fixture with verdict-tools, exports its verdict, outbox, process measurements and transcript, and can return the sealed result after the transport closes without relaunching.

- **delta-existing-boundary** · `grep:orchestrator/src/orchestrator/agents/invoke.py::_invoke_claude_with_sandbox` prepares the CLI environment, invocation files and sandbox wrapper for a local spawn
- **alpha-available** · producer:task-α upstream
- **worker-process** · Built here. Match `def main\(` in `orchestrator/src/orchestrator/agent_worker.py`.
- **worker-workspace** · Built here. Match `class AgentWorkspace` in `orchestrator/src/orchestrator/agent_workspace.py`.
- **worker-receipts** · Built here. Match `class WorkerStore` in `orchestrator/src/orchestrator/agent_worker_store.py`.
- **delta-behaviour** · Built here. Real subprocess cancellation and durable result recovery need a process and filesystem fixture.

**Behavioural proof.** B2–B5. Use separate Git roots and a real subprocess. Cover no credential in argv or spool, wrong checkout, missing sandbox, envelope corruption, no progress, cancellation of descendants, replay and receipt-guided cleanup. Test backend refusal before launch.

## ε · Transport and collect remote attempts over SSH

Closing the transport after a verdict is sealed allows the dispatcher to retrieve the identical request, validate its result and restore its transcript. Duplicate, partial and mismatched replies cannot be published.

- **epsilon-existing-boundary** · `grep:orchestrator/src/orchestrator/verify_runner.py::RemoteRunner._run_gate_verify` runs the pinned verify process over SSH, the transport precedent for the new process
- **beta-available** · producer:task-β upstream
- **gamma-available** · producer:task-γ upstream
- **delta-available** · producer:task-δ upstream
- **agent-transport** · Built here. Match `class AgentTransport` in `orchestrator/src/orchestrator/agent_transport.py`.
- **agent-collection** · Built here. Match `class CollectedAttempt` in `orchestrator/src/orchestrator/agent_collection.py`.
- **agent-channel** · Built here. Require `orchestrator/src/orchestrator/agent_channel.py` and `orchestrator/src/orchestrator/agent_transcripts.py`.
- **epsilon-behaviour** · Built here. Disconnected replay and transcript visibility require exercising the transport.

**Behavioural proof.** B2–B6. Drive the real worker over a replaceable SSH executable and separate local Git remotes. Drop frames before and after start, after sealing and after receipt. Bound buffers and handle truncated payloads, timeout, full disks, path escapes, missing transcript and delayed cancellation.

## ζ · Reconcile lost workers before restart, retry or cleanup

After a controller restart, agent-host status identifies a held task and the unresolved attempt. A stale result stays fenced, cleanup preserves unresolved work and an unavailable worker produces one bounded escalation.

- **zeta-existing-boundary** · `grep:orchestrator/src/orchestrator/harness.py::Harness._recover_crashed_tasks` owns the existing boot recovery scan which must see the remote fence first
- **epsilon-available** · producer:task-ε upstream
- **attempt-reconciler** · Built here. Match `class AgentRecovery` in `orchestrator/src/orchestrator/agent_recovery.py`.
- **recovery-wired** · Built here. Match `agent_recovery` in `orchestrator/src/orchestrator/harness.py`.
- **agent-host-status** · Built here. Match `agent_host_status` in `orchestrator/src/orchestrator/agent_host_cli.py`.
- **zeta-behaviour** · Built here. Safety across recovery, local redispatch and cleanup is a multi-process property.

**Behavioural proof.** B3, B5–B6, B8, B10. Restart a public harness fixture with a claimed task, lost host, queued and completed replies. Exercise unavailable storage, sticky bench, kill switch, disable while busy, failed cancel, L1 resolution, draining and reaping with a virtual clock.

## η · Dispatch comprehensive reviews and consume their verdicts

The real review workflow accepts a worker verdict for its selected revision, reports the executing host and archives the transcript. An interrupted or missing verdict follows existing review failure rules. A successful trial qualifies that host for the writer trial.

- **eta-existing-boundary** · `grep:orchestrator/src/orchestrator/workflow.py::TaskWorkflow._run_reviewer` consumes the structured verdict from the task artifact store
- **zeta-available** · producer:task-ζ upstream
- **review-delivery** · Built here. Match `class ReviewPublisher` in `orchestrator/src/orchestrator/agent_review.py`.
- **dispatch-wired** · Built here. Match `agent_dispatch` in `orchestrator/src/orchestrator/workflow.py`.
- **review-trial** · Built here. Match `def run_review_trial` in `orchestrator/src/orchestrator/agent_host_cli.py`.
- **attempt-cost-receipt** · Built here. Match `attempt_request_id` in `shared/src/shared/cost_store.py`.
- **eta-behaviour** · Built here. Verdict salvage, cap retry and cost parity must be established through the workflow.

**Behavioural proof.** B1–B6, B10. Exercise verdict-tools on a real worktree, clean and dirty inputs, stale role or revision, timeout versus salvage, cap retry and resume, local fallback before start, outbox delivery and one charge per accepted attempt. Prove no central tool bridge for review.

## θ · Relay authorised task tools over the active worker channel

The real broker fixture reads through the permitted project route and submits one authorised effect across a lost reply. Cross-project, ungranted and expired calls are refused before the upstream receives them.

- **theta-existing-boundary** · `grep:orchestrator/src/orchestrator/workflow.py::compose_invocation_mcp_config` selects central and workspace-local servers by role family
- **eta-available** · producer:task-η upstream
- **tool-broker** · Built here. Match `class AgentToolBroker` in `orchestrator/src/orchestrator/agent_broker.py`.
- **tool-relay** · Built here. Match `def main\(` in `orchestrator/src/orchestrator/agent_tool_relay.py`.
- **broker-wiring** · Built here. Match `agent_broker` in `orchestrator/src/orchestrator/agent_dispatch.py`.
- **theta-behaviour** · Built here. Only an observed upstream call count can establish that refusal and replay were enforced.

**Behavioural proof.** B6–B7. Exercise list, call and close through a stdio MCP client and recording loopback services. Test mismatched caller identity, role catalogue drift, spoofed root and project ID, replay with changed arguments, denial after revocation and crash during a non-idempotent call. Keep production binds unchanged.

## ι · Return writer commits and recover work without duplicate edits

An implementer commit reaches the workstation task branch and ordinary verification reads that tip and its matching plan. Interrupting an edit recovers its dirty files or yields an explicit unresolved hold, without a duplicate writer.

- **iota-existing-boundary** · `grep:orchestrator/src/orchestrator/workflow.py::TaskWorkflow._apply_scope_requests` reads plan-tool scope requests at the writer boundary and reconciles the held scope
- **theta-available** · producer:task-θ upstream
- **changes-export** · Built here. Match `class AgentChanges` in `orchestrator/src/orchestrator/agent_changes.py`.
- **publish-journal** · Built here. Match `class WriterPublisher` in `orchestrator/src/orchestrator/agent_publish.py`.
- **writer-boundary** · Built here. Match `agent_publish` in `orchestrator/src/orchestrator/agent_dispatch.py`.
- **iota-behaviour** · Built here. Use real Git and interrupted publication, including retries and a fresh process.

**Behavioural proof.** B3, B5–B10. Kill before commit, after commit, during import and after the last write but before acknowledgement. Race local branch movement and a changed plan. Test staged and unstaged edits, untracked binary, deletions, bad path, merge commit refusal, lock expansion and lost worker. Observe the real verify input.

## κ · Place additional eligible task roles and drain hosts safely

Two eligible hosts accept task sessions up to their own limits. A task returns to the same available host across iterations, a disabled host drains, and incompatible work runs locally with an explicit reason.

- **kappa-existing-boundary** · `grep:orchestrator/src/orchestrator/harness.py::Harness.reload_config` applies runtime changes and reports their dispositions for the project
- **iota-available** · producer:task-ι upstream
- **profile-registry** · Built here. Match `class AgentProfile` in `orchestrator/src/orchestrator/agent_profiles.py`.
- **placement-policy** · Built here. Match `def choose_agent_host` in `orchestrator/src/orchestrator/agent_pool.py`.
- **reload-wiring** · Built here. Match `reload_agent_hosts` in `orchestrator/src/orchestrator/harness.py`.
- **kappa-behaviour** · Built here. Role parity and placement after draining need actual invocations and restart.

**Behavioural proof.** B1–B3, B6–B10. Exercise each role through the production dispatcher, including an architect premise exit, debugger retry, simple and leaf-owner plan completion. Cover an extra project, warm and canonical path exclusions, role removal in flight, restart, oversubscription and absent roster.

## λ · Show live worker placement and recovery on the dashboard

The dashboard shows which machine owns a real active session, its role, progress freshness and any recovery reason. The offline and pre-producer views display uncertainty explicitly.

- **lambda-existing-boundary** · `grep:orchestrator/src/orchestrator/mcp/ops_tools.py::_project_task_runtime_entry` projects the live snapshot into TaskRuntimeEntry for the dashboard
- **eta-available** · producer:task-η upstream
- **runtime-projection** · Built here. Match `agent_placement` in `orchestrator/src/orchestrator/mcp/ops_tools.py`.
- **dashboard-api** · Built here. Match `agent_placement` in `dashboard/src/dashboard/data/active_tasks.py`.
- **task-pane** · Built here. Match `agent_placement` in `dashboard/src/dashboard/static/redux/tab_tasks.jsx`.
- **lambda-behaviour** · Built here. Rendered meaning depends on the real dispatch producer and typed runtime path.

**Behavioural proof.** B5–B6, B10–B11. Populate via the actual dispatch trigger under an isolated harness, read through MCP and the served dashboard route and render the view. Exercise legacy, missing, malformed and offline entries with intact siblings. No direct insertion of successful fixture rows.

## μ · Exercise both ends and publish the rollout and recovery runbook

agent-host exercise emits a per-scenario report and exits successfully only on a complete isolated review, edit, interruption, recovery and verification. The dashboard and returned branch agree. The operator can separately run a real SSH trial with an explicitly selected host.

- **mu-existing-boundary** · `grep:orchestrator/src/orchestrator/cli.py::run` starts the production project harness used by the isolated exercise
- **kappa-available** · producer:task-κ upstream
- **lambda-available** · producer:task-λ upstream
- **operator-exercise** · Built here. Match `def exercise_agent_host` in `orchestrator/src/orchestrator/agent_host_cli.py`.
- **acceptance-runner** · Built here. Match `def run_acceptance` in `orchestrator/src/orchestrator/agent_acceptance.py`.
- **boundary-suite** · Built here. Require `orchestrator/tests/test_agent_acceptance.py` and `orchestrator/tests/test_remote_agent_boundaries.py`.
- **mu-behaviour** · Built here. Only the integrated exercise can prove the result, failure exits and observable recovery.

**Behavioural proof.** B1–B12. Exercise the installed entry point, forced worker loss and a failed preflight. Require the isolated suite in CI. Refuse a false live result when no real host was selected. Prove the documented commands against disposable roots and ensure no production endpoints, machines or subscriptions are touched by automated tests.
