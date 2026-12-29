"""Tolerated second spellings of a shared-leaf fact, keyed for the gate in test_shared_leaf_spellings.py.

The rule: a tracked non-test file spells a shared-leaf fact (a store path, the
landing-merge subject, a recon-stage prefix, a wire error code, the MCP
initialize handshake, the override-store DDL, a capability-manifest sidecar or
``.md`` twin suffix, or a fleet-state file path) outside its home module, and the spelling is tolerated only
until its owner repoints it at the home.

Each key is ``<relpath>::<family>::<literal>`` (shared_leaf_spellings_scan.py::finding_keys).
Its owner lives once, as a literal ``Debt`` disposition in the
``SHARED_LEAF_SPELLING_DEBT`` declaration in test_repo_guards_governed_lists.py,
which refuses a key without one. The owner's fix removes both.
"""

DEBT_SITES: tuple[str, ...] = (
    # fused-memory tools.py::_dangling_override_is_the_remedy compares a wire code McpErrorType does not declare.
    'fused-memory/src/fused_memory/server/tools.py::error-type-literal::CascadeCitationGateRejected',
    # t3_mcp_client.py::_initialize, a stdlib-only client that cannot import the httpx-backed home.
    'orchestrator/src/orchestrator/t3_mcp_client.py::mcp-initialize-handshake::protocolVersion',
    # allowance_reserve_report.py::RUNS_DB_RELPATH.
    'scripts/allowance_reserve_report.py::runs-db-path::data/orchestrator/runs.db',
    # query-events.sh's default DB argument.
    'scripts/query-events.sh::runs-db-path::DB="${1:-$REPO_ROOT/data/orchestrator/runs.db}"',
    # restart-orchestrators-unless-task-landed.sh's landed-marker git log --grep.
    'scripts/restart-orchestrators-unless-task-landed.sh::merge-subject::--grep="Merge ${branch} into ${MAIN_BRANCH}" \\',
    # resume_project_scheduler.py's initialize request, stdlib-only for the host interpreter.
    'scripts/resume_project_scheduler.py::mcp-initialize-handshake::protocolVersion',
    # sitting/ownership.py::HANDOVER_CANDIDATES.
    'scripts/sitting/ownership.py::escalation-queue-path::data/escalations/l2-handover.md',
    # verify_host_hygiene.py::TASK_STORE_REL_PATH, in a stdlib-only file run over ssh.
    'scripts/verify_host_hygiene.py::tasks-db-path::.taskmaster/tasks/tasks.db',
    # watcher-rearm.sh's QUEUE_DIR fallback from PROJECT_ROOT.
    'scripts/watcher-rearm.sh::escalation-queue-path::QUEUE_DIR="$PROJECT_ROOT/data/escalations"',
    # stdlib-only review-all copy, pinned by test_review_all_program_return_contract.py.
    'skills/review-all/scripts/program/return_contract.py::capability-manifest-md-twin-suffix::.capability-manifest.md',
    # stdlib-only review-all copy, pinned by test_review_all_program_return_contract.py.
    'skills/review-all/scripts/program/return_contract.py::capability-manifest-sidecar-suffix::.capability-manifest.yaml',
    # review-all program/state.py's private urllib MCP client.
    'skills/review-all/scripts/program/state.py::mcp-initialize-handshake::protocolVersion',
)
