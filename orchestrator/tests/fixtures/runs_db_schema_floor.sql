-- runs.db schema floor: the oldest live runs.db schema in the fleet.
-- Source project: autopilot-video (/home/leo/src/autopilot-video/data/orchestrator/runs.db)
--   chosen as the store with the fewest columns over all tables (152; tied with
--   five others), ties broken by the earliest MIN(events.timestamp)
--   (2026-04-03T15:45:13.665251+00:00).
-- Captured: 2026-12-15 (task 9800, S22 beta)
-- Command: sqlite3 -readonly /home/leo/src/autopilot-video/data/orchestrator/runs.db .schema
-- Dropped statement: CREATE TABLE sqlite_sequence(name,seq);
--   (executescript refuses the reserved name; SQLite recreates the table for
--   AUTOINCREMENT tables itself.)
-- Read by orchestrator/tests/test_runs_read_contract.py.
CREATE TABLE runs (
    run_id         TEXT PRIMARY KEY,
    project_id     TEXT NOT NULL,
    prd_path       TEXT,
    started_at     TEXT NOT NULL,
    completed_at   TEXT,
    total_tasks    INTEGER DEFAULT 0,
    completed      INTEGER DEFAULT 0,
    blocked        INTEGER DEFAULT 0,
    escalated      INTEGER DEFAULT 0,
    total_cost_usd REAL DEFAULT 0.0,
    paused_for_cap INTEGER DEFAULT 0,
    cap_pause_secs REAL DEFAULT 0.0
, code_sha TEXT, startup_completed_at TEXT, exit_reason TEXT);
CREATE TABLE task_results (
    run_id              TEXT NOT NULL REFERENCES runs(run_id),
    task_id             TEXT NOT NULL,
    project_id          TEXT NOT NULL,
    title               TEXT,
    outcome             TEXT NOT NULL,
    cost_usd            REAL DEFAULT 0.0,
    duration_ms         INTEGER DEFAULT 0,
    agent_invocations   INTEGER DEFAULT 0,
    execute_iterations  INTEGER DEFAULT 0,
    verify_attempts     INTEGER DEFAULT 0,
    review_cycles       INTEGER DEFAULT 0,
    steward_cost_usd    REAL DEFAULT 0.0,
    steward_invocations INTEGER DEFAULT 0,
    completed_at        TEXT, block_reason TEXT, block_phase TEXT, charter_class TEXT,
    PRIMARY KEY (run_id, task_id)
);
CREATE INDEX idx_task_results_project
    ON task_results(project_id, completed_at);
CREATE TABLE events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp   TEXT    NOT NULL,
    run_id      TEXT    NOT NULL,
    task_id     TEXT,
    event_type  TEXT    NOT NULL,
    phase       TEXT,
    role        TEXT,
    data        TEXT    DEFAULT '{}',
    cost_usd    REAL,
    duration_ms INTEGER
);
CREATE INDEX idx_events_run  ON events(run_id);
CREATE INDEX idx_events_task ON events(run_id, task_id);
CREATE INDEX idx_events_type ON events(event_type);
CREATE INDEX idx_events_ts   ON events(timestamp);
CREATE TABLE invocations (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id              TEXT NOT NULL,
    task_id             TEXT,
    project_id          TEXT NOT NULL,
    account_name        TEXT NOT NULL,
    model               TEXT NOT NULL,
    role                TEXT NOT NULL,
    cost_usd            REAL NOT NULL DEFAULT 0.0,
    input_tokens        INTEGER,
    output_tokens       INTEGER,
    cache_read_tokens   INTEGER,
    cache_create_tokens INTEGER,
    duration_ms         INTEGER NOT NULL DEFAULT 0,
    capped              INTEGER NOT NULL DEFAULT 0,
    started_at          TEXT NOT NULL,
    completed_at        TEXT NOT NULL
, model_id TEXT, capped_reason TEXT, billing_mode TEXT);
CREATE INDEX idx_inv_project
    ON invocations(project_id);
CREATE INDEX idx_inv_account
    ON invocations(account_name);
CREATE INDEX idx_inv_run
    ON invocations(run_id);
CREATE INDEX idx_inv_completed_at
    ON invocations(completed_at);
CREATE TABLE account_events (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    account_name TEXT NOT NULL,
    event_type   TEXT NOT NULL,
    project_id   TEXT,
    run_id       TEXT,
    details      TEXT,
    created_at   TEXT NOT NULL
);
CREATE INDEX idx_acct_evt_account
    ON account_events(account_name);
CREATE TABLE scheduler_state (
    project_id     TEXT PRIMARY KEY,
    pause_reason   TEXT NOT NULL,
    pause_at       TEXT NOT NULL,
    set_by_run_id  TEXT NOT NULL
, ewa_value REAL, pause_class TEXT, hold_owner TEXT, expires_at TEXT);
CREATE INDEX idx_acct_evt_type_created
    ON account_events(event_type, created_at);
CREATE INDEX idx_acct_evt_created
    ON account_events(created_at);
CREATE TABLE main_sweep_cold_control (
    project_id  TEXT PRIMARY KEY,
    verdict_at  TEXT NOT NULL,
    swept_sha   TEXT NOT NULL
);
CREATE INDEX idx_mf_request_id ON events(json_extract(data, '$.request_id')) WHERE event_type = 'merge_finalized';
CREATE INDEX idx_mf_branch ON events(json_extract(data, '$.branch')) WHERE event_type = 'merge_finalized';
CREATE INDEX idx_mf_task_id ON events(task_id) WHERE event_type = 'merge_finalized';
CREATE INDEX idx_mf_superseded_by ON events(json_extract(data, '$.superseded_by')) WHERE event_type = 'merge_finalized';
CREATE INDEX idx_mf_absorbs ON events(event_type) WHERE event_type = 'merge_finalized' AND json_array_length(data, '$.absorbed_request_ids') > 0;
CREATE TABLE flake_occurrence (   -- append-only; many rows per test; the evidence trail
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    observed_at     TEXT    NOT NULL,   -- ISO-8601 UTC, LEDGER-OWNED (§5.4)
    test_id         TEXT    NOT NULL,   -- pytest node-id, or script-suite test name
    project_id      TEXT    NOT NULL,   -- denormalised: the dashboard aggregates across runs.db files
    verdict         TEXT    NOT NULL,   -- passes_in_isolation | fails_in_isolation | unconfirmable
    call_site       TEXT    NOT NULL,   -- merge_gate | main_probe | chronic_marker
    runner          TEXT,               -- 'local' | remote host name — WHERE the discriminator ran
    merge_sha       TEXT,
    task_id         TEXT,
    psi_cpu_some10  REAL,               -- host pressure AT observation (shared.psi), NULL if read_ok=False
    detail          TEXT    DEFAULT '{}'
);
CREATE TABLE flake_debt (         -- ONE row per test; the set the invariant governs
    test_id                 TEXT PRIMARY KEY,   -- runs.db is per-project, so test_id alone is the key
    project_id              TEXT NOT NULL,
    opened_at               TEXT NOT NULL,      -- LEDGER-OWNED
    resolved_at             TEXT,               -- NULL while open
    owner_task_id           TEXT,               -- the non-terminal de-flake task (§5.5)
    open_count              INTEGER NOT NULL DEFAULT 1,
    prior_resolved_at       TEXT,               -- previous cycle — feeds the recurrence trigger
    prior_resolving_commit  TEXT,               -- cited verbatim in the regressed_after_resolution L2
    last_occurrence_at      TEXT NOT NULL
, owner_assigned_at TEXT);
CREATE TABLE flake_debt_due (     -- the drain's work list: one row per (test, observation) owed an open_debt call
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    test_id             TEXT    NOT NULL,           -- never UNKNOWN_TEST_ID
    project_id          TEXT    NOT NULL,
    observed_at         TEXT    NOT NULL,           -- canonical ISO-8601 UTC, as flake_occurrence.observed_at
    call_site           TEXT    NOT NULL,           -- FlakeCallSite
    head                TEXT,                       -- the evidence's head (merge sha); NULL = unknown: no stale-head check
    observing_task_id   TEXT,
    context             TEXT    NOT NULL DEFAULT '{}',  -- JSON; '{}' until ε1 gives it meaning
    enqueued_at         TEXT    NOT NULL,           -- LEDGER-OWNED wall clock; the age the 30-minute bound reads
    attempts            INTEGER NOT NULL DEFAULT 0,
    next_attempt_at     TEXT    NOT NULL,           -- = enqueued_at until the first failed attempt
    last_error          TEXT,                       -- a flake_debt_drain.DueFailure value
    escalation_id       TEXT                        -- the stale-item escalation that named this item
);
CREATE UNIQUE INDEX idx_flake_occurrence_dedup
    ON flake_occurrence(test_id, observed_at, call_site);
CREATE INDEX idx_flake_occurrence_observed
    ON flake_occurrence(observed_at);
CREATE UNIQUE INDEX idx_flake_debt_due_dedup
    ON flake_debt_due(test_id, observed_at, call_site);
CREATE TABLE shadow_cells (
    cell_id         TEXT PRIMARY KEY,
    parent_cell_id  TEXT,
    project_id      TEXT NOT NULL,
    task_id         TEXT NOT NULL,
    shape           TEXT NOT NULL,
    candidate       TEXT NOT NULL,
    incumbent       TEXT NOT NULL,
    stratum         TEXT NOT NULL,
    base_sha        TEXT NOT NULL,
    worktree_path   TEXT,
    plan_source     TEXT,
    state           TEXT NOT NULL,
    reason          TEXT,
    reference_kind  TEXT,
    reference_sha   TEXT,
    result_path     TEXT,
    cost_usd        REAL NOT NULL DEFAULT 0,
    cost_credits    REAL NOT NULL DEFAULT 0,
    cost_basis      TEXT NOT NULL,
    run_id          TEXT,
    opened_at       TEXT NOT NULL,
    running_at      TEXT,
    run_ended_at    TEXT,
    settled_at      TEXT,
    settle_deadline TEXT NOT NULL,
    owner           TEXT NOT NULL DEFAULT 'shadow_coordinator', configured_model TEXT CHECK (configured_model IS NULL OR trim(configured_model, char(32, 9, 10, 13)) <> ''), served_model TEXT CHECK (served_model IS NULL OR trim(served_model, char(32, 9, 10, 13)) <> ''), escalation_id TEXT, tip_sha TEXT,
    CHECK (state NOT IN ('cap_excluded', 'expired', 'failed')
           OR trim(coalesce(reason, ''), char(32, 9, 10, 13)) <> ''),
    CHECK (cost_basis <> 'metered' OR cost_credits = 0),
    CHECK (cost_usd >= 0 AND cost_credits >= 0),
    CHECK (trim(owner, char(32, 9, 10, 13)) <> ''),
    CHECK (parent_cell_id IS NULL OR parent_cell_id <> cell_id)
);
CREATE INDEX idx_shadow_cells_project_state
    ON shadow_cells(project_id, state);
CREATE TABLE shadow_storm (
    project_id  TEXT PRIMARY KEY,
    cause       TEXT,
    detail      TEXT,
    paused_at   TEXT,
    resumed_at  TEXT,
    CHECK ((cause IS NULL) = (paused_at IS NULL))
);
CREATE TABLE digest_window (
    singleton      INTEGER PRIMARY KEY CHECK (singleton = 1),
    window_end_iso TEXT NOT NULL
);
CREATE UNIQUE INDEX idx_shadow_cells_one_per_key ON shadow_cells(project_id, task_id, shape, candidate, coalesce(escalation_id, ''));
