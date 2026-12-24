#!/usr/bin/env bash
set -euo pipefail

# Restart every running orchestrator-*.service user unit, or the one named by
# --only, and verify a fresh ActiveEnterTimestampMonotonic for each.
#
# All orchestrator units run the same orchestrator package from this repo, so
# a change to orchestrator/src must be deployed by restarting all of them —
# not only orchestrator-dark-factory. restart-orchestrator.sh restarts one unit
# with no merge drain; for a drained single-unit restart use
# `--drain --only UNIT` here.
#
# INTENDED CALLER: an operator shell, or a task_kind='deterministic' deploy
# task's `before_done.script` with target_unit='orchestrator-dark-factory.service'.
# Because the unit list includes the dark-factory orchestrator itself, the
# deploy task MUST set target_unit to the dark-factory unit so the
# DeterministicRunner routes execution through its cgroup-escaping detached
# `systemd-run --user` path (deterministic_runner.py,
# _default_schedule_detached_restart; done = 'scheduled'). A BLOCKING
# invocation from inside any orchestrator's own cgroup would be killed
# mid-script under KillMode=control-group — same constraint documented in
# restart-orchestrator.sh, extended here to every unit in the list.
#
# Defensive ordering: the invoking orchestrator's own unit (default
# orchestrator-dark-factory.service, override via SELF_UNIT) is gated and
# restarted LAST, in a batch of its own that starts only once every other
# unit has completed, so if this script is ever mistakenly run blocking from
# inside that unit, every other orchestrator still gets restarted before the
# caller dies. Every restart, SELF's included, runs as a background restart
# job, at most ORCH_RESTART_CONCURRENCY at a time, on every sweep; SELF's is
# the one restart job of its own batch.
#
# Usage:
#   restart-all-orchestrators.sh [--drain] [--only UNIT] [--lease-wait SECS]
#
# Exit codes: 0 = every selected unit verified fresh, or nothing to restart;
# 1 = an unknown argument, a failed verify or an unreadable monotonic clock;
# 2 = --only or --lease-wait usage error, an ORCH_RESTART_CONCURRENCY that is
# not a whole number from 1 to 999, or a --drain knob that is not a whole
# number of seconds; 70 = the fleet_coordination CLI
# failed while resolving the fleet paths (nothing was written or locked);
# 75 = another orchestrator-fleet sweep holds the sweep lock, or a live
# pre-S24-gamma lease names a running sweep.
#
# ONE SWEEP PER TIER: the sweep holds a kernel flock on the orchestrator-fleet
# sweep lock (shared/src/shared/fleet_coordination.py::sweep_lock) from before
# it records its lease entry until it exits, SIGKILL included. A second sweep
# waits up to --lease-wait SECS for it (default 5, capped at the tier's lease
# max-age) and is otherwise refused with 75, printing the holder's line. A
# deliberate deploy that must follow a running sweep passes a longer wait.
#
# --only UNIT restricts the sweep to that one running unit; how it is gated
# (--drain), restarted and verified is unchanged. It still takes the sweep
# lock, so it never overlaps a fleet sweep, but does not stamp the
# fleet-deploy clock, which means the whole fleet redeployed. A UNIT that is
# not a running orchestrator-*.service, or a malformed --only, exits 2 having
# restarted nothing.
#
# --drain enables the per-unit merge-drain gate (task 2397, γ of the
# orchestrator fleet-redeploy PRD): before restarting each unit, its
# α-produced (task 2395) merge-idle heartbeat
# (orchestrator/src/orchestrator/fleet_heartbeat.py) is read via
# scripts/drain_check.py, classified into idle/busy/stale/absent (plus
# verifying/overdue/refused, see the two-stage drain below). Two
# deliberately-opposite fail directions:
#   - busy (fresh, mid-merge): restart is DEFERRED — rechecked every
#     ORCH_DRAIN_POLL_INTERVAL_SECS — until the unit drains (goes idle) or
#     ORCH_RESTART_FORCE_FIRE_AFTER_SECS elapses, at which point the restart
#     is FORCED anyway (one re-verified merge accepted; recover_pending_merges
#     makes this crash-safe). Fails toward PROTECTING the merge. If a
#     deferred unit's heartbeat itself goes stale/absent mid-wait (e.g. it
#     crashed while mid-merge and stopped heartbeating), it is NOT held for
#     the rest of the busy grace — a dead unit isn't merging, so it drops
#     into the shorter stale/absent handling below instead.
#   - stale/absent (heartbeat missing, unreadable, or too old): given a
#     shorter ORCH_DRAIN_UNKNOWN_GRACE_SECS grace to start reporting,
#     rechecked every ORCH_DRAIN_POLL_INTERVAL_SECS; a fresh idle/busy
#     reading that appears during the grace re-classifies into the idle/busy
#     handling above, and if the heartbeat is still stale/absent once the
#     grace elapses, the restart proceeds anyway. Fails toward CONVERGENCE
#     (the opposite direction from busy — a not-reporting unit must not block
#     the fleet restart forever).
# Without --drain there is no gate and zero heartbeat reads: every unit is
# ready at once and restarted at most ORCH_RESTART_CONCURRENCY at a time,
# SELF last.
#
# TWO-STAGE DRAIN (task 5371), PER UNIT (task 7297), CONCURRENT (task 7314):
# "busy" above only says the merge QUEUE is non-empty, which on a
# permanently-loaded unit is always, so the gate used to wait out the whole
# busy grace and then kill whatever merge verify was running. Under --drain
# the sweep therefore also asks each unit to stop STARTING merge verifies, and
# waits for the ones already running to finish. Both stages (drain_gate) run
# for every non-SELF unit concurrently from sweep start, each in a background
# gate job of the main shell's job table (sweep_batch); a unit is restarted as
# soon as its own gate clears and a restart slot is free. Its lane is halted
# from its own request to its own restart, and SELF keeps admitting merges
# until every other unit is done:
#   - Stage A: write the unit's drain request <fleet_dir>/<unit>.drain.json.
#     The orchestrator's 15 s merge-heartbeat service reads its own request,
#     halts merge admission and acknowledges it in its heartbeat.
#   - Stage B: poll the heartbeat with the unit's requested_ts. verifying (a
#     merge verify is still inside its own deadline) is awaited WITHOUT the busy
#     grace, up to ORCH_DRAIN_VERIFY_MAX_WAIT_SECS counted from this unit's own
#     request, and never past the sweep-wide ceiling below; idle (acknowledged,
#     halted, nothing in flight) resumes; overdue (every in-flight verify is
#     past its own command timeout, so it is about to be killed regardless)
#     restarts at once; refused (the unit examined the
#     request and declined it) drops that unit back to the merge-idle gate
#     above. A unit still running pre-5371 code cannot see the request, and
#     keeps the merge-idle gate unchanged. Until a unit acknowledges, its
#     request reads busy, so each unit's first poll usually defers once.
# SWEEP-WIDE CEILING: ORCH_DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS, counted from
# sweep start, bounds verify-awaiting across the whole sweep so that it ends
# inside the fleet lease max-age; its derivation is at its assignment below.
# Each gate that finds it spent prints its own line naming its unit: a unit
# being awaited is restarted at once, and a unit whose gate opens later (SELF)
# still gets its drain request but is restarted at its first acknowledged
# poll: idle as usual, verifying at once instead of awaited (busy keeps its
# own bound). Unset, the ceiling is derived at sweep start from the number of
# units the sweep restarts, ORCH_RESTART_CONCURRENCY and the lease max-age, so
# a fleet that grows a unit gets a lower ceiling and a higher cap a higher
# one. A killed verify is the accepted price; an overrun lease only reads
# OVERRUN and never lets a second sweep start.
# What the halt protects is per unit by construction: no new merge starts on a
# unit between its request and its restart. drain_check.py classifies one
# unit's OWN verifies, wherever they run, and a restart kills only that unit's
# verifies; no unit's restart ever waits on another unit's verify. Concurrent
# gates therefore differ from 5371's first shape, which halted every unit up
# front and restarted them in order: each unit is restarted when its own gate
# clears, so its halt never spans another unit's wait (that first shape halted
# dark-factory for 2 h 13 m on 2026-10-20).
# A unit's request is removed right after its restart, success or failure.
# The EXIT trap first ends every gate and restart job still running, then
# removes any request still carrying this sweep's pid -- never another
# sweep's. An orchestrator also drops a request whose sweep pid is dead, so a
# SIGKILLed sweep cannot leave a merge lane halted. A SIGKILLed sweep's jobs
# keep the sweep lock (an inherited fd 9): each gate job until it notices the
# sweep is gone and abandons, removing its own request, at most one poll
# interval later; each restart job in flight until its verify ends, at most
# VERIFY_TIMEOUT + VERIFY_GRACE after the stop.
#
# Env knobs (all optional, ${VAR:-default} style):
#   ORCH_RESTART_CONCURRENCY              the most restart jobs in flight at
#                                         once, on every sweep, a whole number
#                                         from 1 to 999 (default: 2:
#                                         each restart runs crash recovery,
#                                         warm-lane prewarm and a first
#                                         scheduler tick, so cold starts are
#                                         not stacked)
#   ORCH_FLEET_DIR, ORCH_FLEET_DEPLOY_CLOCK, ORCH_FLEET_LEASE
#                                         the fleet heartbeat dir, the deploy
#                                         clock and the lease (whose sibling
#                                         is the sweep lock); their defaults
#                                         live in
#                                         shared/src/shared/fleet_coordination.py
#   ORCH_RESTART_FORCE_FIRE_AFTER_SECS    busy-grace before a forced restart
#                                         (default: 600 = 10m, permanent for
#                                         the legacy merge-idle gate -- see the
#                                         note at its assignment below)
#   ORCH_DRAIN_FRESH_WINDOW_SECS          heartbeat freshness window
#                                         (default: 120 = 2x run-loop tick)
#   ORCH_DRAIN_POLL_INTERVAL_SECS         re-check interval while deferring
#                                         (busy) or awaiting a stale/absent
#                                         heartbeat (default: 30)
#   ORCH_DRAIN_UNKNOWN_GRACE_SECS         grace for a stale/absent heartbeat
#                                         before proceeding anyway (default: 120)
#   ORCH_FLEET_LEASE_MAX_AGE_SECS         the age past which readers report
#                                         this sweep OVERRUN, and the cap on
#                                         --lease-wait (default: 14400 = 4h)
#   ORCH_DRAIN_POLL_TRACE_FILE            append one <verdict>\t<unit> line per
#                                         drain poll to this file (default:
#                                         unset = off; no other behaviour
#                                         changes)
#   ORCH_DRAIN_VERIFY_MAX_WAIT_SECS       cap on awaiting one unit's in-flight
#                                         merge verifies, counted from that
#                                         unit's own drain request, after which
#                                         it is restarted anyway (default:
#                                         11400 = 10800, the longest configured
#                                         merge-verify command timeout, + 600)
#   ORCH_DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS sweep-wide ceiling on verify-awaiting,
#                                         counted from sweep start (default:
#                                         derived at sweep start from the unit
#                                         count, ORCH_RESTART_CONCURRENCY and
#                                         the lease max-age, see its
#                                         assignment below)
#   ORCH_RESTART_MONOTONIC_CLOCK          file whose first field is seconds on a
#                                         monotonic clock; every deadline in
#                                         this script is measured on it
#                                         (default: /proc/uptime)

FIELDS="MainPID,ActiveState,ActiveEnterTimestamp,ActiveEnterTimestampMonotonic"
VERIFY_TIMEOUT="${RESTART_VERIFY_TIMEOUT:-30}"
# Grace re-probe window (task 2961): the fleet's slowest-draining unit
# (long merge-verifies, warm-lane drop-in -- reify in practice) can have its
# restart job superseded/canceled and re-run by systemd's own supervision
# AFTER VERIFY_TIMEOUT already expired, which previously made
# restart_and_verify() declare the unit FAILED (and the caller escalate
# critical) seconds before the unit actually came up fresh. Give a unit that
# is still not fresh at the VERIFY_TIMEOUT deadline this many additional
# seconds to re-probe into before genuinely declaring it failed.
#
# Latency tradeoff (amend, task 2961): restart_and_verify() runs once per
# unit, in waves of at most RESTART_CONCURRENCY (task 7314), so a
# genuinely-dead unit now costs VERIFY_TIMEOUT + VERIFY_GRACE (default 30s +
# 120s) to surface as a failure, and a whole-fleet outage (e.g. a host reboot
# with every unit down) adds ~VERIFY_GRACE per wave of dead units before the
# caller can escalate. Confirmed acceptable against the
# fleet-deploy cadence, so the 120s default is deliberately kept:
#   1. The escalating callers (deploy task before_done.script, merge-landed
#      coordinator, watchdog backstop) fire this script DETACHED via
#      `systemd-run --user ... --collect` (service_restart.py) -- a Type=simple
#      transient unit with no runtime timeout -- so the extra grace only DELAYS
#      a genuine FAILED verdict; it never manufactures a new kill/timeout.
#   2. This same chokepoint's --drain gate already tolerates
#      ORCH_RESTART_FORCE_FIRE_AFTER_SECS (default 600s = 10m; 4500s = 75m
#      until 2026-08-26) of deferral PER busy unit, so the
#      caller already budgets for a multiple of the added ~120s/unit for the
#      (rarer) dead-unit case. Point 1 is what actually makes this safe: the
#      callers are detached with no runtime timeout, so the added grace only
#      DELAYS a genuine FAILED verdict either way.
#   3. The fleet redeploy re-fires at most once per
#      orchestrator_restart_min_interval_secs (default 28800s = 8h), so even a
#      ~7-unit outage's added latency, ~VERIFY_GRACE per wave (~8m in 4 waves
#      at the default cap of 2, ~14m at a cap of 1), is <4% of one interval and
#      only postpones an escalation that is not time-critical (a dead fleet
#      stays dead until repaired regardless).
# A cumulative per-run grace cap was considered and deliberately NOT added: it
# could starve a legitimately slow-draining unit restarted late in the run of
# its full grace, reintroducing the exact false-FAILED escalation this fixes.
VERIFY_GRACE="${RESTART_VERIFY_GRACE_SECS:-120}"
RESTART_CONCURRENCY="${ORCH_RESTART_CONCURRENCY:-2}"
SELF_UNIT="${SELF_UNIT:-orchestrator-dark-factory.service}"
MONOTONIC_CLOCK_FILE="${ORCH_RESTART_MONOTONIC_CLOCK:-/proc/uptime}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(dirname "$SCRIPT_DIR")"
# --lease-wait's default; capped at the tier's lease max-age once it is known.
LEASE_WAIT_SECS=5
# Busy grace of the LEGACY merge-idle gate: 600s = 10m is the settled, permanent
# value (it was 4500 = 75m until 2026-08-26). Since task 5371 it governs only
# pre-5371 units and units whose drain request is refused or unwritable, which
# are deferred while merge-busy and force-restarted once it elapses. A unit that
# has acknowledged its drain request and reports a merge verify in flight
# (verdict verifying) is awaited under the two-stage drain above, never
# force-restarted at this grace. The collision that motivated shrinking it (a
# permanently-busy unit stretching every sweep and letting a second redeploy
# fire) is history: the backstop head start (task 4754) and the in-flight fleet
# lease (task 4755) are live. The value is load-bearing for the sweep-wide
# ceiling's derivation below: DRAIN_SWEEP_IN_PROGRESS_UNIT_SECS counts this
# 600s inside its 840s gate share, so raising it means raising that term with
# it, or a sweep can outlast the fleet lease max-age.
# TRADE-OFF: a genuinely mid-merge legacy-gate unit gets 10m before it is
# force-restarted. I9 keeps that crash-safe (recover_pending_merges), but a
# long verify can lose more work.
FORCE_FIRE_AFTER_SECS="${ORCH_RESTART_FORCE_FIRE_AFTER_SECS:-600}"
DRAIN_FRESH_WINDOW_SECS="${ORCH_DRAIN_FRESH_WINDOW_SECS:-120}"
DRAIN_POLL_INTERVAL_SECS="${ORCH_DRAIN_POLL_INTERVAL_SECS:-30}"
DRAIN_UNKNOWN_GRACE_SECS="${ORCH_DRAIN_UNKNOWN_GRACE_SECS:-120}"
DRAIN_POLL_TRACE_FILE="${ORCH_DRAIN_POLL_TRACE_FILE:-}"
DRAIN_VERIFY_MAX_WAIT_SECS="${ORCH_DRAIN_VERIFY_MAX_WAIT_SECS:-11400}"
# The sweep-wide ceiling is derived to fit under the fleet lease max-age,
# LEASE_MAX_AGE, read from `shared.fleet_coordination lease max-age --tier
# orchestrator-fleet` after argument parsing (its default lives in
# shared/src/shared/fleet_coordination.py::LEASE_MAX_AGE_SECS) -- this is the
# one home of that arithmetic. A sweep that outlasts the lease only reads
# OVERRUN; the sweep lock, not the age, keeps a second sweep out. Two
# per-unit costs, with a restart of TimeoutStopSec 90 + VERIFY_TIMEOUT 30 +
# VERIFY_GRACE 120 = 240s:
#   - DRAIN_SWEEP_IN_PROGRESS_UNIT_SECS = 1080s for a unit whose gate is
#     running when the ceiling elapses: one that never acknowledges spends a
#     120s opening stale grace, its 600s busy grace and a final 120s stale
#     re-probe, 840s of gate, then its 240s restart. A verifying unit is
#     caught sooner: within one poll + one stale re-probe, 150s.
#   - DRAIN_SWEEP_LATER_UNIT_SECS = 420s for a unit whose gate opens after the
#     ceiling elapsed: two 30s polls to see its acknowledgement, one 120s
#     stale re-probe and the 240s restart.
# Past the ceiling, with c = RESTART_CONCURRENCY and k = n - 1 for the n units
# this sweep restarts: every non-SELF unit's gate is already running (they
# all start at sweep start), so those gates overlap and each ends within the
# 840s gate share; their restarts then queue in waves of at most c, ceil(k/c)
# x 240s; SELF, whose gate opens only after every other unit, is a later unit
# at 420s. That worst case, 840 + ceil(k/c) x 240 + 420 (or 840 + ceil(n/c) x
# 240 with no SELF), never exceeds 1080 + ceil(k/c) x 420, because
# ceil(k/c) >= 1 whenever k >= 1. When the knob is unset,
# drain_sweep_safe_ceiling computes that closed form at sweep start:
#   LEASE_MAX_AGE - DRAIN_SWEEP_IN_PROGRESS_UNIT_SECS
#     - ceil((n - 1) / c) x DRAIN_SWEEP_LATER_UNIT_SECS, clamped at 0;
# 14400 - 1080 - 4 x 420 = 11640 at 8 units with c = 2; c = 1 gives back the
# serial 14400 - 1080 - 7 x 420 = 10380. The lease max-age stays 14400: this
# derivation is what keeps a sweep inside it. A set knob above the derived
# value draws a WARNING and still governs.
# Residual: a later unit that never acknowledges while merge-busy (pre-5371
# code, a refused request, or an unwritable request) waits out its busy grace
# instead of two polls, up to ~660s more each.
DRAIN_SWEEP_IN_PROGRESS_UNIT_SECS=1080
DRAIN_SWEEP_LATER_UNIT_SECS=420
DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS="${ORCH_DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS:-}"
# Every ORCH_* seconds knob that only the --drain gate reads, by a [[ -ge ]]
# comparison or as drain_check.py --fresh-window; drain_knobs_valid refuses a
# --drain sweep if any is malformed. RESTART_VERIFY_TIMEOUT and
# RESTART_VERIFY_GRACE_SECS are left out because a plain sweep reads them too,
# and validation runs only under --drain.
readonly DRAIN_WHOLE_SECONDS_KNOBS=(
    ORCH_RESTART_FORCE_FIRE_AFTER_SECS
    ORCH_DRAIN_FRESH_WINDOW_SECS
    ORCH_DRAIN_POLL_INTERVAL_SECS
    ORCH_DRAIN_UNKNOWN_GRACE_SECS
    ORCH_DRAIN_VERIFY_MAX_WAIT_SECS
    ORCH_DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS
)
# Sweep state written by drain_request_write and read by drain_check_verdict:
# the requested_ts this sweep wrote for each unit (cleared for a unit that
# refuses it).
declare -A DRAIN_REQUESTED_TS=()
# The sweep-wide ceiling's clock, stamped once before the first batch and
# inherited by every gate job, and whether drain_sweep_ceiling_announce has
# already printed its line -- per gate job, since each job has its own copy.
DRAIN_SWEEP_STARTED_AT=0
DRAIN_SWEEP_CEILING_ANNOUNCED=0
# The main shell's job table: the unit and kind (gate | restart) of every
# background job sweep_batch has launched and not yet reaped, keyed by pid.
# Global so that the EXIT trap can reach it.
declare -A JOB_UNIT=()
declare -A JOB_KIND=()
# A restart job's exit status for "restarted, but not verified fresh", which
# the sweep records as a failure. Any other non-zero status (monotonic_secs's
# exit 1, a signal) ends the sweep.
readonly RESTART_JOB_UNVERIFIED=3
# The BASH_SUBSHELL depth of the gate job's own shell, set by gate_job; the
# one depth at which drain_await_fresh may run.
_DRAIN_GATE_SHELL_DEPTH=-1
# The job-exit report pipe, opened read-write before the first batch: each job
# writes its pid to it as it exits, and sweep_batch blocks reading it. Not
# `wait -n`: measured on bash 5.2.21, a job that exits before `wait -n` is
# called has already left the job table, so `wait -n` returns 127 without it
# (with or without pid arguments), while `wait PID` still reports its status.
JOB_DONE_FD=""
# How often reap_next_job also probes every job for liveness, the backstop for
# a job killed by a signal from outside, which exits without reporting.
readonly JOB_LIVENESS_POLL_SECS=5
# The current batch's units in flight, in ordered_units order: each from its
# gate entry to the end of its restart job. Set by sweep_batch, shrunk by
# restart_job_done, published to the lease by both.
SWEEP_IN_FLIGHT=()
# reap_next_job's return channel, never captured through `$(...)`.
_REAPED_PID=""
_REAPED_STATUS=0
# Return channel for drain_await_fresh -- never declare 'local' anywhere
# (full contract and incident rationale live in drain_await_fresh's own
# docstring, task 3852).
_DRAIN_VERDICT=""

# The lease, CLI, knob and trap helpers are defined HERE, above the argument parser,
# while every other function is defined below it: the path resolution right
# after parsing needs fleet_cli, the EXIT trap armed after it needs
# lease_release, and the knob checks under that trap need
# restart_concurrency_valid and drain_knobs_valid.
# scripts/tests/test_restart_all_orchestrators.py pins the order
# parse -> resolve -> trap -> knob check -> flock -> lease acquire -> enumerate.

is_whole_seconds() {
    # A decimal count of seconds: no sign, no fraction, and no leading zero,
    # which bash arithmetic would read as octal.
    [[ "$1" =~ ^(0|[1-9][0-9]*)$ ]]
}

drain_knobs_valid() {
    # Reports every DRAIN_WHOLE_SECONDS_KNOBS entry set to a value that is not
    # a whole number of seconds, then returns 1 if there was any. Empty means
    # the default, as in the ${VAR:-default} assignments. It returns rather
    # than exits: the caller decides, under the EXIT trap.
    local knob value valid=0
    for knob in "${DRAIN_WHOLE_SECONDS_KNOBS[@]}"; do
        value="${!knob:-}"
        if [[ -n "$value" ]] && ! is_whole_seconds "$value"; then
            echo "ERROR: ${knob}='${value}' is not a whole number of seconds; refusing the --drain sweep" >&2
            valid=1
        fi
    done
    return "$valid"
}

restart_concurrency_valid() {
    # A decimal count from 1 to 999: no sign, fraction, whitespace or leading
    # zero, and never past what bash arithmetic can compare (a 19-digit value
    # wraps negative, so no restart would ever be dispatched). Returns rather
    # than exits, like drain_knobs_valid.
    if [[ ! "$RESTART_CONCURRENCY" =~ ^[1-9][0-9]{0,2}$ ]]; then
        echo "ERROR: ORCH_RESTART_CONCURRENCY='${RESTART_CONCURRENCY}' is not a whole number from 1 to 999; refusing the sweep" >&2
        return 1
    fi
}

# Return channel for fleet_cli -- set as module globals, never captured
# through `local x="$(...)"`, which would hide the status (drain_await_fresh's
# convention).
_FLEET_CLI_OUT=""
_FLEET_CLI_STATUS=0

fleet_coordination() {
    PYTHONPATH="$REPO_DIR/shared/src${PYTHONPATH:+:$PYTHONPATH}" python3 -m shared.fleet_coordination "$@"
}

fleet_cli() {
    # $1 = the statuses the verb may return, |-separated; the rest = CLI argv.
    # Any other status is a broken CLI (an ImportError after a bad merge, say):
    # its stderr has already passed through, and the sweep ends with 70.
    local accepted="$1"
    shift
    _FLEET_CLI_STATUS=0
    _FLEET_CLI_OUT="$(fleet_coordination "$@")" || _FLEET_CLI_STATUS=$?
    if [[ "|${accepted}|" != *"|${_FLEET_CLI_STATUS}|"* ]]; then
        echo "ERROR: fleet_coordination CLI ${1:-} ${2:-} exited ${_FLEET_CLI_STATUS}" >&2
        exit 70
    fi
}

lease_release() {
    # The CLI removes the entry only while it still names this pid (L5), so a
    # refused sweep or one whose entry was displaced leaves the holder's alone.
    # `|| true`: this runs in the EXIT trap, where neither a refusal nor a
    # broken CLI may replace the status the sweep earned.
    fleet_coordination lease release --tier orchestrator-fleet --pid "$$" || true
    return 0
}

drain_request_path() {
    # $1 = unit name.  Mirrors orchestrator.fleet_drain.drain_request_path.
    printf '%s/%s.drain.json' "$FLEET_DIR" "$1"
}

drain_request_write() {
    # $1 = unit name.  Writes the unit's drain request atomically (mktemp
    # sibling + `mv -f`, like stamp_fleet_deploy_clock) and records its
    # requested_ts in DRAIN_REQUESTED_TS.
    #
    # The body is the contract orchestrator.fleet_drain reads: exactly the keys
    # unit, invocation_id, sweep_pid, requested_ts. invocation_id identifies ONE
    # incarnation of the unit (systemd exports the same value to every process
    # of that service run as $INVOCATION_ID), so a request meant for the
    # process this sweep is about to replace is inert in its successor. An
    # empty or malformed InvocationID is still written, as "": the unit then
    # refuses the request with invocation_mismatch and falls back to the
    # merge-idle gate, visibly, instead of this sweep silently skipping it.
    #
    # Returns non-zero, having recorded nothing, if the file cannot be written.
    # Every step is chained with `||` because the caller invokes this from an
    # `if`, where `set -e` is off.
    local unit="$1"
    local invocation_id requested_ts tmp_file
    invocation_id="$(systemctl --user show -p InvocationID --value "$unit" 2>/dev/null)" || true
    if [[ ! "$invocation_id" =~ ^[0-9a-f]{32}$ ]]; then
        invocation_id=""
    fi
    requested_ts="$(date +%s)" || return 1
    mkdir -p "$FLEET_DIR" || return 1
    tmp_file="$(mktemp "$FLEET_DIR/.${unit}.drain.XXXXXX")" || return 1
    printf '{"unit": "%s", "invocation_id": "%s", "sweep_pid": %s, "requested_ts": %s}\n' \
        "$unit" "$invocation_id" "$$" "$requested_ts" > "$tmp_file" || return 1
    mv -f "$tmp_file" "$(drain_request_path "$unit")" || return 1
    DRAIN_REQUESTED_TS["$unit"]="$requested_ts"
}

drain_request_release() {
    # $1 = path of a drain request.  Removes it ONLY if this sweep wrote it,
    # for exactly the reason lease_release checks its pid: a request of another
    # sweep's is its to remove, and an unconditional `rm -f` here would lift
    # the admission halt that sweep is still waiting on.  Matched against the
    # format drain_request_write emits.  Never fails (it runs in the EXIT trap,
    # where a non-zero status would replace the sweep's own).
    if grep -q "\"sweep_pid\": $$," "$1" 2>/dev/null; then
        rm -f "$1"
    elif [[ -e "$1" ]]; then
        echo "leaving the drain request ${1} in place: it belongs to another sweep, not to pid $$" >&2
    fi
    return 0
}

drain_requests_release_all() {
    # Every request in the fleet dir this sweep wrote, whether or not it got as
    # far as recording it -- globbed rather than read from DRAIN_REQUESTED_TS so
    # a sweep killed between a write and its bookkeeping still cleans up.
    # Only under --drain: a plain sweep wrote none and reads nothing here.
    local request
    if [[ $DRAIN_ENABLED -eq 1 ]]; then
        for request in "$FLEET_DIR"/*.drain.json; do
            if [[ -e "$request" ]]; then
                drain_request_release "$request"
            fi
        done
    fi
    return 0
}

sweep_jobs_kill() {
    # Ends every job sweep_batch launched and has not reaped.  Each job's
    # children (a `sleep`, a `python3`) first, while they can still be found
    # by parent pid, then the job, then a wait for it.  A job's traps are the
    # defaults, so TERM ends it at once, mid-`sleep` included.  `pkill -P`
    # matches by parent pid, not by a -f pattern, so it cannot match itself.
    # Never fails: it runs in the EXIT trap.
    local pid
    for pid in "${!JOB_UNIT[@]}"; do
        pkill -TERM -P "$pid" 2>/dev/null || true
        kill -TERM "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    done
    return 0
}

release_sweep_state() {
    # The EXIT trap.  Jobs first, so no gate can re-write a request after the
    # release; requests before the lease, so no halt outlives the lease entry
    # that says a sweep is running.
    sweep_jobs_kill
    drain_requests_release_all
    lease_release
}

USAGE="usage: restart-all-orchestrators.sh [--drain] [--only UNIT] [--lease-wait SECS]"
DRAIN_ENABLED=0
ONLY_UNIT=""
while [[ $# -gt 0 ]]; do
    case "$1" in
        --drain)
            DRAIN_ENABLED=1
            shift
            ;;
        --only)
            if [[ $# -ge 2 && -n "$2" && -z "$ONLY_UNIT" ]]; then
                ONLY_UNIT="$2"
                shift 2
            else
                echo "ERROR: --only takes exactly one UNIT, once" >&2
                echo "$USAGE" >&2
                exit 2
            fi
            ;;
        --lease-wait)
            if [[ $# -ge 2 ]] && is_whole_seconds "$2"; then
                LEASE_WAIT_SECS="$2"
                shift 2
            else
                echo "ERROR: --lease-wait takes a non-negative integer SECS" >&2
                echo "$USAGE" >&2
                exit 2
            fi
            ;;
        *)
            echo "ERROR: unexpected argument: $1" >&2
            exit 1
            ;;
    esac
done

# Fleet state is machine-global (S24 decision 5): every path, and the bound
# on --lease-wait, comes from the one module that owns them, before anything
# is written or locked.
fleet_cli 0 path heartbeat-dir
FLEET_DIR="$_FLEET_CLI_OUT"
fleet_cli 0 path deploy-clock --tier orchestrator-fleet
CLOCK_FILE="$_FLEET_CLI_OUT"
fleet_cli 0 path sweep-lock --tier orchestrator-fleet
SWEEP_LOCK="$_FLEET_CLI_OUT"
fleet_cli 0 lease max-age --tier orchestrator-fleet
LEASE_MAX_AGE="$_FLEET_CLI_OUT"
if [[ $LEASE_WAIT_SECS -gt $LEASE_MAX_AGE ]]; then
    echo "capping --lease-wait ${LEASE_WAIT_SECS} at the orchestrator-fleet lease max-age, ${LEASE_MAX_AGE}s" >&2
    LEASE_WAIT_SECS="$LEASE_MAX_AGE"
fi

# Trap, then lock, then entry. The traps come first so every later exit, the
# refusals included, routes through the release; a refused run's release
# leaves the holder's entry alone (it is not this pid's). TERM and INT are
# trapped so a signalled sweep runs the EXIT trap at all. SIGKILL strands the
# entry, but the kernel drops the lock with the last descriptor, so the next
# sweep proceeds and displaces it.
# The knob refusals sit under the traps and before the lock: nothing is
# locked or written yet, so the trap's release is a no-op there.
trap release_sweep_state EXIT
trap 'exit 143' TERM
trap 'exit 130' INT
if ! restart_concurrency_valid; then
    exit 2
fi
if [[ $DRAIN_ENABLED -eq 1 ]] && ! drain_knobs_valid; then
    exit 2
fi
mkdir -p "$(dirname "$SWEEP_LOCK")"
exec 9>"$SWEEP_LOCK"
if ! flock -w "$LEASE_WAIT_SECS" 9; then
    echo "REFUSED: another orchestrator-fleet sweep holds ${SWEEP_LOCK}" >&2
    fleet_cli 0 lease show --tier orchestrator-fleet
    echo "$_FLEET_CLI_OUT" >&2
    exit 75
fi
# Unconditional, not only under --drain: a non-drain sweep, or an --only run,
# is still a fleet restart that the other tiers must not stack on top of.
fleet_cli "0|75" lease acquire --tier orchestrator-fleet --pid "$$"
if [[ $_FLEET_CLI_STATUS -eq 75 ]]; then
    exit 75
fi

monotonic_secs() {
    # MONOTONIC_CLOCK_FILE's first field, truncated to whole seconds. A last
    # line with no newline still reads; a reading that is not a decimal count
    # bash arithmetic reads as such (unreadable, empty, non-numeric, or with a
    # leading zero, which it reads as octal) is refused. A wait has no deadline
    # without its clock, so every caller ends the sweep on a refusal:
    # `now="$(monotonic_secs)" || exit 1`.
    local reading=""
    read -r reading _ < "$MONOTONIC_CLOCK_FILE" || true
    reading="${reading%%.*}"
    if ! is_whole_seconds "$reading"; then
        echo "ERROR: cannot read a seconds count from monotonic clock ${MONOTONIC_CLOCK_FILE}" >&2
        return 1
    fi
    printf '%s\n' "$reading"
}

read_field() {
    # $1 = `systemctl show` output blob, $2 = field name
    printf '%s\n' "$1" | grep "^$2=" | cut -d= -f2-
}

get_state() {
    # $1 = unit name
    systemctl --user show -p "$FIELDS" "$1"
}

restart_and_verify() {
    # $1 = unit name.  Returns 0 on verified-fresh restart, 1 otherwise.
    # Every line names the unit and is printed whole: two restart jobs share
    # stdout, so partial lines would interleave.
    local unit="$1"
    local baseline baseline_pid baseline_mono state pid active mono deadline now
    baseline="$(get_state "$unit")"
    baseline_pid="$(read_field "$baseline" MainPID)"
    baseline_mono="$(read_field "$baseline" ActiveEnterTimestampMonotonic)"

    echo "Restarting ${unit} (baseline MainPID=${baseline_pid})..."
    systemctl --user restart "$unit"

    echo "Verifying fresh start for ${unit}..."
    now="$(monotonic_secs)" || exit 1
    deadline=$(( now + VERIFY_TIMEOUT ))
    while [[ $now -lt $deadline ]]; do
        state="$(get_state "$unit")"
        pid="$(read_field "$state" MainPID)"
        active="$(read_field "$state" ActiveState)"
        mono="$(read_field "$state" ActiveEnterTimestampMonotonic)"
        # ActiveEnterTimestampMonotonic (+ ActiveState=active + a live pid) is
        # the authoritative freshness signal.  PID inequality is NOT required:
        # the kernel can reuse the old MainPID for the new process, which
        # would make a clean restart look spuriously stale.
        if [[ "$pid" -gt 0 && "$active" == "active" && "$mono" -gt "$baseline_mono" ]]; then
            echo "${unit}: OK (new MainPID=${pid})"
            return 0
        fi
        sleep 1
        now="$(monotonic_secs)" || exit 1
    done

    # Grace re-probe (task 2961): VERIFY_TIMEOUT expired without seeing a
    # fresh ActiveEnterTimestampMonotonic, but a slow-draining unit's actual
    # stop/start can still be in flight underneath a superseded/canceled
    # restart job -- declaring FAILED here, before that in-flight start has
    # had a chance to land, produces a false failure/escalation for a unit
    # that verifies fresh moments later. Re-probe on the same cadence for up
    # to VERIFY_GRACE more seconds before giving up for real.
    echo "${unit}: not yet fresh after ${VERIFY_TIMEOUT}s, re-probing for up to ${VERIFY_GRACE}s more..."
    deadline=$(( now + VERIFY_GRACE ))
    while [[ $now -lt $deadline ]]; do
        state="$(get_state "$unit")"
        pid="$(read_field "$state" MainPID)"
        active="$(read_field "$state" ActiveState)"
        mono="$(read_field "$state" ActiveEnterTimestampMonotonic)"
        if [[ "$pid" -gt 0 && "$active" == "active" && "$mono" -gt "$baseline_mono" ]]; then
            echo "${unit}: OK (new MainPID=${pid}, verified fresh during grace re-probe)"
            return 0
        fi
        sleep 1
        now="$(monotonic_secs)" || exit 1
    done
    echo "${unit}: FAILED"
    return 1
}

drain_check_verdict() {
    # $1 = unit name.  Prints exactly one of idle/busy/verifying/overdue/
    # refused/stale/absent to stdout -- never more, never less -- regardless
    # of what drain_check.py
    # itself produced.  If the python3 invocation fails to exit 0 (e.g.
    # python3 missing from PATH, or a future drain_check.py change that
    # raises before -- or after partially printing -- a verdict), any
    # output it did produce is discarded and the result is "absent" --
    # fail-toward-convergence, same as an unreadable heartbeat file --
    # rather than aborting the entire restart-all run under `set -e`.  If
    # it exits 0 but the captured output is not exactly one recognized
    # token (e.g. a future change emits a partial token plus a trailing
    # line), that is ALSO coerced to "absent" rather than trusted verbatim,
    # so a malformed or multi-line reading can't silently misclassify the
    # downstream verdict string comparisons.  The drain gate
    # must not become a hard dependency on drain_check.py always behaving.
    # stderr is left unsuppressed so a real failure is still visible in the
    # script's own output.
    local raw verdict
    local -a requested_ts_args=()
    if [[ -n "${DRAIN_REQUESTED_TS[$1]:-}" ]]; then
        requested_ts_args=(--drain-requested-ts "${DRAIN_REQUESTED_TS[$1]}")
    fi
    raw="$(python3 "$SCRIPT_DIR/drain_check.py" --unit "$1" --fleet-dir "$FLEET_DIR" \
        --fresh-window "$DRAIN_FRESH_WINDOW_SECS" ${requested_ts_args[@]+"${requested_ts_args[@]}"})" || raw="absent"
    case "$raw" in
        idle|busy|verifying|overdue|refused|stale|absent) verdict="$raw" ;;
        *)                      verdict="absent" ;;
    esac
    # POLL LEDGER (task 4486), off unless ORCH_DRAIN_POLL_TRACE_FILE is set.
    # Written HERE because this function is the single funnel every `python3
    # drain_check.py` invocation passes through -- drain_await_fresh's opening
    # poll, its in-loop re-polls, and drain_gate's busy poll loop -- so one
    # write site yields a COMPLETE ledger. It records the COERCED verdict, not
    # $raw, so the ledger's vocabulary is exactly the seven tokens the gate
    # branches on, and a reading the gate never acted on cannot appear in it.
    #
    # An `if` block, never `[[ -n ... ]] && printf ...`: as a trailing command
    # the latter returns non-zero when the knob is unset and `set -e` would
    # read that as this function failing. `|| true` guards the same class of
    # hazard one remove out -- this function is only ever called via command
    # substitution assigned to a plain variable, so a failed `>>` must never
    # be able to abort a whole fleet redeploy over a mis-typed operator path.
    # NO `2>/dev/null`: bash's own diagnostic stays on stderr, so an operator
    # who set the knob and got no trace is told why (no-silent-fail-soft).
    if [[ -n "$DRAIN_POLL_TRACE_FILE" ]]; then
        printf '%s\t%s\n' "$verdict" "$1" >> "$DRAIN_POLL_TRACE_FILE" || true
    fi
    # LAST, so the function's exit status stays that of its contractual output.
    printf '%s\n' "$verdict"
}

drain_poll_sleep() {
    # $1 = unit name.  One poll interval, through the PATH `sleep` (so a
    # virtual clock still drives it), then a check that this gate job's
    # parent is still the sweep, read from /proc without forking.  A job
    # reparented away from $$ has outlived its sweep (a SIGKILL no trap can
    # catch): it removes its own request, whose sweep_pid is $$, and stops.
    # Gates never restart a unit, so an orphan's harm is bounded by one poll.
    local stat
    local -a fields=()
    sleep "$DRAIN_POLL_INTERVAL_SECS"
    read -r stat < "/proc/$BASHPID/stat" || stat=""
    read -r -a fields <<< "${stat##*) }"
    if [[ "${fields[1]:-}" =~ ^[0-9]+$ && "${fields[1]}" -ne $$ ]]; then
        echo "the sweep (pid $$) is gone; abandoning the drain gate of ${1}" >&2
        drain_request_release "$(drain_request_path "$1")"
        exit 1
    fi
}

drain_await_fresh() {
    # $1 = unit name.  Waits up to DRAIN_UNKNOWN_GRACE_SECS for a stale or
    # absent heartbeat to become fresh (idle or busy), re-polling every
    # DRAIN_POLL_INTERVAL_SECS.  Contract: sets the module-global
    # _DRAIN_VERDICT to the resulting verdict -- idle or busy if a fresh
    # reading appeared before the grace elapsed, or the original
    # stale/absent verdict if the grace elapsed with no fresh reading
    # (fail-toward-convergence: the caller proceeds with the restart) --
    # returns 0, and prints nothing to stdout.
    #
    # That stdout silence is unchanged and load-bearing (see drain_gate's
    # callers and test_idle_unit_restarts_transparently_with_no_defer_line).
    # The poll loop's observability seam is drain_check_verdict's
    # ORCH_DRAIN_POLL_TRACE_FILE ledger, a FILE precisely so seeing the loop
    # iterate costs this contract nothing.
    #
    # MUST be invoked as a plain command from the gate job's own shell
    # (gate_job), e.g. `drain_await_fresh "$unit"` then read
    # `$_DRAIN_VERDICT` -- and MUST NEVER be called via command substitution
    # (`verdict="$(drain_await_fresh "$unit")"`). Command substitution runs
    # this function's poll loop inside a further forked subshell; a SIGKILL
    # of the top-level script pid does not reach that subshell, so it
    # survives, reparents to systemd --user, and keeps forking one `python3
    # drain_check.py` per DRAIN_POLL_INTERVAL_SECS for up to
    # DRAIN_UNKNOWN_GRACE_SECS more -- an orphan observed running for ~27.8h
    # in the wild before being manually reaped (task 3852).
    #
    # The reset below (before anything else, including the BASH_SUBSHELL
    # check) and that check itself are this function's own two-part guard
    # of the contract above: it runs only at _DRAIN_GATE_SHELL_DEPTH, the
    # depth gate_job recorded, so a command substitution inside the job is
    # refused, and so is a call from the main shell, where no gate job set
    # the depth. The gate job is the one sanctioned subshell because three
    # things bound it that a command substitution lacks: main's job table
    # tracks it, the EXIT trap kills it, and drain_poll_sleep abandons it at
    # its next poll once the sweep is gone. drain_gate's _drain_validate_verdict is a further,
    # independent backstop -- see that function for why it is still needed
    # even with this guard in place (task 3852).
    _DRAIN_VERDICT=""
    if [[ ${BASH_SUBSHELL:-0} -ne $_DRAIN_GATE_SHELL_DEPTH ]]; then
        echo "BUG(task 3852): drain_await_fresh must run in its gate job's own shell (BASH_SUBSHELL=$BASH_SUBSHELL, gate job depth $_DRAIN_GATE_SHELL_DEPTH); its poll loop would survive a kill of the top-level script pid" >&2
        return 1
    fi
    local unit="$1"
    local grace_start now
    _DRAIN_VERDICT="$(drain_check_verdict "$unit")"
    grace_start="$(monotonic_secs)" || exit 1
    while [[ "$_DRAIN_VERDICT" == "stale" || "$_DRAIN_VERDICT" == "absent" ]]; do
        now="$(monotonic_secs)" || exit 1
        if [[ $(( now - grace_start )) -ge $DRAIN_UNKNOWN_GRACE_SECS ]]; then
            break
        fi
        drain_poll_sleep "$unit"
        _DRAIN_VERDICT="$(drain_check_verdict "$unit")"
    done
    return 0
}

_drain_validate_verdict() {
    # $1 = unit name (for the error message only), $2 = verdict to check.
    # Defensive backstop, independent of drain_await_fresh's own guard
    # (task 3852): drain_gate must never branch on a verdict that is not
    # one of the seven tokens drain_check_verdict can produce -- mirroring
    # the token-whitelist coercion drain_check_verdict already applies to
    # its own python3 subprocess output. It earns its keep even with
    # drain_await_fresh's BASH_SUBSHELL guard in place because that guard
    # can be silently defeated: combining the declaration with the
    # command substitution, e.g. `local verdict="$(drain_await_fresh
    # "$unit")"`, makes bash report the exit status of `local` (always 0)
    # rather than the subshell's, so `set -e` never sees the failure
    # (shellcheck SC2155) and the run would otherwise continue on
    # whatever verdict resulted. Aborting loudly here on any unrecognized
    # value is the alternative to drain_gate silently falling through
    # into its busy-defer branch (withholding a restart for up to
    # FORCE_FIRE_AFTER_SECS) for a unit that was actually stale/absent.
    case "$2" in
        idle|busy|verifying|overdue|refused|stale|absent) ;;
        *)
            echo "BUG(task 3852): drain_await_fresh produced verdict '$2' for unit $1" >&2
            exit 1
            ;;
    esac
}

drain_sweep_safe_ceiling() {
    # $1 = the number of units this sweep restarts.  Prints the sweep-wide
    # ceiling that keeps the sweep inside LEASE_MAX_AGE; derived at the
    # assignment of DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS.
    local later_waves=$(( ($1 - 1 + RESTART_CONCURRENCY - 1) / RESTART_CONCURRENCY ))
    local ceiling=$(( LEASE_MAX_AGE - DRAIN_SWEEP_IN_PROGRESS_UNIT_SECS - later_waves * DRAIN_SWEEP_LATER_UNIT_SECS ))
    printf '%s\n' "$(( ceiling > 0 ? ceiling : 0 ))"
}

drain_sweep_ceiling_spent() {
    # $1 = a monotonic_secs reading.
    [[ $(( $1 - DRAIN_SWEEP_STARTED_AT )) -ge $DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS ]]
}

drain_sweep_ceiling_announce() {
    # $1 = the unit whose gate finds the ceiling spent, $2 = the
    # monotonic_secs reading it found it spent at.  Once per unit's gate:
    # gates run concurrently, so which of them finds it first is a race, and
    # each line speaks only for the unit it names.
    if [[ $DRAIN_SWEEP_CEILING_ANNOUNCED -eq 0 ]]; then
        DRAIN_SWEEP_CEILING_ANNOUNCED=1
        echo "sweep-wide drain verify-wait ceiling of ${DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS}s spent after $(( $2 - DRAIN_SWEEP_STARTED_AT ))s, at ${1}; ${1} is restarted at its first acknowledged poll"
    fi
}

drain_gate() {
    # $1 = unit name.  Only called when --drain was passed.  Asks $1 to stop
    # admitting merges (Stage A), then blocks (poll-and-recheck) until it is
    # safe to restart it (Stage B).
    #
    # - idle (fresh, merge_idle -- or, once the unit has acknowledged this
    #   sweep's drain request, nothing in flight) returns immediately
    #   (transparent), or with a "resuming" line if it had been waiting.
    # - overdue (every in-flight merge verify is past its own command timeout)
    #   restarts at once: that verify is about to be killed regardless.
    # - stale/absent (heartbeat missing or too old) is given a bounded
    #   ORCH_DRAIN_UNKNOWN_GRACE_SECS grace via drain_await_fresh: a fresh
    #   reading that appears during the grace re-classifies into the branches
    #   here; if the grace elapses with the heartbeat still stale/absent, the
    #   restart proceeds anyway (fail-toward-convergence -- the opposite fail
    #   direction from a confirmed-busy unit, which fails toward protecting the
    #   merge).
    # - refused (the unit declined this sweep's drain request) falls back to
    #   the merge-idle gate for THAT unit: its requested_ts is dropped, so every
    #   later poll classifies by merge_idle exactly as before 5371, and it is
    #   then treated as busy/idle below.
    # - busy (fresh, mid-merge) defers with a journal line and polls every
    #   DRAIN_POLL_INTERVAL_SECS until the unit drains or FORCE_FIRE_AFTER_SECS
    #   elapses, at which point it force-proceeds anyway.  That deadline is
    #   anchored ONCE, from when this unit first went busy, so a busy<->
    #   stale/absent (or busy<->verifying) oscillation cannot keep deferring
    #   the forced restart indefinitely.
    # - verifying (a merge verify is still inside its own deadline) waits
    #   WITHOUT the busy grace -- killing the verify is exactly what the grace
    #   would do -- bounded instead by DRAIN_VERIFY_MAX_WAIT_SECS from this
    #   unit's request and by the sweep-wide ceiling: once that is spent, a
    #   verifying unit is restarted at once.
    #
    # A unit that goes stale/absent while waiting is not held for the rest of
    # the wait: a dead unit isn't merging, so it drops into the same bounded
    # drain_await_fresh handling as the top-level stale/absent case.  A line is
    # printed only when the waiting verdict changes.
    local unit="$1"
    local verdict announced="" busy_start="" requested_at now
    now="$(monotonic_secs)" || exit 1
    if drain_sweep_ceiling_spent "$now"; then
        drain_sweep_ceiling_announce "$unit" "$now"
    fi
    # A request that cannot be written leaves the unit on the merge-idle gate
    # (no requested_ts recorded) -- loudly, never by aborting a fleet redeploy
    # over the drain's own plumbing.
    if drain_request_write "$unit"; then
        echo "requested a merge-admission drain on ${unit}"
    else
        echo "WARNING: could not write a drain request for ${unit} under ${FLEET_DIR}; using the merge-idle gate for it" >&2
    fi
    requested_at="$(monotonic_secs)" || exit 1
    drain_await_fresh "$unit"
    verdict="$_DRAIN_VERDICT"
    while true; do
        _drain_validate_verdict "$unit" "$verdict"
        now="$(monotonic_secs)" || exit 1
        case "$verdict" in
            refused)
                echo "drain request not honoured by ${unit}; falling back to the merge-idle gate"
                unset 'DRAIN_REQUESTED_TS[$unit]'
                drain_await_fresh "$unit"
                verdict="$_DRAIN_VERDICT"
                continue
                ;;
            idle)
                if [[ -n "$announced" ]]; then
                    echo "resuming restart of ${unit}: drained"
                fi
                return 0
                ;;
            overdue)
                echo "force-restarting ${unit}: in-flight merge verify past its own timeout"
                return 0
                ;;
            stale|absent)
                echo "proceeding with restart of ${unit}: heartbeat ${verdict} after ${DRAIN_UNKNOWN_GRACE_SECS}s grace"
                return 0
                ;;
            busy)
                if [[ -z "$busy_start" ]]; then
                    busy_start="$now"
                fi
                if [[ "$announced" != "busy" ]]; then
                    echo "deferring restart of ${unit}: mid-merge (grace $((FORCE_FIRE_AFTER_SECS / 60))m)"
                    announced="busy"
                fi
                if [[ $(( now - busy_start )) -ge $FORCE_FIRE_AFTER_SECS ]]; then
                    echo "force-restarting ${unit}: mid-merge grace of ${FORCE_FIRE_AFTER_SECS}s exceeded"
                    return 0
                fi
                ;;
            verifying)
                if drain_sweep_ceiling_spent "$now"; then
                    drain_sweep_ceiling_announce "$unit" "$now"
                    echo "force-restarting ${unit}: sweep-wide drain verify-wait ceiling spent"
                    return 0
                fi
                if [[ "$announced" != "verifying" ]]; then
                    echo "awaiting in-flight merge verify on ${unit}"
                    announced="verifying"
                fi
                if [[ $(( now - requested_at )) -ge $DRAIN_VERIFY_MAX_WAIT_SECS ]]; then
                    echo "force-restarting ${unit}: drain verify-wait cap of ${DRAIN_VERIFY_MAX_WAIT_SECS}s exceeded"
                    return 0
                fi
                ;;
        esac
        drain_poll_sleep "$unit"
        verdict="$(drain_check_verdict "$unit")"
        if [[ "$verdict" == "stale" || "$verdict" == "absent" ]]; then
            # Stopped heartbeating mid-wait -- apply the shorter bounded grace
            # instead of continuing to wait out the full one.  "stale" marks
            # the change of verdict, so a unit that comes back busy defers
            # again, and one that comes back idle says it is resuming.
            announced="stale"
            drain_await_fresh "$unit"
            verdict="$_DRAIN_VERDICT"
        fi
    done
}

publish_in_flight_units() {
    # $@ = the units in flight, in ordered_units order: each from its gate
    # entry to the end of its restart job.  The liveness probe scopes its
    # stand-down on exactly this set.  Losing the entry (status 1) costs only
    # that scoping: the sweep lock, not the entry, is the exclusion.
    fleet_cli "0|1" lease set-units --tier orchestrator-fleet --pid "$$" "$@"
    if [[ $_FLEET_CLI_STATUS -eq 1 ]]; then
        echo "WARNING: the orchestrator-fleet lease entry no longer names pid $$; continuing under the sweep lock" >&2
    fi
}

job_report_exit() {
    # A job's EXIT trap: report this job's pid on the job-exit pipe.  Its
    # status is read by `wait PID` in reap_next_job, not reported here.
    printf '%s\n' "$BASHPID" >&"$JOB_DONE_FD" || true
}

gate_job() {
    # $1 = unit name.  A background job of the main shell, under --drain:
    # the unit's drain gate and nothing else.  It never restarts the unit;
    # main does, once this job exits 0.
    trap job_report_exit EXIT
    _DRAIN_GATE_SHELL_DEPTH=$BASH_SUBSHELL
    drain_gate "$1"
    exit 0
}

restart_job() {
    # $1 = unit name.  A background job of the main shell.  The `||` keeps
    # set -e off inside restart_and_verify, as the serial loop's `if !` did,
    # and still lets monotonic_secs's `exit 1` read as fatal.
    trap job_report_exit EXIT
    restart_and_verify "$1" || exit "$RESTART_JOB_UNVERIFIED"
    exit 0
}

reap_next_job() {
    # Blocks until one job in JOB_UNIT has exited, then sets _REAPED_PID and
    # _REAPED_STATUS from `wait PID`, which reports a job however long ago it
    # exited.  A reported pid is waited for at once (its EXIT trap runs just
    # before it exits); every JOB_LIVENESS_POLL_SECS without a report, any job
    # no longer alive is reaped instead.  A trapped TERM or INT interrupts
    # the blocking read, so the sweep reacts at once.
    local pid
    while true; do
        pid=""
        if read -r -t "$JOB_LIVENESS_POLL_SECS" -u "$JOB_DONE_FD" pid && [[ -n "${JOB_UNIT[$pid]:-}" ]]; then
            _REAPED_PID="$pid"
            _REAPED_STATUS=0
            wait "$pid" || _REAPED_STATUS=$?
            return 0
        fi
        for pid in "${!JOB_UNIT[@]}"; do
            if ! kill -0 "$pid" 2>/dev/null; then
                _REAPED_PID="$pid"
                _REAPED_STATUS=0
                wait "$pid" || _REAPED_STATUS=$?
                return 0
            fi
        done
    done
}

restart_job_done() {
    # $1 = unit, $2 = its restart job's status, 0 or RESTART_JOB_UNVERIFIED.
    # Records an unverified restart, releases the unit's drain request (as
    # the serial loop did, success or failure) and republishes the in-flight
    # set without the unit.
    local unit="$1" other
    local -a remaining=()
    if [[ $2 -ne 0 ]]; then
        failures+=("$unit")
    fi
    if [[ $DRAIN_ENABLED -eq 1 ]]; then
        drain_request_release "$(drain_request_path "$unit")"
    fi
    for other in "${SWEEP_IN_FLIGHT[@]}"; do
        if [[ "$other" != "$unit" ]]; then
            remaining+=("$other")
        fi
    done
    SWEEP_IN_FLIGHT=(${remaining[@]+"${remaining[@]}"})
    if [[ ${#SWEEP_IN_FLIGHT[@]} -gt 0 ]]; then
        publish_in_flight_units "${SWEEP_IN_FLIGHT[@]}"
    fi
}

sweep_batch() {
    # $@ = one batch's units, in ordered_units order.  The main shell owns
    # dispatch: under --drain every unit's gate starts at once as a gate job
    # (on a plain sweep every unit is ready at once), and a unit whose gate
    # has cleared takes a restart slot first-ready, first-served, while fewer
    # than RESTART_CONCURRENCY restart jobs run.  Each job's status is read
    # in an `||` context, so set -e never fires on it: a gate job's 0 is
    # ready, a restart job's 0 is verified and RESTART_JOB_UNVERIFIED a
    # recorded failure; anything else ends the sweep.
    local -a ready=()
    local unit kind status restarts=0
    SWEEP_IN_FLIGHT=("$@")
    publish_in_flight_units "${SWEEP_IN_FLIGHT[@]}"
    for unit in "$@"; do
        if [[ $DRAIN_ENABLED -eq 1 ]]; then
            gate_job "$unit" &
            JOB_UNIT[$!]="$unit"
            JOB_KIND[$!]=gate
        else
            ready+=("$unit")
        fi
    done
    while [[ ${#JOB_UNIT[@]} -gt 0 || ${#ready[@]} -gt 0 ]]; do
        while [[ ${#ready[@]} -gt 0 && $restarts -lt $RESTART_CONCURRENCY ]]; do
            restart_job "${ready[0]}" &
            JOB_UNIT[$!]="${ready[0]}"
            JOB_KIND[$!]=restart
            ready=("${ready[@]:1}")
            restarts=$(( restarts + 1 ))
        done
        # Ready units with no job left to free a slot would block the reap
        # forever, holding the sweep lock; end the sweep through the trap.
        if [[ ${#JOB_UNIT[@]} -eq 0 ]]; then
            echo "BUG: ${ready[*]} ready to restart with no job in flight (ORCH_RESTART_CONCURRENCY=${RESTART_CONCURRENCY}); ending the sweep" >&2
            exit 1
        fi
        reap_next_job
        status="$_REAPED_STATUS"
        unit="${JOB_UNIT[$_REAPED_PID]}"
        kind="${JOB_KIND[$_REAPED_PID]}"
        unset 'JOB_UNIT[$_REAPED_PID]' 'JOB_KIND[$_REAPED_PID]'
        if [[ "$kind" == "gate" && $status -eq 0 ]]; then
            ready+=("$unit")
        elif [[ "$kind" == "restart" && ( $status -eq 0 || $status -eq $RESTART_JOB_UNVERIFIED ) ]]; then
            restarts=$(( restarts - 1 ))
            restart_job_done "$unit" "$status"
        else
            echo "ERROR: the ${kind} job of ${unit} exited ${status}; ending the sweep" >&2
            exit 1
        fi
    done
}

stamp_fleet_deploy_clock() {
    # Atomically stamps CLOCK_FILE with the current epoch/UTC-ISO time:
    # mktemp a sibling file IN the same directory, write it, then `mv -f`
    # onto CLOCK_FILE (same-filesystem rename -- atomic). Schema is {ts,
    # iso, source, pytest_session}; the {ts, iso} half matches the
    # coordinator's _persist_last_fire_wall, so float(raw['ts']) reads it
    # identically from either writer. Called ONLY from the
    # all-units-verified-fresh exit-0 path below -- never on a failed/partial
    # verify, the early no-running-units exit or an --only run -- so a failed
    # fleet restart can never silence the watchdog backstop (I2).
    #
    # `source` and `pytest_session` are ADDITIVE (task 4823) and inert to
    # every reader -- all three extract `ts` and nothing else. They mirror
    # df_pytest_isolation.py::CLOCK_PROVENANCE_SOURCE_KEY /
    # ::CLOCK_PROVENANCE_SESSION_KEY / ::PYTEST_SESSION_TOKEN_ENV, which
    # df_pytest_isolation.py::deploy_clock_change_report reads and is the one
    # place that explains what they are for. Neither side can import the
    # other, so both mirrors are pinned together by
    # tests/scripts/test_restart_all_orchestrators.py.
    #
    # The one contract this writer must hold on its own: `pytest_session` is
    # ALWAYS present, empty included. Empty is the positive statement "no
    # pytest session was an ancestor of this write"; an OMITTED key is
    # indistinguishable from a pre-4823 writer and fails the run.
    local clock_dir tmp_file raw_token session_token
    clock_dir="$(dirname "$CLOCK_FILE")"
    mkdir -p "$clock_dir"
    tmp_file="$(mktemp "$clock_dir/.last_redeploy_orchestrator.XXXXXX")"
    # printf cannot escape JSON, so an env value carrying a quote, a
    # backslash or a newline could otherwise emit a syntactically broken
    # clock file -- and scripts/_watchdog_state.py::read_clock_epoch fails
    # OPEN on a corrupt body, which would disarm the very min-interval cap
    # this stamp exists to arm. A uuid4().hex passes through untouched.
    raw_token="${DF_PYTEST_SESSION_ID:-}"
    session_token="$(printf '%s' "$raw_token" | tr -cd '[:alnum:]_-')"
    # Sanitising must never MANUFACTURE the empty token. Empty is not a
    # neutral fallback here: it is the one value that forgives a change, so a
    # token that stripped down to nothing would forgive precisely the
    # test-spawned write it proves. Any loss at all becomes a non-empty
    # sentinel, which keeps the guard on its accusing path -- fail-closed, as
    # the pytest side is throughout.
    [[ "$raw_token" == "$session_token" ]] || session_token="unsanitizable"
    printf '{"ts": %s, "iso": "%s", "source": "%s", "pytest_session": "%s"}\n' \
        "$(date +%s)" "$(date -u +%Y-%m-%dT%H:%M:%S+00:00)" \
        "restart-all-orchestrators.sh" "$session_token" > "$tmp_file"
    mv -f "$tmp_file" "$CLOCK_FILE"
}

require_running_orchestrator_unit() {
    # $1 = the --only UNIT. Returns if it is one of running_units; otherwise
    # exits 2, which the EXIT trap turns into a lease release with nothing
    # restarted. A plain loop, not a `grep -q` pipeline, which pipefail could
    # turn into a 141.
    local unit
    for unit in "${running_units[@]}"; do
        if [[ "$unit" == "$1" ]]; then
            return 0
        fi
    done
    echo "ERROR: --only ${1} is not a running orchestrator-*.service unit; running: ${running_units[*]:-none}" >&2
    exit 2
}

# Enumerate running orchestrator units at run time (robust to which projects
# are enabled on this host), deferring SELF_UNIT to the end: it is its own
# second batch, gated and restarted only once every other unit has completed,
# so dark-factory's merge lane is never halted while another unit is awaited.
mapfile -t running_units < <(
    systemctl --user list-units 'orchestrator-*.service' \
        --state=running --no-legend --plain 2>/dev/null | awk '{print $1}'
)

first_batch=()
self_batch=()
if [[ -n "$ONLY_UNIT" ]]; then
    require_running_orchestrator_unit "$ONLY_UNIT"
    first_batch=("$ONLY_UNIT")
elif [[ ${#running_units[@]} -eq 0 ]]; then
    echo "No running orchestrator-*.service units found; nothing to restart."
    exit 0
else
    for unit in "${running_units[@]}"; do
        if [[ "$unit" == "$SELF_UNIT" ]]; then
            self_batch=("$SELF_UNIT")
        else
            first_batch+=("$unit")
        fi
    done
fi
ordered_units=(${first_batch[@]+"${first_batch[@]}"} ${self_batch[@]+"${self_batch[@]}"})

echo "Restarting ${#ordered_units[@]} orchestrator unit(s): ${ordered_units[*]}"

if [[ $DRAIN_ENABLED -eq 1 ]]; then
    drain_sweep_safe_ceiling_secs="$(drain_sweep_safe_ceiling "${#ordered_units[@]}")"
    if [[ -z "$DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS" ]]; then
        DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS="$drain_sweep_safe_ceiling_secs"
        echo "sweep-wide drain verify-wait ceiling: ${DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS}s, derived for ${#ordered_units[@]} unit(s) restarted at most ${RESTART_CONCURRENCY} at a time under the ${LEASE_MAX_AGE}s orchestrator-fleet lease"
    elif [[ $DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS -gt $drain_sweep_safe_ceiling_secs ]]; then
        echo "WARNING: ORCH_DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS=${DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS} exceeds the ${drain_sweep_safe_ceiling_secs}s derived for ${#ordered_units[@]} unit(s) restarted at most ${RESTART_CONCURRENCY} at a time under the ${LEASE_MAX_AGE}s orchestrator-fleet lease; this sweep can outlast the lease" >&2
    fi
fi

# The sweep's first clock read, so a clock monotonic_secs refuses ends the
# sweep before any unit is gated or restarted.
DRAIN_SWEEP_STARTED_AT="$(monotonic_secs)" || exit 1
# Every unit restarted but not verified fresh, appended by sweep_batch.
failures=()
# The job-exit report pipe: a pipe opened read-write, so it never sees EOF.
exec {JOB_DONE_FD}<> <(:)
# Each batch publishes its units to the lease before any gate starts: a unit
# deferred for its whole busy grace is still one this sweep is working on.
if [[ ${#first_batch[@]} -gt 0 ]]; then
    sweep_batch "${first_batch[@]}"
fi
if [[ ${#self_batch[@]} -gt 0 ]]; then
    sweep_batch "${self_batch[@]}"
fi

if [[ ${#failures[@]} -gt 0 ]]; then
    echo "ERROR: restart did not verify fresh for: ${failures[*]}" >&2
    exit 1
fi

# The stamp records a full-fleet redeploy, which an --only run is not:
# stamping after one unit would postpone every other unit's next redeploy by
# up to the 72h window while they run old code.
if [[ -n "$ONLY_UNIT" ]]; then
    echo "${ONLY_UNIT} restarted and verified fresh; fleet-deploy clock left unstamped (--only)."
    exit 0
fi

# Clock first, lease second -- automatic, but easy to misread as unordered.
# The stamp runs here, `exit 0` below fires the EXIT trap, and only then is the
# lease entry released. Inverting it would open a window in which no sweep is
# declared in flight and no completion has been recorded yet, which is exactly
# the gap the two files close between them. I2 is untouched: this remains the
# only call site, so a failed or partial verify still never stamps.
stamp_fleet_deploy_clock

echo "All ${#ordered_units[@]} orchestrator unit(s) restarted and verified fresh."
exit 0
