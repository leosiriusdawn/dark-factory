#!/usr/bin/env bash
set -euo pipefail

# Cycle-aware restart of fused-memory (task 2703 δ).
#
# Usage: restart-fused-memory.sh [--now|--drain] [--rebind-socket] [--lease-wait SECS]
#
# Two independent choices. WHEN to restart (the gate, at most one flag):
#   (no gate flag)     # DEFAULT: defer while a full recon cycle is in
#                      #   flight, restart between cycles (or after the
#                      #   ~35-min cap)
#   --now              # bypass the gate, restart immediately
#   --drain            # signal SIGUSR1 to drain recon first, wait up to the
#                      #   shared drain bound (`fleet_coordination drain
#                      #   max-wait`, or DRAIN_TIMEOUT) for the drained
#                      #   marker, restart; a timed-out drain files one
#                      #   urgent escalation first, waits at most
#                      #   DRAIN_ESCALATION_SUBMIT_TIMEOUT for it, and never
#                      #   lets it block the restart; a SIGUSR1 that cannot
#                      #   be sent skips the wait and restarts at once
# HOW to restart:
#   (no flag)          # `systemctl --user restart fused-memory`
#   --rebind-socket    # adopt the committed fused-memory.socket template,
#                      #   then stop and start socket and service together
#
# ONE RESTART AT A TIME: the script holds a kernel flock on the fused-memory
# sweep lock (`python3 -m shared.fleet_coordination path sweep-lock --tier
# fused-memory`) from before any gate to its exit, SIGKILL included, and
# records its lease entry under it (PRD C2). A second fused-memory restart,
# the staleness redeploy included, is refused with 75 before it drains,
# installs or restarts anything, unless --lease-wait SECS (default 5, capped
# at the tier's lease max-age) outlasts the holder. The entry names
# fused-memory.service only from the restart step on.
#
# A DRAIN IS NEVER ABANDONED: once SIGUSR1 is sent, every exit before the
# restart step (TERM, INT, a set -e error) still issues `systemctl --user
# restart --no-block fused-memory`, with the exit status unchanged; only
# SIGKILL skips it. The restart is issued before the abandoned-drain log
# line, so a stderr that cannot be written (a closed SSH tty, a dead
# `| tee`) does not skip it. A 75, and a 70 from the bound and lock reads
# (`path sweep-lock`, `lease max-age`, `lease acquire`, `drain max-wait`),
# come before the signal and restart nothing; a 70 from `lease set-units`
# comes after it and still restarts.
#
# Exit statuses: 0, 1 (health), 2 (usage), 70 (the fleet_coordination CLI
# failed; nothing was written), 75 (refused); --rebind-socket otherwise exits
# with the exposure check's status.
#
# --rebind-socket composes with --now or --drain, in either order. Seconds
# before it stops then starts, it installs
# scripts/fused-memory.socket.template verbatim and daemon-reloads. Once
# /health answers, it exits with scripts/check_network_exposure.py's
# status. On a converged host it is
# idempotent: the same unit is installed and the same endpoints come back.
#
# The DEFAULT path polls /health and pipes the body to recon_busy_check.py:
# while a full reconciliation cycle is running (recon_busy non-empty) it
# defers, up to RECON_GATE_TIMEOUT, then proceeds. An unreachable/unreadable
# /health is treated as NOT busy (fail-safe proceed) rather than wedging the
# restart. All paths keep the post-start /health verification.

HEALTH_URL="${HEALTH_URL:-http://localhost:8002/health}"
SERVICE="fused-memory"
DRAIN_MARKER="Harness fully drained"

# Recon defer gate (DEFAULT path). Cap basis: longest observed full cycle
# 29:58 (run 97b49a64) plus headroom. All env-overridable so tests can inject
# short caps/intervals to exercise the cap/defer paths in seconds.
RECON_GATE_TIMEOUT="${RECON_GATE_TIMEOUT:-2100}"          # 35 min cap
RECON_GATE_POLL_INTERVAL="${RECON_GATE_POLL_INTERVAL:-15}"
CURL_MAX_TIME="${CURL_MAX_TIME:-5}"

DRAIN_POLL_INTERVAL="${DRAIN_POLL_INTERVAL:-5}"
# Matches scripts/_watchdog_crash_loop.py::CRASH_LOOP_SUBMIT_TIMEOUT_SECS; the fm lease max-age counts it (shared/tests/test_fleet_coordination.py).
DRAIN_ESCALATION_SUBMIT_TIMEOUT="${DRAIN_ESCALATION_SUBMIT_TIMEOUT:-60}"

HEALTH_TIMEOUT="${HEALTH_TIMEOUT:-30}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(dirname "$SCRIPT_DIR")"
NETWORK_EXPOSURE_CHECK="${NETWORK_EXPOSURE_CHECK:-$SCRIPT_DIR/check_network_exposure.py}"
UNIT_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"

usage_error() {
    echo "ERROR: $1" >&2
    echo "Usage: restart-fused-memory.sh [--now|--drain] [--rebind-socket] [--lease-wait SECS]" >&2
    exit 2
}

gate="recon"
rebind_socket=0
LEASE_WAIT_SECS=5

set_gate() {
    if [[ "$gate" != "recon" && "$gate" != "$1" ]]; then
        usage_error "--${gate} and --$1 are mutually exclusive"
    fi
    gate="$1"
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --now)           set_gate now; shift ;;
        --drain)         set_gate drain; shift ;;
        --rebind-socket) rebind_socket=1; shift ;;
        --lease-wait)
            if [[ $# -ge 2 && "$2" =~ ^(0|[1-9][0-9]*)$ ]]; then
                LEASE_WAIT_SECS="$2"
                shift 2
            else
                usage_error "--lease-wait takes a non-negative integer SECS"
            fi
            ;;
        *)               usage_error "unknown argument: $1" ;;
    esac
done

# Return channel for fleet_cli -- module globals, never `local x="$(...)"`,
# which would hide the status. restart-all-orchestrators.sh keeps its own copy:
# no bash library is shared between the two scripts.
_FLEET_CLI_OUT=""
_FLEET_CLI_STATUS=0

fleet_coordination() {
    PYTHONPATH="$REPO_DIR/shared/src${PYTHONPATH:+:$PYTHONPATH}" python3 -m shared.fleet_coordination "$@"
}

fleet_cli() {
    # $1 = the statuses the verb may return, |-separated; the rest = CLI argv.
    # Any other status is a broken CLI: its stderr has passed through, and the
    # run ends with 70.
    local accepted="$1"
    shift
    _FLEET_CLI_STATUS=0
    _FLEET_CLI_OUT="$(fleet_coordination "$@")" || _FLEET_CLI_STATUS=$?
    if [[ "|${accepted}|" != *"|${_FLEET_CLI_STATUS}|"* ]]; then
        echo "ERROR: fleet_coordination CLI ${1:-} ${2:-} exited ${_FLEET_CLI_STATUS}" >&2
        exit 70
    fi
}

drain_signalled=0

on_exit() {
    # Restart first, SIGPIPE ignored, every command guarded: an unwritable stderr can neither skip the restart nor replace the earned status.
    local rc=$?
    trap '' PIPE
    if [[ $drain_signalled -eq 1 ]]; then
        systemctl --user restart --no-block "$SERVICE" || true
        echo "WARNING: drain abandoned: exiting ${rc} after SIGUSR1, before the restart step; issued systemctl --user restart --no-block ${SERVICE}" >&2 || true
    fi
    release_lease
}

release_lease() {
    # Removes the entry only while it names this pid (C2 L5); `|| true`
    # because this is the EXIT trap and must not replace the earned status.
    fleet_coordination lease release --tier fused-memory --pid "$$" || true
}

# 0. The fused-memory sweep lock, before anything that waits, signals or
#    restarts. Resolve, then trap, then lock, then entry: a refused run's
#    EXIT-trap release leaves the holder's entry alone (it is not this pid's).
fleet_cli 0 path sweep-lock --tier fused-memory
SWEEP_LOCK="$_FLEET_CLI_OUT"
fleet_cli 0 lease max-age --tier fused-memory
LEASE_MAX_AGE="$_FLEET_CLI_OUT"
if [[ $LEASE_WAIT_SECS -gt $LEASE_MAX_AGE ]]; then
    echo "capping --lease-wait ${LEASE_WAIT_SECS} at the fused-memory lease max-age, ${LEASE_MAX_AGE}s" >&2
    LEASE_WAIT_SECS="$LEASE_MAX_AGE"
fi
trap on_exit EXIT
trap 'exit 143' TERM
trap 'exit 130' INT
mkdir -p "$(dirname "$SWEEP_LOCK")"
exec 9>"$SWEEP_LOCK"
if ! flock -w "$LEASE_WAIT_SECS" 9; then
    echo "REFUSED: another fused-memory restart holds ${SWEEP_LOCK}" >&2
    fleet_cli 0 lease show --tier fused-memory
    echo "$_FLEET_CLI_OUT" >&2
    exit 75
fi
fleet_cli "0|75" lease acquire --tier fused-memory --pid "$$"
if [[ $_FLEET_CLI_STATUS -eq 75 ]]; then
    exit 75
fi

publish_restart_unit() {
    # Status 1 (the entry no longer names this pid) costs only the liveness
    # probe's scoping: the sweep lock, not the entry, is the exclusion.
    fleet_cli "0|1" lease set-units --tier fused-memory --pid "$$" fused-memory.service
    if [[ $_FLEET_CLI_STATUS -eq 1 ]]; then
        echo "WARNING: the fused-memory lease entry no longer names pid $$; continuing under the sweep lock" >&2
    fi
}

read_recon_busy() {
    # One /health read, classified: the verdict on line 1, then one
    # recon_busy_cycle line per running run. An unreachable /health reads
    # as "unreachable", never as a failure.
    curl -s --max-time "$CURL_MAX_TIME" "$HEALTH_URL" | python3 "$SCRIPT_DIR/recon_busy_check.py" || true
}

file_drain_timeout_escalation() {
    # Best-effort: always returns 0, so the restart that follows is never
    # blocked or skipped.
    local bound=$1 bound_source=$2 elapsed=$3 busy_runs=$4
    local task_id="fused-memory-drain-timeout"
    local UV_RESOLVED queue_dir uv_rc=0 queue_rc=0 submit_rc=0
    if ! source "$SCRIPT_DIR/lib/resolve_uv.sh"; then
        echo "WARNING: ${task_id} escalation not filed: cannot load $SCRIPT_DIR/lib/resolve_uv.sh" >&2
        return 0
    fi
    UV_RESOLVED="$(require_uv_bin)" || uv_rc=$?
    if [[ $uv_rc -ne 0 ]]; then
        echo "WARNING: ${task_id} escalation not filed: uv did not resolve (status ${uv_rc})" >&2
        return 0
    fi
    queue_dir="$(PYTHONPATH="$REPO_DIR/shared/src${PYTHONPATH:+:$PYTHONPATH}" python3 -c \
        'import sys; from shared.project_layout import escalation_queue_dir; print(escalation_queue_dir(sys.argv[1]))' \
        "$REPO_DIR")" || queue_rc=$?
    if [[ $queue_rc -ne 0 ]]; then
        echo "WARNING: ${task_id} escalation not filed: the escalation queue dir did not resolve (status ${queue_rc})" >&2
        return 0
    fi
    timeout "$DRAIN_ESCALATION_SUBMIT_TIMEOUT" "$UV_RESOLVED" run --no-sync --project "$REPO_DIR/escalation" \
        escalation submit \
        --queue-dir "$queue_dir" \
        --task "$task_id" \
        --severity urgent \
        --category infra_issue \
        --agent-role harness-fused-memory-restart \
        --summary "fused-memory drain timed out after ${elapsed}s (bound ${bound}s); restarting fused-memory now, which cuts any reconciliation run still running" \
        --detail "restart-fused-memory.sh --drain sent SIGUSR1 but saw no '${DRAIN_MARKER}' journal line within the ${bound}s bound (${bound_source}). It is restarting fused-memory now, after ${elapsed}s. Runs the restart cuts, from /health recon_busy: ${busy_runs}" \
        || submit_rc=$?
    if [[ $submit_rc -eq 0 ]]; then
        echo "Filed the ${task_id} escalation."
        return 0
    fi
    local why=""
    if [[ $submit_rc -eq 124 ]]; then
        why=" (cut at the ${DRAIN_ESCALATION_SUBMIT_TIMEOUT}s bound)"
    fi
    echo "WARNING: ${task_id} escalation not filed: escalation submit exited ${submit_rc}${why}" >&2
    return 0
}

wait_for_drain() {
    # Polls for the drained marker up to DRAIN_TIMEOUT; on a timeout, logs
    # the runs the restart will cut and files the escalation.
    local drain_start drain_deadline drained=0 journal elapsed busy_output busy_runs
    drain_start=$SECONDS
    drain_deadline=$((drain_start + DRAIN_TIMEOUT))
    while [[ $SECONDS -lt $drain_deadline ]]; do
        # Pure-bash substring match (no pipeline): `grep -q` exits the
        # instant it finds a match, which can lose the SIGPIPE race against
        # a still-writing journalctl on a burst larger than the pipe
        # buffer (plausible during an active recon cycle — exactly when
        # --drain is used). Since this pipeline is an `if` condition,
        # `set -e` would not abort on that SIGPIPE — the condition would
        # just silently evaluate false, missing a marker it actually saw
        # and spinning to the full DRAIN_TIMEOUT (task 3838).
        journal="$(journalctl --user -u "$SERVICE" --since "10 seconds ago" --no-pager -q || true)"
        if [[ "$journal" == *"$DRAIN_MARKER"* ]]; then
            echo "${DRAIN_MARKER}."
            drained=1
            break
        fi
        sleep "$DRAIN_POLL_INTERVAL"
    done

    if [[ $drained -eq 0 ]]; then
        elapsed=$((SECONDS - drain_start))
        busy_output="$(read_recon_busy)"
        if [[ "$busy_output" == *$'\n'* ]]; then
            busy_runs="${busy_output#*$'\n'}"
        else
            busy_runs="none listed (recon_busy verdict: ${busy_output})"
        fi
        echo "WARNING: Drain timed out after ${elapsed}s (bound ${DRAIN_TIMEOUT}s); restarting anyway, which cuts these runs: ${busy_runs}" >&2
        file_drain_timeout_escalation "$DRAIN_TIMEOUT" "$drain_bound_source" "$elapsed" "$busy_runs"
    fi
}

# 1. DEFAULT: defer while a full recon cycle is in flight.
if [[ "$gate" == "recon" ]]; then
    echo "recon_gate: polling ${HEALTH_URL} for in-flight reconciliation cycles (cap ${RECON_GATE_TIMEOUT}s)"
    gate_start=$SECONDS
    while true; do
        gate_output="$(read_recon_busy)"
        # Pure-bash first-line extraction (no pipeline): a `head -n1`
        # consumer can lose the SIGPIPE race against a still-writing
        # producer once gate_output exceeds the pipe buffer (many
        # recon_busy_cycle lines), which under `pipefail` + `set -e` would
        # abort this script with exit 141 mid-gate, before the restart,
        # silently. A pipeline that can SIGPIPE at all has no business in a
        # `set -euo pipefail` gate, so this is hardened defensively — the
        # exact gate_output size behind the observed task 3838 exit-141
        # incident is not yet confirmed (recon_busy_snapshot() emits one
        # entry per concurrently in-flight full cycle, realistically 1-5;
        # see task 3838 follow-up).
        verdict="${gate_output%%$'\n'*}"
        elapsed=$((SECONDS - gate_start))

        if [[ "$verdict" != "busy" ]]; then
            echo "recon_gate: clear (verdict=${verdict}) after ${elapsed}s — proceeding"
            break
        fi

        if [[ $elapsed -ge $RECON_GATE_TIMEOUT ]]; then
            echo "recon_gate: cap reached (${elapsed}s >= ${RECON_GATE_TIMEOUT}s) — proceeding anyway"
            break
        fi

        echo "recon_gate: deferring — reconciliation cycle in flight (elapsed ${elapsed}s / cap ${RECON_GATE_TIMEOUT}s)"
        printf '%s\n' "$gate_output" | grep '^recon_busy_cycle' || true
        sleep "$RECON_GATE_POLL_INTERVAL"
    done
fi

# 2. --drain: signal the harness to stop new cycles and finish current ones,
#    then wait for the drained marker before restarting.
if [[ "$gate" == "drain" ]]; then
    # Every measured reconciliation run finishes inside shared/src/shared/fleet_coordination.py::FM_DRAIN_MAX_WAIT_SECS; DRAIN_TIMEOUT overrides it.
    drain_bound_source="DRAIN_TIMEOUT override"
    if [[ -z "${DRAIN_TIMEOUT:-}" ]]; then
        fleet_cli 0 drain max-wait
        DRAIN_TIMEOUT="$_FLEET_CLI_OUT"
        drain_bound_source="fleet_coordination FM_DRAIN_MAX_WAIT_SECS"
    fi
    echo "Draining fused-memory recon (SIGUSR1 via systemctl kill); waiting up to ${DRAIN_TIMEOUT}s for the drained marker..."
    drain_signalled=1
    if systemctl --user kill --kill-who=main --signal=SIGUSR1 "$SERVICE"; then
        wait_for_drain
    else
        echo "WARNING: failed to signal ${SERVICE}; nothing is draining, so restarting now without the drain wait." >&2
    fi
fi

# 3. Restart. A socket that is already listening cannot rebind while the
#    service holds the old listener, and a combined restart of socket and
#    service is refused, so --rebind-socket stops then starts both
#    (OPERATIONS.md §"Socket activation (MCP ports survive restarts)").
#    The install and reload sit here, seconds before the start: after the
#    reload, a restart of fused-memory may no longer inherit a listener whose
#    endpoint the template changed.
if [[ "$rebind_socket" == 1 ]]; then
    install -m 0644 "$SCRIPT_DIR/fused-memory.socket.template" "$UNIT_DIR/fused-memory.socket"
    systemctl --user daemon-reload
    echo "rebind_socket: installed $SCRIPT_DIR/fused-memory.socket.template as $UNIT_DIR/fused-memory.socket"
    echo "rebind_socket: stopping fused-memory (its ExecStopPost stops fused-memory.socket), then starting both"
    publish_restart_unit
    drain_signalled=0
    systemctl --user stop fused-memory
    systemctl --user start fused-memory.socket fused-memory
else
    echo "Restarting fused-memory..."
    publish_restart_unit
    drain_signalled=0
    systemctl --user restart "$SERVICE"
fi

# 4. Post-start /health verification (all paths).
wait_for_health() {
    echo -n "Waiting for health..."
    local deadline=$((SECONDS + HEALTH_TIMEOUT))
    while [[ $SECONDS -lt $deadline ]]; do
        if curl -sf "$HEALTH_URL" > /dev/null 2>&1; then
            echo " OK"
            return 0
        fi
        echo -n "."
        sleep 1
    done
    echo " FAILED"
    echo "ERROR: fused-memory did not become healthy within ${HEALTH_TIMEOUT}s" >&2
    return 1
}

wait_for_health || exit 1

# 5. --rebind-socket post-condition: the exposure check's verdict is the
#    script's status.
if [[ "$rebind_socket" == 1 ]]; then
    echo "rebind_socket: post-condition: ${NETWORK_EXPOSURE_CHECK}"
    check_rc=0
    python3 "$NETWORK_EXPOSURE_CHECK" || check_rc=$?
    echo "rebind_socket: exposure check exited ${check_rc}"
    exit "$check_rc"
fi

echo "fused-memory restarted successfully."
exit 0
