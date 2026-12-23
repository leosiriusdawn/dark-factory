#!/usr/bin/env bash
set -euo pipefail

# install_laptop_merge_verify_trim.sh
#
# SCOPE: workstation-side, idempotent install of reify's merge-verify target
# trim (reify task 9246) onto one remote verify host, over BatchMode ssh. The
# host's ssh name, its reify checkout and its worktree base come from that
# host's verify-host roster entry (scripts/deploy/task_verify_lanes_roster.py
# resolve), never from this script. Usable as the before_done.script of a
# deterministic deploy task: any non-zero exit makes the DeterministicRunner
# file a born-at-L2 escalation and block the task; it never re-runs the script.
#
# WHY IT EXISTS: leo-laptop's root fs filled on 2026-10-16 (esc-5509-2) because
# reify's persistent .worktrees/_merge-verify/target keeps every superseded
# cargo hash generation. reify 9246 ships the trim; this installs it. The
# laptop's own /home/leo/src/reify is a DIRTY checkout that is never updated,
# so the trim's files are copied from the WORKSTATION's reify main checkout
# into ~/.local/lib/reify-verify-host/ on the laptop, never into that checkout.
#
# THE CONTRACT WITH reify 9246 (checked in step 1, not trusted to the dep gate):
#   scripts/prune-unconsulted-target.sh        executable, sources nothing
#   scripts/gc-worktree-targets.sh             exempts _merge-verify by name
#   deploy/systemd/reify-merge-verify-trim.service   ExecStart runs
#       %h/.local/lib/reify-verify-host/prune-unconsulted-target.sh and exits 0
#       when it skips because a verify holds the lane lock
#   deploy/systemd/reify-merge-verify-trim.timer
# and with reify 11426: the service builds its lock and target paths from
# ${REIFY_WORKTREE_BASE}, and gc-worktree-targets.sh expands ${REIFY_WORKTREE_BASE
# (a comment naming the variable is not a read).
# The roster's worktree base reaches both through that variable: a drop-in,
# reify-merge-verify-trim.service.d/worktree-base.conf, generated here, and the
# gc cron line. The base is refused unless it matches SAFE_WORKTREE_BASE_RE: it
# is written into a unit file (% is a specifier) and a crontab line (% is a
# newline, whitespace splits words).
#
# ORDER OF OPERATIONS (each step aborts non-zero on any problem)
#   1. The four deliverables are present in the reify source checkout and
#      meet the contract above. Then the roster entry gives the ssh host, the
#      reify checkout on the host and its worktree base, which must be safe;
#      the drop-in is generated on the workstation.
#   2. The host answers ssh (BatchMode) and passes a read-only preflight: a
#      systemd --user bus, crontab, the _merge-verify target dir, and a mount
#      that tracks atime (the trim reads atime; noatime would make it unsafe).
#   --check / --dry-run is read-only: after steps 1 and 2 it compares the
#   installed state with what apply would leave (the DRIFT below), changes
#   nothing, and exits 1 on any drift, so it fails before an install.
#   3. Copy the four files and the drop-in to the host (staging dir, then
#      install; a differing installed unit or drop-in is backed up first).
#      The crontab is read before the install: a `crontab -l` failure other
#      than "no crontab for <user>" aborts with nothing installed.
#   4. Canonicalise the crontab: every non-comment line naming the checkout's
#      gc-worktree-targets.sh or the installed copy runs exactly
#      `REIFY_WORKTREE_BASE=<base> <lib>/gc-worktree-targets.sh`, keeping its
#      schedule and redirection; with no such line, a default line is
#      appended. Written only when it changed, after a backup.
#   5. daemon-reload, enable --now the timer, then require zero drift.
#   6. Run the service once in the foreground and require Result=success;
#      print free space before and after and the service's journal tail.
#
# DRIFT, one definition shared by --check and the end of apply: an installed
# script, unit or drop-in missing or with a sha256 other than the bytes the
# workstation would install, an installed script not executable, the timer not
# enabled or not active, or the crontab not equal to its canonical form.
#
# Usage:
#   install_laptop_merge_verify_trim.sh [--check|--dry-run]
#
# Env overrides:
#   SSH                ssh invocation prefix
#                      (default: "ssh -o BatchMode=yes -o ConnectTimeout=15")
#   ROSTER_HOST        the roster's host name (default: laptop)
#   ROSTER_PROJECT     the roster's project id on that host (default: reify)
#   REIFY_SOURCE_ROOT  workstation reify checkout the files are copied from
#                      (default: /home/leo/src/reify)
#   BACKUP_LABEL       suffix for crontab / unit backups (default: a timestamp)
#   VERIFY_HOST_PYTHON interpreter for the roster helper
#                      (default: this checkout's .venv)
#   ORCH_VERIFY_HOSTS_FILE passes through to the roster helper.

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CHECKOUT="$(cd "$HERE/../.." && pwd)"
HELPER="$HERE/task_verify_lanes_roster.py"

SSH="${SSH:-ssh -o BatchMode=yes -o ConnectTimeout=15}"
ROSTER_HOST="${ROSTER_HOST:-laptop}"
ROSTER_PROJECT="${ROSTER_PROJECT:-reify}"
REIFY_SOURCE_ROOT="${REIFY_SOURCE_ROOT:-/home/leo/src/reify}"
BACKUP_LABEL="${BACKUP_LABEL:-$(date +%Y%m%d%H%M%S)}"
PY="${VERIFY_HOST_PYTHON:-$CHECKOUT/.venv/bin/python}"

UNIT="reify-merge-verify-trim"
LIB_REL=".local/lib/reify-verify-host"
TRIM_SCRIPT="scripts/prune-unconsulted-target.sh"
GC_SCRIPT="scripts/gc-worktree-targets.sh"
SERVICE_SRC="deploy/systemd/$UNIT.service"
TIMER_SRC="deploy/systemd/$UNIT.timer"
DELIVERABLES=("$TRIM_SCRIPT" "$GC_SCRIPT" "$SERVICE_SRC" "$TIMER_SRC")
readonly DROP_IN="$UNIT.service.d/worktree-base.conf"
readonly SAFE_WORKTREE_BASE_RE='^/[A-Za-z0-9._/+@-]+$'

MODE="apply"
for arg in "$@"; do
    case "$arg" in
        --check|--dry-run) MODE="check" ;;
        *)
            echo "ERROR: unexpected argument: $arg" >&2
            echo "Usage: $(basename "$0") [--check|--dry-run]" >&2
            exit 2
            ;;
    esac
done

log() { echo "[install_laptop_merge_verify_trim] $*"; }
die() { echo "[install_laptop_merge_verify_trim] ERROR: $*" >&2; exit 1; }

# ── 1. deliverables meet the contract ─────────────────────────────────────
for rel in "${DELIVERABLES[@]}"; do
    [ -f "$REIFY_SOURCE_ROOT/$rel" ] \
        || die "reify 9246 deliverable missing: $REIFY_SOURCE_ROOT/$rel"
done
[ -x "$REIFY_SOURCE_ROOT/$TRIM_SCRIPT" ] \
    || die "$TRIM_SCRIPT is not executable in $REIFY_SOURCE_ROOT"
if grep -nE '^[[:space:]]*(source|\.)[[:space:]]' "$REIFY_SOURCE_ROOT/$TRIM_SCRIPT" >&2; then
    die "$TRIM_SCRIPT sources another file (lines above); only the script itself is installed on the host"
fi
grep -qF "%h/$LIB_REL/prune-unconsulted-target.sh" "$REIFY_SOURCE_ROOT/$SERVICE_SRC" \
    || die "$SERVICE_SRC does not run %h/$LIB_REL/prune-unconsulted-target.sh (the installed copy)"
grep -qF "_merge-verify" "$REIFY_SOURCE_ROOT/$GC_SCRIPT" \
    || die "$GC_SCRIPT does not mention _merge-verify; it would still wipe the warm target"
grep -qF '${REIFY_WORKTREE_BASE}' "$REIFY_SOURCE_ROOT/$SERVICE_SRC" \
    || die "$SERVICE_SRC does not build its paths from \${REIFY_WORKTREE_BASE} (reify 11426); the roster's worktree base would be ignored"
grep -qF '${REIFY_WORKTREE_BASE' "$REIFY_SOURCE_ROOT/$GC_SCRIPT" \
    || die "$GC_SCRIPT does not expand \${REIFY_WORKTREE_BASE (reify 11426); the roster's worktree base would be ignored"
log "deliverables OK in $REIFY_SOURCE_ROOT"

assignments="$("$PY" "$HELPER" resolve "$ROSTER_HOST" "$ROSTER_PROJECT")" \
    || die "cannot resolve $ROSTER_PROJECT on $ROSTER_HOST from the roster"
eval "$assignments"
[[ "$WORKTREE_BASE" =~ $SAFE_WORKTREE_BASE_RE ]] \
    || die "the worktree base '$WORKTREE_BASE' does not match $SAFE_WORKTREE_BASE_RE: it is written into a systemd unit (% is a specifier) and a crontab line (% is a newline, whitespace splits words)"
TARGET_DIR="$WORKTREE_BASE/_merge-verify/target"
CRON_OLD="$PROJECT_ROOT/$GC_SCRIPT"

DROP_IN_ROOT="$(mktemp -d)"
trap 'rm -rf "$DROP_IN_ROOT"' EXIT
mkdir -p "$DROP_IN_ROOT/deploy/systemd/$(dirname "$DROP_IN")"
printf '%s\n' \
    "# Written by dark-factory's install_laptop_merge_verify_trim.sh from the verify-host roster." \
    "[Service]" \
    "Environment=REIFY_WORKTREE_BASE=$WORKTREE_BASE" \
    >"$DROP_IN_ROOT/deploy/systemd/$DROP_IN"

# ── 2. reachability + read-only preflight ─────────────────────────────────
$SSH "$SSH_HOST" true || die "ssh $SSH_HOST failed (BatchMode)"

# ssh joins its arguments into one remote command line, so each is quoted.
printf -v remote_args '%q ' "$TARGET_DIR"
# Single-quoted heredoc: expanded on the HOST. $1 = TARGET_DIR.
$SSH "$SSH_HOST" "bash -s -- $remote_args" <<'PREFLIGHT_EOF' || die "preflight failed on $SSH_HOST"
set -euo pipefail
target="$1"
systemctl --user show-environment >/dev/null 2>&1 \
    || { echo "ERROR: no systemd --user bus" >&2; exit 1; }
command -v crontab >/dev/null || { echo "ERROR: crontab not found" >&2; exit 1; }
[ -d "$target" ] || { echo "ERROR: missing $target" >&2; exit 1; }
opts="$(findmnt -no OPTIONS --target "$target")"
case ",$opts," in
    *,noatime,*) echo "ERROR: $target is on a noatime mount ($opts)" >&2; exit 1 ;;
esac
echo "preflight OK: $target (mount $opts), free: $(df -h --output=avail "$target" | tail -1 | tr -d ' ')"
PREFLIGHT_EOF

# ── 3. copy the deliverables to a staging dir on the host ─────────────────
if [ "$MODE" = apply ]; then
    STAGE_REL="$LIB_REL/.staging"
    tar -C "$REIFY_SOURCE_ROOT" -cf - "${DELIVERABLES[@]}" -C "$DROP_IN_ROOT" "deploy/systemd/$DROP_IN" \
        | $SSH "$SSH_HOST" "rm -rf $STAGE_REL && mkdir -p $STAGE_REL && tar -xf - -C $STAGE_REL" \
        || die "copying the deliverables to $SSH_HOST failed"
fi

sha256_of() { local line; line="$(sha256sum -- "$1")"; printf '%s' "${line%% *}"; }

# One `<staged relpath>=<sha256>` word per artefact the host receives.
expected_pairs=()
for rel in "${DELIVERABLES[@]}"; do
    expected_pairs+=("$rel=$(sha256_of "$REIFY_SOURCE_ROOT/$rel")")
done
expected_pairs+=("deploy/systemd/$DROP_IN=$(sha256_of "$DROP_IN_ROOT/deploy/systemd/$DROP_IN")")

# ── 4-6 (apply) or the drift comparison (check), on the host ──────────────
# Single-quoted heredoc: expanded on the HOST. Positional args:
#   $1 MODE (check|apply)  $2 UNIT  $3 LIB_REL  $4 CRON_OLD  $5 WORKTREE_BASE
#   $6 BACKUP_LABEL  $7 TARGET_DIR  $8.. expected_pairs
printf -v remote_args '%q ' "$MODE" "$UNIT" "$LIB_REL" "$CRON_OLD" "$WORKTREE_BASE" \
    "$BACKUP_LABEL" "$TARGET_DIR" "${expected_pairs[@]}"
$SSH "$SSH_HOST" "bash -s -- $remote_args" <<'REMOTE_EOF' \
    || die "$MODE on $SSH_HOST failed (see output above)"
set -euo pipefail
mode="$1"; unit="$2"; lib="$HOME/$3"; cron_old="$4"; base="$5"; label="$6"; target="$7"
shift 7
stage="$lib/.staging"
unit_dir="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"

# Each artefact's install location follows from its staged relpath.
staged=(); installed=(); expected_sums=(); scripts=()
for pair in "$@"; do
    rel="${pair%%=*}"
    case "$rel" in
        scripts/*) path="$lib/${rel#scripts/}"; scripts+=("$path") ;;
        deploy/systemd/*) path="$unit_dir/${rel#deploy/systemd/}" ;;
        *) echo "ERROR: no install location for $rel" >&2; exit 1 ;;
    esac
    staged+=("$rel"); installed+=("$path"); expected_sums+=("${pair#*=}")
done

cron_new="$lib/gc-worktree-targets.sh"
cron_cmd="REIFY_WORKTREE_BASE=$base $cron_new"
default_line="0 */2 * * * $cron_cmd >> $lib/gc-worktree-targets.log 2>&1"
env_word='REIFY_WORKTREE_BASE=[^[:space:]]+[[:space:]]+'

# stdin: a crontab. stdout: the same crontab with every gc line running
# exactly $cron_cmd, plus $default_line when it had no gc line.
canonical_crontab() {
    local line seen=""
    while IFS= read -r line || [ -n "$line" ]; do
        if [[ "$line" =~ ^[[:space:]]*# ]] \
                || [[ "$line" != *"$cron_old"* && "$line" != *"$cron_new"* ]]; then
            printf '%s\n' "$line"
            continue
        fi
        seen=1
        while [[ "$line" =~ $env_word ]]; do
            line="${line/"${BASH_REMATCH[0]}"/}"
        done
        line="${line//"$cron_old"/"$cron_new"}"
        printf '%s\n' "${line//"$cron_new"/"$cron_cmd"}"
    done
    [ -n "$seen" ] || printf '%s\n' "$default_line"
}

canonical_of() {
    if [ -n "$1" ]; then canonical_crontab <<<"$1"; else canonical_crontab </dev/null; fi
}

# One line per mismatch between the host and what apply leaves; none when equal.
drift() {
    local i path line state current
    for i in "${!installed[@]}"; do
        path="${installed[$i]}"
        if [ ! -f "$path" ]; then
            echo "missing: $path"
            continue
        fi
        line="$(sha256sum -- "$path")"
        [ "${line%% *}" = "${expected_sums[$i]}" ] || echo "differs from what apply installs: $path"
    done
    for path in "${scripts[@]}"; do
        [ ! -f "$path" ] || [ -x "$path" ] || echo "not executable: $path"
    done
    state="$(systemctl --user is-enabled "$unit.timer" 2>/dev/null || true)"
    [ "$state" = enabled ] || echo "$unit.timer is-enabled=${state:-unknown} (want enabled)"
    state="$(systemctl --user is-active "$unit.timer" 2>/dev/null || true)"
    [ "$state" = active ] || echo "$unit.timer is-active=${state:-unknown} (want active)"
    current="$(crontab -l 2>/dev/null || true)"
    [ "$(canonical_of "$current")" = "$current" ] \
        || echo "crontab: not in canonical form; its gc line must run $cron_cmd"
}

if [ "$mode" = check ]; then
    found="$(drift)"
    if [ -n "$found" ]; then
        printf '%s\n' "$found" >&2
        echo "ERROR: not installed as apply would leave it on $(hostname); run without --check" >&2
        exit 1
    fi
    echo "check OK: $unit scripts, units, drop-in, timer and crontab match what apply leaves. Nothing changed."
    exit 0
fi

# Read before installing anything. Only "no crontab for <user>" means empty:
# any other failure must not let the canonical write replace the whole crontab.
crontab_err="$(mktemp)"
crontab_rc=0
current="$(crontab -l 2>"$crontab_err")" || crontab_rc=$?
if [ "$crontab_rc" -ne 0 ]; then
    if grep -q 'no crontab for' "$crontab_err"; then
        current=""
    else
        cat "$crontab_err" >&2
        rm -f "$crontab_err"
        echo "ERROR: crontab -l failed (rc=$crontab_rc); nothing installed" >&2
        exit 1
    fi
fi
rm -f "$crontab_err"

for i in "${!staged[@]}"; do
    src="$stage/${staged[$i]}"; dest="${installed[$i]}"
    mkdir -p "$(dirname "$dest")"
    case "${staged[$i]}" in
        scripts/*) install -m 0755 "$src" "$dest" ;;
        *)
            if [ -f "$dest" ] && ! cmp -s "$src" "$dest"; then
                cp "$dest" "$lib/$(basename "$dest").bak-$label"
            fi
            install -m 0644 "$src" "$dest"
            ;;
    esac
done
rm -rf "$stage"
echo "installed ${installed[*]}"

canonical="$(canonical_of "$current")"
if [ "$canonical" = "$current" ]; then
    echo "crontab: already runs $cron_cmd (no-op)"
else
    backup_note=""
    if [ -n "$current" ]; then
        printf '%s\n' "$current" >"$lib/crontab.bak-$label"
        backup_note=" (backup $lib/crontab.bak-$label)"
    fi
    printf '%s\n' "$canonical" | crontab -
    if [ "$canonical" = "$default_line" ] || [ "$canonical" = "$current"$'\n'"$default_line" ]; then
        echo "crontab: added $default_line$backup_note"
    else
        echo "crontab: gc-worktree-targets.sh now runs $cron_cmd$backup_note"
    fi
fi

systemctl --user daemon-reload
systemctl --user enable --now "$unit.timer"
found="$(drift)"
if [ -n "$found" ]; then
    printf '%s\n' "$found" >&2
    echo "ERROR: the host still differs from the install after apply" >&2
    exit 1
fi
echo "installed state verified: files, $unit.timer enabled and active, crontab canonical"

echo "free before first run: $(df -h --output=avail "$target" | tail -1 | tr -d ' ')"
if ! systemctl --user start "$unit.service"; then
    journalctl --user -u "$unit.service" -n 40 --no-pager >&2 || true
    echo "ERROR: first run of $unit.service failed" >&2
    exit 1
fi
result="$(systemctl --user show -p Result --value "$unit.service")"
if [ "$result" != "success" ]; then
    journalctl --user -u "$unit.service" -n 40 --no-pager >&2 || true
    echo "ERROR: $unit.service Result=$result" >&2
    exit 1
fi
echo "free after first run: $(df -h --output=avail "$target" | tail -1 | tr -d ' ')"
journalctl --user -u "$unit.service" -n 20 --no-pager || true

if command -v loginctl >/dev/null \
        && [ "$(loginctl show-user "$(id -un)" -p Linger --value 2>/dev/null || true)" != "yes" ]; then
    echo "WARN: lingering is off for $(id -un); $unit.timer fires only while the user manager runs" >&2
fi
REMOTE_EOF

if [ "$MODE" = check ]; then
    log "check OK on $SSH_HOST"
else
    log "done: $UNIT.timer installed and verified on $SSH_HOST"
fi
