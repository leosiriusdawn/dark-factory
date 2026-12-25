#!/usr/bin/env bash
# scripts/retire-user-timers.sh -- retire user timers whose job a recurrence
# chain now runs, and remove their installed unit files.
#
# Run as the before_done.kind='deploy' script of a deterministic task, because
# ~/.config/systemd/user is outside every agent lane's write-set
# (orchestrator/src/orchestrator/agents/write_set.py). The procedure, and the
# chains that depend on that task, are in OPERATIONS.md §"Retiring a user timer
# for a recurrence chain".
#
# USAGE: retire-user-timers.sh [--timer <unit.timer>]... [--unit-file <basename>]...
#   At least one flag is required. A --unit-file is a bare file name in
#   ${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user; one containing '/' is refused,
#   so a mistyped argument can never delete outside that dir.
#
# SUCCESS IS THE END STATE, not the exit codes of the calls made. Each timer is
# `disable --now`d with its failure tolerated (an already-removed unit makes
# disable exit non-zero although the retirement it asked for already holds),
# each unit file is removed, and the daemon is reloaded. The run then exits 0
# only when `systemctl --user list-timers --all` lists none of the timers and
# none of the unit files exist. A second run is therefore a no-op that still
# exits 0, which is what makes a resume of the deploy task safe.
#
# EXIT CODES: 0 retired; 1 a timer is still listed, a unit file is still
# present, or daemon-reload / list-timers failed; 2 usage error, before
# anything runs.
set -euo pipefail

_me="${0##*/}"

usage() {
  echo "usage: $_me [--timer <unit.timer>]... [--unit-file <basename>]... (at least one)" >&2
  exit 2
}

timers=()
unit_files=()
while [ "$#" -gt 0 ]; do
  case "$1" in
    --timer|--unit-file)
      [ "$#" -ge 2 ] || { echo "$_me: $1 needs a value" >&2; usage; }
      if [ "$1" = --timer ]; then
        timers+=("$2")
      else
        case "$2" in
          */*|''|.|..) echo "$_me: --unit-file must be a bare file name, got '$2'" >&2; usage ;;
        esac
        unit_files+=("$2")
      fi
      shift 2
      ;;
    *)
      echo "$_me: unknown argument '$1'" >&2
      usage
      ;;
  esac
done
[ "${#timers[@]}" -gt 0 ] || [ "${#unit_files[@]}" -gt 0 ] || usage

UNIT_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"

for timer in "${timers[@]}"; do
  rc=0
  systemctl --user disable --now "$timer" || rc=$?
  echo "$_me: systemctl --user disable --now $timer: rc=$rc"
done

for name in "${unit_files[@]}"; do
  rm -f -- "$UNIT_DIR/$name"
done

if ! systemctl --user daemon-reload; then
  echo "$_me: ERROR: systemctl --user daemon-reload failed" >&2
  exit 1
fi

# Captured, never piped into `grep -q`: under pipefail an early-exiting reader
# SIGPIPEs systemctl and turns a present timer into a false failure.
if ! list_timers_out="$(systemctl --user list-timers --all)"; then
  echo "$_me: ERROR: systemctl --user list-timers --all failed; cannot verify the retirement" >&2
  exit 1
fi

listed() {
  local line fields field
  while IFS= read -r line; do
    read -r -a fields <<<"$line"
    for field in "${fields[@]}"; do
      [ "$field" = "$1" ] && return 0
    done
  done <<<"$list_timers_out"
  return 1
}

failed=0
for timer in "${timers[@]}"; do
  if listed "$timer"; then
    echo "$_me: FAILED: $timer is still listed by systemctl --user list-timers --all" >&2
    failed=1
  fi
done
for name in "${unit_files[@]}"; do
  if [ -e "$UNIT_DIR/$name" ]; then
    echo "$_me: FAILED: unit file $UNIT_DIR/$name is still present" >&2
    failed=1
  fi
done
[ "$failed" -eq 0 ] || exit 1

echo "$_me: retired ${#timers[@]} timer(s) and ${#unit_files[@]} unit file(s) in $UNIT_DIR (verified: none listed, none present)"
