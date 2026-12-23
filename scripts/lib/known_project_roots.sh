#!/usr/bin/env bash
# shellcheck shell=bash
# scripts/lib/known_project_roots.sh -- the ONE copy of the read that hands a
# fused-memory maintenance job the fleet's project roots. Sourced, never
# executed: it defines functions only, sets no shell options, has no top-level
# side effects and never calls `exit`. Diagnostics name the caller by
# "${0##*/}".
#
# The installed fused-memory.service is the one declaration of
# DASHBOARD_KNOWN_PROJECT_ROOTS: the variable is neither in the repo .env nor
# in the systemd user manager's environment. import_known_project_roots reads
# it from that unit (`systemctl --user show fused-memory.service -p
# Environment`) and exports it. The unit's value wins over an inherited one.
# When the unit yields nothing the inherited value is kept, and a WARNING says
# so. The function always returns 0. OPERATIONS.md §"Nightly overtaken-claim
# adjudicator (02:45)" describes the callers.
#
# USAGE, located relative to the caller as for scripts/lib/resolve_uv.sh:
#
#   _roots_lib="$_self_dir/lib/known_project_roots.sh"
#   source "$_roots_lib" || { echo "${0##*/}: ERROR: cannot load ... $_roots_lib ..." >&2; exit 127; }
#   ...
#   import_known_project_roots

import_known_project_roots() {
  local unit=fused-memory.service
  local out="" rc=0 value="" reason=""
  local inherited="${DASHBOARD_KNOWN_PROJECT_ROOTS:-}"
  # A quoted token is how systemd prints a value holding whitespace. A
  # backslash in it is an escape sequence, which this reader does not decode.
  local escaped_re='(^|[[:space:]])"DASHBOARD_KNOWN_PROJECT_ROOTS=[^"]*\\'
  local quoted_re='(^|[[:space:]])"DASHBOARD_KNOWN_PROJECT_ROOTS=([^"\\]+)"([[:space:]]|$)'
  local bare_re='(^|[[:space:]])DASHBOARD_KNOWN_PROJECT_ROOTS=([^[:space:]]+)'

  # Captured, not piped, so no pipe status can trip the caller's pipefail.
  out="$(systemctl --user show "$unit" -p Environment)" || rc=$?
  out="${out#Environment=}"

  if [ "$rc" -ne 0 ]; then
    reason="\`systemctl --user show $unit -p Environment\` exited $rc"
  elif [[ $out =~ $escaped_re ]]; then
    reason="its quoted DASHBOARD_KNOWN_PROJECT_ROOTS value carries a backslash escape, which this reader does not decode"
  elif [[ $out =~ $quoted_re ]]; then
    value="${BASH_REMATCH[2]}"
  elif [[ $out =~ $bare_re ]]; then
    value="${BASH_REMATCH[2]}"
  else
    reason="the unit declares no DASHBOARD_KNOWN_PROJECT_ROOTS"
  fi

  if [ -n "$value" ]; then
    if [ -n "$inherited" ] && [ "$inherited" != "$value" ]; then
      echo "${0##*/}: WARNING: the inherited DASHBOARD_KNOWN_PROJECT_ROOTS ($inherited) differs from $unit's ($value); the inherited value is ignored and the unit's is used. Remove whatever sets it for this job: $unit is the one declaration of the fleet's roots." >&2
    fi
    export DASHBOARD_KNOWN_PROJECT_ROOTS="$value"
  elif [ -n "$inherited" ]; then
    echo "${0##*/}: WARNING: could not read DASHBOARD_KNOWN_PROJECT_ROOTS from $unit ($reason); keeping the inherited value ($inherited), which may differ from the server's." >&2
  else
    echo "${0##*/}: WARNING: could not read DASHBOARD_KNOWN_PROJECT_ROOTS from $unit ($reason), and none is inherited; this run knows only the home project's root." >&2
  fi
  return 0
}
