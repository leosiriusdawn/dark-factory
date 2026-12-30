#!/usr/bin/env bash
# The `orchestrator` command of an agent host: runs the pinned gate it is told
# to, and nothing else.
#
# Installed as ~/.local/bin/orchestrator for the agent login by
# scripts/deploy/provision_agent_host.sh. remote_gate/ensure-gate.sh and every
# later caller name the gate in ORCH_GATE_BIN. There is no default, unlike a
# verify host's wrapper: an agent host never runs a factory checkout of its own.
set -euo pipefail
exec "${ORCH_GATE_BIN:?names no pinned gate, and an agent host runs nothing else}" "$@"
