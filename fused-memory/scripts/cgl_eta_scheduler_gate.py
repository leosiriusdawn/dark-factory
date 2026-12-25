#!/usr/bin/env python3
"""CGL-η scheduler gate — halt/resume BOTH the reify and dark_factory
orchestrator schedulers around the live bulk migration.

The bulk cross-graph apply writes into the reify and dark_factory FalkorDB
graphs (the two largest foreign populations). Halting both projects' schedulers
for the duration keeps their agents from bursting concurrent memory writes onto
those same graphs while the migration runs — bounding the load well under
FalkorDB's MAX_QUEUED_QUERIES cap. The apply itself is already safe under
concurrent load (uuid-indexed writes, no write-query clock timeout, lean shim /
no 2nd MemoryService, create-before-delete); this is defence-in-depth requested
by the operator, NOT a correctness precondition — so `halt` is best-effort and
non-fatal (a project whose orchestrator is down or unreachable is logged and
skipped, the migration still proceeds).

`resume` is likewise best-effort but ALWAYS attempts every endpoint, so a
wrapper `trap` can call it unconditionally on any exit path and never strand a
scheduler halted.

Usage:
    cgl_eta_scheduler_gate.py halt   [--reason "..."]
    cgl_eta_scheduler_gate.py resume [--reason "..."]

Endpoints default to reify (8100) + dark_factory (8102); override with
$CGL_SCHED_ENDPOINTS as a comma list of "name=url" pairs.
"""
from __future__ import annotations

import argparse
import asyncio
import os
import sys

from shared.mcp_session import McpToolSession

# name -> escalation MCP base url. Ports per orchestrator.yaml scheme
# (reify=xxx0, dark-factory=xxx2); each project's own escalation server owns
# its own scheduler, so halting both means one call to each.
DEFAULT_ENDPOINTS = {
    'reify': 'http://127.0.0.1:8100',
    'dark_factory': 'http://127.0.0.1:8102',
}

#: clientInfo.name this gate's MCP handshake announces.
CLIENT_NAME = 'cgl-sched-gate'


def _endpoints() -> dict[str, str]:
    raw = os.environ.get('CGL_SCHED_ENDPOINTS', '').strip()
    if not raw:
        return dict(DEFAULT_ENDPOINTS)
    out: dict[str, str] = {}
    for pair in raw.split(','):
        pair = pair.strip()
        if not pair:
            continue
        name, _, url = pair.partition('=')
        out[name.strip()] = url.strip()
    return out


def _log(msg: str) -> None:
    print(f'[cgl-sched-gate] {msg}', flush=True)


async def _one(name: str, url: str, tool: str, reason: str) -> bool:
    """Call halt/resume on one endpoint. Returns True on a clean apply."""
    try:
        async with McpToolSession(url, client_name=CLIENT_NAME) as client:
            res = await client.call_tool(tool, {'reason': reason})
        # NOTE: the shared session raises McpCallError for a JSON-RPC error
        # and for an isError tool result, so a returned `res` is the tool's
        # own reply; those failures land in the `except Exception` below.
        key = 'halted' if tool == 'halt_scheduler' else 'resumed'
        _log(f'{name} ({url}): {tool} ok ({key}={res.get(key)}, was_paused={res.get("was_paused")})')
        return bool(res.get(key))
    except Exception as exc:  # unreachable server, timeout, etc. — non-fatal
        _log(f'{name} ({url}): {tool} UNREACHABLE/failed: {exc!r}')
        return False


async def main_async(action: str, reason: str) -> int:
    tool = 'halt_scheduler' if action == 'halt' else 'resume_scheduler'
    endpoints = _endpoints()
    results = await asyncio.gather(
        *[_one(name, url, tool, reason) for name, url in endpoints.items()]
    )
    ok = sum(1 for r in results if r)
    _log(f'{action}: {ok}/{len(endpoints)} scheduler(s) confirmed.')
    # Best-effort by design: NEVER fail the wrapper on a halt/resume miss — the
    # migration is safe without the halt, and a resume miss is surfaced loudly
    # for the operator rather than aborting cleanup.
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('action', choices=['halt', 'resume'])
    ap.add_argument('--reason', default='CGL-eta Phase-1 bulk cross-graph migration (auto-apply)')
    args = ap.parse_args()
    return asyncio.run(main_async(args.action, args.reason))


if __name__ == '__main__':
    sys.exit(main())
