"""T3 Code ``orchestrator_capabilities`` provider entries whose model's effort option is not Claude's ``effort``.

These are the two non-Claude providers the live T3 catalogue listed on
2026-12-17 for task 14406: Codex lists its model's effort under the option id
``reasoningEffort``, Antigravity under ``thought_level``. The shapes follow
``~/src/t3code`` ``apps/server/src/mcp/OrchestratorMcpService.ts::capabilityModelOption``,
which renders an option as ``{id, values, default?}`` only. The filing recorded
no ``default`` for either option, so none is given here.

It lives in ``cross_suite_helpers/`` so ``orchestrator/tests`` and
``tests/scripts`` read one copy; see ``_fake_t3_server.py`` for why.
"""

from __future__ import annotations

from typing import Any

ASTRA_LEVELS = ['low', 'medium', 'high', 'xhigh', 'max', 'ultra', 'persistent']
NEON_LEVELS = ['low', 'medium', 'high', 'xhigh']

CODEX_PROVIDER: dict[str, Any] = {
    'providerInstanceId': 'codex',
    'driverKind': 'codex',
    'models': [
        {
            'id': 'gpt-6.3-astra',
            'options': [
                {'id': 'reasoningEffort', 'values': ASTRA_LEVELS},
                {'id': 'fastMode', 'values': [False, True]},
            ],
        },
    ],
}

ANTIGRAVITY_PROVIDER: dict[str, Any] = {
    'providerInstanceId': 'antigravity',
    'driverKind': 'antigravity',
    'models': [
        {'id': 'gemini-4-neon', 'options': [{'id': 'thought_level', 'values': NEON_LEVELS}]},
    ],
}

NON_CLAUDE_EFFORT_PROVIDERS: list[dict[str, Any]] = [CODEX_PROVIDER, ANTIGRAVITY_PROVIDER]
