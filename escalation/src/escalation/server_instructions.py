"""The escalation server's self-description to its MCP clients.

Every client of ``escalation/src/escalation/server.py::create_server`` receives
:data:`ESCALATION_SERVER_INSTRUCTIONS` at initialize, and Claude Code shows it
in the agent's system prompt even when this server's tools are deferred.

Two rules keep it worth sending. It must stay under the client cap,
``shared/src/shared/mcp_server_instructions.py::CLIENT_INSTRUCTIONS_CAP``,
because text past the cap never reaches the agent. And every tool it names must
be registered on the server its prefix names. Two test files enforce these:
``escalation/tests/test_server_instructions.py`` checks the cap and the
``mcp__escalation__<tool>`` names, and
``fused-memory/tests/test_escalation_instructions_cite_registered_tools.py``
checks the ``mcp__fused-memory__<tool>`` names.
"""

ESCALATION_SERVER_INSTRUCTIONS = """\
This server holds one escalation queue's records on the L0 -> L1 -> L2 ladder.

MCP tool names are per-server: the mcp__<server>__ prefix names the server \
that owns a tool, and a name on one server says nothing about another.

This server has no `get_task` or `get_tasks`: task records live on fused-memory \
— read one with `mcp__fused-memory__get_task`, list them with \
`mcp__fused-memory__get_tasks`.
"""
