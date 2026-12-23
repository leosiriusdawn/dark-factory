"""run_server hands create_mcp_server the add_memory replay built from its config (task 4872).

create_mcp_server falls back to the schema defaults when it is given no
add_memory_replay, so dropping the keyword would pass every behavioural test
while write_journal.add_memory_replay_window_seconds and
server.add_memory_response_deadline_seconds silently stopped taking effect.
``run_server`` binds two uvicorn ports and constructs every store, so it cannot
be driven from a unit test: this is a structural check over its PARSED body, as
in test_read_deadline_wiring.py.
"""

from __future__ import annotations

import ast

from _ast_guard import calls_named
from _run_server_ast import run_server_ast


def _is_config_section(node: ast.expr, section: str) -> bool:
    return (
        isinstance(node, ast.Attribute) and node.attr == section
        and isinstance(node.value, ast.Name) and node.value.id == 'config'
    )


def _is_replay_from_config(node: ast.expr) -> bool:
    if not (isinstance(node, ast.Call) and len(node.args) == 2):
        return False
    callee = node.func
    first, second = node.args
    return (
        isinstance(callee, ast.Attribute) and callee.attr == 'from_config'
        and isinstance(callee.value, ast.Name) and callee.value.id == 'AddMemoryReplay'
        and _is_config_section(first, 'write_journal')
        and _is_config_section(second, 'server')
        and any(kw.arg == 'journal' for kw in node.keywords)
    )


def test_run_server_builds_the_add_memory_replay_from_its_config():
    (create,) = calls_named(run_server_ast(), 'create_mcp_server')

    values = [kw.value for kw in create.keywords if kw.arg == 'add_memory_replay']
    assert len(values) == 1, 'create_mcp_server(...) in run_server passes no add_memory_replay'
    (value,) = values
    assert _is_replay_from_config(value), (
        'create_mcp_server(...) in run_server must be given add_memory_replay='
        'AddMemoryReplay.from_config(config.write_journal, config.server, journal=...), '
        f'not {ast.unparse(value)}'
    )
