"""run_server hands create_mcp_server the read deadline built from config.server (task 5913).

create_mcp_server falls back to the schema defaults when it is given no
read_deadline, so dropping the keyword would pass every behavioural test while
server.read_deadline_seconds silently stopped taking effect. ``run_server`` binds
two uvicorn ports and constructs every store, so it cannot be driven from a unit
test: this is a structural check over its PARSED body, as in
test_invocations_store_wiring.py.
"""

from __future__ import annotations

import ast

from _ast_guard import calls_named
from _run_server_ast import run_server_ast


def _is_read_deadline_from_config_server(node: ast.expr) -> bool:
    if not (isinstance(node, ast.Call) and not node.keywords and len(node.args) == 1):
        return False
    callee, (arg,) = node.func, node.args
    return (
        isinstance(callee, ast.Attribute) and callee.attr == 'from_config'
        and isinstance(callee.value, ast.Name) and callee.value.id == 'ReadDeadline'
        and isinstance(arg, ast.Attribute) and arg.attr == 'server'
        and isinstance(arg.value, ast.Name) and arg.value.id == 'config'
    )


def test_run_server_builds_the_mcp_server_read_deadline_from_config_server():
    (create,) = calls_named(run_server_ast(), 'create_mcp_server')

    values = [kw.value for kw in create.keywords if kw.arg == 'read_deadline']
    assert len(values) == 1, 'create_mcp_server(...) in run_server passes no read_deadline'
    (value,) = values
    assert _is_read_deadline_from_config_server(value), (
        'create_mcp_server(...) in run_server must be given '
        f'read_deadline=ReadDeadline.from_config(config.server), not {ast.unparse(value)}'
    )
