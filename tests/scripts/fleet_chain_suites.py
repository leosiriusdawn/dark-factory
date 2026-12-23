"""The test-suite directories a shell verify chain runs, read from its pytest clauses.

Shared by the fleet partition guard (``tests/scripts/test_fallback_verify_config.py``)
and the leg-budget gate (``tests/scripts/test_module_verify_budgets.py``), so both
read a chain's suites through one parser.
"""

from __future__ import annotations

import posixpath
import shlex

import verify_command_invariants as vci

__all__ = ['fleet_pytest_suite_names', 'shell_clauses']

#: Shell tokens that end one simple command. ``(`` and ``)`` also open and
#: close a subshell, whose ``cd`` does not leak past it.
_SHELL_CLAUSE_ENDS = frozenset({'&&', '||', ';', '|', '(', ')'})


def shell_clauses(cmd: str) -> list[tuple[list[str], str | None]]:
    """*cmd* as ``(clause tokens, the operator that ended the clause)`` pairs, in order.

    The last clause's operator is ``None``.
    """
    lexer = shlex.shlex(cmd, posix=True, punctuation_chars=True)
    lexer.whitespace_split = True
    clauses: list[tuple[list[str], str | None]] = []
    clause: list[str] = []
    for token in lexer:
        if token in _SHELL_CLAUSE_ENDS:
            clauses.append((clause, token))
            clause = []
        else:
            clause.append(token)
    clauses.append((clause, None))
    return clauses


def fleet_pytest_suite_names(cmd: str) -> set[str]:
    """Every test-suite directory the fleet TEST chain runs, keyed as MEASURED_FLEET_SEGMENT_SECS is.

    A suite run from inside a member (``cd <member> && uv run pytest tests/``)
    is keyed by that member's directory; one run from the repo root by its
    normalised repo-relative target path (``tests/scripts``).

    Walks the shell clauses, tracking cwd through ``cd`` clauses and keeping a
    subshell's ``cd`` inside it (the cockpit clause is a presence-guarded
    subshell). A ``uv run --directory <member>`` before the pytest token runs
    that one clause from inside the member, as a ``cd`` would. Each pytest clause's targets come from the shared
    ``vci.positional_targets`` given ``vci.PYTEST_VALUE_FLAGS``, so flags before
    or between targets, value-taking flags and a missing ``--timeout`` do not
    change the result. A value-taking flag missing from that set would donate
    its value as a phantom suite, which the partition guard reports as
    UNACCOUNTED.
    ``tests/scripts/test_fallback_verify_config.py::test_fleet_pytest_suite_names_reads_each_chain_shape`` pins the shapes.
    """
    cwds = ['.']
    suites: set[str] = set()
    for clause, ended_by in shell_clauses(cmd):
        if len(clause) == 2 and clause[0] == 'cd':
            cwds[-1] = posixpath.normpath(posixpath.join(cwds[-1], clause[1]))
        elif vci.PYTEST in clause:
            targets = vci.positional_targets(
                shlex.join(clause), vci.PYTEST, value_flags=vci.PYTEST_VALUE_FLAGS
            )
            cwd = posixpath.normpath(posixpath.join(cwds[-1], _uv_directory(clause)))
            suites.update(cwd if cwd != '.' else posixpath.normpath(t) for t in targets)
        if ended_by == '(':
            cwds.append(cwds[-1])
        elif ended_by == ')':
            cwds.pop()
    return suites


def _uv_directory(clause: list[str]) -> str:
    """The ``--directory`` uv runs *clause* from, ``'.'`` when it names none; only tokens before the pytest token count."""
    head = clause[: clause.index(vci.PYTEST)]
    for index, token in enumerate(head):
        if token == '--directory' and index + 1 < len(head):
            return head[index + 1]
        if token.startswith('--directory='):
            return token.split('=', 1)[1]
    return '.'
