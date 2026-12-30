#!/usr/bin/env python3
"""One lane's ``.task/plan.json`` as positional fields, for ``lib_plan_sync.sh``.

    python3 -I -S read_plan_record.py <plan.json>

Prints three lines, an empty field as an empty line:

    1 task_id        the plan's own task_id ('' when null or absent)
    2 anchor_id      the anchor entry's id ('' with no anchor)
    3 anchor_commit  the anchor entry's commit ('' with no anchor)

The anchor is the LAST entry whose status is "done" and whose commit is
non-empty, walking ``prerequisites`` then ``steps`` by key, never in document
order. A done entry without a commit is not an anchor and not an error.

Exit 0 with the fields; 3 when the file is not a plan (not JSON, or a field of
the wrong type); 4 when it cannot be read; 2 on a usage error. 3 and 4 print
nothing on stdout and one ``read_plan_record.py: <path>: <message>`` line on
stderr.

Why this is not ``orchestrator/src/orchestrator/artifacts.py::TaskArtifacts``:
that reader repairs a malformed plan on disk and needs the workspace venv. This
one only reads, once, and is stdlib-only so the host's ``python3`` can run it.
"""
from __future__ import annotations

import json
import sys
from typing import Any

PROG = 'read_plan_record.py'
EXIT_USAGE = 2
EXIT_UNPARSEABLE = 3
EXIT_UNREADABLE = 4


class Unparseable(Exception):
    """The record was read but is not a plan this reader can describe."""


def _optional_str(obj: dict[str, Any], key: str) -> str:
    value = obj.get(key)
    if value is None:
        return ''
    if not isinstance(value, str):
        raise Unparseable(f'{key!r} is a {type(value).__name__}, not a string or null')
    return value


def plan_fields(plan: dict[str, Any]) -> list[str]:
    anchor_id = anchor_commit = ''
    for key in ('prerequisites', 'steps'):
        entries = plan.get(key, [])
        if not isinstance(entries, list):
            raise Unparseable(f'{key!r} is not a list')
        for entry in entries:
            if not isinstance(entry, dict):
                raise Unparseable(f'an entry of {key!r} is not an object')
            entry_id, status, commit = (
                _optional_str(entry, field) for field in ('id', 'status', 'commit')
            )
            if status == 'done' and commit:
                anchor_id, anchor_commit = entry_id, commit
    return [_optional_str(plan, 'task_id'), anchor_id, anchor_commit]


def render(fields: list[str]) -> bytes:
    """One field per line; refuses a field that would span or split a line."""
    if any(char < ' ' for field in fields for char in field):
        raise Unparseable('a field holds a control character')
    return ''.join(f'{field}\n' for field in fields).encode('utf-8')


def _refuse(path: str, message: str, code: int) -> int:
    print(f'{PROG}: {path}: {message}', file=sys.stderr)
    return code


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print(f'usage: {PROG} <plan.json>', file=sys.stderr)
        return EXIT_USAGE
    path = argv[1]
    try:
        with open(path, 'rb') as handle:
            data = handle.read()
    except OSError as exc:
        return _refuse(path, exc.strerror or str(exc), EXIT_UNREADABLE)
    try:
        plan = json.loads(data)
        if not isinstance(plan, dict):
            raise Unparseable('the top level is not a JSON object')
        out = render(plan_fields(plan))
    except (ValueError, RecursionError, Unparseable) as exc:
        return _refuse(path, str(exc), EXIT_UNPARSEABLE)
    sys.stdout.buffer.write(out)
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv))
