"""plan.json test fixtures derived from the producer's golden record.

``fixtures/warm_lane_golden/plan.json`` holds the bytes dark-factory's plan
serialiser writes.  :func:`golden_plan` loads it and substitutes VALUES only, so
every fixture carries the producer's own key set and a key the producer renames
makes fixture building fail instead of being re-added here under its old name.
A test that needs the golden bytes unmodified copies the file.

Bash callers run it as a script, isolated::

    python3 -I _golden_plan.py <shape> <task_id> [<prereq|step>:<id>:<status>:<commit>]...

which prints the plan with no trailing newline, or exits 1 with the refusal on
stderr.  Stdlib only: bash callers run it under the host's ``python3``.
"""
from __future__ import annotations

import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

GOLDEN_PLAN = Path(__file__).parent / 'fixtures' / 'warm_lane_golden' / 'plan.json'

SHAPES = ('indented', 'compact', 'commit-first', 'steps-first')

_ARRAYS = {'prereq': 'prerequisites', 'step': 'steps'}


class GoldenPlanError(ValueError):
    """The requested fixture cannot be derived from the golden."""


def _require(obj: dict[str, Any], key: str, where: str) -> Any:
    if key not in obj:
        raise GoldenPlanError(f'{GOLDEN_PLAN}: {where} carries no {key!r} key to substitute')
    return obj[key]


def _key_first(obj: dict[str, Any], key: str) -> dict[str, Any]:
    return {key: obj[key], **obj}


def _entry(array: str, template: dict[str, Any], values: dict[str, str | None]) -> dict[str, Any]:
    for key in values:
        _require(template, key, f'the first {array!r} entry')
    return {**template, **values}


def _parse_spec(spec: str) -> tuple[str, dict[str, str | None]]:
    parts = spec.split(':')
    if len(parts) != 4 or parts[0] not in _ARRAYS or not parts[1] or not parts[2]:
        raise GoldenPlanError(
            f'malformed SPEC {spec!r}: want <prereq|step>:<id>:<status>:<commit>, '
            'only <commit> may be empty',
        )
    array, entry_id, status, commit = parts
    return _ARRAYS[array], {'id': entry_id, 'status': status, 'commit': commit or None}


def golden_plan(task_id: str, specs: Sequence[str] = (), shape: str = 'indented') -> str:
    """The golden plan with its ``task_id`` and its two entry arrays substituted.

    Each SPEC becomes one entry, in order, copied from the golden's first entry
    of the array it names; an empty ``<commit>`` becomes ``null`` and an array no
    SPEC names becomes ``[]``.  *shape* varies only the rendering: ``commit-first``
    and ``steps-first`` move that key to the front of its object.
    """
    if shape not in SHAPES:
        raise GoldenPlanError(f'unknown shape {shape!r}: want one of {", ".join(SHAPES)}')
    doc = json.loads(GOLDEN_PLAN.read_bytes())
    _require(doc, 'task_id', 'the plan')
    templates = {array: _require(doc, array, 'the plan')[0] for array in _ARRAYS.values()}

    rebuilt: dict[str, list[dict[str, Any]]] = {array: [] for array in templates}
    for array, values in map(_parse_spec, specs):
        entry = _entry(array, templates[array], values)
        rebuilt[array].append(_key_first(entry, 'commit') if shape == 'commit-first' else entry)
    doc = {**doc, 'task_id': task_id, **rebuilt}
    if shape == 'steps-first':
        doc = _key_first(doc, 'steps')

    if shape == 'compact':
        return json.dumps(doc, separators=(',', ':'))
    return json.dumps(doc, indent=2)


def _main(argv: Sequence[str]) -> int:
    if len(argv) < 3:
        print('usage: _golden_plan.py <shape> <task_id> [<SPEC>]...', file=sys.stderr)
        return 2
    try:
        sys.stdout.write(golden_plan(argv[2], argv[3:], argv[1]))
    except GoldenPlanError as exc:
        print(f'_golden_plan.py: {exc}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(_main(sys.argv))
