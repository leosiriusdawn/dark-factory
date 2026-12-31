"""A stub run-all suite for a real tree: a runner that runs the one member it is asked for.

``suite/run_all.sh`` discovers ``suite/test_*.sh``, runs only ``$ONLY`` and
appends the run-all records to the verify event channel. It exits 1 iff that
member failed. Like the real producer, whose record size is capped, its
``run_finish`` omits names whenever it skipped a member: a one-member run
skips all the others, so a reader of ``run_finish``'s name lists would miss
the failure.
"""

from __future__ import annotations

import shlex
from collections.abc import Mapping

from orchestrator.verify_event_channel import VERIFY_EVENT_LOG_ENV

__all__ = ['MEMBER_COMMAND', 'failing_on', 'suite_files']

MEMBER_COMMAND = 'ONLY={member} bash suite/run_all.sh'

_RUNNER = f'''\
#!/usr/bin/env bash
emit() {{ printf '%s\\n' "$1" >> "${{{VERIFY_EVENT_LOG_ENV}:?}}"; }}

emit '{{"v":1,"event":"run_start"}}'
skipped=0
failed=''
for script in suite/test_*.sh; do
  name=$(basename "$script")
  if [ "$name" != "$ONLY" ]; then
    skipped=$((skipped + 1))
    continue
  fi
  bash "$script"
  rc=$?
  emit "{{\\"v\\":1,\\"event\\":\\"member_finish\\",\\"member\\":\\"$name\\",\\"attempt\\":1,\\"rc\\":$rc}}"
  [ "$rc" = 0 ] || failed="\\"$name\\""
done
emit "{{\\"v\\":1,\\"event\\":\\"run_finish\\",\\"failed\\":[$failed],\\"interrupted\\":false,\\"names_omitted\\":$skipped}}"
[ -z "$failed" ]
'''


def suite_files(members: Mapping[str, str]) -> dict[str, str]:
    """The runner and each member script, by path in the tree."""
    return {'suite/run_all.sh': _RUNNER, **{f'suite/{name}': script for name, script in members.items()}}


def failing_on(bad_file: str) -> str:
    """A member script that fails iff *bad_file* is at the tree's root."""
    bad = shlex.quote(bad_file)
    return f'if [ -e {bad} ]; then echo {shlex.quote(f"FAIL: {bad_file} is in this tree")}; exit 1; fi\n'
