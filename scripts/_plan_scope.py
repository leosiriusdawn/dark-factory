"""The defensive decoders and event lens that read a task's declared file scope
out of tasks.db metadata and runs.db event payloads, shared by the wiped-metadata
audit, the tagger debris census and the repair so the three read a record's
scope identically.

This module stays a flat sibling in ``scripts/`` under the import-resolution
contract in ``scripts/_task_db_scan.py``'s module docstring.
"""
from __future__ import annotations

import json
from collections.abc import Mapping
from types import MappingProxyType

# FIDELITY IS LOAD-BEARING, NOT DECORATION. A FILE_LEVEL record is a faithful
# plan.files list and could in principle be backfilled verbatim. A LOCK_LEVEL
# record is the lock-level MODULE set and must NEVER be presented as if it
# were plan.files — writing a module path into metadata.files would corrupt
# any downstream repair. The label makes that distinction machine-checkable
# instead of relying on a reader knowing the emit-site history.
FIDELITY_FILE_LEVEL = "file_level"
FIDELITY_LOCK_LEVEL = "lock_level"

# Event types carrying a recoverable plan scope, mapped to
# (payload key, source label, fidelity).
#
#   phase_skipped.plan_files  (workflow.py:4275, :4447) — TRUE file-level
#       plan.files, snapshotted at the moment revalidation/SIMPLE_TASK
#       planning skipped a phase.
#   set_to_plan.files  (scheduler.py:6987-6994) — DELIBERATELY LOCK-LEVEL.
#       event_store.py:77-82 and scheduler.py:6982-6984 both state that this
#       payload carries `needed`, the lock-level module set, and NOT the
#       file-level persist set — the emit site keeps it that way on purpose
#       to preserve the reify zeta-gate contract. It therefore reaches more
#       tasks than any file-level source but its paths are MODULE paths.
#       Tagged LOCK_LEVEL so it can only ever be used as a "this task
#       declared a non-empty scope" presence signal.
EVENT_PLAN_SOURCES: Mapping[str, tuple[str, str, str]] = MappingProxyType({
    "phase_skipped": ("plan_files", "phase_skipped_event", FIDELITY_FILE_LEVEL),
    "set_to_plan": ("files", "set_to_plan_event", FIDELITY_LOCK_LEVEL),
})


def coerce_file_list(value: object) -> tuple[str, ...]:
    """Coerce a raw JSON ``files`` value into a tuple of non-empty paths.

    Anything that is not a list (None, a bare string, a dict, a number)
    degrades to an empty tuple rather than raising — a wrong-typed ``files``
    is corrupt data to be reported as "no scope", not a reason to abort a
    3000-row sweep. Non-string and empty entries inside an otherwise-valid
    list are dropped so downstream string formatting can never blow up on a
    stray ``None``.
    """
    if not isinstance(value, list):
        return ()
    return tuple(entry for entry in value if isinstance(entry, str) and entry)


def decode_files(raw: object, key: str = "files") -> tuple[str, ...]:
    """Decode a JSON blob and pull *key* out of it as a file tuple.

    Degrades to an empty tuple for NULL, malformed JSON, or a payload that
    decodes to anything other than a dict.
    """
    if not raw or not isinstance(raw, (str, bytes)):
        return ()
    try:
        payload = json.loads(raw)
    except (ValueError, TypeError):
        return ()
    if not isinstance(payload, dict):
        return ()
    return coerce_file_list(payload.get(key))
