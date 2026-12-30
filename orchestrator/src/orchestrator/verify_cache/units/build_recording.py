"""The build recording of one built program (plans/verify-result-cache-prd-a8-recorded-runs.md A8.3
Builds): what the program was built from, read after its build.

``open`` records each built program of a pass with record_build. Leaf C1's ``begin`` asks the same
inputs again, through observations.input_file and input_tree, to tell whether a build would make
the same program. Paths in the programs document are resolved against the checkout's root.
"""
from __future__ import annotations

from datetime import datetime
from pathlib import Path
from types import MappingProxyType

from orchestrator.verify_cache.units.collector import Checkout
from orchestrator.verify_cache.units.content_identity import content_identity
from orchestrator.verify_cache.units.documents import (
    Policy,
    ProgramEntry,
    RecordedBuild,
    Session,
    TestUnitClass,
)
from orchestrator.verify_cache.units.observations import Asker, input_file, input_tree


def record_build(
    entry: ProgramEntry, checkout: Checkout, asker: Asker, session: Session, policy: Policy, now: datetime,
    *, unit_class: TestUnitClass,
) -> RecordedBuild | None:
    """The build recording of *entry*'s program, from a pass of *unit_class*, as it is now; None for
    a program built without inputs, one the policy never build-records, and every program of a
    retry session."""
    built = entry.built
    if built is None or built.inputs is None or session.retry:
        return None
    if any(row.program == entry.program for row in policy.never_record_build):
        return None
    roots = checkout.roots
    inputs = (
        *(input_file(path, roots, checkout.tree, asker) for path in built.inputs.files),
        *(input_tree(path, roots, asker) for path in built.inputs.dirs),
    )
    return RecordedBuild(
        program=entry.program,
        unit_class=unit_class,
        selection=entry.selection,
        identity=content_identity(Path(roots.asked(built.path))).digest,
        tests=built.tests,
        inputs=inputs,
        input_env=MappingProxyType(dict(built.inputs.env)),
        facts=MappingProxyType(dict(entry.facts)),
        built_at=now,
    )
