"""The build recording of one built program (plans/verify-result-cache-prd-a8-recorded-runs.md A8.3
Builds): what the program was built from, read after its build.

``open`` records each built program of a pass with record_build. ``begin`` asks the same inputs again,
through observations.input_file and input_tree, to tell whether a build would make the same program;
is_build_of says which recordings are of that build at all. Paths in the programs document are resolved against the checkout's root.
"""
from __future__ import annotations

from datetime import datetime
from types import MappingProxyType

from orchestrator.verify_cache.units.documents import (
    Policy,
    ProgramEntry,
    RecordedBuild,
    Session,
    TestUnitClass,
)
from orchestrator.verify_cache.units.observations import Moment, input_file, input_tree
from orchestrator.verify_cache.units.parts import ObservationSet


def is_build_of(build: RecordedBuild, entry: ProgramEntry, unit_class: TestUnitClass) -> bool:
    """Whether *build* was made of *entry*'s program under its selection and facts, in a pass of *unit_class*."""
    return (
        build.program == entry.program and build.unit_class is unit_class and build.selection == entry.selection
        and dict(build.facts) == dict(entry.facts)
    )


def record_build(
    entry: ProgramEntry, identity: str, moment: Moment, session: Session, policy: Policy, now: datetime, *,
    unit_class: TestUnitClass,
) -> RecordedBuild | None:
    """The build recording of *entry*'s program, whose content identity is *identity*, from a pass of
    *unit_class*, its inputs as they are at *moment*; None for a program built without inputs, one
    the policy never build-records, and every program of a session that runs everything."""
    built = entry.built
    if built is None or built.inputs is None or session.runs_everything is not None:
        return None
    if any(row.program == entry.program for row in policy.never_record_build):
        return None
    inputs = ObservationSet((
        *(input_file(path, moment) for path in built.inputs.files),
        *(input_tree(path, moment) for path in built.inputs.dirs),
    ))
    return RecordedBuild(
        program=entry.program,
        unit_class=unit_class,
        selection=entry.selection,
        identity=identity,
        tests=built.tests,
        inputs=inputs,
        input_env=MappingProxyType(dict(built.inputs.env)),
        facts=MappingProxyType(dict(entry.facts)),
        built_at=now,
    )
