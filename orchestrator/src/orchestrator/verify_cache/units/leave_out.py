"""What becomes of a program that could be left out of a build
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.4 Before a build, R2, R8).

begin judges every program of a pass before its build, and open and the session's report come after
it, each in a process of its own. This module is what begin hands on to them, a BegunPass: each
program of which a build recording held when begin asked its inputs again, with those recordings, and,
for a program begin left out, the recording each of its units replays. hand_on saves it under
BEGUN_DIR, before begin answers, and journals its name. The document cites recordings by their ids, as
a unit's decision does (decide.py), and the session's recordings hold the rest.
"""
from __future__ import annotations

import json
import secrets
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

from shared.safe_io import atomic_write_text

from orchestrator.verify_cache.units import journal
from orchestrator.verify_cache.units.documents import (
    BuildCitation,
    Citation,
    CitedBuild,
    CitedRun,
    DocumentError,
    SessionRecordings,
    loaded,
)
from orchestrator.verify_cache.units.fields import Fields

BEGUN_SCHEMA: Final = 'df.verify-begun/1'


@dataclass(frozen=True)
class BegunProgram:
    """A program of which build recordings *held* when begin judged it: the most recent of each
    outcome, the most recent of all first. *replays* is the recording each of its units replays, in the
    order of the first build's tests, when begin left the program out; None when it had it built."""

    held: tuple[CitedBuild, ...]
    replays: tuple[CitedRun, ...] | None = None

    def __post_init__(self) -> None:
        if len({cited.build.program for cited in self.held}) != 1:
            raise ValueError(f'the held builds of one program are of {[cited.build.program for cited in self.held]}')
        if self.replays is not None and len(self.replays) != len(self.held[0].build.tests):
            raise ValueError(f'{self.program!r} was left out with {len(self.replays)} recordings '
                             f'for its {len(self.held[0].build.tests)} tests')

    @property
    def program(self) -> str:
        return self.held[0].build.program

    def to_wire(self) -> dict[str, Any]:
        return {
            'program': self.program, 'held': [cited.cites.to_wire() for cited in self.held],
            'replays': None if self.replays is None else [cited.cites.to_wire() for cited in self.replays],
        }

    @classmethod
    def from_wire(cls, raw: object, recordings: SessionRecordings, where: str) -> BegunProgram:
        fields = Fields(raw, where, ('program', 'held', 'replays'))
        found = cls(
            fields.objects('held', lambda cites, at: _cited_build(BuildCitation.from_wire(cites, at), recordings, at)),
            None if fields.is_null('replays') else fields.objects(
                'replays', lambda cites, at: _cited_run(Citation.from_wire(cites, at), recordings, at)),
        )
        if found.program != fields.text('program'):
            raise ValueError(f'{where} is of {fields.text("program")!r} and cites the builds of {found.program!r}')
        return found


@dataclass(frozen=True)
class BegunPass:
    """What begin hands on of one pass: the conf it asked under, the base of the units' temporary
    directories, and its programs of which a build recording held."""

    policy_key: str
    units_temp_base: str
    programs: tuple[BegunProgram, ...]

    def to_wire(self) -> dict[str, Any]:
        return {
            'schema': BEGUN_SCHEMA, 'policy_key': self.policy_key, 'units_temp_base': self.units_temp_base,
            'programs': [program.to_wire() for program in self.programs],
        }

    @classmethod
    def from_wire(cls, raw: object, recordings: SessionRecordings, where: str = 'begun') -> BegunPass:
        fields = Fields(raw, where, ('schema', 'policy_key', 'units_temp_base', 'programs'))
        if (schema := fields.text('schema')) != BEGUN_SCHEMA:
            raise ValueError(f'{fields.at("schema")} is {schema!r}, expected {BEGUN_SCHEMA!r}')
        return cls(
            fields.text('policy_key'), fields.text('units_temp_base'),
            fields.objects('programs', lambda program, at: BegunProgram.from_wire(program, recordings, at)),
        )


def _cited_build(cites: BuildCitation, recordings: SessionRecordings, where: str) -> CitedBuild:
    found = recordings.cited_build(cites.build_id)
    if found is None or found.cites != cites:
        raise ValueError(f"{where} cites the build recording {cites.build_id}, which is not among the session's")
    return found


def _cited_run(cites: Citation, recordings: SessionRecordings, where: str) -> CitedRun:
    found = recordings.cited_run(cites.recording_id)
    if found is None or found.cites != cites:
        raise ValueError(f"{where} cites the recording {cites.recording_id}, which is not among the session's")
    return found


def hand_on(session_dir: Path, begun: BegunPass) -> None:
    """Saves *begun* and journals the document that holds it; nothing for a pass none of whose builds held."""
    if not begun.programs:
        return
    directory = session_dir / journal.BEGUN_DIR
    directory.mkdir(exist_ok=True)
    document = f'{secrets.token_hex(8)}.json'
    atomic_write_text(directory / document, json.dumps(begun.to_wire()))
    journal.append(session_dir, journal.Begun(document))


def begun_passes(
    session_dir: Path, records: Iterable[journal.Record], recordings: SessionRecordings | None,
) -> tuple[BegunPass, ...]:
    """What each begin of *records* handed on, in their order, its citations resolved in *recordings*,
    the session's (None: they cannot be read). DocumentError for a document that cannot be read so: a
    program may have been left out that nothing else names."""
    return tuple(_begun_pass(session_dir / journal.BEGUN_DIR / record.document, recordings)
                 for record in records if isinstance(record, journal.Begun))


def _begun_pass(path: Path, recordings: SessionRecordings | None) -> BegunPass:
    if recordings is None:
        raise DocumentError(f"begun {path}: the session's recordings, which it cites, cannot be read")
    text = path.read_bytes()
    return loaded(f'begun {path}', lambda: BegunPass.from_wire(json.loads(text), recordings))
