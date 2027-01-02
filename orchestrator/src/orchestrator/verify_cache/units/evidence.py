"""What is kept of a divergence for the agent that fixes it (plans/verify-result-cache-prd-a8-recorded-runs.md
A8.6 step 3): what its recording and its run observed, and how the later runs ended; for a wrong build
what came out of the recorded build and of this one, and the inputs of both.

A divergence evicts its recording at once and its session's directory goes with the verify, so the
evidence is written before the pin and outlives both: a filing that is tried again still carries it.
There is one file per site, the program or script and the kind one task is about, and it holds the
site's latest divergence. So a storm keeps no more files than it has sites. A task's text says how the
two sides differ, within a bound, and names the file that has them whole.
"""
from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Final

from shared.safe_io import atomic_write_text

from orchestrator.verify_cache.units.documents import (
    Divergence,
    DivergenceKind,
    LaterRunOutcome,
    OutcomesDiffer,
    TestUnitClass,
    loaded,
)
from orchestrator.verify_cache.units.fields import Fields, canonical_json, member
from orchestrator.verify_cache.units.parts import Observation, ObservationKind, ObservationSet

SCHEMA: Final = 'df.verify-divergence/1'
#: How many observations of each difference a task's text lists.
DIFFERENCES_TOLD: Final = 15
#: How much of an answer it quotes: a directory's lists every entry.
_ANSWER_TOLD: Final = 120
_KEYS: Final = ('schema', 'kind', 'subject', 'class', 'at', 'later_runs', 'recorded', 'ran')


@dataclass(frozen=True)
class Evidence:
    """A divergence, and when its verify's report brought it."""

    divergence: Divergence
    at: datetime

    def dump(self) -> str:
        """The document as JSON, each observation on a line of its own."""
        divergence = self.divergence
        fields = {
            'schema': canonical_json(SCHEMA),
            'kind': canonical_json(divergence.kind.value),
            'subject': canonical_json(divergence.subject),
            'class': canonical_json(divergence.unit_class.value),
            'at': canonical_json(self.at.isoformat()),
            'later_runs': canonical_json([outcome.value for outcome in divergence.later_runs]),
            'recorded': _lines(divergence.recorded_observations),
            'ran': _lines(divergence.run_observations),
        }
        if divergence.outcomes is not None:
            fields['outcomes'] = canonical_json(divergence.outcomes.to_wire())
        return '{\n' + ',\n'.join(f'"{name}": {text}' for name, text in fields.items()) + '\n}\n'

    @classmethod
    def load(cls, text: str) -> Evidence:
        return loaded('divergence', lambda: cls._from_wire(json.loads(text)))

    @classmethod
    def _from_wire(cls, raw: object) -> Evidence:
        fields = Fields(raw, 'divergence', _KEYS, ('outcomes',))
        if (schema := fields.text('schema')) != SCHEMA:
            raise ValueError(f'{fields.at("schema")} is {schema!r}, expected {SCHEMA!r}')
        later_runs = fields.objects('later_runs', lambda raw, where: member(LaterRunOutcome, str(raw), where))
        return cls(
            Divergence(
                fields.choice('kind', DivergenceKind), fields.text('subject'), fields.choice('class', TestUnitClass),
                _observations(fields, 'recorded'), _observations(fields, 'ran'), later_runs, OutcomesDiffer.of(fields),
            ),
            fields.instant('at'),
        )


def _lines(observations: ObservationSet | None) -> str:
    if observations is None:
        return 'null'
    return '[' + ','.join(f'\n{canonical_json(observation.to_wire())}' for observation in observations) + '\n]'


def _observations(fields: Fields, name: str) -> ObservationSet | None:
    return None if fields.is_null(name) else ObservationSet(fields.objects(name, Observation.from_wire))


@dataclass(frozen=True)
class NoEvidence:
    """Why a site's evidence cannot be read."""

    reason: str


@dataclass(frozen=True)
class EvidenceFiles:
    """The evidence of a project's divergences, one file in *directory* per site, by the site's name."""

    directory: Path

    @classmethod
    def of(cls, project_root: Path) -> EvidenceFiles:
        return cls(project_root / 'data' / 'verify_cache' / 'divergences')

    def path(self, name: str) -> Path:
        return self.directory / f'{name}.json'

    def names(self) -> frozenset[str]:
        """The sites something is kept of."""
        return frozenset(path.stem for path in self.directory.glob('*.json'))

    def keep(self, name: str, evidence: Evidence) -> None:
        """Write *evidence* as site *name*'s, in place of any earlier one's."""
        atomic_write_text(self.path(name), evidence.dump(), mkdir=True)

    def read(self, name: str) -> Evidence | NoEvidence:
        path = self.path(name)
        try:
            return Evidence.load(path.read_text(encoding='utf-8'))
        except FileNotFoundError:
            return NoEvidence(f'{path} does not exist')
        except (OSError, ValueError) as exc:
            return NoEvidence(f'{path} cannot be read: {exc}')

    def remove(self, name: str) -> None:
        self.path(name).unlink(missing_ok=True)

    def told(self, name: str) -> str:
        """What a task's text says of site *name*'s latest divergence."""
        evidence = self.read(name)
        if isinstance(evidence, NoEvidence):
            return f'What was observed is not kept: {evidence.reason}.'
        return f'{_told(evidence)}\nBoth sides whole, one observation a line: `{self.path(name)}`.'


def _told(evidence: Evidence) -> str:
    divergence = evidence.divergence
    recorded, ran = divergence.recorded_observations, divergence.run_observations
    later_runs = ', '.join(outcome.value for outcome in divergence.later_runs) or 'there were none'
    lines = [
        f'The latest divergence is of `{divergence.subject}`, reported {evidence.at.isoformat()}.',
        f'Its later runs: {later_runs}.',
        'There is no recording of what it observed.' if recorded is None
        else f'Its recording observed {len(recorded)} things.',
        'There is no run to compare with it.' if ran is None else f'The run observed {len(ran)} things.',
    ]
    if divergence.outcomes is not None:
        lines += [*_outcomes(divergence.outcomes), 'What the two sides observed are the inputs of the two builds.']
    if recorded is not None and ran is not None:
        lines += _differences(recorded, ran)
    return '\n'.join(lines)


def _outcomes(outcomes: OutcomesDiffer) -> list[str]:
    """How what came out of a build differs from what its recording says."""
    recorded, built = outcomes.recorded, outcomes.built
    content = (f'Its content came out as recorded, `{built.identity}`.' if recorded.identity == built.identity
               else f'Its content is `{recorded.identity}` in the recording and came out as `{built.identity}`.')
    return [
        content,
        *_listed('Only the recording lists the tests', [f'`{test}`' for test in sorted(recorded.tests - built.tests)]),
        *_listed('Only the build lists the tests', [f'`{test}`' for test in sorted(built.tests - recorded.tests)]),
    ]


def _differences(recorded: ObservationSet, ran: ObservationSet) -> list[str]:
    """How *ran* differs from *recorded*, asked about by kind and path."""
    in_recording, in_run = _answers(recorded), _answers(ran)
    listed = [
        *_listed('Only the recording observed', [
            f'{_named(*asked)}: {_quoted(answer)}' for asked, answer in in_recording.items() if asked not in in_run]),
        *_listed('Only the run observed', [
            f'{_named(*asked)}: {_quoted(answer)}' for asked, answer in in_run.items() if asked not in in_recording]),
        *_listed('Answered differently', [
            f'{_named(*asked)}: {_quoted(answer)} in the recording, {_quoted(in_run[asked])} in the run'
            for asked, answer in in_recording.items() if in_run.get(asked, answer) != answer]),
    ]
    return listed or ['The two observed the same.']


def _answers(observations: ObservationSet) -> dict[tuple[ObservationKind, str], str]:
    return {(observation.kind, observation.path): observation.answer for observation in observations}


def _listed(heading: str, items: Sequence[str]) -> list[str]:
    if not items:
        return []
    more = [f'- and {len(items) - DIFFERENCES_TOLD} more'] if len(items) > DIFFERENCES_TOLD else []
    return [f'{heading} ({len(items)}):', *(f'- {item}' for item in items[:DIFFERENCES_TOLD]), *more]


def _named(kind: ObservationKind, path: str) -> str:
    """An observation by its kind and path. A path of the checkout is stored relative to it, and is told
    beneath ``<checkout>``: a bare one would claim that path in the project the task goes into."""
    return f'{kind.value} `{path if path.startswith("/") else f"<checkout>/{path}"}`'


def _quoted(answer: str) -> str:
    return f'`{answer if len(answer) <= _ANSWER_TOLD else answer[:_ANSWER_TOLD] + "…"}`'
