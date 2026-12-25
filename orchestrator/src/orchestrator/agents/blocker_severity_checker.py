"""The blocker severity checker agent: its role, the pilot's prompt and schema, and the parse of its output.

Task 12182 ships the Fable 5.2 verifier of the task-11727 pilot
(plans/fable-evidence-package-2026-09-10/campaign-d2-r2/fable-filter/PREREG.md
and RESULTS.md, untracked in the main checkout). The schema is byte-for-byte
the pilot's. The prompt is verbatim except the pilot's diff sentence, which
assumed a one-commit clone ("HEAD^ its base, so `git show HEAD` is the diff");
it reads "{base} its base, so `git diff {base}...HEAD` is the diff", where
{base} is the sha workflow.py::TaskWorkflow._own_work_base returns. Authority:
Leo's ruling of 2026-12-06 (esc-12916-2, option B).

One unruled difference in the filling: the aggregated review cannot recover
the reviewer's own interleaved order of its findings, so
blocker_severity_check.py::check_blocker_severity lists them blockers first,
then suggestions. The pilot listed each review's issues as written.
"""

from __future__ import annotations

import importlib.resources
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import Any, TypeVar

from orchestrator.agents.roles import AgentRole

_ASSETS = importlib.resources.files('orchestrator.agents')

VERIFIER_PROMPT_TEMPLATE: str = _ASSETS.joinpath(
    'blocker_severity_checker_prompt.md'
).read_text(encoding='utf-8')
VERIFIER_SCHEMA: Mapping[str, Any] = MappingProxyType(
    json.loads(_ASSETS.joinpath('blocker_severity_checker_schema.json').read_text(encoding='utf-8'))
)

_SYSTEM_PROMPT = (
    'You verify findings from an automated code review. Follow the instructions '
    'exactly and return only the required JSON.'
)

BLOCKER_SEVERITY_CHECKER = AgentRole(
    name='blocker_severity_checker',
    system_prompt=_SYSTEM_PROMPT,
    allowed_tools=[],
    disallowed_tools=['Edit', 'Write', 'NotebookEdit', 'WebFetch', 'WebSearch'],
    default_model='claude-fable-5-2',
    default_budget=8.0,
    default_max_turns=60,
    mcp_families=frozenset(),
    # Sandboxed like the reviewers and the judge, which run the same
    # read-only, Bash-capable analysis of the same live worktree: the pilot ran
    # in a throwaway clone, and this role reads agent-authored text.
    sandboxed=True,
)

FINDING_FIELDS: tuple[str, ...] = ('severity', 'category', 'location', 'description', 'suggested_fix')
PLAN_CHARS = 5000
_PLACEHOLDER_RE = re.compile(r'\{(task|plan|findings|base)\}')


def finding_id(index: int) -> str:
    """The id the prompt gives the finding at *index*."""
    return f'F{index}'


def build_verifier_prompt(
    task: Mapping, plan: Mapping | None, findings: Sequence[Mapping], base: str,
) -> str:
    """Fill the pilot's template in one pass, as its filter_driver.py::prompt_for did, plus {base}."""
    task_block = {
        'title': task.get('title'),
        'description': task.get('description'),
        'test_strategy': task.get('testStrategy'),
        'details': task.get('details'),
    }
    numbered = [
        {'id': finding_id(i), **{key: finding.get(key, '') for key in FINDING_FIELDS}}
        for i, finding in enumerate(findings)
    ]
    values = {
        'task': json.dumps(task_block, indent=1, default=str),
        'plan': json.dumps(plan, default=str)[:PLAN_CHARS] if plan else '(none)',
        'findings': json.dumps(numbered, indent=1, default=str),
        'base': base,
    }
    return _PLACEHOLDER_RE.sub(lambda match: values[match.group(1)], VERIFIER_PROMPT_TEMPLATE)


class CheckerVerdict(StrEnum):
    REAL = 'real'
    NOT_REAL = 'not_real'


class IntroducedByChange(StrEnum):
    YES = 'yes'
    NO = 'no'
    UNCLEAR = 'unclear'


class SeverityOpinion(StrEnum):
    BLOCKING = 'blocking'
    SUGGESTION = 'suggestion'
    NOT_APPLICABLE = 'n/a'


class Confidence(StrEnum):
    HIGH = 'high'
    MEDIUM = 'medium'
    LOW = 'low'


@dataclass(frozen=True)
class FindingVerdict:
    """The checker's typed judgement of one finding."""

    finding_id: str
    verdict: CheckerVerdict
    introduced_by_change: IntroducedByChange
    severity_opinion: SeverityOpinion
    confidence: Confidence
    evidence: str


class InvalidVerdict(ValueError):
    """The checker's output departs from the schema or does not cover exactly the findings."""


_E = TypeVar('_E', bound=StrEnum)

_ENTRY_FIELDS = (
    'id', 'verdict', 'introduced_by_change', 'severity_opinion', 'confidence', 'evidence',
)


def _enum_value(entry: Mapping[str, Any], field: str, enum: type[_E]) -> _E:
    value = entry[field]
    try:
        return enum(value)
    except ValueError:
        raise InvalidVerdict(
            f'{entry["id"]}: {field}={value!r} is not one of {[m.value for m in enum]}'
        ) from None


def _parse_entry(entry: object) -> FindingVerdict:
    if not isinstance(entry, Mapping):
        raise InvalidVerdict(f'verdict entry {entry!r} is not an object')
    missing = [field for field in _ENTRY_FIELDS if field not in entry]
    if missing:
        raise InvalidVerdict(f'verdict entry {entry.get("id")!r} lacks {missing}')
    if not isinstance(entry['id'], str) or not isinstance(entry['evidence'], str):
        raise InvalidVerdict(f'verdict entry {entry["id"]!r}: id and evidence must be strings')
    return FindingVerdict(
        finding_id=entry['id'],
        verdict=_enum_value(entry, 'verdict', CheckerVerdict),
        introduced_by_change=_enum_value(entry, 'introduced_by_change', IntroducedByChange),
        severity_opinion=_enum_value(entry, 'severity_opinion', SeverityOpinion),
        confidence=_enum_value(entry, 'confidence', Confidence),
        evidence=entry['evidence'],
    )


def parse_verdicts(payload: object, finding_count: int) -> tuple[FindingVerdict, ...]:
    """Parse the checker's structured output, all or nothing, ordered by finding index.

    Raises InvalidVerdict on any departure from the schema, or when the ids
    are not exactly F0..F{finding_count-1}.
    """
    if not isinstance(payload, Mapping) or 'verdicts' not in payload:
        raise InvalidVerdict(f'payload is not an object with a "verdicts" key: {payload!r}')
    entries = payload['verdicts']
    if not isinstance(entries, list):
        raise InvalidVerdict(f'"verdicts" is not a list: {entries!r}')
    by_id: dict[str, FindingVerdict] = {}
    for entry in entries:
        parsed = _parse_entry(entry)
        if parsed.finding_id in by_id:
            raise InvalidVerdict(f'duplicate verdict id {parsed.finding_id}')
        by_id[parsed.finding_id] = parsed
    expected = [finding_id(i) for i in range(finding_count)]
    missing = [fid for fid in expected if fid not in by_id]
    extra = sorted(set(by_id) - set(expected))
    if missing or extra:
        raise InvalidVerdict(f'verdict ids do not match the findings: missing {missing}, extra {extra}')
    return tuple(by_id[fid] for fid in expected)
