#!/usr/bin/env python3
"""Reload a running orchestrator's config and confirm that named keys took effect.

A deterministic task's step after a config edit has landed on main. Run it from
the main checkout:

  .venv/bin/python scripts/reload_orchestrator_config.py [--expect KEY=VALUE ...] [--expect-absent KEY ...]

Give at least one --expect or --expect-absent; each may be repeated, and the
output follows the command line's order. It runs three steps, and each one
refuses before the next can run:

1. Read --config (default: this checkout's dark-factory-orchestrator.yaml) and
   confirm every --expect KEY already holds VALUE on disk, and every
   --expect-absent KEY resolves to nothing there. Until the edit has landed,
   nothing is reloaded.
2. Call reload_config on the orchestrator whose escalation MCP listens on that
   file's `escalation.port`. The call goes through scripts/_config_reload_gate.py,
   which refuses a reload that did not commit a re-read of this exact file.
3. Read each key's disposition in the report. A key that was `applied`, or that
   is not listed at all (`already_live`), passes. A key that is
   `restart_required`, unknown to the running code, or ignored by it fails.

KEY is a dotted config path. A segment may name one entry of a list with a
selector, `name[field=value]`: the one element of the list at `name` that is a
mapping whose `field` holds exactly the string `value` (a selector value may
hold `.` and `=`, never `[` or `]`). So
`git.offline_lane_commands[name=verify-cache-audit].command` is that lane
entry's command. No such element reads as absent, so not landed; more than one
is refused as `ambiguous_entry`. A key's disposition is read at its path with
selectors removed (`git.offline_lane_commands`), since a reload reports a list
whole.

KEY ends at the first `=` outside brackets. VALUE is everything after it, read
as JSON when it parses as JSON and as the literal string otherwise: `mode=on`
is the string "on" and `chain_cap=6` is the int 6. A bool matches only a bool,
so `flag=1` never matches `true`. An --expect-absent KEY is a key alone, with
no `=VALUE`, and its disposition is read like any key's. Each KEY may be named
once across both flags.

Exit 0 when every key passes, 1 otherwise, 2 on a usage error. All output goes
to stdout: one PASS, FAIL or SKIP line per key (SKIP: on disk, but not
reloaded because another key is not), then a last line of compact JSON,
{"verdict", "checked": {key: disposition}, "failures": [key]}, bounded to 400
characters (the predicate `note` cap in docs/task-authoring.md). The script never
writes a file, lands an edit or restarts anything, so a re-run after a pass
passes again.
"""
from __future__ import annotations

import argparse
import enum
import json
import re
import sys
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import NamedTuple

import yaml
from _config_reload_gate import ReloadFailure, ReloadNotConfirmed, fetch_reload_report

NOTE_CAP = 400
DEFAULT_CONFIG = Path(__file__).resolve().parents[1] / 'dark-factory-orchestrator.yaml'
ABSENT = object()
_SHOWN_VALUE_CHARS = 120


class Disposition(enum.StrEnum):
    APPLIED = 'applied'
    ALREADY_LIVE = 'already_live'
    LANDED = 'landed'
    NOT_LANDED = 'not_landed'
    CONFIG_UNREADABLE = 'config_unreadable'
    NO_ESCALATION_PORT = 'no_escalation_port'
    RESTART_REQUIRED = 'restart_required'
    UNKNOWN_KEY = 'unknown_key'
    IGNORED_KEY = 'ignored_key'
    AMBIGUOUS_ENTRY = 'ambiguous_entry'


PASSING = frozenset({Disposition.APPLIED, Disposition.ALREADY_LIVE})
NEVER_A_FAILURE = PASSING | {Disposition.LANDED}


_SEGMENT = re.compile(r'(?P<name>[^.\[\]=]+)(?:\[(?P<field>[^\[\]=]+)=(?P<value>[^\[\]]+)\])?')
_KEY_GRAMMAR = 'DOTTED.KEY, where a segment may be key[field=value]'


@dataclass(frozen=True)
class Selector:
    field: str
    value: str

    def __str__(self) -> str:
        return f'{self.field}={self.value}'

    def matches(self, element: object) -> bool:
        return (isinstance(element, dict) and type(element.get(self.field)) is str
                and element[self.field] == self.value)


@dataclass(frozen=True)
class Segment:
    name: str
    selector: Selector | None = None

    def __str__(self) -> str:
        return self.name if self.selector is None else f'{self.name}[{self.selector}]'


class LeadingKey(NamedTuple):
    path: tuple[Segment, ...]
    rest: str


def _leading_key(text: str) -> LeadingKey | None:
    """The key *text* opens with, and the text after it; None when *text*
    does not open with a well-formed key."""
    segments, pos = [], 0
    while (match := _SEGMENT.match(text, pos)) is not None:
        field, value = match.group('field', 'value')
        segments.append(Segment(match['name'], Selector(field, value) if field else None))
        pos = match.end()
        if not text.startswith('.', pos):
            return LeadingKey(tuple(segments), text[pos:])
        pos += 1
    return None


@dataclass(frozen=True)
class Expectation:
    path: tuple[Segment, ...]
    value: object

    @property
    def key(self) -> str:
        return '.'.join(map(str, self.path))

    @property
    def report_path(self) -> tuple[str, ...]:
        return tuple(segment.name for segment in self.path)

    @classmethod
    def parse(cls, text: str) -> Expectation:
        leading = _leading_key(text)
        if leading is None or not leading.rest.startswith('='):
            raise argparse.ArgumentTypeError(
                f'{text!r} is not KEY=VALUE with KEY a {_KEY_GRAMMAR}: it needs an "=" '
                f'after a key whose dot-separated segments are all well-formed')
        path, raw_value = leading.path, leading.rest[1:]
        try:
            value = json.loads(raw_value)
        except json.JSONDecodeError:
            value = raw_value
        return cls(path, value)

    @classmethod
    def parse_absent(cls, text: str) -> Expectation:
        leading = _leading_key(text)
        if leading is None or leading.rest:
            raise argparse.ArgumentTypeError(
                f'{text!r} is not a {_KEY_GRAMMAR}: it must be a key alone, with no "=VALUE", '
                f'whose dot-separated segments are all well-formed')
        return cls(leading.path, ABSENT)

    @property
    def stated(self) -> str:
        return f'{self.key} absent' if self.value is ABSENT else f'{self.key}={self.value!r}'


@dataclass(frozen=True)
class Outcome:
    key: str
    disposition: Disposition | ReloadFailure
    detail: str

    @property
    def passed(self) -> bool:
        return self.disposition in PASSING

    @property
    def failed(self) -> bool:
        return self.disposition not in NEVER_A_FAILURE

    @property
    def mark(self) -> str:
        if self.passed:
            return 'PASS'
        if self.failed:
            return 'FAIL'
        return 'SKIP'


class Refused(Exception):
    """The run stopped before a reload confirmed anything: *outcomes* says
    why for each key, and *note*, when set, says why for all of them."""

    def __init__(self, outcomes: list[Outcome], note: str | None = None):
        super().__init__(outcomes)
        self.outcomes = outcomes
        self.note = note


class ConfigUnreadable(Exception):
    """The config file cannot be read as a mapping; the message says why."""


class AmbiguousEntry(Exception):
    """More than one element of a list matches a selector, which must pick one."""

    def __init__(self, list_key: str, selector: Selector, count: int):
        super().__init__(f'{list_key} holds {count} entries with {selector}')


def value_at(doc: object, path: tuple[Segment, ...]) -> object:
    """The value at *path* in *doc*, ABSENT when nothing is there; raises
    AmbiguousEntry when a selector matches more than one element."""
    node = doc
    for depth, segment in enumerate(path):
        if not isinstance(node, dict) or segment.name not in node:
            return ABSENT
        node = node[segment.name]
        if segment.selector is None:
            continue
        matches = [e for e in node if segment.selector.matches(e)] if isinstance(node, list) else []
        if len(matches) > 1:
            list_key = '.'.join([*map(str, path[:depth]), segment.name])
            raise AmbiguousEntry(list_key, segment.selector, len(matches))
        if not matches:
            return ABSENT
        node = matches[0]
    return node


def same_value(a: object, b: object) -> bool:
    """`==` that never lets a bool stand for a number: a bool matches only a
    bool, numbers compare numerically, and mappings and lists compare entry by
    entry under the same rule."""
    if isinstance(a, bool) or isinstance(b, bool):
        return type(a) is type(b) and a == b
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(same_value(a[k], b[k]) for k in a)
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(map(same_value, a, b))
    return a == b


def shown(value: object) -> str:
    text = 'absent' if value is ABSENT else repr(value)
    return text if len(text) <= _SHOWN_VALUE_CHARS else text[:_SHOWN_VALUE_CHARS] + '...'


def every_key(
    expectations: list[Expectation], disposition: Disposition | ReloadFailure, detail: str,
) -> list[Outcome]:
    return [Outcome(e.key, disposition, detail) for e in expectations]


def read_config(path: Path) -> dict:
    try:
        doc = yaml.safe_load(path.read_text())
    except (OSError, yaml.YAMLError) as exc:
        raise ConfigUnreadable(str(exc)) from exc
    if not isinstance(doc, dict):
        raise ConfigUnreadable(f'its document is a {type(doc).__name__}, not a mapping')
    return doc


def landed_outcome(config: Path, doc: dict, expectation: Expectation) -> Outcome:
    try:
        on_disk = value_at(doc, expectation.path)
    except AmbiguousEntry as exc:
        return Outcome(expectation.key, Disposition.AMBIGUOUS_ENTRY,
                       f'{exc} in {config}; a selector must match one entry, '
                       f'so no reload was attempted')
    if same_value(on_disk, expectation.value):
        return Outcome(expectation.key, Disposition.LANDED,
                       f'{expectation.key} in {config} is {shown(on_disk)}; '
                       f'not reloaded, since another key has not landed')
    return Outcome(expectation.key, Disposition.NOT_LANDED,
                   f'{expectation.key} in {config} is {shown(on_disk)}, expected '
                   f'{shown(expectation.value)}; the edit has not landed, so no reload was attempted')


def landed_config(config: Path, expectations: list[Expectation]) -> dict:
    """*config*'s document once it holds every expected value, else Refused."""
    try:
        doc = read_config(config)
    except ConfigUnreadable as exc:
        raise Refused(every_key(
            expectations, Disposition.CONFIG_UNREADABLE, f'{config} is unreadable: {exc}')) from exc
    outcomes = [landed_outcome(config, doc, e) for e in expectations]
    if any(o.failed for o in outcomes):
        raise Refused(outcomes)
    return doc


ESCALATION_PORT = (Segment('escalation'), Segment('port'))


def escalation_port(doc: dict) -> int | None:
    port = value_at(doc, ESCALATION_PORT)
    if isinstance(port, int) and not isinstance(port, bool) and 1 <= port <= 65535:
        return port
    return None


def reload_port(config: Path, doc: dict, expectations: list[Expectation]) -> int:
    """The escalation port of the orchestrator *config* configures, else Refused."""
    port = escalation_port(doc)
    if port is None:
        raise Refused(every_key(
            expectations, Disposition.NO_ESCALATION_PORT,
            f'escalation.port in {config} is {shown(value_at(doc, ESCALATION_PORT))}, '
            f'not a port in 1..65535; there is no orchestrator to reload'))
    return port


def committed_as(expectations: list[Expectation]) -> str:
    return ', '.join(e.stated for e in expectations)


def _changes(matched: dict[str, dict]) -> str:
    return '; '.join(f'{path}: {shown(e.get("old"))} -> {shown(e.get("new"))}' for path, e in matched.items())


def _reasons(matched: dict[str, dict]) -> str:
    return ', '.join(f'{path} ({e.get("reason")})' for path, e in matched.items())


def _unknown(matched: dict[str, dict]) -> str:
    named = ', '.join(
        path + (f' (did you mean {e["shadow_hint"]}?)' if e.get('shadow_hint') else '')
        for path, e in matched.items())
    undeployed = any(not e.get('shadow_hint') for e in matched.values())
    return f"the running orchestrator's code does not know {named}" + (
        '; deploy the code first' if undeployed else '')


def _ignored(matched: dict[str, dict]) -> str:
    return f'the running orchestrator discards {_reasons(matched)} under an escape hatch'


def _restart_required(matched: dict[str, dict]) -> str:
    return f'{_changes(matched)}; the value lands at the next restart'


def _census_entries(field: str) -> Callable[[dict], dict[str, dict]]:
    return lambda report: {e['path']: e for e in report.get(field) or []}


def _changed_leaves(field: str) -> Callable[[dict], dict[str, dict]]:
    return lambda report: report.get(field) or {}


@dataclass(frozen=True)
class ReportedDisposition:
    """The *disposition* a reload report gives a key that overlaps one of the
    dotted paths *paths_in* finds in it, each mapped to its report entry, and
    the *prose* that explains it."""

    disposition: Disposition
    paths_in: Callable[[dict], dict[str, dict]]
    prose: Callable[[dict[str, dict]], str]


REPORTED_IN_PRECEDENCE_ORDER = (
    ReportedDisposition(Disposition.UNKNOWN_KEY, _census_entries('unknown_config_keys'), _unknown),
    ReportedDisposition(Disposition.IGNORED_KEY, _census_entries('ignored_config_keys'), _ignored),
    ReportedDisposition(
        Disposition.RESTART_REQUIRED, _changed_leaves('restart_required'), _restart_required),
    ReportedDisposition(Disposition.APPLIED, _changed_leaves('applied'), _changes),
)


def _overlaps(a: tuple[str, ...], b: tuple[str, ...]) -> bool:
    shorter = min(len(a), len(b))
    return a[:shorter] == b[:shorter]


def outcome_in(report: dict, expectation: Expectation) -> Outcome:
    """*expectation*'s disposition in a reload that committed a re-read of its
    config: that of the first row of REPORTED_IN_PRECEDENCE_ORDER with a path
    overlapping it, so a failing disposition is never masked by a passing one;
    else already live."""
    for reported in REPORTED_IN_PRECEDENCE_ORDER:
        matched = {
            p: e for p, e in reported.paths_in(report).items()
            if _overlaps(tuple(p.split('.')), expectation.report_path)}
        if matched:
            return Outcome(expectation.key, reported.disposition, reported.prose(matched))
    return Outcome(expectation.key, Disposition.ALREADY_LIVE,
                   'the reload re-read this file and changed nothing under this key')


def confirmed_reload(config: Path, port: int, expectations: list[Expectation]) -> dict:
    """The report of a reload that committed a re-read of *config*, else Refused
    carrying _config_reload_gate's own diagnostic."""
    try:
        return fetch_reload_report(
            str(port), committed_as=committed_as(expectations), config_path=str(config))
    except ReloadNotConfirmed as exc:
        raise Refused(
            every_key(expectations, exc.failure, f'no confirmed reload of {config}; the reason is above'),
            note=exc.detail,
        ) from exc


def check(config: Path, expectations: list[Expectation]) -> list[Outcome]:
    doc = landed_config(config, expectations)
    port = reload_port(config, doc, expectations)
    report = confirmed_reload(config, port, expectations)
    return [outcome_in(report, e) for e in expectations]


def compact(verdict: dict) -> str:
    return json.dumps(verdict, separators=(',', ':'))


def bounded_verdict(verdict: dict) -> dict:
    """*verdict* with `checked` entries dropped, those that are not failures
    first, until its compact form fits NOTE_CAP; `omitted` counts the drops."""
    checked, failures, bounded = dict(verdict['checked']), list(verdict['failures']), verdict
    while len(compact(bounded)) > NOTE_CAP and checked:
        dropped = ([k for k in checked if k not in failures] or list(checked))[-1]
        del checked[dropped]
        failures = [k for k in failures if k != dropped]
        omitted = len(verdict['checked']) - len(checked)
        bounded = {**verdict, 'checked': dict(checked), 'failures': failures, 'omitted': omitted}
    return bounded


def emit(outcomes: list[Outcome], note: str | None = None) -> int:
    if note:
        print(note)
    for outcome in outcomes:
        print(f'{outcome.mark}  {outcome.key}  {outcome.disposition.value}  {outcome.detail}')
    passed = all(o.passed for o in outcomes)
    checked = {o.key: o.disposition.value for o in outcomes}
    verdict = {
        'verdict': 'pass' if passed else 'fail',
        'checked': checked,
        'failures': [o.key for o in outcomes if o.failed],
    }
    print(compact(bounded_verdict(verdict)))
    return 0 if passed else 1


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--config', type=Path, default=DEFAULT_CONFIG)
    parser.add_argument('--expect', action='append', dest='expectations', default=[],
                        type=Expectation.parse, metavar='DOTTED.KEY=VALUE')
    parser.add_argument('--expect-absent', action='append', dest='expectations', default=[],
                        type=Expectation.parse_absent, metavar='DOTTED.KEY')
    args = parser.parse_args(argv)
    if not args.expectations:
        parser.error('give at least one --expect or --expect-absent')
    counts = Counter(e.path for e in args.expectations)
    repeated = list(dict.fromkeys(e.key for e in args.expectations if counts[e.path] > 1))
    if repeated:
        parser.error(f'--expect and --expect-absent name {", ".join(repeated)} more than once; '
                     f'give each key one expectation')
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        return emit(check(args.config, args.expectations))
    except Refused as refusal:
        return emit(refusal.outcomes, refusal.note)


if __name__ == '__main__':
    sys.exit(main())
