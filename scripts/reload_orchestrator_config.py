#!/usr/bin/env python3
"""Reload a running orchestrator's config and confirm that named keys took effect.

A deterministic task's step after a config edit has landed on main. Run it from
the main checkout:

  .venv/bin/python scripts/reload_orchestrator_config.py --expect KEY=VALUE [--expect ...]

It runs three steps, and each one refuses before the next can run:

1. Read --config (default: this checkout's dark-factory-orchestrator.yaml) and
   confirm every KEY already holds VALUE on disk. Until the edit has landed,
   nothing is reloaded.
2. Call reload_config on the orchestrator whose escalation MCP listens on that
   file's `escalation.port`. The call goes through scripts/_config_reload_gate.py,
   which refuses a reload that did not commit a re-read of this exact file.
3. Read each key's disposition in the report. A key that was `applied`, or that
   is not listed at all (`already_live`), passes. A key that is
   `restart_required`, unknown to the running code, or ignored by it fails.

KEY is a dotted config path. VALUE is everything after the first `=`, read as
JSON when it parses as JSON and as the literal string otherwise: `mode=on` is
the string "on" and `chain_cap=6` is the int 6.

Exit 0 when every key passes, 1 otherwise, 2 on a usage error. All output goes
to stdout: one PASS/FAIL line per key, then a last line of compact JSON,
{"verdict", "checked": {key: disposition}, "failures": [key]}, bounded to 400
characters (the predicate `note` cap in docs/task-authoring.md). The script never
writes a file, lands an edit or restarts anything, so a re-run after a pass
passes again.
"""
from __future__ import annotations

import argparse
import enum
import json
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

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


PASSING = frozenset({Disposition.APPLIED, Disposition.ALREADY_LIVE})
NEVER_A_FAILURE = PASSING | {Disposition.LANDED}


@dataclass(frozen=True)
class Expectation:
    path: tuple[str, ...]
    value: object

    @property
    def key(self) -> str:
        return '.'.join(self.path)

    @classmethod
    def parse(cls, text: str) -> Expectation:
        key, equals, raw_value = text.partition('=')
        path = tuple(key.split('.'))
        if not equals or not all(path):
            raise argparse.ArgumentTypeError(
                f'{text!r} is not DOTTED.KEY=VALUE: it needs an "=" after a key whose '
                f'dot-separated segments are all non-empty')
        try:
            value = json.loads(raw_value)
        except json.JSONDecodeError:
            value = raw_value
        return cls(path, value)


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


class Refused(Exception):
    """The run stopped before a reload confirmed anything: *outcomes* says
    why for each key, and *note*, when set, says why for all of them."""

    def __init__(self, outcomes: list[Outcome], note: str | None = None):
        super().__init__(outcomes)
        self.outcomes = outcomes
        self.note = note


class ConfigUnreadable(Exception):
    """The config file cannot be read as a mapping; the message says why."""


def value_at(doc: object, path: tuple[str, ...]) -> object:
    node = doc
    for segment in path:
        if not isinstance(node, dict) or segment not in node:
            return ABSENT
        node = node[segment]
    return node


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
    on_disk = value_at(doc, expectation.path)
    if on_disk == expectation.value:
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


def escalation_port(doc: dict) -> int | None:
    port = value_at(doc, ('escalation', 'port'))
    if isinstance(port, int) and not isinstance(port, bool) and 1 <= port <= 65535:
        return port
    return None


def reload_port(config: Path, doc: dict, expectations: list[Expectation]) -> int:
    """The escalation port of the orchestrator *config* configures, else Refused."""
    port = escalation_port(doc)
    if port is None:
        raise Refused(every_key(
            expectations, Disposition.NO_ESCALATION_PORT,
            f'escalation.port in {config} is {shown(value_at(doc, ("escalation", "port")))}, '
            f'not a port in 1..65535; there is no orchestrator to reload'))
    return port


def committed_as(expectations: list[Expectation]) -> str:
    return ', '.join(f'{e.key}={e.value!r}' for e in expectations)


def _changes(matched: dict[str, dict]) -> str:
    return '; '.join(f'{path}: {shown(e.get("old"))} -> {shown(e.get("new"))}' for path, e in matched.items())


def _reasons(matched: dict[str, dict]) -> str:
    return ', '.join(f'{path} ({e.get("reason")})' for path, e in matched.items())


_REPORTED_PROSE: dict[Disposition, Callable[[dict[str, dict]], str]] = {
    Disposition.UNKNOWN_KEY: lambda matched: (
        f"the running orchestrator's code does not know {', '.join(matched)}; deploy the code first"),
    Disposition.IGNORED_KEY: lambda matched: (
        f'the running orchestrator discards {_reasons(matched)} under an escape hatch'),
    Disposition.RESTART_REQUIRED: lambda matched: (
        f'{_changes(matched)}; the value lands at the next restart'),
    Disposition.APPLIED: _changes,
}


def reported_paths(report: dict) -> list[tuple[Disposition, dict[str, dict]]]:
    """Every dotted path *report* names, grouped by the disposition it gives
    an overlapping key, in precedence order: a failing disposition is never
    masked by a passing one."""
    return [
        (Disposition.UNKNOWN_KEY, {e['path']: e for e in report.get('unknown_config_keys') or []}),
        (Disposition.IGNORED_KEY, {e['path']: e for e in report.get('ignored_config_keys') or []}),
        (Disposition.RESTART_REQUIRED, report.get('restart_required') or {}),
        (Disposition.APPLIED, report.get('applied') or {}),
    ]


def _overlaps(a: tuple[str, ...], b: tuple[str, ...]) -> bool:
    shorter = min(len(a), len(b))
    return a[:shorter] == b[:shorter]


def outcome_in(report: dict, expectation: Expectation) -> Outcome:
    """*expectation*'s disposition in a reload that committed a re-read of its
    config: that of the first reported path overlapping it, else already live."""
    for disposition, paths in reported_paths(report):
        matched = {p: e for p, e in paths.items() if _overlaps(tuple(p.split('.')), expectation.path)}
        if matched:
            return Outcome(expectation.key, disposition, _REPORTED_PROSE[disposition](matched))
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
    """*verdict* with `checked` entries dropped, passing ones first, until its
    compact form fits NOTE_CAP; `omitted` counts the drops."""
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
        mark = 'FAIL' if outcome.failed else 'PASS'
        print(f'{mark}  {outcome.key}  {outcome.disposition.value}  {outcome.detail}')
    passed = all(o.passed for o in outcomes)
    checked = {o.key: o.disposition.value for o in outcomes}
    verdict = {
        'verdict': 'pass' if passed else 'fail',
        'checked': checked,
        'failures': list(dict.fromkeys(o.key for o in outcomes if o.failed)),
    }
    print(compact(bounded_verdict(verdict)))
    return 0 if passed else 1


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--config', type=Path, default=DEFAULT_CONFIG)
    parser.add_argument('--expect', action='append', required=True, type=Expectation.parse,
                        metavar='DOTTED.KEY=VALUE')
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        return emit(check(args.config, args.expect))
    except Refused as refusal:
        return emit(refusal.outcomes, refusal.note)


if __name__ == '__main__':
    sys.exit(main())
