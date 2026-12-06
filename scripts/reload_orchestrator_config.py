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
from dataclasses import dataclass
from pathlib import Path

import yaml
from _config_reload_gate import fetch_reload_report

NOTE_CAP = 400
DEFAULT_CONFIG = Path(__file__).resolve().parents[1] / 'dark-factory-orchestrator.yaml'
ABSENT = object()
_SHOWN_VALUE_CHARS = 120


class Disposition(enum.StrEnum):
    APPLIED = 'applied'
    ALREADY_LIVE = 'already_live'


PASSING = frozenset({Disposition.APPLIED, Disposition.ALREADY_LIVE})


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
    disposition: Disposition
    detail: str

    @property
    def passed(self) -> bool:
        return self.disposition in PASSING


def value_at(doc: object, path: tuple[str, ...]) -> object:
    node = doc
    for segment in path:
        if not isinstance(node, dict) or segment not in node:
            return ABSENT
        node = node[segment]
    return node


def shown(value: object) -> str:
    text = repr(value)
    return text if len(text) <= _SHOWN_VALUE_CHARS else text[:_SHOWN_VALUE_CHARS] + '...'


def committed_as(expectations: list[Expectation]) -> str:
    return ', '.join(f'{e.key}={e.value!r}' for e in expectations)


def outcome_in(report: dict, expectation: Expectation) -> Outcome:
    entry = (report.get('applied') or {}).get(expectation.key)
    if entry is None:
        return Outcome(expectation.key, Disposition.ALREADY_LIVE,
                       'the reload re-read this file and found it already live')
    return Outcome(expectation.key, Disposition.APPLIED,
                   f'old={shown(entry.get("old"))} new={shown(entry.get("new"))}')


def check(config: Path, expectations: list[Expectation]) -> list[Outcome]:
    doc = yaml.safe_load(config.read_text())
    port = value_at(doc, ('escalation', 'port'))
    report = fetch_reload_report(
        str(port), committed_as=committed_as(expectations), config_path=str(config))
    return [outcome_in(report, e) for e in expectations]


def emit(outcomes: list[Outcome]) -> int:
    for outcome in outcomes:
        mark = 'PASS' if outcome.passed else 'FAIL'
        print(f'{mark}  {outcome.key}  {outcome.disposition.value}  {outcome.detail}')
    failures = [o.key for o in outcomes if not o.passed]
    verdict = {
        'verdict': 'fail' if failures else 'pass',
        'checked': {o.key: o.disposition.value for o in outcomes},
        'failures': failures,
    }
    print(json.dumps(verdict, separators=(',', ':')))
    return 1 if failures else 0


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--config', type=Path, default=DEFAULT_CONFIG)
    parser.add_argument('--expect', action='append', required=True, type=Expectation.parse,
                        metavar='DOTTED.KEY=VALUE')
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    return emit(check(args.config, args.expect))


if __name__ == '__main__':
    sys.exit(main())
