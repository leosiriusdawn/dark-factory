#!/usr/bin/env python3
"""Predicate for the write-triage flip-readiness gates (plans/write-triage-flip-readiness-prd.md).

Reads JSON reports, evaluates requirements against dotted keys, optionally runs
sub-check programs, and decides by exit code alone. It answers 0 when every
requirement holds; 75 (scripts/_predicate_exit.py::EXIT_NOT_YET) when nothing
failed but one or more sub-checks exited 75, "not yet", so a predicate task
declaring `before_done.recheck_secs` re-arms instead of escalating
(docs/task-authoring.md section 6); and 1 on any real failure, even beside a
"not yet", and on a malformed command line. The exit code is the machine
contract; the branch actions (`--on-pass`, `--on-fail`) are advisory prose for
the operator, and a "not yet" carries neither. The last line of stdout is a
compact JSON verdict (gate, verdict, failed checks, the waiting sub-checks
under `not_yet` when any, actions) bounded to the DeterministicRunner's
400-char provenance note; the line before it is the full verdict with every
observed value, which the runner logs and a milestone_check_failed escalation
carries in its stdout tail.

Every input is structured argv, never a mini-language:
  --report  NAME PATH
  --require NAME PATH OP VALUE        OP in >= <= > < ==   (numbers only; a bool never satisfies)
  --equals  NAME PATH VALUE           string equality
  --subcheck 'PROGRAM ARG ...'        one string, shlex-tokenized to argv, no shell;
                                      exit 0 holds, 75 is not yet, anything else fails
A PATH is dotted; a segment may select a list element by index (`per_k[3]`)
or by key match (`per_k[k=20]`). Every malformed or missing input fails closed.
A report whose top level carries `expires_at` (ISO-8601 with a UTC offset) is
evidence only until then: its expiry is a leading check, and a past,
malformed or offset-less expiry fails closed. A report without `expires_at`
never expires.
"""
from __future__ import annotations

import argparse
import json
import operator
import re
import shlex
import subprocess
import sys
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any

# A bare sys.path call, which ruff's E402 lets an import follow. A caller that loads this file by path
# (fused-memory/scripts/run_write_triage_config_matrix.py) has no scripts/ entry to find the sibling below.
sys.path.append(str(Path(__file__).resolve().parent))

from _predicate_exit import EXIT_ERROR, EXIT_NOT_YET, PredicateParser

NOTE_CAP = 400
ELISION = '…'
EXPIRY_KEY = 'expires_at'
_OPS = {'>=': operator.ge, '<=': operator.le, '>': operator.gt, '<': operator.lt, '==': operator.eq}
_SEGMENT = re.compile(r'^(?P<key>[^\[\]]+)(?:\[(?P<sel>[^\]]+)\])?$')


class Verdict(StrEnum):
    PASS = 'pass'
    NOT_YET = 'not_yet'
    FAIL = 'fail'


VERDICT_EXIT = {Verdict.PASS: 0, Verdict.NOT_YET: EXIT_NOT_YET, Verdict.FAIL: EXIT_ERROR}


class Missing(Exception):
    pass


def resolve(doc: Any, path: str) -> Any:
    node = doc
    for raw in path.split('.'):
        seg = _SEGMENT.match(raw)
        if seg is None:
            raise Missing(f'malformed path segment {raw!r}')
        key, sel = seg.group('key'), seg.group('sel')
        if not isinstance(node, dict) or key not in node:
            raise Missing(f'key {key!r} absent')
        node = node[key]
        if sel is None:
            continue
        if not isinstance(node, list):
            raise Missing(f'{key!r} is not a list')
        node = _select(node, sel, key)
    return node


def _select(items: list, sel: str, key: str) -> Any:
    if sel.isdigit():
        index = int(sel)
        if index >= len(items):
            raise Missing(f'{key}[{index}] out of range (len {len(items)})')
        return items[index]
    field, _, wanted = sel.partition('=')
    for item in items:
        if isinstance(item, dict) and str(item.get(field)) == wanted:
            return item
    raise Missing(f'no element of {key!r} has {field}={wanted}')


def numeric_reason(actual: Any) -> str | None:
    if isinstance(actual, bool):
        return 'bool is not a number'
    if not isinstance(actual, (int, float)):
        return 'not a number'
    return None


def check_require(reports: dict[str, Any], handle: str, path: str, op: str, value: str) -> dict[str, Any]:
    label = f'{handle}:{path} {op} {value}'
    if op not in _OPS:
        return {'check': label, 'actual': None, 'ok': False, 'note': f'unknown operator {op!r}'}
    try:
        wanted = float(value)
        actual = resolve(reports[handle], path)
    except (ValueError, KeyError, Missing) as exc:
        return {'check': label, 'actual': None, 'ok': False, 'note': str(exc)}
    reason = numeric_reason(actual)
    ok = reason is None and _OPS[op](actual, wanted)
    return {'check': label, 'actual': actual, 'ok': bool(ok), 'note': reason}


def check_equals(reports: dict[str, Any], handle: str, path: str, value: str) -> dict[str, Any]:
    label = f'{handle}:{path} = {value}'
    try:
        actual = resolve(reports[handle], path)
    except (KeyError, Missing) as exc:
        return {'check': label, 'actual': None, 'ok': False, 'note': str(exc)}
    return {'check': label, 'actual': actual, 'ok': str(actual) == value, 'note': None}


def expiry_reason(value: Any, now: datetime) -> str | None:
    if not isinstance(value, str):
        return 'not an ISO-8601 string'
    try:
        expires = datetime.fromisoformat(value)
    except ValueError:
        return 'not an ISO-8601 timestamp'
    if expires.tzinfo is None:
        return 'no UTC offset'
    return 'expired' if expires <= now else None


def check_expiry(handle: str, doc: Any, now: datetime) -> dict[str, Any] | None:
    if not isinstance(doc, dict) or EXPIRY_KEY not in doc:
        return None
    value = doc[EXPIRY_KEY]
    reason = expiry_reason(value, now)
    return {'check': f'{handle}:{EXPIRY_KEY}', 'actual': value, 'ok': reason is None, 'note': reason}


def check_subcheck(command: str, timeout: int) -> dict[str, Any]:
    label = f'subcheck {command}'
    try:
        proc = subprocess.run(shlex.split(command), capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return {'check': label, 'actual': 'timeout', 'ok': False, 'not_yet': False, 'note': f'exceeded {timeout}s'}
    except (OSError, ValueError) as exc:
        return {'check': label, 'actual': 'unrunnable', 'ok': False, 'not_yet': False, 'note': str(exc)}
    tail = (proc.stdout + proc.stderr).strip().splitlines()[-3:]
    return {'check': label, 'actual': proc.returncode, 'ok': proc.returncode == 0,
            'not_yet': proc.returncode == EXIT_NOT_YET, 'note': ' | '.join(tail)}


def load_reports(specs: list[list[str]]) -> dict[str, Any]:
    return {handle: json.loads(Path(path).read_text()) for handle, path in specs}


def waiting(check: dict[str, Any]) -> bool:
    return bool(check.get('not_yet', False))


def blocking(check: dict[str, Any]) -> bool:
    return not check['ok'] and not waiting(check)


def decide(checks: list[dict[str, Any]], error: str | None) -> Verdict:
    if error is not None or any(blocking(c) for c in checks):
        return Verdict.FAIL
    if any(waiting(c) for c in checks):
        return Verdict.NOT_YET
    return Verdict.PASS


def compact_verdict(verdict: dict[str, Any]) -> dict[str, Any]:
    failed = [c['check'] for c in verdict['checks'] if blocking(c)]
    not_yet = [c['check'] for c in verdict['checks'] if waiting(c)]
    compact = {'gate': verdict['gate'], 'verdict': verdict['verdict'], 'failed': failed,
               'actions': verdict['actions'][:160], **({'not_yet': not_yet} if not_yet else {}),
               **({'error': verdict['error']} if 'error' in verdict else {})}
    trimmed = elide_to_fit(compact, 'not_yet') if not_yet else compact
    return elide_to_fit(trimmed, 'failed')


def elide_to_fit(compact: dict[str, Any], key: str) -> dict[str, Any]:
    names = compact[key]
    candidates = [names, *(names[:kept] + [ELISION] for kept in range(len(names) - 1, -1, -1))]
    fitting = (c for c in candidates if len(json.dumps({**compact, key: c}, sort_keys=True)) <= NOTE_CAP)
    return {**compact, key: next(fitting, candidates[-1])}


def mark(check: dict[str, Any]) -> str:
    if check['ok']:
        return 'PASS'
    return 'WAIT' if waiting(check) else 'FAIL'


def emit(verdict: dict[str, Any]) -> int:
    for c in verdict['checks']:
        extra = f' ({c["note"]})' if c['note'] else ''
        print(f'{mark(c)}  {c["check"]}  actual={c["actual"]!r}{extra}')
    print(json.dumps(verdict, sort_keys=True))
    print(json.dumps(compact_verdict(verdict), sort_keys=True))
    return VERDICT_EXIT[verdict['verdict']]


def main(argv: list[str] | None = None) -> int:
    parser = PredicateParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--gate', required=True)
    parser.add_argument('--report', action='append', default=[], nargs=2, metavar=('NAME', 'PATH'))
    parser.add_argument('--require', action='append', default=[], nargs=4, metavar=('NAME', 'PATH', 'OP', 'VALUE'))
    parser.add_argument('--equals', action='append', default=[], nargs=3, metavar=('NAME', 'PATH', 'VALUE'))
    parser.add_argument('--subcheck', action='append', default=[], metavar='COMMAND')
    parser.add_argument('--subcheck-timeout', type=int, default=90)
    parser.add_argument('--on-pass', default='')
    parser.add_argument('--on-fail', default='')
    args = parser.parse_args(argv)

    try:
        reports = load_reports(args.report)
    except (OSError, ValueError) as exc:
        return emit({'gate': args.gate, 'verdict': Verdict.FAIL, 'checks': [], 'error': f'report unreadable: {exc}',
                     'actions': args.on_fail})

    now = datetime.now(UTC)
    expiry = [check for handle, doc in reports.items() if (check := check_expiry(handle, doc, now)) is not None]
    requested = [check_require(reports, *r) for r in args.require]
    requested += [check_equals(reports, *e) for e in args.equals]
    requested += [check_subcheck(s, args.subcheck_timeout) for s in args.subcheck]
    checks = expiry + requested
    error = None if requested else 'no checks given'
    verdict = decide(checks, error)
    actions = {Verdict.PASS: args.on_pass, Verdict.NOT_YET: '', Verdict.FAIL: args.on_fail}[verdict]
    return emit({'gate': args.gate, 'verdict': verdict, 'checks': checks, 'actions': actions,
                 **({} if error is None else {'error': error})})


if __name__ == '__main__':
    sys.exit(main())
