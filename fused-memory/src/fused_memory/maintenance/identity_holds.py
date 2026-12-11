"""Operator CLI for identity holds: list who holds what, or hold a group by hand.

Usage: python -m fused_memory.maintenance.identity_holds status|hold <group> [--for S] [--wait-seconds W]

`hold` without --for is a probe: it takes a free group and releases it at once,
or names the holder of a held one and exits 1.
"""

from __future__ import annotations

import argparse
import math
import os
import sys
import time
from collections.abc import Sequence
from typing import Final

from fused_memory.backends.identity_holds import (
    Holder,
    default_namespace,
    find_holder,
    held_names,
    hold_name,
    try_hold,
)

_POLL_SECONDS: Final = 0.05
_MAX_SECONDS: Final = 366 * 24 * 3600


def _bounded_seconds(text: str) -> float:
    try:
        seconds = float(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f'not a number of seconds: {text!r}') from None
    if not (math.isfinite(seconds) and 0 <= seconds <= _MAX_SECONDS):
        raise argparse.ArgumentTypeError(f'seconds must be between 0 and {_MAX_SECONDS} (a year), got {text!r}')
    return seconds


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog='python -m fused_memory.maintenance.identity_holds')
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('status', help='list the identity holds in this namespace and their holders')
    hold = commands.add_parser('hold', help="hold one group's identity writes for a while")
    hold.add_argument('group')
    hold.add_argument('--for', dest='for_s', type=_bounded_seconds, default=0.0)
    hold.add_argument('--wait-seconds', type=_bounded_seconds, default=0.0)
    return parser


def _holder_phrase(holder: Holder | None) -> str:
    if holder is None:
        return 'held by an unidentified process'
    return f'held by pid {holder.pid} (state {holder.state})'


def _status() -> int:
    namespace = default_namespace()
    holds = held_names(namespace)
    if not holds:
        print(f'no identity holds in namespace {namespace}')
    for name, holder in holds:
        if holder is None:
            print(f'{name}\tholder not visible to this user')
        else:
            print(f'{name}\tpid {holder.pid} (state {holder.state})')
    return 0


def _hold(group: str, *, for_s: float, wait_s: float) -> int:
    name = hold_name(default_namespace(), group)
    deadline = time.monotonic() + wait_s
    announced_wait = False
    while (hold := try_hold(name)) is None:
        if time.monotonic() >= deadline:
            print(f'{name} {_holder_phrase(find_holder(name))}', flush=True)
            return 1
        if not announced_wait:
            print(f'waiting for {name}, {_holder_phrase(find_holder(name))}', flush=True)
            announced_wait = True
        time.sleep(_POLL_SECONDS)
    try:
        print(f'holding {name} as pid {os.getpid()} for {for_s:g} s', flush=True)
        time.sleep(for_s)
    finally:
        hold.release()
    print(f'released {name}', flush=True)
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.command == 'status':
        return _status()
    return _hold(args.group, for_s=args.for_s, wait_s=args.wait_seconds)


if __name__ == '__main__':
    sys.exit(main())
