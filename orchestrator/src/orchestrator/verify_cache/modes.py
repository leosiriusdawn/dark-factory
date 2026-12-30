"""The verify-result cache's vocabulary: the verify roles it acts for, and how far it may act.

The test-unit cache's class family and per-class switch live here too, rather than in
units/documents.py, so config.py can type its keys without importing the documents."""

from __future__ import annotations

import os
from collections.abc import Mapping
from enum import StrEnum
from typing import Literal, get_args

VerifyRole = Literal['task', 'merge', 'background']
VERIFY_ROLES: tuple[VerifyRole, ...] = get_args(VerifyRole)

VERIFY_CACHE_ENV = 'DF_VERIFY_CACHE'


class CacheMode(StrEnum):
    OFF = 'off'
    LOG = 'log'
    ON = 'on'


_CONSERVATIVE_ORDER: tuple[CacheMode, ...] = (CacheMode.OFF, CacheMode.LOG, CacheMode.ON)


def most_conservative(*modes: CacheMode) -> CacheMode:
    """The mode among *modes* that lets the cache act least."""
    if not modes:
        raise ValueError('most_conservative needs at least one mode')
    return min(modes, key=_CONSERVATIVE_ORDER.index)


class TestUnitClass(StrEnum):
    """A family of test units (A8.0)."""

    __test__ = False

    RUST = 'rust'
    INFRA = 'infra'
    GUI = 'gui'


class TestUnitSwitch(StrEnum):
    """Whether the operator allows one class's units (A8.6); the registry's class state decides how far an allowed one acts."""

    __test__ = False

    OFF = 'off'
    AUTO = 'auto'


def forced_off(environ: Mapping[str, str] = os.environ) -> bool:
    """Whether *environ* forces every role's mode off; no value can force a mode on."""
    return environ.get(VERIFY_CACHE_ENV, '').strip().lower() == CacheMode.OFF.value
