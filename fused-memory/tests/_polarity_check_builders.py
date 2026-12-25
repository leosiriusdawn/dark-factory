"""Delivered-check builders shared by the write-path polarity gate's tests (task 6035).

Both suites commit ``SEEDED`` at ``SEEDED_REL`` on ``main``, so ``VACUOUS``
already matches there, while ``grep_check()``'s default pattern never does.
``script_check()`` defaults to a ``timeout_secs`` one second above the sweep's
per-check bound. Import them as ``from _polarity_check_builders import ...``.
"""

from __future__ import annotations

from shared.delivered_check import DEFAULT_SWEEP_CHECK_TIMEOUT_SECS

SEEDED_REL = 'src/seeded.py'
SEEDED = 'class AlreadyLandedSymbol:\n    pass\n'


def grep_check(name: str = 'cap', pattern: str = 'BrandNewSymbol', **overrides: object) -> dict:
    """A ``kind='grep'``, ``expect='present'`` check over ``src/``; *overrides* replace any field."""
    return {
        'name': name,
        'kind': 'grep',
        'pattern': pattern,
        'expect': 'present',
        'paths': ['src/'],
        **overrides,
    }


def script_check(
    name: str = 'slow-script',
    timeout_secs: int = DEFAULT_SWEEP_CHECK_TIMEOUT_SECS + 1,
    **overrides: object,
) -> dict:
    """A ``kind='script'`` check running ``scripts/check.sh``; *overrides* replace any field."""
    return {
        'name': name,
        'kind': 'script',
        'script': 'scripts/check.sh',
        'timeout_secs': timeout_secs,
        **overrides,
    }


VACUOUS = grep_check('landed', 'AlreadyLandedSymbol')
