"""Delivered-check builders shared by the write-path polarity gate's tests (task 6035).

Both suites commit ``SEEDED`` at ``SEEDED_REL`` on ``main``, so ``VACUOUS``
already matches there, while ``grep_check()``'s default pattern never does.
Import them as ``from _polarity_check_builders import ...``.
"""

from __future__ import annotations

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


VACUOUS = grep_check('landed', 'AlreadyLandedSymbol')
