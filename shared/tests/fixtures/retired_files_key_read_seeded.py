"""Seeded reads of the retired metadata key, for shared/tests/test_retired_files_key_unread.py.

Never imported and never collected: the guard parses this file.  Each line the
guard must flag ends in a ``# seeded: <shape>`` marker, which is how the test
finds the expected lines without pinning line numbers.  Every other mention of
the key below is a negative control the guard must NOT flag: this docstring
naming files_to_modify, a comment, a dict-literal key, a keyword argument, an
equality test, an ``in`` test where the key is the container side, and a read
through a constant.
"""

from __future__ import annotations

from typing import Any

FIELD = 'files_to_modify'


def seeded_get(md: dict[str, Any]) -> object:
    return md.get('files_to_modify')  # seeded: get


def seeded_pop(md: dict[str, Any]) -> object:
    return md.pop('files_to_modify', None)  # seeded: pop


def seeded_setdefault(md: dict[str, Any]) -> object:
    return md.setdefault('files_to_modify', [])  # seeded: setdefault


def seeded_subscript(meta: dict[str, Any]) -> object:
    return meta['files_to_modify']  # seeded: subscript


def seeded_membership(meta: dict[str, Any]) -> bool:
    return 'files' in meta and 'files_to_modify' not in meta  # seeded: membership


def seeded_loop(meta: dict[str, Any]) -> list[object]:
    found = []
    for key in ('files', 'files_to_modify'):  # seeded: literal
        found.append(meta.get(key))
    return found


def control_comment(meta: dict[str, Any]) -> object:
    # A comment naming 'files_to_modify' is prose, not a read.
    return meta.get('files')


def control_dict_literal_key() -> dict[str, list[str]]:
    return {'files_to_modify': []}


def control_keyword_argument() -> dict[str, list[str]]:
    return dict(files_to_modify=[])


def control_equality_test(key: str) -> bool:
    return key == 'files_to_modify'


def control_key_as_the_container(name: str) -> bool:
    return name in 'files_to_modify'


def control_read_through_a_constant(payload: dict[str, Any]) -> object:
    return payload.get(FIELD)
