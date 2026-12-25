"""The framing of the files the compiled test-unit client shares with Python: the client conf it reads
(client_setup.py) and the unit's command file it writes (collector.py).

A file is a version line, then NUL-terminated fields, each a tag followed by that tag's values, the
last field the tag END. A C program reads and writes this with no parser beyond a split at NUL.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import Final

END: Final = 'end'
_NUL: Final = b'\0'


class FieldsError(ValueError):
    """Bytes that are not one whole file of the expected version, naming where."""


def encode(version: bytes, fields: Iterable[tuple[str, Sequence[bytes]]]) -> bytes:
    """*version* then each (tag, values), then END; a value holding a NUL byte is refused."""
    data = bytearray(version)
    for tag, values in (*fields, (END, ())):
        for value in (tag.encode(), *values):
            if _NUL in value:
                raise ValueError(f'the field {tag} holds a NUL byte')
            data += value + _NUL
    return bytes(data)


def decode(
    data: bytes, version: bytes, arity: Mapping[str, int], where: str,
) -> tuple[tuple[str, tuple[bytes, ...]], ...]:
    """Each (tag, values) before END, in order; *arity* is how many values follow each tag."""
    if not data.startswith(version) or not data.endswith(_NUL):
        raise FieldsError(f'{where} is not a whole {version.decode().strip()} file')
    tokens = data[len(version):-1].split(_NUL)
    fields: list[tuple[str, tuple[bytes, ...]]] = []
    at = 0
    while at < len(tokens):
        tag = tokens[at].decode('utf-8', 'backslashreplace')
        if tag == END:
            if at != len(tokens) - 1:
                raise FieldsError(f'{where} has fields after its end')
            return tuple(fields)
        count = arity.get(tag)
        if count is None:
            raise FieldsError(f'{where} has an unknown field {tag!r}')
        values = tuple(tokens[at + 1:at + 1 + count])
        if len(values) != count:
            raise FieldsError(f'{where} ends inside its field {tag!r}')
        fields.append((tag, values))
        at += 1 + count
    raise FieldsError(f'{where} has no {END} field')
