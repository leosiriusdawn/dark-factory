"""Reads one private host roster file strictly.

A roster grants trust, so a file that could be read two ways is refused: a
repeated key, an empty file, anything that is not one YAML mapping.  Messages
name the file and the place, never the text found there.
"""

import io
from collections.abc import Hashable
from pathlib import Path
from typing import Any

import yaml
from pydantic import ValidationError

_YAML_MERGE_TAG = 'tag:yaml.org,2002:merge'


class RosterDocumentError(ValueError):
    """The file exists and is not a usable roster document; the message names the file."""


class _UniqueKeyLoader(yaml.SafeLoader):
    """SafeLoader that refuses a repeated mapping key instead of keeping the last one.

    A merge key (`<<: *anchor`) is not a repeated key: SafeLoader flattens it,
    and an explicit key overrides a merged one as YAML specifies.
    """

    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict[Hashable, Any]:
        seen: set[Hashable] = set()
        for key_node, _ in node.value:
            if key_node.tag == _YAML_MERGE_TAG:
                continue
            key = self.construct_object(key_node, deep=deep)
            if isinstance(key, Hashable) and key in seen:
                raise yaml.constructor.ConstructorError(
                    'while constructing a mapping', node.start_mark,
                    f'found duplicate key {key!r}', key_node.start_mark,
                )
            seen.add(key)
        return super().construct_mapping(node, deep=deep)


def read_roster_document(path: Path) -> dict[Any, Any] | None:
    """The mapping in the file at *path*, or None when there is no file; raises RosterDocumentError otherwise."""
    try:
        text = path.read_text(encoding='utf-8')
    except FileNotFoundError:
        return None
    except (OSError, UnicodeError) as exc:
        raise RosterDocumentError(f'{path}: cannot read the roster file: {exc}') from exc
    try:
        # A stream, not the string: PyYAML quotes the offending line of a string in its errors.
        document = yaml.load(io.StringIO(text), Loader=_UniqueKeyLoader)
    except yaml.YAMLError as exc:
        raise RosterDocumentError(f'{path}: not valid YAML: {exc}') from exc
    if not document:
        raise RosterDocumentError(f'{path}: the roster file is empty; delete it to declare no hosts')
    if not isinstance(document, dict):
        raise RosterDocumentError(f'{path}: the top level must be a mapping, got {type(document).__name__}')
    return document


def validation_text(exc: ValidationError) -> str:
    """*exc* as ``field.path: message`` entries, without the values that failed."""
    return '; '.join(
        f"{'.'.join(str(part) for part in error['loc'])}: {error['msg']}" for error in exc.errors()
    )
