"""A task's declared ``metadata.files``: the one reader the orchestrator's modules share."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

__all__ = ['declared_files']


def declared_files(metadata: Mapping[str, Any]) -> list[str]:
    """The path strings of *metadata*'s ``files``; empty when it declares none.

    A malformed scalar reads as "nothing declared", never iterates
    character-wise, and a non-string entry is skipped.
    """
    value = metadata.get('files')
    return [f for f in value if isinstance(f, str)] if isinstance(value, list) else []
