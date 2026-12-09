"""In-memory source trees for the verify cache's source-model and definition-graph tests (task 13307)."""

from __future__ import annotations

import hashlib
import textwrap
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType


def git_blob_id(data: bytes) -> str:
    """The object id `git hash-object` gives *data*."""
    return hashlib.sha1(b'blob %d\0' % len(data) + data).hexdigest()


def dedent_source(text: str) -> bytes:
    return textwrap.dedent(text).encode()


@dataclass(frozen=True)
class MemoryTree:
    """A tree reader over an in-memory listing; every blob id asked for is kept in `requested`."""

    files: Mapping[str, bytes]
    requested: list[str] = field(default_factory=list, compare=False, hash=False, repr=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, 'files', MappingProxyType(dict(sorted(self.files.items()))))

    @property
    def tree(self) -> str:
        listing = ''.join(f'{path}\0{git_blob_id(data)}\n' for path, data in self.files.items())
        return hashlib.sha1(listing.encode()).hexdigest()

    def tree_entries(self, commit: str) -> Mapping[str, str] | None:
        if commit != self.tree:
            return None
        return {path: git_blob_id(data) for path, data in self.files.items()}

    def blobs(self, ids: Iterable[str]) -> Mapping[str, bytes] | None:
        by_oid = {git_blob_id(data): data for data in self.files.values()}
        wanted = list(ids)
        self.requested.extend(wanted)
        return {oid: by_oid[oid] for oid in wanted if oid in by_oid}

    def edited(self, changes: Mapping[str, bytes | None]) -> MemoryTree:
        """A new tree with each path in *changes* replaced or added, or removed when its value is None."""
        files = dict(self.files)
        for path, data in changes.items():
            if data is None:
                files.pop(path, None)
            else:
                files[path] = data
        return MemoryTree(files)
