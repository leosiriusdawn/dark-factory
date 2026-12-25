"""The one definition of how much disk a verify host has free for verifies, and its typed reading."""

from __future__ import annotations

import dataclasses
import json
import shutil
from dataclasses import dataclass
from pathlib import Path

GIB = 2**30


def floor_bytes_from_gib(gib: int) -> int:
    return gib * GIB


def _non_negative_int(key: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise TypeError(f'host disk reading {key} must be a non-negative int, got {value!r}')
    return value


@dataclass(frozen=True)
class HostDiskReading:
    path: str
    free_bytes: int
    floor_bytes: int

    @property
    def below_floor(self) -> bool:
        return self.free_bytes < self.floor_bytes

    def to_wire(self) -> dict[str, object]:
        return dataclasses.asdict(self)

    @classmethod
    def from_wire(cls, value: object) -> HostDiskReading:
        if not isinstance(value, dict):
            raise TypeError(f'host disk reading must be a JSON object, got {value!r}')
        keys = {f.name for f in dataclasses.fields(cls)}
        if set(value) != keys:
            raise TypeError(
                f'host disk reading keys must be {sorted(keys)}, got {sorted(map(str, value))}'
            )
        path = value['path']
        if not isinstance(path, str):
            raise TypeError(f'host disk reading path must be a str, got {path!r}')
        return cls(
            path=path,
            free_bytes=_non_negative_int('free_bytes', value['free_bytes']),
            floor_bytes=_non_negative_int('floor_bytes', value['floor_bytes']),
        )

    def describe(self) -> str:
        return (
            f'{self.free_bytes / GIB:.2f} GiB free at {self.path} '
            f'(floor {self.floor_bytes / GIB:.2f} GiB)'
        )


def volume_free_bytes(path: Path) -> int:
    """Bytes free to a non-root writer on the volume holding *path*; ``OSError`` propagates."""
    return shutil.disk_usage(path).free


def read_host_disk(path: Path, floor_bytes: int) -> HostDiskReading:
    """Measure the volume holding *path*, at its nearest existing ancestor.

    ``free`` is the non-root-available figure, the one the dispatcher's own
    pre-verify guard reads. An ``OSError`` propagates.
    """
    probe = Path(path)
    while not probe.exists() and probe != probe.parent:
        probe = probe.parent
    return HostDiskReading(
        path=str(probe), free_bytes=volume_free_bytes(probe), floor_bytes=floor_bytes
    )


def parse_host_disk_reply(stdout: str) -> HostDiskReading:
    """``ValueError`` for stdout that is not JSON, ``TypeError`` for the wrong shape."""
    return HostDiskReading.from_wire(json.loads(stdout))
