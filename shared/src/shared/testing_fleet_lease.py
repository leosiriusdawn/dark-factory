"""Hold a tier's sweep lock and seed a lease body, for tests of shared.fleet_coordination's readers.

flock(2) locks belong to the open file description, so a lock held here on a
fresh descriptor conflicts with fleet_coordination's own probe exactly as a
bash sweep holding fd 9 does. Pytest-free, like every ``shared.testing_*``
module.
"""

from __future__ import annotations

import fcntl
import json
import os
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path

from shared.fleet_coordination import REDEPLOY_LEASE, Tier, resolve, sweep_lock


@contextmanager
def hold_sweep_lock(tier: Tier, environ: Mapping[str, str] = os.environ) -> Iterator[Path]:
    """Hold *tier*'s sweep lock exclusively until the block exits; yields the lock path."""
    path = sweep_lock(tier, environ)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_CLOEXEC, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield path
    finally:
        os.close(fd)


def write_lease_body(environ: Mapping[str, str], body: object) -> Path:
    """Write *body* to the lease path: a str verbatim, anything else as JSON."""
    path = resolve(REDEPLOY_LEASE, environ)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body if isinstance(body, str) else json.dumps(body))
    return path
