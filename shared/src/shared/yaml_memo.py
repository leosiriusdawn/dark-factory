"""Parse each distinct YAML file content once per process and hand every caller its own copy.

The memo is keyed on the file's exact bytes, never on its stat: a same-length
rewrite inside the filesystem's timestamp granularity would leave a stat key
stale. Failures are not memoised, and a parse error names the file's path just
as parsing the open file did.
"""

from __future__ import annotations

import copy
import functools
import io
from pathlib import Path
from typing import Any

import yaml


@functools.lru_cache(maxsize=32)
def _parse(path_name: str, data: bytes) -> Any:
    stream = io.BytesIO(data)
    stream.name = path_name
    return yaml.safe_load(stream)


def load_yaml_file(path: Path) -> Any:
    """Return *path*'s YAML document as a private copy, or ``{}`` for an empty one."""
    parsed = _parse(str(path), path.read_bytes())
    return copy.deepcopy(parsed) if parsed else {}


def parsed_yaml_cache_info():
    """Hits, misses and size of the parse memo."""
    return _parse.cache_info()
