"""Make one env probe comparable across two hosts.

A probe's argv names the LOCAL project root; on a remote verify host the
project lives elsewhere, so ``ProjectRoots.rebase`` re-roots whole argv
elements. Each host's probe output embeds that host's ``$HOME``, so
``home_relative`` rewrites it to ``~`` before two fingerprints are compared.
"""

from __future__ import annotations

import posixpath
import re
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass

ProbeRun = Callable[..., Awaitable[tuple[int, str, str]]]


@dataclass(frozen=True)
class EnvProbeSeam:
    run: ProbeRun
    home: str | None


def _usable_path(path: str) -> str | None:
    """*path* without trailing slashes when it is absolute and not ``/``, else None.

    The one rule for a path this module can anchor on: a host's ``$HOME`` and a
    project root are both refused when relative or the filesystem root, because
    re-rooting or ``~``-rewriting either would rewrite every absolute path.
    Remote paths are POSIX whatever the dispatcher runs on, hence ``posixpath``.
    """
    stripped = path.rstrip('/')
    return stripped if posixpath.isabs(stripped) else None


def usable_home(reply: str) -> str | None:
    """A ``$HOME`` read back from a host, or None when it cannot anchor ``~``.

    Surrounding whitespace (a shell's trailing newline) is dropped; an empty,
    relative or root reply is None.
    """
    return _usable_path(reply.strip())


def require_project_root(label: str, value: str) -> str:
    """*value* without trailing slashes; ValueError naming *label* when unusable."""
    usable = _usable_path(value)
    if usable is None:
        raise ValueError(
            f'{label} must be an absolute path other than /, got {value!r}'
        )
    return usable


@dataclass(frozen=True)
class ProjectRoots:
    local: str
    remote: str

    def __post_init__(self) -> None:
        for field in ('local', 'remote'):
            object.__setattr__(
                self, field,
                require_project_root(f'ProjectRoots.{field}', getattr(self, field)),
            )

    def rebase(self, argv: Sequence[str]) -> list[str]:
        prefix = self.local + '/'
        rebased: list[str] = []
        for element in argv:
            if element == self.local:
                rebased.append(self.remote)
            elif element.startswith(prefix):
                rebased.append(self.remote + element[len(self.local):])
            else:
                rebased.append(element)
        return rebased


def home_relative(value: str, home: str | None) -> str:
    home = usable_home(home) if home else None
    if home is None:
        return value
    pattern = re.compile(
        r'''(?:^|(?<=[\s=:'"]))''' + re.escape(home) + r'''(?=$|[/\s:'"])'''
    )
    return pattern.sub('~', value)
