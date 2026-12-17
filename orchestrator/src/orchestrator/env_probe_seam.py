"""Make one env probe comparable across two hosts.

A probe's argv names the LOCAL project root; on a remote verify host the
project lives elsewhere, so ``ProjectRoots.rebase`` re-roots whole argv
elements. Each host's probe output embeds that host's ``$HOME``, so
``home_relative`` rewrites it to ``~`` before two fingerprints are compared.
"""

from __future__ import annotations

import os
import re
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass

ProbeRun = Callable[..., Awaitable[tuple[int, str, str]]]


@dataclass(frozen=True)
class EnvProbeSeam:
    run: ProbeRun
    home: str | None


def _strip_trailing_slash(path: str) -> str:
    stripped = path.rstrip('/')
    return stripped or path


@dataclass(frozen=True)
class ProjectRoots:
    local: str
    remote: str

    def __post_init__(self) -> None:
        for field in ('local', 'remote'):
            value = getattr(self, field)
            normalised = _strip_trailing_slash(value)
            if not os.path.isabs(normalised) or normalised == '/':
                raise ValueError(
                    f'ProjectRoots.{field} must be an absolute path other '
                    f'than /, got {value!r}'
                )
            object.__setattr__(self, field, normalised)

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
    if not home:
        return value
    home = _strip_trailing_slash(home)
    if not os.path.isabs(home) or home == '/':
        return value
    pattern = re.compile(
        r'''(?:^|(?<=[\s=:'"]))''' + re.escape(home) + r'''(?=$|[/\s:'"])'''
    )
    return pattern.sub('~', value)
