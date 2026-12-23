"""The backend doubles a shared factory built a MemoryService over, kept by the factory.

MemoryService keeps its Graphiti and Mem0 backends private (task 9203), so a
test that stubs or asserts on a backend holds the double it injected.  A test
that builds its own service keeps its own handles.  A service built by the
conftest ``build_memory_service`` factory, often inside a fixture, is recorded
here by that factory together with the exact objects it injected, defaults
included, so ``injected_backends(svc)`` hands them back without reading the
service.
"""

from __future__ import annotations

from typing import Any, NamedTuple
from weakref import WeakKeyDictionary


class InjectedBackends(NamedTuple):
    graphiti: Any
    mem0: Any


_INJECTED: WeakKeyDictionary[Any, InjectedBackends] = WeakKeyDictionary()


def record_injected(service: Any, backends: InjectedBackends) -> None:
    _INJECTED[service] = backends


def injected_backends(service: Any) -> InjectedBackends:
    """The backends ``build_memory_service`` injected into *service*.

    Raises LookupError for a service that factory did not build: such a test
    holds the doubles it passed to the constructor itself.
    """
    try:
        return _INJECTED[service]
    except KeyError:
        raise LookupError(
            f'{service!r} was not built by build_memory_service; '
            'hold the backends passed to its constructor instead'
        ) from None
