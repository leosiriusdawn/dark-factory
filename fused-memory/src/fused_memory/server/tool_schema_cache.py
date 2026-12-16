"""A bundled-FastMCP server whose tool registration derives each tool definition's schema once per process.

fastmcp's ``Tool.from_function`` builds a pydantic argument model and its JSON
schema on every registration, about 10 ms a tool, though both depend only on
the function's definition. ``create_mcp_server`` registers every tool on every
server it builds, so that cost was paid again per server.

The KEY is ``inspect.unwrap(fn).__code__``: every tools.py tool is wrapped by
``mcp_tool_errors()``, whose wrapper code object all of them share, so only the
unwrapped code tells two definitions apart. A cached derivation is reused only
while a snapshot of its other inputs compares equal: the docstring, the defaults
(each paired with its type), the annotations as written, the wrapper chain's
code objects and the decorator's ``name``, ``description`` and
``structured_output``. A mismatch derives afresh and replaces the entry.

What the snapshot does NOT track:

- The defining module's globals are matched by IDENTITY, not by content: a
  tuple comparison short-circuits on identity, so a module's globals always
  equal themselves. Under ``from __future__ import annotations``, which tools.py
  uses, an annotation is a string resolved against those globals. So a test
  that rebinds a module-level name an annotation resolves to sees the FIRST
  derivation's schema, where plain fastmcp would resolve the new binding.
- A ``__signature__`` set on any layer, which ``inspect.signature`` honours.

The COPY RULE: each registration gets a new ``Tool`` carrying its own ``fn``, a
deep copy of ``parameters`` and a ``FuncMetadata`` shell with a deep copy of
``output_schema``. Only the pydantic model classes are shared; they are
fn-independent, as ``Tool.run`` passes ``self.fn`` to
``call_fn_with_arg_validation``. The registration's own ``title``,
``annotations``, ``icons`` and ``meta`` go to the new ``Tool`` as they would on
fastmcp's path, so nothing a consumer can mutate is shared between servers.

The cache is module state on purpose: it must outlive one server. It holds no
registered function, so no server's closure is kept alive, and it is bounded by
the number of tool definitions.
"""

from __future__ import annotations

import copy
import inspect
import logging
from collections.abc import Callable
from dataclasses import dataclass
from types import CodeType
from typing import Any

from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.tools import Tool, ToolManager
from mcp.server.fastmcp.utilities.func_metadata import FuncMetadata
from mcp.types import Icon, ToolAnnotations

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _Derivation:
    """What ``Tool.from_function`` derived for one tool definition."""

    snapshot: tuple[Any, ...]
    name: str
    description: str
    # Never handed out: every registration gets its own deep copy.
    parameters: dict[str, Any]
    fn_metadata: FuncMetadata
    is_async: bool
    context_kwarg: str | None


_DERIVATIONS: dict[CodeType, _Derivation] = {}


def _typed(values: tuple[Any, ...] | None) -> tuple[tuple[type, Any], ...] | None:
    """Pair each default with its type, so ``True`` and ``1`` never compare equal."""
    return None if values is None else tuple((type(value), value) for value in values)


def _snapshot(
    fn: Callable[..., Any],
    unwrapped: Callable[..., Any],
    *,
    name: str | None,
    description: str | None,
    structured_output: bool | None,
) -> tuple[Any, ...]:
    """The derivation's tracked inputs besides the key, in a form compared by ``==``.

    The module docstring names the inputs this does not track.

    Raises AttributeError when a layer of *fn* is not a plain function (no
    ``__code__``), and NameError where reading annotations evaluates them.
    """
    layers = []
    layer = fn
    while layer is not unwrapped:
        layers.append(layer.__code__)
        layer = layer.__wrapped__
    kwdefaults = unwrapped.__kwdefaults__
    return (
        tuple(layers),
        fn.__name__,
        fn.__doc__,
        inspect.iscoroutinefunction(fn),
        _typed(unwrapped.__defaults__),
        None if kwdefaults is None else {key: (type(v), v) for key, v in kwdefaults.items()},
        dict(unwrapped.__annotations__),
        # Matched by identity, not content: a rebound global goes unseen (module docstring).
        unwrapped.__globals__,
        name,
        description,
        structured_output,
    )


def _snapshots_match(cached: tuple[Any, ...], current: tuple[Any, ...]) -> bool:
    try:
        return bool(cached == current)
    except (TypeError, ValueError):
        # A default whose == raises, or answers with something that has no
        # truth value (an array, say): derive afresh rather than guess.
        return False


def _derive(
    fn: Callable[..., Any],
    snapshot: tuple[Any, ...],
    *,
    name: str | None,
    description: str | None,
    structured_output: bool | None,
) -> _Derivation:
    tool = Tool.from_function(
        fn, name=name, description=description, structured_output=structured_output
    )
    return _Derivation(
        snapshot=snapshot,
        name=tool.name,
        description=tool.description,
        parameters=tool.parameters,
        fn_metadata=tool.fn_metadata,
        is_async=tool.is_async,
        context_kwarg=tool.context_kwarg,
    )


def _tool_for(
    fn: Callable[..., Any],
    *,
    name: str | None,
    title: str | None,
    description: str | None,
    annotations: ToolAnnotations | None,
    icons: list[Icon] | None,
    meta: dict[str, Any] | None,
    structured_output: bool | None,
) -> Tool:
    """The ``Tool`` fastmcp would build for *fn*, from a cached derivation when one matches."""
    derivation_args = {
        'name': name,
        'description': description,
        'structured_output': structured_output,
    }
    try:
        unwrapped = inspect.unwrap(fn)
        key = unwrapped.__code__
        snapshot = _snapshot(fn, unwrapped, **derivation_args)
    except (AttributeError, ValueError, NameError):
        # Not a chain of plain functions, or annotations that do not evaluate:
        # fastmcp's own path, uncached, raises whatever it would raise.
        return Tool.from_function(
            fn,
            title=title,
            annotations=annotations,
            icons=icons,
            meta=meta,
            **derivation_args,
        )

    derivation = _DERIVATIONS.get(key)
    if derivation is None or not _snapshots_match(derivation.snapshot, snapshot):
        derivation = _derive(fn, snapshot, **derivation_args)
        _DERIVATIONS[key] = derivation

    fn_metadata = derivation.fn_metadata
    return Tool(
        fn=fn,
        name=derivation.name,
        title=title,
        description=derivation.description,
        parameters=copy.deepcopy(derivation.parameters),
        fn_metadata=fn_metadata.model_copy(
            update={'output_schema': copy.deepcopy(fn_metadata.output_schema)}
        ),
        is_async=derivation.is_async,
        context_kwarg=derivation.context_kwarg,
        annotations=annotations,
        icons=icons,
        meta=meta,
    )


class _SchemaCachingToolManager(ToolManager):
    """fastmcp's ToolManager, building each Tool through the process-wide derivation cache."""

    def add_tool(
        self,
        fn: Callable[..., Any],
        name: str | None = None,
        title: str | None = None,
        description: str | None = None,
        annotations: ToolAnnotations | None = None,
        icons: list[Icon] | None = None,
        meta: dict[str, Any] | None = None,
        structured_output: bool | None = None,
    ) -> Tool:
        tool = _tool_for(
            fn,
            name=name,
            title=title,
            description=description,
            annotations=annotations,
            icons=icons,
            meta=meta,
            structured_output=structured_output,
        )
        # fastmcp's duplicate-name behaviour: keep the first, warn if asked to.
        existing = self._tools.get(tool.name)
        if existing:
            if self.warn_on_duplicate_tools:
                logger.warning(f'Tool already exists: {tool.name}')
            return existing
        self._tools[tool.name] = tool
        return tool


class SchemaCachingFastMCP(FastMCP):
    """A FastMCP server whose tool registration derives each definition's schema once per process."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        # FastMCP offers no hook to choose its manager class, so this is the one
        # write to its private attribute; tool_middleware_bridge.py and
        # str_argument_passthrough.py reach the same attribute, wrapping
        # call_tool on whatever manager instance it holds.
        manager = self._tool_manager
        self._tool_manager = _SchemaCachingToolManager(
            manager.warn_on_duplicate_tools, tools=manager.list_tools()
        )
