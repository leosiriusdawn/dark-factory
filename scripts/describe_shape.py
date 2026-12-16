#!/usr/bin/env python3
"""Print the field layout of a structured value before a probe is written against it.

``model <module>:<Qualname>`` lists the declared fields of a pydantic model,
dataclass, NamedTuple or TypedDict. Every refusal goes to stderr with exit 3;
argparse keeps 2 for usage errors. The recipe agents are handed is in
CLAUDE.md "Probing a model or a data file".
"""
from __future__ import annotations

import argparse
import dataclasses
import difflib
import enum
import importlib
import inspect
import sys
import types
import typing
from collections.abc import Callable, Sequence

import _checkout as _checkout

EXIT_OK = 0
EXIT_UNANSWERED = 3


class ShapeUnanswerable(Exception):
    """The question cannot be answered; the message names the offending input."""


class BadTarget(ShapeUnanswerable):
    """The model target text is malformed, or names no module or attribute."""


class MissingDependency(ShapeUnanswerable):
    """The target's module imports a package this interpreter lacks."""


class NotAModel(ShapeUnanswerable):
    """The target resolved, but to something that is none of the known model kinds."""


class ModelKind(enum.StrEnum):
    PYDANTIC = 'pydantic'
    DATACLASS = 'dataclass'
    NAMEDTUPLE = 'namedtuple'
    TYPEDDICT = 'typeddict'


_KIND_LIST = ', '.join(kind.value for kind in ModelKind)


@dataclasses.dataclass(frozen=True)
class ModelTarget:
    module: str
    qualname: str

    def __str__(self) -> str:
        return f'{self.module}:{self.qualname}'


@dataclasses.dataclass(frozen=True)
class ModelField:
    name: str
    type_text: str
    required: bool
    default_text: str | None


@dataclasses.dataclass(frozen=True)
class ModelShape:
    kind: ModelKind
    extra: str | None
    fields: tuple[ModelField, ...]


# --- target parsing and resolution -------------------------------------------


def parse_target(text: str) -> ModelTarget:
    module, sep, qualname = text.partition(':')
    if sep and module and qualname and ':' not in qualname:
        return ModelTarget(module, qualname)
    if not sep and '.' in text:
        head, _, tail = text.rpartition('.')
        raise BadTarget(f'{text!r} is not <module>:<Qualname>; did you mean {head}:{tail}?')
    raise BadTarget(f'{text!r} is not <module>:<Qualname> (exactly one colon)')


def _import_target_module(target: ModelTarget) -> types.ModuleType:
    try:
        return importlib.import_module(target.module)
    except ModuleNotFoundError as exc:
        missing = exc.name or ''
        if missing and (target.module == missing or target.module.startswith(f'{missing}.')):
            raise BadTarget(f"no module {target.module!r} on this interpreter's path") from exc
        raise MissingDependency(
            f'importing {target.module!r} needs package {missing or exc!s}, which '
            f'{sys.executable} does not have; run under an interpreter that has the '
            f"workspace installed (the checkout's .venv/bin/python)"
        ) from exc


def _close_match_hint(name: str, owner: object) -> str:
    public = [attr for attr in dir(owner) if not attr.startswith('_')]
    matches = difflib.get_close_matches(name, public, n=3)
    return f'; close matches: {", ".join(matches)}' if matches else ''


def resolve_target(text: str) -> object:
    target = parse_target(text)
    found: object = _import_target_module(target)
    owner_name = target.module
    for part in target.qualname.split('.'):
        if not hasattr(found, part):
            raise BadTarget(
                f'{owner_name!r} has no attribute {part!r}{_close_match_hint(part, found)}'
            )
        found = getattr(found, part)
        owner_name = f'{owner_name}.{part}'
    return found


# --- model description --------------------------------------------------------


def _type_text(annotation: object) -> str:
    if isinstance(annotation, str):
        return annotation
    if annotation is type(None):
        return 'None'
    if isinstance(annotation, type) and not isinstance(annotation, types.GenericAlias):
        return annotation.__name__
    return repr(annotation).replace('typing.', '')


def _hints(cls: type) -> dict[str, object]:
    try:
        return typing.get_type_hints(cls)
    except Exception:  # a TYPE_CHECKING-only name: fall back to the raw annotations
        return dict(inspect.get_annotations(cls))


def _all_annotations(cls: type) -> dict[str, object]:
    merged: dict[str, object] = {}
    for klass in reversed(cls.__mro__):
        merged.update(inspect.get_annotations(klass))
    return merged


def _factory_text(factory: object) -> str:
    return f'{getattr(factory, "__name__", repr(factory))}()'


def _pydantic_base() -> type | None:
    pydantic = sys.modules.get('pydantic')
    base = getattr(pydantic, 'BaseModel', None)
    return base if isinstance(base, type) else None


def _classify(obj: object) -> ModelKind | None:
    if not isinstance(obj, type):
        return None
    base = _pydantic_base()
    if base is not None and issubclass(obj, base):
        return ModelKind.PYDANTIC
    if dataclasses.is_dataclass(obj):
        return ModelKind.DATACLASS
    if issubclass(obj, tuple) and hasattr(obj, '_fields'):
        return ModelKind.NAMEDTUPLE
    if typing.is_typeddict(obj):
        return ModelKind.TYPEDDICT
    return None


def _read_pydantic(cls: type) -> ModelShape:
    fields: list[ModelField] = []
    for name, info in getattr(cls, 'model_fields', {}).items():
        required = bool(info.is_required())
        default: str | None = None
        if not required:
            factory = info.default_factory
            default = _factory_text(factory) if factory is not None else repr(info.default)
        fields.append(ModelField(name, _type_text(info.annotation), required, default))
    extra = getattr(cls, 'model_config', {}).get('extra') or 'ignore'
    return ModelShape(ModelKind.PYDANTIC, str(extra), tuple(fields))


def _read_dataclass(cls: type) -> ModelShape:
    hints = _hints(cls)
    fields: list[ModelField] = []
    for field in dataclasses.fields(cls):
        default: str | None = None
        if field.default is not dataclasses.MISSING:
            default = repr(field.default)
        elif field.default_factory is not dataclasses.MISSING:
            default = _factory_text(field.default_factory)
        type_text = _type_text(hints.get(field.name, field.type))
        fields.append(ModelField(field.name, type_text, default is None, default))
    return ModelShape(ModelKind.DATACLASS, None, tuple(fields))


def _read_namedtuple(cls: type) -> ModelShape:
    hints = _hints(cls)
    defaults: dict[str, object] = getattr(cls, '_field_defaults', {})
    fields = tuple(
        ModelField(
            name,
            _type_text(hints.get(name, 'object')),
            name not in defaults,
            repr(defaults[name]) if name in defaults else None,
        )
        for name in getattr(cls, '_fields', ())
    )
    return ModelShape(ModelKind.NAMEDTUPLE, None, fields)


def _read_typeddict(cls: type) -> ModelShape:
    hints = _hints(cls)
    required_keys: frozenset[str] = getattr(cls, '__required_keys__', frozenset())
    fields = tuple(
        ModelField(name, _type_text(hints.get(name, raw)), name in required_keys, None)
        for name, raw in _all_annotations(cls).items()
    )
    return ModelShape(ModelKind.TYPEDDICT, None, fields)


_READERS: dict[ModelKind, Callable[[type], ModelShape]] = {
    ModelKind.PYDANTIC: _read_pydantic,
    ModelKind.DATACLASS: _read_dataclass,
    ModelKind.NAMEDTUPLE: _read_namedtuple,
    ModelKind.TYPEDDICT: _read_typeddict,
}


def _what_it_is(obj: object) -> str:
    if isinstance(obj, type):
        return 'class'
    if inspect.isroutine(obj):
        return 'function'
    if inspect.ismodule(obj):
        return 'module'
    return f'{type(obj).__name__} instance'


def describe_model(obj: object) -> ModelShape:
    kind = _classify(obj)
    if kind is None or not isinstance(obj, type):
        label = getattr(obj, '__qualname__', None) or repr(obj)
        raise NotAModel(
            f'{label} is a {_what_it_is(obj)}, not a model; describe_shape '
            f'understands {_KIND_LIST}'
        )
    return _READERS[kind](obj)


def render_model(target_text: str, shape: ModelShape) -> str:
    header = f'{target_text} — {shape.kind.value}'
    if shape.kind is ModelKind.PYDANTIC:
        header += f", extra='{shape.extra}'"
    name_width = max((len(field.name) for field in shape.fields), default=0)
    type_width = max((len(field.type_text) for field in shape.fields), default=0)
    lines = [header]
    for field in shape.fields:
        status = 'required' if field.required else f'default {field.default_text}'
        lines.append(f'{field.name:<{name_width}}  {field.type_text:<{type_width}}  {status}')
    return '\n'.join(lines)


# --- command line --------------------------------------------------------------


def _run_model(args: argparse.Namespace) -> str:
    return render_model(args.target, describe_model(resolve_target(args.target)))


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog='describe_shape.py', description=__doc__.splitlines()[0] if __doc__ else None
    )
    commands = parser.add_subparsers(dest='command', required=True)
    model = commands.add_parser('model', help='list the declared fields of a model class')
    model.add_argument('target', metavar='TARGET', help='<module>:<Qualname>')
    model.set_defaults(run=_run_model)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        report = args.run(args)
    except ShapeUnanswerable as exc:
        print(f'describe_shape: {exc}', file=sys.stderr)
        return EXIT_UNANSWERED
    print(report)
    return EXIT_OK


if __name__ == '__main__':
    sys.exit(main())
