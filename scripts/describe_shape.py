#!/usr/bin/env python3
"""Print the field layout of a structured value before a probe is written against it.

``model <module>:<Qualname>`` lists the declared fields of a pydantic model,
dataclass, NamedTuple or TypedDict. ``data <file|->`` reads one JSON document
or JSONL and prints each observed path with its value types as ``json.loads``
delivers them and, for a dict key, how many parent dicts carry it. Every
refusal goes to stderr with exit 3; argparse keeps 2 for usage errors. The recipe agents are handed is in
CLAUDE.md "Probing a model or a data file".
"""
from __future__ import annotations

import argparse
import dataclasses
import difflib
import enum
import importlib
import inspect
import json
import re
import shlex
import sys
import types
import typing
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path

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


class DataUnreadable(ShapeUnanswerable):
    """The data source cannot be read, or holds neither JSON nor JSONL."""


class BadPath(ShapeUnanswerable):
    """A ``--path`` text is not in the path notation."""


class PathNotFound(ShapeUnanswerable):
    """A ``--path`` focus names a path the data does not have."""


class ModelKind(enum.StrEnum):
    PYDANTIC = 'pydantic'
    DATACLASS = 'dataclass'
    NAMEDTUPLE = 'namedtuple'
    TYPEDDICT = 'typeddict'


_KIND_LIST = ', '.join(kind.value for kind in ModelKind)


class Presence(enum.StrEnum):
    REQUIRED = 'required'
    DEFAULT = 'default'
    MAY_BE_ABSENT = 'may be absent'
    NOT_INIT = 'not an __init__ parameter'


_UNANNOTATED = '(unannotated)'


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
    presence: Presence
    default_text: str | None

    def __post_init__(self) -> None:
        # A default is mandatory for DEFAULT, optional for NOT_INIT (a dataclass
        # field(init=False) may or may not have one), and meaningless otherwise.
        has_default = self.default_text is not None
        if has_default != (self.presence is Presence.DEFAULT) and (
            self.presence is not Presence.NOT_INIT
        ):
            raise ValueError(
                f'ModelField {self.name!r}: default_text must be set when presence is '
                f'default, may be set when it is not-init, and never otherwise '
                f'(presence={self.presence.value!r}, default_text={self.default_text!r})'
            )

    @property
    def required(self) -> bool:
        return self.presence is Presence.REQUIRED


@dataclasses.dataclass(frozen=True)
class ModelShape:
    kind: ModelKind
    extra: str | None
    fields: tuple[ModelField, ...]
    note: str | None = None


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
    except ImportError as exc:
        raise BadTarget(
            f'importing {target.module!r} failed under {sys.executable}: {exc}'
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


_FORWARD_REF_REPR = re.compile(r"ForwardRef\((['\"])(.*?)\1[^()]*\)")


def _type_text(annotation: object) -> str:
    if isinstance(annotation, str):
        return annotation
    if isinstance(annotation, typing.ForwardRef):
        return annotation.__forward_arg__
    if annotation is type(None):
        return 'None'
    if isinstance(annotation, type) and not isinstance(annotation, types.GenericAlias):
        return annotation.__name__
    return _FORWARD_REF_REPR.sub(r'\2', repr(annotation).replace('typing.', ''))


def _annotation_texts(klass: type) -> dict[str, object]:
    """A class's own annotations without evaluating them, so a missing name cannot raise.

    Before 3.14 ``inspect.get_annotations`` returns what the class body stored:
    strings under postponed annotations, or ForwardRef objects a TypedDict made
    of quoted ones. From 3.14 (PEP 649) the default format evaluates the
    annotations again and raises the NameError being recovered from, so the
    source text is asked for instead.
    """
    if sys.version_info >= (3, 14):
        import annotationlib

        return dict(annotationlib.get_annotations(klass, format=annotationlib.Format.STRING))
    return dict(inspect.get_annotations(klass))


_QUALIFIERS = (typing.Required, typing.NotRequired)


@dataclasses.dataclass(frozen=True)
class _Hints:
    """One resolution of a class's annotations: type per field, Required/NotRequired per key.

    ``fallback_note`` is set when resolution failed and ``types`` holds the raw
    annotation text instead; a reader must say so rather than trust the result.
    """

    types: dict[str, object]
    qualifiers: dict[str, object]
    fallback_note: str | None


def _resolve_hints(cls: type) -> _Hints:
    # Under ``from __future__ import annotations`` CPython builds a class-syntax
    # TypedDict from string annotations and never sees a Required/NotRequired
    # qualifier, so ``__required_keys__`` is wrong for exactly those keys. The
    # resolved hints, with extras kept, still carry the qualifier.
    try:
        resolved = typing.get_type_hints(cls, include_extras=True)
    except NameError as exc:  # an annotation names a symbol absent at runtime (TYPE_CHECKING)
        return _Hints(
            _annotation_texts(cls),
            {},
            f'annotations unresolvable ({exc}): types are raw annotation text',
        )
    types_: dict[str, object] = {}
    qualifiers: dict[str, object] = {}
    for name, hint in resolved.items():
        while (origin := typing.get_origin(hint)) in (*_QUALIFIERS, typing.Annotated):
            if origin in _QUALIFIERS:
                qualifiers[name] = origin
            hint = typing.get_args(hint)[0]
        types_[name] = hint
    return _Hints(types_, qualifiers, None)


def _all_annotations(cls: type) -> dict[str, object]:
    merged: dict[str, object] = {}
    for klass in reversed(cls.__mro__):
        merged.update(_annotation_texts(klass))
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
        presence = Presence.REQUIRED
        default: str | None = None
        if not info.is_required():
            presence = Presence.DEFAULT
            factory = info.default_factory
            default = _factory_text(factory) if factory is not None else repr(info.default)
        fields.append(ModelField(name, _type_text(info.annotation), presence, default))
    extra = getattr(cls, 'model_config', {}).get('extra') or 'ignore'
    return ModelShape(ModelKind.PYDANTIC, str(extra), tuple(fields))


def _read_dataclass(cls: type) -> ModelShape:
    hints = _resolve_hints(cls)
    fields: list[ModelField] = []
    for field in dataclasses.fields(cls):
        default: str | None = None
        if field.default is not dataclasses.MISSING:
            default = repr(field.default)
        elif field.default_factory is not dataclasses.MISSING:
            default = _factory_text(field.default_factory)
        type_text = _type_text(hints.types.get(field.name, field.type))
        if not field.init:
            presence = Presence.NOT_INIT
        else:
            presence = Presence.REQUIRED if default is None else Presence.DEFAULT
        fields.append(ModelField(field.name, type_text, presence, default))
    return ModelShape(ModelKind.DATACLASS, None, tuple(fields), hints.fallback_note)


def _read_namedtuple(cls: type) -> ModelShape:
    hints = _resolve_hints(cls)
    defaults: dict[str, object] = getattr(cls, '_field_defaults', {})
    fields = tuple(
        ModelField(
            name,
            _type_text(hints.types.get(name, _UNANNOTATED)),
            Presence.DEFAULT if name in defaults else Presence.REQUIRED,
            repr(defaults[name]) if name in defaults else None,
        )
        for name in getattr(cls, '_fields', ())
    )
    return ModelShape(ModelKind.NAMEDTUPLE, None, fields, hints.fallback_note)


def _typeddict_presence(name: str, required_keys: frozenset[str], qualifier: object) -> Presence:
    if qualifier is typing.NotRequired:
        return Presence.MAY_BE_ABSENT
    if qualifier is typing.Required or name in required_keys:
        return Presence.REQUIRED
    return Presence.MAY_BE_ABSENT


def _read_typeddict(cls: type) -> ModelShape:
    hints = _resolve_hints(cls)
    required_keys: frozenset[str] = getattr(cls, '__required_keys__', frozenset())
    fields = tuple(
        ModelField(
            name,
            _type_text(hints.types.get(name, raw)),
            _typeddict_presence(name, required_keys, hints.qualifiers.get(name)),
            None,
        )
        for name, raw in _all_annotations(cls).items()
    )
    note = hints.fallback_note
    if note is not None:
        note += (
            '; required/may-be-absent come from __required_keys__, which misses '
            'Required/NotRequired written under postponed annotations'
        )
    return ModelShape(ModelKind.TYPEDDICT, None, fields, note)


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


def _status_text(field: ModelField) -> str:
    match field.presence:
        case Presence.REQUIRED:
            return 'required'
        case Presence.DEFAULT:
            return f'default {field.default_text}'
        case Presence.MAY_BE_ABSENT:
            return 'optional (may be absent)'
        case Presence.NOT_INIT:
            if field.default_text is None:
                return 'not an __init__ parameter'
            return f'not an __init__ parameter, default {field.default_text}'


def render_model(target_text: str, shape: ModelShape) -> str:
    header = f'{target_text} — {shape.kind.value}'
    if shape.kind is ModelKind.PYDANTIC:
        header += f", extra='{shape.extra}'"
    if shape.note is not None:
        header += f' [{shape.note}]'
    name_width = max((len(field.name) for field in shape.fields), default=0)
    type_width = max((len(field.type_text) for field in shape.fields), default=0)
    lines = [header]
    for field in shape.fields:
        lines.append(
            f'{field.name:<{name_width}}  {field.type_text:<{type_width}}  {_status_text(field)}'
        )
    return '\n'.join(lines)

# --- data loading and shape inference ----------------------------------------


@dataclasses.dataclass(frozen=True)
class Key:
    name: str


@dataclasses.dataclass(frozen=True)
class Items:
    pass


PathStep = Key | Items

_IDENTIFIER = re.compile(r'[A-Za-z_][A-Za-z0-9_]*')
_JSON_DECODER = json.JSONDecoder()


def render_path(steps: Sequence[PathStep]) -> str:
    parts: list[str] = []
    for step in steps:
        if isinstance(step, Items):
            parts.append('[]')
        elif _IDENTIFIER.fullmatch(step.name):
            parts.append(f'.{step.name}')
        else:
            parts.append(f'.{json.dumps(step.name)}')
    text = ''.join(parts)
    return text if text.startswith('.') else f'.{text}'


def _parse_key(text: str, pos: int) -> tuple[Key, int]:
    if text.startswith('"', pos):
        try:
            name, end = _JSON_DECODER.raw_decode(text, pos)
        except json.JSONDecodeError:
            name, end = None, pos
        if isinstance(name, str):
            return Key(name), end
    else:
        match = _IDENTIFIER.match(text, pos)
        if match:
            return Key(match.group()), match.end()
    raise BadPath(f'{text!r}: no key at offset {pos} (expected .name, ."quoted key" or [])')


def parse_path(text: str) -> tuple[PathStep, ...]:
    if text == '.':
        return ()
    if not text.startswith('.'):
        raise BadPath(f'{text!r}: a path starts with "." (the root), e.g. .message or .items[]')
    steps: list[PathStep] = []
    pos = 1 if text.startswith('.[') else 0
    while pos < len(text):
        if text.startswith('[]', pos):
            steps.append(Items())
            pos += 2
        elif text.startswith('.', pos):
            key, pos = _parse_key(text, pos + 1)
            steps.append(key)
        else:
            raise BadPath(f'{text!r}: unexpected {text[pos]!r} at offset {pos}')
    return tuple(steps)


@dataclasses.dataclass(frozen=True)
class Documents:
    source: str
    form: typing.Literal['json', 'jsonl']
    values: tuple[object, ...]


def _read_text(source: Path | typing.TextIO, name: str) -> str:
    try:
        if isinstance(source, Path):
            return source.read_text(encoding='utf-8')
        return source.read()
    except (OSError, UnicodeDecodeError) as exc:
        raise DataUnreadable(f'cannot read {name}: {exc}') from exc


def _jsonl_values(text: str, name: str, whole_error: json.JSONDecodeError) -> tuple[object, ...]:
    values: list[object] = []
    for number, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            values.append(json.loads(line))
        except json.JSONDecodeError as exc:
            raise DataUnreadable(
                f'{name} is neither one JSON document ({whole_error}) nor JSONL '
                f'(line {number}: {exc})'
            ) from exc
    return tuple(values)


def load_documents(source: Path | typing.TextIO, *, name: str) -> Documents:
    text = _read_text(source, name)
    if not text.strip():
        raise DataUnreadable(f'{name} holds no JSON document (it is empty)')
    try:
        return Documents(name, 'json', (json.loads(text),))
    except json.JSONDecodeError as whole_error:
        return Documents(name, 'jsonl', _jsonl_values(text, name, whole_error))


@dataclasses.dataclass(frozen=True)
class ShapeNode:
    types: tuple[tuple[str, int], ...]
    present: int
    keys: tuple[tuple[str, ShapeNode], ...]
    items: ShapeNode | None

    def count_of(self, type_name: str) -> int:
        return dict(self.types).get(type_name, 0)


class _Accumulator:
    def __init__(self) -> None:
        self.types: dict[str, int] = {}
        self.present = 0
        self.keys: dict[str, _Accumulator] = {}
        self.items: _Accumulator | None = None

    def add(self, value: object) -> None:
        type_name = 'None' if value is None else type(value).__name__
        self.types[type_name] = self.types.get(type_name, 0) + 1
        if isinstance(value, dict):
            for key, child_value in value.items():
                child = self.keys.setdefault(str(key), _Accumulator())
                child.present += 1
                child.add(child_value)
        elif isinstance(value, list):
            for item in value:
                self.items = self.items or _Accumulator()
                self.items.add(item)

    def freeze(self) -> ShapeNode:
        return ShapeNode(
            types=tuple(self.types.items()),
            present=self.present,
            keys=tuple((key, child.freeze()) for key, child in self.keys.items()),
            items=self.items.freeze() if self.items else None,
        )


def infer_shape(values: Sequence[object]) -> ShapeNode:
    root = _Accumulator()
    for value in values:
        root.add(value)
    return root.freeze()


# --- data rendering --------------------------------------------------------------


def _children(node: ShapeNode) -> Iterator[tuple[PathStep, ShapeNode]]:
    if node.items is not None:
        yield Items(), node.items
    for key, child in node.keys:
        yield Key(key), child


def _descendant_count(node: ShapeNode) -> int:
    return sum(1 + _descendant_count(child) for _, child in _children(node))


def _what_it_holds(node: ShapeNode) -> str:
    keys = ', '.join(key for key, _ in node.keys)
    return f'has keys: {keys}' if keys else 'has no keys'


def _focus(documents: Documents, root: ShapeNode, focus: Sequence[PathStep]) -> ShapeNode:
    node = root
    for depth, step in enumerate(focus):
        child = node.items if isinstance(step, Items) else dict(node.keys).get(step.name)
        if child is None:
            parent = render_path(focus[:depth])
            held = 'is not a non-empty list' if isinstance(step, Items) else _what_it_holds(node)
            raise PathNotFound(
                f'no path {render_path(focus)!r} in {documents.source}; {parent} {held}'
            )
        node = child
    return node


@dataclasses.dataclass(frozen=True)
class _Row:
    path: str
    types: str
    presence: str
    note: str


def _rows(
    node: ShapeNode, steps: tuple[PathStep, ...], level: int, depth: int, parent_dicts: int | None
) -> Iterator[_Row]:
    path = render_path(steps)
    types_text = ' | '.join(f'{name} {count}' for name, count in node.types)
    presence = f'present {node.present}/{parent_dicts}' if parent_dicts is not None else ''
    hidden = 0
    shown: list[tuple[PathStep, ShapeNode, int]] = []
    for step, child in _children(node):
        child_level = level if isinstance(step, Items) else level + 1
        if child_level > depth:
            hidden += 1 + _descendant_count(child)
        else:
            shown.append((step, child, child_level))
    note = f' (+{hidden} deeper paths; --path {shlex.quote(path)} to expand)' if hidden else ''
    yield _Row(path, types_text, presence, note)
    dicts = node.count_of('dict')
    for step, child, child_level in shown:
        child_parent = None if isinstance(step, Items) else dicts
        yield from _rows(child, (*steps, step), child_level, depth, child_parent)


def _header(documents: Documents) -> str:
    if documents.form == 'json':
        return f'{documents.source}: one JSON document'
    return f'{documents.source}: {len(documents.values)} JSONL records'


def render_shape(
    documents: Documents, root: ShapeNode, *, focus: Sequence[PathStep], depth: int
) -> str:
    start = _focus(documents, root, focus)
    parent_dicts = None
    if focus and isinstance(focus[-1], Key):
        parent_dicts = _focus(documents, root, focus[:-1]).count_of('dict')
    rows = list(_rows(start, tuple(focus), 0, depth, parent_dicts))
    path_width = max(len(row.path) for row in rows)
    types_width = max(len(row.types) for row in rows)
    lines = [_header(documents)]
    for row in rows:
        line = f'{row.path:<{path_width}}  {row.types:<{types_width}}  {row.presence}'
        lines.append(f'{line.rstrip()}{row.note}')
    return '\n'.join(lines)


# --- command line --------------------------------------------------------------


def _run_model(args: argparse.Namespace) -> str:
    return render_model(args.target, describe_model(resolve_target(args.target)))


def _run_data(args: argparse.Namespace) -> str:
    focus = parse_path(args.path)
    if args.source == '-':
        documents = load_documents(sys.stdin, name='<stdin>')
    else:
        documents = load_documents(Path(args.source), name=args.source)
    return render_shape(documents, infer_shape(documents.values), focus=focus, depth=args.depth)


def _depth(text: str) -> int:
    try:
        value = int(text)
    except ValueError:
        value = 0
    if value < 1:
        raise argparse.ArgumentTypeError(f'{text!r} is not a whole number of key levels >= 1')
    return value


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog='describe_shape.py', description=__doc__.splitlines()[0] if __doc__ else None
    )
    commands = parser.add_subparsers(dest='command', required=True)
    model = commands.add_parser('model', help='list the declared fields of a model class')
    model.add_argument('target', metavar='TARGET', help='<module>:<Qualname>')
    model.set_defaults(run=_run_model)
    data = commands.add_parser('data', help='print the observed layout of a JSON or JSONL file')
    data.add_argument('source', metavar='SOURCE', help='a JSON or JSONL file, or - for stdin')
    data.add_argument('--path', default='.', help='focus on this subtree, e.g. .message (default .)')
    data.add_argument(
        '--depth', type=_depth, default=1, help='key levels shown below the focus (default 1)'
    )
    data.set_defaults(run=_run_data)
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
