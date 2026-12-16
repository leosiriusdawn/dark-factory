"""Tests for scripts/describe_shape.py — ask a structure its shape before probing it (task 14067).

Every expectation is derived from the object under test (pydantic's own
``model_fields``, a NamedTuple's ``_field_defaults``, a TypedDict's
``__required_keys__``), never from a remembered field list. Fixtures are
classes defined here and throwaway modules written under ``tmp_path``.

To run just this suite:

    uv run --project shared pytest scripts/tests/test_describe_shape.py -q
"""
from __future__ import annotations

import dataclasses
import json
import sys
import uuid
from typing import Literal, NamedTuple, Required, TypedDict

import describe_shape
import pytest
from describe_shape import (
    EXIT_OK,
    EXIT_UNANSWERED,
    ShapeUnanswerable,
    describe_model,
    render_model,
    resolve_target,
)
from pydantic import BaseModel, ConfigDict, Field

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

_KINDS = ("pydantic", "dataclass", "namedtuple", "typeddict")


class _Base(BaseModel):
    base_field: int


class _Sub(_Base):
    model_config = ConfigDict(extra="forbid")

    kind: Literal["a", "b"]
    note: str | None = None
    paths: list[str] = Field(default_factory=list)


class _NoExtra(BaseModel):
    value: int


@dataclasses.dataclass(frozen=True)
class _Frozen:
    count: int
    tags: tuple[str, ...] = ()


class _Pair(NamedTuple):
    left: int
    right: str = "r"


class _Partial(TypedDict, total=False):
    optional_key: str
    required_key: Required[int]


def _fields_by_name(shape):
    return {field.name: field for field in shape.fields}


def _unique_module(tmp_path, monkeypatch, body):
    name = f"shape_fixture_{uuid.uuid4().hex}"
    (tmp_path / f"{name}.py").write_text(body, encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    return name


# (a) pydantic -------------------------------------------------------------


def test_pydantic_model_reports_kind_extra_and_fields_in_declaration_order():
    shape = describe_model(_Sub)

    assert shape.kind == "pydantic"
    assert shape.extra == "forbid"
    assert tuple(field.name for field in shape.fields) == tuple(_Sub.model_fields)
    assert shape.fields[0].name == "base_field"
    for field in shape.fields:
        assert field.required == _Sub.model_fields[field.name].is_required(), field.name
    fields = _fields_by_name(shape)
    assert fields["note"].type_text == "str | None"
    assert fields["paths"].type_text == "list[str]"


def test_pydantic_model_without_extra_setting_reports_the_effective_default():
    assert describe_model(_NoExtra).extra == "ignore"


# (b) dataclass ------------------------------------------------------------


def test_dataclass_type_texts_are_resolved_not_quoted():
    shape = describe_model(_Frozen)

    assert shape.kind == "dataclass"
    fields = _fields_by_name(shape)
    assert [field.name for field in shape.fields] == ["count", "tags"]
    assert fields["count"].type_text == "int"
    assert fields["tags"].type_text == "tuple[str, ...]"
    assert fields["count"].required is True
    assert fields["tags"].required is False


# (c) namedtuple and typeddict ---------------------------------------------


def test_namedtuple_fields_in_order_with_defaults_marking_optional():
    shape = describe_model(_Pair)

    assert shape.kind == "namedtuple"
    assert tuple(field.name for field in shape.fields) == _Pair._fields
    for field in shape.fields:
        assert field.required == (field.name not in _Pair._field_defaults), field.name


def test_typeddict_fields_in_order_with_required_keys():
    shape = describe_model(_Partial)

    assert shape.kind == "typeddict"
    assert [field.name for field in shape.fields] == ["optional_key", "required_key"]
    for field in shape.fields:
        assert field.required == (field.name in _Partial.__required_keys__), field.name


# (d) not a model ----------------------------------------------------------


def _a_function():
    return None


class _Plain:
    pass


@pytest.mark.parametrize(
    ("obj", "what"),
    ((_a_function, "function"), (_Plain, "class"), (7, "int")),
    ids=("function", "plain-class", "int-instance"),
)
def test_non_models_are_refused_naming_the_object_and_the_known_kinds(obj, what):
    with pytest.raises(ShapeUnanswerable) as excinfo:
        describe_model(obj)

    assert type(excinfo.value) is not ShapeUnanswerable
    message = str(excinfo.value)
    assert what in message
    for kind in _KINDS:
        assert kind in message


# (e) resolve_target -------------------------------------------------------


def test_resolve_target_returns_the_named_attribute():
    assert resolve_target("json:JSONDecoder") is json.JSONDecoder


def test_dotted_target_without_colon_is_refused_suggesting_the_colon_form():
    with pytest.raises(ShapeUnanswerable) as excinfo:
        resolve_target("shared.capability_manifest.DeliveredCheck")

    assert "shared.capability_manifest:DeliveredCheck" in str(excinfo.value)


def test_missing_attribute_is_refused_with_close_matches():
    with pytest.raises(ShapeUnanswerable) as excinfo:
        resolve_target("json:JSONDecodr")

    message = str(excinfo.value)
    assert "json" in message
    assert "JSONDecoder" in message


def test_missing_module_is_refused_naming_it():
    with pytest.raises(ShapeUnanswerable) as excinfo:
        resolve_target("no_such_module_14067:X")

    assert "no_such_module_14067" in str(excinfo.value)


def test_missing_dependency_is_refused_naming_package_and_interpreter(tmp_path, monkeypatch):
    module = _unique_module(tmp_path, monkeypatch, "import surely_absent_dependency_14067\n")

    with pytest.raises(ShapeUnanswerable) as excinfo:
        resolve_target(f"{module}:Anything")

    message = str(excinfo.value)
    assert "surely_absent_dependency_14067" in message
    assert sys.executable in message
    assert ".venv/bin/python" in message


# (f) main -----------------------------------------------------------------


def test_main_model_prints_target_kind_and_one_line_per_field(tmp_path, monkeypatch, capsys):
    module = _unique_module(
        tmp_path,
        monkeypatch,
        "from pydantic import BaseModel\n\n"
        "class Thing(BaseModel):\n"
        "    alpha: int\n"
        "    beta: str = 'b'\n",
    )
    target = f"{module}:Thing"

    assert describe_shape.main(["model", target]) == EXIT_OK

    lines = capsys.readouterr().out.splitlines()
    assert target in lines[0]
    assert "pydantic" in lines[0]
    for name in ("alpha", "beta"):
        assert any(line.startswith(name) for line in lines[1:]), (name, lines)


def test_render_model_header_names_target_and_kind():
    text = render_model("x:Y", describe_model(_Sub))

    header = text.splitlines()[0]
    assert "x:Y" in header
    assert "pydantic" in header
    assert "forbid" in header


@pytest.mark.parametrize(
    "target",
    (
        "json:JSONDecoder",
        "shared.capability_manifest.DeliveredCheck",
        "json:JSONDecodr",
        "no_such_module_14067:X",
    ),
)
def test_main_model_refusals_exit_unanswered_on_stderr_only(target, capsys):
    assert describe_shape.main(["model", target]) == EXIT_UNANSWERED

    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err.strip()


def test_main_model_missing_dependency_exits_unanswered(tmp_path, monkeypatch, capsys):
    module = _unique_module(tmp_path, monkeypatch, "import surely_absent_dependency_14067\n")

    assert describe_shape.main(["model", f"{module}:Anything"]) == EXIT_UNANSWERED

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "surely_absent_dependency_14067" in captured.err
