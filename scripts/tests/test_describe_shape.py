"""Tests for scripts/describe_shape.py — ask a structure its shape before probing it (task 14067).

Every expectation is derived from the object under test (pydantic's own
``model_fields``, a NamedTuple's ``_field_defaults``, a TypedDict's
``__required_keys__``), never from a remembered field list. Fixtures are
classes defined here and throwaway modules written under ``tmp_path``.

This module deliberately has no ``from __future__ import annotations``: under
it CPython builds a class-syntax TypedDict from string annotations, never sees
a Required/NotRequired qualifier, and reports a wrong ``__required_keys__``, so
every expectation derived from it here would test nothing. That PEP 563 case is
pinned on a throwaway module by
test_typeddict_qualifiers_are_honoured_under_postponed_annotations.

To run just this suite:

    uv run --project shared pytest scripts/tests/test_describe_shape.py -q
"""
import dataclasses
import io
import json
import shlex
import sys
import uuid
from typing import Literal, NamedTuple, NotRequired, Required, TypedDict

import describe_shape
import pytest
from describe_shape import (
    EXIT_OK,
    EXIT_UNANSWERED,
    ModelField,
    Presence,
    ShapeUnanswerable,
    describe_model,
    infer_shape,
    load_documents,
    parse_path,
    render_model,
    render_path,
    render_shape,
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


class _Mixed(TypedDict):
    present: int
    maybe: NotRequired[str]


class _Child(_Mixed, total=False):
    extra: str


def _fields_by_name(shape):
    return {field.name: field for field in shape.fields}


def _line(text, first_token):
    """The first line after the header whose first token is *first_token*, or None."""
    for line in text.splitlines()[1:]:
        tokens = line.split()
        if tokens and tokens[0] == first_token:
            return line
    return None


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


@pytest.mark.defect("review:14067:ac820f5a512f")
@pytest.mark.parametrize(
    ("cls", "key"),
    ((_Partial, "optional_key"), (_Mixed, "maybe"), (_Child, "extra")),
    ids=("total-false", "not-required", "inherited-total-false"),
)
def test_render_model_marks_a_typeddict_key_that_may_be_absent_without_claiming_a_default(cls, key):
    text = render_model("x:P", describe_model(cls))

    line = _line(text, key)
    assert line is not None, text
    assert "default" not in line, line
    assert "may be absent" in line, line
    for required_key in cls.__required_keys__:
        assert (_line(text, required_key) or "").endswith("required"), (required_key, text)


def test_typeddict_qualifiers_are_honoured_under_postponed_annotations(tmp_path, monkeypatch):
    body = (
        "from __future__ import annotations\n"
        "from typing import NotRequired, Required, TypedDict\n"
        "class Loose(TypedDict, total=False):\n"
        "    loose: str\n"
        "    pinned: Required[int]\n"
        "class Strict(TypedDict):\n"
        "    strict: int\n"
        "    maybe: NotRequired[str]\n"
    )
    module = _unique_module(tmp_path, monkeypatch, body)

    loose = resolve_target(f"{module}:Loose")
    strict = resolve_target(f"{module}:Strict")
    loose_text = render_model("m:Loose", describe_model(loose))
    strict_text = render_model("m:Strict", describe_model(strict))

    assert (_line(loose_text, "pinned") or "").endswith("required"), loose_text
    assert "may be absent" in (_line(loose_text, "loose") or ""), loose_text
    assert (_line(strict_text, "strict") or "").endswith("required"), strict_text
    assert "may be absent" in (_line(strict_text, "maybe") or ""), strict_text


def test_render_model_status_column_names_required_fields_and_each_default():
    text = render_model("x:Y", describe_model(_Sub))

    for name, info in _Sub.model_fields.items():
        if info.is_required():
            assert (_line(text, name) or "").endswith("required"), (name, text)
    note_default = _Sub.model_fields["note"].default
    assert (_line(text, "note") or "").endswith(f"default {note_default!r}"), text
    assert (_line(text, "paths") or "").endswith("default list()"), text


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


# (g) unresolvable annotations, presence labels and import refusals ---------

_UNRESOLVABLE = (
    "from __future__ import annotations\n"
    "import dataclasses\n"
    "from typing import TYPE_CHECKING, NotRequired, TypedDict\n"
    "if TYPE_CHECKING:\n"
    "    from decimal import Decimal\n"
    "class Td(TypedDict):\n"
    "    amount: Decimal\n"
    "    maybe: NotRequired[str]\n"
    "@dataclasses.dataclass\n"
    "class Dc:\n"
    "    amount: Decimal\n"
    "    count: int = 0\n"
)


@pytest.mark.defect("review:14067:f26f46ec4af8")
def test_unresolvable_typeddict_annotation_is_described_and_says_status_is_unverified(
    tmp_path, monkeypatch
):
    module = _unique_module(tmp_path, monkeypatch, _UNRESOLVABLE)

    text = render_model("m:Td", describe_model(resolve_target(f"{module}:Td")))

    header = text.splitlines()[0]
    assert "unresolvable" in header and "Decimal" in header, header
    assert "__required_keys__" in header, header
    assert "Decimal" in (_line(text, "amount") or ""), text


@pytest.mark.defect("review:14067:f26f46ec4af8")
def test_unresolvable_dataclass_annotation_shows_raw_text_and_says_so(tmp_path, monkeypatch):
    module = _unique_module(tmp_path, monkeypatch, _UNRESOLVABLE)

    text = render_model("m:Dc", describe_model(resolve_target(f"{module}:Dc")))

    assert "unresolvable" in text.splitlines()[0], text
    assert "Decimal" in (_line(text, "amount") or ""), text
    assert (_line(text, "count") or "").endswith("default 0"), text


def test_resolvable_model_carries_no_fallback_note():
    assert describe_model(_Frozen).note is None
    assert describe_model(_Mixed).note is None


@pytest.mark.parametrize(
    ("presence", "default_text"),
    ((Presence.REQUIRED, "1"), (Presence.DEFAULT, None), (Presence.MAY_BE_ABSENT, "1")),
)
def test_model_field_refuses_a_default_text_that_disagrees_with_presence(presence, default_text):
    with pytest.raises(ValueError, match="'x'"):
        ModelField("x", "int", presence, default_text)


def test_an_import_error_inside_the_target_module_is_a_refusal(tmp_path, monkeypatch, capsys):
    module = _unique_module(tmp_path, monkeypatch, "from json import NoSuchName_14067\n")

    assert describe_shape.main(["model", f"{module}:X"]) == EXIT_UNANSWERED

    captured = capsys.readouterr()
    assert captured.out == ""
    assert module in captured.err and "NoSuchName_14067" in captured.err


def test_quoted_typeddict_annotation_without_postponed_annotations_shows_its_text(
    tmp_path, monkeypatch
):
    # A class-syntax TypedDict turns a quoted annotation into a ForwardRef object,
    # whose repr is not annotation text.
    body = (
        "from typing import TypedDict\n"
        "class Tq(TypedDict):\n"
        "    amount: 'Decimal'\n"
        "    refs: list['Decimal']\n"
    )
    module = _unique_module(tmp_path, monkeypatch, body)

    text = render_model("m:Tq", describe_model(resolve_target(f"{module}:Tq")))

    assert "ForwardRef" not in text, text
    assert "Decimal" in (_line(text, "amount") or ""), text


@pytest.mark.skipif(sys.version_info < (3, 14), reason="PEP 649 deferred annotations are 3.14+")
@pytest.mark.parametrize("target", ("Td", "Dc"))
def test_unresolvable_deferred_annotation_falls_back_without_re_raising(
    target, tmp_path, monkeypatch
):
    # No `from __future__ import annotations`: under PEP 649 reading the
    # annotations in the default format evaluates them again and re-raises.
    body = (
        "import dataclasses\n"
        "from typing import TYPE_CHECKING, TypedDict\n"
        "if TYPE_CHECKING:\n"
        "    from decimal import Decimal\n"
        "class Td(TypedDict):\n"
        "    amount: Decimal\n"
        "@dataclasses.dataclass\n"
        "class Dc:\n"
        "    amount: Decimal\n"
    )
    module = _unique_module(tmp_path, monkeypatch, body)

    text = render_model(f"m:{target}", describe_model(resolve_target(f"{module}:{target}")))

    assert "unresolvable" in text.splitlines()[0], text
    assert "Decimal" in (_line(text, "amount") or ""), text


def test_an_unannotated_namedtuple_field_says_so_rather_than_naming_a_type():
    import collections

    point = collections.namedtuple("point", "x y")

    text = render_model("m:point", describe_model(point))

    for name in point._fields:
        assert "(unannotated)" in (_line(text, name) or ""), text
    assert "object" not in text, text


@dataclasses.dataclass
class _WithNonInit:
    given: int
    derived: int = dataclasses.field(init=False)
    cached: int = dataclasses.field(init=False, default=5)


def test_a_dataclass_field_outside_init_is_not_called_required():
    text = render_model("m:W", describe_model(_WithNonInit))

    assert (_line(text, "given") or "").endswith("required"), text
    for name in ("derived", "cached"):
        line = _line(text, name) or ""
        assert "not an __init__ parameter" in line, text
        assert "required" not in line, text
    assert (_line(text, "cached") or "").endswith("default 5"), text


# ===========================================================================
# data half
# ===========================================================================


def _write_jsonl(path, records):
    path.write_text("".join(json.dumps(record) + "\n" for record in records), encoding="utf-8")
    return path


def _run_data(capsys, *args):
    code = describe_shape.main(["data", *map(str, args)])
    captured = capsys.readouterr()
    return code, captured.out, captured.err


# (a) loading ----------------------------------------------------------------


def test_one_json_object_loads_as_one_json_document(tmp_path):
    path = tmp_path / "doc.json"
    path.write_text(json.dumps({"a": {"b": 1}}, indent=2), encoding="utf-8")

    documents = load_documents(path, name=str(path))

    assert documents.form == "json"
    assert documents.values == ({"a": {"b": 1}},)


def test_json_lines_with_a_blank_line_load_as_jsonl_records(tmp_path):
    path = tmp_path / "recs.jsonl"
    path.write_text('{"a": 1}\n\n{"a": 2}\n{"a": 3}\n', encoding="utf-8")

    documents = load_documents(path, name=str(path))

    assert documents.form == "jsonl"
    assert len(documents.values) == 3


def test_a_bad_jsonl_line_is_refused_naming_the_file_and_line(tmp_path):
    path = tmp_path / "bad.jsonl"
    path.write_text('{"a": 1}\nnot json\n{"a": 3}\n', encoding="utf-8")

    with pytest.raises(ShapeUnanswerable) as excinfo:
        load_documents(path, name=str(path))

    message = str(excinfo.value)
    assert str(path) in message
    assert "line 2" in message


def test_an_empty_file_is_refused_as_holding_no_json_document(tmp_path):
    path = tmp_path / "empty.json"
    path.write_text("  \n", encoding="utf-8")

    with pytest.raises(ShapeUnanswerable) as excinfo:
        load_documents(path, name=str(path))

    assert "no JSON document" in str(excinfo.value)


def test_a_missing_path_is_refused_naming_it(tmp_path):
    path = tmp_path / "absent.jsonl"

    with pytest.raises(ShapeUnanswerable) as excinfo:
        load_documents(path, name=str(path))

    assert str(path) in str(excinfo.value)


def test_dash_reads_stdin(monkeypatch, capsys):
    monkeypatch.setattr(sys, "stdin", io.StringIO('{"a": 1}\n{"a": 2}\n'))

    code, out, _ = _run_data(capsys, "-")

    assert code == EXIT_OK
    assert "JSONL" in out.splitlines()[0]


class _UnreadableStream(io.StringIO):
    def read(self, size=-1):
        raise UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid start byte")


def test_an_undecodable_stdin_is_a_refusal_not_a_traceback(monkeypatch, capsys):
    monkeypatch.setattr(sys, "stdin", _UnreadableStream())

    code, out, err = _run_data(capsys, "-")

    assert code == EXIT_UNANSWERED
    assert out == ""
    assert "<stdin>" in err


def test_a_document_whose_root_is_a_list_reports_item_paths(tmp_path, capsys):
    path = tmp_path / "rows.json"
    path.write_text(json.dumps([{"a": 1}, {"a": 2, "b": "x"}]), encoding="utf-8")

    code, out, _ = _run_data(capsys, path)

    assert code == EXIT_OK
    assert "list 1" in (_line(out, ".") or ""), out
    assert "dict 2" in (_line(out, ".[]") or ""), out
    assert "present 1/2" in (_line(out, ".[].b") or ""), out

    code, out, _ = _run_data(capsys, path, "--path", ".[].a")
    assert code == EXIT_OK
    assert "present 2/2" in (_line(out, ".[].a") or ""), out


# (b) sighting 3: the type a value arrives as ---------------------------------


def test_a_nested_object_is_reported_as_dict_not_str(tmp_path, capsys):
    path = _write_jsonl(
        tmp_path / "transcript.jsonl",
        [
            {"type": "api-request-blob", "message": {"role": "user"}},
            {"type": "assistant", "message": {"role": "assistant"}},
        ],
    )

    code, out, _ = _run_data(capsys, path)

    assert code == EXIT_OK
    line = _line(out, ".message")
    assert line is not None, out
    assert "dict 2" in line
    assert "str" not in line.split()


# (c) sighting 2: how often a key is present ----------------------------------


def test_key_presence_is_counted_against_parent_dicts(tmp_path, capsys):
    path = _write_jsonl(
        tmp_path / "rows.jsonl",
        [
            {"type": "a", "merge_retry_pending": {"resolved_at": None}},
            {"type": "b"},
            {"type": "c"},
        ],
    )

    code, out, _ = _run_data(capsys, path, "--depth", "2")

    assert code == EXIT_OK
    assert "present 1/3" in (_line(out, ".merge_retry_pending") or ""), out
    assert "present 3/3" in (_line(out, ".type") or ""), out
    resolved = _line(out, ".merge_retry_pending.resolved_at")
    assert resolved is not None, out
    assert "None 1" in resolved


# (d) mixed and list types -----------------------------------------------------


def test_a_key_with_mixed_types_reports_each_with_its_count(tmp_path, capsys):
    path = _write_jsonl(tmp_path / "mixed.jsonl", [{"v": "x"}, {"v": None}, {"v": "y"}])

    _, out, _ = _run_data(capsys, path)

    line = _line(out, ".v") or ""
    assert "str 2" in line, out
    assert "None 1" in line, out


def test_list_items_get_an_item_path_with_presence_against_item_dicts(tmp_path, capsys):
    path = tmp_path / "doc.json"
    path.write_text(json.dumps({"steps": [{"a": 1}, {"a": 2, "b": "x"}]}), encoding="utf-8")

    _, out, _ = _run_data(capsys, path, "--depth", "2")

    assert "list 1" in (_line(out, ".steps") or ""), out
    assert "dict 2" in (_line(out, ".steps[]") or ""), out
    assert "present 2/2" in (_line(out, ".steps[].a") or ""), out
    assert "present 1/2" in (_line(out, ".steps[].b") or ""), out


def test_infer_shape_counts_types_in_first_seen_order():
    root = infer_shape([{"a": 1}, {"a": "x"}, {"a": 2}])

    assert root.types == (("dict", 3),)
    keys = dict(root.keys)
    assert keys["a"].types == (("int", 2), ("str", 1))
    assert keys["a"].present == 3


# (e) path notation ------------------------------------------------------------


def test_render_path_notation():
    key, items = describe_shape.Key, describe_shape.Items
    assert render_path(()) == "."
    assert render_path((key("key"),)) == ".key"
    assert render_path((key("a b"),)) == '."a b"'
    assert render_path((key("steps"), items())) == ".steps[]"


@pytest.mark.parametrize("text", (".", ".message.content[]", '."a b"[].x', ".[]", ".[].a"))
def test_parse_path_is_the_inverse_of_render_path(text):
    assert render_path(parse_path(text)) == text


@pytest.mark.parametrize("text", ("message", ".a[", ".a..b"))
def test_malformed_paths_are_refused_naming_the_text(text):
    with pytest.raises(ShapeUnanswerable) as excinfo:
        parse_path(text)

    assert repr(text) in str(excinfo.value)


# (f) depth and focus ----------------------------------------------------------


def test_default_depth_elides_nested_keys_naming_the_expanding_path(tmp_path, capsys):
    path = _write_jsonl(
        tmp_path / "t.jsonl",
        [{"type": "x", "message": {"role": "user", "content": {"text": "hi"}}}],
    )

    code, out, _ = _run_data(capsys, path)

    assert code == EXIT_OK
    assert _line(out, ".message.role") is None, out
    line = _line(out, ".message") or ""
    assert "+3 deeper paths" in line, out
    assert "--path .message" in line, out


def test_item_steps_do_not_consume_depth(tmp_path, capsys):
    path = tmp_path / "doc.json"
    path.write_text(json.dumps({"steps": [{"a": 1}]}), encoding="utf-8")

    _, out, _ = _run_data(capsys, path)

    line = _line(out, ".steps[]")
    assert line is not None, out
    assert "--path '.steps[]'" in line, out
    assert _line(out, ".steps[].a") is None, out


def test_focus_prints_only_that_subtree_with_absolute_paths(tmp_path, capsys):
    path = _write_jsonl(
        tmp_path / "t.jsonl",
        [{"type": "x", "message": {"role": "user", "content": {"text": "hi"}}}],
    )

    code, out, _ = _run_data(capsys, path, "--path", ".message")

    assert code == EXIT_OK
    assert _line(out, ".type") is None, out
    assert _line(out, ".message") is not None, out
    assert _line(out, ".message.role") is not None, out
    assert _line(out, ".message.content.text") is None, out


def test_focus_on_an_absent_path_is_refused_naming_the_parents_keys(tmp_path, capsys):
    path = _write_jsonl(tmp_path / "t.jsonl", [{"type": "x", "message": {"role": "u"}}])

    code, out, err = _run_data(capsys, path, "--path", ".nope")

    assert code == EXIT_UNANSWERED
    assert out == ""
    assert ".nope" in err
    assert "type" in err and "message" in err


def test_the_elision_note_path_survives_a_shell_paste(tmp_path, capsys):
    path = tmp_path / "doc.json"
    path.write_text(json.dumps({"content-type": {"a": {"b": 1}}}), encoding="utf-8")

    _, out, _ = _run_data(capsys, path)
    note = next(line for line in out.splitlines() if "--path" in line)
    argument = shlex.split(note.split("--path ", 1)[1].removesuffix(" to expand)"))

    code, _, err = _run_data(capsys, path, "--path", *argument)
    assert code == EXIT_OK, err


def test_a_depth_below_one_is_a_usage_error(tmp_path):
    path = _write_jsonl(tmp_path / "t.jsonl", [{"a": 1}])

    with pytest.raises(SystemExit) as excinfo:
        describe_shape.main(["data", str(path), "--depth", "0"])

    assert excinfo.value.code == 2


def test_unreadable_data_exits_unanswered_on_stderr(tmp_path, capsys):
    code, out, err = _run_data(capsys, tmp_path / "absent.jsonl")

    assert code == EXIT_UNANSWERED
    assert out == ""
    assert "absent.jsonl" in err


# (g) header -------------------------------------------------------------------


def test_header_names_the_source_and_form(tmp_path, capsys):
    jsonl = _write_jsonl(tmp_path / "t.jsonl", [{"a": 1}, {"a": 2}])
    doc = tmp_path / "d.json"
    doc.write_text('{"a": 1}', encoding="utf-8")

    _, out, _ = _run_data(capsys, jsonl)
    header = out.splitlines()[0]
    assert str(jsonl) in header and "2 JSONL records" in header

    _, out, _ = _run_data(capsys, doc)
    header = out.splitlines()[0]
    assert str(doc) in header and "one JSON document" in header


def test_render_shape_matches_main_output(tmp_path, capsys):
    path = _write_jsonl(tmp_path / "t.jsonl", [{"a": {"b": 1}}])
    documents = load_documents(path, name=str(path))

    text = render_shape(documents, infer_shape(documents.values), focus=(), depth=1)

    _, out, _ = _run_data(capsys, path)
    assert text == out.rstrip("\n")
