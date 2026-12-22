"""Tests for scripts/_plan_scope.py — the decoders and event lens that read a
task's declared file scope, shared by the wiped-metadata audit, the tagger
debris census and the repair.

Pure functions over in-memory values: nothing here touches a database, a file
or a process.
"""
from __future__ import annotations

import pytest
from _plan_scope import (
    EVENT_PLAN_SOURCES,
    FIDELITY_FILE_LEVEL,
    FIDELITY_LOCK_LEVEL,
    coerce_file_list,
    decode_files,
)


def test_coerce_file_list_returns_the_paths_as_a_tuple_in_order():
    assert coerce_file_list(["b.py", "a.py", "c/d.py"]) == ("b.py", "a.py", "c/d.py")


@pytest.mark.parametrize("value", [None, "a.py", {"a": 1}, 7])
def test_coerce_file_list_turns_a_non_list_into_empty(value):
    assert coerce_file_list(value) == ()


def test_coerce_file_list_drops_empty_and_non_str_entries_but_keeps_whitespace():
    """A whitespace-only entry is a truthy str and is KEPT: the repair's
    writable_plan_files relies on exactly this boundary."""
    assert coerce_file_list(["a.py", "", None, 7, "  ", "b.py"]) == ("a.py", "  ", "b.py")


@pytest.mark.parametrize(
    "raw",
    [None, "", b"", 7, "{not json", "[1, 2]", "null", "3"],
)
def test_decode_files_degrades_to_empty_on_unusable_input(raw):
    assert decode_files(raw) == ()


def test_decode_files_reads_the_default_files_key():
    assert decode_files('{"files": ["a.py", "b.py"]}') == ("a.py", "b.py")


def test_decode_files_reads_an_explicit_key():
    assert decode_files('{"plan_files": ["a.py"]}', "plan_files") == ("a.py",)


def test_decode_files_decodes_bytes():
    assert decode_files(b'{"files": ["a.py"]}') == ("a.py",)


def test_decode_files_gives_empty_for_a_wrong_typed_value_under_the_key():
    assert decode_files('{"files": "a.py"}') == ()


def test_fidelity_labels_are_the_literals_the_reports_emit():
    """These strings reach the audit's JSON and the repair's provenance."""
    assert FIDELITY_FILE_LEVEL == "file_level"
    assert FIDELITY_LOCK_LEVEL == "lock_level"


def test_event_plan_sources_is_the_two_entry_lens():
    assert EVENT_PLAN_SOURCES == {
        "phase_skipped": ("plan_files", "phase_skipped_event", FIDELITY_FILE_LEVEL),
        "set_to_plan": ("files", "set_to_plan_event", FIDELITY_LOCK_LEVEL),
    }


def test_event_plan_sources_is_read_only():
    """A public table nobody may extend in place. Item assignment on a type
    with no ``__setitem__`` raises TypeError; asserting the absence directly
    keeps the check free of a type-checker suppression, which a literal
    ``table[key] = value`` on a Mapping would need."""
    assert getattr(type(EVENT_PLAN_SOURCES), "__setitem__", None) is None
    assert getattr(type(EVENT_PLAN_SOURCES), "__delitem__", None) is None
