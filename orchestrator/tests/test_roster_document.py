"""Strict reading of a private roster file (orchestrator/roster_document.py)."""

from __future__ import annotations

import os
from pathlib import Path

import pytest
from pydantic import BaseModel, ValidationError

from orchestrator.roster_document import RosterDocumentError, read_roster_document, validation_text

_SENTINEL = 'sentinel-value'


def _file(tmp_path: Path, text: str) -> Path:
    path = tmp_path / 'roster.yaml'
    path.write_text(text)
    return path


def test_a_valid_file_is_its_mapping(tmp_path: Path):
    assert read_roster_document(_file(tmp_path, 'hosts:\n  box: {slots: 2}\n')) == {'hosts': {'box': {'slots': 2}}}


def test_no_file_is_none(tmp_path: Path):
    assert read_roster_document(tmp_path / 'absent.yaml') is None


@pytest.mark.parametrize(('text', 'reason'), [
    ('hosts: [\n', 'not valid YAML'),
    (f'hosts: {_SENTINEL}\nhosts: {{}}\n', 'duplicate key'),
    (f'hosts:\n  box: {{slots: 1, slots: {_SENTINEL}}}\n', 'duplicate key'),
    ('', 'is empty'),
    ('# only a comment\n', 'is empty'),
    ('- box\n', 'must be a mapping'),
])
def test_an_unusable_file_is_refused_by_name_without_quoting_it(tmp_path: Path, text: str, reason: str):
    path = _file(tmp_path, text)

    with pytest.raises(RosterDocumentError, match=reason) as excinfo:
        read_roster_document(path)

    assert str(path) in str(excinfo.value)
    assert _SENTINEL not in str(excinfo.value)


def test_a_directory_at_the_path_is_refused(tmp_path: Path):
    with pytest.raises(RosterDocumentError, match='cannot read') as excinfo:
        read_roster_document(tmp_path)
    assert str(tmp_path) in str(excinfo.value)


@pytest.mark.skipif(os.geteuid() == 0, reason='root reads any file')
def test_an_unreadable_file_is_refused(tmp_path: Path):
    path = _file(tmp_path, 'hosts: {}\n')
    path.chmod(0)
    with pytest.raises(RosterDocumentError, match='cannot read'):
        read_roster_document(path)


def test_a_file_that_is_not_text_is_refused(tmp_path: Path):
    path = tmp_path / 'roster.yaml'
    path.write_bytes(b'hosts: \xff\xfe\n')
    with pytest.raises(RosterDocumentError, match='cannot read'):
        read_roster_document(path)


def test_a_key_overriding_a_merged_one_is_not_repeated(tmp_path: Path):
    path = _file(tmp_path, 'base: &base {slots: 1, enabled: true}\nbox:\n  <<: *base\n  slots: 2\n')

    document = read_roster_document(path)

    assert document is not None
    assert document['box'] == {'slots': 2, 'enabled': True}


def test_validation_text_names_every_field_and_no_value():
    class Host(BaseModel):
        slots: int
        root: Path

    class Hosts(BaseModel):
        hosts: dict[str, Host]

    with pytest.raises(ValidationError) as excinfo:
        Hosts.model_validate({'hosts': {'box': {'slots': _SENTINEL, 'root': [_SENTINEL]}}})

    text = validation_text(excinfo.value)
    first, second = text.split('; ')
    assert first.startswith('hosts.box.slots: ')
    assert second.startswith('hosts.box.root: ')
    assert _SENTINEL not in text
