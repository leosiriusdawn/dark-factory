"""Tests for shared.escalation_endpoint — a project root's escalation MCP URL.

The reader takes ``<root>/dark-factory-orchestrator.yaml``, the canonical
top-level orchestrator config name, and no other file. A missing file or a
config with no ``escalation.port`` yields None quietly. Malformed input (an
unparseable file, a non-mapping document or ``escalation:`` value, a
wrong-typed ``host``/``port`` leaf) yields None with a WARNING naming the
file, never an exception and never a silently malformed URL.

Moved from dashboard/tests/test_config.py by task 3124, which made this
module the one home of the reader (dashboard, fused-memory's refile preview
and the alarm scripts all call it).
"""

from __future__ import annotations

import logging

import pytest
import yaml

from shared.escalation_endpoint import ORCHESTRATOR_CONFIG_NAME, escalation_url_for_root

pytestmark = pytest.mark.whole_tree_guard

_LOGGER_NAME = 'shared.escalation_endpoint'
_CONFIG = ORCHESTRATOR_CONFIG_NAME


def _write_yaml(path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(data))


def _write_raw(path, text: str) -> None:
    """Write literal (possibly malformed) YAML text."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def _records(caplog):
    return [r for r in caplog.records if r.name == _LOGGER_NAME]


class TestUrlFromConfig:
    def test_port_only_defaults_host_to_loopback(self, tmp_path, caplog):
        root = tmp_path / 'proj'
        _write_yaml(root / _CONFIG, {'escalation': {'port': 9101}})

        with caplog.at_level(logging.WARNING, logger=_LOGGER_NAME):
            url = escalation_url_for_root(root)

        assert url == 'http://127.0.0.1:9101/mcp'
        assert _records(caplog) == []

    def test_explicit_host_is_used(self, tmp_path):
        root = tmp_path / 'proj'
        _write_yaml(root / _CONFIG, {'escalation': {'host': 'esc.local', 'port': '9200'}})

        assert escalation_url_for_root(root) == 'http://esc.local:9200/mcp'

    @pytest.mark.parametrize(
        'legacy_rel_path',
        ['orchestrator.yaml', 'orchestrator-config.yaml', 'orchestrator/config.yaml'],
    )
    def test_legacy_spelling_is_never_read(self, tmp_path, legacy_rel_path):
        root = tmp_path / 'proj'
        _write_yaml(root / legacy_rel_path, {'escalation': {'port': 9202}})

        assert escalation_url_for_root(root) is None


class TestQuietNone:
    """Absent configuration is not malformed: None, and no warning."""

    def test_missing_file(self, tmp_path, caplog):
        root = tmp_path / 'proj'
        root.mkdir()

        with caplog.at_level(logging.WARNING, logger=_LOGGER_NAME):
            assert escalation_url_for_root(root) is None
        assert _records(caplog) == []

    def test_missing_port(self, tmp_path, caplog):
        root = tmp_path / 'proj'
        _write_yaml(root / _CONFIG, {'escalation': {'host': '127.0.0.1'}})

        with caplog.at_level(logging.WARNING, logger=_LOGGER_NAME):
            assert escalation_url_for_root(root) is None
        assert _records(caplog) == []

    def test_empty_file(self, tmp_path, caplog):
        root = tmp_path / 'proj'
        _write_raw(root / _CONFIG, '')

        with caplog.at_level(logging.WARNING, logger=_LOGGER_NAME):
            assert escalation_url_for_root(root) is None
        assert _records(caplog) == []


class TestMalformedWarnsAndReturnsNone:
    def test_unparseable_yaml(self, tmp_path, caplog):
        root = tmp_path / 'proj'
        path = root / _CONFIG
        _write_raw(path, 'escalation: [unclosed')

        with caplog.at_level(logging.WARNING, logger=_LOGGER_NAME):
            assert escalation_url_for_root(root) is None

        records = _records(caplog)
        assert len(records) == 1
        assert records[0].levelno == logging.WARNING
        assert 'Failed to read' in records[0].getMessage()
        assert str(path) in records[0].getMessage()

    @pytest.mark.parametrize(
        ('raw_body', 'type_name'),
        [
            ('escalation: not-a-dict', 'str'),
            ('escalation: 5', 'int'),
            ('escalation: true', 'bool'),
            ('escalation: [a, b]', 'list'),
            ('escalation: []', 'list'),
        ],
        ids=['str', 'int', 'bool', 'nonempty-list', 'empty-list'],
    )
    def test_non_mapping_escalation(self, tmp_path, caplog, raw_body, type_name):
        """Truthy and falsy wrong-typed ``escalation:`` values alike warn, naming the file."""
        root = tmp_path / 'proj'
        path = root / _CONFIG
        _write_raw(path, raw_body)

        with caplog.at_level(logging.WARNING, logger=_LOGGER_NAME):
            assert escalation_url_for_root(root) is None

        messages = [r.getMessage() for r in _records(caplog)]
        assert len(messages) == 1
        assert 'not a mapping' in messages[0]
        assert str(path) in messages[0]
        assert type_name in messages[0]

    @pytest.mark.parametrize(
        ('raw_body', 'type_name'),
        [
            ('just-a-string', 'str'),
            ('- a\n- b', 'list'),
            ('[]', 'list'),
        ],
        ids=['scalar-root', 'list-root', 'empty-list-root'],
    )
    def test_non_mapping_document(self, tmp_path, caplog, raw_body, type_name):
        """A falsy ``[]`` document is malformed too; only an empty file is an absent mapping."""
        root = tmp_path / 'proj'
        path = root / _CONFIG
        _write_raw(path, raw_body)

        with caplog.at_level(logging.WARNING, logger=_LOGGER_NAME):
            assert escalation_url_for_root(root) is None

        messages = [r.getMessage() for r in _records(caplog)]
        assert len(messages) == 1
        assert 'not a mapping' in messages[0]
        assert str(path) in messages[0]
        assert type_name in messages[0]

    @pytest.mark.parametrize(
        ('escalation_value', 'field_name', 'type_name'),
        [
            ({'host': ['a'], 'port': 9101}, 'escalation.host', 'list'),
            ({'host': '127.0.0.1', 'port': [9101]}, 'escalation.port', 'list'),
        ],
        ids=['bad-host-type', 'bad-port-type'],
    )
    def test_wrong_typed_leaf(self, tmp_path, caplog, escalation_value, field_name, type_name):
        """A wrong-typed leaf never formats into a bogus URL such as ``http://['a']:9101/mcp``."""
        root = tmp_path / 'proj'
        path = root / _CONFIG
        _write_yaml(path, {'escalation': escalation_value})

        with caplog.at_level(logging.WARNING, logger=_LOGGER_NAME):
            assert escalation_url_for_root(root) is None

        messages = [r.getMessage() for r in _records(caplog)]
        assert len(messages) == 1
        assert field_name in messages[0]
        assert str(path) in messages[0]
        assert type_name in messages[0]
