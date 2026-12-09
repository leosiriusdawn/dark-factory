"""apply_logger_levels: the operator's server.log_levels overrides, applied to real stdlib loggers."""

import ast
import logging

import pytest
from _ast_guard import calls_named
from _run_server_ast import run_server_ast

from fused_memory.server.logger_levels import apply_logger_levels

_PREFIX = 'fm_test_logger_levels'
_MODULE_LOGGER = 'fused_memory.server.logger_levels'


def _prefixed_loggers():
    return {
        name: logger
        for name, logger in logging.root.manager.loggerDict.items()
        if name.startswith(_PREFIX) and isinstance(logger, logging.Logger)
    }


@pytest.fixture
def restore_levels():
    """Put the root level and every test-prefixed logger, however a test created it, back on teardown."""
    root = logging.getLogger()
    saved_root_level = root.level
    saved = {name: logger.level for name, logger in _prefixed_loggers().items()}
    yield
    for name, logger in _prefixed_loggers().items():
        logger.setLevel(saved.get(name, logging.NOTSET))
    root.setLevel(saved_root_level)


def _records_from(caplog, name):
    return [record for record in caplog.records if record.name == name]


def test_each_named_logger_gets_its_level(restore_levels):
    apply_logger_levels({f'{_PREFIX}.a': 'DEBUG', f'{_PREFIX}.b': 'ERROR'})

    assert logging.getLogger(f'{_PREFIX}.a').level == logging.DEBUG
    assert logging.getLogger(f'{_PREFIX}.b').level == logging.ERROR


def test_only_the_overridden_logger_gets_louder_while_root_stays_at_info(restore_levels, caplog):
    logging.getLogger().setLevel(logging.INFO)

    apply_logger_levels({f'{_PREFIX}.child': 'DEBUG'})
    logging.getLogger(f'{_PREFIX}.child').debug('child debug line')
    logging.getLogger(f'{_PREFIX}.sibling').debug('sibling debug line')

    assert [r.getMessage() for r in _records_from(caplog, f'{_PREFIX}.child')] == ['child debug line'], (
        'a DEBUG record from an overridden logger must propagate to the root handler '
        'even though root stays at INFO'
    )
    assert _records_from(caplog, f'{_PREFIX}.sibling') == [], (
        'an un-overridden sibling must stay at the root INFO level'
    )


def test_one_info_line_per_override_names_logger_and_level(restore_levels, caplog):
    with caplog.at_level(logging.INFO, logger=_MODULE_LOGGER):
        apply_logger_levels({f'{_PREFIX}.a': 'DEBUG', f'{_PREFIX}.b': 'ERROR'})

    records = _records_from(caplog, _MODULE_LOGGER)
    assert [r.levelno for r in records] == [logging.INFO, logging.INFO]
    messages = [r.getMessage() for r in records]
    assert f'{_PREFIX}.a' in messages[0] and 'DEBUG' in messages[0]
    assert f'{_PREFIX}.b' in messages[1] and 'ERROR' in messages[1]


def test_empty_mapping_creates_no_logger_and_logs_nothing(restore_levels, caplog):
    with caplog.at_level(logging.DEBUG, logger=_MODULE_LOGGER):
        loggers_before = set(logging.root.manager.loggerDict)
        apply_logger_levels({})
        loggers_after = set(logging.root.manager.loggerDict)

    assert loggers_after == loggers_before
    assert _records_from(caplog, _MODULE_LOGGER) == []


def test_run_server_applies_the_configured_levels_before_any_collaborator_starts():
    run_server = run_server_ast()

    calls = calls_named(run_server, 'apply_logger_levels')
    assert len(calls) == 1, 'run_server must call apply_logger_levels exactly once'
    (call,) = calls

    assert not call.keywords and len(call.args) == 1, (
        'run_server must pass apply_logger_levels one positional argument, config.server.log_levels'
    )
    arg = call.args[0]
    assert (
        isinstance(arg, ast.Attribute) and arg.attr == 'log_levels'
        and isinstance(arg.value, ast.Attribute) and arg.value.attr == 'server'
        and isinstance(arg.value.value, ast.Name) and arg.value.value.id == 'config'
    ), 'run_server must pass config.server.log_levels to apply_logger_levels'

    config_builds = calls_named(run_server, 'FusedMemoryConfig')
    assert config_builds, 'run_server is expected to build FusedMemoryConfig()'
    assert call.lineno > config_builds[0].lineno, (
        'run_server must apply the log levels after it builds FusedMemoryConfig()'
    )

    first_await = min(node.lineno for node in ast.walk(run_server) if isinstance(node, ast.Await))
    assert call.lineno < first_await, (
        'run_server must apply the log levels before its first await, '
        'so the overrides are in force before any collaborator opens'
    )
