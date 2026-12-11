"""Tests for the identity-holds operator CLI, fused_memory.maintenance.identity_holds."""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from _identity_hold_children import (
    finish,
    fresh_test_namespace,
    holding,
    read_line,
    reap,
    spawn_python,
)

from fused_memory.backends.identity_holds import find_holder, hold_name, scoped_namespace, try_hold
from fused_memory.maintenance.identity_holds import main

pytestmark = [pytest.mark.medium]

_CLI_BODY = '''
import sys
from fused_memory.backends.identity_holds import scoped_namespace
from fused_memory.maintenance.identity_holds import main
with scoped_namespace(sys.argv[1]):
    raise SystemExit(main(sys.argv[2:]))
'''


@pytest.fixture(autouse=True)
def namespace() -> Iterator[str]:
    ns = fresh_test_namespace()
    with scoped_namespace(ns):
        yield ns


def test_hold_refuses_a_held_group_naming_its_holder(
    namespace: str, capsys: pytest.CaptureFixture[str],
) -> None:
    with holding(hold_name(namespace, 'g')) as child:
        assert main(['hold', 'g', '--for', '0', '--wait-seconds', '0']) == 1
    assert f'held by pid {child.pid} (state ' in capsys.readouterr().out


def test_hold_without_for_probes_a_held_group_and_refuses(
    namespace: str, capsys: pytest.CaptureFixture[str],
) -> None:
    with holding(hold_name(namespace, 'g')) as child:
        assert main(['hold', 'g', '--wait-seconds', '0']) == 1
    assert f'held by pid {child.pid}' in capsys.readouterr().out


@pytest.mark.parametrize('seconds', ['inf', '-inf', 'nan', '-1', '1e300', 'soon'])
@pytest.mark.parametrize('option', ['--for', '--wait-seconds'])
def test_hold_rejects_seconds_that_are_not_finite_and_non_negative(
    option: str, seconds: str, capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as exited:
        main(['hold', 'g', option, seconds])
    assert exited.value.code == 2
    assert f'argument {option}: ' in capsys.readouterr().err


def test_status_lists_the_namespace_holds_with_their_holders(
    namespace: str, capsys: pytest.CaptureFixture[str],
) -> None:
    elsewhere = try_hold(hold_name(fresh_test_namespace(), 'g'))
    assert elsewhere is not None
    try:
        with holding(hold_name(namespace, 'g')) as child:
            assert main(['status']) == 0
    finally:
        elsewhere.release()
    out = capsys.readouterr().out
    assert any(hold_name(namespace, 'g') in line and f'pid {child.pid}' in line for line in out.splitlines())
    assert elsewhere.name not in out


def test_status_says_when_the_namespace_holds_nothing(
    namespace: str, capsys: pytest.CaptureFixture[str],
) -> None:
    assert main(['status']) == 0
    [line] = capsys.readouterr().out.splitlines()
    assert 'no identity holds' in line
    assert namespace in line


def test_hold_acquires_a_free_group_and_releases_it(namespace: str) -> None:
    assert main(['hold', 'g', '--for', '0', '--wait-seconds', '0']) == 0
    hold = try_hold(hold_name(namespace, 'g'))
    assert hold is not None
    hold.release()


def test_a_cli_holder_in_a_child_is_found_and_refuses_others(
    namespace: str, capsys: pytest.CaptureFixture[str],
) -> None:
    cli = spawn_python(_CLI_BODY, namespace, 'hold', 'g', '--for', '600')
    try:
        assert read_line(cli).startswith('holding')
        holder = find_holder(hold_name(namespace, 'g'))
        assert holder is not None
        assert holder.pid == cli.pid
        assert main(['hold', 'g', '--wait-seconds', '0', '--for', '0']) == 1
        assert f'held by pid {cli.pid}' in capsys.readouterr().out
    finally:
        finish(cli)


def test_hold_waits_for_the_holder_to_release(namespace: str) -> None:
    with holding(hold_name(namespace, 'g')) as holder:
        cli = spawn_python(_CLI_BODY, namespace, 'hold', 'g', '--for', '0', '--wait-seconds', '600')
        try:
            waiting = read_line(cli)
            assert waiting.startswith('waiting')
            assert f'pid {holder.pid}' in waiting
            finish(holder)
            assert reap(cli) == 0
        finally:
            rest = finish(cli)
    assert 'holding' in rest
