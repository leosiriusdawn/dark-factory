"""Backend resolution and wrap dispatch in shared.sandbox.backends.

The probes are faked by patching the PUBLIC availability names at their home
modules, the same seam every consumer resolves through.
"""

from __future__ import annotations

import logging
import re
from typing import get_args

import pytest

from shared.sandbox import bwrap, landlock
from shared.sandbox.backends import (
    Backend,
    build_wrapped_command,
    parse_sandbox_backend,
    resolve_available_backend,
)

_COLUMNS = ((False, False), (False, True), (True, False), (True, True))

#: preferred -> resolved backend per (landlock_ok, bwrap_ok) column FF/FT/TF/TT.
_EXPECTED = {
    'none': ('none', 'none', 'none', 'none'),
    'auto': ('none', 'bwrap', 'landlock', 'landlock'),
    'landlock': ('none', 'none', 'landlock', 'landlock'),
    'bwrap': ('none', 'bwrap', 'none', 'bwrap'),
}

_TABLE = [
    pytest.param(preferred, landlock_ok, bwrap_ok, expected[column], id=f'{preferred}-{landlock_ok:d}{bwrap_ok:d}')
    for preferred, expected in _EXPECTED.items()
    for column, (landlock_ok, bwrap_ok) in enumerate(_COLUMNS)
]


def _fake_probes(monkeypatch: pytest.MonkeyPatch, *, landlock_ok: bool, bwrap_ok: bool) -> None:
    monkeypatch.setattr(landlock, 'is_landlock_available', lambda: landlock_ok)
    monkeypatch.setattr(bwrap, 'is_bwrap_available', lambda: bwrap_ok)


def _forbidden_probe() -> bool:
    raise AssertionError('an availability probe ran')


@pytest.mark.parametrize(('preferred', 'landlock_ok', 'bwrap_ok', 'expected'), _TABLE)
def test_resolution_table(monkeypatch, preferred, landlock_ok, bwrap_ok, expected):
    _fake_probes(monkeypatch, landlock_ok=landlock_ok, bwrap_ok=bwrap_ok)

    assert resolve_available_backend(preferred) == expected


def test_none_runs_no_probe(monkeypatch):
    monkeypatch.setattr(landlock, 'is_landlock_available', _forbidden_probe)
    monkeypatch.setattr(bwrap, 'is_bwrap_available', _forbidden_probe)

    assert resolve_available_backend('none') == 'none'


@pytest.mark.parametrize('preferred', ['landlock', 'bwrap'])
def test_unavailable_explicit_backend_warns_naming_it(monkeypatch, caplog, preferred):
    _fake_probes(monkeypatch, landlock_ok=False, bwrap_ok=False)

    with caplog.at_level(logging.WARNING, logger='shared.sandbox.backends'):
        assert resolve_available_backend(preferred) == 'none'

    warnings = [
        r for r in caplog.records
        if r.name == 'shared.sandbox.backends' and r.levelno == logging.WARNING
    ]
    assert warnings, caplog.text
    assert any(preferred in r.getMessage() for r in warnings), caplog.text


@pytest.mark.parametrize('value', get_args(Backend))
def test_parse_sandbox_backend_accepts_every_vocabulary_member(value):
    assert parse_sandbox_backend(value) == value


@pytest.mark.parametrize('value', ['docker', ''])
def test_parse_sandbox_backend_rejects_an_unknown_str_naming_it(value):
    with pytest.raises(ValueError, match=re.escape(repr(value))):
        parse_sandbox_backend(value)


@pytest.mark.parametrize(('value', 'type_name'), [(42, 'int'), (None, 'NoneType')])
def test_parse_sandbox_backend_rejects_a_non_str_naming_its_type(value, type_name):
    with pytest.raises(TypeError, match=type_name):
        parse_sandbox_backend(value)


class _RecordingBuilder:
    def __init__(self, result: list[str]) -> None:
        self.result = result
        self.calls: list[tuple[tuple, dict]] = []

    def __call__(self, *args, **kwargs) -> list[str]:
        self.calls.append((args, kwargs))
        return self.result


@pytest.mark.parametrize(
    ('backend', 'home', 'builder_name'),
    [
        ('landlock', landlock, 'build_landlock_command'),
        ('bwrap', bwrap, 'build_bwrap_command'),
    ],
)
def test_build_wrapped_command_dispatches_to_the_backend_builder(
    monkeypatch, tmp_path, backend, home, builder_name,
):
    builder = _RecordingBuilder([f'{backend}-wrapped'])
    monkeypatch.setattr(home, builder_name, builder)
    cmd = ['claude', '--print']

    wrapped = build_wrapped_command(
        backend, cmd, tmp_path, ('mod_a', 'mod_b'), writable_extras=('/x/extra',),
    )

    assert wrapped == [f'{backend}-wrapped']
    assert builder.calls == [
        ((cmd, tmp_path, ['mod_a', 'mod_b']), {'writable_extras': ['/x/extra']}),
    ]


def test_build_wrapped_command_forwards_empty_extras_by_default(monkeypatch, tmp_path):
    builder = _RecordingBuilder(['wrapped'])
    monkeypatch.setattr(landlock, 'build_landlock_command', builder)

    build_wrapped_command('landlock', ['claude'], tmp_path, [])

    assert builder.calls == [((['claude'], tmp_path, []), {'writable_extras': []})]
