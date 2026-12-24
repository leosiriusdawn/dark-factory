"""Codex login test doubles, shared by the codex login, dispatch, shadow-gate and run-end tests.

The auth.json shapes follow what codex-cli 0.177.4 writes into
$CODEX_HOME/auth.json (key names measured on this host 2026-12-18, values
here are fake). Each builder writes a fresh file, so no test can mutate
another's copy. Beside them: codex's API-key variable names, a counting login
probe, and the codex candidate the shadow tests drive.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from orchestrator.evals.configs import EvalConfig, codex_pi_candidates

FAKE_REFRESH_TOKEN = 'fake-refresh-' + 'r' * 35

# Spelled out rather than imported, so a test does not trust the constant it checks
# (agents/codex_login.py::CODEX_CREDENTIAL_VARS).
CODEX_CREDENTIAL_NAMES = ('OPENAI_API_KEY', 'CODEX_API_KEY', 'CODEX_ACCESS_TOKEN')


class CountingLoginProbe:
    """A ChatGPT-login probe that answers *present* and counts its reads."""

    def __init__(self, *, present: bool) -> None:
        self.present = present
        self.reads = 0

    def __call__(self) -> bool:
        self.reads += 1
        return self.present


def codex_sol_candidate() -> EvalConfig:
    """The ``codex-gpt6.2-sol`` candidate, the codex arm the shadow tests drive."""
    [sol] = [config for config in codex_pi_candidates() if config.name == 'codex-gpt6.2-sol']
    return sol


def _write_auth(codex_home: Path, document: object) -> Path:
    codex_home.mkdir(parents=True, exist_ok=True)
    auth = codex_home / 'auth.json'
    auth.write_text(json.dumps(document))
    return auth


def write_chatgpt_login(codex_home: Path, *, refresh_token: object = FAKE_REFRESH_TOKEN) -> Path:
    """A ChatGPT-mode login (what `codex login` writes) in *codex_home*; returns the auth.json path."""
    return _write_auth(codex_home, {
        'auth_mode': 'chatgpt',
        'OPENAI_API_KEY': None,
        'tokens': {
            'access_token': 'fake-access-' + 'a' * 36,
            'account_id': 'fake-account',
            'id_token': 'fake-id-' + 'i' * 40,
            'refresh_token': refresh_token,
        },
        'last_refresh': '2026-12-18T00:00:00Z',
    })


def write_symlinked_chatgpt_login(codex_home: Path) -> Path:
    """A ChatGPT login in the symlinked layout: auth.json is a relative link to auth/auth.json.

    That is the layout a sandboxed codex can commit a refresh in
    (plans/os-sandbox-codex-home-writer-audit.md §Auth layout). Returns the symlink.
    """
    write_chatgpt_login(codex_home / 'auth')
    link = codex_home / 'auth.json'
    link.symlink_to(Path('auth') / 'auth.json')
    return link


def write_codex_home(root: Path) -> Path:
    """A codex home in the symlinked ChatGPT layout with an installation_id: what a sandboxed codex dispatch is granted."""
    write_symlinked_chatgpt_login(root)
    (root / 'installation_id').write_text('fake-installation-id\n')
    return root


def exported_codex_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """``write_codex_home`` at *tmp_path*/codex-home, exported as CODEX_HOME for the test's duration."""
    root = write_codex_home(tmp_path / 'codex-home')
    monkeypatch.setenv('CODEX_HOME', str(root))
    return root


def write_api_key_login(codex_home: Path, key: str) -> Path:
    """An API-key-mode login (what `codex login --with-api-key` writes) in *codex_home*."""
    return _write_auth(codex_home, {'auth_mode': 'apikey', 'OPENAI_API_KEY': key})


def write_auth_document(codex_home: Path, document: object) -> Path:
    """An auth.json holding exactly *document*, for the shapes codex never writes."""
    return _write_auth(codex_home, document)
