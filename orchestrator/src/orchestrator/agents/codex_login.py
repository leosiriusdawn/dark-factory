"""Which credentials a codex child may authenticate with, and whether codex's own ChatGPT login is present."""

from __future__ import annotations

import json
from collections.abc import Mapping
from enum import StrEnum
from pathlib import Path

__all__ = [
    'CODEX_CREDENTIAL_VARS',
    'CodexAuth',
    'chatgpt_login_present',
    'codex_child_credentials',
    'codex_home',
]

# codex-cli's auth env vars (0.167.0 binary: "provide an API key through a supported auth env var");
# its ChatGPT login lives in ~/.codex and needs none.
CODEX_CREDENTIAL_VARS = frozenset({'OPENAI_API_KEY', 'CODEX_API_KEY', 'CODEX_ACCESS_TOKEN'})


class CodexAuth(StrEnum):
    """What a codex child may authenticate with."""

    ANY = 'any'
    """The API-key variables or the ~/.codex login, by codex's own precedence."""

    CHATGPT_LOGIN = 'chatgpt_login'
    """The ChatGPT login in codex's home only: the child keeps no API-key variable."""


def codex_child_credentials(auth: CodexAuth) -> frozenset[str]:
    """The credential variables a codex child under *auth* keeps from its parent's env."""
    if auth is CodexAuth.CHATGPT_LOGIN:
        return frozenset()
    return CODEX_CREDENTIAL_VARS


def codex_home(environ: Mapping[str, str]) -> Path:
    """The directory codex reads its login from: a non-empty CODEX_HOME, else ~/.codex."""
    configured = environ.get('CODEX_HOME', '')
    if configured:
        return Path(configured)
    home = environ.get('HOME', '')
    return (Path(home) if home else Path.home()) / '.codex'


def chatgpt_login_present(environ: Mapping[str, str]) -> bool:
    """True when codex's auth.json holds a ChatGPT login (auth_mode 'chatgpt' with a refresh token).

    An API-key login, an absent or unreadable file and any other shape read as
    absent. Nothing from the file is logged, raised or returned.
    """
    try:
        document = json.loads((codex_home(environ) / 'auth.json').read_text(encoding='utf-8'))
    except (OSError, UnicodeDecodeError, ValueError):
        return False
    if not isinstance(document, dict) or document.get('auth_mode') != 'chatgpt':
        return False
    tokens = document.get('tokens')
    if not isinstance(tokens, dict):
        return False
    refresh_token = tokens.get('refresh_token')
    return isinstance(refresh_token, str) and bool(refresh_token.strip())
