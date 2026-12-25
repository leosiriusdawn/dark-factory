"""An operator-provisioned Antigravity sign-in for tests that drive backend 'gemini' through agy.

The token is fake; its shape follows plans/antigravity-harness-probe-2026-12.md (a). Its layout
is agy 1.6.1's unified one, measured in that note's (a2): a 0-byte marker beside the token that
agy reads only while the marker exists.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

SIGNIN_MARKER_RELPATH = Path('.gemini/antigravity-unified-session')
SIGNIN_TOKEN_RELPATH = Path('.gemini/antigravity-cli/antigravity-oauth-token-unified')
SIGNIN_TOKEN = json.dumps({
    'token': {'access_token': 'ya29.fake', 'token_type': 'Bearer', 'refresh_token': '1//fake'},
    'auth_method': 'consumer',
    'id_token_email': 'op@example.test',
})


def provision_agy_signin(monkeypatch: pytest.MonkeyPatch, root: Path) -> Path:
    """Write a unified sign-in under *root*, point ORCH_ANTIGRAVITY_HOME at it, and return the token file."""
    token = root / SIGNIN_TOKEN_RELPATH
    token.parent.mkdir(parents=True)
    (root / SIGNIN_MARKER_RELPATH).touch()
    token.write_text(SIGNIN_TOKEN)
    token.chmod(0o600)
    monkeypatch.setenv('ORCH_ANTIGRAVITY_HOME', str(root))
    return token
