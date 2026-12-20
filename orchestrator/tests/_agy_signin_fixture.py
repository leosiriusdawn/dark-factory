"""An operator-provisioned Antigravity sign-in for tests that drive backend 'gemini' through agy.

The token is fake; its shape follows plans/antigravity-harness-probe-2026-12.md (a).
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

SIGNIN_TOKEN_RELPATH = Path('.gemini/antigravity-cli/antigravity-oauth-token')
SIGNIN_TOKEN = json.dumps({
    'token': {'access_token': 'ya29.fake', 'token_type': 'Bearer', 'refresh_token': '1//fake'},
    'auth_method': 'consumer',
    'id_token_email': 'op@example.test',
})


def provision_agy_signin(monkeypatch: pytest.MonkeyPatch, root: Path) -> Path:
    """Write a sign-in under *root*, point ORCH_ANTIGRAVITY_HOME at it, and return the token file."""
    token = root / SIGNIN_TOKEN_RELPATH
    token.parent.mkdir(parents=True)
    token.write_text(SIGNIN_TOKEN)
    token.chmod(0o600)
    monkeypatch.setenv('ORCH_ANTIGRAVITY_HOME', str(root))
    return token
