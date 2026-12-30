"""What the host CLI proxy's (``cliproxyapi.service``) own files say: its endpoint and its client keys.

The proxy's client file is the one ``~/.local/bin/claude-proxy`` sources: ``export`` lines setting the
two ``shared.secret_env.AGENT_ENDPOINT_VARS``. Its server config lists every client key the proxy accepts.
A host without those files has no proxy; one that only calls a proxy has the client file alone.
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path

import yaml
from dotenv import dotenv_values

from shared.claude_endpoint import ClaudeEndpoint
from shared.secret_env import ENDPOINT_AUTH_TOKEN_VAR, ENDPOINT_BASE_URL_VAR

__all__ = [
    'CLIENT_ENV_PATH',
    'PROXY_DIR',
    'ProxyClientFileInvalid',
    'ProxyServerConfigInvalid',
    'proxy_client_keys',
    'proxy_endpoint',
]

PROXY_DIR = Path.home() / '.config' / 'cliproxyapi'
CLIENT_ENV_PATH = PROXY_DIR / 'client.env'


class ProxyClientFileInvalid(ValueError):
    """The proxy's client file exists but does not set every variable its reader needs."""


class ProxyServerConfigInvalid(ValueError):
    """The proxy's server config exists but lists no usable client keys. The message never quotes the file."""


def proxy_endpoint(client_env: Path = CLIENT_ENV_PATH) -> ClaudeEndpoint | None:
    """The proxy named by *client_env*; None when the file does not exist."""
    values = _client_values(client_env, (ENDPOINT_BASE_URL_VAR, ENDPOINT_AUTH_TOKEN_VAR))
    if values is None:
        return None
    return ClaudeEndpoint(base_url=values[ENDPOINT_BASE_URL_VAR], auth_token=values[ENDPOINT_AUTH_TOKEN_VAR])


def proxy_client_keys(proxy_dir: Path = PROXY_DIR) -> dict[str, str]:
    """Every live client key *proxy_dir* stores, by a label that names no value.

    ``CLI_PROXY_CLIENT_KEY`` is this host's own key; ``CLI_PROXY_ACCESS_KEY_<n>`` is each other key the
    proxy accepts, where n is its 1-based position in the server config's ``access.api-keys``.
    """
    own = _own_key(proxy_dir / 'client.env')
    accepted = _accepted_keys(proxy_dir / 'config.yaml')
    return {
        **({} if own is None else {'CLI_PROXY_CLIENT_KEY': own}),
        **{f'CLI_PROXY_ACCESS_KEY_{n}': key for n, key in enumerate(accepted, start=1) if key != own},
    }


def _client_values(client_env: Path, required: Sequence[str]) -> dict[str, str] | None:
    if not client_env.is_file():
        return None
    values = dotenv_values(client_env)
    missing = [name for name in required if not values.get(name)]
    if missing:
        raise ProxyClientFileInvalid(f'{client_env} sets no {" and no ".join(missing)}')
    return {name: str(values[name]) for name in required}


def _own_key(client_env: Path) -> str | None:
    try:
        values = _client_values(client_env, (ENDPOINT_AUTH_TOKEN_VAR,))
    except UnicodeDecodeError as exc:
        raise ProxyClientFileInvalid(f'{client_env} is unreadable ({type(exc).__name__})') from None
    return None if values is None else values[ENDPOINT_AUTH_TOKEN_VAR]


def _accepted_keys(server_config: Path) -> list[str]:
    try:
        loaded = yaml.safe_load(server_config.read_text(encoding='utf-8'))
    except FileNotFoundError:
        return []
    except (UnicodeDecodeError, yaml.YAMLError) as exc:
        # A YAMLError's text quotes the offending line, which can hold a key.
        raise ProxyServerConfigInvalid(f'{server_config} is unreadable ({type(exc).__name__})') from None
    access = loaded.get('access') if isinstance(loaded, dict) else None
    keys = access.get('api-keys') if isinstance(access, dict) else None
    if not isinstance(keys, list) or not keys or not all(isinstance(key, str) and key for key in keys):
        raise ProxyServerConfigInvalid(f'{server_config} lists no client keys under access.api-keys')
    return keys
