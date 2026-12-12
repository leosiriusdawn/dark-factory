"""Verify-runner roster entries for the env-census tests (scripts/tests/test_verify_cache_env_census.py and
scripts/tests/test_verify_cache_env_census_remote.py), as a project config's verify_runners lists them.
Every host name is invented."""

from __future__ import annotations


def verify_runner(name: str, *, enabled: bool = True, **fields: object) -> dict[str, object]:
    """A verify_runners entry for host *name*, with gate paths, so a preflight can target it when enabled."""
    return {'name': name, 'ssh_host': name, 'git_remote': name, 'enabled': enabled, 'df_checkout_path': '/srv/df', **fields}
