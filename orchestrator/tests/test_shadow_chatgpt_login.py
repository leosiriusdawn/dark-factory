"""The codex ChatGPT login rule of the live shadow eval (``evals/shadow_chatgpt_login.py``).

Which candidate needs the login, read from the eval profile's ``codex_auth``,
and the real probe a runner reads when none is injected. The run end it
decides is driven through each runner (``test_eval_shadow_runner.py``,
``test_eval_shadow_architect_runner.py``).
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _codex_login_fixture import CountingLoginProbe, codex_sol_candidate, write_chatgpt_login

from orchestrator.agents.codex_login import CodexAuth
from orchestrator.evals.configs import codex_pi_candidates, get_config_by_name
from orchestrator.evals.profile import EVAL_PROFILE
from orchestrator.evals.shadow_chatgpt_login import needs_chatgpt_login, resolve_chatgpt_login

_CODEX_CANDIDATES = [config for config in codex_pi_candidates() if config.backend == 'codex']


@pytest.mark.parametrize('candidate', _CODEX_CANDIDATES, ids=lambda config: config.name)
def test_a_codex_candidate_needs_the_chatgpt_login(candidate):
    assert needs_chatgpt_login(candidate) is True


@pytest.mark.parametrize('name', ['pi-sonnet-control', 'claude-sonnet-max'])
def test_a_non_codex_candidate_needs_no_chatgpt_login(name):
    config = get_config_by_name(name)
    assert config is not None
    assert needs_chatgpt_login(config) is False


def test_a_codex_candidate_needs_the_login_only_while_the_eval_profile_holds_codex_to_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(EVAL_PROFILE, 'codex_auth', CodexAuth.ANY)

    assert needs_chatgpt_login(codex_sol_candidate()) is False


@pytest.mark.parametrize('logged_in', [True, False], ids=['chatgpt-login', 'no-login'])
def test_the_default_probe_reads_codex_home_from_the_process_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, logged_in: bool,
) -> None:
    codex_home = tmp_path / 'codex-home'
    codex_home.mkdir()
    if logged_in:
        write_chatgpt_login(codex_home)
    monkeypatch.setenv('CODEX_HOME', str(codex_home))

    assert resolve_chatgpt_login(None)() is logged_in


def test_an_injected_probe_is_the_one_read() -> None:
    probe = CountingLoginProbe(present=False)

    assert resolve_chatgpt_login(probe) is probe
