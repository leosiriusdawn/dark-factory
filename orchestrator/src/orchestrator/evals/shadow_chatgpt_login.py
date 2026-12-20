"""The codex ChatGPT login in the live shadow eval: which arm needs it, the real probe, and the run end it decides.

While ``evals/profile.py::EVAL_PROFILE`` sets ``codex_auth`` to
``CHATGPT_LOGIN``, an eval or shadow codex child runs on codex's ChatGPT login
and no other credential (``agents/codex_login.py``). So a codex arm opens only
while the login is present (``shadow_open_policy.py::candidate_has_credentials``),
and a codex run that did not reach done while the login reads absent ends
``chatgpt_login_absent`` rather than being scored. Every shadow runner decides
that end by ``ended_without_chatgpt_login``: the implementer-family runners
(``evals/shadow_runner.py``) and the architect runner
(``evals/shadow_architect_runner.py``).

The run end reads the login again rather than carrying what the dispatch saw,
so a login that changes during the run can misjudge the cell. A cell that
failed on its own merits is excluded when the login has gone by its end (a
logout, or an auth.json read mid-rewrite, which reads absent), and a cell
refused at dispatch is scored when the login was restored before its end.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Callable

from shared.backends import Backend

from orchestrator.agents.codex_login import CodexAuth, chatgpt_login_present
from orchestrator.evals.configs import EvalConfig
from orchestrator.evals.metrics import reached_done
from orchestrator.evals.profile import EVAL_PROFILE

__all__ = [
    'ended_without_chatgpt_login',
    'log_chatgpt_login_absent',
    'needs_chatgpt_login',
    'process_chatgpt_login',
    'resolve_chatgpt_login',
]

logger = logging.getLogger(__name__)


def needs_chatgpt_login(config: EvalConfig) -> bool:
    """True for a codex candidate while the eval profile holds every eval codex child to the ChatGPT login."""
    return config.backend == Backend.CODEX and EVAL_PROFILE['codex_auth'] == CodexAuth.CHATGPT_LOGIN


def process_chatgpt_login() -> bool:
    """The real probe: whether codex's ChatGPT login is present for this process's env."""
    return chatgpt_login_present(os.environ)


def resolve_chatgpt_login(chatgpt_login: Callable[[], bool] | None) -> Callable[[], bool]:
    """*chatgpt_login*, or the real probe."""
    return chatgpt_login or process_chatgpt_login


def ended_without_chatgpt_login(
    outcome: str, executor: EvalConfig, chatgpt_login: Callable[[], bool],
) -> bool:
    """True when a codex *executor*'s run did not reach done while the ChatGPT login reads absent.

    The probe is read only for a not-done codex run.
    """
    return not reached_done(outcome) and needs_chatgpt_login(executor) and not chatgpt_login()


def log_chatgpt_login_absent(cell_id: str, executor: EvalConfig) -> None:
    """Warn that *executor*'s run of cell *cell_id* is excluded as ``chatgpt_login_absent``."""
    logger.warning(
        f'Shadow cell {cell_id}: {executor.name} did not reach done while the codex ChatGPT login '
        'reads absent (codex reads it from $CODEX_HOME/auth.json, else ~/.codex/auth.json); '
        'excluded as chatgpt_login_absent'
    )
