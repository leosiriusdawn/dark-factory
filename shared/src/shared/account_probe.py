"""The usage gate's capacity probe (S20 ε, PRD B11 and D10).

One minimal ``claude`` run, and the pure verdict on how it ended.  The probe
never touches the gate and takes no account identity: ``run_probe`` is given a
token and a config dir, and returns a :class:`ProbeVerdict`.  The gate
(``shared/src/shared/usage_gate.py::UsageGate._run_probe``) logs the verdict
under the account's name and applies it to the account.
"""

from __future__ import annotations

import asyncio
import os
from dataclasses import dataclass, replace
from datetime import datetime
from enum import StrEnum
from pathlib import Path

from shared.account_state import ProbeSpawnError
from shared.claude_argv import claude_binary_spec
from shared.cli_result import AgentResult, CliSubtype, parse_claude_cli_output
from shared.invocation_outcome import (
    AuthFailed,
    CapHit,
    NearCap,
    auth_failure_reason,
    classify_invocation,
)
from shared.proc_group import terminate_process_group
from shared.secret_env import agent_subprocess_env

__all__ = [
    'PROBE_BUDGET_USD',
    'PROBE_TIMEOUT_SECS',
    'ProbeFinding',
    'ProbeVerdict',
    'probe_argv',
    'probe_verdict',
    'run_probe',
]

#: The probe's own ``--max-budget-usd``, deliberately below the invocation
#: cost floor (``shared.claude_argv.INVOCATION_COST_FLOOR_USD``): the probe
#: builds its own argv, and hitting this budget is itself proof of service.
PROBE_BUDGET_USD = 0.01

PROBE_TIMEOUT_SECS = 30


class ProbeFinding(StrEnum):
    """What one finished probe proved about the account's capacity."""

    SERVED = 'served'
    CAPPED = 'capped'
    AUTH_REJECTED = 'auth_rejected'
    NOT_SERVED = 'not_served'


@dataclass(frozen=True)
class ProbeVerdict:
    """One probe's finding, the reason a log line can quote, and a cap's reset.

    Only a CAPPED verdict may carry *resets_at*; any other combination is
    refused at construction.
    """

    finding: ProbeFinding
    reason: str
    resets_at: datetime | None = None

    def __post_init__(self) -> None:
        if self.resets_at is not None and self.finding is not ProbeFinding.CAPPED:
            raise ValueError(
                f'a {self.finding.value} probe verdict carries no reset, '
                f'got resets_at={self.resets_at.isoformat()}'
            )

    @property
    def served(self) -> bool:
        """Whether the API served the probe, so the account has capacity."""
        return self.finding is ProbeFinding.SERVED


def probe_argv() -> list[str]:
    """The probe's argv: one haiku turn on a one-cent budget."""
    return [
        claude_binary_spec(),
        '--print',
        '--output-format',
        'json',
        '--model',
        'haiku',
        '--max-turns',
        '1',
        '--max-budget-usd',
        str(PROBE_BUDGET_USD),
        '--permission-mode',
        'bypassPermissions',
        '--',
        'Say ok',
    ]


def _result_snippet(result: AgentResult) -> str:
    """One line of the probe's result text, cut to 120 characters."""
    return ' '.join(result.output.split())[:120]


def probe_verdict(returncode: int, result: AgentResult) -> ProbeVerdict:
    """Judge one finished probe from its exit code and parsed CLI *result*.

    The probe's one ``classify_invocation`` call, under the DD-2 probe regime.
    ``success`` is withheld so the classifier's OK short-circuit cannot skip
    the cap tier: the probe runs only while an account is already blocked, and
    any cap prefix in its output means the account is still capped, even
    beside a served result. ``strict_confirm=False`` for the same reason: a
    bare prefix with no confirm keyword still counts, deliberately asymmetric
    with ``UsageGate.detect_cap_hit``. Pinned by
    ``shared/tests/test_probe_loop.py::TestRunProbe::test_probe_prefix_only_without_confirm_keyword_still_returns_false``.

    In order:

    1. A cap or near-cap message is CAPPED (a reset only from a cap).
    2. The local ``--max-budget-usd`` abort with no API error status is
       SERVED: the API accepted the request and consumed real tokens.  Cache
       creation on a fresh session easily pushes the cost past one cent, so
       this is a routine outcome.  Account-level caps surface as text
       prefixes, not JSON subtypes.
    3. POSITIVE evidence the API served the request is SERVED: exit 0,
       subtype ``success``, no ``is_error`` and no ``api_error_status``.
       Under subtype ``success``, ``success and not schema_salvaged`` is
       exactly ``not is_error``.  The absence of recognised failure text is
       never enough: an org-disabled account answers with a
       ``success``-subtype result carrying ``is_error`` and a 403 (task 5944).
    4. A 401/403 is AUTH_REJECTED.
    5. Anything else is NOT_SERVED.
    """
    outcome = classify_invocation(replace(result, success=False), strict_confirm=False, backend='claude')
    if isinstance(outcome, (CapHit, NearCap)):
        resets_at = outcome.resets_at if isinstance(outcome, CapHit) else None
        return ProbeVerdict(ProbeFinding.CAPPED, outcome.reason, resets_at)
    if result.subtype == CliSubtype.ERROR_MAX_BUDGET_USD and result.api_error_status is None:
        return ProbeVerdict(
            ProbeFinding.SERVED,
            f'probe hit local ${PROBE_BUDGET_USD} budget cap (API accepted request)',
        )
    if (
        returncode == 0
        and result.subtype == CliSubtype.SUCCESS
        and result.success
        and not result.schema_salvaged
        and result.api_error_status is None
    ):
        return ProbeVerdict(ProbeFinding.SERVED, 'probe succeeded')
    if isinstance(outcome, AuthFailed):
        return ProbeVerdict(
            ProbeFinding.AUTH_REJECTED,
            f'outcome={type(outcome).__name__}: {auth_failure_reason(outcome)}',
        )
    return ProbeVerdict(
        ProbeFinding.NOT_SERVED,
        f'exit {returncode}, subtype={result.subtype!r}, '
        f'api_error_status={result.api_error_status}, '
        f'outcome={type(outcome).__name__}: {_result_snippet(result)}',
    )


async def run_probe(*, token: str | None, config_dir: Path) -> ProbeVerdict:
    """Spawn one probe with *token* in *config_dir* and judge how it ended.

    Never raises for a probe that RAN: a timeout or a mid-read failure is
    NOT_SERVED, with the group reaped.  ``asyncio.CancelledError`` still
    propagates, after the group is reaped, so the gate's shutdown drain can
    finish.

    Raises:
        ProbeSpawnError: The probe could not be SPAWNED (task 4512): the
            binary is missing, non-executable, or otherwise unstartable.
            Nothing was learned about the account's capacity.
    """
    cmd = probe_argv()

    env = agent_subprocess_env(os.environ)
    if token is not None:
        env['CLAUDE_CODE_OAUTH_TOKEN'] = token
    env['CLAUDE_CONFIG_DIR'] = str(config_dir)

    # The spawn is guarded SEPARATELY from the read (task 4512), and the
    # separation is structural rather than a matter of arm ordering.
    # On py3.13 `issubclass(TimeoutError, OSError)` is True and
    # `asyncio.TimeoutError is TimeoutError`, so an `except OSError` arm
    # sharing a try with `communicate()` — at ANY position ahead of the
    # existing `except TimeoutError` — would silently reclassify every
    # 30-second probe timeout as a missing-binary host fault. Keeping the
    # OSError arm on a try that cannot raise TimeoutError (no timeout is
    # applied to the spawn) means a later edit reshuffling handlers cannot
    # reintroduce that. It also gets a second case right for free: a
    # mid-read BrokenPipeError/ConnectionResetError is an OSError, but the
    # probe DID run, so it correctly keeps its NOT_SERVED verdict below.
    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=env,
            start_new_session=True,
        )
    except OSError as exc:
        raise ProbeSpawnError(cmd[0], exc) from exc
    except Exception as exc:
        # Deliberately NARROWER than the OSError arm above. Splitting the
        # try moved the spawn out from under the read's generic handler,
        # so this restores it — a non-OSError here is a caller-side bug or
        # a mocking accident, not evidence about the host, and must not
        # latch the gate unhealthy. asyncio.CancelledError is a
        # BaseException and so still propagates past this, keeping the
        # shutdown-drain contract intact.
        return ProbeVerdict(ProbeFinding.NOT_SERVED, f'probe error: {exc}')

    # Capture pgid at spawn (pgid == pid under start_new_session).
    pgid = proc.pid
    try:
        stdout_bytes, stderr_bytes = await asyncio.wait_for(
            proc.communicate(),
            timeout=PROBE_TIMEOUT_SECS,
        )
    except TimeoutError:
        if proc is not None and pgid is not None:
            await terminate_process_group(proc, pgid, grace_secs=5.0)
        return ProbeVerdict(ProbeFinding.NOT_SERVED, 'probe timed out')
    except asyncio.CancelledError:
        # Shutdown path: reap the subprocess and re-raise so the probe
        # task actually terminates. Swallowing the cancel would leave
        # usage_gate.shutdown() blocked waiting for this task forever.
        if proc is not None and pgid is not None:
            await terminate_process_group(proc, pgid, grace_secs=5.0)
        raise
    except Exception as exc:
        # Symmetric with the TimeoutError/CancelledError arms above (task
        # 4512 review). We are past the split try, so the spawn SUCCEEDED
        # and `claude` is live in its own session/process group
        # (start_new_session=True). A mid-read failure — BrokenPipeError,
        # ConnectionResetError, a decode error — would otherwise orphan
        # that group with nothing left to reap it. No `is not None` guard
        # is needed on proc/pgid: unlike before the split, both are
        # unconditionally bound by the time control reaches here.
        await terminate_process_group(proc, pgid, grace_secs=5.0)
        return ProbeVerdict(ProbeFinding.NOT_SERVED, f'probe error: {exc}')

    stdout_text = stdout_bytes.decode(errors='replace') if stdout_bytes else ''
    stderr_text = stderr_bytes.decode(errors='replace') if stderr_bytes else ''
    returncode = proc.returncode if proc.returncode is not None else 1
    result = parse_claude_cli_output(
        stdout=stdout_text, stderr=stderr_text, returncode=returncode,
    )
    return probe_verdict(returncode, result)
