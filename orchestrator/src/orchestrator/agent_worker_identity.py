"""Who a worker is: its machine, login, boot and factory commit.

The readiness proof of a host (``agent_host_probe.py``) and the worker that
later runs there (``agent_worker.py``) must take this one reading, because the
journal refuses a worker that is not the one its lease names
(``agent_attempt_state.py::AttemptRecord.require_worker``).
"""

from __future__ import annotations

import os
import pwd
from pathlib import Path
from typing import Final

from shared.process_identity import capture

from orchestrator.agent_protocol import WorkerIdentity
from orchestrator.deployed_sha import checkout_head, resolve_code_checkout

MACHINE_ID_FILE: Final = Path('/etc/machine-id')


def worker_identity(checkout: Path | None = None) -> WorkerIdentity:
    """This machine, login and boot, and the commit of *checkout*, by default the one this code is in.

    What cannot be read is an error, never a blank.
    """
    checkout = checkout or resolve_code_checkout()
    own = capture(os.getpid())
    if checkout is None or own is None:
        raise RuntimeError(f'cannot say who this worker is: checkout={checkout}, process={own}')
    return WorkerIdentity(
        machine_id=MACHINE_ID_FILE.read_text(encoding='utf-8').strip(),
        principal=pwd.getpwuid(os.geteuid()).pw_name,
        boot_id=own.boot_id,
        factory_sha=checkout_head(checkout),
    )
