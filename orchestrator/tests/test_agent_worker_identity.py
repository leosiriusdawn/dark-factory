"""Who an agent worker says it is (orchestrator/agent_worker_identity.py)."""

from __future__ import annotations

import getpass
from pathlib import Path

import pytest
from _agent_worker_peer import WorkerHost, worker_host

from orchestrator.agent_worker_identity import worker_identity

host = worker_host


@pytest.mark.medium
def test_a_worker_says_who_it_is() -> None:
    identity = worker_identity()

    assert identity.machine_id == Path('/etc/machine-id').read_text().strip()
    assert identity.principal == getpass.getuser()
    assert identity.boot_id == Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    assert len(identity.factory_sha) == 40


@pytest.mark.medium
def test_a_worker_told_its_checkout_names_the_commit_of_that_one(host: WorkerHost) -> None:
    checkouts = host.checkouts

    identity = worker_identity(checkouts.controller)

    assert identity == worker_identity().model_copy(update={'factory_sha': checkouts.tip})
