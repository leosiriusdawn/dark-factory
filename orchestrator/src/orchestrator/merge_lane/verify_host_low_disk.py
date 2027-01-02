"""The 'disk' bench's L1: filing, dedup and resolution of ``verify_host_low_disk`` (task 7038).

A remote verify host whose verify worktree volume reads below its runner's
floor (``min_free_disk_gib``) is benched in design D6's 'disk' class by
``merge_lane/host_quarantine.py::HostQuarantine``.  The bench decides when
this alarm is due (``host_health.py::escalation_policy`` gives it 'timed': only
after ``verify_host_low_disk_escalate_after_secs`` below the floor; or
'immediate' for a sticky bench, one benched again after a floor-0 readmission); this
module files it, at most one open L1 per host, and resolves it when the host
is readmitted or, at a restart, when a predecessor process left it open.

It reuses ``merge_lane/liveness.py``'s alarm-closing helpers downward;
liveness never imports this module.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from escalation.categories import EscalationCategory
from escalation.models import Escalation

from orchestrator.merge_lane.host_health import HostUnavailability, RecoveryEvidence
from orchestrator.merge_lane.liveness import (
    _close_bench_alarm,
    _duration_text,
    _first_line,
    _resolve_pending_alarm,
)

if TYPE_CHECKING:
    from orchestrator.verify_runner import SshHealthProbe

# Per-host dedup namespace, separate from the unreachability and skew ones so
# an open alarm of one class never hides another.  Per host, so a restarted
# process finds and resolves the L1 its predecessor left open.
SENTINEL_PREFIX = '__verify_host_low_disk__'

_AGENT_ROLE = 'orchestrator-verify-host-monitor'


def sentinel(host: str) -> str:
    """The per-host dedup sentinel task_id of *host*'s low-disk alarm."""
    return f'{SENTINEL_PREFIX}{host}'


def _ssh_target_text(host: str, probe: SshHealthProbe | None) -> str:
    if probe is None:
        return f'unknown (the host allocator holds no RemoteRunner for {host!r})'
    return probe.ssh_target


def _summary(host: str, entry: HostUnavailability, duration: str) -> str:
    if entry.sticky:
        return (
            f'Remote verify host {host!r} benched for disk again after a floor-0 '
            f'readmission (sticky, {duration}): {_first_line(entry.reason)}'
        )
    return (
        f'Remote verify host {host!r} below its disk floor for {duration}: '
        f'{_first_line(entry.reason)}'
    )


def _recovery_text(host: str, entry: HostUnavailability) -> str:
    if entry.sticky:
        return (
            f'STICKY: {host!r} was re-admitted on a disk reading against a floor of 0, '
            'which measures nothing, and was then benched for disk again on this '
            'deployed sha, so its disk is evidently full while the probe cannot tell.  '
            'It is NOT re-admitted automatically.  It returns at the next orchestrator '
            f'restart, or now through clear_verify_host_quarantine(host={host!r}).'
        )
    return (
        'Auto-reprobe is active: every reprobe sweep runs `orchestrator host-disk` '
        "through the host's gate, and the first reading with free space at or above "
        'the floor re-admits the host and resolves this alarm.  While it still reads '
        'below the floor, every sweep re-asserts this alarm, so resolving it early '
        're-opens it.'
    )


def _unreached_text(entry: HostUnavailability) -> str:
    if entry.unreached_since is None:
        return ''
    return (
        '\n\nThe latest disk reprobe could not reach the host (`ssh true` failed '
        'too), so it may be down rather than, or as well as, short of disk: check '
        'the SSH target first.'
    )


def _suggested_action(host: str, entry: HostUnavailability) -> str:
    if entry.sticky:
        return (
            f"Free space on {host!r}'s verify worktree volume, and give its runner a "
            'min_free_disk_gib floor so the reprobe measures something (restart '
            f'tier); then call clear_verify_host_quarantine(host={host!r}).'
        )
    return (
        f"Free space on {host!r}'s verify worktree volume (the path in the reason), "
        "or lower the runner's min_free_disk_gib; the reprobe then re-admits it.  "
        f'To lift the bench now, call clear_verify_host_quarantine(host={host!r}).'
    )


def alarm_verify_host_low_disk(
    escalation_queue: Any,
    host: str,
    entry: HostUnavailability,
    *,
    probe: SshHealthProbe | None,
    duration_s: float,
) -> None:
    """File the dedup'd L1 for *host*, benched below its disk floor for *duration_s*.

    Blocking at level 1 and non-halting, like the unreachability and skew
    alarms, in category ``verify_host_low_disk`` on :func:`sentinel`.  The
    detail names *entry*'s reason (the host's own reading), *probe*'s ssh
    target and the time below the floor; for a sticky bench, that no automatic
    readmission follows; and, once the disk reprobe could not reach the host
    (``entry.unreached_since``), that it may be down rather than full.
    None-safe on *escalation_queue*; returns at once while an L1 is already
    open for the host.
    """
    if escalation_queue is None:
        return
    task_id = sentinel(host)
    if escalation_queue.has_open_l1(task_id):
        return
    duration = _duration_text(duration_s)
    escalation_queue.submit(Escalation(
        id=escalation_queue.make_id(task_id),
        task_id=task_id,
        agent_role=_AGENT_ROLE,
        severity='blocking',
        level=1,
        category=EscalationCategory.VERIFY_HOST_LOW_DISK,
        summary=_summary(host, entry, duration),
        detail=(
            f'Host: {host}\n'
            f'SSH target: {_ssh_target_text(host, probe)}\n'
            f'Reason: {entry.reason}\n'
            f'Benched for: {duration}\n'
            '\n'
            f'The remote verify runner {host!r} has less free space on its verify '
            "worktree volume than its runner's min_free_disk_gib floor, or a verify "
            'there ran out of disk, so it takes no new verify; verifies fall back to '
            'the other hosts and correctness is preserved.\n'
            '\n'
            f'{_recovery_text(host, entry)}'
            f'{_unreached_text(entry)}'
        ),
        suggested_action=_suggested_action(host, entry),
    ))


def clear_verify_host_low_disk(
    escalation_queue: Any,
    event_store: Any,
    host: str,
    *,
    downtime_s: float,
    evidence: RecoveryEvidence,
) -> None:
    """Resolve *host*'s low-disk alarm on readmit, on *evidence*, and report it recovered.

    A bench that never filed an alarm stays silent.  None-safe on
    *escalation_queue*; *event_store* None skips the event only.
    """
    if escalation_queue is None:
        return
    _close_bench_alarm(
        escalation_queue, event_store, host,
        sentinel=sentinel(host),
        bench_class='disk',
        resolution=(
            f'Host {host!r} re-admitted after {_duration_text(downtime_s)} below its '
            f'disk floor, on {evidence.describe()}.'
        ),
        downtime_s=downtime_s,
        evidence=evidence,
    )


def clear_verify_host_low_disk_of_an_earlier_process(
    escalation_queue: Any, host: str, *, code_sha: str | None,
) -> None:
    """Resolve the low-disk L1 (and a promoted L2) an earlier process left open for *host*.

    A restart clears every bench, so the alarm is about a bench that no
    longer exists; if the host is still below its floor this process benches
    it again and files a fresh L1 in time.  Nothing observed a recovery, so
    no event is emitted.  None-safe on *escalation_queue*.
    """
    if escalation_queue is None:
        return
    _resolve_pending_alarm(
        escalation_queue, sentinel(host),
        f'Orchestrator restarted at {code_sha}; the disk bench of {host!r} from the '
        'previous process is cleared (a restart resets every bench).  A new L1 '
        f'follows if {host!r} is still below its disk floor.',
    )
