"""Fleet-common per-unit merge-idle heartbeat producer (task 2395, α of the
orchestrator fleet-redeploy PRD).

Every orchestrator unit writes a tiny JSON heartbeat to a fleet-common
directory, keyed by its own ``ORCH_UNIT``, from the harness's merge-heartbeat
background service (task 5344).  This
module owns the on-disk contract (directory resolution, payload shape, and
the atomic writer) so producer (``Harness._write_merge_heartbeat``, this
task) and future readers — γ (the drain gate) and ε (``--report``'s
merge-idle column) — agree on a single definition with no duplicated
parsing logic.

Kept dependency-free of ``Harness``: every function here is a pure/static
helper, independently unit-testable without constructing a Harness.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterable, Mapping, Sequence
from enum import Enum
from pathlib import Path
from typing import Any

from shared import safe_io

from orchestrator.agents.related_notes import renderer_witness

# Fleet-common heartbeat directory default.  Matches the stdlib watchdog's
# hardcoded REPO_DIR (scripts/orchestrator-watchdog.py:70) so this producer
# and the future reader (γ) agree with zero config coupling — all six units
# run with WorkingDirectory=/home/leo/src/dark-factory regardless of their
# own (possibly foreign) config.project_root.
DEFAULT_FLEET_DIR = Path('/home/leo/src/dark-factory/data/fleet')


def resolve_fleet_dir(env: Mapping[str, str] | None = None) -> Path:
    """Resolve the fleet-common heartbeat directory.

    Returns ``Path(env['ORCH_FLEET_DIR'])`` when that key is present and
    non-empty, else ``DEFAULT_FLEET_DIR``.  ``env`` defaults to
    ``os.environ`` so production call sites need no arguments while tests
    can inject an explicit mapping (or monkeypatch ``os.environ``).
    """
    if env is None:
        env = os.environ
    override = env.get('ORCH_FLEET_DIR', '')
    if override:
        return Path(override)
    return DEFAULT_FLEET_DIR


_BENCH_FIELDS = ('quarantine_class', 'kind', 'reason', 'unavailable_since')


def verify_host_benches(rows: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """The benched verify hosts among *rows*, shaped as the heartbeat carries them (task 9050).

    *rows* are ``HostQuarantine.host_states`` rows (the merge worker's
    ``snapshot()['hosts']``); only the quarantined ones are kept, in order.
    """
    return [
        {'host': row['name'], **{field: row.get(field) for field in _BENCH_FIELDS}}
        for row in rows if row.get('quarantined')
    ]


def build_heartbeat_payload(
    unit: str,
    merge_idle: bool,
    depth: int,
    queue_empty: bool,
    ts_epoch: float,
    *,
    drain: Mapping[str, Any] | None,
    verifies_in_flight: Sequence[Mapping[str, Any]],
    deployed_sha: Mapping[str, Any] | None,
    verify_host_benches: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """Build the on-disk heartbeat payload.

    Returns a dict with exactly the ten fields ``{unit, merge_idle, depth,
    queue_empty, ts_epoch, drain, verifies_in_flight, deployed_sha,
    verify_host_benches, renderer_witness}`` in that key order, with values passed through unchanged (no coercion) — this is
    the single definition of the on-disk contract shared with the readers
    (``scripts/drain_check.py``, the watchdog's ``--report``).

    ``drain`` and ``verifies_in_flight`` are the restart-drain additions
    (task 5371): the acknowledgement of this unit's drain request (``None``
    when there is none) and the merge verifies in flight.  ``deployed_sha``
    (task 6565) is ``orchestrator.deployed_sha.DeployedSha.to_wire()`` for the
    code this unit runs, or ``None`` when it could not be read.
    ``verify_host_benches`` (task 9050) is :func:`verify_host_benches` of the
    merge worker's host rows: each benched verify host with its quarantine
    class, kind, reason and since-when.  All four are keyword-only and
    required so no producer can omit them; the drain shapes are defined in
    ``orchestrator.fleet_drain``.

    ``renderer_witness`` (task 14598) is
    ``orchestrator.agents.related_notes.renderer_witness()`` of the code THIS
    process loaded, not a parameter: it changes only when the unit restarts on
    new code, and no producer can omit or misstate it.
    :func:`renderer_verdict` reads it.
    """
    return {
        'unit': unit,
        'merge_idle': merge_idle,
        'depth': depth,
        'queue_empty': queue_empty,
        'ts_epoch': ts_epoch,
        'drain': None if drain is None else dict(drain),
        'verifies_in_flight': [dict(v) for v in verifies_in_flight],
        'deployed_sha': None if deployed_sha is None else dict(deployed_sha),
        'verify_host_benches': [dict(bench) for bench in verify_host_benches],
        RENDERER_WITNESS_FIELD: renderer_witness(),
    }


RENDERER_WITNESS_FIELD = 'renderer_witness'
"""The heartbeat field naming the renderer versions the unit's running code performs."""


class RendererWitnessVerdict(Enum):
    """What one unit's heartbeat says about one renderer it runs (PRD write-triage-shadow §3).

    The witness is the ``{renderer: version}`` dict in the heartbeat's
    :data:`RENDERER_WITNESS_FIELD`; this is a verdict about it.
    ``ABSENT`` is a unit whose code predates the witness, or that does not
    perform that renderer, so it ignores what the renderer shows;
    ``UNREFRESHED`` a heartbeat not rewritten since the time given, such as the
    restart onto new code. Only ``CURRENT`` lets write-triage promotion proceed.
    """

    CURRENT = 'current'
    ABSENT = 'absent'
    OUTDATED = 'outdated'
    UNREFRESHED = 'unrefreshed'
    MALFORMED = 'malformed'

    @property
    def blocks_promotion(self) -> bool:
        return self is not RendererWitnessVerdict.CURRENT


def renderer_verdict(
    payload: Mapping[str, Any], *, renderer: str, required_version: int, refreshed_after: float,
) -> RendererWitnessVerdict:
    """Whether the heartbeat *payload*, written at or after *refreshed_after*, runs *renderer* at *required_version* or later.

    *renderer* is a key of the witness, such as
    ``orchestrator.agents.related_notes.RELATED_NOTES_KEY``. A reader that
    cannot import orchestrator (the stdlib watchdog) needs its own mirror of
    this rule, pinned against :func:`build_heartbeat_payload` as
    ``scripts/drain_check.py::classify`` is for the drain field.
    """
    ts_epoch = payload.get('ts_epoch')
    if isinstance(ts_epoch, bool) or not isinstance(ts_epoch, int | float):
        return RendererWitnessVerdict.MALFORMED
    if ts_epoch < refreshed_after:
        return RendererWitnessVerdict.UNREFRESHED
    witness = payload.get(RENDERER_WITNESS_FIELD)
    if witness is None:
        return RendererWitnessVerdict.ABSENT
    if not isinstance(witness, Mapping):
        return RendererWitnessVerdict.MALFORMED
    if renderer not in witness:
        return RendererWitnessVerdict.ABSENT
    version = witness[renderer]
    if isinstance(version, bool) or not isinstance(version, int):
        return RendererWitnessVerdict.MALFORMED
    if version < required_version:
        return RendererWitnessVerdict.OUTDATED
    return RendererWitnessVerdict.CURRENT


def is_bare_unit_name(unit: str) -> bool:
    """True iff *unit* is non-blank and a single path component.

    The one rule for a unit name interpolated into a file name in the fleet
    directory (``<unit>.json`` here, ``<unit>.drain.json`` in
    ``orchestrator.fleet_drain``): a separator, a ``..`` or an absolute path
    would escape the directory.
    """
    return (
        bool(unit.strip())
        and unit not in {os.curdir, os.pardir}
        and unit == Path(unit).name
        and (os.altsep is None or os.altsep not in unit)
    )


def write_heartbeat(fleet_dir: Path, unit: str, payload: Mapping[str, Any]) -> Path:
    """Atomically write *payload* to ``<fleet_dir>/<unit>.json``.

    Delegates to :func:`shared.safe_io.atomic_write_text` (task 3223), which
    creates missing parent directories and does the tmp + ``os.replace`` dance
    so concurrent readers (γ, ε) never observe a partial write.

    ``unit`` must be a non-blank, single path component: it is the heartbeat's
    identity, its only link back to the writer, and it is interpolated straight
    into the destination path.  Anything else raises :class:`ValueError` BEFORE
    any filesystem work, so a writer that reached this point without a usable
    unit name creates nothing at all — not even the parent directory (task
    3951).  Two rejections, one rule:

    * BLANK (empty or whitespace-only).  This used to fall back to a
      deterministic ``unknown-unit.json``; nothing ever read that file
      (``scripts/drain_check.py`` addresses heartbeats by name via
      ``heartbeat_path(fleet_dir, unit)`` and never enumerates the directory),
      so the fallback bought no consumer anything while turning a real
      misconfiguration into a plausible-looking file in a machine-global,
      cross-project directory.  A whitespace-only unit is REJECTED, never
      ``.strip()``ed into a "fixed" name: silently repairing a malformed unit
      name is the same silent corruption this guard exists to end.
    * NOT A BARE FILENAME (contains a separator, or is ``.``/``..``).  The same
      defect one degree worse.  ``fleet_dir / f'{unit}.json'`` is plain
      interpolation, so a ``..`` component walks out of the fleet directory and
      an ABSOLUTE unit discards *fleet_dir* altogether (``Path.__truediv__``
      keeps only the absolute right operand): a unit of ``/abs/unit`` writes
      ``/abs/unit.json``.  Unit names arrive from the ambient environment, so
      this is reachable by misconfiguration, not just by malice.  Rejecting
      makes the returned path provably inside *fleet_dir*.

    Both messages are CALLER-NEUTRAL, and deliberately name no environment
    variable.  This module is the shared on-disk contract for every producer
    and reader (γ drain gate, ε ``--report``), and is kept dependency-free of
    ``Harness``; HOW a caller resolves its unit — ``ORCH_UNIT`` today, config or
    argv for the next producer — is the caller's business, so a hardcoded
    "set ORCH_UNIT" hint would point a future producer at the wrong knob.  The
    caller-specific remediation belongs at the call site's own log line.

    ``mode`` is deliberately left at the helper's umask default rather than
    narrowed: these heartbeats are read by other processes. Exceptions
    propagate — this site has no fail-open boundary.  The sole production
    caller, ``Harness._write_merge_heartbeat``, has its own ``except
    Exception`` (a heartbeat write must never stop the run loop), so in
    production this raise surfaces as a logged WARNING rather than a crash —
    while the corruption is prevented either way.

    Returns the final on-disk ``Path``.
    """
    fleet_dir = Path(fleet_dir)
    if not unit or not unit.strip():
        raise ValueError(
            f'refusing to write a heartbeat with a blank unit name (unit={unit!r}) '
            f'into {fleet_dir}. The unit name is the heartbeat\'s identity and its '
            'only link back to the writer, so the caller must resolve a real, '
            'non-blank one (e.g. "orchestrator-dark-factory.service") before '
            'calling. Writing anyway would put an unattributable file in a '
            'machine-global, cross-project fleet directory.'
        )
    if not is_bare_unit_name(unit):
        raise ValueError(
            f'refusing to write a heartbeat with a unit name that is not a single '
            f'path component (unit={unit!r}) into {fleet_dir}. The name is '
            'interpolated straight into <fleet_dir>/<unit>.json, so a separator, a '
            '".." traversal or an absolute path escapes the fleet directory and '
            'writes an arbitrary file. The caller must resolve a bare unit name '
            '(e.g. "orchestrator-dark-factory.service") before calling.'
        )
    path = fleet_dir / f'{unit}.json'
    safe_io.atomic_write_text(
        path,
        json.dumps(payload),
        encoding='utf-8',
        mkdir=True,
    )
    return path
