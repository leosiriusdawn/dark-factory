"""The persisted record of the owed drift check (task 11001).

Every Nth counted landing makes one drift check owed, never more than one. A
later landing resting on a remote host's verdict supplies the commit the check
samples, and each leg's verdict is recorded as soon as it is known, so a
restart resumes the check on the same commit with the legs it still owes.
The state also counts the landings a check has stayed owed, so a starved check
is reported across restarts (task 7316).
"""

from __future__ import annotations

import dataclasses
import json
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from shared.safe_io import atomic_write_text

from orchestrator.drift_conclusion import DriftLeg
from orchestrator.verify import VerifyResult
from orchestrator.verify_runner import result_from_dict, result_to_dict

logger = logging.getLogger('orchestrator.merge_lane')


def _require(holds: bool, invariant: str, **values: object) -> None:
    """Raise ValueError naming *invariant* and the offending *values* unless it *holds*."""
    if not holds:
        shown = ', '.join(f'{name}={value!r}' for name, value in values.items())
        raise ValueError(f'drift check invariant violated: {invariant} ({shown})')


def _require_cadence(every_n: int) -> None:
    _require(every_n >= 1, 'the cadence every_n is at least 1', every_n=every_n)


@dataclass(frozen=True)
class DriftSample:
    """The commit an owed check runs, the verdict that chose it, and each leg's result.

    A leg whose result is None is still owed a run. The remote leg runs on
    *remote_host*: *first_host*, the host whose verdict was sampled, unless the
    leg was moved off a first host it could not claim.
    """

    merge_sha: str
    task_id: str
    request_id: str
    first_host: str
    local: VerifyResult | None = None
    remote: VerifyResult | None = None
    remote_moved_to: str | None = None

    def __post_init__(self) -> None:
        _require(bool(self.merge_sha), 'a sample names its commit', merge_sha=self.merge_sha)
        _require(bool(self.first_host), 'a sample names its first host', first_host=self.first_host)
        _require(
            self.remote_moved_to != '', 'a moved remote leg names its host',
            remote_moved_to=self.remote_moved_to,
        )

    @property
    def remote_host(self) -> str:
        return self.remote_moved_to or self.first_host

    def remote_moved(self, host: str) -> DriftSample:
        _require(
            self.remote is None, 'only an owed remote leg moves host',
            merge_sha=self.merge_sha, host=host,
        )
        return dataclasses.replace(self, remote_moved_to=host)

    @property
    def pending_legs(self) -> tuple[DriftLeg, ...]:
        return tuple(leg for leg in DriftLeg if self.leg(leg) is None)

    def leg(self, leg: DriftLeg) -> VerifyResult | None:
        return self.local if leg is DriftLeg.LOCAL else self.remote

    def recorded(self, leg: DriftLeg, result: VerifyResult) -> DriftSample:
        _require(
            self.leg(leg) is None, f'the {leg} leg is recorded once; it is already recorded',
            merge_sha=self.merge_sha,
        )
        if leg is DriftLeg.LOCAL:
            return dataclasses.replace(self, local=result)
        return dataclasses.replace(self, remote=result)


@dataclass(frozen=True)
class DriftCheckState:
    """The landing count, whether a check is owed, and the owed check's sample."""

    land_count: int = 0
    owed: bool = False
    sample: DriftSample | None = None
    owed_landings: int = 0

    def __post_init__(self) -> None:
        _require(self.land_count >= 0, 'the landing count is never negative', land_count=self.land_count)
        _require(
            self.sample is None or self.owed, 'only an owed check holds a sample',
            owed=self.owed, merge_sha=self.sample and self.sample.merge_sha,
        )
        _require(
            self.owed_landings >= 0, 'the owed-landing count is never negative',
            owed_landings=self.owed_landings,
        )
        _require(
            self.owed or self.owed_landings == 0, 'only an owed check counts owed landings',
            owed=self.owed, owed_landings=self.owed_landings,
        )

    def after_land(self, every_n: int) -> DriftCheckState:
        """This landing counted; a cadence multiple makes the check owed, never twice."""
        _require_cadence(every_n)
        land_count = self.land_count + 1
        return dataclasses.replace(
            self,
            land_count=land_count,
            owed=self.owed or land_count % every_n == 0,
            owed_landings=self.owed_landings + 1 if self.owed else 0,
        )

    def starved(self, every_n: int) -> bool:
        """The check has stayed owed for another whole cadence."""
        _require_cadence(every_n)
        return self.owed_landings > 0 and self.owed_landings % every_n == 0

    def with_sample(self, sample: DriftSample) -> DriftCheckState:
        _require(
            self.sample is None, 'an owed check is sampled once; it is already sampled',
            merge_sha=self.sample and self.sample.merge_sha, offered=sample.merge_sha,
        )
        return dataclasses.replace(self, sample=sample)

    def with_leg(self, leg: DriftLeg, result: VerifyResult) -> DriftCheckState:
        _require(self.sample is not None, 'a leg is recorded on a sample; there is no sample', leg=str(leg))
        assert self.sample is not None
        return dataclasses.replace(self, sample=self.sample.recorded(leg, result))

    def with_remote_moved(self, host: str) -> DriftCheckState:
        _require(self.sample is not None, 'a remote leg moves on a sample; there is no sample', host=host)
        assert self.sample is not None
        return dataclasses.replace(self, sample=self.sample.remote_moved(host))

    def concluded(self) -> DriftCheckState:
        """The owed check reached an outcome: nothing is owed until the next cadence multiple."""
        return dataclasses.replace(self, owed=False, sample=None, owed_landings=0)

    def resampled(self) -> DriftCheckState:
        """The sample yielded no result: the check stays owed and samples afresh."""
        return dataclasses.replace(self, sample=None)


def _typed(data: dict[str, Any], key: str, kind: type) -> Any:
    value = data[key]
    if not isinstance(value, kind) or (kind is int and isinstance(value, bool)):
        raise TypeError(f'{key} is {type(value).__name__}, not {kind.__name__}')
    return value


def _leg_from_wire(raw: object) -> VerifyResult | None:
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise TypeError(f'a recorded leg is {type(raw).__name__}, not an object')
    return result_from_dict(raw)


def _sample_from_wire(raw: object) -> DriftSample | None:
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise TypeError(f'sample is {type(raw).__name__}, not an object')
    return DriftSample(
        merge_sha=_typed(raw, 'merge_sha', str),
        task_id=_typed(raw, 'task_id', str),
        request_id=_typed(raw, 'request_id', str),
        first_host=_typed(raw, 'first_host', str),
        local=_leg_from_wire(raw.get('local')),
        remote=_leg_from_wire(raw.get('remote')),
        remote_moved_to=_moved_to_from_wire(raw),
    )


def _moved_to_from_wire(raw: dict[str, Any]) -> str | None:
    # Task 11001's format never moved a remote leg.
    if raw.get('remote_moved_to') is None:
        return None
    return _typed(raw, 'remote_moved_to', str)


def _owed_from_wire(data: dict[str, Any]) -> bool:
    if 'owed' in data:
        return _typed(data, 'owed', bool)
    # Task 6648's format counted the due checks that had concluded nothing.
    return 'consecutive_deferrals' in data and _typed(data, 'consecutive_deferrals', int) > 0


def _state_from_wire(data: object) -> DriftCheckState:
    if not isinstance(data, dict):
        raise TypeError(f'the state is {type(data).__name__}, not an object')
    return DriftCheckState(
        land_count=_typed(data, 'land_count', int),
        owed=_owed_from_wire(data),
        sample=_sample_from_wire(data.get('sample')),
        owed_landings=_typed(data, 'owed_landings', int) if 'owed_landings' in data else 0,
    )


def _leg_to_wire(result: VerifyResult | None) -> dict[str, Any] | None:
    return None if result is None else result_to_dict(result)


def _state_to_wire(state: DriftCheckState) -> dict[str, Any]:
    sample = state.sample
    return {
        'land_count': state.land_count,
        'owed': state.owed,
        'owed_landings': state.owed_landings,
        'sample': None if sample is None else {
            'merge_sha': sample.merge_sha,
            'task_id': sample.task_id,
            'request_id': sample.request_id,
            'first_host': sample.first_host,
            'local': _leg_to_wire(sample.local),
            'remote': _leg_to_wire(sample.remote),
            'remote_moved_to': sample.remote_moved_to,
        },
    }


class DriftStateStore:
    """Where the drift check's state persists: a JSON file, or memory when *path* is None.

    A load never fails: an unreadable file loads the default state, with a
    WARNING for anything but a missing file.
    """

    def __init__(self, path: Path | None) -> None:
        self._path = path
        self._in_memory = DriftCheckState()

    def load(self) -> DriftCheckState:
        if self._path is None:
            return self._in_memory
        try:
            return _state_from_wire(json.loads(self._path.read_text()))
        except FileNotFoundError:
            return DriftCheckState()
        except (OSError, KeyError, TypeError, ValueError) as exc:
            logger.warning(
                'Drift check state at %s is unreadable (%s: %s); starting from no owed check',
                self._path, type(exc).__name__, exc,
            )
            return DriftCheckState()

    def save(self, state: DriftCheckState) -> None:
        if self._path is None:
            self._in_memory = state
            return
        atomic_write_text(self._path, json.dumps(_state_to_wire(state), sort_keys=True), mkdir=True)
