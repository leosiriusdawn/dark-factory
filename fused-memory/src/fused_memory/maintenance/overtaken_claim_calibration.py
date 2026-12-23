"""Calibration records, and whether each claim kind may write.

Contract: ``plans/fused-recall-relations-and-routes-prd.md`` C7, "Shadow and
switch-on". A calibration record is an entry in the tracked file
:data:`CALIBRATION_PATH`. It holds:

- the claim kind and the adjudicator identity (model, prompt hash);
- how many verdicts were rated, and the agreement;
- the share of overtaken verdicts observed, and the band around it;
- who ruled, and when.

Only leaf λ creates that file, from gate θ's ruling, so its absence means "no
records". A kind writes only when its switch is on and a record matches the
adjudicator's current identity; :func:`write_standing` says which case holds.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any

from fused_memory.maintenance.overtaken_claim_adjudicator import AdjudicatorIdentity
from fused_memory.maintenance.overtaken_claim_candidates import ClaimKind

CALIBRATION_PATH = (
    Path(__file__).resolve().parents[3] / 'calibration' / 'overtaken_claims_calibration.json'
)

RECORDS_KEY = 'records'


class CalibrationFieldInvalid(ValueError):
    def __init__(self, field: str, value: Any, rule: str) -> None:
        self.field = field
        super().__init__(f'{field}={value!r}: {rule}')


def _require(ok: bool, field: str, value: Any, rule: str) -> None:
    if not ok:
        raise CalibrationFieldInvalid(field, value, rule)


def _is_share(value: Any) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool) and 0 <= value <= 1


@dataclass(frozen=True)
class CalibrationRecord:
    kind: ClaimKind
    model: str
    prompt_sha256: str
    rated: int
    agreement: float
    overtaken_share: float
    overtaken_share_band: tuple[float, float]
    ruled_by: str
    ruled_at: str

    def __post_init__(self) -> None:
        _require(isinstance(self.kind, ClaimKind), 'kind', self.kind, 'is not a claim kind')
        for name in ('model', 'prompt_sha256', 'ruled_by', 'ruled_at'):
            value = getattr(self, name)
            _require(isinstance(value, str) and bool(value), name, value, 'is not a non-empty string')
        _require(
            isinstance(self.rated, int) and not isinstance(self.rated, bool) and self.rated >= 0,
            'rated', self.rated, 'is not a count',
        )
        for name in ('agreement', 'overtaken_share'):
            _require(_is_share(getattr(self, name)), name, getattr(self, name), 'is not in [0, 1]')
        band = self.overtaken_share_band
        _require(
            isinstance(band, tuple) and len(band) == 2 and all(_is_share(end) for end in band)
            and band[0] <= band[1],
            'overtaken_share_band', band, 'is not a [low, high] pair in [0, 1] with low <= high',
        )

    @property
    def identity(self) -> AdjudicatorIdentity:
        return AdjudicatorIdentity(model=self.model, prompt_sha256=self.prompt_sha256)


_FIELDS = tuple(CalibrationRecord.__dataclass_fields__)


class CalibrationFileInvalid(Exception):
    def __init__(
        self, path: Path, detail: str, *, entry_index: int | None = None, field: str | None = None,
    ) -> None:
        self.path = path
        self.entry_index = entry_index
        self.field = field
        where = '' if entry_index is None else f' at {RECORDS_KEY}[{entry_index}]'
        super().__init__(f'calibration file {path} is invalid{where}: {detail}')


def _record(path: Path, index: int, entry: Any) -> CalibrationRecord:
    if not isinstance(entry, Mapping):
        raise CalibrationFileInvalid(path, f'{entry!r} is not an object', entry_index=index)
    for name in _FIELDS:
        if name not in entry:
            raise CalibrationFileInvalid(
                path, f'{name} is missing', entry_index=index, field=name,
            )
    values = dict(entry)
    try:
        values['kind'] = ClaimKind(values['kind'])
    except ValueError:
        raise CalibrationFileInvalid(
            path, f'kind={entry["kind"]!r} is not a claim kind', entry_index=index, field='kind',
        ) from None
    band = values['overtaken_share_band']
    values['overtaken_share_band'] = tuple(band) if isinstance(band, list) else band
    try:
        return CalibrationRecord(**{name: values[name] for name in _FIELDS})
    except CalibrationFieldInvalid as exc:
        raise CalibrationFileInvalid(path, str(exc), entry_index=index, field=exc.field) from exc


def load_calibration(path: Path = CALIBRATION_PATH) -> tuple[CalibrationRecord, ...]:
    """The records in *path*; none when it does not exist. A malformed file raises."""
    try:
        text = path.read_text(encoding='utf-8')
    except FileNotFoundError:
        return ()
    try:
        document = json.loads(text)
    except json.JSONDecodeError as exc:
        raise CalibrationFileInvalid(path, f'not JSON: {exc}') from exc
    if not isinstance(document, Mapping) or not isinstance(document.get(RECORDS_KEY), list):
        raise CalibrationFileInvalid(path, f'not an object holding a {RECORDS_KEY} list')
    return tuple(_record(path, index, entry) for index, entry in enumerate(document[RECORDS_KEY]))


class WriteStanding(StrEnum):
    WRITES_OFF = 'writes_off'
    ALLOWED = 'allowed'
    IDENTITY_UNMATCHED = 'identity_unmatched'
    UNCALIBRATED = 'uncalibrated'


@dataclass(frozen=True)
class KindStanding:
    """Whether *kind* may write, the record that allows it, and every identity
    the records hold for *kind*."""

    kind: ClaimKind
    standing: WriteStanding
    record: CalibrationRecord | None
    recorded_identities: tuple[AdjudicatorIdentity, ...] = ()

    @property
    def withholds(self) -> bool:
        """The kind's writes are on, but no record holds the adjudicator's current identity."""
        return self.standing in {WriteStanding.IDENTITY_UNMATCHED, WriteStanding.UNCALIBRATED}


def write_standing(
    kind: ClaimKind,
    identity: AdjudicatorIdentity,
    *,
    writes_on: bool,
    records: Iterable[CalibrationRecord],
) -> KindStanding:
    own = [record for record in records if record.kind is kind]
    recorded = tuple(record.identity for record in own)
    if not writes_on:
        return KindStanding(kind, WriteStanding.WRITES_OFF, None, recorded)
    matching = next((record for record in own if record.identity == identity), None)
    if matching is not None:
        return KindStanding(kind, WriteStanding.ALLOWED, matching, recorded)
    standing = WriteStanding.IDENTITY_UNMATCHED if own else WriteStanding.UNCALIBRATED
    return KindStanding(kind, standing, None, recorded)
