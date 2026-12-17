"""Unwrap a ``manifest_stamping`` envelope whose batch derives exactly one existing sidecar."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any


def sole_sidecar_report(
    envelope: Mapping[str, Any] | None,
    *,
    sidecar_not_found: Mapping[str, Any] | None = None,
) -> Mapping[str, Any]:
    """The one per-sidecar report of *envelope*, which holds nothing else.

    *sidecar_not_found* is the envelope's expected ``sidecar_not_found``
    value; when omitted, the envelope must carry none.
    """
    assert envelope is not None, 'stamper returned the no-op None for a live sidecar'
    expected_rest: dict[str, Any] = {'errors': []}
    if sidecar_not_found is not None:
        expected_rest['sidecar_not_found'] = sidecar_not_found
    assert {key: value for key, value in envelope.items() if key != 'sidecars'} == expected_rest, (
        envelope
    )
    (sidecar_report,) = envelope['sidecars']
    return sidecar_report
