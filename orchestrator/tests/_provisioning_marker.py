"""A stand-in provisioning command that records the verify role a tree was provisioned under.

``PROVISION`` replaces the deployed ``uv sync --all-packages && npm ci`` as a
config's ``verify_cold_preprovision_command``; ``provisioned_role`` reads back
what it left in the tree.
"""

from __future__ import annotations

from pathlib import Path

PROVISIONED = '.provisioned'
PROVISION = f'printf %s "$DF_VERIFY_ROLE" > {PROVISIONED}'


def provisioned_role(tree: Path) -> str | None:
    """The verify role *tree* was provisioned under, or None if it never was."""
    marker = tree / PROVISIONED
    return marker.read_text() if marker.exists() else None
