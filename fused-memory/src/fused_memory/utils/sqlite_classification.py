"""The sqlite3 classification of an exception: the error name and code the
sqlite3 module sets on the errors it raises.

It lives below every package that records it: ``models/reconciliation.py::RunError``
stores it, ``recon_state/journal.py`` decodes it from a stored run row, and
``reconciliation/sqlite_failures.py`` logs it. Neither of the first two may import
the ``fused_memory.reconciliation`` package
(``fused-memory/tests/test_recon_state_package_imports.py``).
plans/recon-sqlite-database-locked-rca-2026-09-16.md says what the values mean.
"""

from __future__ import annotations

from typing import Final

SQLITE_CLASSIFICATION_KEYS: Final = ('sqlite_errorname', 'sqlite_errorcode')
"""The keys of :func:`sqlite_classification`'s dict, in the order it writes them."""


def sqlite_classification(exc: BaseException) -> dict[str, object]:
    """*exc*'s sqlite3 error name and code, each None for an exception the
    sqlite3 module did not raise."""
    return {key: getattr(exc, key, None) for key in SQLITE_CLASSIFICATION_KEYS}
