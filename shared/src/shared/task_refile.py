"""The metadata keys that link a refiled task across projects (task 3124).

A refile (fused-memory's ``refile_task``, wrapped by ``/refile``) moves a
misfiled task into another project: it creates or adopts a destination there
and cancels the source with cancel_reason kind ``refiled``. These two keys are
the link, each a ``"<pid>:<id>"`` ref
(``shared/src/shared/cancel_dispositions.py::qualified_task_ref``).
"""

from __future__ import annotations

from typing import Final

from shared.prd_attribution_core import LinkField

__all__ = ['CROSS_REPO_REFILE_OF_KEY', 'REFILED_AS_KEY']

REFILED_AS_KEY: Final = 'refiled_as'
"""On the cancelled source: the ``"<pid>:<id>"`` of its destination."""

CROSS_REPO_REFILE_OF_KEY: Final = LinkField.CROSS_REPO_REFILE_OF.value
"""On the destination: the ``"<pid>:<id>"`` of its source. It is written in the
same write that creates the destination, so a re-run finds the destination by it.
PRD attribution follows the same key as a lineage link, and its stdlib-only kernel
owns the spelling."""
