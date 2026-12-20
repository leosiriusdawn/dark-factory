"""Read fused-memory's related-note previews out of a search reply and place each one in the briefing.

PRD ``plans/write-triage-shadow-prd.md`` §3, leaf δ2. fused-memory shows a
separate standalone warning beside the earlier record it qualifies, in a
labelled ``related_notes`` field on that record's result
(``fused-memory/src/fused_memory/server/related_notes.py::project_related_notes``).
The wire names here are copies, because the orchestrator has no runtime
dependency on fused-memory; the recorded replies under
``orchestrator/tests/fixtures/related_notes/`` pin them (see their ``PROVENANCE.md``).
"""

from __future__ import annotations

RELATED_NOTES_KEY = 'related_notes'
"""The result field that carries a record's previews."""
