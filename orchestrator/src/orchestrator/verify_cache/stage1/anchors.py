"""Turn a stage-1 table's site into a site F1 accepts, or keep F1's refusal as a value.

A row F1 cannot represent is then a row that is not fileable, never an exception out of a table (I19).
"""

from __future__ import annotations

from dataclasses import dataclass

from orchestrator.verify_cache.defect_filing import ChildReadSite, CodeSite


@dataclass(frozen=True)
class UnanchorableCodeSite:
    """A code site F1 cannot write as an anchor, with F1's refusal."""

    anchor: str
    refusal: str

    @property
    def reason(self) -> str:
        return f'F1 cannot write this code site as an anchor: {self.refusal}'


@dataclass(frozen=True)
class UnanchorableChildRead:
    """A file a child reads whose site F1 cannot write as an anchor, with F1's refusal."""

    program: str
    path: str
    refusal: str

    @property
    def reason(self) -> str:
        return f'F1 cannot write this child read as a site: {self.refusal}'


def code_site(anchor: str) -> CodeSite | UnanchorableCodeSite:
    try:
        return CodeSite(anchor)
    except ValueError as exc:
        return UnanchorableCodeSite(anchor, str(exc))


def child_read_site(program: str, path: str) -> ChildReadSite | UnanchorableChildRead:
    try:
        return ChildReadSite(program, path)
    except ValueError as exc:
        return UnanchorableChildRead(program, path, str(exc))
