"""The ``narrow_merge_gate`` config section: whether the docs/comments merge gate may narrow, and which paths are prose.

Rationale and the command set: docs/narrow-merge-gate.md.
"""
from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field


class NarrowCommandSet(BaseModel):
    """One narrow command per executor slot; an empty slot runs nothing."""

    model_config = ConfigDict(extra='forbid', frozen=True)

    test_command: str | None = Field(default=None, description='The command run in the test slot.')
    lint_command: str | None = Field(default=None, description='The command run in the lint slot.')
    type_check_command: str | None = Field(default=None, description='The command run in the type-check slot.')


class NarrowGlobalCommands(BaseModel):
    """The narrow command sets of a project that registers no module_configs."""

    model_config = ConfigDict(extra='forbid')

    docs: NarrowCommandSet = Field(
        default_factory=NarrowCommandSet,
        description='Run verbatim by every narrow merge of a project with no module_configs.',
    )
    comments: NarrowCommandSet = Field(
        default_factory=NarrowCommandSet,
        description=(
            'Chained after the docs command in the same slot for a comments-only merge; a command carrying '
            '--workspace is scoped to the crates owning the changed .rs files.'
        ),
    )


class NarrowMergeGateConfig(BaseModel):
    """The narrow merge gate's knobs; off, it changes nothing about any merge verify."""

    model_config = ConfigDict(extra='forbid')

    enabled: bool = Field(
        default=False,
        description='True lets a docs-only or comments-only merge run the narrow command set instead of the full gate.',
    )
    reverify_docs_delta: bool = Field(
        default=False,
        description=(
            'True lets a request whose verified tree was moved under by a docs-only change of main run the '
            'docs checks on its rebased tree instead of the full gate; it takes effect only while enabled is true.'
        ),
    )
    docs_paths: list[str] = Field(
        default_factory=list,
        description="Repo-relative globs of prose files; '*' stays within one path segment and '**' spans any depth.",
    )
    global_commands: NarrowGlobalCommands = Field(
        default_factory=NarrowGlobalCommands,
        description='The narrow command set of a project with no module_configs; ignored while any module is registered.',
    )
