"""What a merge gate measured, or why it could not, and what the gate then does.

A probe that could not answer returns ``Unmeasurable`` rather than a value that
reads as a clean pass. One table decides what each such arm means.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import ClassVar, Generic, Literal, TypeAlias, TypeVar

T = TypeVar('T')

STDERR_TAIL_CHARS = 400


class GateId(StrEnum):
    drop_guard = 'drop_guard'
    plan_files_touched = 'plan_files_touched'
    already_landed = 'already_landed'
    post_merge_equivalence = 'post_merge_equivalence'
    post_merge_pyright = 'post_merge_pyright'
    rebase_delta_overlap = 'rebase_delta_overlap'
    finalize = 'finalize'


class ProbeId(StrEnum):
    """One member per return-code or exception arm of a gate; ``gate`` is the gate it belongs to."""

    gate: GateId

    def __new__(cls, value: str, gate: GateId) -> ProbeId:
        member = str.__new__(cls, value)
        member._value_ = value
        member.gate = gate
        return member

    drop_guard_second_parent = 'drop_guard.second_parent', GateId.drop_guard
    drop_guard_merge_base = 'drop_guard.merge_base', GateId.drop_guard
    drop_guard_branch_diff = 'drop_guard.branch_diff', GateId.drop_guard
    drop_guard_deletion_diff = 'drop_guard.deletion_diff', GateId.drop_guard
    drop_guard_rename_pairs = 'drop_guard.rename_pairs', GateId.drop_guard
    drop_guard_delta_survival = 'drop_guard.delta_survival', GateId.drop_guard

    equivalence_rev_parse_head = 'equivalence.rev_parse_head', GateId.post_merge_equivalence
    equivalence_merge_base = 'equivalence.merge_base', GateId.post_merge_equivalence
    equivalence_branch_diff = 'equivalence.branch_diff', GateId.post_merge_equivalence
    equivalence_main_diff = 'equivalence.main_diff', GateId.post_merge_equivalence
    equivalence_rename_pairs = 'equivalence.rename_pairs', GateId.post_merge_equivalence
    equivalence_delta_survival = 'equivalence.delta_survival', GateId.post_merge_equivalence
    equivalence_scoped_diff = 'equivalence.scoped_diff', GateId.post_merge_equivalence

    finalize_second_parent = 'finalize.second_parent', GateId.finalize
    finalize_linearity = 'finalize.linearity', GateId.finalize

    pyright_infra = 'pyright.infra', GateId.post_merge_pyright
    pyright_timeout = 'pyright.timeout', GateId.post_merge_pyright

    overlap_rebased_from_missing = 'overlap.rebased_from_missing', GateId.rebase_delta_overlap
    overlap_rev_parse_head = 'overlap.rev_parse_head', GateId.rebase_delta_overlap
    overlap_merge_base = 'overlap.merge_base', GateId.rebase_delta_overlap
    overlap_branch_diff = 'overlap.branch_diff', GateId.rebase_delta_overlap
    overlap_onto_diff = 'overlap.onto_diff', GateId.rebase_delta_overlap

    already_landed_count = 'already_landed.count', GateId.already_landed
    already_landed_count_parse = 'already_landed.count_parse', GateId.already_landed
    already_landed_subject = 'already_landed.subject', GateId.already_landed
    already_landed_touched_set = 'already_landed.touched_set', GateId.already_landed
    already_landed_wrapper = 'already_landed.wrapper', GateId.already_landed

    plan_files_rev_parse_head = 'plan_files.rev_parse_head', GateId.plan_files_touched
    plan_files_touched_set = 'plan_files.touched_set', GateId.plan_files_touched
    plan_files_ls_tree = 'plan_files.ls_tree', GateId.plan_files_touched
    plan_files_tree_listing = 'plan_files.tree_listing', GateId.plan_files_touched
    plan_files_rename_pair = 'plan_files.rename_pair', GateId.plan_files_touched
    plan_files_history = 'plan_files.history', GateId.plan_files_touched
    plan_files_recheck_rev_parse_head = (
        'plan_files.recheck_rev_parse_head', GateId.plan_files_touched,
    )


@dataclass(frozen=True)
class Measured(Generic[T]):
    """Every git step the probe depends on answered; *value* may be a negative."""

    value: T
    measured: ClassVar[Literal[True]] = True


@dataclass(frozen=True)
class Unmeasurable:
    """A probe could not answer; ``rc`` is None when it raised instead of exiting.

    ``stderr`` may be passed whole: only its tail is kept.
    """

    probe: ProbeId
    reason: str
    rc: int | None
    stderr: str
    measured: ClassVar[Literal[False]] = False

    def __post_init__(self) -> None:
        object.__setattr__(self, 'stderr', self.stderr.strip()[-STDERR_TAIL_CHARS:])


GateMeasurement: TypeAlias = Measured[T] | Unmeasurable


class OnUnmeasured(StrEnum):
    """What a gate does in place of an answer it could not measure."""

    pass_ = 'pass'  # no finding
    flag = 'flag'  # a finding, as if the probe had confirmed one
    recheck = 'recheck'  # the gate's own re-measure path
