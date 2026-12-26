"""The wire form of a narrow merge-gate decision, carried to a remote verify host (task 14033).

A narrow decision dispatched to a remote rides ``verify_runner.py::MergeVerifySpec.narrow_gate``.
The remote decodes it with :meth:`NarrowGateWire.decision` and runs exactly that plan, over the
registry entries :attr:`NarrowGateWire.modules` names (docs/narrow-merge-gate.md).

``VerifyPlan.to_dict`` is a record format and drops ``VerifyCmd.tool_version``, so it cannot be
the transport. The codec here is lossless: its ``VerifyCmd`` half is driven by
``dataclasses.fields(VerifyCmd)``, so a field added there rides the wire without an edit here.
The ``PlannedRun`` and ``VerifyPlan`` halves name their fields by hand; their decoders refuse a key
the class lacks, and test_narrow_gate_wire.py pins that the encoders emit every field the class has.
"""
from __future__ import annotations

import dataclasses
import functools
import typing
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Any

from orchestrator.config import ModuleConfig
from orchestrator.narrow_gate_class import GateClassification, MergeGateResolution
from orchestrator.narrow_gate_plan import NarrowGateDecision
from orchestrator.verify_cmd import VerifyCmd
from orchestrator.verify_plan import (
    PlannedRun,
    ScopeKind,
    ScreenNote,
    VerifyPlan,
    executed_module_prefixes,
)
from orchestrator.verify_selection import SelectionReason, SelectorContext
from orchestrator.verify_spec_shared import VerifyCommand


@dataclass(frozen=True)
class NarrowGateWire:
    """A narrow decision as a remote receives it: the plan, and the registry entries it executes.

    *modules* are the dispatcher's registry entries whose prefix the plan executes, or () for the
    global form, whose one ModuleConfig the remote builds from the plan itself.
    """

    resolution: MergeGateResolution
    plan: VerifyPlan
    changed_paths: tuple[str, ...]
    modules: tuple[VerifyCommand, ...]

    def __post_init__(self) -> None:
        if not self.resolution.is_narrow:
            raise ValueError(f'a narrow gate wire carries a narrow resolution; got {self.resolution.value}')

    @classmethod
    def of(cls, decision: NarrowGateDecision, registry: Sequence[ModuleConfig]) -> NarrowGateWire:
        """*decision* with the entries of *registry* its plan executes."""
        if decision.plan is None:
            raise ValueError(f'a {decision.resolution.value} decision has no plan to carry')
        executed = executed_module_prefixes(decision.plan)
        return cls(
            resolution=decision.resolution,
            plan=decision.plan,
            changed_paths=tuple(decision.changed_paths),
            modules=tuple(VerifyCommand.from_module_config(mc) for mc in registry if mc.prefix in executed),
        )

    def decision(self) -> NarrowGateDecision:
        return NarrowGateDecision(GateClassification(self.resolution), self.plan, self.changed_paths)

    def to_dict(self) -> dict[str, Any]:
        return {
            'resolution': self.resolution.value,
            'plan': {
                'runs': [_run_to_wire(run) for run in self.plan.runs],
                'needs_pipeline_guard_check': self.plan.needs_pipeline_guard_check,
                'screen_notes': [[note.check, note.message] for note in self.plan.screen_notes],
                'selector': None if self.plan.selector is None else self.plan.selector.to_dict(),
            },
            'changed_paths': list(self.changed_paths),
            'modules': [module.to_dict() for module in self.modules],
        }

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> NarrowGateWire:
        plan = d['plan']
        _refuse_unknown_fields(plan, VerifyPlan)
        return cls(
            resolution=MergeGateResolution(d['resolution']),
            plan=VerifyPlan(
                runs=tuple(_run_from_wire(run) for run in plan['runs']),
                needs_pipeline_guard_check=plan['needs_pipeline_guard_check'],
                screen_notes=tuple(ScreenNote(check, message) for check, message in plan['screen_notes']),
                selector=None if plan['selector'] is None else SelectorContext.from_dict(plan['selector']),
            ),
            changed_paths=tuple(d['changed_paths']),
            modules=tuple(VerifyCommand.from_dict(module) for module in d['modules']),
        )


def _run_to_wire(run: PlannedRun) -> dict[str, Any]:
    return {
        'module_prefix': run.module_prefix,
        'cmd': None if run.cmd is None else _cmd_to_wire(run.cmd),
        'scope_kind': run.scope_kind.value,
        'reason': run.reason,
        'scoped_targets': list(run.scoped_targets),
        'kept_by': [[target, reason.value] for target, reason in run.kept_by],
        'excluded_targets': list(run.excluded_targets),
        'trimmed_exclusions': run.trimmed_exclusions,
    }


def _run_from_wire(d: Mapping[str, Any]) -> PlannedRun:
    _refuse_unknown_fields(d, PlannedRun)
    cmd = d['cmd']
    return PlannedRun(
        module_prefix=d['module_prefix'],
        cmd=None if cmd is None else _cmd_from_wire(cmd),
        scope_kind=ScopeKind(d['scope_kind']),
        reason=d['reason'],
        scoped_targets=tuple(d['scoped_targets']),
        kept_by=tuple((target, SelectionReason(reason)) for target, reason in d['kept_by']),
        excluded_targets=tuple(d['excluded_targets']),
        trimmed_exclusions=d['trimmed_exclusions'],
    )


def _cmd_to_wire(cmd: VerifyCmd) -> dict[str, Any]:
    return {field.name: _value_to_wire(getattr(cmd, field.name)) for field in dataclasses.fields(VerifyCmd)}


def _value_to_wire(value: Any) -> Any:
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, tuple):
        return list(value)
    if isinstance(value, Mapping):
        return dict(value)
    return value


def _refuse_unknown_fields(d: Mapping[str, Any], cls: type) -> None:
    unknown = sorted(set(d) - {field.name for field in dataclasses.fields(cls)})
    if unknown:
        raise ValueError(f'a wire {cls.__name__} names fields {cls.__name__} lacks: {unknown!r}')


def _cmd_from_wire(d: Mapping[str, Any]) -> VerifyCmd:
    _refuse_unknown_fields(d, VerifyCmd)
    enums = _enum_fields()
    decoded: dict[str, Any] = {
        name: enums[name](value) if name in enums and value is not None
        else tuple(value) if isinstance(value, list)
        else value
        for name, value in d.items()
    }
    return VerifyCmd(**decoded)


@functools.cache
def _enum_fields() -> Mapping[str, type[Enum]]:
    """The VerifyCmd fields whose annotation is an Enum class, decoded back to their members."""
    hints = typing.get_type_hints(VerifyCmd)
    return {
        field.name: hint
        for field in dataclasses.fields(VerifyCmd)
        if isinstance(hint := hints[field.name], type) and issubclass(hint, Enum)
    }
