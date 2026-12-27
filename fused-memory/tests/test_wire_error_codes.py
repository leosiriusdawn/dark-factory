"""I6 contract: fused-memory's wire-crossing exceptions declare their ``error_type`` codes.

Every :class:`TaskmasterError` class declares an ``McpErrorType`` member, so its
wire code survives a rename or an undeclared subclass (PRD
``plans/review-all-s14-shared-leaves-prd.md`` decision 9, I6, B8).
:data:`WIRE_CODES` spells each code out literally: it pins that declaring the
codes changed nothing on the wire.
"""

from __future__ import annotations

import importlib
import pkgutil
from collections.abc import Callable
from typing import Any

import pytest
from shared.cancel_dispositions import CancelReasonRefusalCode
from shared.declared_files import FilesToModifyRetiredError
from shared.declared_scope import StampViolation
from shared.followup_hold_records import PromotionCause
from shared.followup_items import BundleViolation, FollowupBundleInvalid
from shared.legacy_cancel_reason import LegacyRestampRefusal
from shared.mcp_envelope import McpErrorType, error_envelope, wire_error_type
from shared.task_metadata_wire import WriteModeError

import fused_memory
from fused_memory.backends.defect_records import (
    DefectCreationRefused,
    DefectEventInvalid,
    DefectRefMismatch,
    DefectRefNotLive,
    DefectRefsNotUnique,
    DefectTaskTerminal,
    DefectTransitionRefused,
    DefectWriteRefused,
    StoredDefectRecordsMalformed,
)
from fused_memory.backends.task_backend_errors import (
    AppendUnsupportedFieldError,
    CancelReasonWriteAuthorityError,
    DeclaredScopeWriteAuthorityError,
    DefectRecordsWriteAuthorityError,
    DeferralWriteAuthorityError,
    DependencyCycle,
    DoneProvenanceWriteAuthorityError,
    DuplicateCandidateKeyError,
    FollowupItemsRefusedError,
    IllegalTransitionError,
    LeakedEnvelopeMarkupError,
    LegacyCancelReasonRefusedError,
    MetadataNotAnObjectError,
    MetadataTooDeepError,
    NoFieldsToUpdateError,
    PinnedPriorityRefusedError,
    RiderWriteAuthorityError,
    StatusCensusUnavailable,
    StatusWriteAuthorityError,
    TaskmasterError,
    TaskNotFoundError,
)
from fused_memory.middleware.followup_hold import (
    DuplicateFollowupHolderError,
    FollowupHolderProtectedError,
    HolderEdgeStripRefusedError,
    HolderProtectedError,
    HolderProtection,
    PromotionDeferral,
    PromotionDeferredError,
)
from fused_memory.middleware.path_hold import PathHoldUnavailableError
from fused_memory.middleware.rider_carry import RiderModeNotDelivered

WIRE_CODES: dict[type[BaseException], str] = {
    TaskmasterError: 'TaskmasterError',
    # backends/task_backend_errors.py
    DuplicateCandidateKeyError: 'DuplicateCandidateKeyError',
    LeakedEnvelopeMarkupError: 'LeakedEnvelopeMarkupError',
    TaskNotFoundError: 'TaskNotFoundError',
    StatusWriteAuthorityError: 'StatusWriteAuthorityError',
    DoneProvenanceWriteAuthorityError: 'DoneProvenanceWriteAuthorityError',
    DefectRecordsWriteAuthorityError: 'DefectRecordsWriteAuthorityError',
    DeferralWriteAuthorityError: 'DeferralWriteAuthorityError',
    CancelReasonWriteAuthorityError: 'CancelReasonWriteAuthorityError',
    LegacyCancelReasonRefusedError: 'LegacyCancelReasonRefusedError',
    DeclaredScopeWriteAuthorityError: 'DeclaredScopeWriteAuthorityError',
    PinnedPriorityRefusedError: 'PinnedPriorityRefusedError',
    RiderWriteAuthorityError: 'RiderWriteAuthorityError',
    FollowupItemsRefusedError: 'FollowupItemsRefusedError',
    DependencyCycle: 'DependencyCycle',
    MetadataNotAnObjectError: 'MetadataNotAnObjectError',
    MetadataTooDeepError: 'MetadataTooDeepError',
    AppendUnsupportedFieldError: 'AppendUnsupportedFieldError',
    NoFieldsToUpdateError: 'NoFieldsToUpdateError',
    IllegalTransitionError: 'IllegalTransitionError',
    StatusCensusUnavailable: 'StatusCensusUnavailable',
    # backends/defect_records.py
    DefectWriteRefused: 'DefectWriteRefused',
    DefectEventInvalid: 'DefectEventInvalid',
    DefectRefMismatch: 'DefectRefMismatch',
    DefectTransitionRefused: 'DefectTransitionRefused',
    DefectRefsNotUnique: 'DefectRefsNotUnique',
    StoredDefectRecordsMalformed: 'StoredDefectRecordsMalformed',
    DefectTaskTerminal: 'DefectTaskTerminal',
    DefectRefNotLive: 'DefectRefNotLive',
    DefectCreationRefused: 'DefectCreationRefused',
    # middleware/followup_hold.py
    DuplicateFollowupHolderError: 'DuplicateFollowupHolderError',
    HolderEdgeStripRefusedError: 'HolderEdgeStripRefusedError',
    FollowupHolderProtectedError: 'FollowupHolderProtectedError',
    HolderProtectedError: 'HolderProtectedError',
    PromotionDeferredError: 'PromotionDeferredError',
    # middleware/path_hold.py
    PathHoldUnavailableError: 'PathHoldUnavailableError',
    # middleware/rider_carry.py
    RiderModeNotDelivered: 'RiderModeNotDelivered',
    # shared/task_metadata_wire.py
    WriteModeError: 'WriteModeError',
    # shared/declared_files.py
    FilesToModifyRetiredError: 'FilesToModifyRetiredError',
}

_SUBCLASSES = [cls for cls in WIRE_CODES if cls is not TaskmasterError]


def _renamed(cls: type[BaseException]) -> type[BaseException]:
    """A subclass of *cls* under another name, with no declaration of its own."""

    class Renamed(cls):
        pass

    Renamed.__name__ = Renamed.__qualname__ = f'Renamed{cls.__name__}'
    return Renamed


def _all_subclasses(cls: type) -> set[type]:
    found: set[type] = set()
    for sub in cls.__subclasses__():
        found.add(sub)
        found |= _all_subclasses(sub)
    return found


def test_the_contract_covers_every_member_of_mcp_error_type() -> None:
    assert len(WIRE_CODES) == len(McpErrorType)
    assert set(WIRE_CODES.values()) == {member.value for member in McpErrorType}


@pytest.mark.parametrize('cls', list(WIRE_CODES), ids=lambda cls: cls.__name__)
def test_each_class_renders_its_wire_code(cls: type[BaseException]) -> None:
    assert wire_error_type(cls.__new__(cls)) == WIRE_CODES[cls]


@pytest.mark.parametrize('cls', _SUBCLASSES, ids=lambda cls: cls.__name__)
def test_a_renamed_subclass_keeps_its_declared_wire_code(cls: type[BaseException]) -> None:
    renamed = _renamed(cls)

    assert renamed.__name__ != WIRE_CODES[cls]
    assert wire_error_type(renamed.__new__(renamed)) == WIRE_CODES[cls]


def test_an_undeclared_direct_subclass_is_refused_at_class_creation() -> None:
    with pytest.raises(TypeError) as refused:
        type('UndeclaredRefusal', (TaskmasterError,), {})

    message = str(refused.value)
    assert 'UndeclaredRefusal' in message
    assert 'error_type' in message
    assert 'McpErrorType' in message


def test_a_direct_subclass_that_declares_its_code_is_accepted() -> None:
    declared = type(
        'DeclaredRefusal', (TaskmasterError,), {'error_type': McpErrorType.TASK_NOT_FOUND},
    )

    assert error_envelope(declared('TASKMASTER_TOOL_ERROR', 'gone'))['error_type'] == 'TaskNotFoundError'


#: Modules the census does not import, for an import-time side effect on the
#: test process: ``server.main`` calls ``load_dotenv()`` at import (task 10130's
#: debt). A package's ``__main__`` module is a program entry point and is
#: skipped by name as well. A class defined in a skipped module is outside the census.
_CENSUS_SKIPPED_MODULES = frozenset({'fused_memory.server.main'})


def _refuse_unimportable(name: str) -> None:
    """Fail the census on a package it cannot import; ``walk_packages`` would otherwise skip it silently."""
    raise AssertionError(f'the census could not import {name}')


def _import_every_fused_memory_module() -> None:
    for info in pkgutil.walk_packages(fused_memory.__path__, 'fused_memory.', onerror=_refuse_unimportable):
        if info.name in _CENSUS_SKIPPED_MODULES or info.name.rpartition('.')[2] == '__main__':
            continue
        importlib.import_module(info.name)


def test_every_fused_memory_subclass_is_in_the_contract() -> None:
    """A subclass of an already-declared class inherits its parent's code, past the class-creation guard; this census catches it."""
    _import_every_fused_memory_module()

    first_party = {
        cls for cls in _all_subclasses(TaskmasterError) if cls.__module__.startswith('fused_memory.')
    }

    assert first_party - set(WIRE_CODES) == set()


_ERROR_DICT_CASES: list[tuple[type[TaskmasterError | WriteModeError], Callable[[type[Any]], Any]]] = [
    (
        LegacyCancelReasonRefusedError,
        lambda cls: cls('42', LegacyRestampRefusal.NOT_CANCELLED, status='pending'),
    ),
    (
        DeclaredScopeWriteAuthorityError,
        lambda cls: cls('42', StampViolation.ALTERED, stored={'files': ['a.py']}),
    ),
    (
        PinnedPriorityRefusedError,
        lambda cls: cls('42', "priority='pinned' is effective-only"),
    ),
    (
        RiderWriteAuthorityError,
        lambda cls: cls('42', ('rider_of',)),
    ),
    (
        FollowupItemsRefusedError,
        lambda cls: cls(FollowupBundleInvalid(BundleViolation.ITEM_COUNT, 'got 6 items')),
    ),
    (
        DependencyCycle,
        lambda cls: cls('add_dependency', (9301, 9288, 9290, 9301)),
    ),
    (
        HolderEdgeStripRefusedError,
        lambda cls: cls(task_id='50', holder_id='9', agent_id='orchestrator'),
    ),
    (
        FollowupHolderProtectedError,
        lambda cls: cls(
            holder_id='9', protection=HolderProtection.STATUS, attempted_status='cancelled', held_count=2,
        ),
    ),
    (
        HolderProtectedError,
        lambda cls: cls(
            holder_id='9', marker='core_holder', protection=HolderProtection.STATUS,
            attempted_status='done', held_count=3,
        ),
    ),
    (
        PromotionDeferredError,
        lambda cls: cls(
            task_id='50', holder_id='9', cause=PromotionCause.HUMAN,
            deferral=PromotionDeferral(guard='finding_set', reason='a sibling is still open'),
        ),
    ),
    (
        PathHoldUnavailableError,
        lambda cls: cls(project_id='proj', paths_file='held-paths.txt', reason='it is missing'),
    ),
    (
        WriteModeError,
        lambda cls: cls('metadata_mode_required', value=None),
    ),
]


@pytest.mark.parametrize(
    ('cls', 'build'), _ERROR_DICT_CASES, ids=[cls.__name__ for cls, _ in _ERROR_DICT_CASES],
)
def test_to_error_dict_reports_the_declared_code(
    cls: type[TaskmasterError | WriteModeError], build: Callable[[type[Any]], Any],
) -> None:
    error = build(_renamed(cls))

    assert error.to_error_dict()['error_type'] == WIRE_CODES[cls]


class RenamedCancelReasonRefusal(CancelReasonWriteAuthorityError):
    """A different class name and no declaration of its own."""


def test_cancel_reason_to_error_dict_keeps_its_refusal_code() -> None:
    error = RenamedCancelReasonRefusal('42')

    assert error.to_error_dict()['error_type'] == CancelReasonRefusalCode.WRITE_AUTHORITY.error_type
    assert wire_error_type(error) == 'CancelReasonWriteAuthorityError'
