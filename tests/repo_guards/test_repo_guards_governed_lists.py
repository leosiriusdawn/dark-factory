"""The governed exception lists of tests/repo_guards/, declared under INV-12.

Each binding below is a declaration in the sense of
``plans/inv12-exceptions-owned-or-ratified-prd.md`` D4/D5: it names a list,
states the rule a new entry is judged against, and reads its keys from the
live container, so a container that grows an entry fails this suite at
collection until the new entry has a disposition.
"""

import config_dir_archival_allowlist
import governed_list_agreement
import loop_blocking_allowlist
import pytest
import shared_leaf_spellings_allowlist
import silent_fallthrough_allowlist
import test_design_invariants_consistency as design_invariants_consistency
from occurrence_keys import occurrence_keys
from shared.governed_exceptions import (
    Debt,
    Disposition,
    Policy,
    TaskRef,
    TicketRef,
    governed_exceptions,
)

pytestmark = [pytest.mark.whole_tree_guard]


DESIGN_INVARIANT_PINNED_SITES_LIST = governed_exceptions(
    'tests.repo_guards.test_design_invariants_consistency.PINNED_SITES',
    'A file whose relationship to the design-invariant family is pinned in that '
    'module instead of being flagged as an unregistered enumeration site.',
    sorted(design_invariants_consistency.PINNED_SITES),
    dispositions={
        'docs/legibility/design-invariants-fixtures.md': Policy('inv12-design-invariants-fixture-corpus'),
        'skills/prd/references/gates.md': Policy('inv12-g7-trigger-shape-fallback'),
        'orchestrator/src/orchestrator/agents/code_quality.md': Policy('inv12-code-quality-invariant-mapping'),
    },
)


_UNARCHIVED_CONFIG_DIR_SITES = tuple(
    site
    for site in config_dir_archival_allowlist.AUDITED_SITES
    if site['disposition'] != config_dir_archival_allowlist.ARCHIVED
)

CONFIG_DIR_ARCHIVAL_EXCEPTIONS = governed_exceptions(
    'tests.repo_guards.config_dir_archival_allowlist.AUDITED_SITES',
    'A TaskConfigDir construction site whose dir is destroyed without its transcripts '
    'being archived first, either by design or as a recorded gap.',
    occurrence_keys((site['path'], site['qualname']) for site in _UNARCHIVED_CONFIG_DIR_SITES),
    default=Policy('inv12-config-dir-unarchived-by-design'),
    default_covers=4,
)


LOOP_BLOCKING_LEDGER = governed_exceptions(
    'tests.repo_guards.loop_blocking_allowlist.AUDITED_SITES',
    'A coroutine call site in fused-memory/src that reaches a blocking primitive on the '
    'event loop thread, tolerated by the INV-8 loop-blocking gate with a recorded '
    'justification until it is offloaded.',
    occurrence_keys(row[:3] for row in loop_blocking_allowlist.AUDITED_SITES),
    dispositions={
        'fused-memory/src/fused_memory/middleware/task_curator.py::TaskCurator._invoke_curator::2be781b317a0': Debt(TaskRef(7572)),
        'fused-memory/src/fused_memory/server/main.py::run_server::91313b9744f3': Debt(TaskRef(10518)),
        'fused-memory/src/fused_memory/server/main.py::run_server::8a884f86a26c': Debt(TaskRef(7572)),
        'fused-memory/src/fused_memory/server/main.py::run_server::f6a7ff40db1f': Debt(TaskRef(7572)),
        'fused-memory/src/fused_memory/server/main.py::run_server::43c97372205c': Debt(TaskRef(7572)),
        'fused-memory/src/fused_memory/server/tools.py::create_mcp_server.get_tasks::81d0d2709341': Debt(TaskRef(9822)),
        'fused-memory/src/fused_memory/server/tools.py::create_mcp_server.get_statuses::81d0d2709341': Debt(TaskRef(9822)),
        'fused-memory/src/fused_memory/server/tools.py::create_mcp_server.get_external_statuses._read_statuses::81d0d2709341': Debt(TaskRef(9822)),
        'fused-memory/src/fused_memory/server/tools.py::create_mcp_server.set_task_status::81d0d2709341': Debt(TaskRef(9822)),
        'fused-memory/src/fused_memory/server/tools.py::create_mcp_server.set_task_claimant::81d0d2709341': Debt(TaskRef(9822)),
        'fused-memory/src/fused_memory/server/tools.py::create_mcp_server.submit_task::81d0d2709341': Debt(TaskRef(9822)),
        'fused-memory/src/fused_memory/server/tools.py::create_mcp_server.resolve_ticket::81d0d2709341': Debt(TaskRef(9822)),
        'fused-memory/src/fused_memory/server/tools.py::create_mcp_server.list_tickets::81d0d2709341': Debt(TaskRef(9822)),
        'fused-memory/src/fused_memory/server/tools.py::create_mcp_server.search_tasks::81d0d2709341': Debt(TaskRef(9822)),
        'fused-memory/src/fused_memory/server/tools.py::create_mcp_server.commit_planning::81d0d2709341': Debt(TaskRef(9822)),
        'fused-memory/src/fused_memory/server/tools.py::create_mcp_server.update_task::81d0d2709341': Debt(TaskRef(9822)),
        'fused-memory/src/fused_memory/server/tools.py::create_mcp_server.remove_task::81d0d2709341': Debt(TaskRef(9822)),
        'fused-memory/src/fused_memory/server/tools.py::create_mcp_server.add_dependency::81d0d2709341': Debt(TaskRef(9822)),
        'fused-memory/src/fused_memory/server/tools.py::create_mcp_server.remove_dependency::81d0d2709341': Debt(TaskRef(9822)),
        'fused-memory/src/fused_memory/server/tools.py::create_mcp_server.set_task_priority_override::81d0d2709341': Debt(TaskRef(9822)),
        'fused-memory/src/fused_memory/server/tools.py::create_mcp_server.clear_task_priority_override::81d0d2709341': Debt(TaskRef(9822)),
        'fused-memory/src/fused_memory/server/tools.py::create_mcp_server.reorder_pin_queue::81d0d2709341': Debt(TaskRef(9822)),
        'fused-memory/src/fused_memory/server/tools.py::create_mcp_server.get_pin_queue::81d0d2709341': Debt(TaskRef(9822)),
        'fused-memory/src/fused_memory/server/tools.py::create_mcp_server.get_scheduler_state::81d0d2709341': Debt(TaskRef(9822)),
        'fused-memory/src/fused_memory/server/tools.py::create_mcp_server.get_scheduler_events::81d0d2709341': Debt(TaskRef(9822)),
        'fused-memory/src/fused_memory/server/tools.py::create_mcp_server.request_park_eviction::81d0d2709341': Debt(TaskRef(9822)),
        'fused-memory/src/fused_memory/server/tools.py::create_mcp_server.request_park_eviction::a0b1b5c60eed': Debt(TaskRef(7572)),
        'fused-memory/src/fused_memory/services/overreach_shadow.py::OverreachShadowStore.open_read_only::fa698adde643': Debt(TaskRef(7572)),
    },
)

SHARED_LEAF_SPELLING_DEBT = governed_exceptions(
    'tests.repo_guards.shared_leaf_spellings_allowlist.DEBT_SITES',
    'A string constant or shell line spelling a shared-leaf fact outside its home module, '
    'tolerated until its owner repoints it at that home.',
    shared_leaf_spellings_allowlist.DEBT_SITES,
    dispositions={
        'fused-memory/src/fused_memory/server/tools.py::error-type-literal::CascadeCitationGateRejected': Debt(TicketRef('tkt_0RYE3ZGGGYSTPRKSGHNP73R6MK')),
        'orchestrator/src/orchestrator/t3_mcp_client.py::mcp-initialize-handshake::protocolVersion': Debt(TicketRef('tkt_0RYE3ZCK4C0B5K7YYXTCEVXXK5')),
        'scripts/allowance_reserve_report.py::runs-db-path::data/orchestrator/runs.db': Debt(TicketRef('tkt_0RYE3Z1FMPA0V81N3MF7C7A719')),
        'scripts/query-events.sh::runs-db-path::DB="${1:-$REPO_ROOT/data/orchestrator/runs.db}"': Debt(TicketRef('tkt_0RYE3Z6PAHHVZ93AH75X0FNYDZ')),
        'scripts/restart-orchestrators-unless-task-landed.sh::merge-subject::--grep="Merge ${branch} into ${MAIN_BRANCH}" \\': Debt(TicketRef('tkt_0RYE3Z6PAHHVZ93AH75X0FNYDZ')),
        'scripts/resume_project_scheduler.py::mcp-initialize-handshake::protocolVersion': Debt(TicketRef('tkt_0RYE3ZCK4C0B5K7YYXTCEVXXK5')),
        'scripts/sitting/ownership.py::escalation-queue-path::data/escalations/l2-handover.md': Debt(TicketRef('tkt_0RYE3Z1FMPA0V81N3MF7C7A719')),
        'scripts/verify_host_hygiene.py::tasks-db-path::.taskmaster/tasks/tasks.db': Debt(TicketRef('tkt_0RYE3Z1FMPA0V81N3MF7C7A719')),
        'scripts/watcher-rearm.sh::escalation-queue-path::QUEUE_DIR="$PROJECT_ROOT/data/escalations"': Debt(TicketRef('tkt_0RYE3Z6PAHHVZ93AH75X0FNYDZ')),
        'skills/review-all/scripts/program/return_contract.py::capability-manifest-md-twin-suffix::.capability-manifest.md': Debt(TicketRef('tkt_0RYEBCN3QA7TBHAK9NMQBG6ETN')),
        'skills/review-all/scripts/program/return_contract.py::capability-manifest-sidecar-suffix::.capability-manifest.yaml': Debt(TicketRef('tkt_0RYEBCN3QA7TBHAK9NMQBG6ETN')),
        'skills/review-all/scripts/program/state.py::mcp-initialize-handshake::protocolVersion': Debt(TaskRef(14810)),
    },
)


def _loop_blocking_mismatch(
    key: str, owner: TaskRef | TicketRef | None, override: Disposition | None
) -> str | None:
    expected = None if owner is None else Debt(owner)
    if override == expected:
        return None
    return f'{key}: ledger owner {owner!r}, expected override {expected!r}, found {override!r}'


_OVERRIDE_TYPE_BY_ARCHIVAL_DISPOSITION = {
    config_dir_archival_allowlist.UNARCHIVED_BY_DESIGN: None,
    config_dir_archival_allowlist.UNARCHIVED_GAP: Debt,
}


def _config_dir_mismatch(disposition: str, key: str) -> str | None:
    override = CONFIG_DIR_ARCHIVAL_EXCEPTIONS.overrides.get(key)
    override_type = _OVERRIDE_TYPE_BY_ARCHIVAL_DISPOSITION[disposition]
    if override_type is None and override is None:
        return None
    if override_type is not None and isinstance(override, override_type):
        return None
    return f'{key}: allowlist disposition {disposition!r}, override found {override!r}'


def test_repeated_sites_keep_distinct_keys() -> None:
    assert occurrence_keys([('a.py', 'f', 'h'), ('a.py', 'f', 'h'), ('b.py', 'g', 'h')]) == [
        'a.py::f::h',
        'a.py::f::h#2',
        'b.py::g::h',
    ]


def test_an_override_must_equal_its_row_owner() -> None:
    key = 'pkg/mod.py::f::aaaaaaaaaaaa'
    agreeing = [
        (TaskRef(5270), Debt(TaskRef(5270))),
        (TicketRef('tkt_A'), Debt(TicketRef('tkt_A'))),
        (None, None),
    ]
    disagreeing = [
        (TaskRef(5270), Debt(TaskRef(4484))),
        (TaskRef(5270), None),
        (None, Debt(TaskRef(5270))),
        (TicketRef('tkt_A'), Debt(TaskRef(1))),
    ]
    for owner, override in agreeing:
        assert _loop_blocking_mismatch(key, owner, override) is None, (owner, override)
    for owner, override in disagreeing:
        assert _loop_blocking_mismatch(key, owner, override) is not None, (owner, override)


def test_loop_blocking_overrides_equal_the_ledger_owners() -> None:
    rows = zip(loop_blocking_allowlist.AUDITED_SITES, LOOP_BLOCKING_LEDGER.keys, strict=True)
    mismatches = [
        mismatch
        for (_relpath, _qualname, _hash, _disposition, owner, _why), key in rows
        if (mismatch := _loop_blocking_mismatch(key, owner, LOOP_BLOCKING_LEDGER.overrides.get(key)))
    ]
    assert not mismatches, (
        "Each owned loop-blocking row's override must equal Debt(<that row's owner>), and "
        'an owner-less (accepted) row must have no override, because it borrows the '
        'default. Correct whichever side is wrong: the override in this module, or the '
        'owner column in loop_blocking_allowlist.py:\n  ' + '\n  '.join(mismatches)
    )


def test_config_dir_overrides_follow_the_allowlist_vocabulary() -> None:
    unarchived = config_dir_archival_allowlist.DISPOSITIONS - {config_dir_archival_allowlist.ARCHIVED}
    assert set(_OVERRIDE_TYPE_BY_ARCHIVAL_DISPOSITION) == unarchived, (
        'config_dir_archival_allowlist.DISPOSITIONS changed: decide which INV-12 disposition '
        'each unarchived disposition maps to in _OVERRIDE_TYPE_BY_ARCHIVAL_DISPOSITION.'
    )
    assert isinstance(CONFIG_DIR_ARCHIVAL_EXCEPTIONS.default, Policy), (
        'The UNARCHIVED_BY_DESIGN sites are ratified, so CONFIG_DIR_ARCHIVAL_EXCEPTIONS '
        f'must borrow a Policy default, not {CONFIG_DIR_ARCHIVAL_EXCEPTIONS.default!r}.'
    )
    pairs = zip(_UNARCHIVED_CONFIG_DIR_SITES, CONFIG_DIR_ARCHIVAL_EXCEPTIONS.keys, strict=True)
    mismatches = [
        mismatch for site, key in pairs if (mismatch := _config_dir_mismatch(site['disposition'], key))
    ]
    assert not mismatches, (
        'Each config-dir override must match its allowlist row: none for UNARCHIVED_BY_DESIGN, '
        'which borrows the Policy default, and a Debt for UNARCHIVED_GAP. Correct the override '
        'in this module, or the row in config_dir_archival_allowlist.py:\n  '
        + '\n  '.join(mismatches)
    )


def test_the_undeclared_silent_fallthrough_allowlist_is_empty() -> None:
    entries = silent_fallthrough_allowlist.ALLOWLIST_ENTRIES
    assert not entries, (
        'silent_fallthrough_allowlist.ALLOWLIST_ENTRIES has entries but no INV-12 declaration. '
        'Fix each site instead: log its error at WARNING or above, or re-raise it. If a site '
        'has to stay tolerated, replace this test with a governed_exceptions(...) declaration '
        'of that list, which gives every entry an owner or a ratified policy:\n  '
        + '\n  '.join(occurrence_keys(entry[:3] for entry in entries))
    )


def test_the_register_reads_every_declaration_here_as_it_evaluates() -> None:
    governed_list_agreement.assert_register_reads_as_evaluated(__file__, globals())
