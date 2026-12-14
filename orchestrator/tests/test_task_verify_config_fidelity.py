"""Which host config fields can decide a remote task verify's verdict — a census-guarded table.

WHAT IS MEASURED.  A remote task verify runs
``orchestrator/src/orchestrator/task_verify_run.py::run_task_verify_on_worktree``
on the REMOTE host's own ``OrchestratorConfig``, after
``task_verify_spec.py::apply_task_verify_spec`` has applied the dispatcher's
``TaskVerifySpec`` onto it, and hands the result to
``verify.py::run_scoped_verification`` at ``role='task'``.  A local task verify
runs the same scoped verification on the dispatcher's own config.  Every config
name that path reads is a place where the two can disagree.  The census walks
its static call graph and lists every ``OrchestratorConfig`` field, public
property and public method it names.  What it cannot see is stated in
``orchestrator/tests/_config_read_census.py``.

THE THREE CLASSES.

- ``SPEC_CARRIED``: the dispatcher's value rides the spec and wins on the
  remote host.  Each such row is checked by a behavioural probe below, which
  goes through ``build_task_verify_spec``, the wire codec and
  ``apply_task_verify_spec``.
- ``TASK_NEUTRAL``: the host supplies the value, but no value of it can turn a
  failing task verify into a passing one.  Scheduling, fan-out caps, timeouts
  that fail closed and reads gated on the merge role are in this class.
- ``HOST_DECIDING``: the host's value can decide the verdict.  This is a latent
  false green.  Each row names the follow-up work that owns closing it.

CLASSIFYING A NEW READ.  When the census reports a name the table lacks, add a
row to ``TASK_PATH_CONFIG_READS``.  If the host's value can decide the verdict,
classify it ``HOST_DECIDING``, file a narrow follow-up task for it, and put the
filing's ``escalation_id`` key (or the owning task id) in ``follow_ups``.  Do not
fix the hole in the same change that classifies it.  When a read disappears,
delete its row: a stale row fails as loudly as a missing one.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from types import MappingProxyType

import pytest
from _config_fidelity_probe import ROUTES, CarriedProbe, load_host_config, on_every_route
from _config_read_census import CENSUS_NAMES, ConfigReadCensus, census_of

from orchestrator import task_verify_run, verify
from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.task_verify_spec import (
    apply_task_verify_spec,
    build_task_verify_spec,
    task_spec_from_json,
    task_spec_to_json,
)


class Fidelity(Enum):
    SPEC_CARRIED = 'spec_carried'
    TASK_NEUTRAL = 'task_neutral'
    HOST_DECIDING = 'host_deciding'


@dataclass(frozen=True)
class Classified:
    fidelity: Fidelity
    why: str
    follow_ups: tuple[str, ...] = ()


_GLOBAL_COMMANDS_FROM_HOST = (
    'build_task_verify_spec ships spec.global_verify_command only for a zero-module spec whose '
    'dispatcher has a global command. The force_workspace route with a non-empty module set ends '
    "in run_verification(module_config=None), which runs the host's own globals, and a dispatcher "
    'with no globals ships none, so the host fills them.'
)
_MERGE_ROLE_ONLY = "Every read is gated on role == 'merge', so a task-role verify never takes the host's value."
_FAN_OUT_CAP = 'A fan-out cap: it bounds how many module verifies run at once, never which ones run.'
_ADMISSION = (
    'Verify admission scheduling: it decides when a run starts and at what priority, never what it selects.'
)
_CGROUP_SHAPING = 'cgroup CPU shaping: it weights the run against other work and leaves its commands alone.'
_CGROUP_MEMORY_LIMITS = (
    'cgroup memory limits: MemoryHigh only slows a run and a MemoryMax kill leaves a killed leg '
    'with no passing verdict, so no value turns a failing verify green.'
)
_FAILS_CLOSED_TIMEOUT = (
    'A timeout only ends a run timed_out, which does not pass, and run_task_verify_on_worktree '
    'returns the scoped verdict as it is.'
)

TASK_PATH_CONFIG_READS: Mapping[str, Classified] = MappingProxyType({
    # SPEC_CARRIED
    'merge_screen': Classified(
        Fidelity.SPEC_CARRIED,
        "Task 13954: TaskVerifySpec.merge_screen_manifest replaces the host's merge_screen.manifest, "
        'None included. At task role verify_plan.py::task_screen and _task_screen_applies read only '
        "the manifest; the host's other leaves are merge-lane only.",
    ),
    'verify_task_tests_only_selection': Classified(
        Fidelity.SPEC_CARRIED,
        "Task 8400: TaskVerifySpec.tests_only_selection replaces the host's mode through "
        "apply_task_verify_spec's field_overrides.",
    ),
    'scope_cargo': Classified(
        Fidelity.SPEC_CARRIED,
        "Rides TaskVerifySpec.scope_cargo via apply_task_verify_spec's field_overrides. A per-module "
        'override the spec cannot carry makes build_task_verify_spec refuse rather than ship.',
    ),
    'verify_env': Classified(
        Fidelity.SPEC_CARRIED,
        'Task 5496: {**host effective_verify_env, **spec.verify_env}. The spec wins on every key it '
        'ships; host-only keys survive by design.',
    ),
    'effective_verify_env': Classified(
        Fidelity.SPEC_CARRIED,
        'Read by verify_spec_shared.py::apply_spec_to_host_config as the base the spec env is laid '
        "over; the spec ships the dispatcher's effective_verify_env and wins on every key it ships.",
    ),
    'verify_cold_preprovision_command': Classified(
        Fidelity.SPEC_CARRIED,
        "Task 6127: a non-empty spec value replaces the host's, and '' keeps the host's own by design "
        '(plans/remote-task-leg-verify-prd.md §4.1).',
    ),
    'module_configs_or_empty': Classified(
        Fidelity.SPEC_CARRIED,
        'Task 4536: apply_spec_to_host_config installs the module registry from spec.verify_commands, '
        "so the host's own discovery walk never decides.",
    ),
    # HOST_DECIDING
    'test_command': Classified(Fidelity.HOST_DECIDING, _GLOBAL_COMMANDS_FROM_HOST, follow_ups=('9346',)),
    'lint_command': Classified(Fidelity.HOST_DECIDING, _GLOBAL_COMMANDS_FROM_HOST, follow_ups=('9346',)),
    'type_check_command': Classified(Fidelity.HOST_DECIDING, _GLOBAL_COMMANDS_FROM_HOST, follow_ups=('9346',)),
    'verify_allow_no_tests_ran': Classified(
        Fidelity.HOST_DECIDING,
        'At task role verify_fallback_floor.py::fallback_test_floor_reason does not floor the bare '
        "'pytest' default, so verify.py::_no_tests_ran_verdict is reachable. A host whose own config "
        "opts in passes a fallback verify whose test slot ran nothing, which the dispatcher's default "
        'fails as no_tests_ran. Task 7067 carries the knob on TaskVerifySpec.',
        follow_ups=('7067',),
    ),
    # TASK_NEUTRAL
    'git': Classified(
        Fidelity.TASK_NEUTRAL,
        'git.main_branch is read by _derive_task_files_from_git only when task_files is None, and '
        'run_task_verify_on_worktree always passes the spec\'s tuple; _outcome_run reads it only for '
        'an outcome record\'s identity, and only with an archive_root, which the task leg passes as '
        "None. git.merge_config_only_full_gate_globs is read only under role == 'merge'. "
        'git.reap_build_artifact_dirs reaps regenerable build output before a leg rebuilds it. '
        'apply_spec_to_host_config copies git only for git_field_overrides, which the task spec '
        'passes empty.',
    ),
    'merge_verify_breadth': Classified(
        Fidelity.TASK_NEUTRAL,
        f'{_MERGE_ROLE_ONLY} That includes _JunitReportPlan.for_leg and verify_plan\'s merge module expansion.',
    ),
    'verify_cache': Classified(
        Fidelity.TASK_NEUTRAL,
        "Task 9123: the host's verify-result cache mode never decides the verdict. A shipped view's "
        "mode replaces the host's task mode (apply_task_verify_spec), and without a view "
        'CacheAccess.on_runner(None) holds no registry, so every unit runs. The dispatcher settles '
        "every replay the runner reports against its own registry before it counts. A module's "
        'verify_cache rides VerifyCommand, so a runner never replays a never-cache module.',
    ),
    'defect_tests': Classified(
        Fidelity.TASK_NEUTRAL,
        "Task 7045: read only as injects_plugin, which decides whether the test leg gets the observe-only "
        '-p _df_defect_plugin and its PYTHONPATH entry. The plugin registers markers and writes sidecar '
        'maps; its makereport hookwrapper never replaces a result. A host that skips it can only fail a '
        'strict-marker project closed.',
    ),
    'verify_timeout_retries': Classified(
        Fidelity.TASK_NEUTRAL,
        "run_task_verify_on_worktree passes no max_retries, so the host's value decides how often a "
        'pure timeout re-runs the identical commands. A pass still needs those commands to pass.',
    ),
    'concurrent_verify': Classified(Fidelity.TASK_NEUTRAL, 'Leg order only: every leg still runs.'),
    'sequential_lint_first': Classified(
        Fidelity.TASK_NEUTRAL, 'Lint-first skips test and type check only after lint is already red.'
    ),
    'cpu_governance': Classified(Fidelity.TASK_NEUTRAL, 'An exec wrapper around the same commands.'),
    'build_canon': Classified(
        Fidelity.TASK_NEUTRAL,
        'Task 10785 (PRD C8): host-local by design and never carried in verify_env or the spec. '
        "It decides only whether a leg starts through the tree's own scripts/canon_run.py, which "
        'runs the same command over the same tree at CANON.',
    ),
    'project_root': Classified(
        Fidelity.TASK_NEUTRAL,
        "The host's own checkout, read to tag the cgroup scope and, only for a run with an outcome "
        'record, which the task leg never has, to locate the outcome store.',
    ),
    'fused_memory': Classified(
        Fidelity.TASK_NEUTRAL,
        "The host's project_id, read only to name the cgroup slice and stamp a command's resource "
        'record: it places and labels the run and leaves its commands alone.',
    ),
    'max_concurrent_module_verifies': Classified(Fidelity.TASK_NEUTRAL, _FAN_OUT_CAP),
    'merge_verify_max_concurrent_modules': Classified(Fidelity.TASK_NEUTRAL, _FAN_OUT_CAP),
    'verify_admission_background_promote_secs': Classified(Fidelity.TASK_NEUTRAL, _ADMISSION),
    'verify_admission_enabled': Classified(Fidelity.TASK_NEUTRAL, _ADMISSION),
    'verify_admission_nice_background': Classified(Fidelity.TASK_NEUTRAL, _ADMISSION),
    'verify_admission_nice_merge': Classified(Fidelity.TASK_NEUTRAL, _ADMISSION),
    'verify_admission_nice_task': Classified(Fidelity.TASK_NEUTRAL, _ADMISSION),
    'verify_admission_order': Classified(Fidelity.TASK_NEUTRAL, _ADMISSION),
    'verify_admission_priority_age_secs': Classified(Fidelity.TASK_NEUTRAL, _ADMISSION),
    'verify_admission_pytest_n': Classified(
        Fidelity.TASK_NEUTRAL, f'{_ADMISSION} It changes xdist parallelism, never test selection.'
    ),
    'verify_admission_slots_dir': Classified(Fidelity.TASK_NEUTRAL, _ADMISSION),
    'verify_admission_task_slots': Classified(Fidelity.TASK_NEUTRAL, _ADMISSION),
    'verify_cgroup_cpu_weight_background': Classified(Fidelity.TASK_NEUTRAL, _CGROUP_SHAPING),
    'verify_cgroup_cpu_weight_merge': Classified(Fidelity.TASK_NEUTRAL, _CGROUP_SHAPING),
    'verify_cgroup_cpu_weight_task': Classified(Fidelity.TASK_NEUTRAL, _CGROUP_SHAPING),
    'verify_cgroup_memory': Classified(Fidelity.TASK_NEUTRAL, _CGROUP_MEMORY_LIMITS),
    'verify_use_cgroup_scope': Classified(Fidelity.TASK_NEUTRAL, _CGROUP_SHAPING),
    'verify_clock_stop_enabled': Classified(Fidelity.TASK_NEUTRAL, _FAILS_CLOSED_TIMEOUT),
    'verify_clock_stop_heartbeat_idle_max': Classified(Fidelity.TASK_NEUTRAL, _FAILS_CLOSED_TIMEOUT),
    'verify_clock_stop_marker_heartbeat': Classified(Fidelity.TASK_NEUTRAL, _FAILS_CLOSED_TIMEOUT),
    'verify_clock_stop_marker_start': Classified(Fidelity.TASK_NEUTRAL, _FAILS_CLOSED_TIMEOUT),
    'verify_clock_stop_marker_stop': Classified(Fidelity.TASK_NEUTRAL, _FAILS_CLOSED_TIMEOUT),
    'verify_clock_stop_max_total_secs': Classified(Fidelity.TASK_NEUTRAL, _FAILS_CLOSED_TIMEOUT),
    'verify_command_timeout_secs': Classified(Fidelity.TASK_NEUTRAL, _FAILS_CLOSED_TIMEOUT),
    'verify_cold_command_timeout_secs': Classified(Fidelity.TASK_NEUTRAL, _FAILS_CLOSED_TIMEOUT),
    'merge_verify_cold_command_timeout_secs': Classified(
        Fidelity.TASK_NEUTRAL,
        f'{_FAILS_CLOSED_TIMEOUT} verify.py::_resolve_verify_timeout takes it only for a merge verify.',
    ),
})

UNREAD_CANDIDATES: Mapping[str, str] = MappingProxyType({
    'lock_depth': 'Module prefixes on the task leg come from spec.verify_commands.',
    'for_module': (
        'No host-side prefix resolution happens on the task leg; '
        'config._discover_module_configs is unreachable from the entry points.'
    ),
    'merge_verify_workspace': (
        "The task leg's workspace override is spec.force_workspace, which the dispatcher's workflow decides."
    ),
})


# ---------------------------------------------------------------------------
# The census
# ---------------------------------------------------------------------------

# The remote task leg, and the scoped verification it hands the applied config to.
_ENTRY_POINTS = (
    task_verify_run.run_task_verify_on_worktree,
    verify.run_scoped_verification,
    verify.run_verification,
)


def _task_path_census() -> ConfigReadCensus:
    return census_of(_ENTRY_POINTS)


# ---------------------------------------------------------------------------
# The guard
# ---------------------------------------------------------------------------


def test_every_task_path_config_read_is_classified() -> None:
    reads = _task_path_census().reads
    unclassified = sorted(set(reads) - set(TASK_PATH_CONFIG_READS))
    assert not unclassified, (
        'The remote task path reads OrchestratorConfig names this file does not classify. '
        'Add a TASK_PATH_CONFIG_READS row for each one. If the host value can decide '
        'the verdict, classify it HOST_DECIDING, file a narrow follow-up, and cite its '
        'key in follow_ups:\n'
        + '\n'.join(f'  {name}: read at {", ".join(reads[name])}' for name in unclassified)
    )


def test_every_classified_row_is_still_read() -> None:
    stale = sorted(set(TASK_PATH_CONFIG_READS) - set(_task_path_census().reads))
    assert not stale, (
        f'These TASK_PATH_CONFIG_READS rows are no longer read on the remote task path; delete them: {stale}'
    )


def test_task_path_reads_no_config_name_the_census_cannot_see() -> None:
    dynamic = _task_path_census().dynamic_access
    assert not dynamic, (
        'The remote task path reads OrchestratorConfig through a computed name, so the census cannot '
        'tell which fields it reads. Rewrite each as a literal attribute read:\n'
        + '\n'.join(f'  {site}' for site in dynamic)
    )


def test_census_resolves_reads_across_modules() -> None:
    census = _task_path_census()
    assert len(census.reads) >= 30, sorted(census.reads)
    expected_modules = {'orchestrator.task_verify_spec', 'orchestrator.verify_spec_shared', 'orchestrator.verify_plan'}
    assert expected_modules <= census.visited_modules, sorted(census.visited_modules)


# ---------------------------------------------------------------------------
# The table's claims
# ---------------------------------------------------------------------------


def _rows(fidelity: Fidelity) -> dict[str, Classified]:
    return {name: row for name, row in TASK_PATH_CONFIG_READS.items() if row.fidelity is fidelity}


def test_every_host_deciding_row_names_its_follow_up() -> None:
    unowned = sorted(name for name, row in _rows(Fidelity.HOST_DECIDING).items() if not row.follow_ups)
    assert not unowned, f'HOST_DECIDING rows must name the follow-up that owns the hole: {unowned}'


def test_unread_candidates_stay_unread() -> None:
    unknown = sorted(set(UNREAD_CANDIDATES) - CENSUS_NAMES)
    assert not unknown, f'UNREAD_CANDIDATES names no OrchestratorConfig field or public member: {unknown}'
    now_read = sorted(set(UNREAD_CANDIDATES) & set(_task_path_census().reads))
    assert not now_read, (
        f'These unread candidates are now read on the remote task path; move each into '
        f'TASK_PATH_CONFIG_READS and classify it: {now_read}'
    )


_CARRIED_PROBES: Mapping[str, CarriedProbe] = MappingProxyType({
    'merge_screen': CarriedProbe(
        dispatcher={'merge_screen': {'manifest': 'scripts/merge_screen.yaml'}},
        host={'merge_screen': {'manifest': None}},
        observe=lambda cfg: cfg.merge_screen.manifest,
        expected=on_every_route('scripts/merge_screen.yaml'),
    ),
    # The false-green direction: the host narrows the task's tests while the dispatcher runs them all.
    'verify_task_tests_only_selection': CarriedProbe(
        dispatcher={'verify_task_tests_only_selection': 'off'},
        host={'verify_task_tests_only_selection': 'on'},
        observe=lambda cfg: str(cfg.verify_task_tests_only_selection),
        expected=on_every_route('off'),
    ),
    # The false-green direction: the host scopes cargo narrower than the dispatcher.
    'scope_cargo': CarriedProbe(
        dispatcher={'scope_cargo': False},
        host={'scope_cargo': True},
        observe=lambda cfg: cfg.scope_cargo,
        expected=on_every_route(False),
    ),
    'verify_env': CarriedProbe(
        dispatcher={'verify_env': {'DF_FIDELITY_PROBE': 'dispatcher'}},
        host={'verify_env': {'DF_FIDELITY_PROBE': 'host'}},
        observe=lambda cfg: cfg.verify_env['DF_FIDELITY_PROBE'],
        expected=on_every_route('dispatcher'),
    ),
    'effective_verify_env': CarriedProbe(
        dispatcher={'verify_env': {'DF_FIDELITY_PROBE': 'dispatcher'}},
        host={'verify_env': {'DF_FIDELITY_PROBE': 'host'}},
        observe=lambda cfg: cfg.effective_verify_env['DF_FIDELITY_PROBE'],
        expected=on_every_route('dispatcher'),
    ),
    'verify_cold_preprovision_command': CarriedProbe(
        dispatcher={'verify_cold_preprovision_command': 'echo dispatcher'},
        host={'verify_cold_preprovision_command': 'echo host'},
        observe=lambda cfg: cfg.verify_cold_preprovision_command,
        expected=on_every_route('echo dispatcher'),
    ),
    # Task 4536's hole: the host discovers a module of its own while the dispatcher ships the route's set.
    'module_configs_or_empty': CarriedProbe(
        dispatcher={},
        host={},
        host_module_prefixes=('src/b',),
        observe=lambda cfg: sorted(cfg.module_configs_or_empty),
        expected=MappingProxyType({'zero_module': [], 'one_module': ['src/a']}),
    ),
})


def test_every_spec_carried_row_has_a_probe() -> None:
    assert set(_CARRIED_PROBES) == set(_rows(Fidelity.SPEC_CARRIED))
    unrouted = sorted(name for name, probe in _CARRIED_PROBES.items() if set(probe.expected) != set(ROUTES))
    assert not unrouted, f'These probes do not state an expected value for every route: {unrouted}'


def _config_the_task_host_applies(
    dispatcher: OrchestratorConfig, host: OrchestratorConfig, modules: tuple[ModuleConfig, ...]
) -> OrchestratorConfig:
    spec = build_task_verify_spec(
        dispatcher, list(modules), ('src/a/m.py',),
        force_workspace=False, attempt_id=1, task_id='13958', tip_sha='0' * 40,
    )
    applied, _ = apply_task_verify_spec(host, task_spec_from_json(task_spec_to_json(spec)))
    return applied


@pytest.mark.parametrize(
    ('row', 'route'),
    [
        pytest.param(row, route, id=f'{row}-{route}')
        for row in _CARRIED_PROBES
        for route in ROUTES
    ],
)
def test_spec_carried_read_takes_the_dispatchers_value(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, row: str, route: str
) -> None:
    probe = _CARRIED_PROBES[row]
    expected = probe.expected[route]
    host_root = tmp_path / 'host'
    host_root.mkdir()
    host = load_host_config(host_root, probe, monkeypatch)
    assert probe.observe(host) != expected, (
        f'{row} on the {route} route: the host already holds {expected!r}, so the case cannot '
        'tell the dispatcher value from the host value. Give the probe a host value that differs.'
    )
    applied = _config_the_task_host_applies(
        OrchestratorConfig.model_validate(dict(probe.dispatcher)), host, ROUTES[route]
    )
    assert probe.observe(applied) == expected, (
        f'{row} on the {route} route: the remote task host applied {probe.observe(applied)!r}, '
        f'not the dispatcher value {expected!r}. Reclassify the row; do not change production.'
    )
