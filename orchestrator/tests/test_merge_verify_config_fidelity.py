"""Which host config fields can decide a merge verdict — a census-guarded table.

WHAT IS MEASURED.  Both merge-verify legs run one bundle,
``orchestrator/src/orchestrator/verify_runner.py::LocalRunner.run_merge_verify``.
The local leg runs it on the dispatcher's own ``OrchestratorConfig``.  The remote
leg runs it on the REMOTE host's config, after
``verify_runner.py::run_merge_verify_on_worktree`` has applied the dispatcher's
``MergeVerifySpec`` onto it.  Every config name the bundle reads is a place where
the two legs can disagree.  The census walks the bundle's static call graph and
lists every ``OrchestratorConfig`` field, public property and public method it
names.  What it cannot see is stated in
``orchestrator/tests/_config_read_census.py``.

THE THREE CLASSES.

- ``SPEC_CARRIED``: the dispatcher's value rides the spec and wins on the
  remote leg.  Each such row is checked by a behavioural probe below, which goes
  through ``run_merge_verify_on_worktree`` and the wire codec.  A row of
  another class may still have carried sub-reads; each is probed the same way
  in ``_CARRIED_SUB_READ_PROBES``.
- ``MERGE_NEUTRAL``: the host supplies the value, but no value of it can turn a
  failing verify into a passing one.  Scheduling, fan-out caps and timeouts that
  fail closed are in this class.
- ``HOST_DECIDING``: the host's value can decide the verdict.  This is a latent
  false green.  Each row names the follow-up work that owns closing it.

CLASSIFYING A NEW READ.  When the census reports a name the table lacks, add a
row to ``MERGE_PATH_CONFIG_READS``.  If the host's value can decide the verdict,
classify it ``HOST_DECIDING``, file a narrow follow-up task for it, and put the
filing's ``escalation_id`` key (or the owning task id) in ``follow_ups``.  Do not
fix the hole in the same change that classifies it.  When a read disappears,
delete its row: a stale row fails as loudly as a missing one.
"""
from __future__ import annotations

import operator
from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from types import MappingProxyType

import pytest
from _config_fidelity_probe import ROUTES, CarriedProbe, load_host_config, on_every_route
from _config_fidelity_reasons import ADMISSION, CGROUP_MEMORY_LIMITS, CGROUP_SHAPING, FAN_OUT_CAP
from _config_read_census import CENSUS_NAMES, ConfigReadCensus, census_of

from orchestrator import verify, verify_runner
from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.merge_lane import gates
from orchestrator.merge_lane.gates import PostMergePyrightResult
from orchestrator.verify import VerifyResult


class Fidelity(Enum):
    SPEC_CARRIED = 'spec_carried'
    MERGE_NEUTRAL = 'merge_neutral'
    HOST_DECIDING = 'host_deciding'


@dataclass(frozen=True)
class Classified:
    fidelity: Fidelity
    why: str
    follow_ups: tuple[str, ...] = ()


_PROFILE_RIDES_SPEC = (
    'Task 2822 fix a: the merge-gate profile rides MergeVerifySpec, and '
    "run_merge_verify_on_worktree applies it through apply_spec_to_host_config's field_overrides."
)
_GLOBAL_COMMANDS_RIDE_SPEC = (
    "Task 7467: build_merge_verify_spec ships the dispatcher's three globals as "
    'spec.global_verify_command on every spec, an all-empty set included. apply_spec_to_host_config '
    "overwrites the host's with them, so the force_workspace call and the zero-module fallback and "
    "tail run the dispatcher's commands."
)
_FAILS_CLOSED_TIMEOUT = (
    'A timeout only ends a run timed_out, which the merge path fails closed: the scoped verify does '
    'not pass, and the unscoped gate runs with block_on_timeout=True.'
)

MERGE_PATH_CONFIG_READS: Mapping[str, Classified] = MappingProxyType({
    # SPEC_CARRIED
    'merge_verify_workspace': Classified(
        Fidelity.SPEC_CARRIED,
        f'{_PROFILE_RIDES_SPEC} LocalRunner.run_merge_verify reads it as force_workspace.',
    ),
    'merge_verify_breadth': Classified(Fidelity.SPEC_CARRIED, _PROFILE_RIDES_SPEC),
    'module_configs_or_empty': Classified(
        Fidelity.SPEC_CARRIED,
        'Task 4536: apply_spec_to_host_config installs the module registry from spec.verify_commands, '
        "so the host's own discovery walk never decides.",
    ),
    'verify_env': Classified(
        Fidelity.SPEC_CARRIED,
        'Task 5496: {**host effective_verify_env, **spec.verify_env}. The spec wins on every key it '
        'ships; host-only keys survive by design.',
    ),
    'verify_cold_preprovision_command': Classified(
        Fidelity.SPEC_CARRIED,
        "Task 6127: a non-empty spec value replaces the host's, and '' keeps the host's own by design "
        '(plans/remote-task-leg-verify-prd.md §4.1).',
    ),
    'scope_cargo': Classified(
        Fidelity.SPEC_CARRIED,
        "Task 7465: rides MergeVerifySpec.scope_cargo via apply_spec_to_host_config's field_overrides. "
        "A per-module override the spec cannot carry collapses it to False, which only widens the "
        "remote's cargo scope.",
    ),
    'test_command': Classified(Fidelity.SPEC_CARRIED, _GLOBAL_COMMANDS_RIDE_SPEC),
    'lint_command': Classified(Fidelity.SPEC_CARRIED, _GLOBAL_COMMANDS_RIDE_SPEC),
    'type_check_command': Classified(Fidelity.SPEC_CARRIED, _GLOBAL_COMMANDS_RIDE_SPEC),
    # HOST_DECIDING
    'verify_allow_no_tests_ran': Classified(
        Fidelity.HOST_DECIDING,
        'A host whose own config opts in passes a fallback verify whose test slot ran nothing, which '
        "the dispatcher's default would fail as no_tests_ran. At merge role verify_fallback_floor "
        'floors every truthy test_command, so the read is reachable only if a future floor arm leaves '
        'the slot empty. Task 7067 carries the knob on MergeVerifySpec.',
        follow_ups=('7067',),
    ),
    # MERGE_NEUTRAL
    'git': Classified(
        Fidelity.MERGE_NEUTRAL,
        'git.main_branch is read only to derive task files when run_scoped_verification is handed '
        "None, and by _outcome_run for a task-role run's base. LocalRunner.run_merge_verify hands "
        "every merge leg its dispatcher's scope, with () for the full gate, so neither read runs on a "
        'merge leg (task 7466; pinned by test_verify_runner.py::TestRunMergeVerifyOnWorktree::'
        'test_a_full_gate_spec_runs_every_module_on_a_host_whose_main_lacks_the_commit). '
        'git.merge_config_only_full_gate_globs rides the spec (task 7465), checked by '
        '_CARRIED_SUB_READ_PROBES.',
    ),
    'concurrent_verify': Classified(Fidelity.MERGE_NEUTRAL, 'Leg order only: every leg still runs.'),
    'verify_task_tests_only_selection': Classified(
        Fidelity.MERGE_NEUTRAL,
        'Task role only: apply_tests_only_selection returns the fallback unchanged for role merge, '
        'so no host value changes a merge verify.',
    ),
    'sequential_lint_first': Classified(
        Fidelity.MERGE_NEUTRAL, 'Lint-first skips test and type check only after lint is already red.'
    ),
    'cpu_governance': Classified(Fidelity.MERGE_NEUTRAL, 'An exec wrapper around the same commands.'),
    'build_canon': Classified(
        Fidelity.MERGE_NEUTRAL,
        'Task 10785 (PRD C8): host-local by design and never carried in verify_env or the spec. '
        "It decides only whether a leg starts through the tree's own scripts/canon_run.py, which "
        'runs the same command over the same tree at CANON (PRD decisions 5 and 6), under the '
        'standing rule that a cache never changes a verdict.',
    ),
    'max_concurrent_module_verifies': Classified(Fidelity.MERGE_NEUTRAL, FAN_OUT_CAP),
    'merge_verify_max_concurrent_modules': Classified(Fidelity.MERGE_NEUTRAL, FAN_OUT_CAP),
    'project_root': Classified(
        Fidelity.MERGE_NEUTRAL, "The host's own checkout, read only to tag the cgroup scope."
    ),
    'fused_memory': Classified(
        Fidelity.MERGE_NEUTRAL,
        "The host's project_id, read only to name the project slice the cgroup scope runs under "
        '(task 3394): it places the run among the host\'s cgroups and leaves its commands alone.',
    ),
    'verify_cache': Classified(
        Fidelity.MERGE_NEUTRAL,
        "Tasks 5653 and 9123: the host's verify-result cache mode never decides the verdict. A "
        "shipped view's mode replaces the host's for the merge role (_spec_field_overrides), and "
        'without a view CacheAccess.on_runner() holds no registry, so every unit is UNAVAILABLE '
        'and every leg runs. The dispatcher backs every replay the runner reports before it counts. '
        "A module's verify_cache rides VerifyCommand (task 9123), so a runner never replays or admits "
        'a never-cache module, and RemoteCache.settle refuses its replays and greens again on the dispatcher. '
        "Task 15449 (A8 D1): the units_* switches decide only whether the host's own local sessions are "
        'handed the test-unit variables, and on_runner() holds no units access, so a remote leg\'s '
        'sessions are off for no_access. A missing or late report is a no-verdict that runs the verify '
        'once more with no session (R1), and every replay is backed against the dispatcher\'s registry '
        'in one TestUnitStore.backed read before the verdict counts (R2), so no host value turns a red '
        'into a green.',
    ),
    'defect_tests': Classified(
        Fidelity.MERGE_NEUTRAL,
        "Task 7045: read only as injects_plugin, which decides whether the test leg gets the observe-only "
        '-p _df_defect_plugin and its PYTHONPATH entry. The plugin registers markers and writes sidecar '
        'maps; its makereport hookwrapper never replaces a result. A host that skips it can only fail a '
        'strict-marker project closed. The I5 gates the mode also governs are not on the merge path.',
    ),
    'merge_screen': Classified(
        Fidelity.MERGE_NEUTRAL,
        'Task 7920: read only by the task-role merge screen. verify_plan.py::_task_screen_applies '
        "tests role == 'task' before it reads merge_screen.manifest, so a merge-role verify never "
        'reads it and plans exactly as under the kill switch. At task role, '
        "TaskVerifySpec.merge_screen_manifest carries the dispatcher's manifest (task 13954).",
    ),
    'verify_admission_background_promote_secs': Classified(Fidelity.MERGE_NEUTRAL, ADMISSION),
    'verify_admission_enabled': Classified(Fidelity.MERGE_NEUTRAL, ADMISSION),
    'verify_admission_nice_background': Classified(Fidelity.MERGE_NEUTRAL, ADMISSION),
    'verify_admission_nice_merge': Classified(Fidelity.MERGE_NEUTRAL, ADMISSION),
    'verify_admission_nice_task': Classified(Fidelity.MERGE_NEUTRAL, ADMISSION),
    'verify_admission_order': Classified(Fidelity.MERGE_NEUTRAL, ADMISSION),
    'verify_admission_priority_age_secs': Classified(Fidelity.MERGE_NEUTRAL, ADMISSION),
    'verify_admission_pytest_n': Classified(
        Fidelity.MERGE_NEUTRAL, f'{ADMISSION} It changes xdist parallelism, never test selection.'
    ),
    'verify_admission_slots_dir': Classified(Fidelity.MERGE_NEUTRAL, ADMISSION),
    'verify_admission_task_slots': Classified(Fidelity.MERGE_NEUTRAL, ADMISSION),
    'verify_cgroup_cpu_weight_background': Classified(Fidelity.MERGE_NEUTRAL, CGROUP_SHAPING),
    'verify_cgroup_cpu_weight_merge': Classified(Fidelity.MERGE_NEUTRAL, CGROUP_SHAPING),
    'verify_cgroup_cpu_weight_task': Classified(Fidelity.MERGE_NEUTRAL, CGROUP_SHAPING),
    'verify_cgroup_memory': Classified(Fidelity.MERGE_NEUTRAL, CGROUP_MEMORY_LIMITS),
    'verify_use_cgroup_scope': Classified(Fidelity.MERGE_NEUTRAL, CGROUP_SHAPING),
    'verify_clock_stop_enabled': Classified(Fidelity.MERGE_NEUTRAL, _FAILS_CLOSED_TIMEOUT),
    'verify_clock_stop_heartbeat_idle_max': Classified(Fidelity.MERGE_NEUTRAL, _FAILS_CLOSED_TIMEOUT),
    'verify_clock_stop_marker_heartbeat': Classified(Fidelity.MERGE_NEUTRAL, _FAILS_CLOSED_TIMEOUT),
    'verify_clock_stop_marker_start': Classified(Fidelity.MERGE_NEUTRAL, _FAILS_CLOSED_TIMEOUT),
    'verify_clock_stop_marker_stop': Classified(Fidelity.MERGE_NEUTRAL, _FAILS_CLOSED_TIMEOUT),
    'verify_clock_stop_max_total_secs': Classified(Fidelity.MERGE_NEUTRAL, _FAILS_CLOSED_TIMEOUT),
    'verify_command_timeout_secs': Classified(Fidelity.MERGE_NEUTRAL, _FAILS_CLOSED_TIMEOUT),
    'verify_cold_command_timeout_secs': Classified(Fidelity.MERGE_NEUTRAL, _FAILS_CLOSED_TIMEOUT),
    'merge_verify_cold_command_timeout_secs': Classified(Fidelity.MERGE_NEUTRAL, _FAILS_CLOSED_TIMEOUT),
    'verify_timeout_retries': Classified(
        Fidelity.MERGE_NEUTRAL,
        'Every run_verification call reachable from LocalRunner.run_merge_verify passes max_retries=0.',
    ),
})

UNREAD_CANDIDATES: Mapping[str, str] = MappingProxyType({
    'lock_depth': 'Module prefixes on the merge path come from spec.verify_commands.',
    'for_module': (
        'No host-side prefix resolution happens on the merge path; '
        'config.discover_module_configs is unreachable from the entry points.'
    ),
})


# ---------------------------------------------------------------------------
# The census
# ---------------------------------------------------------------------------

# The bundle both legs run, plus the callables run_merge_verify_on_worktree wires into it.
_ENTRY_POINTS = (
    verify_runner.LocalRunner.run_merge_verify,
    verify.run_scoped_verification,
    verify.run_verification,
    gates._run_unscoped_typechecks,
)


def _merge_path_census() -> ConfigReadCensus:
    return census_of(_ENTRY_POINTS)


# ---------------------------------------------------------------------------
# The guard
# ---------------------------------------------------------------------------


def test_every_merge_path_config_read_is_classified() -> None:
    census = _merge_path_census()
    unclassified = census.read_outside(MERGE_PATH_CONFIG_READS)
    assert not unclassified, (
        'The merge path reads OrchestratorConfig names this file does not classify. '
        'Add a MERGE_PATH_CONFIG_READS row for each one. If the host value can decide '
        'the verdict, classify it HOST_DECIDING, file a narrow follow-up, and cite its '
        'key in follow_ups:\n'
        + '\n'.join(f'  {name}: read at {", ".join(census.reads[name])}' for name in unclassified)
    )


def test_every_classified_row_is_still_read() -> None:
    stale = _merge_path_census().unread_among(MERGE_PATH_CONFIG_READS)
    assert not stale, (
        f'These MERGE_PATH_CONFIG_READS rows are no longer read on the merge path; delete them: {stale}'
    )


def test_merge_path_reads_no_config_name_the_census_cannot_see() -> None:
    dynamic = _merge_path_census().dynamic_access
    assert not dynamic, (
        'The merge path reads OrchestratorConfig through a computed name, so the census cannot '
        'tell which fields it reads. Rewrite each as a literal attribute read:\n'
        + '\n'.join(f'  {site}' for site in dynamic)
    )


def test_census_resolves_reads_across_modules() -> None:
    census = _merge_path_census()
    assert len(census.reads) >= 30, sorted(census.reads)
    assert {'orchestrator.verify_plan', 'orchestrator.merge_lane.gates'} <= census.visited_modules, sorted(
        census.visited_modules
    )


# ---------------------------------------------------------------------------
# The table's claims
# ---------------------------------------------------------------------------


def _rows(fidelity: Fidelity) -> dict[str, Classified]:
    return {name: row for name, row in MERGE_PATH_CONFIG_READS.items() if row.fidelity is fidelity}


def test_every_host_deciding_row_names_its_follow_up() -> None:
    unowned = sorted(name for name, row in _rows(Fidelity.HOST_DECIDING).items() if not row.follow_ups)
    assert not unowned, f'HOST_DECIDING rows must name the follow-up that owns the hole: {unowned}'


def test_unread_candidates_stay_unread() -> None:
    unknown = sorted(set(UNREAD_CANDIDATES) - CENSUS_NAMES)
    assert not unknown, f'UNREAD_CANDIDATES names no OrchestratorConfig field or public member: {unknown}'
    now_read = _merge_path_census().read_among(UNREAD_CANDIDATES)
    assert not now_read, (
        f'These unread candidates are now read on the merge path; move each into '
        f'MERGE_PATH_CONFIG_READS and classify it: {now_read}'
    )


def _global_command_probe(field: str) -> CarriedProbe:
    # merge_verify_workspace makes the one_module route route 1: force_workspace over a non-empty module set.
    return CarriedProbe(
        dispatcher={field: 'echo dispatcher', 'merge_verify_workspace': True},
        host={field: 'echo host'},
        observe=operator.attrgetter(field),
        expected=on_every_route('echo dispatcher'),
    )


_CARRIED_PROBES: Mapping[str, CarriedProbe] = MappingProxyType({
    'test_command': _global_command_probe('test_command'),
    'lint_command': _global_command_probe('lint_command'),
    'type_check_command': _global_command_probe('type_check_command'),
    'merge_verify_workspace': CarriedProbe(
        dispatcher={'merge_verify_workspace': True},
        host={'merge_verify_workspace': False},
        observe=lambda cfg: cfg.merge_verify_workspace,
        expected=on_every_route(True),
    ),
    'merge_verify_breadth': CarriedProbe(
        dispatcher={'merge_verify_breadth': 'full'},
        host={'merge_verify_breadth': 'scoped'},
        observe=lambda cfg: cfg.merge_verify_breadth,
        expected=on_every_route('full'),
    ),
    'verify_env': CarriedProbe(
        dispatcher={'verify_env': {'DF_FIDELITY_PROBE': 'dispatcher'}},
        host={'verify_env': {'DF_FIDELITY_PROBE': 'host'}},
        observe=lambda cfg: cfg.verify_env['DF_FIDELITY_PROBE'],
        expected=on_every_route('dispatcher'),
    ),
    'verify_cold_preprovision_command': CarriedProbe(
        dispatcher={'verify_cold_preprovision_command': 'echo dispatcher'},
        host={'verify_cold_preprovision_command': 'echo host'},
        observe=lambda cfg: cfg.verify_cold_preprovision_command,
        expected=on_every_route('echo dispatcher'),
    ),
    # The false-green direction: the host scopes cargo narrower than the dispatcher.
    'scope_cargo': CarriedProbe(
        dispatcher={'scope_cargo': False},
        host={'scope_cargo': True},
        observe=lambda cfg: cfg.scope_cargo,
        expected=on_every_route(False),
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


# Carried leaves of a row whose class its other leaves decide, keyed '<row>.<leaf>'.
_CARRIED_SUB_READ_PROBES: Mapping[str, CarriedProbe] = MappingProxyType({
    'git.merge_config_only_full_gate_globs': CarriedProbe(
        dispatcher={'git': {'merge_config_only_full_gate_globs': ['dark-factory-orchestrator.yaml']}},
        host={'git': {'merge_config_only_full_gate_globs': []}},
        observe=lambda cfg: list(cfg.git.merge_config_only_full_gate_globs),
        expected=on_every_route(['dark-factory-orchestrator.yaml']),
    ),
})


# Explicit '' on the dispatcher, so no env or yaml source can fill its globals.
_GLOBAL_COMMANDS_CLEARED = CarriedProbe(
    dispatcher={'test_command': '', 'lint_command': '', 'type_check_command': ''},
    host={'test_command': 'echo host', 'lint_command': 'echo host', 'type_check_command': 'echo host'},
    observe=lambda cfg: (cfg.test_command, cfg.lint_command, cfg.type_check_command),
    expected=on_every_route(('', '', '')),
)


def test_every_spec_carried_row_has_a_probe() -> None:
    assert set(_CARRIED_PROBES) == set(_rows(Fidelity.SPEC_CARRIED))
    all_probes = {**_CARRIED_PROBES, **_CARRIED_SUB_READ_PROBES}
    unrouted = sorted(name for name, probe in all_probes.items() if set(probe.expected) != set(ROUTES))
    assert not unrouted, f'These probes do not state an expected value for every route: {unrouted}'
    unrowed = sorted(key for key in _CARRIED_SUB_READ_PROBES if key.split('.')[0] not in MERGE_PATH_CONFIG_READS)
    assert not unrowed, f'These sub-read probes name no MERGE_PATH_CONFIG_READS row: {unrowed}'


async def _config_the_remote_bundle_receives(
    worktree: Path, dispatcher: OrchestratorConfig, host: OrchestratorConfig, modules: tuple[ModuleConfig, ...]
) -> OrchestratorConfig:
    spec = verify_runner.build_merge_verify_spec(dispatcher, list(modules), ('src/a/m.py',))
    wire_spec = verify_runner.spec_from_json(verify_runner.spec_to_json(spec))
    received: list[OrchestratorConfig] = []

    async def record_scoped(_worktree: Path, config: OrchestratorConfig, *_args: object, **_kwargs: object) -> VerifyResult:
        received.append(config)
        return VerifyResult(passed=True, test_output='', lint_output='', type_output='', summary='')

    async def clean_unscoped(*_args: object, **_kwargs: object) -> PostMergePyrightResult:
        return PostMergePyrightResult()

    result = await verify_runner.run_merge_verify_on_worktree(
        worktree, host, wire_spec, run_scoped=record_scoped, run_unscoped=clean_unscoped
    )
    assert result.passed and len(received) == 1, (result, received)
    return received[0]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('row', 'route'),
    [
        pytest.param(row, route, id=f'{row}-{route}')
        for row in _CARRIED_PROBES
        for route in ROUTES
    ],
)
async def test_spec_carried_read_takes_the_dispatchers_value(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, row: str, route: str
) -> None:
    await _assert_the_remote_takes_the_dispatchers_value(tmp_path, monkeypatch, row, _CARRIED_PROBES[row], route)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('sub_read', 'route'),
    [
        pytest.param(sub_read, route, id=f'{sub_read}-{route}')
        for sub_read in _CARRIED_SUB_READ_PROBES
        for route in ROUTES
    ],
)
async def test_carried_sub_read_takes_the_dispatchers_value(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sub_read: str, route: str
) -> None:
    await _assert_the_remote_takes_the_dispatchers_value(
        tmp_path, monkeypatch, sub_read, _CARRIED_SUB_READ_PROBES[sub_read], route
    )


@pytest.mark.asyncio
@pytest.mark.parametrize('route', list(ROUTES))
async def test_a_dispatcher_without_global_commands_clears_the_hosts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, route: str
) -> None:
    await _assert_the_remote_takes_the_dispatchers_value(
        tmp_path, monkeypatch, 'global commands cleared', _GLOBAL_COMMANDS_CLEARED, route
    )


async def _assert_the_remote_takes_the_dispatchers_value(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str, probe: CarriedProbe, route: str
) -> None:
    expected = probe.expected[route]
    host_root = tmp_path / 'host'
    host_root.mkdir()
    host = load_host_config(host_root, probe, monkeypatch)
    assert probe.observe(host) != expected, (
        f'{name} on the {route} route: the host already holds {expected!r}, so the case cannot '
        'tell the dispatcher value from the host value. Give the probe a host value that differs.'
    )
    worktree = tmp_path / 'merge-worktree'
    worktree.mkdir()
    received = await _config_the_remote_bundle_receives(
        worktree, OrchestratorConfig.model_validate(dict(probe.dispatcher)), host, ROUTES[route]
    )
    assert probe.observe(received) == expected, (
        f'{name} on the {route} route: the remote bundle saw {probe.observe(received)!r}, '
        f'not the dispatcher value {expected!r}. Reclassify the row; do not change production.'
    )
