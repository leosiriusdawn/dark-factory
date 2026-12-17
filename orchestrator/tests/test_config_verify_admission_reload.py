"""T2: verify-admission config knobs + green-tier reload registration
(task 2390; PRD plans/verify-oversubscription-control-prd.md).

Fixtures are kept MODULE-LOCAL (not conftest.py) — a conftest.py edit trips
verify.py's has_conftest and forces the merge-time verify to fall back to
running the full owning-package suite instead of a scoped subset (mirrors
test_config_psi_admission_reload.py's stated rationale).
"""

from __future__ import annotations

import asyncio
import hashlib
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast
from unittest.mock import MagicMock

import pytest
import yaml
from pydantic import ValidationError

from orchestrator.config import (
    RELOADABLE_FIELDS,
    OrchestratorConfig,
    apply_reload,
    diff_config,
    load_config,
)
from orchestrator.event_store import EventStore
from orchestrator.harness import Harness
from orchestrator.run_store import RunStore
from orchestrator.verify import admission_policy
from orchestrator.verify_admission_gate import AdmissionPlan, gate_for


@pytest.mark.usefixtures("code_default_config")
class TestVerifyAdmissionConfigDefaults:
    """Default-on (spec-mandated) with a conservative single-slot floor and
    empty per-role nice overrides (defer to shared.verify_admission.nice_prefix).
    """

    def test_defaults_on_bare_config(self, tmp_path):
        cfg = OrchestratorConfig()
        assert cfg.verify_admission_enabled is True
        assert cfg.verify_admission_task_slots == 1
        # task 2501: the default is now per-project (uid + a short hash of
        # the resolved project_root), not the old UID-only host-global path
        # that let co-tenant projects collide on one shared slots dir.
        expected = (
            f'/tmp/df-verify-slots-{os.getuid()}-'
            + hashlib.sha256(str(Path(tmp_path).resolve()).encode()).hexdigest()[:12]
        )
        assert cfg.verify_admission_slots_dir == expected
        assert cfg.verify_admission_slots_dir != f'/tmp/df-verify-slots-{os.getuid()}'
        assert cfg.verify_admission_nice_merge == ''
        assert cfg.verify_admission_nice_task == ''
        assert cfg.verify_admission_nice_background == ''


class TestVerifyAdmissionTaskSlotsValidation:
    """ge=1 floor: a non-positive slot count would admit nothing (or is
    nonsensical), so it is rejected at construction.
    """

    @pytest.mark.parametrize('bad_value', [0, -1])
    def test_sub_minimum_rejected(self, bad_value):
        with pytest.raises(ValidationError):
            OrchestratorConfig(verify_admission_task_slots=bad_value)

    @pytest.mark.parametrize('good_value', [1, 2, 4])
    def test_valid_values_accepted(self, good_value):
        cfg = OrchestratorConfig(verify_admission_task_slots=good_value)
        assert cfg.verify_admission_task_slots == good_value


class TestVerifyAdmissionReloadDisposition:
    """Every verify_admission knob but the slots dir is green-tier: hot-reloadable
    without a process restart, mirroring the psi_admission submodel-group pattern.
    """

    @pytest.mark.parametrize(
        'field',
        [
            'verify_admission_enabled',
            'verify_admission_task_slots',
            'verify_admission_nice_merge',
            'verify_admission_nice_task',
            'verify_admission_nice_background',
            'verify_admission_order',
            'verify_admission_background_promote_secs',
            'verify_admission_wait_alarm_secs',
            'verify_admission_priority_age_secs',
        ],
    )
    def test_every_field_is_reloadable(self, field):
        assert field in RELOADABLE_FIELDS, (
            f'{field!r} is expected to be green-tier reloadable but is '
            f'missing from RELOADABLE_FIELDS'
        )

    @pytest.mark.usefixtures("code_default_config")
    def test_task_slots_edit_lands_in_applied_candidates_not_restart_required(self):
        live = OrchestratorConfig(verify_admission_task_slots=1)
        fresh = OrchestratorConfig(verify_admission_task_slots=2)
        diff = diff_config(live, fresh)
        assert 'verify_admission_task_slots' in diff.applied_candidates
        assert 'verify_admission_task_slots' not in diff.restart_required

    @pytest.mark.usefixtures("code_default_config")
    def test_apply_reload_applies_in_place(self):
        live = OrchestratorConfig(verify_admission_task_slots=1)
        fresh = OrchestratorConfig(verify_admission_task_slots=2)
        report = apply_reload(live, fresh)
        assert report['reloaded'] is True
        assert report['applied']['verify_admission_task_slots'] == {
            'old': 1, 'new': 2,
        }
        assert 'verify_admission_task_slots' not in report['restart_required']
        assert live.verify_admission_task_slots == 2


@pytest.mark.usefixtures("code_default_config")
class TestVerifyAdmissionSlotsDirReload:
    """task 2501: the per-project derived default must survive an
    apply_reload round-trip (model_validate(model_dump()) re-runs the
    idempotent _default_verify_admission_slots_dir validator against an
    already-derived, non-empty value).

    task 12399: the slots dir is restart-only. gate_for keys the in-process
    admission gate by it, and the shared.verify_admission flock slots live in
    it, so hot-applying a new dir would split both into two pools that each
    admit up to the slot count.
    """

    def test_reload_of_sibling_field_preserves_derived_default(self):
        live = OrchestratorConfig()
        fresh = OrchestratorConfig(verify_admission_task_slots=2)
        before = live.verify_admission_slots_dir

        report = apply_reload(live, fresh)

        assert report['reloaded'] is True
        assert live.verify_admission_slots_dir == before
        assert live.verify_admission_slots_dir != f'/tmp/df-verify-slots-{os.getuid()}'

    @pytest.mark.defect('explore:20261202T072310:2')
    def test_a_slots_dir_change_is_restart_required(self):
        live = OrchestratorConfig()
        before = live.verify_admission_slots_dir

        report = apply_reload(live, OrchestratorConfig(verify_admission_slots_dir='/data/x/slots'))

        assert 'verify_admission_slots_dir' in report['restart_required']
        assert 'verify_admission_slots_dir' not in report['applied']
        assert live.verify_admission_slots_dir == before

    @pytest.mark.defect('explore:20261202T072310:2')
    def test_the_slots_dir_is_not_reloadable(self):
        assert 'verify_admission_slots_dir' not in RELOADABLE_FIELDS


class TestVerifyAdmissionOrderingKnobs:
    """Task 5628 (plans/verify-admission-fifo-prd.md): the admission gate's
    order, background promotion age and wait alarm age."""

    @pytest.mark.usefixtures('code_default_config')
    def test_code_defaults_preserve_todays_unordered_admission(self):
        cfg = OrchestratorConfig()
        assert cfg.verify_admission_order == 'unordered'
        assert cfg.verify_admission_background_promote_secs == 7200.0
        assert cfg.verify_admission_wait_alarm_secs == 43200.0
        assert cfg.verify_admission_priority_age_secs == 14400.0

    def test_an_unknown_order_is_rejected(self):
        with pytest.raises(ValidationError):
            OrchestratorConfig(verify_admission_order=cast(Any, 'fifo'))

    def test_arrival_order_is_accepted(self):
        assert OrchestratorConfig(verify_admission_order='arrival').verify_admission_order == 'arrival'

    def test_priority_order_is_accepted(self):
        assert OrchestratorConfig(verify_admission_order='priority').verify_admission_order == 'priority'

    @pytest.mark.parametrize(
        'field',
        [
            'verify_admission_background_promote_secs',
            'verify_admission_wait_alarm_secs',
            'verify_admission_priority_age_secs',
        ],
    )
    @pytest.mark.parametrize('bad_value', [0, -1])
    def test_non_positive_ages_are_rejected(self, field, bad_value):
        with pytest.raises(ValidationError):
            OrchestratorConfig(**{field: bad_value})

    @pytest.mark.parametrize(
        'field',
        [
            'verify_admission_background_promote_secs',
            'verify_admission_wait_alarm_secs',
            'verify_admission_priority_age_secs',
        ],
    )
    @pytest.mark.parametrize('good_value', [1.5])
    def test_a_positive_fractional_age_is_accepted(self, field, good_value):
        assert getattr(OrchestratorConfig(**{field: good_value}), field) == good_value

    @pytest.mark.usefixtures("code_default_config")
    def test_apply_reload_applies_all_three_in_place(self):
        live = OrchestratorConfig()
        fresh = OrchestratorConfig(
            verify_admission_order='arrival',
            verify_admission_background_promote_secs=60.0,
            verify_admission_wait_alarm_secs=600.0,
        )

        report = apply_reload(live, fresh)

        for field in (
            'verify_admission_order',
            'verify_admission_background_promote_secs',
            'verify_admission_wait_alarm_secs',
        ):
            assert field in report['applied']
            assert field not in report['restart_required']
        assert live.verify_admission_order == 'arrival'
        assert live.verify_admission_background_promote_secs == 60.0
        assert live.verify_admission_wait_alarm_secs == 600.0

    @pytest.mark.usefixtures("code_default_config")
    def test_apply_reload_applies_the_priority_age_in_place(self):
        live = OrchestratorConfig()
        fresh = OrchestratorConfig(verify_admission_priority_age_secs=3600.0)

        report = apply_reload(live, fresh)

        assert report['applied']['verify_admission_priority_age_secs'] == {
            'old': 14400.0, 'new': 3600.0,
        }
        assert 'verify_admission_priority_age_secs' not in report['restart_required']
        assert live.verify_admission_priority_age_secs == 3600.0

    @pytest.mark.usefixtures("code_default_config")
    def test_the_gate_policy_carries_the_priority_age_and_follows_a_reload(self):
        live = OrchestratorConfig(verify_admission_order='priority')
        assert admission_policy(live).order == 'priority'
        assert admission_policy(live).priority_age_secs == 14400.0

        apply_reload(live, OrchestratorConfig(
            verify_admission_order='priority', verify_admission_priority_age_secs=900.0,
        ))

        assert admission_policy(live).priority_age_secs == 900.0


def _write_admission_yaml(path: Path, slots_dir: Path, *, task_slots: int) -> None:
    path.write_text(yaml.safe_dump({
        'verify_admission_slots_dir': str(slots_dir),
        'verify_admission_task_slots': task_slots,
        'verify_admission_order': 'arrival',
    }))


def _make_reload_harness(tmp_path: Path, monkeypatch) -> tuple[Harness, Path]:
    """A Harness whose config the REAL load_config() reads off an on-disk YAML,
    so a later YAML edit plus ``harness.reload_config()`` is the operator's path.

    Mirrors test_config_reload_integration_gate.py::_make_reload_harness (copied,
    not imported: a test file never imports another test file).
    """
    config_path = tmp_path / 'orchestrator.yaml'
    _write_admission_yaml(config_path, tmp_path / 'slots', task_slots=1)
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(config_path))

    harness = Harness(load_config())
    harness._run_store = MagicMock(spec=RunStore)
    harness._run_id = 'run-test-0001'
    harness.event_store = EventStore(tmp_path / 'events.db', 'run-test-0001')
    return harness, config_path


_SETTLE_YIELDS = 1000


async def _settle(predicate: Callable[[], bool], *, label: str) -> None:
    """Yield the event loop until *predicate* holds.

    Every leg this file waits on runs on the test's own loop, so a count of
    zero-length yields bounds the wait and no clock does: a predicate that
    never holds fails here by *label*, whatever the host load.
    """
    for _ in range(_SETTLE_YIELDS):
        if predicate():
            return
        await asyncio.sleep(0)
    raise AssertionError(f'{label}: still false after {_SETTLE_YIELDS} loop yields')


class TestReloadReoffersQueuedTurns:
    """A reload that raises the slot count grants queued legs at once, with no
    arrival or departure to run the gate's dispatch (task 12399)."""

    @pytest.mark.asyncio
    @pytest.mark.defect('explore:20261202T072310:1')
    async def test_a_raised_slot_count_grants_both_queued_waiters(self, tmp_path, monkeypatch):
        harness, config_path = _make_reload_harness(tmp_path, monkeypatch)
        gate = gate_for(Path(harness.config.verify_admission_slots_dir))
        release = asyncio.Event()
        entered = {task_id: asyncio.Event() for task_id in ('H', 'W1', 'W2')}

        async def leg(task_id: str) -> None:
            request = AdmissionPlan.begin(role='task', task_id=task_id).request(
                module='orchestrator', scope_kind=None,
            )
            async with gate.admit(request, lambda: admission_policy(harness.config)):
                entered[task_id].set()
                await release.wait()

        legs = [asyncio.create_task(leg('H'))]
        await _settle(lambda: entered['H'].is_set(), label='H holds the only slot')
        legs += [asyncio.create_task(leg(task_id)) for task_id in ('W1', 'W2')]
        try:
            await _settle(lambda: gate.snapshot().depth == 2, label='W1 and W2 queue')

            _write_admission_yaml(config_path, tmp_path / 'slots', task_slots=3)
            report = await harness.reload_config()

            assert report['applied']['verify_admission_task_slots'] == {'old': 1, 'new': 3}
            await _settle(
                lambda: entered['W1'].is_set() and entered['W2'].is_set(),
                label='the reload grants W1 and W2 a turn',
            )
            assert not release.is_set()
            assert [h.request.task_id for h in gate.snapshot().holders] == ['H', 'W1', 'W2']
            assert gate.snapshot().depth == 0
        finally:
            release.set()
            await asyncio.gather(*legs, return_exceptions=True)
