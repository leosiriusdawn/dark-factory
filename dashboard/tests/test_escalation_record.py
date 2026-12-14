"""One escalation's full record, served on demand to the Escalations sidebar (task 13886).

The /escalations rows carry only what the tab renders; the sidebar reads the
rest of ONE record (its detail above all) from
``/api/v2/dashboard/escalation/{escalation_id}/{queue_id}``. The queue id is
the ESCALATIONS subsection id, percent-encoded by the client as one segment,
and the record is looked up in the same corpus walk the list is built from.
"""

from __future__ import annotations

import json
from pathlib import Path
from urllib.parse import quote

import pytest
from _served_reads import forget_served_reads
from escalation.models import Escalation

from dashboard.config import DashboardConfig


@pytest.fixture(autouse=True)
def _forget_route_reads():
    forget_served_reads()
    yield
    forget_served_reads()


def _record(esc_id: str, **extra) -> dict:
    return Escalation(
        id=esc_id, task_id='3', agent_role='implementer', severity='blocking',
        category='design_concern', summary=f'summary of {esc_id}',
        timestamp='2026-09-01T00:00:00+00:00', **extra,
    ).to_dict()


def _put(directory: Path, record: dict, *, archived: bool = False) -> None:
    target = directory / 'archive' / '2026-09-01' if archived else directory
    target.mkdir(parents=True, exist_ok=True)
    (target / f"{record['id']}.json").write_text(json.dumps(record))


def _config(root: Path) -> DashboardConfig:
    config = DashboardConfig(project_root=root, known_project_roots=[], escalation_urls={})
    config.escalations_dir.mkdir(parents=True, exist_ok=True)
    config.reconciliation_escalations_dir.mkdir(parents=True, exist_ok=True)
    return config


def _url(escalation_id: str, queue_id: str) -> str:
    return f'/api/v2/dashboard/escalation/{escalation_id}/{quote(queue_id, safe="")}'


def test_a_live_record_is_served_whole(client, tmp_path):
    config = _config(tmp_path)
    record = _record(
        'esc-3-1', detail='d' * 5000, dedupe_count=2,
        dedupe_children=['esc-3-2', 'esc-3-3'], triage_note='verified',
    )
    _put(config.escalations_dir, record)
    client.app.state.config = config

    resp = client.get(_url('esc-3-1', str(tmp_path)))

    assert resp.status_code == 200
    assert resp.json() == {'ESCALATION_RECORD': record}


def test_the_reconciliation_queue_is_addressed_by_its_id(client, tmp_path):
    config = _config(tmp_path)
    record = _record('esc-recon-1', detail='why the reconciler stopped')
    _put(config.reconciliation_escalations_dir, record)
    client.app.state.config = config

    resp = client.get(_url('esc-recon-1', 'reconciliation'))

    assert resp.status_code == 200
    assert resp.json()['ESCALATION_RECORD']['detail'] == 'why the reconciler stopped'


def test_an_unknown_queue_is_not_found(client, tmp_path):
    config = _config(tmp_path)
    _put(config.escalations_dir, _record('esc-3-1'))
    client.app.state.config = config

    resp = client.get(_url('esc-3-1', str(tmp_path / 'elsewhere')))

    assert resp.status_code == 404
    body = resp.json()
    assert (body['error'], body['miss']) == ('escalation_not_found', 'unknown_queue')
    assert str(tmp_path / 'elsewhere') in body['detail']


def test_an_archived_only_record_is_not_found(client, tmp_path):
    config = _config(tmp_path)
    _put(config.escalations_dir, _record('esc-3-1', status='resolved'), archived=True)
    client.app.state.config = config

    resp = client.get(_url('esc-3-1', str(tmp_path)))

    assert resp.status_code == 404
    body = resp.json()
    assert (body['error'], body['miss']) == ('escalation_not_found', 'absent')
    assert 'live queue' in body['detail']


def test_a_queue_directory_the_server_could_not_read_is_a_server_failure(client, tmp_path):
    config = DashboardConfig(project_root=tmp_path, known_project_roots=[], escalation_urls={})
    config.reconciliation_escalations_dir.mkdir(parents=True, exist_ok=True)
    client.app.state.config = config

    resp = client.get(_url('esc-3-1', str(tmp_path)))

    assert resp.status_code == 503
    body = resp.json()
    assert (body['error'], body['miss']) == ('escalation_queue_unread', 'unreached')
    assert str(config.escalations_dir) in body['detail']


def test_an_id_several_live_records_carry_is_a_conflict(client, tmp_path):
    config = _config(tmp_path)
    _put(config.escalations_dir, _record('esc-3-1'))
    (config.escalations_dir / 'esc-3-1-copy.json').write_text(json.dumps(_record('esc-3-1')))
    client.app.state.config = config

    resp = client.get(_url('esc-3-1', str(tmp_path)))

    assert resp.status_code == 409
    body = resp.json()
    assert (body['error'], body['miss']) == ('escalation_ambiguous', 'ambiguous')
