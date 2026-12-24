"""The daemon's per-attempt agent cgroups inside its service (plans/per-consumer-resource-recording-prd.md D9, C5).

Contract: docs/cgroup-slice-topology.md §Agent cgroups. The fake cgroupfs is
orchestrator/tests/_agent_cgroup_tree.py.
"""

from __future__ import annotations

import os

import pytest
from _agent_cgroup_tree import SUBTREE_CONTROL, split_service_tree

from orchestrator.agent_cgroups import SplitRefusal, SplitService, prepare_service_split


class TestServiceSplit:
    def test_a_daemon_subgroup_in_its_project_service_splits_with_memory_only(self, tmp_path):
        service_dir, own = split_service_tree(tmp_path)

        outcome = prepare_service_split('test', own, cgroup_root=tmp_path)

        assert outcome == SplitService(service_dir)
        assert (service_dir / SUBTREE_CONTROL).read_text() == '+memory'

    @pytest.mark.parametrize(
        'own',
        [
            pytest.param('/df.slice/df-test.slice/orchestrator-test.service', id='service-itself'),
            pytest.param('', id='empty-path'),
        ],
    )
    def test_a_path_that_is_not_the_daemon_subgroup_is_refused(self, tmp_path, own):
        service_dir, _ = split_service_tree(tmp_path)

        outcome = prepare_service_split('test', own, cgroup_root=tmp_path)

        assert isinstance(outcome, SplitRefusal)
        assert repr(own) in outcome.reason
        assert (service_dir / SUBTREE_CONTROL).read_text() == ''

    @pytest.mark.parametrize(
        'tree',
        [
            pytest.param({'slices': ('app.slice',)}, id='outside-the-project-slice'),
            pytest.param({'project_id': 'other', 'service': 'orchestrator-other.service'}, id='another-projects-slice'),
            pytest.param({'service': 'fused-memory.service'}, id='not-an-orchestrator-service'),
        ],
    )
    def test_a_daemon_subgroup_in_the_wrong_place_is_refused(self, tmp_path, tree):
        service_dir, own = split_service_tree(tmp_path, **tree)

        outcome = prepare_service_split('test', own, cgroup_root=tmp_path)

        assert isinstance(outcome, SplitRefusal)
        assert repr(own) in outcome.reason
        assert (service_dir / SUBTREE_CONTROL).read_text() == ''

    def test_an_empty_project_id_is_refused(self, tmp_path):
        service_dir, own = split_service_tree(tmp_path)

        outcome = prepare_service_split('', own, cgroup_root=tmp_path)

        assert isinstance(outcome, SplitRefusal)
        assert "project id ''" in outcome.reason
        assert (service_dir / SUBTREE_CONTROL).read_text() == ''

    def test_a_service_that_offers_no_memory_controller_is_refused(self, tmp_path):
        service_dir, own = split_service_tree(tmp_path, controllers='cpu pids')

        outcome = prepare_service_split('test', own, cgroup_root=tmp_path)

        assert isinstance(outcome, SplitRefusal)
        assert str(service_dir / 'cgroup.controllers') in outcome.reason
        assert (service_dir / SUBTREE_CONTROL).read_text() == ''

    def test_a_service_whose_tree_is_absent_is_refused(self, tmp_path):
        own = '/df.slice/df-test.slice/orchestrator-test.service/daemon'

        outcome = prepare_service_split('test', own, cgroup_root=tmp_path)

        assert isinstance(outcome, SplitRefusal)
        assert 'cgroup.controllers' in outcome.reason

    @pytest.mark.skipif(os.geteuid() == 0, reason='root writes a 0o444 file regardless of its mode')
    def test_a_read_only_subtree_control_is_refused(self, tmp_path):
        service_dir, own = split_service_tree(tmp_path)
        (service_dir / SUBTREE_CONTROL).chmod(0o444)

        outcome = prepare_service_split('test', own, cgroup_root=tmp_path)

        assert isinstance(outcome, SplitRefusal)
        assert str(service_dir / SUBTREE_CONTROL) in outcome.reason
        assert (service_dir / SUBTREE_CONTROL).read_text() == ''

    def test_a_write_that_fails_is_refused_with_the_error_and_never_raised(self, tmp_path):
        service_dir, own = split_service_tree(tmp_path)
        (service_dir / SUBTREE_CONTROL).unlink()
        (service_dir / SUBTREE_CONTROL).mkdir()

        outcome = prepare_service_split('test', own, cgroup_root=tmp_path)

        assert isinstance(outcome, SplitRefusal)
        assert 'IsADirectoryError' in outcome.reason
        assert str(service_dir / SUBTREE_CONTROL) in outcome.reason
