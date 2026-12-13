"""The ``merge_phase_strand`` submodel and its escalation category: code defaults, bounds and reload tier (task 4589).

Defaults are asserted under the ``code_default_config`` fixture, so the shipped
dark-factory-orchestrator.yaml never leaks into them.
"""

from __future__ import annotations

import pytest
from escalation.categories import EscalationCategory
from pydantic import ValidationError

from orchestrator.config import RELOADABLE_FIELDS, OrchestratorConfig
from orchestrator.merge_phase_strand_config import MergePhaseStrandConfig


@pytest.mark.usefixtures('code_default_config')
def test_the_code_defaults(tmp_path):
    merge_phase_strand = OrchestratorConfig(project_root=tmp_path).merge_phase_strand

    assert merge_phase_strand.enabled is True
    assert merge_phase_strand.threshold_secs == 1800.0


@pytest.mark.parametrize('bad_value', [0, -1.0])
def test_a_non_positive_threshold_is_rejected(bad_value):
    with pytest.raises(ValidationError, match='threshold_secs'):
        MergePhaseStrandConfig(threshold_secs=bad_value)


@pytest.mark.parametrize('path', ['merge_phase_strand.enabled', 'merge_phase_strand.threshold_secs'])
def test_every_leaf_reloads(path):
    assert path in RELOADABLE_FIELDS


def test_the_strand_category_is_registered():
    assert EscalationCategory('merge_phase_stranded') == 'merge_phase_stranded'
