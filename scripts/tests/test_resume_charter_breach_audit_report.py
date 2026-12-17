"""Guard the committed task 14164 damage-audit report against its frozen roster.

The subject here is a data artifact: docs/resume-charter-breach-audit-2026-12/
report.json, checked against population.json. The census script's behaviour is
tested in test_audit_resume_charter_breaches.py. This module reads docs/
beyond its imports, so it alone carries the whole-tree guard mark.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

import audit_resume_charter_breaches as arc
import pytest

pytestmark = pytest.mark.whole_tree_guard

AUDIT_DIR = Path(__file__).resolve().parents[2] / 'docs' / 'resume-charter-breach-audit-2026-12'


def test_the_committed_damage_audit_report_is_complete_against_the_frozen_roster() -> None:
    """The task 14164 audit report dispositions every approved roster id, validly, against the pinned roster."""
    population_bytes = (AUDIT_DIR / 'population.json').read_bytes()
    provenance = json.loads((AUDIT_DIR / 'provenance.json').read_text(encoding='utf-8'))
    # 'Frozen' is enforced, not assumed: an edited roster would otherwise certify any report.
    assert hashlib.sha256(population_bytes).hexdigest() == provenance['markup_escaping']['population_json_sha256']
    report = json.loads((AUDIT_DIR / 'report.json').read_text(encoding='utf-8'))
    violations = arc.validate_report(report, json.loads(population_bytes.decode('utf-8')))
    assert violations == [], '\n'.join(violations)
