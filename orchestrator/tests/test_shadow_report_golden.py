"""The full shadow report and the consequence view, rendered from one seeded store, match committed goldens.

The text is byte-compared against fixtures/shadow_report_golden/, with the
runs.db and results paths replaced by tokens; both machine forms validate
against the committed JSON schema (evals/shadow_report.schema.json). See
fixtures/shadow_report_golden/PROVENANCE.md for regeneration.
"""

from __future__ import annotations

import asyncio
import copy
import json
import sys
import tempfile
from pathlib import Path
from typing import Any

import jsonschema
import pytest
from _shadow_full_report_seed import (
    CONTROL,
    FABLE,
    GOLDEN_PRICING,
    N_MIN,
    OPUS,
    PHASE_SHAPES,
    seed_golden_store,
)
from _shadow_report_seed import PROJECT_ID, SeededProject, make_project

import orchestrator.evals.shadow_report as shadow_report_module
from orchestrator.evals.shadow_all_in import ALL_IN_TITLE
from orchestrator.evals.shadow_consequence_view import (
    read_consequence_view,
    render_consequence_view,
)
from orchestrator.evals.shadow_full_report import read_full_report, render_full_text
from orchestrator.evals.shadow_judge_report import JUDGING_TITLE

GOLDEN_DIR = Path(__file__).parent / 'fixtures' / 'shadow_report_golden'
FULL_REPORT_GOLDEN = GOLDEN_DIR / 'full_report.txt'
CONSEQUENCE_VIEW_GOLDEN = GOLDEN_DIR / 'consequence_view.txt'
SCHEMA_PATH = Path(shadow_report_module.__file__).with_name('shadow_report.schema.json')


async def _rendered(project: SeededProject) -> tuple[str, str, dict[str, Any], dict[str, Any]]:
    """The full report's text, the view's text, and both dicts after a JSON round trip."""
    await seed_golden_store(project)
    report = await read_full_report(
        project.db_path, project_id=PROJECT_ID, shapes=PHASE_SHAPES, candidate=None,
        control=CONTROL, n_min=N_MIN, pricing=GOLDEN_PRICING,
    )
    view = read_consequence_view(
        project.db_path, project_id=PROJECT_ID, arm=FABLE, against=OPUS, n_min=N_MIN,
    )

    def tokened(text: str) -> str:
        return text.replace(str(project.db_path), '<runs.db>').replace(
            str(project.results_dir), '<results>',
        )

    return (
        tokened(render_full_text(report)),
        tokened(render_consequence_view(view)),
        json.loads(json.dumps(report.to_dict())),
        json.loads(json.dumps(view.to_dict())),
    )


@pytest.fixture(scope='module')
def rendered(tmp_path_factory: pytest.TempPathFactory) -> tuple[str, str, dict[str, Any], dict[str, Any]]:
    # Seeded and rendered once per module: every test reads it, and a test
    # that alters a payload deep-copies it first.
    return asyncio.run(_rendered(make_project(tmp_path_factory.mktemp('golden'))))


@pytest.fixture(scope='module')
def validator() -> jsonschema.Draft202012Validator:
    schema = json.loads(SCHEMA_PATH.read_text())
    jsonschema.Draft202012Validator.check_schema(schema)
    return jsonschema.Draft202012Validator(schema)


def test_the_full_report_text_matches_the_golden(rendered):
    assert rendered[0] == FULL_REPORT_GOLDEN.read_text()


def test_the_consequence_view_text_matches_the_golden(rendered):
    assert rendered[1] == CONSEQUENCE_VIEW_GOLDEN.read_text()


def test_both_machine_forms_validate_against_the_schema(rendered, validator):
    validator.validate(rendered[2])
    validator.validate(rendered[3])


def _workflow_line(payload: dict[str, Any]) -> dict[str, Any]:
    [implementer] = [entry for entry in payload['shapes'] if entry['shape'] == 'implementer']
    return implementer['lines'][0]


def test_a_line_without_its_pairs_fails_the_schema(rendered, validator):
    payload = copy.deepcopy(rendered[2])
    del _workflow_line(payload)['pairs']

    assert not validator.is_valid(payload)


def test_a_line_with_an_unknown_key_fails_the_schema(rendered, validator):
    payload = copy.deepcopy(rendered[2])
    _workflow_line(payload)['surprise'] = 1

    assert not validator.is_valid(payload)


def test_a_view_claiming_the_report_kind_fails_the_schema(rendered, validator):
    payload = copy.deepcopy(rendered[3])
    payload['kind'] = 'shadow_report'

    assert not validator.is_valid(payload)


def test_the_golden_report_shows_what_the_store_was_seeded_to_show():
    golden = FULL_REPORT_GOLDEN.read_text()

    for needle in (
        'UNDERPOWERED', '[imputed]', 'CONTROL', 'lost to restarts', JUDGING_TITLE, ALL_IN_TITLE,
        'plan basis',
    ):
        assert needle in golden


def test_the_golden_view_names_its_pairs_and_a_variance_column():
    golden = CONSEQUENCE_VIEW_GOLDEN.read_text()

    assert 'pairs 2' in golden
    assert ' var ' in golden


if __name__ == '__main__':
    if sys.argv[1:] != ['--write']:
        print(f'usage: {sys.argv[0]} --write', file=sys.stderr)
        sys.exit(2)
    with tempfile.TemporaryDirectory() as scratch:
        full, view, _, _ = asyncio.run(_rendered(make_project(Path(scratch))))
    GOLDEN_DIR.mkdir(parents=True, exist_ok=True)
    FULL_REPORT_GOLDEN.write_text(full)
    CONSEQUENCE_VIEW_GOLDEN.write_text(view)
    print(FULL_REPORT_GOLDEN)
    print(CONSEQUENCE_VIEW_GOLDEN)
    print(shadow_report_module.__file__)
