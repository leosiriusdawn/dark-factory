"""The blocker severity checker's agent boundary (task 12182).

Drives the public API of ``orchestrator.agents.blocker_severity_checker``:
the role, the prompt builder over the pilot's template, the shipped schema
and the typed parse of the agent's structured output.
"""

from __future__ import annotations

import json
import operator

import pytest

from orchestrator.agents.blocker_severity_checker import (
    BLOCKER_SEVERITY_CHECKER,
    FINDING_FIELDS,
    VERIFIER_SCHEMA,
    CheckerVerdict,
    Confidence,
    FindingVerdict,
    IntroducedByChange,
    InvalidVerdict,
    SeverityOpinion,
    build_verifier_prompt,
    finding_id,
    parse_verdicts,
)

_PILOT_SYSTEM = (
    'You verify findings from an automated code review. Follow the instructions '
    'exactly and return only the required JSON.'
)
_BASE = '0123abcd4567ef'
_TASK = {
    'title': 'T', 'description': 'D', 'testStrategy': 'TS', 'details': 'DET',
    'status': 'in-progress',
}


def _finding(desc: str, **extra) -> dict:
    return {
        'severity': 'blocking', 'category': 'correctness', 'location': 'a.py:1',
        'description': desc, 'suggested_fix': 'fix it', **extra,
    }


def _verdict(fid: str, **over) -> dict:
    entry = {
        'id': fid, 'verdict': 'real', 'introduced_by_change': 'yes',
        'severity_opinion': 'blocking', 'confidence': 'high', 'evidence': 'a.py:1 shows it.',
    }
    entry.update(over)
    return entry


class TestRole:
    def test_identity_and_defaults(self):
        role = BLOCKER_SEVERITY_CHECKER
        assert role.name == 'blocker_severity_checker'
        assert role.default_model == 'claude-fable-5-2'
        assert role.default_budget == 8.0
        assert role.default_max_turns == 60

    @pytest.mark.parametrize('tool', ['Edit', 'Write', 'NotebookEdit', 'WebFetch', 'WebSearch'])
    def test_is_read_only_and_offline(self, tool):
        assert tool in BLOCKER_SEVERITY_CHECKER.disallowed_tools

    def test_grants_no_tool_and_no_mcp_server(self):
        role = BLOCKER_SEVERITY_CHECKER
        assert role.allowed_tools == []
        assert role.mcp_families == frozenset()
        assert role.strict_mcp_scope is True
        assert role.edits_files is False

    def test_is_sandboxed_like_the_reviewers(self):
        # It runs Bash in the live task worktree on agent-authored input.
        assert BLOCKER_SEVERITY_CHECKER.sandboxed is True

    def test_system_prompt_is_the_pilots(self):
        assert BLOCKER_SEVERITY_CHECKER.system_prompt == _PILOT_SYSTEM


class TestPrompt:
    def _prompt(self, findings=None, plan=None, task=None) -> str:
        return build_verifier_prompt(
            _TASK if task is None else task, plan,
            [_finding('d0'), _finding('d1')] if findings is None else findings, _BASE,
        )

    def test_every_placeholder_is_filled(self):
        prompt = self._prompt(plan={'steps': []})
        for name in ('{task}', '{plan}', '{findings}', '{base}'):
            assert name not in prompt

    def test_the_ruled_diff_instruction_names_the_base(self):
        prompt = self._prompt()
        assert f'`git diff {_BASE}...HEAD` is the diff' in prompt
        assert f'and {_BASE} its base' in prompt
        assert 'git show HEAD' not in prompt
        assert 'HEAD^' not in prompt

    def test_task_block_is_the_pilots_four_fields(self):
        prompt = self._prompt()
        expected = json.dumps(
            {'title': 'T', 'description': 'D', 'test_strategy': 'TS', 'details': 'DET'},
            indent=1,
        )
        assert expected in prompt

    def test_a_missing_task_key_renders_as_null(self):
        prompt = self._prompt(task={'title': 'only'})
        expected = json.dumps(
            {'title': 'only', 'description': None, 'test_strategy': None, 'details': None},
            indent=1,
        )
        assert expected in prompt

    def test_findings_are_numbered_in_input_order_with_the_five_fields(self):
        findings = [
            _finding('first', reviewer='r1'),
            {'severity': 'suggestion', 'description': 'second'},
        ]
        prompt = self._prompt(findings=findings)
        expected = [
            {'id': 'F0', **{k: findings[0][k] for k in FINDING_FIELDS}},
            {'id': 'F1', 'severity': 'suggestion', 'category': '', 'location': '',
             'description': 'second', 'suggested_fix': ''},
        ]
        assert json.dumps(expected, indent=1) in prompt
        assert 'r1' not in prompt
        assert FINDING_FIELDS == ('severity', 'category', 'location', 'description', 'suggested_fix')
        assert finding_id(3) == 'F3'

    def test_plan_is_cut_to_5000_characters(self):
        plan = {'analysis': 'x' * 9000}
        prompt = self._prompt(plan=plan)
        cut = json.dumps(plan)[:5000]
        assert cut in prompt
        assert json.dumps(plan)[:5001] not in prompt

    @pytest.mark.parametrize('plan', [None, {}])
    def test_no_plan_renders_none(self, plan):
        assert '## Implementation plan (may be truncated)\n\n(none)\n' in self._prompt(plan=plan)

    def test_substitution_is_single_pass(self):
        prompt = self._prompt(findings=[_finding('see {plan} and {base} and {task}')])
        assert 'see {plan} and {base} and {task}' in prompt


class TestSchema:
    def test_required_item_keys_are_the_six_fields(self):
        items = VERIFIER_SCHEMA['properties']['verdicts']['items']
        assert items['required'] == [
            'id', 'verdict', 'introduced_by_change', 'severity_opinion', 'confidence', 'evidence',
        ]

    def test_schema_is_frozen_at_the_top_level(self):
        pytest.raises(TypeError, operator.setitem, VERIFIER_SCHEMA, 'type', 'array')

    @pytest.mark.parametrize(('enum', 'field'), [
        (CheckerVerdict, 'verdict'),
        (IntroducedByChange, 'introduced_by_change'),
        (SeverityOpinion, 'severity_opinion'),
        (Confidence, 'confidence'),
    ])
    def test_vocabulary_matches_the_schema(self, enum, field):
        props = VERIFIER_SCHEMA['properties']['verdicts']['items']['properties']
        assert [member.value for member in enum] == props[field]['enum']


class TestParse:
    def test_valid_payload_parses_in_finding_order(self):
        payload = {'verdicts': [
            _verdict('F1', verdict='not_real', severity_opinion='n/a', confidence='low'),
            _verdict('F0', severity_opinion='suggestion', introduced_by_change='unclear'),
        ]}

        verdicts = parse_verdicts(payload, 2)

        assert verdicts == (
            FindingVerdict(
                finding_id='F0', verdict=CheckerVerdict.REAL,
                introduced_by_change=IntroducedByChange.UNCLEAR,
                severity_opinion=SeverityOpinion.SUGGESTION, confidence=Confidence.HIGH,
                evidence='a.py:1 shows it.',
            ),
            FindingVerdict(
                finding_id='F1', verdict=CheckerVerdict.NOT_REAL,
                introduced_by_change=IntroducedByChange.YES,
                severity_opinion=SeverityOpinion.NOT_APPLICABLE, confidence=Confidence.LOW,
                evidence='a.py:1 shows it.',
            ),
        )
        assert verdicts[1].severity_opinion is SeverityOpinion.NOT_APPLICABLE

    def test_verdict_is_frozen(self):
        (verdict,) = parse_verdicts({'verdicts': [_verdict('F0')]}, 1)
        pytest.raises(AttributeError, setattr, verdict, 'verdict', CheckerVerdict.NOT_REAL)

    @pytest.mark.parametrize('payload', [None, [], 'x', {'other': []}, {'verdicts': 'x'}])
    def test_malformed_payload_is_invalid(self, payload):
        with pytest.raises(InvalidVerdict):
            parse_verdicts(payload, 1)

    def test_missing_id_is_named(self):
        with pytest.raises(InvalidVerdict, match='F1'):
            parse_verdicts({'verdicts': [_verdict('F0')]}, 2)

    def test_extra_id_is_named(self):
        with pytest.raises(InvalidVerdict, match='F9'):
            parse_verdicts({'verdicts': [_verdict('F0'), _verdict('F9')]}, 1)

    def test_duplicate_id_is_named(self):
        with pytest.raises(InvalidVerdict, match='F0'):
            parse_verdicts({'verdicts': [_verdict('F0'), _verdict('F0')]}, 1)

    def test_missing_field_is_named(self):
        entry = _verdict('F0')
        del entry['confidence']
        with pytest.raises(InvalidVerdict, match='confidence'):
            parse_verdicts({'verdicts': [entry]}, 1)

    @pytest.mark.parametrize(('field', 'value'), [
        ('verdict', 'maybe'),
        ('introduced_by_change', 'perhaps'),
        ('severity_opinion', 'critical'),
        ('confidence', 'certain'),
    ])
    def test_off_vocabulary_value_is_named(self, field, value):
        with pytest.raises(InvalidVerdict, match=value):
            parse_verdicts({'verdicts': [_verdict('F0', **{field: value})]}, 1)
