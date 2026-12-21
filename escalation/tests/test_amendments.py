"""The post-filing-additions seam: ``escalation.amendments`` (task 6319).

Every writer of ``Escalation.amendments`` goes through this module's one
append-and-trim policy, and every late resolution through its capture policy.
The queue-level suites (test_queue.py's incoming-framing and late-resolution
tests, test_amend_escalation.py) prove both through the queue's public methods;
this file states what only the module's own seam can state, on in-memory
records with no queue and no filesystem: that the module sits below the queue,
how ``elide`` marks a cut, how ``append_amendment_capped`` records, refuses and
sheds, and how the late-resolution predicate, builder, cap and class stamp decide.

Bounds are derived from the constants' NAMES, never their values, so a retune
of any cap leaves these tests meaningful.
"""

from __future__ import annotations

import json
import logging
import subprocess
import sys
from typing import Any

import pytest
from df_pytest_child_env import workspace_child_env

from escalation.amendments import (
    MAX_AMENDMENT_DETAIL_CHARS,
    MAX_AMENDMENT_LINE_CHARS,
    MAX_AMENDMENT_OPTIONS,
    MAX_AMENDMENTS,
    MAX_LATE_RESOLUTION_CHARS,
    MAX_LATE_RESOLUTIONS,
    RepeatScope,
    amendment_room,
    append_amendment_capped,
    append_late_resolution_capped,
    build_late_resolution,
    elide,
    has_framing,
    is_late_resolution_worth_capturing,
    stamped_resolution_class,
)
from escalation.classify import classify_resolver_tier, default_resolution_class_for_resolver
from escalation.models import (
    NOTE_TO_FILE_CLASS,
    RESOLUTION_CLASS_REQUIRED_CODE,
    Escalation,
    LateResolution,
    ResolutionClassRequired,
)

pytestmark = pytest.mark.medium


def _esc(**overrides: Any) -> Escalation:
    """A real ``escalation.models.Escalation`` carrying its own non-empty framing."""
    fields: dict[str, Any] = {
        'id': 'esc-T1-1',
        'task_id': 'T1',
        'agent_role': 'escalation-watcher-auto',
        'severity': 'blocking',
        'category': 'design_concern',
        'level': 2,
        'root_cause': 'own root cause',
        'summary': 'own summary',
        'detail': 'own detail',
        'options': ['A: own option'],
    }
    fields.update(overrides)
    return Escalation(**fields)


class TestAmendmentsModuleIsALeaf:
    """The structural property that lets queue.py import this module downward."""

    def test_importing_amendments_pulls_in_only_itself_over_models_and_classify(self):
        """Fresh-interpreter probe: over models and classify, the delta is this module.

        Leaf-ness is a runtime property, so it is probed at runtime: a source
        scan is defeated by relative imports and ``importlib.import_module``,
        and falsely tripped by prose.  The module may import
        ``escalation.models`` and ``escalation.classify`` (the late-resolution
        policy routes resolver tiers through classify), never queue or server.
        """
        probe = (
            'import json\n'
            'import sys\n'
            'import escalation\n'
            'import escalation.models\n'
            'import escalation.classify\n'
            "before = {m for m in sys.modules if m.startswith('escalation')}\n"
            'import escalation.amendments\n'
            "after = {m for m in sys.modules if m.startswith('escalation')}\n"
            'print(json.dumps({\n'
            "    'delta': sorted(after - before),\n"
            "    'upward': sorted(after & {'escalation.queue', 'escalation.server'}),\n"
            '}))\n'
        )
        proc = subprocess.run(
            [sys.executable, '-c', probe],
            capture_output=True,
            text=True,
            timeout=60,
            env=workspace_child_env(),
        )
        # A probe that dies during import reports nothing and would otherwise
        # pass vacuously, so survival is asserted first.
        assert proc.returncode == 0, (
            f'leaf-ness probe failed to run (rc={proc.returncode}).\n'
            f'stdout: {proc.stdout}\nstderr: {proc.stderr}'
        )
        report = json.loads(proc.stdout)
        expected = ['escalation.amendments']
        assert report['delta'] == expected, (
            'escalation.amendments may import escalation.models and '
            'escalation.classify, never queue or server, so that queue.py can '
            'import it downward. Over those two it now also pulls in: '
            f"{sorted(set(report['delta']) - set(expected))}"
        )
        assert report['upward'] == [], (
            'importing escalation.amendments loaded a module above it: '
            f"{report['upward']}"
        )


class TestElide:
    def test_text_within_the_limit_is_returned_unchanged(self):
        assert elide('abcde', 5) == ('abcde', 0)

    def test_text_over_the_limit_keeps_the_head_and_counts_the_rest(self):
        text = 'x' * 15
        kept, dropped = elide(text, 10)
        assert dropped == len(text) - 10
        assert kept.startswith(text[:10])

    def test_marker_names_the_count_the_limit_and_the_cap(self):
        kept, dropped = elide('y' * 27, 20, what='late-resolution')
        marker = kept[20:]
        assert str(dropped) in marker
        assert '20-char' in marker
        assert 'late-resolution' in marker
        assert kept.endswith(' ...]')


class TestAppendAmendmentCapped:
    def test_all_empty_framing_records_nothing(self):
        esc = _esc()
        assert not has_framing(root_cause='', summary='', evidence='', options=None)

        result = append_amendment_capped(
            esc, root_cause='', summary='', evidence='', options=None,
            agent_role='r', caller='t',
        )

        assert result == (False, 0)
        assert esc.amendments == []

    def test_framing_identical_to_the_records_own_is_a_repeat(self):
        esc = _esc()

        result = append_amendment_capped(
            esc, root_cause=esc.root_cause, summary=esc.summary,
            evidence=esc.detail, options=list(esc.options),
            agent_role='r', caller='t',
        )

        assert result == (False, 0)
        assert esc.amendments == []

    def test_over_long_framing_records_one_entry_capped_per_field(self):
        esc = _esc()
        over = 50  # comfortably past every cap, whatever they are retuned to

        result = append_amendment_capped(
            esc,
            root_cause='R' * (MAX_AMENDMENT_LINE_CHARS + over),
            summary='S' * (MAX_AMENDMENT_LINE_CHARS + over),
            evidence='D' * (MAX_AMENDMENT_DETAIL_CHARS + over),
            options=['O' * (MAX_AMENDMENT_LINE_CHARS + over)] * (MAX_AMENDMENT_OPTIONS + 2),
            agent_role='escalation-watcher-auto',
            caller='t',
        )

        assert result == (True, 0)
        assert len(esc.amendments) == 1
        entry = esc.amendments[0]
        assert entry['root_cause'].count('R') == MAX_AMENDMENT_LINE_CHARS
        assert entry['summary'].count('S') == MAX_AMENDMENT_LINE_CHARS
        assert entry['detail'].count('D') == MAX_AMENDMENT_DETAIL_CHARS
        assert len(entry['options']) == MAX_AMENDMENT_OPTIONS
        shed_options = 2 * (MAX_AMENDMENT_LINE_CHARS + over)
        assert esc.amendments_chars_elided == over * (3 + MAX_AMENDMENT_OPTIONS) + shed_options
        assert entry['agent_role'] == 'escalation-watcher-auto'
        assert entry['timestamp']

    def test_past_the_cap_the_oldest_entry_is_shed_loudly(
        self, caplog: pytest.LogCaptureFixture,
    ):
        esc = _esc()
        for n in range(MAX_AMENDMENTS):
            assert amendment_room(esc) == MAX_AMENDMENTS - n
            recorded, dropped = append_amendment_capped(
                esc, root_cause=f'cause {n}', summary='', evidence='', options=None,
                agent_role='r', caller='t',
            )
            assert (recorded, dropped) == (True, 0)
        assert len(esc.amendments) == MAX_AMENDMENTS
        assert amendment_room(esc) == 0
        first_cause = esc.amendments[0]['root_cause']

        with caplog.at_level(logging.WARNING, logger='escalation.amendments'):
            result = append_amendment_capped(
                esc, root_cause='newest cause', summary='', evidence='', options=None,
                agent_role='r', caller='shed-probe',
            )

        assert result == (True, 1)
        assert len(esc.amendments) == MAX_AMENDMENTS
        assert first_cause not in [a['root_cause'] for a in esc.amendments]
        assert esc.amendments[-1]['root_cause'] == 'newest cause'
        assert esc.amendments_truncated == 1
        shed = [
            r for r in caplog.records
            if r.name == 'escalation.amendments' and r.levelno == logging.WARNING
        ]
        assert shed, 'shedding an amendment must WARN on the escalation.amendments logger'
        assert any(esc.id in r.getMessage() and 'shed-probe' in r.getMessage() for r in shed)


def _say(
    esc: Escalation, role: str, summary: str, evidence: str = '',
    scope: RepeatScope = RepeatScope.RECORD_POSITION,
) -> tuple[bool, int]:
    """One writer's statement onto *esc*, through the one append chokepoint."""
    return append_amendment_capped(
        esc, root_cause='', summary=summary, evidence=evidence, options=None,
        agent_role=role, caller='t', repeat_scope=scope,
    )


class TestRoleLatestRepeatScope:
    """A periodic writer re-stating one fact must not read as new because
    another role wrote in between (task 3587)."""

    def test_an_interleaved_writer_does_not_make_a_role_latest_restatement_new(self):
        esc = _esc()

        assert _say(esc, 'sweep', 'S', 'D', RepeatScope.ROLE_LATEST) == (True, 0)
        assert _say(esc, 'watcher', 'W') == (True, 0)
        assert _say(esc, 'sweep', 'S', 'D', RepeatScope.ROLE_LATEST) == (False, 0)

        assert [a['agent_role'] for a in esc.amendments] == ['sweep', 'watcher']

    def test_the_default_scope_compares_the_last_position_only(self):
        esc = _esc()

        assert _say(esc, 'sweep', 'S', 'D') == (True, 0)
        assert _say(esc, 'watcher', 'W') == (True, 0)
        assert _say(esc, 'sweep', 'S', 'D') == (True, 0), (
            'an A -> B -> A reframing returns to a previous position and IS new '
            'relative to what the record currently says'
        )

        assert [a['agent_role'] for a in esc.amendments] == ['sweep', 'watcher', 'sweep']

    def test_role_latest_compares_against_the_roles_latest_entry_not_its_history(self):
        esc = _esc()

        assert _say(esc, 'sweep', 'X', scope=RepeatScope.ROLE_LATEST) == (True, 0)
        assert _say(esc, 'sweep', 'Y', scope=RepeatScope.ROLE_LATEST) == (True, 0)
        assert _say(esc, 'watcher', 'W') == (True, 0)
        assert _say(esc, 'sweep', 'X', scope=RepeatScope.ROLE_LATEST) == (True, 0), (
            "the sweep's own latest statement is Y, so returning to X is new"
        )

        assert [a['summary'] for a in esc.amendments] == ['X', 'Y', 'W', 'X']

    def test_role_latest_still_counts_the_records_current_position(self):
        esc = _esc()
        assert _say(esc, 'watcher', 'W', 'D') == (True, 0)

        assert _say(esc, 'sweep', 'W', 'D', RepeatScope.ROLE_LATEST) == (False, 0)
        assert [a['agent_role'] for a in esc.amendments] == ['watcher']

        fresh = _esc()
        assert append_amendment_capped(
            fresh, root_cause=fresh.root_cause, summary=fresh.summary,
            evidence=fresh.detail, options=list(fresh.options),
            agent_role='sweep', caller='t', repeat_scope=RepeatScope.ROLE_LATEST,
        ) == (False, 0), "with no amendments the record's own framing is its position"
        assert fresh.amendments == []

    def test_an_elided_role_latest_restatement_is_still_a_repeat(self):
        esc = _esc()
        long_detail = 'D' * (MAX_AMENDMENT_DETAIL_CHARS + 50)

        assert _say(esc, 'sweep', 'S', long_detail, RepeatScope.ROLE_LATEST) == (True, 0)
        assert _say(esc, 'watcher', 'W') == (True, 0)
        assert _say(esc, 'sweep', 'S', long_detail, RepeatScope.ROLE_LATEST) == (False, 0)

        assert [a['agent_role'] for a in esc.amendments] == ['sweep', 'watcher']


#: Resolver literals, each paired with the tier its fixture role needs.  The
#: tiers are asserted in the tests that use them, so a fixture proves its own
#: premise rather than assuming classify.py's membership tables.
_SWEEP_RESOLVER = 'auto-dismissed'
_STEWARD_RESOLVER = 'claude-task-3902-steward'
_CASCADE_RESOLVER = 'l2-cascade:esc-3902-9'
_SWEPT_TEXT = 'Auto-dismissed: steward interrupted (attempt cap)'
_LATE_TEXT = "the steward's real finding: the verify command was never run"


def _swept(**overrides: Any) -> Escalation:
    """An L0 an automated sweep has already dismissed."""
    fields: dict[str, Any] = {
        'id': 'esc-3902-1', 'task_id': '3902', 'level': 0,
        'status': 'dismissed', 'resolution': _SWEPT_TEXT, 'resolved_by': _SWEEP_RESOLVER,
    }
    fields.update(overrides)
    return _esc(**fields)


class TestIsLateResolutionWorthCapturing:
    """The capture predicate: only a substantive text losing the race to a sweep."""

    def test_the_fixture_resolvers_have_the_tiers_their_roles_need(self):
        assert classify_resolver_tier(_SWEEP_RESOLVER) == 'reaper-sweep'
        assert classify_resolver_tier(_STEWARD_RESOLVER) == 'steward'
        assert classify_resolver_tier(_CASCADE_RESOLVER) == 'cascade'

    def test_new_text_from_a_non_sweep_resolver_on_a_swept_dismissal_is_captured(self):
        assert is_late_resolution_worth_capturing(
            _swept(), _LATE_TEXT, _STEWARD_RESOLVER, via_cascade=False,
        )

    def test_a_stored_resolve_is_not_captured_over(self):
        esc = _swept(status='resolved')
        assert not is_late_resolution_worth_capturing(
            esc, _LATE_TEXT, _STEWARD_RESOLVER, via_cascade=False,
        )

    def test_a_dismissal_by_a_non_sweep_resolver_is_not_captured_over(self):
        esc = _swept(resolved_by=_STEWARD_RESOLVER)
        assert classify_resolver_tier(esc.resolved_by) != 'reaper-sweep'
        assert not is_late_resolution_worth_capturing(
            esc, _LATE_TEXT, 'interactive', via_cascade=False,
        )

    def test_a_dismissal_its_cascade_made_is_not_captured_over(self):
        """Its closer was the cascade the field names, not the sweep its resolver string reads as (β2 shape)."""
        esc = _swept(cascade_parent_id='esc-3902-9')
        assert not is_late_resolution_worth_capturing(
            esc, _LATE_TEXT, _STEWARD_RESOLVER, via_cascade=False,
        )

    def test_a_sweep_re_closing_a_swept_record_is_not_captured(self):
        assert not is_late_resolution_worth_capturing(
            _swept(), _LATE_TEXT, _SWEEP_RESOLVER, via_cascade=False,
        )

    def test_empty_incoming_text_is_not_captured(self):
        assert not is_late_resolution_worth_capturing(
            _swept(), '', _STEWARD_RESOLVER, via_cascade=False,
        )

    def test_text_identical_to_the_stored_resolution_is_not_captured(self):
        assert not is_late_resolution_worth_capturing(
            _swept(), _SWEPT_TEXT, _STEWARD_RESOLVER, via_cascade=False,
        )

    def test_an_incoming_cascade_forward_is_captured(self):
        """A forward of a sweep-closed L2's ruling is not a sweep re-close: the flag decides, not the string."""
        assert is_late_resolution_worth_capturing(
            _swept(), _LATE_TEXT, _SWEEP_RESOLVER, via_cascade=True,
        )

    def test_the_cascade_flag_is_required(self):
        no_flag: dict[str, Any] = {}
        with pytest.raises(TypeError):
            is_late_resolution_worth_capturing(_swept(), _LATE_TEXT, 'interactive', **no_flag)


class TestBuildLateResolution:
    """One size-bounded entry per capture, with the drop counted for the caller."""

    def _build(self, resolution: str) -> tuple[LateResolution, int]:
        return build_late_resolution(
            resolution=resolution, resolved_by=_STEWARD_RESOLVER, dismiss=False,
            prior_resolution_class='benign', ruled_by_human=None,
            timestamp='2026-12-17T00:00:00+00:00',
        )

    def test_text_within_the_cap_is_kept_whole_and_the_entry_echoes_the_arguments(self):
        text = 'r' * MAX_LATE_RESOLUTION_CHARS
        entry, elided = self._build(text)

        assert elided == 0
        assert entry == {
            'timestamp': '2026-12-17T00:00:00+00:00',
            'resolution': text,
            'resolved_by': _STEWARD_RESOLVER,
            'dismiss': False,
            'prior_resolution_class': 'benign',
            'ruled_by_human': None,
        }

    def test_text_over_the_cap_is_elided_in_band_and_the_drop_is_counted(self):
        over = 37
        text = 'h' * MAX_LATE_RESOLUTION_CHARS + 't' * over
        entry, elided = self._build(text)

        assert elided == over
        assert entry['resolution'].startswith(text[:MAX_LATE_RESOLUTION_CHARS])
        assert 'late-resolution' in entry['resolution'][MAX_LATE_RESOLUTION_CHARS:]


def _late(resolution: str) -> LateResolution:
    """One late-resolution entry, built through the module's own builder."""
    entry, _elided = build_late_resolution(
        resolution=resolution, resolved_by=_STEWARD_RESOLVER, dismiss=False,
        prior_resolution_class=None, ruled_by_human=None,
        timestamp='2026-12-17T00:00:00+00:00',
    )
    return entry


class TestAppendLateResolutionCapped:
    """The append-and-trim of ``late_resolutions``: oldest shed, every loss counted."""

    def test_an_entry_under_the_cap_is_appended_and_its_elision_counted(self):
        esc = _swept(late_resolutions_chars_elided=5)
        entry = _late('first')

        dropped = append_late_resolution_capped(esc, entry, chars_elided=3)

        assert dropped == 0
        assert esc.late_resolutions == [entry]
        assert esc.late_resolutions_chars_elided == 5 + 3
        assert esc.late_resolutions_truncated == 0

    def test_the_append_past_the_cap_sheds_the_oldest_and_counts_it(self):
        esc = _swept()
        texts = [f'finding {n}' for n in range(MAX_LATE_RESOLUTIONS + 1)]
        results = [
            append_late_resolution_capped(esc, _late(text), chars_elided=0)
            for text in texts
        ]

        assert results == [0] * MAX_LATE_RESOLUTIONS + [1]
        assert [e['resolution'] for e in esc.late_resolutions] == texts[1:]
        assert esc.late_resolutions_truncated == 1

    def test_the_list_never_exceeds_the_cap_and_the_drops_accumulate(self):
        extra = 3
        esc = _swept(late_resolutions_truncated=2)
        for n in range(MAX_LATE_RESOLUTIONS + extra):
            append_late_resolution_capped(esc, _late(f'finding {n}'), chars_elided=0)
            assert len(esc.late_resolutions) <= MAX_LATE_RESOLUTIONS

        assert esc.late_resolutions_truncated == 2 + extra
        assert esc.late_resolutions[-1]['resolution'] == (
            f'finding {MAX_LATE_RESOLUTIONS + extra - 1}'
        )


class TestStampedResolutionClass:
    """The class a terminal write stamps, and the two refusals that guard it."""

    def test_an_explicit_class_is_stamped_as_given(self):
        assert stamped_resolution_class(_esc(), 'benign', _STEWARD_RESOLVER) == 'benign'

    def test_no_class_falls_back_to_the_resolvers_default(self):
        default = default_resolution_class_for_resolver(_SWEEP_RESOLVER)
        assert default is not None, 'setup: a sweep resolver must carry a default class'
        assert stamped_resolution_class(_esc(level=0), None, _SWEEP_RESOLVER) == default

    def test_a_class_required_level_with_no_class_and_no_default_is_refused(self):
        assert default_resolution_class_for_resolver(_STEWARD_RESOLVER) is None
        esc = _esc(level=2)

        with pytest.raises(ResolutionClassRequired) as raised:
            stamped_resolution_class(esc, None, _STEWARD_RESOLVER)

        assert raised.value.code == RESOLUTION_CLASS_REQUIRED_CODE
        assert _STEWARD_RESOLVER in str(raised.value)

    def test_a_note_to_file_record_refuses_any_other_class(self):
        esc = _esc(level=0, note_to_file=True)
        assert stamped_resolution_class(esc, NOTE_TO_FILE_CLASS, _STEWARD_RESOLVER) == (
            NOTE_TO_FILE_CLASS
        )

        with pytest.raises(ValueError, match=NOTE_TO_FILE_CLASS):
            stamped_resolution_class(esc, 'benign', _STEWARD_RESOLVER)

    def test_a_cascade_close_takes_no_sweep_default(self):
        member = _esc(level=1, cascade_parent_id='esc-9-1')
        assert stamped_resolution_class(member, None, _SWEEP_RESOLVER) is None
        assert stamped_resolution_class(_esc(level=1), None, _SWEEP_RESOLVER) == 'benign'
