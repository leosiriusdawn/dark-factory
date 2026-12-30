"""The audit's counterfactual renderings of an earlier record (PRD plans/write-triage-shadow-prd.md §3/§4, leaf ε).

Drives ``maintenance/triage_audit_render.py`` with the REAL δ renderer
(``server/related_notes.py::project_related_notes``, in process) and the REAL
δ2 renderer (``python -m orchestrator.agents.recorded_recall``, as a
subprocess, exactly as the audit runs it), so a drift on either side of the
seam fails here rather than in a briefing.

The child texts are synthetic. Their necessary passages end at normalized
positions 324, 665 and 924, where the PRD study's three necessary passages
ended, and one past the 4,000-character preview cap.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import sys
from pathlib import Path

import pytest
from df_pytest_child_env import workspace_child_env

from fused_memory.maintenance.triage_audit_render import (
    EarlierRecord,
    Permutation,
    RendererCommand,
    RenderFault,
    Rendering,
    RenderRefused,
    Separation,
    SpanState,
    Surface,
    counterfactual_renderings,
    render_search_document,
    span_visibility,
    worst_rendering,
)
from fused_memory.maintenance.triage_readers import normalized
from fused_memory.server.grouped_read import DEFAULT_AMENDMENT_TEXT_CHARS, amendment_clip
from fused_memory.server.related_notes import PER_EARLIER_LIMIT

# Medium: each rendering runs the first-party δ2 command in a subprocess.
pytestmark = pytest.mark.medium

PROJECT = 'dark_factory'
TEXT_CAP = DEFAULT_AMENDMENT_TEXT_CHARS
RENDERER_MODULE = 'orchestrator.agents.recorded_recall'
WITNESS = {'related_notes': 1}

EARLIER = EarlierRecord(
    project_id=PROJECT,
    memory_id='11111111-1111-4111-8111-111111111111',
    text='Run the schema migration from the merge lane, never from a task worktree.',
    created_at='2026-12-01T00:00:00+00:00',
)
SIBLING_ID = '22222222-2222-4222-8222-222222222221'
SIBLING_TEXT = 'The merge lane runs it after the verify passes.'
PREVIEW_ID = '33333333-3333-4333-8333-333333333331'
STANDALONE_ID = '33333333-3333-4333-8333-333333333332'
NECESSARY_ENDS = (324, 665, 924)
BEYOND_CAP_END = 4400


def renderer(*, version: int = 1, argv: tuple[str, ...] | None = None, timeout: float = 30.0) -> RendererCommand:
    """The δ2 command as the audit runs it, importing THIS checkout's workspace packages."""
    return RendererCommand(
        argv=argv or (sys.executable, '-m', RENDERER_MODULE),
        env=workspace_child_env(),
        timeout=timeout,
        renderer_version=version,
    )


def _filler(length: int) -> str:
    words = ('lorem ' * (length // 6 + 2))[:length]
    assert '  ' not in words
    return words


def child_with_spans(tag: str, ends: tuple[int, ...]) -> tuple[str, tuple[str, ...]]:
    """A child text whose quoted spans end at normalized positions *ends*, and those spans."""
    text = ''
    spans: list[str] = []
    for number, end in enumerate(ends):
        span = f'[{tag} warning {number}: never run the migration twice]'
        text += _filler(end - len(span) - len(text)) + span
        spans.append(span)
    text += ' and that is all.'
    for span, end in zip(spans, ends, strict=True):
        position = normalized(text).find(normalized(span))
        assert position >= 0 and position + len(normalized(span)) == end
    return text, tuple(spans)


PREVIEW_TEXT, PREVIEW_SPANS = child_with_spans('preview', (*NECESSARY_ENDS, BEYOND_CAP_END))
STANDALONE_TEXT, STANDALONE_SPANS = child_with_spans('standalone', NECESSARY_ENDS)

PREVIEWED = Separation(
    source_id=PREVIEW_ID, child_text=PREVIEW_TEXT, preview=True, created_at='2026-12-18T00:00:00+00:00',
)
STANDALONE = Separation(
    source_id=STANDALONE_ID, child_text=STANDALONE_TEXT, preview=False,
    created_at='2026-12-17T00:00:00+00:00',
)


def siblings(*extra_ids: str) -> dict:
    """The earlier record's grouped block as ``grouped_read.build_grouped_document`` shapes it."""
    amendments = [
        {'id': SIBLING_ID, 'content': SIBLING_TEXT, 'created_at': '2026-12-01T00:00:00+00:00', 'kind': 'amendment'},
    ]
    amendments += [
        {'id': child_id, 'content': f'separated child {child_id} as it was once filed',
         'created_at': '2026-12-02T00:00:00+00:00', 'kind': 'amendment'}
        for child_id in extra_ids
    ]
    return {'amendments': amendments, 'amendment_count': len(amendments), 'sighting_count': 0}


def the(renderings, surface: Surface, permutation: Permutation, source_id: str | None = None) -> Rendering:
    [found] = [
        r for r in renderings
        if r.surface is surface and r.permutation is permutation and r.source_id == source_id
    ]
    return found


def occurrences(rendering: Rendering, span: str) -> int:
    return normalized(rendering.text).count(normalized(span))


#: The module fixture's users run on one xdist worker, so its renderings are computed once.
SHARED_RENDERINGS = pytest.mark.xdist_group('triage_audit_render_shared')


@pytest.fixture(scope='module')
def two_separations() -> tuple[Rendering, ...]:
    """One preview-bearing and one STANDALONE separation on the earlier record, both once filed under it."""
    return asyncio.run(counterfactual_renderings(
        EARLIER, siblings(PREVIEW_ID, STANDALONE_ID), (PREVIEWED, STANDALONE),
        renderer=renderer(), text_cap=TEXT_CAP,
    ))


@SHARED_RENDERINGS
class TestEveryReadIsRendered:
    def test_each_surface_and_permutation_is_rendered_once(self, two_separations):
        found = {(r.surface, r.permutation, r.source_id) for r in two_separations}
        expected = {(Surface.SEARCH, Permutation.EARLIER_ALONE, None),
                    (Surface.EXACT, Permutation.EARLIER_ALONE, None),
                    (Surface.METADATA, Permutation.EARLIER_ALONE, None)}
        for source_id in (PREVIEW_ID, STANDALONE_ID):
            expected |= {(Surface.SEARCH, permutation, source_id) for permutation in (
                Permutation.EARLIER_THEN_SOURCE, Permutation.SOURCE_THEN_EARLIER, Permutation.LATER_SECTION,
            )}
            expected |= {(Surface.METADATA, permutation, source_id) for permutation in (
                Permutation.EARLIER_THEN_SOURCE, Permutation.SOURCE_THEN_EARLIER,
            )}
        assert found == expected
        assert len(two_separations) == len(expected)

    def test_search_renderings_carry_the_renderer_witness(self, two_separations):
        for rendering in two_separations:
            expected = WITNESS if rendering.surface is Surface.SEARCH else None
            assert rendering.witness == expected
            assert rendering.earlier_id == EARLIER.memory_id

    def test_the_digest_is_the_sha256_of_what_was_rendered(self, two_separations):
        for rendering in two_separations:
            assert rendering.digest == hashlib.sha256(rendering.text.encode('utf-8')).hexdigest()
        assert len({r.digest for r in two_separations}) == len(two_separations)

    def test_the_search_context_is_the_dispatch_block(self, two_separations):
        alone = the(two_separations, Surface.SEARCH, Permutation.EARLIER_ALONE)
        assert alone.text.startswith('# Context')
        assert 'Related note (separate record)' in alone.text
        assert EARLIER.text in alone.text

    def test_the_persisted_form_holds_no_text(self, two_separations):
        needles = (EARLIER.text, SIBLING_TEXT, *PREVIEW_SPANS, *STANDALONE_SPANS, 'lorem')
        for rendering in two_separations:
            record = json.dumps(rendering.as_record())
            assert not any(needle in record for needle in needles)
            assert rendering.digest in record
            assert not any(needle in repr(rendering) for needle in needles)
            assert record == json.dumps(json.loads(record))
            assert json.loads(record)['surface'] == rendering.surface.value

    def test_the_separated_children_are_no_longer_amendments(self, two_separations):
        for surface in (Surface.SEARCH, Surface.EXACT):
            alone = the(two_separations, surface, Permutation.EARLIER_ALONE)
            assert SIBLING_TEXT in alone.text
            assert 'separated child' not in alone.text
            assert alone.preview_ids == (PREVIEW_ID,)


@SHARED_RENDERINGS
class TestSpanVisibility:
    def test_the_preview_shows_the_necessary_spans_and_reports_the_cut_one_missing(self, two_separations):
        for surface in Surface:
            alone = the(two_separations, surface, Permutation.EARLIER_ALONE)
            assert span_visibility(alone, PREVIEW_SPANS) == (
                SpanState.VISIBLE, SpanState.VISIBLE, SpanState.VISIBLE, SpanState.MISSING,
            ), surface
            assert alone.capacity_suppressed == 0

    def test_a_400_character_prefix_would_miss_two_necessary_spans(self):
        clip = normalized(amendment_clip(PREVIEW_TEXT, 400).text)
        assert [normalized(span) in clip for span in PREVIEW_SPANS[:3]] == [True, False, False]

    def test_a_standalone_separation_is_missing_when_the_earlier_record_is_read_alone(self, two_separations):
        for surface in Surface:
            alone = the(two_separations, surface, Permutation.EARLIER_ALONE)
            assert span_visibility(alone, STANDALONE_SPANS) == (SpanState.MISSING,) * 3
            assert STANDALONE_ID not in alone.preview_ids

    @pytest.mark.parametrize('separation,spans', [
        (PREVIEWED, PREVIEW_SPANS[:3]), (STANDALONE, STANDALONE_SPANS),
    ], ids=['preview', 'standalone'])
    def test_a_direct_hit_shows_the_spans_once_and_suppresses_the_preview(self, two_separations, separation, spans):
        for permutation in (Permutation.EARLIER_THEN_SOURCE, Permutation.SOURCE_THEN_EARLIER,
                            Permutation.LATER_SECTION):
            rendering = the(two_separations, Surface.SEARCH, permutation, separation.source_id)
            assert span_visibility(rendering, spans) == (SpanState.VISIBLE,) * len(spans), permutation
            assert [occurrences(rendering, span) for span in spans] == [1] * len(spans), permutation
        for permutation in (Permutation.EARLIER_THEN_SOURCE, Permutation.SOURCE_THEN_EARLIER):
            rendering = the(two_separations, Surface.SEARCH, permutation, separation.source_id)
            assert separation.source_id not in rendering.preview_ids
            metadata = the(two_separations, Surface.METADATA, permutation, separation.source_id)
            assert span_visibility(metadata, spans) == (SpanState.VISIBLE,) * len(spans)
            assert separation.source_id not in metadata.preview_ids

    def test_a_direct_hit_shows_the_beyond_cap_span_in_full(self, two_separations):
        rendering = the(two_separations, Surface.SEARCH, Permutation.EARLIER_THEN_SOURCE, PREVIEW_ID)
        assert span_visibility(rendering, PREVIEW_SPANS[3:]) == (SpanState.VISIBLE,)

    def test_spans_match_under_the_one_quote_rule(self, two_separations):
        alone = the(two_separations, Surface.SEARCH, Permutation.EARLIER_ALONE)
        reflowed = PREVIEW_SPANS[0].replace(' ', ' \n  ')
        assert span_visibility(alone, (reflowed,)) == (SpanState.VISIBLE,)


class TestAccumulatedSiblings:
    @staticmethod
    def _separation(number: int) -> Separation:
        text, _spans = child_with_spans(f'sibling{number}', (120,))
        return Separation(
            source_id=f'44444444-4444-4444-8444-44444444444{number}', child_text=text, preview=True,
            created_at=f'2026-12-1{number}T00:00:00+00:00',
        )

    async def _alone(self, separations) -> Rendering:
        renderings = await counterfactual_renderings(
            EARLIER, siblings(), separations, renderer=renderer(), text_cap=TEXT_CAP,
        )
        return the(renderings, Surface.SEARCH, Permutation.EARLIER_ALONE)

    @pytest.mark.asyncio
    async def test_a_third_preview_displaces_the_oldest(self):
        first, second, third = (self._separation(n) for n in (1, 2, 3))
        spans = {s.source_id: child_with_spans(f'sibling{n}', (120,))[1] for n, s in
                 enumerate((first, second, third), start=1)}

        before, after = await asyncio.gather(
            self._alone((first, second)), self._alone((first, second, third)),
        )

        assert before.capacity_suppressed == 0
        assert span_visibility(before, spans[first.source_id]) == (SpanState.VISIBLE,)
        assert after.capacity_suppressed == 1
        assert len(after.preview_ids) == PER_EARLIER_LIMIT
        assert after.preview_ids == (third.source_id, second.source_id)
        assert span_visibility(after, spans[first.source_id]) == (SpanState.MISSING,)
        assert span_visibility(after, spans[third.source_id]) == (SpanState.VISIBLE,)
        assert after.digest != before.digest


@SHARED_RENDERINGS
class TestWorstRendering:
    def test_it_is_the_search_read_of_the_earlier_record_alone(self, two_separations):
        worst = worst_rendering(two_separations)
        assert worst is the(two_separations, Surface.SEARCH, Permutation.EARLIER_ALONE)

    def test_it_takes_the_most_previews_and_is_deterministic_on_ties(self):
        def rendering(earlier_id: str, digest: str, previews: tuple[str, ...]) -> Rendering:
            return Rendering(
                earlier_id=earlier_id, surface=Surface.SEARCH, permutation=Permutation.EARLIER_ALONE,
                source_id=None, digest=digest * 64, capacity_suppressed=0, preview_ids=previews,
                witness=WITNESS, visible=('text',),
            )

        few = rendering('a', '0', ('p',))
        many_b = rendering('b', '1', ('p', 'q'))
        many_c = rendering('c', '2', ('r', 's'))
        other = Rendering(
            earlier_id='d', surface=Surface.EXACT, permutation=Permutation.EARLIER_ALONE, source_id=None,
            digest='3' * 64, capacity_suppressed=0, preview_ids=('p', 'q', 'r'), witness=None, visible=('t',),
        )
        assert worst_rendering([few, many_c, many_b, other]) is many_b
        assert worst_rendering([other, many_b, many_c, few]) is many_b
        assert worst_rendering([other]) is None
        assert worst_rendering([]) is None


DOCUMENT = {'project_id': PROJECT, 'sections': [], 'hints': []}


class TestRendererRefusals:
    @pytest.mark.asyncio
    async def test_the_real_renderer_answers_with_its_witness(self):
        output = await render_search_document(renderer(), DOCUMENT)
        assert output.witness == WITNESS
        assert output.context.startswith('# Context')

    @pytest.mark.asyncio
    async def test_a_witness_that_is_not_the_configured_version_is_refused(self):
        with pytest.raises(RenderRefused) as refused:
            await render_search_document(renderer(version=2), DOCUMENT)
        assert refused.value.reason is RenderFault.WITNESS_MISMATCH

    @pytest.mark.asyncio
    async def test_a_witness_mismatch_refuses_the_whole_counterfactual(self):
        with pytest.raises(RenderRefused) as refused:
            await counterfactual_renderings(
                EARLIER, siblings(), (PREVIEWED,), renderer=renderer(version=2), text_cap=TEXT_CAP,
            )
        assert refused.value.reason is RenderFault.WITNESS_MISMATCH

    @pytest.mark.asyncio
    @pytest.mark.parametrize('script', [
        'import sys; sys.exit(3)',
        'print("not json")',
        'import json; print(json.dumps({"renderer": {"related_notes": 1}}))',
        'import json; print(json.dumps({"renderer": {"related_notes": 1}, "context": 7}))',
        'import json; print(json.dumps({"renderer": {"related_notes": 1}, "context": "x", "extra": 1}))',
        'import json; print(json.dumps(["# Context"]))',
    ], ids=['exit-3', 'not-json', 'no-context', 'context-not-text', 'extra-key', 'not-an-object'])
    async def test_a_failed_or_malformed_renderer_is_refused(self, script):
        with pytest.raises(RenderRefused) as refused:
            await render_search_document(renderer(argv=(sys.executable, '-c', script)), DOCUMENT)
        assert refused.value.reason is RenderFault.RENDERER_FAILED

    @pytest.mark.asyncio
    @pytest.mark.timing(reason='the renderer timeout expiring is the behaviour under test')
    async def test_a_late_renderer_is_killed_reaped_and_not_retried(self, tmp_path: Path):
        launches = tmp_path / 'launches'
        script = (
            'import os, sys, time\n'
            f'open({str(launches)!r}, "a").write(f"{{os.getpid()}}\\n")\n'
            'sys.stdin.read()\n'
            'time.sleep(60)\n'
        )
        with pytest.raises(RenderRefused) as refused:
            await render_search_document(
                renderer(argv=(sys.executable, '-c', script), timeout=3.0), DOCUMENT,
            )
        assert refused.value.reason is RenderFault.TIMEOUT
        [pid] = [int(line) for line in launches.read_text().splitlines()]
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)

    @pytest.mark.asyncio
    async def test_unavailable_siblings_are_refused_before_any_rendering(self, tmp_path: Path):
        launches = tmp_path / 'launches'
        script = f'open({str(launches)!r}, "a").write("x")'
        with pytest.raises(RenderRefused) as refused:
            await counterfactual_renderings(
                EARLIER, {'children_unavailable': True, 'error_type': 'TimeoutError'}, (PREVIEWED,),
                renderer=renderer(argv=(sys.executable, '-c', script)), text_cap=TEXT_CAP,
            )
        assert refused.value.reason is RenderFault.SIBLINGS_UNAVAILABLE
        assert not launches.exists()
