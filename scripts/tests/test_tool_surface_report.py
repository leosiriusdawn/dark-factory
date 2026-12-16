"""Tests for scripts/tool_surface_report.py (task 14134, PRD
plans/tool-surface-slimming-prd.md §8 α).

Every transcript here is built by the record builders below and written one
JSON record per line, as the Claude CLI writes them. Most fixtures use
``json.dumps``'s DEFAULT separators (``", "`` and ``": "``), while the real CLI
writes compact JSON. That is deliberate: it pins the script's byte-level line
prefilter as whitespace-agnostic, because a prefilter keyed on compact framing
such as ``"type":"assistant"`` would silently drop spaced lines.

To run just this suite:

    uv run --project shared pytest scripts/tests/test_tool_surface_report.py -q
"""
from __future__ import annotations

import json
import os
from collections.abc import Iterable, Mapping
from datetime import UTC, date, datetime
from pathlib import Path

import tool_surface_report as tsr
from shared.project_layout import agent_transcripts_dir

SID = 'b976febe-1c2d-4e3f-8a9b-0c1d2e3f4a5b'
TS = '2026-12-10T12:00:00.000Z'

CLAUDE_CODE_PREAMBLE = 'You are Claude Code, a CLI for Claude.'
IMPLEMENTER_PROMPT = 'You are a TDD implementer. You execute a structured plan by writing code, step by step.'


# ----------------------------------------------------------------------------- record builders


def tool(name: str, description: str = 'does a thing', *, defer: bool = False) -> dict:
    spec: dict = {
        'name': name,
        'description': description,
        'input_schema': {'type': 'object', 'properties': {'q': {'type': 'string'}}},
    }
    if defer:
        spec['defer_loading'] = True
    return spec


def shape_record(
    tools: Iterable[Mapping],
    *,
    shape_hash: str | None = 'shape-a',
    system: Iterable[str] = (CLAUDE_CODE_PREAMBLE, IMPLEMENTER_PROMPT),
) -> dict:
    record: dict = {
        'type': 'api-request-shape',
        'sessionId': SID,
        'timestamp': TS,
        'version': '2.1.347',
        'shape': {
            'system': [{'type': 'text', 'text': text} for text in system],
            'tools': [dict(t) for t in tools],
        },
    }
    if shape_hash is not None:
        record['shapeHash'] = shape_hash
    return record


def api_request(shape_hash: str | None = 'shape-a') -> dict:
    record: dict = {
        'type': 'api-request',
        'sessionId': SID,
        'timestamp': TS,
        'querySource': 'sdk',
        'params': {'model': 'claude-opus-5-5'},
    }
    if shape_hash is not None:
        record['shapeHash'] = shape_hash
    return record


def usage(input_tokens: int = 0, cache_read: int = 0, cache_creation: int = 0, output: int = 0) -> dict:
    return {
        'input_tokens': input_tokens,
        'cache_read_input_tokens': cache_read,
        'cache_creation_input_tokens': cache_creation,
        'output_tokens': output,
    }


def tool_use(tool_use_id: str, name: str, tool_input: Mapping | None = None) -> dict:
    return {'type': 'tool_use', 'id': tool_use_id, 'name': name, 'input': dict(tool_input or {})}


def assistant(
    message_id: str,
    *,
    message_usage: Mapping | None = None,
    content: Iterable[Mapping] = (),
    **meta: object,
) -> dict:
    return {
        'type': 'assistant',
        'sessionId': SID,
        'timestamp': TS,
        'message': {
            'model': 'claude-opus-5-5',
            'id': message_id,
            'type': 'message',
            'role': 'assistant',
            'content': [dict(c) for c in content],
            'usage': dict(message_usage if message_usage is not None else usage(input_tokens=1)),
        },
        **meta,
    }


def attachment(attachment_type: str, **fields: object) -> dict:
    return {
        'type': 'attachment',
        'sessionId': SID,
        'timestamp': TS,
        'attachment': {'type': attachment_type, **fields},
    }


def tool_result(tool_use_id: str, content: object, *, is_error: bool | None = None) -> dict:
    block: dict = {'type': 'tool_result', 'tool_use_id': tool_use_id, 'content': content}
    if is_error is not None:
        block['is_error'] = is_error
    return block


def user(content: object, **meta: object) -> dict:
    return {
        'type': 'user',
        'sessionId': SID,
        'timestamp': TS,
        'message': {'role': 'user', 'content': content},
        **meta,
    }


def write_transcript(path: Path, records: Iterable[Mapping | str], *, compact: bool = False) -> Path:
    """One record per line; a str is written verbatim (a malformed line)."""
    separators = (',', ':') if compact else None
    lines = [r if isinstance(r, str) else json.dumps(r, separators=separators) for r in records]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(''.join(f'{line}\n' for line in lines), encoding='utf-8')
    return path


def compact_len(value: object) -> int:
    return len(json.dumps(value, separators=(',', ':')))


def unicode_len(value: object) -> int:
    return len(json.dumps(value, separators=(',', ':'), ensure_ascii=False))


def minimal_session(*extra: Mapping | str) -> list[Mapping | str]:
    return [shape_record([tool('Bash')]), api_request(), assistant('msg_1'), *extra]


# ----------------------------------------------------------------------------- extraction: surface half

BASH = tool('Bash', 'run a shell command')
READ = tool('Read', 'read a file')
MCP_T = tool('mcp__srv__t', 'an mcp tool')


def test_eager_initial_is_the_first_shapes_tools_by_compact_json_length(tmp_path: Path) -> None:
    placeholder = tool(tsr.DEFERRED_PLACEHOLDER, defer=True)
    path = write_transcript(tmp_path / 's.jsonl', [
        shape_record([BASH, READ, placeholder], shape_hash='shape-a'),
        api_request('shape-a'),
        shape_record([BASH, READ, MCP_T], shape_hash='shape-b'),
        api_request('shape-b'),
        assistant('msg_1'),
    ])

    scan = tsr.scan_transcript(path)

    assert scan.error is None
    assert scan.eager_initial == {'Bash': compact_len(BASH), 'Read': compact_len(READ)}


def test_request_weighting_charges_each_request_to_its_shape(tmp_path: Path) -> None:
    path = write_transcript(tmp_path / 's.jsonl', [
        shape_record([BASH, READ], shape_hash='shape-a'),
        api_request('shape-a'),
        # A request whose shapeHash was never seen is charged to the latest shape (A here).
        api_request('never-seen'),
        shape_record([BASH, READ, MCP_T], shape_hash='shape-b'),
        api_request('shape-b'),
        assistant('msg_1'),
    ])

    scan = tsr.scan_transcript(path)

    assert scan.n_requests == 3
    assert scan.n_shapes == 2
    assert scan.request_weighted_tool_chars == {
        'Bash': 3 * compact_len(BASH),
        'Read': 3 * compact_len(READ),
        'mcp__srv__t': 1 * compact_len(MCP_T),
    }


def test_unseen_shape_hash_goes_to_the_latest_shape_not_the_first(tmp_path: Path) -> None:
    path = write_transcript(tmp_path / 's.jsonl', [
        shape_record([BASH], shape_hash='shape-a'),
        api_request('shape-a'),
        shape_record([BASH, MCP_T], shape_hash='shape-b'),
        api_request('never-seen'),
        api_request(None),
        assistant('msg_1'),
    ])

    scan = tsr.scan_transcript(path)

    assert scan.n_requests == 3
    assert scan.request_weighted_tool_chars == {
        'Bash': 3 * compact_len(BASH),
        'mcp__srv__t': 2 * compact_len(MCP_T),
    }


def test_anonymous_shapes_are_kept_apart(tmp_path: Path) -> None:
    path = write_transcript(tmp_path / 's.jsonl', [
        shape_record([BASH], shape_hash=None),
        api_request(None),
        shape_record([BASH, MCP_T], shape_hash=None),
        api_request(None),
        assistant('msg_1'),
    ])

    scan = tsr.scan_transcript(path)

    assert scan.n_shapes == 2
    assert scan.request_weighted_tool_chars == {
        'Bash': 2 * compact_len(BASH),
        'mcp__srv__t': 1 * compact_len(MCP_T),
    }


def test_deferred_offered_is_the_union_of_added_names_and_removal_does_not_unoffer(tmp_path: Path) -> None:
    path = write_transcript(tmp_path / 's.jsonl', minimal_session(
        attachment('deferred_tools_delta', addedNames=['WebFetch', 'mcp__srv__a'], removedNames=[]),
        attachment('deferred_tools_delta', addedNames=['mcp__srv__b'], removedNames=['mcp__srv__a']),
    ))

    scan = tsr.scan_transcript(path)

    assert scan.deferred_offered == ('WebFetch', 'mcp__srv__a', 'mcp__srv__b')


def test_mcp_instructions_pair_names_with_blocks_and_keep_the_first_block(tmp_path: Path) -> None:
    path = write_transcript(tmp_path / 's.jsonl', minimal_session(
        attachment('mcp_instructions_delta', addedNames=['escalation', 'fused-memory'],
                   addedBlocks=['## escalation\nshort', '## fused-memory\nlonger block']),
        attachment('mcp_instructions_delta', addedNames=['escalation'],
                   addedBlocks=['## escalation\na much longer re-injected block']),
    ))

    scan = tsr.scan_transcript(path)

    assert scan.mcp_instructions == {
        'escalation': len('## escalation\nshort'),
        'fused-memory': len('## fused-memory\nlonger block'),
    }


def test_listing_chars_sum_unicode_json_lengths_over_occurrences(tmp_path: Path) -> None:
    skills_1 = '- memory: Use the memory system — search first'
    skills_2 = '- do: run a task'
    agents = ['- general-purpose: does anything', '- Explore: searches — fast']
    path = write_transcript(tmp_path / 's.jsonl', minimal_session(
        attachment('skill_listing', content=skills_1),
        attachment('skill_listing', content=skills_2),
        attachment('agent_listing_delta', addedLines=agents),
    ))

    scan = tsr.scan_transcript(path)

    assert scan.skill_listing_chars == unicode_len(skills_1) + unicode_len(skills_2)
    assert scan.agent_listing_chars == unicode_len(agents)


def test_input_tokens_count_each_streamed_message_once_at_its_max(tmp_path: Path) -> None:
    path = write_transcript(tmp_path / 's.jsonl', [
        shape_record([BASH]),
        api_request(),
        # Streaming writes one line per content block with the same message.id and growing usage.
        assistant('msg_1', message_usage=usage(input_tokens=3, cache_read=100, cache_creation=0, output=5)),
        assistant('msg_1', message_usage=usage(input_tokens=3, cache_read=100, cache_creation=40, output=90)),
        assistant('msg_2', message_usage=usage(input_tokens=1, cache_read=500, cache_creation=7, output=2)),
    ])

    scan = tsr.scan_transcript(path)

    assert scan.n_messages == 2
    assert scan.input_tokens == (3 + 100 + 40) + (1 + 500 + 7)


def test_fingerprint_is_the_second_system_block_prefix(tmp_path: Path) -> None:
    long_prompt = IMPLEMENTER_PROMPT + ' ' + 'x' * 400
    path = write_transcript(tmp_path / 's.jsonl', [
        shape_record([BASH], system=(CLAUDE_CODE_PREAMBLE, long_prompt)),
        api_request(),
        assistant('msg_1'),
    ])

    scan = tsr.scan_transcript(path)

    assert scan.fingerprint == long_prompt[:200]


def test_fingerprint_falls_back_to_the_only_system_block(tmp_path: Path) -> None:
    path = write_transcript(tmp_path / 's.jsonl', [
        shape_record([BASH], system=('You are a Memory Consolidator for the project.',)),
        api_request(),
        assistant('msg_1'),
    ])

    scan = tsr.scan_transcript(path)

    assert scan.fingerprint == 'You are a Memory Consolidator for the project.'


def test_entrypoint_and_cwd_come_from_the_first_record_carrying_them(tmp_path: Path) -> None:
    # The first records carry no prefilter marker word, so they are parsed only
    # because entrypoint/cwd are still unknown when they are read.
    path = write_transcript(tmp_path / 's.jsonl', [
        {'type': 'queue-operation', 'operation': 'enqueue', 'sessionId': SID},
        user('plain prompt text', entrypoint='sdk-cli', cwd='/work/first'),
        shape_record([BASH]),
        api_request(),
        assistant('msg_1', entrypoint='cli', cwd='/work/later'),
    ])

    scan = tsr.scan_transcript(path)

    assert scan.entrypoint == 'sdk-cli'
    assert scan.cwd == '/work/first'


def test_compact_lines_are_read_the_same_as_spaced_lines(tmp_path: Path) -> None:
    records = [
        shape_record([BASH, READ]),
        api_request(),
        attachment('deferred_tools_delta', addedNames=['WebFetch']),
        assistant('msg_1', message_usage=usage(input_tokens=2, cache_read=10)),
    ]
    spaced = tsr.scan_transcript(write_transcript(tmp_path / 'spaced.jsonl', records))
    compact = tsr.scan_transcript(write_transcript(tmp_path / 'compact.jsonl', records, compact=True))

    assert spaced.input_tokens == compact.input_tokens == 12
    assert spaced.deferred_offered == compact.deferred_offered == ('WebFetch',)
    assert spaced.request_weighted_tool_chars == compact.request_weighted_tool_chars


def test_a_malformed_line_is_counted_and_does_not_raise(tmp_path: Path) -> None:
    path = write_transcript(tmp_path / 's.jsonl', minimal_session(
        '{"type": "assistant", "message": {"id": "msg_trunc", "usage": {',
    ))

    scan = tsr.scan_transcript(path)

    assert scan.error is None
    assert scan.n_bad_lines == 1
    assert scan.n_messages == 1


def test_a_missing_file_yields_a_scan_with_error_set(tmp_path: Path) -> None:
    scan = tsr.scan_transcript(tmp_path / 'absent.jsonl')

    assert scan.error is not None
    assert 'absent.jsonl' in scan.path


# ----------------------------------------------------------------------------- extraction: call half

ADD_MEMORY = 'mcp__fused-memory__add_memory'
RESOLVE_ISSUE = 'mcp__escalation__resolve_issue'
REFUSAL = {'error': 'declared_referent_conflict', 'error_type': 'DeclaredReferentConflictRejected'}


def text_blocks(text: str) -> list[dict]:
    return [{'type': 'text', 'text': text}]


def tool_refs(*names: str) -> list[dict]:
    return [{'type': 'tool_reference', 'tool_name': name} for name in names]


def calls_session(tmp_path: Path, *records: Mapping) -> tsr.SessionScan:
    return tsr.scan_transcript(write_transcript(tmp_path / 's.jsonl', minimal_session(*records)))


def test_tool_calls_count_each_tool_use_id_once(tmp_path: Path) -> None:
    bash_1 = tool_use('toolu_1', 'Bash', {'command': 'ls'})
    scan = calls_session(
        tmp_path,
        assistant('msg_2', content=[bash_1]),
        # The same streamed message written again with one more block.
        assistant('msg_2', content=[bash_1, tool_use('toolu_2', 'Read', {'file_path': '/x'})]),
        assistant('msg_3', content=[tool_use('toolu_3', 'Bash', {'command': 'pwd'})]),
    )

    assert scan.tool_calls == {'Bash': 2, 'Read': 1}


def test_loads_are_tool_reference_names_from_select_and_keyword_searches(tmp_path: Path) -> None:
    scan = calls_session(
        tmp_path,
        assistant('msg_2', content=[tool_use('toolu_s', 'ToolSearch', {'query': 'select:WebFetch'})]),
        user([tool_result('toolu_s', tool_refs('WebFetch'))]),
        assistant('msg_3', content=[tool_use('toolu_k', 'ToolSearch', {'query': 'memory search'})]),
        user([tool_result('toolu_k', tool_refs(ADD_MEMORY, 'mcp__fused-memory__search'))]),
    )

    assert scan.loads_via_toolsearch == ('WebFetch', ADD_MEMORY, 'mcp__fused-memory__search')
    assert scan.toolsearch_misses == {}


def _error_session(tmp_path: Path, result: Mapping, name: str = ADD_MEMORY) -> tsr.SessionScan:
    return calls_session(
        tmp_path,
        assistant('msg_2', content=[tool_use('toolu_e', name, {'content': 'x'})]),
        user([result]),
    )


def test_is_error_flag_counts_as_an_error_call(tmp_path: Path) -> None:
    scan = _error_session(tmp_path, tool_result(
        'toolu_e', '1 validation error for add_memory\ncategory\n  Input should be ...', is_error=True,
    ), name=RESOLVE_ISSUE)

    assert scan.error_calls == {RESOLVE_ISSUE: 1}


def test_a_json_string_error_dict_counts_as_an_error_call(tmp_path: Path) -> None:
    scan = _error_session(tmp_path, tool_result('toolu_e', json.dumps(REFUSAL)))

    assert scan.error_calls == {ADD_MEMORY: 1}


def test_an_error_dict_in_text_blocks_counts_as_an_error_call(tmp_path: Path) -> None:
    scan = _error_session(tmp_path, tool_result('toolu_e', text_blocks(json.dumps(REFUSAL, indent=2))))

    assert scan.error_calls == {ADD_MEMORY: 1}


def test_a_non_empty_error_type_without_an_error_key_counts(tmp_path: Path) -> None:
    payload = {'error_type': 'ProceduralKnowledgeNearDuplicateWriteRejected', 'detail': 'near duplicate'}
    scan = _error_session(tmp_path, tool_result('toolu_e', json.dumps(payload)))

    assert scan.error_calls == {ADD_MEMORY: 1}


def test_success_replies_and_non_dicts_are_not_error_calls(tmp_path: Path) -> None:
    results = [
        json.dumps({'memory_ids': ['m1'], 'store_errors': {}}),
        json.dumps({'error': None, 'ids': ['m2']}),
        text_blocks('Stored memory m3. error: none'),
        json.dumps([{'error': 'inside an array'}]),
        json.dumps({'error': '', 'error_type': ''}),
    ]
    records: list[Mapping] = []
    for index, content in enumerate(results):
        records.append(assistant(f'msg_{index + 10}', content=[tool_use(f'toolu_{index}', ADD_MEMORY)]))
        records.append(user([tool_result(f'toolu_{index}', content, is_error=False)]))

    scan = calls_session(tmp_path, *records)

    assert scan.tool_calls == {ADD_MEMORY: len(results)}
    assert scan.error_calls == {}


def test_a_repeated_result_counts_once_and_an_orphan_result_is_ignored(tmp_path: Path) -> None:
    refusal = tool_result('toolu_e', json.dumps(REFUSAL))
    scan = calls_session(
        tmp_path,
        assistant('msg_2', content=[tool_use('toolu_e', ADD_MEMORY)]),
        user([refusal]),
        user([refusal]),
        user([tool_result('toolu_orphan', 'boom', is_error=True)]),
    )

    assert scan.error_calls == {ADD_MEMORY: 1}


def test_select_misses_are_counted_per_requested_name(tmp_path: Path) -> None:
    scan = calls_session(
        tmp_path,
        # Partial miss: only one of the two names comes back.
        assistant('msg_2', content=[tool_use('toolu_p', 'ToolSearch', {'query': 'select:mcp__a__x, Grep'})]),
        user([tool_result('toolu_p', tool_refs('mcp__a__x'))]),
        # Total miss: the result is a string.
        assistant('msg_3', content=[tool_use('toolu_t', 'ToolSearch', {'query': 'select:mcp__a__x,Grep'})]),
        user([tool_result('toolu_t', 'No matching deferred tools found for the query.')]),
        # A keyword query that finds nothing never records a miss.
        assistant('msg_4', content=[tool_use('toolu_k', 'ToolSearch', {'query': 'slack send'})]),
        user([tool_result('toolu_k', 'No matching deferred tools found for the query.')]),
    )

    assert scan.toolsearch_misses == {'Grep': 2, 'mcp__a__x': 1}
    assert scan.loads_via_toolsearch == ('mcp__a__x',)


def test_select_names_parse_splits_on_commas_and_strips() -> None:
    assert tsr.select_names('select: mcp__a__x , Grep,,Read ') == ('mcp__a__x', 'Grep', 'Read')
    assert tsr.select_names('slack send') == ()


# ----------------------------------------------------------------------------- discovery

SID2 = 'c4a7e2d1-5b6c-4d7e-9f80-a1b2c3d4e5f6'
def window() -> tsr.Window:
    return tsr.Window(since=date(2026, 12, 8), until=date(2026, 12, 10))


def _touch(path: Path, when: datetime) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text('{}\n', encoding='utf-8')
    stamp = when.timestamp()
    os.utime(path, (stamp, stamp))
    return path


def _utc(year: int, month: int, day: int, hour: int = 0, minute: int = 0) -> datetime:
    return datetime(year, month, day, hour, minute, tzinfo=UTC)


def test_window_bounds_are_utc_midnights_with_until_inclusive() -> None:
    assert window().contains(_utc(2026, 12, 8).timestamp())
    assert window().contains(_utc(2026, 12, 10, 23, 59).timestamp())
    assert not window().contains(_utc(2026, 12, 7, 23, 59).timestamp())
    assert not window().contains(_utc(2026, 12, 11).timestamp())


def test_discover_walks_each_archive_and_the_home_projects_dir(tmp_path: Path) -> None:
    root = tmp_path / 'projA'
    archive = agent_transcripts_dir(root)
    enc = '-work-projA--worktrees-7'
    inside = _utc(2026, 12, 9, 12)
    main = _touch(archive / '7' / enc / f'{SID}.jsonl', inside)
    sub = _touch(archive / '7' / enc / SID / 'subagents' / 'agent-1.jsonl', _utc(2026, 12, 10, 23, 59))
    _touch(archive / '7' / enc / f'{SID}.jsonl.archive-tmp', inside)
    _touch(archive / '8' / enc / 'too-old.jsonl', _utc(2026, 12, 7, 23, 59))
    _touch(archive / '8' / enc / 'too-new.jsonl', _utc(2026, 12, 11))
    home = tmp_path / 'claude-projects'
    home_main = _touch(home / '-work-elsewhere' / f'{SID2}.jsonl', _utc(2026, 12, 8))
    home_sub = _touch(home / '-work-elsewhere' / SID2 / 'subagents' / 'agent-2.jsonl', inside)

    refs = tsr.discover([root, tmp_path / 'absent-root'], home, window())

    by_path = {ref.path: ref for ref in refs}
    assert set(by_path) == {str(p) for p in (main, sub, home_main, home_sub)}
    assert by_path[str(main)] == tsr.TranscriptRef(
        path=str(main), corpus='dispatched', corpus_root=str(archive), project='projA',
        is_subagent=False, session_id=SID, parent_session_id=None,
    )
    assert by_path[str(sub)] == tsr.TranscriptRef(
        path=str(sub), corpus='dispatched', corpus_root=str(archive), project='projA',
        is_subagent=True, session_id='agent-1', parent_session_id=SID,
    )
    assert by_path[str(home_main)] == tsr.TranscriptRef(
        path=str(home_main), corpus='home', corpus_root=str(home), project=None,
        is_subagent=False, session_id=SID2, parent_session_id=None,
    )
    assert by_path[str(home_sub)].parent_session_id == SID2
    assert by_path[str(home_sub)].is_subagent


def test_discover_skips_a_missing_home_dir(tmp_path: Path) -> None:
    assert tsr.discover([], tmp_path / 'no-such-dir', window()) == []


# ----------------------------------------------------------------------------- classification

CONSOLIDATOR_PROMPT = 'You are a Memory Consolidator. You merge duplicate memories.'
TEAM_SEAT_PROMPT = 'You are one seat on a roster of agents working a shared brief.'
AGENT_TOOL_PROMPT = 'You are an agent for Claude Code, a CLI for Claude.'


def _ref(
    tmp_path: Path,
    session_id: str,
    *,
    corpus: str = 'dispatched',
    parent: str | None = None,
    encoded: str = '-work-projA',
) -> tsr.TranscriptRef:
    if corpus == 'dispatched':
        corpus_root = agent_transcripts_dir(tmp_path / 'projA')
        directory = corpus_root / '7' / encoded
        project: str | None = 'projA'
    else:
        corpus_root = tmp_path / 'claude-projects'
        directory = corpus_root / encoded
        project = None
    if parent is not None:
        directory = directory / parent / 'subagents'
    return tsr.TranscriptRef(
        path=str(directory / f'{session_id}.jsonl'), corpus=corpus, corpus_root=str(corpus_root),
        project=project, is_subagent=parent is not None, session_id=session_id, parent_session_id=parent,
    )


def _scan(
    fingerprint: str | None = None,
    *,
    n_requests: int = 1,
    entrypoint: str | None = 'sdk-cli',
    cwd: str | None = None,
) -> tsr.SessionScan:
    return tsr.SessionScan(path='unused', fingerprint=fingerprint, n_requests=n_requests, entrypoint=entrypoint, cwd=cwd)


def _classify_one(tmp_path: Path, ref: tsr.TranscriptRef, scan: tsr.SessionScan) -> tsr.ClassifiedSession:
    [classified] = tsr.classify([(ref, scan)], [tmp_path / 'projA'])
    return classified


def test_a_dispatched_role_takes_its_projects_name(tmp_path: Path) -> None:
    classified = _classify_one(tmp_path, _ref(tmp_path, 's1'), _scan(IMPLEMENTER_PROMPT))

    assert (classified.session_type, classified.project) == ('implementer', 'projA')


def test_recon_roles_are_attributed_to_fused_memory_recon(tmp_path: Path) -> None:
    classified = _classify_one(tmp_path, _ref(tmp_path, 's1'), _scan(CONSOLIDATOR_PROMPT))

    assert (classified.session_type, classified.project) == ('recon-stage1-consolidator', 'fused-memory-recon')


def test_home_sessions_without_a_role_are_interactive_or_headless_by_entrypoint(tmp_path: Path) -> None:
    sessions = [
        (_ref(tmp_path, 'i1', corpus='home'), _scan(CLAUDE_CODE_PREAMBLE, entrypoint='cli', cwd='/elsewhere/src/x')),
        (_ref(tmp_path, 'h1', corpus='home'), _scan(CLAUDE_CODE_PREAMBLE, entrypoint='sdk-cli', cwd='/elsewhere/src/x')),
    ]

    classified = tsr.classify(sessions, [tmp_path / 'projA'])

    assert [(c.session_type, c.project) for c in classified] == [('interactive', 'other'), ('headless', 'other')]


def test_a_home_session_in_a_scratch_cwd_is_eval_scratch(tmp_path: Path) -> None:
    by_cwd = _classify_one(tmp_path, _ref(tmp_path, 'e1', corpus='home'),
                           _scan(CLAUDE_CODE_PREAMBLE, entrypoint='cli', cwd='/tmp/eval-run-3/work'))
    by_encoded_dir = _classify_one(tmp_path, _ref(tmp_path, 'e2', corpus='home', encoded='-tmp-eval-run-4'),
                                   _scan(CLAUDE_CODE_PREAMBLE, entrypoint='cli', cwd=None))

    assert by_cwd.session_type == 'eval-scratch'
    assert by_encoded_dir.session_type == 'eval-scratch'


def test_an_unmatched_dispatched_fingerprint_is_unknown_and_an_empty_session_is_a_stub(tmp_path: Path) -> None:
    unknown = _classify_one(tmp_path, _ref(tmp_path, 'u1'), _scan('You are something new.'))
    stub = _classify_one(tmp_path, _ref(tmp_path, 'u2'), _scan(None, n_requests=0))

    assert unknown.session_type == 'unknown'
    assert stub.session_type == 'stub-empty'


def test_subagent_labels_follow_the_parent_kind(tmp_path: Path) -> None:
    interactive_parent = _ref(tmp_path, 'p-int', corpus='home')
    implementer_parent = _ref(tmp_path, 'p-impl')
    sessions = [
        (interactive_parent, _scan(CLAUDE_CODE_PREAMBLE, entrypoint='cli', cwd='/elsewhere')),
        (_ref(tmp_path, 'seat', corpus='home', parent='p-int'), _scan(TEAM_SEAT_PROMPT, cwd='/elsewhere')),
        (_ref(tmp_path, 'orphan', corpus='home', parent='p-missing'), _scan(AGENT_TOOL_PROMPT, cwd='/elsewhere')),
        (implementer_parent, _scan(IMPLEMENTER_PROMPT)),
        (_ref(tmp_path, 'explore', parent='p-impl'), _scan(AGENT_TOOL_PROMPT)),
        (_ref(tmp_path, 'odd', parent='p-impl'), _scan('You are a novel helper.')),
    ]

    classified = tsr.classify(sessions, [tmp_path / 'projA'])

    assert [c.session_type for c in classified] == [
        'interactive',
        'interactive-subagent/team-seat',
        'interactive-subagent/agent-tool',
        'implementer',
        'dispatched-subagent/agent-tool',
        'dispatched-subagent/unclassified',
    ]
    assert [c.project for c in classified[3:]] == ['projA', 'projA', 'projA']


def test_a_home_cwd_maps_to_the_project_root_containing_it(tmp_path: Path) -> None:
    worktree_cwd = str(tmp_path / 'projA' / '.worktrees' / '7')
    inside = _classify_one(tmp_path, _ref(tmp_path, 'w1', corpus='home'),
                           _scan(CLAUDE_CODE_PREAMBLE, entrypoint='cli', cwd=worktree_cwd))
    outside = _classify_one(tmp_path, _ref(tmp_path, 'w2', corpus='home'),
                            _scan(CLAUDE_CODE_PREAMBLE, entrypoint='cli', cwd=str(tmp_path / 'projAB')))

    assert (inside.session_type, inside.project) == ('interactive', 'projA')
    assert outside.project == 'other'


def test_a_workflow_seat_nested_below_subagents_is_a_subagent_of_the_session(tmp_path: Path) -> None:
    # Measured layout: workflow seats are written to
    # <sid>/subagents/workflows/<workflow id>/agent-*.jsonl, one level deeper than Agent-tool subagents.
    home = tmp_path / 'claude-projects'
    seat = _touch(home / '-work-x' / SID / 'subagents' / 'workflows' / 'wf_bd4e530f' / 'agent-3.jsonl',
                  _utc(2026, 12, 9))

    [ref] = tsr.discover([], home, window())

    assert ref.path == str(seat)
    assert (ref.is_subagent, ref.session_id, ref.parent_session_id) == (True, 'agent-3', SID)
