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
import sys
from collections.abc import Iterable, Mapping
from datetime import UTC, date, datetime
from pathlib import Path

import pytest
import tool_surface_report as tsr
from markdown_tables import MarkdownTable, markdown_tables
from shared.project_layout import agent_transcripts_dir, default_project_root
from shared.testing_own_time import run_on_own_time

# One test spawns the script itself (a first-party script subprocess).
pytestmark = pytest.mark.medium

# The spawned script is the module imported above, so this suite reads nothing
# of the repository beyond its own imports.
SCRIPT = Path(tsr.__file__).resolve()
_CHILD_BUDGET_S = 60.0  # own time; the child needs about a second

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
OLD_SID = 'd1e2f3a4-0000-4000-8000-000000000001'
NEW_SID = 'd1e2f3a4-0000-4000-8000-000000000002'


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
    _touch(archive / '8' / enc / f'{OLD_SID}.jsonl', _utc(2026, 12, 7, 23, 59))
    _touch(archive / '8' / enc / f'{NEW_SID}.jsonl', _utc(2026, 12, 11))
    home = tmp_path / 'claude-projects'
    home_main = _touch(home / '-work-elsewhere' / f'{SID2}.jsonl', _utc(2026, 12, 8))
    home_sub = _touch(home / '-work-elsewhere' / SID2 / 'subagents' / 'agent-2.jsonl', inside)

    refs = tsr.discover([root, tmp_path / 'absent-root'], home, window())

    by_path = {ref.path: ref for ref in refs}
    assert set(by_path) == {str(p) for p in (main, sub, home_main, home_sub)}
    assert by_path[str(main)] == tsr.TranscriptRef(
        path=str(main), corpus=tsr.Corpus.DISPATCHED, corpus_root=str(archive), project='projA',
        is_subagent=False, session_id=SID, parent_session_id=None,
    )
    assert by_path[str(sub)] == tsr.TranscriptRef(
        path=str(sub), corpus=tsr.Corpus.DISPATCHED, corpus_root=str(archive), project='projA',
        is_subagent=True, session_id='agent-1', parent_session_id=SID,
    )
    assert by_path[str(home_main)] == tsr.TranscriptRef(
        path=str(home_main), corpus=tsr.Corpus.HOME, corpus_root=str(home), project=None,
        is_subagent=False, session_id=SID2, parent_session_id=None,
    )
    assert by_path[str(home_sub)].parent_session_id == SID2
    assert by_path[str(home_sub)].is_subagent


def test_discover_skips_a_missing_home_dir(tmp_path: Path) -> None:
    assert tsr.discover([], tmp_path / 'no-such-dir', window()) == []


def test_discover_skips_jsonl_files_that_are_not_session_transcripts(tmp_path: Path) -> None:
    # Measured in ~/.claude/projects: a workflow run writes journal.jsonl beside
    # its seats, and a session can write tool output to tool-results/*.jsonl.
    home = tmp_path / 'claude-projects'
    inside = _utc(2026, 12, 9)
    main = _touch(home / '-work-x' / f'{SID}.jsonl', inside)
    workflow = home / '-work-x' / SID / 'subagents' / 'workflows' / 'wf_bd4e530f'
    seat = _touch(workflow / 'agent-3.jsonl', inside)
    _touch(workflow / 'journal.jsonl', inside)
    _touch(home / '-work-x' / SID / 'tool-results' / 'lock-shard-2.jsonl', inside)

    refs = tsr.discover([], home, window())

    assert [ref.path for ref in refs] == [str(main), str(seat)]


# ----------------------------------------------------------------------------- classification

CONSOLIDATOR_PROMPT = 'You are a Memory Consolidator. You merge duplicate memories.'
TEAM_SEAT_PROMPT = 'You are one seat on a roster of agents working a shared brief.'
AGENT_TOOL_PROMPT = 'You are an agent for Claude Code, a CLI for Claude.'


def _ref(
    tmp_path: Path,
    session_id: str,
    *,
    corpus: tsr.Corpus = tsr.Corpus.DISPATCHED,
    parent: str | None = None,
    encoded: str = '-work-projA',
) -> tsr.TranscriptRef:
    if corpus == tsr.Corpus.DISPATCHED:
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
        (_ref(tmp_path, 'i1', corpus=tsr.Corpus.HOME), _scan(CLAUDE_CODE_PREAMBLE, entrypoint='cli', cwd='/elsewhere/src/x')),
        (_ref(tmp_path, 'h1', corpus=tsr.Corpus.HOME), _scan(CLAUDE_CODE_PREAMBLE, entrypoint='sdk-cli', cwd='/elsewhere/src/x')),
    ]

    classified = tsr.classify(sessions, [tmp_path / 'projA'])

    assert [(c.session_type, c.project) for c in classified] == [('interactive', 'other'), ('headless', 'other')]


def test_a_home_session_in_a_scratch_cwd_is_eval_scratch(tmp_path: Path) -> None:
    by_cwd = _classify_one(tmp_path, _ref(tmp_path, 'e1', corpus=tsr.Corpus.HOME),
                           _scan(CLAUDE_CODE_PREAMBLE, entrypoint='cli', cwd='/tmp/eval-run-3/work'))
    by_encoded_dir = _classify_one(tmp_path, _ref(tmp_path, 'e2', corpus=tsr.Corpus.HOME, encoded='-tmp-eval-run-4'),
                                   _scan(CLAUDE_CODE_PREAMBLE, entrypoint='cli', cwd=None))

    assert by_cwd.session_type == 'eval-scratch'
    assert by_encoded_dir.session_type == 'eval-scratch'


def test_an_unmatched_dispatched_fingerprint_is_unknown_and_an_empty_session_is_a_stub(tmp_path: Path) -> None:
    unknown = _classify_one(tmp_path, _ref(tmp_path, 'u1'), _scan('You are something new.'))
    stub = _classify_one(tmp_path, _ref(tmp_path, 'u2'), _scan(None, n_requests=0))

    assert unknown.session_type == 'unknown'
    assert stub.session_type == 'stub-empty'


def test_subagent_labels_follow_the_parent_kind(tmp_path: Path) -> None:
    interactive_parent = _ref(tmp_path, 'p-int', corpus=tsr.Corpus.HOME)
    implementer_parent = _ref(tmp_path, 'p-impl')
    sessions = [
        (interactive_parent, _scan(CLAUDE_CODE_PREAMBLE, entrypoint='cli', cwd='/elsewhere')),
        (_ref(tmp_path, 'seat', corpus=tsr.Corpus.HOME, parent='p-int'), _scan(TEAM_SEAT_PROMPT, cwd='/elsewhere')),
        (_ref(tmp_path, 'orphan', corpus=tsr.Corpus.HOME, parent='p-missing'), _scan(AGENT_TOOL_PROMPT, cwd='/elsewhere')),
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
    inside = _classify_one(tmp_path, _ref(tmp_path, 'w1', corpus=tsr.Corpus.HOME),
                           _scan(CLAUDE_CODE_PREAMBLE, entrypoint='cli', cwd=worktree_cwd))
    outside = _classify_one(tmp_path, _ref(tmp_path, 'w2', corpus=tsr.Corpus.HOME),
                            _scan(CLAUDE_CODE_PREAMBLE, entrypoint='cli', cwd=str(tmp_path / 'projAB')))

    assert (inside.session_type, inside.project) == ('interactive', 'projA')
    assert outside.project == 'other'


@pytest.mark.parametrize('roots', [
    [Path('/src/solar'), Path('/src/solar-platform')],
    [Path('/src/solar-platform'), Path('/src/solar')],
])
def test_without_a_cwd_the_encoded_dir_maps_to_the_longest_prefix_root_in_any_root_order(
    tmp_path: Path, roots: list[Path],
) -> None:
    # Both roots have the same depth, and both prefix the encoded name of the longer one.
    sessions = [
        (_ref(tmp_path, f'n{index}', corpus=tsr.Corpus.HOME, encoded=encoded),
         _scan(CLAUDE_CODE_PREAMBLE, entrypoint='cli', cwd=None))
        for index, encoded in enumerate(('-src-solar-platform', '-src-solar', '-src-solar-web'))
    ]

    classified = tsr.classify(sessions, roots)

    assert [c.project for c in classified] == ['solar-platform', 'solar', 'solar']


def test_a_workflow_seat_nested_below_subagents_is_a_subagent_of_the_session(tmp_path: Path) -> None:
    # Measured layout: workflow seats are written to
    # <sid>/subagents/workflows/<workflow id>/agent-*.jsonl, one level deeper than Agent-tool subagents.
    home = tmp_path / 'claude-projects'
    seat = _touch(home / '-work-x' / SID / 'subagents' / 'workflows' / 'wf_bd4e530f' / 'agent-3.jsonl',
                  _utc(2026, 12, 9))

    [ref] = tsr.discover([], home, window())

    assert ref.path == str(seat)
    assert (ref.is_subagent, ref.session_id, ref.parent_session_id) == (True, 'agent-3', SID)


# ----------------------------------------------------------------------------- aggregation


def _session(
    scan: tsr.SessionScan, session_type: str = 'implementer', project: str = 'projA'
) -> tsr.ClassifiedSession:
    ref = tsr.TranscriptRef(
        path=scan.path, corpus=tsr.Corpus.DISPATCHED, corpus_root='/archive', project=project,
        is_subagent=False, session_id=scan.path, parent_session_id=None,
    )
    return tsr.ClassifiedSession(ref=ref, scan=scan, session_type=session_type, project=project)


def _valid(path: str, **fields: object) -> tsr.SessionScan:
    base: dict = {'n_requests': 1, 'n_shapes': 1, 'n_messages': 1, 'input_tokens': 1000}
    return tsr.SessionScan(path=path, **{**base, **fields})


# Session A: every figure below is computed by hand in the assertions.
SCAN_A = _valid(
    'a',
    eager_initial={'Bash': 100, 'Read': 50, 'mcp__srv__t': 40},
    deferred_offered=('Read', 'WebFetch', 'mcp__other__v', 'mcp__srv__u'),
    request_weighted_tool_chars={'Bash': 300, 'Read': 150, 'mcp__srv__t': 120, 'mcp__srv__u': 60},
    n_requests=3,
    tool_calls={'Bash': 4, 'mcp__srv__u': 1, 'Hallucinated': 2},
    loads_via_toolsearch=('mcp__srv__u',),
    mcp_instructions={'srv': 400, 'other': 80},
    input_tokens=10_000,
    n_messages=2,
    skill_listing_chars=200,
    agent_listing_chars=100,
    error_calls={'mcp__srv__u': 1},
    toolsearch_misses={'Grep': 1},
)
# Session B: one eager tool, never called.
SCAN_B = _valid('b', eager_initial={'Bash': 100}, request_weighted_tool_chars={'Bash': 100}, input_tokens=1000)

# A: uncalled request-weighted schemas are Read (150) and mcp__srv__t (120).
A_UNUSED_SCHEMA = (150 + 120) / tsr.TOOL_JSON_CHARS_PER_TOKEN
# A: uncalled deferred-only names are WebFetch and mcp__other__v; server 'other' has no called tool.
A_UNUSED_ALLIN = (
    A_UNUSED_SCHEMA
    + (len('WebFetch') + 1 + len('mcp__other__v') + 1) / tsr.NAME_LIST_CHARS_PER_TOKEN * 3
    + 80 / tsr.PROSE_CHARS_PER_TOKEN * 3
)
B_UNUSED = 100 / tsr.TOOL_JSON_CHARS_PER_TOKEN


def _only_cell(report: tsr.Report) -> tsr.Cell:
    [cell] = report.cells
    return cell


def test_offered_and_called_tools_per_session_are_cell_means() -> None:
    cell = _only_cell(tsr.aggregate([_session(SCAN_A), _session(SCAN_B)]))

    # A offers Bash, Read, mcp__srv__t, WebFetch, mcp__other__v, mcp__srv__u (Read once) and calls
    # Bash and mcp__srv__u of them; the call to the never-offered 'Hallucinated' does not count.
    assert (cell.session_type, cell.project, cell.sessions) == ('implementer', 'projA', 2)
    assert cell.offered_tools_per_session == pytest.approx((6 + 1) / 2)
    assert cell.called_tools_per_session == pytest.approx((2 + 0) / 2)


def test_unused_tokens_follow_the_studys_formulas() -> None:
    cell = _only_cell(tsr.aggregate([_session(SCAN_A)]))

    assert cell.unused_schema_tokens == pytest.approx(A_UNUSED_SCHEMA)
    assert cell.unused_allin_tokens == pytest.approx(A_UNUSED_ALLIN)


def test_instruction_server_names_are_normalised_to_tool_prefixes() -> None:
    scan = _valid(
        'g',
        eager_initial={'Bash': 10},
        deferred_offered=('mcp__claude_ai_Gmail__search',),
        request_weighted_tool_chars={'Bash': 10},
        n_requests=2,
        tool_calls={'Bash': 1, 'mcp__claude_ai_Gmail__search': 1},
        mcp_instructions={'claude.ai Gmail': 400},
    )

    cell = _only_cell(tsr.aggregate([_session(scan)]))

    assert cell.unused_allin_tokens == 0


def test_shares_are_pooled_over_the_cell_not_averaged() -> None:
    cell = _only_cell(tsr.aggregate([_session(SCAN_A), _session(SCAN_B)]))

    assert cell.input_tokens == 11_000
    assert cell.unused_share_schemas == pytest.approx((A_UNUSED_SCHEMA + B_UNUSED) / 11_000)
    assert cell.unused_share_allin == pytest.approx((A_UNUSED_ALLIN + B_UNUSED) / 11_000)
    assert cell.unused_share_schemas != pytest.approx((A_UNUSED_SCHEMA / 10_000 + B_UNUSED / 1000) / 2)


def test_listing_tokens_are_reported_apart_from_all_in() -> None:
    cell = _only_cell(tsr.aggregate([_session(SCAN_A)]))

    assert cell.listing_tokens == pytest.approx((200 + 100) / tsr.PROSE_CHARS_PER_TOKEN)
    assert cell.unused_allin_tokens == pytest.approx(A_UNUSED_ALLIN)


def test_per_tool_rows_count_sessions_and_events_per_cell_and_fleet() -> None:
    scan_c = _valid('c', eager_initial={'Bash': 100}, request_weighted_tool_chars={'Bash': 100},
                    tool_calls={'Bash': 1}, error_calls={'Bash': 1})
    report = tsr.aggregate([_session(SCAN_A), _session(SCAN_B), _session(scan_c, 'reviewer-other')])

    implementer = dict(next(c for c in report.cells if c.session_type == 'implementer').tools)
    assert implementer['Bash'] == tsr.ToolStats(sessions_offered=2, sessions_eager=2, sessions_called=1, calls=4)
    assert implementer['Read'] == tsr.ToolStats(sessions_offered=1, sessions_eager=1)
    assert implementer['mcp__srv__u'] == tsr.ToolStats(
        sessions_offered=1, loads=1, sessions_called=1, calls=1, error_calls=1,
    )
    # Never offered, still reported: a ToolSearch miss and a call to an unknown name.
    assert implementer['Grep'] == tsr.ToolStats(toolsearch_misses=1)
    assert implementer['Hallucinated'] == tsr.ToolStats(sessions_called=1, calls=2)

    fleet = dict(report.tools)
    assert fleet['Bash'] == tsr.ToolStats(sessions_offered=3, sessions_eager=3, sessions_called=2, calls=5, error_calls=1)
    assert [name for name, _ in report.tools] == sorted(fleet)


def test_invalid_sessions_are_excluded_by_reason_and_count_nowhere() -> None:
    noisy = {'tool_calls': {'Bash': 9}, 'error_calls': {'Bash': 9}, 'eager_initial': {'Bash': 100}}
    invalid = [
        _valid('e1', error='OSError: unreadable', **noisy),
        _valid('e2', n_messages=0, **noisy),
        _valid('e3', n_shapes=0, **noisy),
        _valid('e4', n_requests=0, **noisy),
    ]

    report = tsr.aggregate([_session(SCAN_B), *(_session(scan) for scan in invalid)])

    assert report.sessions_scanned == 5
    assert report.exclusions == {'scan_error': 1, 'no_messages': 1, 'no_shape': 1, 'no_request': 1}
    assert _only_cell(report).sessions == 1
    assert dict(report.tools)['Bash'] == tsr.ToolStats(sessions_offered=1, sessions_eager=1)
    assert [tsr.exclusion_reason(scan) for scan in invalid] == ['scan_error', 'no_messages', 'no_shape', 'no_request']
    assert tsr.exclusion_reason(SCAN_B) is None


def test_every_cell_is_kept_in_a_deterministic_order() -> None:
    sessions = [
        _session(SCAN_B, 'reviewer-other', 'projB'),
        _session(SCAN_B, 'implementer', 'projB'),
        _session(SCAN_B, 'planner', 'projA'),
        _session(SCAN_A, 'implementer', 'projB'),
    ]

    report = tsr.aggregate(sessions)

    assert [(c.project, c.session_type, c.sessions) for c in report.cells] == [
        ('projA', 'planner', 1),
        ('projB', 'implementer', 2),
        ('projB', 'reviewer-other', 1),
    ]
    assert tsr.aggregate(list(reversed(sessions))) == report


# ----------------------------------------------------------------------------- rendering

PER_TYPE_HEADER = [
    'session type', 'project', 'sessions', 'offered tools/session', 'called tools/session',
    'unused share (schemas)', 'unused share (all-in)', 'listing tokens/session',
]
PER_TOOL_HEADER = ['tool', 'sessions offered', 'loads', 'calls', 'error calls', 'ToolSearch misses']


def _params(tmp_path: Path) -> tsr.ReportParams:
    return tsr.ReportParams(
        since=date(2026, 12, 8), until=date(2026, 12, 10), project_roots=(str(tmp_path / 'projA'),),
        claude_projects_dir=str(tmp_path / 'claude-projects'), generated_at='2026-12-16T10:00:00+00:00',
    )


def _table(text: str, header: list[str]) -> MarkdownTable:
    [table] = [t for t in markdown_tables(text) if t.header == header]
    return table


def test_render_json_carries_params_ratios_cells_and_tools(tmp_path: Path) -> None:
    report = tsr.aggregate([_session(SCAN_B, 'planner', 'projB'), _session(SCAN_A), _session(SCAN_B)])

    doc = json.loads(json.dumps(tsr.render_json(report, _params(tmp_path))))

    assert doc['schema_version'] == tsr.SCHEMA_VERSION
    assert doc['params'] == {
        'since': '2026-12-08', 'until': '2026-12-10', 'project_roots': [str(tmp_path / 'projA')],
        'claude_projects_dir': str(tmp_path / 'claude-projects'), 'generated_at': '2026-12-16T10:00:00+00:00',
    }
    assert doc['token_ratios'] == {
        'TOOL_JSON_CHARS_PER_TOKEN': 2.5, 'NAME_LIST_CHARS_PER_TOKEN': 3.0, 'PROSE_CHARS_PER_TOKEN': 4.0,
    }
    assert (doc['exclusions'], doc['sessions_scanned']) == ({}, 3)
    assert [(c['project'], c['session_type']) for c in doc['cells']] == [('projA', 'implementer'), ('projB', 'planner')]
    implementer = doc['cells'][0]
    # The keys consumers read, spelled out: renaming one is a schema change and needs a SCHEMA_VERSION bump.
    assert set(implementer) == {
        'session_type', 'project', 'sessions', 'offered_tools_per_session', 'called_tools_per_session',
        'input_tokens', 'unused_schema_tokens', 'unused_allin_tokens', 'unused_share_schemas',
        'unused_share_allin', 'listing_tokens', 'tools',
    }
    assert implementer['unused_share_schemas'] == round((A_UNUSED_SCHEMA + B_UNUSED) / 11_000, 4)
    assert implementer['unused_allin_tokens'] == round(A_UNUSED_ALLIN + B_UNUSED)
    assert isinstance(implementer['listing_tokens'], int)
    rows = {row['tool']: row for row in implementer['tools']}
    assert rows['mcp__srv__u'] == {
        'tool': 'mcp__srv__u', 'server': 'srv', 'sessions_offered': 1, 'sessions_eager': 0, 'loads': 1,
        'sessions_called': 1, 'calls': 1, 'error_calls': 1, 'toolsearch_misses': 0,
    }
    assert rows['Bash']['server'] is None
    assert [row['tool'] for row in doc['tools']] == sorted(row['tool'] for row in doc['tools'])
    assert {row['tool']: row['sessions_offered'] for row in doc['tools']}['Bash'] == 3


def test_render_markdown_has_a_per_type_and_a_per_tool_table() -> None:
    report = tsr.aggregate([_session(SCAN_A), _session(SCAN_B), _session(SCAN_B, 'planner', 'projB')])

    text = tsr.render_markdown(report)

    per_type = _table(text, PER_TYPE_HEADER)
    assert [row[:3] for row in per_type.body] == [['implementer', 'projA', '2'], ['planner', 'projB', '1']]
    per_tool = _table(text, PER_TOOL_HEADER)
    # Every tool with calls, error calls or misses; Read and WebFetch have none.
    assert {row[0] for row in per_tool.body} == {'Bash', 'mcp__srv__u', 'Hallucinated', 'Grep'}
    assert next(row for row in per_tool.body if row[0] == 'mcp__srv__u') == ['mcp__srv__u', '1', '1', '1', '1', '0']


# ----------------------------------------------------------------------------- CLI


def _cli_fixture(tmp_path: Path) -> tuple[Path, Path]:
    root = tmp_path / 'projA'
    home = tmp_path / 'claude-projects'
    implementer = write_transcript(agent_transcripts_dir(root) / '7' / '-work-projA' / f'{SID}.jsonl', [
        shape_record([BASH, tool(ADD_MEMORY)]),
        api_request(),
        assistant('msg_1', content=[tool_use(f'toolu_{n}', ADD_MEMORY) for n in range(3)]),
        user([
            tool_result('toolu_0', json.dumps(REFUSAL)),
            tool_result('toolu_1', 'Input validation error', is_error=True),
            tool_result('toolu_2', json.dumps({'memory_ids': ['m1'], 'store_errors': {}})),
        ]),
    ])
    interactive = write_transcript(home / '-elsewhere' / f'{SID2}.jsonl', [
        shape_record([BASH, READ], system=(CLAUDE_CODE_PREAMBLE,)),
        api_request(),
        assistant('msg_9', entrypoint='cli', cwd='/elsewhere', content=[tool_use('toolu_9', 'Read')]),
    ])
    stamp = _utc(2026, 12, 9, 12).timestamp()
    for path in (implementer, interactive):
        os.utime(path, (stamp, stamp))
    return root, home


def _cli_args(root: Path, home: Path, *extra: str) -> list[str]:
    return [
        '--project-root', str(root), '--claude-projects-dir', str(home),
        '--since', '2026-12-08', '--until', '2026-12-10', *extra,
    ]


def test_main_writes_json_and_prints_the_per_type_table(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    root, home = _cli_fixture(tmp_path)
    out = tmp_path / 'report.json'

    assert tsr.main(_cli_args(root, home, '--json', str(out))) == 0

    doc = json.loads(out.read_text(encoding='utf-8'))
    fleet = {row['tool']: row for row in doc['tools']}
    assert (fleet[ADD_MEMORY]['calls'], fleet[ADD_MEMORY]['error_calls']) == (3, 2)
    per_type = _table(capsys.readouterr().out, PER_TYPE_HEADER)
    assert [row[:3] for row in per_type.body] == [['interactive', 'other', '1'], ['implementer', 'projA', '1']]


def test_main_writes_markdown_to_md_instead_of_stdout(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    root, home = _cli_fixture(tmp_path)
    md = tmp_path / 'report.md'

    assert tsr.main(_cli_args(root, home, '--md', str(md))) == 0

    assert capsys.readouterr().out == ''
    assert len(_table(md.read_text(encoding='utf-8'), PER_TYPE_HEADER).body) == 2


def test_main_names_each_absent_transcript_dir_on_stderr(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    root, _ = _cli_fixture(tmp_path)
    typo = (tmp_path / 'projTypo').resolve()
    no_home = tmp_path / 'no-claude-projects'

    assert tsr.main([
        '--project-root', str(root), '--project-root', str(typo), '--claude-projects-dir', str(no_home),
        '--since', '2026-12-08', '--until', '2026-12-10', '--md', str(tmp_path / 'r.md'),
    ]) == 0

    skipped = [line for line in capsys.readouterr().err.splitlines() if line.endswith('; skipped')]
    assert skipped == [
        f'tool_surface_report: no transcript dir at {agent_transcripts_dir(typo)}; skipped',
        f'tool_surface_report: no transcript dir at {no_home}; skipped',
    ]


@pytest.mark.parametrize('argv', [
    ['--since', '2026-13-01'],
    ['--since', '2026-12-10', '--until', '2026-12-09'],
    ['--jobs', '0'],
])
def test_argument_errors_exit_2(argv: list[str]) -> None:
    with pytest.raises(SystemExit) as excinfo:
        tsr.parse_args(argv)

    assert excinfo.value.code == 2


def test_the_project_root_defaults_to_the_enclosing_main_checkout() -> None:
    args = tsr.parse_args(['--since', '2026-12-08', '--until', '2026-12-10'])

    assert args.project_root == [default_project_root().resolve()]


def test_a_process_pool_run_matches_the_in_process_run(tmp_path: Path) -> None:
    root, home = _cli_fixture(tmp_path)
    serial, pooled = tmp_path / 'serial.json', tmp_path / 'pooled.json'
    fake_home = tmp_path / 'home'
    fake_home.mkdir()

    assert tsr.main(_cli_args(root, home, '--json', str(serial), '--md', str(tmp_path / 's.md'))) == 0
    completed = run_on_own_time(
        [sys.executable, str(SCRIPT), *_cli_args(root, home, '--json', str(pooled), '--jobs', '2')],
        budget=_CHILD_BUDGET_S, env={**os.environ, 'HOME': str(fake_home)},
    )

    assert completed.returncode == 0, completed.stderr
    docs = [json.loads(path.read_text(encoding='utf-8')) for path in (serial, pooled)]
    for doc in docs:
        del doc['params']['generated_at']
    assert docs[0] == docs[1]
