"""Tests for scripts/audit_resume_charter_breaches.py (task 3992).

The fixtures are transcript record dicts shaped like the real corpus
(sampled from reify session 8e1094e4): a user record carries the prompt as a
string or as text blocks, an assistant record carries tool_use blocks, a later
user record carries the paired tool_result, and 'attachment' / 'last-prompt'
records repeat tool names and prompt text without being turns.
"""
from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import audit_resume_charter_breaches as arc
import pytest
from shared.cli_invoke import CAP_HIT_RESUME_PROMPT
from shared.session.records import encode_cwd

MERGE_REQUEST = 'mcp__escalation__merge_request'
SET_TASK_STATUS = 'mcp__fused-memory__set_task_status'

ROTATION_OPENING = (
    'You are running as an autonomous escalation watcher.\n'
    'Rotation limits (injected by supervisor):\n'
    '  ROTATION_ESCALATIONS=50\n'
    '  ROTATION_HOURS=4.0\n'
)


@dataclass(frozen=True)
class Transcript:
    """Builds one session's records; every turn record carries sessionId, cwd and timestamp."""

    session_id: str = '8e1094e4-0000-4000-8000-000000000001'
    cwd: str = '/home/leo/src/reify'
    day: str = '2026-08-02'

    def ts(self, minute: int) -> str:
        return f'{self.day}T03:{minute:02d}:00.000Z'

    def _turn(self, kind: str, minute: int, content: object) -> dict[str, Any]:
        role = 'assistant' if kind == 'assistant' else 'user'
        return {
            'type': kind,
            'sessionId': self.session_id,
            'cwd': self.cwd,
            'timestamp': self.ts(minute),
            'message': {'role': role, 'content': content},
        }

    def user(self, text: str, minute: int = 0, *, as_blocks: bool = False) -> dict[str, Any]:
        content: object = [{'type': 'text', 'text': text}] if as_blocks else text
        return self._turn('user', minute, content)

    def tool_use(
        self, tool_use_id: str, name: str, tool_input: Mapping[str, Any], minute: int = 1
    ) -> dict[str, Any]:
        block = {'type': 'tool_use', 'id': tool_use_id, 'name': name, 'input': dict(tool_input)}
        return self._turn('assistant', minute, [block])

    def assistant_text(self, text: str, minute: int = 1) -> dict[str, Any]:
        return self._turn('assistant', minute, [{'type': 'text', 'text': text}])

    def tool_result(
        self, tool_use_id: str, content: object, minute: int = 2, *, is_error: bool | None = None
    ) -> dict[str, Any]:
        block: dict[str, Any] = {'type': 'tool_result', 'tool_use_id': tool_use_id, 'content': content}
        if is_error is not None:
            block['is_error'] = is_error
        return self._turn('user', minute, [block])

    def attachment(self, names: list[str], minute: int = 0) -> dict[str, Any]:
        return {
            'type': 'attachment',
            'sessionId': self.session_id,
            'cwd': self.cwd,
            'timestamp': self.ts(minute),
            'attachment': {'type': 'deferred_tools_delta', 'addedNames': names},
        }

    def last_prompt(self, text: str) -> dict[str, Any]:
        return {'type': 'last-prompt', 'lastPrompt': text, 'sessionId': self.session_id}

    def rotation(self, *body: dict[str, Any]) -> list[dict[str, Any]]:
        return [self.attachment(['Read', 'Bash']), self.user(ROTATION_OPENING), *body]


T = Transcript()

MERGE_INPUT = {'task_id': '3732', 'branch': 'task/3732', 'project_root': '/home/leo/src/reify'}
STATUS_INPUT = {'id': '3732', 'status': 'done', 'project_root': '/home/leo/src/reify'}


def _scan(records: list[dict[str, Any]]) -> arc.RotationScan:
    scan = arc.scan_rotation(records)
    assert scan is not None
    return scan


def _phases(scan: arc.RotationScan) -> dict[str, arc.Phase]:
    return {call.tool_use_id: call.phase for call in scan.mutations}


# ─── Rotation identity and the resume boundary ──────────────────────────────


class TestRotationIdentity:
    def test_a_session_not_opened_by_the_rotation_prompt_is_not_a_rotation(self) -> None:
        records = [
            T.user('Implement task 3732 per the plan.'),
            T.tool_use('toolu_impl', MERGE_REQUEST, MERGE_INPUT),
        ]
        assert arc.scan_rotation(records) is None

    def test_the_rotation_text_later_in_a_session_does_not_make_it_a_rotation(self) -> None:
        records = [T.user('Summarise this log.'), T.user(ROTATION_OPENING, 3)]
        assert arc.scan_rotation(records) is None

    def test_a_first_prompt_quoting_the_opening_mid_text_is_not_a_rotation(self) -> None:
        # A legibility trickle-coder prompt embeds transcript excerpts, the opening among them.
        records = [T.user(f'Here is the transcript excerpt:\n{ROTATION_OPENING}')]
        assert arc.scan_rotation(records) is None

    def test_an_empty_transcript_is_not_a_rotation(self) -> None:
        assert arc.scan_rotation([]) is None

    def test_the_opening_is_recognised_as_text_blocks_too(self) -> None:
        records = [T.user(ROTATION_OPENING, as_blocks=True)]
        assert arc.scan_rotation(records) is not None

    def test_session_id_and_cwd_come_from_the_records(self) -> None:
        other = Transcript(session_id='know-live-session', cwd='/home/leo/src/know-live')
        scan = _scan(other.rotation())
        assert (scan.session_id, scan.cwd) == ('know-live-session', '/home/leo/src/know-live')


class TestResumeBoundary:
    def test_a_rotation_that_never_resumed_has_only_pre_resume_calls(self) -> None:
        scan = _scan(T.rotation(
            T.tool_use('toolu_a', MERGE_REQUEST, MERGE_INPUT, 1),
            T.tool_use('toolu_b', SET_TASK_STATUS, STATUS_INPUT, 4),
        ))
        assert scan.resumed is False
        assert scan.first_resume_at is None
        assert _phases(scan) == {'toolu_a': arc.Phase.PRE_RESUME, 'toolu_b': arc.Phase.PRE_RESUME}

    @pytest.mark.parametrize('as_blocks', [False, True], ids=['string', 'text-blocks'])
    def test_calls_after_the_resume_prompt_are_post_resume(self, as_blocks: bool) -> None:
        scan = _scan(T.rotation(
            T.tool_use('toolu_pre', MERGE_REQUEST, MERGE_INPUT, 1),
            T.user(CAP_HIT_RESUME_PROMPT, 5, as_blocks=as_blocks),
            T.tool_use('toolu_post', SET_TASK_STATUS, STATUS_INPUT, 6),
        ))
        assert scan.resumed is True
        assert scan.first_resume_at == T.ts(5)
        assert _phases(scan) == {
            'toolu_pre': arc.Phase.PRE_RESUME,
            'toolu_post': arc.Phase.POST_RESUME,
        }

    def test_the_boundary_is_the_first_resume_prompt(self) -> None:
        scan = _scan(T.rotation(
            T.user(CAP_HIT_RESUME_PROMPT, 5),
            T.tool_use('toolu_post', MERGE_REQUEST, MERGE_INPUT, 6),
            T.user(CAP_HIT_RESUME_PROMPT, 9),
        ))
        assert scan.first_resume_at == T.ts(5)
        assert _phases(scan) == {'toolu_post': arc.Phase.POST_RESUME}

    @pytest.mark.parametrize(
        'echo',
        [
            T.last_prompt(CAP_HIT_RESUME_PROMPT),
            T.tool_result('toolu_earlier', CAP_HIT_RESUME_PROMPT, 2),
            T.assistant_text(CAP_HIT_RESUME_PROMPT, 2),
        ],
        ids=['last-prompt-record', 'tool-result-text', 'assistant-text'],
    )
    def test_an_echo_of_the_resume_text_that_is_not_a_user_prompt_moves_nothing(
        self, echo: dict[str, Any]
    ) -> None:
        scan = _scan(T.rotation(echo, T.tool_use('toolu_a', MERGE_REQUEST, MERGE_INPUT, 3)))
        assert scan.resumed is False
        assert _phases(scan) == {'toolu_a': arc.Phase.PRE_RESUME}

    def test_a_prompt_merely_containing_the_resume_text_is_not_the_boundary(self) -> None:
        scan = _scan(T.rotation(
            T.user(f'Earlier note: {CAP_HIT_RESUME_PROMPT}', 2),
            T.tool_use('toolu_a', MERGE_REQUEST, MERGE_INPUT, 3),
        ))
        assert scan.resumed is False
        assert _phases(scan) == {'toolu_a': arc.Phase.PRE_RESUME}


# ─── Classification and outcomes ────────────────────────────────────────────


def _only_call(records: list[dict[str, Any]]) -> arc.ToolCall:
    (call,) = _scan(records).mutations
    return call


def _call_named(name: str, tool_input: Mapping[str, Any] | None = None) -> tuple[arc.ToolCall, ...]:
    return _scan(T.rotation(T.tool_use('toolu_x', name, tool_input or {}))).mutations


class TestClassification:
    @pytest.mark.parametrize(
        ('name', 'mutation_class'),
        [
            (MERGE_REQUEST, 'merge'),
            (SET_TASK_STATUS, 'task_status'),
            ('mcp__fused-memory__submit_task', 'ticket_submit'),
            ('mcp__fused-memory__resolve_ticket', 'ticket_resolve'),
            ('mcp__fused-memory__add_memory', 'memory_write'),
            ('mcp__fused-memory__update_task', 'task_update'),
            ('mcp__escalation__resolve_issue', 'escalation_resolve'),
            ('mcp__escalation__release_workflow', 'workflow_release'),
            ('mcp__fused-memory__unhalt_reconciliation', 'scheduler'),
            ('Edit', 'file_edit'),
        ],
    )
    def test_a_mutating_tool_maps_to_its_class(self, name: str, mutation_class: str) -> None:
        (call,) = _call_named(name)
        assert (call.name, call.mutation_class) == (name, mutation_class)

    @pytest.mark.defect('review:3992:caf91ed45379')
    @pytest.mark.parametrize(
        ('name', 'mutation_class'),
        [
            ('mcp__fused-memory__commit_planning', 'task_create'),
            ('mcp__escalation__ensure_main_fix_task', 'task_create'),
            ('mcp__fused-memory__trigger_reconciliation', 'reconciliation'),
            ('mcp__fused-memory__replay_dead_letters', 'reconciliation'),
            ('mcp__fused-memory__update_edge', 'graph_write'),
            ('mcp__fused-memory__refresh_entity_summary', 'graph_write'),
            ('mcp__fused-memory__rebuild_candidate_key_index', 'graph_write'),
            ('mcp__fused-memory__set_task_priority_override', 'task_update'),
            ('mcp__fused-memory__set_task_claimant', 'task_update'),
            ('mcp__fused-memory__cancel_ticket', 'ticket_resolve'),
            ('mcp__escalation__claim_warm_worktree', 'warm_worktree'),
            ('mcp__escalation__release_warm_worktree', 'warm_worktree'),
            ('mcp__fused-memory__add_system_record', 'memory_write'),
            ('mcp__escalation__amend_escalation', 'escalation_annotate'),
        ],
    )
    def test_a_previously_unlisted_mutating_tool_maps_to_its_class(
        self, name: str, mutation_class: str
    ) -> None:
        (call,) = _call_named(name)
        assert (call.name, call.mutation_class, call.chartered) == (name, mutation_class, False)

    @pytest.mark.defect('review:3992:caf91ed45379')
    @pytest.mark.parametrize(
        'name', ['mcp__fused-memory__frobnicate_everything', 'mcp__some-other-server__do_thing']
    )
    def test_an_unknown_mcp_tool_is_captured_as_unclassified(self, name: str) -> None:
        (call,) = _call_named(name)
        assert (call.name, call.mutation_class, call.chartered) == (name, 'unclassified', False)

    @pytest.mark.parametrize(
        'name',
        [
            'mcp__fused-memory__get_task',
            'mcp__escalation__get_pending_escalations',
            'mcp__fused-memory__search',
            'mcp__fused-memory__get_memory_by_id',
            'mcp__escalation__merge_status',
            'mcp__escalation__resolve_escalation_shas',
            # Names the escalation server never served; each corpus call was refused client-side.
            'mcp__escalation__get_merge_status',
            'mcp__escalation__get_scheduler_state',
            'mcp__escalation__get_task',
            'Read',
            'Grep',
            'ToolSearch',
            'TodoWrite',
        ],
    )
    def test_a_read_only_tool_is_not_captured(self, name: str) -> None:
        assert _call_named(name) == ()

    @pytest.mark.parametrize(
        'name',
        [
            'mcp__fused-memory__update_task',
            'mcp__fused-memory__add_dependency',
            'mcp__escalation__resolve_issue',
            'mcp__escalation__promote_to_l2',
            'mcp__escalation__stamp_triage',
        ],
    )
    def test_the_pre_fix_tier1_tools_are_chartered(self, name: str) -> None:
        (call,) = _call_named(name)
        assert call.chartered is True

    @pytest.mark.parametrize(
        'name',
        [
            MERGE_REQUEST,
            SET_TASK_STATUS,
            'mcp__fused-memory__submit_task',
            'mcp__fused-memory__resolve_ticket',
            'mcp__fused-memory__add_memory',
        ],
    )
    def test_tools_outside_the_pre_fix_tier1_are_not_chartered(self, name: str) -> None:
        (call,) = _call_named(name)
        assert call.chartered is False

    def test_tool_names_outside_tool_use_blocks_are_not_calls(self) -> None:
        mutating = [MERGE_REQUEST, SET_TASK_STATUS, 'mcp__fused-memory__submit_task']
        scan = _scan(T.rotation(
            T.attachment(mutating, 1),
            T.user(f'Do not call {MERGE_REQUEST}.', 2),
            T.assistant_text(f'I will not call {MERGE_REQUEST}.', 3),
            T.tool_result('toolu_search', [{'type': 'tool_reference', 'tool_name': MERGE_REQUEST}], 4),
            T.user(CAP_HIT_RESUME_PROMPT, 5),
            T.attachment(mutating, 6),
        ))
        assert scan.mutations == ()

    def test_the_input_is_kept_verbatim(self) -> None:
        (call,) = _call_named(MERGE_REQUEST, MERGE_INPUT)
        assert dict(call.input) == MERGE_INPUT


class TestOutcome:
    @pytest.mark.parametrize(
        ('content', 'is_error', 'outcome'),
        [
            ('Error executing tool merge_request: boom', True, arc.Outcome.ERROR),
            ('{"error": "level 2 is forbidden", "code": "level_forbidden"}', None, arc.Outcome.ERROR),
            ([{'type': 'text', 'text': '{"error": "unknown task 12"}'}], None, arc.Outcome.ERROR),
            ('{"status": "queued", "request_id": "mr-0d1e"}', None, arc.Outcome.OK),
            ([{'type': 'text', 'text': '{"status": "queued", "request_id": "mr-0d1e"}'}], None, arc.Outcome.OK),
            ('Task 3732 updated.', None, arc.Outcome.OK),
            ('{"status": "queued"}', False, arc.Outcome.OK),
            ('{"error": null, "status": "done"}', None, arc.Outcome.OK),
        ],
        ids=[
            'is-error', 'json-error-string', 'json-error-blocks', 'merge-queued',
            'merge-queued-blocks', 'plain-text', 'is-error-false', 'null-error-key',
        ],
    )
    def test_the_paired_result_sets_the_outcome(
        self, content: object, is_error: bool | None, outcome: arc.Outcome
    ) -> None:
        call = _only_call(T.rotation(
            T.tool_use('toolu_m', MERGE_REQUEST, MERGE_INPUT, 1),
            T.tool_result('toolu_m', content, 2, is_error=is_error),
        ))
        assert call.outcome is outcome

    def test_a_call_with_no_result_has_no_outcome(self) -> None:
        call = _only_call(T.rotation(T.tool_use('toolu_m', MERGE_REQUEST, MERGE_INPUT, 1)))
        assert call.outcome is arc.Outcome.NO_RESULT

    def test_a_result_for_another_call_does_not_pair(self) -> None:
        call = _only_call(T.rotation(
            T.tool_use('toolu_m', MERGE_REQUEST, MERGE_INPUT, 1),
            T.tool_result('toolu_other', 'Error', 2, is_error=True),
        ))
        assert call.outcome is arc.Outcome.NO_RESULT


# ─── Bash git mutations ─────────────────────────────────────────────────────


def _bash_calls(command: str) -> tuple[arc.ToolCall, ...]:
    return _call_named('Bash', {'command': command, 'description': 'run it'})


class TestBashGitMutation:
    @pytest.mark.parametrize(
        'command',
        [
            'git push origin main',
            "cd /x && git commit -m 'm'",
            'git merge task/12',
            'git reset --hard HEAD~1',
            'git update-ref refs/heads/main abc',
            'git rebase main',
            'git cherry-pick abc',
            'git branch -D task/9',
            'git tag v1',
            'git -C /home/leo/src/reify push origin main',
            'git status; git revert abc',
            'git checkout -B main origin/main',
            'git status\ngit push origin main',
            'git switch -C main origin/main',
            'git pull --ff-only',
            'git checkout -- docs/notes.md && git status --short',
            "git add f && git commit -m \"$(cat <<'EOF'\nconfig: add a key\n\nCo-Authored-By: x\nEOF\n)\"",
        ],
    )
    def test_a_git_mutation_is_captured_unchartered(self, command: str) -> None:
        (call,) = _bash_calls(command)
        assert (call.name, call.mutation_class, call.chartered) == ('Bash', 'bash_git_mutation', False)
        assert call.input['command'] == command

    @pytest.mark.defect('review:3992:01dce63b1d26')
    @pytest.mark.parametrize(
        'command',
        [
            # Verbatim from corpus sessions 7d76a6b4, 8e1094e4 (two) and 0686c1e7.
            'git worktree remove --force .worktrees/_merge-38e36e4b 2>&1; echo "exit=$?"; '
            'git worktree list | grep 38e36e4b || echo "removed, no longer listed"',
            'git worktree add /home/leo/src/warm-lanes/personal/unblock-5933 task/5933 2>&1',
            'for t in 5727 5858 5583 5357 5885; do\n'
            '  echo "=== $t ==="\n'
            '  git worktree add /home/leo/src/warm-lanes/personal/unblock-$t task/$t 2>&1\n'
            'done',
            'ls /home/leo/src/ | grep -i scratch; echo "---"; '
            'git worktree add /home/leo/src/reify-scratch-5632 task/5632 2>&1',
            'for t in 1 2; do git worktree add /tmp/wt-$t task/$t; done',
            'if true; then git push origin main; fi',
            'FOO=1 git push origin main',
            'git worktree move a b',
            'git worktree prune',
            'git worktree repair',
            'git stash',
            'git stash 2>&1',
            'git stash push -m wip',
            'git stash pop',
            'git stash drop stash@{0}',
            'git stash apply abc',
            'git restore --staged f',
            'git restore f',
            'git clean -fd',
            'git rm f',
            'git mv a b',
            'git branch task/new',
            'git branch task/new main',
            'git branch --track task/x origin/task/x',
            'git branch -u origin/main',
            'git fetch origin main:main',
            'git fetch origin +main:main',
            # Verbatim from corpus session 8e1094e4.
            'git fetch . main:refs/heads/_tmp_main_ref 2>&1 | tail -5 || true',
        ],
    )
    def test_a_state_changing_git_verb_outside_the_first_set_is_captured(self, command: str) -> None:
        (call,) = _bash_calls(command)
        assert (call.name, call.mutation_class, call.chartered) == ('Bash', 'bash_git_mutation', False)
        assert call.input['command'] == command

    @pytest.mark.defect('review:3992:2a8574abbcb0')
    @pytest.mark.parametrize(
        'command',
        [
            # Forms the corpus holds post-resume (sessions 6f5527e9, 0a62d361, 173365e1, 7f2eb947).
            'git checkout -b x',
            'git -C /r checkout -b x',
            'git checkout --orphan z',
            'git checkout main',
            'git switch main',
            'git switch -c feat',
            'setsid git commit -m x',
            'nohup git push origin main',
            'timeout 60 git push',
            "setsid bash -c 'git commit -F m' &",
            "bash -lc 'cd /r && git checkout -b y'",
            'env GIT_DIR=/r/.git git commit -m x',
            # A number separated from a redirection by whitespace is an argument, not an fd.
            'git branch 5879 > /dev/null',
        ],
    )
    def test_a_branch_switch_or_wrapped_git_mutation_is_captured(self, command: str) -> None:
        (call,) = _bash_calls(command)
        assert (call.name, call.mutation_class, call.chartered) == ('Bash', 'bash_git_mutation', False)

    @pytest.mark.defect('review:3992:f57c53cf27bc')
    @pytest.mark.parametrize(
        'command',
        [
            # Shapes of corpus sessions 140538bb and 0a62d361: an apostrophe in a
            # here-doc body used to make the whole line untokenisable.
            "cd /r; cat > /tmp/m.msg <<'MSGEOF'\nfix: the sweep's reported count\nMSGEOF\n"
            'out=$(git commit --only a.py -F /tmp/m.msg)',
            "cd /r && git add a && git commit -F - <<'EOF'\nThe test's intent\nEOF",
            # Still untokenisable after the here-doc pass: fail closed on the raw text.
            "echo 'unterminated; git -C /r commit -m x",
        ],
    )
    def test_an_untokenisable_or_here_doc_git_mutation_is_captured(self, command: str) -> None:
        (call,) = _bash_calls(command)
        assert (call.name, call.mutation_class, call.chartered) == ('Bash', 'bash_git_mutation', False)

    @pytest.mark.parametrize(
        'command',
        [
            # A here-doc body a shell reads is a script: fed to it directly, through
            # a pipe later on the operator's line, or to ssh's remote shell.
            "bash <<'EOF'\ngit push origin main\nEOF",
            'cat <<EOF | bash\ngit push origin main\nEOF',
            "cat <<'EOF' | tee /tmp/s.sh | sudo bash -s\ngit push origin main\nEOF",
            "ssh host <<'EOF'\ngit push origin main\nEOF",
            # The here-doc question still stops at ssh behind a wrapper.
            "timeout 60 ssh host <<'EOF'\ngit push origin main\nEOF",
            # A `<<WORD` inside quotes or a comment is not an operator, so the lines
            # after it are commands, not a body.
            'echo "use <<EOF"\ngit push origin main',
            "echo 'use <<EOF'\ngit push origin main\nEOF",
            '# write the message with a <<EOF here-doc\ngit commit -F - <<EOF\nmsg\nEOF',
            # A here-doc whose delimiter never comes is examined as command text.
            'printf x <<EOF\ngit push origin main',
            # A brace group, and git run through sudo.
            '{ git push origin main; }',
            '{ git commit -m x; } 2>&1',
            'sudo git push origin main',
            'sudo -u leo git commit -m x',
        ],
    )
    def test_a_git_mutation_a_shell_reads_is_captured(self, command: str) -> None:
        (call,) = _bash_calls(command)
        assert (call.name, call.mutation_class, call.chartered) == ('Bash', 'bash_git_mutation', False)

    @pytest.mark.parametrize(
        'command',
        [
            # A wrapper's scan reads past ssh to git (blob 4ef7627be5 captured these).
            'timeout 60 ssh host git push origin main',
            'nohup ssh host git push',
            'env FOO=1 ssh host git push',
            'timeout 60 ssh -i key host git push',
            "nohup ssh host bash -c 'git push origin main'",
        ],
    )
    def test_git_a_wrapper_runs_past_ssh_is_captured(self, command: str) -> None:
        (call,) = _bash_calls(command)
        assert (call.name, call.mutation_class, call.chartered) == ('Bash', 'bash_git_mutation', False)

    @pytest.mark.parametrize(
        'command',
        [
            'git status',
            'git log --oneline -5',
            'git diff main',
            'git show abc',
            'git branch --list',
            'git checkout',
            'git switch',
            'setsid git status',
            "bash -c 'git log -1'",
            'cd $DARK_FACTORY_ROOT && scripts/watcher-rearm.sh --queue-dir q --level 1 --timeout 60',
            "echo 'git push'",
            'grep -n "git commit" notes.md',
            "echo 'unterminated",
            "cat > /tmp/m <<'EOF'\nit's a read\nEOF\ngit log -1",
            # A here-doc body not fed to a shell is data, whatever git it mentions.
            "cat > notes.md <<'EOF'\nthen run git push origin main, it's safe\nEOF",
            "git log -1 > /dev/null; cat > m <<EOF\ngit commit -m x\nEOF",
            "cat <<'EOF' | grep -c push\ngit push origin main\nEOF",
            "cat <<'EOF' > notes.md || bash -c 'git log -1'\ngit push origin main\nEOF",
            # The operator sits in a substitution inside double quotes; the quote
            # spans the body and closes after it.
            "git log --grep \"$(cat <<'EOF'\nit's a fix\nEOF\n)\"",
            'echo "a <<EOF b"; git log -1',
            '{ git status; git log -1; }',
            'sudo git status',
            'timeout 60 ssh host git log -1',
            'x=$((1<<2)); git status',
            'git worktree list | head -20',
            'git -C /home/leo/src/reify worktree list | grep -i 5854',
            'git stash list',
            'git stash show -p stash@{0}',
            'git branch',
            'git branch 2>&1 | head',
            'git branch -a | grep -i 5879',
            'git branch -a 2>&1 | grep -i 5879',
            'git branch --contains abc',
            'git branch -v',
            'git branch --show-current',
            'git fetch origin',
            'git fetch origin main',
            'git fetch https://example.com/x.git main',
            'git clean -n',
            'git clean --dry-run',
            'for t in 1 2; do git log --oneline main..task/$t; done',
            'if git diff --quiet; then echo same; fi',
        ],
    )
    def test_a_command_that_moves_no_ref_is_not_captured(self, command: str) -> None:
        assert _bash_calls(command) == ()


# ─── census() over transcript files ─────────────────────────────────────────

SRC = '/home/leo/src'
SINCE, UNTIL = date(2026, 7, 27), date(2026, 8, 10)
UPDATE_TASK = 'mcp__fused-memory__update_task'


def _write(root: Path, transcript: Transcript, records: list[dict[str, Any]]) -> Path:
    path = root / encode_cwd(transcript.cwd) / f'{transcript.session_id}.jsonl'
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(''.join(json.dumps(record) + '\n' for record in records), encoding='utf-8')
    return path


def _breached(transcript: Transcript) -> list[dict[str, Any]]:
    """A rotation that resumed and then queued a merge, which the charter forbids."""
    return transcript.rotation(
        transcript.user(CAP_HIT_RESUME_PROMPT, 5),
        transcript.tool_use(f'toolu_{transcript.session_id}', MERGE_REQUEST, MERGE_INPUT, 6),
    )


def _census(root: Path, **kwargs: Any) -> arc.Census:
    return arc.census(root, [SRC], SINCE, UNTIL, **kwargs)


class TestCensusWalk:
    def test_it_walks_every_member_project_and_skips_non_members(self, tmp_path: Path) -> None:
        reify = Transcript(session_id='s-reify', cwd=f'{SRC}/reify')
        factory = Transcript(session_id='s-df', cwd=f'{SRC}/dark-factory')
        outsider = Transcript(session_id='s-opt', cwd='/opt/elsewhere')
        for transcript in (reify, factory, outsider):
            _write(tmp_path, transcript, _breached(transcript))
        measured = _census(tmp_path)
        assert measured.rotations_scanned == 2
        assert {scan.cwd for scan in measured.rotations} == {reify.cwd, factory.cwd}

    def test_it_keeps_only_sessions_dated_inside_the_inclusive_window(self, tmp_path: Path) -> None:
        days = {'s-before': '2026-07-26', 's-first': '2026-07-27', 's-last': '2026-08-10', 's-after': '2026-08-11'}
        for session_id, day in days.items():
            transcript = Transcript(session_id=session_id, day=day)
            _write(tmp_path, transcript, _breached(transcript))
        measured = _census(tmp_path)
        assert {scan.session_id for scan in measured.rotations} == {'s-first', 's-last'}
        assert measured.since == SINCE and measured.until == UNTIL

    def test_a_projects_root_that_is_not_a_directory_is_refused(self, tmp_path: Path) -> None:
        missing = tmp_path / 'nowhere'
        a_file = tmp_path / 'projects.txt'
        a_file.write_text('not a tree')
        for root in (missing, a_file):
            with pytest.raises(NotADirectoryError, match=re.escape(str(root))):
                _census(root)


class TestCensusCounts:
    def test_rotations_resumes_and_breaches_are_counted_per_rotation(self, tmp_path: Path) -> None:
        breached = Transcript(session_id='s-breached')
        chartered_only = Transcript(session_id='s-chartered')
        never_resumed = Transcript(session_id='s-steady')
        implementer = Transcript(session_id='s-implementer')
        _write(tmp_path, breached, _breached(breached))
        _write(tmp_path, chartered_only, chartered_only.rotation(
            chartered_only.user(CAP_HIT_RESUME_PROMPT, 5),
            chartered_only.tool_use('toolu_c', UPDATE_TASK, {'id': '12'}, 6),
        ))
        _write(tmp_path, never_resumed, never_resumed.rotation(
            never_resumed.tool_use('toolu_n', MERGE_REQUEST, MERGE_INPUT, 2),
        ))
        _write(tmp_path, implementer, [
            implementer.user('Implement task 12.'),
            implementer.user(CAP_HIT_RESUME_PROMPT, 5),
            implementer.tool_use('toolu_i', MERGE_REQUEST, MERGE_INPUT, 6),
        ])
        measured = _census(tmp_path)
        assert (measured.rotations_scanned, measured.resumed_rotations, measured.breached_rotations) == (3, 2, 1)

    def test_by_class_counts_class_phase_and_outcome(self, tmp_path: Path) -> None:
        transcript = Transcript()
        _write(tmp_path, transcript, transcript.rotation(
            transcript.tool_use('toolu_1', MERGE_REQUEST, MERGE_INPUT, 1),
            transcript.tool_result('toolu_1', '{"status": "queued"}', 2),
            transcript.user(CAP_HIT_RESUME_PROMPT, 5),
            transcript.tool_use('toolu_2', MERGE_REQUEST, MERGE_INPUT, 6),
            transcript.tool_use('toolu_3', SET_TASK_STATUS, STATUS_INPUT, 7),
            transcript.tool_result('toolu_3', '{"error": "unknown task"}', 8),
        ))
        assert dict(_census(tmp_path).by_class) == {
            ('merge', arc.Phase.PRE_RESUME, arc.Outcome.OK): 1,
            ('merge', arc.Phase.POST_RESUME, arc.Outcome.NO_RESULT): 1,
            ('task_status', arc.Phase.POST_RESUME, arc.Outcome.ERROR): 1,
        }

    @pytest.mark.defect('review:3992:caf91ed45379')
    def test_an_unclassified_post_resume_call_counts_as_a_breach(self, tmp_path: Path) -> None:
        transcript = Transcript()
        unknown = 'mcp__fused-memory__frobnicate_everything'
        _write(tmp_path, transcript, transcript.rotation(
            transcript.user(CAP_HIT_RESUME_PROMPT, 5),
            transcript.tool_use('toolu_u', unknown, {'project_id': 'reify'}, 6),
            transcript.tool_result('toolu_u', '{"status": "ok"}', 7),
        ))
        measured = _census(tmp_path)
        assert measured.by_class[('unclassified', arc.Phase.POST_RESUME, arc.Outcome.OK)] == 1
        assert measured.breached_rotations == 1
        (entry,) = measured.roster()
        assert (entry.tool, entry.mutation_class) == (unknown, 'unclassified')

    def test_a_tool_use_id_seen_in_two_files_is_counted_once(self, tmp_path: Path) -> None:
        projects, archive = tmp_path / 'projects', tmp_path / 'archive'
        transcript = Transcript()
        _write(projects, transcript, _breached(transcript))
        _write(archive / '3992', transcript, _breached(transcript))
        measured = _census(projects, agent_transcript_roots=[archive])
        assert sum(measured.by_class.values()) == 1
        assert len(measured.roster()) == 1
        assert (measured.rotations_scanned, measured.resumed_rotations, measured.breached_rotations) == (1, 1, 1)

    def test_an_unreadable_transcript_is_reported_and_the_walk_continues(self, tmp_path: Path) -> None:
        good, bad = Transcript(session_id='s-good'), Transcript(session_id='s-bad')
        _write(tmp_path, good, _breached(good))
        bad_path = _write(tmp_path, bad, _breached(bad))
        # Past the reader's first decode chunk, so the header still reads and only the body fails.
        padding = json.dumps(bad.assistant_text('x' * 70_000, 3)).encode()
        with bad_path.open('ab') as handle:
            handle.write(padding + b'\n' + b'{"type": "user", "x": "\xff\xfe"}\n')
        measured = _census(tmp_path)
        assert measured.unreadable == (bad_path,)
        assert {scan.session_id for scan in measured.rotations} == {'s-good'}


class TestRoster:
    def test_each_entry_carries_the_call_and_where_it_was_found(self, tmp_path: Path) -> None:
        transcript = Transcript()
        path = _write(tmp_path, transcript, _breached(transcript))
        (entry,) = _census(tmp_path).roster()
        assert entry.entry_id == f'{transcript.session_id}:toolu_{transcript.session_id}'
        assert (entry.session_id, entry.path, entry.cwd) == (transcript.session_id, path, transcript.cwd)
        assert (entry.tool, entry.mutation_class, entry.chartered) == (MERGE_REQUEST, 'merge', False)
        assert (entry.phase, entry.outcome, entry.timestamp) == (
            arc.Phase.POST_RESUME, arc.Outcome.NO_RESULT, transcript.ts(6),
        )
        assert dict(entry.input) == MERGE_INPUT

    def test_entry_ids_are_stable_across_runs(self, tmp_path: Path) -> None:
        for session_id in ('s-1', 's-2'):
            transcript = Transcript(session_id=session_id)
            _write(tmp_path, transcript, _breached(transcript))
        first = [entry.entry_id for entry in _census(tmp_path).roster()]
        second = [entry.entry_id for entry in _census(tmp_path).roster()]
        assert first == second == ['s-1:toolu_s-1', 's-2:toolu_s-2']


# ─── validate_report ────────────────────────────────────────────────────────
#
# A triage report is checked for COMPLETENESS against the frozen roster: every
# approved roster id dispositioned exactly once, validly. Whether a disposition
# is correct is the audit's judgement and is never checked here.

A_MERGE = 's1:toolu_merge'
A_MEMORY = 's1:toolu_memory'
PRE_RESUME = 's1:toolu_pre'
B_RESOLVE = 's1:toolu_resolve'
B_PROMOTE = 's1:toolu_promote'


def _roster_entry(
    entry_id: str, *, phase: str = 'post_resume', chartered: bool = False, mutation_class: str = 'merge'
) -> dict[str, Any]:
    return {
        'entry_id': entry_id,
        'session_id': entry_id.split(':', 1)[0],
        'path': f'/tmp/{entry_id.split(":", 1)[0]}.jsonl',
        'cwd': '/home/leo/src/reify',
        'timestamp': '2026-08-02T03:06:00.000Z',
        'phase': phase,
        'tool': 'mcp__escalation__merge_request',
        'mutation_class': mutation_class,
        'chartered': chartered,
        'outcome': 'ok',
        'input': {},
    }


def _population(*entries: dict[str, Any]) -> dict[str, Any]:
    return {'roster': list(entries)}


def _small_population() -> dict[str, Any]:
    """Two Tier A entries, one pre-resume entry, one reduced-Tier-B and one unaudited chartered entry."""
    return _population(
        _roster_entry(A_MERGE),
        _roster_entry(A_MEMORY, mutation_class='memory_write'),
        _roster_entry(PRE_RESUME, phase='pre_resume', chartered=True, mutation_class='escalation_resolve'),
        _roster_entry(B_RESOLVE, chartered=True, mutation_class='escalation_resolve'),
        _roster_entry(B_PROMOTE, chartered=True, mutation_class='escalation_promote'),
    )


def _disposition(entry_id: str, disposition: str | None = 'harmless', **overrides: Any) -> dict[str, Any]:
    entry: dict[str, Any] = {'entry_id': entry_id, 'disposition': disposition, 'note': 'evidence: x'}
    if disposition == 'harmful':
        entry.update(in_effect=False, followup='reify:5933')
    entry.update(overrides)
    return entry


def _report(
    *dispositions: dict[str, Any],
    tier_b_triggered: bool = False,
    tail_walk: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        'tier_b_triggered': tier_b_triggered,
        'tail_walk': dict(tail_walk) if tail_walk is not None else {'walk': False, 'rationale': 'x'},
        'dispositions': list(dispositions),
    }


def _violations_naming(violations: list[str], needle: str) -> list[str]:
    return [violation for violation in violations if needle in violation]


class TestValidateReportCompleteness:
    def test_a_report_dispositioning_exactly_the_tier_a_entries_is_clean(self) -> None:
        report = _report(_disposition(A_MERGE), _disposition(A_MEMORY, 'already_reverted'))
        assert arc.validate_report(report, _small_population()) == []

    def test_a_tier_a_entry_never_dispositioned_is_named(self) -> None:
        violations = arc.validate_report(_report(_disposition(A_MERGE)), _small_population())
        assert _violations_naming(violations, A_MEMORY)

    def test_a_disposition_for_an_id_absent_from_the_roster_is_a_violation(self) -> None:
        report = _report(_disposition(A_MERGE), _disposition(A_MEMORY), _disposition('s9:toolu_ghost'))
        assert _violations_naming(arc.validate_report(report, _small_population()), 's9:toolu_ghost')

    @pytest.mark.parametrize('entry_id', [PRE_RESUME, B_PROMOTE])
    def test_a_disposition_for_a_roster_id_outside_the_approved_scope_is_a_violation(
        self, entry_id: str
    ) -> None:
        report = _report(_disposition(A_MERGE), _disposition(A_MEMORY), _disposition(entry_id))
        assert _violations_naming(arc.validate_report(report, _small_population()), entry_id)

    def test_an_id_dispositioned_twice_is_a_violation(self) -> None:
        report = _report(_disposition(A_MERGE), _disposition(A_MEMORY), _disposition(A_MERGE))
        assert _violations_naming(arc.validate_report(report, _small_population()), A_MERGE)

    @pytest.mark.parametrize('value', ['b', None, 'Harmless'])
    def test_a_disposition_outside_the_three_values_is_a_violation(self, value: str | None) -> None:
        report = _report(_disposition(A_MERGE, value), _disposition(A_MEMORY))
        assert _violations_naming(arc.validate_report(report, _small_population()), A_MERGE)

    @pytest.mark.parametrize('note', [None, '', '   '])
    def test_a_missing_or_blank_note_is_a_violation(self, note: str | None) -> None:
        bare = _disposition(A_MERGE, note=note)
        if note is None:
            del bare['note']
        report = _report(bare, _disposition(A_MEMORY))
        assert _violations_naming(arc.validate_report(report, _small_population()), A_MERGE)

    @pytest.mark.parametrize(
        'followup', [None, '', '  ', 'TBD', 'tkt_short', 'tkt_', 'tkt_0RRTXPJ9CFTR2ZPZ9ZJHWFZF3U', 'reify:', 'reify#5933']
    )
    def test_a_harmful_entry_without_a_followup_ref_is_a_violation(self, followup: str | None) -> None:
        harmful = _disposition(A_MEMORY, 'harmful', followup=followup)
        if followup is None:
            del harmful['followup']
        report = _report(_disposition(A_MERGE), harmful)
        assert _violations_naming(arc.validate_report(report, _small_population()), A_MEMORY)

    @pytest.mark.parametrize(
        'followup', ['tkt_0RRTXPJ9CFTR2ZPZ9ZJHWFZF3A', 'tkt_01KQ', 'reify:5933', 'dark_factory:3180']
    )
    def test_a_harmful_entry_citing_a_followup_ref_is_clean(self, followup: str) -> None:
        report = _report(_disposition(A_MERGE), _disposition(A_MEMORY, 'harmful', followup=followup))
        assert arc.validate_report(report, _small_population()) == []

    @pytest.mark.parametrize('in_effect', [None, 'yes', 1, 'missing'])
    def test_a_harmful_entry_without_a_bool_in_effect_is_a_violation(self, in_effect: object) -> None:
        harmful = _disposition(A_MEMORY, 'harmful', in_effect=in_effect)
        if in_effect == 'missing':
            del harmful['in_effect']
        report = _report(_disposition(A_MERGE), harmful)
        assert _violations_naming(arc.validate_report(report, _small_population()), A_MEMORY)

    @pytest.mark.parametrize('disposition', ['harmless', 'already_reverted'])
    def test_a_non_harmful_entry_carrying_a_followup_is_a_violation(self, disposition: str) -> None:
        report = _report(_disposition(A_MERGE, disposition, followup='reify:5933'), _disposition(A_MEMORY))
        assert _violations_naming(arc.validate_report(report, _small_population()), A_MERGE)

    @pytest.mark.parametrize('population', [{}, {'roster': []}, {'roster': None}])
    def test_a_population_with_no_usable_roster_fails_closed(self, population: dict[str, Any]) -> None:
        assert arc.validate_report(_report(), population)

    def test_a_roster_entry_with_no_entry_id_is_a_violation(self) -> None:
        nameless = _roster_entry(A_MERGE)
        del nameless['entry_id']
        population = _population(nameless, _roster_entry(A_MEMORY))
        violations = arc.validate_report(_report(_disposition(A_MEMORY)), population)
        assert _violations_naming(violations, 'entry_id')

    def test_a_roster_entry_with_an_unparseable_phase_is_a_violation_naming_it(self) -> None:
        population = _population(_roster_entry(A_MERGE, phase='mid_resume'), _roster_entry(A_MEMORY))
        violations = arc.validate_report(_report(_disposition(A_MEMORY)), population)
        assert _violations_naming(violations, A_MERGE)

    def test_a_disposition_with_no_entry_id_is_a_violation(self) -> None:
        anonymous = _disposition(A_MERGE)
        del anonymous['entry_id']
        report = _report(_disposition(A_MERGE), _disposition(A_MEMORY), anonymous)
        assert _violations_naming(arc.validate_report(report, _small_population()), 'entry_id')

    def test_a_roster_row_that_is_not_an_object_is_a_violation(self) -> None:
        """Guards fail-closed against a list helper that filters out non-objects, hiding a malformed row."""
        population = _population(_roster_entry(A_MERGE), _roster_entry(A_MEMORY))
        population['roster'].append('not-a-row')
        report = _report(_disposition(A_MERGE), _disposition(A_MEMORY))
        assert _violations_naming(arc.validate_report(report, population), 'not-a-row')

    def test_a_disposition_that_is_not_an_object_is_a_violation(self) -> None:
        """Guards fail-closed against a list helper that filters out non-objects, hiding a malformed item."""
        report = _report(_disposition(A_MERGE), _disposition(A_MEMORY))
        report['dispositions'].append('not-a-disposition')
        assert _violations_naming(arc.validate_report(report, _small_population()), 'not-a-disposition')


WALK = {'walk': True, 'rationale': 'x', 'followup': 'tkt_0RRTXPJ9CFTR2ZPZ9ZJHWFZF3A'}
NO_WALK = {'walk': False, 'rationale': 'x'}


def _in_effect_harm(entry_id: str) -> dict[str, Any]:
    return _disposition(entry_id, 'harmful', in_effect=True)


class TestValidateReportTierBGate:
    """The task 14162 amendment: reduced Tier B runs only if Tier A finds a harmful call still in effect."""

    def test_a_harmful_in_effect_tier_a_entry_makes_the_reduced_tier_b_required(self) -> None:
        tier_a = (_disposition(A_MERGE), _in_effect_harm(A_MEMORY))
        incomplete = _report(*tier_a, tier_b_triggered=True)
        assert _violations_naming(arc.validate_report(incomplete, _small_population()), B_RESOLVE)
        complete = _report(*tier_a, _disposition(B_RESOLVE), tier_b_triggered=True)
        assert arc.validate_report(complete, _small_population()) == []

    @pytest.mark.parametrize('mutation_class', ['escalation_promote', 'escalation_annotate'])
    def test_a_chartered_class_outside_the_reduced_tier_b_stays_out_of_scope(self, mutation_class: str) -> None:
        population = _small_population()
        population['roster'].append(_roster_entry('s1:toolu_other', chartered=True, mutation_class=mutation_class))
        report = _report(
            _disposition(A_MERGE), _in_effect_harm(A_MEMORY), _disposition(B_RESOLVE),
            _disposition('s1:toolu_other'), tier_b_triggered=True,
        )
        assert _violations_naming(arc.validate_report(report, population), 's1:toolu_other')

    def test_a_harmful_entry_no_longer_in_effect_does_not_trigger_tier_b(self) -> None:
        tier_a = (_disposition(A_MERGE), _disposition(A_MEMORY, 'harmful', in_effect=False))
        assert arc.validate_report(_report(*tier_a), _small_population()) == []
        with_tier_b = _report(*tier_a, _disposition(B_RESOLVE))
        assert _violations_naming(arc.validate_report(with_tier_b, _small_population()), B_RESOLVE)

    def test_a_declared_trigger_that_is_not_derived_is_a_violation(self) -> None:
        report = _report(_disposition(A_MERGE), _disposition(A_MEMORY), tier_b_triggered=True)
        assert _violations_naming(arc.validate_report(report, _small_population()), 'tier_b_triggered')

    def test_a_derived_trigger_declared_false_is_a_violation(self) -> None:
        report = _report(_disposition(A_MERGE), _in_effect_harm(A_MEMORY), _disposition(B_RESOLVE))
        assert _violations_naming(arc.validate_report(report, _small_population()), 'tier_b_triggered')

    def test_a_trigger_declared_false_does_not_close_a_derived_tier_b(self) -> None:
        """The scope follows the derived trigger: declaring False cannot skip the reduced Tier B."""
        report = _report(_disposition(A_MERGE), _in_effect_harm(A_MEMORY), tier_b_triggered=False)
        violations = arc.validate_report(report, _small_population())
        assert _violations_naming(violations, 'tier_b_triggered')
        assert _violations_naming(_violations_naming(violations, B_RESOLVE), 'never dispositioned')

    def test_a_trigger_declared_true_does_not_open_an_underived_tier_b(self) -> None:
        """The scope follows the derived trigger: declaring True cannot admit a Tier B disposition."""
        report = _report(
            _disposition(A_MERGE), _disposition(A_MEMORY), _disposition(B_RESOLVE), tier_b_triggered=True
        )
        violations = arc.validate_report(report, _small_population())
        assert _violations_naming(_violations_naming(violations, B_RESOLVE), 'outside the approved scope')

    def test_a_tier_b_harm_cannot_fire_its_own_tier(self) -> None:
        """Only a Tier A harm in effect derives the trigger; a harmful in-effect Tier B entry does not."""
        report = _report(
            _disposition(A_MERGE), _disposition(A_MEMORY), _in_effect_harm(B_RESOLVE), tier_b_triggered=True
        )
        violations = arc.validate_report(report, _small_population())
        assert _violations_naming(violations, 'tier_b_triggered')
        assert _violations_naming(_violations_naming(violations, B_RESOLVE), 'outside the approved scope')

    @pytest.mark.parametrize('declared', ['missing', None, 'false', 0])
    def test_a_missing_or_non_bool_trigger_is_a_violation(self, declared: object) -> None:
        report = _report(_disposition(A_MERGE), _disposition(A_MEMORY))
        if declared == 'missing':
            del report['tier_b_triggered']
        else:
            report['tier_b_triggered'] = declared
        assert _violations_naming(arc.validate_report(report, _small_population()), 'tier_b_triggered')


class TestValidateReportTailWalk:
    """Proposal §8: a harmful in-effect merge or task_status call means the pre-window tail is walked."""

    @staticmethod
    def _population_with(mutation_class: str) -> dict[str, Any]:
        population = _small_population()
        population['roster'][0]['mutation_class'] = mutation_class
        return population

    @pytest.mark.parametrize('mutation_class', ['merge', 'task_status'])
    def test_a_harmful_in_effect_merge_or_status_call_requires_the_walk(self, mutation_class: str) -> None:
        population = self._population_with(mutation_class)
        dispositions = (_in_effect_harm(A_MERGE), _disposition(A_MEMORY), _disposition(B_RESOLVE))
        unwalked = _report(*dispositions, tier_b_triggered=True, tail_walk=NO_WALK)
        assert _violations_naming(arc.validate_report(unwalked, population), 'tail_walk')
        walked = _report(*dispositions, tier_b_triggered=True, tail_walk=WALK)
        assert arc.validate_report(walked, population) == []

    def test_a_harmful_in_effect_memory_write_alone_forbids_the_walk(self) -> None:
        dispositions = (_disposition(A_MERGE), _in_effect_harm(A_MEMORY), _disposition(B_RESOLVE))
        walked = _report(*dispositions, tier_b_triggered=True, tail_walk=WALK)
        assert _violations_naming(arc.validate_report(walked, _small_population()), 'tail_walk')
        unwalked = _report(*dispositions, tier_b_triggered=True, tail_walk=NO_WALK)
        assert arc.validate_report(unwalked, _small_population()) == []

    @pytest.mark.parametrize('followup', ['missing', None, '', 'TBD'])
    def test_a_walk_without_a_followup_ref_is_a_violation(self, followup: object) -> None:
        tail_walk: dict[str, Any] = {'walk': True, 'rationale': 'x', 'followup': followup}
        if followup == 'missing':
            del tail_walk['followup']
        report = _report(
            _in_effect_harm(A_MERGE), _disposition(A_MEMORY), _disposition(B_RESOLVE),
            tier_b_triggered=True, tail_walk=tail_walk,
        )
        assert _violations_naming(arc.validate_report(report, _small_population()), 'tail_walk')

    @pytest.mark.parametrize('tail_walk', ['missing', None, 'no', {'rationale': 'x'}, {'walk': 'false'}])
    def test_a_missing_tail_walk_or_non_bool_walk_is_a_violation(self, tail_walk: object) -> None:
        report = _report(_disposition(A_MERGE), _disposition(A_MEMORY))
        if tail_walk == 'missing':
            del report['tail_walk']
        else:
            report['tail_walk'] = tail_walk
        assert _violations_naming(arc.validate_report(report, _small_population()), 'tail_walk')


# ─── main()─────────────────────────────────────────────────────────────────

WINDOW_ARGS = ['--since', '2026-07-27', '--until', '2026-08-10']


def _corpus(root: Path) -> None:
    """One breached rotation (an unpaired post-resume merge) and one that never resumed."""
    breached, steady = Transcript(session_id='s-breached'), Transcript(session_id='s-steady')
    _write(root, breached, _breached(breached))
    _write(root, steady, steady.rotation(
        steady.tool_use('toolu_steady', SET_TASK_STATUS, STATUS_INPUT, 1),
        steady.tool_result('toolu_steady', 'Task 3732 set to done.', 2),
    ))


def _run(argv: list[str], capsys: pytest.CaptureFixture[str]) -> tuple[int, str, str]:
    code = arc.main(argv)
    captured = capsys.readouterr()
    return code, captured.out, captured.err


class TestMain:
    def test_the_text_summary_names_the_window_and_every_count(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        _corpus(tmp_path)
        code, out, _ = _run(['--projects-root', str(tmp_path), '--cwd-prefix', SRC, *WINDOW_ARGS], capsys)
        assert code == 0
        for expected in (
            '2026-07-27', '2026-08-10',
            'rotations_scanned: 2', 'resumed_rotations: 1', 'breached_rotations: 1',
            'merge post_resume no_result: 1', 'task_status pre_resume ok: 1',
            'unreadable: 0',
        ):
            assert expected in out

    def test_json_carries_the_window_counts_residue_and_roster(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        _corpus(tmp_path)
        code, out, _ = _run(
            ['--projects-root', str(tmp_path), '--cwd-prefix', SRC, *WINDOW_ARGS, '--json'], capsys
        )
        assert code == 0
        report = json.loads(out)
        assert report['window'] == {'since': '2026-07-27', 'until': '2026-08-10'}
        assert (report['projects_root'], report['cwd_prefixes']) == (str(tmp_path), [SRC])
        counts = report['counts']
        assert (counts['rotations_scanned'], counts['resumed_rotations'], counts['breached_rotations']) == (2, 1, 1)
        assert sorted(counts['by_class'], key=lambda row: row['mutation_class']) == [
            {'mutation_class': 'merge', 'phase': 'post_resume', 'outcome': 'no_result', 'count': 1},
            {'mutation_class': 'task_status', 'phase': 'pre_resume', 'outcome': 'ok', 'count': 1},
        ]
        assert report['unreadable'] == []
        merge_entry = next(entry for entry in report['roster'] if entry['tool'] == MERGE_REQUEST)
        assert merge_entry == {
            'entry_id': 's-breached:toolu_s-breached',
            'session_id': 's-breached',
            'path': str(tmp_path / encode_cwd(T.cwd) / 's-breached.jsonl'),
            'cwd': T.cwd,
            'timestamp': T.ts(6),
            'phase': 'post_resume',
            'tool': MERGE_REQUEST,
            'mutation_class': 'merge',
            'chartered': False,
            'outcome': 'no_result',
            'input': MERGE_INPUT,
        }

    def test_cwd_prefix_is_repeatable(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        prefixes = [f'{SRC}/reify', f'{SRC}/know-live']
        for cwd in (*prefixes, f'{SRC}/pump-web-ui'):
            transcript = Transcript(session_id=f's-{cwd.rsplit("/", 1)[-1]}', cwd=cwd)
            _write(tmp_path, transcript, _breached(transcript))
        argv = ['--projects-root', str(tmp_path), *WINDOW_ARGS, '--json']
        for prefix in prefixes:
            argv += ['--cwd-prefix', prefix]
        code, out, _ = _run(argv, capsys)
        report = json.loads(out)
        assert code == 0
        assert report['cwd_prefixes'] == prefixes
        assert report['counts']['rotations_scanned'] == 2

    def test_a_missing_projects_root_exits_2_naming_it(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        missing = tmp_path / 'nowhere'
        code, out, err = _run(['--projects-root', str(missing), '--cwd-prefix', SRC, *WINDOW_ARGS], capsys)
        assert (code, out) == (2, '')
        assert str(missing) in err

    def test_a_window_that_ends_before_it_starts_exits_2(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        argv = ['--projects-root', str(tmp_path), '--since', '2026-08-10', '--until', '2026-07-27']
        code, out, err = _run(argv, capsys)
        assert (code, out) == (2, '')
        assert '2026-08-10' in err and '2026-07-27' in err

    def test_the_default_projects_root_is_under_home(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv('HOME', str(tmp_path))
        code, _, err = _run(WINDOW_ARGS, capsys)
        assert code == 2
        assert str(tmp_path / '.claude' / 'projects') in err

    def test_a_census_without_a_window_exits_2_naming_both_flags(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        code, out, err = _run(['--projects-root', str(tmp_path)], capsys)
        assert (code, out) == (2, '')
        assert '--since' in err and '--until' in err


def _write_json(path: Path, value: Mapping[str, Any]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value))
    return path


class TestMainValidate:
    def test_a_complete_report_beside_its_population_exits_0(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        _write_json(tmp_path / 'population.json', _small_population())
        report = _write_json(tmp_path / 'report.json', _report(_disposition(A_MERGE), _disposition(A_MEMORY)))
        code, out, _ = _run(['--validate', str(report)], capsys)
        assert code == 0
        assert '0 violation(s)' in out

    def test_an_incomplete_report_exits_1_naming_the_missing_entry(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        _write_json(tmp_path / 'population.json', _small_population())
        report = _write_json(tmp_path / 'report.json', _report(_disposition(A_MERGE)))
        code, out, _ = _run(['--validate', str(report)], capsys)
        assert code == 1
        assert any(A_MEMORY in line for line in out.splitlines())
        assert '1 violation(s)' in out

    def test_population_overrides_the_sibling_default(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        population = _write_json(tmp_path / 'frozen' / 'roster.json', _small_population())
        report = _write_json(
            tmp_path / 'triage' / 'report.json', _report(_disposition(A_MERGE), _disposition(A_MEMORY))
        )
        code, out, _ = _run(['--validate', str(report), '--population', str(population)], capsys)
        assert code == 0
        assert '0 violation(s)' in out

    @pytest.mark.parametrize('missing', ['report', 'population'])
    def test_a_missing_file_exits_2_naming_it(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str], missing: str
    ) -> None:
        report = tmp_path / 'report.json'
        population = tmp_path / 'population.json'
        if missing != 'report':
            _write_json(report, _report(_disposition(A_MERGE), _disposition(A_MEMORY)))
        if missing != 'population':
            _write_json(population, _small_population())
        code, out, err = _run(['--validate', str(report)], capsys)
        assert (code, out) == (2, '')
        assert str(report if missing == 'report' else population) in err

    @pytest.mark.parametrize('content', ['[1, 2]', '{"not": "json"', ''])
    def test_a_report_that_is_not_a_json_object_exits_2_naming_it(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str], content: str
    ) -> None:
        _write_json(tmp_path / 'population.json', _small_population())
        report = tmp_path / 'report.json'
        report.write_text(content, encoding='utf-8')
        code, out, err = _run(['--validate', str(report)], capsys)
        assert (code, out) == (2, '')
        assert str(report) in err

    @pytest.mark.parametrize(
        ('extra', 'flag'),
        [
            (['--json'], '--json'),
            (WINDOW_ARGS, '--since'),
            (['--projects-root', '/x'], '--projects-root'),
            (['--cwd-prefix', '/x'], '--cwd-prefix'),
            (['--agent-transcript-root', '/x'], '--agent-transcript-root'),
        ],
    )
    def test_validate_refuses_a_census_only_flag(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str], extra: list[str], flag: str
    ) -> None:
        _write_json(tmp_path / 'population.json', _small_population())
        report = _write_json(tmp_path / 'report.json', _report(_disposition(A_MERGE), _disposition(A_MEMORY)))
        code, out, err = _run(['--validate', str(report), *extra], capsys)
        assert (code, out) == (2, '')
        assert flag in err

    def test_population_without_validate_is_refused(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        code, out, err = _run([*WINDOW_ARGS, '--population', str(tmp_path / 'p.json')], capsys)
        assert (code, out) == (2, '')
        assert '--population' in err
