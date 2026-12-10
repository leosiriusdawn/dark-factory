"""Tests for shared.claude_md_system_prompt: CLAUDE.md carried in a role's system prompt (task 10454)."""

from __future__ import annotations

from pathlib import Path

import pytest

from shared.claude_md_system_prompt import compose_system_prompt, strip_html_comments

# The CLI's own framing sentence, copied from a recorded request. It is the
# CLI's external text, so it is spelled here rather than imported.
FRAMING = (
    'Codebase and user instructions are shown below. Be sure to adhere to these '
    'instructions. IMPORTANT: These instructions OVERRIDE any default behavior '
    'and you MUST follow them exactly as written.'
)
USER_HEADER = (
    "Contents of ~/.claude/CLAUDE.md (user's private global instructions for all projects):"
)
PROJECT_HEADER = 'Contents of CLAUDE.md (project instructions, checked into the codebase):'

ROLE_PROMPT = 'You are a TDD implementer.\nFollow the plan.'


class TestStripHtmlComments:
    def test_block_and_its_trailing_blank_lines_are_removed(self) -> None:
        assert strip_html_comments('a\n\n<!-- x\n   y -->\n\nb\n') == 'a\n\nb\n'

    def test_text_after_the_closing_marker_is_kept(self) -> None:
        assert strip_html_comments('<!-- c --> keep\nnext\n') == ' keep\nnext\n'

    def test_everything_up_to_the_last_closing_marker_is_removed(self) -> None:
        assert strip_html_comments('<!-- a --> mid <!-- b --> tail\nnext\n') == ' tail\nnext\n'

    def test_block_indented_up_to_three_spaces_is_removed(self) -> None:
        assert strip_html_comments('a\n\n   <!-- c -->\n\nb\n') == 'a\n\nb\n'

    def test_block_interrupting_a_paragraph_is_removed(self) -> None:
        assert strip_html_comments('a\n<!-- c -->\nb\n') == 'a\nb\n'

    @pytest.mark.parametrize(
        'text',
        [
            '```\n<!-- x -->\n```\n',
            '~~~~\n<!-- x -->\n~~~\n<!-- y -->\n~~~~\n',
            'pre\n\n  ```python\n<!-- x -->\n  ```\n',
        ],
        ids=['backtick-fence', 'tilde-fence-needs-a-long-enough-close', 'indented-fence'],
    )
    def test_comment_inside_a_fenced_code_block_is_unchanged(self, text: str) -> None:
        assert strip_html_comments(text) == text

    def test_comment_after_a_fence_closes_is_removed(self) -> None:
        assert strip_html_comments('```\ncode\n```\n<!-- c -->\nb\n') == '```\ncode\n```\nb\n'

    def test_inline_comment_mid_paragraph_is_unchanged(self) -> None:
        assert strip_html_comments('text <!-- c --> more\n') == 'text <!-- c --> more\n'

    @pytest.mark.parametrize('text', ['<!-- never closed\n', '<!-- never closed\nmore\n'])
    def test_unterminated_comment_is_unchanged(self, text: str) -> None:
        assert strip_html_comments(text) == text

    def test_comment_indented_as_code_is_unchanged(self) -> None:
        text = 'para\n\n    <!-- c -->\n'
        assert strip_html_comments(text) == text

    def test_crlf_and_cr_line_endings_are_normalised(self) -> None:
        assert strip_html_comments('a\r\n\r\n<!-- c -->\r\n\r\nb\r\nc\rd\n') == 'a\n\nb\nc\nd\n'


def _write(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding='utf-8')
    return path


class TestComposeSystemPrompt:
    def test_both_files_follow_the_role_prompt_user_first(self, tmp_path: Path) -> None:
        user = _write(tmp_path / 'home' / '.claude' / 'CLAUDE.md', 'user rule\n')
        project = _write(tmp_path / 'wt' / 'CLAUDE.md', 'project rule\n')

        composed = compose_system_prompt(ROLE_PROMPT, project_file=project, user_file=user)

        assert composed == '\n\n'.join(
            [ROLE_PROMPT, FRAMING, USER_HEADER, 'user rule', PROJECT_HEADER, 'project rule']
        )

    def test_bodies_are_comment_stripped_and_whitespace_stripped(self, tmp_path: Path) -> None:
        user = _write(
            tmp_path / 'home' / '.claude' / 'CLAUDE.md',
            '\n\n<!-- hidden user note -->\n\n# User\n\nuser rule   \n\n',
        )
        project = _write(
            tmp_path / 'wt' / 'CLAUDE.md',
            '# Project\n\n<!-- hidden\nproject note -->\n\nproject rule\n\n\n',
        )

        composed = compose_system_prompt(ROLE_PROMPT, project_file=project, user_file=user)

        assert 'hidden' not in composed
        assert '\n\n'.join([USER_HEADER, '# User\n\nuser rule']) in composed
        assert composed.endswith('\n\n'.join([PROJECT_HEADER, '# Project\n\nproject rule']))

    def test_absent_user_file_leaves_only_the_project_part(self, tmp_path: Path) -> None:
        project = _write(tmp_path / 'wt' / 'CLAUDE.md', 'project rule\n')

        composed = compose_system_prompt(
            ROLE_PROMPT, project_file=project, user_file=tmp_path / 'absent' / 'CLAUDE.md',
        )

        assert composed == '\n\n'.join([ROLE_PROMPT, FRAMING, PROJECT_HEADER, 'project rule'])

    def test_absent_project_file_leaves_only_the_user_part(self, tmp_path: Path) -> None:
        user = _write(tmp_path / 'home' / '.claude' / 'CLAUDE.md', 'user rule\n')

        composed = compose_system_prompt(
            ROLE_PROMPT, project_file=tmp_path / 'wt' / 'CLAUDE.md', user_file=user,
        )

        assert composed == '\n\n'.join([ROLE_PROMPT, FRAMING, USER_HEADER, 'user rule'])

    def test_both_absent_returns_the_role_prompt_unchanged(self, tmp_path: Path) -> None:
        composed = compose_system_prompt(
            ROLE_PROMPT,
            project_file=tmp_path / 'wt' / 'CLAUDE.md',
            user_file=tmp_path / 'home' / '.claude' / 'CLAUDE.md',
        )

        assert composed == ROLE_PROMPT

    def test_a_file_empty_after_stripping_counts_as_absent(self, tmp_path: Path) -> None:
        user = _write(tmp_path / 'home' / '.claude' / 'CLAUDE.md', '<!-- only a comment -->\n\n')
        project = _write(tmp_path / 'wt' / 'CLAUDE.md', 'project rule\n')

        composed = compose_system_prompt(ROLE_PROMPT, project_file=project, user_file=user)

        assert composed == '\n\n'.join([ROLE_PROMPT, FRAMING, PROJECT_HEADER, 'project rule'])

    def test_no_worktree_path_leaks_into_the_text(self, tmp_path: Path) -> None:
        user = _write(tmp_path / 'home' / '.claude' / 'CLAUDE.md', 'user rule\n')
        project = _write(tmp_path / 'wt' / 'CLAUDE.md', 'project rule\n')

        composed = compose_system_prompt(ROLE_PROMPT, project_file=project, user_file=user)

        assert str(tmp_path) not in composed
        assert str(project.parent) not in composed

    def test_an_undecodable_file_fails_loudly(self, tmp_path: Path) -> None:
        project = tmp_path / 'wt' / 'CLAUDE.md'
        project.parent.mkdir(parents=True)
        project.write_bytes(b'\xff\xfe not utf-8 \xc3\x28')

        with pytest.raises(UnicodeDecodeError):
            compose_system_prompt(
                ROLE_PROMPT, project_file=project, user_file=tmp_path / 'absent.md',
            )

    def test_an_unreadable_path_fails_loudly(self, tmp_path: Path) -> None:
        project = tmp_path / 'wt' / 'CLAUDE.md'
        project.mkdir(parents=True)

        with pytest.raises(IsADirectoryError):
            compose_system_prompt(
                ROLE_PROMPT, project_file=project, user_file=tmp_path / 'absent.md',
            )
