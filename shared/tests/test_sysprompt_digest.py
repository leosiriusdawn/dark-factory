"""The system-prompt digest names the exact bytes a dispatch hands the CLI."""

from __future__ import annotations

import hashlib
import os
from pathlib import Path

from shared.claude_argv import build_claude_argv
from shared.sysprompt_digest import sysprompt_sha


def test_digest_is_sha256_over_utf8():
    prompt = 'r\u00f4le charter'

    assert sysprompt_sha(prompt) == hashlib.sha256(prompt.encode('utf-8')).hexdigest()


def test_different_prompts_give_different_digests():
    assert sysprompt_sha('charter') != sysprompt_sha('charter v2')


def test_digest_names_the_bytes_written_to_the_system_prompt_file():
    prompt = 'rôle — charter ✓'
    cmd, temp_files = build_claude_argv(
        model='opus',
        max_budget_usd=1.0,
        system_prompt=prompt,
        max_turns=1,
        permission_mode='bypassPermissions',
        allowed_tools=None,
        disallowed_tools=None,
        mcp_config=None,
        output_schema=None,
        effort=None,
        resume_session_id=None,
        session_id=None,
    )
    try:
        written = Path(cmd[cmd.index('--system-prompt-file') + 1]).read_bytes()

        assert hashlib.sha256(written).hexdigest() == sysprompt_sha(prompt)
    finally:
        for path in temp_files:
            os.unlink(path)
