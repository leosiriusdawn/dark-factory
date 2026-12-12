"""The digest that names which system-prompt bytes a dispatch sent."""

from __future__ import annotations

import hashlib

SYSPROMPT_ENCODING = 'utf-8'


def sysprompt_sha(system_prompt: str) -> str:
    return hashlib.sha256(system_prompt.encode(SYSPROMPT_ENCODING)).hexdigest()
