"""The environment for a git child that acts on exactly the repository it is pointed at, never another.

Two routes take git elsewhere. Discovery walks up from the directory it is given, and
``GIT_CEILING_DIRECTORIES`` set to that directory's resolved parent stops the walk there.
The redirecting variables name another repository, index or config outright, so no ceiling
sees them, and a git hook exports some of them to everything it runs; they are dropped.
The redirecting set is the one ``df_pytest_isolation.py::_GIT_REDIRECT_ENV`` keeps for tests.
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Final

REDIRECTING_GIT_ENV: Final = frozenset({
    'GIT_DIR',
    'GIT_WORK_TREE',
    'GIT_INDEX_FILE',
    'GIT_COMMON_DIR',
    'GIT_OBJECT_DIRECTORY',
    'GIT_ALTERNATE_OBJECT_DIRECTORIES',
    'GIT_NAMESPACE',
    'GIT_CONFIG_GLOBAL',
    'GIT_CONFIG_SYSTEM',
    'GIT_CONFIG_COUNT',
    'GIT_CONFIG_PARAMETERS',
})

#: ``GIT_CONFIG_COUNT``'s indexed pairs, which no fixed name covers.
REDIRECTING_GIT_ENV_PREFIXES: Final = ('GIT_CONFIG_KEY_', 'GIT_CONFIG_VALUE_')


def is_redirecting_git_env(name: str) -> bool:
    return name in REDIRECTING_GIT_ENV or name.startswith(REDIRECTING_GIT_ENV_PREFIXES)


def contained_git_env(repo: Path) -> dict[str, str]:
    """``os.environ`` for a ``git -C <repo>`` child: C locale, discovery stopped at *repo*, no redirecting variable."""
    kept = {name: value for name, value in os.environ.items() if not is_redirecting_git_env(name)}
    return {**kept, 'LC_ALL': 'C', 'LANG': 'C', 'GIT_CEILING_DIRECTORIES': str(repo.resolve().parent)}
