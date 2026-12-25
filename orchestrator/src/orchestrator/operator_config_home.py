"""The one home of this workstation's private orchestrator config directory.

Operator-owned files that never enter a tracked tree (the verify-host roster,
the eval price sheet) live in ``$XDG_CONFIG_HOME/orchestrator``, falling back to
``$HOME/.config/orchestrator``. Each file keeps its own env override.
"""

from collections.abc import Mapping
from pathlib import Path


def operator_config_dir(env: Mapping[str, str]) -> Path | None:
    """``$XDG_CONFIG_HOME/orchestrator``, else ``$HOME/.config/orchestrator``; None when neither is set."""
    config_home = env.get('XDG_CONFIG_HOME')
    if config_home:
        return Path(config_home) / 'orchestrator'
    home = env.get('HOME')
    if home:
        return Path(home) / '.config' / 'orchestrator'
    return None
