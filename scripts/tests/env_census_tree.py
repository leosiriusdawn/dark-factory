"""Project trees under tmp_path for scripts/tests/test_verify_cache_env_census.py: a top-level config
declaring lane entries, and one module config per module, loaded through load_config.

Everything here is written below the tmp_path it is given; nothing reads the repository.
"""

from __future__ import annotations

from pathlib import Path

import yaml
from config_reload_script_fakes import git, init_repo
from orchestrator.config import PROJECT_CONFIG_FILENAME, OrchestratorConfig, load_config

#: The file whose presence under a directory declares it a module (orchestrator/config.py::_discover_module_configs).
MODULE_CONFIG_FILENAME = 'orchestrator.yaml'


def lane_entry(name: str, cwd: str = '.', *, enabled: bool = True, command: str | None = None) -> dict[str, object]:
    return {'name': name, 'command': command or "uv run pytest tests/ -m 'large or host'", 'cwd': cwd, 'enabled': enabled}


class Project:
    """A project tree at *root* declaring modules (prefix -> test_command) and lane entries, loaded through load_config."""

    def __init__(self, root: Path, modules: dict[str, str], entries: list[dict[str, object]], **settings: object) -> None:
        self.root = root
        root.mkdir(parents=True, exist_ok=True)
        for prefix, command in modules.items():
            (root / prefix).mkdir(parents=True, exist_ok=True)
            (root / prefix / MODULE_CONFIG_FILENAME).write_text(yaml.safe_dump({'test_command': command}))
        self.config_path = root / PROJECT_CONFIG_FILENAME
        self.config_path.write_text(
            yaml.safe_dump({'project_root': str(root), 'git': {'offline_lane_commands': entries}, **settings}),
        )

    def config(self) -> OrchestratorConfig:
        return load_config(self.config_path)


def main_checkout(tmp_path: Path, **settings: object) -> Project:
    """A Project that is a main checkout to shared.project_layout.main_checkout_of: it holds a .git directory,
    but no repository, so nothing reads a head from it."""
    project = Project(tmp_path / 'checkout', {'alpha': 'pytest a'}, [], **settings)
    (project.root / '.git').mkdir()
    return project


def committed_checkout(tmp_path: Path, **settings: object) -> Project:
    """A Project in a real git repository with one commit, so its head reads."""
    project = Project(init_repo(tmp_path), {'alpha': 'pytest a'}, [], **settings)
    git(project.root, 'commit', '-q', '--allow-empty', '-m', 'seed')
    return project
