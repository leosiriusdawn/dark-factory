"""Contract: setup-host.sh §8 wires every operator skill as a directory symlink under ~/.claude/skills.

Exercises the shipped bash section directly against a temp HOME via
``setup_host_sections`` so:
1. Every operator skill in ``skills/*/SKILL.md`` (excluding sub-agent-only roles)
   is wired into ``$HOME/.claude/skills/<name>`` and declares ``name: <name>``
   in its frontmatter.
2. Legacy ``~/.claude/commands/<name>.md`` and ``<name>-references`` symlinks
   pointing into ``skills/`` are retired, while unrelated user files and
   foreign symlinks are preserved.
3. Antigravity is pointed at ``~/.claude/skills`` by a
   ``~/.gemini/config/skills.json`` manifest, never a ``~/.gemini/config/skills``
   symlink (Antigravity cannot read files through its own config dir), and an
   operator's own manifest or foreign link is preserved.
"""
from __future__ import annotations

import json
import pathlib

import pytest
from setup_host_sections import REPO_ROOT, run_section, slice_section

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

SUBAGENT_ONLY_SKILLS = frozenset({"escalation-watcher-auto", "unblock-auto"})


def _frontmatter_name(skill_md: pathlib.Path) -> str | None:
    lines = skill_md.read_text(encoding="utf-8").splitlines()
    if not lines or lines[0] != "---":
        return None
    closing = lines.index("---", 1)
    for line in lines[1:closing]:
        key, sep, value = line.partition(":")
        if sep and key.strip() == "name":
            return value.strip().strip('"')
    return None


def _expected_operator_skills() -> set[str]:
    skills_root = REPO_ROOT / "skills"
    return {
        p.parent.name
        for p in skills_root.glob("*/SKILL.md")
        if p.parent.name not in SUBAGENT_ONLY_SKILLS
    }


def _skill_symlink_section() -> str:
    return slice_section(
        'SKILLS_DIR="$HOME/.claude/skills"',
        'info "Setting up git hooks"',
    )


def test_setup_host_wires_every_operator_skill_as_directory_symlink(tmp_path: pathlib.Path):
    fake_home = tmp_path / "home"
    fake_home.mkdir()
    unit_dir = tmp_path / "units"

    result = run_section(
        tmp_path,
        _skill_symlink_section(),
        repo_root=REPO_ROOT,
        unit_dir=unit_dir,
        env_extra={"HOME": str(fake_home)},
    )
    assert result.returncode == 0, result.stderr + result.stdout

    skills_dir = fake_home / ".claude" / "skills"
    wired = {p.name for p in skills_dir.iterdir() if p.is_symlink()}
    expected = _expected_operator_skills()
    assert wired == expected

    for name in sorted(expected):
        link = skills_dir / name
        assert link.resolve() == (REPO_ROOT / "skills" / name).resolve()
        skill_md = REPO_ROOT / "skills" / name / "SKILL.md"
        assert _frontmatter_name(skill_md) == name, (
            f"{skill_md} frontmatter `name` must match directory name {name!r}"
        )

    for excluded in SUBAGENT_ONLY_SKILLS:
        assert not (skills_dir / excluded).exists()


def test_setup_host_retires_legacy_command_symlinks_and_preserves_user_files(
    tmp_path: pathlib.Path,
):
    fake_home = tmp_path / "home"
    commands_dir = fake_home / ".claude" / "commands"
    commands_dir.mkdir(parents=True)
    unit_dir = tmp_path / "units"

    # Legacy dark-factory symlinks (both pointing to REPO_ROOT and to another checkout's skills/).
    (commands_dir / "orchestrate.md").symlink_to(REPO_ROOT / "skills" / "orchestrate" / "SKILL.md")
    (commands_dir / "orchestrate-references").symlink_to(
        REPO_ROOT / "skills" / "orchestrate" / "references"
    )
    (commands_dir / "review.md").symlink_to("/other/checkout/skills/review/SKILL.md")

    # User-owned regular file and unrelated symlink must survive untouched.
    user_file = commands_dir / "deb.md"
    user_file.write_text("# personal command\n", encoding="utf-8")
    external_target = tmp_path / "external-study.md"
    external_target.write_text("# unrelated\n", encoding="utf-8")
    unrelated_link = commands_dir / "study.md"
    unrelated_link.symlink_to(external_target)

    result = run_section(
        tmp_path,
        _skill_symlink_section(),
        repo_root=REPO_ROOT,
        unit_dir=unit_dir,
        env_extra={"HOME": str(fake_home)},
    )
    assert result.returncode == 0, result.stderr + result.stdout

    assert not (commands_dir / "orchestrate.md").exists()
    assert not (commands_dir / "orchestrate.md").is_symlink()
    assert not (commands_dir / "orchestrate-references").is_symlink()
    assert not (commands_dir / "review.md").is_symlink()

    assert user_file.read_text(encoding="utf-8") == "# personal command\n"
    assert unrelated_link.is_symlink()
    assert unrelated_link.resolve() == external_target.resolve()


def test_setup_host_declares_skills_to_antigravity_by_manifest_not_symlink(
    tmp_path: pathlib.Path,
):
    fake_home = tmp_path / "home"
    gemini_config = fake_home / ".gemini" / "config"
    gemini_config.mkdir(parents=True)
    (fake_home / ".claude" / "skills").mkdir(parents=True)
    legacy_link = gemini_config / "skills"
    legacy_link.symlink_to(fake_home / ".claude" / "skills")

    result = run_section(
        tmp_path,
        _skill_symlink_section(),
        repo_root=REPO_ROOT,
        unit_dir=tmp_path / "units",
        env_extra={"HOME": str(fake_home)},
    )
    assert result.returncode == 0, result.stderr + result.stdout

    assert not legacy_link.is_symlink()
    manifest = json.loads((gemini_config / "skills.json").read_text(encoding="utf-8"))
    assert manifest == {"entries": [{"path": "~/.claude/skills"}]}


def test_setup_host_keeps_an_operator_owned_antigravity_manifest_and_foreign_link(
    tmp_path: pathlib.Path,
):
    fake_home = tmp_path / "home"
    gemini_config = fake_home / ".gemini" / "config"
    gemini_config.mkdir(parents=True)
    own_manifest = gemini_config / "skills.json"
    own_manifest.write_text('{"entries": [{"path": "~/my-skills"}]}\n', encoding="utf-8")
    foreign_skills = tmp_path / "foreign-skills"
    foreign_skills.mkdir()
    foreign_link = gemini_config / "skills"
    foreign_link.symlink_to(foreign_skills)

    result = run_section(
        tmp_path,
        _skill_symlink_section(),
        repo_root=REPO_ROOT,
        unit_dir=tmp_path / "units",
        env_extra={"HOME": str(fake_home)},
    )
    assert result.returncode == 0, result.stderr + result.stdout

    assert own_manifest.read_text(encoding="utf-8") == '{"entries": [{"path": "~/my-skills"}]}\n'
    assert foreign_link.is_symlink()
    assert foreign_link.resolve() == foreign_skills.resolve()
