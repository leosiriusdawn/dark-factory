"""Parity checker for the installed fused-memory systemd unit.

Verifies that the installed user unit (~/.config/systemd/user/fused-memory.service)
carries all host-invariant safety directives committed in the template
(scripts/fused-memory.service.template), and that it matches a fresh preserving
render of that template directive for directive. Alarms on drift; optionally
appends the missing required directives.

Exit codes
----------
The family's codes are defined once, in
``systemd_unit_parity.py::ParityExit``. Here, a finding is a missing required
directive, a render difference, a render that could not be made, or an
unrecognised drop-in.

An exit status alone is not enough to read this script's verdict: 2 is also
what `python3` returns for a script it cannot open and what argparse returns
for a rejected flag. So EVERY line this script emits carries the
``[fused_memory_unit_parity]`` tag, and setup-host.sh's parity gate believes a
status only when that tag is present in the captured output. The tag's ABSENCE
is therefore conclusive rather than heuristic, which only holds because every
PHYSICAL line carries it — see ``systemd_unit_parity.emit``.

Usage
-----
  # verify only
  python3 scripts/check_fused_memory_unit_parity.py

  # verify with explicit paths; --repo-root is the checkout the installed unit
  # was rendered from (pass it when running from a task worktree), --uv-path
  # the uv it was rendered with (default: `uv` on PATH)
  python3 scripts/check_fused_memory_unit_parity.py \\
      --installed ~/.config/systemd/user/fused-memory.service \\
      --template  scripts/fused-memory.service.template \\
      --repo-root ~/src/dark-factory \\
      --uv-path   ~/.local/bin/uv

  # verify and fix in place (appends missing directives, reloads systemd)
  python3 scripts/check_fused_memory_unit_parity.py --fix

Design notes
------------
- Stdlib-only plus the siblings scripts/systemd_unit_parity.py and
  scripts/render_systemd_unit.py, both stdlib-only — so this still runs under a
  plain python3 with no environment set up.
- Required directives are an explicit curated allow-list of host-INVARIANT safety
  switches: the set --fix can synthesize, because each is one exact line. Their
  Environment= part is ``systemd_unit_parity.py::ENV_POLICY``'s required
  projection.
- The whole unit file is ALSO compared with a fresh render of the template
  (``find_render_drift``). The render is a PRESERVING one, through
  render_systemd_unit.py::render_unit: __REPO_ROOT__/__UV_PATH__ are
  substituted with --repo-root/--uv-path, and this host's ENV_POLICY host-local
  values are kept from the installed unit, so host paths and extra project roots
  raise no false alarm. An Environment= line is compared as systemd reads it,
  so a re-quoted host-local line is not a difference either
  (``systemd_unit_parity.directive_difference``). Each directive the render declares and the unit file
  lacks is a ``[render-missing]`` entry, each one the other way a
  ``[render-extra]`` entry; a comparison that could not be made (no readable
  template, no uv, a renderer refusal) is ``[render-unverified]``. All three are
  findings. The comparison reads the text the run ends with, so after --fix it
  reads what --fix wrote. --fix never applies a render difference.
- --fix only APPENDS missing directives; it never removes or reorders existing lines.
  This preserves intentionally host-specific lines (e.g. extra
  DASHBOARD_KNOWN_PROJECT_ROOTS entries) that live only in the installed unit.
- All output goes through the family's one tagger, ``systemd_unit_parity.emit``
  (via ``_log``, or ``emit_block`` for the ``[override]`` block), so the report
  is uniformly tagged; the contract is pinned by
  test_main_every_emitted_line_carries_the_log_tag in
  tests/scripts/test_check_fused_memory_unit_parity.py.
- DROP-INS are consulted even when the unit file is at parity, via the shared
  ``systemd_unit_parity.find_dropins``. `systemctl --user edit` never modifies
  the unit file; it writes ``<unit>.d/override.conf`` beside it, which systemd
  merges OVER the unit at load time — so the whole-line membership comparison
  above can certify every required directive present while the configuration
  that actually runs is a different one. This closed the LAST drop-in-blind
  member of the check_*_unit_parity.py family (task-3775 lineage; defect
  writeups 4382/4388); the dashboard, orchestrator and lms checkers already
  consulted it. Reported, never removed: a drop-in can be load-bearing (task
  3750), so removal has owners with preconditions
  (scripts/remove-lms-arm-worktree-dropin.sh is the precedent) that a
  general-purpose parity checker has no business re-implementing.
- A drop-in that a ``KNOWN_DROPIN_RECOGNISERS`` entry recognises (a project's
  own pre-done hook, task 13021) is reported on a ``[known-dropin]`` line and
  is not a finding; every other drop-in is an ``[override]``.
"""

import argparse
import dataclasses
import pathlib
import re
import shutil
import subprocess
import sys
from collections.abc import Callable, Sequence
from typing import Final

# Bare module-name imports, the same mechanism the three sibling checkers use
# — do not add a path shim. It resolves in BOTH contexts this script runs in:
# under the CLI python puts the executed script's own directory (``scripts/``)
# at ``sys.path[0]``, and under pytest ``tests/scripts/conftest.py`` inserts
# ``scripts/`` explicitly (load-bearing, because pyproject sets
# ``--import-mode=importlib``, under which pytest deliberately does not perform
# that sys.path mutation itself).
from render_systemd_unit import UNITS, render_unit
from systemd_unit_parity import (
    ENV_POLICY,
    SERVICE_SECTION,
    DirectiveDifference,
    ParityExit,
    UnitFamily,
    directive_difference,
    emit,
    emit_block,
    environment_assignments,
    environment_words,
    find_dropins,
    parse_unit_directives,
)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

# Prefixed onto every line this script prints, matching
# [dashboard_unit_parity], [orchestrator_unit_parity] and [lms_unit_parity].
# setup-host.sh routes operators to a detailed report BY TAG rather than by
# position, so an untagged line in a long bring-up run has no reliable way to
# point at its own output — and the gate's "no tag, so it did not run" test
# would be answerable only by heuristic.
LOG_TAG = "fused_memory_unit_parity"

_DEFAULT_INSTALLED = pathlib.Path.home() / ".config" / "systemd" / "user" / "fused-memory.service"
_SCRIPT_DIR = pathlib.Path(__file__).resolve().parent
_DEFAULT_TEMPLATE = _SCRIPT_DIR / "fused-memory.service.template"

# Host-invariant safety switches that MUST be present in [Service] as
# non-comment directives. The Environment= entries are ENV_POLICY's required
# projection; a host-local name cannot be one, because EnvPolicy raises at import
# (B5, plans/review-all-s25-scripts-instruments-prd.md D5).
#
# Restart=on-failure / RestartSec=5 / RestartSteps=4 / TimeoutStartSec=300 /
# TimeoutStopSec=90 are host-invariant literal strings (already present
# verbatim in scripts/fused-memory.service.template) — exact membership
# matching both detects a divergent value (e.g. a wrong TimeoutStopSec) and
# lets --fix append the correct line.
#
# RestartSteps=4 is host-invariant for the same reason the others are, and is
# listed here rather than left to the template alone because the template is
# not what runs: the unit above RestartSteps in the template declares
# RestartMaxDelaySec=60, and systemd DISCARDS that cap on any unit that does
# not also declare RestartSteps= (it logs "Service has RestartMaxDelaySec= but
# no RestartSteps= setting. Ignoring." at load and moves on). An installed unit
# missing this line therefore has no growing backoff at all, silently, and the
# only way that gets corrected on the host is for this checker to report it.
#
# KillMode=mixed is host-invariant too (task 9493). Without it an installed unit
# silently keeps the default control-group, where a restart double-signals the
# server and SIGTERMs the subprocesses of live tool calls; listing it here is
# what lets setup-host's parity gate report that and --fix append it in place.
REQUIRED_SERVICE_DIRECTIVES: tuple[str, ...] = (
    *ENV_POLICY.required_directives(UnitFamily.FUSED_MEMORY),
    "WatchdogSec=120",
    "Restart=on-failure",
    "RestartSec=5",
    "RestartSteps=4",
    "TimeoutStartSec=300",
    "TimeoutStopSec=90",
    "KillMode=mixed",
)

# Directive PREFIXES that MUST be present (as the start of some non-comment
# [Service] line) but whose full value is host-specific and therefore cannot
# be exact-matched or synthesized by --fix. ExecStartPre= carries
# host-specific paths (__REPO_ROOT__, /home/leo/bin) — only its presence can
# be asserted. ExecStopPost= is the hook that stops fused-memory.socket on a
# deliberate stop; without it a stopped service is restarted by the next
# connection to its still-listening port.
REQUIRED_SERVICE_DIRECTIVE_PREFIXES: tuple[str, ...] = ("ExecStartPre=", "ExecStopPost=")

# The backing stores must come up only through the FalkorDB AOF gate (task
# 6330): a bare `docker compose ... up` ExecStartPre recreates falkordb onto
# whatever AOF is on disk, and a stale one silently drops every later write.
# Like the prefixes above, the gate's line carries host paths, so --fix can
# only report these, never synthesize them.
AOF_GATE_SCRIPT = "scripts/falkordb_aof_gate.py"
AOF_GATE_DRIFT = f"ExecStartPre= running {AOF_GATE_SCRIPT} (task 6330)"
# The compose services whose `up` cannot recreate falkordb, named as defined
# in fused-memory/docker/docker-compose.yml. That holds only while none of them
# declares a dependency, because compose starts a service's dependencies too;
# tests/scripts/test_check_fused_memory_unit_parity.py::test_every_ungated_compose_service_starts_alone
# pins it.
UNGATED_COMPOSE_SERVICES: frozenset[str] = frozenset({"embedder"})
BARE_COMPOSE_UP_DRIFT = (
    "no ExecStartPre= running a `docker compose ... up` that names services beyond "
    f"UNGATED_COMPOSE_SERVICES {sorted(UNGATED_COMPOSE_SERVICES)} "
    f"(it could recreate falkordb without {AOF_GATE_SCRIPT})"
)
_COMPOSE_UP = re.compile(r"docker[ -]compose\b.*\sup(\s|$)")


def compose_up_services(line: str) -> frozenset[str] | None:
    """The services a compose `up` on *line* names, or None when it runs no compose `up`.

    They are the `up`'s non-option tokens, so an option's separate value token
    is read as a service too. An empty set means the `up` names none, which
    brings up every service.
    """
    match = _COMPOSE_UP.search(line)
    if match is None:
        return None
    return frozenset(token for token in line[match.end():].split() if not token.startswith("-"))


def compose_up_bypasses_aof_gate(line: str) -> bool:
    """True when *line* runs a compose `up` that could recreate falkordb.

    Anything compose_up_services reads outside UNGATED_COMPOSE_SERVICES counts,
    and so does naming no service, so an unrecognised `up` fails closed.
    """
    services = compose_up_services(line)
    if services is None:
        return False
    return not services or not services <= UNGATED_COMPOSE_SERVICES


def _log(message: str, *, stream=None) -> None:
    """Tag every physical line of *message*; the contract lives in systemd_unit_parity.py::emit."""
    emit(LOG_TAG, message, out=stream if stream is not None else sys.stdout)


# ---------------------------------------------------------------------------
# Unit parser
# ---------------------------------------------------------------------------


def parse_unit_sections(text: str) -> dict[str, list[str]]:
    """Parse a systemd unit file text into a dict of section → non-comment lines.

    Rules applied (mirrors fused-memory/tests/test_systemd_unit_config.py::_parse_systemd_unit):
    - Lines whose stripped form starts with '[' and ends with ']' open a new section.
    - Lines whose stripped form starts with '#' or ';' are comments — skipped.
    - Blank lines are skipped.
    - All other lines belong to the current section (None before the first header).

    Limitation: line continuations (trailing '\\') are NOT joined.  Each
    physical line is recorded separately.  This is harmless for exact-string
    membership checks (e.g. ``Environment=MEM0_TELEMETRY=false``).
    """
    sections: dict[str, list[str]] = {}
    current: str | None = None
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith("#") or line.startswith(";"):
            continue
        if line.startswith("[") and line.endswith("]"):
            current = line[1:-1]
            sections.setdefault(current, [])
            continue
        if current is not None:
            sections[current].append(line)
    return sections


# ---------------------------------------------------------------------------
# Drift detection
# ---------------------------------------------------------------------------


def find_drift(
    unit_text: str,
    required: tuple[str, ...] = REQUIRED_SERVICE_DIRECTIVES,
    required_prefixes: tuple[str, ...] = REQUIRED_SERVICE_DIRECTIVE_PREFIXES,
    *,
    check_aof_gate: bool = True,
) -> list[str]:
    """Return required directives NOT present as non-comment lines in [Service].

    A directive is considered absent if it does not appear as a verbatim
    non-comment line inside the [Service] section — a commented-out copy or
    a line in another section is treated as missing.

    A prefix in ``required_prefixes`` is considered absent if no non-comment
    [Service] line starts with it — used for directives whose full value is
    host-specific (e.g. ExecStartPre=) and therefore cannot be exact-matched.
    Prefix misses are appended, in order, after the exact-match misses.

    With ``check_aof_gate``, a unit whose ExecStartPre= lines exist but none
    runs AOF_GATE_SCRIPT reports AOF_GATE_DRIFT, and one with an ExecStartPre=
    compose up naming services beyond UNGATED_COMPOSE_SERVICES (see
    compose_up_bypasses_aof_gate) reports BARE_COMPOSE_UP_DRIFT, appended
    last. A unit with no ExecStartPre= at all is already reported by its
    prefix miss.

    Args:
        unit_text: The full text of the systemd unit file.
        required:  Ordered tuple of exact directive strings to check.
        required_prefixes: Ordered tuple of directive prefixes whose mere
            presence (not exact value) must be checked. Pass ``()`` to skip
            prefix checking entirely (e.g. from fix_unit_text, which can only
            ever synthesize exact directives).

    Returns:
        List of missing directives/prefixes: exact misses (in ``required``
        order) followed by prefix misses (in ``required_prefixes`` order).
        Empty if everything required is present.
    """
    sections = parse_unit_sections(unit_text)
    service_lines = sections.get(SERVICE_SECTION, [])
    missing = [d for d in required if d not in service_lines]
    missing.extend(
        p for p in required_prefixes if not any(line.startswith(p) for line in service_lines)
    )
    if check_aof_gate:
        missing.extend(_aof_gate_drift(service_lines))
    return missing


def _aof_gate_drift(service_lines: list[str]) -> list[str]:
    exec_start_pre = [line for line in service_lines if line.startswith("ExecStartPre=")]
    if not exec_start_pre:
        return []
    drift = []
    if not any(AOF_GATE_SCRIPT in line for line in exec_start_pre):
        drift.append(AOF_GATE_DRIFT)
    if any(compose_up_bypasses_aof_gate(line) for line in exec_start_pre):
        drift.append(BARE_COMPOSE_UP_DRIFT)
    return drift


def _compose_up_bypass_details(unit_text: str) -> list[str]:
    """Name each ExecStartPre= line BARE_COMPOSE_UP_DRIFT flags, with the services read from it."""
    service_lines = parse_unit_sections(unit_text).get(SERVICE_SECTION, [])
    details = []
    for line in service_lines:
        if line.startswith("ExecStartPre=") and compose_up_bypasses_aof_gate(line):
            services = sorted(compose_up_services(line) or ())
            details.append(f"      {line}")
            details.append(f"      read as services: {services or 'none, so every service'}")
    return details


def _drift_entries(drift: list[str], unit_text: str) -> str:
    """One `  - ` line per drift entry, each BARE_COMPOSE_UP_DRIFT followed by its offending lines."""
    entries = []
    for entry in drift:
        entries.append(f"  - {entry}")
        if entry == BARE_COMPOSE_UP_DRIFT:
            entries.extend(_compose_up_bypass_details(unit_text))
    return "\n".join(entries)


# ---------------------------------------------------------------------------
# Render comparison
# ---------------------------------------------------------------------------


def find_render_drift(
    installed_text: str,
    template_text: str,
    *,
    repo_root: str,
    uv_path: str,
) -> DirectiveDifference:
    """How *installed_text* differs from a fresh preserving render of *template_text*.

    The render is what setup-host.sh section 4 installs: render_systemd_unit.py
    substitutes *repo_root* and *uv_path* and keeps this host's ENV_POLICY
    host-local values from *installed_text*, so neither a host path nor a
    host-local value reads as a difference. ``missing`` is what the render
    declares and the unit file does not; ``extra`` the reverse.

    Raises the renderer's ValueError when the render cannot preserve a
    host-local value (render_systemd_unit.py::apply_preserved).
    """
    rendered, _preserved, _skipped = render_unit(
        template_text,
        repo_root=repo_root,
        uv_path=uv_path,
        installed_text=installed_text,
        spec=UNITS["fused-memory"],
    )
    return directive_difference(rendered, installed_text)


@dataclasses.dataclass(frozen=True)
class RenderCompared:
    """A comparison that ran: what differs, and the substitutions the render was made with."""

    difference: DirectiveDifference
    repo_root: str
    uv_path: str


@dataclasses.dataclass(frozen=True)
class RenderUnverified:
    """Why the installed unit could not be compared with a fresh render of its template."""

    reason: str


RenderOutcome = RenderCompared | RenderUnverified


def _read_template(template_path: pathlib.Path) -> str | None:
    try:
        return template_path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return None


def compare_with_render(
    installed_text: str,
    template_text: str | None,
    *,
    template_path: pathlib.Path,
    repo_root: str,
    uv_path: str | None,
) -> RenderOutcome:
    """find_render_drift, or why it could not run: no template text, no uv, or a renderer refusal."""
    if template_text is None:
        return RenderUnverified(f"the template {template_path} is absent or unreadable")
    if uv_path is None:
        return RenderUnverified("no `uv` on PATH to substitute for __UV_PATH__; pass --uv-path")
    try:
        difference = find_render_drift(installed_text, template_text, repo_root=repo_root, uv_path=uv_path)
    except ValueError as exc:
        return RenderUnverified(f"the renderer refused: {exc}")
    return RenderCompared(difference, repo_root=repo_root, uv_path=uv_path)


def render_is_finding(outcome: RenderOutcome) -> bool:
    if isinstance(outcome, RenderUnverified):
        return True
    return bool(outcome.difference.missing or outcome.difference.extra)


def _render_tail(repo_root: str, uv_path: str) -> tuple[str, ...]:
    return (
        "The render is what scripts/setup-host.sh section 4 installs: the template "
        f"with --repo-root {repo_root} and --uv-path {uv_path} substituted, plus this "
        "host's ENV_POLICY host-local values kept from the installed unit.",
        "--fix never applies a render difference. Re-render with "
        "scripts/setup-host.sh, or move a host-only setting into a drop-in.",
    )


def _report_render(
    outcome: RenderOutcome,
    *,
    installed_path: pathlib.Path,
    template_path: pathlib.Path,
) -> None:
    """Emit [render-unverified], or a [render-missing] and a [render-extra] block for what differs."""
    if isinstance(outcome, RenderUnverified):
        _log(
            f"[render-unverified] {installed_path} was not compared with a fresh "
            f"render of its template: {outcome.reason}"
        )
        return
    blocks = (
        ("render-missing", outcome.difference.missing, "declares that the unit file does not"),
        ("render-extra", outcome.difference.extra, "does not declare, but the unit file does"),
    )
    for tag, directives, relation in blocks:
        if not directives:
            continue
        emit_block(
            LOG_TAG,
            tag,
            header=(
                f"{installed_path}: {len(directives)} directive(s) a fresh render "
                f"of {template_path} {relation}:"
            ),
            entries=[f"  [{d.section}] {d.key}={d.value}" for d in directives],
            tail=_render_tail(outcome.repo_root, outcome.uv_path),
            out=sys.stdout,
        )


# ---------------------------------------------------------------------------
# Fix
# ---------------------------------------------------------------------------


def fix_unit_text(
    unit_text: str,
    required: tuple[str, ...] = REQUIRED_SERVICE_DIRECTIVES,
) -> str:
    """Return a new unit text with missing required directives appended to [Service].

    Behaviour:
    - Computes find_drift; if empty returns unit_text unchanged (idempotent).
    - Appends each missing directive immediately after the last non-blank
      line of the [Service] section, before the next section header.
    - Never removes or reorders any existing line.
    - Only ever synthesizes EXACT directives (required_prefixes=() is passed
      to find_drift) — a prefix-checked directive like ExecStartPre= carries
      a host-specific value that cannot be guessed, so a missing prefix is
      surfaced by find_drift() for reporting but never appended here.

    Args:
        unit_text: The original unit file text.
        required:  Directives to ensure are present in [Service].

    Returns:
        Updated text string (or the original if nothing was missing).
    """
    missing = find_drift(unit_text, required, required_prefixes=(), check_aof_gate=False)
    if not missing:
        return unit_text

    lines = unit_text.splitlines(keepends=True)
    # Find the insertion index: just before the next section header after [Service],
    # or at end-of-file if [Service] is the last section.
    in_service = False
    next_section_idx = len(lines)  # default: append at end

    for i, raw in enumerate(lines):
        stripped = raw.strip()
        if stripped.startswith("[") and stripped.endswith("]"):
            if in_service:
                # Hit the section after [Service]
                next_section_idx = i
                break
            if stripped == f"[{SERVICE_SECTION}]":
                in_service = True

    # Ensure the line just before the insertion point ends with '\n' so the
    # appended directives are not concatenated onto it (edge case: [Service]
    # is the last section and the file lacks a trailing newline).
    if lines and next_section_idx > 0 and not lines[next_section_idx - 1].endswith("\n"):
        lines[next_section_idx - 1] += "\n"

    insertion_lines = [d + "\n" for d in missing]
    new_lines = lines[:next_section_idx] + insertion_lines + lines[next_section_idx:]
    return "".join(new_lines)


# ---------------------------------------------------------------------------
# Drop-in overrides
# ---------------------------------------------------------------------------


_OVERRIDE_TAIL: tuple[str, ...] = (
    "systemd merges these over the unit at load time, so a directive set here "
    "silently wins over the committed value. Inspect the merged result with: "
    "systemctl --user cat fused-memory.service",
    "Nothing was removed: this checker is read-only about drop-ins BY DESIGN, "
    "because a drop-in can be load-bearing (task 3750). --fix appends to the "
    "unit FILE and can neither synthesize nor resolve an override living in a "
    "different one — remove it by hand, or move the setting into the committed "
    "template.",
)


# A project's pre-done hook is a host-local setting the PROJECT owns, so its
# installer writes it into its own drop-in instead of the committed template.
# fused-memory/src/fused_memory/middleware/pre_done_hook.py::resolve_hook_command
# reads the same name: this prefix plus the project id upper-cased.
PREDONE_HOOK_VARIABLE_PREFIX: Final = "FUSED_MEMORY_PREDONE_HOOK_"
_PREDONE_HOOK_DROPIN_PREFIX = "predone-hook-"
_DROPIN_SUFFIX = ".conf"
# The shape shared/src/shared/project_id.py::normalize_project_id gives an id
# that can end an environment variable name. A file name spelling the id any
# other way names a variable fused-memory never reads.
_NORMALISED_PROJECT_ID = re.compile(r"[a-z0-9_]+")


@dataclasses.dataclass(frozen=True)
class KnownDropin:
    """A drop-in whose whole content is a contract this checker recognises."""

    path: pathlib.Path
    description: str


@dataclasses.dataclass(frozen=True)
class DropinClassification:
    """The applying drop-ins, split into recognised ones and overrides, in listing order."""

    known: tuple[KnownDropin, ...]
    unrecognised: tuple[pathlib.Path, ...]


def recognise_predone_hook_dropin(path: pathlib.Path, text: str) -> KnownDropin | None:
    """Recognise ``predone-hook-<project_id>.conf`` setting only that project's hook.

    The file name must spell the id already normalised, so the variable it
    names is the one fused-memory reads. The whole content must be one
    ``[Service]`` section holding exactly one ``Environment=`` line that is a
    single word assigning that variable. A second line is refused even when
    it assigns nothing, because an empty ``Environment=`` resets the unit's
    whole environment. An unquoted command with spaces is refused too, because
    systemd would keep only its first word as the hook.
    """
    variable = _predone_hook_variable(path)
    if variable is None or not _assigns_only(text, variable):
        return None
    return KnownDropin(path, f"project-owned pre-done hook, sets only {variable}")


def _names_a_predone_hook(path: pathlib.Path) -> bool:
    return path.name.startswith(_PREDONE_HOOK_DROPIN_PREFIX) and path.name.endswith(_DROPIN_SUFFIX)


def _predone_hook_variable(path: pathlib.Path) -> str | None:
    """The hook variable a ``predone-hook-<project_id>.conf`` name names, or None."""
    if not _names_a_predone_hook(path):
        return None
    project_id = path.name[len(_PREDONE_HOOK_DROPIN_PREFIX):-len(_DROPIN_SUFFIX)]
    if not _NORMALISED_PROJECT_ID.fullmatch(project_id):
        return None
    return PREDONE_HOOK_VARIABLE_PREFIX + project_id.upper()


def _assigns_only(text: str, variable: str) -> bool:
    """True when *text* is one ``[Service]`` section whose one ``Environment=`` word assigns *variable*."""
    directives = parse_unit_directives(text)
    if list(directives) != [SERVICE_SECTION]:
        return False
    service = directives[SERVICE_SECTION]
    if list(service) != ["Environment"] or len(service["Environment"]) != 1:
        return False
    [line] = service["Environment"]
    if len(environment_words(line)) != 1:
        return False
    assigned = [var for var, _ in environment_assignments(directives, SERVICE_SECTION)]
    return assigned == [variable]


# The one list of drop-in contracts this checker recognises; each recogniser
# returns None for a drop-in that is not its kind.
KNOWN_DROPIN_RECOGNISERS: tuple[Callable[[pathlib.Path, str], KnownDropin | None], ...] = (
    recognise_predone_hook_dropin,
)


def classify_dropins(dropins: Sequence[pathlib.Path]) -> DropinClassification:
    """Split *dropins* into those a KNOWN_DROPIN_RECOGNISERS entry recognises and the rest.

    A drop-in that cannot be read as UTF-8 is unrecognised, so it is still
    reported as an override.
    """
    known: list[KnownDropin] = []
    unrecognised: list[pathlib.Path] = []
    for dropin in dropins:
        recognised = _recognise_dropin(dropin)
        if recognised is None:
            unrecognised.append(dropin)
        else:
            known.append(recognised)
    return DropinClassification(tuple(known), tuple(unrecognised))


def _recognise_dropin(dropin: pathlib.Path) -> KnownDropin | None:
    try:
        text = dropin.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return None
    for recogniser in KNOWN_DROPIN_RECOGNISERS:
        recognised = recogniser(dropin, text)
        if recognised is not None:
            return recognised
    return None


_PREDONE_HOOK_CONTRACT_MISS = (
    "    named as a project's pre-done hook, but not that contract: fix the file "
    "as OPERATIONS.md §\"A project's pre-done hook (fused-memory drop-in)\" "
    "describes, and do not move the hook into the committed template."
)


def _report_override(
    installed_path: pathlib.Path, dropins: list[pathlib.Path]
) -> None:
    """Name every drop-in layered over the unit: its EFFECTIVE configuration went unverified."""
    emit_block(
        LOG_TAG,
        "override",
        header=(
            f"{len(dropins)} drop-in(s) apply to {installed_path} — the unit file "
            "was compared, but the EFFECTIVE configuration was NOT verified by "
            "that comparison:"
        ),
        entries=_override_entries(dropins),
        tail=_OVERRIDE_TAIL,
        out=sys.stdout,
    )


def _override_entries(dropins: list[pathlib.Path]) -> list[str]:
    """One line per drop-in, each hook-named one followed by where its contract is stated."""
    entries = []
    for dropin in dropins:
        entries.append(f"  {dropin}")
        if _names_a_predone_hook(dropin):
            entries.append(_PREDONE_HOOK_CONTRACT_MISS)
    return entries


# ---------------------------------------------------------------------------
# Systemd reload
# ---------------------------------------------------------------------------


def daemon_reload() -> None:
    """Run `systemctl --user daemon-reload` (best-effort; tolerant when absent)."""
    try:
        subprocess.run(
            ["systemctl", "--user", "daemon-reload"],
            check=True,
            capture_output=True,
        )
    except FileNotFoundError:
        # systemctl not available (e.g. CI without systemd)
        pass
    except subprocess.CalledProcessError as exc:
        _log(
            f"[warn] systemctl --user daemon-reload failed (exit {exc.returncode}): "
            f"{exc.stderr.decode(errors='replace').strip()}",
            stream=sys.stderr,
        )


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _parse_args(argv: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Verify/fix parity of installed fused-memory systemd unit."
    )
    parser.add_argument(
        "--installed",
        type=pathlib.Path,
        default=_DEFAULT_INSTALLED,
        help="Path to the installed unit (default: %(default)s)",
    )
    parser.add_argument(
        "--template",
        type=pathlib.Path,
        default=_DEFAULT_TEMPLATE,
        help="Path to the source-of-truth template (default: %(default)s)",
    )
    parser.add_argument(
        "--repo-root",
        default=str(_SCRIPT_DIR.parent),
        help=(
            "Checkout substituted for __REPO_ROOT__ in the render the unit is "
            "compared with: the one the installed unit was rendered from "
            "(default: %(default)s)"
        ),
    )
    parser.add_argument(
        "--uv-path",
        default=None,
        help="uv substituted for __UV_PATH__ in that render (default: `uv` on PATH)",
    )
    parser.add_argument(
        "--fix",
        action="store_true",
        help="Append missing required directives to the installed unit and daemon-reload.",
    )
    return parser.parse_args(argv)


def _self_check_template(template_path: pathlib.Path, template_text: str) -> None:
    template_drift = find_drift(template_text)
    if template_drift:
        _log(
            f"[warn] Template {template_path} is itself missing: {template_drift}",
            stream=sys.stderr,
        )


def _fix_in_place(installed_path: pathlib.Path, unit_text: str) -> str:
    """Append the missing required directives, reload, report what --fix could not; return the text written."""
    # fix_unit_text only ever synthesizes EXACT directives — a host-specific
    # prefix directive (e.g. ExecStartPre=, whose value carries __REPO_ROOT__
    # / host paths) cannot be guessed. So the count of lines actually
    # appended is the number of missing EXACT directives, NOT len(drift)
    # (which also counts un-synthesizable prefix misses).
    appended = find_drift(unit_text, required_prefixes=(), check_aof_gate=False)
    fixed_text = fix_unit_text(unit_text)
    installed_path.write_text(fixed_text, encoding="utf-8")
    _log(f"[fixed] Appended {len(appended)} directive(s) to {installed_path}")
    daemon_reload()

    residual = find_drift(fixed_text)
    if residual:
        _log(
            f"[drift] {installed_path}: --fix cannot synthesize host-specific "
            f"directive(s) (value carries host paths — add them by hand):\n"
            + _drift_entries(residual, fixed_text),
            stream=sys.stderr,
        )
    return fixed_text


def main(argv: Sequence[str]) -> int:
    """Parse args and run parity check (and optional fix); return a ParityExit.

    systemd_unit_parity.py::ParityExit is the one statement of what each code
    means. Each of these alone is FINDING, never PARITY: required drift left
    after the run, a render difference, a render that could not be made, and
    an unrecognised drop-in (a drop-in is layered OVER a matching unit file, so
    an `[ok]` beside one would be a green claim covering exactly the
    configuration that is not running).
    """
    args = _parse_args(argv)
    installed_path: pathlib.Path = args.installed
    template_path: pathlib.Path = args.template

    if not installed_path.exists():
        _log(
            f"[skip] Installed unit not found at {installed_path} "
            "(unit may not be installed on this host)",
            stream=sys.stderr,
        )
        return ParityExit.NOT_INSTALLED

    unit_text = installed_path.read_text(encoding="utf-8")
    drift = find_drift(unit_text)

    # `--installed` names a FILE here (the three sibling checkers take an
    # installed-DIR), so the drop-in directory is derived from it.
    classification = classify_dropins(find_dropins(installed_path.parent, installed_path.name))
    for known in classification.known:
        _log(f"[known-dropin] {known.path}: {known.description}")
    if classification.unrecognised:
        _report_override(installed_path, list(classification.unrecognised))

    template_text = _read_template(template_path)
    if template_text is not None:
        _self_check_template(template_path, template_text)

    final_text = unit_text
    if drift:
        _log(
            f"[drift] {installed_path}: missing required directives:\n"
            + _drift_entries(drift, unit_text)
        )
        if args.fix:
            final_text = _fix_in_place(installed_path, unit_text)
    drift_remains = bool(find_drift(final_text))

    uv_path = args.uv_path or shutil.which("uv")
    render = compare_with_render(
        final_text, template_text, template_path=template_path, repo_root=args.repo_root, uv_path=uv_path
    )
    _report_render(render, installed_path=installed_path, template_path=template_path)

    if drift_remains and not args.fix:
        _log(
            "Run with --fix to append missing directives without clobbering "
            "host-specific lines.",
            stream=sys.stderr,
        )
    if drift_remains or render_is_finding(render) or classification.unrecognised:
        return ParityExit.FINDING
    _log(
        f"[ok] {installed_path}: parity — all required directives present, and the "
        "unit file matches a fresh render of its template."
    )
    return ParityExit.PARITY


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
