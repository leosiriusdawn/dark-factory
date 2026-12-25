"""Gate: a shared-leaf fact is spelled once, in its home, and derived everywhere else.

The S14 leaves (``plans/review-all-s14-shared-leaves-prd.md``) gave each shared
fact one home: the store paths in ``shared/src/shared/project_layout.py``, the
landing-merge subject in ``shared/src/shared/merge_subject.py``, the recon-stage
prefixes in ``shared/src/shared/agent_identity.py``, the wire ``error_type``
codes in ``shared/src/shared/mcp_envelope.py``, the MCP initialize handshake in
``shared/src/shared/mcp_session.py``, the override-store DDL in
``shared/src/shared/scheduler_overrides.py``, the capability-manifest sidecar
and ``.md`` twin suffixes in ``shared/src/shared/capability_manifest.py`` and
the fleet-state file paths in ``shared/src/shared/fleet_coordination.py``. This
gate fails when a tracked non-test file spells one of those facts a second time.

The matchers live in ``shared_leaf_spellings_scan.py``; the tolerated second
spellings are keys in ``shared_leaf_spellings_allowlist.DEBT_SITES``, each owned
by a ``Debt`` disposition in ``test_repo_guards_governed_lists.py``.

The seeded fixtures below carry the weight: a family whose fixture stops
producing its finding is a detector that stopped detecting, which a green
whole-tree run would never show.
"""

from __future__ import annotations

import ast
import subprocess
from collections.abc import Callable
from pathlib import Path, PurePosixPath
from typing import NamedTuple

import pytest
from shared.agent_identity import AGENT_KIND_PREFIXES, AgentKind
from shared.capability_manifest import MD_TWIN_SUFFIX, SIDECAR_SUFFIX
from shared.fleet_coordination import (
    FLEET_DEPLOY_CLOCK,
    HEARTBEAT_DIR,
    PROTECTED_FILES,
    REDEPLOY_LEASE,
    SUPERVISION_STATE,
    FleetFile,
    Tier,
)
from shared.mcp_envelope import McpErrorType
from shared.merge_subject import format_merge_subject
from shared.project_layout import (
    ESCALATION_QUEUE_RELPATH,
    RECONCILIATION_ESCALATION_QUEUE_RELPATH,
    StrPath,
    park_eviction_requests_db,
    runs_db,
    scheduler_overrides_db,
    scheduler_state_json,
    tasks_db,
)
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT
from shared_leaf_spellings_allowlist import DEBT_SITES
from shared_leaf_spellings_scan import (
    HOMES,
    Family,
    Finding,
    describe,
    finding_keys,
    in_scope,
    python_findings,
    shell_findings,
)
from silent_fallthrough_scan import ParsedFile

from shared import fleet_coordination

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT), pytest.mark.medium]

_SEEDED_PY = 'synthetic/seeded.py'

# --------------------------------------------------------------------------- #
# Spellings derived from their homes, never retyped here
# --------------------------------------------------------------------------- #

_SENTINEL_ROOT = PurePosixPath('/sentinel-root')


def _relpath_of(store: Callable[[StrPath], Path]) -> str:
    return PurePosixPath(store(_SENTINEL_ROOT)).relative_to(_SENTINEL_ROOT).as_posix()


_ESCALATIONS = ESCALATION_QUEUE_RELPATH
_RECON_ESCALATIONS = RECONCILIATION_ESCALATION_QUEUE_RELPATH
_RUNS_DB = _relpath_of(runs_db)
_RUNS_DB_NAME = PurePosixPath(_RUNS_DB).name
_TASKS_DB_PARTS = PurePosixPath(_relpath_of(tasks_db)).parts
_SCHEDULER_STATE = _relpath_of(scheduler_state_json)
_OVERRIDES_DB_NAME = PurePosixPath(_relpath_of(scheduler_overrides_db)).name
_PARK_EVICTION_DB_NAME = PurePosixPath(_relpath_of(park_eviction_requests_db)).name

_MERGE_HEAD = format_merge_subject('BRANCH-SENTINEL', 'MAIN-SENTINEL').partition('BRANCH-SENTINEL')[0]
_LANDING_TEMPLATE = format_merge_subject('{branch}', '{main}')
_REVERSE_TEMPLATE = format_merge_subject('main', '{branch}')

#: Every recon-stage spelling, however many agent_identity declares; each gets its own seeded rows.
_RECON_PREFIXES = tuple(prefix for prefix, kind in AGENT_KIND_PREFIXES if kind is AgentKind.RECON_STAGE)

_FLEET_RELPATHS = tuple(sorted({file.relpath for file in (*PROTECTED_FILES, HEARTBEAT_DIR)}))
_FM_STATE = SUPERVISION_STATE[Tier.FUSED_MEMORY.value].relpath

_PREAMBLE = '"""A seeded module."""\nimport os\n'
_SEEDED_LINE = 3


def _parse(src: str) -> ast.Module:
    return ast.parse(src)


def _seeded(statement: str) -> str:
    return _PREAMBLE + statement + '\n'


def _scan(src: str, relpath: str = _SEEDED_PY) -> list[Finding]:
    return python_findings(relpath, _parse(src))


# --------------------------------------------------------------------------- #
# (a) B11 seeded fixtures: every family fires on a spelling of its fact
# --------------------------------------------------------------------------- #

_SEEDED_ROWS: tuple[tuple[str, Family, str, str], ...] = (
    (
        'escalation-queue-constant',
        Family.ESCALATION_QUEUE_PATH,
        f'QUEUE = {_ESCALATIONS!r}',
        _ESCALATIONS,
    ),
    (
        'recon-queue-argparse-default',
        Family.RECONCILIATION_ESCALATION_QUEUE_PATH,
        f"parser.add_argument('--queue', default={'./' + _RECON_ESCALATIONS!r})",
        './' + _RECON_ESCALATIONS,
    ),
    (
        'runs-db-relpath',
        Family.RUNS_DB_PATH,
        f'DB = {_RUNS_DB!r}',
        _RUNS_DB,
    ),
    (
        'runs-db-wal-sidecar',
        Family.RUNS_DB_PATH,
        f'WAL = {_RUNS_DB + "-wal"!r}',
        _RUNS_DB + '-wal',
    ),
    (
        'runs-db-sqlite-uri',
        Family.RUNS_DB_PATH,
        "uri = f'file:{d}/" + _RUNS_DB_NAME + "?mode=ro'",
        'file:{}/' + _RUNS_DB_NAME + '?mode=ro',
    ),
    (
        'runs-db-joinpath',
        Family.RUNS_DB_PATH,
        f'p = d.joinpath({_RUNS_DB_NAME!r})',
        _RUNS_DB_NAME,
    ),
    (
        'tasks-db-bare-name-construction',
        Family.TASKS_DB_PATH,
        'p = root / ' + ' / '.join(repr(part) for part in _TASKS_DB_PARTS),
        _TASKS_DB_PARTS[-1],
    ),
    (
        'scheduler-state-fstring',
        Family.SCHEDULER_STATE_JSON_PATH,
        "p = f'{root}/" + _SCHEDULER_STATE + "'",
        '{}/' + _SCHEDULER_STATE,
    ),
    (
        'overrides-db-os-path-join',
        Family.SCHEDULER_OVERRIDES_DB_PATH,
        f'p = os.path.join(d, {_OVERRIDES_DB_NAME!r})',
        _OVERRIDES_DB_NAME,
    ),
    (
        'park-eviction-db-path-call',
        Family.PARK_EVICTION_REQUESTS_DB_PATH,
        f'p = Path(d, {_PARK_EVICTION_DB_NAME!r})',
        _PARK_EVICTION_DB_NAME,
    ),
    (
        'merge-subject-startswith-branch-prefix',
        Family.MERGE_SUBJECT,
        f'ok = subject.startswith({_MERGE_HEAD + "task/"!r})',
        _MERGE_HEAD + 'task/',
    ),
    (
        'merge-subject-fstring',
        Family.MERGE_SUBJECT,
        f"s = f'{_LANDING_TEMPLATE}'",
        _LANDING_TEMPLATE.replace('{branch}', '{}').replace('{main}', '{}'),
    ),
    *(
        (
            f'recon-stage-startswith-{prefix.strip("-")}',
            Family.RECON_STAGE_PREFIX,
            f'ok = agent_id.startswith({prefix!r})',
            prefix,
        )
        for prefix in _RECON_PREFIXES
    ),
    *(
        (
            f'recon-stage-startswith-tuple-{prefix.strip("-")}',
            Family.RECON_STAGE_PREFIX,
            f"ok = agent_id.startswith(('x-', {prefix!r}))",
            prefix,
        )
        for prefix in _RECON_PREFIXES
    ),
    (
        'error-type-subscript-eq',
        Family.ERROR_TYPE_LITERAL,
        f"ok = reply['error_type'] == {McpErrorType.TASK_NOT_FOUND.value!r}",
        McpErrorType.TASK_NOT_FOUND.value,
    ),
    (
        'error-type-get-in-tuple',
        Family.ERROR_TYPE_LITERAL,
        "ok = payload.get('error_type') in "
        f'({McpErrorType.TASK_NOT_FOUND.value!r}, {McpErrorType.WRITE_MODE.value!r})',
        f'{McpErrorType.TASK_NOT_FOUND.value}, {McpErrorType.WRITE_MODE.value}',
    ),
    (
        'mcp-initialize-handshake',
        Family.MCP_INITIALIZE_HANDSHAKE,
        "params = {'protocolVersion': V, 'capabilities': {}, 'clientInfo': {'name': 'x', 'version': '0'}}",
        'protocolVersion',
    ),
    (
        'overrides-ddl',
        Family.OVERRIDE_STORE_DDL,
        "DDL = 'CREATE TABLE IF NOT EXISTS overrides (task_id TEXT PRIMARY KEY)'",
        'CREATE TABLE IF NOT EXISTS overrides',
    ),
    (
        'park-eviction-ddl',
        Family.OVERRIDE_STORE_DDL,
        "DDL = 'CREATE TABLE park_eviction_requests (task_id TEXT)'",
        'CREATE TABLE park_eviction_requests',
    ),
    (
        'fleet-lease-constant',
        Family.FLEET_STATE_PATH,
        f'LEASE = {REDEPLOY_LEASE.relpath!r}',
        REDEPLOY_LEASE.relpath,
    ),
    (
        'fleet-heartbeat-dir-fstring',
        Family.FLEET_STATE_PATH,
        "p = f'{root}/" + HEARTBEAT_DIR.relpath + "/{unit}.json'",
        '{}/' + HEARTBEAT_DIR.relpath + '/{}.json',
    ),
    (
        'fleet-state-file-path-call',
        Family.FLEET_STATE_PATH,
        f'p = Path(root, {_FM_STATE!r})',
        _FM_STATE,
    ),
    # The two suffixes share the '.capability-manifest.' stem, so each row's
    # exact one-finding assertion also proves the other suffix's family stays
    # silent on it.
    *(
        row
        for name, family, suffix in (
            ('sidecar', Family.CAPABILITY_MANIFEST_SIDECAR_SUFFIX, SIDECAR_SUFFIX),
            ('md-twin', Family.CAPABILITY_MANIFEST_MD_TWIN_SUFFIX, MD_TWIN_SUFFIX),
        )
        for row in (
            (f'{name}-suffix-constant', family, f'SUFFIX = {suffix!r}', suffix),
            (f'{name}-suffix-glob', family, f'pattern = {"*" + suffix!r}', '*' + suffix),
            (f'{name}-suffix-concatenated-path', family, f'p = stem + {suffix!r}', suffix),
        )
    ),
)


def test_the_seeded_table_covers_every_family() -> None:
    assert {row[1] for row in _SEEDED_ROWS} == set(Family)


def _exposed_fleet_files() -> set[FleetFile]:
    public = (getattr(fleet_coordination, name) for name in dir(fleet_coordination) if not name.startswith('_'))
    return {value for value in public if isinstance(value, FleetFile)} | set(SUPERVISION_STATE.values())


def test_the_fleet_state_family_covers_every_fleet_file_its_home_exposes() -> None:
    exposed = _exposed_fleet_files()

    assert {file.relpath for file in exposed} == set(_FLEET_RELPATHS)
    for file in sorted(exposed, key=lambda file: file.relpath):
        findings = _scan(_seeded(f'P = {file.relpath!r}'))
        assert findings == [Finding(_SEEDED_PY, _SEEDED_LINE, Family.FLEET_STATE_PATH, file.relpath)], file


def test_every_family_has_a_home_under_shared() -> None:
    assert set(HOMES) == set(Family)
    assert all(home.startswith('shared/src/shared/') and home.endswith('.py') for home in HOMES.values())


@pytest.mark.parametrize(('family', 'statement', 'literal'), [row[1:] for row in _SEEDED_ROWS], ids=[row[0] for row in _SEEDED_ROWS])
def test_a_seeded_spelling_is_one_finding(family: Family, statement: str, literal: str) -> None:
    findings = _scan(_seeded(statement))

    assert findings == [Finding(_SEEDED_PY, _SEEDED_LINE, family, literal)]
    message = describe(findings[0])
    assert f'{_SEEDED_PY}:{_SEEDED_LINE}' in message
    assert repr(literal) in message
    assert HOMES[family] in message


def test_describe_renders_the_documented_shape() -> None:
    finding = Finding('a/b.py', 7, Family.RUNS_DB_PATH, 'x/runs.db')

    assert describe(finding) == (
        f"a/b.py:7: [{Family.RUNS_DB_PATH}] 'x/runs.db' is spelled outside its home "
        f'{HOMES[Family.RUNS_DB_PATH]}'
    )


def test_every_wire_error_code_is_class_name_shaped() -> None:
    """The error-type family keys on a class-name shape; a code without it would be invisible."""
    for code in McpErrorType:
        findings = _scan(f'ok = error_type == {code.value!r}\n')
        assert [finding.family for finding in findings] == [Family.ERROR_TYPE_LITERAL], code


def test_an_fstring_is_judged_once_as_its_template() -> None:
    findings = _scan(_seeded("p = f'{root}/" + _ESCALATIONS + "/{name}'"))

    assert findings == [Finding(_SEEDED_PY, _SEEDED_LINE, Family.ESCALATION_QUEUE_PATH, '{}/' + _ESCALATIONS + '/{}')]


# --------------------------------------------------------------------------- #
# (b) Home exemption
# --------------------------------------------------------------------------- #

@pytest.mark.parametrize(('family', 'statement'), [row[1:3] for row in _SEEDED_ROWS], ids=[row[0] for row in _SEEDED_ROWS])
def test_a_spelling_in_its_own_home_is_not_a_finding(family: Family, statement: str) -> None:
    findings = _scan(_seeded(statement), relpath=HOMES[family])

    assert [finding for finding in findings if finding.family is family] == []


def test_a_store_spelling_in_another_familys_home_is_still_a_finding() -> None:
    merge_home = HOMES[Family.MERGE_SUBJECT]

    findings = _scan(_seeded(f'DB = {_RUNS_DB!r}'), relpath=merge_home)

    assert findings == [Finding(merge_home, _SEEDED_LINE, Family.RUNS_DB_PATH, _RUNS_DB)]


# --------------------------------------------------------------------------- #
# (c) Docstrings are prose
# --------------------------------------------------------------------------- #

def test_a_spelling_in_a_docstring_is_not_a_finding() -> None:
    src = (
        f'"""{",".join((_RUNS_DB, SIDECAR_SUFFIX, MD_TWIN_SUFFIX))}"""\n'
        'class C:\n'
        f'    """{_ESCALATIONS}"""\n'
        '    def m(self):\n'
        f'        """{_RECON_ESCALATIONS}"""\n'
        'async def f():\n'
        f'    """{_SCHEDULER_STATE}"""\n'
    )

    assert _scan(src) == []


# --------------------------------------------------------------------------- #
# (d) Silence on what cannot be read statically, and on prose
# --------------------------------------------------------------------------- #

_SILENT_ROWS: tuple[tuple[str, str], ...] = (
    ('startswith-a-name', 'ok = agent_id.startswith(PREFIX_NAME)'),
    ('error-type-eq-a-name', 'ok = error_type == CODE_NAME'),
    ('error-type-eq-a-lowercase-code', "ok = error_type == 'timeout'"),
    (
        'store-path-built-from-parts',
        'p = Path(root) / ' + ' / '.join(repr(part) for part in PurePosixPath(_ESCALATIONS).parts),
    ),
    ('bare-store-label', f'_store_problem({_RUNS_DB_NAME!r}, exc)'),
    ('store-name-continues-as-another-file', f'BAK = {_RUNS_DB + ".bak"!r}'),
    ('server-initialize-reply', "r = {'protocolVersion': v, 'capabilities': {}, 'serverInfo': {'name': 's'}}"),
    ('stdio-server-config-key', "cfg = {'type': 'stdio', 'protocolVersion': v}"),
    ('reverse-merge-subject', "s = f'" + _REVERSE_TEMPLATE + "'"),
    ('merge-prose', f'msg = {_MERGE_HEAD + "request rejected"!r}'),
    ('store-path-in-prose', f'msg = {"queue at " + _ESCALATIONS + " is full"!r}'),
    ('sidecar-suffix-in-help-prose', f'parser.add_argument("--all", help={"the tracked *" + SIDECAR_SUFFIX + " sidecars"!r})'),
    ('md-twin-suffix-in-help-prose', f'parser.add_argument("--twins", help={"each " + MD_TWIN_SUFFIX + " twin"!r})'),
    (
        'fleet-dir-built-from-parts',
        'p = root / ' + ' / '.join(repr(part) for part in PurePosixPath(HEARTBEAT_DIR.relpath).parts) + ' / unit',
    ),
    ('fleet-dir-inside-another-component', f'P = {"old" + HEARTBEAT_DIR.relpath + "/x"!r}'),
    ('fleet-dir-continued-as-another-name', f'P = {HEARTBEAT_DIR.relpath + "_archive/x.json"!r}'),
    ('fleet-lease-continued-as-a-temp-file', f'P = {REDEPLOY_LEASE.relpath + ".tmp"!r}'),
    ('fleet-deploy-clock-temp-stem', "tmp = 'mktemp .last_redeploy_orchestrator.XXXXXX'"),
    ('fleet-lease-in-prose', f'msg = {"the fleet lease at " + REDEPLOY_LEASE.relpath + " is held"!r}'),
)


@pytest.mark.parametrize('statement', [row[1] for row in _SILENT_ROWS], ids=[row[0] for row in _SILENT_ROWS])
def test_an_unreadable_value_or_prose_is_silent(statement: str) -> None:
    assert _scan(_seeded(statement)) == []


def test_the_recon_queue_is_not_read_as_the_escalation_queue() -> None:
    findings = _scan(_seeded(f'Q = {_RECON_ESCALATIONS!r}'))

    assert [finding.family for finding in findings] == [Family.RECONCILIATION_ESCALATION_QUEUE_PATH]


# --------------------------------------------------------------------------- #
# (e) Scope
# --------------------------------------------------------------------------- #

@pytest.mark.parametrize(
    ('relpath', 'expected'),
    [
        ('scripts/x.py', True),
        ('fused-memory/scripts/x.py', True),
        ('skills/a/b.sh', True),
        # Only a .py is excluded by its name; a shell test scaffold outside a
        # test directory is scanned, while one inside a test directory is not.
        ('scripts/test_x.sh', True),
        ('scripts/x_test.sh', True),
        ('orchestrator/tests/x.sh', False),
        ('orchestrator/tests/x.py', False),
        ('a/test/x.py', False),
        ('test_x.py', False),
        ('x_test.py', False),
        ('conftest.py', False),
        ('plans/a/x.py', False),
        ('x.yaml', False),
    ],
)
def test_in_scope(relpath: str, expected: bool) -> None:
    assert in_scope(relpath) is expected


# --------------------------------------------------------------------------- #
# (f) Allow-list keys
# --------------------------------------------------------------------------- #

def test_finding_keys_carry_no_line_and_number_a_repeat() -> None:
    findings = [
        Finding('a.py', 3, Family.RUNS_DB_PATH, 'x/runs.db'),
        Finding('a.py', 9, Family.RUNS_DB_PATH, 'x/runs.db'),
        Finding('b.py', 1, Family.MERGE_SUBJECT, 'Merge task/'),
    ]

    assert finding_keys(findings) == [
        f'a.py::{Family.RUNS_DB_PATH}::x/runs.db',
        f'a.py::{Family.RUNS_DB_PATH}::x/runs.db#2',
        f'b.py::{Family.MERGE_SUBJECT}::Merge task/',
    ]


# --------------------------------------------------------------------------- #
# Shell: literal lines
# --------------------------------------------------------------------------- #

_SEEDED_SH = 'synthetic/seeded.sh'
_SH_PREAMBLE = '#!/usr/bin/env bash\nset -euo pipefail\n'
_SH_LINE = 3

_SHELL_ROWS: tuple[tuple[str, Family, str], ...] = (
    ('escalation-queue', Family.ESCALATION_QUEUE_PATH, f'QUEUE_DIR="$ROOT/{_ESCALATIONS}"'),
    ('recon-queue', Family.RECONCILIATION_ESCALATION_QUEUE_PATH, f'Q="$ROOT/{_RECON_ESCALATIONS}"'),
    ('runs-db', Family.RUNS_DB_PATH, f'DB="${{1:-$ROOT/{_RUNS_DB}}}"'),
    ('runs-db-wal-sidecar', Family.RUNS_DB_PATH, f'rm -f "$D/{_RUNS_DB_NAME}-wal"'),
    ('tasks-db', Family.TASKS_DB_PATH, f'sqlite3 "$ROOT/{"/".join(_TASKS_DB_PARTS)}"'),
    ('scheduler-state', Family.SCHEDULER_STATE_JSON_PATH, f'cat "$D/{PurePosixPath(_SCHEDULER_STATE).name}"'),
    ('overrides-db', Family.SCHEDULER_OVERRIDES_DB_PATH, f'"$D/{_OVERRIDES_DB_NAME}"'),
    ('park-eviction-db', Family.PARK_EVICTION_REQUESTS_DB_PATH, f'"$D/{_PARK_EVICTION_DB_NAME}"'),
    ('merge-grep-vars', Family.MERGE_SUBJECT, f'--grep="{format_merge_subject("${branch}", "${MAIN_BRANCH}")}" \\'),
    ('merge-grep-branch-prefix', Family.MERGE_SUBJECT, f"--grep='^{_MERGE_HEAD}task/'"),
    *(
        (f'recon-stage-glob-{prefix.strip("-")}', Family.RECON_STAGE_PREFIX, f'case "$a" in {prefix}*)')
        for prefix in _RECON_PREFIXES
    ),
    *(
        (f'recon-stage-anchored-regex-{prefix.strip("-")}', Family.RECON_STAGE_PREFIX, f"grep '^{prefix}'")
        for prefix in _RECON_PREFIXES
    ),
    ('error-type-jq', Family.ERROR_TYPE_LITERAL, f"jq -e '.error_type == \"{McpErrorType.TASK_NOT_FOUND.value}\"'"),
    (
        'mcp-initialize-body',
        Family.MCP_INITIALIZE_HANDSHAKE,
        'body=\'{"jsonrpc":"2.0","method":"initialize","params":{"protocolVersion":"2025-03-26",'
        '"capabilities":{},"clientInfo":{"name":"x","version":"0"}}}\'',
    ),
    ('overrides-ddl', Family.OVERRIDE_STORE_DDL, "sqlite3 \"$db\" 'CREATE TABLE overrides (x)'"),
    ('sidecar-suffix-ls-files', Family.CAPABILITY_MANIFEST_SIDECAR_SUFFIX, f"git ls-files -- '*{SIDECAR_SUFFIX}'"),
    ('md-twin-suffix-path', Family.CAPABILITY_MANIFEST_MD_TWIN_SUFFIX, f'cat "$STEM{MD_TWIN_SUFFIX}"'),
    ('fleet-deploy-clock', Family.FLEET_STATE_PATH, f'CLOCK="$ROOT/{FLEET_DEPLOY_CLOCK.relpath}"'),
)


def _seeded_sh(line: str) -> str:
    return _SH_PREAMBLE + '    ' + line + '\n' + 'echo done\n'


def test_the_shell_table_covers_every_family() -> None:
    assert {row[1] for row in _SHELL_ROWS} == set(Family)


@pytest.mark.parametrize(('family', 'line'), [row[1:] for row in _SHELL_ROWS], ids=[row[0] for row in _SHELL_ROWS])
def test_a_seeded_shell_line_is_one_finding(family: Family, line: str) -> None:
    findings = shell_findings(_SEEDED_SH, _seeded_sh(line))

    assert findings == [Finding(_SEEDED_SH, _SH_LINE, family, line.strip())]


@pytest.mark.parametrize(('family', 'line'), [row[1:] for row in _SHELL_ROWS], ids=[row[0] for row in _SHELL_ROWS])
def test_a_shell_line_in_its_own_home_is_not_a_finding(family: Family, line: str) -> None:
    findings = shell_findings(HOMES[family], _seeded_sh(line))

    assert [finding for finding in findings if finding.family is family] == []


def test_a_shell_line_is_one_finding_per_family_however_often_it_matches() -> None:
    line = f'cp "$A/{_RUNS_DB}" "$B/{_RUNS_DB}"'

    assert shell_findings(_SEEDED_SH, _seeded_sh(line)) == [Finding(_SEEDED_SH, _SH_LINE, Family.RUNS_DB_PATH, line)]


@pytest.mark.parametrize(
    'text',
    [
        pytest.param(f'# QUEUE_DIR="$ROOT/{_ESCALATIONS}"\n', id='comment'),
        pytest.param(f'    # sqlite3 "$ROOT/{_RUNS_DB}"\n', id='indented-comment'),
        pytest.param(f'#!/opt/{_ESCALATIONS}/bash\n', id='shebang'),
        pytest.param(f'echo "reading {_RUNS_DB_NAME}"\n', id='store-name-without-separator'),
        pytest.param(f'cp "$D/{_RUNS_DB_NAME}.bak" .\n', id='store-name-continues-as-another-file'),
    ],
)
def test_a_shell_comment_or_bare_label_is_silent(text: str) -> None:
    assert shell_findings(_SEEDED_SH, text) == []


def test_a_shell_recon_queue_line_is_not_read_as_the_escalation_queue() -> None:
    findings = shell_findings(_SEEDED_SH, f'Q="$ROOT/{_RECON_ESCALATIONS}"\n')

    assert [finding.family for finding in findings] == [Family.RECONCILIATION_ESCALATION_QUEUE_PATH]


# --------------------------------------------------------------------------- #
# The whole-tree gate
# --------------------------------------------------------------------------- #

_REPO_ROOT = Path(__file__).resolve().parents[2]
_REGULAR_FILE_MODES = frozenset({'100644', '100755'})

#: Measured 2108 .py and 113 .sh in scope at task 6726's base; a sweep scanning
#: fewer than these floors is broken, not the tree.
_MIN_PY_FILES = 1500
_MIN_SH_FILES = 60


def _tracked_scope() -> list[str]:
    """Tracked regular .py/.sh files in scope; a symlink (mode 120000) is read through its target's own entry."""
    result = subprocess.run(
        ['git', '-C', str(_REPO_ROOT), 'ls-files', '-s', '-z', '--', '*.py', '*.sh'],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        pytest.fail(f'git ls-files failed (exit {result.returncode}) in {_REPO_ROOT}: {result.stderr.strip()}')
    scope = []
    for entry in result.stdout.split('\0'):
        meta, _, relpath = entry.partition('\t')
        if relpath and meta.split(' ', 1)[0] in _REGULAR_FILE_MODES and in_scope(relpath):
            scope.append(relpath)
    return scope


def _python_tree(relpath: str, records: dict[str, ParsedFile]) -> ast.Module:
    """The fixture's tree when it has one; otherwise read and parse here. An unparseable file raises, never skips."""
    record = records.get(relpath)
    if record is None:
        return ast.parse((_REPO_ROOT / relpath).read_text(encoding='utf-8'), filename=relpath)
    if record.syntax_error is not None:
        raise record.syntax_error
    assert record.tree is not None, relpath
    return record.tree


class _TreeScan(NamedTuple):
    scope: frozenset[str]
    py_files: int
    sh_files: int
    findings: list[Finding]
    keys: list[str]


@pytest.fixture(scope='module')
def tree_scan(first_party_tree: tuple[ParsedFile, ...]) -> _TreeScan:
    records = {record.relpath: record for record in first_party_tree}
    scope = _tracked_scope()
    findings: list[Finding] = []
    for relpath in scope:
        if relpath.endswith('.py'):
            findings.extend(python_findings(relpath, _python_tree(relpath, records)))
        else:
            findings.extend(shell_findings(relpath, (_REPO_ROOT / relpath).read_text(encoding='utf-8')))
    return _TreeScan(
        scope=frozenset(scope),
        py_files=sum(relpath.endswith('.py') for relpath in scope),
        sh_files=sum(relpath.endswith('.sh') for relpath in scope),
        findings=findings,
        keys=finding_keys(findings),
    )


def test_no_second_spelling_outside_its_home(tree_scan: _TreeScan) -> None:
    offenders = [
        describe(finding)
        for finding, key in zip(tree_scan.findings, tree_scan.keys, strict=True)
        if key not in DEBT_SITES
    ]
    new_keys = [key for key in tree_scan.keys if key not in DEBT_SITES]

    assert not offenders, (
        'A shared-leaf fact is spelled outside its home module:\n  '
        + '\n  '.join(offenders)
        + '\nDerive the fact from its home instead of spelling it again. If a site cannot move yet, '
        'add its key to tests/repo_guards/shared_leaf_spellings_allowlist.py::DEBT_SITES and give it a '
        'Debt(<live task or ticket>) disposition in SHARED_LEAF_SPELLING_DEBT in '
        'tests/repo_guards/test_repo_guards_governed_lists.py. Keys:\n  '
        + '\n  '.join(new_keys)
    )


def test_every_debt_site_is_still_spelled(tree_scan: _TreeScan) -> None:
    stale = sorted(set(DEBT_SITES) - set(tree_scan.keys))

    assert not stale, (
        'These DEBT_SITES keys no longer match a spelling in the tree, so their debt is paid:\n  '
        + '\n  '.join(stale)
        + '\nRemove each from tests/repo_guards/shared_leaf_spellings_allowlist.py::DEBT_SITES and its '
        'disposition from SHARED_LEAF_SPELLING_DEBT in tests/repo_guards/test_repo_guards_governed_lists.py.'
    )


def test_the_sweep_is_not_vacuous(tree_scan: _TreeScan) -> None:
    assert tree_scan.py_files >= _MIN_PY_FILES and tree_scan.sh_files >= _MIN_SH_FILES, (
        f'The sweep scanned {tree_scan.py_files} .py and {tree_scan.sh_files} .sh files, below the floors '
        f'{_MIN_PY_FILES} and {_MIN_SH_FILES}: the enumeration is broken, not the tree.'
    )


def test_every_home_is_a_tracked_in_scope_file(tree_scan: _TreeScan) -> None:
    missing = sorted({home for home in HOMES.values() if home not in tree_scan.scope})

    assert not missing, f'These family homes are not tracked in-scope files, so no exemption is real: {missing}'
