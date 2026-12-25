"""scripts/deploy/verify_host_observe.py: the stdlib observer the host checker ships over ssh."""

import dataclasses
import importlib.util
import json
import os
import pwd
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
from cli_subprocess_timeout import cli_timeout_from_env
from shared.sandbox.landlock import SYS_landlock_create_ruleset
from shared.sandbox.landlock_exec import LANDLOCK_CREATE_RULESET_VERSION
from shared.testing_mount_ns import BWRAP
from stand_in_daemon import fake_tool

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

OBSERVER = Path(__file__).resolve().parents[1] / 'deploy' / 'verify_host_observe.py'
OBSERVE_TIMEOUT = cli_timeout_from_env('VERIFY_HOST_OBSERVE_TEST_TIMEOUT')
USERNS_RESTRICTION = Path('/proc/sys/kernel/apparmor_restrict_unprivileged_userns')

ENVIRONMENT_FIELDS = {
    'time_zone', 'locale', 'locale_available', 'tzdata_legacy_installed', 'uv_version', 'node_version',
}


def _load_observer() -> Any:
    spec = importlib.util.spec_from_file_location('verify_host_observe_under_test', OBSERVER)
    assert spec is not None and spec.loader is not None, OBSERVER
    module: Any = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _env(home: Path) -> dict[str, str]:
    return {
        'HOME': str(home),
        'XDG_STATE_HOME': str(home / 'state'),
        'PATH': os.environ['PATH'],
        'LANG': os.environ.get('LANG', 'C.UTF-8'),
    }


def _observe(tmp_path: Path, *args: str) -> dict[str, Any]:
    proc = subprocess.run(
        [sys.executable, '-I', str(OBSERVER), *args],
        env=_env(tmp_path), cwd=tmp_path, capture_output=True, text=True,
        timeout=OBSERVE_TIMEOUT, check=False,
    )
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout)


def _git(*args: str) -> None:
    subprocess.run(['git', *args], check=True, capture_output=True, timeout=OBSERVE_TIMEOUT)


def _executable(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    path.chmod(0o755)
    return path


def _os_release() -> dict[str, str]:
    pairs = (line.split('=', 1) for line in Path('/etc/os-release').read_text().splitlines() if '=' in line)
    return {key: value.strip('"') for key, value in pairs}


@pytest.mark.large
def test_the_environment_facts_parse_back_strictly() -> None:
    observer = _load_observer()
    observed = dataclasses.asdict(observer.observe_environment(os.environ))
    assert set(observed) == ENVIRONMENT_FIELDS
    facts = observer.EnvironmentFacts.from_json(json.dumps(observed))
    assert dataclasses.asdict(facts) == observed
    with pytest.raises(ValueError, match='surplus'):
        observer.EnvironmentFacts.from_json(json.dumps({**observed, 'surplus': 1}))
    with pytest.raises(ValueError, match='uv_version'):
        observer.EnvironmentFacts.from_json(json.dumps({k: v for k, v in observed.items() if k != 'uv_version'}))


@pytest.mark.large
def test_the_environment_facts_are_probed_under_the_environment_given(tmp_path: Path) -> None:
    observer = _load_observer()

    def fronted(name: str, node_version: str, lang: str) -> dict[str, str]:
        bin_dir = fake_tool(tmp_path / name, 'node', node_version).parent
        inherited = {key: value for key, value in os.environ.items() if key != 'LC_ALL'}
        return {**inherited, 'PATH': f'{bin_dir}:{os.environ["PATH"]}', 'LANG': lang}

    daemon = observer.observe_environment(fronted('daemon', 'v22.23.4', 'en_US.UTF-8'))
    shell = observer.observe_environment(fronted('shell', 'v26.14.0', 'C.UTF-8'))

    assert (daemon.node_version, daemon.locale) == ('v22.23.4', 'en_US.UTF-8')
    assert (shell.node_version, shell.locale) == ('v26.14.0', 'C.UTF-8')


class TestAFullObservation:
    @pytest.fixture
    def observed(self, tmp_path: Path) -> dict[str, Any]:
        df = tmp_path / 'df'
        project = tmp_path / 'project'
        _git('init', '-q', str(df))
        _git('-C', str(df), 'config', 'receive.denyCurrentBranch', 'updateInstead')
        _executable(df / '.venv' / 'bin' / 'orchestrator', '#!/bin/sh\n')
        _git('init', '-q', str(project))
        (tmp_path / 'p.yaml').write_text('project_root: /srv/p\n')
        (tmp_path / 'q.yaml').write_text('project_root: /srv/q\n')
        wrapper = _executable(tmp_path / 'wrapper', '#!/bin/bash\n"$ORCH_GATE_BIN" "$@"\n')
        (tmp_path / '.claude').mkdir()
        (tmp_path / '.claude' / '.credentials.json').write_text('{}')
        return _observe(
            tmp_path,
            '--df-checkout', str(df),
            '--project-checkout', str(project),
            '--config-path', str(tmp_path / 'p.yaml'),
            '--config-path', str(tmp_path / 'q.yaml'),
            '--config-path', str(tmp_path / 'absent.yaml'),
            '--wrapper-path', str(wrapper),
            '--disk-path', str(tmp_path / 'df'),
        )

    def test_the_environment_facts_are_nested(self, observed: dict[str, Any]) -> None:
        assert set(observed['environment']) == ENVIRONMENT_FIELDS

    def test_config_files_are_reported_verbatim(self, observed: dict[str, Any], tmp_path: Path) -> None:
        assert observed['configs'] == {
            str(tmp_path / 'p.yaml'): 'project_root: /srv/p\n',
            str(tmp_path / 'q.yaml'): 'project_root: /srv/q\n',
            str(tmp_path / 'absent.yaml'): None,
        }

    def test_each_checkouts_receive_setting_is_reported(self, observed: dict[str, Any], tmp_path: Path) -> None:
        assert observed['checkouts'] == {
            str(tmp_path / 'df'): {'exists': True, 'receive_deny_current_branch': 'updateInstead'},
            str(tmp_path / 'project'): {'exists': True, 'receive_deny_current_branch': None},
        }
        assert observed['df_orchestrator_executable'] is True

    def test_the_wrapper_is_read_and_probed_through_orch_gate_bin(
        self, observed: dict[str, Any], tmp_path: Path,
    ) -> None:
        assert observed['wrapper_text'] == (tmp_path / 'wrapper').read_text()
        assert observed['wrapper_probe_stdout'] == 'gate-identity'
        assert observed['wrapper_probe_rc'] == 0

    def test_an_agent_credential_file_is_detected(self, observed: dict[str, Any]) -> None:
        assert observed['credentials_present'] is True

    def test_capacity_facts_are_numbers(self, observed: dict[str, Any]) -> None:
        for key in ('mem_available_kib', 'swap_total_kib', 'disk_free_gib', 'landlock_abi'):
            assert type(observed[key]) is int, key
        assert isinstance(observed['sync_write_ms'], float)
        assert observed['sync_write_ms'] >= 0
        assert observed['kernel_release'] == os.uname().release

    def test_identity_facts_match_this_process(self, observed: dict[str, Any]) -> None:
        assert observed['uid'] == os.getuid()
        assert observed['user'] == pwd.getpwuid(os.getuid()).pw_name
        os_release = _os_release()
        assert observed['os_id'] == os_release['ID']
        assert observed['os_version_id'] == os_release.get('VERSION_ID')

    @pytest.mark.large
    def test_the_bwrap_probe_reports_what_running_it_here_returns(self, observed: dict[str, Any]) -> None:
        try:
            local = subprocess.run(
                list(_load_observer().BWRAP_PROBE), stdin=subprocess.DEVNULL, capture_output=True,
                text=True, timeout=OBSERVE_TIMEOUT, check=False,
            )
        except OSError:
            local_rc, local_stderr = None, None
        else:
            local_rc, local_stderr = local.returncode, local.stderr.strip() or None
        assert observed['bwrap_probe_rc'] == local_rc
        assert observed['bwrap_probe_stderr'] == local_stderr

    def test_the_bwrap_probe_reports_an_exit_code_exactly_when_bwrap_is_runnable(
        self, observed: dict[str, Any],
    ) -> None:
        if os.access(_load_observer().BWRAP_PROBE[0], os.X_OK):
            assert type(observed['bwrap_probe_rc']) is int
        else:
            assert observed['bwrap_probe_rc'] is None
            assert observed['bwrap_probe_stderr'] is None
        if observed['bwrap_probe_rc'] == 0:
            assert observed['bwrap_probe_stderr'] is None

    def test_the_userns_restriction_is_read_from_proc(self, observed: dict[str, Any]) -> None:
        expected = USERNS_RESTRICTION.read_text().strip() if USERNS_RESTRICTION.exists() else None
        assert observed['apparmor_restrict_unprivileged_userns'] == expected

    def test_the_json_parses_back_into_host_facts(self, observed: dict[str, Any]) -> None:
        facts = _load_observer().HostFacts.from_json(json.dumps(observed))
        assert dataclasses.asdict(facts) == observed


def test_missing_paths_are_reported_not_raised(tmp_path: Path) -> None:
    gone = tmp_path / 'gone'
    observed = _observe(
        tmp_path,
        '--df-checkout', str(gone / 'df'),
        '--project-checkout', str(gone / 'project'),
        '--config-path', str(gone / 'p.yaml'),
        '--wrapper-path', str(gone / 'wrapper'),
        '--disk-path', str(gone / 'df'),
    )
    assert observed['checkouts'] == {
        str(gone / 'df'): {'exists': False, 'receive_deny_current_branch': None},
        str(gone / 'project'): {'exists': False, 'receive_deny_current_branch': None},
    }
    assert observed['configs'] == {str(gone / 'p.yaml'): None}
    assert observed['df_orchestrator_executable'] is False
    assert observed['wrapper_text'] is None
    assert observed['wrapper_probe_stdout'] is None
    assert observed['credentials_present'] is False
    assert type(observed['disk_free_gib']) is int


def test_the_landlock_probe_mirrors_the_orchestrators_constants() -> None:
    observer = _load_observer()
    assert observer.SYS_landlock_create_ruleset == SYS_landlock_create_ruleset
    assert observer.LANDLOCK_CREATE_RULESET_VERSION == LANDLOCK_CREATE_RULESET_VERSION


def test_the_bwrap_probe_runs_the_binary_the_apparmor_profile_attaches_to() -> None:
    observer = _load_observer()
    assert observer.BWRAP_PROBE[0] == str(BWRAP)
