"""scripts/falkordb_soak_container.py: private FalkorDB containers for the 6.2.1-redis soak (task 12459).

FakeDocker answers the harness's docker and redis-cli commands from a small
model of containers. Each boot answers PING with ``refused_polls`` connection
refusals, then ``loading_polls`` LOADING replies, then PONG; a boot told to
crash leaves ``running`` after ``exit_after_polls`` polls and logs a crash
line. ``docker create`` takes its boots from the plan the fake was built with;
every later start, restart or kill moves the container to its next boot. Like
redis-cli 8.x, an error reply arrives on stdout with exit 0. FakeClock stands
in for time.
"""

import dataclasses
import json
import os
import subprocess
import tempfile
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

import pytest
from falkordb_aof_gate import CommandResult
from falkordb_soak_container import (
    PRIVATE_NAME_PREFIX,
    NotAPrivateContainer,
    OutcomeKind,
    StartOutcome,
    main,
    require_private_name,
    wait_until_served,
)
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

# medium: the fake runs the harness's own config-write scripts under a real sh.
pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT)]

NAME = "falkordb-soak-12459-v621"
IMAGE = "falkordb/falkordb@sha256:50f95836dbd6b6624f407ffdf1372dfc076bd0c57588a7eb3c610345a431dc0c"
IMAGE_ID = "sha256:7bf6fde3f92b8914558575fad404f8acbb6ce6da5ebec54daf2b15e0334e1bc0"
HOST_PORT = 32771
LOADING = "LOADING Redis is loading the dataset in memory"
REFUSED = "Could not connect to Redis at 127.0.0.1:6379: Connection refused"
CRASH_LINE = "1:M 02 Dec 2026 14:00:00.000 # Redis 8.2.2 crashed by signal: 11, si_code: 1"
MANIFEST_PATH = "/var/lib/falkordb/data/appendonlydir/appendonly.aof.manifest"
MANIFEST = (
    "file appendonly.aof.1.base.rdb seq 1 type b\n"
    "file appendonly.aof.1.incr.aof seq 1 type i startoffset 0\n"
)
REWRITTEN_MANIFEST = (
    "file appendonly.aof.2.base.rdb seq 2 type b\n"
    "file appendonly.aof.2.incr.aof seq 2 type i startoffset 0\n"
)
REDIS_ARGS = "--appendonly yes --appendfsync everysec"
OWNER_TASK = "14521"
EXPIRES_AT = "2026-12-22T12:00:00+00:00"
OWNER_LABELS = ("--label", f"dark-factory.soak.owner-task={OWNER_TASK}",
                "--label", f"dark-factory.soak.expires-at={EXPIRES_AT}")
NETWORK = "falkordb-soak-14521-net"
SOAK_CONFIG = "/var/lib/falkordb/soak-replica.conf"
FALKORDB_ARGS = "MAX_QUEUED_QUERIES 25 TIMEOUT 30000 RESULTSET_SIZE 10000"
POLL_SECS = 2


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, secs: float) -> None:
        self.now += secs


@dataclasses.dataclass
class Boot:
    """How one boot of a container behaves; ``manifest`` replaces the AOF manifest when the boot begins."""

    loading_polls: int = 0
    exit_after_polls: int | None = None
    exit_code: int = 139
    oom_killed: bool = False
    refused_polls: int = 1
    manifest: str | None = None


@dataclasses.dataclass
class FakeContainer:
    boots: list[Boot]
    status: str = "running"
    boot_index: int = 0
    exit_code: int = 0
    oom_killed: bool = False
    polls: int = 0
    manifest: str = MANIFEST
    logs: list[str] = dataclasses.field(default_factory=list)
    env: dict[str, str] = dataclasses.field(default_factory=dict)
    network: str | None = None
    files: dict[str, str] = dataclasses.field(default_factory=dict)
    config_file_override: str | None = None
    labels: dict[str, str] | None = None
    # Replication model: a REPLICAOF link comes up after ``link_polls`` INFO replication reads; once up, the
    # replica's offset lags the master's for ``lag_reads`` more reads. Linking bumps the MASTER's sync_full
    # or sync_partial_ok, as this container's ``resync`` says.
    role: str = "master"
    master_host: str | None = None
    link_polls: int = 2
    link_reads_left: int = 0
    lag_reads: int = 0
    lag_reads_left: int = 0
    resync: str = "full"
    repl_offset: int = 5000
    sync_full: int = 0
    sync_partial_ok: int = 0
    keys: int = 0
    flushall_leaves: int = 0
    exit_after_info_reads: int | None = None
    info_reads: int = 0

    @property
    def config_file(self) -> str:
        """redis-server reads a leading non-option argument as its config file; INFO server reports it."""
        if self.config_file_override is not None:
            return self.config_file_override
        tokens = self.env.get("REDIS_ARGS", "").split()
        return tokens[0] if tokens and not tokens[0].startswith("--") else ""

    @property
    def boot(self) -> Boot:
        return self.boots[min(self.boot_index, len(self.boots) - 1)]

    def start(self) -> None:
        self.boot_index += 1
        self.status, self.polls, self.exit_code, self.oom_killed = "running", 0, 0, False
        if self.boot.manifest is not None:
            self.manifest = self.boot.manifest
        self.logs.append("1:M * Ready to accept connections tcp")

    def kill(self) -> None:
        self.status, self.exit_code = "exited", 137


class FakeDocker:
    """``containers`` are already running on their first boot; ``planned`` ones come into being on
    ``docker create`` and run their first boot on ``docker start``."""

    def __init__(self, containers: dict[str, list[Boot]] | None = None,
                 planned: dict[str, list[Boot]] | None = None) -> None:
        self.containers = {name: FakeContainer(list(boots)) for name, boots in (containers or {}).items()}
        self.planned = dict(planned or {})
        self.commands: list[tuple[str, ...]] = []
        self.networks: dict[str, tuple[str, ...]] = {}
        self.config_file_overrides: dict[str, str] = {}
        self.exit_on_start: dict[str, int] = {}

    def issued(self, *prefix: str) -> list[tuple[str, ...]]:
        return [command for command in self.commands if command[:len(prefix)] == prefix]

    def __call__(self, argv: Sequence[str]) -> CommandResult:
        command = tuple(argv)
        self.commands.append(command)
        verb = command[1]
        if command[:4] == ("docker", "inspect", "--format", "{{json .State}}"):
            return self._inspect_state(command[4])
        if command[:4] == ("docker", "inspect", "--format", "{{.Image}}"):
            return CommandResult(0, IMAGE_ID + "\n", "")
        if command[:4] == ("docker", "inspect", "--format", "{{json .Config.Labels}}"):
            return CommandResult(0, json.dumps(self.containers[command[4]].labels) + "\n", "")
        if command[:4] == ("docker", "ps", "-a", "--filter"):
            return self._ps(command[4:])
        if verb == "exec":
            return self._exec(command[2], command[3:])
        if verb == "create":
            return self._create(command)
        if verb == "cp":
            return self._cp(command[2], command[3])
        if verb == "network":
            return self._network(command[2:])
        if verb == "start":
            if self.containers[command[2]].status != "running":
                self.containers[command[2]].start()
            if command[2] in self.exit_on_start:
                self.containers[command[2]].status = "exited"
                self.containers[command[2]].exit_code = self.exit_on_start[command[2]]
            return CommandResult(0, command[2] + "\n", "")
        if command[:4] == ("docker", "restart", "-t", "10"):
            self.containers[command[4]].start()
            return CommandResult(0, command[4] + "\n", "")
        if verb == "kill":
            return self._kill(command[2])
        if command[:3] == ("docker", "port", NAME) and command[3:] == ("6379/tcp",):
            return CommandResult(0, f"127.0.0.1:{HOST_PORT}\n", "")
        if verb == "logs":
            return CommandResult(0, "\n".join(self.containers[command[2]].logs) + "\n", "")
        if verb == "rm":
            return CommandResult(0, command[-1] + "\n", "")
        raise AssertionError(f"unexpected command {command!r}")

    def _create(self, command: tuple[str, ...]) -> CommandResult:
        name = command[command.index("--name") + 1]
        env = _flag_pairs(command, "-e")
        labels = _flag_pairs(command, "--label")
        network = command[command.index("--network") + 1] if "--network" in command else None
        if network is not None and network not in self.networks:
            return CommandResult(1, "", f"Error response from daemon: network {network} not found")
        self.containers[name] = FakeContainer(self.planned.pop(name), status="created", boot_index=-1, env=env,
                                              network=network, labels=labels or None,
                                              config_file_override=self.config_file_overrides.get(name))
        return CommandResult(0, "c0ffee\n", "")

    def _ps(self, args: tuple[str, ...]) -> CommandResult:
        """Like docker, a name filter matches any name that CONTAINS the value."""
        key, _, value = args[0].partition("=")
        assert key == "name" and args[1:] == ("--format", "{{.Names}}"), args
        return CommandResult(0, "".join(f"{name}\n" for name in self.containers if value in name), "")

    def _cp(self, source: str, dest: str) -> CommandResult:
        """Like docker cp, it works whether or not the container is running."""
        source_name, source_colon, source_path = source.partition(":")
        if source_colon:
            return self._cp_out(self.containers[source_name], source_path, Path(dest))
        name, colon, path = dest.partition(":")
        if colon and not source.endswith("/."):
            self.containers[name].files[path] = Path(source).read_text()
        return CommandResult(0, "", "")

    @staticmethod
    def _cp_out(container: FakeContainer, source_path: str, dest: Path) -> CommandResult:
        assert source_path.endswith("/."), source_path
        directory = source_path[:-1]
        held = {path[len(directory):]: text for path, text in container.files.items() if path.startswith(directory)}
        if not held:
            return CommandResult(1, "", f"Error response from daemon: Could not find the file {source_path}\n")
        for relative, text in held.items():
            (dest / relative).parent.mkdir(parents=True, exist_ok=True)
            (dest / relative).write_text(text)
        return CommandResult(0, "", "")

    def _network(self, args: tuple[str, ...]) -> CommandResult:
        if args[0] == "create":
            self.networks[args[-1]] = args[1:-1]
            return CommandResult(0, "n0ffee\n", "")
        if args[0] == "rm":
            self.networks.pop(args[1], None)
            return CommandResult(0, args[1] + "\n", "")
        raise AssertionError(f"unexpected network command {args!r}")

    def _inspect_state(self, name: str) -> CommandResult:
        container = self.containers.get(name)
        if container is None:
            return CommandResult(1, "", f"Error: No such object: {name}")
        state = {"Status": container.status, "ExitCode": container.exit_code, "OOMKilled": container.oom_killed}
        return CommandResult(0, json.dumps(state) + "\n", "")

    def _kill(self, name: str) -> CommandResult:
        container = self.containers[name]
        if container.status != "running":
            return CommandResult(1, "", f"Error response from daemon: cannot kill container: {name}: "
                                        "container is not running")
        container.kill()
        return CommandResult(0, name + "\n", "")

    def _exec(self, name: str, args: tuple[str, ...]) -> CommandResult:
        container = self.containers[name]
        if container.status != "running":
            return CommandResult(1, "", f"Error response from daemon: container {name} is not running")
        if args == ("cat", MANIFEST_PATH):
            return CommandResult(0, container.manifest, "")
        if args == ("redis-cli", "PING"):
            return self._ping(container)
        if args == ("redis-cli", "INFO", "server"):
            return CommandResult(0, f"# Server\r\nredis_version:7.4.2\r\nconfig_file:{container.config_file}\r\n", "")
        if args == ("redis-cli", "INFO", "replication"):
            return self._info_replication(name, container)
        if args == ("redis-cli", "INFO", "stats"):
            return CommandResult(0, _info("Stats", sync_full=container.sync_full,
                                          sync_partial_ok=container.sync_partial_ok), "")
        if args[:2] == ("redis-cli", "REPLICAOF"):
            return self._replicaof(container, args[2:])
        if args == ("redis-cli", "FLUSHALL"):
            if container.role != "master":
                return CommandResult(0, "READONLY You can't write against a read only replica.\n", "")
            container.keys = container.flushall_leaves
            return CommandResult(0, "OK\n", "")
        if args == ("redis-cli", "DBSIZE"):
            return CommandResult(0, f"{container.keys}\n", "")
        if args[0] == "cat" and len(args) == 2:
            if args[1] not in container.files:
                return CommandResult(1, "", f"cat: can't open '{args[1]}': No such file or directory\n")
            return CommandResult(0, container.files[args[1]], "")
        if args[:2] == ("sh", "-c"):
            return self._sh(container, args[2], args[3:])
        raise AssertionError(f"unexpected exec {args!r}")

    def _sh(self, container: FakeContainer, script: str, positional: tuple[str, ...]) -> CommandResult:
        """Run the harness's own script under a real sh, with the container paths mapped to host files."""
        with tempfile.TemporaryDirectory(prefix="fake-docker-sh-") as sh_dir:
            mapped = {path: Path(sh_dir) / str(index) for index, path in enumerate(container.files)}
            for path, host in mapped.items():
                host.write_text(container.files[path])
            assert all(arg in mapped or not arg.startswith("/") for arg in positional), positional
            host_args = [str(mapped.get(arg, arg)) for arg in positional]
            done = subprocess.run(["sh", "-c", script, *host_args], capture_output=True, text=True, timeout=10)
            for path, host in mapped.items():
                container.files[path] = host.read_text()
        return CommandResult(done.returncode, done.stdout, done.stderr)

    def _replicaof(self, container: FakeContainer, args: tuple[str, ...]) -> CommandResult:
        if args == ("NO", "ONE"):
            container.role, container.master_host = "master", None
            return CommandResult(0, "OK\n", "")
        host, port = args
        assert port == "6379", args
        container.role, container.master_host = "slave", host
        container.link_reads_left, container.lag_reads_left = container.link_polls, container.lag_reads
        return CommandResult(0, "OK\n", "")

    def _info_replication(self, name: str, container: FakeContainer) -> CommandResult:
        container.info_reads += 1
        if container.exit_after_info_reads is not None and container.info_reads >= container.exit_after_info_reads:
            container.status, container.exit_code = "exited", 139
            return CommandResult(1, "", "Error: server closed the connection")
        if container.role == "master":
            replicas = sum(other.role == "slave" and other.master_host == name for other in self.containers.values())
            return CommandResult(0, _info("Replication", role="master", connected_slaves=replicas,
                                          master_repl_offset=container.repl_offset), "")
        master = self.containers.get(container.master_host or "")
        if container.link_reads_left > 0:
            container.link_reads_left -= 1
            if container.link_reads_left == 0 and master is not None:
                self._link(container, master)
        up = container.link_reads_left == 0 and master is not None
        offset = master.repl_offset if up and master is not None else 0
        if up and container.lag_reads_left > 0:
            container.lag_reads_left -= 1
            offset -= 100
        return CommandResult(0, _info(
            "Replication", role="slave", master_host=container.master_host, master_port=6379,
            master_link_status="up" if up else "down", master_sync_in_progress=0 if up else 1,
            slave_repl_offset=offset, master_repl_offset=offset, connected_slaves=0), "")

    @staticmethod
    def _link(replica: FakeContainer, master: FakeContainer) -> None:
        if replica.resync == "full":
            master.sync_full += 1
            replica.keys = master.keys
        else:
            master.sync_partial_ok += 1

    def _ping(self, container: FakeContainer) -> CommandResult:
        boot = container.boot
        container.polls += 1
        if boot.exit_after_polls is not None and container.polls >= boot.exit_after_polls:
            container.status, container.exit_code, container.oom_killed = "exited", boot.exit_code, boot.oom_killed
            container.logs.append(CRASH_LINE)
            return CommandResult(1, "", "Error: server closed the connection")
        if container.polls <= boot.refused_polls:
            return CommandResult(1, "", REFUSED + "\n")
        if container.polls <= boot.refused_polls + boot.loading_polls:
            return CommandResult(0, LOADING + "\n", "")
        return CommandResult(0, "PONG\n", "")


def _info(section: str, **fields: object) -> str:
    return f"# {section}\r\n" + "".join(f"{key}:{value}\r\n" for key, value in fields.items())


def _wait(docker: FakeDocker, clock: FakeClock, deadline_secs: float = 120) -> StartOutcome:
    return wait_until_served(docker, NAME, deadline_secs, clock=clock.monotonic, sleep=clock.sleep,
                             poll_secs=POLL_SECS)


def _main(docker: FakeDocker, clock: FakeClock, *argv: str) -> int:
    return main([*argv, "--poll-secs", str(POLL_SECS)], run=docker, clock=clock.monotonic, sleep=clock.sleep)


def _record(path: Path) -> dict:
    return json.loads(path.read_text())


class TestRequirePrivateName:
    def test_accepts_a_soak_name(self) -> None:
        assert require_private_name(NAME) == NAME

    @pytest.mark.parametrize("name", [
        "docker-falkordb-1",
        "docker-falkordb-scratch-1",
        "falkordb-soak",
        PRIVATE_NAME_PREFIX,
        "my-falkordb-soak-12459",
        "/falkordb-soak-12459",
        "",
    ])
    def test_refuses_any_other_name_naming_value_and_prefix(self, name: str) -> None:
        with pytest.raises(NotAPrivateContainer) as raised:
            require_private_name(name)
        message = str(raised.value)
        assert repr(name) in message
        assert PRIVATE_NAME_PREFIX in message


class TestWaitUntilServed:
    def test_served_after_refusals_and_loading_replies(self) -> None:
        clock = FakeClock()
        docker = FakeDocker({NAME: [Boot(loading_polls=3, refused_polls=1)]})

        outcome = _wait(docker, clock)

        assert outcome.kind is OutcomeKind.SERVED
        assert outcome.seconds == 4 * POLL_SECS
        assert outcome.last_reply == "PONG"
        assert outcome.exit_code is None
        assert outcome.oom_killed is None

    def test_served_at_once_takes_no_time(self) -> None:
        clock = FakeClock()
        docker = FakeDocker({NAME: [Boot(refused_polls=0)]})

        outcome = _wait(docker, clock)

        assert (outcome.kind, outcome.seconds) == (OutcomeKind.SERVED, 0)

    def test_exited_carries_exit_code_and_oom_flag(self) -> None:
        clock = FakeClock()
        docker = FakeDocker({NAME: [Boot(loading_polls=10, exit_after_polls=3, exit_code=139)]})

        outcome = _wait(docker, clock)

        assert outcome.kind is OutcomeKind.EXITED
        assert (outcome.exit_code, outcome.oom_killed) == (139, False)
        assert outcome.status == "exited"
        assert outcome.seconds == 3 * POLL_SECS

    def test_exited_by_oom_kill(self) -> None:
        clock = FakeClock()
        docker = FakeDocker({NAME: [
            Boot(loading_polls=10, exit_after_polls=2, exit_code=137, oom_killed=True)]})

        outcome = _wait(docker, clock)

        assert outcome.kind is OutcomeKind.EXITED
        assert (outcome.exit_code, outcome.oom_killed) == (137, True)

    def test_stalled_when_the_deadline_passes_with_the_last_reply(self) -> None:
        clock = FakeClock()
        docker = FakeDocker({NAME: [Boot(loading_polls=1000)]})

        outcome = _wait(docker, clock, deadline_secs=10)

        assert outcome.kind is OutcomeKind.STALLED
        assert outcome.last_reply == LOADING
        assert outcome.seconds >= 10
        assert outcome.exit_code is None

    def test_only_reads_the_container(self) -> None:
        clock = FakeClock()
        docker = FakeDocker({NAME: [Boot(loading_polls=2)]})

        _wait(docker, clock)

        assert {command[:2] for command in docker.commands} == {("docker", "inspect"), ("docker", "exec")}
        assert all(NAME in command for command in docker.commands)

    def test_outcome_is_frozen_with_an_enum_kind(self) -> None:
        clock = FakeClock()
        outcome = _wait(FakeDocker({NAME: [Boot()]}), clock)

        assert isinstance(outcome.kind, OutcomeKind)
        field = "kind"
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(outcome, field, OutcomeKind.STALLED)


def _start_argv(out: Path, *extra: str, name: str = NAME, expires_at: str = EXPIRES_AT) -> list[str]:
    return ["start", "--name", name, "--image", IMAGE, "--redis-args", REDIS_ARGS,
            "--falkordb-args", FALKORDB_ARGS, "--owner-task", OWNER_TASK, "--expires-at", expires_at,
            "--deadline-secs", "600", "--out", str(out), *extra]


class TestStart:
    def test_refuses_a_non_private_name_before_any_docker_command(self, tmp_path: Path) -> None:
        docker = FakeDocker()

        rc = _main(docker, FakeClock(), *_start_argv(tmp_path / "rec.json", name="docker-falkordb-1"))

        assert rc != 0
        assert docker.commands == []
        assert not (tmp_path / "rec.json").exists()

    def test_creates_copies_starts_and_records_a_served_boot(self, tmp_path: Path) -> None:
        clock = FakeClock()
        docker = FakeDocker(planned={NAME: [Boot(loading_polls=4)]})
        data = tmp_path / "copy"
        out = tmp_path / "rec.json"

        rc = _main(docker, clock, *_start_argv(out, "--data", str(data)))

        assert rc == 0
        assert docker.commands[:3] == [
            ("docker", "create", "--name", NAME, "--restart", "no", "--memory", "16g", *OWNER_LABELS,
             "-p", "127.0.0.1::6379", "-e", f"REDIS_ARGS={REDIS_ARGS}", "-e", f"FALKORDB_ARGS={FALKORDB_ARGS}",
             IMAGE),
            ("docker", "cp", f"{data}/.", f"{NAME}:/var/lib/falkordb/data/"),
            ("docker", "start", NAME),
        ]
        record = _record(out)
        assert {key: record[key] for key in ("name", "image", "image_id", "host_port")} == {
            "name": NAME, "image": IMAGE, "image_id": IMAGE_ID, "host_port": HOST_PORT}
        assert record["outcome"]["kind"] == "served"
        assert record["seconds"] == record["outcome"]["seconds"] == 5 * POLL_SECS

    def test_without_data_copies_nothing(self, tmp_path: Path) -> None:
        docker = FakeDocker(planned={NAME: [Boot()]})

        rc = _main(docker, FakeClock(), *_start_argv(tmp_path / "rec.json", "--memory", "8g"))

        assert rc == 0
        assert docker.issued("docker", "cp") == []
        assert docker.commands[0][6:8] == ("--memory", "8g")

    def test_a_boot_that_exits_is_recorded_and_fails_the_command(self, tmp_path: Path) -> None:
        docker = FakeDocker(planned={NAME: [Boot(loading_polls=10, exit_after_polls=3)]})
        out = tmp_path / "rec.json"

        rc = _main(docker, FakeClock(), *_start_argv(out))

        assert rc == 1
        record = _record(out)
        assert record["outcome"]["kind"] == "exited"
        assert record["outcome"]["exit_code"] == 139
        assert record["host_port"] is None
        assert docker.issued("docker", "port") == []

    def test_labels_the_container_with_its_owner_and_expiry_and_records_both(self, tmp_path: Path) -> None:
        docker = FakeDocker(planned={NAME: [Boot()]})
        out = tmp_path / "rec.json"

        rc = _main(docker, FakeClock(), *_start_argv(out))

        assert rc == 0
        create = docker.issued("docker", "create")[0]
        assert create[8:12] == OWNER_LABELS
        record = _record(out)
        assert (record["owner_task"], record["expires_at"]) == (int(OWNER_TASK), EXPIRES_AT)

    @pytest.mark.parametrize("expires_at", ["2026-12-22T12:00:00", "next tuesday", ""])
    def test_an_expiry_without_an_offset_or_unparseable_exits_2_before_any_docker_command(
            self, tmp_path: Path, expires_at: str) -> None:
        docker = FakeDocker(planned={NAME: [Boot()]})
        out = tmp_path / "rec.json"

        rc = _main(docker, FakeClock(), *_start_argv(out, expires_at=expires_at))

        assert rc == 2
        assert docker.commands == []
        assert not out.exists()

    @pytest.mark.parametrize("option", ["--owner-task", "--expires-at"])
    def test_owner_task_and_expiry_are_required(self, tmp_path: Path, option: str) -> None:
        argv = _start_argv(tmp_path / "rec.json")
        at = argv.index(option)
        del argv[at:at + 2]
        docker = FakeDocker(planned={NAME: [Boot()]})

        with pytest.raises(SystemExit) as raised:
            _main(docker, FakeClock(), *argv)

        assert raised.value.code == 2
        assert docker.commands == []

    def test_a_pair_member_joins_the_network_and_boots_from_an_empty_soak_config(self, tmp_path: Path) -> None:
        docker = FakeDocker(planned={NAME: [Boot()]})
        docker.networks[NETWORK] = ()
        out = tmp_path / "rec.json"

        rc = _main(docker, FakeClock(), *_start_argv(out, "--network", NETWORK))

        assert rc == 0
        create = docker.issued("docker", "create")[0]
        assert create[create.index("--network") + 1] == NETWORK
        assert f"REDIS_ARGS={SOAK_CONFIG} {REDIS_ARGS}" in create
        copies = [c for c in docker.issued("docker", "cp") if c[3] == f"{NAME}:{SOAK_CONFIG}"]
        assert len(copies) == 1
        assert docker.commands.index(copies[0]) < docker.commands.index(("docker", "start", NAME))
        assert docker.containers[NAME].files[SOAK_CONFIG] == ""
        assert not SOAK_CONFIG.startswith("/var/lib/falkordb/data/")
        record = _record(out)
        assert (record["network"], record["redis_args"], record["config_file"]) == (NETWORK, REDIS_ARGS, SOAK_CONFIG)

    def test_a_pair_member_whose_server_read_another_config_fails_and_records_it(self, tmp_path: Path) -> None:
        docker = FakeDocker(planned={NAME: [Boot()]})
        docker.networks[NETWORK] = ()
        docker.config_file_overrides[NAME] = ""
        out = tmp_path / "rec.json"

        rc = _main(docker, FakeClock(), *_start_argv(out, "--network", NETWORK))

        assert rc == 1
        record = _record(out)
        assert record["outcome"]["kind"] == "served"
        assert record["config_file"] == ""

    def test_a_single_server_gets_no_network_and_no_soak_config(self, tmp_path: Path) -> None:
        docker = FakeDocker(planned={NAME: [Boot()]})
        out = tmp_path / "rec.json"

        rc = _main(docker, FakeClock(), *_start_argv(out))

        assert rc == 0
        create = docker.issued("docker", "create")[0]
        assert "--network" not in create
        assert f"REDIS_ARGS={REDIS_ARGS}" in create
        assert docker.issued("docker", "cp") == []
        assert _record(out)["network"] is None

    @pytest.mark.parametrize("network", ["docker-falkordb-net", "bridge", "host", "my-falkordb-soak-net",
                                         PRIVATE_NAME_PREFIX])
    def test_refuses_a_non_private_network_before_any_docker_command(self, tmp_path: Path, network: str) -> None:
        docker = FakeDocker(planned={NAME: [Boot()]})
        out = tmp_path / "rec.json"

        rc = _main(docker, FakeClock(), *_start_argv(out, "--network", network))

        assert rc != 0
        assert docker.commands == []
        assert not out.exists()


NOW = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)


def _expired(docker: FakeDocker, out: Path) -> int:
    return main(["expired", "--out", str(out)], run=docker, now=lambda: NOW)


def _owned(expires_at: str, owner_task: str = OWNER_TASK) -> dict[str, str]:
    return {"dark-factory.soak.owner-task": owner_task, "dark-factory.soak.expires-at": expires_at}


class TestExpired:
    def test_lists_a_private_container_past_its_expiry(self, tmp_path: Path) -> None:
        docker = FakeDocker({NAME: [Boot()]})
        docker.containers[NAME].labels = _owned("2026-12-20T11:59:59+00:00")
        out = tmp_path / "rec.json"

        rc = _expired(docker, out)

        assert rc == 1
        record = _record(out)
        assert record["now"] == NOW.isoformat()
        assert record["containers"] == [{"name": NAME, "state": "expired", "owner_task": int(OWNER_TASK),
                                         "expires_at": "2026-12-20T11:59:59+00:00"}]

    def test_a_container_not_yet_expired_is_not_listed(self, tmp_path: Path) -> None:
        docker = FakeDocker({NAME: [Boot()]})
        docker.containers[NAME].labels = _owned("2026-12-20T13:00:00+01:00")
        out = tmp_path / "rec.json"

        rc = _expired(docker, out)

        assert rc == 0
        assert _record(out)["containers"] == []

    def test_an_expiry_in_another_offset_is_compared_as_an_instant(self, tmp_path: Path) -> None:
        docker = FakeDocker({NAME: [Boot()]})
        docker.containers[NAME].labels = _owned("2026-12-20T12:30:00+01:00")
        out = tmp_path / "rec.json"

        rc = _expired(docker, out)

        assert rc == 1
        assert [entry["state"] for entry in _record(out)["containers"]] == ["expired"]

    @pytest.mark.parametrize("labels", [None, {}, {"dark-factory.soak.owner-task": OWNER_TASK}])
    def test_a_private_container_with_no_expiry_label_is_listed_unlabelled(
            self, tmp_path: Path, labels: dict[str, str] | None) -> None:
        docker = FakeDocker({NAME: [Boot()]})
        docker.containers[NAME].labels = labels
        out = tmp_path / "rec.json"

        rc = _expired(docker, out)

        assert rc == 1
        [entry] = _record(out)["containers"]
        assert (entry["name"], entry["state"], entry["expires_at"]) == (NAME, "unlabelled", None)

    @pytest.mark.parametrize("expires_at", ["soon", "2026-12-20T11:00:00", ""])
    def test_an_unparseable_or_offsetless_expiry_is_listed_unreadable(self, tmp_path: Path, expires_at: str) -> None:
        docker = FakeDocker({NAME: [Boot()]})
        docker.containers[NAME].labels = _owned(expires_at)
        out = tmp_path / "rec.json"

        rc = _expired(docker, out)

        assert rc == 1
        [entry] = _record(out)["containers"]
        assert (entry["state"], entry["expires_at"]) == ("unreadable", expires_at)

    def test_names_that_merely_contain_the_prefix_are_never_listed_or_inspected(self, tmp_path: Path) -> None:
        docker = FakeDocker({"my-falkordb-soak-x": [Boot()], "docker-falkordb-1": [Boot()]})
        out = tmp_path / "rec.json"

        rc = _expired(docker, out)

        assert rc == 0
        assert _record(out)["containers"] == []
        assert docker.issued("docker", "inspect") == []

    def test_issues_only_ps_and_label_inspects(self, tmp_path: Path) -> None:
        docker = FakeDocker({NAME: [Boot()], "falkordb-soak-other": [Boot()], "my-falkordb-soak-x": [Boot()]})
        docker.containers[NAME].labels = _owned("2026-12-19T00:00:00+00:00")

        _expired(docker, tmp_path / "rec.json")

        assert docker.commands == [
            ("docker", "ps", "-a", "--filter", "name=falkordb-soak-", "--format", "{{.Names}}"),
            ("docker", "inspect", "--format", "{{json .Config.Labels}}", NAME),
            ("docker", "inspect", "--format", "{{json .Config.Labels}}", "falkordb-soak-other"),
        ]

    def test_a_container_this_harness_created_is_judged_by_its_own_labels(self, tmp_path: Path) -> None:
        docker = FakeDocker(planned={NAME: [Boot()]})
        _main(docker, FakeClock(), *_start_argv(tmp_path / "start.json", expires_at="2026-12-20T11:00:00+00:00"))
        out = tmp_path / "rec.json"

        rc = _expired(docker, out)

        assert rc == 1
        assert _record(out)["containers"] == [{"name": NAME, "state": "expired", "owner_task": int(OWNER_TASK),
                                               "expires_at": "2026-12-20T11:00:00+00:00"}]


MASTER = "falkordb-soak-14521-m"
REPLICA = "falkordb-soak-14521-r"


def _pair_docker(*, master_keys: int = 40) -> FakeDocker:
    """Two running pair members on NETWORK, neither yet replicating; their soak configs are empty."""
    docker = FakeDocker({MASTER: [Boot()], REPLICA: [Boot()]})
    docker.networks[NETWORK] = ()
    for name in (MASTER, REPLICA):
        container = docker.containers[name]
        container.env = {"REDIS_ARGS": f"{SOAK_CONFIG} {REDIS_ARGS}"}
        container.network = NETWORK
        container.files[SOAK_CONFIG] = ""
    docker.containers[MASTER].keys = master_keys
    return docker


def _linked_pair_docker(*, master_keys: int = 40) -> FakeDocker:
    """REPLICA already a linked replica of MASTER, after one full sync, with its soak config saying so."""
    docker = _pair_docker(master_keys=master_keys)
    replica, master = docker.containers[REPLICA], docker.containers[MASTER]
    replica.role, replica.master_host = "slave", MASTER
    replica.files[SOAK_CONFIG] = f"replicaof {MASTER} 6379\n"
    master.sync_full, replica.keys = 1, master_keys
    return docker


def _pair_main(docker: FakeDocker, command: str, out: Path, *, replica: str = REPLICA, master: str = MASTER,
               deadline_secs: int = 60, clock: FakeClock | None = None) -> int:
    clock = clock or FakeClock()
    return main([command, "--replica", replica, "--master", master, "--deadline-secs", str(deadline_secs),
                 "--out", str(out), "--poll-secs", str(POLL_SECS)],
                run=docker, clock=clock.monotonic, sleep=clock.sleep)


def _writes(docker: FakeDocker) -> list[tuple[str, ...]]:
    """Every command that changes a server or its config: REPLICAOF, FLUSHALL, and sh config writes."""
    return [command for command in docker.issued("docker", "exec")
            if command[3:5] == ("redis-cli", "REPLICAOF") or command[3:5] == ("redis-cli", "FLUSHALL")
            or command[3:5] == ("sh", "-c")]


class TestReplicate:
    @pytest.mark.parametrize(("replica", "master"), [
        ("docker-falkordb-1", MASTER), (REPLICA, "docker-falkordb-1"),
        ("docker-falkordb-scratch-1", MASTER), (REPLICA, "my-falkordb-soak-m"),
    ])
    def test_refuses_a_non_private_name_before_any_docker_command(
            self, tmp_path: Path, replica: str, master: str) -> None:
        docker = _pair_docker()

        rc = _pair_main(docker, "replicate", tmp_path / "rec.json", replica=replica, master=master)

        assert rc != 0
        assert docker.commands == []

    def test_refuses_a_replica_that_is_not_a_pair_member_before_any_write(self, tmp_path: Path) -> None:
        docker = _pair_docker()
        docker.containers[REPLICA].env = {"REDIS_ARGS": REDIS_ARGS}

        rc = _pair_main(docker, "replicate", tmp_path / "rec.json")

        assert rc != 0
        assert _writes(docker) == []
        assert docker.containers[REPLICA].role == "master"

    def test_persists_then_attaches_then_waits_for_the_link(self, tmp_path: Path) -> None:
        docker = _pair_docker()
        docker.containers[REPLICA].link_polls = 3
        out = tmp_path / "rec.json"

        rc = _pair_main(docker, "replicate", out)

        assert rc == 0
        writes = _writes(docker)
        assert [command[3:5] for command in writes] == [("sh", "-c"), ("redis-cli", "REPLICAOF")]
        assert writes[0][2] == REPLICA
        assert writes[1] == ("docker", "exec", REPLICA, "redis-cli", "REPLICAOF", MASTER, "6379")
        assert docker.containers[REPLICA].files[SOAK_CONFIG] == f"replicaof {MASTER} 6379\n"
        assert docker.containers[MASTER].files[SOAK_CONFIG] == ""
        polls = [c for c in docker.issued("docker", "exec", REPLICA, "redis-cli", "INFO", "replication")]
        assert len(polls) >= 3
        assert docker.commands.index(writes[1]) < docker.commands.index(polls[0])
        record = _record(out)
        assert record["outcome"] == "linked"
        assert record["seconds"] == 2 * POLL_SECS
        assert record["config_text"] == f"replicaof {MASTER} 6379\n"
        assert record["replica"]["role"] == "slave"
        assert record["replica"]["master_host"] == MASTER
        assert record["replica"]["master_link_status"] == "up"
        assert record["replica"]["master_sync_in_progress"] == 0
        assert record["master"]["role"] == "master"
        assert record["master"]["connected_slaves"] == 1

    def test_a_master_name_is_passed_to_the_config_write_as_an_argument_not_spliced_into_the_script(
            self, tmp_path: Path) -> None:
        docker = _pair_docker()

        _pair_main(docker, "replicate", tmp_path / "rec.json")

        [write] = [command for command in _writes(docker) if command[3:5] == ("sh", "-c")]
        assert MASTER not in write[5]
        assert MASTER in write[6:]

    def test_a_link_still_down_at_the_deadline_times_out(self, tmp_path: Path) -> None:
        docker = _pair_docker()
        docker.containers[REPLICA].link_polls = 1000
        out = tmp_path / "rec.json"

        rc = _pair_main(docker, "replicate", out, deadline_secs=10)

        assert rc == 1
        record = _record(out)
        assert record["outcome"] == "timed_out"
        assert record["seconds"] >= 10
        assert record["replica"]["master_link_status"] == "down"

    def test_a_replica_that_exits_while_waiting_is_recorded_with_its_exit_code(self, tmp_path: Path) -> None:
        docker = _pair_docker()
        docker.containers[REPLICA].link_polls = 1000
        docker.containers[REPLICA].exit_after_info_reads = 2
        out = tmp_path / "rec.json"

        rc = _pair_main(docker, "replicate", out)

        assert rc == 1
        record = _record(out)
        assert record["outcome"] == "exited"
        assert record["exit_code"] == 139


def _configs(docker: FakeDocker) -> dict[str, str]:
    return {name: docker.containers[name].files[SOAK_CONFIG] for name in (MASTER, REPLICA)}


class TestPromote:
    @pytest.mark.parametrize(("replica", "master"), [("docker-falkordb-1", MASTER), (REPLICA, "docker-falkordb-1")])
    def test_refuses_a_non_private_name_before_any_docker_command(
            self, tmp_path: Path, replica: str, master: str) -> None:
        docker = _linked_pair_docker()

        rc = _pair_main(docker, "promote", tmp_path / "rec.json", replica=replica, master=master)

        assert rc != 0
        assert docker.commands == []

    @pytest.mark.parametrize("unlink", ["role_master", "other_master", "link_down", "swapped"])
    def test_refuses_unless_the_replica_is_a_linked_replica_of_the_master(self, tmp_path: Path, unlink: str) -> None:
        docker = _linked_pair_docker()
        replica = docker.containers[REPLICA]
        replica_name, master_name = REPLICA, MASTER
        if unlink == "role_master":
            replica.role, replica.master_host = "master", None
        elif unlink == "other_master":
            replica.master_host = "falkordb-soak-14521-other"
            docker.containers["falkordb-soak-14521-other"] = FakeContainer([Boot()])
        elif unlink == "link_down":
            replica.link_reads_left = 1000
        else:
            replica_name, master_name = MASTER, REPLICA
        before = _configs(docker)

        rc = _pair_main(docker, "promote", tmp_path / "rec.json", replica=replica_name, master=master_name)

        assert rc != 0
        assert _writes(docker) == []
        assert _configs(docker) == before

    @pytest.mark.parametrize(("resync", "kind", "delta"), [
        ("partial", "partial", {"sync_full": 0, "sync_partial_ok": 1}),
        ("full", "full", {"sync_full": 1, "sync_partial_ok": 0}),
    ])
    def test_switch_over_waits_for_catch_up_then_swaps_roles_and_reports_the_resync(
            self, tmp_path: Path, resync: str, kind: str, delta: dict[str, int]) -> None:
        docker = _linked_pair_docker()
        docker.containers[REPLICA].lag_reads_left = 2
        docker.containers[MASTER].resync = resync
        out = tmp_path / "rec.json"

        rc = _pair_main(docker, "promote", out)

        assert rc == 0
        writes = _writes(docker)
        assert [(command[2], command[3:5]) for command in writes] == [
            (REPLICA, ("sh", "-c")), (REPLICA, ("redis-cli", "REPLICAOF")),
            (MASTER, ("sh", "-c")), (MASTER, ("redis-cli", "REPLICAOF")),
        ]
        assert writes[1][5:] == ("NO", "ONE")
        assert writes[3][5:] == (REPLICA, "6379")
        assert _configs(docker) == {REPLICA: "", MASTER: f"replicaof {REPLICA} 6379\n"}
        offset_reads = [c for c in docker.issued("docker", "exec", REPLICA, "redis-cli", "INFO", "replication")
                        if docker.commands.index(c) < docker.commands.index(writes[0])]
        assert len(offset_reads) >= 3
        assert (docker.containers[REPLICA].role, docker.containers[MASTER].role) == ("master", "slave")
        record = _record(out)
        assert record["outcome"] == "linked"
        assert record["resync_kind"] == kind
        assert record["sync_delta"] == delta
        assert record["seconds"] >= 0

    def test_offsets_that_never_converge_switch_nothing(self, tmp_path: Path) -> None:
        docker = _linked_pair_docker()
        docker.containers[REPLICA].lag_reads_left = 10_000
        before = _configs(docker)
        out = tmp_path / "rec.json"

        rc = _pair_main(docker, "promote", out, deadline_secs=10)

        assert rc == 1
        assert _record(out)["outcome"] == "not_caught_up"
        assert _writes(docker) == []
        assert _configs(docker) == before
        assert docker.containers[REPLICA].role == "slave"

    def test_an_old_master_whose_link_never_comes_up_times_out(self, tmp_path: Path) -> None:
        docker = _linked_pair_docker()
        docker.containers[MASTER].link_polls = 10_000
        out = tmp_path / "rec.json"

        rc = _pair_main(docker, "promote", out, deadline_secs=10)

        assert rc == 1
        assert _record(out)["outcome"] == "timed_out"


class TestForceFullResync:
    @pytest.mark.parametrize(("replica", "master"), [("docker-falkordb-1", MASTER), (REPLICA, "docker-falkordb-1")])
    def test_refuses_a_non_private_name_before_any_docker_command(
            self, tmp_path: Path, replica: str, master: str) -> None:
        docker = _linked_pair_docker()

        rc = _pair_main(docker, "force-full-resync", tmp_path / "rec.json", replica=replica, master=master)

        assert rc != 0
        assert docker.commands == []

    def test_passing_the_master_as_replica_never_flushes_it(self, tmp_path: Path) -> None:
        docker = _linked_pair_docker()

        rc = _pair_main(docker, "force-full-resync", tmp_path / "rec.json", replica=MASTER, master=REPLICA)

        assert rc != 0
        assert _writes(docker) == []
        assert docker.containers[MASTER].keys == 40

    def test_refuses_a_replica_whose_link_is_down_before_any_write(self, tmp_path: Path) -> None:
        docker = _linked_pair_docker()
        docker.containers[REPLICA].link_reads_left = 1000

        rc = _pair_main(docker, "force-full-resync", tmp_path / "rec.json")

        assert rc != 0
        assert _writes(docker) == []

    def test_detaches_flushes_reattaches_and_proves_a_full_resync_from_the_masters_counter(
            self, tmp_path: Path) -> None:
        docker = _linked_pair_docker()
        out = tmp_path / "rec.json"

        rc = _pair_main(docker, "force-full-resync", out)

        assert rc == 0
        stats = docker.issued("docker", "exec", MASTER, "redis-cli", "INFO", "stats")
        redis_writes = [command for command in _writes(docker) if command[3] == "redis-cli"]
        assert redis_writes == [
            ("docker", "exec", REPLICA, "redis-cli", "REPLICAOF", "NO", "ONE"),
            ("docker", "exec", REPLICA, "redis-cli", "FLUSHALL"),
            ("docker", "exec", REPLICA, "redis-cli", "REPLICAOF", MASTER, "6379"),
        ]
        dbsize = ("docker", "exec", REPLICA, "redis-cli", "DBSIZE")
        index = docker.commands.index
        assert len(stats) == 2
        assert index(stats[0]) < index(redis_writes[0])
        assert index(redis_writes[1]) < index(dbsize) < index(redis_writes[2])
        assert docker.commands[::-1].index(stats[1]) < docker.commands[::-1].index(redis_writes[2])
        assert docker.containers[REPLICA].files[SOAK_CONFIG] == f"replicaof {MASTER} 6379\n"
        record = _record(out)
        assert record["outcome"] == "full"
        assert record["resync_kind"] == "full"
        assert record["sync_before"] == {"sync_full": 1, "sync_partial_ok": 0}
        assert record["sync_after"] == {"sync_full": 2, "sync_partial_ok": 0}
        assert record["seconds"] >= 0
        assert record["link"]["outcome"] == "linked"

    def test_a_partial_reattach_is_not_full_and_fails_with_the_record_written(self, tmp_path: Path) -> None:
        docker = _linked_pair_docker()
        docker.containers[REPLICA].resync = "partial"
        out = tmp_path / "rec.json"

        rc = _pair_main(docker, "force-full-resync", out)

        assert rc == 1
        record = _record(out)
        assert record["outcome"] == "not_full"
        assert record["resync_kind"] == "partial"
        assert record["sync_after"] == {"sync_full": 1, "sync_partial_ok": 1}

    def test_keys_left_after_flushall_refuse_the_reattach(self, tmp_path: Path) -> None:
        docker = _linked_pair_docker()
        docker.containers[REPLICA].flushall_leaves = 3
        out = tmp_path / "rec.json"

        rc = _pair_main(docker, "force-full-resync", out)

        assert rc == 1
        assert ("docker", "exec", REPLICA, "redis-cli", "REPLICAOF", MASTER, "6379") not in docker.commands
        record = _record(out)
        assert record["outcome"] == "not_flushed"
        assert record["dbsize_after_flush"] == 3


LOAD = "falkordb-soak-14521-load"
LOAD_SCRIPT = Path(__file__).resolve().parents[1] / "falkordb_soak_endurance_load.sh"
LOAD_DIR = "/var/lib/falkordb/soak-load"


def _start_load_argv(out: Path, *extra: str, name: str = LOAD, network: str = NETWORK, master: str = MASTER,
                     servers: tuple[str, ...] = (MASTER, REPLICA)) -> list[str]:
    return ["start-load", "--name", name, "--image", IMAGE, "--network", network, "--master", master,
            "--servers", *servers, "--graph", "know_live", "--owner-task", OWNER_TASK, "--expires-at", EXPIRES_AT,
            "--out", str(out), *extra]


def _load_docker() -> FakeDocker:
    docker = FakeDocker(planned={LOAD: [Boot()]})
    docker.networks[NETWORK] = ()
    return docker


def _flag_pairs(command: tuple[str, ...], flag: str) -> dict[str, str]:
    """The KEY=VALUE words following each *flag* in a docker argv, as a dict."""
    pairs: dict[str, str] = {}
    for i, word in enumerate(command):
        if word == flag:
            key, _, value = command[i + 1].partition("=")
            pairs[key] = value
    return pairs


def _env(create: tuple[str, ...]) -> dict[str, str]:
    return _flag_pairs(create, "-e")


class TestStartLoad:
    @pytest.mark.parametrize("field", ["name", "network", "master", "server"])
    def test_refuses_any_non_private_name_before_any_docker_command(self, tmp_path: Path, field: str) -> None:
        docker = _load_docker()
        names = {"name": LOAD, "network": NETWORK, "master": MASTER, "servers": (MASTER, REPLICA)}
        if field == "server":
            names["servers"] = (MASTER, "docker-falkordb-1")
        else:
            names[field] = "docker-falkordb-1"

        rc = main(_start_load_argv(tmp_path / "rec.json", **names), run=docker)

        assert rc != 0
        assert docker.commands == []

    def test_creates_a_labelled_sh_container_on_the_pair_network_copies_the_script_and_starts_it(
            self, tmp_path: Path) -> None:
        docker = _load_docker()
        out = tmp_path / "rec.json"

        rc = main(_start_load_argv(out, "--reads-per-tick", "7", "--write-pool", "100"), run=docker)

        assert rc == 0
        [create] = docker.issued("docker", "create")
        assert create[2:4] == ("--name", LOAD)
        assert create[create.index("--restart") + 1] == "no"
        assert create[create.index("--network") + 1] == NETWORK
        assert create[create.index("--entrypoint") + 1] == "sh"
        for label in OWNER_LABELS[1::2]:
            assert create[create.index(label) - 1] == "--label"
        env = _env(create)
        assert env["LOAD_MASTER"] == MASTER
        assert env["LOAD_SERVERS"] == f"{MASTER} {REPLICA}"
        assert env["LOAD_GRAPH"] == "know_live"
        assert (env["LOAD_READS_PER_TICK"], env["LOAD_WRITE_POOL"]) == ("7", "100")
        assert {"LOAD_TICK_SECS", "LOAD_TICKS_PER_CYCLE", "LOAD_CYCLES", "LOAD_DIR"} <= set(env)
        assert env["LOAD_DIR"] == LOAD_DIR
        image_at = create.index(IMAGE)
        [script_path] = create[image_at + 1:]
        assert script_path.startswith("/var/lib/falkordb/")
        [copy] = docker.issued("docker", "cp")
        assert copy == ("docker", "cp", str(LOAD_SCRIPT), f"{LOAD}:{script_path}")
        assert docker.commands.index(copy) < docker.commands.index(("docker", "start", LOAD))
        assert docker.containers[LOAD].files[script_path] == LOAD_SCRIPT.read_text()
        record = _record(out)
        assert record["image_id"] == IMAGE_ID
        assert (record["owner_task"], record["expires_at"]) == (int(OWNER_TASK), EXPIRES_AT)
        assert record["rates"]["LOAD_READS_PER_TICK"] == "7"
        assert record["servers"] == [MASTER, REPLICA]
        assert record["status"] == "running"

    def test_a_load_container_that_exits_at_once_is_recorded_and_fails(self, tmp_path: Path) -> None:
        docker = _load_docker()
        docker.exit_on_start[LOAD] = 2
        out = tmp_path / "rec.json"

        rc = main(_start_load_argv(out), run=docker)

        assert rc == 1
        record = _record(out)
        assert (record["status"], record["exit_code"]) == ("exited", 2)


def _memory_line(t: int, server: str, used: int | None) -> str:
    if used is None:
        return json.dumps({"t": t, "cycle": 1, "server": server, "error": "unreachable"})
    return json.dumps({"t": t, "cycle": 1, "server": server, "used_memory": used, "used_memory_rss": used * 2})


def _ops_line(cycle: int, write_ok: int, read_error: int) -> str:
    return json.dumps({"t": cycle, "cycle": cycle, "ops": {
        "write": {"ok": write_ok, "error": 0}, "fulltext_read": {"ok": 1, "error": read_error},
        "range_read": {"ok": 2, "error": 0}, "scratch_graph": {"ok": 1, "error": 0}}})


def _collect(docker: FakeDocker, tmp_path: Path) -> tuple[int, dict]:
    out = tmp_path / "rec.json"
    rc = main(["collect-load", "--name", LOAD, "--dest", str(tmp_path / "load"), "--out", str(out)], run=docker)
    return rc, (_record(out) if out.exists() else {})


class TestCollectLoad:
    def _docker(self, memory: str | None, ops: str = "") -> FakeDocker:
        docker = FakeDocker({LOAD: [Boot()]})
        if memory is not None:
            docker.containers[LOAD].files[f"{LOAD_DIR}/memory.jsonl"] = memory
        docker.containers[LOAD].files[f"{LOAD_DIR}/ops.jsonl"] = ops
        return docker

    def test_summarises_memory_per_server_and_sums_ops(self, tmp_path: Path) -> None:
        memory = "\n".join([
            _memory_line(100, MASTER, 500), _memory_line(100, REPLICA, 400),
            _memory_line(160, MASTER, 700), _memory_line(160, REPLICA, None),
            _memory_line(220, MASTER, 600), _memory_line(220, REPLICA, 300),
        ]) + "\n"
        ops = _ops_line(1, 60, 0) + "\n" + _ops_line(2, 59, 3) + "\n"
        docker = self._docker(memory, ops)

        rc, record = _collect(docker, tmp_path)

        assert rc == 0
        assert docker.issued("docker", "cp") == [("docker", "cp", f"{LOAD}:{LOAD_DIR}/.", f"{tmp_path / 'load'}/")]
        assert (tmp_path / "load" / "memory.jsonl").read_text() == memory
        assert record["samples"] == "samples"
        assert record["servers"][MASTER] == {"samples": 3, "error_samples": 0, "first_t": 100, "last_t": 220,
                                             "min_used_memory": 500, "max_used_memory": 700}
        assert record["servers"][REPLICA] == {"samples": 2, "error_samples": 1, "first_t": 100, "last_t": 220,
                                              "min_used_memory": 300, "max_used_memory": 400}
        assert record["ops"] == {"write": {"ok": 119, "error": 0}, "fulltext_read": {"ok": 2, "error": 3},
                                 "range_read": {"ok": 4, "error": 0}, "scratch_graph": {"ok": 2, "error": 0}}

    @pytest.mark.parametrize("memory", [None, ""])
    def test_no_memory_samples_is_an_explicit_state_never_zeros(self, tmp_path: Path, memory: str | None) -> None:
        docker = self._docker(memory)

        rc, record = _collect(docker, tmp_path)

        assert rc == 1
        assert record["samples"] == "no samples"
        assert record["servers"] == {}

    def test_a_stopped_load_container_still_collects(self, tmp_path: Path) -> None:
        docker = self._docker(_memory_line(100, MASTER, 500) + "\n", _ops_line(1, 60, 0) + "\n")
        docker.containers[LOAD].status = "exited"

        rc, record = _collect(docker, tmp_path)

        assert rc == 0
        assert record["servers"][MASTER]["samples"] == 1

    def test_refuses_a_non_private_name(self, tmp_path: Path) -> None:
        docker = FakeDocker()

        rc = main(["collect-load", "--name", "docker-falkordb-1", "--dest", str(tmp_path / "d"),
                   "--out", str(tmp_path / "rec.json")], run=docker)

        assert rc != 0
        assert docker.commands == []


class TestNetworks:
    def test_create_network_labels_it_with_owner_and_expiry(self) -> None:
        docker = FakeDocker()

        rc = main(["create-network", "--name", NETWORK, "--owner-task", OWNER_TASK, "--expires-at", EXPIRES_AT],
                  run=docker)

        assert rc == 0
        assert docker.commands == [("docker", "network", "create", *OWNER_LABELS, NETWORK)]

    def test_remove_network_removes_it(self) -> None:
        docker = FakeDocker()
        docker.networks[NETWORK] = ()

        rc = main(["remove-network", "--name", NETWORK], run=docker)

        assert rc == 0
        assert docker.commands == [("docker", "network", "rm", NETWORK)]

    @pytest.mark.parametrize("network", ["docker-falkordb-net", "bridge", "my-falkordb-soak-net"])
    def test_both_refuse_a_non_private_name_before_any_docker_command(self, network: str) -> None:
        docker = FakeDocker()

        created = main(["create-network", "--name", network, "--owner-task", OWNER_TASK,
                        "--expires-at", EXPIRES_AT], run=docker)
        removed = main(["remove-network", "--name", network], run=docker)

        assert (created != 0, removed != 0) == (True, True)
        assert docker.commands == []

    def test_create_network_refuses_an_expiry_without_an_offset(self) -> None:
        docker = FakeDocker()

        rc = main(["create-network", "--name", NETWORK, "--owner-task", OWNER_TASK,
                   "--expires-at", "2026-12-22T12:00:00"], run=docker)

        assert rc == 2
        assert docker.commands == []


def _soak_argv(out: Path, *, restarts: int, mode: str, name: str = NAME) -> list[str]:
    return ["restart-soak", "--name", name, "--restarts", str(restarts), "--stop-mode", mode,
            "--deadline-secs", "120", "--out", str(out)]


class TestRestartSoak:
    def test_refuses_a_non_private_name_before_any_docker_command(self, tmp_path: Path) -> None:
        docker = FakeDocker()

        rc = _main(docker, FakeClock(), *_soak_argv(tmp_path / "rec.json", restarts=3, mode="term",
                                                    name="docker-falkordb-scratch-1"))

        assert rc != 0
        assert docker.commands == []

    def test_term_cycles_restart_and_tally_every_kind(self, tmp_path: Path) -> None:
        docker = FakeDocker({NAME: [Boot(), Boot(loading_polls=2)]})
        out = tmp_path / "rec.json"

        rc = _main(docker, FakeClock(), *_soak_argv(out, restarts=3, mode="term"))

        assert rc == 0
        assert docker.issued("docker", "restart") == [("docker", "restart", "-t", "10", NAME)] * 3
        assert docker.issued("docker", "kill") == []
        record = _record(out)
        assert [cycle["outcome"]["kind"] for cycle in record["cycles"]] == ["served"] * 3
        assert record["tallies"] == {"served": 3, "exited": 0, "stalled": 0}
        assert record["manifest_before"] == record["manifest_after"] == MANIFEST
        assert record["manifest_unchanged"] is True
        assert record["crashed_by_signal_lines"] == 0

    def test_kill_cycles_kill_then_start(self, tmp_path: Path) -> None:
        docker = FakeDocker({NAME: [Boot()]})
        out = tmp_path / "rec.json"

        rc = _main(docker, FakeClock(), *_soak_argv(out, restarts=2, mode="kill"))

        assert rc == 0
        cycle_commands = [c for c in docker.commands if c[1] in ("kill", "start", "restart")]
        assert cycle_commands == [("docker", "kill", NAME), ("docker", "start", NAME)] * 2
        assert _record(out)["tallies"] == {"served": 2, "exited": 0, "stalled": 0}

    def test_a_stalled_cycle_is_killed_before_the_next_restart(self, tmp_path: Path) -> None:
        docker = FakeDocker({NAME: [Boot(), Boot(loading_polls=1000), Boot()]})
        out = tmp_path / "rec.json"

        rc = _main(docker, FakeClock(), *_soak_argv(out, restarts=2, mode="term"))

        assert rc == 1
        cycle_commands = [c for c in docker.commands if c[1] in ("kill", "start", "restart")]
        assert cycle_commands == [
            ("docker", "restart", "-t", "10", NAME),
            ("docker", "kill", NAME),
            ("docker", "restart", "-t", "10", NAME),
        ]
        record = _record(out)
        assert [cycle["outcome"]["kind"] for cycle in record["cycles"]] == ["stalled", "served"]
        assert record["cycles"][0]["outcome"]["last_reply"] == LOADING
        assert record["tallies"] == {"served": 1, "exited": 0, "stalled": 1}

    def test_an_exited_cycle_is_tallied_with_its_crash_log_and_the_soak_goes_on(self, tmp_path: Path) -> None:
        docker = FakeDocker({NAME: [Boot(), Boot(loading_polls=5, exit_after_polls=2), Boot()]})
        out = tmp_path / "rec.json"

        rc = _main(docker, FakeClock(), *_soak_argv(out, restarts=2, mode="kill"))

        assert rc == 1
        cycle_commands = [c for c in docker.commands if c[1] in ("kill", "start", "restart")]
        assert cycle_commands == [
            ("docker", "kill", NAME), ("docker", "start", NAME),
            ("docker", "start", NAME),
        ]
        record = _record(out)
        assert record["tallies"] == {"served": 1, "exited": 1, "stalled": 0}
        assert record["cycles"][0]["outcome"]["exit_code"] == 139
        assert record["crashed_by_signal_lines"] == 1

    def test_a_stalled_boot_that_exits_at_the_deadline_is_not_killed_and_the_soak_goes_on(
            self, tmp_path: Path) -> None:
        deadline_poll = 120 // POLL_SECS + 1
        docker = FakeDocker({NAME: [Boot(), Boot(loading_polls=1000, exit_after_polls=deadline_poll), Boot()]})
        out = tmp_path / "rec.json"

        rc = _main(docker, FakeClock(), *_soak_argv(out, restarts=2, mode="term"))

        assert rc == 1
        assert docker.issued("docker", "kill") == []
        record = _record(out)
        assert [cycle["outcome"]["kind"] for cycle in record["cycles"]] == ["stalled", "served"]
        assert record["aborted"] is None

    def test_a_docker_failure_mid_soak_keeps_the_cycles_already_recorded(self, tmp_path: Path) -> None:
        docker = FakeDocker({NAME: [Boot()]})
        restarts = 0

        def second_restart_fails(argv: Sequence[str]) -> CommandResult:
            nonlocal restarts
            if argv[1] == "restart":
                restarts += 1
                if restarts == 2:
                    return CommandResult(1, "", "Error response from daemon: no space left on device")
            return docker(argv)

        out = tmp_path / "rec.json"
        rc = main([*_soak_argv(out, restarts=3, mode="term"), "--poll-secs", str(POLL_SECS)],
                  run=second_restart_fails, clock=FakeClock().monotonic, sleep=FakeClock().sleep)

        assert rc == 2
        record = _record(out)
        assert [cycle["cycle"] for cycle in record["cycles"]] == [1]
        assert record["tallies"] == {"served": 1, "exited": 0, "stalled": 0}
        assert "no space left on device" in record["aborted"]
        assert record["manifest_after"] == MANIFEST

    def test_crash_lines_logged_before_the_soak_are_not_counted_as_its_own(self, tmp_path: Path) -> None:
        docker = FakeDocker({NAME: [Boot()]})
        docker.containers[NAME].logs.extend([CRASH_LINE, CRASH_LINE])
        out = tmp_path / "rec.json"

        rc = _main(docker, FakeClock(), *_soak_argv(out, restarts=2, mode="kill"))

        assert rc == 0
        record = _record(out)
        assert record["crashed_by_signal_lines"] == 0
        assert record["crashed_by_signal_lines_before_soak"] == 2

    def test_a_manifest_rewritten_during_the_soak_is_reported(self, tmp_path: Path) -> None:
        docker = FakeDocker({NAME: [Boot(), Boot(manifest=REWRITTEN_MANIFEST)]})
        out = tmp_path / "rec.json"

        _main(docker, FakeClock(), *_soak_argv(out, restarts=1, mode="term"))

        record = _record(out)
        assert record["manifest_before"] == MANIFEST
        assert record["manifest_after"] == REWRITTEN_MANIFEST
        assert record["manifest_unchanged"] is False


class TestRemove:
    def test_force_removes_a_private_container(self) -> None:
        docker = FakeDocker({NAME: [Boot()]})

        rc = main(["remove", "--name", NAME], run=docker)

        assert rc == 0
        assert docker.commands == [("docker", "rm", "-f", NAME)]

    @pytest.mark.parametrize("name", ["docker-falkordb-1", "docker-falkordb-scratch-1"])
    def test_refuses_a_non_private_name(self, name: str) -> None:
        docker = FakeDocker()

        rc = main(["remove", "--name", name], run=docker)

        assert rc != 0
        assert docker.commands == []


SOURCE = "docker-falkordb-1"
SOURCE_INFO_DEFAULTS = {
    "loading": "0",
    "aof_enabled": "1",
    "rdb_bgsave_in_progress": "0",
    "aof_rewrite_in_progress": "0",
    "aof_rewrite_scheduled": "0",
    "rdb_saves": "200",
    "aof_rewrites": "7",
    "rdb_last_bgsave_status": "ok",
    "aof_last_bgrewrite_status": "ok",
    "aof_last_write_status": "ok",
}
LIVE_MANIFEST = (
    "file appendonly.aof.6.base.rdb seq 6 type h\n"
    "file appendonly.aof.7.base.rdb seq 7 type b\n"
    "file appendonly.aof.7.incr.aof seq 7 type i startoffset 0\n"
)
LIVE_FILES = {
    "dump.rdb": b"dump-200",
    "appendonlydir/appendonly.aof.6.base.rdb": b"superseded",
    "appendonlydir/appendonly.aof.7.base.rdb": b"base-7-bytes",
    "appendonlydir/appendonly.aof.7.incr.aof": b"incr-7-more-bytes",
    "appendonlydir/appendonly.aof.manifest": LIVE_MANIFEST.encode(),
}
WRITE_COMMANDS = ("BGSAVE", "BGREWRITEAOF", "SAVE", "SET", "FLUSHALL", "SHUTDOWN")


class FakeSource:
    """A running server whose data dir is a host dir; each INFO read answers the next of ``infos``
    (the last one repeating), each a change over SOURCE_INFO_DEFAULTS."""

    def __init__(self, host_dir: Path, *infos: dict[str, str]) -> None:
        self.host_dir = host_dir
        self.infos = list(infos) or [{}]
        self.commands: list[tuple[str, ...]] = []
        self._reads = 0

    def __call__(self, argv: Sequence[str]) -> CommandResult:
        command = tuple(argv)
        self.commands.append(command)
        if command == ("docker", "inspect", SOURCE):
            return CommandResult(0, json.dumps([self._inspect()]), "")
        if command == ("docker", "exec", SOURCE, "redis-cli", "--json", "CONFIG", "GET",
                       "appendonly", "dir", "appenddirname", "appendfilename"):
            config = {"appendonly": "yes", "dir": "/var/lib/falkordb/data",
                      "appenddirname": "appendonlydir", "appendfilename": "appendonly.aof"}
            return CommandResult(0, json.dumps(config) + "\n", "")
        if command == ("docker", "exec", SOURCE, "redis-cli", "INFO", "persistence"):
            info = {**SOURCE_INFO_DEFAULTS, **self.infos[min(self._reads, len(self.infos) - 1)]}
            self._reads += 1
            return CommandResult(0, "# Persistence\r\n" + "".join(f"{k}:{v}\r\n" for k, v in info.items()), "")
        raise AssertionError(f"unexpected command {command!r}")

    def _inspect(self) -> dict:
        return {
            "State": {"Status": "running"},
            "Mounts": [{"Type": "bind", "Source": str(self.host_dir), "Destination": "/var/lib/falkordb/data"}],
            "Config": {"Env": ["REDIS_ARGS=--appendonly yes --appendfsync everysec"]},
        }


@pytest.fixture
def live_dir(tmp_path: Path) -> Path:
    host_dir = tmp_path / "live"
    for index, (relative, data) in enumerate(LIVE_FILES.items()):
        path = host_dir / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        mtime_ns = (1_793_000_000 + index) * 10**9
        os.utime(path, ns=(mtime_ns, mtime_ns))
    return host_dir


def _copy_out(source: FakeSource, dest: Path, out: Path) -> int:
    return main(["copy-out", "--source-container", SOURCE, "--dest", str(dest), "--out", str(out)], run=source)


class TestCopyOut:
    def test_copies_dump_manifest_and_exactly_the_loaded_aof_files_keeping_mtimes(
            self, live_dir: Path, tmp_path: Path) -> None:
        dest = tmp_path / "copy"

        rc = _copy_out(FakeSource(live_dir), dest, tmp_path / "rec.json")

        assert rc == 0
        copied = sorted(str(path.relative_to(dest)) for path in dest.rglob("*") if path.is_file())
        assert copied == [
            "appendonlydir/appendonly.aof.7.base.rdb",
            "appendonlydir/appendonly.aof.7.incr.aof",
            "appendonlydir/appendonly.aof.manifest",
            "dump.rdb",
        ]
        for relative in copied:
            assert (dest / relative).read_bytes() == (live_dir / relative).read_bytes()
            assert (dest / relative).stat().st_mtime_ns == (live_dir / relative).stat().st_mtime_ns

    def test_issues_only_reads(self, live_dir: Path, tmp_path: Path) -> None:
        source = FakeSource(live_dir)

        _copy_out(source, tmp_path / "copy", tmp_path / "rec.json")

        execs = [command[3:] for command in source.commands if command[:2] == ("docker", "exec")]
        assert set(execs) == {
            ("redis-cli", "INFO", "persistence"),
            ("redis-cli", "--json", "CONFIG", "GET", "appendonly", "dir", "appenddirname", "appendfilename"),
        }
        for command in source.commands:
            words = {word.upper() for word in command}
            assert not words & set(WRITE_COMMANDS), command
            assert not any(word.upper().startswith("GRAPH.") for word in command), command
            assert ("CONFIG" not in words) or ("SET" not in words), command

    @pytest.mark.parametrize("infos", [
        ({}, {"aof_rewrites": "8"}),
        ({"aof_rewrite_in_progress": "1"}, {}),
        ({}, {"aof_rewrite_in_progress": "1"}),
        ({"aof_rewrite_scheduled": "1"}, {}),
        ({}, {"aof_rewrite_scheduled": "1"}),
    ])
    def test_refuses_a_rewrite_around_the_copy_leaving_no_manifest(
            self, live_dir: Path, tmp_path: Path, infos: tuple[dict[str, str], ...]) -> None:
        dest = tmp_path / "copy"
        stale = dest / "appendonlydir" / "appendonly.aof.manifest"
        stale.parent.mkdir(parents=True)
        stale.write_text("file appendonly.aof.1.base.rdb seq 1 type b\n")

        rc = _copy_out(FakeSource(live_dir, *infos), dest, tmp_path / "rec.json")

        assert rc != 0
        assert not stale.exists()
        assert not (tmp_path / "rec.json").exists()

    def test_accepts_an_rdb_save_landing_during_the_copy_and_records_both_counters(
            self, live_dir: Path, tmp_path: Path) -> None:
        out = tmp_path / "rec.json"

        rc = _copy_out(FakeSource(live_dir, {}, {"rdb_saves": "201"}), tmp_path / "copy", out)

        assert rc == 0
        record = _record(out)
        assert (record["before"]["rdb_saves"], record["after"]["rdb_saves"]) == (200, 201)
        assert (record["before"]["aof_rewrites"], record["after"]["aof_rewrites"]) == (7, 7)

    def test_record_names_source_files_and_sizes(self, live_dir: Path, tmp_path: Path) -> None:
        out = tmp_path / "rec.json"
        dest = tmp_path / "copy"

        _copy_out(FakeSource(live_dir), dest, out)

        record = _record(out)
        assert record["source_container"] == SOURCE
        assert record["host_dir"] == str(live_dir)
        assert record["dest"] == str(dest)
        assert record["files"] == {
            "dump.rdb": len(LIVE_FILES["dump.rdb"]),
            "appendonlydir/appendonly.aof.7.base.rdb": len(LIVE_FILES["appendonlydir/appendonly.aof.7.base.rdb"]),
            "appendonlydir/appendonly.aof.7.incr.aof": len(LIVE_FILES["appendonlydir/appendonly.aof.7.incr.aof"]),
            "appendonlydir/appendonly.aof.manifest": len(LIVE_MANIFEST),
        }
        assert record["manifest"] == LIVE_MANIFEST
