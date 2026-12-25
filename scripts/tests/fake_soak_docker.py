"""The docker model scripts/tests/test_falkordb_soak_container.py drives falkordb_soak_container.py through.

FakeDocker answers the harness's docker and redis-cli commands from a small
model of containers. Each boot answers PING with ``refused_polls`` connection
refusals, then ``loading_polls`` LOADING replies, then PONG; a boot told to
crash leaves ``running`` after ``exit_after_polls`` polls and logs a crash
line. ``docker create`` takes its boots from the plan the fake was built with;
every later start, restart or kill moves the container to its next boot. Like
redis-cli 8.x, an error reply arrives on stdout with exit 0, and like Redis, a
REPLICAOF naming the master a replica already follows answers
``OK Already connected to specified master``. FakeClock stands in for time.
Its ``sh -c`` execs run the harness's own scripts under a real sh.
"""

import dataclasses
import json
import subprocess
import tempfile
from collections.abc import Sequence
from pathlib import Path

from falkordb_aof_gate import CommandResult

NAME = "falkordb-soak-12459-v621"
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
        env = flag_pairs(command, "-e")
        labels = flag_pairs(command, "--label")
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
            return CommandResult(0, info_reply("Stats", sync_full=container.sync_full,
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
        if container.role == "slave" and container.master_host == host:
            return CommandResult(0, "OK Already connected to specified master\n", "")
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
            return CommandResult(0, info_reply("Replication", role="master", connected_slaves=replicas,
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
        return CommandResult(0, info_reply(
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


def info_reply(section: str, **fields: object) -> str:
    return f"# {section}\r\n" + "".join(f"{key}:{value}\r\n" for key, value in fields.items())


def flag_pairs(command: tuple[str, ...], flag: str) -> dict[str, str]:
    """The KEY=VALUE words following each *flag* in a docker argv, as a dict."""
    pairs: dict[str, str] = {}
    for i, word in enumerate(command):
        if word == flag:
            key, _, value = command[i + 1].partition("=")
            pairs[key] = value
    return pairs
