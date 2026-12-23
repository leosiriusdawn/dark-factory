#!/usr/bin/env python3
"""Run private FalkorDB containers for the FalkorDB soaks and classify how each boot ends.

Serves the 6.2.1-redis soak (task 12459) and the replica-route re-soak
(task 14521, plans/falkordb-replica-route-resoak-prd.md). Every container and
network this harness creates, starts, stops or removes carries the
``falkordb-soak-`` name prefix, checked before any docker command is issued,
so it never acts on production (docker-falkordb-1) or the shared scratch
instance. Each container and network it creates is labelled with its owner
task and expiry time. The single exception is ``copy-out``, which only READS a running
server: INFO and CONFIG GET through redis-cli, and the host files its data
mount holds. Sits beside falkordb_aof_gate.py, whose helpers it reuses.
"""

import argparse
import dataclasses
import enum
import json
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import _checkout as _checkout
from falkordb_aof_gate import (
    AOF_CONFIG_KEYS,
    DATA_DIR_IN_CONTAINER,
    CommandResult,
    Container,
    Runner,
    ServerAofConfig,
    loaded_aof_file_names,
    parse_info_fields,
    redis_cli,
    run_command,
)
from falkordb_export_copy import RDB_FILE, ExportFailed, SaveState
from shared.safe_io import atomic_write_text

PRIVATE_NAME_PREFIX = "falkordb-soak-"
PONG = "PONG"
DEFAULT_POLL_SECS = 1.0
DEFAULT_MEMORY = "16g"
REDIS_PORT = "6379/tcp"
COPY_TIMEOUT_SECS = 3600
RESTART_STOP_TIMEOUT_SECS = "10"
AOF_MANIFEST_IN_CONTAINER = f"{DATA_DIR_IN_CONTAINER}/appendonlydir/appendonly.aof.manifest"
CRASH_LOG_MARKER = "crashed by signal"
OWNER_TASK_LABEL = "dark-factory.soak.owner-task"
EXPIRES_AT_LABEL = "dark-factory.soak.expires-at"
# A pair member's config file: redis-server reads a leading non-option REDIS_ARGS token as its config file.
# It sits outside the data dir, so 6.4's run.sh still sees a data dir holding redis files alone.
SOAK_CONFIG_IN_CONTAINER = "/var/lib/falkordb/soak-replica.conf"
REPLICA_PORT = "6379"
# Redis answers +OK, or this when the server already replicates the named master.
REPLICAOF_ALREADY_CONNECTED = "OK Already connected to specified master"
REPLICAOF_OK_REPLIES = frozenset({"OK", REPLICAOF_ALREADY_CONNECTED})
# Run by `sh -c SCRIPT sh ARGS...`: names arrive as positional args, never spliced into the script text.
WRITE_REPLICAOF_SCRIPT = 'printf "replicaof %s ' + REPLICA_PORT + '\\n" "$1" > "$2"'
CLEAR_CONFIG_SCRIPT = ': > "$1"'
LOAD_SCRIPT = Path(__file__).resolve().parent / "falkordb_soak_endurance_load.sh"
# /var/lib/falkordb exists in every FalkorDB image: it holds the data dir.
LOAD_SCRIPT_IN_CONTAINER = "/var/lib/falkordb/soak-endurance-load.sh"
LOAD_DIR_IN_CONTAINER = "/var/lib/falkordb/soak-load"
LOAD_OP_KINDS = ("write", "fulltext_read", "range_read", "scratch_graph")


class NotAPrivateContainer(ValueError):
    pass


class HarnessFailed(Exception):
    pass


class InvalidOwnership(ValueError):
    pass


@dataclass(frozen=True)
class Ownership:
    """Who created a private container or network, and when it may be removed."""

    owner_task: int
    expires_at: datetime

    @classmethod
    def parse(cls, owner_task: int, expires_at: str) -> "Ownership":
        try:
            when = datetime.fromisoformat(expires_at)
        except ValueError as exc:
            raise InvalidOwnership(f"--expires-at {expires_at!r} is not an ISO-8601 time") from exc
        if when.tzinfo is None or when.utcoffset() is None:
            raise InvalidOwnership(f"--expires-at {expires_at!r} has no UTC offset")
        return cls(owner_task, when)

    def labels(self) -> dict[str, str]:
        return {OWNER_TASK_LABEL: str(self.owner_task), EXPIRES_AT_LABEL: self.expires_at.isoformat()}

    def docker_label_args(self) -> list[str]:
        return [word for key, value in self.labels().items() for word in ("--label", f"{key}={value}")]

    def record(self) -> dict[str, Any]:
        return {"owner_task": self.owner_task, "expires_at": self.expires_at.isoformat()}


def is_private_name(name: str) -> bool:
    """The one prefix rule: guards every command, filters `expired`'s listing."""
    return name.startswith(PRIVATE_NAME_PREFIX) and name != PRIVATE_NAME_PREFIX


def require_private_name(name: str) -> str:
    if not is_private_name(name):
        raise NotAPrivateContainer(
            f"refusing {name!r}: this harness acts only on container and network names starting {PRIVATE_NAME_PREFIX!r}, "
            "never on production or the shared scratch instance"
        )
    return name


class OutcomeKind(enum.Enum):
    SERVED = "served"
    EXITED = "exited"
    STALLED = "stalled"


@dataclass(frozen=True)
class StartOutcome:
    kind: OutcomeKind
    seconds: float
    last_reply: str
    status: str
    exit_code: int | None = None
    oom_killed: bool | None = None


@dataclass(frozen=True)
class ContainerState:
    status: str
    exit_code: int
    oom_killed: bool

    @classmethod
    def read(cls, run: Runner, name: str) -> "ContainerState":
        argv = ["docker", "inspect", "--format", "{{json .State}}", name]
        result = run(argv)
        if result.returncode != 0:
            raise HarnessFailed(f"`{' '.join(argv)}` exited {result.returncode}: {result.stderr.strip()}")
        state = json.loads(result.stdout)
        return cls(state["Status"], int(state["ExitCode"]), bool(state["OOMKilled"]))


def wait_until_served(
    run: Runner,
    name: str,
    deadline_secs: float,
    *,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
    poll_secs: float = DEFAULT_POLL_SECS,
) -> StartOutcome:
    started = clock()
    last_reply = ""
    while True:
        state = ContainerState.read(run, name)
        if state.status != "running":
            return StartOutcome(OutcomeKind.EXITED, clock() - started, last_reply, state.status,
                                state.exit_code, state.oom_killed)
        ping = run(redis_cli(name, "PING"))
        last_reply = ping.stdout.strip() or ping.stderr.strip()
        elapsed = clock() - started
        if ping.returncode == 0 and last_reply == PONG:
            return StartOutcome(OutcomeKind.SERVED, elapsed, last_reply, state.status)
        if elapsed >= deadline_secs:
            return StartOutcome(OutcomeKind.STALLED, elapsed, last_reply, state.status)
        sleep(poll_secs)


def run_soak_command(argv: Sequence[str]) -> CommandResult:
    """falkordb_aof_gate.run_command, except that a ``docker cp`` of a multi-GB data copy gets its own bound."""
    if list(argv[:2]) != ["docker", "cp"]:
        return run_command(argv)
    try:
        done = subprocess.run(list(argv), capture_output=True, text=True, timeout=COPY_TIMEOUT_SECS)
    except (OSError, subprocess.TimeoutExpired) as exc:
        return CommandResult(127, "", repr(exc))
    return CommandResult(done.returncode, done.stdout, done.stderr)


@dataclass(frozen=True)
class Harness:
    run: Runner
    clock: Callable[[], float]
    sleep: Callable[[float], None]
    poll_secs: float
    now: Callable[[], datetime] = lambda: datetime.now(UTC)

    def check(self, argv: Sequence[str]) -> str:
        result = self.run(argv)
        if result.returncode != 0:
            raise HarnessFailed(f"`{' '.join(argv)}` exited {result.returncode}: {result.stderr.strip()}")
        return result.stdout

    def wait_until_served(self, name: str, deadline_secs: float) -> StartOutcome:
        return wait_until_served(self.run, name, deadline_secs, clock=self.clock, sleep=self.sleep,
                                 poll_secs=self.poll_secs)

    def wait_until_linked(self, name: str, deadline_secs: float) -> "LinkWait":
        return wait_until_linked(self, name, deadline_secs)


def _optional_int(fields: dict[str, str], key: str) -> int | None:
    return int(fields[key]) if key in fields else None


@dataclass(frozen=True)
class ReplicationState:
    """One server's INFO replication, as the fields replicate, promote and force-full-resync judge."""

    role: str
    master_host: str | None
    master_link_status: str | None
    master_sync_in_progress: int | None
    master_repl_offset: int
    slave_repl_offset: int | None
    connected_slaves: int

    @classmethod
    def parse(cls, info_text: str) -> "ReplicationState":
        fields = parse_info_fields(info_text)
        return cls(
            role=fields["role"],
            master_host=fields.get("master_host"),
            master_link_status=fields.get("master_link_status"),
            master_sync_in_progress=_optional_int(fields, "master_sync_in_progress"),
            master_repl_offset=int(fields["master_repl_offset"]),
            slave_repl_offset=_optional_int(fields, "slave_repl_offset"),
            connected_slaves=int(fields.get("connected_slaves", "0")),
        )

    @classmethod
    def read(cls, harness: "Harness", name: str) -> "ReplicationState":
        return cls.parse(harness.check(redis_cli(name, "INFO", "replication")))

    @property
    def linked(self) -> bool:
        return self.role == "slave" and self.master_link_status == "up" and self.master_sync_in_progress == 0

    def is_linked_replica_of(self, master: str) -> bool:
        return self.linked and self.master_host == master


@dataclass(frozen=True)
class SyncCounters:
    """A master's INFO stats resync counters: how many full and accepted partial resyncs it has served."""

    sync_full: int
    sync_partial_ok: int

    @classmethod
    def parse(cls, info_text: str) -> "SyncCounters":
        fields = parse_info_fields(info_text)
        return cls(int(fields["sync_full"]), int(fields["sync_partial_ok"]))

    @classmethod
    def read(cls, harness: "Harness", name: str) -> "SyncCounters":
        return cls.parse(harness.check(redis_cli(name, "INFO", "stats")))


class ResyncKind(enum.Enum):
    FULL = "full"
    PARTIAL = "partial"
    NONE = "none"


def resync_kind(before: SyncCounters, after: SyncCounters) -> ResyncKind:
    """What a master served between two reads of its counters; a full resync outranks a partial one."""
    if after.sync_full > before.sync_full:
        return ResyncKind.FULL
    if after.sync_partial_ok > before.sync_partial_ok:
        return ResyncKind.PARTIAL
    return ResyncKind.NONE


def sync_delta(before: SyncCounters, after: SyncCounters) -> dict[str, int]:
    return {"sync_full": after.sync_full - before.sync_full,
            "sync_partial_ok": after.sync_partial_ok - before.sync_partial_ok}


class LinkOutcome(enum.Enum):
    LINKED = "linked"
    TIMED_OUT = "timed_out"
    EXITED = "exited"


@dataclass(frozen=True)
class LinkWait:
    outcome: LinkOutcome
    seconds: float
    state: ReplicationState | None
    exit_code: int | None = None


def wait_until_linked(harness: "Harness", name: str, deadline_secs: float) -> LinkWait:
    """Poll INFO replication until ``name`` is a replica whose link is up and whose sync has finished."""
    started = harness.clock()
    last: ReplicationState | None = None
    while True:
        container = ContainerState.read(harness.run, name)
        if container.status != "running":
            return LinkWait(LinkOutcome.EXITED, harness.clock() - started, last, container.exit_code)
        reply = harness.run(redis_cli(name, "INFO", "replication"))
        if reply.returncode == 0:
            last = ReplicationState.parse(reply.stdout)
        elapsed = harness.clock() - started
        if last is not None and last.linked:
            return LinkWait(LinkOutcome.LINKED, elapsed, last)
        if elapsed >= deadline_secs:
            return LinkWait(LinkOutcome.TIMED_OUT, elapsed, last)
        harness.sleep(harness.poll_secs)


class CatchUpOutcome(enum.Enum):
    CAUGHT_UP = "caught_up"
    NOT_CAUGHT_UP = "not_caught_up"


@dataclass(frozen=True)
class CatchUp:
    outcome: CatchUpOutcome
    seconds: float
    replica_offset: int | None
    master_offset: int


def wait_until_caught_up(harness: "Harness", replica: str, master: str, deadline_secs: float) -> CatchUp:
    """Poll until the replica has applied everything the master has written so far."""
    started = harness.clock()
    while True:
        replica_offset = ReplicationState.read(harness, replica).slave_repl_offset
        master_offset = ReplicationState.read(harness, master).master_repl_offset
        elapsed = harness.clock() - started
        if replica_offset == master_offset:
            return CatchUp(CatchUpOutcome.CAUGHT_UP, elapsed, replica_offset, master_offset)
        if elapsed >= deadline_secs:
            return CatchUp(CatchUpOutcome.NOT_CAUGHT_UP, elapsed, replica_offset, master_offset)
        harness.sleep(harness.poll_secs)


def outcome_record(outcome: StartOutcome) -> dict[str, Any]:
    return {
        "kind": outcome.kind.value,
        "seconds": round(outcome.seconds, 3),
        "last_reply": outcome.last_reply,
        "status": outcome.status,
        "exit_code": outcome.exit_code,
        "oom_killed": outcome.oom_killed,
    }


def write_record(path: Path, record: dict[str, Any]) -> None:
    atomic_write_text(path, json.dumps(record, indent=2) + "\n", mkdir=True)


def log(message: str) -> None:
    print(f"[falkordb-soak-container] {message}", file=sys.stderr, flush=True)


def start(args: argparse.Namespace, harness: Harness) -> int:
    """Create and start one private server; with --network it is a pair member booting from the soak config."""
    name = require_private_name(args.name)
    network = require_private_name(args.network) if args.network is not None else None
    redis_args = f"{SOAK_CONFIG_IN_CONTAINER} {args.redis_args}" if network is not None else args.redis_args
    harness.check([
        "docker", "create", "--name", name, "--restart", "no", "--memory", args.memory,
        *args.ownership.docker_label_args(), *(["--network", network] if network is not None else []),
        "-p", "127.0.0.1::6379", "-e", f"REDIS_ARGS={redis_args}", "-e", f"FALKORDB_ARGS={args.falkordb_args}",
        args.image,
    ])
    if network is not None:
        _copy_empty_soak_config(harness, name)
    if args.data is not None:
        harness.check(["docker", "cp", f"{args.data}/.", f"{name}:{DATA_DIR_IN_CONTAINER}/"])
    harness.check(["docker", "start", name])
    outcome = harness.wait_until_served(name, args.deadline_secs)
    served = outcome.kind is OutcomeKind.SERVED
    config_file = _config_file(harness, name) if served and network is not None else None
    record = {
        "name": name,
        "image": args.image,
        "image_id": harness.check(["docker", "inspect", "--format", "{{.Image}}", name]).strip(),
        "host_port": _host_port(harness.check(["docker", "port", name, REDIS_PORT])) if served else None,
        **args.ownership.record(),
        "network": network,
        "redis_args": args.redis_args,
        "falkordb_args": args.falkordb_args,
        "config_file": config_file,
        "data": str(args.data) if args.data is not None else None,
        "outcome": outcome_record(outcome),
        "seconds": round(outcome.seconds, 3),
    }
    write_record(args.out, record)
    log(f"{name}: {outcome.kind.value} after {outcome.seconds:.1f}s, port {record['host_port']}")
    if network is not None and served and config_file != SOAK_CONFIG_IN_CONTAINER:
        log(f"{name}: INFO server config_file is {config_file!r}, not {SOAK_CONFIG_IN_CONTAINER!r}, so a "
            "replicaof written there would not survive a restart")
        return 1
    return 0 if served else 1


def _copy_empty_soak_config(harness: Harness, name: str) -> None:
    with tempfile.TemporaryDirectory(prefix="falkordb-soak-config-") as host_dir:
        empty = Path(host_dir) / "soak-replica.conf"
        empty.write_text("")
        harness.check(["docker", "cp", str(empty), f"{name}:{SOAK_CONFIG_IN_CONTAINER}"])


def _config_file(harness: Harness, name: str) -> str:
    return parse_info_fields(harness.check(redis_cli(name, "INFO", "server"))).get("config_file", "")


def _require_pair_member(harness: Harness, name: str) -> None:
    config_file = _config_file(harness, name)
    if config_file != SOAK_CONFIG_IN_CONTAINER:
        raise HarnessFailed(f"{name} reads config file {config_file!r}, not {SOAK_CONFIG_IN_CONTAINER!r}: it was "
                            "not started as a pair member (start --network), so a replicaof would not persist")


def _write_replica_config(harness: Harness, name: str, master: str | None) -> None:
    """Persist ``replicaof <master>`` in ``name``'s soak config, or clear it when ``master`` is None."""
    if master is None:
        harness.check(["docker", "exec", name, "sh", "-c", CLEAR_CONFIG_SCRIPT, "sh", SOAK_CONFIG_IN_CONTAINER])
    else:
        harness.check(["docker", "exec", name, "sh", "-c", WRITE_REPLICAOF_SCRIPT, "sh", master,
                       SOAK_CONFIG_IN_CONTAINER])


def _read_replica_config(harness: Harness, name: str) -> str:
    return harness.check(["docker", "exec", name, "cat", SOAK_CONFIG_IN_CONTAINER])


def _replicaof(harness: Harness, name: str, master: str | None) -> None:
    """redis-cli prints an error reply on stdout and exits 0, so anything but an OK reply is a failure.

    A server already replicating that master answers REPLICAOF_ALREADY_CONNECTED, which is the desired state.
    """
    target = [master, REPLICA_PORT] if master is not None else ["NO", "ONE"]
    reply = harness.check(redis_cli(name, "REPLICAOF", *target)).strip()
    if reply not in REPLICAOF_OK_REPLIES:
        raise HarnessFailed(f"REPLICAOF {' '.join(target)} on {name} answered {reply!r}")


def _pair_names(args: argparse.Namespace) -> tuple[str, str]:
    replica, master = require_private_name(args.replica), require_private_name(args.master)
    if replica == master:
        raise HarnessFailed(f"--replica and --master are both {replica!r}")
    return replica, master


def _link_record(wait: LinkWait) -> dict[str, Any]:
    return {
        "outcome": wait.outcome.value,
        "seconds": round(wait.seconds, 3),
        "exit_code": wait.exit_code,
        "replica": dataclasses.asdict(wait.state) if wait.state is not None else None,
    }


def _master_state(harness: Harness, master: str) -> dict[str, Any] | None:
    reply = harness.run(redis_cli(master, "INFO", "replication"))
    return dataclasses.asdict(ReplicationState.parse(reply.stdout)) if reply.returncode == 0 else None


def replicate(args: argparse.Namespace, harness: Harness) -> int:
    """Make --replica a persistent replica of --master and wait until its first sync has finished."""
    replica, master = _pair_names(args)
    _require_pair_member(harness, replica)
    _write_replica_config(harness, replica, master)
    _replicaof(harness, replica, master)
    wait = harness.wait_until_linked(replica, args.deadline_secs)
    record = {
        "replica_name": replica,
        "master_name": master,
        **_link_record(wait),
        "config_text": _read_replica_config(harness, replica) if wait.outcome is not LinkOutcome.EXITED else None,
        "master": _master_state(harness, master),
    }
    write_record(args.out, record)
    log(f"{replica} -> {master}: {wait.outcome.value} after {wait.seconds:.1f}s")
    return 0 if wait.outcome is LinkOutcome.LINKED else 1


def _require_linked_replica(harness: Harness, replica: str, master: str) -> ReplicationState:
    state = ReplicationState.read(harness, replica)
    if not state.is_linked_replica_of(master):
        raise HarnessFailed(f"{replica} is not a linked replica of {master} (role {state.role}, master_host "
                            f"{state.master_host}, link {state.master_link_status}, sync in progress "
                            f"{state.master_sync_in_progress}); refusing to touch the pair")
    return state


def promote(args: argparse.Namespace, harness: Harness) -> int:
    """Switch-over: once --replica has caught up, it becomes the master and --master its persistent replica."""
    replica, master = _pair_names(args)
    for name in (replica, master):
        _require_pair_member(harness, name)
    _require_linked_replica(harness, replica, master)
    began = harness.clock()
    catch_up = wait_until_caught_up(harness, replica, master, args.deadline_secs)
    head = {"replica_name": replica, "master_name": master, "catch_up": {
        "outcome": catch_up.outcome.value, "seconds": round(catch_up.seconds, 3),
        "replica_offset": catch_up.replica_offset, "master_offset": catch_up.master_offset}}
    if catch_up.outcome is CatchUpOutcome.NOT_CAUGHT_UP:
        write_record(args.out, {**head, "outcome": catch_up.outcome.value,
                                "seconds": round(harness.clock() - began, 3)})
        log(f"{replica} never caught up with {master} ({catch_up.replica_offset} vs {catch_up.master_offset}); "
            "nothing was switched")
        return 1
    before = SyncCounters.read(harness, replica)
    _write_replica_config(harness, replica, None)
    _replicaof(harness, replica, None)
    _write_replica_config(harness, master, replica)
    _replicaof(harness, master, replica)
    wait = harness.wait_until_linked(master, args.deadline_secs)
    after = SyncCounters.read(harness, replica)
    kind = resync_kind(before, after)
    record = {
        **head,
        "outcome": wait.outcome.value,
        "seconds": round(harness.clock() - began, 3),
        "link_seconds": round(wait.seconds, 3),
        "exit_code": wait.exit_code,
        "new_replica": dataclasses.asdict(wait.state) if wait.state is not None else None,
        "sync_before": dataclasses.asdict(before),
        "sync_after": dataclasses.asdict(after),
        "sync_delta": sync_delta(before, after),
        "resync_kind": kind.value,
    }
    write_record(args.out, record)
    log(f"{replica} promoted; {master} -> {replica}: {wait.outcome.value}, {kind.value} resync")
    return 0 if wait.outcome is LinkOutcome.LINKED else 1


class ForcedResyncOutcome(enum.Enum):
    FULL = "full"
    NOT_FULL = "not_full"
    NOT_FLUSHED = "not_flushed"
    TIMED_OUT = "timed_out"
    EXITED = "exited"


#: A re-attach whose link never came up: the outcome, whatever the master's counters say.
FORCED_RESYNC_LINK_FAILURES = {
    LinkOutcome.TIMED_OUT: ForcedResyncOutcome.TIMED_OUT,
    LinkOutcome.EXITED: ForcedResyncOutcome.EXITED,
}


def force_full_resync(args: argparse.Namespace, harness: Harness) -> int:
    """Detach --replica, FLUSHALL it, re-attach it, and prove from --master's sync_full that it resynced in full.

    The recipe the 2026-12-17 smoke test measured. Refused unless --replica is now a linked replica of
    --master, so a swapped argument never flushes the pair's master.
    """
    replica, master = _pair_names(args)
    _require_pair_member(harness, replica)
    _require_linked_replica(harness, replica, master)
    began = harness.clock()
    before = SyncCounters.read(harness, master)
    head = {"replica_name": replica, "master_name": master, "sync_before": dataclasses.asdict(before)}
    _replicaof(harness, replica, None)
    flushed = harness.check(redis_cli(replica, "FLUSHALL")).strip()
    if flushed != "OK":
        raise HarnessFailed(f"FLUSHALL on {replica} answered {flushed!r}")
    keys = int(harness.check(redis_cli(replica, "DBSIZE")).strip())
    if keys != 0:
        write_record(args.out, {**head, "outcome": ForcedResyncOutcome.NOT_FLUSHED.value, "dbsize_after_flush": keys,
                                "seconds": round(harness.clock() - began, 3)})
        log(f"{replica} still holds {keys} keys after FLUSHALL; left detached, not re-attached to {master}")
        return 1
    _replicaof(harness, replica, master)
    wait = harness.wait_until_linked(replica, args.deadline_secs)
    after = SyncCounters.read(harness, master)
    kind = resync_kind(before, after)
    if wait.outcome is not LinkOutcome.LINKED:
        outcome = FORCED_RESYNC_LINK_FAILURES[wait.outcome]
    else:
        outcome = ForcedResyncOutcome.FULL if kind is ResyncKind.FULL else ForcedResyncOutcome.NOT_FULL
    record = {
        **head,
        "outcome": outcome.value,
        "dbsize_after_flush": keys,
        "sync_after": dataclasses.asdict(after),
        "sync_delta": sync_delta(before, after),
        "resync_kind": kind.value,
        "link": _link_record(wait),
        "config_text": _read_replica_config(harness, replica) if wait.outcome is not LinkOutcome.EXITED else None,
        "seconds": round(harness.clock() - began, 3),
    }
    write_record(args.out, record)
    log(f"{replica} -> {master}: {outcome.value} ({kind.value} resync by the master's counters)")
    return 0 if outcome is ForcedResyncOutcome.FULL else 1


#: Each load-rate option and the env var that carries it into the load script. The record keeps the typed value.
LOAD_RATE_OPTIONS = {
    "tick_secs": "LOAD_TICK_SECS",
    "reads_per_tick": "LOAD_READS_PER_TICK",
    "ticks_per_cycle": "LOAD_TICKS_PER_CYCLE",
    "write_pool": "LOAD_WRITE_POOL",
    "cycles": "LOAD_CYCLES",
}


def _env_number(value: int | float) -> str:
    """An option value as the load script reads it: an integral float without its ``.0``, so 1.0 is ``1``."""
    return f"{value:g}" if isinstance(value, float) else str(value)


def start_load(args: argparse.Namespace, harness: Harness) -> int:
    """Start the endurance load (falkordb_soak_endurance_load.sh) under sh in a container on the pair network."""
    name, network, master = (require_private_name(value) for value in (args.name, args.network, args.master))
    servers = [require_private_name(server) for server in args.servers]
    rates: dict[str, int | float] = {option: getattr(args, option) for option in LOAD_RATE_OPTIONS}
    env = {"LOAD_MASTER": master, "LOAD_SERVERS": " ".join(servers), "LOAD_GRAPH": args.graph,
           **{LOAD_RATE_OPTIONS[option]: _env_number(value) for option, value in rates.items()},
           "LOAD_DIR": LOAD_DIR_IN_CONTAINER}
    harness.check([
        "docker", "create", "--name", name, "--restart", "no", *args.ownership.docker_label_args(),
        "--network", network, "--entrypoint", "sh",
        *(word for key, value in env.items() for word in ("-e", f"{key}={value}")),
        args.image, LOAD_SCRIPT_IN_CONTAINER,
    ])
    harness.check(["docker", "cp", str(LOAD_SCRIPT), f"{name}:{LOAD_SCRIPT_IN_CONTAINER}"])
    harness.check(["docker", "start", name])
    state = ContainerState.read(harness.run, name)
    record = {
        "name": name,
        "image": args.image,
        "image_id": harness.check(["docker", "inspect", "--format", "{{.Image}}", name]).strip(),
        **args.ownership.record(),
        "network": network,
        "master": master,
        "servers": servers,
        "graph": args.graph,
        "rates": rates,
        "status": state.status,
        "exit_code": state.exit_code if state.status != "running" else None,
    }
    write_record(args.out, record)
    log(f"{name}: load {state.status} against {master} (servers {' '.join(servers)})")
    return 0 if state.status == "running" else 1


class SampleState(enum.Enum):
    SAMPLES = "samples"
    NO_SAMPLES = "no samples"


@dataclass(frozen=True)
class ServerMemory:
    samples: int
    error_samples: int
    first_t: int | None
    last_t: int | None
    min_used_memory: int | None
    max_used_memory: int | None


class TornLine(ValueError):
    """A sample file line before the last that does not parse: the file is damaged, not merely cut short."""


@dataclass(frozen=True)
class JsonLines:
    lines: list[dict[str, Any]]
    torn_final_line: bool


def _json_lines(path: Path) -> JsonLines:
    """Every line of a load sample file. A final line that does not parse is one the load was still
    appending when it stopped or was copied, so it is dropped and reported; any earlier one fails."""
    if not path.exists():
        return JsonLines([], False)
    texts = [line for line in path.read_text().splitlines() if line.strip()]
    lines = []
    for number, text in enumerate(texts, start=1):
        try:
            lines.append(json.loads(text))
        except json.JSONDecodeError as exc:
            if number == len(texts):
                return JsonLines(lines, True)
            raise TornLine(f"{path} line {number} does not parse: {exc}") from exc
    return JsonLines(lines, False)


def summarize_memory(lines: Sequence[dict[str, Any]]) -> dict[str, ServerMemory]:
    """Per server: good samples, error samples, the sample time span and the used_memory range."""
    summaries: dict[str, ServerMemory] = {}
    for server in dict.fromkeys(line["server"] for line in lines):
        own = [line for line in lines if line["server"] == server]
        good = [line for line in own if "error" not in line]
        used = [int(line["used_memory"]) for line in good]
        times = [int(line["t"]) for line in own]
        summaries[server] = ServerMemory(len(good), len(own) - len(good), min(times), max(times),
                                         min(used) if used else None, max(used) if used else None)
    return summaries


def summarize_ops(lines: Sequence[dict[str, Any]]) -> dict[str, dict[str, int]]:
    return {kind: {outcome: sum(int(line["ops"][kind][outcome]) for line in lines) for outcome in ("ok", "error")}
            for kind in LOAD_OP_KINDS}


def collect_load(args: argparse.Namespace, harness: Harness) -> int:
    """Copy the load's sample files out (a stopped container copies too) and summarise them."""
    name = require_private_name(args.name)
    args.dest.mkdir(parents=True, exist_ok=True)
    harness.check(["docker", "cp", f"{name}:{LOAD_DIR_IN_CONTAINER}/.", f"{args.dest}/"])
    memory_file, ops_file = _json_lines(args.dest / "memory.jsonl"), _json_lines(args.dest / "ops.jsonl")
    memory, ops = memory_file.lines, ops_file.lines
    state = SampleState.SAMPLES if memory else SampleState.NO_SAMPLES
    record = {
        "name": name,
        "dest": str(args.dest),
        "samples": state.value,
        "servers": {server: dataclasses.asdict(summary) for server, summary in summarize_memory(memory).items()},
        "cycles": len(ops),
        "ops": summarize_ops(ops),
        "torn_lines": {"memory": int(memory_file.torn_final_line), "ops": int(ops_file.torn_final_line)},
    }
    write_record(args.out, record)
    log(f"{name}: {state.value}, {len(memory)} memory lines, {len(ops)} ops tallies")
    return 0 if state is SampleState.SAMPLES else 1


def create_network(args: argparse.Namespace, harness: Harness) -> int:
    name = require_private_name(args.name)
    harness.check(["docker", "network", "create", *args.ownership.docker_label_args(), name])
    log(f"created network {name} for task {args.ownership.owner_task}")
    return 0


def remove_network(args: argparse.Namespace, harness: Harness) -> int:
    name = require_private_name(args.name)
    result = harness.run(["docker", "network", "rm", name])
    log(f"docker network rm {name}: exit {result.returncode} {(result.stdout + result.stderr).strip()}")
    return result.returncode


def _host_port(port_reply: str) -> int:
    first = port_reply.strip().splitlines()[0]
    return int(first.rpartition(":")[2])


class StopMode(enum.Enum):
    TERM = "term"
    KILL = "kill"


@dataclass(frozen=True)
class SoakStart:
    """What restart_soak reads before its first cycle, so the record can report only the soak's own changes."""

    manifest: str | None
    crash_lines: int


def restart_soak(args: argparse.Namespace, harness: Harness) -> int:
    """Run the cycles; a failure part-way still writes every finished cycle, with the failure as ``aborted``."""
    name = require_private_name(args.name)
    mode = StopMode(args.stop_mode)
    head = {"name": name, "stop_mode": mode.value, "restarts": args.restarts, "deadline_secs": args.deadline_secs}
    before = SoakStart(_read_manifest(harness, name), _crash_lines(harness, name))
    cycles: list[dict[str, Any]] = []
    try:
        for cycle in range(1, args.restarts + 1):
            cycles.append(_soak_cycle(harness, name, mode, cycle, args.deadline_secs))
            outcome = cycles[-1]["outcome"]
            log(f"{name} cycle {cycle}/{args.restarts} ({mode.value}): {outcome['kind']} after "
                f"{outcome['seconds']:.1f}s")
    except BaseException as exc:
        aborted = f"{type(exc).__name__}: {exc}"
        write_record(args.out, {**head, **_soak_result(harness, name, before, cycles, aborted=aborted)})
        raise
    record = {**head, **_soak_result(harness, name, before, cycles, aborted=None)}
    write_record(args.out, record)
    log(f"{name}: tallies {record['tallies']}, manifest unchanged: {record['manifest_unchanged']}")
    return 0 if record["tallies"][OutcomeKind.SERVED.value] == args.restarts and record["manifest_unchanged"] else 1


def _soak_cycle(harness: Harness, name: str, mode: StopMode, cycle: int, deadline_secs: float) -> dict[str, Any]:
    began = harness.clock()
    _stop_and_start(harness, name, mode)
    command_secs = harness.clock() - began
    outcome = harness.wait_until_served(name, deadline_secs)
    if outcome.kind is OutcomeKind.STALLED:
        _kill_if_running(harness, name)
    return {"cycle": cycle, "command_secs": round(command_secs, 3), "outcome": outcome_record(outcome)}


def _soak_result(harness: Harness, name: str, before: SoakStart, cycles: list[dict[str, Any]], *,
                 aborted: str | None) -> dict[str, Any]:
    manifest_after = _read_manifest(harness, name)
    crash_lines_after = _crash_lines(harness, name)
    return {
        "aborted": aborted,
        "cycles": cycles,
        "tallies": {kind.value: sum(c["outcome"]["kind"] == kind.value for c in cycles) for kind in OutcomeKind},
        "manifest_before": before.manifest,
        "manifest_after": manifest_after,
        "manifest_unchanged": None if before.manifest is None or manifest_after is None
        else before.manifest == manifest_after,
        "crashed_by_signal_lines": crash_lines_after - before.crash_lines,
        "crashed_by_signal_lines_before_soak": before.crash_lines,
    }


def _stop_and_start(harness: Harness, name: str, mode: StopMode) -> None:
    if mode is StopMode.TERM:
        harness.check(["docker", "restart", "-t", RESTART_STOP_TIMEOUT_SECS, name])
        return
    _kill_if_running(harness, name)
    harness.check(["docker", "start", name])


def _kill_if_running(harness: Harness, name: str) -> None:
    """docker refuses to kill a container that is not running, so one that already exited is left as it is."""
    if ContainerState.read(harness.run, name).status == "running":
        harness.check(["docker", "kill", name])


def _read_manifest(harness: Harness, name: str) -> str | None:
    result = harness.run(["docker", "exec", name, "cat", AOF_MANIFEST_IN_CONTAINER])
    return result.stdout if result.returncode == 0 else None


def _crash_lines(harness: Harness, name: str) -> int:
    result = harness.run(["docker", "logs", name])
    return sum(CRASH_LOG_MARKER in line for line in (result.stdout + result.stderr).splitlines())


def remove(args: argparse.Namespace, harness: Harness) -> int:
    name = require_private_name(args.name)
    result = harness.run(["docker", "rm", "-f", name])
    log(f"docker rm -f {name}: exit {result.returncode} {(result.stdout + result.stderr).strip()}")
    return result.returncode


def copy_out(args: argparse.Namespace, harness: Harness) -> int:
    """Copy a running server's restore set by reading its host data dir; the server is never driven."""
    source = args.source_container
    container = Container.parse(source, harness.check(["docker", "inspect", source]))
    if container.status != "running" or container.data_mount is None:
        raise HarnessFailed(f"{source} is {container.status} with data mount {container.data_mount}; "
                            f"copy-out reads a running server's mounted {DATA_DIR_IN_CONTAINER}")
    host_dir = Path(container.data_mount)
    config = ServerAofConfig.parse(harness.check(redis_cli(source, "--json", "CONFIG", "GET", *AOF_CONFIG_KEYS)))
    if config.dir != DATA_DIR_IN_CONTAINER or config.appendonly != "yes":
        raise HarnessFailed(f"{source} has dir {config.dir} and appendonly {config.appendonly}; copy-out needs "
                            f"the AOF on and written to the mounted {DATA_DIR_IN_CONTAINER}")
    copied_manifest = args.dest / config.appenddirname / config.manifest_name
    began = harness.clock()
    try:
        copied_manifest.unlink(missing_ok=True)
        before = _persistence(harness, source)
        manifest_text, files = _copy_restore_set(host_dir, config, args.dest)
        after = _persistence(harness, source)
        _require_no_rewrite(before, after)
    except BaseException:
        copied_manifest.unlink(missing_ok=True)
        log(f"left no {config.manifest_name} under {args.dest}, so the partial copy is not loadable")
        raise
    record = {
        "source_container": source,
        "host_dir": str(host_dir),
        "dest": str(args.dest),
        "manifest": manifest_text,
        "files": files,
        "before": dataclasses.asdict(before),
        "after": dataclasses.asdict(after),
        "rdb_saved_during_copy": after.rdb_saves != before.rdb_saves,
        "seconds": round(harness.clock() - began, 3),
    }
    write_record(args.out, record)
    log(f"copied {len(files)} files ({sum(files.values())} bytes) from {host_dir} to {args.dest}")
    return 0


def _persistence(harness: Harness, source: str) -> SaveState:
    try:
        return SaveState.parse(harness.check(redis_cli(source, "INFO", "persistence")))
    except ExportFailed as exc:
        raise HarnessFailed(str(exc)) from exc


def _require_no_rewrite(before: SaveState, after: SaveState) -> None:
    problems = [f"aof_rewrites {before.aof_rewrites}->{after.aof_rewrites}"] if (
        before.aof_rewrites != after.aof_rewrites) else []
    for when, state in (("before", before), ("after", after)):
        busy = {"loading": state.loading, "aof_rewrite_in_progress": state.aof_rewrite_in_progress,
                "aof_rewrite_scheduled": state.aof_rewrite_scheduled}
        problems += [f"{field}:{value} {when} the copy" for field, value in busy.items() if value != "0"]
        if state.aof_enabled != "1":
            problems.append(f"aof_enabled:{state.aof_enabled} {when} the copy")
    if problems:
        raise HarnessFailed(f"an AOF rewrite or load overlapped the copy ({'; '.join(problems)}): the manifest "
                            "may name files that were replaced mid-copy, so the copy is refused; re-run it")


def _copy_restore_set(host_dir: Path, config: ServerAofConfig, dest: Path) -> tuple[str, dict[str, int]]:
    manifest = Path(config.appenddirname) / config.manifest_name
    try:
        manifest_bytes = (host_dir / manifest).read_bytes()
        loaded = [Path(config.appenddirname) / name for name in loaded_aof_file_names(manifest_bytes.decode())]
        (dest / config.appenddirname).mkdir(parents=True, exist_ok=True)
        for relative in (Path(RDB_FILE), *loaded):
            shutil.copy2(host_dir / relative, dest / relative)
        (dest / manifest).write_bytes(manifest_bytes)
        shutil.copystat(host_dir / manifest, dest / manifest)
    except OSError as exc:
        raise HarnessFailed(f"copying the restore set failed ({exc}); a vanished file means a rewrite "
                            "replaced it mid-copy") from exc
    files = {str(relative): (dest / relative).stat().st_size for relative in (Path(RDB_FILE), *loaded, manifest)}
    return manifest_bytes.decode(), files


class ExpiryState(enum.Enum):
    EXPIRED = "expired"
    UNLABELLED = "unlabelled"
    UNREADABLE = "unreadable"


@dataclass(frozen=True)
class ExpiryVerdict:
    name: str
    state: ExpiryState | None
    owner_task: int | None
    expires_at: str | None

    @classmethod
    def judge(cls, name: str, labels: dict[str, str] | None, now: datetime) -> "ExpiryVerdict":
        """``state`` is None for a container still inside its expiry."""
        labels = labels or {}
        raw_owner = labels.get(OWNER_TASK_LABEL)
        owner_task = int(raw_owner) if raw_owner is not None and raw_owner.isdigit() else None
        expires_at = labels.get(EXPIRES_AT_LABEL)
        if expires_at is None:
            return cls(name, ExpiryState.UNLABELLED, owner_task, None)
        try:
            when = Ownership.parse(owner_task or 0, expires_at).expires_at
        except InvalidOwnership:
            return cls(name, ExpiryState.UNREADABLE, owner_task, expires_at)
        return cls(name, ExpiryState.EXPIRED if when < now else None, owner_task, expires_at)

    def record(self) -> dict[str, Any]:
        assert self.state is not None
        return {"name": self.name, "state": self.state.value, "owner_task": self.owner_task,
                "expires_at": self.expires_at}


def expired(args: argparse.Namespace, harness: Harness) -> int:
    """List private containers past their expiry label, or with none that reads; removes nothing."""
    now = harness.now()
    listing = harness.check(["docker", "ps", "-a", "--filter", f"name={PRIVATE_NAME_PREFIX}",
                             "--format", "{{.Names}}"])
    verdicts = []
    for name in (line.strip() for line in listing.splitlines()):
        if not is_private_name(name):
            continue
        labels = json.loads(harness.check(["docker", "inspect", "--format", "{{json .Config.Labels}}", name]))
        verdicts.append(ExpiryVerdict.judge(name, labels, now))
    listed = [verdict.record() for verdict in verdicts if verdict.state is not None]
    write_record(args.out, {"now": now.isoformat(), "containers": listed})
    for entry in listed:
        log(f"{entry['name']}: {entry['state']} (owner task {entry['owner_task']}, expires {entry['expires_at']})")
    return 1 if listed else 0


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run private FalkorDB containers and networks for the FalkorDB "
                                                 "soaks (tasks 12459 and 14521).")
    parser.set_defaults(poll_secs=DEFAULT_POLL_SECS)
    commands = parser.add_subparsers(dest="command", required=True)
    polling = argparse.ArgumentParser(add_help=False)
    polling.add_argument("--poll-secs", type=float, default=DEFAULT_POLL_SECS)
    polling.add_argument("--deadline-secs", type=float, required=True,
                         help="a boot still not answering PONG after this long is STALLED")
    polling.add_argument("--out", type=Path, required=True, help="JSON record to write")
    owned = argparse.ArgumentParser(add_help=False)
    owned.add_argument("--owner-task", type=int, required=True, help="task id that owns what is created")
    owned.add_argument("--expires-at", required=True, help="ISO-8601 time with a UTC offset after which "
                                                           "what is created may be removed")

    start_cmd = commands.add_parser("start", parents=[polling, owned], help="create and start a private container")
    start_cmd.add_argument("--name", required=True)
    start_cmd.add_argument("--image", required=True)
    start_cmd.add_argument("--data", type=Path, help="host dir whose contents are copied into the data dir")
    start_cmd.add_argument("--redis-args", required=True)
    start_cmd.add_argument("--falkordb-args", required=True)
    start_cmd.add_argument("--memory", default=DEFAULT_MEMORY)
    start_cmd.add_argument("--network", help="private network to join; makes the container a replica-pair member")
    start_cmd.set_defaults(handler=start)

    soak_cmd = commands.add_parser("restart-soak", parents=[polling], help="restart a private container N times")
    soak_cmd.add_argument("--name", required=True)
    soak_cmd.add_argument("--restarts", type=int, required=True)
    soak_cmd.add_argument("--stop-mode", choices=[mode.value for mode in StopMode], required=True)
    soak_cmd.set_defaults(handler=restart_soak)

    copy_cmd = commands.add_parser("copy-out", help="read-only copy of a running server's restore set")
    copy_cmd.add_argument("--source-container", required=True)
    copy_cmd.add_argument("--dest", type=Path, required=True)
    copy_cmd.add_argument("--out", type=Path, required=True, help="JSON record to write")
    copy_cmd.set_defaults(handler=copy_out)

    remove_cmd = commands.add_parser("remove", help="force-remove a private container")
    remove_cmd.add_argument("--name", required=True)
    remove_cmd.set_defaults(handler=remove)

    pair = argparse.ArgumentParser(add_help=False)
    pair.add_argument("--replica", required=True, help="private pair member to act on as the replica")
    pair.add_argument("--master", required=True, help="private pair member, addressed by its container name")

    replicate_cmd = commands.add_parser("replicate", parents=[polling, pair],
                                        help="persistently make --replica a replica of --master")
    replicate_cmd.set_defaults(handler=replicate)

    promote_cmd = commands.add_parser("promote", parents=[polling, pair],
                                      help="switch-over: --replica becomes master, --master its replica")
    promote_cmd.set_defaults(handler=promote)

    resync_cmd = commands.add_parser("force-full-resync", parents=[polling, pair],
                                     help="detach, FLUSHALL and re-attach --replica; pass only on a full resync")
    resync_cmd.set_defaults(handler=force_full_resync)

    load_cmd = commands.add_parser("start-load", parents=[owned], help="start the endurance load on a pair network")
    load_cmd.add_argument("--name", required=True)
    load_cmd.add_argument("--image", required=True, help="a FalkorDB image: it carries sh and redis-cli")
    load_cmd.add_argument("--network", required=True)
    load_cmd.add_argument("--master", required=True, help="the pair member that takes the writes")
    load_cmd.add_argument("--servers", nargs="+", required=True, help="pair members to read from and sample")
    load_cmd.add_argument("--graph", required=True)
    load_cmd.add_argument("--tick-secs", type=float, default=1.0)
    load_cmd.add_argument("--reads-per-tick", type=int, default=5)
    load_cmd.add_argument("--ticks-per-cycle", type=int, default=60)
    load_cmd.add_argument("--write-pool", type=int, default=3600)
    load_cmd.add_argument("--cycles", type=int, default=0, help="0 runs until the container is removed")
    load_cmd.add_argument("--out", type=Path, required=True, help="JSON record to write")
    load_cmd.set_defaults(handler=start_load)

    collect_cmd = commands.add_parser("collect-load", help="copy out and summarise the endurance load's samples")
    collect_cmd.add_argument("--name", required=True)
    collect_cmd.add_argument("--dest", type=Path, required=True)
    collect_cmd.add_argument("--out", type=Path, required=True, help="JSON record to write")
    collect_cmd.set_defaults(handler=collect_load)

    expired_cmd = commands.add_parser("expired", help="list private containers past their expiry label")
    expired_cmd.add_argument("--out", type=Path, required=True, help="JSON record to write")
    expired_cmd.set_defaults(handler=expired)

    network_cmd = commands.add_parser("create-network", parents=[owned], help="create a private network")
    network_cmd.add_argument("--name", required=True)
    network_cmd.set_defaults(handler=create_network)

    remove_network_cmd = commands.add_parser("remove-network", help="remove a private network")
    remove_network_cmd.add_argument("--name", required=True)
    remove_network_cmd.set_defaults(handler=remove_network)
    return parser.parse_args(argv)


def main(
    argv: Sequence[str] | None = None,
    *,
    run: Runner = run_soak_command,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> int:
    args = parse_args(argv)
    harness = Harness(run, clock, sleep, args.poll_secs, now)
    try:
        if getattr(args, "expires_at", None) is not None:
            args.ownership = Ownership.parse(args.owner_task, args.expires_at)
        return args.handler(args, harness)
    except (NotAPrivateContainer, HarnessFailed, InvalidOwnership) as exc:
        log(f"FAILED: {exc}")
        return 2
    except (ValueError, LookupError, TypeError) as exc:
        log(f"FAILED: docker or redis-cli gave a reply this harness cannot read ({type(exc).__name__}: {exc})")
        return 2


if __name__ == "__main__":
    sys.exit(main())
