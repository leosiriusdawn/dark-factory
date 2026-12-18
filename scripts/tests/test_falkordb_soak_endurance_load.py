"""scripts/falkordb_soak_endurance_load.sh: the replica-route re-soak's endurance load (task 14521).

The real script runs under the host's sh with a stub ``redis-cli`` first on
PATH. The stub logs every invocation's argv, answers ``INFO memory``, and fails
like ``redis-cli -e`` does (non-zero exit) for the host ``falkordb-soak-down``
and for any argument holding ``STUB_FAIL_MARKER``. LOAD_TICK_SECS=0 and a
bounded LOAD_CYCLES keep the loop short with no real sleeps.
"""

import json
import os
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path

import pytest

# whole_tree_guard: the module anchors on the scripts dir to run the sh script,
# which no import reaches. medium: each test runs that script once.
pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

SCRIPT = Path(__file__).resolve().parents[1] / "falkordb_soak_endurance_load.sh"
MASTER = "falkordb-soak-14521-m"
REPLICA = "falkordb-soak-14521-r"
DOWN = "falkordb-soak-down"
GRAPH = "know_live"
FIELD_SEP = "\x1f"
RECORD_SEP = "\x1e\n"

STUB = r"""#!/bin/sh
for arg in "$@"; do printf '%s\037' "$arg" >> "$STUB_LOG"; done
printf '\036\n' >> "$STUB_LOG"
host=""
previous=""
for arg in "$@"; do
    if [ "$previous" = "-h" ]; then host="$arg"; fi
    previous="$arg"
done
if [ "$host" = "falkordb-soak-down" ]; then
    echo "Could not connect to Redis at $host:6379: Name does not resolve" >&2
    exit 1
fi
if [ -n "$STUB_FAIL_MARKER" ]; then
    for arg in "$@"; do
        case "$arg" in *"$STUB_FAIL_MARKER"*) echo "(error) ERR injected failure"; exit 1;; esac
    done
fi
case " $* " in
    *" INFO memory "*) printf 'used_memory:1048576\r\nused_memory_rss:2097152\r\nused_memory_peak:3000000\r\n';;
    *) echo "1";;
esac
"""


@dataclass(frozen=True)
class Call:
    argv: tuple[str, ...]

    @property
    def host(self) -> str:
        return self.argv[self.argv.index("-h") + 1]

    @property
    def command(self) -> tuple[str, ...]:
        """The redis command and its arguments, after the client options."""
        return self.argv[self.argv.index("-h") + 2:]

    @property
    def query(self) -> str:
        return self.command[2] if len(self.command) > 2 and self.command[0].startswith("GRAPH.") else ""


@dataclass(frozen=True)
class Run:
    calls: list[Call]
    out: Path
    returncode: int
    stderr: str

    def lines(self, name: str) -> list[dict]:
        path = self.out / name
        return [json.loads(line) for line in path.read_text().splitlines()]

    def writes(self) -> list[Call]:
        return [c for c in self.calls if c.command[:2] == ("GRAPH.QUERY", GRAPH)]

    def reads(self) -> list[Call]:
        return [c for c in self.calls if c.command[:2] == ("GRAPH.RO_QUERY", GRAPH)]


def _run(tmp_path: Path, *, cycles: int = 1, ticks: int = 2, reads: int = 5, pool: int = 3600,
         servers: tuple[str, ...] = (MASTER, REPLICA), fail_marker: str = "") -> Run:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    stub = bin_dir / "redis-cli"
    stub.write_text(STUB)
    stub.chmod(0o755)
    log = tmp_path / "calls.log"
    out = tmp_path / "out"
    env = {
        **os.environ,
        "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
        "STUB_LOG": str(log),
        "STUB_FAIL_MARKER": fail_marker,
        "LOAD_MASTER": MASTER,
        "LOAD_SERVERS": " ".join(servers),
        "LOAD_GRAPH": GRAPH,
        "LOAD_CYCLES": str(cycles),
        "LOAD_TICKS_PER_CYCLE": str(ticks),
        "LOAD_TICK_SECS": "0",
        "LOAD_READS_PER_TICK": str(reads),
        "LOAD_WRITE_POOL": str(pool),
        "LOAD_DIR": str(out),
    }
    done = subprocess.run(["sh", str(SCRIPT)], env=env, capture_output=True, text=True, timeout=60)
    text = log.read_text() if log.exists() else ""
    calls = [Call(tuple(record.split(FIELD_SEP)[:-1])) for record in text.split(RECORD_SEP) if record]
    return Run(calls, out, done.returncode, done.stderr)


def test_the_script_has_a_sh_shebang_and_parses_under_sh() -> None:
    first = SCRIPT.read_text().splitlines()[0]
    assert first == "#!/bin/sh"
    done = subprocess.run(["sh", "-n", str(SCRIPT)], capture_output=True, text=True, timeout=10)
    assert done.returncode == 0, done.stderr


@pytest.mark.skipif(shutil.which("shellcheck") is None, reason="shellcheck absent: sh -n and the runtime tests "
                    "under sh are then the only checks")
def test_shellcheck_finds_no_bashism() -> None:
    """``sh -n`` checks syntax only; the runtime tests under sh catch bashisms only on the paths they run."""
    done = subprocess.run(["shellcheck", "--shell=sh", "--severity=warning", str(SCRIPT)], capture_output=True,
                          text=True, timeout=60)
    assert done.returncode == 0, done.stdout + done.stderr


def test_every_call_exits_non_zero_on_an_error_reply_and_names_its_host(tmp_path: Path) -> None:
    run = _run(tmp_path)

    assert run.returncode == 0, run.stderr
    assert run.calls
    for call in run.calls:
        assert "-e" in call.argv[:call.argv.index("-h")], call
        assert call.host in (MASTER, REPLICA), call


def test_each_tick_writes_one_episode_shape_to_the_master_by_uuid(tmp_path: Path) -> None:
    run = _run(tmp_path, cycles=2, ticks=3)

    writes = run.writes()
    assert len(writes) == 6
    for write in writes:
        assert write.host == MASTER
        query = write.query
        assert "MERGE (ep:Episodic {uuid: 'soak-load-" in query
        assert query.count(":Entity {uuid: 'soak-load-") == 2
        assert query.count(":MENTIONS") == 2
        assert query.count(":RELATES_TO") == 1
        assert " IN " not in query.upper()


def test_writes_cycle_through_a_bounded_slot_pool(tmp_path: Path) -> None:
    run = _run(tmp_path, cycles=2, ticks=3, pool=4)

    episodes = [write.query.split("MERGE (ep:Episodic {uuid: '")[1].split("'")[0] for write in run.writes()]
    assert len(episodes) == 6
    assert len(set(episodes)) == 4
    assert episodes[4:] == episodes[:2]
    assert all(uuid.startswith("soak-load-") for uuid in episodes)


def test_each_tick_issues_the_configured_reads_mixing_fulltext_and_range_reads(tmp_path: Path) -> None:
    run = _run(tmp_path, cycles=1, ticks=2, reads=5)

    reads = run.reads()
    assert len(reads) == 10
    fulltext = [r for r in reads if "CALL db.idx.fulltext.queryNodes('Entity'" in r.query]
    ranged = [r for r in reads if "MATCH (n:Entity {uuid: 'soak-load-" in r.query]
    assert fulltext and ranged
    assert len(fulltext) + len(ranged) == 10
    assert {r.host for r in reads} == {MASTER, REPLICA}
    for call in run.calls:
        assert " IN [" not in " ".join(call.argv).upper()
        assert " IN $" not in " ".join(call.argv).upper()


def test_each_cycle_creates_an_indexed_scratch_graph_then_deletes_it(tmp_path: Path) -> None:
    run = _run(tmp_path, cycles=2, ticks=1)

    deletes = [c for c in run.calls if c.command[0] == "GRAPH.DELETE"]
    assert len(deletes) == 2
    scratch = deletes[0].command[1]
    assert scratch != GRAPH
    scratch_calls = [c for c in run.calls if c.command[:2] == ("GRAPH.QUERY", scratch)]
    assert any("CREATE INDEX" in c.query.upper() for c in scratch_calls)
    assert any("CREATE (" in c.query.upper() for c in scratch_calls)
    first_delete = run.calls.index(deletes[0])
    assert all(run.calls.index(c) < first_delete for c in scratch_calls[:2])
    assert all(c.host == MASTER for c in [*scratch_calls, *deletes])


def test_never_issues_graph_copy(tmp_path: Path) -> None:
    run = _run(tmp_path, cycles=2)

    assert not any("GRAPH.COPY" in word.upper() for call in run.calls for word in call.argv)
    assert "GRAPH.COPY" not in SCRIPT.read_text().upper()


def test_memory_samples_one_line_per_server_per_cycle_with_integers(tmp_path: Path) -> None:
    run = _run(tmp_path, cycles=2, ticks=1)

    samples = run.lines("memory.jsonl")
    assert [(s["cycle"], s["server"]) for s in samples] == [(1, MASTER), (1, REPLICA), (2, MASTER), (2, REPLICA)]
    for sample in samples:
        assert (sample["used_memory"], sample["used_memory_rss"]) == (1048576, 2097152)
        assert isinstance(sample["t"], int)
        assert "error" not in sample


def test_a_down_server_gets_an_error_sample_never_omitted_or_zero_filled(tmp_path: Path) -> None:
    run = _run(tmp_path, cycles=1, ticks=1, servers=(MASTER, DOWN))

    assert run.returncode == 0, run.stderr
    samples = {s["server"]: s for s in run.lines("memory.jsonl")}
    assert set(samples) == {MASTER, DOWN}
    assert isinstance(samples[DOWN]["error"], str) and samples[DOWN]["error"]
    assert "used_memory" not in samples[DOWN]
    assert "used_memory_rss" not in samples[DOWN]


def test_ops_tally_counts_ok_and_error_per_kind_per_cycle(tmp_path: Path) -> None:
    run = _run(tmp_path, cycles=2, ticks=2, reads=4)

    tallies = run.lines("ops.jsonl")
    assert [t["cycle"] for t in tallies] == [1, 2]
    for tally in tallies:
        ops = tally["ops"]
        assert set(ops) == {"write", "fulltext_read", "range_read", "scratch_graph"}
        assert ops["write"] == {"ok": 2, "error": 0}
        assert ops["fulltext_read"]["ok"] + ops["range_read"]["ok"] == 8
        assert ops["fulltext_read"]["error"] == ops["range_read"]["error"] == 0
        assert ops["scratch_graph"] == {"ok": 1, "error": 0}


def test_a_failed_query_is_counted_as_an_error_and_the_loop_goes_on(tmp_path: Path) -> None:
    run = _run(tmp_path, cycles=2, ticks=2, reads=4, fail_marker="queryNodes")

    assert run.returncode == 0, run.stderr
    tallies = run.lines("ops.jsonl")
    assert len(tallies) == 2
    for tally in tallies:
        ops = tally["ops"]
        assert ops["fulltext_read"]["ok"] == 0
        assert ops["fulltext_read"]["error"] > 0
        assert ops["range_read"]["ok"] > 0
        assert ops["write"] == {"ok": 2, "error": 0}


@pytest.mark.parametrize("servers", [(MASTER, REPLICA), (MASTER, DOWN)])
def test_every_line_of_both_files_is_json(tmp_path: Path, servers: tuple[str, ...]) -> None:
    run = _run(tmp_path, cycles=2, ticks=1, servers=servers, fail_marker="CREATE INDEX")

    for name in ("memory.jsonl", "ops.jsonl"):
        for line in (run.out / name).read_text().splitlines():
            assert isinstance(json.loads(line), dict), line
