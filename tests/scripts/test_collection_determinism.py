"""Two processes collecting one serial-default member see the same ordered node IDs (task 4609).

pytest-xdist has every worker collect independently and aborts the whole
session when their ordered node-ID lists differ. A member whose addopts apply
a worker count gets that comparison on every gate run. A member whose addopts
apply none (shared, sampler) runs serial on the gate, so a process-varying
node ID there stays invisible until a verify role parallelises it (task 3578).
The large test below diffs two concurrent collections of each such member,
under different hash seeds, so the defect class surfaces off the gate on the
``cost-class-off-gate-scripts`` offline-lane entry.

The unit half pins the helpers in ``collection_determinism.py``.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest
from collection_determinism import collected_node_ids, collection_divergence, serial_default_members
from pytest_config_discovery import REPO_ROOT, ROOT_CONFIG_NAME, discovered_pytest_configs

pytestmark = pytest.mark.whole_tree_guard

# Measured: one collect-only of shared took 155 s at loadavg 250 on 32 cores.
_COLLECTION_TIMEOUT_SECS = 1200

_LISTING = (
    'tests/test_a.py::test_one\n'
    'tests/test_a.py::TestX::test_two[param0]\n'
    'tests/test_b.py::test_three\n'
)


class TestCollectedNodeIds:
    def test_it_keeps_only_the_node_ids(self) -> None:
        stdout = f'{_LISTING}\n3 tests collected in 1.23s\n'

        assert collected_node_ids(stdout) == [
            'tests/test_a.py::test_one',
            'tests/test_a.py::TestX::test_two[param0]',
            'tests/test_b.py::test_three',
        ]

    def test_the_timed_summary_never_reaches_the_comparison(self) -> None:
        first = collected_node_ids(f'{_LISTING}\n3 tests collected in 1.23s\n')
        second = collected_node_ids(f'{_LISTING}\n3 tests collected in 9.87s\n')

        assert collection_divergence(first, second) is None

    def test_a_warnings_section_after_the_listing_is_not_read(self) -> None:
        stdout = (
            f'{_LISTING}\n'
            '=============================== warnings summary ===============================\n'
            'tests/test_a.py::test_one\n'
            '  /x/y.py:3: DeprecationWarning: old\n'
            '\n'
            '3 tests collected, 1 warning in 0.5s\n'
        )

        assert collected_node_ids(stdout) == collected_node_ids(_LISTING)

    def test_an_empty_collection_is_empty(self) -> None:
        assert collected_node_ids('\nno tests collected in 0.01s\n') == []


class TestCollectionDivergence:
    def test_identical_lists_do_not_diverge(self) -> None:
        assert collection_divergence(['a::x', 'a::y'], ['a::x', 'a::y']) is None

    def test_a_reorder_alone_diverges(self) -> None:
        message = collection_divergence(['a::x', 'a::y'], ['a::y', 'a::x'])

        assert message is not None
        assert 'index 0' in message
        assert 'a::x' in message and 'a::y' in message

    def test_an_id_present_in_one_list_only_is_named(self) -> None:
        message = collection_divergence(['a::x', 'a::y[<o at 0x1>]'], ['a::x', 'a::y[<o at 0x2>]'])

        assert message is not None
        assert 'index 1' in message
        assert 'a::y[<o at 0x1>]' in message and 'a::y[<o at 0x2>]' in message

    def test_a_longer_list_diverges_at_the_shorter_ones_end(self) -> None:
        message = collection_divergence(['a::x'], ['a::x', 'a::z'])

        assert message is not None
        assert 'index 1' in message
        assert 'a::z' in message


class TestSerialDefaultMembers:
    def test_it_keeps_each_member_whose_addopts_apply_no_worker_count(self) -> None:
        configs = {
            ROOT_CONFIG_NAME: {'addopts': "-m 'not large'"},
            'shared': {'addopts': "-m 'not large'"},
            'orchestrator': {'addopts': '-n 8 --dist loadgroup'},
            'escalation': {'addopts': '-n auto'},
            'listed': {'addopts': ['-m', 'not large']},
            'listed-parallel': {'addopts': ['-n', '4']},
            'bare': {'timeout': 300},
        }

        assert list(serial_default_members(configs)) == ['shared', 'listed', 'bare']

    def test_the_root_is_never_a_member(self) -> None:
        assert list(serial_default_members({ROOT_CONFIG_NAME: {}})) == []

    def test_an_addopts_that_will_not_tokenise_is_skipped_not_raised(self) -> None:
        configs = {'broken': {'addopts': "-m 'not large"}, 'shared': {'addopts': "-m 'not large'"}}

        assert list(serial_default_members(configs)) == ['shared']


_SERIAL_DEFAULT_MEMBERS = list(serial_default_members(discovered_pytest_configs()))


def test_the_serial_default_members_are_not_vacuous() -> None:
    assert 'shared' in _SERIAL_DEFAULT_MEMBERS


def _collect(member: str, seed: str, out: Path) -> tuple[subprocess.Popen[bytes], Path]:
    stdout = out / f'{member}-{seed}.stdout'
    with stdout.open('wb') as sink:
        process = subprocess.Popen(
            ['uv', 'run', '--directory', member, 'pytest', 'tests/', '--collect-only', '-q', '-p', 'no:cacheprovider'],
            cwd=REPO_ROOT,
            env={**os.environ, 'PYTHONHASHSEED': seed},
            stdout=sink,
            stderr=subprocess.STDOUT,
        )
    return process, stdout


@pytest.mark.large
@pytest.mark.timeout(_COLLECTION_TIMEOUT_SECS)
@pytest.mark.parametrize('member', _SERIAL_DEFAULT_MEMBERS)
def test_two_processes_collect_the_same_ordered_node_ids(member: str, tmp_path: Path) -> None:
    runs = [_collect(member, seed, tmp_path) for seed in ('1', '2')]
    try:
        for process, _stdout in runs:
            process.wait()
    finally:
        for process, _stdout in runs:
            if process.poll() is None:
                process.kill()
                process.wait()

    outputs = [stdout.read_text(encoding='utf-8', errors='replace') for _process, stdout in runs]
    for (process, _stdout), output in zip(runs, outputs, strict=True):
        assert process.returncode == 0, f'{member}: collect-only exited {process.returncode}\n{output[-4000:]}'
    first, second = (collected_node_ids(output) for output in outputs)
    assert first, f'{member}: collected no node IDs\n{outputs[0][-4000:]}'
    assert collection_divergence(first, second) is None, collection_divergence(first, second)
