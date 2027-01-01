"""Adopting, finding and stopping every process a supervisor's attempt started.

Every case runs in a python process of its own: adopting orphans is
process-wide, and "stop all my descendants" inside pytest would take a sibling
test's processes with it.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
from collections.abc import Iterator
from typing import Any

import pytest
from df_pytest_child_env import workspace_child_env
from shared.proc_group import pid_running
from shared.testing_own_time import run_on_own_time

pytestmark = pytest.mark.medium

#: Longer than a script here can take to stop what it started, so a survivor is named by the script's own answer.
_SCRIPT_OWN_TIME_BUDGET_SECS = 120.0

_PRELUDE = '''
import json, os, signal, subprocess, sys, time
from orchestrator.descendant_processes import adopt_orphans, live_descendants, stop_descendants

SLEEP = 'import time; time.sleep(600)'

def python(code, **options):
    quiet = dict(stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return subprocess.Popen([sys.executable, '-c', code], **{**quiet, **options})

def started(code, **options):
    """The line, as JSON, of a child that runs on after printing it.

    Its Popen is dropped and may reap it, so no later wait may count on finding it."""
    child = python(code, stdout=subprocess.PIPE, text=True, **options)
    return json.loads(child.stdout.readline())

def orphan():
    """The pid of a process in its own session whose parent has exited."""
    parent = python(f"""
import subprocess, sys
quiet = dict(stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
print(subprocess.Popen([sys.executable, '-c', {SLEEP!r}], start_new_session=True, **quiet).pid, flush=True)
""", stdout=subprocess.PIPE, text=True)
    printed, _ = parent.communicate()
    return json.loads(printed)

def answer(**facts):
    print(json.dumps(facts), flush=True)
'''


@pytest.fixture
def run() -> Iterator[Any]:
    """Run a script after the prelude and return its answer; every pid under ``strays`` is killed afterwards."""
    strays: list[int] = []

    def run(script: str) -> dict[str, Any]:
        done = run_on_own_time(
            [sys.executable, '-c', _PRELUDE + script], budget=_SCRIPT_OWN_TIME_BUDGET_SECS, env=workspace_child_env())
        assert done.returncode == 0, done.stderr
        answer = json.loads(done.stdout.splitlines()[-1])
        strays.extend(answer.get('strays', []))
        return answer

    yield run
    for pid in strays:
        if pid_running(pid):
            os.kill(pid, signal.SIGKILL)


@pytest.mark.parametrize('adopting', [True, False])
def test_an_orphan_in_its_own_session_is_a_descendant_only_once_adopted(run: Any, adopting: bool) -> None:
    facts = run(f'''
if {adopting}:
    adopt_orphans()
pid = orphan()
answer(strays=[pid], found=pid in live_descendants())
''')

    assert facts['found'] is adopting


@pytest.mark.parametrize('adopting', [True, False])
def test_an_orphan_is_named_even_when_its_parent_exits_before_its_line_is_read(run: Any, adopting: bool) -> None:
    facts = run(f'''
start = python
def python(code, **options):
    child = start(code, **options)
    os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOWAIT)
    return child
if {adopting}:
    adopt_orphans()
pid = orphan()
answer(strays=[pid], found=pid in live_descendants())
''')

    assert facts['found'] is adopting


def test_a_whole_tree_is_stopped_however_it_resists(run: Any) -> None:
    facts = run('''
adopt_orphans()
stray = orphan()
tree = started(f"""
import json, os, signal, subprocess, sys
signal.signal(signal.SIGTERM, signal.SIG_IGN)
child = subprocess.Popen([sys.executable, '-c', '''
    + "'''" + '''
import os, subprocess, sys, time
grandchild = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(600)"], start_new_session=True)
print(grandchild.pid, flush=True)
time.sleep(600)
''' + "'''" + '''], stdout=subprocess.PIPE, text=True)
print(json.dumps([os.getpid(), child.pid, int(child.stdout.readline())]), flush=True)
import time; time.sleep(600)
""")
pids = [stray, *tree]
before = sorted(live_descendants())
survivors = stop_descendants(grace_secs=0.5, deadline_secs=60)
try:
    os.waitpid(-1, os.WNOHANG)
    children_left = True
except ChildProcessError:
    children_left = False
answer(strays=pids, before=before, pids=sorted(pids), survivors=list(survivors), children_left=children_left)
''')

    assert facts['before'] == facts['pids'] and len(facts['pids']) == 4
    assert facts['survivors'] == []
    assert not facts['children_left'], 'a stopped process was left as a zombie'
    assert not any(pid_running(pid) for pid in facts['pids'])


def test_what_starts_while_the_tree_is_stopped_is_stopped_too(run: Any) -> None:
    facts = run('''
adopt_orphans()
first = started("""
import os, signal, time
def respawn(*_):
    if os.fork():
        os._exit(0)
signal.signal(signal.SIGTERM, respawn)
print(os.getpid(), flush=True)
while True:
    time.sleep(1)
""")
survivors = stop_descendants(grace_secs=0.5, deadline_secs=60)
answer(first=first, survivors=list(survivors), left=list(live_descendants()))
''')

    assert (facts['survivors'], facts['left']) == ([], [])


def test_a_process_that_is_not_a_descendant_is_left_alone(run: Any) -> None:
    with subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(600)']) as bystander:
        try:
            facts = run(f'''
adopt_orphans()
python(SLEEP)
seen = {bystander.pid} in live_descendants()
stop_descendants(grace_secs=5, deadline_secs=60)
answer(seen=seen)
''')

            assert not facts['seen']
            assert pid_running(bystander.pid)
        finally:
            bystander.kill()


def test_with_nothing_running_there_is_nothing_to_wait_for(run: Any) -> None:
    facts = run('''
adopt_orphans()
answer(survivors=list(stop_descendants(grace_secs=3600, deadline_secs=7200)))
''')

    assert facts['survivors'] == []


def test_what_outlives_the_deadline_is_named(run: Any) -> None:
    facts = run('''
adopt_orphans()
pid = started("""
import os, signal, time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
print(os.getpid(), flush=True)
time.sleep(600)
""")
answer(strays=[pid], pid=pid, survivors=list(stop_descendants(grace_secs=60, deadline_secs=0.2)))
''')

    assert facts['survivors'] == [facts['pid']]
