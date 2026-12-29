import asyncio, shlex
import pytest
from _git_fixtures import RepoSeed, seed_repo
from _off_loop_wait import await_off_loop
from _review_merge_repo import commit_on_main
from shared.testing_held_loop_clock import held_loop_clock, step_held_loop_clock
from shared.project_layout import verify_logs_dir
from orchestrator.config import OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.review_phase1 import run_phase1
pytestmark = [pytest.mark.usefixtures('code_default_config'), pytest.mark.medium]
BUDGET = 60.0

def cfg(repo, cmd, **kw):
    return OrchestratorConfig(**{**dict(project_root=repo, test_command=cmd, lint_command='true', type_check_command='true',
        concurrent_verify=False, verify_use_cgroup_scope=False, verify_command_timeout_secs=BUDGET), **kw})

def reached(path):
    return lambda: path if path.exists() else None

def streamed(repo, text):
    def look():
        for log in verify_logs_dir(repo).rglob('*.log'):
            if text in log.read_text(errors='replace'):
                return log
        return None
    return look

@pytest.mark.asyncio
async def test_marked(tmp_path):
    repo = seed_repo(tmp_path/'repo', RepoSeed(files=(('a','b'),), message='i'))
    go, waiting = tmp_path/'go', tmp_path/'waiting'
    cmd = (f'echo "@@REIFY_CLOCK_STOP@@ reason=slot"; touch {waiting}; until [ -e {go} ]; do sleep 0.02; done; '
           'echo "@@REIFY_CLOCK_START@@ waited=90"; echo suite-ran')
    c = cfg(repo, cmd)
    with held_loop_clock() as release:
        run = asyncio.ensure_future(run_phase1(c, GitOps(c.git, repo), None, None))
        try:
            await await_off_loop(streamed(repo, 'CLOCK_STOP'), run, what='stop streamed')
            await step_held_loop_clock(BUDGET + 30)
        finally:
            go.touch(); release()
            await asyncio.wait({run})
    r = run.result()
    assert r.verify.passed, (r.verify.summary, r.verify.test_output)

@pytest.mark.asyncio
async def test_killed(tmp_path):
    repo = seed_repo(tmp_path/'repo', RepoSeed(files=(('a','b'),), message='i'))
    c = cfg(repo, 'echo release-pass-ok; echo in-phase-seven; exec sleep infinity', verify_timeout_retries=0)
    with held_loop_clock() as release:
        run = asyncio.ensure_future(run_phase1(c, GitOps(c.git, repo), None, None))
        try:
            await await_off_loop(streamed(repo, 'in-phase-seven'), run, what='phase streamed')
            await step_held_loop_clock(BUDGET + 1)
        finally:
            release(); await asyncio.wait({run})
    r = run.result()
    print(r.killed, r.verify.summary, r.verify.test_output)
    [k] = r.killed
    assert 'in-phase-seven' in k.output_tail and k.log.exists()

@pytest.mark.asyncio
@pytest.mark.parametrize(('configured','runs'), [(2,2),(0,1)])
async def test_retry(tmp_path, configured, runs):
    repo = seed_repo(tmp_path/'repo', RepoSeed(files=(('a','b'),), message='i'))
    c = cfg(repo, 'exec sleep infinity', verify_command_timeout_secs=0.0, verify_timeout_retries=configured)
    r = await run_phase1(c, GitOps(c.git, repo), None, None)
    logs = sorted(p.name for p in verify_logs_dir(repo).rglob('test.run-*.log'))
    assert len(logs) == runs, logs

@pytest.mark.asyncio
async def test_modules(tmp_path):
    repo = seed_repo(tmp_path/'repo', RepoSeed(files=(
        ('alpha/orchestrator.yaml','test_command: "echo alpha-phase; exec sleep infinity"\n'),
        ('beta/orchestrator.yaml','test_command: "echo beta-ran"\n')), message='i'))
    c = cfg(repo, 'true', verify_timeout_retries=0)
    with held_loop_clock() as release:
        run = asyncio.ensure_future(run_phase1(c, GitOps(c.git, repo), None, None))
        try:
            await await_off_loop(streamed(repo, 'alpha-phase'), run, what='phase streamed')
            await await_off_loop(streamed(repo, 'beta-ran'), run, what='phase streamed')
            await step_held_loop_clock(BUDGET + 1)
        finally:
            release(); await asyncio.wait({run})
    r = run.result()
    print(r.killed, r.verify.summary, repr(r.verify.test_output))
    assert [k.unit for k in r.killed] == ['module:alpha:test']
