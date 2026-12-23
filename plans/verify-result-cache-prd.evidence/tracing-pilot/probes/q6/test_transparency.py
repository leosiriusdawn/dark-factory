"""Q6 probes: what a test can observe about a child under the wrapper. Each test records
observations into $Q6_OUT (one JSON line per probe) and asserts nothing about the wrapper."""
import json
import os
import signal
import subprocess
import sys
import time

OUT = os.environ['Q6_OUT']
PY = sys.executable
CHILD_IDS = 'import os,sys; print(os.getppid(), os.getpgrp(), os.getsid(0)); ' \
    'print([l.split()[1] for l in open("/proc/self/status") if l.startswith("TracerPid")][0]); ' \
    'print(repr(sys.argv[0]), os.environ.get("LD_PRELOAD"))'


def note(name, **values):
    with open(OUT, 'a') as fh:
        fh.write(json.dumps({'probe': name, **values}) + '\n')


def test_exit_status():
    note('exit 7', rc=subprocess.run(['sh', '-c', 'exit 7']).returncode)
    note('self SIGTERM', rc=subprocess.run(['sh', '-c', 'kill -TERM $$']).returncode)
    note('exec missing', err=repr(_err(lambda: subprocess.run(['/nonexistent/prog']))))
    note('exec not executable', err=repr(_err(lambda: subprocess.run(['/etc/hostname']))))
    note('relative ./ in cwd', rc=subprocess.run(['./true'], cwd='/usr/bin').returncode)


def _err(fn):
    try:
        fn()
    except Exception as exc:
        return type(exc).__name__ + ': ' + str(exc)
    return None


def test_signal_reaches_child():
    p = subprocess.Popen(['sleep', '30'])
    time.sleep(0.5)
    comm = open(f'/proc/{p.pid}/comm').read().strip()
    t0 = time.perf_counter()
    p.send_signal(signal.SIGTERM)
    rc = p.wait(timeout=10)
    note('SIGTERM to Popen pid', comm=comm, rc=rc, secs=round(time.perf_counter() - t0, 3))
    p = subprocess.Popen(['sleep', '30'], start_new_session=True)
    time.sleep(0.5)
    os.killpg(p.pid, signal.SIGKILL)
    note('killpg new session', rc=p.wait(timeout=10))
    t0 = time.perf_counter()
    try:
        subprocess.run(['sleep', '10'], timeout=1)
    except subprocess.TimeoutExpired:
        pass
    note('run timeout kills child', secs=round(time.perf_counter() - t0, 3))


def test_stdio():
    r = subprocess.run(['sh', '-c', 'cat; echo err >&2'], input=b'abc\n', capture_output=True)
    note('stdin->stdout, stderr', stdout=r.stdout.decode(), stderr=r.stderr.decode(), rc=r.returncode)
    r = subprocess.run(['sh', '-c', 'test -t 0 && echo tty || echo notty; ls -l /proc/$$/fd | wc -l'],
                       capture_output=True, stdin=subprocess.DEVNULL)
    note('fd count in child', stdout=r.stdout.decode())
    r = subprocess.run([PY, '-c', 'import os; print(sorted(int(f) for f in os.listdir("/proc/self/fd")))'],
                       capture_output=True, pass_fds=())
    note('python child open fds', stdout=r.stdout.decode().strip())


def test_identity():
    me = (os.getpid(), os.getpgrp(), os.getsid(0))
    for label, kw in [('default', {}), ('start_new_session', {'start_new_session': True}),
                      ('process_group=0', {'process_group': 0})]:
        r = subprocess.run([PY, '-c', CHILD_IDS], capture_output=True, text=True, **kw)
        note('identity ' + label, test_pid_pgrp_sid=me, child=r.stdout.split('\n')[:3], stderr=r.stderr[-300:])
    r = subprocess.run(['sh', '-c', 'echo $0'], capture_output=True, text=True)
    note('argv0 of sh', stdout=r.stdout.strip())
    r = subprocess.run([PY, '-c', 'import os; print(os.readlink("/proc/self/exe"))'], capture_output=True, text=True)
    note('/proc/self/exe of python child', stdout=r.stdout.strip())
    r = subprocess.run([PY, '-c', 'import os; print(os.environ.get("LD_PRELOAD"))'], capture_output=True, text=True,
                       env={**os.environ, 'LD_PRELOAD': '/usr/lib/x86_64-linux-gnu/libm.so.6'})
    note('test-supplied LD_PRELOAD kept', stdout=r.stdout.strip())


def test_ptrace_and_setuid():
    r = subprocess.run(['strace', '-qq', '-e', 'trace=none', 'true'], capture_output=True, text=True)
    note('child uses ptrace (strace true)', rc=r.returncode, stderr=r.stderr[-300:])
    r = subprocess.run(['sudo', '-n', '-l'], capture_output=True, text=True)
    note('setuid child (sudo -n -l)', rc=r.returncode, stderr=r.stderr[-300:], stdout_head=r.stdout[:80])


def test_daemonised_grandchild_return_time():
    marker = os.path.join(os.path.dirname(OUT), 'q6-marker-' + str(os.getpid()))
    t0 = time.perf_counter()
    r = subprocess.run(['sh', '-c', f'setsid sh -c "sleep 3; touch {marker}" >/dev/null 2>&1 </dev/null & echo started'],
                       capture_output=True, text=True)
    note('fire-and-forget returns', secs=round(time.perf_counter() - t0, 3), marker_at_return=os.path.exists(marker),
         stdout=r.stdout.strip())
