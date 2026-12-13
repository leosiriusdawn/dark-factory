import os, subprocess, sys, time
D = os.path.dirname(os.path.abspath(__file__))
script = 'setsid sh -c "sleep 3; touch %s/marker" >/dev/null 2>&1 </dev/null & echo started'
def run(prefix, label):
    m = f'{D}/marker'
    if os.path.exists(m): os.remove(m)
    t0 = time.perf_counter()
    p = subprocess.Popen([*prefix, 'sh', '-c', script % D], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    time.sleep(0.5)
    try:
        fds = {f: os.readlink(f'/proc/{c}/fd/{f}') for c in [] for f in []}
    except Exception: pass
    out, err = p.communicate()
    dt = time.perf_counter() - t0
    print(f'{label:22s} rc={p.returncode} wall={dt:5.2f}s marker_at_return={os.path.exists(m)} out={out!r} err={err[:80]!r}')
    time.sleep(3.5)
run([], 'plain')
for d in ['-D', '-DD', '-DDD']:
    run(['/usr/bin/strace', d, '-f', '--seccomp-bpf', '-qq', '-o', f'{D}/ff{d}.st', '-e', 'trace=%file'], 'strace ' + d)
run(['/usr/bin/strace', '-f', '--seccomp-bpf', '-qq', '-o', f'{D}/ff-noD.st', '-e', 'trace=%file'], 'strace (no -D)')
