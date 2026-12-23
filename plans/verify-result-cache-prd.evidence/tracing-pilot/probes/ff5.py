import os, subprocess, sys, time
D = os.path.dirname(os.path.abspath(__file__))
SO = '<scratch>/tracing2/stracefork/tracer_stdio.so'
script = 'setsid sh -c "sleep 2; touch %s" >/dev/null 2>&1 </dev/null & echo started; echo e >&2; exit 3'
def go(label, prefix, st):
    m = f'{D}/marker-{label}'
    if os.path.exists(m): os.remove(m)
    t0 = time.perf_counter()
    p = subprocess.Popen([*prefix, 'sh', '-c', script % m], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    out, err = p.communicate(); dt = time.perf_counter() - t0
    at_ret = os.path.exists(m)
    for _ in range(100):
        if os.path.exists(m): break
        time.sleep(0.2)
    seen = st and os.path.exists(st) and ('marker-' + label) in open(st).read()
    exited = st and os.path.exists(st) and open(st).read().count('+++ exited')
    print(f'{label:10s} rc={p.returncode} return_wall={dt:5.2f}s marker_at_return={at_ret} marker_later={os.path.exists(m)} after={time.perf_counter()-t0:5.1f}s trace_saw_touch={seen} exit_lines={exited} out={out!r} err={err!r}')
go('plain', [], None)
for d in ['-D', '-DD']:
    st = f'{D}/ff5{d}.st'
    go('shim' + d, ['/usr/bin/env', f'LD_PRELOAD={SO}', '/usr/bin/strace', d, '-E', 'LD_PRELOAD', '-f', '--seccomp-bpf', '-q', '-o', st, '-e', 'trace=%file,%process'], st)
    st = f'{D}/ff5{d}-noshim.st'
    go('noshim' + d, ['/usr/bin/strace', d, '-f', '--seccomp-bpf', '-q', '-o', st, '-e', 'trace=%file,%process'], st)
