import os, subprocess, sys, time
D = os.path.dirname(os.path.abspath(__file__))
SO = '<scratch>/tracing2/stracefork/tracer_stdio.so'
script = 'setsid sh -c "sleep 3; touch %s/marker" >/dev/null 2>&1 </dev/null & echo started; echo e >&2; exit 3'
for d in ['-D', '-DD']:
    m = f'{D}/marker'
    if os.path.exists(m): os.remove(m)
    t0 = time.perf_counter()
    argv = ['/usr/bin/env', f'LD_PRELOAD={SO}', '/usr/bin/strace', d, '-E', 'LD_PRELOAD', '-f', '--seccomp-bpf', '-qq', '-o', f'{D}/ff4{d}.st', '-e', 'trace=%file', 'sh', '-c', script % D]
    p = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    out, err = p.communicate(); dt = time.perf_counter() - t0
    print(f'{d:5s} rc={p.returncode} wall={dt:5.2f}s marker_at_return={os.path.exists(m)} out={out!r} err={err!r}')
    time.sleep(3.5)
    print('   trace has LD_PRELOAD in tracee?', 'tracer_stdio' in open(f'{D}/ff4{d}.st').read(), 'lines', len(open(f'{D}/ff4{d}.st').read().splitlines()), 'marker now', os.path.exists(m))
