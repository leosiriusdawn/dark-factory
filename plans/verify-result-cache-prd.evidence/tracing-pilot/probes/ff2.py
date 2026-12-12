import os, subprocess, sys, time
D = os.path.dirname(os.path.abspath(__file__))
script = 'setsid sh -c "sleep 3; touch %s/marker" >/dev/null 2>&1 </dev/null & echo started'
def run(prefix, label):
    m = f'{D}/marker'
    if os.path.exists(m): os.remove(m)
    t0 = time.perf_counter()
    p = subprocess.Popen([*prefix, 'sh', '-c', script % D], stdout=subprocess.DEVNULL)
    rc = p.wait(); dt = time.perf_counter() - t0
    print(f'{label:22s} wait-only rc={rc} wall={dt:5.2f}s marker_at_return={os.path.exists(m)}')
    # find tracer fds
    time.sleep(3.5)
run([], 'plain')
for d in ['-D', '-DD']:
    run(['/usr/bin/strace', d, '-f', '--seccomp-bpf', '-qq', '-o', f'{D}/ff2{d}.st', '-e', 'trace=%file'], 'strace ' + d)
# which fds does the tracer hold?
p = subprocess.Popen(['/usr/bin/strace', '-DD', '-f', '--seccomp-bpf', '-qq', '-o', f'{D}/ff3.st', '-e', 'trace=%file', 'sleep', '2'], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
time.sleep(0.7)
import glob
for st in glob.glob('/proc/[0-9]*/comm'):
    try:
        if open(st).read().strip() == 'strace':
            pid = st.split('/')[2]
            cmd = open(f'/proc/{pid}/cmdline').read()
            if 'ff3.st' in cmd:
                print('tracer', pid, 'ppid', open(f'/proc/{pid}/stat').read().split()[3], {f: os.readlink(f'/proc/{pid}/fd/{f}') for f in os.listdir(f'/proc/{pid}/fd')})
    except OSError: pass
print('popen child', p.pid, {f: os.readlink(f'/proc/{p.pid}/fd/{f}') for f in os.listdir(f'/proc/{p.pid}/fd')})
p.communicate()
