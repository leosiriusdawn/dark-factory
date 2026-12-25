import subprocess,resource,glob,os,re,sys,time,random,json
D='/home/leo/src/warm-lanes/base/target.gen.673/debug/deps/'; T='/tmp/r7700/tree673'; W='/opt/reify-canon/ws'
os.makedirs('/tmp/r7700/tc',exist_ok=True)
env=dict(os.environ,TMPDIR='/tmp/r7700/tc',LD_LIBRARY_PATH='/opt/reify-deps/tbb-pin:/opt/reify-deps/lib')
bw=['nice','-n','19','bwrap','--dev-bind','/','/','--ro-bind',T,W]
def cpu(cmd,to=60):
    a=resource.getrusage(resource.RUSAGE_CHILDREN)
    try: r=subprocess.run(cmd,env=env,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=to).returncode
    except subprocess.TimeoutExpired: r='to'
    b=resource.getrusage(resource.RUSAGE_CHILDREN); return r,b.ru_utime+b.ru_stime-a.ru_utime-a.ru_stime
t0=time.time(); random.seed(1)
for n,cr in (('harness_syntax_grammar','reify-syntax'),('harness_units','reify-compiler'),('harness_geometry','reify-eval'),('harness_corpus_gates','reify-eval'),('eval_core','reify-eval-core'),('harness_cli','reify-cli')):
    b=[p for p in sorted(glob.glob(D+n+'-*'),key=os.path.getmtime,reverse=True) if re.search(r'-[0-9a-f]{16}$',p)][0]
    cd=['--chdir',f'{W}/crates/{cr}']
    ls=subprocess.run(bw+cd+[b,'--list','--format','terse'],env=env,capture_output=True,text=True).stdout
    tests=[l[:-6] for l in ls.splitlines() if l.endswith(': test')]; S=random.sample(tests,min(25,len(tests)))
    u=t=0;bad=0;k=0;big=0
    for x in S:
        if time.time()-t0>500: break
        a=[b,'--exact',x]
        log='/tmp/r7700/tc/l'
        r1,c1=cpu(bw+cd+a); 
        if r1=='to': bad+=1; continue
        r2,c2=cpu(bw+cd+['strace','-f','--seccomp-bpf','-qq','-e','trace=file,process','-o',log]+a,180)
        if r1!=r2: bad+=1; print('   differ',x[:80],r1,r2)
        u+=c1;t+=c2;k+=1; big=max(big,os.path.getsize(log))
    print(f'{n:26s} tests {len(tests):5d} sampled {k:3d} cpu/test untraced {u/max(k,1):.3f}s traced {t/max(k,1):.3f}s ratio {t/max(u,1e-9):.2f} added {1000*(t-u)/max(k,1):.0f}ms outcome-changed/timeout {bad} maxlog {big//1024}K',flush=True)
