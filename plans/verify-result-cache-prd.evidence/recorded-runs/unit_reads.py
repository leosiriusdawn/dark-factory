import subprocess,os,re,random,glob,statistics as st,collections
D='/home/leo/src/warm-lanes/base/'+sorted(d for d in os.listdir('/home/leo/src/warm-lanes/base') if re.fullmatch(r'target.gen.\d+',d))[-1]+'/debug/deps/'; T='/tmp/r7700/tree673'; W='/opt/reify-canon/ws'
print(D)
env=dict(os.environ,TMPDIR='/tmp/r7700/tc',LD_LIBRARY_PATH='/opt/reify-deps/tbb-pin:/opt/reify-deps/lib')
bw=['nice','-n','19','bwrap','--dev-bind','/','/','--ro-bind',T,W]
random.seed(3); allhost=collections.Counter(); sets=collections.Counter()
for n,cr in (('harness_syntax_grammar','reify-syntax'),('harness_units','reify-compiler'),('harness_geometry','reify-eval'),('harness_corpus_gates','reify-eval'),('eval_core','reify-eval-core'),('harness_modal','reify-eval')):
    c=[p for p in sorted(glob.glob(D+n+'-*'),key=os.path.getmtime,reverse=True) if re.search(r'-[0-9a-f]{16}$',p)]
    if not c: print('none',n); continue
    b=c[0]; cd=['--chdir',f'{W}/crates/{cr}']
    ls=subprocess.run(bw+cd+[b,'--list','--format','terse'],env=env,capture_output=True,text=True).stdout
    tests=[l[:-6] for l in ls.splitlines() if l.endswith(': test')]; S=random.sample(tests,min(12,len(tests)))
    R=[];live=collections.Counter()
    for x in S:
        log='/tmp/r7700/tc/r'
        try: subprocess.run(bw+cd+['strace','-f','--seccomp-bpf','-qq','-e','trace=file,process,network','-o',log,b,'--exact',x],env=env,capture_output=True,timeout=90)
        except subprocess.TimeoutExpired: print("   timeout",x[:70]); continue
        repo=set();host=set();nx=set();ex=0;net=0
        for l in open(log,errors='replace'):
            m=re.search(r'(openat|open|execve|statx?|access|newfstatat|readlink)\((?:AT_FDCWD, |\d+, )?"([^"]*)"(.*)= (-?\d+)',l)
            if 'execve(' in l and '= 0' in l: ex+=1
            if re.search(r'\b(connect|bind)\(',l): net+=1
            if not m: continue
            p=m[2]
            if m[4]=='-1': nx.add(p); continue
            if p.startswith(W): repo.add(p)
            elif p.startswith(('/proc','/sys')): live[re.sub(r'\d+','N',p)]+=1
            elif not p.startswith('/tmp/r7700/tc'): host.add(p)
        R.append((len(repo),len(host),len(nx),ex,net)); sets[tuple(sorted(host))]+=1
    if not R: print(n,"no sample; listed",len(tests)); continue
    print(n,'tests',len(R),'median repo/host/absent/exec/net',[st.median(c) for c in zip(*R)],'max repo',max(r[0] for r in R),'live',live.most_common(5))
print('distinct host path sets',len(sets),'over',sum(sets.values()))
