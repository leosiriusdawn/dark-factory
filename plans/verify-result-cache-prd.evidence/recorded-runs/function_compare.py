# For two builds of one test program: which tests can reach any code or data that differs?
# Edges: every call/jump/address-taken target in a function's code, and through referenced data (vtables, tables) via .rela.dyn.
import subprocess,re,sys,bisect,hashlib,collections,struct,time
def sh(*a): return subprocess.run(a,capture_output=True,text=True,errors='replace').stdout
R=re.compile(r'\b([0-9a-f]{5,})\b(?= <)|# ([0-9a-f]+)')
def norm(n): return re.sub(r'17h[0-9a-f]{16}E','E',re.sub(r'Cs[0-9A-Za-z]+_','Cs_',re.sub(r'\.llvm\.\d+','',n)))
NS=re.compile(r'\s*(#.*)?[0-9a-f]* ?<.*')
def load(path):
    t=time.time(); secs={}
    for l in sh('readelf','-SW',path).splitlines():
        m=re.match(r'\s*\[\s*\d+\]\s+(\S+)\s+\S+\s+([0-9a-f]+)\s+([0-9a-f]+)\s+([0-9a-f]+)',l)
        if m and int(m[2],16): secs[m[1]]=(int(m[2],16),int(m[3],16),int(m[4],16),m[1])
    raw=open(path,'rb').read()
    tx=secs['.text']; data=[s for n,s in secs.items() if n in('.rodata','.data.rel.ro','.got','.data','.gcc_except_table')]
    names={}; rawn={}
    for l in sh('nm',path).splitlines():
        p=l.split()
        if len(p)==3 and p[1] in 'tTwW': (names.setdefault(int(p[0],16),norm(p[2])),rawn.setdefault(int(p[0],16),p[2]))
    starts=sorted(a for a in names if tx[0]<=a<tx[0]+tx[2])
    rel={}
    for l in sh('readelf','-rW',path).splitlines():
        p=l.split()
        if len(p)>=4 and p[2].startswith('R_X86_64_'):
            rel[int(p[0],16)]=('a',int(p[3],16)) if p[2]=='R_X86_64_RELATIVE' else ('s',p[4] if len(p)>4 else p[3])
    def fn(a):
        i=bisect.bisect_right(starts,a)-1; return starts[i] if i>=0 and tx[0]<=a<tx[0]+tx[2] else None
    insec=lambda a: next((s for s in data if s[0]<=a<s[0]+s[2]),None)
    H={};refs={};drefs={}; cur=None;h=None; allrefs=set()
    P=subprocess.Popen(['objdump','-d','--no-show-raw-insn','-j','.text',path],stdout=subprocess.PIPE,text=True,errors='replace')
    head=re.compile(r'^([0-9a-f]{16}) <')
    code={}
    for l in P.stdout:
        if l[:1]=='0':
            m=head.match(l)
            if m:
                cur=int(m[1],16); code[cur]=[]; refs[cur]=set(); drefs[cur]=[]; continue
        if cur is None or ':\t' not in l: continue
        ins=l.split(':\t',1)[1].rstrip()
        m=re.search(r'# ([0-9a-f]+)',ins) or (re.search(r'\b(?:call|j\w+)\s+([0-9a-f]+) <',ins))
        if m:
            a=int(m[1],16); f=fn(a)
            body=re.sub(r'\s*#.*','',ins); body=re.sub(r'-?0x[0-9a-f]+\(%rip\)','RIP',body); body=re.sub(r'\b[0-9a-f]+ <.*','',body)
            if f is not None:
                if f!=cur: refs[cur].add(f); code[cur].append(body+names[f]+'+%x'%(a-f))
                else: code[cur].append(body+'self+%x'%(a-cur))
            else: drefs[cur].append(a); allrefs.add(a); code[cur].append(body+'DATA')
        else: code[cur].append(NS.sub('',ins) if '<' in ins else ins)
    allrefs|={v for k,v in rel.values() if k=='a' and insec(v)}
    ar=sorted(allrefs); memo={}
    def dat(a,depth=0):
        if a in memo: return memo[a]
        s=insec(a)
        if s is None: return (b'ext',frozenset())
        memo[a]=(b'cyc',frozenset())
        i=bisect.bisect_right(ar,a); e=min(ar[i] if i<len(ar) else a+4096,s[0]+s[2],a+4096)
        hh=hashlib.blake2b(digest_size=12); fs=set(); p=a
        while p<e:
            if p in rel:
                k,v=rel[p]
                if k=='s': hh.update(v.encode())
                else:
                    f=fn(v)
                    if f is not None: hh.update(names[f].encode()); fs.add(f)
                    elif depth<40: d=dat(v,depth+1); hh.update(d[0]); fs|=d[1]
                p+=8
            else: hh.update(raw[p-s[0]+s[1]:p-s[0]+s[1]+1]); p+=1
        memo[a]=(hh.digest(),frozenset(fs)); return memo[a]
    sys.setrecursionlimit(100000)
    for f,c in code.items():
        hh=hashlib.blake2b('\n'.join(c).encode(),digest_size=12)
        for a in drefs[f]:
            d=dat(a); refs[f]|=d[1]
        H[f]=hh.digest()
    print(f'  loaded {path[-60:]} fns {len(H)} in {time.time()-t:.0f}s',flush=True)
    return names,H,refs,rawn
def compare(a,b,crate):
    na,Ha=a[:2]; nb,Hb,rb=b[:3]
    A=collections.defaultdict(set)
    for f,h in Ha.items(): A[na[f]].add(h)
    dirty={f for f,h in Hb.items() if h not in A.get(nb[f],())}
    rev=collections.defaultdict(list)
    for f,ts in rb.items():
        for t in ts: rev[t].append(f)
    seen=set(dirty); st=list(dirty)
    while st:
        for g in rev[st.pop()]:
            if g not in seen: seen.add(g); st.append(g)
    return dirty,seen
if __name__=='__main__':
    lst=sys.argv[1]; paths=sys.argv[2:]
    tests=[l.strip() for l in open(lst) if l.strip()]
    prev=None
    for p in paths:
        cur=load(p)
        dem=dict(zip(cur[3],subprocess.run(['c++filt'],input='\n'.join(cur[3].values()),capture_output=True,text=True).stdout.splitlines()))
        byname=collections.defaultdict(list)
        for ad,n in dem.items():
            n=re.sub(r'\[[0-9a-f]*\]','',re.sub(r'::h[0-9a-f]{16}$','',n)); byname[n.split('::',1)[1] if '::' in n else n].append(ad)
        roots={t:byname[t] for t in tests if t in byname}
        if prev:
            d,s=compare(prev,cur,'')
            aff=sum(any(r in s for r in rs) for rs in roots.values())
            newn=sum(1 for f in d if cur[0][f] not in set(prev[0].values())) if len(d)<20000 else -1
            print(f'PAIR functions changed or new {len(d)} of {len(cur[1])} ({100*len(d)/len(cur[1]):.1f}%), new names {newn}; tests matched {len(roots)} of {len(tests)}; tests that reach a change {aff} -> untouched {len(roots)-aff} ({100*(len(roots)-aff)/max(1,len(roots)):.0f}%)',flush=True)
        prev=cur
