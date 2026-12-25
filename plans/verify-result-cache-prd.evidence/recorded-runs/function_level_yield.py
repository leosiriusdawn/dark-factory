import sys,subprocess,os,random,collections,time
sys.path.insert(0,'/tmp/r7700'); import fnreach_code as F
p,cr,k=sys.argv[1],sys.argv[2],int(sys.argv[3])
B=['nice','-n','19','bwrap','--dev-bind','/','/','--ro-bind','/tmp/r7700/tree673','/opt/reify-canon/ws','--chdir','/opt/reify-canon/ws/crates/'+cr]
fr='/tmp/r7700/fr/'; tests=[l.strip() for l in open(fr+p+'.list') if l.strip()]; random.seed(5); S=random.sample(tests,min(k,len(tests)))
ex={}; bad=0; t0=time.time()
for i,t in enumerate(S):
    if time.time()-t0>700: break
    o=f'/tmp/r7700/fx/y_{p}'; 
    try: r=subprocess.run(B+['/tmp/r7700/fx/fx',f'/tmp/r7700/fx/{p}0.addr',o,fr+p+'0','--exact',t],capture_output=True,text=True,timeout=120)
    except subprocess.TimeoutExpired: bad+=1; continue
    if r.returncode or '1 passed' not in r.stdout: bad+=1; continue
    ex[t]=[int(x,16) for x in open(o)]
print(p,'tests traced',len(ex),'failed, timed out or not present in the older build',bad,'median functions entered',sorted(map(len,ex.values()))[len(ex)//2] if ex else 0,flush=True)
a=F.load(fr+p+'0')
for q in ('1','2'):
    b=F.load(fr+p+q); N=collections.defaultdict(set)
    for f,h in b[1].items(): N[b[0][f]].add(h)
    chg={f for f,h in a[1].items() if h not in N.get(a[0][f],())}
    un=sum(not any(f in chg for f in fs) for fs in ex.values()); top=collections.Counter(a[0][f] for fs in ex.values() for f in fs if f in chg)
    print(f'  {p}0 -> {p}{q}: {len(chg)} of {len(a[1])} functions changed or gone; tests that entered none of them: {un} of {len(ex)} ({100*un/max(1,len(ex)):.0f}%)'); 
    for n,c in top.most_common(4): print('      ',c,'tests entered',subprocess.run(['c++filt',n],capture_output=True,text=True).stdout.strip()[:100])
