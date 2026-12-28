"""Predict where skipped batch IDs fall in CVR numbering, assuming sheets numbered in batch-ID order (1 sheet/ballot)."""
from session import session
import sys
SESS = {'dallas_g24':13,'dallas_g26':2,'dallas_p24':3}
for nm in sys.argv[1:]:
    L=session(nm)
    from session import load
    LL=load(nm); ev=LL['events']; b=[-1]+LL['clears']+[len(ev)]
    best=max(range(len(b)-1), key=lambda k: sum((x['n'] or 0) for x in LL['commits'] if b[k]<x['idx']<b[k+1] and x['kind']=='new'))
    c=[x for x in LL['commits'] if b[best]<x['idx']<b[best+1]]
    new=sorted(c, key=lambda x:x['id'])
    byid={}
    for x in new:
        if x['kind']!='new': x=dict(x, n=0, name='DELETED '+x['name'])
        if x['id'] in byid: print('  dup id', x['id'], byid[x['id']]['name'], x['name'])
        byid[x['id']]=x
    hi=max(byid)
    cvrs=[int(l.split('\t',1)[0]) for l in open(f'cvr/{nm}.tsv')]
    s=sorted(cvrs); S=set(s)
    gaps=[]
    for a,bb in zip(s,s[1:]):
        if bb-a>1: gaps.append((a+1,bb-1))
    cum=0; pred=[]
    for i in range(1,hi+1):
        if i in byid: cum+=byid[i]['n'] or 0
        else:
            cum+=1; pred.append((i,cum))
    print('==',nm,'skipped',len(pred),'gaps',gaps[:20])
    for i,p in pred:
        prev=byid.get(i-1); nxt=byid.get(i+1)
        print(f'  skipped ID {i}: predicted CVR {p} -> {"MISSING" if p not in S else "present"}; prev {prev and (prev["name"],prev["n"],str(prev["ts"]))} next {nxt and (nxt["name"],nxt["n"],str(nxt["ts"]))}')
