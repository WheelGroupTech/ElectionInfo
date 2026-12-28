from session import load
from skipcorr import FEAT
import re, collections, sys
rows=[]; agg=collections.Counter(); nsk=0
for nm in sys.argv[1:]:
    L = load(nm); ev = L['events']; b = [-1] + L['clears'] + [len(ev)]
    best = max(range(len(b)-1), key=lambda k: sum((x['n'] or 0) for x in L['commits'] if b[k] < x['idx'] < b[k+1]))
    c = [x for x in L['commits'] if b[best] < x['idx'] < b[best+1]]
    byid = {x['id']: x for x in c}
    ids = sorted(byid); hi = ids[-1]
    i = 1
    while i <= hi:
        if i in byid: i += 1; continue
        j = i
        while j + 1 <= hi and (j + 1) not in byid: j += 1
        p = byid.get(i - 1); q = byid.get(j + 1)
        a = p['idx'] if p else b[best]; z = q['idx'] if q else len(ev)
        f = collections.Counter()
        for e in ev[a+1:z]:
            for k, rx in FEAT.items():
                if re.search(rx, e[5]): f[k] += 1
        rows.append((nm, i, j, j-i+1, str(p['ts']) if p else '', str(q['ts']) if q else 'END', dict(f)))
        nsk += 1
        for k in FEAT: agg[k] += f[k] > 0
        i = j + 1
print('skip runs', nsk)
for k in FEAT: print(f'{k:11} {agg[k]}/{nsk}')
for r in rows: print(r[:6], {k:v for k,v in r[6].items() if k in ('backup','closed','stopacq','stopload','tabclosed','auditrpt','exportcvr','mediaclear','restore','cancel','errload','prevloaded')})
