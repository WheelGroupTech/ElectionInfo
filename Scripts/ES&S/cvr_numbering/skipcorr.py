from session import load
import re, collections, sys
FEAT = {
 'backup': r'^Backup initiated',
 'closed': r'^Election Closed',
 'opened': r'^Election Opened',
 'stopacq': r'^Stopping Acquire Server',
 'startacq': r'^Starting Acquire Server',
 'stopload': r'^Loading of results has been stopped',
 'tabclosed': r'^Load Results tab was closed',
 'medcreate': r'Election Media created',
 'auditrpt': r'Audit Events Report was created',
 'prevloaded': r'previously loaded',
 'errload': r'^Error loading results|error occurred while loading the',
 'startload': r'^Starting Load of Results',
 'finload': r'^Finished Load of Results',
 'queue': r'^Queuing for results',
 'cancel': r'Cancel requested|Operation canceled',
 'restore': r'[Rr]estor',
 'mediaclear': r'Central Count Media-\d+ will be cleared',
 'summary': r'Election Summary was created',
 'exportcvr': r'^Exporting Cast Vote Record 0 of',
 'lookq': r'^Start Load for Results',
 'finq': r'^Finished looking for Results',
}
if __name__ == "__main__":
    tot = collections.Counter(); totskip = collections.Counter(); nint = 0; nskipint = 0
    exact = collections.Counter(); rows=[]
    for nm in sys.argv[1:]:
        L = load(nm); ev = L['events']; b = [-1] + L['clears'] + [len(ev)]
        best = max(range(len(b)-1), key=lambda k: sum((x['n'] or 0) for x in L['commits'] if b[k] < x['idx'] < b[k+1]))
        c = [x for x in L['commits'] if b[best] < x['idx'] < b[best+1]]
        mx = 0; prev = b[best]
        for x in c:
            sk = max(0, x['id'] - mx - 1)
            seg = ev[prev+1:x['idx']]
            f = collections.Counter()
            for e in seg:
                for k, rx in FEAT.items():
                    if re.search(rx, e[5]): f[k] += 1
            nint += 1
            for k in FEAT: tot[k] += f[k] > 0
            if sk:
                nskipint += 1
                for k in FEAT: totskip[k] += f[k] > 0
                rows.append((nm, x['id']-sk, x['id']-1, sk, str(ev[prev][1]) if prev>=0 else '', str(x['ts']), dict(f)))
            mx = max(mx, x['id']); prev = x['idx']
    print('intervals', nint, 'with skips', nskipint)
    for k in FEAT: print(f'{k:11} in skip intervals {totskip[k]:3}/{nskipint}   in all intervals {tot[k]:5}/{nint}')
    for r in rows: print(r)
