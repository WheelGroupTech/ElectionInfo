from session import load
import sys, re
for nm in sys.argv[1:]:
    L = load(nm); ev = L['events']; b = [-1] + L['clears'] + [len(ev)]
    best = max(range(len(b)-1), key=lambda k: sum((x['n'] or 0) for x in L['commits'] if b[k] < x['idx'] < b[k+1]))
    a, z = b[best], b[best+1]
    c = [x for x in L['commits'] if a < x['idx'] < z]
    ids = {x['id'] for x in c}; skipped = sum(1 for i in range(1, max(ids)+1) if i not in ids)
    first, last = c[0]['idx'], c[-1]['idx']
    bk = [i for i in range(a+1, z) if ev[i][5].startswith('Backup initiated')]
    before = [i for i in bk if i < first]; during = [i for i in bk if first < i < last]; after = [i for i in bk if i > last]
    fails = [i for i in bk if any('fail' in ev[j][5].lower() or 'error' in ev[j][2].lower() for j in range(i, min(i+4, len(ev))))]
    print(f"{nm:12} session {ev[a][1] if a>=0 else '-'} -> {ev[z-1][1]}  skippedIDs={skipped} backups: before-first-commit={len(before)} during={len(during)} after-last-commit={len(after)} {[str(ev[i][1]) for i in after]} lastcommit={c[-1]['ts']} maxID={max(ids)}")
