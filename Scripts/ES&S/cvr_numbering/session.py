"""Batch commits of the final results session of an ES&S Election audit log.

Exposes load(name) -> dict with:
  events: list of (seq, ts, level, user, module, desc)
  clear_idx: index of the last full clear ("All Electionware election results will be cleared" + success)
  commits: list of dicts (idx, ts, user, name, id, n, deleted)
  cvr_links: list of (idx, cvr, ballot_id, batch_id) from "Commit cvr" lines in the session
"""
import re, datetime

COMMIT = re.compile(r'Committing (new|Machine Deleted) Batch (.+?) ID ([\d,]+)(?: Number of Ballots ([\d,]+))?')
EMBED_TS = re.compile(r'(\d\d/\d\d/\d{4} \d\d:\d\d:\d\d[AP]M) (\S+) (\S+)')
CVRLINK = re.compile(r'Commit cvr - (\d+)\. Ballot id - (\d+) batch id - (\d+)')


def num(s):
    return int(s.replace(',', '')) if s else None


def load(name, all_sessions=False):
    ev = []
    for line in open(f'ev/{name}.tsv', encoding='utf-8'):
        p = line.rstrip('\n').split('\t')
        ev.append((int(p[0]), datetime.datetime.fromisoformat(p[1]), p[2], p[3], p[4], p[5]))
    # full clears
    clears = []
    for i, e in enumerate(ev):
        if e[5].startswith('Results successfully cleared') or e[5].endswith('Results successfully cleared'):
            # full if preceded within 5 events by "All Electionware election results will be cleared"
            if any('All Electionware election results will be cleared' in ev[j][5] for j in range(max(0, i - 6), i)):
                clears.append(i)
    commits = []
    links = []
    for i, e in enumerate(ev):
        d = e[5]
        for m in COMMIT.finditer(d):
            ts = e[1]
            # an embedded timestamp right after the commit text belongs to the commit
            rest = d[m.end():]
            em = EMBED_TS.match(rest.strip())
            user = e[3]
            if em:
                ts = datetime.datetime.strptime(em.group(1), '%m/%d/%Y %I:%M:%S%p')
                user = em.group(2)
            commits.append(dict(idx=i, ts=ts, user=user, kind=m.group(1), name=m.group(2).strip(),
                                id=num(m.group(3)), n=num(m.group(4))))
        for m in CVRLINK.finditer(d):
            links.append((i, int(m.group(1)), int(m.group(2)), int(m.group(3))))
    return dict(events=ev, clears=clears, commits=commits, links=links)


def session(name):
    L = load(name)
    c0 = L['clears'][-1] if L['clears'] else -1
    L['clear_idx'] = c0
    L['scommits'] = [c for c in L['commits'] if c['idx'] > c0]
    L['slinks'] = [l for l in L['links'] if l[0] > c0]
    return L
