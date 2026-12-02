#-----------------------------------------------------------------------------
# dormant_review_2_slim.py
#
# Copyright (c) 2026 Daniel M. Teal
#
# License: MIT License
#
# Stage 2 of the Travis County G26 dormant voter review.  Streams the four
# Registered_Voters_With_History exports, the three Registered_Voter_List files
# and the final OLRV once each, and writes one compact row per G26 voter.  The
# later stages work only on that file, so the large inputs are read once and
# never held in memory together.
#
# Reads rosters.pkl; writes slim.csv and voted3.pkl to the work directory.
#-----------------------------------------------------------------------------
"""dormant_review_2_slim.py""" # for pylint
# pylint: disable=line-too-long,multiple-statements,too-many-locals,wrong-import-position
# pylint: disable=too-many-branches,invalid-name
import collections, csv, datetime as dt, gc, hashlib, os, pickle, sys

# "python -I" does not put the script directory on sys.path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import dormant_review_common as common

W = common.WORK
os.makedirs(W, exist_ok=True)
VL = common.VOTER_LISTS
csv.field_size_limit(10_000_000)

# ---------------------------------------------------------------- roster votes
print('loading rosters.pkl', flush=True)
rosters = pickle.load(open(os.path.join(W, 'rosters.pkl'), 'rb'))

G26_METHOD, G26_DATE = {}, {}
for v, e in rosters['G26']['county'].items():
    if len(v) != 10:
        continue
    t = e['types']
    G26_METHOD[v] = ('mail' if 'BBM' in t else 'early in person' if 'EV' in t else
                     'Election Day' if 'ED' in t else 'provisional' if 'PROV' in t
                     else ','.join(sorted(t)))
    G26_DATE[v] = min(e['dates'])
G26 = set(G26_METHOD)
print('G26 voters:', len(G26), flush=True)

votes = {v: set() for v in G26}
for tag in ['G23', 'P24', 'L24', 'GR24', 'G24', 'L25', 'G25', 'GR25',
            'P26', 'L26', 'PR26']:
    s = set(rosters[tag]['county'])
    if tag == 'P24':
        s |= set(rosters[tag]['sos'])
    for v in s & G26:
        votes[v].add(tag)
    print('  roster %-5s %7d G26 voters' % (tag, len(s & G26)), flush=True)

# the earlier review's "voted" rule, for reproducing its figures
voted_p24 = (set(rosters['P24']['county']) | set(rosters['P24']['sos'])) & G26
voted_g24 = set(rosters['G24']['county']) & G26
voted_p26 = set(rosters['P26']['county']) & G26
pickle.dump({'p24': voted_p24, 'g24': voted_g24, 'p26': voted_p26},
            open(os.path.join(W, 'voted3.pkl'), 'wb'), protocol=4)

del rosters
gc.collect()
print('rosters released', flush=True)

# -------------------------------------------------------------------- history
HIST = [('hdec', '2026-12-01_Registered_Voters_With_History.csv', 'VUID'),
        ('h26', '2026-07-06_Registered_Voters_With_History.csv', 'VUID'),
        ('h25', '2025-10-25 Registered_Voters_With_History.csv', 'VUIDNO'),
        ('h24', '2024-10-24 Registered_Voters_With_History.csv', 'VUIDNO')]
hist_on = {v: [] for v in G26}
edrdat = {}
g26_hist = set()        # G26 marked in the registrar's own history columns
for tag, fn, vcol in HIST:
    n = 0
    with open(os.path.join(VL, fn), newline='', encoding='utf-8-sig', errors='replace') as f:
        r = csv.reader(f)
        hdr = next(r)
        cols = [(i, c[:-5]) for i, c in enumerate(hdr) if c.endswith('VOTED')]
        ix = {c: i for i, c in enumerate(hdr)}
        cv = ix[vcol]
        ce = ix.get('EDRDAT')
        for row in r:
            v = row[cv].strip()
            if v not in votes:
                continue
            n += 1
            hist_on[v].append(tag)
            sv = votes[v]
            for i, code in cols:
                if i < len(row) and row[i].strip():
                    # The December 2026 export has a G26 column.  G26 is the
                    # election being studied, not an earlier vote, so it is
                    # recorded separately and kept out of the vote set.
                    if code == 'G26':
                        g26_hist.add(v)
                        continue
                    sv.add(code)
            if ce is not None and ce < len(row) and row[ce].strip():
                edrdat.setdefault(v, {})[tag] = row[ce].strip()
    print('%s: %d G26 voters, %d election columns' % (fn, n, len(cols)), flush=True)

# ---------------------------------------------------------------- voter lists
info = {v: {} for v in G26}


def read_list(fn, tag):
    n = 0
    with open(os.path.join(VL, fn), newline='', encoding='utf-8-sig', errors='replace') as f:
        r = csv.reader(f)
        hdr = next(r)
        ix = {c: i for i, c in enumerate(hdr)}
        cv, ce, crd, cst = ix['VUID'], ix['EDR'], ix['Registration Date'], ix['Status']
        cpc, cz, cad = ix.get('Precinct'), ix.get('Zip Code 5'), ix.get('Residential Address')
        for row in r:
            v = row[cv].strip()
            d = info.get(v)
            if d is None:
                continue
            n += 1
            d[tag + '_edr'] = row[ce].strip()
            d[tag + '_rd'] = row[crd].strip()
            d[tag + '_st'] = row[cst].strip()
            if cpc is not None:
                d[tag + '_pct'] = row[cpc].strip()
            if cz is not None:
                d[tag + '_zip'] = row[cz].strip()
            if cad is not None:
                a = ' '.join(row[cad].split()).upper()
                if a:
                    d[tag + '_ad'] = hashlib.blake2b(a.encode(), digest_size=8).hexdigest()
    print('%s: %d G26 voters' % (fn, n), flush=True)


read_list('2026-10-20_Registered_Voter_List.csv', 'o')
read_list('2026-11-16_Registered_Voter_List.csv', 'n')
read_list('2026-12-01_Registered_Voter_List.csv', 'd')

n = 0
with open(os.path.join(VL, '2026-11-02_G26_Travis_OLRV_Final.csv'), newline='',
          encoding='utf-8-sig', errors='replace') as f:
    r = csv.reader(f)
    hdr = next(r)
    ix = {c: i for i, c in enumerate(hdr)}
    cv, cd = ix['VUID'], ix['DATE_OF_BIRTH']
    for row in r:
        v = row[cv].strip()
        d = info.get(v)
        if d is None:
            continue
        n += 1
        d['dob'] = row[cd].strip()
print('Nov 2 OLRV: %d G26 voters' % n, flush=True)

# --------------------------------------------------------------------- output
OUT = os.path.join(W, 'slim.csv')
FIELDS = ['vuid', 'edr_o', 'rd_o', 'edr_n', 'rd_n', 'edr_d', 'rd_d',
          'edr_h25', 'edr_h24', 'dob', 'status_o', 'status_n', 'status_d',
          'precinct', 'zip', 'addr_id', 'on_o', 'on_n', 'on_d',
          'hist_files', 'g26_in_history', 'method', 'g26_date', 'votes']
with open(OUT, 'w', newline='', encoding='utf-8') as f:
    wr = csv.writer(f)
    wr.writerow(FIELDS)
    for v in sorted(G26):
        d = info[v]
        e = edrdat.get(v, {})
        wr.writerow([
            v, d.get('o_edr', ''), d.get('o_rd', ''), d.get('n_edr', ''), d.get('n_rd', ''),
            d.get('d_edr', ''), d.get('d_rd', ''),
            e.get('h25', ''), e.get('h24', ''), d.get('dob', ''),
            d.get('o_st', ''), d.get('n_st', ''), d.get('d_st', ''),
            # the precinct, ZIP and address stay the pre-election ones
            d.get('o_pct') or d.get('n_pct') or '',
            d.get('o_zip') or d.get('n_zip') or '',
            d.get('o_ad') or d.get('n_ad') or '',
            '1' if 'o_edr' in d else '0', '1' if 'n_edr' in d else '0',
            '1' if 'd_edr' in d else '0',
            ';'.join(hist_on[v]), '1' if v in g26_hist else '0',
            G26_METHOD[v], G26_DATE[v],
            ';'.join(sorted(votes[v])),
        ])
print('wrote', OUT, os.path.getsize(OUT), 'bytes', flush=True)
