#-----------------------------------------------------------------------------
# dormant_review_4_tables.py
#
# Copyright (c) 2026 Daniel M. Teal
#
# License: MIT License
#
# Stage 4 of the Travis County G26 dormant voter review.  Recomputes every
# distribution table in the review - age, voting method, status, last recorded
# vote, years registered, ZIP code, precinct, and the dormancy spans from 2 to
# 25 years - against the same groups stage 3 writes out.  Prints only; it
# writes no files.
#
# Reads slim.csv and voted3.pkl.
#-----------------------------------------------------------------------------
"""dormant_review_4_tables.py""" # for pylint
# pylint: disable=line-too-long,multiple-statements,invalid-name,wrong-import-position
# pylint: disable=too-many-locals,consider-using-with
import collections, csv, datetime as dt, os, pickle, statistics, sys

# "python -I" does not put the script directory on sys.path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import dormant_review_common as common
import dormant_review_elections as cal

W = common.WORK

ORDER, ORDER_IX, EDATE = cal.ORDER, cal.ORDER_IX, cal.EDATE
ED_DAY = dt.date(2026, 11, 3)
WS = dt.date(2016, 11, 3)
P24 = dt.date(2024, 3, 5)
TEN_CODES = set(c for c in ORDER if c in EDATE and EDATE[c] >= WS) - {'G26'}
SINCE_P24 = set(c for c in ORDER if c in EDATE and EDATE[c] >= P24) - {'G26'}


def pd_(s):
    s = (s or '').strip()
    if not s:
        return None
    for f in ('%m/%d/%Y', '%Y-%m-%d', '%m/%d/%y'):
        try:
            return dt.datetime.strptime(s, f).date()
        except ValueError:
            pass
    return None


V = {}
with open(os.path.join(W, 'slim.csv'), newline='', encoding='utf-8') as f:
    for row in csv.DictReader(f):
        v = row['vuid']
        edr = pd_(row['edr_o']) or pd_(row['rd_o']) or pd_(row['edr_n']) or pd_(row['rd_n'])
        dob = pd_(row['dob'])
        hits = set(row['votes'].split(';')) - {''}
        known = [c for c in hits if c in ORDER_IX]
        V[v] = {'edr': edr, 'dob': dob,
                'age': None if not dob else int((ED_DAY - dob).days // 365.2425),
                'ok': edr is not None and (dob is None or (edr - dob).days >= 17 * 365),
                'hf': [t for t in row['hist_files'].split(';') if t], 'hits': hits,
                'last': min(known, key=lambda c: ORDER_IX[c]) if known else None,
                'status': row['status_n'] or '(not on the list)',
                'status_d': row['status_d'] or '(not on the list)',
                'zip': row['zip'] or '(none)', 'pct': row['precinct'],
                'method': row['method'], 'on_o': row['on_o'] == '1',
                'on_d': row['on_d'] == '1', 'g26_hist': row['g26_in_history'] == '1'}
G26 = set(V)
v3 = pickle.load(open(os.path.join(W, 'voted3.pkl'), 'rb'))
none3 = G26 - v3['p24'] - v3['g24'] - v3['p26']
tierA = set(v for v in none3 if V[v]['edr'] and V[v]['edr'] <= P24)
only26 = set(v for v in tierA if not (V[v]['hits'] & SINCE_P24) and V[v]['ok'])
ten_ok = set(v for v in G26 if V[v]['edr'] and V[v]['edr'] <= WS and V[v]['ok']
             and not (V[v]['hits'] & TEN_CODES))
ten = set(v for v in ten_ok if V[v]['hf'])
deep = set(v for v in G26 if any(t in V[v]['hf'] for t in ('h25', 'h24')))
never = set(v for v in ten if not V[v]['hits'] and v in deep)
shallow = set(v for v in ten if not V[v]['hits'] and v not in deep)
gone = set(v for v in only26 if not V[v]['on_d'] and 'hdec' not in V[v]['hf'])
print('only26 %d  ten %d  never %d  no-vote-but-only-to-2016 %d  gone by Dec 1 %d'
      % (len(only26), len(ten), len(never), len(shallow), len(gone)))
print('G26 vote confirmed in the registrar history: only26 %d of %d, ten %d of %d'
      % (sum(1 for v in only26 if V[v]['g26_hist']), len(only26),
         sum(1 for v in ten if V[v]['g26_hist']), len(ten)))


def tab(title, counter, total, keys=None, w=34):
    print('\n--- %s (n=%d)' % (title, total))
    ks = keys or [k for k, _ in counter.most_common()]
    for k in ks:
        n = counter[k]
        print('    %-*s %7d  %5.1f%%' % (w, k, n, 100.0 * n / total if total else 0))


def ageband(a):
    return ('no birth date' if a is None else 'under 28' if a < 28 else '28-39' if a < 40
            else '40-49' if a < 50 else '50-64' if a < 65 else '65-79' if a < 80
            else '80 or older')


AGE = ['under 28', '28-39', '40-49', '50-64', '65-79', '80 or older', 'no birth date']
METH = ['Election Day', 'early in person', 'mail']
ST = ['ACTIVE', 'SUSPENSE', '(not on the list)']

for name, grp in [('TEN-YEAR GROUP', ten), ('ONLY-G26 GROUP', only26), ('ALL G26', G26)]:
    print('\n' + '=' * 70)
    print(name, len(grp))
    tab('age on Election Day', collections.Counter(ageband(V[v]['age']) for v in grp), len(grp), AGE)
    tab('G26 voting method', collections.Counter(V[v]['method'] for v in grp), len(grp), METH)
    tab('status on the Nov 16 list', collections.Counter(V[v]['status'] for v in grp), len(grp), ST)
    tab('status on the Dec 1 list', collections.Counter(V[v]['status_d'] for v in grp), len(grp), ST)

# last recorded vote, only26
c = collections.Counter()
for v in only26:
    lc = V[v]['last']
    y = cal.year_of(lc) if lc else None
    c[('none on record' if y is None else str(y) if y >= 2017 else
       '2012-2016' if y >= 2012 else '2002-2011' if y >= 2002 else 'before 2002')] += 1
c2 = collections.Counter()
for k, n in c.items():
    if k in ('2019', '2018', '2017'):
        c2['2017-2019'] += n
    else:
        c2[k] += n
tab('only-G26: last recorded Travis vote', c2, len(only26),
    ['none on record', '2023', '2022', '2021', '2020', '2017-2019', '2012-2016',
     '2002-2011', 'before 2002'])

# years registered, only26
c = collections.Counter()
for v in only26:
    y = (ED_DAY - V[v]['edr']).days / 365.2425
    c[('2.7 to 5' if y < 5 else '5 to 10' if y < 10 else '10 to 15' if y < 15
       else '15 to 20' if y < 20 else '20 or more')] += 1
tab('only-G26: years registered', c, len(only26),
    ['2.7 to 5', '5 to 10', '10 to 15', '15 to 20', '20 or more'])

# ten-year: last recorded vote, for those that have one at all
c = collections.Counter()
with_a_vote = ten - never - shallow
for v in with_a_vote:
    y = cal.year_of(V[v]['last'])
    c[('2016 (before Nov 3)' if y == 2016 else '2012-2015' if y >= 2012 else
       '2008-2011' if y >= 2008 else '2000-2007' if y >= 2000 else 'before 2000')] += 1
tab('ten-year: last recorded vote (those that had one)', c, len(with_a_vote),
    ['2016 (before Nov 3)', '2012-2015', '2008-2011', '2000-2007', 'before 2000'])

# ten-year: EDR
for nm, grp in [('ten-year', ten), ('never voted', never)]:
    c = collections.Counter()
    for v in grp:
        y = V[v]['edr'].year
        c[('2016' if y == 2016 else '2012-2015' if y >= 2012 else '2006-2011' if y >= 2006
           else '1996-2005' if y >= 1996 else 'before 1996')] += 1
    tab('%s: effective registration date' % nm, c, len(grp),
        ['2016', '2012-2015', '2006-2011', '1996-2005', 'before 1996'])

# ZIP tables
za = collections.Counter(V[v]['zip'] for v in G26)
for nm, grp in [('ten-year', ten), ('only-G26', only26)]:
    zc = collections.Counter(V[v]['zip'] for v in grp)
    print('\n--- %s: top ZIP codes' % nm)
    for z, n in zc.most_common(12):
        print('    %-10s %6d  of %6d  %5.2f%%' % (z, n, za[z], 100.0 * n / za[z]))

print('\n--- ten-year: top precincts')
pc = collections.Counter(V[v]['pct'] for v in ten)
for p, n in pc.most_common(10):
    print('    %-10s %5d' % (p, n))

# dormancy spans
print('\n--- dormancy spans')
spans = [(2, dt.date(2024, 11, 3)), (5, dt.date(2021, 11, 3)), (8, dt.date(2018, 11, 3)),
         (10, WS), (12, dt.date(2014, 11, 3)), (15, dt.date(2011, 11, 3)),
         (20, dt.date(2006, 11, 3)), (25, dt.date(2001, 11, 3))]
for yrs, start in spans:
    if start >= WS:
        codes = set(c for c in ORDER if c in EDATE and EDATE[c] >= start) - {'G26'}
    else:
        newest = max(ORDER_IX[x] for x in ORDER if cal.year_of(x) and cal.year_of(x) >= start.year)
        codes = set(c for c in ORDER if ORDER_IX[c] <= newest) - {'G26'}
    grp = set(v for v in G26 if V[v]['edr'] and V[v]['edr'] <= start and V[v]['ok']
              and not (V[v]['hits'] & codes))
    cov = set(v for v in grp if V[v]['hf'])
    nev = set(v for v in cov if not V[v]['hits'] and v in deep)
    print('    %2d years  since %s  elections %3d  group %6d  checkable %6d  never %6d  (%.0f%%)'
          % (yrs, start.isoformat(), len(codes), len(grp), len(cov), len(nev),
             100.0 * len(nev) / max(1, len(cov))))

# elections that removed the 2,947
only26_raw = set(v for v in tierA if not (V[v]['hits'] & SINCE_P24))
drop = collections.Counter()
for v in tierA - only26_raw:
    for c_ in V[v]['hits'] & SINCE_P24:
        drop[c_] += 1
print('\n--- the %d removed voted in:' % len(tierA - only26_raw))
for c_ in sorted(drop, key=lambda x: ORDER_IX[x]):
    print('    %-6s %-32s %6d' % (c_, cal.label(c_), drop[c_]))
