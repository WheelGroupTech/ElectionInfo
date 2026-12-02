#-----------------------------------------------------------------------------
# dormant_review_3_records.py
#
# Copyright (c) 2026 Daniel M. Teal
#
# License: MIT License
#
# Stage 3 of the Travis County G26 dormant voter review.  Builds the two
# groups the review reports - the voters registered before the March 2024
# primary who voted only in G26, and the ten-year dormant subset of them -
# prints the reproduction and credibility checks, and writes the companion
# records file.
#
# Reads slim.csv and voted3.pkl; writes the review's _Records.csv.
#-----------------------------------------------------------------------------
"""dormant_review_3_records.py""" # for pylint
# pylint: disable=line-too-long,multiple-statements,invalid-name,wrong-import-position
# pylint: disable=too-many-locals,consider-using-with
import collections, csv, datetime as dt, os, pickle, statistics, sys

# "python -I" does not put the script directory on sys.path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import dormant_review_common as common
import dormant_review_elections as cal

W = common.WORK
VL = common.VOTER_LISTS
OUTDIR = common.OUTPUT_DIR
STEM = common.STEM

ORDER, ORDER_IX, EDATE = cal.ORDER, cal.ORDER_IX, cal.EDATE
ED_DAY = dt.date(2026, 11, 3)
WINDOW_START = dt.date(2016, 11, 3)
P24_DATE = dt.date(2024, 3, 5)

TEN_CODES = set(c for c in ORDER if c in EDATE and EDATE[c] >= WINDOW_START) - {'G26'}
SINCE_P24 = set(c for c in ORDER if c in EDATE and EDATE[c] >= P24_DATE) - {'G26'}

# The registrar history exports, by the tag stage 2 writes into hist_files
FILE_TAG = {'hdec': '2026-12-01', 'h26': '2026-07-06',
            'h25': '2025-10-25', 'h24': '2024-10-24'}
NEWEST_FIRST = ('hdec', 'h26', 'h25', 'h24')
OLDEST_FIRST = ('h24', 'h25', 'h26', 'hdec')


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
        V[v] = {
            'edr': edr, 'dob': dob,
            'age': None if not dob else int((ED_DAY - dob).days // 365.2425),
            'ok': edr is not None and (dob is None or (edr - dob).days >= 17 * 365),
            'edr_all': sorted(set(x for x in (pd_(row['edr_o']), pd_(row['edr_n']),
                                              pd_(row['edr_d']), pd_(row['edr_h25']),
                                              pd_(row['edr_h24'])) if x)),
            'hf': [t for t in row['hist_files'].split(';') if t],
            'hits': hits,
            'last': min(known, key=lambda c: ORDER_IX[c]) if known else None,
            'status_n': row['status_n'] or '(not on the list)',
            'status_d': row['status_d'] or '(not on the list)',
            'pct': row['precinct'], 'zip': row['zip'] or '(none)', 'addr': row['addr_id'],
            'method': row['method'], 'g26_date': row['g26_date'],
            'on_o': row['on_o'] == '1', 'on_n': row['on_n'] == '1',
            'on_d': row['on_d'] == '1', 'g26_hist': row['g26_in_history'] == '1',
            'edr_o': pd_(row['edr_o']), 'rd_o': pd_(row['rd_o']),
        }
G26 = set(V)
print('G26 voters:', len(G26))

v3 = pickle.load(open(os.path.join(W, 'voted3.pkl'), 'rb'))
none3 = G26 - v3['p24'] - v3['g24'] - v3['p26']
print('no P24/G24/P26 vote:', len(none3), '(review 93,194)')

tierA_oct = set(v for v in none3 if V[v]['on_o']
                and (V[v]['edr_o'] or V[v]['rd_o'])
                and (V[v]['edr_o'] or V[v]['rd_o']) <= P24_DATE)
tierA = set(v for v in none3 if V[v]['edr'] and V[v]['edr'] <= P24_DATE)
only26_raw = set(v for v in tierA if not (V[v]['hits'] & SINCE_P24))
only26 = set(v for v in only26_raw if V[v]['ok'])
only26_bad = only26_raw - only26
ten_raw = set(v for v in G26 if V[v]['edr'] and V[v]['edr'] <= WINDOW_START
              and not (V[v]['hits'] & TEN_CODES))
ten_bad = set(v for v in ten_raw if not V[v]['ok'])
ten_ok = ten_raw - ten_bad
ten = set(v for v in ten_ok if V[v]['hf'])
ten_nocov = ten_ok - ten

# Only the 2024 and 2025 exports carry columns back to 1990.  "No vote on
# record" means that far back only for the voters they list; for anyone listed
# solely on the 2026 exports, whose columns start at the March 2016 primaries,
# it reaches back only that far.
DEEP = ('h25', 'h24')
deep = set(v for v in G26 if any(t in V[v]['hf'] for t in DEEP))
never = set(v for v in ten if not V[v]['hits'] and v in deep)
shallow = set(v for v in ten if not V[v]['hits'] and v not in deep)

# Voted in G26 but gone from the county's rolls by December 1
gone = set(v for v in only26 if not V[v]['on_d'] and 'hdec' not in V[v]['hf'])

vuid33 = set(v for v in ten_ok if v.startswith('33'))
assert ten_raw <= only26_raw
print('deep coverage %d; never %d; no vote but only back to 2016 %d; gone by Dec 1 %d'
      % (len(deep), len(never), len(shallow), len(gone)))

print('tierA_oct %d (review 27,911); tierA %d; only26_raw %d; only26 %d'
      % (len(tierA_oct), len(tierA), len(only26_raw), len(only26)))
print('ten_raw %d; bad %d; ten_ok %d; verifiable %d; nocov %d; never %d; vuid33 %d'
      % (len(ten_raw), len(ten_bad), len(ten_ok), len(ten), len(ten_nocov),
         len(never), len(vuid33)))


def elections_since(v):
    """Travis elections on the registrar's calendar held between the voter's
    effective registration date and G26.  Elections the registrar's columns do
    not date (before March 2016) are compared by year, so one in the same year
    as the registration is not counted."""
    e = V[v]['edr']
    n = 0
    for c in ORDER:
        if c == 'G26':
            continue
        if c in EDATE:
            if EDATE[c] >= e:
                n += 1
        else:
            y = cal.year_of(c)
            if y and y > e.year:
                n += 1
    return n


print()
print('[1] effective registration date of the %d with no vote on record' % len(never))
c = collections.Counter()
for v in never:
    y = V[v]['edr'].year
    c[('2016' if y == 2016 else '2012-2015' if y >= 2012 else '2006-2011' if y >= 2006
       else '1996-2005' if y >= 1996 else 'before 1996')] += 1
for k in ['2016', '2012-2015', '2006-2011', '1996-2005', 'before 1996']:
    print('    %-14s %5d' % (k, c[k]))

print()
print('[2] the %d ten-year voters on each list' % len(ten))
print('    October 20, 2026 Voter List: %d' % sum(1 for v in ten if V[v]['on_o']))
print('    November 16, 2026 Voter List: %d' % sum(1 for v in ten if V[v]['on_n']))
print('    December 1, 2026 Voter List: %d' % sum(1 for v in ten if V[v]['on_d']))
for t in OLDEST_FIRST:
    print('    %s (%s) history list: %d'
          % (t, FILE_TAG[t], sum(1 for v in ten if t in V[v]['hf'])))
e1 = collections.Counter()
for v in ten:
    first = next((t for t in OLDEST_FIRST if t in V[v]['hf']), None)
    e1['first_' + (first or ('o' if V[v]['on_o'] else 'n'))] += 1
print('    earliest list they appear on:', dict(e1))
print('    same EDR on every source that records one: %d'
      % sum(1 for v in ten if len(V[v]['edr_all']) == 1))
for n in (1, 2, 3, 4):
    print('    on %d or more of the four history lists: %d'
          % (n, sum(1 for v in ten if len(V[v]['hf']) >= n)))
print('    blank for the window on every history list that has them: %d'
      % sum(1 for v in ten if len(V[v]['hf']) >= 3))
print('    G26 vote recorded in the registrar history: %d of %d'
      % (sum(1 for v in ten if V[v]['g26_hist']), len(ten)))

print()
print('[3] highest ten-year share of any ZIP code')
zt = collections.Counter(V[v]['zip'] for v in ten)
za = collections.Counter(V[v]['zip'] for v in G26)
sh = sorted(((100.0 * n / za[z], z, n, za[z]) for z, n in zt.items()), reverse=True)
for s_, z, n, t_ in sh[:8]:
    print('    %-10s %4d of %6d  %.2f%%' % (z, n, t_, s_))

print()
print('[4] address concentration (addresses hashed; counts only)')
for name, grp in [('only-G26 (%d)' % len(only26), only26), ('ten-year (%d)' % len(ten), ten),
                  ('never voted (%d)' % len(never), never)]:
    a = collections.Counter(V[v]['addr'] for v in grp if V[v]['addr'])
    top = [n for _, n in a.most_common(10)]
    print('    %-22s distinct addresses %6d; top ten %s = %d'
          % (name, len(a), top, sum(top)))

print()
print('[5] years registered')
yt = [(ED_DAY - V[v]['edr']).days / 365.2425 for v in ten]
y2 = [(ED_DAY - V[v]['edr']).days / 365.2425 for v in only26]
print('    ten-year: median %.1f, min %.1f, max %.1f' % (statistics.median(yt), min(yt), max(yt)))
print('    only-G26: median %.1f, min %.1f, max %.1f' % (statistics.median(y2), min(y2), max(y2)))

print()
print('[6] elections held since registration (whole calendar)')
et = [elections_since(v) for v in ten]
e2 = [elections_since(v) for v in only26]
print('    ten-year: median %d, min %d, max %d' % (statistics.median(et), min(et), max(et)))
print('    only-G26: median %d, min %d, max %d' % (statistics.median(e2), min(e2), max(e2)))

# ------------------------------------------------------------------- records
CAT = {
    'D1': ('Registered in Travis before the March 2024 primary; voted in G26; no recorded '
           'Travis vote in any election from the March 2024 primary onward'),
    'D2': ('Also in D1: registered on or before November 3, 2016 with no recorded Travis '
           'vote in the ten years before G26, but on no registrar history list, so '
           '2016-2022 could not be checked'),
    'D3': ('Effective registration date earlier than the voter\'s 17th birthday, so the date '
           'is not credible; excluded from the counts in the report and not listed in D1'),
    'D4': ('Also in D1: VUID in the 33xxxxxxxx range (first registered in Texas recently) '
           'with an effective registration date on or before November 3, 2016'),
    'D5': ('Also in D1: voted in G26 but no longer on the county\'s rolls - on neither the '
           'December 1, 2026 voter list nor the December 1, 2026 history list'),
}
FIELDS =['section', 'category', 'vuid', 'effective_registration_date',
          'years_registered_at_g26', 'last_recorded_travis_vote',
          'last_recorded_travis_vote_desc', 'travis_elections_since_registration',
          'ten_year_dormant', 'never_voted_on_record', 'registrar_history_lists',
          'earliest_travis_list', 'status_nov16_list', 'status_dec1_list',
          'g26_vote_in_registrar_history', 'precinct', 'zip',
          'g26_vote_method', 'g26_roster_date', 'detail']


def earliest_list(v):
    for t in OLDEST_FIRST:
        if t in V[v]['hf']:
            return FILE_TAG[t]
    if V[v]['on_o']:
        return '2026-10-20'
    if V[v]['on_n']:
        return '2026-11-16'
    if V[v]['on_d']:
        return '2026-12-01'
    return '(none of the lists read)'


def make_row(section, v, detail=''):
    d = V[v]
    lc = d['last']
    return {
        'section': section, 'category': CAT[section], 'vuid': v,
        'effective_registration_date': d['edr'].isoformat() if d['edr'] else '',
        'years_registered_at_g26': ('%.1f' % ((ED_DAY - d['edr']).days / 365.2425)
                                    if d['edr'] else ''),
        'last_recorded_travis_vote': lc or 'none on record',
        'last_recorded_travis_vote_desc': (cal.label(lc) if lc
                                           else 'none on record back to 1990'),
        'travis_elections_since_registration': elections_since(v) if d['edr'] else '',
        'ten_year_dormant': 'yes' if v in ten else ('unverified' if v in ten_nocov else 'no'),
        'never_voted_on_record': ('no' if d['hits'] else
                                  ('yes' if v in deep else 'unknown')),
        'registrar_history_lists': ';'.join(FILE_TAG[t] for t in
                                            NEWEST_FIRST if t in d['hf']),
        'earliest_travis_list': earliest_list(v),
        'status_nov16_list': d['status_n'],
        'status_dec1_list': d['status_d'],
        'g26_vote_in_registrar_history': 'yes' if d['g26_hist'] else 'no',
        'precinct': d['pct'], 'zip': '' if d['zip'] == '(none)' else d['zip'],
        'g26_vote_method': d['method'], 'g26_roster_date': d['g26_date'],
        'detail': detail,
    }


rows = [make_row('D1', v) for v in sorted(only26, key=lambda x: (V[x]['edr'], x))]
rows += [make_row('D2', v, 'on none of the registrar history lists read')
         for v in sorted(ten_nocov, key=lambda x: (V[x]['edr'], x))]
rows += [make_row('D3', v, 'effective registration date %s; age %s on Election Day'
                  % (V[v]['edr'].isoformat(), V[v]['age']))
         for v in sorted(only26_bad | ten_bad, key=lambda x: (V[x]['edr'], x))]
rows += [make_row('D4', v, 'effective registration date %s with a 33xxxxxxxx VUID'
                  % V[v]['edr'].isoformat())
         for v in sorted(vuid33, key=lambda x: (V[x]['edr'], x))]
rows += [make_row('D5', v, 'status on the November 16 list: %s' % V[v]['status_n'])
         for v in sorted(gone, key=lambda x: (V[x]['edr'], x))]

CSV_PATH = os.path.join(OUTDIR, STEM + '_Records.csv')
with open(CSV_PATH, 'w', newline='', encoding='utf-8') as f:
    wr = csv.DictWriter(f, fieldnames=FIELDS)
    wr.writeheader()
    for r in rows:
        wr.writerow(r)
print()
print('wrote', CSV_PATH)
print('  rows %d; sections %s; distinct VUIDs %d'
      % (len(rows), dict(collections.Counter(r['section'] for r in rows)),
         len(set(r['vuid'] for r in rows))))
