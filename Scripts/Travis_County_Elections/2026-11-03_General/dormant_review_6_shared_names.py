#-----------------------------------------------------------------------------
# dormant_review_6_shared_names.py
#
# Copyright (c) 2026 Daniel M. Teal
#
# License: MIT License
#
# Stage 6 of the Travis County G26 dormant voter review.  Answers whether two
# records carrying the same name string are the same voter.  The county's
# registered-voter list publishes one combined NAME field and no date of birth,
# so the name alone cannot settle it; the Official List of Registered Voters is
# the one Travis file with a date of birth, and it is read here to compare the
# dates behind every shared name string.
#
# A shared name string whose dates of birth differ is two voters.  One whose
# dates of birth match would be a duplicate registration, by the rule that the
# same person means the same full first, middle and last name and the same date
# of birth.
#
# No date of birth is printed: only whether the dates agree, and how far apart
# they are.  Prints only; it writes no files.
#
# Reads the review's _Records.csv and the OLRV files.
#
# Usage:  python -I dormant_review_6_shared_names.py [records.csv]
#-----------------------------------------------------------------------------
"""dormant_review_6_shared_names.py""" # for pylint
# pylint: disable=line-too-long,invalid-name,wrong-import-position
# pylint: disable=too-many-locals,too-many-branches,too-many-statements
import collections, csv, os, sys

# "python -I" does not put the script directory on sys.path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import dormant_review_common as common

csv.field_size_limit(10_000_000)

# The OLRV files, newest first.  The first one that lists a voter is used.
OLRV = [
    ('2026-11-02 OLRV', '2026-11-02_G26_Travis_OLRV_Final.csv'),
    ('2026-10-20 OLRV', '2026-10-20_G26_Olrv INITIAL .csv'),
    ('2026-10-20 journal', '2026-10-20_G26_journal_gen_voter.csv'),
    ('2026-09-16 OLRV',
     '2026-09-16 OFFICIAL-LIST-OF-REGISTERED-VOTERS_115725_1789581206915.csv'),
]

BUCKETS = [('under 1 year', 1.0), ('1 to 5 years', 5.0),
           ('5 to 15 years', 15.0), ('15 to 30 years', 30.0),
           ('30 years or more', 1e9)]


def main(records):
    """Compare the dates of birth behind every shared name string"""
    rows = {}
    with open(records, newline='', encoding='utf-8') as f:
        for r in csv.DictReader(f):
            rows.setdefault(r['vuid'], r)
    groups = collections.defaultdict(list)
    for v, r in rows.items():
        groups[r['name'].upper()].append(v)
    shared = {k: sorted(vs) for k, vs in groups.items() if len(vs) > 1}
    want = set(v for vs in shared.values() for v in vs)
    print('%s' % records)
    print('%d distinct VUIDs, %d name strings shared by more than one, %d records'
          % (len(rows), len(shared), len(want)), flush=True)
    print('group sizes: %s'
          % ', '.join('%d VUIDs x %d groups' % (k, n) for k, n
                      in sorted(collections.Counter(len(vs) for vs
                                                    in shared.values()).items())))
    if not shared:
        return True

    # --------------------------------------- date of birth, suffix, middle name
    dob, sfx, mid = {}, {}, {}
    for label, fn in OLRV:
        path = os.path.join(common.VOTER_LISTS, fn)
        if not os.path.exists(path) or not (want - set(dob)):
            continue
        n = 0
        with open(path, newline='', encoding='utf-8-sig', errors='replace') as f:
            r = csv.reader(f)
            ix = {c.strip('"'): i for i, c in enumerate(next(r))}
            cv, cd = ix['VUID'], ix['DATE_OF_BIRTH']
            cm, cs = ix['MIDDLE_NAME'], ix['NAME_SUFFIX_CODE']
            for row in r:
                v = row[cv].strip()
                if v not in want or v in dob or cd >= len(row):
                    continue
                d = common.parse_date(row[cd].strip())
                if d is None:
                    continue
                dob[v] = d
                mid[v] = row[cm].strip().upper() if cm < len(row) else ''
                sfx[v] = row[cs].strip().upper() if cs < len(row) else ''
                n += 1
        print('  %-20s %5d dates of birth' % (label, n), flush=True)
    print('  %-20s %5d records with no date of birth on any OLRV'
          % ('(missing)', len(want - set(dob))), flush=True)

    # ------------------------------------------------------------ the verdict
    differ, same, unknown = [], [], []
    for name, vs in sorted(shared.items()):
        if any(v not in dob for v in vs):
            unknown.append((name, vs))
        elif len(set(dob[v] for v in vs)) == len(vs):
            differ.append((name, vs))
        else:
            same.append((name, vs))

    print('\n%-48s %4d groups, %4d records'
          % ('dates of birth all differ -> separate voters', len(differ),
             sum(len(vs) for _, vs in differ)))
    print('%-48s %4d groups, %4d records'
          % ('a date of birth is shared -> duplicate?', len(same),
             sum(len(vs) for _, vs in same)))
    print('%-48s %4d groups, %4d records'
          % ('a date of birth is missing -> cannot tell', len(unknown),
             sum(len(vs) for _, vs in unknown)))

    # ----------------------------------------- how far apart the dates of birth are
    if differ:
        gaps = sorted((sorted(dob[v] for v in vs)[-1]
                       - sorted(dob[v] for v in vs)[0]).days / 365.25
                      for _, vs in differ)
        counts = collections.Counter()
        for g in gaps:
            counts[next(k for k, hi in BUCKETS if g < hi)] += 1
        print('\nhow far apart the differing dates of birth are:')
        for k, _ in BUCKETS:
            if counts[k]:
                print('    %-18s %4d groups' % (k, counts[k]))
        print('    smallest %.0f days, median %.0f years, largest %.0f years'
              % (min(gaps) * 365.25, gaps[len(gaps) // 2], max(gaps)))

    # ------------------------------------------ why the name strings collide
    suffix = [vs for _, vs in shared.items() if len({sfx.get(v, '') for v in vs}) > 1]
    nomid = [vs for _, vs in shared.items() if all(not mid.get(v) for v in vs)]
    addr = [vs for _, vs in shared.items()
            if len({rows[v]['residential_address'].upper() for v in vs}) == 1]
    print('\nwhy the name strings collide:')
    print('    %-44s %4d groups' % ('the OLRV name suffix differs (JR, II, IV)', len(suffix)))
    print('    %-44s %4d groups' % ('no middle name on any record in the group', len(nomid)))
    print('    %-44s %4d groups' % ('share the residence address', len(addr)))
    print('    %-44s %4d groups'
          % ('share the precinct', sum(1 for _, vs in shared.items()
                                       if len({rows[v]['precinct'] for v in vs}) == 1)))
    for vs in addr:
        ds = sorted(dob[v] for v in vs) if all(v in dob for v in vs) else None
        print('      same address: %d records, %s, middle names %s, suffixes %s'
              % (len(vs),
                 ('%.0f years apart' % ((ds[-1] - ds[0]).days / 365.25)) if ds
                 else 'date of birth unknown',
                 'identical' if len({mid.get(v, '') for v in vs}) == 1 else 'differ',
                 sorted({sfx.get(v) or '(none)' for v in vs})))

    # ------------------------------------- any group that needs a closer look
    if same:
        print('\nTHE GROUPS SHARING A DATE OF BIRTH (possible duplicate registrations):')
        for name, vs in same:
            print('    %s | same address %s | sections %s'
                  % (' '.join(vs),
                     len({rows[v]['residential_address'].upper() for v in vs}) == 1,
                     ','.join(sorted({rows[v]['section'] for v in vs}))))
    else:
        print('\nNo shared name string has a shared date of birth: no duplicate'
              ' registration among the %d records.' % len(want))
    return not same


if __name__ == '__main__':
    sys.exit(0 if main(sys.argv[1] if len(sys.argv) > 1 else os.path.join(
        common.OUTPUT_DIR, common.STEM + '_Records.csv')) else 1)
