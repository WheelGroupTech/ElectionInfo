#-----------------------------------------------------------------------------
# dormant_review_5_addresses.py
#
# Copyright (c) 2026 Daniel M. Teal
#
# License: MIT License
#
# Stage 5 of the Travis County G26 dormant voter review.  Joins the registered
# voter's name, their residential address - and the mailing address where it
# differs - from the county's own registered-voter lists onto the rows of the
# companion records file, in preference order:
#
#     2026-11-16 list -> 2026-10-20 list -> 2026-07-06 history -> 2026-11-02 OLRV
#
# The first two carry parsed components (street, unit, city, state, ZIP+4);
# the last two carry only a one-line address, used for any voter who appears
# on neither list.  Names are the lists' own combined "LAST, FIRST MIDDLE"
# field, which often drops a name suffix the county does hold, so two voters
# can share a name string; the OLRV file has the parts in separate columns and
# they are joined into the same form.  Stage 6 resolves the collisions against
# the OLRV date of birth.  Travis County publishes all of this, names and
# addresses included, in the registered-voter lists on its own ArcGIS site.
#
# Usage:  python -I dormant_review_5_addresses.py [records.csv [out.csv]]
#         With no arguments it rewrites the review's own _Records.csv in place.
#-----------------------------------------------------------------------------
"""dormant_review_5_addresses.py""" # for pylint
# pylint: disable=line-too-long,invalid-name,too-many-locals,too-many-branches,wrong-import-position
# pylint: disable=too-many-statements
import csv
import os
import sys

# "python -I" does not put the script directory on sys.path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import dormant_review_common as common

VL = common.VOTER_LISTS
csv.field_size_limit(10_000_000)

NEW = ['residential_address', 'unit', 'city', 'state', 'zip4',
       'mailing_address', 'address_source']
AFTER = 'zip'           # the address columns are inserted after this one
NAME = ['name']         # the name goes with the identifying columns instead
NAME_AFTER = 'vuid'


def norm(s):
    return ' '.join((s or '').split())


def main(src, dst):
    with open(src, newline='', encoding='utf-8') as f:
        rows = list(csv.DictReader(f))
        fields = list(rows[0].keys())
    want = {r['vuid'] for r in rows}
    print('records %d rows, %d distinct VUIDs' % (len(rows), len(want)), flush=True)

    addr = {}

    def take(v, d, source):
        """Record d for v unless we already have a higher-preference source."""
        if v in want and v not in addr:
            d['address_source'] = source
            addr[v] = d

    # ------------------------------------------------ the two parsed lists
    for fn, source in [('2026-11-16_Registered_Voter_List.csv', '2026-11-16 list'),
                       ('2026-10-20_Registered_Voter_List.csv', '2026-10-20 list')]:
        n = 0
        with open(os.path.join(VL, fn), newline='', encoding='utf-8-sig',
                  errors='replace') as f:
            r = csv.reader(f)
            ix = {c: i for i, c in enumerate(next(r))}
            cv = ix['VUID']
            for row in r:
                v = row[cv].strip()
                if v not in want or v in addr:
                    continue

                def g(col):
                    i = ix.get(col)
                    return norm(row[i]) if i is not None and i < len(row) else ''

                res = g('Residential Address')
                unit = norm(' '.join(x for x in (g('Unit Type'), g('Unit')) if x))
                mail = g('Mailing Address')
                if mail and mail.upper() == res.upper():
                    mail = ''          # same as residence: nothing to add
                take(v, {'name': g('NAME'), 'residential_address': res,
                         'unit': unit,
                         'city': g('City'), 'state': g('State'),
                         'zip4': g('Zip Code 4'), 'mailing_address': mail}, source)
                n += 1
        print('%-44s %6d addresses' % (fn, n), flush=True)

    # ----------------------------------------- one-line fallbacks, if needed
    missing = want - set(addr)
    if missing:
        for fn, vcol, acol, ncols, source in [
                ('2026-07-06_Registered_Voters_With_History.csv', 'VUID',
                 'Residential Address', ('NAME',), '2026-07-06 history'),
                ('2026-11-02_G26_Travis_OLRV_Final.csv', 'VUID',
                 'RES_ADDR', ('LAST_NAME', 'FIRST_NAME', 'MIDDLE_NAME',
                              'NAME_SUFFIX_CODE'), '2026-11-02 OLRV')]:
            if not (want - set(addr)):
                break
            n = 0
            with open(os.path.join(VL, fn), newline='', encoding='utf-8-sig',
                      errors='replace') as f:
                r = csv.reader(f)
                ix = {c: i for i, c in enumerate(next(r))}
                cv, ca = ix[vcol], ix.get(acol)
                if ca is None:
                    continue
                cc, cz = ix.get('RESIDENT_CITY'), ix.get('RESIDENT_ZIP_CODE')
                cn = [ix.get(c) for c in ncols]
                for row in r:
                    v = row[cv].strip()
                    if v not in want or v in addr or ca >= len(row):
                        continue
                    part = [norm(row[i]) if i is not None and i < len(row) else ''
                            for i in cn]
                    if len(part) == 1:
                        nm = part[0]           # already "LAST, FIRST MIDDLE"
                    else:
                        rest = ' '.join(x for x in part[1:] if x)
                        nm = ('%s, %s' % (part[0], rest)).strip(' ,')
                    take(v, {'name': nm,
                             'residential_address': norm(row[ca]), 'unit': '',
                             'city': norm(row[cc]) if cc is not None and cc < len(row) else '',
                             'state': '', 'zip4': '', 'mailing_address': ''}, source)
                    n += 1
            print('%-44s %6d addresses (fallback)' % (fn, n), flush=True)

    gap = sorted(want - set(addr))
    print('no address found for %d VUIDs%s'
          % (len(gap), (': ' + ', '.join(gap[:10])) if gap else ''), flush=True)
    nogap = sorted(v for v in addr if not addr[v].get('name'))
    print('no name found for %d VUIDs%s'
          % (len(nogap), (': ' + ', '.join(nogap[:10])) if nogap else ''), flush=True)

    # ------------------------------------------------------------- rewrite
    out = fields[:]
    for c in NEW + NAME:
        if c in out:
            out.remove(c)
    at = out.index(AFTER) + 1
    out[at:at] = NEW
    at = out.index(NAME_AFTER) + 1
    out[at:at] = NAME

    blank = {c: '' for c in NEW + NAME} | {'address_source': '(not on any list)'}
    tmp = dst + '.tmp'
    with open(tmp, 'w', newline='', encoding='utf-8') as f:
        wr = csv.DictWriter(f, fieldnames=out, extrasaction='ignore')
        wr.writeheader()
        for row in rows:
            row.update(addr.get(row['vuid'], blank))
            wr.writerow(row)
    os.replace(tmp, dst)
    print('wrote %s  %d bytes  %d columns' % (dst, os.path.getsize(dst), len(out)), flush=True)

    src_counts = {}
    for v in addr:
        src_counts[addr[v]['address_source']] = src_counts.get(addr[v]['address_source'], 0) + 1
    for k in sorted(src_counts, key=lambda k: -src_counts[k]):
        print('    %-22s %6d' % (k, src_counts[k]))
    mail = sum(1 for v in addr if addr[v].get('mailing_address'))
    unit = sum(1 for v in addr if addr[v].get('unit'))
    print('    mailing address differs  %6d' % mail)
    print('    has a unit number        %6d' % unit)
    print('    names                    %6d' % sum(1 for v in addr if addr[v].get('name')))
    print('    distinct names           %6d'
          % len({addr[v]['name'].upper() for v in addr if addr[v].get('name')}))


if __name__ == '__main__':
    s = sys.argv[1] if len(sys.argv) > 1 else os.path.join(
        common.OUTPUT_DIR, common.STEM + '_Records.csv')
    main(s, sys.argv[2] if len(sys.argv) > 2 else s)
