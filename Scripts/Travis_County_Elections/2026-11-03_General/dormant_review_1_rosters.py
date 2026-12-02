#-----------------------------------------------------------------------------
# dormant_review_1_rosters.py
#
# Copyright (c) 2026 Daniel M. Teal
#
# License: MIT License
#
# Stage 1 of the Travis County G26 dormant voter review.  Reads the published
# voter roster ZIPs for every Travis election from G23 through G26, and the
# Secretary of State per-day roster files, and writes the voter sets (VUIDs,
# ballot types, roster dates) that the later stages use.
#
# Writes rosters.pkl to the work directory.
#-----------------------------------------------------------------------------
"""dormant_review_1_rosters.py""" # for pylint
# pylint: disable=line-too-long,multiple-statements,too-many-branches,wrong-import-position
# pylint: disable=too-many-locals,too-many-nested-blocks
import csv, io, os, re, sys, zipfile, pickle
import openpyxl

# "python -I" does not put the script directory on sys.path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import dormant_review_common as common

BASE = common.VOTER_ROSTERS

DATE_RE = re.compile(r'(\d{1,2})\.(\d{1,2})\.(\d{4})')


def ballot_type(fn):
    if re.search(r'mail', fn, re.I): return 'BBM'
    if re.search(r'limited', fn, re.I): return 'LIM'
    if re.search(r'provisional', fn, re.I): return 'PROV'
    if re.search(r'early', fn, re.I): return 'EV'
    if re.search(r'election\s*day', fn, re.I): return 'ED'
    return 'OTHER'


def party_of(sheetname):
    s = sheetname.upper()
    if s.startswith('DEM'): return 'DEM'
    if s.startswith('REP'): return 'REP'
    return ''


def clean_vuid(v):
    if v is None: return None
    v = str(v).strip()
    if v.endswith('.0'): v = v[:-2]
    if not v or not v.isdigit(): return None
    return v


def read_sheet(ws, bt):
    """Yield (vuid, None) data rows, or ('LIM', name) for limited-ballot rosters."""
    hdr = None
    vcol = ncol = None
    for row in ws.iter_rows(values_only=True):
        if hdr is None:
            cells = ['' if c is None else ' '.join(str(c).split()).upper() for c in row]
            if 'VUID' in cells:
                hdr = cells
                vcol = cells.index('VUID')
                continue
            if bt == 'LIM' and any(c.startswith('NO.') for c in cells):
                hdr = cells
                for i, c in enumerate(cells):
                    if 'NAME OF VOTER' in c:
                        ncol = i
                if ncol is None: ncol = 1
                continue
            continue
        if bt == 'LIM':
            nm = row[ncol] if ncol < len(row) else None
            if nm is None or not str(nm).strip(): continue
            yield ('LIM', ' '.join(str(nm).split()).upper())
        else:
            v = clean_vuid(row[vcol] if vcol < len(row) else None)
            if v is None: continue
            yield (v, None)


def parse_zip(path):
    zf = zipfile.ZipFile(path)
    groups = {}
    skipped = []
    for n in zf.namelist():
        base = os.path.basename(n)
        if base.startswith('~') or not base.lower().endswith('.xlsx'): continue
        if re.search(r'template', base, re.I): continue
        m = DATE_RE.search(base)
        if not m:
            skipped.append(base); continue
        date = "%s-%02d-%02d" % (m.group(3), int(m.group(1)), int(m.group(2)))
        bt = ballot_type(base)
        um = re.search(r'_UPDATED(?:_(\d+))?', base, re.I)
        rank = 0 if not um else (int(um.group(1)) if um.group(1) else 1)
        key = (date, bt)
        if key not in groups or rank > groups[key][0]:
            groups[key] = (rank, n)
    for s in skipped:
        print('  SKIP (no date in name):', s)

    records, limited = [], []
    for (date, bt), (rank, name) in sorted(groups.items()):
        wb = openpyxl.load_workbook(io.BytesIO(zf.read(name)), read_only=True, data_only=True)
        for sh in wb.sheetnames:
            party = party_of(sh)
            for v, extra in read_sheet(wb[sh], bt):
                if v == 'LIM':
                    limited.append((extra, date))
                else:
                    records.append((v, date, bt, party))
        wb.close()
    return records, limited


def parse_sos(prefix, party=''):
    """Read the SOS per-day roster CSVs / ZIPs whose file names start with prefix."""
    out = []
    for fn in sorted(os.listdir(BASE)):
        if not fn.startswith(prefix): continue
        p = os.path.join(BASE, fn)
        if fn.lower().endswith('.csv'):
            with open(p, newline='', encoding='utf-8-sig', errors='replace') as f:
                for row in csv.DictReader(f):
                    v = clean_vuid(row.get('ID_VOTER'))
                    if v: out.append((v, row.get('VOTING_METHOD', ''), party))
        elif fn.lower().endswith('.zip'):
            zf = zipfile.ZipFile(p)
            for n in zf.namelist():
                if not n.lower().endswith('.csv') or 'POLLING' in n.upper(): continue
                with io.TextIOWrapper(zf.open(n), encoding='utf-8-sig', errors='replace', newline='') as f:
                    for row in csv.DictReader(f):
                        v = clean_vuid(row.get('ID_VOTER'))
                        if v: out.append((v, row.get('VOTING_METHOD', ''), party))
    return out


COUNTY = {
    'G23': 'G23_Voter_Rosters_2023-11-06.zip',
    'P24': 'P24_Voter_Rosters_2024-03-14.zip',
    'L24': 'L24_Voter_Rosters_2024-05-15.zip',
    'G24': 'G24_Voter_Rosters_2024-11-10.zip',
    'GR24': 'GR24_Voter_Rosters_2024-12-19.zip',
    'L25': 'L25_Voter_Rosters_2025-05-14.zip',
    'G25': 'G25_Voter_Rosters_2025-11-07.zip',
    'GR25': 'GR25_Voter_Rosters_2025-12-16.zip',
    'P26': 'P26_Voter_Rosters_2026-03-11.zip',
    'L26': 'L26_Voter_Rosters_2026-05-12.zip',
    'PR26': 'PR26_Voter_Rosters_2026-06-10.zip',
    'G26': 'G26-Voter-Rosters_2026-11-09.zip',
}
SOS = {
    'P24': [('P24_TRAVIS.2024 MARCH 5TH DEMOCRATIC PRIMARY.', 'DEM'),
            ('P24_TRAVIS.2024 MARCH 5TH REPUBLICAN PRIMARY.', 'REP')],
    'G24': [('G24_TRAVIS.2024 NOVEMBER 5TH GENERAL ELECTION.', '')],
    'P26': [('P26_TRAVIS.2026 DEMOCRATIC PRIMARY ELECTION.', 'DEM'),
            ('P26_TRAVIS.2026 REPUBLICAN PRIMARY ELECTION.', 'REP')],
    'G26': [('G26_TRAVIS.2026 NOVEMBER GENERAL ELECTION.', '')],
}


def main():
    out = {}
    for tag, fn in COUNTY.items():
        p = os.path.join(BASE, fn)
        print('===', tag, fn, flush=True)
        rec, lim = parse_zip(p)
        vuids = {}
        for v, d, bt, pty in rec:
            e = vuids.setdefault(v, {'dates': [], 'types': set(), 'party': set()})
            e['dates'].append(d)
            e['types'].add(bt)
            if pty: e['party'].add(pty)
        sosv = {}
        for pre, pty in SOS.get(tag, []):
            for v, method, p2 in parse_sos(pre, pty):
                e = sosv.setdefault(v, {'method': set(), 'party': set()})
                e['method'].add(method)
                if p2: e['party'].add(p2)
        out[tag] = {'county': vuids, 'limited': lim, 'sos': sosv, 'n_records': len(rec)}
        print("  county: %d records, %d distinct VUIDs, %d limited names; SOS: %d distinct VUIDs"
              % (len(rec), len(vuids), len(lim), len(sosv)), flush=True)
        if sosv:
            both = len(set(vuids) & set(sosv))
            print("  on both %d; county only %d; SOS only %d"
                  % (both, len(vuids) - both, len(sosv) - both), flush=True)
    with open(common.work_path('rosters.pkl'), 'wb') as f:
        pickle.dump(out, f, protocol=4)
    print('saved', flush=True)


main()
