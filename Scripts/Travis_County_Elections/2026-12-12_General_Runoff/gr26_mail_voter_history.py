"""Travis County GR26 (December 12, 2026 joint general runoff): mail voters in
Austin City Council Districts 1 and 5, with their vote history over the last
10 years (GR16, December 2016, through G26, November 2026).

Sources (all under the repository root):
  Voter_Rosters/TX_Travis_County/GR26-Voter-Rosters_2026-12-12.zip
      "Ballot by Mail" daily rosters -> the GR26 mail voters.
  Voter_Lists/TX_Travis_County/<date>_Registered_Voter_List.csv
      CITYSM = Austin council district (CA1..CA10); newest pre-runoff list
      first (2026-12-01), later/earlier lists as fallbacks.
  Voter_Lists/TX_Travis_County/*Registered_Voters_With_History.csv
      vote history; the exports drop votes over time, so a vote counts when
      ANY export records it.
  Voter_Rosters/TX_Travis_County/*.zip (G23 .. G26, runoffs, locals,
      primaries) -> also count a vote when a county roster lists the VUID.
      GR25 (December 2025 runoff) is on no history export, only its roster.

Writes <out>.csv and <out>.xlsx.

Usage: python gr26_mail_voter_history.py <repo root> <output path without extension>
"""

import csv
import datetime
import io
import os
import re
import sys
import zipfile

import openpyxl
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter

# Elections in the 10-year window, oldest first: (code, date, label).
ELECTIONS = [
    ("GR16", "2016-12-13", "Dec 2016 Runoff"),
    ("GA17", "2017-05-06", "May 2017 Local"),
    ("G17", "2017-11-07", "Nov 2017 General"),
    ("P18", "2018-03-06", "Mar 2018 Primary"),
    ("GA18", "2018-05-05", "May 2018 Local"),
    ("PR18", "2018-05-22", "May 2018 Primary Runoff"),
    ("G18", "2018-11-06", "Nov 2018 General"),
    ("GR18", "2018-12-11", "Dec 2018 Runoff"),
    ("GA19", "2019-05-04", "May 2019 Local"),
    ("G19", "2019-11-05", "Nov 2019 General"),
    ("P20", "2020-03-03", "Mar 2020 Primary"),
    ("PR20", "2020-07-14", "Jul 2020 Primary Runoff"),
    ("SE20", "2020-07-14", "Jul 2020 Special (SD 14)"),
    ("G20", "2020-11-03", "Nov 2020 General"),
    ("GR20", "2020-12-15", "Dec 2020 Runoff"),
    ("L21", "2021-05-01", "May 2021 Local"),
    ("G21", "2021-11-02", "Nov 2021 General"),
    ("SE22", "2022-01-25", "Jan 2022 Special"),
    ("P22", "2022-03-01", "Mar 2022 Primary"),
    ("L22", "2022-05-07", "May 2022 Local"),
    ("PR22", "2022-05-24", "May 2022 Primary Runoff"),
    ("LR22", "2022-06-11", "Jun 2022 Local Runoff"),
    ("G22", "2022-11-08", "Nov 2022 General"),
    ("GR22", "2022-12-13", "Dec 2022 Runoff"),
    ("L23", "2023-05-06", "May 2023 Local"),
    ("G23", "2023-11-07", "Nov 2023 General"),
    ("P24", "2024-03-05", "Mar 2024 Primary"),
    ("L24", "2024-05-04", "May 2024 Local"),
    ("PR24", "2024-05-28", "May 2024 Primary Runoff"),
    ("LR24", "2024-06-15", "Jun 2024 Local Runoff"),
    ("G24", "2024-11-05", "Nov 2024 General"),
    ("GR24", "2024-12-14", "Dec 2024 Runoff"),
    ("L25", "2025-05-03", "May 2025 Local"),
    ("G25", "2025-11-04", "Nov 2025 General"),
    ("GR25", "2025-12-13", "Dec 2025 Runoff"),
    ("P26", "2026-03-03", "Mar 2026 Primary"),
    ("L26", "2026-05-02", "May 2026 Local"),
    ("PR26", "2026-05-26", "May 2026 Primary Runoff"),
    ("G26", "2026-11-03", "Nov 2026 General"),
]
CODES = [e[0] for e in ELECTIONS]
PRIMARIES = {"P18", "PR18", "P20", "PR20", "P22", "PR22", "P24", "PR24", "P26", "PR26"}

HISTORY_EXPORTS = [
    "2024-10-24 Registered_Voters_With_History.csv",
    "2025-10-25 Registered_Voters_With_History.csv",
    "2026-07-06_Registered_Voters_With_History.csv",
    "2026-12-01_Registered_Voters_With_History.csv",
]
# 2026-01-17 and 2026-02-10 exports are byte-identical to 2025-10-25.

# Newest pre-runoff list first; the rest fill in voters it lacks.
DISTRICT_LISTS = [
    "2026-12-01_Registered_Voter_List.csv",
    "2026-12-14_Registered_Voter_List.csv",
    "2026-11-16_Registered_Voter_List.csv",
    "2026-11-09_Registered_Voter_List.csv",
]

FALLBACK_EXPORT = "2025-10-25 Registered_Voters_With_History.csv"

ROSTER_ZIPS = {
    "G23": "G23_Voter_Rosters_2023-11-06.zip",
    "P24": "P24_Voter_Rosters_2024-03-14.zip",
    "L24": "L24_Voter_Rosters_2024-05-15.zip",
    "G24": "G24_Voter_Rosters_2024-11-10.zip",
    "GR24": "GR24_Voter_Rosters_2024-12-19.zip",
    "L25": "L25_Voter_Rosters_2025-05-14.zip",
    "G25": "G25_Voter_Rosters_2025-11-07.zip",
    "GR25": "GR25_Voter_Rosters_2025-12-16.zip",
    "P26": "P26_Voter_Rosters_2026-03-11.zip",
    "L26": "L26_Voter_Rosters_2026-05-12.zip",
    "PR26": "PR26_Voter_Rosters_2026-06-10.zip",
    "G26": "G26-Voter-Rosters_2026-11-09.zip",
}

GR26_ZIP = "GR26-Voter-Rosters_2026-12-12.zip"
TARGET_DISTRICTS = {"CA1": "1", "CA5": "5"}

VUID_RE = re.compile(r"^\d{10}$")


def vuid_of(cell):
    if cell is None or isinstance(cell, bool):
        return None
    if isinstance(cell, float):
        if cell != int(cell):
            return None
        cell = int(cell)
    s = str(cell).strip()
    return s if VUID_RE.match(s) else None


def party_of(text):
    t = (text or "").upper()
    if t.startswith("DEM"):
        return "D"
    if t.startswith("REP"):
        return "R"
    return ""


def iter_xlsx_rows(data):
    """Yield (sheet title, row tuple) for every sheet of an .xlsx blob."""
    wb = openpyxl.load_workbook(io.BytesIO(data), read_only=True, data_only=True)
    try:
        for ws in wb.worksheets:
            for row in ws.iter_rows(values_only=True):
                yield ws.title, row
    finally:
        wb.close()


def gr26_mail_voters(roster_dir):
    """VUID -> {first_date, files, last, first, pct}."""
    voters = {}
    with zipfile.ZipFile(os.path.join(roster_dir, GR26_ZIP)) as zf:
        for name in sorted(zf.namelist()):
            if "mail" not in name.lower() or not name.lower().endswith(".xlsx"):
                continue
            m = re.match(r"(\d{1,2})\.(\d{2})\.(\d{4})", os.path.basename(name))
            day = datetime.date(int(m.group(3)), int(m.group(1)), int(m.group(2)))
            for _, row in iter_xlsx_rows(zf.read(name)):
                v = vuid_of(row[0]) if row else None
                if not v:
                    continue
                rec = voters.setdefault(
                    v, {"first_date": day, "files": 0, "last": row[1], "first": row[2],
                        "pct": str(row[3]).strip() if row[3] is not None else ""})
                rec["files"] += 1
                rec["first_date"] = min(rec["first_date"], day)
    return voters


def load_districts(list_dir, wanted):
    """VUID -> (district code, source list, NAME, address, EDR, precinct)."""
    found = {}
    csv.field_size_limit(10_000_000)
    for fname in DISTRICT_LISTS:
        path = os.path.join(list_dir, fname)
        if not os.path.exists(path):
            continue
        with open(path, encoding="utf-8", errors="replace", newline="") as f:
            for r in csv.DictReader(f):
                v = (r.get("VUID") or "").strip()
                if v in wanted and v not in found:
                    found[v] = (
                        (r.get("CITYSM") or "").strip(),
                        fname[:10],
                        (r.get("NAME") or "").strip(),
                        " ".join((r.get("Residential Address") or "").split()),
                        (r.get("EDR") or "").strip(),
                        (r.get("Precinct") or "").strip(),
                    )
    # Voters on no 2026 list: fall back to the 2025-10-25 history export,
    # whose DISTnn columns carry the council district (CAn).
    missing = wanted - set(found)
    path = os.path.join(list_dir, FALLBACK_EXPORT)
    if missing and os.path.exists(path):
        with open(path, encoding="utf-8", errors="replace", newline="") as f:
            for r in csv.DictReader(f):
                v = (r.get("VUIDNO") or "").strip()
                if v not in missing:
                    continue
                dcode = next((r[k].strip() for k in r if k and k.startswith("DIST")
                              and (r[k] or "").strip().startswith("CA")), "")
                name = f"{r['LSTNAM'].strip()}, {r['FSTNAM'].strip()} {r['MIDNAM'].strip()}".strip()
                addr = " ".join(" ".join(r[k] for k in ("BLKNUM", "STRDIR", "STRNAM", "STRTYP",
                                                        "UNITYP", "UNITNO", "RSCITY", "RSTATE",
                                                        "RZIPCD")).split())
                found[v] = (dcode, FALLBACK_EXPORT[:10] + " (on no 2026 list)", name, addr,
                            r["EDRDAT"].strip(), r["PCTCOD"].strip())
    return found


def load_history_exports(list_dir, wanted, history):
    """Union every export's vote marks into history[vuid][code]."""
    csv.field_size_limit(10_000_000)
    for fname in HISTORY_EXPORTS:
        path = os.path.join(list_dir, fname)
        with open(path, encoding="utf-8", errors="replace", newline="") as f:
            rdr = csv.reader(f)
            header = next(rdr)
            idcol = header.index("VUID") if "VUID" in header else header.index("VUIDNO")
            cols = {}
            for i, h in enumerate(header):
                if h.endswith("VOTED") and h[:-5] in CODES:
                    party_i = header.index(h[:-5] + "PARTY") if (h[:-5] + "PARTY") in header else None
                    cols[h[:-5]] = (i, party_i)
            for r in rdr:
                v = r[idcol].strip() if len(r) > idcol else ""
                if v not in wanted:
                    continue
                for code, (i, pi) in cols.items():
                    val = r[i].strip() if i < len(r) else ""
                    if not val:
                        continue
                    if code in PRIMARIES:
                        p = party_of(r[pi]) if pi is not None and pi < len(r) else party_of(val)
                    else:
                        p = ""
                    rec = history[v].setdefault(code, {"party": "", "src": set()})
                    if p and not rec["party"]:
                        rec["party"] = p
                    rec["src"].add("export")


def load_rosters(roster_dir, wanted, history):
    for code, zname in ROSTER_ZIPS.items():
        path = os.path.join(roster_dir, zname)
        if not os.path.exists(path):
            print(f"  missing roster {zname}", file=sys.stderr)
            continue
        with zipfile.ZipFile(path) as zf:
            for name in zf.namelist():
                if not name.lower().endswith(".xlsx"):
                    continue
                for sheet, row in iter_xlsx_rows(zf.read(name)):
                    if not row:
                        continue
                    v = None
                    for cell in row:
                        v = vuid_of(cell)
                        if v:
                            break
                    if v not in wanted:
                        continue
                    p = party_of(sheet) if code in PRIMARIES else ""
                    rec = history[v].setdefault(code, {"party": "", "src": set()})
                    if p and not rec["party"]:
                        rec["party"] = p
                    rec["src"].add("roster")
        print(f"  roster {code} read", file=sys.stderr)


def main():
    root, out = sys.argv[1], sys.argv[2]
    roster_dir = os.path.join(root, "Voter_Rosters", "TX_Travis_County")
    list_dir = os.path.join(root, "Voter_Lists", "TX_Travis_County")

    mail = gr26_mail_voters(roster_dir)
    print(f"GR26 mail voters (unique VUIDs): {len(mail)}", file=sys.stderr)
    dist = load_districts(list_dir, set(mail))
    print(f"  found on a voter list: {len(dist)}", file=sys.stderr)
    target = {v for v, d in dist.items() if d[0] in TARGET_DISTRICTS}
    print(f"  in council districts 1/5: {len(target)}", file=sys.stderr)

    history = {v: {} for v in target}
    load_history_exports(list_dir, target, history)
    load_rosters(roster_dir, target, history)

    header = (["Council District", "VUID", "Name", "Residential Address", "Precinct",
               "Registered (EDR)", "GR26 Mail Ballot Received", "Elections Voted (of %d)" % len(CODES),
               "Elections Eligible Since EDR", "Voted %", "District Source"] + CODES)
    rows = []
    for v in target:
        d = dist[v]
        h = history[v]
        cells = []
        for code in CODES:
            if code in h:
                cells.append(h[code]["party"] or "Y")
            else:
                cells.append("")
        try:
            edr = datetime.datetime.strptime(d[4], "%m/%d/%Y").date()
        except ValueError:
            edr = None
        eligible = sum(1 for _, dt, _ in ELECTIONS
                       if edr is None or edr <= datetime.date.fromisoformat(dt))
        voted = sum(1 for c in cells if c)
        name = d[2] or f"{mail[v]['last']}, {mail[v]['first']}"
        rows.append([TARGET_DISTRICTS[d[0]], v, name, d[3], mail[v]["pct"] or d[5].replace("P ", ""),
                     edr.strftime("%m/%d/%Y") if edr else "", mail[v]["first_date"].strftime("%m/%d/%Y"),
                     voted, eligible, round(100.0 * voted / eligible) if eligible else "",
                     d[1]] + cells)
    rows.sort(key=lambda r: (int(r[0]), r[2], r[1]))

    with open(out + ".csv", "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Mail Voters D1 D5"
    ws.append(header)
    for r in rows:
        ws.append(r)
    bold = Font(bold=True)
    fill_y = PatternFill("solid", fgColor="C6EFCE")
    fill_d = PatternFill("solid", fgColor="BDD7EE")
    fill_r = PatternFill("solid", fgColor="F8CBAD")
    first_e = len(header) - len(CODES) + 1
    for c in range(1, len(header) + 1):
        cell = ws.cell(row=1, column=c)
        cell.font = bold
        cell.alignment = Alignment(wrap_text=True, vertical="top",
                                   text_rotation=90 if c >= first_e else 0)
    for row in ws.iter_rows(min_row=2, min_col=first_e, max_col=len(header)):
        for cell in row:
            cell.alignment = Alignment(horizontal="center")
            if cell.value == "Y":
                cell.fill = fill_y
            elif cell.value == "D":
                cell.fill = fill_d
            elif cell.value == "R":
                cell.fill = fill_r
    widths = [9, 12, 34, 44, 9, 11, 12, 10, 10, 8, 14]
    for i, wdt in enumerate(widths, 1):
        ws.column_dimensions[get_column_letter(i)].width = wdt
    for c in range(first_e, len(header) + 1):
        ws.column_dimensions[get_column_letter(c)].width = 4.5
    ws.row_dimensions[1].height = 60
    ws.freeze_panes = ws.cell(row=2, column=4)
    ws.auto_filter.ref = ws.dimensions

    # Elections sheet: code -> date/label, plus per-district turnout of this group.
    es = wb.create_sheet("Elections")
    es.append(["Code", "Election Day", "Election", "D1 mail voters who voted",
               "D5 mail voters who voted", "Source"])
    for code, dt, label in ELECTIONS:
        n1 = sum(1 for r in rows if r[0] == "1" and r[len(header) - len(CODES) + CODES.index(code)])
        n5 = sum(1 for r in rows if r[0] == "5" and r[len(header) - len(CODES) + CODES.index(code)])
        src = "history exports" + (" + county roster" if code in ROSTER_ZIPS else "")
        if code == "GR25":
            src = "county roster only (no history export carries GR25)"
        es.append([code, dt, label, n1, n5, src])
    for c in range(1, 7):
        es.cell(row=1, column=c).font = bold
    for col, wdt in zip("ABCDEF", (7, 12, 26, 12, 12, 50)):
        es.column_dimensions[col].width = wdt
    wb.save(out + ".xlsx")

    # Console summary.
    for dcode in ("1", "5"):
        grp = [r for r in rows if r[0] == dcode]
        never = sum(1 for r in grp if r[7] == 0)
        print(f"District {dcode}: {len(grp)} mail voters; no vote on record in window: {never}",
              file=sys.stderr)
    others = {}
    for v, d in dist.items():
        others[d[0] or "(none)"] = others.get(d[0] or "(none)", 0) + 1
    print("GR26 mail voters by CITYSM:", sorted(others.items()), file=sys.stderr)
    print("not on any voter list:", sorted(set(mail) - set(dist)), file=sys.stderr)


if __name__ == "__main__":
    main()
