"""Travis County GR26 (December 12, 2026 joint general runoff): every voter on
the county roster (Ballot by Mail, Early Vote, Election Day) for one precinct,
with name, address and vote history over the last 10 years (GR16 .. G26).

A voter belongs to the precinct when the GR26 roster's PCT column says so.
Name, address, registration date and council district come from the newest
voter list holding the VUID (see gr26_mail_voter_history.DISTRICT_LISTS);
history is the union of every history export and county roster, as in
gr26_mail_voter_history.py.

Writes <out>.csv and <out>.xlsx.

Usage: python gr26_precinct_voter_history.py <repo root> <precinct> <output path without extension>
"""

import csv
import datetime
import os
import re
import sys
import zipfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import gr26_mail_voter_history as base  # noqa: E402

import openpyxl  # noqa: E402
from openpyxl.styles import Alignment, Font, PatternFill  # noqa: E402
from openpyxl.utils import get_column_letter  # noqa: E402

METHODS = (("mail", "Mail Ballot"), ("early", "Early Vote"), ("election day", "Election Day"))
METHOD_ORDER = {m: i for i, (_, m) in enumerate(METHODS)}


def gr26_voters(roster_dir):
    """VUID -> list of {method, date, pct, last, first}, one per roster row."""
    voters = {}
    with zipfile.ZipFile(os.path.join(roster_dir, base.GR26_ZIP)) as zf:
        for name in sorted(zf.namelist()):
            low = name.lower()
            if not low.endswith(".xlsx"):
                continue
            method = next((label for key, label in METHODS if key in low), None)
            if method is None:
                print(f"  skipped {name}: unknown method", file=sys.stderr)
                continue
            m = re.match(r"(\d{1,2})\.(\d{2})\.(\d{4})", os.path.basename(name))
            day = datetime.date(int(m.group(3)), int(m.group(1)), int(m.group(2)))
            for _, row in base.iter_xlsx_rows(zf.read(name)):
                v = base.vuid_of(row[0]) if row else None
                if not v:
                    continue
                voters.setdefault(v, []).append({
                    "method": method, "date": day,
                    "pct": str(row[3]).strip() if len(row) > 3 and row[3] is not None else "",
                    "last": row[1] or "", "first": row[2] or ""})
    return voters


def main():
    root, precinct, out = sys.argv[1], sys.argv[2].strip(), sys.argv[3]
    roster_dir = os.path.join(root, "Voter_Rosters", "TX_Travis_County")
    list_dir = os.path.join(root, "Voter_Lists", "TX_Travis_County")

    roster = gr26_voters(roster_dir)
    print(f"GR26 roster voters (unique VUIDs): {len(roster)}", file=sys.stderr)
    target = {v for v, recs in roster.items() if any(r["pct"] == precinct for r in recs)}
    print(f"  precinct {precinct}: {len(target)}", file=sys.stderr)

    lists = base.load_districts(list_dir, target)
    history = {v: {} for v in target}
    base.load_history_exports(list_dir, target, history)
    base.load_rosters(roster_dir, target, history)

    header = (["VUID", "Precinct", "Name", "Residential Address", "GR26 Voting Method",
               "GR26 Date Voted", "Council District", "Registered (EDR)",
               "Elections Voted (of %d)" % len(base.CODES), "Elections Eligible Since EDR",
               "Voted %", "Voter List Used", "Precinct on Voter List"] + base.CODES)
    rows = []
    for v in target:
        recs = sorted(roster[v], key=lambda r: (r["date"], METHOD_ORDER[r["method"]]))
        d = lists.get(v, ("", "(on no voter list)", "", "", "", ""))
        h = history[v]
        cells = [(h[c]["party"] or "Y") if c in h else "" for c in base.CODES]
        try:
            edr = datetime.datetime.strptime(d[4], "%m/%d/%Y").date()
        except ValueError:
            edr = None
        eligible = sum(1 for _, dt, _ in base.ELECTIONS
                       if edr is None or edr <= datetime.date.fromisoformat(dt))
        voted = sum(1 for c in cells if c)
        name = d[2] or f"{recs[0]['last']}, {recs[0]['first']}"
        methods = "; ".join(dict.fromkeys(r["method"] for r in recs))
        dates = "; ".join(dict.fromkeys(r["date"].strftime("%m/%d/%Y") for r in recs))
        district = d[0][2:] if d[0].startswith("CA") else ""
        list_pct = d[5].replace("P ", "").strip()
        rows.append([v, precinct, name, d[3], methods, dates, district,
                     edr.strftime("%m/%d/%Y") if edr else "", voted, eligible,
                     round(100.0 * voted / eligible) if eligible else "", d[1],
                     list_pct if list_pct != precinct else ""] + cells)
    rows.sort(key=lambda r: (METHOD_ORDER.get(r[4].split(";")[0], 9), r[2], r[0]))

    with open(out + ".csv", "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = f"Precinct {precinct} Voters"
    ws.append(header)
    for r in rows:
        ws.append(r)
    bold = Font(bold=True)
    fills = {"Y": PatternFill("solid", fgColor="C6EFCE"),
             "D": PatternFill("solid", fgColor="BDD7EE"),
             "R": PatternFill("solid", fgColor="F8CBAD")}
    first_e = len(header) - len(base.CODES) + 1
    for c in range(1, len(header) + 1):
        cell = ws.cell(row=1, column=c)
        cell.font = bold
        cell.alignment = Alignment(wrap_text=True, vertical="top",
                                   text_rotation=90 if c >= first_e else 0)
    for row in ws.iter_rows(min_row=2, min_col=first_e, max_col=len(header)):
        for cell in row:
            cell.alignment = Alignment(horizontal="center")
            if cell.value in fills:
                cell.fill = fills[cell.value]
    widths = [12, 9, 34, 44, 13, 11, 9, 11, 10, 10, 8, 12, 10]
    for i, wdt in enumerate(widths, 1):
        ws.column_dimensions[get_column_letter(i)].width = wdt
    for c in range(first_e, len(header) + 1):
        ws.column_dimensions[get_column_letter(c)].width = 4.5
    ws.row_dimensions[1].height = 60
    ws.freeze_panes = ws.cell(row=2, column=4)
    ws.auto_filter.ref = ws.dimensions

    labels = [label for _, label in METHODS]
    es = wb.create_sheet("Elections")
    es.append(["Code", "Election Day", "Election"] + [f"{m} voters who voted" for m in labels]
              + ["All voters who voted", "Source"])
    for code, dt, label in base.ELECTIONS:
        col = first_e - 1 + base.CODES.index(code)
        per = [sum(1 for r in rows if r[4].split(";")[0] == m and r[col]) for m in labels]
        src = "history exports" + (" + county roster" if code in base.ROSTER_ZIPS else "")
        if code == "GR25":
            src = "county roster only (no history export carries GR25)"
        es.append([code, dt, label] + per + [sum(1 for r in rows if r[col]), src])
    es.append([])
    es.append(["", "", f"GR26 voters in precinct {precinct}"]
              + [sum(1 for r in rows if r[4].split(";")[0] == m) for m in labels] + [len(rows)])
    for c in range(1, 9):
        es.cell(row=1, column=c).font = bold
    for col, wdt in zip("ABCDEFGH", (7, 12, 30, 12, 12, 12, 12, 50)):
        es.column_dimensions[col].width = wdt
    wb.save(out + ".xlsx")

    for m in labels:
        print(f"  {m}: {sum(1 for r in rows if r[4].split(';')[0] == m)}", file=sys.stderr)
    print("  on more than one roster:", [r[0] for r in rows if ";" in r[4]], file=sys.stderr)
    print("  no vote on record in window:", sum(1 for r in rows if r[8] == 0), file=sys.stderr)
    print("  voter list precinct differs:", [(r[0], r[12]) for r in rows if r[12]], file=sys.stderr)
    print("  council districts:", sorted({r[6] for r in rows}), file=sys.stderr)


if __name__ == "__main__":
    main()
