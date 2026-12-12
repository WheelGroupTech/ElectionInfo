# ElectionExplorer test samples

| File | Source style | Notes |
|------|----------------|-------|
| `sample_voters.csv` | **Travis County** style headers (`VUIDNO`, `LSTNAM`, `FSTNAM`, …) | Comma-delimited |
| `sample_voters.txt` | **Dallas County** style headers (`SOS_VoterID`, `lastname`, …) | Tab-delimited |
| `sample_voters_later.csv` | The same as `sample_voters.csv` | A changed copy of `sample_voters.csv` for Compare (`--selftest-compare list test/sample_voters.csv list test/sample_voters_later.csv`): one voter each only here, a name changed a little and one a lot, an address changed a little and one a lot, a precinct changed, one identical, and one Voter ID on two rows |
| `sample_duplicates.csv` | **Travis County** style headers with `DOB` | Made-up rows for the duplicates views: 4 share a Voter ID, 4 share a name and birth date, twins differ by middle name |
| `sample_links.csv` | **Travis County** style headers with `NOTES` and `SOURCE` | Made-up rows with `https://` links in two columns, for the macOS/Linux window's Open link... (4 links; an `http://` one is not a link) |
| `sample_roster.csv`, `sample_roster_mail.csv` | Election Explorer's own roster export (`VUID`, `Precinct`, `Last Name`, …, `Voting Method`, `Date Voted`) | A made-up voter roster in two files, for the macOS/Linux Voter Roster window (`--selftest-roster`): 8 in-person and 3 mail records, one voter on both |
| `sample_roster_voting.csv` | The same roster layout | A made-up roster of six of `sample_duplicates.csv`'s voters, for Show Duplicate Voters Voting (`--selftest-voting test/sample_duplicates.csv test/sample_roster_voting.csv`): the two Voter IDs that share a name and birth date both voted, so 2 are marked |
| `sample_results_detail.xml`, `sample_results_summary.csv` | Clarity `detail.xml` and `summary.csv` | A made-up joint primary for the macOS/Linux Election Results window (`--selftest-results test/sample_results_detail.xml test/sample_results_summary.csv`): DEM and REP Governor and a city proposition (in two of three precincts, with over and under votes), three vote types, one withheld ("protected") count; the summary gives one total one higher, so the Load Summary lists a difference |
| `sample_cvr.csv` | ES&S CVR (CSV) | A made-up CVR for the macOS/Linux CVR window (`--selftest-cvr test/sample_cvr.csv`): 12 ballots in three precincts, a "vote for 2" contest (its second column's heading blank), a proposition two precincts vote on, undervotes, overvotes and write-ins |
| `sample_cvr_rcv.csv` | ES&S CVR (CSV) with `(Rank N)` columns | A made-up CVR with a ranked-choice Mayor for the CVR window's ranked-choice rounds (`--selftest-cvr test/sample_cvr_rcv.csv`): a first-round elimination, a skipped ranking, a tie for last broken by the earlier round, an exhausted ballot, a blank and an overvote; Ada Diaz wins 7 to 5 in round 3 |
| `sample_cvr_results.xml` | Clarity `detail.xml` | Made-up results of `sample_cvr.csv`'s counts (two vote types, over and under votes, three precincts) for the CVR window's Compare (`--selftest-compare-cvr test/sample_cvr_results.xml test/sample_cvr.csv`): Hal Ito has one more vote in precinct 102, on purpose, so the compare shows a difference |
| `sample_audit.csv` | Reloadable audit log export | A made-up export of Sample County's November 3, 2026 audit logs (as Windows' File > Export..., Reloadable, writes it) for the Audit Log window (`--selftest-audit test/sample_audit.csv`): the Election log in three copies, the final one lacking one event on purpose, and the Admin log in two; an L&A test session, a full clear, batches of each vote type and a media clear |
| `sample_audit_results.xml` | Clarity `detail.xml` | Made-up results of `sample_audit.csv`'s election for the audit window's Compare > Check Ballot Counts (`--selftest-check-counts test/sample_audit.csv results test/sample_audit_results.xml ...`): 11,380 ballots cast as the EMS loaded, and votes by vote type, the Governor's Election Day votes (2,700) above the EMS's Election Day ballots (2,639) on purpose, so one lower bound is not met |
| `smoke_load.c` | — | Optional console harness for `EeVoterTable_LoadFromFile` (samples, generated 400-column history header, copy-text format, ProcMon-style filter logic) |

These are tiny synthetic rows for UI and parser smoke tests only. Do not commit
build artifacts (`*.obj`, `*.exe`, `*.pdb`) from this folder.

## Full voter registration files (local)

Actual county voter-registration exports for manual testing live on this machine at:

```text
C:\Library\Elections\VoterLists
```

Open them in the app with **File → Open Voter List…** (`.csv` or `.txt`).

### Optional loader smoke test

From a VS 2026 x64 developer prompt, with cwd `ElectionExplorer/`:

```bat
cl /nologo /W4 /std:c11 /TC /utf-8 /DWIN32_LEAN_AND_MEAN /DUNICODE /D_UNICODE ^
  /DWINVER=0x0A00 /D_WIN32_WINNT=0x0A00 /I src ^
  test\smoke_load.c src\voter_table.c src\filter.c src\settings.c src\xlsx.c src\xls.c src\csv_sheet.c src\ee_cvr.c src\hart_cvr.c src\hart_hvs.c src\pdf_reader.c src\ocr_win.c src\hart_ocr.c ^
  src\dominion_cvr.c src\ee_rcv.c src\voter_roster.c src\ee_results.c src\ee_results_pdf.c src\ee_results_dom.c src\ee_results_ocr.c src\ee_glyph_ocr.c src\ee_audit.c src\ee_audit_hart.c src\third_party\miniz\miniz.c /Fe:test\smoke_load.exe /link /SUBSYSTEM:CONSOLE user32.lib advapi32.lib gdi32.lib ole32.lib runtimeobject.lib
test\smoke_load.exe
```

(The `xlsx` round-trip test authors a tiny `.xlsx` in memory via miniz, so
`src\xlsx.c` and `src\third_party\miniz\miniz.c` are required to build the tests.
`xls` authors legacy Excel 97-2003 workbooks in memory (a BIFF8 stream in an OLE2 compound
file, once in regular sectors and once in the mini stream) and needs `src\xls.c`; it checks
shared strings split across a CONTINUE record, RK / MULRK / NUMBER / FORMULA / BOOLERR cells,
date and zero-pad formats, a read of every sheet in one pass (`EeXlsx_ReadAllSheetsMem` handing the
compound file to `EeXls_ReadAllSheetsMem`), and a voter-list and a Jefferson County roster load of
`.xls` files.
`results` covers election results (`src\ee_results.c`):
- a Clarity summary.csv (Windows-1252, with a "?" for a character it lacks), detail.txt (30-character
  columns, a UTF-8 name), detail.xlsx (one sheet per contest) and detail.xml of one election load as one
  result with no differences, the XML shown;
- detail.xls as an Excel 2003 XML Spreadsheet (MergeAcross, ss:Index), and each other detail file alone,
  give the XML's counts;
- summary.csv alone splits two back-to-back contests with the same name (the shares pass 100);
- a changed total is flagged;
- ballots by vote type and contest figures are taken from the other files;
- over/under votes, and precinct and vote-type tabulation;
- a withheld ("protected") count;
- the long-form export reloads exactly (CSV, and TSV filtered to one precinct);
- another election groups apart;
- a summary inside a ZIP loads;
- a file that is not results is refused with its name.
`rescum` covers cumulative voting (Dallas CFBISD):
- a detail.txt with one column group per ballot oval and a "Total Cumulative" label longer than 30
  characters (which pushes the rest of the header right), with a line of spaces between the choice
  names and the header;
- an older detail.xls with the sums in the candidate's own group, followed by bare "Ballot Oval
  Selection N" groups;
- each alone and both together give each candidate the sum of its ovals, with no notes.
`restxt` covers ES&S Electionware's fixed-width precinct text export (`parse_ess_text` in
`src\ee_results.c`):
- alone: result groups shown as "Group 1" and "Group 2" with a note, a contest name cut at 56
  characters (noted), a proposition flag, over and under votes, a multi-byte name padded by
  characters, and a precinct with no REGISTERED VOTERS line counted as 0;
- with a Clarity detail.xml of the same election: the cut name and a name without the XML's
  " - Full Purpose" pair with the XML's, the groups match the XML's vote types by their totals
  (noted), over/under votes are taken from the text file, and nothing differs by precinct;
- a line whose first 101 characters are not all digits fails with its line number.
`restxtrep` covers the text export against a detail.xml whose contests come in another order, as
with Bexar G20's precinct report:
- two places cut to one name ("..., Place No") pair with their full titles by candidates
  (`align_rows`), and their precinct counts are compared with the right contest
  (`precinct_partner`);
- one contest's Early counts differ, yet the groups still match the vote types contest by contest
  (`map_groups_by_totals`), and that contest's precinct difference is reported.
`resdom` covers Dominion Democracy Suite results (`src\ee_results_dom.c`):
- an Election Summary Report saved as XML: the party on the title's second line is dropped, Vote
  For is worked out from the contest's figures ((votes + undervotes + overvotes) / ballots = 2), the
  qualified write-in is listed by name (party WRITE-IN) and the Write-in row, left with nothing,
  goes, and the turnout comes by counting group;
- the same report as a PDF, with a candidate's name wrapped around its numbers and a wrapped
  write-in name, loads with the XML as one election with no note about either file;
- a Statement of Votes Cast PDF (a turnout page by precinct and vote type, then a contest page of two
  panels with turned headings): counts printed "****" come from the precinct's Total row into the
  vote type "Withheld", so each choice's precinct and county totals are exact.
`respdf` covers results report PDFs (`src\ee_results_pdf.c`):
- an ES&S Electionware summary report and a two-precinct report load as one result with no
  differences. The fixtures have two-line column headings, a party code before the name, write-in
  rows, two numbers shown as one string, and contests met in another order precinct by precinct.
  Precinct 102 runs onto a second page, and its first page ends with an Undervotes row 54.3 pt from
  the bottom, just above the footer (Bexar G26), which is read;
- the same pair written with `/Filter [/ASCII85Decode /FlateDecode]` content streams (as Cameron's
  ReportLab reports are) loads the same;
- a precinct report in the newer Electionware template loads alone. The fixture has a 12 pt heading,
  a 14 pt precinct line, "Statistics" below its own headings, a 9 pt title over 7 pt "Vote For", a
  heading wrapped inside a word ("Provision" / "al" = "Provisional") and candidate names wrapped onto
  a second line. The same pages with the precincts named by number alone ("1001", as Bexar's
  2020–24 reports name many) load as two precincts;
- a Hart cumulative report and canvass do the same. Their fixtures have turned column headings, a
  " - Democratic Party" title (read as "DEM ..."), "110 - DEM" precincts and a voting instruction
  read as Vote For;
- `EeResults_MatchPrecinctName` files a CVR's "110BS3" and "110-DEM" under precinct 110, but not
  "1100"; and, as every precinct is 3 digits, "112132" (precinct + 3-digit ballot style, Tarrant's
  form) under 112, but not "11013" or "999132"; beside empty entity portions ("1158 - SAR", as
  Tarrant L26's results list them) "1158024" is still precinct 1158, but not when the all-digit
  precincts have two lengths; "2112L01" and "2112-L01" are the limited split "2112 - L01", while
  "2112F99" and "2112-F99", with no such split, are precinct 2112 (Tarrant G20);
- an Electionware summary with no "Report generated with Electionware" footer loads from its
  JasperReports Creator. The fixture has a status ("Final Unofficial") beside an election name that
  names the county, a number shown in pieces from one point ("104" "," "443", as Acrobat edits write
  it), rows whose numbers are one string with the percentage ("4,219 59.75% 2,380 1,839") and
  three-line headings joined at a hyphen ("Election" / "Day In-" / "Person").
`reshart0` covers Hart reports from before Verity (McLennan, Montgomery, Harris 2020-22):
- a cumulative report, a precinct report and a canvass of one election load as one result with
  no differences. The fixtures have the "<County> - <election> - <date>" heading, counts with a
  percentage under Absentee / Early / Election, baselines that wander within a row, "Precinct 101
  (Ballots Cast: 120)" lines, and turned canvass headings with the party on the first line and a
  name wrapped onto the next;
- a second entity's cumulative report of the same election combines with the first into one
  election (`combine_split`).
`reshart1` covers a primary runoff's reports of that kind whose headings name no party (Burnet
County 2024): the cumulative report's Party column gives `REP`, the canvass titles a contest
`Sheriff -`, and the files are named `... Official Republican ...`. The three load as one election
of `REP` contests with no differences, and the precinct report alone takes the party from its
file name.
`reshartplace` covers Brazos's Hart precinct reports of each vote center (P26, G25):
- a contest title drawn as pieces on one line, the first at the margin and each other from where
  the first ends, split mid-word at places that differ from file to file ("COMMISSIONER OF THE"
  " GENERAL LAND O" "FFICE - Republican Pa" "rty "), reads as one title in each file;
- two places' reports, with headings wrapped as "North Hall Precinct" / "Report" and "South Gym
  ED" / "Precinct Report", load as one election whose choice totals, precinct counts and ballots
  are the two files' sums (a precinct in both keeps its registered voters), with no notes;
- a second copy of one place's report is another snapshot and stays a separate election.
`resglyph` covers reports printed to PDF through PScript5 (Travis L22, LR22, PR22;
`src\ee_glyph_ocr.c`, needs an OCR language and is skipped without one):
- an Electionware summary whose text is a Type 3 font of unnamed glyph outlines (Arial's, each
  declared 1 em wide and placed one at a time, a space an empty glyph) is read through OCR and
  carries the load note;
- two cells shown as one string spread by a character spacing, which a `Q` restored, read as two;
- the summary agrees with a plain-text precinct report of the same election.
`ressos` covers the Texas Secretary of State canvass report a county files, signed and scanned
(Angelina, Brazos, Henderson; `src\ee_results_ocr.c`, needs an OCR language and is skipped without one):
- a two-page form drawn with GDI: its heading, the county on a row of its own, "Ballot Measures"
  rows of measure, FOR / AGAINST and votes continued on page 2, a contest of candidate, party and
  votes, then the certification and signature (not rows) and each page's footer;
- loaded as a plain scan, and as Acrobat's Paper Capture leaves it (the image drawn through a form
  XObject under an invisible text layer with letters doubled and numbers on the wrong rows, read
  by OCR instead): both give the county totals, Total # of Voters Voted as ballots, the region,
  date and election, the "Texas SOS canvass report (PDF)" format and the load note.
`rescmp` covers `EeResults_Compare` and `EeResults_FromTally`:
- results compared with themselves all match;
- a summary with one changed total gives exactly one "differs" row, and its missing ballots cast is
  "not reported";
- a CVR-style tally (contest "(45918)" and choice "(EC1)" ids dropped, "undervote" / "overvote",
  two contests with the same name told apart by their key) matches the results;
- a per-precinct tally with one precinct changed flags that choice's total and that precinct;
- precinct masks on both sides leave no differences.
`rescmpgroup` covers choices that name the same candidate another way (Dallas L26):
- a summary.csv listing each candidate twice in one contest (the shares add to 100) loads as one
  contest, and its rows are summed against a CVR's single row;
- "For (A Favor)" pairs with "For" and "Dee Doe" with "Dee Doe NP", but a CVR "For" that fits two
  results choices pairs with neither;
- a detail.xml with a candidate twice compared with one listing it once: only the differing
  precinct (and its vote type) is flagged, from the summed counts;
- contest titles with words added at the end pair ("State Senator, District 23" and "… District 23
  State"), but not "Place 1" with "Place 10", contests whose choices differ, a title with two such
  partners, or a title whose exact partner comes later;
- contest titles with words added at the front pair, commas aside ("Place 4" and "City of White
  Settlement Place 4", "School Board, Place 6" and "Lake Worth ISD School Board Place 6", as in
  Tarrant G24's Hart CVR), but not a title with two such partners or "Place 1" with "Council Place
  10";
- two results titles that both fit the same two CVR titles (Travis G26's "City of Austin Proposition
  C - Full Purpose" / "- Limited Purpose" and the CVR's two "City of Austin Proposition C") pair by
  agreeing totals when the CVR lists them the other way, else in order, so a one-vote difference
  shows as a difference; a title with words inside it ("Lakes MUD No. 1, Board of Directors" and
  "Lakes MUD No. 1 of Example County, …") pairs by its candidates, which no other contest has, but
  two For / Against propositions with different titles do not;
- a Hart race labelled as sharing its title ("Mayor (Linda Martin …)", "Proposition A (Against …
  #1)") counts as its bare title and pairs with the results contest whose choices agree ("City of
  Euless - Mayor"), leaving the third city's Mayor unpaired;
- of two results contests with one title and the same choices (Tarrant G25's ESD No. 1
  Proposition A), each CVR race pairs with the one whose district shares the most precincts.
`resview` covers the results window's displayed-view export read back:
- a Totals file (CSV) and a By Precinct file (TSV, with vote type columns) load back;
- the two same-named contests are told apart;
- Over / Under Votes rows attach to their contest;
- each compares with the XML with no difference (precinct and vote type rows too for By Precinct).
`audit` covers ES&S Electionware audit event reports (`src\ee_audit.c`):
- a three-page Election Audit Events Report printed turned, as JasperReports prints it, reads its
  header (customer, election, election date, print time) and six events;
- a description wrapped onto a second line, Info / Warning / Verbose / Error levels, two rows in one
  second, a word broken at its hyphen ("re-" / "try" = "re-try"), and a wrapped module ("Paper
  Ballot" / "Application");
- a row whose description and module run onto the top of the next page is joined back, and so is
  a long description whose rest fills a page with no row of its own;
- 12:05 AM reads as hour 0;
- an Admin Audit Events Report reads as one;
- a results report is refused, naming the file.
`auditmerge` covers grouping and merging copies of a log (`EeAudit_GroupCopies`):
- copies given out of print order are ordered by print time; "Travis" and "Travis County" with one
  election date are one election, another date another;
- three copies merge into one list, newest first, each event once with the copies that hold it,
  including two identical events in one second (both kept) and a description wrapped at another
  word;
- a copy printed with a start date lacks an older event "outside its date range", and the last copy
  lacking an event inside its own span counts it as "missing".
`auditacct` covers the ballot accounting (`EeAudit_Accounting`):
- poll place names to vote types ("Travis County Early Vote Center", "Vote Center", "EV_..." /
  "ED_...", "Mail Central Count", a church name as Other) and L&A test decks ("Logic By Mail",
  "LA-EV Vote Center", "Logic/Acurracy-EV");
- a test deck, a full clear, four batches (one with "1,200" ballots), a "Central Count Media-5"
  clear that removes only the batch of the poll place loaded next (not EV Mail's media 5, nor a
  poll place tabulator's media 5) and records that clear on the batch, a declined full clear, a
  reload notice, sheet load errors
  (three, two sheet IDs), a batch ID loaded again (replacing the first), and an L&A test after
  counting: three sessions, the middle one the election's, 1,394 ballots by vote type.
`auditold` covers a report printed oldest first (Bexar G26): a two-page Election report loads
newest first, with the row whose description runs onto page 2 joined back. `EeAudit_LastOnPage`
finds that row as its page's last.
`auditdeck` covers L&A decks loaded under real poll place names:
- a session loaded before Election Day − 45 days is a test deck, and so is a later session loading
  the same batches in another order;
- a session with one count different is the election's;
- the summaries printed after the decks are testing, not red flags, and nothing is "loaded early".
`auditexp` covers the reloadable Events export (`EeAudit_FormatExportUtf8`, reloaded through
`EeAudit_LoadFiles`): three Election copies and one Admin copy merged, exported and reloaded with
the same merged events, copy masks, pages and checks. It also checks the quoting of a description
holding quotes, a comma and a line break, the copies lists ("1-3 of 3", "\"1,3 of 3\"",
"2-3 of 3"), a one-copy TSV export, and that a displayed-view export is refused, saying so.
`auditnote` covers notable events and the L&A timeline (`EeAudit_Notable`, `EeAudit_Timeline`):
- every category once. A results report saved the day before Election Day with ballots loaded is
  the red flag; one with only a test deck, or only a manual-entry batch of 0 ballots, is testing;
  one on Election Day is not noted. Ballots loaded 10 days early, a 0-ballot batch, an error, a
  validation error, a clock anomaly, a full clear, an election deleted, a failed restore, a restore
  and a user account are noted.
- the log's earlier life as another election ("Election Opened: March 3, 2024 ...": not checked)
  and its setup name ("G24 Setup Election": checked).
- tests: the test session, a test copy restored right after a backup of this election and opened
  (one test), and another election's test copy (left out).
- three counting periods with their tests before and after, and a 3-hour pause during which the
  election was closed.
`hartaud` covers Hart Verity "Audit Log Report" PDFs (`src\ee_audit_hart.c`): a synthetic 3-page
VerityCount report (header, wrapped times and Event Data, a row continued at the next page's top, a row
printed again in full above the next page's table heading; written again a glyph at a time with no
spaces drawn and "Component:" joined to its value, as a browser reprint is (Hays G26), it reads the
same events) zipped beside an XML signature, and a
VerityCentral report, loaded as one election: a test task and an official task (a vDrive read again
replaces its first read, 624 ballots), a vDrive written by Central with 536 ballots and read with 524, one
never read, the notable events (results exported early, ballots read early, a manual vote record, a
vDrive saved an hour before its Time read, a rejected vDrive, an error), the timeline, the export round
trip, and the test task words ("PreLAT", "PLAT", "LAT2a" yes; "Platform", "Translation" no).
`county1023` covers the October 23 layouts: a clipped polling-place letter (Gregg), row numbers on a
wrapped record's second line (Wichita) and a "Polling Pl" column whose "BBM" is a mail ballot (Hunt),
plus Hunt's October 24 date written "10.24.26" (a 2-digit year with dots).
`pdfstray` covers PDF rows that a stray piece of text knocked out of the Voter ID column: a name in two
touching pieces and a name's separate last letter (Gregg), a middle name's last letter at the left margin
(Gregg's mail list) and a "FED" precinct between the "Pct" and "VUID" titles (Brazos).
`county1026` covers the PDF layouts posted from October 23: Henderson's "Timestamp" column read as the
voting date and a "Henderson County Voter Turnout" title that is not a Voter ID title; Tom Green's mail
list with no title row (columns named from their contents, a 9-digit county number, titles printed once
on page 2 below some rows); Guadalupe's check-in report drawn one TJ per line (columns set apart by
kerns, the date a little lower, a voter with no Voter ID, a "TOTAL" line that is not a voter).
`county1028` covers Webb's mail list from October 28: a "Certificate" column (the county's mail ballot
certificate number) and no Voter ID; its voters load with a blank Voter ID and the number in a
Certificate column, and a title line on page 2 is not a voter.
`filterfile` saves filter rules with `EeFilter_SaveFile` (CSV and tab-delimited, with quoted values: a
comma, quotes, a trailing space, an empty value) and loads them with `EeFilter_LoadFile` into columns in
another order, choosing the saved Column Number between two columns with one title, skipping a missing
column and (CVR) relations other than is / is not, and refusing a file that is not a saved filter.
`xlsxns` authors a workbook whose SpreadsheetML elements all carry a namespace prefix
(`<x:row>`, as the OpenXML SDK writes them), with a BOM and a package-absolute sheet
target, and checks cells, a shared string holding a literal `<x:b>`, and a date style.
The `cvr`, `cvrmulti`, `cvrtab`, and `writein` tests also need `src\ee_cvr.c`;
`writein` authors a workbook with a worksheet-rels → drawing → anchor and checks a
blank contest cell carrying a write-in image reads back as `[write-in]`; `cvrmulti`
covers "vote for N" contests (blank-header continuation columns → derived
`<contest> (2)` titles + `col_group`, incl. self-closed empty cells) and checks
that a repeated identical title stays a *separate* race; `cvrtab` covers
`EeCvr_Tabulate` (per-contest selection counts summed across a contest's columns,
ordered by contest then count); `cvrmerge` covers the write-in merge option (image
`[write-in]`, text `Write-in`, and `No image found` collapse to one `write-in` row
when on, separate when off); `cvrmc` covers multi-card detection (`EeCvr_HasMultiCard`: a long ballot split
across two cards is flagged; a clean per-ballot CVR and a combined-party primary are
not) and card counts (`EeCvr_CardCounts`: 7 rows → 6 ballots + 1 continuation sheet by the
page-one rule, including a style whose only page-one row holds just a top-of-ballot contest; a
2-row subset → 1 ballot; a one-card CVR → one ballot per row); `cvrfilt` covers the CVR filter primitives (`EeCvr_CollectColumnValues` distinct
sorted selections, blanks excluded; `EeCvr_GetCellW` physical-row access);
`cvrcsv` covers delimited-text loading via `EeCsv_ReadSheet` (RFC-4180 quoted
header/value with embedded commas, a blank contest cell, tab-delimited `.tsv`, a
UTF-16LE BOM export, concatenating a `.csv` with a same-schema `.tsv`, and the
empty-ballot skip that drops export-artifact rows — a lone id line and a trailing
`,,,,` line);
`cvrcnt` covers the per-column value reports (`EeCvr_FindColumnByTitle` locates a key
column by header; `EeCvr_ColumnHasReportableData` is FALSE for an all-redacted column;
`EeCvr_CollectColumnCounts` returns per-value ballot-record counts plus a blank tally);
`vexport` covers voter delimited export (`EeVoterTable_FormatDelimitedUtf8` emits a
header row of column titles and honors an explicit CSV/TSV delimiter);
`cvrexp` covers CVR delimited export (`EeCvr_FormatDelimitedUtf8` header row +
RFC-4180 quoting: a comma-bearing contest name/value is quoted for CSV, not for TSV);
`cvrrt` covers export round-trip fidelity (a "vote for N" contest's continuation
columns export with blank headers so a re-import regroups the race unchanged);
`hart` covers the Hart loader (`EeCvr_LoadFromHartZips`, needs `src\hart_cvr.c`):
authors a zip of per-sheet XML files (two DEM sheets — one a continuation — and one
REP sheet) and checks one row per sheet, the frozen key columns, category ordering
(federal President sorts before state Governor despite XML order), vote-for-N
expansion, write-in/overvote/undervote mapping, multi-card via `SheetNumber >= 2`
(`EeCvr_CardCounts`: 3 rows → 2 ballots by the sheet column),
the primary per-party contest split (titles prefixed `DEM `/`REP `, so each party's
race tallies separately), `EeCvr_ReorderTallyByParty` (REP-first vs DEM-first
grouping of the tabulation output), and natural contest ordering (US Rep "District 6"
sorts before "District 33" although the XML lists 33 first). It also round-trips the loaded table through a CSV
export + reload (`EeCvr_LoadFromFiles`) and checks the Hart key columns stay frozen
(primary → 7 incl. `Party`; a general-election header with no `Party` → 6) rather than
being tabulated as contests. Races that share a title but not a contest `Id` (Tarrant G20's
five "Mayor"s) get their own columns, "Mayor (Ed Lopez …)" and "Mayor (Linda Martin …)" by
first candidate; two "Proposition A"s that both start with Against are numbered `#1` / `#2`
by Id; a title with one Id keeps its plain name;
`hartpdf` covers Hart PDF "CVR Report" loading (`EeCvr_LoadFromHartFiles`,
`EeCvr_IsHartCvrPdf`; needs `src\pdf_reader.c`): authors Hart-style PDFs (xref stream,
indirect `/Length`, WinAnsi + Type0/ToUnicode fonts, Reporting-Services clip-rectangle
cells) and checks one row per sheet with a record continued across pages, the PDF key
columns (Voting Type, Polling Place, Device Type/Serial/Data Id; precinct `101 - 001` ->
`101-001`), a wrapped title, vote-for-2, overvote/undervote/write-in, an accented name
decoded via ToUnicode, a CSV round trip, an object-index rebuild after a bogus
`startxref`, rejection of a non-Hart PDF, ZIP+PDF decoration by Cvr Id (votes from the
zip), the value-report data behind Reports → Polling Place / Device Serial / Voting
Type (`EeCvr_CollectColumnCounts` on those columns) and Hart's `Batch Number` (reportable
for a zip with batches, not for a PDF with a blank Central Batch Id), and the error when
a ZIP and PDF share no Cvr Id, and a county-redacted report (only Precinct + Cvr Id in
the header -> 2 key columns; a vote-for-3 contest printed as repeated title rows merges
into one grouped contest);
`hvspdf` covers the older Hart HVS "Votes by Precinct" CVR report (needs
`src\hart_hvs.c`): one ballot per page with no Cvr Id (a `Report Page` key column,
`<file> p.<page>`), a title drawn in two touching pieces, a precinct value drawn at its
label, two contest titles printed cut short to the same text and completed by ballot order
(Place 2, then Place 3), `PROPOSITION 1` beside `PROPOSITION 10` left alone, "No
Selection" as an undervote, write-ins (one name wrapped onto a second line), Voting Type
from the report title, and the load note;
`cvrws` covers whitespace normalization of selection values (`John   Cornyn`
-> `John Cornyn`, trimmed ends, merged tally);
`hartocr` covers scanned (image-only) Hart CVR Reports read through Windows OCR
(needs `src\ocr_win.c`, `src\hart_ocr.c` and `ole32.lib`/`runtimeobject.lib`): draws two
Hart-style pages with GDI, embeds them as Flate gray images in a PDF with no text, and
checks detection, one row per sheet (two records on page 1, the second continued on
page 2 under a repeated header), a vote-for-2 contest from repeated title rows, an
undervote, the `OCR Status` key column and the load note. It prints `hartocr skipped`
(and passes) on a machine with no OCR-capable Windows language;
`dominion` covers the Dominion loader (`EeCvr_LoadFromDominionZips`,
`EeCvr_IsDominionZip`; needs `src\dominion_cvr.c`): authors JSON-export zips with miniz
(a 5.10-style export whose `CvrExport_10.json` precedes `CvrExport_2.json` in the zip,
and a 5.2-style export without Cards) and checks row order by export number, the key
columns (Record Id from ImageMask, tabulator-batch, Polling Place, Card, Adjudicated),
the adjudicated `Modified` version winning, a disabled contest left out, vote-for-2 with
overvote/undervote, an ambiguous mark ignored, ranked-choice `(Rank N)` columns (a
duplicate ranking, an overvoted rank, two write-in lines at one rank = overvote), a
county-redacted contest and ballot type (`<Redacted>`), a `\u00C9` JSON escape,
multi-card via `Card`, the 5.2 rules (lower rankings and overvoted marks flagged
`IsVote=false`), Hart-zip rejection by detection, a multi-zip layout mismatch, and a CSV
round trip that keeps the Dominion key columns frozen;
`rcv` covers ranked-choice tabulation (`EeCvr_FindRcvContests`, `EeCvr_TabulateRcv`):
rounds and transfers, ties for last broken by name and by an earlier round (flagged), a
skipped first ranking, an overvoted ranking stopping a ballot, an unresolved write-in
excluded (blank), exhausted ballots, the majority round, finishing order, and a filtered
subset;
`roster` covers the voter roster loader (`EeRoster_LoadFiles`, needs `src\voter_roster.c`):
authors a Travis-style ZIP of workbooks in memory with title rows and several header
layouts, an `_Updated` correction replacing its original, a primary workbook whose
Republican sheet lacks its header row (recovered from the Democrat sheet), pasted
Voter IDs, "No ballots received." and footer totals rows, blank and 9-digit Voter IDs,
an unlabeled notes column, a combined `LAST,FIRST MIDDLE` name, a Limited Ballot form,
a misnamed Early Vote copy of the Election Day roster (skipped), and a PDF (listed, not
read); checks rows, methods, dates, party, extras and the load-summary counts; then
exports TSV, reloads it, and requires every cell to match;
`rosterrev` covers Travis's G26 corrections: `_UPDATED` replaced by `_UPDATED_2` and
`(UPDATE)` each replace the files before them, so no Voter ID is listed twice;
`rtotals` covers `EeRoster_ComputeTotals` (Voting Totals): a builder-made roster with a
Voter ID repeated later and earlier (each counted once, on the earliest record), a blank
Voter ID (counted), a record with no date, an unrecognized Voting Method, two parties, and
a table without a Party column;
`rcmp` covers voter roster compares (`EeVoterTable_CompareByVoterIdEx`): roster↔roster
(Voting Method / Date Voted changes, repeated Voter IDs in a different order paired with
their closest record, blank Voter IDs matched, "0101" == "101", an only-in-B voter,
`CollectDifferencesEx`), roster↔list with the first + last name rule (middle names
ignored, no address), a Travis-style list with one full-name column and "P nnn"
precincts, one-to-one pairing (a voter repeated in one list leaves a "Voter ID
repeated" row and equal identical counts; the 8-bit API reports it as only-here), and
the voter-list defaults for contrast;
`tarrant` covers Tarrant County rosters: tab-delimited files inside two ZIPs (the newer
layout with NPA party + `_Dem` file name, a 6-digit precinct split into precinct +
subcode, a repeated `City` title, a `--Redacted--` protected voter and an ISO mail
Return Date; the older layout with P24's damaged header and an anonymous protected row;
the full roster's Vote_Type F / L / Y) and a TSV round trip;
`harris` covers Harris County rosters: CSVs inside two ZIPs (daily mail / early voting
files with ActivityDate as the voting day and N~P = no party, a two-digit-year file date,
a blank-VUID mail row, the Election Day roster's VoteType; the voter history's Harris
vote-type codes E / P / M / A / Z / 1, PRECINCT preferred over OLDPRECINCT and
NEWPRECINCT used when PRECINCT is missing; the official roster's "In Person" / "Mail"
with no voting date and an export timestamp in its name; a disclaimer and a
polling-place list skipped as reference files) and a TSV round trip;
`dallas` covers Dallas County rosters: the mail returns report (a TOTAL RECORDS line,
State Voter ID chosen over County Voter ID, unformatted Excel date serials, a blank
VUID), the Election-Day Website Roster (NP party), the 2026 layout (State ID, Date, one
FIRST MIDDLE LAST name, ED in the file name) and a precinct early-voting roster
(StateIDNumber, "LAST - FIRST" names, the P=InPerson M=Mail column, DD-MON-YY dates, a
shifted row, a two-space file name) and a TSV round trip;
`pdfroster` covers PDF rosters (`read_pdf_table`; needs `src\pdf_reader.c`): a
two-page Bexar-style mail list (cells centered under their headers via the font's
/Widths, a title line, no header on page 2, a "Page 2 of 2" footer, a suffix column, a
blank middle name), a Bell-style roster (a short name left-aligned under a centered NAME,
nearer the Voter ID title) and a PDF with no roster table (listed as not readable);
`pdfpieces` covers column titles drawn in two pieces, one inside its cell's clip and one
outside ("V" + "UID", "PC" + "T": Guadalupe), a row drawn after a one-glyph font was
selected between q and Q (the reader restores the font on Q: Gregg), and a file-name year
after the file's write time ("10272028": Date Voted in the year written, noted; not when the
file was written later);
`limitedpdf` covers Limited Ballot poll lists (SOS form 5-38) printed to PDF (needs
`src\pdf_reader.c`): names as separate merge-field runs (a two-word first name, a two-word
surname, an empty middle name with "BABIN Jr", a surname drawn in two pieces) or one run
("THOMPSON, JR"), a symbol-glyph row number, an assisting person, an unused numbered line,
a second page, the election date drawn in pieces, and a form inside a ZIP whose file-name
year is wrong (Date Voted blank, noted), plus a TSV round trip;
`counties` covers the other county rosters as loose CSVs: Hidalgo (CERT / CHECK-IN with
"EV-" / "ED-" SITE values as the method, an ABBM list with RETURNDATE "11-FEB-20" and
STATE_VOTER_ID, a VoterName list whose file name spells out the election date), Bexar
(files named only by election and date: the Texas election calendar makes 10-21-2024
early voting and 11-05-2024 Election Day), Brazoria (an "IN PERSON" file with a mail
list's Ballot Received Date title; a 2026 bilingual roster with title rows, a translation
row and the VUID / name columns swapped), Montgomery (one row per jurisdiction, merged
with Election_Name joined; "BBM Recvd" dates; CountyElectionPrecinct), Galveston's
"LAST  FIRST MIDDLE" names vs a Dallas sheet's "SANDRA  GLEDHILL", Williamson's
Voting Method "AV" (mail) on a 10/13 ballot (outside the 17-day early-voting window) and a
blank method cell in an all-"AV" column, Collin's mail list with a ballot not received yet
("-": skipped, noted), its check-in sheet (CertificateNumber = VUID, VoteDate) and its
combined early + Election Day list (VotedPhase gives the method; VoteType "Provisional"
still wins), and Fort Bend's 2024 mail list named "EV-BBM-10-21" (BBM wins over EV);
`sosroster` covers the Texas Secretary of State's turnout rosters: a loose statewide early
voting CSV (`COUNTY`, `ID_VOTER`, MAIL-IN / IN-PERSON, a "Jr" suffix, no Date Voted) and
Election Day ZIPs whose roster is `STATEWIDE_VOTER_INFO.csv` for both parties (named after
the ZIP, so the party comes from it), a polling-place file beside it (reference, not read),
the same ZIP saved under two download dates (loaded once), a voter on both parties'
rosters, and Election Day dates from the election name (primary 03/03/2026, primary runoff
05/26/2026, 2024 general 11/05/2024; mail rows and a special election blank);
`dupvote` covers `EeVoterTable_MarkDuplicateVotersVoting` (Show Duplicate Voters Voting):
two voters with the same name and DOB who both voted, a group where only one voted, one
Voter ID on two rows (not two people), the same DOB written two ways, and a list without
birth dates.)

### macOS and Linux

The engine and these console tests also build on macOS and Linux with CMake (the Win32 UI
does not yet). From `ElectionExplorer/`, in WSL Ubuntu or on a Mac:

```sh
cmake --preset linux-x64-debug          # mac-universal-debug on a Mac
cmake --build --preset linux-x64-debug
ctest --preset linux-x64-debug          # runs smoke_load from this folder, and metainfo_version
```

`metainfo_version` (`test/check_metainfo.cmake`) checks that the newest release in
`res/linux/com.wheelgrouptech.ElectionExplorer.metainfo.xml` is the app's version, which CMake
reads from `res/ElectionExplorer.rc` (the Windows Store app's): a version bump needs a release
entry there too ([packaging-design.md](../docs/packaging-design.md)).

Binaries land in `Applications/Build/linux-x64-debug/ElectionExplorer/` (`smoke_load`,
`data_check`). Every test must pass and print what it prints on Windows, with these exceptions:
- **macOS:** scans are read through Apple Vision. `hartocr`, `resglyph` and `ressos` draw their
  test pages with CoreGraphics and CoreText (`test/tdraw_apple.c`) and run.
- **Linux:** scans are read through Tesseract when it is installed (Ubuntu: `sudo apt install
  libtesseract-dev libleptonica-dev tesseract-ocr-eng pkg-config`; CMake then says
  "OCR: Tesseract"). The three OCR tests draw their test pages from a TrueType font file
  (Liberation Sans, else DejaVu Sans; `test/tdraw_ttf.c`) and run. Without Tesseract or a font
  they say so and are skipped.
- **Batch runs:** for `data_check` runs on Linux with several processes at once, set
  `OMP_THREAD_LIMIT=1`. Tesseract's threads otherwise slow them many times over.

CI (`.github/workflows/election-explorer.yml`, at the repo root) runs the same build and `ctest`
on Ubuntu 24.04 (with Tesseract) and on an Apple Silicon Mac for every push that changes
`Applications/ElectionExplorer/`.

The window prototype (`ee_app`: `Election Explorer.app` on macOS, `election-explorer` on Linux
with GTK 4) has `--selftest <file>`, which loads and sorts a voter list without a window and
prints what the window would show; CI runs it on `test/sample_voters.csv`, and on
`test/sample_duplicates.csv`, where it checks the two duplicates counts. `--snapshot <png>
<file>` writes the loaded window as a PNG and quits. Before the file it also takes `--sort
<column>[:desc]` (as a heading click), `--include` / `--exclude <column>=<value>` (as the
right-click menu; repeatable), `--duplicates ids|voters` (as the Filter menu), `--export <file>`
(the shown rows, as Export Voter List... without the dialogs) and `--filter-window` (the PNG is
then of the Filter window).
`--report precinct|address` opens that report and the PNG is of its window; with it, `--sort
0|1[:desc]` clicks the report's heading and `--export <file>` exports the report.
`--zoom <percent>` and `--names given|surname` set those options once the list is loaded (as
the Options window's OK, but not saved), and `--options-window` makes the PNG of the Options
window (the Settings sheet on the Mac). The options are read from the settings file
(`~/.config/WheelGroupTech/ElectionExplorer.ini` on Linux): point `XDG_CONFIG_HOME` (Linux) or
`HOME` (the Mac) at an empty folder for repeatable snapshots.
`--load-filter <file>` does what the Filter window's Load Filter... does and `--export-filter
<file>` its Export Filter... (without the file dialogs; either opens the Filter window, and the
PNG is of it). A name without .csv or .tsv gets ".filter.csv", as on Windows.

To try the window by hand, use a Linux desktop or a VM (an Ubuntu 24.04 VM in VMware with the
repository on a shared folder works). Under WSLg the window runs, but its menus open behind it
from the second time on.

The platform layer and its rules are in [`docs/cross-platform-design.md`](../docs/cross-platform-design.md).

`help_sync.py` keeps the macOS and Linux Help topics the same as Windows': it copies the topics of
`src/main.c` into the generated `src/ui/ee_ui_help_text.h`. Run `python3 -I test/help_sync.py`
after changing a Help topic in `main.c`; CI runs it with `--check`, which fails when the header is
not what `main.c` gives.

## Data backup check (on demand)

`backup_data.py` backs up the election records Election Explorer reads (voter rosters, CVRs,
election results, audit logs) from the repository's data folders to
`%USERPROFILE%\OneDrive\Documents\Elections\ElectionExplorerData` (same
`<Category>\<ST_County>\` layout). It never copies voter lists (some hold dates of birth); the
backup's own voter lists are only load-checked.

1. Build the loader harness `data_check.c` (Election Explorer's own loaders, console output as
   JSON; it prints counts, never voter names):

   ```bat
   pwsh -File test\build_data_check.ps1
   ```

   The exe goes to `Applications\Build\win-x64-release\ElectionExplorer\data_check\`.
2. Dry run (checks, plan and report; copies nothing):

   ```bat
   python -I test\backup_data.py
   ```

3. Review the report, then copy: `python -I test\backup_data.py --copy`.

Every file in both trees is hashed and loaded (results cached in `Applications\Build\backup_data\`
by content hash and a hash of the loader sources, so a rerun loads only new or changed files).
A source file is copied only when it loads with data and is not already in the backup; a backup
file of the same name with other content is a conflict left for the user, except state files
matching `replace_patterns` in `backup_data.json` (the user's decisions: converted CVR copies are
skipped, re-downloaded SOS EarlyVoting CSVs replace older copies, folders starting with `_` are
left out). Hart precinct-by-precinct reports that the results loader reads as totals (most contest
titles repeated) are reported as *misread* and not copied.

The cross-check groups files by county and election code (`G24_…`) and compares each results
file's contest totals with the CVR tabulation (`data_check compare`), and the audit log's official
ballots with the results' ballots. The report (`Applications\Build\backup_data\reports\<time>\
report.md`, with `plan.json`, `backup_checks.json`, `crosscheck.json`) lists conflicts, files that
do not load, misread files and each election's findings.
