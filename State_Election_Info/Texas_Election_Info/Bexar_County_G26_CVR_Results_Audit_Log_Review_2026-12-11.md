# Bexar County November 2026 General Election: CVR, Official Results and Audit Logs Compared

**Election:** November 3, 2026 General Election (G26)\
**County:** Bexar County, Texas (ES&S Electionware)\
**Date:** December 11, 2026

**Data:**

- **Cast vote records:** `Election_CVRs/TX_Bexar_County/CVR_Nov_2026_-_0.xlsx` … `_6.xlsx`, written 12/3/2026 3:40 PM. The 7 files hold 696,972 rows and 192 columns.
- **Official results (canvass):**
  - `G26 Election Summary Final.pdf`, 37 pages, run 11/13/2026 8:31 AM;
  - `G26 Election Precinct Final.pdf`, 11,228 pages, run 11/13/2026 9:49 AM.
- **Clarity downloads:** `G26_summary.zip`, `G26_detailtxt.zip`, `G26_detailxml.zip`, `G26_detailxlsx.zip`. These are stamped 11/16/2026 10:32 AM.
- **Audit logs:**
  - `Nov2026_FinalElectionAudit.pdf`: Election Audit Events Report, 2,838 pages, printed 12/7/2026 10:42 AM;
  - `Nov2026_FinalAdminAudit.pdf`: Admin Audit Events Report, 20 pages, printed 12/7/2026 10:44 AM.

This review compares counts and event records only. No voter identity is in these files, and none is reported here.

## 1. Summary

- **The CVR holds exactly the official ballots cast: 671,848.**
  - The count uses Election Explorer's first-card rule. Mail ballots are two cards, and each card is its own row.
  - All 183 contests are in both the CVR and the results.
  - Every difference between the two sits in about 1,513 early-voting ballots of six CVR precinct codes (section 3). Outside those ballots, the CVR and the official results agree vote for vote.
- **The six-code ballots are counted differently in the CVR and the results.**
  - **The ballots:** the CVR files them under precincts 1131, 1090, 4180, 1106, 2109 and 3200. They have votes in statewide contests, the 15th Court of Appeals, and one congressional and one state senate district.
  - **The CVR:** every county contest on these ballots is marked `undervote`.
  - **The official results:** these precinct codes have 0 ballots. The same number of ballots appears instead in precincts 1023, 1152, 4072, 1033, 2102 and 2165, each with the same congressional and state senate districts. The county contests on these ballots are not counted at all, not even as undervotes.
  - **The likely reason:** the pattern fits limited ballots (TEC chapter 112), but the files do not say so.
  - **The size:** the CVR shows about 1,514 more undervotes in every countywide contest than the results do. It also shows 1 to 31 votes per contest that the results do not count. The largest are 31 for Diego Bernal (State Rep 123) and 27 for Philip Cortez (State Rep 117).
- **The Election audit log covers 664,135 of the 671,848 ballots.** That is everything loaded through 11/4/2026 3:26 AM.
  - **It does not cover the canvass.** The 7,713 ballots added later are not in it: 1,328 early voting, 5,970 mail and 415 Election Day.
  - **Where the logs end:** the Election log's last event is an election backup on 11/9/2026 2:48 PM. The Admin log ends 11/9 4:14 PM.
  - **What is missing:** the logs do not show loading the canvass ballots or producing the 11/13 official reports. Both reports are titled "General Election Final".
  - **The CVR has those ballots:** they are its last 13,085 rows, CVR IDs 683,888 to 696,974. The CVR order otherwise follows the log batch by batch (section 4.3).
- **No live results were output early.**
  - **The early count:** early-voting media were loaded on Saturday 10/31 from 11:42 AM to 1:56 PM, with 23 central-count early batches at 4:44 PM.
  - **Before the polls closed:** nothing was printed, saved or exported from then until 9:30 PM on 11/3.
  - **Earlier outputs:** every one was made with only a test deck loaded, or with no ballots at all (section 5.2).
- **The Clarity downloads are not the final results, though they are stamped three days after the canvass.**
  - **Missing ballots:** they lack the 595 federal-only ballots (561 mail, 34 early voting) in reporting units 5020, 5021, 5023, 5035 and 6005. So they hold 671,253 ballots, not 671,848, and the federal contests are short.
  - **Everything else:** every other contest equals the official PDFs.
  - **The "final" zips are byte-for-byte the same files** as the `G26_Unofficial_*` zips downloaded 11/17.
- **Three different registered-voter totals:**
  - official PDFs: 1,317,242;
  - Clarity's stated total: 1,345,133;
  - the sum of Clarity's precincts: 1,325,633.

**Questions for the county:**

1. **The six precinct codes:** are the 1,513 early-voting ballots under CVR precincts 1131, 1090, 4180, 1106, 2109 and 3200 limited ballots?
   - **Precincts:** why does the CVR give them different precincts than the official results (1023, 1152, 4072, 1033, 2102, 2165)?
   - **County contests:** why does it mark their county contests as undervotes?
   - **Uncounted votes:** why are the few votes the CVR shows in those contests not in the results? For example, 31 in State Rep 123 and 27 in State Rep 117.
   - **State Rep 116 vs 125:** for the 190 ballots under 3200, the results count the State Representative race as District 125, while the CVR has District 116.
2. **The canvass:** where are the audit events for the canvass?
   - **What is missing:** that is the loading of the 7,713 ballots after 11/4, and the official reports of 11/13.
   - **The canvass database:** was it a database restored from `General Election_8.ezip` (11/9), or another workstation? If so, please provide that database's Election and Admin logs.
3. **Reused batch names:** nine central-count batch names in the CVR were reused at the canvass. For example, `B0001-Early Vote - 1` holds the 9 ballots logged on 10/31 and 243 more rows added later. Please confirm these are separate scans.
4. **Missing CVR records:** CVR records 684,066 and 684,067 are not in the export. Were they deleted or rejected?
5. **Post-count tests:** the Admin log shows one post-count test copy, "L&A Post 3 Nov 2026", restored 11/4 3:44 AM. It shows none after the 10/31 early count or after the canvass. Were those tests run in another database?

## 2. The files

### 2.1 Cast vote records

| | |
|---|---|
| Files | 7 (6 × 99,999 rows + 96,978) |
| Rows | 696,972 |
| CVR IDs | 1–696,974 (684,066 and 684,067 missing) |
| Columns | Cast Vote Record, Batch, Ballot Status, Precinct, Ballot Style, then 187 contest columns (4 unnamed: extra seats of a multi-seat contest) |
| Ballot Status | "Not Reviewed" in every row |
| Batches | 940 |
| Precinct codes | 752 (each written "precinct BS style", the same as the Ballot Style) |
| Ballots (first cards) | **671,848 = official ballots cast** |

- **Card rows:** polling-place ballots (early voting and Election Day) are one row each. Central-count mail ballots are two rows, one per card.
- **Write-ins:** write-in marks are snippet images anchored on the cell, as in Travis's export. Election Explorer reads them as `[write-in]`.
- **Batch names:**
  - a polling-place batch is `<Early Vote | Vote Center> - <media>`;
  - a central-count batch is `<A–E><nnnn>-<Absentee | Early Vote | Vote Center> - 1`.

### 2.2 Official results

| Report | Run | Ballots | Early Vote | Absentee | Election Day | Registered |
|---|---|---:|---:|---:|---:|---:|
| Summary (PDF) | 11/13 8:31 AM | 671,848 | 505,565 | 27,052 | 139,231 | 1,317,242 |
| Precinct (PDF, 830 units) | 11/13 9:49 AM | 671,848 | 505,565 | 27,052 | 139,231 | 1,317,242 |
| Clarity (zips, 806 precincts) | stamped 11/16 10:32 AM | 671,253 | 505,531 | 26,491 | 139,231 | 1,345,133 (precincts add to 1,325,633) |

- **Ballots Cast - Blank:** 884 (39 early voting, 836 mail, 9 Election Day).
- **The two PDFs agree** on every contest.
  - **Checked independently:** summing the precinct report's own text gives the summary's undervotes for both Courts of Appeals chief justice races (30,831 and 31,287).
  - **Election Explorer misread two of them:** it read 28,756 and 31,255 there. This is now fixed (section 6).
- **The precinct report's extra units:** it has 24 units beyond the "nnnn BS nn" precinct-styles, numbered 5020–5035 and 6001–6020.
  - **5020, 5021, 5023, 5035:** 561 mail ballots carrying only U.S. Senator and a U.S. Representative.
  - **6005:** 34 early-voting ballots of the same kind.
  - **The other 6xxx units:** 0 ballots.
- **The Clarity files:** they equal the PDFs in every contest except U.S. Senator and the four U.S. Representative races. There they are short by exactly those 595 federal-only ballots.

## 3. CVR compared with the official results

Election Explorer's compare (CVR tabulation against each results file) gives:

| Results file | Choices equal | Differ |
|---|---:|---:|
| Summary PDF | 532 | 95 |
| Precinct PDF | 531 | 96 (one extra came from Election Explorer's misreading, now fixed; section 6) |

**Every difference is in the early-voting column, and in six pairs of precincts.** Their ballots add up to the same number on both sides, but carry different precinct numbers:

| CVR precinct code | CVR ballots | Official results precinct | Extra ballots there (results − CVR) |
|---|---:|---|---:|
| 1131 BS 42 | 316 | 1023 | 317 |
| 1090 BS 38 | 303 | 1152 | 305 |
| 4180 BS 200 | 254 | 4072 | 258 |
| 1106 BS 19 | 242 | 1033 | 243 |
| 2109 BS 52 | 208 | 2102 | 209 |
| 3200 BS 106 | 190 | 2165 | 191 |

The right column counts CVR rows with U.S. Senator, so it can be a few ballots off.

- **The precinct report:** it lists 1131, 1090, 1106, 2109 and 3200 with 0 registered and 0 ballots. 4180 has 4 registered and 1 Election Day ballot.
- **The CVR's six precinct codes:** almost all their rows are in three batches: `Early Vote - 2` (media 2, 7,876 ballots), `Early Vote - 75` (504) and the central batch `B0019-Early Vote - 1`.
- **What the ballots hold:** each has 15–21 marked contests. They are the statewide offices, the 15th Court of Appeals, and the congressional and state senate districts the paired results precinct also has. Every county office is `undervote`, and so are most local races.

**What follows from this:**

- **County contests:** the CVR has about 1,514 more undervotes than the results in each countywide contest (County Judge, the District and County Court judges, Criminal District Attorney and others).
  - **Same ballot total:** the County Judge race totals 671,253 ballots in the CVR. That is every ballot but the 595 federal-only ones. The results total 669,737.
  - **Mail and Election Day:** the results' County Judge mail and Election Day columns cover every ballot except the federal-only ones.
  - **Early voting:** the early-voting column is 1,516 short.
- **Votes the results do not count:** the CVR shows votes in these contests on those ballots, and the results do not include them:

| Contest | Votes in the CVR, not in the results | Extra undervotes in the CVR |
|---|---|---:|
| State Rep 123 | Diego Bernal 31 | 178 |
| State Rep 117 | Philip Cortez 27 | 215 |
| State Rep 116 | Trey Martinez Fischer 7, Rhett Rosenquest Smith 2 | 181 |
| State Rep 118 | Kristian Carranza 3, Jorge Borrego 1 | 250 |
| State Rep 124 | Josey Garcia 3 | 618 |
| Each countywide office | 1–4 (e.g. County Judge: Nirenberg 2, Von Dohlen 1) | ≈1,514 |

- **State Rep 116 and 125:** for the 190 ballots of 3200 BS 106, the official results count the State Representative race under District 125. Results precinct 2165 is in District 125. This puts 9 votes and 181 undervotes in District 125. The CVR has them in District 116.
- **Statewide differences:** U.S. Senator, Lt. Governor, GLO, Railroad Commissioner and CCA Place 3 differ by 1–4 votes. All of these differences are in results precincts 1023, 1152, 4072 and 2102, so they are on these same ballots.

**None of these differences changes an outcome.**

## 4. The Election audit log

### 4.1 Coverage

| Log | Printed | Pages | Events | Earliest | Newest |
|---|---|---:|---:|---|---|
| Election ("General Election Final") | 12/7/2026 10:42 AM | 2,838 | 58,661 | 8/20/2026 3:39 PM | 11/9/2026 2:48 PM |
| Admin | 12/7/2026 10:44 AM | 20 | 409 | 8/13/2026 | 11/9/2026 4:14 PM |

- **Print order:** these logs are printed oldest event first. Travis and Dallas print newest first (section 6).
- **The election database:** it was created 8/20 as "November 2026 General Election Official" and renamed "General Election" by 9/1.
- **No page lost a row.**
- **The last activity:** after the Election Night count, the Election log shows the following, and nothing more:
  - **11/4 12:49 PM:** an audit report run;
  - **11/6:** a Precinct Summary;
  - **11/9:** text exports and Precinct Summaries, then the 11/9 2:48 PM backup (`General Election_8.ezip`, finished 3:14 PM per the Admin log).

### 4.2 Ballot loads (the election session)

Results were last cleared on 10/31 at 11:02:40 AM, after the pre-count test. From then to the end of the log, 820 batches were committed:

| Batches | Loaded | Batches | Ballots |
|---|---|---:|---:|
| Early voting, polling-place media | 10/31 11:42 AM – 1:56 PM | 75 | 502,420 |
| Early voting, central count (B0001–B0023) | 10/31 4:44 PM | 23 | 1,817 |
| Mail, central count (A, B, C, D, E series) | 11/3 8:36 PM – 11/4 12:xx AM | 420 | 21,082 |
| Election Day, polling-place media | 11/3 11 PM – 11/4 3:2x AM | 301 | 138,638 |
| Election Day, central count (B0001) | 11/4 3:25 AM | 1 | 178 |
| **Total** | | **820** | **664,135** |
| **Official ballots cast** | | | **671,848** |
| **Not in the log** | | | **7,713** |

- **By vote type, the log is short:** 1,328 early voting (505,565 − 504,237), 5,970 mail (27,052 − 21,082) and 415 Election Day (139,231 − 138,816). These are the late mail, the provisional and the federal-only ballots added at the canvass.
- **One mail batch had 0 ballots** (11/4).
- **No batch name was committed twice.** No media clear and no machine-deleted batch was logged.
- **Media loaded twice were refused:** eight media were offered again and refused as "previously loaded", which is correct.

### 4.3 The log and the CVR batch by batch

- **All 820 logged batches are in the CVR,** and the CVR's IDs follow the load order:
  - polling-place early voting: CVR 1–502,420 (= the 502,420 logged);
  - early-voting central count: 502,421–504,243;
  - mail: 504,244–545,247;
  - Election Day: 545,248–683,887 (polling-place rows = the 138,638 logged).
- **Batch-by-batch counts:**
  - 782 logged batches match the CVR exactly;
  - 29 two-card mail batches differ by 1–8 in my count, which uses the U.S. Senator column (Election Explorer's first-card rule gives the exact total);
  - 9 central batch names (`B0001`–`B0008 Early Vote`, `B0001 Vote Center`) hold extra rows from the canvass.
- **The canvass rows:** CVR IDs 683,888–696,974 (13,085 rows) are the canvass loads.
  - **Early voting:** 1,328 central-count first cards, which is the early-voting shortfall exactly.
  - **Election Day:** central-count rows under `B0001`–`B0003 Vote Center`.
  - **Mail:** about 5,950 ballots in 118 new batches (A0056+, and so on).
  - **Not in the log:** none of these batches appears in the log.

## 5. Timeline and notable events

### 5.1 Logic and accuracy testing

| When | What the logs show |
|---|---|
| 9/12 | 312-ballot early-voting deck loaded, reports saved, results cleared |
| 9/15 | 2,636-ballot deck: Early Vote 268, Vote Center 268, central count 21 × 50 + 1,050; summary printed; backup `General Election_LogicAccuracy1.ezip` |
| 9/16 | Same 2,636-ballot deck; text export saved; cleared |
| 9/29 | Test copy "Nov2026 L&A1" restored (Admin log) |
| 10/31 10:55–11:03 AM | Pre-count test: the 2,636-ballot deck loaded, summary printed 10:58, results cleared 11:02:40, zero report printed 11:03 |
| 11/4 3:36–3:44 AM | Backup `General Election_7.ezip`, then test copy "L&A Post 3 Nov 2026" restored (the first restore attempt failed on the decryption code) |

The logs show no post-count test copy after the 10/31 early count or after the canvass. They are listed here only to describe the logs, not to judge compliance.

### 5.2 Results output before Election Day

**Election Explorer flagged 13 outputs** before the 2026-12-11 fix (section 6). Every one was made with only a test deck loaded: 9/12 (7 saves), 9/15 (3 prints), 9/16 (2) and 10/31 10:58 AM. None is a live-results output.

**After the early count:**

- **10/31:** the 11:03 and 11:17 AM prints came after the clear, with 0 ballots loaded.
- **The quiet period:** after the first early-voting media was committed at 11:42 AM, nothing was printed, saved or exported until 9:30 PM on 11/3.
- **10/26–10/29:** the Precinct Summaries and text exports were made with 0 ballots loaded, between clears.

### 5.3 Election Night

- **8:30 PM:** audit report run ("NOV 2026 Audit 1").
- **Mail loads:** began at 8:36 PM.
- **Summaries:** printed at 9:31 PM, 11:53 PM, 12:28 AM, 1:05 AM and 3:27 AM, each with a `Precinct_Text_Groups.txt` export.
- **Backup:** at 3:29 AM.

### 5.4 Errors

The Election log has 3,355 Error events. 3,318 of them are from ballot definition, 8/20–9/10 (2,795 on 9/1 alone): missing Spanish translations, card-abbreviation lengths and precinct import fields. The other 37 came from 10/29 to 11/4. Those during counting were:

- **10/31 11:33 AM – 1:34 PM:** nine "Election is not closed or missing Poll Place collection file" load refusals. The media involved were later loaded.
- **11/3 8:40 PM:** one medium had no valid results file ("missing readme file").
- **11/4 1:46 AM:** "An error occurred while loading Ballot Sheet ID 502,701".
- **11/4 2:04 AM:** one more "not closed" refusal.

## 6. Election Explorer findings

All three reader problems below were fixed in Election Explorer on 2026-12-11. See the CHANGELOG entry "Bexar G26: an audit log printed oldest first, unnamed L&A decks, a cut-off precinct-report row".

- **Wrong event order (fixed).** Election Explorer's ES&S audit reader assumed every report is printed newest first, but Bexar's is printed oldest first.
  - **The symptom:** the replay found 312 official ballots and 894 "clock anomalies", and gave 8/20 as the newest event.
  - **The fix:** a copy printed oldest first is now reversed when it is loaded. The replay then gives 664,135 ballots in 820 batches, the same as the independent replay in section 4.2, with no clock anomalies.
- **False early-results flags (fixed).** The 13 red-flag "Results output before Election Day" events came from Bexar's test decks. Those decks use real poll-place batch names (`Early Vote - 1`, `C0020-Absentee - 1`), not the "Logic" or "LA" names Election Explorer treated as tests.
  - **The new rule:** a test deck is any session loaded before Election Day minus 45 days, when the first mail ballots go out, or any later session that loads the same batches.
  - **The result:** all 27 summaries printed before Election Day now read as testing. There are no red flags and no "ballots loaded early" notes.
- **Precinct report misread in two places (fixed).** Election Explorer's ES&S precinct-report reader read two undervote totals short:
  - Chief Justice, 4th Court of Appeals: 28,756 instead of 30,831;
  - Chief Justice, 15th Court of Appeals: 31,255 instead of 31,287.
  - **The cause:** in 54 precincts the contest's Undervotes row is the last row on the page, printed 54.3 pt from the bottom. The reader treated everything below 55 pt as the page footer and dropped it.
  - **The fix:** the footer line is now at 48 pt. Footers in all 623 ES&S results PDFs on file sit at 44.1 pt or lower. Both totals now read as printed, and no other PDF's reading changed.
- **Everything else loads.** All seven CVR files, both PDFs and all four Clarity zips load with no errors.

## 7. Method

- **The CVR:** loaded with Election Explorer's `data_check` (`cvr`, `compare`). Every cell was also streamed with a Python reader, to tally by batch, precinct and vote type.
- **The results:** the PDFs and zips were loaded with `data_check results`. The precinct-level checks used Clarity `detail.xml`, which equals the official PDFs outside the federal contests. They also used PyMuPDF text from the precinct PDF.
- **The audit logs:** loaded with `data_check audit`, and also parsed independently from PyMuPDF text to replay batch commits between "Results successfully cleared" events. The two agree after the event-order fix.
