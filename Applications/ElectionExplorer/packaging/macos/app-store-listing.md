# Mac App Store listing (draft)

The App Store Connect fields for Election Explorer, from the Microsoft Store listing
(`STORE-LISTING.txt`), cut to Apple's limits and made true for the Mac. The limits are App Store
Connect's, in parentheses; the text is within them (2026-12-28: subtitle 30, promotional text 166,
keywords 98, description 3,616 characters).

The text to paste names no other platform: App Review has refused listings that do (guideline
2.3.10).

## App information

| Field | Value |
|---|---|
| Name (30) | Election Explorer |
| Subtitle (30) | View and compare election data |
| Bundle ID | com.wheelgrouptech.ElectionExplorer |
| Primary category | Productivity |
| Secondary category | Utilities (optional) |
| Content rights | Does not contain, show, or access third-party content |
| Age rating | 4+ (no to every question) |
| Privacy Policy URL | https://wheelgrouptech.github.io/ElectionInfo/Applications/ElectionExplorer/PRIVACY |
| Support URL | https://wheelgrouptech.github.io/ElectionInfo/Applications/ElectionExplorer/SUPPORT |
| Marketing URL (optional) | Leave blank |
| Copyright | 2024–2026 WheelGroupTech |
| App Privacy | Data Not Collected |
| Encryption | None (`ITSAppUsesNonExemptEncryption` is false in the Info.plist) |
| Price | Free (as on the Microsoft Store) |

## Promotional text (170)

```
Open the voter lists, voter rosters, cast vote records, official results, and audit logs counties publish, and browse, filter, tabulate, and compare them on your Mac.
```

## Keywords (100, comma-separated)

```
election,voter,roster,ballot,CVR,results,audit,canvass,precinct,tabulate,county,ES&S,Hart,Dominion
```

## Description (4000)

```
Election Explorer is a fast, private tool for the election data counties publish: voter-registration lists, voter rosters (who has voted), cast vote records (CVRs), official election results, and voting system audit logs. Open files with millions of voters or hundreds of thousands of ballots, and browse, filter, tabulate, and compare them in seconds, on your own Mac.

Everything happens locally. There are no accounts, no ads, and no telemetry, and your files are never uploaded.

VOTER LISTS
Open the large CSV, TSV, and Excel files counties publish, even with millions of voters and hundreds of columns, in a grid that keeps Voter ID, Precinct, Name, and Address in view. Columns are recognized by name and addresses are normalized, so lists from different counties line up. Sort by any column, narrow the list with rule-based filters, and save a filter to use again. Find duplicate Voter IDs, or duplicate voters who share a name and date of birth, and count voters per precinct or per address.

COMPARE TWO LISTS
Compare two versions of a list by Voter ID to see who was added, removed, or changed, with name and address edits graded as minor or major and precinct changes flagged, and review every changed field side by side.

VOTER ROSTERS
Load the rosters of who has voted published by 35 Texas counties and the Texas Secretary of State: ZIP, Excel, CSV, and TSV files, and rosters printed to PDF. The load summary lists the clerical errors found and handled. The Voting Totals report counts voters per day and voting method, and a roster can be compared with a later roster or with the voter list.

CAST VOTE RECORDS
Load the cast vote records of ES&S, Hart InterCivic, and Dominion (now Liberty Vote) voting systems, including multi-gigabyte archives and scanned Hart PDF reports, read with the text recognition built into macOS. Combine early voting, Election Day, and mail ballots into one view, filter on any value, and tabulate every contest with write-ins, overvotes, and undervotes. Ranked-choice contests run round by round. Reports count ballots by batch, precinct, ballot style, polling place, voting device, and voting type.

OFFICIAL RESULTS
Load the results counties publish: Clarity Elections files, Dominion reports, and ES&S and Hart results reports, including scanned reports. Several files from one election are checked against each other. See each contest's totals or every precinct's, by vote type, with a Turnout report, and compare the results with an earlier snapshot or with the tabulation of the cast vote records, precinct by precinct.

AUDIT LOGS
Load the audit logs of ES&S Electionware and Hart Verity printed to PDF. Every printed copy is merged, so each event appears once and events missing from the final copy stand out. Replay the ballot batches, check the copies against each other, lay out the logic and accuracy tests and the counting periods, list each user's activity, and sort notable events by severity. Check the audit log's ballot count against the cast vote records or the official results.

WORK YOUR WAY
Copy rows, or export any list, ballot view, or report to CSV or TSV. Show any address in Apple Maps, Google Maps, Bing Maps, or OpenStreetMap. A universal app for Apple silicon and Intel Macs, on macOS 13 Ventura or later.

Election Explorer is open source under the MIT license: https://github.com/WheelGroupTech/ElectionInfo

ES&S, Electionware, Hart InterCivic, Verity, Dominion Voting Systems, Democracy Suite, Liberty Vote, and Clarity Elections are trademarks of their respective owners. Election Explorer is not affiliated with or endorsed by them.
```

## What's New (4000; for 1.6.5, the first Mac release)

```
The first Mac release of Election Explorer: voter lists, voter rosters, cast vote records, official results, and audit logs. Scanned reports are read with the text recognition built into macOS.
```

## Screenshots

1 to 10 images at 16:10: 1280 × 800, 1440 × 900, 2560 × 1600 or 2880 × 1800, PNG or JPEG, of the
Mac app. The Microsoft Store's (`docs/Screenshots/`) show the Windows app, so they can't be used.
The set to upload is in `docs/Screenshots/Mac App Store/` (1440 × 900):
1. A voter list (made-up voters).
2. Compare: two voter lists (made-up voters).
3. A voter roster (made-up voters).
4. The CVR window with a tabulation (Parker County G24).
5. Election results (Parker County G24).
6. An audit log's Ballot Accounting (Parker County G24).

## App Review notes (4000)

```
Election Explorer is a viewer for election data files that counties publish. It opens files the user chooses. There is no account, sign-in, purchase or subscription, and the app itself makes no network connections.

The app starts with no data, so please use our small sample files. All the people in them are made up. On each page, click "Download raw file":

Voter list: https://github.com/WheelGroupTech/ElectionInfo/blob/main/Applications/ElectionExplorer/test/sample_voters.csv
Later voter list: https://github.com/WheelGroupTech/ElectionInfo/blob/main/Applications/ElectionExplorer/test/sample_voters_later.csv
Voter roster: https://github.com/WheelGroupTech/ElectionInfo/blob/main/Applications/ElectionExplorer/test/sample_roster.csv
Cast vote records: https://github.com/WheelGroupTech/ElectionInfo/blob/main/Applications/ElectionExplorer/test/sample_cvr.csv
Election results: https://github.com/WheelGroupTech/ElectionInfo/blob/main/Applications/ElectionExplorer/test/sample_results_detail.xml
Audit logs: https://github.com/WheelGroupTech/ElectionInfo/blob/main/Applications/ElectionExplorer/test/sample_audit.csv

To try the main features:
1. File > Open Voter List: open sample_voters.csv. Click a column heading to sort.
2. File > Open Voter List: open sample_voters_later.csv. Then use the Compare menu to compare it with the first list.
3. File > Open Voter Roster: open sample_roster.csv. Then choose Reports > Display Voting Totals.
4. File > Open Cast Vote Records: open sample_cvr.csv. Then choose Reports > Tabulate All CVR Votes.
5. File > Open Election Results: open sample_results_detail.xml.
6. File > Open Audit Logs: open sample_audit.csv.

"Show in Maps" (right-click an address) opens the address in a map service outside the app, only when the user chooses it.

Apart from its own settings, the app reads and saves only files the user picks in the Open and Save panels. It is not affiliated with any government agency or voting system vendor. The county files shown in the screenshots are public records and are not included in the app.
```
