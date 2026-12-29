# Session Handoff — ElectionExplorer

> Live handoff note passed between the desktop and laptop via git.
> Update this at the end of each session; read it at the start of the next.
> Keep it short and current — git history is the permanent record.

**Last updated:** 2026-12-11. **Bexar G26 review and three reader fixes (uncommitted until the user commits them):** an ES&S audit log printed oldest first is reversed on load (`au_newest_first`, `EeAudit_LastOnPage`); L&A decks under real poll-place names are recognised (`au_mark_unnamed_decks`: sessions before Election Day − 45 days, and later sessions loading the same batches); the ES&S results-PDF footer line is now 48 pt (`RP_FOOTER_Y`), so a page-final row at 54.3 pt is read. Smoke `auditold`, `auditdeck` and `respdf` cover them, and the suite passes. Every other county's audit logs and 623 ES&S PDFs read as before. Review: `State_Election_Info/Texas_Election_Info/Bexar_County_G26_CVR_Results_Audit_Log_Review_2026-12-11.md`. Open question there: the ~1,513 EV ballots the CVR files under six precincts the results do not (limited ballots?). Ask Bexar. Earlier (2026-12-07): OCR on poor scans. Apple Vision and Tesseract re-read the counts they leave out, Tesseract drops leader-dot junk, and the shared reader takes a one-letter "%" heading as the percentage column.
- **UI decision (user, 2026-11-22):** AppKit (Objective-C) on macOS and GTK 4 (C) on Linux, not
  wxWidgets. Recorded as X7 in `ElectionExplorer/docs/cross-platform-design.md`.
- **Voter list window prototype** (`src/ui/`, CMake target `ee_app`):
  - Open, sort by heading, Filter… (Ctrl+L / ⌘L), Reset Filter, right-click Include / Exclude.
  - New: Copy (Ctrl+C / ⌘C), Export Voter List… / Export Selected…, Show Duplicate Voter IDs… /
    Show Duplicate Voters…, Reset View…. Test list: `test/sample_duplicates.csv` (made up).
  - New: Reports > Display Precinct / Address Report… (a window each; Copy, Include / Exclude,
    Show in Maps…, Export Selected… / All…), over `EeUiVoters_Report`. Dallas: 732 precincts
    in 0.2 s, 779,668 addresses in 2 s (UI thread, as on Windows).
  - New: Options. Edit > Options… on Linux, Election Explorer > Settings… (⌘,) on the Mac.
    Copy prepend, surname-first names, zoom and the map engine, saved in the settings file
    under Windows' value names. Show in Maps… is now also on an Address cell's right-click menu.
  - New: the tables' digits are all of one width (the Mac's system font had proportional
    ones, so Voter IDs of the same length differed in width); GTK asks for the same ("tnum").
  - Export Filter… / Load Filter… in the Filter window (Windows' file, naming rule and
    messages). Windows' voter list has no Find: dropped from the list (user, 2026-11-24).
  - Open link… on a cell of the file's own columns holding an `https://` address
    (`EeUiVoters_CellLink`, Windows' rule); `test/sample_links.csv` has links to try it on.
  - Sorting, filtering and finding duplicates run on a worker thread (`EeUiVoters_ComputeView`);
    an export runs on the UI thread, as on Windows (4 s for Dallas in Release).
  - Checked by `--selftest` and `--snapshot` (`--sort`, `--include`, `--exclude`, `--duplicates`,
    `--export`, `--filter-window`, `--report`, `--zoom`, `--names`, `--options-window`, `--load-filter`, `--export-filter`) on both platforms and on Dallas's 1.5M rows.
  - **Checked by hand (user):** on WSLg, sorting and opening Dallas; in an Ubuntu 24.04 VM
    (VMware, H: on a shared folder), the window with no issues, menus included. **WSLg opens the
    menus behind the window** from the second time on: try menus and dialogs in the VM.
    In the VM, Include/Exclude from the right-click menu and the Filter window's Reset work;
    **Remove did nothing** (a click on a rule's text toggled it instead of selecting it), fixed
    in `fd_refresh` and tried again in the VM: it works. Add and OK in the Filter window,
    Copy's paste and the Export dialogs work too (user, 2026-11-24). The report windows work in the VM, and the Mac build works.
    Options work in the VM and on the Mac; the digits line up on the Mac. Export Filter… and Load
    Filter… work in the VM and on the Mac (the dialogs, the replace question, a file from Windows),
    and so does Show in Maps… on an Address cell, with the map engine changed in Options.
    Open link… works on Linux and on the Mac.
- **Voter Roster window (2026-11-25):** File > Open Voter Roster… (several files) opens a window
  of its own with Windows' roster columns, words and menus (Export Voter Roster…, Display Load
  Summary…, Options with names and zoom only). Open Voter List… now opens a second list in a new
  window, as on Windows. Bridge: shown columns, `EeUiVoters_LoadRoster`, `--selftest-roster`;
  made-up `test/sample_roster*.csv`. Checked by self-test and snapshots on both, and on real Travis
  rosters (G26 552,364 records in 3.4 s). Tried by hand on Linux and the Mac.
- **Voting Totals (2026-11-25):** Reports > Display Voting Totals… in the roster window, as on
  Windows (`EeUiVoters_Totals`, `EeUiTotals_*`; GTK `show_totals`, Mac `EeTotalsWindow`;
  `--voting-totals`). Checked by self-test, snapshots on both (made-up and P26 with parties) and
  real Travis rosters. Tried by hand on Linux and the Mac.
- **Show Duplicate Voters Voting (2026-11-27):** Filter > Show Duplicate Voters Voting… in the
  voter list window, as on Windows (`EeUiVoters_DuplicatesVoting`, `EeUiVoters_ComputeViewWith`;
  GTK `show_duplicates_voting` / `pick_roster`, Mac `showDuplicateVotersVoting:`;
  `--selftest-voting`, `--voting-roster`, `--duplicates voting`; made-up
  `test/sample_roster_voting.csv`). Checked by self-test and snapshots on both; P26 marks the 2
  voters the county confirmed are two people, G26 none. Tried by hand on Linux and the Mac.
- **Compare (2026-11-27):** Windows' Compare menu (every other window) and Compare window
  (categories and counts, Show these rows in <file>, Export Summary… / Export All Records…);
  large files in the background behind a progress window with Cancel. Bridge `EeUiCompare_*`,
  `EeUiVoters_Compare`, `EE_UI_MARKS_COMPARE`; GTK `start_compare` / `show_compare_window`, Mac
  `startCompareWith:` / `EeCompareWindow`; `--selftest-compare`, `--compare`, `--compare-show`;
  made-up `test/sample_voters_later.csv`. Checked by self-test and snapshots on both and on real
  Travis lists and rosters. Tried by hand on Linux and the Mac.
- **Show Differences (2026-11-27):** the Compare window's Show Differences… (Windows' Differences
  window: a row per differing field, heading sort, Copy, Export Selected… / Export All…). Bridge
  `EeUiCompare_Differences`, `EeUiDiff_*`; GTK `show_differences`, Mac `EeDiffWindow`;
  `--compare-diff`, `--selftest-compare … --counts`. Checked by self-test and snapshots on both
  and on real Travis lists (2,154 fields in 1.4 s). The Mac now keeps a command-line file AppKit
  used to replace at launch. Tried by hand on Linux and the Mac.
- **Election Results window, step 1 (2026-11-27):** File > Open Election Results… (progress
  window with Cancel; a window per election), Windows' rows and columns, View > Totals / By
  Precinct, Reset View, heading sort, Copy, Display Load Summary…, Options. Bridge
  `ee_ui_results.{h,c}`; GTK `results_window.c` (+ `app_gtk.h`), Mac `results_window.m` (+
  `app_mac.h`; menu items tagged by window kind); `--selftest-results`, `--results`; made-up
  `test/sample_results_*`. Engine fix: `ent_cmp` in `ee_results.c` keeps precincts in file order
  (Windows and the Mac scrambled ES&S precinct reports' By Precinct order). Checked by self-test
  and snapshots on both and on real Travis / Harris / Dallas results. Tried by hand on Linux (the
  VM needed `sudo apt install libtesseract5 tesseract-ocr-eng`) and the Mac.
- **Results Filter, step 2 (2026-11-27):** Filter… / Reset Filter, Windows' results rules (is /
  is not, values from the column; precinct and vote type recount, the others hide rows), Export /
  Load Filter. The voter Filter window now has a host interface (GTK `EeGtkFilterHost`, Mac
  `EeFilterHost`) and serves both; voter filtering unchanged. Tried by hand on Linux and the Mac.
- **Results Turnout Report, step 3 (2026-11-28):** Reports > Display Turnout Report… (a window of
  its own: a row per precinct counted, ballots by vote type from the Clarity XLS sheet, heading
  sort, Windows' status line; right-click Copy, Include / Exclude Precinct, Export Selected… /
  All…; it follows the filter and Options). Bridge `EeUiResults_Turnout*`; GTK `TurnoutWindow`,
  Mac `EeTurnoutWindow`; `--turnout`. Checked by self-test and snapshots on both and on Travis G24
  and Harris P24. Tried by hand on Linux and the Mac.
- **Results Export, step 4 (2026-11-28):** File > Export Election Results… (Displayed view or All
  detail, the run's last choice first; GTK asks in Windows' small window, the Mac in the save
  sheet) and right-click Export Selected…. Bridge `EeUiResults_Export*`; `--export`,
  `--export-detail`, `--export-window` (GTK). All detail loads back identical (made-up files,
  Travis G24 / G20, Dallas G24); Linux and Mac files byte for byte the same. Tried by hand on
  Linux and the Mac.
- **Results Compare, step 5 (2026-11-28):** Compare > Compare with <another results window>
  (GTK: a menu section; Mac: the menu bar's Compare) opens Windows' Compare window: colored
  rows, status line, View > Show Differences Only, Copy, File > Export Compare…. Bridge
  `EeUiResults_Compare*`; Mac menu tags are now bits (`EE_MENU_RESCMP`); `--compare results
  <file>`, `--compare-diff`. Real elections identical to their All detail loaded back; Linux and
  Mac exports byte for byte the same. Tried by hand on Linux and the Mac. Compare with a CVR
  window and Check Ballot Counts with an audit log window come with those windows.
- **CVR window, step 1 (2026-11-28):** File > Open Cast Vote Records... (every window) loads one
  vendor's files behind Windows' progress window into a window of their own: every column,
  heading-click sort, Copy, Close Cast Vote Records, status line, the load note. Bridge
  `src/ui/ee_ui_cvr.{h,c}`; `gtk/cvr_window.c`, `macos/cvr_window.m` (`EE_MENU_CVR`);
  `--selftest-cvr`, `--cvr`; `test/sample_cvr.csv`. Tried by hand on Linux and the Mac.
- **CVR window, step 2 Filter (2026-11-29):** Filter... (Ctrl+L / Cmd-L) and Reset Filter: the
  shared Filter window as "Election Explorer CVR Filter", is / is not on any column, values
  from the column (typed for whole numbers), saved filters; status "K of N ballot records ...
  filtered". `EeUiCvr_SetRules` etc.; Mac Filter menu shown for CVR windows. Tried by hand on
  Linux and the Mac.
- **CVR window, step 3 Reports (2026-11-29):** Tabulate All / Filtered CVR Votes (a window,
  Contest / Selection / Votes), the six value reports (sortable, Include / Exclude into the
  filter, grayed without their column), Copy, Edit > Options... "CVR Report Options" (merge
  write-ins, party first; saved). `EeUiCvr_Tabulate`, `EeUiCvr_ValueReport`, `EeUiCvrReport_*`;
  GTK `CvrReportWin`, Mac `EeCvrReportWindow` / `EeCvrOptionsSheet`. Tried by hand on Linux and
  the Mac.
- **CVR window, step 4 ranked-choice rounds (2026-11-29):** Tabulate (Filtered) Ranked-Choice
  Contests: an "RCV Tabulation" window (candidates in finishing order with Result and each
  round, then the totals; scrolls sideways). `EeUiCvr_TabulateRcv` (`EE_UI_CVRREP_RCV`);
  `test/sample_cvr_rcv.csv`. Tried by hand on Linux and the Mac.
- **CVR window, step 5 Export (2026-11-29):** File > Export Cast Vote Records..., the
  right-click Export Selected..., and each report's Export Selected... / Export All... (CSV or
  TSV, Windows' names). `EeUiCvr_Export`, `EeUiCvrReport_Export`; the self-test opens the
  export again and compares it. Tried by hand on Linux and the Mac.
- **CVR window, step 6 Compare (2026-11-29):** Compare > Compare with <results window> in a CVR
  window and Compare with <CVR window> in a results window (Windows' question while the CVR is
  filtered), into the results Compare window. `EeUiCvr_BuildResults` (bridge-only
  `ee_ui_bridge.h`), `EeUiResults_CompareCvr`; `--selftest-compare-cvr`;
  `test/sample_cvr_results.xml`. Travis G24, Hays G25, San Francisco G24 identical to their
  results; Tarrant G24's CVR precinct values ("2112132") match none of its results' precincts
  (engine, as on Windows). Tried by hand on Linux and the Mac. That was the CVR window's last
  planned step.
- **Audit Log window, step 1 (2026-11-29):** File > Open Audit Logs... (every window); each
  election a window: the Events view (View > Log, View > Copy; bold red for what the final copy
  lacks), Ballot Batches / vDrive Reads (Go to Event), sorts, Reset View, Copy, the two-part
  status line. `src/ui/ee_ui_audit.{h,c}`, `gtk/audit_window.c`, `macos/audit_window.m`
  (`EE_MENU_AUDIT`); `--selftest-audit`, `--audit`; `test/sample_audit.csv` (made-up
  reloadable export). Real logs give the known EMS totals (Travis G26 554,229, Dallas G24
  858,562, ...). Tried by hand on Linux and the Mac.
- **Audit Log window, step 2 Filter (2026-11-29):** Filter... (Ctrl+L / Cmd-L) and Reset Filter,
  the shared Filter window with Windows' audit rules (is / is not; Description contains / does
  not contain; Timestamp on or after / before, its days as suggestions; Vote Type for batches);
  Windows' filter files. The Filter window gained optional `relation_text` / `typed` (GTK) and
  `filterRelationText:column:` / `filterTyped:` (Mac). `--audit` takes `--include` /
  `--exclude <column><op><value>`. Travis G26 filters in 18 ms. Tried by hand on Linux and the Mac.
- **Audit Log window, step 3 reports (2026-11-30):** Reports > Copies Check..., Ballot
  Accounting... (its tabs; Use This Session), Users and Workstations... (Go to Event) and Select
  Session... / Select Task..., a window each with Windows' summary. `EeUiAuditReport_*`;
  `--audit-report`, `--audit-tab`, `--report-row`. Travis G26's Deleted Batches show the 367
  ballots. Checked by the user.
- **Audit Log window, step 4 reports (2026-11-30):** Reports > L&A Testing Timeline... (tests and
  counting periods, red without a test before or after) and Notable Events... (Categories and
  Events tabs; Show Its Events; Go to Event from both). `EeUiAuditReport_RowCategory`,
  `ShowCategory`; `--audit-report timeline|notable`. Travis G26: 60 tests, 5 periods, 5,996
  notable events. Checked by the user.
- **Audit Log window, step 5 Options and Export (2026-12-01):** Edit > Options... (Settings...
  on the Mac: the zoom, per window; Hart's test words, saved, counting the window again);
  File > Export... (Displayed view or Reloadable in the Events view; the batches with their
  session), Export Selected..., the reports' Export Selected... / Export All.... Loads now use
  the saved test words. `EeUiAudit_Export*`, `EeUiAuditReport_Export*`, `EeUiAuditOptions_*`,
  `EeUiAudit_Recount`; `--export`, `--export-reloadable`, `--test-words`. Travis G26's
  reloadable export loads back with the same 151,753 rows. Checked by the user.
- **Audit Log window, step 6 Check Ballot Counts (2026-12-01):** Compare > Check Ballot Counts
  with <results or CVR window> in the audit window, and with <audit window> in the results and CVR
  windows' Compare menus; the Ballot Reconciliation report (one per audit window, its figures kept
  until the next check). `EeUiAudit_CheckBallotCounts`, `EeUiAudit_CheckMenuLabel`,
  `EE_UI_AUDREP_RECON`; `--selftest-check-counts`, `--check-counts results|cvr <file>`; made-up
  `test/sample_audit_results.xml`. Real files agree with Windows (Travis G24, Dallas G24, Travis
  G26, Hays G26). Checked by the user.
- **Help topics (2026-12-02):** every window's Help menu as Windows' (Loading, Options, Filters,
  Reports, Compare, Export; Managing Windows waits for the Window menu), each topic in a window as
  Windows' Help dialog. The text is main.c's: `test/help_sync.py` writes the generated
  `src/ui/ee_ui_help_text.h` (run it after changing a topic in main.c; CI runs `--check`), and
  `src/ui/ee_ui_help.c` puts in the port's words (Open, Tesseract / Apple Vision, the Mac's
  Settings... and Cmd). GTK `help_window.c`, Mac `help_window.m` and a menu bar Help menu;
  `--selftest-help`, `--help-window`. Tried by the user.
- **Window menu, step 1 (2026-12-03):** Windows' Window menu in every data window: the windows
  numbered most recently used first (reports and comparisons too), Minimize All, Close All
  <Type> Windows, Close All But This (asks for several); Cascade and the tiles on the Mac only.
  User decisions: W1 the Mac shows Windows' menu in place of AppKit's own window list; W2 Linux
  leaves out Cascade/Tile (GTK 4 cannot place windows). Help > Managing Windows everywhere.
  `ee_ui_windows.{h,c}`, GTK `window_menu.c` (`ee_gtk_win_register` in each window), Mac
  `EeWindowFacts` + `fillWindowMenu:`; `--selftest-windows`, `--print-window-menu`, Mac
  `--window-command`. Tried by the user. Linux's Managing Windows says only what its menu has
  (the user: no notes on what Linux lacks).
- **Window menu, step 2 Windows… dialog (2026-12-03):** Find, the list (Name, Path, Type, Size,
  Records, Modified; heading sorts), Activate, Close window(s) (opener last, the dialog with it),
  OK, right-click (Close All <Type>, Close All But This, Copy Path), refresh on activation and a
  1 s check, saved size and column widths (Mac: also place). `EeUiWinList` in
  `ee_ui_windows.{h,c}`; GTK `ee_gtk_show_window_list` (window_menu.c); Mac `window_list.m`
  (`EeWindowList`); `--window-list`. Tried by the user.
- **OCR on poor scans (2026-12-07):** `src/platform/posix/ocr_unread.{h,c}` (new) finds ink no
  word covers; Tesseract re-reads each spot as a line (`reread_unread`, `same_beside`) and drops
  low unsure words (leader dots); Vision re-reads the spots pasted on a white strip. The shared
  reader (`ee_results_ocr.c`, `RoHead.pct`) takes a one-letter heading after TOTAL as the "%"
  heading, and TOTAL's reach stops short of it. Cameron set20 rows not adding up: Vision 1.7%,
  Tesseract 3.5%, Windows 2.4% (were 29.6% / 32.8%). Windows: 12 Cameron totals right, reg48
  unchanged. Linux and Mac: ctest + 360 CI commands pass. Details and the rejected tries:
  cross-platform-design.md "OCR on poor scans"; scratch scripts `ocr_sweep.py`, `ocr_cmp.py`,
  `sample_cmp.py`, `reg_pair.py` (not in the repo).
- **CI:** builds and runs `ctest` plus the window's `--selftest` on Ubuntu 24.04 and `macos-15`.
  **It had never passed** (2026-12-07): Linux never installed `libgtk-4-dev` (no window built),
  and `macos-14` was retired. Both fixed in the workflow, with `actions/checkout@v5`. **Green on
  both jobs since 2026-12-07** (runs 47907924207 and 47939574294). macOS arm64 runners can wait
  in GitHub's queue: re-run a job GitHub drops (`gh run rerun <id> --failed`).
  It also checks the duplicates, report, options, saved-filter and link lines on
  `sample_duplicates.csv`, and the link count on `sample_links.csv`.
- **Version 1.6.5.0** on all three platforms (2026-12-11). **Submitted to the Mac App Store
  2026-12-28** (built from 39deae9); not yet to the Microsoft Store. Every place it is
  stored and how to change it: `ElectionExplorer/docs/versioning.md`. New CHANGELOG
  entries go under "Unreleased (after 1.6.5.0)". Leave the code as it is until Apple decides, so
  both stores get the same 1.6.5.
- **Packaging (started 2026-12-07; `ElectionExplorer/docs/packaging-design.md`):** the user
  chose the Mac App Store and a notarized DMG, Flathub, app ID
  `com.wheelgrouptech.ElectionExplorer` (they own wheelgrouptech.com), macOS 13+, the Windows
  Store version and the Windows icon. Step 1 (version from the `.rc`, icons, About, Info.plist,
  desktop entry, AppStream data, install rules, `--version`, ctest `metainfo_version`) is done
  and tried by hand on both. Step 2 (the Mac's App Sandbox: entitlements, privacy manifest, the
  `mac-universal-sandbox` preset, document types for voter lists) is done and was tried by hand
  (2026-12-11). Step 3 (`ElectionExplorer/packaging/macos/`: `make-dmg.sh`, `make-appstore-pkg.sh`,
  the README with the one-time setup, the App Store listing draft) is written and tried with
  `--adhoc` on the Intel Mac (2026-12-11). The Mac has Xcode 26.3, the three signing identities
  and the App Store profile (checked 2026-12-28; the user runs all signing, notarizing and uploads,
  in Terminal on the Mac: its keychain is locked over ssh).
- **Next steps:**
  - wait for Apple's review of 1.6.5. If it is rejected and needs a new build, that build takes
    the next version on all three platforms (`ElectionExplorer/docs/versioning.md`). Mail to
    support@wheelgrouptech.com, the address on the support page, arrives (the user, 2026-12-28);
  - once Apple approves, the user submits 1.6.5.0 to the Microsoft Store (prepared 2026-12-29,
    same code as the Mac's): `Build/msix/ElectionExplorer.Package_1.6.5.0_x64_arm64_bundle.msixupload`,
    the "What's new" note in `RELEASES.md` and the description in `STORE-LISTING.txt`. Then put
    the Microsoft date in the RELEASES.md and CHANGELOG headings. The metainfo date waits for
    the Flathub release;
  - next version: Election Results > Help > Loading does not mention the Texas Secretary of State
    canvass reports (it says other scanned reports are not read). Both `src/main.c`
    `k_ResHelpLoading` and `src/ui/ee_ui_help_text.h`;
  - publish the notarized DMG (built from 39deae9, checked 2026-12-28): where is not decided;
  - packaging step 4: the Flatpak (`packaging/flatpak/`; installing flatpak-builder in WSL needs
    the user's OK first);
  - try the new OCR in the GUI on a Cameron ERM scan on Linux and the Mac;
  - optional: Cameron's L21 Brownsville precinct report pairs poorly by name with Windows (titles
    OCR'd differently page to page); Henderson's S21 canvass report (below).
- **The Mac:** `ssh macmini 'zsh -l -c "..."'`. The clone is `~/dev/WheelGroupTech/ElectionInfo`,
  and `~/ee_check` holds my scripts and a source copy.
- **Recent commits:** the Windows… dialog (Window menu step 2); Windows' Window menu (step 1); Windows' Help topics in every window; the Audit Log window's Check Ballot Counts (step 6), Options and Export (step 5), L&A Testing Timeline and Notable Events (step 4), first reports (step 3), Filter (step 2) and window (step 1); Tarrant Hart CVR / results matching fixes; the CVR window's Compare (step 6), Export (step 5), ranked-choice rounds (step 4), Reports (step 3), Filter (step 2) and window (step 1), the Election Results Compare (step 5), Export (step 4), Turnout Report (step 3), Filter (step 2) and window (step 1), Show Differences, Compare (menu and window), Show Duplicate Voters Voting, roster Voting Totals and the Voter Roster window (all tried on Linux and the Mac); Open link (tried on Linux and the Mac); Export Filter / Load Filter (tried in the VM and on the Mac); digits of one width (tried on the Mac); Options (tried in the VM and on the Mac); the Precinct and Address reports (tried in the VM and on the Mac); Remove in the Filter window (fixed, tried in the VM); Copy, Export and duplicates; filters and background sorting (d9d1cb7); GTK window checked on Linux;
  voter list window + CI.
- **Open item:** Henderson's `S21_0928_Canvass Report (PDF)_1.pdf` is still refused. It is a
  court order followed by scanned ES&S reports with an OCR text layer.

**Noticed while testing, left as is by the user's decision (2026-11-19):**
`File → Load Cast Vote Records…` opens an *empty* Cast Vote Records window when the file holds no
ballot records, instead of saying it could not read it — `App_BeginOpenCvr` creates the window on
`EeLoadStatus_Ok` without checking `table.nrows`. Do not re-propose a guard for it.
Found with `Election_CVRs/IL_DeKalb_County/28Jun2022_IL_Primary_DeKalb_Ballot Table-8-15-2022.xlsx`,
which is **not a CVR**: it is a Dominion-style "Ballots" listing (title rows 1–5, header on row 6:
Type, Poll Place, Poll Place ID, Precinct, Precinct ID, Ballot Style, Cast Vote Record, Serial
Number, Write-in Type, Print Version (Official/Facsimile)) with 13,497 ballots and no contest or
selection columns — so a 0-record CVR window is the right answer for it. The file stays where it
is; ask before moving or renaming it.

**1.6.1.0 submitted to the Store 2026-11-15**: version bumped, RELEASES.md
"What's new" note, STORE-LISTING.txt and Help updated, Store bundle
`Build/msix/ElectionExplorer.Package_1.6.1.0_x64_arm64_bundle.msixupload` built and checked. It
adds what was committed after 1.6.0.0: ES&S batches deleted at the scanner, Verity Build logs,
Verity logs printed again from a browser, Results Compare pairing fixes, "PERMANENT VUID", and
the Collin / Fort Bend / Bexar roster fixes (see `ElectionExplorer/CHANGELOG.md`).
This note was condensed from a long changelog on 2026-10-27; the old text is in git history.
The sections below this header were last revised on 2026-10-30 and may be out of date.

## Current state

- **Released:** 1.6.0.0, submitted 2026-10-30. 1.5.0.0 (submitted 2026-10-27, published
  2026-10-28) is the version before it. Per-version notes:
  `ElectionExplorer/RELEASES.md`; Store description: `ElectionExplorer/STORE-LISTING.txt`.
- **Store bundle:** `Build/msix/ElectionExplorer.Package_1.6.1.0_x64_arm64_bundle.msixupload`.
  After a version bump, delete the package's `bin/`, `obj/`, `BundleArtifacts/` and build with
  `/t:Rebuild`, then check every inner `AppxManifest.xml` version (stale-manifest trap).
  `ElectionExplorer.Package/README.md` has the build command.

## What Election Explorer does (by version)

Win32 C11 desktop app (no MFC, static CRT, x64 + ARM64) under `ElectionExplorer/`.

- **1.0–1.1:** voter lists (CSV/TSV/XLSX; Travis, Dallas, El Paso layouts), filters, duplicates,
  reports, list compare; ES&S CVRs with tabulation.
- **1.2–1.3:** Hart CVR ZIPs and PDF CVR Reports (scanned ones via Windows OCR), Dominion CVRs with
  ranked-choice rounds, primaries split by party. Design: `docs/cvr-design.md`.
- **1.4–1.4.1:** Voter Roster window (who has voted), Voting Totals, roster compare. Design:
  `docs/voter-roster-design.md`; county formats: `docs/voter-roster-county-survey.md`.
- **1.5:** Election Results window (steps 1–10, all done). Design, decisions D1–D8 and per-step
  findings: `docs/election-results-design.md`. Also: filter export/load in every window, legacy
  `.xls` workbooks, rosters from 35 Texas counties plus the Texas Secretary of State.

## 1.5 Election Results — where things are

- **Engine** `src/ee_results.{c,h}`: Clarity summary.csv / detail.txt / detail.xls(x) / detail.xml,
  our long-form export, grouping into elections, cross-checks, combining one election's
  per-entity files (`combine_split`), tabulation, compare (`EeResults_Compare`).
- **Results PDFs** `src/ee_results_pdf.{c,h}`: ES&S Electionware (with or without the footer)
  and Hart (Verity, and the 2020-22 reports before Verity, `hl_*`).
- **Printed PDFs** `src/ee_glyph_ocr.{c,h}`: Type 3 glyph outlines (Travis PScript5 reports)
  rendered with GDI and read with Windows OCR; `pdf_reader.c` reads Type 3 fonts.
- **Window** in `main.c` ("Election Results window (1.5)"): views, filter, turnout report, compare
  (with results or CVR windows), export, help topics.
- **Validation baselines:**
  - all 471 Clarity elections of the 50 largest Texas counties load;
  - results PDF sweep: 1,340 of 1,941 load;
  - Travis G20 PDFs against the G20 CVR: 399 matches;
  - Hays G25 and PR26 match their CVRs exactly.
  - Tarrant G24 vs its Hart CVR (2026-11-29, uncommitted until the user commits it):
    `EeResults_MatchPrecinctName` now files Tarrant's precinct + ballot style codes (`2112132`)
    under the precinct, and Compare pairs titles with words added at the front (`Place 4` =
    `City of White Settlement Place 4`). Left: 47 precinct rows at 1-2 votes, and write-ins.
    Tarrant L26 now has 0 differences too: the empty entity portions its results list
    (`1158 - SAR`) no longer turn the precinct rule off. G20's limited splits (`2112L01` =
    `2112 - L01`) now match too: 76 differ (was 43,235). The Hart CVR loader now keeps
    same-titled races apart by contest Id (`Mayor (Linda Martin …)`): G20 669 match, only
    write-ins left in one side; G25 0 differ. G22: 15 differ (was 42,860). Open: G25's
    `Northwest ISD Proposition A: THIS IS A PROPERTY TAX INCREASE.` vs the results'
    `Northwest Independent School District Proposition A`; named vs unnamed write-ins.
- **Scratch harness** (in the session scratchpad on the desktop, not in the repo): `res_probe.c`,
  `sweep9b.sh`/`sweep9c.sh`, `cvr_cmp.c`, `pdf_dump.c`. Freeze a probe copy after a step's last
  change before sweeping a baseline.
- **Results downloads:** `Election_Results/TX_<County>_County/` (gitignored, ~6.5 GB); survey and
  refresh commands in `docs/election-results-county-survey.md`; downloader
  `Election_Results/_download_tools/results_download.py` (gitignored, desktop only).

## Ongoing — Texas rosters for the Nov 3, 2026 election

- **Daily download:** scheduled task `tx-early-voting-roster-download` (recreated 2026-10-28 as a
  claude.ai scheduled task bound to the desktop) runs daily at 12:32 PM Central through Nov 4:
  the 50 largest counties' rosters plus the SOS county CSVs into
  `Voter_Rosters/TX_<County>_County/` (gitignored). Its runs use the desktop's device shell,
  where the repo is mounted at `$HOME/mnt/ElectionInfo`; the original task definition is backed
  up in `C:\Users\dteal\Claude-Backup\scheduled-tasks\`.
- **Wichita:** its PDFs sit behind a Cloudflare challenge; the user downloads them by hand
  (through 10/27 done).
- **Nightly review reports:**
  `State_Election_Info/Texas_Election_Info/Texas_Early_Voting_Roster_Review_<date>`
  (.md/.pdf, plus `_Supplement` and `_Supplement_Records.csv`); latest 2026-10-30 (data
  through 10/29).
  - **Loader fix 2026-10-30 (uncommitted; smoke test `county50`):** Bexar's 10/29 in-person file
    names its date "2026 - 10 - 29" (spaced); `find_date_numeric` now reads it (40,159 rows had
    no Date Voted). Survey doc "Bexar's and Travis's October 29-30 file names".
  - **Loader gaps found 2026-10-28, fixed 2026-10-29 (uncommitted; smoke test `pdfpieces`):**
    - Guadalupe from 10/27 draws its "VUID"/"DATE" titles in two pieces (one in its cell's clip,
      one not): header titles now join across that;
    - Gregg 10/27 page 32 selects a one-glyph font between q and Q: `pdf_reader.c` now restores
      the text font, size and leading on Q (all 1,940 rows, names paired right);
    - Bexar "10272028": a file-name year after the file's write time becomes the year written
      (noted). Only these three of 320 roster PDFs load differently.
  - Report 100% county↔state agreement only when the county-only and state-only counts are
    both 0.
  - Supplements give VUIDs and file locations only (no names or addresses).

## G26 ballot scripts — `Scripts/Travis_County_Elections/2026-11-03_General/` (separate)

Python checks of the Travis County Nov 3, 2026 sample ballots against the ES&S Ballot Detail
Listing; all committed, lint 10/10. Run with `python -I`.

- **Scripts:** `process_g26_sample_bbm_ballots.py` (split the combined PDF),
  `parse_ballot_detail_listing.py`, `compare_listing_to_sample_ballots.py`,
  `compare_proposition_translations.py`.
- **Status (2026-10-22):** all 736 re-issued Full ballots match the 10.21 listing (80,907 ovals).
- **Still unfixed in the county's materials:**
  - Manor ISD Spanish header ("Proposition");
  - "Elección de Donos";
  - 126F/392E "Sheet 1 of 2" on 1-card ballots;
  - ESD 10 wording on 324B/D/H;
  - Manor A–D and Sunset Valley A missing from LB ballots;
  - ESD 9 Spanish "se escribe";
  - minor Spanish wording issues.
- **Next:** when the county re-issues the LB sample ballots, run
  `compare_listing_to_sample_ballots.py` against the 10.21 listing, and ask whether any mail
  ballots were printed from the old ESD 9 layout.

## Next steps

- **CVR short-header fix (2026-12-11, uncommitted):** Travis's unredacted G26 CVR
  (`G26 CVR-0..5.xlsx`, Apache POI) has a 258-cell header over 260-value rows, which dropped
  Wells Branch seats 2–3. `ee_cvr.c` now adds the values past a short header as more seats of
  the last contest (`cvr_add_seat_columns`), and `header_matches` accepts trailing unnamed
  seat columns. Smoke `cvrwide`; CHANGELOG and cvr-design.md updated. Validated: the six
  workbooks give all 641 merged tallies equal to the CSV's. Imaged write-ins already loaded
  as `[write-in]`.
- **Travis G26 CVR loader fix (2026-12-03, committed 20ac5bf):** the open-records `G26_CVR_11.13.26.csv`
  has an unquoted header (commas in 112 contest names split them), and repeats each multi-seat
  contest's title + id per seat. `ee_cvr.c` now rejoins the split names and settles repeated
  title + id runs from the ballots (seats when filled together, separate races otherwise, as in
  DeKalb IL's 2022 primary). Smoke `cvrmulti`, `cvrjoin`; CHANGELOG and cvr-design.md updated.
  Validated: all 223 contests match the official summary; Compare vs detail.xml 0 differ.
- **ES&S precinct text export loader (2026-12-03):** `parse_ess_text` in
  ee_results.c reads the fixed-width export (Travis G26 `Precinct_Text_Groups6.txt`, Bexar G20
  "by Precinct Text File"). Groups show as "Group N"; with Clarity files the cross-check pairs
  56-char cut / suffix-less names and matches groups to vote types by totals. Smoke `restxt`;
  CHANGELOG, election-results-design.md "ES&S precinct text export", help updated. Validated:
  text+XML 105 -> 29 issues (only Hidden Lakes / W-T MUD names left), CVR vs text 823 match,
  0 differ, 0 one-sided. Tested in the GUI by the user. (Committed 20ac5bf.)
- **ES&S precinct reports with number-named precincts (2026-12-03, committed 47dbfb7; tested in
  the GUI by the user):**
  `rp_plain_digits` in ee_results_pdf.c takes a bare "1001" as the precinct line. Bexar G20's
  by-precinct PDF now loads as 117 contests × 766 precincts (was 19,368 summary contests); 44
  reports from 7 counties changed, all now agreeing with their summaries where one is on hand.
  Cross-check fixes found with it: `align_rows` pairs repeated cut names by candidates,
  `precinct_partner` + choice check for cut titles, `map_groups_by_totals` contest by contest.
  Smoke `respdf`, `restxtrep`. Known data quirks (not reader bugs): Bexar G20 PDF doubles
  Write-In Totals in precincts 2061/2112/2143/3002; Travis `G26_Precinct_Final.pdf` files
  precinct 193's Austin Props under Full Purpose (one title for Full and Limited).
- **20ac5bf and 47dbfb7 on macOS and Linux (checked 2026-12-03):** Debug and Release build with no
  warnings on both; ctest (cvrjoin, restxt, restxtrep, cvrmulti, respdf), the help sync check and
  all 327 CI commands pass on both. data_check's JSON (timings aside) equals Windows' on Linux for
  Travis G26 text / +XML / +PDF, Bexar G20 text / PDF / both, Bexar G21 precinct PDF, the Travis
  G26 CVR and CVR vs text + XML, and on the Mac for the seven results sets. The port's Compare: CVR
  vs text 823 match, vs XML 471, 0 differ. The windows show the text export, its Load Summary,
  Bexar's number-named precincts and the CVR's rejoined-header note on both.
- **Compare pairing, titles that fit alike (2026-12-03, committed 20ac5bf):** `cmp_pair_alike` pairs
  contests where several on each side fit the same title (Austin Props Full/Limited, ESD
  Existing/To Be Annexed): those with unique equal totals first, then in order.
  `cmp_pair_by_choices` pairs titles with words inside (Hidden Lakes "of Travis County",
  W-T MUD) by the same unique candidate set and first word. Travis G26 CVR vs XML: 471 match,
  0 differ, 0 one-sided. 51-election old/new sweep: 48 identical, 3 gain only correct pairings.
  Smoke `rescmpgroup` extended.
- **Collin combined roster (2026-11-05, committed 1d89b74):** `voters-through-november-3-2026.xlsx` now
  loads with methods: its `VotedPhase` column ("Early Voting" / "Election Day") gives the method,
  VoteType "Provisional" still wins (`HeaderMap.phase` in voter_roster.c; smoke `counties`; survey
  doc "Collin's combined list"). Checked against an independent count; the 50 counties' report
  dumps are otherwise unchanged. Also (uncommitted): a file name's "BBM" now wins over an earlier "EV" (Fort
  Bend 2024 `EV-BBM-*.pdf` mail lists; `method_from_name`; smoke `counties`).
- **Past-election rosters (2026-11-05, data only, gitignored):** P24 / G24 / P26 rosters for the
  50 counties from the SOS (old portal for 2024, via the built-in browser) and county sites.
  The sources and quirks are in the survey doc's "Past elections: P24, G24, P26" section.
- **OneDrive data backup (2026-10-30, uncommitted tools):** `ElectionExplorer/test/data_check.c` +
  `build_data_check.ps1` (loader harness, JSON out) and `test/backup_data.py` + `backup_data.json`
  (dry run / `--copy`; docs in `test/README.md`) back up rosters, CVRs, results and audit logs that
  Election Explorer reads to `OneDrive\Documents\Elections\ElectionExplorerData` (never voter lists),
  load-check the backup and cross-check CVR / results / audit logs per election. On-demand task:
  `election-data-onedrive-backup`. Files that load with no data are not copied (user). Fixed the
  same day (uncommitted, 1.6): Hart Verity precinct reports now load by precinct and vote type
  (`ht_precinct_line` in ee_results_pdf.c; 162 reports had been read as totals; smoke `reshartpct`;
  docs/election-results-design.md "Precinct report (1.6)"), Hart number pieces shown from one point
  join (McLennan 2023), and Angelina's 10/29 roster printed two pages wide with no title row loads
  (`read_pdf_halves` in voter_roster.c; smoke `rosterhalves`; survey doc "Angelina's October 29
  layout"). Regression: old vs new reader on all 893 Hart results files (only intended changes) and
  371 roster PDFs (only Angelina 10/29). Compare now pairs primary contests named with their party
  another way (Clarity combined primaries' party="REP" choices, "REP X", "X - Republican Party") and
  takes a slash for a word break in names (`cmp_party_title` in ee_results.c; smoke `rescmpparty`).
  Travis roster corrections now rank by revision: `_UPDATED_2` replaces `_UPDATED` (both in the
  10-30 ZIP) and `(UPDATE)` is read as a correction (`parse_source_name`, smoke `rosterrev`).
- **1.6 Hart Verity audit logs (done 2026-10-30, uncommitted):** VerityCount / VerityCentral /
  VerityData "Audit Log Report" PDFs (and the Hays zip) load into the audit window; one election
  per county and date. Accounting = "vDrive read" State Read per task (a read belongs to the last
  "Task opened"); test tasks by name (setting, default "LAT, L&A, Test, Training, Logic"); Central
  "CVRs written to vDrive" matched to Count reads by vDrive ID (or ballots + time when no "vDrive
  closed" was logged). All 19 files: rows complete; official totals equal the results (Burnet P26
  12,585, Parker P26 33,642, ...). Burnet P26's Central → Count 536 vs 524 is flagged. Parker P26's
  hour-behind "vDrive saved" rows show as a clock anomaly. The reconciliation now shows the log's
  print time / newest event and the results timestamp (a log printed before the final canvass is
  short). ES&S regression identical (13 elections). Release x64/ARM64 clean; smoke all pass.
  Scratch tools (desktop scratchpad): `hart_probe.c` + `build_hartprobe.ps1` (summary of any audit
  logs), `ess_probe.c` + `build_essprobe.ps1` (ES&S regression vs `git archive HEAD`),
  `hartaud/` (research parse), `uia/hart/` screenshots.

- **1.6 ES&S audit logs — steps 1–3 (engine) done 2026-10-28; steps 4–9 (window, batches,
  reports, filter, timeline / notable / users, ballot reconciliation, export) done 2026-10-29:**
  `ElectionExplorer/docs/audit-log-design.md` ("Implementation status"). Implementation was started
  on the proposed decisions D1–D10.
  - **Data:** Electionware Election/Admin audit event PDFs in `Audit_Logs/` (gitignored): Travis,
    Dallas.
  - **County survey** (`docs/audit-log-county-survey.md`): Dallas, Parker and Hays post logs.
    Added Dallas L24, 22 Dallas machine logs (`TX_Dallas_County/Machine_Logs/`), Parker's 14 Hart
    VerityCount reports and Hays PR24. Refresh: `python -I Audit_Logs/_download_tools/audit_download.py`.
  - **New:** `src/ee_audit.{c,h}` (in the .vcxproj), smoke tests `audit` / `auditmerge` / `auditacct`
    (test/README updated).
    - The reader reads all 70 Electionware PDFs (1,875,864 events).
    - The merge shows 0 missing events in all 24 logs.
    - The replay equals the official ballots cast for 9 Travis elections, Dallas G24 (858,562,
      multi-sheet) and L24 (83,030).
    - Dallas P24 is one short (open).
  - **Step 4:** the Audit Log window (`main.c` "Audit Log window (1.6)"): File → Load Audit Logs…
    in every window, one window per election, merged Events view with Copies and bold red for events
    the final copy lacks, View → Log / Copy, sort, Copy, zoom. Details in the design doc.
  - **Step 5 (done 2026-10-29, uncommitted):**
    - View → Ballot Batches (one session's commits with status; Go to Event).
    - Reports → Ballot Accounting… (Sessions / Poll Places / Vote Types / Media Clears tabs; Use This
      Session; Select Session…) and Reports → Copies Check….
    - Engine: `EeAuditBatch.clear`.
    - Dallas G24 shows 858,562 with the alternative readings 906,179 / 857,597.
  - **Step 6 (done 2026-10-29, uncommitted):** Filter → Filter… (Ctrl+L) / Reset Filter.
    - Rules: Timestamp on or after / before (these all apply together, giving a range); Log,
      Event, Module, User Id and Vote Type is / is not; Description contains / does not contain.
    - The shared rule window (`CvrFilterState`) gained optional hooks: `relations`,
      `relation_text`, `validate`, `relation_mask`.
  - **Step 7 (done 2026-10-29):** Reports → L&A Testing Timeline / Notable Events /
    Users and Workstations; engine `EeAudit_Notable` / `EeAudit_Timeline`; smoke test `auditnote`.
    - **Red flag (the user's rule):** a results report printed, saved or exported before Election
      Day while ballots (not test decks, more than 0) were loaded.
    - Found: Travis L26 (36, on 05/01), Dallas P24 (1), Dallas L24 (1), and Travis L25 (5,
      probably a misnamed provisional test deck).
    - Legal citations are to be confirmed by the user.
    - The PR26 timeline equals the design-doc trace.
    - Another election's history (a different dated name in "Election Opened:") is not checked.
  - **Dominion results (done 2026-10-29, uncommitted; for 1.6.0.0):** `src/ee_results_dom.{c,h}`
    reads the Dominion Election Summary Report (XML, XLSX, PDF) and the Statement of Votes Cast
    PDF into `EeRpdfDoc`. Details and validation are in `docs/election-results-design.md`
    ("Dominion results").
    - San Francisco: 12 elections, three formats each, agree. Results ↔ CVR is exact for 8 of 10
      (G25: 15 CVR redactions; G19: the 2019 CVR has no card numbers, so its ballots can't be
      counted).
    - DeKalb: 6 elections. "****" counts are filled from each precinct's Total into the vote type
      "Withheld".
    - Also: a CVR's "(Rank 1)" column compares as the contest (`EeResults_FromTally`), and the
      merge no longer repeats a note another file of the election gave.
    - The RELEASES.md 1.6 note and STORE-LISTING.txt mention Dominion results. The Store bundle
      must be rebuilt.
  - **Step 10 (done 2026-10-29):** help topics (voter list, CVR and results topics
    point to audit logs), version 1.6.0.0 in the three files, RELEASES.md note (1,190
    characters), STORE-LISTING.txt section, README.
    - A pre-release bundle `Build/msix/ElectionExplorer.Package_1.6.0.0_x64_arm64_bundle.msixupload`
      is built and checked (1.6.0.0 throughout).
    - Rebuild the bundle (clear the package's bin/obj/BundleArtifacts, `/t:Rebuild`) after the
      remaining 1.6 changes.
  - **Step 9 (done 2026-10-29):** File → Export… (Events: Displayed view or Reloadable;
    Batches: plus Session), Export Selected…, and report windows' Export Selected / All….
    - The reloadable file ("Record Type" Copy / Event records, copies as "1-3,5 of 5") loads back
      through File → Load Audit Logs….
    - Round trip exact for all 12 Travis and Dallas elections (scratchpad `exp/roundtrip.exe`).
      Dallas G24 reloads in 0.2 s instead of 6.2 s.
  - **Step 8 (done 2026-10-29):** Compare → Check Ballot Counts with … in the audit,
    CVR and results windows opens the Ballot Reconciliation report (EMS vs CVR ballots, or vs
    results ballots cast plus per-vote-type lower bounds).
    - `EeCvr_CardCounts` counts a multi-card CVR's first cards, so Results ↔ CVR compare now
      gives ballots for those CVRs too.
    - Dallas G24: 873,455 rows → 858,562 ballots.
    - EMS = CVR = results for Dallas G24 and Travis G24 / P26 / PR26 / L26 / GR25.
  - **Next:** the user's remaining 1.6.0.0 changes. Then update RELEASES.md / STORE-LISTING.txt
    if needed, rebuild and check the Store bundle, and submit.
    Scratch tools in the desktop session scratchpad: `audit_probe.c` (`-merge` mode), `cards/`
    (card-count probe) and `uia/drive_audit.ps1`, which drives the app through UI Automation and
    saves screenshots. Its `-Then` list takes:
    - command IDs;
    - `click`/`dbl<x>:<y>` in the audit window;
    - `rep`, `repclick`/`repdbl<x>:<y>` for report windows;
    - `load;<cmd>;<folder>;<files>;<class>`;
    - `cmp<n>` (the audit window's Compare menu) and `cmpw;<class>;<pos>;<n>` (another window's);
    - `shot;<class>`;
    - `exp;<0|1|b>;<path>` (File → Export…), `repexp;<x>:<y>;<path>` (a report's Export All),
      `newest`, `wait<s>`.
    The new-style Save dialog's file name box is found by UIA AutomationId 1001; set it with
    WM_SETTEXT.
    `uia/recon_travis.ps1` runs the Travis reconciliations.
- **Bastrop name fix:** committed 2026-10-28 (`fca8719`); candidate for 1.5.1.
- **Candidates for the next version** (design doc "After step 9" and "Implementation plan" 11):
  - results PDFs still refused: scanned Hart reports (9), Midland's scanned "Custom Table
    Report" grids, JPX/JBIG2 scans, Liberty's turned per-entity L24 files; Electionware
    "Statement of Votes Cast" and custom table grids (~78), the encrypted Ellis PDFs;
  - scanned results: Cameron's faint 2020–22 primary scans still leave many rows that do not add
    up (OCR misses single-digit counts at any scale); the precinct ballots check could fill
    more if it learned which contests are on every ballot;
  - Hart CSV exports, ES&S CSV exports (Collin, Bexar), Comal's Enhanced Voting, Dominion PDFs;
  - a vote-type breakdown for summary-only contests (the model keeps totals only);
  - in OCR-read reports, settle split glyph readings by context (only flagged today).
- **Smaller follow-ups:**
  - CVR: blank / undervote / overvote rate summaries, frozen key columns in the CVR grid;
  - persist window size and position;
  - enable GitHub Pages so the privacy URL resolves, if not done yet.

## Notes for the next session

- The user does all git commit/push/pull by hand (see [CLAUDE.md](CLAUDE.md)); never run git
  write commands or stage files.
- **Build:** MSBuild via `Applications.sln` (see [AGENTS.md](AGENTS.md)).
- **Smoke test:** the build line is in `ElectionExplorer/test/README.md`; run `smoke_load.exe`
  from `Applications/ElectionExplorer` (relative sample paths). Check that the exe you run is the
  one you just built.
- Don't whole-file clang-format existing C files; edit by hand.
- Run Python on downloaded county files with `python -I`; never execute downloaded files.
