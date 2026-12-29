# Election Explorer change log

The engineering record of Election Explorer, one entry per change, newest first, grouped by the
Store version each change shipped in. Each entry says what changed, where in the code, and how it
was checked. The other records:

- [`RELEASES.md`](RELEASES.md): the Store "What's new" text for each version.
- `docs/*-design.md`: the full design, decisions and validation of each feature
  ([CVRs](docs/cvr-design.md), [XLSX import](docs/xlsx-import-design.md),
  [voter rosters](docs/voter-roster-design.md), [election results](docs/election-results-design.md),
  [audit logs](docs/audit-log-design.md)), plus the county surveys beside them.
- [`../SESSION-HANDOFF.md`](../SESSION-HANDOFF.md): the current working state only.
- git: the exact code history (`git show <hash>`).

## Adding an entry

Add the entry as the last step of a change, at the top of "Unreleased" until the version is
submitted; then rename "Unreleased" to the version and start a new one. Use this template, and
group small related fixes (for example several county roster fixes on one day) into one entry with
a bullet each.

```
### YYYY-MM-DD — Short title of the change
- **What:** one to three sentences on the behavior change, in plain words.
- **Where:** key files and functions (`src/ee_audit.c` `au_machine_deleted`, `main.c` Ballot Accounting report…).
- **Checked:** smoke test names, regression sets, validation numbers.
- **Commit:** short hash(es); omit the line when not yet committed.
- **Details:** link to the design doc section, when there is one.
```

## Unreleased (after 1.6.5.0)

Nothing yet.

## 1.6.5.0 (Mac App Store: submitted 2026-12-28; Microsoft Store: not yet submitted)

### 2026-12-28 — CVR contest and candidate names on two lines are shown on one
- **What:** Hart writes some names as the ballot breaks them (Parker G24: "United States Representative,\r\nDistrict 12", "Donald J. Trump\r\nJD Vance"). The Mac's tables showed only the first line, so Districts 12 and 25 looked like one race; Windows ran the lines together ("TrumpJD Vance"); Linux kept them on one line. The loaders now put such names on one line, with one space, so the tables, Copy, exports, reports and filters all have "United States Representative, District 12". Doubled spaces in Hart names become one (Tarrant G26 "District  93"). A CVR filter saved with a two-line name still finds it.
- **Where:** `src/hart_cvr.c` `arena_add_name`; `src/ee_cvr.c` `normalize_ws` (values) and `wstr_one_line` (titles); `src/filter.c` `filt_one_line` (is / is not filters only).
- **Checked:** smoke tests `hart` (`cvr_two_line_names_ok`: a zip and a CSV) and `filterfile` on Windows, the Intel Mac and Linux. Every title and tally of 32 CVR files or sets (Hart, Dominion, ES&S; 17 counties) before and after: Parker G24 has about 30 names on one line, Tarrant G26 mail has two titles without a doubled space, the other 30 are byte-identical, and no count changed. Parker's Compare with its results is the same. In the Mac's tabulation window, Districts 12 and 25 are named and the running mates shown.

### 2026-12-28 — Mac App Store screenshots
- **What:** six screenshots, 1440 × 900 with no transparency, of the Mac app: made-up voter lists and roster, and Parker County's public G24 CVR, results and audit log. Number 4 was taken again with the two-line names fix.
- **Where:** `docs/Screenshots/Mac App Store/`; `packaging/macos/app-store-listing.md`.

### 2026-12-28 — Support page
- **What:** a public support page with an email address, support@wheelgrouptech.com, for the App Store's Support URL, which was the GitHub issues page. The domain's mail goes through Cloudflare Email Routing. The privacy policy and the trademarks file give the same address.
- **Where:** `SUPPORT.md` and `PRIVACY.md` (published by GitHub Pages); `TRADEMARKS.md`; `packaging/macos/app-store-listing.md`; `docs/packaging-design.md` (step 3).
- **Checked:** the page's web links open, and the domain's MX records are in DNS. No message has been sent to the address. The page itself is live only once pushed.

### 2026-12-28 — Mac App Store package: no quarantined profile; listing names no other platform
- **What:**
  - **The package script** clears the provisioning profile's extended attributes after embedding it. A profile downloaded in a browser is quarantined, `cp` keeps that, and App Store Connect refuses quarantined files in an app. It also stops if any file in the signed app is quarantined.
  - **The App Store listing draft** no longer mentions Windows or Linux (App Review guideline 2.3.10).
  - **`.gitignore`** has `*.provisionprofile` and `*.mobileprovision`.
- **Where:** `packaging/macos/make-appstore-pkg.sh`, `packaging/macos/app-store-listing.md`; `../../.gitignore`; `docs/packaging-design.md` (step 3).
- **Checked:** on the Intel Mac, in a scratch copy, signed ad hoc with the user's real profile embedded. Cleared, the package builds with no quarantined file in it; not cleared, the new check stops the script and names the profile. `--adhoc` works as before. A run with the real identities has not been made.
- **Details:** [packaging-design.md, step 3](docs/packaging-design.md#step-3-the-macs-distribution-scripts-2026-12-11).

### 2026-12-11 — Bexar G26: an audit log printed oldest first, unnamed L&A decks, a cut-off precinct-report row
- **What:**
  - **Audit logs printed oldest first** (Bexar) are read in the right order. Bexar's Election log had given 312 official ballots and 894 clock anomalies; it now gives 664,135 ballots in 820 batches and no anomalies. A row printed across a page break is still matched in such a copy.
  - **L&A test decks loaded under real poll place names** are recognised. These are a session loaded before Election Day − 45 days (when the first mail ballots go out), or a later session loading the same batches. Bexar's 27 "Results output before Election Day" red flags are now testing, and its "ballots loaded early" notes are gone.
  - **ES&S precinct reports:** a precinct's last row printed just above the footer (54.3 pt from the page bottom) is no longer dropped. Bexar G26's Chief Justice, 4th and 15th Courts of Appeals undervotes now read 30,831 and 31,287, as printed (they had read 28,756 and 31,255).
- **Where:**
  - `src/ee_audit.c`: `au_newest_first` (new, called by `au_load_pdf`); `EeAudit_LastOnPage` (new, also used by `au_pair_partial`); `au_mark_unnamed_decks`, `au_session_deck` and `au_cmp_batch_ptr` (new, called by `EeAudit_Accounting`); `au_notes_election` (uses the replay's test flags); `EeAudit_Timeline` (another election's loads).
  - `src/ee_audit.h`: `EeAudit_LastOnPage`, `EE_AUDIT_BALLOTS_OUT_DAYS`.
  - `src/main.c`: the Copies Check page-break text.
  - `src/ee_results_pdf.c`: `RP_FOOTER_Y` is now 48 pt (was 55). Footers reach 44.1 pt and body rows go down to 54.3 pt.
- **Checked:**
  - **New smoke tests:** `auditold` and `auditdeck`. `respdf` now has a precinct on two pages whose first page ends with an Undervotes row at 54.3 pt; it fails with the old reader. The full `smoke_load` suite passes.
  - **Audit regression:** data_check `audit`, old vs new, on every county's logs. Travis, Dallas, Hays, Parker and Burnet are unchanged.
  - **Results regression:** 623 ES&S/JasperReports results PDFs, old vs new, comparing every contest's totals, over/under votes and a hash of the per-precinct counts. Only Bexar G26's two contests changed.
- **Details:** [audit-log-design.md](docs/audit-log-design.md) "Bexar G26: a log printed oldest first, and unnamed test decks"; the review `State_Election_Info/Texas_Election_Info/Bexar_County_G26_CVR_Results_Audit_Log_Review_2026-12-11.md`.

### 2026-12-11 — macOS packaging, step 3: the DMG and Mac App Store scripts
- **What:**
  - **`packaging/macos/make-dmg.sh`:** signs a copy of the app with the user's Developer ID Application identity (App Sandbox entitlements, hardened runtime, timestamp), notarizes and staples it, then makes a DMG and signs, notarizes and staples that, and checks both with Gatekeeper (`spctl`).
  - **`packaging/macos/make-appstore-pkg.sh`:** checks and embeds the Mac App Store provisioning profile, adds its application and team identifiers to the entitlements, signs with Apple Distribution, and builds the installer package signed with Mac Installer Distribution, for Transporter.
  - **Both** build and test `mac-universal-release`, check the version against the `.rc`, sign a copy in `Build/mac-dist/<version>/`, and add Xcode's build keys (`DTXcode`, `DTSDKName` and the rest) to the copy's Info.plist. `--adhoc` tries either one with no certificates.
  - **The App Store listing draft** (`packaging/macos/app-store-listing.md`), within Apple's limits, and the setup and release steps (`packaging/macos/README.md`).
  - **`PRIVACY.md`:** settings are kept in the registry on Windows and in a settings file on macOS and Linux.
- **Where:** `packaging/macos/common.sh`, `make-dmg.sh`, `make-appstore-pkg.sh`, `README.md`, `app-store-listing.md` (new); `PRIVACY.md`; `docs/packaging-design.md` (step 3).
- **Checked:** on the Intel Mac with `--adhoc`. Both scripts build 1.6.5.0 (universal) and make the DMG and the package. The app in each verifies. The DMG mounts with the app and an Applications link. The app copied out of it runs sandboxed and has the build keys. The package installs to `/Applications`. Missing or wrong options stop with a message. Real signing, notarization and the profile check wait for the user's certificates.
- **Details:** [packaging-design.md, step 3](docs/packaging-design.md#step-3-the-macs-distribution-scripts-2026-12-11).

### 2026-12-11 — macOS and Linux: a version bump reaches an existing build folder
- **What:** A Mac build made after the 1.6.5.0 bump still reported 1.6.1.0 (`--version`, About, the Info.plist's 1.6.1). CMake reads the version from `res/ElectionExplorer.rc` only when it configures, and `cmake --build` did not configure again when only the `.rc` changed. The `.rc` is now a configure dependency, so the next build configures again and takes the new version.
- **Where:** `CMakeLists.txt` (`CMAKE_CONFIGURE_DEPENDS` on `res/ElectionExplorer.rc`); `docs/versioning.md`.
- **Checked:** Mac, configured at 1.6.1.0, then the `.rc` changed to 1.6.5.0 and `cmake --build` alone: CMake ran again, `--version` printed 1.6.5.0 and the bundle versions were 1.6.5. A build with nothing changed did not configure again. `ctest` passes on the Mac and Linux, and Linux Release builds at 1.6.5.0.
- **Details:** [versioning.md](docs/versioning.md).

### 2026-12-11 — Version 1.6.5.0 on Windows, macOS and Linux; versioning.md
- **What:**
  - **The version is 1.6.5.0** on all three platforms (the Mac's bundle versions are 1.6.5).
  - **New `docs/versioning.md`:** every place the version is stored, the four files edited by hand, what is made from them, and the steps and checks to change it.
  - **The AppStream data** has a 1.6.5.0 release with a short note (its date to be set when it is submitted).
- **Where:** `res/ElectionExplorer.rc` (`FILEVERSION`, `PRODUCTVERSION` and both version strings), `res/app.manifest`, `../ElectionExplorer.Package/Package.appxmanifest`, `res/linux/com.wheelgrouptech.ElectionExplorer.metainfo.xml` (new first `<release>`); `docs/versioning.md` (new), linked from `docs/packaging-design.md` and the package README.
- **Checked:** Windows Release x64 builds, and the exe's file and product versions are 1.6.5.0. Linux (WSL) Release and the Mac's Release configure as "Election Explorer 1.6.5.0", build with no warnings, and `--version` prints 1.6.5.0; `ctest` passes on both, including `metainfo_version`. The Mac bundle's `CFBundleShortVersionString` and `CFBundleVersion` are 1.6.5. `appstreamcli validate` passes (its one pedantic note is the app ID's capital letters, as before).
- **Details:** [versioning.md](docs/versioning.md).

### 2026-12-11 — CVR: ballot values past a short header load as more seats
- **What:** a CVR workbook whose header stops short of its ballots (Apache POI writes no blank header cells) no longer drops the values past it. Instead they load as more seats of the last contest, as blank header cells would. Files whose headers differ only by those unnamed seat columns load together, and the load note says what was done. In Travis County's unredacted G26 `.xlsx` CVR, this had dropped seats 2 and 3 of the vote-for-3 Wells Branch Library board (Elizabeth Martin 693 votes instead of 2,864).
- **Where:** `src/ee_cvr.c`: `CvrWidenInfo`, `cell_has_text`, `cvr_add_seat_columns`, `append_data_row`, `header_matches` (now allows trailing unnamed seat columns), `cvr_note_widen`, `EeCvr_LoadFromFiles`; `src/ee_cvr.h` `EeCvr_LoadFromFiles` doc.
- **Checked:** new smoke test `cvrwide` (POI, Excel and POI files together in both orders, a named extra header cell rejected, key-only header warns); the full `smoke_load` suite passes. The six G26 workbooks load as 568,711 rows, 260 columns and 554,229 ballots, and all 641 merged tally rows equal the CSV's (`G26_CVR_11.13.26-All_Records.csv`); the note counts 7,094 rows past the header.
- **Details:** [cvr-design.md, Header shorter than the ballots](docs/cvr-design.md#header-shorter-than-the-ballots-travis-county-g26-xlsx-2026-12-11).

### 2026-12-08 — Mac document types: Open With and the Dock icon take voter lists
- **What:**
  - **Document types:** the Finder's Open With lists Election Explorer for CSV, TSV, TXT and XLSX files, and its Dock icon takes them; each loads as a voter list. It is ranked `Alternate`, so it never becomes their default app. ZIP and PDF are left out: a file the Finder opens loads as a voter list.
  - **`.txt` by its extension:** its type, `public.plain-text`, also listed the app for source code, Markdown and logs.
  - **Signed after every build:** the sandboxed build is signed again after every build, not only when the program relinks; an Info.plist-only change had left a signature that failed. The bundle folder's touch moved into the same step.
- **Where:** `res/macos/Info.plist.in` (`CFBundleDocumentTypes`); `CMakeLists.txt` (the `ee_app_bundle` target, in place of the two `POST_BUILD` steps).
- **Checked:** on the Intel Mac, with the sandboxed build registered with `lsregister` and then removed. Open With lists it for `.csv`, `.tsv`, `.txt`, `.TXT` and `.xlsx`, and not for `.md`, `.c`, `.py`, `.log`, `.pdf` or `.zip`; the default apps are unchanged. A CSV opened through LaunchServices loads in the sandbox. Debug, Release and sandbox build with no warnings, and `ctest` passes. A rebuild after an Info.plist-only change signs again.
- **Details:** [packaging-design.md, step 2](docs/packaging-design.md#step-2-the-macs-app-sandbox-2026-12-08).

### 2026-12-08 — macOS and Linux packaging, step 2: the Mac's App Sandbox
- **What:**
  - **Entitlements:** the App Sandbox, with read and write access to the files the user chooses, and nothing else.
  - **A privacy manifest:** no tracking and no data collected. File timestamps are its one required-reason API (`DDA9.1`, `C617.1`, `3B52.1`).
  - **A sandboxed build to try by hand:** the `mac-universal-sandbox` preset (`EE_MACOS_SANDBOX`) signs the app ad hoc with the entitlements and the hardened runtime, into a folder of its own. The other presets and CI are unchanged.
  - **No code change:** sandboxed, `HOME` and `TMPDIR` are the container's, so the settings file and temporary files move there.
- **Where:** `res/macos/ElectionExplorer.entitlements` and `res/macos/PrivacyInfo.xcprivacy` (new); `CMakeLists.txt` (`EE_MACOS_SANDBOX`, the sandbox output folder, the manifest in Resources, the `codesign` `POST_BUILD` step); `CMakePresets.json` (`mac-universal-sandbox`).
- **Checked:**
  - **The sandboxed app** (Intel Mac): the signature verifies, with the runtime flag and both entitlements. `HOME` is the container even from Terminal. A command-line file is refused, and a file opened as the Finder opens it loads. A scanned page's OCR matches the unsandboxed app.
  - **Both platforms:** Mac and Linux Debug and Release build with no warnings; `ctest` and every CI step pass on both.
  - **Not yet:** the panels by hand.
- **Details:** [packaging-design.md, step 2](docs/packaging-design.md#step-2-the-macs-app-sandbox-2026-12-08).

### 2026-12-07 — macOS and Linux packaging, step 1 fixes: the Mac's Dock icon, the Linux icon and About window
- **What** (found when the user tried step 1):
  - **Mac:** the Dock and the About panel showed the generic icon. macOS keeps the icon it first saw for a bundle folder until the folder's date changes, and a build changes only the files inside. The build now touches the bundle.
  - **Linux:** the icon is built into the program (a GResource GtkApplication adds to the icon theme), so it shows before the app is installed.
  - **Linux:** About is now a window laid out as Windows' About box: the icon, name, version, description, the source and privacy policy links, the copyright, and OK. GTK's About dialog had shown only the website link, with the privacy policy under Credits and no copyright.
  - **The copyright** is one CMake value (`EE_COPYRIGHT`) for the Info.plist and the Linux About window.
- **Where:** `CMakeLists.txt` (`EE_COPYRIGHT`, the bundle's `POST_BUILD` touch, `ee_resources.c` from `glib-compile-resources`); `res/linux/ee_resources.gresource.xml.in` (new); `res/macos/Info.plist.in`; `src/ui/ee_version.h.in` (`EE_COPYRIGHT_STRING`); `src/ui/gtk/help_window.c` (`ee_gtk_show_about`, `ee_gtk_about_snapshot`), `app_gtk.h`, `app_main.c` (`--about`).
- **Checked:** Linux and Mac, Debug and Release, no warnings; `ctest` and every CI step pass on both. The Linux `--about` snapshot has the icon, both links and the copyright. On the Mac, the running app's icon (read inside the app) was the generic one before the touch and Election Explorer's after, for Debug and Release.
- **Details:** [packaging-design.md, "Step 1"](docs/packaging-design.md#step-1-the-apps-identity-2026-12-07).

### 2026-12-07 — macOS and Linux packaging, step 1: version, icons, About, bundle and desktop metadata
- **What:** the first step toward the Mac App Store, a notarized Mac DMG and Flathub ([packaging-design.md](docs/packaging-design.md), decisions P1–P6).
  - The Mac and Linux builds take the Windows Store app's version from `res/ElectionExplorer.rc` (1.6.1.0; the Mac bundle's 1.6.1). `--version` prints it.
  - Their icons are the Windows icon's art and crop, made from `logo-source.png` at 16 to 1024 pixels.
  - The About box has Windows' contents: the version, the description, and the source and privacy policy links.
  - The app ID is `com.wheelgrouptech.ElectionExplorer` (the Mac bundle, GTK, Flathub). The oldest macOS is 13.
  - The Mac bundle has a full Info.plist and `AppIcon.icns`.
  - Linux has a desktop entry, AppStream data and `cmake --install` rules.
- **Where:**
  - `CMakeLists.txt`: the version from the `.rc`, the macOS 13 target, `ee_version.h`, `AppIcon.icns` (`iconutil`), the Info.plist, the Linux `install()` rules, the `metainfo_version` test.
  - `src/ui/ee_version.h.in`, `src/ui/ee_ui_about.h` (new).
  - `src/ui/gtk/app_main.c`: `ee_gtk_show_about`, the application ID and default icon, `--version`.
  - `src/ui/macos/app_main.m`: `showAbout:`, `--version`.
  - `res/icons/icon-*.png`, `res/macos/Info.plist.in`, `res/linux/com.wheelgrouptech.ElectionExplorer.{desktop,metainfo.xml}` (new). `ElectionExplorer.Package/tools/generate-port-icons.ps1` (new) and the package README's versioning note.
  - `test/check_metainfo.cmake` (new), `test/README.md`.
  - `src/hart_ocr.c`, `src/ee_audit.c`: two warnings a full rebuild showed (a `/*` in a comment, `pending_full` set but never read), removed with no change in behavior.
- **Checked:**
  - Linux and Mac, Debug and Release, no warnings; `ctest` (now two tests) and every CI step (360 commands) pass on both.
  - Linux: `cmake --install` layout, `desktop-file-validate`, `appstreamcli validate`.
  - Mac: `plutil -lint`, the ten icon images, `minos` 13.0, x86_64 and arm64.
  - Windows: the smoke build and suite pass.
- **Details:** [packaging-design.md, "Step 1"](docs/packaging-design.md#step-1-the-apps-identity-2026-12-07).

### 2026-12-07 — CI: GTK 4 on Linux, macOS 15 (the workflow had never passed)
- **What:** the Election Explorer workflow had failed on every push since it was added (2026-11-22).
  - **Linux:** the job did not install GTK 4, so CMake built only the engine and its tests ("Window: none"), and the first window self-test step found no program (exit 127).
  - **macOS:** GitHub retired the `macos-14` image ("The configuration 'macos-14-arm64-us-default' is not supported"). The job now runs on `macos-15`, Apple Silicon, which still has Apple Vision's revision 2.
  - `actions/checkout` v4 → v5: v4 runs on Node.js 20, which GitHub has deprecated.
- **Where:** `.github/workflows/election-explorer.yml` (`libgtk-4-dev`, `runs-on: macos-15`, `actions/checkout@v5`, the header comment).
- **Checked:** every Linux step after the smoke suite (360 commands) passes in WSL Ubuntu 24.04 with no display (`DISPLAY`, `WAYLAND_DISPLAY` and `XDG_RUNTIME_DIR` unset), as on the runner. The workflow file parses as YAML. The macOS job is first seen when the commit is pushed.
- **Details:** [cross-platform-design.md, "Known gaps and next steps" item 4](docs/cross-platform-design.md#known-gaps-and-next-steps).

### 2026-12-07 — macOS and Linux OCR on poor scans: counts standing alone, leader dots; the "%" heading read as a letter
- **What:** Apple Vision and Tesseract read Cameron's poor ERM scans much as Windows OCR does.
  - Both left out a count standing alone in its column. The ink no word covers is now read again: Vision's spots together on a white strip, Tesseract's one at a time as a line.
  - Tesseract read leader dots as words. Low words it is unsure of are now left out.
  - On every platform, a one-letter heading after TOTAL ("x" from Windows OCR, "a" from Tesseract) is taken as the "%" heading it is. It no longer becomes a vote type, and percentages no longer run into TOTAL.
- **Where:**
  - `src/platform/posix/ocr_unread.{h,c}` (new): `EeOcr_UnreadSpots`, the ink no word covers.
  - `src/platform/linux/ocr_tesseract.c`: `reread_unread`, `same_beside`, `boxes_add`, `median_height`, `emit_words` (the leader-dot rule), `EE_TESS_JUNK_CONF`, `EE_TESS_REREAD_CONF`.
  - `src/platform/macos/ocr_vision.m`: `new_request`, `each_word`, `reread_unread`.
  - `src/ee_results_ocr.c`: `RoHead.pct`, set in `ro_head_parse`'s one-letter branch; `ro_cols_from_head` (and the template's `pct_rel`); `ro_col_of` (TOTAL's reach stops short of the percentage column).
  - `CMakeLists.txt`: `ocr_unread.c` on macOS and Linux.
- **Checked:**
  - On 20 Cameron ERM files, the rows not adding up: Vision 967 of 3,263 → 91 of 5,341 (1.7%); Tesseract 1,731 → 188 of 5,443 (3.5%); Windows OCR has 130 of 5,308 (2.4%).
  - Totals equal to Windows': Vision 634 → 798 (69 differ); Tesseract 434 → 849 (66 differ).
  - On the 48 sample files: Vision 1,578 → 1,616 equal (27 → 31 differ); Tesseract loads 48 (47) with 1,465 → 1,586 equal (50 → 40 differ).
  - Windows, all 327 Cameron scans: 1,807 more rows of counts and 12 totals right (Cameron's State Representative District 37 and 38). The fake "X" vote type is gone, no other total changed, and the 48 sample files are unchanged. The smoke suite passes.
  - Linux and Mac, Debug and Release, no warnings; `ctest`, the help sync check and every CI step pass on both.
- **Details:** [cross-platform-design.md, "OCR on poor scans"](docs/cross-platform-design.md#ocr-on-poor-scans-2026-12-07).

### 2026-12-03 — Results: precinct reports that name precincts by number; text export cross-check
- **What:** An ES&S precinct report (PDF) whose precinct line is a bare number ("1001") now reads that line as the precinct. Before, it took only names with words ("1001 BS 1"). When every precinct was a number, each page read as a countywide summary: Bexar G20's by-precinct PDF gave 19,368 one-page contests. When some were, those pages were added to the precinct before. Bexar G21 read 658 of 735 precincts. 44 reports from Bexar, Bowie, Cameron, Collin, Guadalupe, Henderson and Smith now read their precincts. Loading Bexar G20's PDF with its text export also improved the cross-check:
  - repeated cut names ("..., Place No" for five NEISD places) pair by candidates when the files list contests in another order;
  - precinct counts are compared with the contest that pairs, not the one in the same place. A cut title must also have the same choices (Travis's Del Valle ISD districts 3–9);
  - result groups match vote types contest by contest, so a few miscounted contests no longer hide the match. Bexar's PDF prints Write-In Totals that do not add up in 4 precincts.
- **Where:**
  - `src/ee_results_pdf.c`: `rp_plain_digits` (new), the precinct line in `rp_page`'s newer-template branch.
  - `src/ee_results.c`:
    - `align_rows`: a last pass for cut names.
    - `precinct_contests_pair`: two contest indexes, and choices for cut titles.
    - `precinct_partner` (new).
    - `map_groups_by_totals`: contest by contest.
    - `check_precincts`.
  - `test/smoke_load.c`: `test_results_pdf` (tag `respdf`, number-named precincts), `test_results_ess_text_repeats` (tag `restxtrep`, new); `test/README.md`.
- **Checked:**
  - Windows Release x64 builds with no warnings, and the Windows smoke test passes.
  - **Bexar G20 PDF:** 117 contests, 766 precincts. With the text export: groups match Election Day / Absentee / Early Voting, and the NEISD places pair. Left: 3 contest and 16 precinct notes, all the PDF's write-ins in precincts 2061, 2112, 2143 and 3002, twice the text export's; the PDF's own Total Votes Cast agrees with the text.
  - **Travis G26:** the text export with `G26_detailxml.zip` is unchanged (29 notes). With `G26_Precinct_Final.pdf`, all 5 groups now match (was 1), and the precinct check runs. Left: Austin Props C–J in precinct 193, which the PDF prints once under a title shared by Full and Limited Purpose.
  - **Old vs new `data_check results` over all 2,101 results PDFs and 29 multi-file sets:** 44 PDFs changed, all ES&S precinct reports; no set changed.
    - With their county's summary reports, these show no note: Bexar G21, LR23, PR22 (both parties), P24; Bowie G25; Collin GR20 (both), PR20, S20; Guadalupe G22, P24 (both).
    - Bexar PR22 Republican is 2 ballots off its own summary. Guadalupe G23's precinct report is Early Voting only.
- **Details:** [election-results-design.md, "Precinct reports that name precincts by number alone"](docs/election-results-design.md).

### 2026-12-03 — Compare: titles that fit alike pair by totals, then in order; titles with words inside pair by candidates
- **What:** In Compare, races that one file names alike and the other tells apart now pair. Travis County's G26 CVR names Austin's Propositions C–J and its ESD propositions alike, once for each of two races. The results add " - Full Purpose" / " - Limited Purpose" and " (Existing)" / " (To Be Annexed)". Each results title fit both CVR races, and the CVR's precincts are redacted, so none paired. Now, when n contests of each side all fit each other, a contest pairs with the one whose choice totals all agree if only one does. The rest pair in file order, as repeated exact names already do, so a real difference shows as one. A contest whose titles differ inside ("Hidden Lakes MUD No. 1, Board of Directors" vs "... No. 1 of Travis County, Board of Directors") or by a plural ("Directors" / "Director") pairs when both have the same candidates and no other contest has them.
- **Where:** `src/ee_results.c` `cmp_totals_equal`, `cmp_pair_alike`, `cmp_same_choices`, `cmp_count_same_choices`, `cmp_first_word_same` and `cmp_pair_by_choices` (new), called at the end of `EeResults_Compare`'s pairing. `test/smoke_load.c` `test_results_compare_groups` (tag `rescmpgroup`, a new block); `test/README.md`.
- **Checked:**
  - Windows Release x64 builds with no warnings, and the Windows smoke test passes.
  - Travis G26 CVR vs `G26_detailxml.zip`: 471 match, 0 differ, none on one side only (was 428 / 0 / 64 / 97).
  - Old vs new `data_check compare` over the 51 elections with CVRs in the 2026-11-17 backup crosscheck: 48 identical. In the other 3, the only changes are new correct pairings:
    - Collin G20: "Councilmember, Place No. 3 CITY OF MURPHY" vs the CVR's misspelled "MURHY", 3 rows now match.
    - Tarrant G22: "Benbrook Library Board of Trustees" vs "Benbrook Library District Board of Trustees", 4 match; Over Votes 1 vs 2 now shows as a difference.
    - Tarrant G25: ESD No. 1 Proposition A's two contests vs the CVR's "(Against … #1)" / "(#2)", paired by totals, 6 match.
- **Details:** [election-results-design.md, "Titles that fit alike, and titles with words inside"](docs/election-results-design.md).

### 2026-12-03 — Results: ES&S precinct text export
- **What:** File → Load Election Results now reads ES&S Electionware's fixed-width precinct text export: one 263-character line per contest, choice and precinct. Two files are known, Travis County's G26 `Precinct_Text_Groups6.txt` (open records) and Bexar County's G20 "by Precinct Text File"; neither loaded before. It gives every precinct by result group, with over and under votes. The file does not name its groups, so they show as "Group 1".."Group N", and it keeps 56 characters of a contest name. Notes in the Load Summary say both. Loaded with the county's Clarity files, the XML is shown and the text file is checked against it:
  - a cut name, or one without the results' ending (" - Full Purpose", " (To Be Annexed)"), pairs with the full one;
  - the groups match the vote types with the same vote totals, so the counts are compared precinct by precinct;
  - its over/under votes fill in what the XML lacks.

  Compare pairs a cut name with the CVR's.
- **Where:**
  - `src/ee_results.c`:
    - `parse_ess_text`, `ess_txt_line_ok` and helpers (new).
    - `sniff_format`, `format_label`, `parse_buffer` and `format_rank` (2).
    - `FlatRow.cut`, `title_shortens`, `titles_pair` (new), used by `rows_match` and `check_precincts`.
    - `precinct_contests_pair` and `map_groups_by_totals` (new).
    - `cmp_title_fits` (Compare).
  - `src/ee_results.h`: `EE_RES_FMT_ESS_TEXT`.
  - `main.c` `k_ResHelpLoading`, and `src/ui/ee_ui_help_text.h` (from `help_sync.py`).
  - `test/smoke_load.c`: `test_results_ess_text` (tag `restxt`, new); `test/README.md`.
- **Checked:**
  - Windows Release x64 builds with no warnings, and the Windows smoke test passes.
  - **Travis G26, text alone:** 223 contests, 470 choices, 308 precincts, registered 955,362, ballots 554,229, over/under for all 223 contests; it loads in about 0.2 s.
  - **Text with `G26_detailxml.zip`:**
    - Load Summary issues fell from 105 to 29, with no precinct differences. A separate script had matched all 188,070 precinct × vote-type cells.
    - Groups 1–5 matched Ballot by Mail, Early Voting, Election Day, EV Provisional and ED Provisional.
    - The 2 contests left are named differently in the two files (Hidden Lakes "of Travis County"; W-T MUD "Director" / "Directors").
  - **Compare with the G26 CVR (text as the results):** 823 match, 0 differ, none on one side only (17 each way before `cmp_title_fits` took cut names: Hidden Lakes). Against `G26_detailxml.zip` it is unchanged (428 / 0 / 64 / 97).
  - **Bexar G20:** 117 contests, 766 precincts, 3 groups, registered 1,188,908, ballots 773,796. Its 59 precincts with no REGISTERED VOTERS line count as 0.
  - A scan of 1,675 text and CSV files on hand found no other file the new sniff takes. The cross-check rules apply only when a text export is loaded.
- **Details:** [election-results-design.md, "ES&S precinct text export"](docs/election-results-design.md).

### 2026-12-03 — ES&S CVR: unquoted header rejoined; repeated title + id seats
- **What:** Travis County's G26 CVR CSV (open records, 11/13/26) writes its header row without quotes. The 112 contest names with a comma were split into several columns, so every title after the first one sat left of its votes. For example, Brian Peña's Appraisal District votes showed under a piece of a judicial race's title. The loader now rejoins those pieces: 408 header cells become the 260 real columns, and a note after loading says so. That file also repeats a multi-seat contest's title and id once per seat (`Wells Branch … (54581)` ×3). A run like that is now one "vote for N" contest when some ballot fills two of its columns. When none does, the columns stay separate races, as in DeKalb County IL's 2022 primary (one per party). A repeated title without an id is still a separate race (L26 Bee Cave).
- **Where:**
  - `src/ee_cvr.c`: `cvr_rejoin_header`, `cvr_split_name_end`, `str_has_contest_id`, `str_is_split_piece`, `wstr_has_contest_id`, `cvr_settle_repeat_runs` (new).
  - Also in `src/ee_cvr.c`: `cvr_build_titles` (new `repeat_id_seats`; `EeCvr_BuildBegin` passes FALSE), `establish_header` (flags the repeated-title continuations), `cvr_row_sink`, `append_data_row` (counts values past the rebuilt width), and `EeCvr_LoadFromFiles` (settles the runs, writes `load_note`).
  - `test/smoke_load.c`: `test_cvr_multiselect` (tag `cvrmulti`; adds a seats run and a party run), `test_cvr_unquoted_header` (tag `cvrjoin`, new).
- **Checked:**
  - Windows Release x64 builds, and the Windows smoke test passes; `ee_cvr.c` has no warnings at /W4.
  - G26: 568,711 rows, 260 columns, 554,229 ballots (U.S. Senator rows = ballots cast).
  - All 223 contests tally exactly to the official `G26_summary.zip`.
  - Compare with `G26_detailxml.zip`: 428 match and 0 differ. The rows left on one side are races whose titles differ (Austin Props "- Full / Limited Purpose", ESD "(Existing) / (To Be Annexed)", two MUD names).
  - The CVR's over and under votes equal the county's ES&S `Precinct_Text_Groups6.txt` in all 217 contests with votes.
  - A header scan of all 104 ES&S CVRs on hand found rejoins and repeated title + id runs only in G26 and DeKalb. DeKalb's 5 party pairs stay separate, and L26's grouping is unchanged.
- **Details:** [cvr-design.md, "Multi-column contests" and "Unquoted header row"](docs/cvr-design.md).

### 2026-11-29 — Hart CVR: races that share a title get their own columns
- **What:** The Hart ZIP loader now keeps each race apart by the XML's contest `<Id>`, not by its title. Tarrant G20 has 14 local titles that each cover 2-5 cities' or ISDs' races (`Mayor` is Euless, Richland Hills, River Oaks, Trophy Club and White Settlement). Tarrant G25 has two `Tarrant County Emergency Services District No. 1 Proposition A`s. These used to merge into one column, which paired with no results contest (G20) or the wrong one (G25). A title with one Id keeps its name. A shared title adds the race's first candidate in natural order, write-ins aside: `Mayor (Linda Martin …)`. Races alike in that too are numbered by Id: `… Proposition A (Against … #1)`, `#2`. Compare reads the suffix back, pairing each race with the results contest whose choices agree. When several still fit, it takes the one whose district shares the most precincts, if no other shares as many. A PDF CVR Report has no contest Id, so PDF-only loads are unchanged.
- **Where:**
  - `src/hart_cvr.c`: `HartContest.id_off`, `parse_sheet`, `contest_id`, `contest_key`, `dict_intern`, `contest_note_option`, `contest_make_labels` and `contest_label_cmp` (new), `pass1_sheet` / `pass2_sheet`, and the header and ordering use `ContestInfo.label`.
  - `src/ee_results.c`: `cmp_title_core`, `cmp_pre_shared` and `cmp_most_shared` (new), `cmp_title_fits`, and `EeResults_Compare`'s last pairing pass.
  - `test/smoke_load.c`: `hart_shared_titles_ok` (tag `hart`), and two new `rescmpgroup` blocks (shared titles; one title by precincts). `test/README.md` describes them.
- **Checked:**
  - Windows Release x64 builds with no warnings, and the Windows smoke test passes. On Linux Release (WSL), `ctest` passes.
  - A scan of every Hart zip on hand (15 Tarrant, Hays and Hunt elections, every third sheet) found only Tarrant G20 and G25 with races sharing a title. No race had two Ids (Hunt P22's repeats are each party's copy, already prefixed `DEM` / `REP`).
  - `--selftest-compare-cvr`, Tarrant G20: 669 match (was 567). Only 6 and 12 rows are left in one side (were 93 and 124), all write-ins. 76 differ, unchanged.
  - Tarrant G25: 191 match, 0 differ, no precinct rows (was 185, 5 and 4). The rows left are a write-in and the Northwest ISD proposition, whose titles differ.
  - Unchanged (output identical, timings aside): Tarrant G22, G24, L26 and P24 (Democratic), Travis G24, Hays G25, San Francisco G24.
- **Details:** [cvr-design.md, "Races that share a title"](docs/cvr-design.md), [election-results-design.md, "Precinct + ballot style with no separator"](docs/election-results-design.md).

### 2026-11-29 — Compare with results: limited and federal ballot splits (Tarrant G20, P24)
- **What:** A precinct name now matches when one side leaves out the hyphen between a digit and a letter. Tarrant G20's Hart CVR writes the limited ballot split `2112L01`, and its Clarity results write `2112 - L01`. Before this, the prefix rule filed `2112L01` under precinct 2112, so 2112 differed and `2112 - L01` showed only in the results. Federal ballots (`2112F99`, `2112-F99`) still count for 2112 when the results have no such split, as in G20. P24's results do list `- F99` splits, and now get them.
- **Where:** `src/ee_results.c` `pct_name_eq` and new `pct_hyphen_letter`, `src/ee_results.h` (`EeResults_MatchPrecinctName`'s comment); `test/smoke_load.c` `test_results_pdf` (tag `respdf`: `2112L01` and `2112-L01` are `2112 - L01`; `2112F99` and `2112-F99` are 2112), `test/README.md`.
- **Checked:**
  - Windows Release x64 builds with no warnings, and the Windows smoke test passes. On Linux Release (WSL), `ctest` passes.
  - `--selftest-compare-cvr`, Tarrant G20: 76 differ and 69 precinct rows differ (was 7,496 and 16,548; 43,235 and 107,857 before today's three earlier changes). Ballots Cast is equal (838,968). The 69 are President and U.S. Senator cells 1-2 votes higher in the results.
  - Tarrant P24 (Democratic): every Democratic contest and precinct matches (was 98 differ, 194 precinct rows). Ballots Cast and the Republican contests show in one side, as only the Democratic CVR is loaded.
  - Unchanged (output identical, timings aside): Tarrant G22, G24, G25 and L26, Travis G24, Hays G25, San Francisco G24.
- **Details:** [election-results-design.md, "Precinct + ballot style with no separator"](docs/election-results-design.md).

### 2026-11-29 — Compare with results: Tarrant L26's entity portions
- **What:** The precinct + ballot style rule (`2112132` → 2112) now also works when the results list entity portions beside the precincts. Tarrant L26's Clarity results have 596 names like `1158 - SAR`, with no ballots or votes. They had turned the rule off ("every results precinct is N digits"). Now N comes from the all-digit names only, and only one of those can be the match. Precincts of two lengths still turn it off.
- **Where:** `src/ee_results.c` `EeResults_MatchPrecinctName`, `src/ee_results.h` (its comment); `test/smoke_load.c` `test_results_pdf` (tag `respdf`: `1158024` is 1158 beside `1158 - SAR`; `115802`, and precincts 1158 + 110, match nothing), `test/README.md`.
- **Checked:**
  - Windows Release x64 builds with no warnings, and the Windows smoke test passes. On Linux Release (WSL), `ctest` passes.
  - `--selftest-compare-cvr`, Tarrant L26 (three zips): 541 match and 0 differ, with no precinct rows differing (was 12,648 differ and 28,642 precinct rows). Only write-ins and unreported over / under votes are left.
  - Tarrant P24 (Democratic): byte-identical to before (timings aside).
- **Details:** [election-results-design.md, "Precinct + ballot style with no separator"](docs/election-results-design.md).

### 2026-11-29 — Compare with results: contest titles with words added at the front
- **What:** Compare now pairs a contest whose title is the other side's with whole words added at the front, ignoring commas. Tarrant G24's Hart CVR `Place 4` pairs with the results' `City of White Settlement Place 4`, and `School Board, Place 6` with `Lake Worth ISD School Board Place 6`. As with words added at the end, the choices must agree and each contest must have just one such partner.
- **Where:** `src/ee_results.c` `cmp_title_leads` (new), `cmp_title_fits` and `EeResults_Compare`'s last pairing pass; `test/smoke_load.c` `test_results_compare_groups` (tag `rescmpgroup`: the two Tarrant pairs; a `Place 5` with two partners and `Place 1` / `Council Place 10` do not pair), `test/README.md`.
- **Checked:**
  - Windows Release x64 builds with no warnings, and the Windows smoke test passes. On Linux Release (WSL), `ctest` passes.
  - `--selftest-compare-cvr`, Tarrant G24: all four contests pair. 256 match (was 248) and still 53 differ. Only 4 / 8 rows are left in one side (was 16 / 20): the CVR's unnamed write-ins and the results' named ones.
  - Output byte-identical to before (timings aside): Travis G24, Hays G25, San Francisco G24, Tarrant G25, L26 and P24 (Democratic).
- **Details:** [election-results-design.md, "Contest titles with words added at the front"](docs/election-results-design.md).

### 2026-11-29 — Compare with results: Tarrant's Hart precinct + ballot style codes
- **What:** Compare with results now files a Hart CVR's `2112132` (precinct 2112, ballot style 132, no separator, as Tarrant's CVR zips write it) under precinct 2112. Before this, Tarrant G24's precinct rows showed only in one side or the other. Rule: when every results precinct is N digits, an all-digit name of N + 3 digits counts for the precinct its first N digits name; it applies only when the exact and prefix rules find nothing, so "3150" is still not 315. Windows and the macOS/Linux port both get it (both call the engine).
- **Where:** `src/ee_results.c` `EeResults_MatchPrecinctName` (a third rule), `src/ee_results.h` (its comment); `test/smoke_load.c` `test_results_pdf` (`112132` → 112; `11013` and `999132` match nothing), `test/README.md`.
- **Checked:**
  - Windows Release x64 builds with no warnings, and the Windows smoke test passes (`respdf`). On Linux Release (WSL), `ctest` passes.
  - `--selftest-compare-cvr`, Tarrant G24: 47 precinct rows differ (was 81,556) and Ballots Cast is equal (828,544). The 47 are President, U.S. Senator and U.S. Rep 25 cells 1-2 votes higher in the results.
  - Tarrant G25: 4 precinct rows differ (was 51,928).
  - Travis G24, Hays G25 and San Francisco G24: output byte-identical to before (timings aside).
  - Counts behind the rule: grouped by their first 4 digits, the G24 CVR's ballots equal the results' ballots cast in all 844 precincts.
- **Details:** [election-results-design.md, "Precinct + ballot style with no separator"](docs/election-results-design.md).

### 2026-12-03 — macOS and Linux: the Windows… dialog (Window menu step 2)
- **What:** Window > Windows… in every macOS and Linux data window opens Windows' dialog: the open windows with their Path, Type, Size, Records and Modified, a Find box, sorting by a heading, Activate, Close window(s) (asking first for several; the window it was opened from closes last, and the dialog with it), OK, and a right-click menu (Close All <Type> Windows, Close All But This, Copy Path). It follows windows opening and closing, and keeps its size and column widths (on the Mac also its place) for the next run. Also: on Linux, Help > Managing Windows no longer adds a note on why Cascade and Tile are missing (the user's request).
- **Where:**
  - `src/ui/ee_ui_windows.{h,c}`: the dialog's rows (`EeUiWinList`), file facts, columns, texts and saved layout (Windows' settings); its self-test. `src/ui/ee_ui_help.c`: the Linux wording.
  - `src/ui/gtk/window_menu.c`: the dialog (`ee_gtk_show_window_list`); `app_gtk.h`, `app_main.c`: `--window-list`.
  - `src/ui/macos/window_list.m` (new): the dialog, and the window collecting and closing the menu now shares; `app_mac.h`, `app_main.m`: Windows… on, `--window-list`.
  - `CMakeLists.txt`; `.github/workflows/election-explorer.yml`: 18 more lines in the Window menu step.
- **Checked:** Linux and Mac, Debug and Release, no warnings. The self-test is the same on both, and `ctest`, the help sync check and every CI step pass on both. Snapshots of the dialog on both.
- **Details:** [cross-platform-design.md, "Step 2: the Windows… dialog"](docs/cross-platform-design.md#step-2-the-windows-dialog-2026-12-03).

### 2026-12-03 — macOS and Linux: Windows' Window menu (step 1)
- **What:** every macOS and Linux data window now has Windows' Window menu: its windows numbered most recently used first (reports and comparisons too; a number brings that window forward), Minimize All, Close All <Type> Windows and Close All But This (asking first when closing several), and on the Mac Cascade, Tile Horizontally and Tile Vertically. On the Mac it replaces AppKit's own window list (the user's choice); Linux leaves out Cascade and the tiles, which GTK 4 cannot do. Every Help menu gains Managing Windows. The Windows… dialog comes next.
- **Where:**
  - `src/ui/ee_ui_windows.{h,c}` (new): Windows' kinds, short titles, the menu's texts and state, the close sets and question, the arrangements; `--selftest-windows`. `src/ui/ee_ui_results.{h,c}`: `EeUiResultsCompare_AllRows`. `src/ui/ee_ui_help.{h,c}`: Managing Windows and its port's words.
  - `src/ui/gtk/window_menu.c` (new), `app_gtk.h`, `app_main.c`, `cvr_window.c`, `results_window.c`, `audit_window.c`: every listed window registers its facts; the Window section in each data window's menu; `--print-window-menu`.
  - `src/ui/macos/app_mac.h`, `app_main.m`, `cvr_window.m`, `results_window.m`, `audit_window.m`: the windows' facts (`EeWindowFacts`), the menu bar's Window menu, Cascade and the tiles; `--print-window-menu`, `--window-command`.
  - `CMakeLists.txt`; `.github/workflows/election-explorer.yml`: a Window menu step on both runners (14 lines), the Help step's menus.
- **Checked:** Linux and Mac, Debug and Release, no warnings. The self-tests are the same on both, and `ctest`, the help sync check and every CI step pass on both. The menus printed from seven kinds of running window on both; on the Mac, Cascade and both tiles placed the windows as the bridge says.
- **Details:** [cross-platform-design.md, "The Window menu"](docs/cross-platform-design.md#the-window-menu-2026-12-03).

### 2026-12-02 — macOS and Linux: Windows' Help topics in every window
- **What:** every macOS and Linux window now has Windows' Help menu: its topics (Loading, Options or Views and Options, Filters, Reports, Compare and Export), each in a window of its own as Windows' Help dialog shows it. The text is Windows', copied from `main.c`, with the port's words where they differ: "Open" for the File menu's "Load", Tesseract or Apple Vision for Windows' OCR, and on the Mac Settings… and Cmd. Managing Windows waits for the Window menu.
- **Where:**
  - `test/help_sync.py` (new): makes `src/ui/ee_ui_help_text.h` (new, generated) from `main.c`'s `k_*Help*` strings; `--check` for CI.
  - `src/ui/ee_ui_help.{h,c}` (new): each window's topics, titles and text with the port's words; `EeUiHelp_SelfTest` (`--selftest-help`).
  - `src/ui/gtk/help_window.c` (new), `app_gtk.h`, `app_main.c`, `cvr_window.c`, `results_window.c`, `audit_window.c`: the Help section and `win.help`; `--help-window`.
  - `src/ui/macos/help_window.m` (new), `app_mac.h`, `app_main.m`, `audit_window.m`: the menu bar's Help menu for the window in front; `--help-window`.
  - `CMakeLists.txt`; `test/README.md`; `.github/workflows/election-explorer.yml`: a Help topics step on both runners (the sync check and 12 self-test lines).
- **Checked:** Linux and Mac, Debug and Release, no warnings. The self-test is the same on both, and `ctest`, the sync check and the CI step pass on both. Snapshots on both. `help_sync.py` is 10/10 under pylint.
- **Details:** [cross-platform-design.md, "The Help menus"](docs/cross-platform-design.md#the-help-menus-2026-12-02).

### 2026-12-01 — macOS and Linux: the Audit Log window's Check Ballot Counts (step 6)
- **What:** Compare > Check Ballot Counts with <window> in the macOS and Linux Audit Log window, and the same item for each audit window in the results and CVR windows' Compare menus, as on Windows. It opens the Ballot Reconciliation report. The report sets the EMS ballots of the session shown against a CVR's ballots, or against the results' ballots cast and each vote type (exact, or a lower bound from the Vote-For-1 contests). The results and CVR windows' grayed Compare items now have Windows' texts. This completes the port of Windows' Audit Log window.
- **Where:**
  - `src/ui/ee_ui_audit.{h,c}`: Windows' `App_RunBallotRecon`, `Aud_BuildReconSnapshot` and `AudRep_BuildRecon` (`EE_UI_AUDREP_RECON`, `EeUiAudit_CheckMenuLabel`, `EeUiAudit_CheckBallotCounts`); `EeUiAuditReport_ColumnFit` fits its measures and statuses; `EeUiAudit_SelfTestCheck` (`--selftest-check-counts`).
  - `src/ui/ee_ui_bridge.h`, `ee_ui_cvr.c`, `ee_ui_results.{h,c}`: `EeUiCvr_Cards`, `EeUiResults_Res`, and Windows' grayed Compare texts.
  - `src/ui/gtk/audit_window.c`, `results_window.c`, `cvr_window.c`, `app_gtk.h`, `app_main.c`: the Compare sections (`ee_gtk_refresh_compare_menus` covers audit windows; `ee_gtk_check_ballot_counts`), the report window, a bold report row's room (15%), `--check-counts`.
  - `src/ui/macos/audit_window.m`, `results_window.m`, `app_mac.h`, `app_main.m`: the same (the menu bar's Compare for an audit window).
  - `test/sample_audit_results.xml` (new, made up), `test/README.md`; `.github/workflows/election-explorer.yml`: a Check Ballot Counts step on both runners (27 checks), and the CVR step's grayed texts.
- **Checked:**
  - Linux and Mac, Debug and Release, no warnings.
  - The self-tests are the same on both, and `ctest` and the CI steps pass on both.
  - The `--export` files are the same byte for byte on both, and snapshots on both look right.
  - Real files agree with Windows: Travis G24 587,090 = results = CVR; Dallas G24 858,562 = results = the CVR's first cards (14,893 continuation sheets); Travis G26 554,229 = official results; Hays G26 (Hart) 120,880. Every vote type's lower bound is met.
- **Details:** [cross-platform-design.md, "Step 6: Compare, Check Ballot Counts"](docs/cross-platform-design.md#step-6-compare-check-ballot-counts-2026-12-01).

### 2026-12-01 — macOS and Linux: the Audit Log window's Options and Export (step 5)
- **What:** the macOS and Linux Audit Log window's Edit > Options... (Settings... on the Mac): the zoom and the words that make a Hart task a test task, kept between runs; changed words count the window's Hart logs again. File > Export... (in the Events view the displayed view or the reloadable file, which loads back; the Ballot Batches view with its session), the right-click Export Selected..., and the reports' Export Selected... and Export All..., as on Windows. Each load now counts with the saved test words, as Windows does.
- **Where:**
  - `src/ui/ee_ui_audit.{h,c}`: Windows' `App_ExportAudit`, `AudRep_Export`, `App_WriteExportUtf8`, `AudOptionsDlgProc` / `App_ShowAuditOptions` and `Aud_Recount` (`EeUiAudit_Export*`, `EeUiAuditReport_Export*`, `EeUiAuditOptions_*`, `EeUiAudit_Recount`); the self-test's part for them.
  - `src/ui/gtk/audit_window.c`: File > Export... and its layout window, Export Selected..., the reports' exports, Edit > Options... (the zoom per window as a CSS class); `app_gtk.h`, `app_main.c`: `--export`, `--export-reloadable`, `--zoom`, `--test-words`, `--options-window`, `--export-window` for `--audit`.
  - `src/ui/macos/audit_window.m`, `app_mac.h`, `app_main.m`: the same (the layout on the save sheet; Settings... as a sheet; File > Export... for an audit window).
  - `.github/workflows/election-explorer.yml`: 21 more self-test checks on both runners.
- **Checked:** Linux and Mac, Debug and Release, no warnings. The self-test is the same on both, and `ctest` and the CI step pass on both; the `--export` files are the same byte for byte on both. Travis G26's 151,753 events export in 0.25 s (0.34 s reloadable) and load back with the same rows; Dallas G24, Hays G26 and Burnet P26 load back the same too; other test words count Hays G26's tasks again.
- **Details:** [cross-platform-design.md, "Step 5: Options and Export"](docs/cross-platform-design.md#step-5-options-and-export-2026-12-01).

### 2026-11-30 — macOS and Linux: the Audit Log window's L&A Testing Timeline and Notable Events (step 4)
- **What:** Reports > L&A Testing Timeline... and Notable Events... in the macOS and Linux Audit Log window, as on Windows. The Timeline lists the tests and the counting periods between them, with the test before and after each period (red when there is none). Notable Events has Windows' summary and two tabs: the categories (Show Its Events on a double-click or the right-click menu) and their events. Go to Event works from both, and the Reports menu now has all of Windows' items.
- **Where:**
  - `src/ui/ee_ui_audit.{h,c}`: the timeline is made when the window opens (Windows' `EeAudit_Timeline`); Windows' `AudRep_BuildTimeline` and `AudRep_BuildNotable` (with `Aud_Duration`, `Aud_ShortTime`, `Aud_TestLabel`, `Aud_TestRef`, `Aud_NoteDetail`); `EeUiAuditReport_RowCategory`, `EeUiAuditReport_ShowCategory`, Notable Events' tabs; the self-test's part for both.
  - `src/ui/gtk/audit_window.c`: the two menu items and Show Its Events; `app_main.c`: `--audit-report timeline|notable`.
  - `src/ui/macos/audit_window.m`, `app_mac.h`, `app_main.m`: the same.
  - `.github/workflows/election-explorer.yml`: 22 more self-test checks on both runners; the reports menu's line names all five reports.
- **Checked:** Linux and Mac, Debug and Release, no warnings. The self-test is the same on both, and `ctest` and the CI step pass on both. Snapshots on both. Travis G26, Dallas G24, Hays G26 and Burnet P26 build both reports in under a millisecond (Travis G26: 60 tests, 5 counting periods, 5,996 notable events; Burnet P26: a counting period without a test found).
- **Details:** [cross-platform-design.md, "Step 4: the reports"](docs/cross-platform-design.md#step-4-the-reports-la-testing-timeline-and-notable-events-2026-11-30).

### 2026-11-30 — macOS and Linux: the Audit Log window's reports (step 3)
- **What:** Reports > Copies Check..., Ballot Accounting... and Users and Workstations..., and Select Session... (Hart: Select Task...), in the macOS and Linux Audit Log window, as on Windows. Each report is a window of its own, with Windows' summary above the table. Ballot Accounting has its tabs (Sessions, Poll Places, Vote Types, Media Clears, Deleted Batches; Hart: Tasks, ..., Central Transfers). Use This Session makes another session the one shown, and Go to Event shows a user's first event or a deletion. Heading sorts and Copy work as on Windows, with bold, red and grey rows.
- **Where:**
  - `src/ui/ee_ui_audit.{h,c}`: `EeUiAudit_Report` and `EeUiAuditReport_*` (Windows' `AudRep_BuildCopies`, `AudRep_BuildAcct` and its tabs and summaries, `AudRep_BuildUsers`, `AudRep_SortCmp`, `AudRep_Activate`), `EeUiAudit_SetSession`, `EeUiAudit_GotoReportEvent`; the self-test's report part.
  - `src/ui/gtk/audit_window.c`: the report windows (a notebook's tabs) and the Reports section; `app_gtk.h` and `app_main.c`: `--audit-report`, `--audit-tab`, `--report-row`.
  - `src/ui/macos/audit_window.m`: the report windows (`EeAuditReportWindow`, a segmented control for the tabs); `app_mac.h` and `app_main.m`: the menu bar's Reports for an audit window, and the same options.
  - `.github/workflows/election-explorer.yml`: 18 more self-test checks on both runners.
- **Checked:** Linux and Mac, Debug and Release, no warnings. The self-test is the same on both, and `ctest` and the CI step pass on both. Snapshots on both. Travis G26, Dallas G24, Hays G26 and Burnet P26 build each report in 7 ms at most, with Windows' summaries (Travis G26's 367 ballots of batches deleted at the scanner, Burnet's vDrive not read with the same ballots).
- **Details:** [cross-platform-design.md, "Step 3: the reports"](docs/cross-platform-design.md#step-3-the-reports-copies-check-ballot-accounting-users-and-workstations-2026-11-30).

### 2026-11-29 — macOS and Linux: the Audit Log window's Filter (step 2)
- **What:** Filter > Filter... (Ctrl+L / Cmd-L) and Reset Filter in the macOS and Linux Audit Log window, as on Windows. Log, Event, Module, User Id and Vote Type: is / is not a value of the logs. Description: contains / does not contain. Timestamp: on or after / before a typed date and time, with the days that have events as suggestions. A batch is matched by its commit event and its vote type. Export Filter... and Load Filter... use Windows' filter files.
- **Where:**
  - `src/ui/ee_ui_audit.{h,c}`: the filter (Windows' `Aud_ParseTime`, `Aud_FieldsPass`, `Aud_CompileFilter`, `Aud_FilterCollect`, `Aud_FilterRelations`, `Aud_FilterRelText`, `Aud_FilterValidate`), its rows, the saved filters, `EeUiAudit_ParseRule`; the self-test's filter part.
  - `src/ui/gtk/audit_window.c`: the Filter section and its host; `app_gtk.h` and `app_main.c`: the Filter window's `relation_text` and `typed` (Windows' rule order, a typed box with a suggestions button), and `--audit`'s `--include` / `--exclude`, `--filter-window`, `--load-filter`, `--export-filter`.
  - `src/ui/macos/audit_window.m`: the host; `app_mac.h` and `app_main.m`: the Filter sheet's optional `filterRelationText:column:` and `filterTyped:` (a combo box of suggestions), the menu bar's Filter for an audit window, and the same options.
  - A bold red row's Timestamp and Log are no longer cut short (GTK and Mac).
  - `.github/workflows/election-explorer.yml`: 16 more self-test checks on both runners.
- **Checked:** Linux and Mac, Debug and Release, no warnings. The self-test is the same on both, and `ctest` and the CI step pass on both. Snapshots on both. Travis G26's 151,753 events filter in 18 ms at most (Release).
- **Details:** [cross-platform-design.md, "Step 2: the Filter"](docs/cross-platform-design.md#step-2-the-filter-2026-11-29).

### 2026-11-29 — macOS and Linux: the Audit Log window (step 1)
- **What:** File > Open Audit Logs... in every macOS and Linux window, as on Windows: ES&S and Hart audit log PDFs (and reloadable exports) load behind a progress window and each election opens a window of its own, with the Events view (the logs merged, or one copy as printed: View > Log, View > Copy; the events the final copy lacks in bold red), the Ballot Batches view (Hart: vDrive Reads; Go to Event), heading sorts, Reset View, Copy and Windows' two-part status line.
- **Where:**
  - `src/ui/ee_ui_audit.{h,c}` (new): the bridge (Windows' `Aud_BuildRows`, `Aud_BuildColumns`, `Aud_CellText`, `Aud_SortCmp`, `Aud_BatchSortCmp`, `Aud_UpdateStatus`, `Aud_UpdateSelectionStatus`, `Aud_CopySelected`, `Aud_GotoEvent`); `EeUiAudit_SelfTest` (`--selftest-audit`).
  - `src/ui/gtk/audit_window.c` (new), `app_gtk.h`, `app_main.c` (`--audit` and its snapshot options), `results_window.c`, `cvr_window.c` (File > Open Audit Logs...).
  - `src/ui/macos/audit_window.m` (new), `app_mac.h`, `app_main.m`: the same, the menu bar's View for an audit window (`EE_MENU_AUDIT`).
  - `CMakeLists.txt`: the new files.
  - `test/sample_audit.csv` (new): a made-up reloadable export (an Election log in three copies, an Admin log in two); `test/README.md` lists it.
  - `.github/workflows/election-explorer.yml`: the self-test on both runners.
- **Checked:** Linux and Mac, Debug and Release, no warnings; the self-test the same on both; snapshots; Travis G26 and G24, Dallas G24, Hays G26 and PR24, Parker G24 and Burnet P26 give the EMS ballots the audit work found equal to the results; Linux and Mac `ctest` and the CI step pass.
- **Details:** [cross-platform-design.md, "The Audit Log windows"](docs/cross-platform-design.md#the-audit-log-windows-2026-11-29).

### 2026-11-29 — macOS and Linux: the CVR window's Compare with results (step 6)
- **What:** Compare > Compare with <a results window> in the macOS and Linux CVR window, and Compare with <a CVR window> in the results window, as on Windows: the CVR's tabulation (per precinct when it has a Precinct column, write-ins as its option says; the filter's ballots or all of them, Windows' question while a rule is on) compared with the results in the results Compare window (Show Differences Only, Copy, Export Compare...).
- **Where:**
  - `src/ui/ee_ui_cvr.c`, `src/ui/ee_ui_bridge.h` (new, between the bridge files only): `EeUiCvr_BuildResults` (Windows' `Cvr_BuildResults`, `Cvr_Ballots`), `EeUiCvr_MultiCard`.
  - `src/ui/ee_ui_results.{h,c}`: `EeUiResults_CompareMenuLabelCvr`, `EeUiResults_CompareCvrQuestion`, `EeUiResults_CompareCvr` (Windows' `App_RunResultsCompare`); `EeUiResults_SelfTestCvr` (`--selftest-compare-cvr`).
  - `src/ui/gtk/results_window.c`, `cvr_window.c`, `app_gtk.h`, `app_main.c`: the Compare sections (`ee_gtk_refresh_compare_menus`), the question, `--compare results|cvr <file>`.
  - `src/ui/macos/results_window.m`, `cvr_window.m`, `app_main.m`, `app_mac.h`: the same, the Compare menu for a CVR window.
  - `test/sample_cvr_results.xml` (new): a made-up Clarity `detail.xml` of `sample_cvr.csv`'s counts with one difference made on purpose; `test/README.md` lists it.
  - `.github/workflows/election-explorer.yml`: the compare checked on both runners.
- **Checked:** Linux and Mac, Debug and Release, no warnings; the self-test the same on both; snapshots from each side and filtered; Travis G24, Hays G25 and San Francisco G24 identical to their results; Tarrant G24's precinct values do not match its results' precinct names (the engine's, as on Windows); Linux `ctest` and the CI step pass on both.
- **Details:** [cross-platform-design.md, "The CVR window"](docs/cross-platform-design.md#the-cvr-window-2026-11-28).

### 2026-11-29 — macOS and Linux: the CVR window's Export (step 5)
- **What:** File > Export Cast Vote Records... and the right-click Export Selected... in the macOS and Linux CVR window, and the right-click Export Selected... / Export All... in its tabulation, value report and ranked-choice rounds windows, as on Windows: UTF-8 CSV or TSV with a byte order mark, the rows shown in the order shown (the filter's while a rule is on), Windows' suggested names and messages. A CVR export opens again as the same contests.
- **Where:**
  - `src/ui/ee_ui_cvr.{h,c}`: `EeUiCvr_ExportName`, `EeUiCvr_Export` (the engine's `EeCvr_FormatDelimitedUtf8`), `EeUiCvrReport_ExportName`, `EeUiCvrReport_Export` (Windows' `App_ExportCvrWindow`, `App_ExportReportModel`, `App_WriteExportUtf8`); the self-test's exports and the export opened again.
  - `src/ui/gtk/cvr_window.c`: the File item, the right-click items and the save dialog; `app_gtk.h`, `app_main.c`: `--export` with `--cvr`.
  - `src/ui/macos/cvr_window.m`, `app_main.m`, `app_mac.h`: the same, with the save sheet.
  - `.github/workflows/election-explorer.yml`: the export lines checked on both runners.
- **Checked:** Linux and Mac, Debug and Release, no warnings; `--selftest-cvr` the same on both for both samples; `--export` files the same byte for byte on both; Hays, Tarrant, Travis and San Francisco exports each opened again as the same records, cells and tabulation (San Francisco's 1.6 million records in 4.1 s); Linux `ctest` and the CI step pass on both.
- **Details:** [cross-platform-design.md, "The CVR window"](docs/cross-platform-design.md#the-cvr-window-2026-11-28).

### 2026-11-29 — macOS and Linux: the CVR window's ranked-choice rounds (step 4)
- **What:** Reports > Tabulate Ranked-Choice Contests... and Tabulate Filtered Ranked-Choice Contests... in the macOS and Linux CVR window, as on Windows: each "(Rank N)" contest by single-winner instant runoff (the engine's San Francisco rules), for every record or the filter's, in an "RCV Tabulation" window: a row per candidate in finishing order with its result and each round's votes, then the continuing, blank, exhausted, overvote and non-transferable totals; Copy; one window per CVR window, counted again when asked for again.
- **Where:**
  - `src/ui/ee_ui_cvr.{h,c}`: `EeUiCvr_RcvContests`, `EeUiCvr_TabulateRcv`, `EeUiCvrReport_ColumnFit`, the `EE_UI_CVRREP_RCV` report (Windows' `CvrRcv_Compute`, `CvrRcv_CellText`, `CvrRcv_BuildColumns`, `CvrRcv_UpdateStatus`); the self-test's rounds.
  - `src/ui/gtk/cvr_window.c`: the two items and the rounds' window (scrolling sideways); `app_gtk.h`, `app_main.c`: `--cvr-report rcv|rcv-filtered`.
  - `src/ui/macos/cvr_window.m`, `app_main.m`, `app_mac.h`: the same.
  - `test/sample_cvr_rcv.csv` (new): a made-up CVR with a ranked contest; `test/README.md` lists it and `sample_cvr.csv`.
  - `.github/workflows/election-explorer.yml`: the rounds checked on both runners.
- **Checked:** Linux and Mac, Debug and Release, no warnings; `--selftest-cvr` the same on both for both samples; snapshots of the rounds on both; San Francisco G24's 11 contests in 0.78 s with the engine's results; Linux `ctest` and the CI step pass.
- **Details:** [cross-platform-design.md, "The CVR window"](docs/cross-platform-design.md#the-cvr-window-2026-11-28).

### 2026-11-29 — macOS and Linux: the CVR window's Reports (step 3)
- **What:** the macOS and Linux CVR window's Reports menu and Edit > Options..., as on Windows: Tabulate All / Filtered CVR Votes... (a "CVR Tabulation" window: Contest, Selection, Votes; made again when asked for again or when the options change), the Batch, Precinct, Ballot Style, Polling Place, Device Serial and Voting Type reports (each value's number of ballot records, sortable, grayed when the column is missing or redacted; right-click Include / Exclude into the CVR window's filter), Copy in each, and "CVR Report Options" (merge image and text write-ins; the party shown first), kept between runs. The report windows close with the CVR window.
- **Where:**
  - `src/ui/ee_ui_cvr.{h,c}`: `EeUiCvrOptions_Load` / `Save`, `EeUiCvr_ReportMenuText`, `ReportAvailable`, `Tabulate`, `ValueReport`, `ReportFilter`, `EeUiCvrReport_*` (Windows' `Cvr_FindReportColumn`, `Cvr_TabulateReport`, `Cvr_ReportTitle`, `App_ShowCvrValueReport`, `cvr_vreport_sort_cmp`, `CvrValueReport_FilterSelected`, the reports' Copy); the self-test's report part.
  - `src/ui/gtk/cvr_window.c`: `CvrReportWin` (both kinds of report), the Options window, the Reports and Edit menus; `app_gtk.h`, `app_main.c`: `--cvr-report`, `--options-window`, `--merge-writeins`, `--party-first` with `--cvr`.
  - `src/ui/macos/cvr_window.m`: `EeCvrReportWindow`, `EeCvrOptionsSheet`; `app_main.m`: the Reports items for CVR windows (Display Load Summary... no longer shown for them), the same options; `app_mac.h`: the new interfaces and `EeCvrSnapshot` fields.
  - `.github/workflows/election-explorer.yml`: the report lines checked on both runners.
- **Checked:** Linux and Mac, Debug and Release, no warnings; `--selftest-cvr` the same on both; snapshots of the tabulations, a value report and the Options window on both; Travis G24, Hays G25 and San Francisco G24 tabulated in at most 0.2 s and their value reports made in at most 0.06 s; Linux `ctest` and the CI step pass.
- **Details:** [cross-platform-design.md, "The CVR window"](docs/cross-platform-design.md#the-cvr-window-2026-11-28).

### 2026-11-29 — macOS and Linux: the CVR window's Filter (step 2)
- **What:** Filter > Filter... (Ctrl+L / Cmd-L) and Reset Filter in the macOS and Linux CVR window, as on Windows: the shared Filter window as "Election Explorer CVR Filter" ("Display ballot records matching these conditions:"), "is" / "is not" rules on any column with Include or Exclude, the value chosen from the column's values (typed for a column of whole numbers), rules on and off, Export Filter... and Load Filter...; the records shown are the filter's, in the sort order, and the status line reads "K of N ballot records ... filtered".
- **Where:**
  - `src/ui/ee_ui_cvr.{h,c}`: Windows' `Cvr_RuleMatches`, `Cvr_FilterAccepts`, `Cvr_ApplyFilter` and `Cvr_FilterCollect`; `EeUiCvr_FilterValues`, `RuleIsValid`, `SetRules`, `RuleCount`, `GetRule`, `IsFiltered`, `AllRows`, `FilterFileName`, `SaveFilter`, `LoadFilter`; the status line's filtered form; the self-test's filter part.
  - `src/ui/gtk/cvr_window.c`: the Filter menu and the Filter window's host; `app_gtk.h`, `app_main.c`: `--include`, `--exclude`, `--filter-window`, `--load-filter`, `--export-filter` with `--cvr`.
  - `src/ui/macos/cvr_window.m`: `EeFilterHost`; `app_main.m`: the Filter menu shown for CVR windows, the same options; `app_mac.h`: `EeCvrSnapshot`'s new fields.
  - `.github/workflows/election-explorer.yml`: the filter lines checked on both runners.
- **Checked:** Linux and Mac, Debug and Release, no warnings; `--selftest-cvr` the same on both; snapshots of the filtered window and the Filter window on both; Export Filter's file the same on both; Travis G24, Hays G25 and San Francisco G24 filtered in at most 0.5 s; Linux `ctest` and the CI step pass.
- **Details:** [cross-platform-design.md, "The CVR window"](docs/cross-platform-design.md#the-cvr-window-2026-11-28).

### 2026-11-28 — macOS and Linux: the CVR window (step 1)
- **What:** File > Open Cast Vote Records... in every macOS and Linux window, as on Windows: one vendor's files (ES&S .xlsx/.csv/.tsv/.txt, Hart .zip/.pdf with OCR of scanned PDFs, Dominion .zip) load behind Windows' progress window (records read, Hart's scan, OCR pages, Cancel) into a window of their own: every column at Windows' widths, a heading click to sort (again to reverse), Copy, Close Cast Vote Records, Windows' status line (ballot records, columns, multi-card ballots and sheets) and the loader's note. Its Filter, Reports, ranked-choice rounds, Export and Compare are the next steps.
- **Where:**
  - `src/ui/ee_ui_cvr.{h,c}` (new): the bridge over `ee_cvr.h` (Windows' `CvrLoadThreadProc`, `App_CreateCvrWindow`, `Cvr_UpdateStatus`, `Cvr_CopySelected`) and `--selftest-cvr`.
  - `src/ui/gtk/cvr_window.c` (new): the GTK window and load; `app_main.c`, `results_window.c`, `app_gtk.h`: File > Open Cast Vote Records..., `--cvr`, `--selftest-cvr`.
  - `src/ui/macos/cvr_window.m` (new): `EeCvrWindow`; `app_main.m`, `app_mac.h`: the File item, `EE_MENU_CVR`, `--cvr`, `--selftest-cvr`.
  - `CMakeLists.txt`: the new files. `test/sample_cvr.csv` (new): a made-up ES&S CVR.
  - `.github/workflows/election-explorer.yml`: a CVR step on both runners.
- **Checked:** Linux and Mac, Debug and Release, no warnings; `--selftest-cvr` the same on both; Travis G24 and Dallas G24 (multi-card) load with Windows' counts, Hart (Tarrant, Hays) and Dominion (San Francisco) CVRs load and sort; Linux `ctest` and the CI step pass.
- **Details:** [cross-platform-design.md, "The CVR window"](docs/cross-platform-design.md#the-cvr-window-2026-11-28).

### 2026-11-28 — macOS and Linux: the Election Results Compare (step 5)
- **What:** Compare > Compare with <another results window> in the macOS and Linux results window, as on Windows: a Compare window of every figure compared (each choice's total, Over / Under Votes, Ballots Cast, Registered Voters, and the precincts and vote types that differ), each window's filter on its side, rows colored red / yellow / grey as on Windows, Windows' status line, View > Show Differences Only, Copy and File > Export Compare... (CSV or TSV). Comparing with CVR windows and checking ballot counts with audit log windows come with those windows.
- **Where:**
  - `src/ui/ee_ui_results.{h,c}`: `EeUiResults_CompareMenuLabel`, `EeUiResults_Compare`, `EeUiResultsCompare_*` (Windows' `App_RunResultsCompare` and `ResCmp_*` over the engine's `EeResults_Compare`); `export_table` now takes any table; the self-test's `st_compare`.
  - `src/ui/gtk/results_window.c`: the Compare section (`refresh_compare_menus`, `action_compare`), the Compare window (`show_rescmp`, colors by CSS on the cells), `--compare results <file>` / `--compare-diff` in the snapshot. `app_main.c` / `app_gtk.h`: the flags.
  - `src/ui/macos/results_window.m`: `EeResCompareWindow` (`EeResCmpTable` colors whole rows), `-compareWith:`, `+fillCompareMenu:`, the snapshot. `app_main.m` / `app_mac.h`: `EE_MENU_RESCMP` (menu tags are now bits), File > Export Compare..., View > Show Differences Only, the Compare menu for results windows, the flags.
  - `.github/workflows/election-explorer.yml`: ten compare lines in the results step on both runners.
- **Checked:** Linux and Mac, Debug and Release, no warnings; `--selftest-results` and the exported compare the same on both; Travis G24, Travis G20 and Dallas G24 each identical to their All detail loaded back; Linux `ctest` and the CI step pass.
- **Details:** [cross-platform-design.md, "The Election Results window"](docs/cross-platform-design.md#the-election-results-window-2026-11-27).

### 2026-11-28 — macOS and Linux: the Election Results Export (step 4)
- **What:** File > Export Election Results... in the macOS and Linux results window, as on Windows: the Displayed view (the rows and columns shown) or All detail (every precinct, vote type and turnout figure, reloadable; limited by the filter), the last choice kept for the run; right-click Export Selected... (the selected rows as shown). UTF-8 CSV or TSV with a BOM and Windows' names; the files load back as on Windows.
- **Where:**
  - `src/ui/ee_ui_results.{h,c}`: `EE_UI_RESULTS_EXPORT_*`, `EeUiResults_ExportLayout` / `SetExportLayout`, `ExportName`, `Export` (Windows' `App_ExportResults`; All detail through the engine's `EeResults_FormatDetailUtf8`); the turnout export now shares `export_table` / `write_export`; the self-test's `st_export` (each layout written, loaded back and compared).
  - `src/ui/gtk/results_window.c`: `export_results` (Windows' layout window, then the Save dialog), `export_selected`, the File and right-click items, `--export` / `--export-detail` / `--export-window`. `app_main.c` / `app_gtk.h`: the flags.
  - `src/ui/macos/results_window.m`: `exportRows:` (the layout in the save sheet), `exportResults:`, `exportSelected:`, the snapshot. `app_main.m` / `app_mac.h`: File's Export Election Results... (results windows), `--export-detail`.
  - `.github/workflows/election-explorer.yml`: nine export lines in the results step on both runners.
- **Checked:** Linux and Mac, Debug and Release, no warnings; `--selftest-results` and the exported files the same on both; All detail loads back identical (Totals and By Precinct) for the made-up files, Travis G24, Travis G20 and Dallas G24, and so does a By Precinct displayed view; Linux `ctest` and the CI step pass.
- **Details:** [cross-platform-design.md, "The Election Results window"](docs/cross-platform-design.md#the-election-results-window-2026-11-27).

### 2026-11-28 — macOS and Linux: the Election Results Turnout Report (step 3)
- **What:** Reports > Display Turnout Report... in the macOS and Linux results window, as on Windows: a window with a row per precinct counted (registered voters, ballots cast by vote type when the files give them, ballots cast, turnout), sorted by a heading click, with Windows' status line; right-click Copy, Include / Exclude Precinct (rules in the results' filter) and Export Selected... / All.... It follows the filter and Options, and closes with its results window.
- **Where:**
  - `src/ui/ee_ui_results.{h,c}`: `EeUiResults_HasTurnout`, `OpenTurnout`, the `EeUiResults_Turnout*` rows, columns, cells, sort, status line, Copy, menu words, `TurnoutFilter` and `TurnoutExport`; `build_turnout` from `SetView` (Windows' `ResTurnout_Refresh`); the self-test's `st_turnout`.
  - `src/ui/gtk/results_window.c`: `TurnoutWindow`, `show_turnout`, `turnout_rebuild`, the Reports item, `--turnout` (with `--sort`, `--export`). `app_main.c` / `app_gtk.h`: `--turnout`; `export_named`, `export_delim` and `export_filters` shared.
  - `src/ui/macos/results_window.m`: `EeTurnoutWindow`, `showTurnout:`, the snapshot. `app_main.m` / `app_mac.h`: the Reports item (results windows), `frontKind` counting a Turnout Report as a results window, `--turnout`; the export helpers shared.
  - `.github/workflows/election-explorer.yml`: eight turnout lines in the results step on both runners.
- **Checked:** Linux and Mac, Debug and Release, no warnings; `--selftest-results` the same on both; snapshots on both; Travis G24 (five vote-type columns from the XLS turnout sheet), Harris P24's canvass PDFs and summary-only files; Linux `ctest` and the CI step pass.
- **Details:** [cross-platform-design.md, "The Election Results window"](docs/cross-platform-design.md#the-election-results-window-2026-11-27).

### 2026-11-27 — macOS and Linux: the Election Results Filter (step 2)
- **What:** Filter > Filter... (Ctrl+L / Cmd-L) and Reset Filter in the macOS and Linux results window, as on Windows: "is" / "is not" rules on Precinct, Contest, Choice, Party and Vote Type, each value chosen from the column's; precinct and vote type rules recount every figure, the others hide rows; Export Filter... / Load Filter.... The voter list's Filter window now serves any window through a host interface, so results (and later CVRs and audit logs) share it; voter lists see no change.
- **Where:**
  - `src/ui/ee_ui_results.{h,c}`: `EE_UI_RF_*`, `EeUiResults_FilterTitle`, `FilterValues`, `RuleIsValid`, `SetRules` (`apply_filter`, `column_accepts`: Windows' `Res_ApplyFilter`, `Filter_ColumnAccepts`), `GetRule`, `FilterFileName`, `SaveFilter`, `LoadFilter`; the self-test's `st_filter`.
  - `src/ui/gtk/app_main.c`: the Filter window behind `EeGtkFilterHost` (`ee_gtk_filter_window`; a value drop-down when the host offers values; relations per column); the voter window as a host. `app_gtk.h`: the host. `results_window.c`: Filter..., Reset Filter, the host, `--include`/`--exclude`/`--filter-window`/`--load-filter`/`--export-filter` with `--results`.
  - `src/ui/macos/app_main.m`: `EeFilterSheet` behind the `EeFilterHost` protocol (`app_mac.h`); the voter window as a host; the Filter menu for results windows too. `results_window.m`: the host, Filter..., Reset Filter, the snapshot flags.
  - `.github/workflows/election-explorer.yml`: eight filter lines in the results step on both runners.
- **Checked:** Linux and Mac, Debug and Release, no warnings; `--selftest-results` the same on both; snapshots of the filtered window and the Filter window on both; the voter list's Filter window and saved filters unchanged. Filtering takes about 1 ms on Harris P24.
- **Details:** [cross-platform-design.md, "The Election Results window"](docs/cross-platform-design.md#the-election-results-window-2026-11-27).

### 2026-11-27 — macOS and Linux: the Election Results window (step 1)
- **What:** File > Open Election Results... in the macOS and Linux windows, as on Windows: the files load behind a progress window with Cancel, and each election opens a window of its own with Windows' rows and columns, View > Totals / By Precinct, Reset View, heading sort (counts largest first), Copy, Reports > Display Load Summary... (open by itself when the files disagree) and Options (zoom, vote-type columns, party first). Filter, the Turnout report, Export and Compare come next. Engine fix: within a contest, a results file's precincts now keep the file's order on every platform (`ent_cmp` left ties to `qsort`; ES&S precinct reports came out in a scrambled precinct order on Windows and the Mac).
- **Where:**
  - `src/ui/ee_ui_results.{h,c}` (new): the bridge over `EeResults` (Windows' `Res_BuildRows`, `Res_BuildColumns`, `Res_CellText`, `Res_Sort`, `Res_UpdateStatus`, `Res_CopySelected`, `App_ShowResultsLoadSummary`); `EeUiResults_SelfTest`.
  - `src/ui/gtk/results_window.c` (new), `src/ui/gtk/app_gtk.h` (new; the row model and helpers shared with `app_main.c`); `app_main.c`: Open Election Results..., `choose_voter_list` / `choose_roster` for other windows, `ee_gtk_window_png`, `--results`.
  - `src/ui/macos/results_window.m` (new), `src/ui/macos/app_mac.h` (new); `app_main.m`: Open Election Results..., the View menu, menu tags by window kind (`showMenusFor:`), `--results`.
  - `src/ee_results.c` `ent_cmp`: ties by precinct.
  - `CMakeLists.txt`; `.github/workflows/election-explorer.yml`: a results self-test step on both runners; `test/sample_results_detail.xml`, `test/sample_results_summary.csv` (made up).
- **Checked:** Linux and Mac, Debug and Release, no warnings; `--selftest-results` the same on both; the other self-tests unchanged; snapshots of the window, its views, sorts, Load Summary and Options on both. Real files the same on both: Travis G24, Travis G20, Harris P24 (526,831 By Precinct rows, sorted in under 0.6 s). Windows smoke suite and Linux `ctest` pass.
- **Details:** [cross-platform-design.md, "The Election Results window"](docs/cross-platform-design.md#the-election-results-window-2026-11-27).

### 2026-11-27 — macOS and Linux: Compare's Show Differences
- **What:** Show Differences… in the macOS and Linux Compare window, as on Windows: a window of each field that differs for a voter in both files (Voter ID, Field, the value in A and in B), sorted by a heading click (again: the other way), Copy (Ctrl+C / Cmd-C, right-click), Export Selected… / Export All…; one at a time, closed with the Compare window. On the Mac, a file named on the command line is no longer replaced by AppKit's guess at launch.
- **Where:**
  - `src/ui/ee_ui_voters.{h,c}`: `EeUiCompare_Differences`, `EeUiDiff_*` (`diff_cmp` is Windows' `diff_sort_cmp`); `EeUiVoters_CompareSelfTest` prints them (`selftest_diff`; `--counts` for real files).
  - `src/ui/gtk/app_main.c`: `DiffWindow`, `show_differences`, `on_diff_sorter_changed`, `diff_copy`, `diff_export`; the Compare window's Show Differences… button; `--compare-diff`.
  - `src/ui/macos/app_main.m`: `EeDiffWindow`, `showDifferences:`; `--compare-diff`; `application:openFile:` keeps the file `main()` found.
  - `.github/workflows/election-explorer.yml`: five Show Differences lines in the compare step on both runners.
- **Checked:** Linux and Mac, Debug and Release, no warnings; `--selftest-compare` the same on both; the other self-tests unchanged; snapshots of the window, sorted, and its export on both. Real Travis lists: 2,154 differing fields in 1.4 s, adding up to the Compare window's Name, Address and Precinct counts.
- **Details:** [cross-platform-design.md, "The Voter Roster window"](docs/cross-platform-design.md#the-voter-list-window-prototype-2026-11-22).

### 2026-11-27 — macOS and Linux: Compare (the menu and the Compare window)
- **What:** Windows' Compare menu in the macOS and Linux windows: Compare with any other open list or roster, matched by Voter ID with what Windows compares for the pair; large files in the background behind Windows' progress window (Cancel), smaller at once. The Compare window of categories and counts for A and B, with Show these rows in <file> (right-click, or a double click), Export Summary… and Export All Records…, as on Windows; it closes with either file's window. Show Differences… is not yet in.
- **Where:**
  - `src/ui/ee_ui_voters.{h,c}`: `EeUiCompare` (`EeUiVoters_Compare`, `EeUiCompare_MenuLabel`, `_Rows`, `_Category`, `_Count`, `_Name`, `_WindowTitle`, `_StatusText`, `_Marks`, `_ExportSummary`, `_ExportRecords`, `_ExportName`), `EE_UI_MARKS_COMPARE` (rows found in advance, as for Duplicate Voters Voting); `EeUiVoters_CompareSelfTest`.
  - `src/ui/gtk/app_main.c`: `CompareWindow`, `show_compare_window`, `compare_show_row`, `start_compare` / `compare_worker` / `compare_done` (the progress window), `refresh_compare_menus`, `action_compare`, `close_compare_of`, `on_close_request`; `given_marks` (was `voting_marks`); `--selftest-compare`, `--compare`, `--compare-show`.
  - `src/ui/macos/app_main.m`: `EeCompareWindow`, `startCompareWith:` (the progress sheet), `showCompareMarks:`, the delegate's Compare menu (`menuNeedsUpdate:`, `compareWith:`), `windowShouldClose:`; `givenMarks`; the same arguments.
  - `test/sample_voters_later.csv` (made-up); `.github/workflows/election-explorer.yml`: a compare step on both runners.
- **Checked:** Linux and Mac, Debug and Release, no warnings; `--selftest-compare` the same on both for two lists, two rosters and a roster with a list; the other self-tests unchanged; snapshots of the window, its records export and Show these rows in B on both. Real Travis files: two 958,000-row lists compared in 1.5 s (in the background in the windows, on both), two G26 rosters in 0.3 s, the OLRV with a roster in 0.5 s; the matched categories count the same on both sides.
- **Details:** [cross-platform-design.md, "The Voter Roster window"](docs/cross-platform-design.md#the-voter-list-window-prototype-2026-11-22).

### 2026-11-27 — macOS and Linux: Show Duplicate Voters Voting
- **What:** Filter > Show Duplicate Voters Voting… in the macOS and Linux voter list window, as on Windows: the list's voters with the same full name and birth date who voted (Voter ID in an open roster) under two or more different Voter IDs, grouped by Name, with Windows' status line and messages. With several rosters open, Select Voter Roster asks which. Not in a roster window. The Mac grays it until there are birth dates and a roster; GTK keeps it on and says why.
- **Where:**
  - `src/ui/ee_ui_voters.{h,c}`: `EE_UI_MARKS_DUP_VOTING`, `EeUiMarks`, `EeUiVoters_DuplicatesVoting`, `EeUiVoters_ComputeViewWith` (`view_marks` takes marks found in advance; the view keeps their status words); `EeUiVoters_VotingSelfTest`.
  - `src/ui/gtk/app_main.c`: `show_duplicates_voting`, `open_rosters`, `show_voting_with`, `pick_roster`; the job takes `voting_marks`; `--selftest-voting`, `--voting-roster`, `--duplicates voting`.
  - `src/ui/macos/app_main.m`: `showDuplicateVotersVoting:`, `openRosters`, `showVotingWith:` (the picker is an alert sheet with a popup); the same arguments.
  - `test/sample_roster_voting.csv` (made-up); `.github/workflows/election-explorer.yml`: a voting step on both runners.
- **Checked:** Linux and Mac, Debug and Release, no warnings; `--selftest-voting` the same on both; the other self-tests unchanged; snapshots of the view, its export and none found on both. Real Travis data: P26 marks the 2 voters the county confirmed are two people with the same name and birth date (0.24 s on the UI thread); G26 marks none, as an independent Python count agrees.
- **Details:** [cross-platform-design.md, "The Voter Roster window"](docs/cross-platform-design.md#the-voter-list-window-prototype-2026-11-22).

### 2026-11-25 — macOS and Linux: the roster's Voting Totals
- **What:** Reports > Display Voting Totals… in the macOS and Linux Voter Roster window, as on Windows: voters per Date Voted (and Party) and Voting Method over every loaded record, each Voter ID counted once; "All parties" and Total rows in bold, "not available" / "not loaded" methods, the status line, right-click Copy / Export Selected… / Export All… (`-Voting_Totals.csv`), Cmd-C / Ctrl+C. Not sortable, and closed with its roster window, as on Windows.
- **Where:**
  - `src/ui/ee_ui_voters.{h,c}`: `EeUiVoters_Totals` and `EeUiTotals_*` (`totals_build`, `totals_count`, `group_digits`, `totals_text`); the roster keeps `method_read` / `method_source`; `selftest_totals` in `--selftest-roster`.
  - `src/ui/gtk/app_main.c`: `TotalsWindow`, `show_totals`, `action_report_totals` (the roster menu), `close_reports`; `--voting-totals`.
  - `src/ui/macos/app_main.m`: `EeTotalsWindow`, `showVotingTotals:` (hidden in a voter list window by `validateMenuItem:`), `totalsClosed:`; `--voting-totals`.
  - `.github/workflows/election-explorer.yml`: four totals lines in the roster step on both runners.
- **Checked:** Linux and Mac, Debug and Release, no warnings; `--selftest-roster` the same on both; the list self-tests unchanged; snapshots of the made-up roster's and the P26 primary's totals on both. Real Travis rosters on Linux: counted voters plus later records equal the records loaded (G26 552,315 + 49; P26 274,182 + 1; 11-04 with mail 550,560 + 17,876).
- **Details:** [cross-platform-design.md, "The Voter Roster window"](docs/cross-platform-design.md#the-voter-list-window-prototype-2026-11-22).

### 2026-11-25 — macOS and Linux: the Voter Roster window
- **What:** File > Open Voter Roster… in the macOS and Linux windows opens one or more roster files in a Voter Roster window of its own, as on Windows: Windows' roster columns (Voter ID, Precinct, Name, Voting Method, Date Voted, the roster's other columns), "voter records", Export Voter Roster… (its own columns, `-Roster.csv` names, no Export Options), Copy without the normalized fields, Filter and Show Duplicate Voter IDs, the Precinct report, Display Load Summary… (opened by itself when the load found something to say), and Options with the names and the zoom only. Open Voter List… now opens a second list in a new window, as Windows does, instead of replacing the first.
- **Where:**
  - `src/ui/ee_ui_voters.{h,c}`: shown columns (`tcol` / `scol`, every bridge call that takes a column), `EeUiVoters_LoadRoster` (`roster_columns`, `roster_notable`), `EeUiVoters_IsRoster`, `EeUiVoters_LoadSummary`, `EeUiVoters_AddressColumn`; the roster words in `CountText` and `ExportName`; `CellLink` takes the list; `EeUiVoters_RosterSelfTest`.
  - `src/ui/gtk/app_main.c`: `voter_window_new(app, roster)` (the roster menu), `start_load` / `open_path` / `open_roster`, `action_open_roster`, `show_load_summary`, `export_choose_file`, the roster Options; `--roster`, `--load-summary`, `--selftest-roster`.
  - `src/ui/macos/app_main.m`: `initRoster:`, `startLoad:roster:`, `rosterFailed:`, `showLoadSummary:`, `validateMenuItem:` (the shared menu bar), the roster Settings sheet; the delegate keeps every window (`addWindowRoster:`, `listWindowFrom:`, `openRoster:`).
  - `test/sample_roster.csv`, `test/sample_roster_mail.csv` (made up); `.github/workflows/election-explorer.yml` runs `--selftest-roster` on both runners.
- **Checked:** Linux and Mac, Debug and Release, no warnings. `--selftest-roster` prints the same on both, and the voter list self-tests are unchanged. Snapshots of the roster window, Load Summary, roster Options, duplicates, and a Mail Ballot filter whose export loads back as a roster. Real Travis rosters on Linux: G26 552,364 records (61 files) in 3.4 s, G24 583,202, two inputs at once 568,436, with `data_check`'s counts per method.
- **Details:** [cross-platform-design.md, "The Voter Roster window"](docs/cross-platform-design.md#the-voter-list-window-prototype-2026-11-22).

### 2026-11-24 — macOS and Linux: Open link
- **What:** Windows' Open link… in the macOS and Linux voter list window's right-click menu, after Show in Maps…: on a cell of the file's own columns whose text holds an `https://` address, it opens that address in the browser. The link is found by Windows' rule (`App_ExtractHttpsUrl`): the first "https://" in any case, up to a space, tab, line break, < > " ' ( or ), without a trailing . , ; : or ]. On the Mac an address NSURL will not take as it is is escaped first. A made-up list with links, `test/sample_links.csv`, is for trying it.
- **Where:**
  - `src/ui/ee_ui_voters.{h,c}`: `EeUiVoters_CellLink`, `selftest_links`.
  - `src/ui/gtk/app_main.c`: `on_cell_right_click` (the item), `open_link`, the `open-link` action; the right-clicked cell's text and link are freed when the window closes.
  - `src/ui/macos/app_main.m`: `menuNeedsUpdate:` (the item), `openCellLink:`.
  - `test/sample_links.csv`; `.github/workflows/election-explorer.yml` checks the self-test's link lines.
- **Checked:**
  - Builds: Linux and Mac, Debug and Release, with no warnings. `--selftest` prints the same on both platforms; the CI checks pass on Linux.
  - The self-test checks Windows' rule on made-up cells (case, trailing punctuation, parentheses, < >, "https://" alone, "http://", the Address column) and counts the 4 links in `sample_links.csv`.
  - The menu's click is for the user to try (the VM, the Mac).
- **Details:** [docs/cross-platform-design.md](docs/cross-platform-design.md), "The voter list window, prototype".

### 2026-11-24 — macOS and Linux: Export Filter and Load Filter
- **What:** Windows' Export Filter… and Load Filter… in the macOS and Linux Filter window, at the left of its bottom row as on Windows. They write and read Windows' own filter file (UTF-8 CSV or TSV, columns named by title), so a filter saved on one platform loads on the others. Windows' naming rule ("<list> Filter.filter.csv"; a name without .csv / .tsv gets ".filter.csv" or ".filter.tsv", with a question before replacing that file), its date check on load and its messages ("Loaded 1 rule. 1 rule could not be used here:", "The file holds no filter rules.", "There are no filter rules to export."). "Find", listed as still to port, was dropped: Windows' voter list window has none.
- **Where:**
  - `src/ui/ee_ui_voters.{h,c}`: `EeUiFilterFile_Name`, `EeUiFilterFile_Path`, `EeUiVoters_SaveFilter`, `EeUiVoters_LoadFilter`, `selftest_filter_file`.
  - `src/ui/gtk/app_main.c`: `fd_on_export`, `fd_save_chosen` (the replace question), `fd_on_load`, `fd_load`; the file dialogs are cancelled if the Filter window closes; `--load-filter` / `--export-filter`.
  - `src/ui/macos/app_main.m`: `EeFilterSheet` `exportFilter:`, `exportFilterTo:type:`, `loadFilter:`, `loadFilterFrom:`; the same arguments.
  - `.github/workflows/election-explorer.yml`: checks the self-test's saved-filter lines.
- **Checked:**
  - Builds: Linux and Mac, Debug and Release, with no warnings. `--selftest` prints the same on both platforms; the CI checks pass on Linux.
  - The self-test saves and loads two rules as CSV and TSV, and checks Windows' messages for a column the list lacks, a date that is not one, an empty file, a missing file and no rules.
  - Snapshots on both platforms: export to a name without an extension; load it and export it as TSV, with the same rules; the replace question leaves the file alone; a filter with a column the list lacks loads its other rule.
  - The dialogs' clicks are for the user to try (the VM, the Mac).
- **Details:** [docs/cross-platform-design.md](docs/cross-platform-design.md), "The voter list window, prototype".

### 2026-11-24 — macOS and Linux: digits of one width in the tables
- **What:** The voter list and report tables show digits of one width, as Windows' Segoe UI does, so Voter IDs, dates and counts line up. On the Mac, Voter IDs of the same length came out of different widths: San Francisco's digits are proportional. The font is the same; only the digits change.
- **Where:**
  - `src/ui/macos/app_main.m`: `listFont` and `EeReportWindow`'s font use `monospacedDigitSystemFontOfSize:weight:`.
  - `src/ui/gtk/app_main.c`: `add_table_css` (`font-feature-settings: "tnum"` on every `columnview`), and `text_width` measures with it.
- **Checked:** Linux and Mac, Debug and Release, with no warnings; the self-test unchanged. Mac snapshots of the list (100 % and 150 %) and the Precinct report: the IDs and dates line up. On Linux (DejaVu Sans, whose digits are already of one width) the list looks as before.
- **Details:** [docs/cross-platform-design.md](docs/cross-platform-design.md), "The voter list window, prototype".

### 2026-11-24 — macOS and Linux: Options
- **What:** Windows' Options in the macOS and Linux voter list window: Edit > Options… on Linux, Election Explorer > Settings… (⌘,) on the Mac. The four options are "Pre-pend normalized data for copies", "Display name in surname-first format", Zoom (50–250 %) and Map engine (Google, Bing, Apple, OpenStreetMap). They are saved for the next run under Windows' value names, in the settings file of `settings_posix.c`. Copy follows the first option. OK rebuilds the Name column on the UI thread, as on Windows, after any sort or filter in progress. Zoom sets the list's text size and scales the column widths. Show in Maps… uses the chosen map, and the voter list's right-click menu now has it on an Address cell. The Mac's voter table now has the plain style, rows from edge to edge.
- **Where:**
  - `src/ui/ee_ui_voters.{h,c}`: `EeUiOptions_*`, `EeUiVoters_SetSurnameFirst` / `_SurnameFirst`, `EeUiVoters_Load` (the name format), `EeUiReport_MapUrl` (the map), `selftest_options`.
  - `src/ui/gtk/app_main.c`: `OptionsDialog`, `show_options_dialog`, `set_options`, `apply_zoom`, `apply_names`, `show_in_maps`, `--zoom` / `--names` / `--options-window`.
  - `src/ui/macos/app_main.m`: `EeOptionsSheet`, `showOptions:`, `setOptions:save:`, `applyZoom`, `applyNames`, `showCellInMaps:`, the Settings… item, the same arguments.
  - `.github/workflows/election-explorer.yml`: checks the self-test's option lines.
- **Checked:**
  - Builds: Linux and Mac, Debug and Release, with no warnings. `--selftest` prints the same on both platforms, and the CI checks pass on both.
  - Snapshots on both platforms: the Options window; the list at 150 % and at 60 %, with the names given name first and sorted by Name.
  - Saving, in a scratch settings folder: the options read back, out-of-range zoom is clamped, and other settings are kept.
  - Dallas: the names rebuilt in 0.28 s on both platforms; the sort by Name in 4.0 s on Linux and 3.2 s on the Mac (Debug).
  - The clicks are for the user to try (the VM, the Mac).
- **Details:** [docs/cross-platform-design.md](docs/cross-platform-design.md), "The voter list window, prototype".

### 2026-11-23 — macOS and Linux: the Precinct and Address reports
- **What:** Reports > Display Precinct Report… and Display Address Report… in the macOS and Linux voter list window, as on Windows: a window each with a row per distinct value and its Number of Voters over every loaded row (a "(blank)" row for empty cells), sorted by the value (precincts as numbers) or by a heading click, Copy, and a right-click menu with Copy, Include / Exclude (rules in the voter list's filter), Show in Maps… (an address; Google Maps, Windows' default) and Export Selected… / Export All…. A report closes when its list is reloaded or its voter list window closes. Also in the GTK window: GTK's column view kept the earlier column's arrow beside a clicked heading's (seen after a duplicates view); the sorter handlers now keep only the clicked column.
- **Where:** `src/ui/ee_ui_voters.{h,c}` (`EeUiVoters_Report`, `EeUiReport_*`, `selftest_report`); `src/ui/gtk/app_main.c` (`show_report`, `ReportWindow`, `report_*`, `on_report_sorter_changed`, `export_named` / `export_delim` / `export_filters` shared with the voter list's export, `on_sorter_changed`, `show_sort_arrow`, `--report`); `src/ui/macos/app_main.m` (`EeReportWindow`, `showReport:`, `addRules:`, the Reports menu, `export_delim` / `export_type_popup` shared with the voter list's export, `--report`); `.github/workflows/election-explorer.yml` (checks the self-test's report lines).
- **Checked:** Linux Debug and Release and Mac Debug with no warnings; `--selftest` prints the same on both platforms (3 precincts and 5 addresses in `sample_voters.csv`, 5 and 7 in `sample_duplicates.csv`); `ctest` passes on Linux. Snapshots of both reports on both platforms; the exported Address report is byte for byte the same on both. Dallas: 732 precincts adding up to all 1,499,178 rows (0.2 s; the export the same on both), 779,668 addresses in 2.1 s on Linux and 1.9 s on the Mac (Debug), 1.3 s on Linux Release. The user then tried the report windows in the Ubuntu VM: they work.
- **Details:** [docs/cross-platform-design.md](docs/cross-platform-design.md), "The voter list window, prototype".

### 2026-11-23 — Linux: Remove in the Filter window
- **What:** in an Ubuntu VM the user found that Remove in the GTK Filter window did nothing. Each rule row was a check button whose label was the rule, so clicking the text toggled the rule and never selected the row; with no row selected, Remove did nothing. A row is now a check box beside a separate label: clicking the text selects the rule (and fills the fields, as before), clicking the box turns the rule on or off and selects it too, and after Remove the next rule stays selected. The Mac's rule list (a check box column beside a text column) and Windows were not affected.
- **Where:** `src/ui/gtk/app_main.c` (`fd_refresh`, which now takes the row to select; `fd_on_toggled`; `fd_on_remove`).
- **Checked:** Linux Debug build with no warnings; `--selftest` on both samples; a `--filter-window` snapshot shows the new rows. The user then tried Remove in the Ubuntu VM: it works.
- **Details:** [docs/cross-platform-design.md](docs/cross-platform-design.md), "The voter list window, prototype".

### 2026-11-23 — Linux: the voter list window tried in an Ubuntu VM; WSLg menus
- **What:** the user ran the GTK window in an Ubuntu 24.04 desktop VM (VMware) with no issues, menus included. Under WSLg its menus open behind the window from the second time on, so WSLg is not a place to try the menus and dialogs. No code change.
- **Where:** `docs/cross-platform-design.md` ("Checked by hand"), `test/README.md`.
- **Details:** [docs/cross-platform-design.md](docs/cross-platform-design.md), "The voter list window, prototype".

### 2026-11-23 — macOS and Linux: Copy, Export and duplicates in the voter list window
- **What:**
  - **Copy** (Ctrl+C / ⌘C, and the right-click menu): the selected rows, as Windows copies them. A right-click outside the selection selects that row first.
  - **Export Voter List…** (File) and **Export Selected…** (right-click): "Include normalized data fields", then a UTF-8 CSV or TSV with a byte order mark and a heading row, under the Windows names (`-All_Voters`, `-Filtered_Voters`, `-Selected_Voters`).
  - **Show Duplicate Voter IDs… / Show Duplicate Voters…** (Filter menu) and **Reset View…**, with the Windows status line ("Showing 4 duplicate Voter IDs of 9 voters"). The scan runs on the worker thread as part of the view, and sorts and filters keep it.
  - **Snapshot options:** `--duplicates ids|voters` and `--export <file>` on both platforms.
- **Where:**
  - `src/ui/ee_ui_voters.{h,c}`: `EE_UI_MARKS_*`, `ComputeView`'s `marks`, `EeUiView_Marks`, `EeUiVoters_Marks` / `HasBirthDate` / `MarksLabel` / `MarksNoneText` / `CountText`, `CopyText`, `Export`, `ExportName`; the self-test also copies and finds duplicates.
  - `src/ui/gtk/app_main.c`: `show_duplicates`, `reset_view`, `copy_selection`, `export_rows` (Export Options window), `show_sort_arrow`; the `copy`, `export`, `export-selected`, `dup-ids`, `dup-voters` and `reset-view` actions.
  - `src/ui/macos/app_main.m`: `showDuplicates:`, `copy:`, `exportRows:` (the save sheet's accessory view), `resetView:`, an Edit menu.
  - `test/sample_duplicates.csv` (made up); CI runs the self-test on it and checks both counts.
- **Checked:**
  - Debug builds, no warnings, on WSL Ubuntu 24.04 (GTK 4.14.5) and the Intel Mac; Linux Release too.
  - The self-test and snapshots give the same results on both: 4 duplicate Voter IDs and 4 duplicate voters of 9 (the twins are not), the duplicate voters within Include Precinct "101" (2 rows), and their export (BOM, heading, 2 rows).
  - Dallas `CountyWide_20261101.txt`: duplicate Voter IDs (20 rows) in 4.6 s on Linux and 3.8 s on the Mac, duplicate voters in 3.3 s and 3.2 s (Debug). Exporting all 1,499,178 rows: 10.5 s and 10.1 s (Debug), 3.9 s on Linux Release, on the UI thread as on Windows.
  - Not checked yet: the clicks (the menus, Copy's paste, the Export dialogs, the Filter window's buttons).
- **Details:** [docs/cross-platform-design.md](docs/cross-platform-design.md), "The voter list window, prototype".

### 2026-11-23 — macOS and Linux: filters and background sorting in the voter list window
- **What:**
  - **Filters, as on Windows:** Filter… (Ctrl+L on Linux, ⌘L on the Mac) opens a Filter window with the Windows layout and rules. Reset Filter clears the rules. Right-clicking a cell offers Include "value" and Exclude "value". The status line says "Filtered: 3 of 5 voters" when rows are hidden.
  - **Sorting and filtering in the background:** both run on a worker thread while the table keeps showing the old order, then the result is swapped in. Requests made meanwhile are merged. A descending sort of 1.5 million rows no longer sorts twice (5.3 s became 1.7 s on Linux, filter included).
  - **Snapshot options:** `--include` / `--exclude <column>=<value>` and `--filter-window` on both platforms, and `--sort` now on the Mac too. The GTK snapshot waits until the window has drawn the new rows.
  - **Sierra County CVRs:** the Mac reads G20 and G24 with the same records and ballots as Windows, but G22 did not finish within 4 hours. Linux reads G22 with the same 1,582 records and ballots.
- **Where:**
  - `src/ui/ee_ui_voters.{h,c}`: `EeUiRule`, `EeUiView`, `EeUiVoters_ComputeView` / `SetView`, `RuleIsValid`, `RelationName`, `TotalRows`, `IsFiltered`; the self-test also filters.
  - `src/ui/gtk/app_main.c`: `request_view` / `start_view_job` / `view_done`, the Filter window (`show_filter_dialog`, `fd_*`), `on_cell_right_click`, `snapshot_actions`. It now needs GTK 4.12 (`CMakeLists.txt`).
  - `src/ui/macos/app_main.m`: `EeFilterSheet`, `startViewJob` / `requestView`, `menuNeedsUpdate:`, the Filter menu, `takeSnapshotWhenReady`.
  - `docs/cross-platform-design.md`: the Sierra results under Vision and Tesseract, and filters in "The voter list window, prototype".
- **Checked:**
  - Debug builds, no warnings, on WSL Ubuntu 24.04 (GTK 4.14.5) and the Intel Mac.
  - `--selftest` prints the same on both. Include Precinct "101" shows 3 of 5; adding Exclude "101" shows 0; disabling it, 3 again.
  - Snapshots on both: Include "101" and Exclude PCTSPT "B", sorted by Voter ID descending, shows 2 of 5 with the arrow and the status line right. The Filter window lists both rules.
  - Dallas `CountyWide_20261101.txt`, with a filter that tests every row, then a sort: Linux 0.9 s and 1.7 s; the Mac 0.3 s and 2.6 s.
  - Not checked yet: the clicks (right-click menu; Add, Remove and OK in the Filter window).
- **Details:** [docs/cross-platform-design.md](docs/cross-platform-design.md), "The voter list window, prototype".

### 2026-11-22 — Linux: the GTK voter list window builds and works
- **What:**
  - The GTK 4 window, written with the AppKit one, now builds and runs on Linux (WSL Ubuntu 24.04, GTK 4.14.5).
  - Measured columns get more room, so addresses and names are no longer cut short.
  - `--snapshot` takes `--sort <column>[:desc]`, which sorts the way a heading click does, through the column view's sorter, so the click path can be checked without a mouse. Sorting prints how long it took.
- **Where:** `src/ui/gtk/app_main.c` (`main` argument loop, `load_done`, `on_sorter_changed`, `rebuild_columns`); `docs/cross-platform-design.md`, "The voter list window, prototype".
- **Checked:**
  - Debug build, no warnings. `--selftest test/sample_voters.csv` prints the same as on the Mac.
  - Snapshot of the sample with `--sort 1:desc`: the arrow is on Precinct, the rows are by precinct descending, and the status line says so.
  - Dallas `CountyWide_20261101.txt` (1,499,178 rows, 216 columns): loaded in 31.5 s; the heading sort took 5.3 s; 2.6 GB peak memory.
- **Details:** [docs/cross-platform-design.md](docs/cross-platform-design.md), "The voter list window, prototype".

### 2026-11-22 — macOS and Linux: the voter list window, prototype (AppKit, GTK 4)
- **What:**
  - **The UI decision:** a native UI on each platform, AppKit (Objective-C) on macOS and GTK 4 (C) on Linux, chosen by the user over wxWidgets (C++). Decision X7 of the cross-platform design now records it.
  - **The prototype:** one window that opens a voter list (File > Open, the command line, or the Finder on macOS) and loads it in the background with a progress bar. It shows the list in a table that asks only for the cells on screen. Clicking a heading sorts by that column (again to reverse); numbers and dates are right-aligned; a status line gives the counts and the sort.
  - **Checking without looking:** `--selftest <file>` loads and sorts the list without a window and prints what the window would show. `--snapshot <png> <file>` writes the window's content as a PNG and quits, which works over SSH.
  - **CI:** the Linux job installs GTK 4 and builds the window; both jobs run its `--selftest`.
- **Where:**
  - New `src/ui/ee_ui_voters.{h,c}`: a plain C bridge over `EeVoterTable` (`EeUiVoters_Load`, `Cell`, `IsNumeric`, `Sort`, `SortTo`, `SelfTest`), so the window code never includes the stand-in `windows.h`, whose `BOOL` clashes with Objective-C's.
  - New `src/ui/macos/app_main.m` (`EeVoterWindow`, `EeAppDelegate`) and `src/ui/gtk/app_main.c` (`EeRows`, a `GListModel` that makes row objects on demand; `on_sorter_changed` sorts with the engine).
  - `CMakeLists.txt`: target `ee_app`, built as `Election Explorer.app` on macOS and as `election-explorer` on Linux when pkg-config finds GTK 4.10 or later.
  - `.github/workflows/election-explorer.yml`; `docs/cross-platform-design.md` (X7, Layout, "The voter list window, prototype", next step 3).
- **Checked:**
  - **macOS** (Intel Mac mini, Debug, universal, no warnings): `--selftest test/sample_voters.csv` gives 5 rows and 24 columns, sorted by Precinct ascending, descending and ascending again. The snapshot showed the expected window. Dallas `CountyWide_20261101.txt` loads 1,499,178 rows and 216 columns in 35 s, with a 1.87 GB peak.
  - **Linux:** written but not yet built: GTK 4 is not installed in WSL yet.
- **Details:** [docs/cross-platform-design.md](docs/cross-platform-design.md), "The voter list window, prototype".

### 2026-11-22 — CI on Linux and macOS; .gitattributes
- **What:**
  - **CI:** a GitHub Actions workflow builds the engine and runs the smoke suite on Ubuntu 24.04, with Tesseract, and on an Apple Silicon Mac, with Apple Vision. It runs on each push or pull request that changes `Applications/ElectionExplorer/`. The Mac job tests the arm64 half of the universal build, which the Intel Mac mini cannot run.
  - **No Windows job:** the project needs the VS 18 (v145) toolset, which GitHub's hosted runners do not have yet. Windows stays a local build.
  - **`.gitattributes`:** line endings no longer depend on each machine's `core.autocrlf`. Text files are stored with LF and checked out with the platform's endings. Shell scripts are always LF, and the Visual Studio, MSIX packaging, `.rc` and `.ps1` files always CRLF. PDFs, images, Office files and executables are binary. No stored file changes: every text file in the index was already LF.
- **Where:**
  - New `.github/workflows/election-explorer.yml` and `.gitattributes` at the repo root.
  - `docs/cross-platform-design.md`: next steps 1, 4 and 5.
  - `test/README.md`: a CI note.
- **Checked:**
  - The workflow parses.
  - Its build and `ctest` steps pass locally with the same presets: `linux-x64-release` in WSL Ubuntu 24.04 with Tesseract, and `mac-universal-release` on the Intel Mac.
  - The workflow itself runs once pushed.
  - **Scanned results on the Mac, now complete:** all 189 files read with Apple Vision. 125 load on both Vision and Windows (Windows loads 139); 1,124 totals are equal and 388 differ, mostly in Cameron's ERM scans.
- **Details:** [docs/cross-platform-design.md](docs/cross-platform-design.md), "Known gaps and next steps".

### 2026-11-22 — Linux: the OCR smoke tests run; Tesseract reads halftone headings and small pages
- **What:**
  - **OCR smoke tests on Linux:** `hartocr`, `resglyph` and `ressos` now run and pass there. Their test pages and glyph outlines come from a TrueType font file, read and filled with no library (Liberation Sans, else DejaVu Sans). The smoke suite now runs every test on Windows, macOS and Linux.
  - **Halftone heading bands:** Tesseract took a heading band printed in halftone dots for a picture and did not read it. Such a band is now read again on its own, blurred and thresholded so the dots turn white, but only when the page's reading found no words in it. Guadalupe's 2026 Electionware reports (L26, LR26, PR26) now load on Linux.
  - **Small pages:** pages under 1,800 pixels on their long side are read at 2 or 3 times their size, and their words are scaled back. Hart's scanned CVR Report is read at 1,224 x 1,584, where Tesseract missed the heading, so Sierra County's scanned CVRs were refused.
- **Where:**
  - New `test/tdraw_ttf.c`; `test/tdraw.h` gains `TDraw_Available` (also in `test/tdraw_apple.c`).
  - `test/smoke_load.c`:
    - the OCR tests and their page helpers on every platform;
    - a skip when there is no OCR engine or no font;
    - the skip-only stubs are gone.
  - `CMakeLists.txt`: `tdraw_ttf.c` for `smoke_load` off Apple.
  - `src/platform/linux/ocr_tesseract.c`: `emit_words`, `picture_bands`, `read_band`, and the enlargement of small pages.
  - `test/README.md`, `docs/cross-platform-design.md`.
- **Checked:**
  - **Smoke suites:** Windows, Mac and Linux pass every test, the three OCR tests included.
  - **Tesseract against Windows OCR on the sample of 48 scanned files:** 47 load (was 44). 1,465 totals are equal and 50 differ (was 1,459 and 48). The one refused is Cameron's GR20 runoff summary.
    - A first version also read bands the page already read. That doubled Midland's headings and moved 45 of its counts; skipping those restored them.
  - **Sierra County's scanned CVRs on Linux:** G20 and G24 give Windows' ballot records and ballots (1,964 / 1,961 and 1,780 / 1,776). Their columns differ (31 against 35, 46 against 29), as contests OCR'd differently make columns of their own. G22 (2,109 pages) did not finish within the run's one-hour limit.
- **Details:** [docs/cross-platform-design.md](docs/cross-platform-design.md), "Tesseract OCR on Linux".

### 2026-11-22 — Linux: scanned documents read through Tesseract; glyph reports and OCR tests without GDI
- **What:**
  - **Linux OCR:** scanned documents are now read on Linux through Tesseract and Leptonica, when they are installed. Pages are prepared as for Windows OCR: decoded, made gray, scaled, capped at 10,000 pixels and turned.
  - **Where Tesseract differs from Windows OCR:**
    - It reads sideways text in place, so sideways words are left out and a page scanned sideways is turned.
    - It gives printed rules as words of spaces, which are left out.
  - **One bridge for both engines:** Apple Vision and Tesseract sit behind one plain C engine interface (`ocr_engine.h`), on which `ocr_bridge.c` implements `ocr_win.h`. The first version's `ocr_apple.c` and `ocr_vision.h` are gone.
  - **Glyph reports without GDI:** reports printed through PScript5 (Travis L22, LR22, PR22) now load on macOS and Linux. `go_draw` fills their glyph outlines with a scanline rasterizer there; Windows keeps GDI.
  - **OCR smoke tests on the Mac:** `hartocr`, `resglyph` and `ressos` draw their test pages and Arial glyph outlines with CoreGraphics and CoreText, and run on macOS. On Linux they are still skipped.
- **Where:**
  - New `src/platform/posix/ocr_engine.h` and `ocr_bridge.c`, and new `src/platform/linux/ocr_tesseract.c`.
  - `src/platform/macos/ocr_vision.m` implements `ocr_engine.h`; `ocr_apple.c` and `ocr_vision.h` are removed.
  - `src/ee_glyph_ocr.c`: `go_edge`, `go_fill` and the non-Windows `go_draw`.
  - `CMakeLists.txt`:
    - the bridge on both platforms;
    - Tesseract through `pkg-config` (option `EE_WITH_TESSERACT`), else `ocr_none.c`;
    - `test/tdraw_apple.c` and CoreText for `smoke_load` on Apple.
  - `test/smoke_load.c`:
    - Apple versions of `TPage`;
    - the Type 3 font's glyphs through `T3Glyphs` (GDI on Windows, CoreText on Apple);
    - `hartocr` checks for `EeOcr_EngineName()`;
    - the Linux skip message.
  - New `test/tdraw.h` and `test/tdraw_apple.c`; `test/README.md`.
- **Checked:**
  - **Builds:** the Windows x64 Release app with no warnings, Mac universal Debug and Release, and Linux with Tesseract 5.3.4; no new warnings.
  - **Smoke suites:** Windows passes with all OCR tests, and so does the Mac. Linux passes with the three OCR tests skipped.
  - **Travis glyph reports:** all three give Windows' totals on the Mac and on Linux (199, 6 and 18).
  - **Tesseract against Windows OCR, `data_check` with every choice's total:**
    - **Sample** (41 scanned results files and the 7 Secretary of State forms): 44 of 48 load, 1,459 totals equal and 48 differ.
    - **Refused:** three Guadalupe 2026 reports, whose halftone heading band Tesseract takes for a picture, and one Cameron summary.
    - **The rest of the scanned results files** (189): 133 of Windows' 139 load.
  - **Apple Vision on the same 189 files** (182 read so far): 124 load on both.
    - On those 182 files Vision matches Windows on 1,123 totals and differs on 341; Tesseract matches on 780 and differs on 378.
    - The differences are mostly in Cameron's ERM scans, where Windows OCR itself leaves 7.5% of rows not adding up.
  - **Speed:** with seven processes at once on 8 cores, Tesseract's OpenMP threads slowed files from 30 seconds to over 50 minutes. Batch runs set `OMP_THREAD_LIMIT=1`; `test/README.md` says so.
- **Details:** [docs/cross-platform-design.md](docs/cross-platform-design.md): "Glyph outlines without GDI" and "Tesseract OCR on Linux".

### 2026-11-22 — macOS: scanned documents read by OCR through Apple Vision
- **What:**
  - **OCR on the Mac:** scanned results reports, Secretary of State canvass forms and scanned Hart CVRs are now read on macOS through Apple's Vision framework, behind the same OCR interface as Windows OCR (`ocr_win.h`).
  - **Prepared as for Windows OCR:** each page is decoded, scaled, capped at 10,000 pixels, made gray and turned, as on Windows.
  - **Where Vision differs from Windows OCR:**
    - It skipped counts printed on an underline, so rules are whitened first.
    - Its word boxes are padded, so they are trimmed to their ink.
    - Its newest text model (revision 3) dropped letters on some scans, so revision 2 is used while macOS offers it.
    - It reads sideways text in place, so those lines are left out and a page scanned sideways is turned until it reads well, as on Windows.
  - **Engine name:** load notes and messages now name the engine in use ("Windows OCR", "Apple Vision") through new `EeOcr_EngineName()`. The Windows text is unchanged.
  - **Linux:** no OCR yet; scanned documents are still refused there.
- **Where:**
  - New `src/platform/macos/`:
    - `ocr_apple.c` implements `ocr_win.h`;
    - `ocr_vision.m` is the Vision code (Objective-C, ARC);
    - `ocr_vision.h` is the plain C bridge between them.
  - `CMakeLists.txt`: Objective-C and the Vision, CoreGraphics, ImageIO and Foundation frameworks on Apple; `ocr_none.c` elsewhere.
  - `src/ocr_win.{h,c}` and `src/platform/posix/ocr_none.c`: `EeOcr_EngineName`.
  - `src/ee_results_ocr.c` and `src/hart_cvr.c`: five messages name the engine.
  - `test/smoke_load.c`: on macOS and Linux, `hartocr`, `resglyph` and `ressos` say they are skipped because their test pages are drawn with GDI. `test/README.md` says so too.
- **Checked:**
  - **Builds:** Windows x64 Release app with no warnings. Mac Debug and Release (universal) with no new warnings. Linux with no new warnings.
  - **Smoke suites:** Windows passes, including all three OCR tests. Mac and Linux pass with those three skipped.
  - **Windows OCR against Apple Vision, `data_check` with every choice's total:**
    - **The 8 Secretary of State forms:** every count equal.
    - **41 other scanned results files:** 38 load on both. The 3 that do not are Travis's PScript5 reports, whose glyph drawing (GDI) is not ported.
    - **Totals:** 1,182 equal under the same names and 27 differ. Under names the two engines OCR'd differently, 234 more are equal and 35 differ. The differences are in poor scans (Bowie 2026 unofficial, Cameron's ERM precinct reports), where both engines misread.
    - **Not yet run on the Mac:** the other 139 Cameron files and the three Sierra County scanned CVRs, about 12,000 pages.
- **Details:** [docs/cross-platform-design.md](docs/cross-platform-design.md), "Apple Vision OCR on macOS".

### 2026-11-22 — macOS: the engine and its tests build and pass on a Mac
- **What:**
  - **Build:** the engine and the console tests now also build and pass on macOS, on an Intel Mac mini running macOS 15 (Apple clang 17, Xcode). The `mac-universal-*` CMake presets build universal binaries (Intel and Apple Silicon) with no source changes.
  - **Real county files:** `data_check` gives the same output on the Mac as on Windows for every county data file that does not need OCR.
  - **Voter-list checksum:** `data_check voters` now also prints `cells_fnv`, a checksum of every cell (FNV-1a 64 over each cell's UTF-8). Two builds' readings of a voter list can be compared without printing any of it.
- **Where:**
  - `test/data_check.c`: `do_voters` prints `cells_fnv`; the usage comment says so.
  - `docs/cross-platform-design.md`: status, new "macOS (2026-11-22)" section, next steps (the macOS build is done; the stale `data_check` `%lu` item is gone).
- **Checked:**
  - **Smoke suite:** `smoke_load` passes in Debug and Release on the Mac, and `ctest` passes. The Debug output is identical line for line to Linux's. `hartocr`, `resglyph` and `ressos` are skipped (no OCR engine yet). Only the arm64 half is untested: an Intel Mac cannot run it.
  - **Copied data:** SHA-256 of all 16,743 data files on both machines. After 45 text files whose copy had turned CRLF into LF were copied again with `scp`, every file was identical.
  - **`data_check`, Windows against Mac, on 16,741 files** (all but `_Other-2022 Primary`):
    - identical on all 137 audit logs, 12,074 rosters and 61 voter lists (cell checksums included), on 171 of 174 CVRs and on 4,058 of 4,295 results files;
    - every other file needs OCR: 233 the Mac refuses for lack of it (Windows loads 183), and 7 Secretary of State forms with a Paper Capture text layer, which fall back to their earlier refusal.
  - **Windows:** `data_check` builds with no warnings.
- **Details:** [docs/cross-platform-design.md](docs/cross-platform-design.md), "macOS (2026-11-22)".

### 2026-11-22 — Texas Secretary of State canvass reports (scanned) load
- **What:**
  - **The form:** the canvass report a county files with the Secretary of State, printed, signed and scanned. It gives county totals only: the voters voted, provisional votes, then ballot measures (FOR / AGAINST) and contests of candidate, party and votes. It is now read by OCR.
  - **Eight files load that were refused:**
    - Brazos G25, the only whole-county G25 result Brazos posted: 17 measures and 34 counts.
    - Angelina G25 (two copies), Angelina G24 (23 pages, 23 contests), and Henderson G20, G21, L22 and S21 (August 31).
  - **Format:** shown as "Texas SOS canvass report (PDF)".
  - **Scans with an OCR text layer:** five of the files are scans that Acrobat's Paper Capture gave a text layer with letters doubled and numbers on the wrong rows. When such a file's text is no report Election Explorer knows, its page images are now read by OCR for this form. Any other such scan is refused as before.
  - **Load Summary:** rows OCR could not read (a lone faint "0" or "1"), which show as 0. Also contests with more votes than voters voted.
  - **What the form says is kept:** Henderson's G21 form gives the county's registered voters (56,413) as its "Total # of Voters Voted".
- **Where:**
  - `src/ee_results_ocr.c`:
    - new `ro_sos_*` functions read the form: the heading, the fixed columns, rows across pages, and a measure's wording skipped;
    - `ro_sos_deskew` takes out a scan's slope, and the grouping is split out of `ro_build_rows` into `ro_group_rows`;
    - a page with rows missing their count is read again at 1.6x;
    - `EeRocr_Parse` checks the first three pages for the form;
    - new `EeRocr_ParseSosCanvass` (`src/ee_results_ocr.h`) reads only this form.
  - `src/ee_results_pdf.c`: new `rp_ocr_layer`; `EeRpdf_ParseEx` turns to `EeRocr_ParseSosCanvass` for a Paper Capture scan it cannot read.
  - New `EE_RPDF_SOS_CANVASS` (`src/ee_results_pdf.h`) and `EE_RES_FMT_SOS_CANVASS` (`src/ee_results.{h,c}`).
  - `src/pdf_reader.c`: `EePdf_GetPageImage` takes the largest image inside a form XObject (Brazos's scan is drawn through one).
  - `test/smoke_load.c`: new `test_results_sos` (tag `ressos`) and `tpdf_write_paper_capture`; `test/README.md`.
- **Checked:**
  - **Smoke suite:**
    - Windows x64: passes, including `ressos` (a GDI-drawn form loaded as a plain scan and as a Paper Capture file).
    - Linux: passes with no warnings; `ressos` is skipped there (no OCR yet).
  - **Against the scans:** every count of Brazos G25, Angelina G25 and Henderson G21 and S21.
  - **Against the counties' own reports:**
    - Henderson L22: its 4 counts equal the official summary's.
    - Henderson G21: the official report's text agrees where it can be read.
  - **Counts not read:** Angelina G24 misses 3 lone write-in zeros and Henderson G20 misses 6 write-in counts; the Load Summary says so.
  - **Old and new `data_check` builds:**
    - **The 30 Paper Capture results PDFs and Angelina's G24 scan:** only the 8 forms change.
    - **The 27 files whose page image now reads differently** (Collin, Ellis, Travis PR20; text pages): all load as before.
- **Details:** [docs/election-results-design.md](docs/election-results-design.md), "Texas Secretary of State canvass reports".

### 2026-11-22 — Brazos vote-center precinct reports load as one election
- **What:**
  - **Titles:** Brazos's "accessible" Hart precinct reports draw a wrapped contest title as pieces on one line: the first piece at the margin, and every other piece from the point where the first one ends. The words split at places that differ from file to file ("COMMISSIONER OF THE GENERAL LAND O FFICE - Republican Pa rty"), so each vote center's file named the same contest differently. Those pieces now join into the whole title. Its party suffix then reads too, so the title is "REP COMMISSIONER OF THE GENERAL LAND OFFICE".
  - **Vote centers added up:** each of these files holds only the ballots cast at one vote center, yet lists every contest. Loading several used to cross-check them against each other, which gave spurious "votes here" issues and repeated contests. Now Hart precinct reports of one election whose headings name different places ("Arena Hall ED Precinct Report"), with the same county-wide registered voters and mostly the same contests, are added together:
    - choice totals, precinct counts, over/under votes and ballots are summed;
    - a precinct in several files keeps its registered voters;
    - two reports naming the same place are snapshots and stay separate elections.
  - **Brazos P26, 28 files:** 1 election of 98 contests, 209 choices and no issues (was 1,448 contests, 2,648 choices, 2,229 issues). Ballots are 12,570, the files' sum.
  - **Brazos G25, 20 files:** 26 contests and no issues (was 404 contests, 194 issues).
  - **Coverage:** these files are not the whole county; the P26 cumulative report has 32,143 ballots. Loaded with them, it reports those differences.
- **Where:**
  - `src/ee_results_pdf.c`:
    - `rp_join` joins a piece drawn from the same point as a piece that already went on;
    - new `ht_place` (called from `ht_heading`) reads the place into new `EeRpdfDoc.place` (`src/ee_results_pdf.h`).
  - `src/ee_results.c`:
    - `ResBuilder.place` and `Parsed.places` carry the place;
    - new `places_apart` decides, in `combine_split`;
    - `combine_into` takes an `add` flag and calls new `res_feed_sum`;
    - new `feed_counts` is shared with `res_feed`.
  - `test/smoke_load.c`: new `test_results_hart_places` (tag `reshartplace`); `test/README.md`.
- **Checked:**
  - **Smoke suite:** passes on Windows x64 Release, including `reshartplace`. It covers a title split mid-word two ways, two places' reports summed, and a same-place copy kept apart.
  - **Brazos totals:** for P26 and G25, every choice total of the combined load equals the sum of that choice over the files loaded alone. Each file alone still has 98 (P26) or 26 (G25) contests and 209 or 51 choices.
  - **`data_check` sweep, old vs new:** run on all 2,101 `Election_Results` PDFs.
    - **Each file alone:** 1,698 load, as before. Only the 27 Brazos P26 vote-center files change, and only in their titles.
    - **Each county's loadable files of one election, together (350 sets):** only Brazos G25 and P26 change. A Cameron P22 set that timed out on the old build in the sweep gives the same output on old and new when run alone. The final build matches on all 350 sets.
- **Details:** [docs/election-results-design.md](docs/election-results-design.md), "One election from several files", Brazos vote centers.

### 2026-11-21 — macOS / Linux: the engine and its tests build and pass on Linux
- **What:** Step 1 of porting to macOS and Linux.
  - The engine (everything but the Win32 UI) and the console tests `smoke_load` and `data_check` now build with CMake on Linux. The same presets cover macOS, which is not yet tried.
  - The engine sources keep their Win32 calls. A stand-in `windows.h` / `strsafe.h` / `intsafe.h`, used only by that build, supplies them.
  - Wide strings hold UTF-16 units on every platform, and printf follows MSVC's `%s` rules.
  - Settings go to a text file. OCR reports "not available" for now.
  - The Windows build and app are unchanged, apart from the fixes below.
- **Fixed on Windows too:**
  - Brazos's "accessible" Hart precinct reports had scrambled wrapped contest titles, which split one contest into several. `rp_item_cmp` and `rp_ptr_x_cmp` left pieces drawn at the same point in whatever order the sort chose; they now keep the drawn order.
  - In `ee_results_ocr.c` `ro_pre_key`, `key[o++] = …key[o - 1]…` read and incremented `o` in one expression, an order C leaves undefined. It is now two statements.
  - Audit-log error messages now take the file name after `/` as well as `\`.
- **Where:**
  - New:
    - `CMakeLists.txt` and `CMakePresets.json`.
    - `src/platform/posix/`: `include/windows.h`, `strsafe.h`, `intsafe.h`, `ee_port.c`, `settings_posix.c`, `ocr_none.c` and `wmain_posix.c`.
  - Changed:
    - `src/ee_results_pdf.c` (`rp_drawn_order`, `rp_item_cmp`, `rp_ptr_x_cmp`);
    - `src/ee_results_ocr.c`;
    - `src/ee_audit.c` and `src/ee_audit_hart.c` (name helpers);
    - `src/ee_glyph_ocr.c` (`go_draw` returns FALSE off Windows);
    - `test/smoke_load.c`: the UTF-16 fixture is written unit by unit; `hartocr` and `resglyph` are skipped off Windows;
    - `test/data_check.c` (`base_name`, `%lu` casts);
    - `test/README.md`.
- **Checked:**
  - **Linux:** WSL Ubuntu 24.04, GCC 13, Debug and Release.
    - `smoke_load` passes. Its output is identical to Windows' except `hartocr` / `resglyph`, which are skipped.
  - **Windows:**
    - x64 and ARM64 Release build clean.
    - `smoke_load` passes, including both OCR tests.
  - **`data_check`** was run on old Windows, new Windows and Linux for every file the 2026-11-17 backup plan loads (voter lists excluded):
    - **Results, CVRs, audit logs:** 4,022 files. Windows and Linux agree except 179 scans that need OCR.
    - **Rosters:** 7,917 files. Windows and Linux agree on all of them.
    - **Old vs new Windows:** they differ only on the 27 Brazos accessible reports.
- **Details:** [docs/cross-platform-design.md](docs/cross-platform-design.md). It covers the decisions X1–X7, the platform layer's rules, and the next steps: macOS build, OCR engines, wxWidgets UI, CI, `.gitattributes`.

### 2026-11-18 — Window menu and the Windows… dialog
- **What:** a **Window** menu between Compare and Help in every window that has a menu bar. It
  numbers the open Election Explorer windows, most recently used first (so the current window is
  1 and the one you came from is 2), and a number — or Alt+W then the digit — brings that window
  to the front. The numbers are positions, so closing a window renumbers the rest; past ten
  windows the menu points at **Windows…**. The menu also cascades, tiles horizontally or
  vertically, minimizes all, and closes all windows of one type or all but the current one
  (asking first before it closes more than one). **Windows…** opens a resizable, sortable list of
  every open window: Name, Path (the folder of its first file), Type (Voter List, Voter Roster,
  Cast Vote Record, Election Results, Audit Logs, Report, Comparison), that file's Size and
  Modified time, and the Records loaded. A Find box narrows it; Activate brings a window forward
  and closes the dialog; Close window(s) closes every selected window and stays open; closing the
  window it was opened from closes the dialog too; OK just closes it. Right-clicking a row offers
  the same actions plus Close All of that row's type, Close All But This, and Copy Path (the full
  path of the window's file, to the clipboard). The dialog's size, position and column widths are
  remembered between runs. Report and comparison windows are listed under their own types and
  report the file of the window they belong to. New **Help → Managing Windows** in each Help menu.
- **Where:** `main.c` new "Window list" section (`EeWin_Describe`, `EeWin_Collect`,
  `EeWin_ShortTitle`, `EeWin_BuildWindowPopup`, `EeWin_OnCommand`, `EeWin_Arrange`,
  `EeWin_CloseSet`, `WinListWndProc`, `EeWin_ShowDialog`, `k_HelpWindows`), the `&Window` popup in
  `App_CreateMenu` / `App_CreateRosterMenu` / `App_CreateCvrMenu` / `App_CreateResultsMenu` /
  `App_CreateAuditMenu` / `App_CreateResCompareMenu`, two lines in each of the five window procs'
  `WM_INITMENUPOPUP` / `WM_COMMAND`, `App_RouteDialogMessage`, the new class in `wWinMain`, and a
  `load_path` field on `CvrWindow` / `ResultsWindow` / `AuditWindow`; `resource.h` `IDM_WINDOW_*`,
  `IDM_HELP_WINDOWS`, `IDC_WINLIST_*`; `settings.{c,h}` `winlist_x/y/w/h` and `winlist_cols[6]`;
  `test/smoke_load.c` `test_settings_roundtrip`.
- **Checked:** Release x64 and ARM64 build clean at /W4 with no warnings; the full smoke suite
  passes, including the settings round-trip extended for the dialog placement and the six column
  widths. The live feature was driven from another process against the Release x64 build: the menu
  bar reads File | Edit | Filter | Reports | Compare | Window | Help; the rebuilt popup reads
  Windows…, the numbered current window (check-marked), Cascade / Tile / Minimize All, and the two
  close-many items (Close All But This greyed with one window open); with a voter list, voter
  roster, CVR, election results window and a precinct report open, the dialog listed all five with
  the right Type and with Path, Size and Modified matching `Get-Item` on each file, and Records
  matching each window's own status bar; Find narrowed 5 rows to 1; Close window(s) closed one
  window and kept the dialog open, asked "Close 2 Election Explorer windows?" for two, and closed
  the dialog along with the window it was opened from; Cascade, the tiles and Minimize All moved
  the windows and a numbered item restored and activated one.
- **Details:** [docs/window-management-design.md](docs/window-management-design.md).

## 1.6.1.0 (submitted 2026-11-15)

New in 1.6.1: ES&S batches deleted at the scanner, Verity Build logs, Verity logs printed again from a
browser, Results Compare title and choice pairing, "PERMANENT VUID", Collin / Fort Bend / Bexar
roster fixes.

### 2026-11-15 — 1.6.1.0: help, version, release notes, Store bundle
- **What:** version 1.6.1.0. Help → Loading in the audit window says a Verity report printed again
  from a web browser loads, and no longer names a county ("some counties post it with an XML
  signature"); Help → Reports lists the VerityBuild log's official ballots printed after Election
  Day among Hart's Notable Events. RELEASES.md 1.6.1.0 "What's new" note (1,051 of 1,500
  characters). STORE-LISTING.txt names Verity Build logs, browser reprints and batches deleted at
  the scanner.
- **Where:** `main.c` `k_AudHelpLoading`, `k_AudHelpReports`; `res/ElectionExplorer.rc`,
  `res/app.manifest`, `ElectionExplorer.Package/Package.appxmanifest`; `RELEASES.md`,
  `STORE-LISTING.txt`; `../SESSION-HANDOFF.md`.
- **Checked:** bundle `ElectionExplorer.Package_1.6.1.0_x64_arm64_bundle.msixupload` (6.4 MB) built
  with `/t:Rebuild` after clearing the package's `bin`, `obj` and `BundleArtifacts`; bundle and both
  packages `WheelGroupTech.ElectionExplorer` 1.6.1.0, both EXEs 1.6.1.0 with the new help text;
  19 logo images and only runFullTrust in each package. Release x64 and ARM64 build clean. The
  smoke suite does not build `main.c`; nothing it covers changed since its full pass on dd12f1b.

### 2026-11-14 — Audit logs: Hart Verity reports printed again from a browser
- **What:** a Verity audit log report printed again through a web browser now loads. Hays County's G26
  VerityCount log is a Firefox (Skia) reprint, and 1.6.0.0 rejected it as "not a Hart Verity audit
  log report". In that file each glyph is its own text run and no spaces are drawn, and "Component:"
  is joined to its value. The Hart reader now rebuilds the words: on a page where most runs are single
  characters, it joins glyphs along a line by their widths. A gap over 0.15 em is a space; 0.6 em or
  more starts a new run. It also accepts "Component: VerityCount 2.7.5" as one run.
- **Where:** `src/ee_audit_hart.c` `hv_collect` (glyph joining, `hv_one_char`), new `hv_component`,
  used by `hv_header`, `AuHart_IsReport` and `hv_page_rows`.
- **Checked:**
  - **Hays G26:** 3,018 rows with no row numbers missing, equal in every field to an independent
    PyMuPDF column reading. The official task replays to 120,880 ballots, the official ballots cast.
  - **Regression:** all 35 other audit log sets (Travis, Dallas, Hays, Parker, Burnet) give identical
    events, copies checks and notes against HEAD.
  - **Smoke test:** `hartaud` writes the Verity fixture a glyph at a time (helper `hva_count_pages`,
    `g_rpdf_glyphs`, `g_tpdf_widths`) and gets the same 12 events. The full suite passes.
- **Commit:** dd12f1b
- **Details:** the review `State_Election_Info/Texas_Election_Info/Hays_County_G26_Audit_Log_Review_2026-11-14.md`.

### 2026-11-13 — Voter lists: "PERMANENT VUID (SC91)" is the VUID
- **What:** a voter list whose Voter ID column is titled "PERMANENT VUID (SC91)" (Travis County's TEAM
  FPCA spreadsheet of federal voters not intending to return) now loads with that column as the VUID,
  so it compares with a roster. Before, the file loaded with no Voter ID.
- **Where:** `src/voter_table.c` `classify_field` ("PERMANENTVUID", "PERMANENTVUIDSC91").
- **Checked:** the county's `2026 TEAM Spreadsheets - FPCA.csv` loads 1,449 rows. Smoke test `fpca`
  (FPCA layout with a redacted DOB); full suite passes.
- **Commit:** c83193f

### 2026-11-13 — Results Compare: contest titles with words added at the end
- **What:** a contest left unpaired pairs with one whose title is its own plus words at the end,
  when their choices agree and the pairing is unique (Dallas G24's CVR "State Senator, District 23
  State" = results "State Senator, District 23"; "… District 13- Unexpired Term" = "… Unexpired").
  Exact titles pair first. Help → Compare says so.
- **Where:** `src/ee_results.c` `EeResults_Compare` (two pairing passes, `apair`),
  `cmp_title_extends`, `cmp_choices_agree`, `cmp_title_fits`; `src/ee_results.h` comment;
  `main.c` `k_ResHelpCompare`.
- **Checked:** CVR ↔ results sweep of the 50 cross-checked elections (before vs after): only
  Dallas changes. G24 pairs its two contests (now 188 totals match, none on one side only); P26
  pairs "Dem Member, State Board of Education, District 9" with the CVR's "DEM Member, State Board
  of Education, District 9 Dem District 09" and a Justice of the Peace contest likewise (equal
  counts). The other 114 results groups are identical. Smoke test `rescmpgroup` (title cases added); full suite passes.
- **Commit:** 7748a0d
- **Details:** [Step 8, "Contest titles with words added at the end"](docs/election-results-design.md#step-8--ess-and-hart-results-report-pdfs-done-2026-10-26)

### 2026-11-13 — Results Compare: same-named choices summed, "For (A Favor)" = "For"
- **What:**
  - Compare sums a contest's choices of the same name as one choice (totals, vote types,
    precincts). Dallas's Clarity results list each CFBISD at-large candidate twice; the CVR once.
  - The Clarity summary.csv reader keeps a repeated choice name in its contest when its percentage
    still fits under 100 (it had split that contest in five).
  - Choices left unpaired pair when their names differ only by a parenthesis or "NP" at the end
    ("For (A Favor)" / "Against (En Contra)" vs a CVR's "For" / "Against"), when the pairing is
    unique. Help → Compare says so.
- **Where:** `src/ee_results.c` `cmp_contests`, `cmp_precincts`, `cmp_choice_groups`,
  `cmp_group_sum`, `cmp_group_cell`, `cmp_choice_core`, `cmp_choice_loose`, `sum_sink`
  (summary.csv contest split); `src/ee_results.h` `EeResults_Compare` comment; `main.c`
  `k_ResHelpCompare`.
- **Checked:** Dallas L26 CVR ↔ each of its four results files: 330 contest totals match, 3
  differ (Wilmer Council, a real count difference), none on one side only (before: 144 match, 368
  one side only). Of 497 summary files only five Dallas ones load differently, now with their
  detail.xml's contest count (L24's stays split by its own figures). CVR ↔ results sweep of the 50
  cross-checked elections (old vs new build): only Dallas changes, L26 as above and G24's
  propositions (113 → 188 match, one-side-only 156 → 6, no new differences); the other 112
  results groups are identical. Smoke test `rescmpgroup`; full suite passes.
- **Commit:** 03552f2
- **Details:** [Step 8, "Same-named choices and translated choice names"](docs/election-results-design.md#step-8--ess-and-hart-results-report-pdfs-done-2026-10-26)

### 2026-11-12 — Audit logs: scanner-deleted batches, lines lost at a page break, Verity Build logs
- **What:**
  - ES&S "Committing Machine Deleted Batch" events now remove ballots. A batch deleted at the
    scanner (and logged when that scanner's next media is loaded) is taken out of the session's
    count. Travis G26 had counted 367 ballots too many.
  - Copies Check: an event printed with a line of text lost at a page break is matched to its
    whole printing in another copy, instead of being counted missing (Travis G26 11/10 Election
    log, pages 696–697).
  - Hart Verity Build logs ("Build 2.5.0" in Verity 2.5, Hays G24) load as their own log instead
    of being refused, with a new Notable Events category "Official ballots printed after Election
    Day" (likely ballot-board remakes).
- **Where:**
  - `src/ee_audit.{c,h}`: `EE_AUDIT_BATCH_DELETED`, `EeAuditBatch.deleted`,
    `EeAuditAccounting.deletions` (`EeAuditDeletion`: scanner serial, media, poll ID, the load it
    came in, the batch removed, a possible rescan); `au_pair_partial`,
    `EeAuditMerged.partial`, `EeAuditCopyCheck.incomplete`; log kind `EE_AUDIT_HART_BUILD` (6),
    `EE_AUDIT_NLOGS` 6.
  - `src/ee_audit_hart.c`: accepts "VerityBuild" and "Build <version>" components.
  - `main.c`: Ballot Batches status "Deleted at the scanner"; Ballot Accounting summary line,
    "Deleted Batches" tab (ES&S) and "Deleted at Scanner" column on Poll Places; Notable Events
    category "Batches deleted at the scanner" (Review); Copies Check "Printed Incomplete" column;
    View → Log → VerityBuild and a VerityBuild column in Users and Workstations.
- **Checked:**
  - Travis G26 replays to 553,862 with the 11/10 7:17 PM log and 554,229 (mail 19,373) with the
    11/11 log, each equal to the results at the time. Each deleted G26 batch is matched to its
    rescan.
  - Across all 14 ES&S elections, only Travis G26 (13 Machine Deleted commits, 5 with ballots) and
    Travis PR20 (1) have deletions; the other 12 replay as before. The 22 Dallas tabulator logs
    have none.
  - G26's merged Election log has 150,221 events and 0 missing in every copy. Hays G24 Build log:
    12,129 rows, numbering complete; 43 printings, 88 official ballots on 11/12/2024.
  - Smoke tests `auditacct`, `auditnote`, `auditpart`, `auditbuild`. Accounting, copies-check and
    notable-events regressions over every log set in `Audit_Logs/` (only G26 and PR20 change).
    Debug/Release x64 and ARM64 builds clean.
- **Commit:** 7592215
- **Details:** [Batches deleted at the scanner](docs/audit-log-design.md#batches-deleted-at-the-scanner-done-2026-11-12),
  [Rows printed with text lost at a page break](docs/audit-log-design.md#rows-printed-with-text-lost-at-a-page-break-done-2026-11-12),
  [Verity Build logs](docs/audit-log-design.md#verity-build-logs-done-2026-11-12)

### 2026-11-05 — Roster loader: Collin's combined list and Fort Bend's mail file names
- **What:**
  - Collin's post-election `voters-through-november-3-2026.xlsx` names no method in its file
    name: its `VotedPhase` column ("Early Voting" / "Election Day") now gives the method, and
    VoteType "Provisional" still wins. Before, 449,586 regular rows loaded with no method.
  - Fort Bend's 2024 mail lists (`EV-BBM-<m>-<d>.pdf`) loaded as early voting in person: a file
    name's "BBM" now wins over an earlier EV/ED.
- **Where:** `src/voter_roster.c` (`HeaderMap.phase`, `method_from_name`).
- **Checked:** Collin 453,115 rows = 372,750 early + 76,836 Election Day + 3,529 provisional, equal
  to an independent count; the 50 counties' current files otherwise unchanged. Smoke test
  `counties`.
- **Commit:** 1d89b74, 878e82c
- **Details:** [Early voting update](docs/voter-roster-county-survey.md#early-voting-update-2026-10-20)
  ("Collin's combined list"), [Past elections](docs/voter-roster-county-survey.md#past-elections-p24-g24-p26-2026-11-05)

### 2026-10-30 — Roster loader: Bexar's spaced file-name date
- **What:** Bexar's 10/29 in-person file names its date "2026 - 10 - 29"; it is now read, so its
  40,159 rows get a Date Voted. Committed after 1.6.0.0 was submitted.
- **Where:** `src/voter_roster.c` `find_date_numeric`.
- **Checked:** only this file name among the roster files and ZIPs has the form. Smoke test
  `county50`.
- **Commit:** f229193
- **Details:** [Bexar's and Travis's October 29-30 file names](docs/voter-roster-county-survey.md#bexars-and-traviss-october-29-30-file-names-2026-10-30)

## 1.6.0.0 (submitted 2026-10-30)

New in 1.6: audit logs (ES&S Electionware and Hart Verity), Dominion and scanned results, Hart HVS
CVRs, multi-card CVR ballot counts. Submission recorded in 8665a4b.

### 2026-10-30 — Compare pairs primary contests by party; Travis's second roster corrections
- **What:**
  - Results Compare pairs primary contests named with their party another way: Clarity combined
    primaries (party="REP" on the choices), "REP X" (Hart CVR) and "X - Republican Party"
    (Electionware). A slash counts as a word break in names ("Trump/JD Vance").
  - Voter rosters rank corrections by revision: `_UPDATED_2` replaces `_UPDATED`, and "(UPDATE)"
    is read as a correction. Travis's G26 10-30 ZIP no longer lists 911 mail voters twice.
- **Where:** `src/ee_results.c` `EeResults_Compare`, `cmp_party_title`, `EeResults_NamesMatch`;
  `src/voter_roster.c` `parse_source_name`.
- **Checked:** Tarrant P26 pairs all 677 contest totals (all equal), PR26 40, P24 458. Smoke tests
  `rescmpparty`, `rosterrev`.
- **Commit:** 2bf4d46
- **Details:** [Step 8, "Primary contests named with their party another way"](docs/election-results-design.md#step-8--ess-and-hart-results-report-pdfs-done-2026-10-26)

### 2026-10-30 — Hart Verity precinct reports by precinct; Angelina's two-page-wide roster PDF
- **What:**
  - Hart Verity precinct reports load by precinct and vote type. They had been read as cumulative
    reports, so every precinct's contests became contests of their own (Burnet G25: 345 contests
    instead of 19). 2020's two-line table heading is read too.
  - Hart number pieces drawn from one point or touching join into one number (McLennan 2023).
  - Angelina's 10/29 roster, printed two pages wide with no title row, loads: each row on page p is
    joined with the line at its height on page p + half.
  - Also adds the data backup and load-check tools under `test/` (`data_check.c`,
    `backup_data.py`).
- **Where:** `src/ee_results_pdf.c` (`ht_precinct_line`, `rp_contest`,
  `EE_RES_FMT_HART_PCT_REPORT`); `src/voter_roster.c` `read_pdf_halves`.
- **Checked:** found by the backup cross-check: 162 reports of nine counties; each gives the same
  choice totals as a cumulative or canvass report of the same election. Old vs new reader on all
  893 Hart results files (only intended changes) and 371 roster PDFs (only Angelina 10/29: 1,368
  records, all dated). Smoke tests `reshartpct`, `rosterhalves`.
- **Commit:** 17ef272
- **Details:** [Step 8, "Precinct report (1.6)"](docs/election-results-design.md#step-8--ess-and-hart-results-report-pdfs-done-2026-10-26),
  [Angelina's October 29 layout](docs/voter-roster-county-survey.md#angelinas-october-29-layout-2026-10-30)

### 2026-10-30 — Hart Verity audit logs (VerityCount, VerityCentral, VerityData)
- **What:** Hart Verity "Audit Log Report" PDFs (and a county ZIP of them) load into the Audit Log
  window, one election per county and date. Ballot accounting counts each task's vDrive reads;
  test tasks are told by name (a setting); Central "CVRs written to vDrive" are matched to Count
  reads. Notable events add Central → Count transfer differences, manual vote records, overrides,
  rejected vDrives and registered-voter updates. The Ballot Reconciliation shows the log's print
  time and newest event beside the results file's timestamp. User decisions H1–H5.
- **Where:**
  - New `src/ee_audit_hart.{c,h}` (reader: detection by title / "Component: Verity…", columns by
    x, rows by row number, repeated rows at a page top skipped).
  - `src/ee_audit.{c,h}`: log kinds `EE_AUDIT_HART_COUNT/_CENTRAL/_DATA`, `logs[EE_AUDIT_NLOGS]`,
    `au_load_zip`, `EeAudit_HartAccounting`, `EeAudit_HartNotable`, `EeAudit_SetTestTaskWords` /
    `EeAudit_IsTestTask`.
  - `settings.{c,h}`: `AuditTestTaskWords` (default "LAT, L&A, Test, Training, Logic"), set in the
    audit window's Edit → Options.
  - `main.c`: View → vDrive Reads; Ballot Accounting tabs Tasks / Polling Places / Vote Types /
    Central Transfers; Hart columns.
- **Checked:** all 19 files read with complete row numbering. Official task totals equal the
  results: Burnet P26 12,585, Parker G24 91,317, L25 8,746, L26 2,425, P26 33,642. Burnet P26's
  Central → Count 536 vs 524 is flagged; Parker P26's hour-behind "vDrive saved" rows show as a
  clock anomaly. ES&S regression identical for 13 elections. Smoke test `hartaud`; Release x64 and
  ARM64 clean.
- **Commit:** b501d63
- **Details:** [Hart Verity audit logs](docs/audit-log-design.md#hart-verity-audit-logs-16-done-2026-10-30)

### 2026-10-30 — Hart HVS "Votes by Precinct" CVR reports
- **What:** Hart Voting System (HVS 6.x, before Verity) CVRs published as a "Votes by Precinct"
  PDF, one ballot per page, load as a CVR (Burnet 2024). Three printings are read by one reader;
  contest titles cut short at a fixed width are completed by ballot order. Results Compare matches
  "9-MFISD" = "9 - MFISD" and names that differ only by spaces beside a slash. A Hart primary
  report with no party in its headings takes it from the candidates or the file name.
- **Where:** new `src/hart_hvs.{c,h}`; `src/hart_cvr.c` (detection, `HartOcrStore` passes, key
  columns Report Page / Precinct / Party / Voting Type); `src/ee_results.c` `hart_primary_party`,
  `EeResults_MatchPrecinctName`, `EeResults_NamesMatch`.
- **Checked:** G24 pairs every contest and choice in 23 of 23 precincts; cells are 1–7 votes below
  the canvass (ballots counted after the report was printed), never above. P24 and PR24 likewise.
  G24 early voting: 47,164 cut titles completed. Smoke tests `hvspdf`, `reshart1`.
- **Commit:** 2c0fbd3
- **Details:** [Hart HVS "Votes by Precinct" report](docs/cvr-design.md#hart-hvs-votes-by-precinct-report-hart_hvsc-added-2026-10-30)

### 2026-10-30 — Rosters: mail lists with a certificate number instead of the VUID (Webb)
- **What:** Webb's mail list gives the county's ballot certificate number, not the VUID. A
  "Certificate" title beside a received-date title, with no Voter ID title, now marks the header;
  voters load with a blank Voter ID and a Certificate column, and the load summary names the file.
- **Where:** `src/voter_roster.c` `note_cert_title`; `main.c` help text.
- **Checked:** 52 records = the 52 numbers in the PDF. Re-reading 34 counties changed only Webb.
  Smoke test `county1028`.
- **Commit:** 5ed8228
- **Details:** [Early voting update](docs/voter-roster-county-survey.md#early-voting-update-2026-10-20)

### 2026-10-29 — Scanned and ASCII85 results PDFs (OCR for ES&S scans)
- **What:** results PDFs that were refused now load: text PDFs behind ASCII85 / ASCIIHex filter
  chains (Cameron's ReportLab reports), files with scanned cover pages (Liberty L24), and scanned
  ES&S reports (older ERM and Electionware) read with Windows OCR. Rows are checked and repaired
  by arithmetic (row and column sums), and the Load Summary says what was filled, corrected, or
  still does not add up.
- **Where:** new `src/ee_results_ocr.{c,h}` (`ro_repair`); `src/pdf_reader.c` (filter chains,
  CCITT images wrapped as TIFF); `src/ocr_win.c` (`EeOcr_SetRotation`, turns the decoded gray
  copy); `src/ee_results_pdf.c` (`EeRpdf_ParseEx`, `rp_aligned_col`, `rp_number_list`);
  `src/ee_results.c` (progress and Cancel through `t_load`).
- **Checked:** Cameron LR24 scanned precinct report vs its scanned summary: registered, ballots
  and 6 of 8 candidate totals equal, two one vote short. 166 of the 211 scanned files load; rows
  that do not add up: Electionware 4.3%, ERM 7.5% (most in three faint Cameron primaries). Other
  3,782 files: 3,373 load (41 more), none lost. Smoke test `respdf` (ASCII85 + Flate).
- **Commit:** ae7eb01
- **Details:** [Scanned and ASCII85 results PDFs](docs/election-results-design.md#scanned-and-ascii85-results-pdfs-16-done-2026-10-29),
  `docs/scanned-results-survey.md`

### 2026-10-29 — Dominion election results (San Francisco, DeKalb)
- **What:** Dominion Election Summary Reports (XML, XLSX, PDF) and the Statement of Votes Cast PDF
  load into the Election Results window. Vote For is derived from the XML's contest ballots;
  "****" withheld counts are filled from the precinct Total into a "Withheld" vote type. A CVR's
  "(Rank 1)" column compares as the contest. The merge no longer repeats a note another file gave.
- **Where:** new `src/ee_results_dom.{c,h}` (`EeRdom_PdfKind`); `src/ee_results.c`
  (`res_from_rpdf`, `EeResults_FromTally`); formats `EE_RES_FMT_DOM_SUMMARY_XML/_XLSX/_PDF`,
  `EE_RES_FMT_DOM_SOVC`.
- **Checked:** San Francisco 12 elections, three formats each, agree, with exact export round
  trips. DeKalb 6 elections: precinct sums equal the summary. SF results ↔ Dominion CVR exact for
  8 of 10 (G25: 15 CVR redactions; G19: the 2019 CVR has no card numbers). Sweep: 3,332 of 3,993
  results files load, none lost. Smoke test `resdom`.
- **Commit:** 5f88d66
- **Details:** [Dominion results](docs/election-results-design.md#dominion-results-san-francisco-and-dekalb-16-done-2026-10-29)

### 2026-10-29 — Audit logs step 10: help, version 1.6.0.0, release notes
- **What:** audit window help topics; the voter list, CVR and results help point to audit logs and
  Check Ballot Counts. Version 1.6.0.0. RELEASES.md and STORE-LISTING.txt audit log sections. A
  pre-release Store bundle was built and checked; it was rebuilt after the later 1.6 changes.
- **Where:** `main.c` help text; `res/ElectionExplorer.rc`, `res/app.manifest`,
  `ElectionExplorer.Package/Package.appxmanifest`.
- **Checked:** smoke suite passes; Release x64 and ARM64 clean; bundle and both packages 1.6.0.0,
  19 logo images, runFullTrust only.
- **Commit:** 84b70fc
- **Details:** [Step 10](docs/audit-log-design.md#step-10--help-version-1600-release-notes-done-2026-10-29-16-not-final)

### 2026-10-29 — Audit logs step 9: export and the reloadable Events export
- **What:** File → Export… in the audit window (Events: Displayed view or Reloadable; Batches:
  the displayed view plus Session), Export Selected…, and Export Selected / All in every report
  window. The Reloadable layout (Copy and Event records) loads back through File → Load Audit
  Logs… without the PDFs.
- **Where:** `src/ee_audit.{c,h}` `EeAudit_FormatExportUtf8`, `EeAudit_LoadExport`,
  `EeAudit_IsExportPath`; `main.c` (`ResExportDlgProc` now takes its texts).
- **Checked:** round trip with 0 differences for all 12 Travis and Dallas elections (events, copy
  masks, pages, accounting, notable events). Dallas G24 reloads in 0.2 s instead of 6.2 s. Smoke
  test `auditexp`.
- **Commit:** c8394d2
- **Details:** [Step 9](docs/audit-log-design.md#step-9--export-and-the-events-reload-round-trip-done-2026-10-29)

### 2026-10-29 — Audit logs step 8: Ballot Reconciliation and multi-card CVR ballot counts
- **What:** Compare → Check Ballot Counts with … in the audit, CVR and results windows opens a
  Ballot Reconciliation report: EMS ballots against a CVR's ballots, or against the results'
  ballots cast plus per-vote-type lower bounds. A multi-card CVR now counts ballots as its first
  cards, so Results ↔ CVR compare gives ballots for it too, and the CVR status bar says
  "multi-card: N ballots on M sheets".
- **Where:** `src/ee_cvr.{c,h}` `EeCvr_CardCounts`; `main.c` Compare menus and the report window.
- **Checked:** Dallas G24 873,455 rows → 858,562 ballots + 14,893 continuation sheets. EMS = CVR =
  results for Dallas G24 and Travis G24 / P26 / PR26 / L26 / GR25. Smoke tests `cvrmc` and the
  Hart test.
- **Commit:** 1f0e8a4
- **Details:** [Step 8](docs/audit-log-design.md#step-8--ballot-reconciliation-done-2026-10-29)

### 2026-10-29 — Audit logs step 7: L&A timeline, Notable Events, Users and Workstations
- **What:** three report windows. Notable Events sorts events by severity, with a red flag (the
  user's rule) for a results report printed, saved or exported before Election Day while real
  ballots were loaded. The L&A Testing Timeline lays out tests and counting periods. Users and
  Workstations lists each user's events, modules and workstations.
- **Where:** `src/ee_audit.{c,h}` `EeAudit_Notable`, `EeAudit_Timeline`,
  `EeAudit_IsTestCopyName`; `main.c` report windows and the status bar red-flag lead.
- **Checked:** red flags found in Travis L26 (36), Dallas P24 (1), Dallas L24 (1) and Travis L25
  (5, probably a misnamed test deck); none elsewhere. The PR26 timeline equals the design-doc
  trace. Smoke test `auditnote`.
- **Commit:** 70e7f97
- **Details:** [Step 7](docs/audit-log-design.md#step-7--la-testing-timeline-notable-events-users-and-workstations-done-2026-10-29)

### 2026-10-29 — Audit logs step 6: the Audit Log filter
- **What:** Filter → Filter… (Ctrl+L) / Reset Filter in the audit window: Timestamp on or after /
  before (applied together, giving a range); Log, Event, Module, User Id, Vote Type is / is not;
  Description contains / does not contain. Filter files export and load.
- **Where:** `main.c`; the shared rule window's `CvrFilterState` gained hooks `relations`,
  `relation_text`, `validate`, `relation_mask` (CVR and results windows pass none).
- **Checked:** in the app (UI Automation) on Dallas G24: a "cleared" + one-day filter leaves 8 of
  103,827 events; a bad time is refused.
- **Commit:** 66714f6
- **Details:** [Step 6](docs/audit-log-design.md#step-6--filter-done-2026-10-29)

### 2026-10-29 — Audit logs step 5: Ballot Batches, Ballot Accounting, Copies Check
- **What:** View → Ballot Batches lists one session's commits with their status (counted, removed
  by a media clear, replaced). Reports → Ballot Accounting… (Sessions / Poll Places / Vote Types /
  Media Clears tabs, Select Session…) and Reports → Copies Check… (one row per printed copy).
- **Where:** `main.c`; `src/ee_audit.{c,h}` `EeAuditBatch.clear`.
- **Checked:** Dallas G24 all 10 files: 858,562 ballots in 3,934 counted batches, with the
  alternative readings 906,179 / 857,597. Travis PR26: 97,460 ballots in session 31 of 32. Smoke
  test `auditacct`.
- **Commit:** c22eacc
- **Details:** [Step 5](docs/audit-log-design.md#step-5--ballot-batches-ballot-accounting-and-copies-check-done-2026-10-29)

### 2026-10-29 — Audit logs step 4: the Audit Log window
- **What:** File → Load Audit Logs… in every window. One window per election shows the merged
  Events view (Copies column; events the final copy lacks in bold red), View → Log / Copy, sort,
  copy and zoom. County, election and date are in the title bar.
- **Where:** `main.c` section "Audit Log window (1.6)"; `resource.h`.
- **Checked:** Travis GR25 (6 files) 5,036 events, EMS ballots 7,212; Dallas G24 start-dated
  copy shows "lacks 38,920 events (38,920 outside its date range)".
- **Commit:** dac51b3
- **Details:** [Step 4](docs/audit-log-design.md#step-4--the-audit-log-window-done-2026-10-29)

### 2026-10-29 — Roster PDFs: Guadalupe's split titles, Gregg's q/Q font change, Bexar's misdated name
- **What:**
  - Guadalupe (from 10/27) draws its "VUID" / "DATE" titles in two pieces: header titles now join
    across that.
  - Gregg 10/27 page 32 selects a one-glyph font between q and Q: the PDF reader now restores the
    text font, size and leading on Q.
  - Bexar "10272028": a file-name year after the file's write time becomes the year written
    (noted).
- **Where:** `src/pdf_reader.c`, `src/voter_roster.c`.
- **Checked:** only these three of 320 roster PDFs load differently. Smoke test `pdfpieces`.
- **Commit:** fbb54f1

### 2026-10-28 — ES&S audit log engine (steps 1–3): read, merge, account
- **What:** reads ES&S Electionware Election and Admin audit event PDFs (pages turned 90°),
  merges every printed copy of a log into one (from the last copy printed), and replays the
  Election log to count ballots by session, poll place and vote type, honoring media clears.
- **Where:** new `src/ee_audit.{c,h}` (`EeAudit_LoadCopy`, `EeAudit_LoadFiles`,
  `EeAudit_GroupCopies`, `EeAudit_Accounting`).
- **Checked:** all 70 Electionware PDFs read (1,875,864 events, 39 s). Merge: 0 missing events in
  all 24 logs. Replay equals the official ballots cast for 9 Travis elections, Dallas G24
  (858,562) and L24 (83,030); Dallas P24 one short (left open). Smoke tests `audit`,
  `auditmerge`, `auditacct`. AddressSanitizer probe over 23 PDFs clean.
- **Commit:** 3f44644 (design plan and county survey: 7ea9d1b)
- **Details:** [Steps 1–3](docs/audit-log-design.md#steps-13--the-engine-done-2026-10-28),
  `docs/audit-log-county-survey.md`

### 2026-10-28 — Rosters: no-break spaces in names (Bastrop)
- **What:** Bastrop's Windows-1252 CSVs pad some names with runs of no-break spaces; a long run
  overflowed the name buffer and was cut mid-character. U+00A0 is now whitespace, a full buffer
  ends on a character boundary, and no stray character is glued onto the last word.
- **Where:** `src/voter_roster.c` `clean_text`.
- **Commit:** fca8719

## 1.5.0.0 (submitted 2026-10-27)

New in 1.5: the Election Results window (Clarity files, ES&S and Hart results PDFs), filter files,
legacy `.xls` workbooks, rosters from 35 Texas counties.

### 2026-10-27 — 1.5.0.0: help, version, release notes, Store bundle
- **What:** the results Loading topic lists what is not read (scanned PDFs, Statement of Votes
  Cast, custom table, password-protected); voter list and CVR Loading topics point to Load
  Election Results; the roster topic lists 35 counties (Guadalupe added). Version 1.5.0.0.
- **Where:** `main.c` help text; the three version files; `RELEASES.md`, `STORE-LISTING.txt`,
  top-level `README.md`.
- **Checked:** bundle `ElectionExplorer.Package_1.5.0.0_x64_arm64_bundle.msixupload` (5.3 MB)
  built with `/t:Rebuild`; bundle, packages and EXEs 1.5.0.0; 19 logos; runFullTrust only. Smoke
  passes; Release x64 and ARM64 clean.
- **Commit:** 5971ff7
- **Details:** [Step 10](docs/election-results-design.md#step-10--help-version-1500-release-notes-done-2026-10-27)

### 2026-10-27 — Results step 9: more ES&S and Hart PDF layouts, Travis's printed PDFs
- **What:**
  - 9a: Electionware reports without the page footer.
  - 9b: older Hart reports before Verity (McLennan, Montgomery, Harris 2020–22), and an
    election's per-entity files combined into one election.
  - 9c: Travis reports printed through PScript5 (L22 Cumulative, LR22 Canvass, PR22 Republican
    Cumulative): Type 3 glyph drawings are rendered and read once each with Windows OCR.
- **Where:** `src/ee_results_pdf.{c,h}` (Hart legacy reader `hl_*`); `src/ee_results.c`
  `combine_split`; new `src/ee_glyph_ocr.{c,h}`; `src/pdf_reader.c` reads Type 3 fonts (blank glyph
  = space, widths from the drawings, `Tc` in the graphics state, a large `Tc` is a word gap).
- **Checked:** results PDF sweep 978 → 1,087 (9a) → 1,337 (9b) → 1,340 (9c) of 1,941 load, none
  lost. L22 and PR22 equal their precinct reports; LR22's 52 rows add up; Travis G20 vs CVR
  unchanged (399). Smoke tests `resglyph`, `reshart0`.
- **Commit:** 52312ca
- **Details:** [9a](docs/election-results-design.md#9a--electionware-reports-without-the-footer-72-files),
  [9b](docs/election-results-design.md#9b--older-hart-reports-before-verity-about-250-files-21-elections),
  [9c](docs/election-results-design.md#9c--travis-county-reports-printed-to-pdf-3-files)

### 2026-10-27 — Rosters: Henderson, Tom Green and Guadalupe PDFs
- **What:**
  - Henderson: a "Timestamp" column is a check-in time (Date Voted when nearly every row holds a
    date); a title containing "county voter" no longer ranks as a County Voter ID header.
  - Guadalupe: its check-in reports' title was taken as the header; they now load, and each
    file's "TOTAL" line is a non-voter row.
  - Tom Green: a mail list with no column titles gets its columns named from their contents
    (`pdf_untitled_columns`); lines above a later page's header that hold a Voter ID are data.
  - Fort Bend `EV-10-19_1.xlsx`: 38 "Total" subtotal rows are no longer voters.
- **Where:** `src/voter_roster.c`.
- **Checked:** regression over every Travis / Tarrant / Harris / Dallas election, the other
  counties and the SOS CSVs: only these files change. Henderson 10/25: 441 rows; Tom Green 1,510
  mail ballots; Guadalupe Oct 19–23 match the SOS side comparison. Smoke test `county1026`.
- **Commit:** fe26791
- **Details:** [Loader support](docs/voter-roster-county-survey.md#loader-support-2026-10-21)
  ("October 23-25 PDF layouts")

### 2026-10-26 — Results step 8: ES&S Electionware and Hart Verity results PDFs
- **What:** File → Load Election Results… accepts results report PDFs: ES&S Electionware summary
  and precinct reports (read by structure, so both templates load) and Hart Verity cumulative and
  canvass reports. ZIP members that are not results are skipped with a note. A Hart CVR precinct
  "315BS14" compares as precinct 315.
- **Where:** new `src/ee_results_pdf.{c,h}` (`EE_RES_FMT_ESS_SUMMARY/_PRECINCT`,
  `EE_RES_FMT_HART_SUMMARY/_PRECINCT`); `src/ee_results.c` `parse_results_pdf`, `align_rows`,
  `adopt_figures`, `EeResults_MatchPrecinctName`; `Cvr_BuildResults` in `main.c`.
- **Checked:** Travis 13 PDF elections; G20 ↔ CVR exact except the county's own Barton Springs
  precinct gap. Hays 7 Hart elections; G25 and PR26 ↔ CVR exact at every level. Smoke test
  `respdf`; Release x64 and ARM64 clean.
- **Commit:** 3264a72
- **Details:** [Step 8](docs/election-results-design.md#step-8--ess-and-hart-results-report-pdfs-done-2026-10-26)

### 2026-10-26 — Results: View → Reset View
- **What:** Reset View undoes a column sort, putting rows back in load order; greyed while
  unsorted.
- **Where:** `main.c`, `resource.h`.
- **Commit:** bbb0d87

### 2026-10-26 — Results steps 2–7: window, filter, turnout, compare, export, all Clarity counties
- **What:**
  - Step 2: the Election Results window (View Totals / By Precinct, vote-type columns, party
    first, Load Summary, copy, zoom); File → Load Election Results… in every window.
  - Step 3: Filter menu (precinct and vote-type rules re-tabulate; contest, choice, party rules
    hide rows), through the CVR rule window generalized to a host description.
  - Step 4: Reports → Display Turnout Report….
  - Step 5: Compare results with another results window or a CVR tabulation, with colors,
    Differences Only and Export.
  - Step 6: File → Export Election Results… (Displayed view / All detail); the displayed view
    loads back.
  - Step 7: every Clarity county loads: withheld ("protected") counts and registered voters of 0
    read as unknown; TXT fixed columns and long header labels; Dallas cumulative voting.
- **Where:** `main.c` "Election Results window (1.5)" (`ResTurnoutWindow`, `CvrFilterState`,
  `Filter_ShowRuleWindow`); `src/ee_results.{c,h}` (`EeResults_FromTally`, `EeResults_Compare`,
  `EE_RES_FMT_EE_VIEW`); `src/ee_cvr.{c,h}` (`EeCvrTally.group`); `settings.{c,h}`
  (`results_show_vote_types`).
- **Checked:** Travis L26 / PR26 / P26 / G24 results ↔ CVR identical both ways. Export → load →
  compare identical for G24 and P26 in all three layouts. All 471 Clarity elections of the 50
  largest Texas counties load as one each with identical round trips; the 82 with notes carry
  only genuine file notes. Smoke tests `rescmp`, `resview`, `rescum`.
- **Commit:** 04036c9
- **Details:** [Steps 2–7](docs/election-results-design.md#step-2--the-election-results-window-done-2026-10-26)

### 2026-10-26 — Results step 1: engine and Clarity loaders
- **What:** a new results engine reads Clarity summary.csv, detail.txt, detail.xls(x) and
  detail.xml plus our own long-form export, groups files into elections, cross-checks them, and
  tabulates by precinct and vote type.
- **Where:** new `src/ee_results.{c,h}`; `src/xlsx.c` / `src/xls.c` `EeXlsx_ReadAllSheetsMem` /
  `EeXls_ReadAllSheetsMem` (the `.xls` sheet list is now a heap array).
- **Checked:** Travis G24 / P26 / PR26 / L26: all four files agree; export round trips identical.
  All 471 Clarity elections of the 50 counties load. Smoke test `results`.
- **Commit:** 8d84f7e
- **Details:** [Step 1](docs/election-results-design.md#step-1--engine--clarity-loaders-done-2026-10-26),
  [Decisions D1–D8](docs/election-results-design.md#decisions-2026-10-26),
  `docs/election-results-county-survey.md`

### 2026-10-25 — Filter files: Export Filter / Load Filter
- **What:** the voter list, roster and CVR filter windows gain Export Filter… and Load Filter….
  The file is UTF-8 CSV (or TSV) with columns Column, Column Number, Relation, Value, Action,
  Enabled. Load matches columns by title and lists rules it cannot use.
- **Where:** `src/filter.{c,h}` `EeFilter_SaveFile` / `EeFilter_LoadFile`; `main.c`
  `FilterFile_Export` / `FilterFile_Load`, `IDC_FLT_EXPORT` / `IDC_FLT_LOAD`.
- **Checked:** smoke test `filterfile`; Release x64 and ARM64 clean.
- **Commit:** 3e49e68

### 2026-10-25 — Roster PDF fixes: October 23 layouts, stray pieces, Hunt's dotted dates
- **What:**
  - Hunt: a site title starting "polling pl" is the polling place, so its "BBM" rows are mail
    ballots (61 had counted as in person). Hunt's October 24 dates "10.24.26" are read
    (`slash_yy_cell` takes "/", "." or "-").
  - Gregg: a clipped last letter of a polling place continues that word, not the precinct.
  - Wichita: a number wholly left of the table is a row number unless column 0 is the precinct
    (50 voters recovered).
  - Rows dropped by a stray piece in the Voter ID column: a run touching the run drawn before it
    continues that cell, short letters under "VUID" join the previous run, and the Voter ID claims
    its column first (Brazos +1, Gregg +16 voters).
- **Where:** `src/voter_roster.c` (`pdf_runs_abut`, `pdf_run_short_letters`, `pdf_prev_drawn`,
  `slash_yy_cell`).
- **Checked:** regression: only the named counties change. Smoke tests `county1023`, `pdfstray`.
- **Commit:** 2e3662f, 5632c28, ece88c6 (the Hunt date fix; the rest of that commit is a report
  and a survey)
- **Details:** [Loader support](docs/voter-roster-county-survey.md#loader-support-2026-10-21)
  ("October 23 layouts", "Rows lost to a stray piece")

### 2026-10-24 — Legacy Excel 97-2003 (.xls) workbooks; Jefferson County rosters
- **What:** `.xls` workbooks open as voter lists and rosters and in the sheet picker. Jefferson
  County's rosters load: a `<date>to<date>` file-name range gives the end date, and an all-`*`
  VUID on a named row is a blank Voter ID. BIFF5 and encrypted files get a clear error.
- **Where:** new `src/xls.{c,h}` (OLE2 compound file, BIFF8 records); `EeXlsx_ListSheetsMem` /
  `EeXlsx_ReadSheetMem` hand off by signature; `src/voter_roster.c` `range_end_date`;
  `voter_table.c` and `main.c` dialogs and help.
- **Checked:** Jefferson 10/19–10/23: 29,106 in-person + 1,754 mail rows, equal to an
  independent count. Smoke test `xls`; Release x64 and ARM64 clean.
- **Commit:** d4d0fda
- **Details:** [Loader support](docs/voter-roster-county-survey.md#loader-support-2026-10-21)
  ("Jefferson and .xls")

## 1.4.1.0 (submitted 2026-10-22)

New in 1.4.1: rosters from 15 more Texas counties (33 in all) and more PDF layouts. Submission
recorded in 4e7faf9.

### 2026-10-22 — Wrapped roster rows (Wichita); version 1.4.1.0
- **What:** a PDF line with no Voter ID lying closer below the row above than 0.85 of the page's
  row spacing continues that row, and a lone row number left of the table is dropped (Wichita's
  absentee list from 10/21). Version 1.4.1.0; help and Store text name 33 counties.
- **Where:** `src/voter_roster.c`; the three version files.
- **Checked:** Wichita 10/21: 898 voters (its distinct IDs) instead of 993 rows with 95 empty.
  Every other county byte-identical. Bundle rebuilt clean (package bin/obj/BundleArtifacts
  deleted first); EXEs 1.4.1.0. Smoke 61/61.
- **Commit:** 60ee5ab
- **Details:** [Loader support](docs/voter-roster-county-survey.md#loader-support-2026-10-21)
  ("Wrapped rows")

### 2026-10-21 — Rosters of Texas counties 21–50
- **What:** rosters of McLennan, Smith, Brazos, Grayson, Randall, Wichita, Gregg, Hunt, Tom Green,
  Bastrop, Potter, Bowie, Victoria, Henderson and Angelina load (Guadalupe's scanned mail lists
  are not readable). PDF lines drawn as one TJ with kerned column gaps split into columns, rotated
  pages read upright, stacked headers, new titles, check-in times holding the date, and 2-digit
  year and weekday file-name dates.
- **Where:** `src/pdf_reader.{c,h}` (`EePdfPageText.split_gaps`, `EePdfTextRun.rot`);
  `src/voter_roster.c`; `main.c` help.
- **Checked:** per-county counts against independent ID counts and the SOS 10/19 file (for
  example Bastrop 3,143 = 3,143). Existing counties identical except Harris / Dallas row order.
  Smoke test `county50`; Release x64 and ARM64 clean.
- **Commit:** 3a6418c (survey: a6336fa)
- **Details:** [Counties 21-50](docs/voter-roster-county-survey.md#counties-21-50-2026-10-21),
  [Loader support](docs/voter-roster-county-survey.md#loader-support-2026-10-21)

## 1.4.0.0 (submitted 2026-10-20)

New in 1.4: the Voter Roster window, Voting Totals, roster compare, rosters from 18 Texas counties
and the Texas Secretary of State. Submission recorded in 4cc7b76.

### 2026-10-20 — 1.4.0.0 Store bundle
- **What:** help, release notes and Store listing name 18 counties (adding Collin, Fort Bend and
  Bell). The bundle was rebuilt clean after an incremental build reused a stale 1.3.0.0
  `AppxManifest.xml`.
- **Where:** `main.c` help; `RELEASES.md`.
- **Checked:** bundle and both packages 1.4.0.0; EXEs 1.4.0.0 (x64 and ARM64); 19 logos;
  runFullTrust only. Smoke 60/60.
- **Commit:** 18ee535

### 2026-10-20 — Rosters: Collin, Webb and Bell early voting
- **What:** a PDF table run under no column title goes to the nearest column not yet filled on
  its line (Bell lost 208 of 7,111 rows). `CertificateNumber` is a Voter ID title and `VoteDate`
  a Date Voted (Collin, Webb). A mail list row whose received date is "-" is a ballot not yet
  returned: skipped and noted (Collin 10,257).
- **Where:** `src/voter_roster.c` `read_pdf_table`; `main.c`.
- **Checked:** Bell = `pdftotext -raw` (7,111 / 1,685 lines); Collin, Galveston, Dallas,
  Williamson, Bexar equal independent counts. Smoke tests `counties`, `pdfroster`.
- **Commit:** 80962f3
- **Details:** [Early voting update](docs/voter-roster-county-survey.md#early-voting-update-2026-10-20)

### 2026-10-17 — Texas Secretary of State rosters
- **What:** the SOS statewide and county early voting CSVs and Election Day ZIPs load. Date Voted
  is blank except Election Day in-person rows, which get the election day from the election name
  (special elections stay blank, user decision). Adds a County column and party from the file
  name. Identical ZIP entries (same size and CRC) load once, for every county.
- **Where:** `src/voter_roster.{c,h}`; `main.c` help.
- **Checked:** found 118 Voter IDs on both the P26 DEM and REP Election Day rosters. Smoke test
  `sosroster`.
- **Commit:** 0d3344e
- **Details:** [Texas Secretary of State rosters](docs/voter-roster-county-survey.md#texas-secretary-of-state-rosters-done-2026-10-17)

### 2026-10-14 — Rosters: Williamson "AV" and a shorter early voting window
- **What:** a method value "AV" is a mail ballot; blank method cells take a column's single code.
  The election-calendar fallback counts only the 17 days before an election as early voting (was
  21), so mail ballots received earlier are no longer labeled early votes.
- **Where:** `src/voter_roster.c`; `main.c`.
- **Checked:** smoke test `counties` extended.
- **Commit:** 140b983
- **Details:** [Williamson snapshots](docs/voter-roster-county-survey.md#williamson-snapshots-2026-10-14)

### 2026-10-14 — Travis County Limited Ballot poll list PDFs
- **What:** the SOS Limited Ballot poll list (form 5-38) is recognized by its title, loose or
  inside the roster ZIPs. Rows by line number, names split by merge-field runs, Voter ID and
  Precinct blank, method Limited. A file-name date outside early voting is left blank and noted.
  Resolves decision D2.
- **Where:** `src/voter_roster.{c,h}`; `src/pdf_reader.{c,h}` `EePdf_OpenMem`; `main.c`.
- **Checked:** G25 123 + P26 443 rows equal an independent parse name for name; every other load
  byte-identical. Smoke test `limitedpdf`.
- **Commit:** b868b41
- **Details:** [Limited Ballot PDFs](docs/voter-roster-county-survey.md#limited-ballot-pdfs-done-2026-10-14)

### 2026-10-12 — Rosters of 11 more Texas counties
- **What:** Hidalgo, Bexar (CSV), Brazoria, Montgomery, Lubbock, Galveston, El Paso, Denton,
  Cameron, Williamson and Webb load: method from the site / mail columns or the Texas election
  calendar; Montgomery's per-jurisdiction rows merged; Brazoria 2026 swapped columns and
  translation row; Galveston "LAST  FIRST" names per sheet.
- **Where:** `src/voter_roster.c`; `main.c` help.
- **Checked:** counts equal an independent parse for every county; Travis / Tarrant / Harris /
  Dallas byte-identical. Smoke test `counties`.
- **Commit:** d934a55
- **Details:** [Remaining counties support](docs/voter-roster-county-survey.md#remaining-counties-support-done-2026-10-12)

### 2026-10-12 — Rosters printed to PDF
- **What:** rosters printed from spreadsheets to PDF load as tables (Bexar G26, Webb, Lubbock P24).
  Scanned PDFs stay "not readable".
- **Where:** `src/pdf_reader.{c,h}` (font size and glyph-width advance per run);
  `src/voter_roster.{c,h}` `read_pdf_table`; `main.c`.
- **Checked:** Bexar G26 2,129 rows = `pdftotext -raw` row for row; earlier counties
  byte-identical. Smoke test `pdfroster`.
- **Commit:** 32e1a39
- **Details:** [PDF rosters](docs/voter-roster-county-survey.md#pdf-rosters-done-2026-10-12)

### 2026-10-12 — Dallas County rosters
- **What:** mail, early voting and Election Day workbooks (State Voter ID over County Voter ID,
  unformatted Excel date serials), the 2026 layout (State ID / Date / one-column names), and the
  precinct ZIPs (P = in person, M = mail, "LAST - FIRST", DD-MON-YY).
- **Where:** `src/voter_roster.{c,h}`; `main.c` help.
- **Checked:** counts equal an independent parse for every file; earlier counties unchanged.
  Smoke test `dallas`.
- **Commit:** 92d8d02
- **Details:** [Dallas support](docs/voter-roster-county-survey.md#dallas-support-done-2026-10-12)

### 2026-10-12 — Harris County rosters
- **What:** daily mail / early voting / Election Day CSVs (ActivityDate = voting day), post-canvass
  voter history with Harris's own vote-type codes (E = Election Day, P = early), and the P26
  official roster; reference files skipped. `xlsx.c` reads namespace-prefixed workbooks.
- **Where:** `src/voter_roster.{c,h}`; `src/xlsx.c`; `main.c` help.
- **Checked:** counts equal an independent parse for every ZIP; Travis and Tarrant unchanged.
  Smoke tests `harris`, `xlsxns`.
- **Commit:** 5f9d3ff
- **Details:** [Harris support](docs/voter-roster-county-survey.md#harris-support-done-2026-10-12)

### 2026-10-10 — Tarrant County rosters; roster scrolling and multi-ZIP fixes
- **What:**
  - Tarrant rosters load: TSV inside ZIPs, two layouts, redacted voters, the vote-type full
    roster, party from file names, a P24 header repair.
  - Fixed a use-after-free when loading several ZIPs (all counties).
  - Fixed: the roster window could not scroll. `App_SyncVerticalScroll` synced the visible pane
    to the hidden left pane; roster windows now skip the vertical sync.
- **Where:** `src/voter_roster.{c,h}`, `src/csv_sheet.{c,h}`, `main.c`.
- **Checked:** every Tarrant election 2020–2026: counts equal an independent parse, round trips
  identical. Smoke test `tarrant`.
- **Commit:** 6327f74
- **Details:** [Tarrant support](docs/voter-roster-county-survey.md#tarrant-support-done-2026-10-10)

### 2026-10-10 — Voter Roster window, Voting Totals, roster compare (Travis County)
- **What:**
  - Step 1: a roster engine reads Travis County's roster ZIPs (corrections replace originals,
    misnamed copies skipped, a missing header row recovered, duplicate Voter IDs kept and flagged).
  - Step 2: the Voter Roster window (the voter viewer in single-pane roster mode) with File →
    Load Voter Roster… in every window, a load dialog with time remaining, and a Load Summary.
  - Step 3: Reports → Display Voting Totals… (voters per date × method, each Voter ID once, split
    by party in primaries).
  - Step 4: Compare roster ↔ roster and roster ↔ voter list. Every compare now pairs rows one to
    one, and left-over rows of a repeated ID form a "Voter ID repeated" category.
  - Step 5: roster help topics, version 1.4.0.0, Store text.
  - Also: Compare Summary Export Summary / Export All Records, Differences Export Selected / All,
    and Filter → Show Duplicate Voters Voting… (same name and birth date, different Voter IDs,
    in a chosen roster).
- **Where:** new `src/voter_roster.{c,h}` (`EeRoster_LoadFiles`, `EeRoster_ComputeTotals`);
  `src/xlsx.{c,h}` `EeXlsx_ListSheetsMem` / `EeXlsx_ReadSheetMem`; `src/voter_table.{c,h}`
  (`EeVoterTable_Builder*`, `EeVoterTable_CompareByVoterIdEx`, `EeCompareOptions`,
  `EE_CMP_REPEATED`, `EeVoterTable_MarkDuplicateVotersVoting`); `main.c` (`AppState.is_roster`,
  `App_CreateRosterMenu`, `RosterTotalsWindow`, `App_PickItem`).
- **Checked:** all 12 Travis ZIPs match an independent parse row for row; ZIP → TSV → reload
  identical (G24 583,202 records). G24 and P24 export → reload → compare all identical. Smoke
  tests `roster`, `rtotals`, `rcmp`, `dupvote`. User click-tests passed.
- **Commit:** e45f231
- **Details:** [Voter roster design, Implementation status](docs/voter-roster-design.md#implementation-status),
  [Decisions D1–D4](docs/voter-roster-design.md#decisions-2026-10-10)

## 1.3.0.0 (submitted 2026-10-10)

New in 1.3: Hart PDF CVR Reports (including scanned ones via Windows OCR), Dominion CVRs with
ranked-choice rounds, new CVR reports, El Paso voter lists.

### 2026-10-10 — 1.3.0.0: version, Loading help topics, unplated logos, release notes file
- **What:** version 1.3.0.0. New Help topics Loading Voter Lists and Loading Cast Vote Records;
  two stale CVR help sentences fixed. The Store package gains unplated small logos (16/24/32/48).
  New `RELEASES.md` holds every version's Store "What's new" text.
- **Where:** `main.c` (`k_HelpLoading`, `k_CvrHelpLoading`, `IDM_HELP_LOADING`); the three version
  files; `ElectionExplorer.Package/Images/`, `tools/generate-assets.ps1`, `.wapproj`;
  `RELEASES.md`; `STORE-LISTING.txt`.
- **Checked:** bundle 1.3.0.0 (3.8 MB); both packages hold all 19 logo images.
- **Commit:** a3aad99, c8a3c32, 30b7822 (project filters), 9287b3c (RELEASES.md)

### 2026-10-09 — OCR load progress per page
- **What:** loading a scanned Hart PDF showed 0% for minutes. During the OCR pass progress and
  Cancel now run every page, and the dialog shows "Reading scanned page N of M (OCR)…".
- **Where:** `src/hart_cvr.c` (`hart_tick`, `HartProgress.ocr_total`); `src/voter_table.h`
  (`EeLoadProgress.scanning = 2`); `main.c` (`CvrLoadJob.ocr_pages_total`).
- **Checked:** Sierra: first update at 0.4 s, then every page; Cancel works.
- **Commit:** df95e09

### 2026-10-09 — Scanned (image-only) Hart CVR Report PDFs via Windows OCR
- **What:** a Hart CVR Report made of page images loads through the OCR built into Windows, with
  repair passes (repeated headers, GUID repair, re-OCR at 1.5× / 2×, spelling correction) and a new
  key column OCR Status (OK / Corrected / Review / No Votes Read).
- **Where:** new `src/ocr_win.{c,h}` (`Windows.Media.Ocr` + WIC from C), new `src/hart_ocr.{c,h}`;
  `src/pdf_reader.c` `EePdf_GetPageImage`; `src/hart_cvr.c`; `EeCvrTable.load_note`.
- **Checked:** Sierra County, CA (1,272 pages) against the official canvass: 1,780 records = 1,780
  ballots; every precinct × contest × choice exact except the county-redacted precinct. Smoke test
  `hartocr`. User click-tested.
- **Commit:** 025879e
- **Details:** [Scanned Hart CVR Reports](docs/cvr-design.md#scanned-image-only-hart-cvr-reports--ocr-ocr_winc--hart_ocrc)

### 2026-10-09 — Dominion (Liberty Vote) CVRs and ranked-choice tabulation
- **What:** Dominion CVR exports (ZIPs of JSON) load, schemas 5.2, 5.10 and 5.19, streamed entry
  by entry. RCV contests become "<contest> (Rank N)" columns, and Reports → Tabulate (Filtered)
  Ranked-Choice Contests… runs instant-runoff rounds with San Francisco's rules.
- **Where:** new `src/dominion_cvr.c` (`EeCvr_LoadFromDominionZips`, `EeCvr_IsDominionZip`); new
  `src/ee_rcv.c` (`EeCvr_FindRcvContests`, `EeCvr_TabulateRcv`); `main.c` `CvrRcvWindow`.
- **Checked:** San Francisco: every contest exact for 10 elections, G25 / P26 differ only by
  county-redacted records; all 25 official RCV reports match every round. G24 (1,603,908
  sessions) loads in about 32 s. Smoke tests `dominion`, `rcv`.
- **Commit:** 2e308cb (its message repeats b9d392a's subject; the files are the Dominion and RCV
  change)
- **Details:** [Dominion CVRs](docs/cvr-design.md#dominion-voting-system-cvrs-dominion_cvrc),
  [Ranked-choice tabulation](docs/cvr-design.md#ranked-choice-instant-runoff-tabulation-ee_rcvc)

### 2026-10-08 — Redacted Hart PDF CVR Reports; repeated-title vote-for-N rows
- **What:** Burnet's redacted PDFs, whose redaction deletes header text, load: detection needs
  only the title, `Cvr Id:` and the table header, and key fields blank on every record get no
  column. A vote-for-N contest printed as one row per seat with the title repeated merges.
- **Where:** `src/hart_cvr.c` (`hart_key_layout` `present` mask, `HartMeta.present`,
  `sheet_find_contest`).
- **Checked:** Burnet L25 2,834 rows, G25 8,374, P26 13,137; Tarrant PDF vs ZIP tallies identical.
  Smoke test `hartpdf` extended.
- **Commit:** b9d392a
- **Details:** [Hart PDF CVR Report](docs/cvr-design.md#hart-pdf-cvr-report-pdf_readerc--hart_cvrc)

### 2026-10-08 — CVR reports: Polling Place, Device Serial, Voting Type
- **What:** Reports → Display Polling Place / Device Serial / Voting Type Report…, greyed unless
  the column has data. The Batch report also accepts Hart's "Batch Number".
- **Where:** `main.c` (`IDM_CVR_REPORT_POLLINGPLACE/DEVICESERIAL/VOTINGTYPE`,
  `Cvr_FindReportColumn`).
- **Checked:** smoke test `hartpdf` extended.
- **Commit:** 847e7be
- **Details:** [Per-column value reports](docs/cvr-design.md#per-column-value-reports-batch--precinct--ballot-style--polling-place--device-serial--voting-type)

### 2026-10-07 — Hart PDF CVR Reports, alone or merged with Hart ZIPs
- **What:** File → Load Cast Vote Records accepts Hart PDF CVR Reports. PDF alone gives the key
  columns from the report; ZIP + PDF decorates the ZIP's votes with polling place, voting type and
  device fields by Cvr Id. Mixing Hart and ES&S files is refused.
- **Where:** new `src/pdf_reader.{c,h}` (read-only PDF text extractor; repairs Hart's negative
  `startxref` in multi-GB files); `src/hart_cvr.c` (`EeCvr_LoadFromHartFiles`,
  `EeCvr_IsHartCvrPdf`); `src/ee_cvr.c` `cvr_is_key_header`; `main.c` dispatch.
- **Checked:** PDF-only tabulation byte-identical to ZIP-only for every Tarrant pair, including G24
  (828,544 sheets); ZIP + PDF tallies = ZIP. Smoke test `hartpdf`.
- **Commit:** 918e53a
- **Details:** [Hart PDF CVR Report](docs/cvr-design.md#hart-pdf-cvr-report-pdf_readerc--hart_cvrc)

### 2026-10-03 — Voter lists: El Paso County layout and header classification
- **What:** district columns such as "STATE BOARD OF EDU 23" no longer read as the residence state;
  an exact-name column beats a loose match; new header names (`VoterID`, `Apartment_Number`,
  post-direction, `City_Name`, house-number suffix). After loading, a city or state column whose
  values are not cities or states is dropped from the address and the state inferred.
- **Where:** `src/voter_table.{c,h}` (`classify_field`, `header_is_district_like`,
  `compose_address`, `voter_finalize_addresses`, `voter_validate_address_columns`,
  `addr_number_suffix_col`).
- **Checked:** old vs new on every row: El Paso xlsx 537,182 rows all with Voter IDs and clean
  addresses; El Paso `.txt` 529,674 fixed; Dallas 9,194 addresses regain a post-direction; Travis
  SOS and 09-23 lists unchanged. Smoke test `elpaso`.
- **Commit:** e1f83b2

## 1.2.0.0 (submitted 2026-10-02)

New in 1.2: Hart CVR ZIPs, primaries split by party, filtered tabulation, steadier load progress,
voter-list address and wide-file fixes.

### 2026-10-02 — 1.2.0.0 and the Store listing
- **What:** version 1.2.0.0 and the Store upload bundle; Store listing text kept in
  `STORE-LISTING.txt`.
- **Where:** the three version files; `STORE-LISTING.txt`.
- **Checked:** bundle (3.3 MB) and both packages 1.2.0.0; both EXEs 1.2.0.0.
- **Commit:** b762d6c, bf7f144

### 2026-09-28 — Confidential (masked) addresses compare as equal
- **What:** an address made only of masks compares as one redacted value, so lists that mask
  confidential voters differently no longer show them as address changes. Fully redacted
  addresses no longer get an inferred state.
- **Where:** `src/voter_table.c` (`ee_canon_address_for_compare`, `ee_is_street_word`,
  `ee_tokens_are_redacted`, `ee_address_is_redacted`).
- **Checked:** SOS 2026-09-16 vs 2026-09-23: redacted address flags 392 → 0. Smoke tests
  `cmpstate`, `resstate` extended.
- **Commit:** dd34369

### 2026-09-27 — Voter lists: residence city / state / ZIP and state inference
- **What:** a unit number at the end of a street line is no longer taken for a ZIP when a ZIP
  column has a value. A list with no residence-state column gets its state inferred from the
  ZIPs (plurality through a ZIP3 → state table).
- **Where:** `src/voter_table.c` (`compose_address` `fallback_state`, `voter_apply_inferred_state`,
  `zip3_to_state`).
- **Checked:** Texas SOS list (933,778 rows, about 6 s): every record `street, CITY, TX ZIP`.
  Smoke test `resstate`.
- **Commit:** 0d701aa

### 2026-09-27 — Hart CVR loading: scan status, determinate progress, wide CVRs, natural order
- **What:** "Scanning ballots…" during Hart's first pass; a determinate progress bar for all CVR
  loads; CVR column widths clamped under the 32,767 px header limit; Hart contests sorted
  numerically within a rank (District 6 before 26).
- **Where:** `src/voter_table.h` (`EeLoadProgress.scanning`); `src/hart_cvr.c` (`natural_cmp_ci`);
  `src/ee_cvr.c` (`cvr_multi_prog`); `main.c`.
- **Checked:** Tarrant G24 US Rep districts in order; P26 precinct chairs numeric. Smoke test
  `hart` extended.
- **Commit:** da4f318

### 2026-09-27 — Hart CVRs: primaries by party, party-first tabulation, filtered tabulation
- **What:** a Hart primary's contests are prefixed with their party, so each party tallies apart.
  Edit → Options… "Party to display first for tabulation". Reports → Tabulate Filtered CVR
  Votes…. The load dialog shows a running record count. A reloaded Hart CSV export freezes its key
  columns.
- **Where:** `src/hart_cvr.c` (`party_abbr`, `contest_display_name`); `src/ee_cvr.{c,h}`
  (`EeCvr_ReorderTallyByParty`, `EeCvr_TabulateRows`, `cvr_is_key_header`); `settings.{c,h}`
  (`CvrTabPartyFirst`); `main.c`.
- **Checked:** Tarrant P26 (488,862 sheets): U.S. Senator equals the certified totals for both
  parties. G24 load → export → reload → tabulate byte-identical. Smoke test `hart` extended.
- **Commit:** 9409c0f

### 2026-09-27 — Hart CVR ZIPs
- **What:** File → Load Cast Vote Records reads a Hart CVR ZIP (one XML per ballot sheet),
  streamed so multi-GB exports load. Vote-for-N, write-ins, undervotes and overvotes are handled;
  contests are ordered Federal → State → County → City → ISD → Other → MUD.
- **Where:** new `src/hart_cvr.c` (`EeCvr_LoadFromHartZips`); `src/ee_cvr.{c,h}`
  (`EeCvr_BuildBegin` / `EeCvr_BuildAppendRow`); `main.c`.
- **Checked:** Tarrant G24 (2.2 GB, 828,544 sheets, about 1m40s): Railroad Commissioner exact for
  all 4 candidates. Smoke test `hart`.
- **Commit:** a98837c
- **Details:** [Hart voting-system CVRs](docs/cvr-design.md#hart-voting-system-cvrs-hart_cvrc)

### 2026-09-27 — CVR export keeps vote-for-N contests together
- **What:** export wrote derived "(2)" titles for continuation columns, so a reload split
  multi-seat contests. Continuation columns are now exported with a blank header, as in the source.
- **Where:** `src/ee_cvr.c` `EeCvr_FormatDelimitedUtf8`.
- **Checked:** Travis G24 (587,090 rows) load → export → reload → tabulate byte-identical. Smoke
  test `cvrrt`.
- **Commit:** 1e951d5

### 2026-09-23 — Code-review hardening
- **What:** the voter window's `WM_DESTROY` waits for and closes the load thread; a CVR window's
  menu is destroyed if window creation fails.
- **Where:** `main.c` (`App_CreateCvrWindow`), `voter_table.c` (comment on `classify_field`).
- **Commit:** 8764f81

### 2026-09-23 — Very wide voter lists sort to the last column
- **What:** lists with hundreds of columns passed the ListView's 32,767 px header limit, so
  far-right headers desynced and could not sort. Scroll-pane column widths are now clamped so
  every column fits.
- **Where:** `main.c` `App_RebuildColumns`.
- **Checked:** Travis "With_History" file (389 columns): all columns sort.
- **Commit:** a82e8b8

### 2026-09-23 — "State ID" recognized as the Voter ID
- **What:** `STATEID`, `STATEIDNUMBER`, `STATEVOTERID`, `STATEVOTERIDNUMBER` headers map to the
  Voter ID instead of the address state (Dallas rosters).
- **Where:** `src/voter_table.c` `classify_field`.
- **Checked:** smoke test `idvoter` extended.
- **Commit:** e45f8c1

## 1.1.0.0 (built 2026-09-20)

New in 1.1: `.xlsx` voter lists, ES&S cast vote records with tabulation, reports and filters,
CSV/TSV export.

### 2026-09-20 — The CVR window becomes a standalone top-level window
- **What:** each CVR window owns its own resources, so closing the voter list leaves it running;
  the app quits when both voter and CVR windows are gone. Help and About center on the CVR window.
- **Where:** `main.c` (`AppState.is_cvr_ui`, `App_FreeCvrUi`, `g_cvr_windows`, `App_MaybeQuit`,
  `App_RunModalDialogOwned`).
- **Checked:** GUI click-tested; smoke suite unaffected.
- **Commit:** e924211
- **Details:** [Standalone CVR window](docs/cvr-design.md#standalone-cvr-window)

### 2026-09-20 — 1.1.0.0 and Help menus
- **What:** version 1.1.0.0; the voter Help menu gains an Export topic, and the CVR window gains
  its own Help menu (Options, Filters, Reports, Export, About).
- **Where:** `main.c` (`k_HelpExport`, `k_CvrHelp*`); the three version files.
- **Checked:** EXE 1.1.0.0; Store bundle 1.1.0.0 built.
- **Commit:** 9a494ca

### 2026-09-20 — CSV and TSV export for voter lists and CVRs
- **What:** every voter and CVR view and report exports to UTF-8 CSV or TSV (with BOM) in display
  order: File → Export Voter List / Cast Vote Records, right-click Export Selected / All, with an
  option to include the normalized fields.
- **Where:** `main.c` (`App_PromptExportPath`, `App_WriteExportUtf8`, `App_ExportReportModel`);
  `src/voter_table.c` `EeVoterTable_FormatDelimitedUtf8`; `src/ee_cvr.c`
  `EeCvr_FormatDelimitedUtf8`.
- **Checked:** smoke tests `vexport`, `cvrexp`.
- **Commit:** b6bb3d9
- **Details:** [Delimited-text export](docs/cvr-design.md#delimited-text-export-csv--tsv)

### 2026-09-20 — CVR Batch, Precinct and Ballot Style reports
- **What:** Reports → Display Batch / Precinct / Ballot Style Report… (value and ballot-record
  count, sort, copy, Include / Exclude into the CVR filter), greyed when the column has no data.
- **Where:** `main.c` `CvrValueReportWindow`; `src/ee_cvr.{c,h}` `EeCvr_FindColumnByTitle`,
  `EeCvr_ColumnHasReportableData`, `EeCvr_CollectColumnCounts`.
- **Checked:** smoke test `cvrcnt`.
- **Commit:** 5f338f2
- **Details:** [Per-column value reports](docs/cvr-design.md#per-column-value-reports-batch--precinct--ballot-style--polling-place--device-serial--voting-type)

### 2026-09-20 — CVRs from CSV and TSV
- **What:** the CVR loader reads delimited text (UTF-8 with or without BOM, UTF-16, RFC-4180
  quoting) as well as `.xlsx`; files of one election may mix formats. A row with no contest cell
  is dropped.
- **Where:** new `src/csv_sheet.{c,h}` (`EeCsv_ReadSheet`); `src/ee_cvr.c` `EeCvr_LoadFromFiles`.
- **Checked:** Travis L26 and P26 byte-identical across formats; Travis G24 and Dallas G24 match
  every count except image write-ins (Excel drops images in CSV). Smoke test `cvrcsv`.
- **Commit:** 6a430a7

### 2026-09-19 — CVR window Filter menu
- **What:** Filter… / Reset Filter in the CVR window: any column, is / is not, Include / Exclude
  with the voter filter's rules. Numeric columns take a typed value. Filtering hides rows only.
- **Where:** `main.c` (`Cvr_ApplyFilter`, `CvrWindow.disp`); `src/ee_cvr.{c,h}`
  `EeCvr_CollectColumnValues`.
- **Checked:** smoke test `cvrfilt`.
- **Commit:** 33ea85a
- **Details:** [Filtering (CVR window)](docs/cvr-design.md#filtering-cvr-window)

### 2026-09-19 — Multi-card ballot detection
- **What:** the CVR status bar reads "N ballot records" and adds "(multi-card ballots detected)"
  when a minority of rows lack a top-of-ballot contest (President, Governor, U.S. Senator). ES&S's
  "No image found" placeholder is a write-in variant. Informational only; tallies unchanged.
- **Where:** `src/ee_cvr.{c,h}` `EeCvr_HasMultiCard`; `main.c`.
- **Checked:** flags Dallas P26 Dem and G24, not Dallas P24 (combined primary) or Travis. Smoke
  test `cvrmc`.
- **Commit:** fa062ce, 5fc18d0
- **Details:** [Multi-card ballots](docs/cvr-design.md#multi-card--multi-page-ballots)

### 2026-09-19 — CVR tabulation, write-in merge, whitespace normalization
- **What:** Reports → Tabulate CVR Votes… (Contest | Selection | Votes; candidates, then write-in,
  overvote, undervote; vote-for-N summed across its columns). Edit → Options… "Merge image and text
  write-ins" (default on). Selections have space runs collapsed and ends trimmed.
- **Where:** `src/ee_cvr.{c,h}` (`EeCvr_Tabulate`, `merge_writeins`, `normalize_ws`); `main.c`
  `CvrReportWindow`; `settings.{c,h}` `CvrMergeWriteins`.
- **Checked:** exact against official results for nine elections: Travis L26, P26, PR26, G24, G20;
  Dallas P26 Rep, P26 Dem, P24, G24. Smoke tests `cvrtab`, `cvrmerge`, `cvrws`.
- **Commit:** 5a2844f, 354bf02, 5004146
- **Details:** [Phase 2 — vote tabulation](docs/cvr-design.md#phase-2--vote-tabulation-implemented)

### 2026-09-19 — "Vote for N" contests across several columns
- **What:** a multi-seat contest's blank-header continuation columns get the title "<contest> (2)"
  … and are grouped with it; a repeated identical title is a separate race. Fixed `xlsx.c`
  skipping the cell after a self-closed empty cell.
- **Where:** `src/ee_cvr.{c,h}` (`cvr_build_titles`, `col_group`); `src/xlsx.c`.
- **Checked:** Travis L26 groups checked against the official results. Smoke test `cvrmulti`.
- **Commit:** 1bafd47
- **Details:** [Multi-column contests](docs/cvr-design.md#multi-column-contests-vote-for-n)

### 2026-09-18 — Load and view ES&S cast vote records
- **What:** File → Load Cast Vote Records… opens one or more `.xlsx` CVR files of one election
  (identical headers, concatenated) into a CVR window: sparse storage, sortable columns, copy.
  `xlsx.c` shows integer numbers without ".0" and reads an image-only contest cell as
  `[write-in]`.
- **Where:** new `src/ee_cvr.{c,h}`; `main.c` (`CvrWndProc`, `App_CreateCvrMenu`,
  `Cvr_CopySelected`); `src/xlsx.c` (drawing anchors).
- **Checked:** Dallas P24 (99,999 rows, about 5 s), Travis G24 (587,090 ballots; 3,680 President
  write-ins). Smoke tests `cvr`, `writein`.
- **Commit:** eb6b70a
- **Details:** [CVR design](docs/cvr-design.md), [Write-in images](docs/xlsx-import-design.md#61-write-in-images-cells-whose-content-is-a-picture)

### 2026-09-17 — Excel (.xlsx) voter lists with a sheet picker; date and leading-zero fidelity
- **What:** `.xlsx` workbooks open as voter lists, with a sheet picker for several sheets. Dates
  show as `YYYY-MM-DD` and zero-padded numbers keep their zeros (from `styles.xml`).
- **Where:** vendored miniz 3.0.2 (`src/third_party/miniz/`); new `src/xlsx.{c,h}`
  (`EeXlsx_ListSheets`, `EeXlsx_ReadSheet`); `src/voter_table.c` shared row sink (`ingest_header`,
  `ingest_row`, `EeVoterTable_LoadXlsxSheet`); `main.c` `SheetPickerDlgProc`.
- **Checked:** smoke tests `xlsx`, `xlsxfmt`; click-tested with a 3-sheet fixture.
- **Commit:** d23839f, cc712a9
- **Details:** [XLSX import design](docs/xlsx-import-design.md),
  [Decisions](docs/xlsx-import-design.md#decisions-resolved-2026-09-17)

### 2026-09-16 — District codes no longer appended to a full address; Store association
- **What:** a jurisdiction column named `CITY` (`C10`) and a `STATE BOARD OF EDUCATION` column were
  appended to complete addresses (Travis 2026-07-06). They are skipped when the address already
  ends with its own ZIP. The package is associated with the Store; `*.pfx` is ignored.
- **Where:** `src/voter_table.c` `compose_address`, `last_token_is_zip`;
  `ElectionExplorer.Package/Package.StoreAssociation.xml`.
- **Checked:** Travis 929,662-row file. Smoke test `distcode`.
- **Commit:** b0f0494, 0a718bd

## 1.0.1.0 (initial release, September 2026; first Store bundle built 2026-09-11)

The first Store release: large voter lists, normalized data, filters, duplicates, reports, list
compare.

### 2026-09-11 — MSIX packaging for the Microsoft Store; privacy, trademarks, icon
- **What:** a packaging project builds one x64 + ARM64 `.msixupload`. The About dialog links the
  privacy policy; `PRIVACY.md` and `TRADEMARKS.md` added; logo and multi-size app icon rebuilt;
  synthetic sample data and generators for Store screenshots.
- **Where:** `ElectionExplorer.Package/` (`.wapproj`, `Package.appxmanifest`, `Images/`,
  `tools/generate-assets.ps1`, `tools/generate-icon.ps1`); `res/app.ico`; `main.c` About
  (`k_PrivacyUrl`); `res/ElectionExplorer.rc` brand strings; `docs/sample-data/`.
- **Checked:** bundle `…_1.0.1.0_x64_arm64_bundle.msixupload` built with the Store identity.
- **Commit:** 8025aad, f2b5d75, 03b85af, 553d8fa, 41a8317, 88f7bf6, 91444ae

### 2026-09-10 — Options saved in the registry
- **What:** zoom, map engine, copy-with-normalized-data and surname-first persist per user under
  `HKCU\Software\WheelGroupTech\ElectionExplorer` (virtualized transparently under MSIX).
- **Where:** new `src/settings.{c,h}` (`EeSettings_Load` / `Save`); `main.c` `g_settings`.
- **Checked:** smoke test `settings` (throwaway test key); Debug and Release x64 clean.
- **Commit:** 4fc4af6 (formatting cleanup: 5c6e623)

### 2026-09-08 — Version 1.0.1.0; About "Open Source" line
- **What:** version 0.1.0.0 → 1.0.1.0; the About dialog labels the GitHub link "Election Explorer
  is Open Source:".
- **Where:** `res/ElectionExplorer.rc`, `res/app.manifest`, `main.c` `AboutDlgProc`.
- **Commit:** e163c62

### 2026-09-07 — Compare: canonical addresses and the Differences view
- **What:** normalized addresses use one style (`street[, unit], City, STATE ZIP[-ZIP4]`); compare
  ignores formatting, the trailing state and ZIP+4 precision. Show Differences… lists each changed
  voter's differing fields side by side, sortable and copyable.
- **Where:** `src/voter_table.{c,h}` (`compose_address`, `ee_canon_for_compare`,
  `ee_canon_address_for_compare`, `EeVoterTable_CollectDifferences`); `main.c` `k_DiffClassName`.
- **Checked:** smoke tests `cmpfmt`, `cmpstate`, `cmpzip`, `cmpdiff`.
- **Commit:** cb21055, 74871da, e613c4b, 5ea9bd5

### 2026-09-06 — Compare grades name and address changes as minor or major
- **What:** name and address changes are graded by case-insensitive edit distance; a precinct
  change is flagged only when the address is unchanged.
- **Where:** `src/voter_table.c` (`ee_levenshtein_ci`, `EE_CMP_MINOR_MAX_EDITS` = 4,
  `EE_CMP_MINOR_MAX_PCT` = 25%).
- **Commit:** 8741f69

### 2026-09-05 — Help menu and About; Voter ID and banner-row fixes
- **What:** a Help menu with feature topics and an About dialog. `ID_VOTER` is a Voter ID header.
  A leading banner row before the header is skipped.
- **Where:** `main.c`; `src/voter_table.c`.
- **Checked:** smoke tests `idvoter`, `preamble`.
- **Commit:** 5fbcacb, 0df8210, 19e989d

### 2026-09-04 — Compare two voter lists by Voter ID
- **What:** a Compare menu lists the other open lists; the Compare Summary counts added, removed,
  changed and identical voters and highlights them in each grid.
- **Where:** `src/voter_table.{c,h}` `EeVoterTable_CompareByVoterId`; `main.c` (`CompareWndProc`,
  `App_StartCompare`, `App_ApplyMarks`).
- **Checked:** smoke test `cmp`; all four configurations build with 0 warnings; click-tested.
- **Commit:** 7be360c (build warnings: cbbf2a0)

### 2026-09-03 — Precinct and Address reports
- **What:** Reports → Display Precinct / Address Report… with voter counts per value, a
  "(blank)" row, sort, copy, Include / Exclude and Show in Maps; styled headers and a status bar.
- **Where:** `main.c` (`ReportWndProc`, `App_ShowReport`); `src/voter_table.{c,h}`
  `EeVoterTable_CollectValueCounts`.
- **Checked:** smoke test `valcount`.
- **Commit:** 98574f8, 278b775

### 2026-09-03 — Fast duplicate scans
- **What:** Show Duplicate Voters (same name and date of birth) added; both duplicate scans became
  O(n) with a row-mark view instead of one filter rule per ID, cancelable for large lists, sorted
  by their key, with Filter → Reset View.
- **Where:** `src/voter_table.{c,h}` (`EeVoterTable_MarkDuplicateVoterIds`,
  `…VotersByNameDob`); `main.c` (`AppState.mark_*`, `App_SortByTableColumnAscending`).
- **Checked:** Dallas 1.48M rows: name + DOB scan 373 ms, Voter ID 213 ms (were minutes). Smoke
  tests `dupvoter`, `markdup`.
- **Commit:** 20fe6aa, 207da43, c3fbfec, b4823ba

### 2026-08-31 — Duplicate Voter IDs; Precinct in the normalized pane
- **What:** Filter → Show Duplicate Voter IDs…. The frozen pane adds Precinct (integer precinct;
  letters and dotted subdivisions dropped).
- **Where:** `src/voter_table.{c,h}`; `main.c`.
- **Checked:** smoke tests `dupvuid`, `pct`.
- **Commit:** e2fd687, 8420609
- **Details:** `docs/voter-list.md`

## Development builds (0.1.0.0, August 2026)

Everything here shipped in 1.0.1.0.

### 2026-08-30 — Normalized addresses, block numbers, partial birth dates, links
- **What:** complete-address columns are used as the street line; `LOT` units dropped; ZIP tails
  tidied; "6007.0" house numbers shown as 6007; masked birth dates (`2005`, `*/*/2005`) sort and
  filter by year. Right-click an `https://` cell → Open link…; more name-part headers recognized;
  filter dialog layout adjusted.
- **Where:** `src/voter_table.c`; `main.c`.
- **Checked:** smoke tests `lotunit`, `zipdash`, `blkdot`, `dobpart`, `nameparts`.
- **Commit:** 8ad4e2e, fd735e3, 2e11608, 4b17cf9, 771e9f1
- **Details:** `docs/voter-list.md`

### 2026-08-27 — Date columns sort and filter as dates
- **What:** columns titled with "Date", EDR or DOB sort as calendar dates; less than / more than
  compare dates in the filter.
- **Where:** `src/voter_table.{c,h}`, `src/filter.{c,h}`.
- **Checked:** smoke test `datesort`.
- **Commit:** 402b9a9, 8646744

### 2026-08-25 — Show in Maps; faster filtering
- **What:** right-click an address → Show in Maps… (Google, Bing, Apple, OpenStreetMap). Filter
  performance improved; less than / more than offered only for number or date columns; the window
  redraws correctly after the filter dialog closes.
- **Where:** `main.c`; `src/filter.c`; `src/voter_table.c`.
- **Checked:** smoke tests `resdup`, `agehdr`.
- **Commit:** f8b4442, bf64c64, 56b2bf0, 7e20d73

### 2026-08-23 — Filter, several lists at once, normalized address
- **What:** a Process Monitor-style Filter dialog (Ctrl+L) with Include / Exclude rules. Several
  voter lists open in their own windows. The normalized address is built from residence columns,
  ignoring mailing columns.
- **Where:** new `src/filter.{c,h}`; `main.c`; `src/voter_table.c`.
- **Checked:** smoke tests `filter`, `resaddr`.
- **Commit:** d53a7e0, 06e37a8, a921fd2

### 2026-08-22 — Normalized address in the frozen pane
- **What:** the frozen pane shows a composed residence address; a ZIP+4 shows only when its
  extra digits exist and are not zeros.
- **Where:** `src/voter_table.{c,h}`; `main.c`.
- **Checked:** smoke test `zip4`.
- **Commit:** 45c9eeb

### 2026-08-20 — Copy, surname-first names, pane titles, zoom, selection, more columns
- **What:** Edit → Copy with an option to prepend the normalized data; a surname-first Name
  option; bold grey pane titles; zoom 50–250%; the system highlight across both panes; up to
  1,024 display columns.
- **Where:** `main.c`; `src/voter_table.{c,h}`.
- **Commit:** ecce05c, cadfe10, d4108a7, f639ff3, e35fabc, a3baa53

### 2026-08-19 — Load dialog and frozen pane default
- **What:** the load dialog's Cancel no longer overlaps the progress bar; the 320 DIP frozen-pane
  default is applied before the first layout.
- **Where:** `main.c`.
- **Commit:** f03d13b

### 2026-08-17 — Application icon
- **What:** the first application icon.
- **Where:** `res/app.ico`, `res/ElectionExplorer.rc`.
- **Commit:** 33556ec

### 2026-08-08 — Load and display large voter lists
- **What:** CSV / tab-delimited voter lists load on a background thread with a cancelable
  progress dialog into a DPI-aware dual-pane virtual grid (frozen Voter ID and Name, resizable
  splitter, sort).
- **Where:** `main.c`, `src/voter_table.{c,h}`; `test/smoke_load.c` and sample files.
- **Commit:** e43b5d7
- **Details:** `docs/voter-list.md`

### 2026-08-08 — Scaffold
- **What:** the Win32 GUI solution (C11, no MFC, static CRT, VS 2026 `v145`, x64 / ARM64 Debug and
  Release via `Applications.sln`).
- **Where:** `src/main.c`, `res/`.
- **Commit:** 29ca0bc
