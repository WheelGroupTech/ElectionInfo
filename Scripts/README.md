# Scripts

Python scripts for processing and analyzing election data: ES&S cast vote records
(CVRs), scanner results tapes, Travis County voter registration and roster files,
and Travis Central Appraisal District (TCAD) property exports.

Most tools are plain Python scripts run from a terminal. Several folders include
their own detailed `README.md` files with setup steps, expected inputs, and sample
commands.

> Looking for the compiled desktop tools instead? See
> [`../Applications/README.md`](../Applications/README.md) (Election Explorer).

## Layout

| Directory | Purpose |
|-----------|---------|
| [`Documentation/`](Documentation/) | Build the PDF version of the repository's election data formats document |
| [`ES&S/`](ES&S/) | Process and analyze ES&S CVR, ballot, and audit exports |
| [`Results_Tapes/`](Results_Tapes/) | OCR/process ES&S DS200 results-tape TIFF images and analyze captured totals |
| [`Travis_County_Appraisal_District/`](Travis_County_Appraisal_District/) | Parse TCAD certified appraisal exports into property CSV files |
| [`Travis_County_Elections/`](Travis_County_Elections/) | Election-specific Travis County roster, registration, RID, check-in, and ballot tools |
| [`Travis_County_Voter_Registration/`](Travis_County_Voter_Registration/) | General Travis County voter-registration list analysis and property matching |

---

## `Documentation/`

Tools for the repository's documents. They need Microsoft Edge and `python -m pip install markdown pymupdf`.

| File | Overview |
|------|----------|
| `build_election_data_formats_pdf.py` | Builds `ELECTION-DATA-FORMATS.pdf` from `ELECTION-DATA-FORMATS.md` (both at the repository root): converts the Markdown to HTML, draws the Mermaid diagram as HTML boxes, points repository links at GitHub, prints with headless Edge, and adds page-number footers. Rerun it whenever the Markdown changes. Given an input path it builds any other Markdown document in the repository, such as a county review, writing the PDF beside the input unless an output path is given and taking the footer and the PDF title from that document's own first heading |

---

## `ES&S/`

Scripts for working with **Election Systems & Software (ES&S)** cast vote record and related EMS/export files.

| File | Overview |
|------|----------|
| `process_cvr_files.py` | Processes ES&S cast vote record (CVR) export files |
| `analyze_cvr_data.py` | Analyzes CVR data previously processed into local database/output files |
| `process_ess_ballot_files.py` | Processes ES&S ballot-related export files |
| `process_ess_audit_file.py` | Processes ES&S audit export files |

---

## `Results_Tapes/`

Tools for **DS200 scanner results tapes** captured as TIFF images (for example from Dallas County or similar ES&S tape exports).

| File | Overview |
|------|----------|
| `process_tif_results_tapes.py` | Processes TIFF images of ES&S DS200 results tapes and stores extracted data |
| `analyze_tif_results_tapes_data.py` | Analyzes results-tape data produced by `process_tif_results_tapes.py` (uses the local `results_dbfile.*` shelve files) |
| `analyze_dallas_missing_tapes.py` | Compares expected vs captured Dallas results tapes to help identify missing tapes |
| `verify_results_tape.py` | Verifies one DS200 results tape against the CVRs it reports: OCRs the tape, selects the location's ballots by ballot-style match to the check-in roster (finding central-count rescans and replacement scanners), and compares every vote line using OCR plus digit-template matching. Writes a report, a line-by-line CSV, and review sheets of tape-image crops for any line a person must read. Flags reprinted tapes and scan-stitch duplicates. Run with `--help` for options. |

---

## `Travis_County_Appraisal_District/`

Utilities for Travis Central Appraisal District public appraisal exports. Detailed usage is in [`Travis_County_Appraisal_District/README.md`](Travis_County_Appraisal_District/README.md).

| File | Overview |
|------|----------|
| `parse_appraisal_data.py` | Reads TCAD fixed-width export files (`PROP.TXT`, `IMP_INFO.TXT`) and writes property address / improvement-type CSVs for voter-list verification |
| `README.md` | Source-data links, export layout notes, and script usage |

Typical outputs include `travis_properties.csv` and `travis_improv_types.csv`.

---

## `Travis_County_Elections/`

Election-cycle scripts for Travis County public data: Excel voter rosters, registered-voter lists, check-ins, RID lists, voter history, and some ES&S ballot/EMS helpers.

### Shared / older roster tools

| File | Overview |
|------|----------|
| `process_travis_voter_rosters.py` | Generic processor for Travis County Excel voter rosters |
| `process_travis_voter_rosters_2025_11_04.py` | Roster processor variant tied to the 2025-11-04 election data set |

### `2026-03-03_Primary/`

Scripts for the **March 3, 2026 Travis County Primary**. See [`Travis_County_Elections/2026-03-03_Primary/README.md`](Travis_County_Elections/2026-03-03_Primary/README.md) for full workflow details.

| File | Overview |
|------|----------|
| `process_p26_travis_voter_rosters.py` | Builds `VoterRosterDatabase.dat` / `voter_roster.csv` from BBM / EV / ED Excel rosters (usually run first) |
| `process_p26_travis_registered_voters.py` | Compares roster data to registered-voter CSV file(s) |
| `process_p26_travis_checkins.py` | Compares roster data to check-in CSV data |
| `process_p26_voter_history.py` | Merges voting history with 2026 primary participation and writes history output |
| `process_p26_rid_voters.py` | Summarizes Reasonable Impediment Declaration (RID) Excel lists against the roster |
| `generate_p26_conv_lists.py` | Builds Republican and Democratic convention voter lists |
| `generate_p26_rep_precinct_lists.py` | Builds per-precinct Republican primary voter CSV lists |
| `process_p26_sample_bbm_ballots.py` | Splits a sample BBM ballot PDF into individual sample ballot PDFs |
| `process_p26_ess_test_deck.py` | Splits ES&S EMS test-deck PDFs into per-page ballot-style PDFs |
| `process_p26_test_desk_ballots.py` | Reads barcodes from ballot-style PDF images into `ess_p26_ballots.dat` |
| `process_p26_ballot_detail_listing_csv.py` | Cleans ES&S Ballot Detail Listing CSV data and derives oval barcode values |
| `analyze_p26_datafiles.py` | Tallies selections / overvotes / undervotes from contest and ballot-style data |
| `README.md` | Primary-election pipeline documentation |

### `2026-05-02_Local/`

Scripts for the **May 2, 2026 Travis County local election**.

| File | Overview |
|------|----------|
| `process_l26_travis_voter_rosters.py` | Builds the local-election voter roster database from Travis Excel rosters |
| `process_l26_travis_registered_voters.py` | Compares the local-election roster to registered-voter list data |

### `2026-05-26_Primary_Runoff/`

Scripts for the **May 26, 2026 Travis County primary runoff**.

| File | Overview |
|------|----------|
| `process_pr26_travis_voter_rosters.py` | Builds the runoff voter roster database from Travis Excel rosters |
| `process_pr26_travis_registered_voters.py` | Compares the runoff roster to registered-voter list data |
| `merge_sup_into_pr26_travis_registered_voters.py` | Merges a supplemental registered-voter list into the main runoff registered-voter file |
| `process_pr26_rid_voters.py` | Summarizes RID lists against the runoff voter roster |

### `2026-11-03_General/`

Scripts for the **November 3, 2026 Travis County Joint General and Special Elections**. The ballot tools check the county's ES&S EVS 6.3 sample ballots against its Ballot Detail Listing. They need PyMuPDF (`pymupdf`), plus `openpyxl` for the Excel listing.

| File | Overview |
|------|----------|
| `process_g26_travis_voter_rosters.py` | Builds the general-election voter roster database from Travis Excel rosters |
| `process_g26_sample_bbm_ballots.py` | Splits the combined sample-ballot PDF (each ballot style three times: full, federal-only, and limited ballot) into per-style PDFs in `Full/`, `Federal/`, and `LB/` folders |
| `parse_ballot_detail_listing.py` | Reads the Ballot Detail Listing (Excel or CSV export) and writes one CSV row per oval with its card, side, grid row/column, and six-digit `CCRRSP` barcode |
| `compare_listing_to_sample_ballots.py` | Checks the sample ballots (the combined PDF or a folder of per-style PDFs) against the parsed listing: oval positions and labels, the card code marks, sheet/page footers, and missing or duplicate cards |
| `compare_proposition_translations.py` | Extracts the English and Spanish text of every proposition, flags untranslated headers, numbers or tax-increase statements in only one language, wording that differs between styles, and propositions missing from limited ballots, and writes a side-by-side CSV for translation review |

The `dormant_review_*` scripts rebuild the *Travis County G26 Dormant Voter Review* of December 2, 2026 in `State_Election_Info/Texas_Election_Info/`, which finds the G26 voters who were registered for the earlier elections but voted only in G26, and the subset with no recorded vote in the previous ten years. Run stages 1, 2, 3 and 5 in that order; stage 4 only prints tables and can be run any time after stage 2, and stage 6 checks the finished records file and can be run any time after stage 5. They need `openpyxl`, and roughly 3 GB of free disk for the intermediate files. Set `DORMANT_REVIEW_WORK` to choose where those go (the default is a `travis_g26_dormant_review` folder under the system temp directory).

| File | Overview |
|------|----------|
| `dormant_review_1_rosters.py` | Stage 1: reads the published roster ZIPs for G23 through G26 and the SOS per-day roster files, and writes the voter sets (VUIDs, ballot types, roster dates) to `rosters.pkl` |
| `dormant_review_2_slim.py` | Stage 2: streams the four `Registered_Voters_With_History` exports, the three `Registered_Voter_List` files and the final OLRV once each, and writes one compact row per G26 voter to `slim.csv` |
| `dormant_review_3_records.py` | Stage 3: builds the two groups the review reports, prints the reproduction and credibility checks, and writes the review's `_Records.csv` |
| `dormant_review_4_tables.py` | Stage 4: recomputes every distribution table in the review - age, voting method, status, last recorded vote, years registered, ZIP, precinct, and the dormancy spans from 2 to 25 years. Prints only |
| `dormant_review_5_addresses.py` | Stage 5: joins the voter's name, their registered residential address, and the mailing address where it differs, from the county's registered-voter lists onto the rows of the records file |
| `dormant_review_6_shared_names.py` | Stage 6: for every name string that more than one VUID carries, compares the dates of birth in the Official List of Registered Voters - the one Travis file that has them - to say whether the records are separate voters or a duplicate registration. Prints whether the dates agree and how far apart they are, never a date of birth. Exits non-zero if any shared name string shares a date of birth |
| `dormant_review_common.py` | Shared paths, dates and date parsing for the six stages |
| `dormant_review_elections.py` | The registrar's vote-history column codes, newest first, with election dates and readable labels |

---

## `Travis_County_Voter_Registration/`

General-purpose tools for Travis County **voter registration CSV** files (not tied to a single election day). Detailed usage is in [`Travis_County_Voter_Registration/README.md`](Travis_County_Voter_Registration/README.md).

| File | Overview |
|------|----------|
| `process_registered_voters.py` | Counts unique voters, finds duplicate VUIDs / possible multi-registrations, and can diff two registration lists |
| `analyze_travis_precinct_changes.py` | Summarizes precincts and State Senate districts; with two files, estimates precinct changes by address |
| `process_registered_voters_with_property_data.py` | Matches voter addresses to TCAD-style property data and flags non-residential or unmatched addresses |
| `README.md` | Beginner and advanced usage, column expectations, and data-source notes |

Public Travis County voter registration files are available from:

https://voter-registration-maps-traviscountytx.hub.arcgis.com/pages/data-files-and-reference

TCAD property extracts used with the property-matching script are described under [`Travis_County_Appraisal_District/`](Travis_County_Appraisal_District/).
