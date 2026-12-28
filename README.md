# ElectionInfo

Tools and reference data for working with U.S. election data. The centerpiece is
**Election Explorer**, a native desktop application for Windows and the Mac for viewing
voter lists, voter rosters, cast vote records (CVRs), election results, and voting system
audit logs. The repository also includes a collection of Python analysis scripts and some
public reference datasets.

## Start here: Election Explorer

Election Explorer opens the election data files counties publish, and lets you browse, filter,
tabulate, and compare them on your own computer. It has no accounts and never uploads your
files. For help, see the
[support page](https://wheelgrouptech.github.io/ElectionInfo/Applications/ElectionExplorer/SUPPORT)
and the
[privacy policy](https://wheelgrouptech.github.io/ElectionInfo/Applications/ElectionExplorer/PRIVACY).

The source code is in [`Applications/ElectionExplorer/`](Applications/ElectionExplorer/).
The Windows app is built with Visual Studio
([`Applications/README.md`](Applications/README.md)), and the Mac app with CMake
([`CMakeLists.txt`](Applications/ElectionExplorer/CMakeLists.txt)). Small made-up files to try
it with are in [`test/`](Applications/ElectionExplorer/test/).

The full county data files the app can open (cast vote records, voter lists, voter rosters,
election results, and audit logs) are kept locally in `Election_CVRs/`, `Voter_Lists/`,
`Voter_Rosters/`, `Election_Results/`, and `Audit_Logs/`. These
folders are **not** in the repository — they are `.gitignore`d because the files
are too large for GitHub, so they only appear if you add them yourself. None of
the analysis scripts depend on them.

For why election records are so hard to work with, and what each kind of record looks like
(voter lists, rosters, cast vote records, results and audit logs), see
[`ELECTION-DATA-FORMATS.md`](ELECTION-DATA-FORMATS.md).

## Repository layout

| Directory | Purpose |
|-----------|---------|
| [`Applications/`](Applications/) | **Election Explorer** desktop app for Windows and the Mac (build outputs under `Build/`) |
| [`Scripts/`](Scripts/) | Python scripts for analyzing ES&S CVRs, results tapes, and Travis County voter/property data |
| [`State_Election_Info/`](State_Election_Info/) | Reference dataset of each state's election code, election-administration agency, and voter portal |
| [`Reports/`](Reports/) | Published analysis reports, such as the [Travis County G26 audit log review](https://wheelgrouptech.github.io/ElectionInfo/Reports/TX_Travis_County/G26_Audit_Log_Review.html) |

Local-only county data for Election Explorer (`Election_CVRs/`, `Voter_Lists/`,
`Voter_Rosters/`, `Election_Results/`, `Audit_Logs/`) is `.gitignore`d and not part of the
repository.

## Scripts

The [`Scripts/`](Scripts/) directory holds command-line Python tools for
processing ES&S CVRs and results tapes, and Travis County voter registration,
roster, and property (TCAD) data. Most visitors won't need these.

See [`Scripts/README.md`](Scripts/README.md) for the full list of scripts and
what each one does.

## Reference data

[`State_Election_Info/`](State_Election_Info/) is a reference **dataset** (not
scripts) of official state-government election resources for all 50 states: each
state's statutory election code (citation + source URL), its chief
election-administration agency and website, and its public voter portal. See
[`State_Election_Info/README.md`](State_Election_Info/README.md) for the record
schema and regeneration steps.

## License

See [`LICENSE`](LICENSE).
