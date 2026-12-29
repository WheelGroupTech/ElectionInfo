# Election Explorer versioning

Election Explorer has one version on Windows, macOS and Linux: the Microsoft Store app's. This
page lists every place the version is stored, which of them are edited by hand and which are made
from them, and the steps to change it.

Current version: **1.6.5.0** (set 2026-12-11).

## The version's form

- **Four numbers, `major.minor.patch.0`.** The Microsoft Store requires the fourth number (the
  revision) to be `0`. Release notes and the Store say the first three ("New in 1.6.5").
- **The Mac takes three numbers** (`1.6.5`). Apple allows at most three in
  `CFBundleShortVersionString` and `CFBundleVersion`, and the fourth is always `0` anyway.
- **Every store wants a higher version for each upload:**
  - **Microsoft Store:** a new package must have a higher version than the one published.
  - **Mac App Store:** every upload needs a higher `CFBundleVersion`, even one Apple rejected.
    A rejected Mac build therefore takes the next version on all three platforms, so they stay
    in sync.
  - **Flathub:** the AppStream data's newest `<release>` is the version Flathub shows.

## Where the version is stored

### Edited by hand (four files)

| File | What holds the version | Used by |
|---|---|---|
| `res/ElectionExplorer.rc` | `FILEVERSION 1,6,5,0`, `PRODUCTVERSION 1,6,5,0`, and the `"FileVersion"` and `"ProductVersion"` strings `"1.6.5.0"` | **The source for all three platforms.** On Windows, the exe's version resource (Properties > Details, and the About box). CMake reads `PRODUCTVERSION` for macOS and Linux. |
| `res/app.manifest` | `<assemblyIdentity version="1.6.5.0">` | The Windows exe's side-by-side manifest |
| `../ElectionExplorer.Package/Package.appxmanifest` | `<Identity Version="1.6.5.0">` | The MSIX package and the Microsoft Store |
| `res/linux/com.wheelgrouptech.ElectionExplorer.metainfo.xml` | A new first `<release version="1.6.5.0" date="...">` with a description | Linux software centers and Flathub. The older `<release>` entries stay below it. |

### Made from `ElectionExplorer.rc` (never edit these)

| Where | How | Shows up as |
|---|---|---|
| **Windows About box** | `main.c` `App_GetVersionString` reads the running exe's version resource with `GetFileVersionInfoW` | "Version 1.6.5.0" |
| **CMake** (`CMakeLists.txt`, before `project()`) | Reads the `.rc`'s `PRODUCTVERSION` line into `EE_VERSION` (`1.6.5.0`) and `EE_VERSION_MAC` (`1.6.5`). Configuring stops with an error if the line is missing. The `.rc` is a configure dependency (`CMAKE_CONFIGURE_DEPENDS`), so the next `cmake --build` configures again after a bump. | The configure line "Election Explorer 1.6.5.0", and `project(... VERSION ...)` |
| `src/ui/ee_version.h.in` → `generated/ee_version.h` | `configure_file`, as `EE_VERSION_STRING` | The Mac's About panel, the Linux About window, and `--version` on both ("Election Explorer 1.6.5.0") |
| `res/macos/Info.plist.in` → the bundle's `Info.plist` | `configure_file` with `EE_VERSION_MAC` | `CFBundleShortVersionString` and `CFBundleVersion` (`1.6.5`): the Finder's Get Info and the App Store |
| **The MSIX file names** | The `.wapproj` build, from `Package.appxmanifest` | `Build/msix/ElectionExplorer.Package_1.6.5.0_x64_arm64_bundle.msixupload` |

### Release notes, by version (not read by any build)

| File | What to add |
|---|---|
| `RELEASES.md` | The Store's "What's new in this version" text, under `## 1.6.5.0 (submitted YYYY-MM-DD)`, when the version is submitted |
| `CHANGELOG.md` | The engineering record. Entries go under `## Unreleased: 1.6.5.0 (after 1.6.1.0)`, renamed `## 1.6.5.0 (submitted YYYY-MM-DD)` when submitted |
| `metainfo.xml` `<release>` description | A short user-facing summary (above). Set its `date` to the release date. |

## Changing the version

1. **Pick the version:** `major.minor.patch.0`, higher than every version uploaded to any of the
   three stores, including a rejected Mac build.
2. **Edit the four hand-kept files** (table above): the `.rc` (all four places), `app.manifest`,
   `Package.appxmanifest`, and a new first `<release>` in the metainfo.
3. **Rename the CHANGELOG's "Unreleased" heading** to name the new version, and add an entry for
   the change.
4. **Check every file agrees.** No hand-kept file may still hold the old version (the older
   `<release>` entries are history and stay):
   ```
   git grep -n "1\.6\.1\.0\|1,6,1,0" -- res ../ElectionExplorer.Package/Package.appxmanifest
   ```
   Run from `Applications/ElectionExplorer/`, with the old version in the pattern. The only line
   it should list is the metainfo's previous `<release>`.
5. **Build and check each platform:**
   - **macOS and Linux build folders:** `cmake --build` configures again by itself when the
     `.rc` changes. A build folder last configured before 2026-12-11 (before that dependency
     was added) keeps the old version until `cmake --preset <name>` is run once. Check the
     version every time: `--version`, or the configure line "Election Explorer 1.6.5.0".
   - **Windows:** build Release x64 and ARM64 (`ElectionExplorer.vcxproj`). The exe's
     Properties > Details and Help > About show 1.6.5.0.
   - **The Store bundle:** an incremental build can pack an `AppxManifest.xml` still at the
     old version into a bundle named with the new one (it happened at 1.4.0.0). Before building
     the upload:
     - delete the package's `bin/`, `obj/` and `BundleArtifacts/` (under
       `ElectionExplorer.Package/`), and build with `/t:Rebuild`;
     - then unzip the `.msixupload` and check that every inner `AppxManifest.xml`'s
       `Identity Version` is 1.6.5.0.
   - **macOS:** `cmake --preset mac-universal-release`, which prints "Election Explorer 1.6.5.0".
     Build it; `--version` prints 1.6.5.0, and the bundle's `CFBundleShortVersionString` is
     `1.6.5`:
     ```
     plutil -extract CFBundleShortVersionString raw "../Build/mac-universal-release/ElectionExplorer/Election Explorer.app/Contents/Info.plist"
     ```
   - **Linux:** configure and build a preset; `--version` prints 1.6.5.0. `ctest` runs
     `metainfo_version`, which fails until the metainfo's first `<release>` is the `.rc`'s
     version. `appstreamcli validate` checks the metainfo file.
6. **When submitting:**
   - when a version goes to both stores, submit to Apple first and to Microsoft once Apple
     approves, so a rejection does not leave the stores on different versions (1.6.5);
   - add the `RELEASES.md` note;
   - set the metainfo `<release>` date;
   - date the CHANGELOG heading;
   - update `STORE-LISTING.txt` and the Help topics if the release adds features they describe.

## The checks that catch a missed file

- **`metainfo_version` (ctest, macOS and Linux):** the metainfo's newest release must equal the
  `.rc`'s version (`test/check_metainfo.cmake`).
- **Not checked automatically:** `app.manifest` and `Package.appxmanifest` against the `.rc`.
  Step 4's `git grep` covers them.

See also [packaging-design.md](packaging-design.md) (P5: the version decision) and
[`ElectionExplorer.Package/README.md`](../../ElectionExplorer.Package/README.md) (building the
Store bundle).
