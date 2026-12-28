# Packaging for macOS and Linux

Ship the macOS and Linux ports ([cross-platform-design.md](cross-platform-design.md)) the way the
Windows app ships through the Microsoft Store: as one product, at the same version, with the same
art.

## Decisions (the user, 2026-12-07)

| # | Decision |
|---|---|
| P1 | **The Mac:** both the **Mac App Store** and a **Developer ID-signed, notarized DMG**, from one sandboxed build. The user has an Apple Developer Program membership. |
| P2 | **Linux:** **Flatpak on Flathub** first. |
| P3 | **App ID:** `com.wheelgrouptech.ElectionExplorer` on Flathub and the Mac (the bundle identifier), and GTK's application ID. WheelGroupTech owns wheelgrouptech.com, where Flathub's verification file goes. |
| P4 | **Oldest macOS:** 13 Ventura. |
| P5 | **Version:** the Windows Store app's, kept in sync (`res/ElectionExplorer.rc`, which `Package.appxmanifest` follows). |
| P6 | **Icons:** the Windows icon's art and crop (`ElectionExplorer.Package/tools/logo-source.png`). |

Signing, notarizing, uploading and every account step are the user's: the scripts take the
signing identity's name and a notarytool keychain profile, never a password or key.

## Steps

1. **The app's identity** (done, below): version, icons, About box, the Mac's Info.plist, the
   Linux desktop entry, AppStream data and install rules.
2. **The Mac's App Sandbox** (done, below; tried by hand by the user, 2026-12-11):
   entitlements (`com.apple.security.app-sandbox`, `files.user-selected.read-write`), the
   hardened runtime, and a privacy manifest (`PrivacyInfo.xcprivacy`). The app is run ad-hoc
   signed and sandboxed on the Intel Mac, and each way it reads or writes a file is tried.
3. **Mac distribution scripts** (`packaging/macos/`; written and tried ad hoc, below):
   - **DMG:** sign with the Developer ID Application identity, notarize (`xcrun notarytool`
     with the user's keychain profile), staple, and make the DMG.
   - **Mac App Store:** sign with Apple Distribution and build the `.pkg` with the Mac Installer
     Distribution identity (`productbuild`); the user uploads it with Transporter.
   - **App Store Connect listing:** the Windows Store text (`STORE-LISTING.txt`), the privacy
     policy URL, and Mac screenshots.
4. **The Flatpak** (`packaging/flatpak/`): a manifest on the GNOME runtime that builds
   Leptonica, Tesseract and the English data (the versions the Linux OCR was tuned with:
   Tesseract 5.3.4 and Ubuntu's `tesseract-ocr-eng`, unless the user chooses newer), then the app
   with CMake.
   - **Permissions:** Wayland, X11 fallback, IPC and DRI, and no file system access: files come
     through the portals (GTK's file dialogs, `GtkUriLauncher`).
   - **Building it:** needs `flatpak`, `flatpak-builder` and the runtime in WSL (an install, so
     the user's OK first).
   - **Then:** screenshots in the AppStream data, the sandbox tried as in step 2, and the
     Flathub submission (the user's pull request to `flathub/flathub` and the domain
     verification).
5. **CI (optional):** an unsigned `.app` and the Flatpak built on each push as artifacts.

**Each release** (with the Windows Store version; every file and step: [versioning.md](versioning.md)):
- Bump `res/ElectionExplorer.rc`, `res/app.manifest` and `Package.appxmanifest`, as now.
- Add a `<release>` to the AppStream data: the `metainfo_version` test fails until it is there.
- Add the note to `RELEASES.md`.
- Build all three from the same commit.
- **The Mac App Store needs a new `CFBundleVersion` for every upload**, and it takes at most
  three numbers. A rejected Mac build cannot be uploaded again at the same version, so it takes
  the next version on all three platforms (settled in step 3; [versioning.md](versioning.md)).

## Step 1: the app's identity (2026-12-07)

- **Version (P5):** CMake reads `PRODUCTVERSION` from `res/ElectionExplorer.rc` (1.6.1.0) before
  `project()`:
  - `ee_version.h` is generated from `src/ui/ee_version.h.in` (`EE_VERSION_STRING`).
  - The Mac's `CFBundleShortVersionString` and `CFBundleVersion` are its first three numbers
    (1.6.1): Apple takes at most three, and the Store's fourth is always 0.
  - `--version` prints "Election Explorer 1.6.1.0" on both.
- **Icons (P6):** `ElectionExplorer.Package/tools/generate-port-icons.ps1` (new; ImageMagick, as
  `generate-icon.ps1`) makes `res/icons/icon-<n>.png` for 16 to 1024 pixels. It uses the Windows
  icon's steps: trim, square crop, inset to 928 of 1024 as 232 of 256. The files are committed,
  and the same each run.
  - **Mac:** CMake builds `AppIcon.icns` with `iconutil` (the ten iconset images) into the
    bundle's Resources.
  - **Linux:** `cmake --install` puts 16 to 512 in `share/icons/hicolor/<n>x<n>/apps` as
    `com.wheelgrouptech.ElectionExplorer.png`.
- **About (Windows' `AboutDlgProc`):** "Election Explorer", the version as Windows shows it
  (1.6.1.0), "A powerful tool to view, compare, and analyze election data.", and the links to the
  source and the privacy policy (`src/ui/ee_ui_about.h`, new).
  - **Mac:** the standard About panel with those credits; the bundle gives the icon, name and
    copyright.
  - **Linux:** a window of its own laid out as Windows' box (`ee_gtk_show_about` in
    `help_window.c`): the icon, the name and version, the description, each link under its
    caption, the copyright, and OK (Enter, Esc). It said "0.1 (prototype)" before.
    - GTK's About dialog, used first, showed only the website link on its page: the privacy
      policy was under Credits, and it showed no copyright.
    - `--about` with `--snapshot` makes the PNG.
  - **The copyright** ("Copyright © 2024–2026 WheelGroupTech. MIT License.") is `EE_COPYRIGHT` in
    CMake, for the Info.plist and `ee_version.h`'s `EE_COPYRIGHT_STRING`.
- **The Mac's Info.plist** (`res/macos/Info.plist.in`, new):
  - **Identity:** the bundle ID (P3), the version, `AppIcon`.
  - **System:** `LSMinimumSystemVersion` 13.0 (P4; `CMAKE_OSX_DEPLOYMENT_TARGET`, set when
    empty), category Productivity, `ITSAppUsesNonExemptEncryption` false (no network, no
    cryptography), high resolution.
  - **Copyright:** "Copyright © 2024–2026 WheelGroupTech. MIT License."
  - **No document types** at first, as the Windows package declares no file associations; the
    voter lists' were added in step 2, at the user's choice (below).
- **Linux** (`res/linux/`, new):
  - **The desktop entry** `com.wheelgrouptech.ElectionExplorer.desktop`: categories Office and
    Viewer.
  - **The AppStream data** `com.wheelgrouptech.ElectionExplorer.metainfo.xml`: summary,
    description from the Store listing, MIT, links, OARS rating, and the release 1.6.1.0.
  - **`cmake --install`** puts the program, these two files and the icons in the standard places.
  - **GTK:** the application ID is the app ID, and the default window icon its icon.
  - **The icon built in:** `res/linux/ee_resources.gresource.xml.in` puts the 64, 128 and 256
    pixel icons in a GResource (`glib-compile-resources`, part of GLib's development files) under
    `/com/wheelgrouptech/ElectionExplorer/icons`. GtkApplication adds that path to the icon
    theme, so the About window and the window have the icon before the app is installed.
  - **The dock or taskbar icon** comes from the installed desktop entry (GNOME matches the
    window's application ID to it). To try it outside the Flatpak, install to your home folder:
    `cmake --install ../Build/linux-x64-release/ElectionExplorer/obj --prefix ~/.local`.
- **Test:** `metainfo_version` (ctest; `test/check_metainfo.cmake`): the AppStream data's newest
  release must be the app's version.
- **Two warnings a full rebuild showed** (on the Mac): a `/*` inside a comment in `hart_ocr.c`,
  and `ee_audit.c`'s `pending_full`, which was set but never read (a clear not for one media is
  a full clear either way). Both removed, with no change to what the code does.
- **Checked (2026-12-07):**
  - **Linux:** Debug and Release with no warnings; `ctest` (both tests); `--version`;
    `cmake --install` to a staging folder; `desktop-file-validate` clean; `appstreamcli
    validate` passes. Its only note, pedantic, is the upper-case letters in the ID, which is
    Flathub's style. With a wrong version, `check_metainfo.cmake` fails as it should.
  - **Mac:** Debug and Release universal with no warnings; `ctest`; `--version`; the Info.plist
    passes `plutil -lint` with the values above; `AppIcon.icns` holds all ten images; `minos`
    13.0; x86_64 and arm64.
  - **Both:** every CI step passes (360 commands).
  - **Windows:** the smoke build (MSVC, /W4) of the two changed engine files passes.
- **Tried by hand (the user, 2026-12-07), and fixed:**
  - **The links** in the About box work on both.
  - **The Mac's icon** showed in the Finder but not in the Dock or the About panel. AppKit gave
    the running app the generic icon although `AppIcon.icns` was in the bundle:
    - macOS keeps the icon it first saw for a bundle folder until the folder's date changes.
      A build changes only the files inside, and these folders were first built with no icon.
    - Re-registering the bundle with `lsregister -f` did not help; a fresh copy elsewhere, or
      touching the folder, did.
    - The build now touches the bundle folder (after every build, since step 2). Checked: the
      Debug bundle, untouched since 11/22, then gave the app its icon.
    - Installed from a DMG or the App Store, an app is a new folder, so users do not hit this.
  - **Linux:** no icon (it was found only once installed) and a cut-down About box. Both are
    fixed as above.
- **Checked again (2026-12-07):**
  - **Linux:** Debug and Release with no warnings, `ctest`, every CI step. The resource lists
    the three icons. The `--about` snapshot shows the icon, both links and the copyright.
  - **Mac:** Debug and Release with no warnings, `ctest`, every CI step (360 commands); the
    running app's icon, read inside the app, is Election Explorer's.
- **Not yet tried by hand:** the new Linux About window, and the Mac Dock icon after a rebuild.
  The Dock may need `killall Dock` once to drop its own cached icon.

## Step 2: the Mac's App Sandbox (2026-12-08)

- **Entitlements** (`res/macos/ElectionExplorer.entitlements`, new): the App Sandbox, and read
  and write access to the files the user chooses. Nothing else is needed:
  - no network: the links open in the browser through `NSWorkspace`;
  - no printing, no other folders, no helper processes;
  - the Copy commands' pasteboard needs no entitlement.
- **The privacy manifest** (`res/macos/PrivacyInfo.xcprivacy`, new; in the bundle's Resources
  in every build): no tracking and no data collected.
  - **File timestamps** (`stat` and `fstat`) are the one "required reason" API the app calls:
    - `DDA9.1`: the Windows… dialog's Modified column;
    - `C617.1`: the settings file, in the container;
    - `3B52.1`: the files the user opened.
  - **No `NSUserDefaults` reason:** the plan listed `CA92.1` for it, but the app never calls it.
    AppKit saves the window frames itself, and the system's own calls need no reason.
  - **No other required-reason APIs:** no disk space, boot time or keyboard calls.
- **Building it sandboxed:** the `mac-universal-sandbox` preset (`EE_MACOS_SANDBOX` ON):
  - **What it builds:** Release, into `Build/mac-universal-sandbox/`.
  - **How it signs:** ad hoc, with the entitlements and the hardened runtime
    (`codesign --options runtime`).
  - **Its own folder:** the output folder is named by the build type, so the first try
    overwrote the Release app.
  - **Off by default:** off in the other presets and in CI. Sandboxed, the self-tests cannot
    read their test files or write `/tmp`.
  - **Signed after every build** (the `ee_app_bundle` target), not only when the program
    relinks: a change to the Info.plist alone left the old signature, which then failed
    (`invalid Info.plist`). The bundle folder's touch moved there too (step 1).
  - **Step 3** signs with a real identity and the same entitlements file.
  - **To try it:**
    ```
    cmake --preset mac-universal-sandbox
    cmake --build --preset mac-universal-sandbox
    open "../Build/mac-universal-sandbox/ElectionExplorer/Election Explorer.app"
    ```
- **What the sandbox changes** (checked on the Intel Mac, 2026-12-08):
  - **Settings:** `HOME` is the app's container
    (`~/Library/Containers/com.wheelgrouptech.ElectionExplorer/Data`), even when the program is
    started from Terminal.
    - The settings file moves there with no code change.
    - Settings saved by unsandboxed builds are not carried over: no Mac version has shipped.
  - **Temporary files:** `TMPDIR` is the container's `tmp/`, which `GetTempPath` already uses.
  - **A file named on the command line** is refused ("Could not open the voter list file."), as
    the sandbox means it to be.
  - **A file opened as the Finder opens it** (`open -a` with the file) loads.
  - **No file is read unasked:** the engine never lists a folder or builds a path beside the
    chosen file, so the panels' grants cover every load.
  - **Apple Vision OCR** works under the sandbox and the hardened runtime: a scanned page gave
    the same Load Summary as unsandboxed (10 rows of counts, the same notes).
  - **The signature:** `codesign --verify --strict` passes, with the flags `adhoc` and
    `runtime` and the two entitlements.
  - **A command-line tool can't be sandboxed alone:** `smoke_load`, signed with the
    entitlements, stops at launch. macOS sandboxes apps, so the OCR check went through the app.
- **Document types** (`CFBundleDocumentTypes`, the user's choice, 2026-12-08): the Finder's Open
  With lists the app, and its Dock icon takes a dropped file.
  - **The voter lists' types only:** CSV, TSV, XLSX and `.txt`. A file the Finder opens
    (`application:openFile:`) loads as a voter list, as the command line's does. ZIP and PDF
    are not declared: as a voter list they would only fail, and which window they belong in
    (results, CVRs or audit logs) can't be told from the type.
  - **Ranked `Alternate`, role Viewer:** Election Explorer is never made their default app.
  - **`.txt` by its extension** (`CFBundleTypeExtensions`): its type, `public.plain-text`,
    also listed the app for source code, Markdown and logs.
  - **Checked** (Intel Mac, the sandboxed build registered with `lsregister`, then removed):
    Open With lists it for `.csv`, `.tsv`, `.txt`, `.TXT` and `.xlsx`, and not for `.md`, `.c`,
    `.py`, `.log`, `.pdf` or `.zip`. Each default app stayed as it was (Numbers, TextEdit,
    Excel). A CSV opened with it through LaunchServices loads in the sandbox.
- **Checked:**
  - **Mac:** Debug and Release (unsandboxed, as before) with no warnings; `ctest`; every CI step
    (360 commands). The sandbox preset also builds with no warnings. After the document types
    and the after-build target: Debug, Release and sandbox with no warnings, `ctest`, and a
    rebuild after an Info.plist-only change signed again.
  - **Linux:** Debug and Release; `ctest`; the install and its validation; every CI step.
- **Tried by hand** (the sandboxed build; the user, 2026-12-11):
  - the open panels: voter list, roster, results, CVRs and audit logs;
  - every save panel: exports and reports;
  - a voter list opened with Open With, and one dropped on the Dock icon;
  - Load Filter and Export Filter;
  - Show in Maps and Open link;
  - the Windows… dialog's sizes and dates;
  - an option change kept after a restart (the settings file in the container).

## Step 3: the Mac's distribution scripts (2026-12-11)

`packaging/macos/` ([README.md](../packaging/macos/README.md) is the how-to):

- **`make-dmg.sh`:** for download, signed with the user's Developer ID Application identity.
  - Signs a copy of the app, notarizes it (`notarytool submit --wait` with the user's keychain
    profile) and staples it, so a copy dragged out of the DMG opens with no network.
  - Then makes the DMG (HFS+, UDZO, the app and an Applications link), signs, notarizes and
    staples it, and has `spctl` check that Gatekeeper accepts the app and the DMG.
  - A refused notarization prints Apple's log (`notarytool log`) and stops.
- **`make-appstore-pkg.sh`:** for the Mac App Store.
  - Embeds the user's Mac App Store provisioning profile (`embedded.provisionprofile`), after
    checking its app ID (`<TEAMID>.com.wheelgrouptech.ElectionExplorer`), team, type (no device
    list) and expiry, and clears its extended attributes: a downloaded profile is quarantined,
    `cp` keeps that, and App Store Connect refuses it (2026-12-28).
  - Adds the identifiers it grants (`com.apple.application-identifier`,
    `com.apple.developer.team-identifier`) to the entitlements and signs with Apple Distribution.
  - Builds the package with `productbuild --component ... /Applications`, signed with Mac
    Installer Distribution, and checks the app inside it. The user uploads it with Transporter.
- **Shared (`common.sh`):**
  - **One build for both:** configures, builds and tests `mac-universal-release` (P1), and checks
    the app is universal and the `.rc`'s version (configuring every time: the stale-version
    lesson in [versioning.md](versioning.md)).
  - **A copy is signed** (`ditto`, extended attributes cleared) in `Build/mac-dist/<version>/`,
    never the build folder's app. Both are signed with the step 2 entitlements, the hardened
    runtime and a secure timestamp.
  - **Xcode's build keys** (`DTXcode`, `DTXcodeBuild`, `DTSDKName`, `DTSDKBuild`,
    `DTPlatformVersion`, `BuildMachineOSBuild`, `CFBundleSupportedPlatforms` and the rest) go in
    the copy's Info.plist, read from the Xcode and SDK that built it. Every app Xcode builds has
    them, and App Store Connect reads the SDK and Xcode from them.
  - **No secrets:** identities are named on the command line and checked against the keychain
    (`security find-identity`); notarytool uses the user's stored profile. With none given, the
    scripts list the keychain's identities and stop.
  - **`--adhoc`:** the whole run signed ad hoc, not notarized, named `-adhoc-test`, to try the
    scripts with no certificates.
- **The App Store listing** ([app-store-listing.md](../packaging/macos/app-store-listing.md)):
  the Microsoft Store text cut to Apple's limits (the description to 3,616 of 4,000 characters)
  and made true for the Mac, naming no other platform (App Review guideline 2.3.10). It
  also has the keywords, URLs, App Privacy ("Data Not Collected"), the screenshot sizes, and the
  App Review note.
- **The privacy policy** (`PRIVACY.md`, the URL the listing gives) said settings are kept in the
  Windows registry; it now names the settings file on macOS and Linux too.
- **Checked** (Intel Mac, `--adhoc`, as the Mac has no certificates yet):
  - **Both scripts** build, check the version (1.6.5.0, bundle 1.6.5, x86_64 and arm64), sign
    and verify the copy, and make the DMG (3.9 MB) and the package (3.1 MB).
  - **The DMG:** mounted, it holds the app and the Applications link. The app in it verifies, has
    the build keys (`DTXcode` 2630, `DTSDKName` macosx26.2), and, copied out, runs sandboxed
    (`--version` 1.6.5.0).
  - **The package:** installs to `/Applications`, and the app in it is 1.6.5 and verifies.
  - **Without the right options** (no identity, the wrong kind of identity, no notary profile,
    an identity not in the keychain, an unknown option), each stops with a message.
  - **Not yet:** a real signing, notarization, the profile check and an upload, which need the
    user's certificates.
- **The Support URL** is `SUPPORT.md`, published by GitHub Pages like `PRIVACY.md`. It gives
  support@wheelgrouptech.com (guideline 1.5 wants an easy way to make contact), forwarded
  by Cloudflare Email Routing (its MX records are in DNS, 2026-12-28); send it a test message
  before the app is submitted.
- **Open questions for the user:** the secondary category and the Mac screenshots.
