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
2. **The Mac's App Sandbox:** entitlements (`com.apple.security.app-sandbox`,
   `files.user-selected.read-write`), the hardened runtime, a privacy manifest
   (`PrivacyInfo.xcprivacy`: file timestamps shown to the user, `DDA9.1`, for the Windows…
   dialog's Modified column; `NSUserDefaults`, `CA92.1`, for AppKit's saved window frames). The app
   is then run ad-hoc signed and sandboxed on the Intel Mac and each way it reads or writes a file
   is tried. Things to check:
   - the settings file moving into the container;
   - the open and save panels, and Load / Export Filter;
   - a file named on the command line (the sandbox grants no access to it) and one opened from
     the Finder;
   - Show in Maps and Open link;
   - the Windows… dialog's file sizes.
3. **Mac distribution scripts** (`packaging/macos/`):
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

**Each release** (with the Windows Store version):
- Bump `res/ElectionExplorer.rc` and `Package.appxmanifest`, as now.
- Add a `<release>` to the AppStream data: the `metainfo_version` test fails until it is there.
- Add the note to `RELEASES.md`.
- Build all three from the same commit.
- **Open question (step 3):** the Mac App Store needs a new `CFBundleVersion` for every upload,
  and it takes at most three numbers. A rejected Mac build cannot be uploaded again as the same
  1.6.1, so it would need the next version for all three.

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
  - **No document types:** the Windows package declares no file associations.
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
    - The build now touches the bundle folder (a `POST_BUILD` step). Checked: the Debug
      bundle, untouched since 11/22, then gave the app its icon.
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
