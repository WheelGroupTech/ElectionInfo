# Packaging Election Explorer for the Mac

Two scripts make the Mac releases from the `mac-universal-release` build. Both run on a Mac with
Xcode, from `Applications/ElectionExplorer/`:

| Script | Makes | Signed with | Then |
|---|---|---|---|
| `make-dmg.sh` | `Build/mac-dist/<version>/ElectionExplorer-<version>.dmg` | Developer ID Application | Notarized and stapled by the script; publish the DMG for download |
| `make-appstore-pkg.sh` | `Build/mac-dist/<version>/ElectionExplorer-<version>.pkg` | Apple Distribution (the app) and Mac Installer Distribution (the package) | Upload with Transporter to App Store Connect |

Both:
- configure, build and test the `mac-universal-release` preset (`--skip-build`, `--skip-tests`);
- check the app is universal and its version is `res/ElectionExplorer.rc`'s;
- warn when the checkout has uncommitted changes;
- sign a copy of the app, so the build folder's app is never changed;
- sign with the App Sandbox entitlements (`res/macos/ElectionExplorer.entitlements`) and the
  hardened runtime;
- add Xcode's build keys (`DTXcode`, `DTSDKName` and the rest) to the copy's Info.plist, as
  Xcode does for the apps it builds;
- check the result, and print its size and SHA-256.

`--adhoc` makes a test of either one, signed ad hoc and named `-adhoc-test`: not for release.

Run them with `bash`, because a checkout made on Windows doesn't mark them executable:
```
bash packaging/macos/make-dmg.sh --help
```

The scripts never see a password or a key. The certificates live in your login keychain, and
notarytool reads its credentials from a keychain profile you make once.

## One-time setup

All of it is done by the account holder, in the Apple Developer account and on the Mac.

1. **Certificates** (developer.apple.com > Certificates, or Xcode > Settings > Accounts >
   Manage Certificates). Each must be in the login keychain with its private key:
   - **Developer ID Application:** signs the DMG and the app in it.
   - **Apple Distribution:** signs the App Store app.
   - **Mac Installer Distribution:** signs the App Store package. The keychain shows it as
     "3rd Party Mac Developer Installer: <Name> (<TEAMID>)".

   Check them with:
   ```
   security find-identity -v
   ```
2. **The app ID** (developer.apple.com > Identifiers): `com.wheelgrouptech.ElectionExplorer`,
   explicit, with no capabilities.
3. **The Mac App Store provisioning profile** (developer.apple.com > Profiles > "Mac App Store
   Connect" distribution, for that app ID and the Apple Distribution certificate). Download the
   `.provisionprofile`. The script checks its app ID, team, type and expiry, embeds it, and adds
   the application and team identifiers it grants to the entitlements.
4. **The app in App Store Connect** (Apps > + > New App, platform macOS): the bundle ID above,
   SKU of your choice. [app-store-listing.md](app-store-listing.md) has the listing text.
5. **The notarization profile** (for the DMG), with an app-specific password from
   account.apple.com:
   ```
   xcrun notarytool store-credentials ElectionExplorer-notary --apple-id <your Apple ID> --team-id <TEAMID>
   ```
   It asks for the password and keeps it in the keychain.

## Making a release

Build both from the same commit as the Windows release, at its version
([docs/versioning.md](../../docs/versioning.md)).

**The DMG:**
```
bash packaging/macos/make-dmg.sh --identity "Developer ID Application: <Name> (<TEAMID>)" --notary-profile ElectionExplorer-notary
```
It signs the app, notarizes and staples it (so a copy dragged out of the DMG opens with no
network), then makes the DMG and signs, notarizes and staples that. Each notarization usually
takes a few minutes; when Apple refuses one, the script prints Apple's log and stops. At the end
`spctl` checks that Gatekeeper accepts both.

**The Mac App Store package:**
```
bash packaging/macos/make-appstore-pkg.sh --app-identity "Apple Distribution: <Name> (<TEAMID>)" --installer-identity "3rd Party Mac Developer Installer: <Name> (<TEAMID>)" --profile ~/Downloads/<profile>.provisionprofile
```
Then open Transporter, sign in, and add the `.pkg`. Transporter checks it before uploading.

**Versions:** App Store Connect refuses a `CFBundleVersion` it has had before, even from a
rejected build, and the Mac's version is the first three numbers of the Windows Store version.
A Mac build that has to be uploaded again therefore takes the next version on all three platforms.

## Trying a release

- **The DMG:** on another Mac, or after removing the app from `/Applications`, open the DMG from
  a browser download, drag the app to Applications, and open it. Gatekeeper should open it with
  no warning.
- **The package:** App Store packages are installed by the App Store. To try one, install it with
  `sudo installer -store -pkg <file> -target /` on a Mac where the app is not installed.
