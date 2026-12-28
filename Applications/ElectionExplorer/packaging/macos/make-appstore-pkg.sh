#!/bin/bash
# Election Explorer for the Mac App Store: the app signed with an Apple Distribution identity,
# with the App Sandbox and the hardened runtime and the App Store provisioning profile, in an
# installer package signed with a Mac Installer Distribution identity. Upload the package with
# Transporter. Output: Build/mac-dist/<version>/ElectionExplorer-<version>.pkg.
#
#   bash packaging/macos/make-appstore-pkg.sh \
#       --app-identity "Apple Distribution: <Name> (<TEAMID>)" \
#       --installer-identity "3rd Party Mac Developer Installer: <Name> (<TEAMID>)" \
#       --profile <path to the Mac App Store .provisionprofile>
#   bash packaging/macos/make-appstore-pkg.sh --adhoc     (a test: signed ad hoc, no profile)
#
# Options: --skip-build (use the app already built), --skip-tests (no ctest). See README.md.

. "$(dirname "$0")/common.sh"

app_identity=""
installer_identity=""
profile=""
adhoc=0
skip_build=0
skip_tests=0
while [ $# -gt 0 ]; do
    case "$1" in
        --app-identity) app_identity="${2:-}"; shift 2 ;;
        --installer-identity) installer_identity="${2:-}"; shift 2 ;;
        --profile) profile="${2:-}"; shift 2 ;;
        --adhoc) adhoc=1; shift ;;
        --skip-build) skip_build=1; shift ;;
        --skip-tests) skip_tests=1; shift ;;
        -h | --help) sed -n '2,14p' "$0"; exit 0 ;;
        *) ee_die "unknown option $1 (--help)" ;;
    esac
done

team=""
if [ "$adhoc" != 1 ]; then
    [ -n "$app_identity" ] && [ -n "$installer_identity" ] ||
        { echo "Give --app-identity \"Apple Distribution: ...\" and --installer-identity \"3rd Party Mac Developer Installer: ...\"."; ee_list_identities; }
    case "$app_identity" in
        "Apple Distribution:"* | "3rd Party Mac Developer Application:"*) ;;
        *) ee_die "--app-identity must be an Apple Distribution identity (got: $app_identity)" ;;
    esac
    case "$installer_identity" in
        "3rd Party Mac Developer Installer:"* | "Mac Installer Distribution:"*) ;;
        *) ee_die "--installer-identity must be a Mac Installer Distribution identity (got: $installer_identity)" ;;
    esac
    security find-identity -v -p codesigning | grep -qF -- "\"$app_identity\"" ||
        { echo "No valid identity \"$app_identity\" in the keychain."; ee_list_identities; }
    security find-identity -v | grep -qF -- "\"$installer_identity\"" ||
        { echo "No valid identity \"$installer_identity\" in the keychain."; ee_list_identities; }
    team="$(ee_team_of "$app_identity")"
    [ -n "$team" ] || ee_die "no team ID in \"$app_identity\""
    [ "$(ee_team_of "$installer_identity")" = "$team" ] || ee_die "the two identities are of different teams"
    [ -n "$profile" ] || ee_die "give --profile, the Mac App Store provisioning profile (README.md)"
    [ -f "$profile" ] || ee_die "no file $profile"
fi

ee_read_version
ee_check_git
[ "$skip_build" = 1 ] || ee_build "$skip_tests"
ee_check_built_app

out="$EE_APPS_DIR/Build/mac-dist/$EE_VERSION_MAC"
name="ElectionExplorer-$EE_VERSION_MAC"
[ "$adhoc" = 1 ] && name="$name-adhoc-test"
pkg="$out/$name.pkg"
stage="$out/appstore-root"
work="$out/appstore-work"
mkdir -p "$out"
rm -rf "$work" "$pkg"
mkdir -p "$work"
ee_stage_app "$stage"
entitlements="$EE_ENTITLEMENTS"

if [ "$adhoc" != 1 ]; then
    # the profile: for this app ID and team, for the App Store (no device list), not expired
    ee_step "Checking the provisioning profile"
    security cms -D -i "$profile" > "$work/profile.plist" || ee_die "$profile is not a provisioning profile"
    pid="$(/usr/libexec/PlistBuddy -c "Print :Entitlements:com.apple.application-identifier" "$work/profile.plist")"
    pteam="$(/usr/libexec/PlistBuddy -c "Print :TeamIdentifier:0" "$work/profile.plist")"
    pname="$(/usr/libexec/PlistBuddy -c "Print :Name" "$work/profile.plist")"
    pexp="$(/usr/libexec/PlistBuddy -c "Print :ExpirationDate" "$work/profile.plist")"
    echo "profile \"$pname\": $pid, team $pteam, expires $pexp"
    [ "$pteam" = "$team" ] || ee_die "the profile is team $pteam's, the identity team $team's"
    [ "$pid" = "$team.$EE_APP_ID" ] || ee_die "the profile is for $pid, not $team.$EE_APP_ID"
    if /usr/libexec/PlistBuddy -c "Print :ProvisionedDevices" "$work/profile.plist" > /dev/null 2>&1; then
        ee_die "the profile lists devices: it is a development profile, not the Mac App Store one"
    fi
    pexp_s="$(date -j -f "%a %b %d %T %Z %Y" "$pexp" +%s 2> /dev/null || echo 0)"
    [ "$pexp_s" = 0 ] || [ "$pexp_s" -gt "$(date +%s)" ] || ee_die "the profile expired on $pexp"
    cp "$profile" "$EE_APP/Contents/embedded.provisionprofile"
    # cp keeps the browser's quarantine attribute, which App Store Connect refuses in an app
    xattr -c "$EE_APP/Contents/embedded.provisionprofile"

    # the entitlements, with the app and team identifiers the profile grants
    entitlements="$work/appstore.entitlements"
    cp "$EE_ENTITLEMENTS" "$entitlements"
    ee_plist_set "$entitlements" com.apple.application-identifier string "$team.$EE_APP_ID"
    ee_plist_set "$entitlements" com.apple.developer.team-identifier string "$team"
    plutil -lint "$entitlements" > /dev/null
fi

ee_step "Signing the app (${app_identity:--})"
if [ "$adhoc" = 1 ]; then
    codesign --force --sign - --options runtime --entitlements "$entitlements" "$EE_APP"
else
    codesign --force --sign "$app_identity" --options runtime --timestamp --entitlements "$entitlements" "$EE_APP"
fi
ee_check_signature "$EE_APP"
quarantined="$(xattr -r "$EE_APP" | grep com.apple.quarantine || true)"
[ -z "$quarantined" ] || ee_die "files in the app are quarantined: $quarantined"

ee_step "Making the installer package"
if [ "$adhoc" = 1 ]; then
    productbuild --component "$EE_APP" /Applications "$pkg"
else
    productbuild --component "$EE_APP" /Applications --sign "$installer_identity" --timestamp "$pkg"
fi

ee_step "Checking the package"
pkgutil --check-signature "$pkg" || [ "$adhoc" = 1 ]
pkgutil --expand-full "$pkg" "$work/expanded"
inside="$(find "$work/expanded" -maxdepth 3 -type d -name "$EE_APP_NAME.app" | head -1)"
[ -n "$inside" ] || ee_die "the package holds no $EE_APP_NAME.app"
echo "installs to: $(sed -n 's/.*install-location="\([^"]*\)".*/\1/p' "$work"/expanded/*.pkg/PackageInfo | head -1)"
echo "the app in the package: $(plutil -extract CFBundleShortVersionString raw "$inside/Contents/Info.plist")," \
    "build $(plutil -extract CFBundleVersion raw "$inside/Contents/Info.plist")"
codesign --verify --strict --deep "$inside" && echo "the app in the package: signature valid"

rm -rf "$stage" "$work"
ee_step "Done"
echo "$pkg"
echo "size $(du -h "$pkg" | cut -f1), sha256 $(shasum -a 256 "$pkg" | cut -d' ' -f1)"
echo "commit $EE_COMMIT, version $EE_VERSION"
if [ "$adhoc" = 1 ]; then
    echo "(an ad hoc test: not for upload)"
else
    echo "Upload it with Transporter. App Store Connect needs a higher CFBundleVersion than any"
    echo "build uploaded before, even a rejected one (docs/versioning.md)."
fi
exit 0
