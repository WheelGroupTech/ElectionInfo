#!/bin/bash
# Election Explorer for download: the app signed with a Developer ID Application identity, with
# the App Sandbox and the hardened runtime, notarized and stapled, in a signed, notarized and
# stapled DMG. Output: Build/mac-dist/<version>/ElectionExplorer-<version>.dmg.
#
#   bash packaging/macos/make-dmg.sh --identity "Developer ID Application: <Name> (<TEAMID>)" \
#                                    --notary-profile <keychain profile>
#   bash packaging/macos/make-dmg.sh --adhoc     (a test: signed ad hoc, not notarized)
#
# Options: --skip-build (use the app already built), --skip-tests (no ctest).
# The notary profile is made once by the user (xcrun notarytool store-credentials); this script
# never sees a password. See README.md beside this file.

. "$(dirname "$0")/common.sh"

identity=""
profile=""
adhoc=0
skip_build=0
skip_tests=0
while [ $# -gt 0 ]; do
    case "$1" in
        --identity) identity="${2:-}"; shift 2 ;;
        --notary-profile) profile="${2:-}"; shift 2 ;;
        --adhoc) adhoc=1; shift ;;
        --skip-build) skip_build=1; shift ;;
        --skip-tests) skip_tests=1; shift ;;
        -h | --help) sed -n '2,13p' "$0"; exit 0 ;;
        *) ee_die "unknown option $1 (--help)" ;;
    esac
done
if [ "$adhoc" = 1 ]; then
    identity="-"
else
    [ -n "$identity" ] || { echo "Give --identity \"Developer ID Application: ...\"."; ee_list_identities; }
    case "$identity" in
        "Developer ID Application:"*) ;;
        *) ee_die "--identity must be a Developer ID Application identity (got: $identity)" ;;
    esac
    [ -n "$profile" ] || ee_die "give --notary-profile (made with: xcrun notarytool store-credentials)"
    security find-identity -v -p codesigning | grep -qF -- "\"$identity\"" ||
        { echo "No valid identity \"$identity\" in the keychain."; ee_list_identities; }
fi

ee_read_version
ee_check_git
[ "$skip_build" = 1 ] || ee_build "$skip_tests"
ee_check_built_app

out="$EE_APPS_DIR/Build/mac-dist/$EE_VERSION_MAC"
name="ElectionExplorer-$EE_VERSION_MAC"
[ "$adhoc" = 1 ] && name="$name-adhoc-test"
dmg="$out/$name.dmg"
root="$out/dmg-root"
work="$out/dmg-work"
mkdir -p "$out"
rm -rf "$work" "$dmg"
mkdir -p "$work"

# notarytool: submit, wait, and stop with Apple's log unless it was accepted
notarize() {
    local file="$1" json="$work/notary-$(basename "$1").json" status id
    echo "submitting $(basename "$file") (this can take several minutes)"
    xcrun notarytool submit "$file" --keychain-profile "$profile" --wait --output-format json > "$json" ||
        { cat "$json"; ee_die "notarytool submit failed"; }
    status="$(plutil -extract status raw "$json")"
    id="$(plutil -extract id raw "$json")"
    echo "notarization $id: $status"
    if [ "$status" != Accepted ]; then
        xcrun notarytool log "$id" --keychain-profile "$profile" || true
        ee_die "notarization was not accepted"
    fi
}

ee_step "Signing the app ($identity)"
ee_stage_app "$root"
if [ "$adhoc" = 1 ]; then
    codesign --force --sign - --options runtime --entitlements "$EE_ENTITLEMENTS" "$EE_APP"
else
    codesign --force --sign "$identity" --options runtime --timestamp --entitlements "$EE_ENTITLEMENTS" "$EE_APP"
fi
ee_check_signature "$EE_APP"

if [ "$adhoc" != 1 ]; then
    # the app itself first, so a copy taken out of the DMG opens with no network too
    ee_step "Notarizing and stapling the app"
    ditto -c -k --keepParent "$EE_APP" "$work/$EE_APP_NAME.zip"
    notarize "$work/$EE_APP_NAME.zip"
    xcrun stapler staple "$EE_APP"
    xcrun stapler validate "$EE_APP"
fi

ee_step "Making the DMG"
ln -s /Applications "$root/Applications"
hdiutil create -volname "$EE_APP_NAME" -srcfolder "$root" -fs HFS+ -format UDZO -ov "$dmg" > /dev/null
if [ "$adhoc" = 1 ]; then
    codesign --force --sign - "$dmg"
else
    codesign --force --sign "$identity" --timestamp "$dmg"
    ee_step "Notarizing and stapling the DMG"
    notarize "$dmg"
    xcrun stapler staple "$dmg"
    xcrun stapler validate "$dmg"
fi
codesign --verify --strict --verbose=2 "$dmg"

ee_step "Checking the DMG"
mnt="$(mktemp -d /tmp/ee-dmg.XXXXXX)"
hdiutil attach -nobrowse -readonly -mountpoint "$mnt" "$dmg" > /dev/null
ls -l "$mnt"
inside="$mnt/$EE_APP_NAME.app"
codesign --verify --strict --deep "$inside" && echo "the app in the DMG: signature valid"
echo "the app in the DMG: $(plutil -extract CFBundleShortVersionString raw "$inside/Contents/Info.plist")"
if [ "$adhoc" != 1 ]; then
    spctl --assess --type execute --verbose=2 "$inside"
fi
hdiutil detach "$mnt" > /dev/null
rmdir "$mnt" 2> /dev/null || true
if [ "$adhoc" != 1 ]; then
    spctl --assess --type open --context context:primary-signature --verbose=2 "$dmg"
fi

rm -rf "$root" "$work"
ee_step "Done"
echo "$dmg"
echo "size $(du -h "$dmg" | cut -f1), sha256 $(shasum -a 256 "$dmg" | cut -d' ' -f1)"
echo "commit $EE_COMMIT, version $EE_VERSION"
[ "$adhoc" = 1 ] && echo "(an ad hoc test: not for release)"
exit 0
