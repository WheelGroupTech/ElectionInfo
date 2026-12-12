# Shared by make-dmg.sh and make-appstore-pkg.sh (sourced, not run). macOS's /bin/bash is 3.2:
# no associative arrays, no ${x,,}, and no empty arrays under "set -u".
#
# Builds the mac-universal-release preset, checks its version against res/ElectionExplorer.rc,
# and copies the app into a folder of its own under Build/mac-dist/<version>/ for signing, so
# the build folder's app is never changed. See README.md beside this file.

set -euo pipefail

EE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)" # Applications/ElectionExplorer
EE_APPS_DIR="$(cd "$EE_DIR/.." && pwd)"                         # Applications
EE_PRESET=mac-universal-release
EE_APP_NAME="Election Explorer"
EE_APP_ID=com.wheelgrouptech.ElectionExplorer
EE_ENTITLEMENTS="$EE_DIR/res/macos/ElectionExplorer.entitlements"
EE_BUILT_APP="$EE_APPS_DIR/Build/$EE_PRESET/ElectionExplorer/$EE_APP_NAME.app"

ee_die() {
    echo "error: $*" >&2
    exit 1
}

ee_step() {
    echo
    echo "== $*"
}

# EE_VERSION (1.6.5.0) and EE_VERSION_MAC (1.6.5) from the .rc's PRODUCTVERSION, as CMake reads it
ee_read_version() {
    local v
    v="$(sed -n 's/^[[:space:]]*PRODUCTVERSION[[:space:]]*\([0-9]*\),\([0-9]*\),\([0-9]*\),\([0-9]*\).*/\1.\2.\3.\4/p' \
        "$EE_DIR/res/ElectionExplorer.rc")"
    [ -n "$v" ] || ee_die "res/ElectionExplorer.rc has no PRODUCTVERSION"
    EE_VERSION="$v"
    EE_VERSION_MAC="${v%.*}"
}

# the commit being packaged; a warning when the checkout has changes (a release is built from a
# commit, the same one as Windows and Linux)
ee_check_git() {
    EE_COMMIT="$(git -C "$EE_DIR" rev-parse --short HEAD 2>/dev/null || echo unknown)"
    if [ -n "$(git -C "$EE_DIR" status --porcelain --untracked-files=no 2>/dev/null)" ]; then
        echo "warning: the checkout has uncommitted changes; a release should be built from a commit"
    fi
    echo "commit $EE_COMMIT, version $EE_VERSION (Mac $EE_VERSION_MAC)"
}

# configure (always: a bump in the .rc must reach the build folder), build, and test
ee_build() {
    local skip_tests="$1"
    ee_step "Building $EE_PRESET"
    (cd "$EE_DIR" && cmake --preset "$EE_PRESET" > /dev/null && cmake --build --preset "$EE_PRESET")
    if [ "$skip_tests" != 1 ]; then
        ee_step "Testing"
        (cd "$EE_DIR" && ctest --preset "$EE_PRESET")
    fi
}

# the built app is the .rc's version, universal, and not already signed for the sandbox
ee_check_built_app() {
    local short ver archs
    [ -d "$EE_BUILT_APP" ] || ee_die "no app at $EE_BUILT_APP (build it, or leave out --skip-build)"
    short="$(plutil -extract CFBundleShortVersionString raw "$EE_BUILT_APP/Contents/Info.plist")"
    ver="$("$EE_BUILT_APP/Contents/MacOS/$EE_APP_NAME" --version | tail -1)"
    archs="$(lipo -archs "$EE_BUILT_APP/Contents/MacOS/$EE_APP_NAME")"
    echo "built app: $ver, bundle $short, $archs"
    [ "$short" = "$EE_VERSION_MAC" ] || ee_die "the app's bundle version is $short, the .rc's $EE_VERSION_MAC"
    [ "$ver" = "Election Explorer $EE_VERSION" ] || ee_die "the app says '$ver', the .rc $EE_VERSION"
    case "$archs" in
        *x86_64*arm64* | *arm64*x86_64*) ;;
        *) ee_die "the app is not universal ($archs)" ;;
    esac
}

# Xcode's build keys, which every app Xcode builds carries and App Store Connect reads (the SDK
# and Xcode a build was made with): added to the copy being signed, not to the build's Info.plist
ee_add_build_keys() {
    local plist="$1/Contents/Info.plist" xv xb
    xv="$(xcodebuild -version | sed -n 's/^Xcode \([0-9.]*\).*/\1/p')"
    xb="$(xcodebuild -version | sed -n 's/^Build version \(.*\)/\1/p')"
    # DTXcode is the version's digits, padded: 26.3 -> 2630, 16.4.1 -> 1641
    local major minor patch
    major="${xv%%.*}"
    minor="$(echo "$xv" | cut -d. -f2)"
    patch="$(echo "$xv" | cut -s -d. -f3)"
    [ -n "$minor" ] || minor=0
    [ -n "$patch" ] || patch=0
    ee_plist_set "$plist" CFBundleSupportedPlatforms array ""
    /usr/libexec/PlistBuddy -c "Add :CFBundleSupportedPlatforms:0 string MacOSX" "$plist"
    ee_plist_set "$plist" BuildMachineOSBuild string "$(sw_vers -buildVersion)"
    ee_plist_set "$plist" DTCompiler string com.apple.compilers.llvm.clang.1_0
    ee_plist_set "$plist" DTPlatformBuild string "$(xcrun --sdk macosx --show-sdk-build-version)"
    ee_plist_set "$plist" DTPlatformName string macosx
    ee_plist_set "$plist" DTPlatformVersion string "$(xcrun --sdk macosx --show-sdk-version)"
    ee_plist_set "$plist" DTSDKBuild string "$(xcrun --sdk macosx --show-sdk-build-version)"
    ee_plist_set "$plist" DTSDKName string "macosx$(xcrun --sdk macosx --show-sdk-version)"
    ee_plist_set "$plist" DTXcode string "$(printf '%d%d%d' "$major" "$minor" "$patch")"
    ee_plist_set "$plist" DTXcodeBuild string "$xb"
    plutil -lint "$plist" > /dev/null
}

# set a key (replacing it if there): ee_plist_set <plist> <key> <type> <value>
ee_plist_set() {
    /usr/libexec/PlistBuddy -c "Delete :$2" "$1" > /dev/null 2>&1 || true
    if [ "$3" = array ]; then
        /usr/libexec/PlistBuddy -c "Add :$2 array" "$1"
    else
        /usr/libexec/PlistBuddy -c "Add :$2 $3 $4" "$1"
    fi
}

# copy the built app into <dir> (emptied first) with ditto, clear extended attributes (codesign
# refuses Finder information and resource forks), and add the build keys. Sets EE_APP.
ee_stage_app() {
    local dir="$1"
    rm -rf "$dir"
    mkdir -p "$dir"
    ditto "$EE_BUILT_APP" "$dir/$EE_APP_NAME.app"
    xattr -cr "$dir/$EE_APP_NAME.app"
    EE_APP="$dir/$EE_APP_NAME.app"
    ee_add_build_keys "$EE_APP"
}

# the signature holds, with the hardened runtime and the sandbox entitlements
ee_check_signature() {
    local app="$1" info ents
    codesign --verify --strict --deep --verbose=2 "$app"
    info="$(codesign -dvv "$app" 2>&1)"
    echo "$info" | grep -E "^(Identifier|Authority|TeamIdentifier|Timestamp|CodeDirectory)" || true
    echo "$info" | grep -q "flags=.*runtime" || ee_die "the app is not signed with the hardened runtime"
    ents="$(codesign -d --entitlements - --xml "$app" 2>/dev/null | plutil -p -)"
    echo "$ents"
    echo "$ents" | grep -q '"com.apple.security.app-sandbox" => 1' || ee_die "no App Sandbox entitlement"
}

# the team ID in an identity's name: "Developer ID Application: Name (ABCDE12345)" -> ABCDE12345
ee_team_of() {
    echo "$1" | sed -n 's/.*(\([A-Z0-9]\{10\}\))[[:space:]]*$/\1/p'
}

# when no identity was given: the ones in the keychain, then stop
ee_list_identities() {
    echo "Signing identities in the keychain:"
    security find-identity -v | sed 's/^/  /'
    exit 2
}
