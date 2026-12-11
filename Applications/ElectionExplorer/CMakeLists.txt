# Election Explorer: macOS / Linux build of the engine and its console tests.
#
# Windows builds keep using Applications.sln (ElectionExplorer.vcxproj, MSIX packaging);
# this file is only for macOS and Linux. It builds
#   ee_engine   - the engine (all of src/ except the Win32 UI main.c, ocr_win.c and
#                 settings.c) with the POSIX platform layer in src/platform/posix/ and OCR
#                 through Apple Vision (macOS, src/platform/macos/) or Tesseract (Linux, when
#                 installed; src/platform/linux/)
#   smoke_load  - the smoke suite (test/smoke_load.c), run from this folder
#   data_check  - the loader harness used by test/backup_data.py (test/data_check.c)
#   ee_app      - the window, a prototype (src/ui/): "Election Explorer.app" in AppKit on macOS,
#                 election-explorer in GTK 4 on Linux (when GTK is installed)
#
# Build (output goes under Applications/Build/<os>-<arch>-<config>/ElectionExplorer/, as
# AGENTS.md requires; see CMakePresets.json):
#   cmake --preset linux-x64-debug
#   cmake --build --preset linux-x64-debug
#   ctest --preset linux-x64-debug
cmake_minimum_required(VERSION 3.20)

# The version is the Windows Store app's (res/ElectionExplorer.rc, which Package.appxmanifest
# follows), so the three platforms number their releases alike (docs/packaging-design.md)
file(STRINGS "${CMAKE_CURRENT_SOURCE_DIR}/res/ElectionExplorer.rc" EE_RC_VERSION
     REGEX "^[ \t]*PRODUCTVERSION[ \t]")
if(NOT EE_RC_VERSION MATCHES "([0-9]+),([0-9]+),([0-9]+),([0-9]+)")
    message(FATAL_ERROR "res/ElectionExplorer.rc has no PRODUCTVERSION")
endif()
set(EE_VERSION "${CMAKE_MATCH_1}.${CMAKE_MATCH_2}.${CMAKE_MATCH_3}.${CMAKE_MATCH_4}")
# (the Mac's bundle versions take at most three numbers; the Store's fourth is always 0)
set(EE_VERSION_MAC "${CMAKE_MATCH_1}.${CMAKE_MATCH_2}.${CMAKE_MATCH_3}")
# a new version in the .rc configures again at the next build (else a build folder configured
# before the bump keeps the old version: ee_version.h, the Info.plist)
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS
             "${CMAKE_CURRENT_SOURCE_DIR}/res/ElectionExplorer.rc")
set(EE_APP_ID "com.wheelgrouptech.ElectionExplorer")
set(EE_COPYRIGHT "Copyright © 2024–2026 WheelGroupTech. MIT License.")

# The oldest macOS: 13 Ventura (set before project(); an earlier build folder's empty value too)
if(NOT CMAKE_OSX_DEPLOYMENT_TARGET)
    set(CMAKE_OSX_DEPLOYMENT_TARGET "13.0" CACHE STRING "Oldest macOS the build runs on" FORCE)
endif()

project(ElectionExplorer VERSION ${EE_VERSION} LANGUAGES C)
message(STATUS "Election Explorer ${EE_VERSION}")

if(WIN32)
    message(FATAL_ERROR "On Windows build Election Explorer with Applications.sln; "
                        "this CMake build is for macOS and Linux.")
endif()

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)
set(CMAKE_C_EXTENSIONS OFF)
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Debug)
endif()

# Output folder: Applications/Build/<os>-<arch>-<config>/ElectionExplorer/
if(APPLE)
    set(EE_OS mac)
else()
    set(EE_OS linux)
endif()
if(CMAKE_OSX_ARCHITECTURES MATCHES ";")
    set(EE_ARCH universal)
elseif(CMAKE_OSX_ARCHITECTURES)
    set(EE_ARCH ${CMAKE_OSX_ARCHITECTURES})
elseif(CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64|amd64)$")
    set(EE_ARCH x64)
elseif(CMAKE_SYSTEM_PROCESSOR MATCHES "^(aarch64|arm64|ARM64)$")
    set(EE_ARCH arm64)
else()
    set(EE_ARCH ${CMAKE_SYSTEM_PROCESSOR})
endif()
string(TOLOWER "${CMAKE_BUILD_TYPE}" EE_CONFIG)
# The App Sandbox, to try the app as it ships (the mac-universal-sandbox preset): signed ad hoc
# with the entitlements and the hardened runtime, into a folder of its own. Off by default:
# sandboxed, the app can read only the files chosen in its panels, so the self-tests' files and
# /tmp are out of reach. The release scripts sign with a real identity and the same entitlements.
option(EE_MACOS_SANDBOX "macOS: sign the app ad hoc with the App Sandbox entitlements" OFF)
if(APPLE AND EE_MACOS_SANDBOX)
    set(EE_CONFIG sandbox)
endif()
get_filename_component(EE_APPS_DIR "${CMAKE_CURRENT_SOURCE_DIR}/.." ABSOLUTE)
set(EE_OUT_DIR "${EE_APPS_DIR}/Build/${EE_OS}-${EE_ARCH}-${EE_CONFIG}/ElectionExplorer")
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY "${EE_OUT_DIR}")
set(CMAKE_ARCHIVE_OUTPUT_DIRECTORY "${EE_OUT_DIR}/lib")

set(EE_SRC "${CMAKE_CURRENT_SOURCE_DIR}/src")
set(EE_POSIX "${EE_SRC}/platform/posix")

add_library(ee_engine STATIC
    ${EE_SRC}/csv_sheet.c
    ${EE_SRC}/dominion_cvr.c
    ${EE_SRC}/ee_audit.c
    ${EE_SRC}/ee_audit_hart.c
    ${EE_SRC}/ee_cvr.c
    ${EE_SRC}/ee_glyph_ocr.c
    ${EE_SRC}/ee_rcv.c
    ${EE_SRC}/ee_results.c
    ${EE_SRC}/ee_results_dom.c
    ${EE_SRC}/ee_results_ocr.c
    ${EE_SRC}/ee_results_pdf.c
    ${EE_SRC}/filter.c
    ${EE_SRC}/hart_cvr.c
    ${EE_SRC}/hart_hvs.c
    ${EE_SRC}/hart_ocr.c
    ${EE_SRC}/pdf_reader.c
    ${EE_SRC}/voter_roster.c
    ${EE_SRC}/voter_table.c
    ${EE_SRC}/xls.c
    ${EE_SRC}/xlsx.c
    ${EE_SRC}/third_party/miniz/miniz.c
    ${EE_POSIX}/ee_port.c
    ${EE_POSIX}/settings_posix.c
)
# OCR: ocr_bridge.c implements ocr_win.h on top of an engine's plain C interface
# (src/platform/posix/ocr_engine.h). The engine files never see the stand-in windows.h, whose
# BOOL and macros clash with Objective-C's and Leptonica's.
option(EE_WITH_TESSERACT "Linux: read scanned documents with Tesseract when it is installed" ON)
if(APPLE)
    # Apple Vision (Objective-C)
    enable_language(OBJC)
    set(EE_MACOS "${EE_SRC}/platform/macos")
    target_sources(ee_engine PRIVATE ${EE_POSIX}/ocr_bridge.c ${EE_POSIX}/ocr_unread.c ${EE_MACOS}/ocr_vision.m)
    target_include_directories(ee_engine PRIVATE ${EE_POSIX})
    set_source_files_properties(${EE_MACOS}/ocr_vision.m PROPERTIES COMPILE_OPTIONS "-fobjc-arc")
    target_link_libraries(ee_engine PUBLIC
        "-framework Vision" "-framework CoreGraphics" "-framework ImageIO" "-framework Foundation")
else()
    if(EE_WITH_TESSERACT)
        find_package(PkgConfig QUIET)
        if(PKG_CONFIG_FOUND)
            pkg_check_modules(EE_TESS QUIET tesseract lept)
        endif()
    endif()
    if(EE_TESS_FOUND)
        # Tesseract and Leptonica (Ubuntu: libtesseract-dev libleptonica-dev tesseract-ocr-eng)
        message(STATUS "OCR: Tesseract ${EE_TESS_tesseract_VERSION}")
        target_sources(ee_engine PRIVATE ${EE_POSIX}/ocr_bridge.c ${EE_POSIX}/ocr_unread.c
            ${EE_SRC}/platform/linux/ocr_tesseract.c)
        target_include_directories(ee_engine PRIVATE ${EE_POSIX} ${EE_TESS_INCLUDE_DIRS})
        target_link_libraries(ee_engine PUBLIC ${EE_TESS_LINK_LIBRARIES})
    else()
        # no OCR engine: scanned documents are refused with a message
        message(STATUS "OCR: none (install Tesseract for scanned documents)")
        target_sources(ee_engine PRIVATE ${EE_POSIX}/ocr_none.c)
    endif()
endif()
# The stand-in windows.h / strsafe.h / intsafe.h come first, ahead of the system headers.
target_include_directories(ee_engine BEFORE PUBLIC ${EE_POSIX}/include)
target_include_directories(ee_engine PUBLIC ${EE_SRC})
target_compile_definitions(ee_engine PUBLIC
    UNICODE _UNICODE
    _DEFAULT_SOURCE            # glibc: POSIX functions alongside -std=c11
    _DARWIN_C_SOURCE           # macOS: the same
    _FILE_OFFSET_BITS=64       # 64-bit off_t for fseeko / ftello
)
target_compile_options(ee_engine PUBLIC
    -fno-strict-aliasing
    -Werror=implicit-function-declaration # a Win32 call the platform layer lacks
    -Wall -Wno-unknown-pragmas # #pragma comment(lib, ...) is MSVC's
    -Wno-unused-function -Wno-missing-braces -Wno-sign-compare
)
find_library(EE_LIBM m)
if(EE_LIBM)
    target_link_libraries(ee_engine PUBLIC ${EE_LIBM})
endif()

add_executable(smoke_load test/smoke_load.c ${EE_POSIX}/wmain_posix.c)
target_link_libraries(smoke_load PRIVATE ee_engine)
# the OCR tests' page images and glyph outlines, in place of GDI (plain C behind test/tdraw.h):
# CoreGraphics / CoreText on macOS, a TrueType font file read and filled with no library on Linux
if(APPLE)
    target_sources(smoke_load PRIVATE test/tdraw_apple.c)
    target_link_libraries(smoke_load PRIVATE "-framework CoreText")
else()
    target_sources(smoke_load PRIVATE test/tdraw_ttf.c)
endif()

add_executable(data_check test/data_check.c ${EE_POSIX}/wmain_posix.c)
target_link_libraries(data_check PRIVATE ee_engine)

# The window, a prototype: the voter list in AppKit on macOS and GTK 4 on Linux, over the
# plain C bridges src/ui/ee_ui_voters.h, src/ui/ee_ui_results.h, src/ui/ee_ui_cvr.h,
# src/ui/ee_ui_audit.h, src/ui/ee_ui_help.h and src/ui/ee_ui_windows.h.
# ee_version.h: the version for the About box
configure_file(${EE_SRC}/ui/ee_version.h.in ${CMAKE_CURRENT_BINARY_DIR}/generated/ee_version.h @ONLY)
set(EE_ICONS "${CMAKE_CURRENT_SOURCE_DIR}/res/icons")
if(APPLE)
    # AppIcon.icns from the icons made from the Windows logo (generate-port-icons.ps1)
    set(EE_ICONSET "${CMAKE_CURRENT_BINARY_DIR}/AppIcon.iconset")
    set(EE_ICNS "${CMAKE_CURRENT_BINARY_DIR}/AppIcon.icns")
    set(EE_ICONSET_COPY "")
    set(EE_ICONSET_PNGS "")
    foreach(pair "16;16x16" "32;16x16@2x" "32;32x32" "64;32x32@2x" "128;128x128" "256;128x128@2x"
                 "256;256x256" "512;256x256@2x" "512;512x512" "1024;512x512@2x")
        list(GET pair 0 px)
        list(GET pair 1 name)
        list(APPEND EE_ICONSET_COPY COMMAND ${CMAKE_COMMAND} -E copy ${EE_ICONS}/icon-${px}.png
             ${EE_ICONSET}/icon_${name}.png)
        list(APPEND EE_ICONSET_PNGS ${EE_ICONS}/icon-${px}.png)
    endforeach()
    list(REMOVE_DUPLICATES EE_ICONSET_PNGS)
    add_custom_command(OUTPUT ${EE_ICNS}
        COMMAND ${CMAKE_COMMAND} -E rm -rf ${EE_ICONSET}
        COMMAND ${CMAKE_COMMAND} -E make_directory ${EE_ICONSET}
        ${EE_ICONSET_COPY}
        COMMAND iconutil -c icns -o ${EE_ICNS} ${EE_ICONSET}
        DEPENDS ${EE_ICONSET_PNGS}
        COMMENT "AppIcon.icns")
    # the privacy manifest (the one "required reason" API it calls: file timestamps)
    set(EE_PRIVACY "${CMAKE_CURRENT_SOURCE_DIR}/res/macos/PrivacyInfo.xcprivacy")
    set_source_files_properties(${EE_ICNS} ${EE_PRIVACY} PROPERTIES MACOSX_PACKAGE_LOCATION Resources)
    configure_file(res/macos/Info.plist.in ${CMAKE_CURRENT_BINARY_DIR}/Info.plist @ONLY)

    add_executable(ee_app MACOSX_BUNDLE src/ui/macos/app_main.m src/ui/macos/results_window.m
        src/ui/macos/cvr_window.m src/ui/macos/audit_window.m src/ui/macos/help_window.m
        src/ui/macos/window_list.m src/ui/ee_ui_voters.c src/ui/ee_ui_results.c src/ui/ee_ui_cvr.c src/ui/ee_ui_audit.c
        src/ui/ee_ui_help.c src/ui/ee_ui_windows.c ${EE_ICNS} ${EE_PRIVACY})
    set_source_files_properties(src/ui/macos/app_main.m src/ui/macos/results_window.m
        src/ui/macos/cvr_window.m src/ui/macos/audit_window.m src/ui/macos/help_window.m
        src/ui/macos/window_list.m PROPERTIES COMPILE_OPTIONS "-fobjc-arc")
    target_include_directories(ee_app PRIVATE ${EE_SRC}/ui ${CMAKE_CURRENT_BINARY_DIR}/generated)
    target_link_libraries(ee_app PRIVATE ee_engine "-framework Cocoa")
    set_target_properties(ee_app PROPERTIES
        OUTPUT_NAME "Election Explorer"
        MACOSX_BUNDLE_INFO_PLIST ${CMAKE_CURRENT_BINARY_DIR}/Info.plist)
    # After every build, not only when the program relinks (a change to the Info.plist or a
    # resource alone doesn't relink it):
    # - the App Sandbox (EE_MACOS_SANDBOX, above): signed again, or the signature no longer
    #   matches the Info.plist;
    # - a new date on the bundle folder: macOS keeps the icon and the document types it first saw
    #   for a bundle until the folder's date changes, and a build only changes the files inside
    #   (the Dock and the About panel showed the generic icon for a bundle first built without one)
    set(EE_BUNDLE_SIGN)
    if(EE_MACOS_SANDBOX)
        message(STATUS "Window: App Sandbox (signed ad hoc)")
        set(EE_BUNDLE_SIGN COMMAND codesign --force --sign - --options runtime --entitlements
            "${CMAKE_CURRENT_SOURCE_DIR}/res/macos/ElectionExplorer.entitlements"
            "$<TARGET_BUNDLE_DIR:ee_app>")
    endif()
    add_custom_target(ee_app_bundle ALL
        ${EE_BUNDLE_SIGN}
        COMMAND touch "$<TARGET_BUNDLE_DIR:ee_app>"
        VERBATIM)
    add_dependencies(ee_app_bundle ee_app)
else()
    # GTK 4.12 or later (Ubuntu: libgtk-4-dev); without it only the engine and tests are built
    find_package(PkgConfig QUIET)
    if(PKG_CONFIG_FOUND)
        pkg_check_modules(EE_GTK QUIET gtk4>=4.12)
    endif()
    if(EE_GTK_FOUND)
        message(STATUS "Window: GTK ${EE_GTK_VERSION}")
        # the icon built in (a GResource under the app ID's path, which GtkApplication adds to
        # the icon theme), so the About window and the window have it before it is installed
        find_program(EE_GLIB_COMPILE_RESOURCES glib-compile-resources REQUIRED)
        set(EE_GRESOURCE_XML "${CMAKE_CURRENT_BINARY_DIR}/generated/ee_resources.gresource.xml")
        set(EE_GRESOURCE_C "${CMAKE_CURRENT_BINARY_DIR}/generated/ee_resources.c")
        configure_file(res/linux/ee_resources.gresource.xml.in ${EE_GRESOURCE_XML} @ONLY)
        add_custom_command(OUTPUT ${EE_GRESOURCE_C}
            COMMAND ${EE_GLIB_COMPILE_RESOURCES} --sourcedir=${EE_ICONS} --generate-source
                    --target=${EE_GRESOURCE_C} ${EE_GRESOURCE_XML}
            DEPENDS ${EE_GRESOURCE_XML} ${EE_ICONS}/icon-64.png ${EE_ICONS}/icon-128.png
                    ${EE_ICONS}/icon-256.png
            COMMENT "ee_resources.c")
        add_executable(ee_app src/ui/gtk/app_main.c src/ui/gtk/results_window.c
            src/ui/gtk/cvr_window.c src/ui/gtk/audit_window.c src/ui/gtk/help_window.c
            src/ui/gtk/window_menu.c src/ui/ee_ui_voters.c src/ui/ee_ui_results.c
            src/ui/ee_ui_cvr.c src/ui/ee_ui_audit.c src/ui/ee_ui_help.c src/ui/ee_ui_windows.c
            ${EE_GRESOURCE_C})
        target_include_directories(ee_app PRIVATE ${EE_SRC}/ui ${CMAKE_CURRENT_BINARY_DIR}/generated
            ${EE_GTK_INCLUDE_DIRS})
        target_link_libraries(ee_app PRIVATE ee_engine ${EE_GTK_LINK_LIBRARIES})
        set_target_properties(ee_app PROPERTIES OUTPUT_NAME "election-explorer")

        # cmake --install: the program, its desktop entry, AppStream data and icons (the
        # Flatpak's layout; docs/packaging-design.md)
        include(GNUInstallDirs)
        install(TARGETS ee_app RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR})
        install(FILES res/linux/${EE_APP_ID}.desktop DESTINATION ${CMAKE_INSTALL_DATADIR}/applications)
        install(FILES res/linux/${EE_APP_ID}.metainfo.xml DESTINATION ${CMAKE_INSTALL_DATADIR}/metainfo)
        foreach(px 16 32 48 64 128 256 512)
            install(FILES ${EE_ICONS}/icon-${px}.png
                    DESTINATION ${CMAKE_INSTALL_DATADIR}/icons/hicolor/${px}x${px}/apps
                    RENAME ${EE_APP_ID}.png)
        endforeach()
    else()
        message(STATUS "Window: none (install GTK 4.12+ for it)")
    endif()
endif()

enable_testing()
add_test(NAME smoke_load COMMAND smoke_load WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR})
# the AppStream data's newest release is the app's version (a Store version bump needs a release
# entry there too)
add_test(NAME metainfo_version
    COMMAND ${CMAKE_COMMAND} -DVERSION=${EE_VERSION}
            -DMETAINFO=${CMAKE_CURRENT_SOURCE_DIR}/res/linux/${EE_APP_ID}.metainfo.xml
            -P ${CMAKE_CURRENT_SOURCE_DIR}/test/check_metainfo.cmake)
