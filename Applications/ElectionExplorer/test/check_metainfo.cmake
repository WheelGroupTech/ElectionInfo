# ctest metainfo_version: the AppStream data's newest (first) release must be the app's version,
# res/ElectionExplorer.rc's (the Windows Store app's). Run as
#   cmake -DVERSION=<a.b.c.d> -DMETAINFO=<file> -P check_metainfo.cmake
file(READ "${METAINFO}" text)
if(NOT text MATCHES "<release version=\"([^\"]+)\"")
    message(FATAL_ERROR "${METAINFO}: no <release version=...>")
endif()
if(NOT CMAKE_MATCH_1 STREQUAL VERSION)
    message(FATAL_ERROR "${METAINFO}: the newest release is ${CMAKE_MATCH_1}, the app is ${VERSION}: "
                        "add a <release> for ${VERSION} (docs/packaging-design.md)")
endif()
message(STATUS "metainfo release ${CMAKE_MATCH_1} = the app's version")
