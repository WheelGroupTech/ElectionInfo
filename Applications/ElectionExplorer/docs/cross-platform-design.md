# macOS and Linux — design (portable engine, step 1)

Status: **step 1 done** (2026-11-21). The engine and its console tests build and pass on Linux
(Ubuntu 24.04 in WSL2, GCC 13), and since 2026-11-22 on macOS 15 (Intel Mac mini, Apple clang
17, universal binaries). Scanned documents are read by OCR through Apple Vision on macOS and
Tesseract on Linux (2026-11-22). The Windows build is unchanged. The macOS and Linux UI has
started with a prototype of the voter list window (AppKit and GTK 4, decision X7).

## Goal

Ship Election Explorer on macOS and Linux as well as Windows, from one source tree, without
slowing or risking the Windows Store app.

## Decisions

| # | Decision | Why |
|---|---|---|
| X1 | Keep the Win32 UI (`main.c`) for Windows and the Store. | It ships. A rewrite gains Windows users nothing. |
| X2 | Port the engine first, as it is, and prove it with the existing tests. | The engine is ~66,000 of the ~96,000 lines and holds every file format. Once it passes on every platform, the UI work is only UI work. |
| X3 | No `#ifdef` forest in the engine: stand-in `windows.h`, `strsafe.h` and `intsafe.h` in `src/platform/posix/include/`, put on the include path only by the macOS/Linux build. | The engine sources keep their Win32 idioms (`StringCch*`, `MultiByteToWideChar`, `CreateFileW`…), and the Windows build never sees the stand-ins. |
| X4 | Wide strings hold **UTF-16 code units on every platform**. | `wchar_t` is 2 bytes on Windows and 4 on macOS/Linux. Keeping UTF-16 values (surrogate pairs included) means lengths, offsets and the engine's surrogate handling are the same everywhere. Only code that copies raw UTF-16 *bytes* into `wchar_t` must go unit by unit. |
| X5 | The printf family follows MSVC rules (`%s` in a wide format is a wide string). | The engine and tests use `StringCchPrintfW(L"%s", wide)` and `wprintf(L"%s", wide)` throughout. glibc's and macOS's `%s` means a narrow string there. |
| X6 | CMake for macOS and Linux; `Applications.sln` stays the Windows build and the MSIX packaging. | CMake also generates an Xcode project. The `.vcxproj` and `.wapproj` carry the Store packaging that CMake does not. |
| X7 | A native UI on each: **AppKit (Objective-C) on macOS, GTK 4 (C) on Linux**, over the plain C bridge `src/ui/ee_ui_voters.h`. Chosen by the user on 2026-11-22 (the sign-off `AGENTS.md` asks for), in place of the earlier wxWidgets recommendation. Prototype: the voter list window (below). | No C++ (`AGENTS.md` prefers C11), and each platform's own controls. Objective-C is already used for Apple Vision; GTK 4 is C and LGPL (linked dynamically, as Linux packages do). Three UIs over one engine: each is a thin layer of windows over the same calls. |

## Layout

```
ElectionExplorer/
  CMakeLists.txt, CMakePresets.json   macOS / Linux build (presets name the Build/ folder)
  src/                                engine + Win32 UI, as before
  src/platform/posix/
    include/windows.h                 the Win32 / MSVC CRT subset the engine uses
    include/strsafe.h, intsafe.h      forward to windows.h
    ee_port.c                         implementations: code pages, printf, strsafe, files, time…
    settings_posix.c                  settings.h on a text file (settings.c is the registry one)
    ocr_none.c                        ocr_win.h placeholder: "OCR is not available"
    wmain_posix.c                     main() -> wmain() for the console tests
  src/ui/ee_ui_voters.{h,c}           plain C bridge for the macOS / Linux windows
  src/ui/macos/app_main.m             AppKit window (prototype)
  src/ui/gtk/app_main.c               GTK 4 window (prototype)
```

Build output follows AGENTS.md: `Applications/Build/linux-x64-debug/ElectionExplorer/`
(`smoke_load`, `data_check`; objects under `obj/`).

## What the platform layer supplies

- **Types and constants:** `BOOL`, `DWORD`, `HANDLE`, `LARGE_INTEGER`, `FILETIME`, `SYSTEMTIME`, `OVERLAPPED`, `HRESULT` codes, `CP_*`, `GENERIC_*`, `MAX_PATH`, `ARRAYSIZE`, `min` / `max`, `__declspec(thread)`.
  - `DWORD`, `LONG` and `ULONG` are 32-bit, as on Windows (LLP64), so binary file layouts are unchanged.
- **Code pages:** `MultiByteToWideChar` and `WideCharToMultiByte` handle three code pages:
  - `CP_UTF8`: an invalid byte becomes U+FFFD, or the call fails with `MB_ERR_INVALID_CHARS`, as on Windows.
  - `CP_ACP` / 1252: Windows-1252, the code page of a US Windows machine.
  - 28591: ISO-8859-1.
- **printf:** one formatter behind `StringCchPrintfW/A`, `StringCchVPrintfW`, `wprintf` and `fwprintf`:
  - It follows MSVC's rules for `%s`, `%S`, `%hs`, `%ls`, `%c` and `%C`.
  - `%ld` and `%lu` are 32-bit, matching what the code passes.
  - Numbers are formatted by the C library.
  - Wide output to a `FILE` is written as UTF-8.
- **strsafe:** `StringCchCopy`, `CopyN`, `Cat`, `CatN` and `Length` (W and A). They have strsafe's truncation and return-code behavior.
- **MSVC CRT:**
  - `_wcsicmp`, `_wcsnicmp`, `_stricmp` and `_strnicmp` fold ASCII only, as in the "C" locale.
  - Also: `_wcsdup`, `_wtoi`, `_wcsupr_s`, `wcsncpy_s` (with `_TRUNCATE`), `wcstok_s`, `sscanf_s`, `swscanf_s` (numbers only), `_fseeki64` / `_ftelli64`, `_wfopen_s` and `qsort_s` (MSVC argument order, on `qsort_r`).
- **Character classes:** `iswalpha`, `iswalnum`, `iswupper` and `iswlower` know non-ASCII letters, as MSVC's do. The platform "C" locale knows only ASCII.
- **Case mapping:**
  - `CharUpperBuffW`, `CharLowerBuffW` and `CompareStringOrdinal(…, TRUE)` cover Latin-1, Latin Extended-A, Greek, Cyrillic and full-width Latin.
  - `towupper` and `towlower` stay the platform's, which are ASCII-only, like MSVC's in the "C" locale.
- **Files:**
  - `CreateFileW`, `ReadFile` / `WriteFile` (with an `OVERLAPPED` offset, via `pread` / `pwrite`), `GetFileSizeEx`, `GetFileAttributesExW`, `Get/SetFileTime`, `DeleteFileW` and `GetTempPathW`.
  - Paths convert to UTF-8 and `\` becomes `/`, so paths built with Windows separators work.
  - Opening a folder as a file fails, as on Windows.
- **Time and process:** `GetLocalTime`, `FileTimeToSystemTime`, `SystemTimeToFileTime`, `FileTimeToLocalFileTime`, `GetTickCount` and `GetCurrentProcessId`.
- **Interlocked:** `InterlockedExchange` and `InterlockedCompareExchange`, on the compiler's atomics.
- **Settings:** a registry key maps to `~/.config/<key without "Software\">.ini` on Linux and `~/Library/Application Support/…` on macOS. The value names are the registry's. `RegDeleteKeyW` removes the file, which is what the settings test uses.
- **OCR (`ocr_win.h`):** `ocr_bridge.c` implements it on top of an engine's plain C interface, `ocr_engine.h` (open, close, name, recognize).
  - The engines are Apple Vision on macOS (`src/platform/macos/ocr_vision.m`) and Tesseract on Linux (`src/platform/linux/ocr_tesseract.c`), both described below.
  - Without Tesseract installed, Linux uses `ocr_none.c`, which refuses scans.
  - The engine files never include the stand-in `windows.h`: Objective-C's `BOOL` and Leptonica's macros clash with it.
  - `EeOcr_EngineName()` names the engine in load notes and messages ("Windows OCR", "Apple Vision", "Tesseract").
- **Glyph outlines:** on macOS and Linux, `go_draw` (`ee_glyph_ocr.c`) fills the outlines of the PScript5 reports' Type 3 glyphs with its own scanline rasterizer in place of GDI (below).

## Source changes outside the platform folder

| File | Change |
|---|---|
| `src/ee_glyph_ocr.c` | `go_draw` (draws glyph outlines with GDI for OCR) returns FALSE off Windows. It is unreachable there until an OCR engine exists. |
| `src/ee_results_ocr.c` | Fixed a latent bug that GCC found: `key[o++] = …key[o - 1]…` read and incremented `o` in one expression, whose order C leaves undefined. MSVC and GCC/Clang may differ. It is now two statements, reading the previous character first. |
| `src/ee_results_pdf.c` | Fixed a Windows bug the port exposed. `rp_item_cmp` and `rp_ptr_x_cmp` returned 0 for two text pieces at the same point, so their order was whatever the sort left. MSVC's `qsort` and glibc's differ, and MSVC's varies from page to page. Brazos's "accessible" Hart precinct reports draw a wrapped title's pieces at one point, so on Windows titles came out scrambled ("LIEUTENANT GOVERNORty - Republican Par"), and one file gave 110 contests instead of 98. The pieces now keep the order the page drew them in (their place in the page's text pool). |
| `src/ee_results.c` | Fixed a Windows bug the port exposed (2026-11-27). `ent_cmp` sorted a results file's counts by contest only, so within a contest they kept whatever order `qsort` left, and that order is each contest's precinct order (`EeResultsContest.pre`): the By Precinct rows and the exports. It matters for files that list contests within precincts (ES&S precinct reports): glibc's `qsort` happened to keep the file's order, macOS's and MSVC's did not (Travis G20 By Precinct began 130 A, 243 A, 221 on the Mac, 101, 102 A on Linux). Ties now go by the precinct's first appearance, the file's order, on every platform. Counts are summed, so no figure changes. |
| `src/ee_audit.c`, `src/ee_audit_hart.c` | Three error-message helpers took the file name after the last `\` only. They now also accept `/`, which Windows paths may use too and macOS/Linux paths always do. |
| `test/smoke_load.c` | The UTF-16 CSV fixture is written unit by unit instead of `memcpy` (which assumed a 2-byte `wchar_t`). The two tests that draw their fixtures with GDI and read them with Windows OCR (`hartocr`, `resglyph`) say "skipped" off Windows, as they already did on a Windows machine without OCR. |
| `test/data_check.c` | `base_name` accepts `/` as well as `\`. The "ms" timings are printed with an explicit `unsigned long` cast, which `%lu` needs on LP64. |

## How it was checked (2026-11-21)

- **Linux:** `smoke_load` passes every test. `hartocr` and `resglyph` are skipped.
  - Its output is identical line for line to the Windows run except those two lines.
- **Windows:**
  - `ElectionExplorer.vcxproj` Release x64 builds with zero warnings.
  - `smoke_load` built with `cl` per `test/README.md` passes every test, including both OCR tests.
- **Linux release build (-O2):** `smoke_load` gives the same results.
- **Windows ARM64:** Release also builds clean.
- **Real county files:** `data_check` was run three ways on every file the 2026-11-17 backup plan says loads (voter lists excluded):
  - the Windows build before these changes;
  - the Windows build after them;
  - the Linux build.

  The JSON was compared with the timings removed.
  - **Audit logs, CVRs, and results from ZIP, XLSX and XML:** 4,022 results, CVR and audit files in all.
    - Windows and Linux agree on every file except the 179 that need OCR. The Linux build refuses those with "OCR is not available on this platform yet".
    - (One more file, whose name has parentheses, differed only because the harness passed its name through a shell. Run directly, it agrees.)
  - **Old and new Windows builds:** they differ only on the 27 Brazos "accessible" precinct reports, the comparator fix above.
  - **Rosters:** Windows and Linux agree on all 7,917 files: CSV, PDF, TXT, XLS, XLSX and ZIP. (One file, whose name has parentheses, needed the same direct rerun.)

## macOS (2026-11-22)

- **Machine:** an Intel Mac mini running macOS 15 with Xcode, Apple clang 17, CMake 4.5 and Ninja 1.13. There is no Homebrew; CMake and Ninja are the official downloads.
- **Driven from Windows over SSH:** the machine is reached with key authentication through Windows' `ssh-agent`. Commands run as `ssh macmini 'zsh -l -c "…"'`, because a non-login shell does not get `/usr/local/bin` on its PATH.
- **Build:** the `mac-universal-debug` and `mac-universal-release` presets build universal binaries (x86_64 and arm64) with no source changes. The only warnings are the three Linux shows, once per architecture.
- **Tests:** `smoke_load` passes in Debug and Release, and `ctest` passes. `hartocr`, `resglyph` and `ressos` are skipped (no OCR engine yet).
  - Its Debug output is identical line for line to Linux's.
  - An Intel Mac runs only the x86_64 half; the arm64 half is built but untested.
- **The data:** Voter_Lists, Voter_Rosters, Audit_Logs, Election_CVRs and Election_Results were copied to the Mac: 16,743 files, 56.2 GB.
  - SHA-256 of every file on both machines found 45 text files whose copy had CRLF turned into LF (the Dallas and El Paso countywide voter lists, El Paso rosters, two Travis CVRs, and Bexar and Williamson results). Nothing else differed.
  - Those 45 were copied again with `scp`, and then every file was identical.
- **Real county files:** `data_check` ran on the same 16,741 files on Windows and on the Mac (all but `_Other-2022 Primary`). The JSON was compared with the timings removed.
  - `data_check voters` now also prints `cells_fnv`, an FNV-1a checksum of every cell, so a voter list's contents are compared without printing any of them.
  - **Identical on every file that does not need OCR:**
    - audit logs: 137;
    - CVRs: 171 of 174;
    - results: 4,058 of 4,295;
    - rosters: 12,074;
    - voter lists: 61 (with matching cell checksums).
  - **The rest need OCR:** 233 files the Mac refuses with "OCR is not available on this platform yet" (Windows loads 183 of them), and the 7 Secretary of State canvass forms with a Paper Capture text layer. Without OCR, those 7 fall back to their earlier refusal, "not a results report this version can read".
  - **Time:** 43 minutes on the Mac (the 71 files over 200 MB one at a time took 36 of them) and 42 on Windows (which also ran OCR).

**Seen while checking, not fixed:** Brazos's 28 "accessible" Hart precinct reports also split words inside titles, at places that differ from file to file ("PLA CE 4", "R epublican Party"). Loaded together they give 1,448 contests and 2,229 issues where one election's ballot has about 100 contests. The comparator fix removed the scrambling (it was 1,535 and 2,457), but merging these reports needs its own work.

## Apple Vision OCR on macOS (2026-11-22)

- **Files:** `src/platform/macos/ocr_vision.m` (Objective-C, compiled with ARC), behind `src/platform/posix/ocr_engine.h` and `ocr_bridge.c`. (The first version's `ocr_apple.c` and `ocr_vision.h` became the shared bridge when Tesseract came.)
- **Build:** CMake enables Objective-C on Apple and links Vision, CoreGraphics, ImageIO and Foundation.
- **Same input as Windows OCR:** each image is decoded (ImageIO, including CCITT TIFF), scaled with high-quality interpolation and capped at 10,000 pixels (Windows OCR's `MaxImageDimension`), made 8-bit gray and turned. It is then read by `VNRecognizeTextRequest`: accurate level, language correction off, `en-US`.
- **Where Vision differs, and what the bridge does about it:** the readers in `ee_results_ocr.c` and `hart_ocr.c` were built on Windows OCR's output.
  - **Underlines:** accurate mode does not read a count printed on a rule. On page 1 of Angelina's Secretary of State form it read 4 of the 29 counts. Dark runs along a row longer than 1/25 of the page are whitened first, and then all 29 read.
  - **Revision 3** (macOS 13's default) drops letters at the ends of lines and invents words on some scans (Henderson's 2021 form: "ROPOSITION 1 (HJR 14", "CONOUCT OHAR FOBEE"). Revision 2 reads them and is used while macOS offers it. Apple marked it deprecated in macOS 15.
  - **Box size:** word boxes are a line's height, padded, about twice the letters', and a few pixels wider each side. That merged rows and moved numbers out of their columns. Each box is trimmed to the band of inked rows at its centre and then to its inked columns.
  - **Sideways text:** Vision reads it in place, Windows OCR does not, and the readers rely on that to turn a page scanned sideways (Midland's) until it reads well. Lines much taller than wide are left out.
- **Checked against Windows OCR:** `data_check` with every choice's total, on both machines.
  - **The 8 Secretary of State forms:** every count equal (Brazos, Angelina, Henderson). Vision misses fewer faint write-in zeros (Henderson G20: 1 row against 6; Angelina G24: none against 3).
  - **41 other scanned results files** (every scanned file Windows loads, outside Cameron and the Sierra CVRs, plus 12 Cameron files): 38 load on both.
    - The 3 that do not are Travis's PScript5 reports. Their glyph outlines were drawn with GDI (`go_draw`). With the rasterizer below they load, and match Windows on every total.
    - 1,182 choice totals are equal under the same names and 27 differ. Of the totals named differently by the two engines (a title or name OCR'd differently), 234 more are equal and 35 differ; 99 Windows totals have no partner.
    - The differences gather in poor scans, where both engines misread: Bowie's 2026 unofficial results, Cameron's ERM precinct reports. Clean scans agree closely (Guadalupe's primaries, Midland, Cameron's summaries, Ellis's ZIPs).
  - **The rest of the scanned results files** (189 more, about 8,000 pages, nearly all Cameron's): all read on the Mac. The first 182 took about 2½ hours (three processes); Cameron's 7 largest primaries took several hours more.
    - 125 load on both; 14 load on Windows only and 2 on the Mac only.
    - 1,124 totals are equal under the same names and 388 differ.
    - These are mostly Cameron's 2020–23 ERM monospaced scans. Windows OCR leaves 7.5% of their rows not adding up, so neither engine's reading is a reference there.
  - **Sierra County's scanned Hart CVRs** (`data_check cvr`, against Windows OCR; 4-hour limit a file):
    - **G20 and G24:** the same ballot records and ballots as Windows (1,964 / 1,961 and 1,780 / 1,776), with 29 columns each (Windows: 35 and 29).
    - Records needing review: 736 and 32, against Windows' 22 and 21. Vision misreads G20's marks far more often.
    - **G22 (2,109 pages):** not finished within 4 hours on the Intel Mac. Windows read it in about 20 minutes.
- **Smoke suite on macOS:** `hartocr`, `resglyph` and `ressos` run and pass.
  - Their test pages and Arial glyph outlines are drawn with CoreGraphics and CoreText (`test/tdraw_apple.c`, plain C behind `test/tdraw.h`, linked to `smoke_load` on Apple).
  - `hartocr` now looks for `EeOcr_EngineName()` in its load note, not "Windows OCR".

## Glyph outlines without GDI (2026-11-22)

- **The reports:** Travis's L22, LR22 and PR22 reports were printed through PScript5. Their text is a Type 3 font of unnamed glyph outlines, which `ee_glyph_ocr.c` draws and reads by OCR to learn each glyph's character.
- **`go_draw`:** on Windows it keeps GDI. On macOS and Linux it uses a scanline rasterizer:
  - Curves are flattened into pieces about two pixels long.
  - Each glyph is filled as GDI fills it: nonzero winding, a pixel black when its centre is inside, and open figures closed.
- **Checked:** the three Travis reports give the same totals as Windows on the Mac (Apple Vision) and on Linux (Tesseract): 199, 6 and 18. `resglyph` passes on the Mac.

## Tesseract OCR on Linux (2026-11-22)

- **Files:** `src/platform/linux/ocr_tesseract.c`, behind `ocr_engine.h` and `ocr_bridge.c`.
- **Build:** CMake finds Tesseract and Leptonica through `pkg-config` (Ubuntu: `libtesseract-dev libleptonica-dev tesseract-ocr-eng`) unless `EE_WITH_TESSERACT` is off. Without them it uses `ocr_none.c`. Built and checked with Tesseract 5.3.4 and Leptonica 1.82 (Ubuntu 24.04).
- **Same input as Windows OCR:** Leptonica decodes the image (JPEG, PNG, TIFF including CCITT fax), makes it 8-bit gray, scales it (smoothed down, linear up), caps it at 10,000 pixels and turns it. Tesseract reads it with automatic page layout (`PSM_AUTO`) and English data.
- **Where Tesseract differs:**
  - **Sideways text:** like Vision, it reads sideways text in place. Words of three or more characters whose box is more than 1.5 times taller than wide are left out, so Midland's sideways pages get turned.
  - **Printed rules:** it gives them as words of spaces, which are left out.
  - **Halftone headings:** its layout takes a heading band printed in halftone dots for a picture and does not read it (Guadalupe's 2026 Electionware reports L26, LR26 and PR26 were refused).
    - The fix (`picture_bands`, `read_band`): the page's layout is analysed first. A picture block shaped like a band (a quarter of the page wide or more, four times as wide as high) in which the page's reading found no words is read again on its own. It is blurred 2 pixels and thresholded at 140, so the dots turn white, and read as one block. Its words are put back at their places on the page.
    - Bands the page's reading already reads are skipped. Reading Midland's again added a second copy of its headings, which moved 45 counts out of their columns.
    - Tried and rejected: inverting mostly dark rows (no gain); blurring and thresholding the whole page (the band reads, but 18 of the sample's files fail instead of 4); single-block layout for the whole page (1,119 equal totals against automatic layout's 1,459).
  - **Small pages:** Tesseract reads letters about 20 pixels high or more; Windows OCR reads smaller ones. A page under 1,800 pixels on its long side is read at 2 times its size (3 under 900), and its words are scaled back.
    - Hart's scanned CVR Report is read at 1,224 x 1,584, with letters about 10 pixels high. There Tesseract missed the whole heading ("CVR Report", the run time and date), so Sierra County's CVRs were refused as "not a Hart Cast Vote Record report".
- **Threads:** Ubuntu's Tesseract uses OpenMP. With seven processes reading at once on 8 cores, files that take 30 seconds alone took over 50 minutes. Batch runs set `OMP_THREAD_LIMIT=1` (the sample of 48 files then takes under 3 minutes).
- **Checked against Windows OCR** (`data_check` with every choice's total; the 41 sample files above plus the 7 Secretary of State forms):
  - 47 of 48 load (44 before the band and small-page changes). The one that does not is Cameron's GR20 runoff summary.
  - 1,465 totals are equal under the same names and 50 differ (1,459 and 48 before).
  - The Secretary of State forms: Brazos, both Angelina G25 copies, Henderson G21 and L22 are equal count for count; Angelina G24 differs on 5 counts and Henderson S21 on 4.
  - The three Travis glyph reports: every total equal.
- **The rest of the scanned results files** (189, about 8,000 pages, 50 minutes with seven processes): 133 load on both. Windows loads 139, and 1 loads on Linux only.
  - **Against the Mac:** on the 182 files the Mac had read, Tesseract matches Windows on 780 totals and differs on 378. Apple Vision matches on 1,123 and differs on 341.
  - **Where:** as with Vision, the differences are mostly in Cameron's ERM scans.
- **Sierra County's scanned Hart CVRs** (`data_check cvr`, against Windows OCR; refused before the small-page change):
  - **G20 (1,964 pages) and G24 (1,272 pages):** the same ballot records and ballots as Windows (1,964 / 1,961 and 1,780 / 1,776).
    - Columns: 31 and 46, against Windows' 35 and 29. A contest or choice OCR'd differently makes a column of its own.
    - Records needing review: 45 and 63, against 22 and 21.
  - **G22 (2,109 pages):** with a 4-hour limit, 1,582 ballot records and ballots, as on Windows. 77 columns against Windows' 62; 975 records need review.
- **Smoke suite on Linux:** `hartocr`, `resglyph` and `ressos` run and pass with Tesseract.
  - Their test pages and glyph outlines come from `test/tdraw_ttf.c`, with no library: it reads a TrueType font file (Liberation Sans, else DejaVu Sans, or the file `TDRAW_FONT` names; cmap format 4, simple glyphs) and fills the outlines with a scanline rasterizer at 4 x 4 subsamples a pixel.
  - Without OCR or without a font, the tests say so and are skipped.

## The voter list window, prototype (2026-11-22)

One window on each platform: the loaded list in a table, File > Open (or a file named on the command line, or opened from the Finder on macOS), the load in the background with a progress bar, sorting by a column's heading (again to reverse), numbers and dates right-aligned, and a status line ("5 voters, 24 columns — sample_voters.csv"; "Filtered: 3 of 5 voters, …" when filtered).

Filters (added 2026-11-23), as on Windows:
- **Filter…** (Ctrl+L on Linux, ⌘L on the Mac): "Display entries matching these conditions:", then column / relation / value / "then" Include or Exclude, with Reset, Add and Remove; the rules listed with a check box each; OK, Cancel, Apply. A selected rule fills the fields. The engine's rules apply: includes on one column are ORed, different columns ANDed, and any matching exclude hides the row. A date column compared by less than or more than needs a date (the Windows message).
- **Reset Filter**, and **right-click a cell:** Include "value", Exclude "value" (at most 40 characters shown) and Filter….
- **In the background:** a sort or filter is a *view* (an order and a filter map) computed on a worker thread (`EeUiVoters_ComputeView`). It sorts a copy of the table's header with its own `view_index`, so the table on screen stays readable, then swaps it in on the UI thread (`EeUiVoters_SetView`). Requests made meanwhile are merged: the latest wins. Windows sorts on the UI thread.

Copy, Export and duplicates (added 2026-11-23), as on Windows:
- **Copy** (Ctrl+C on Linux, ⌘C on the Mac, and first in the right-click menu): the selected rows, a line each, with the fields separated as in the list's file (commas for a CSV), the Voter ID, Precinct, Name and Address columns first (the Windows Options default). A right-click outside the selection selects that row first, as on Windows.
- **File > Export Voter List…** (the shown rows) and **right-click > Export Selected…**: "Include normalized data fields" (off at first), then a UTF-8 CSV or TSV with a byte order mark and a heading row, named as on Windows (`<list>-All_Voters.csv`, `-Filtered_Voters`, `-Selected_Voters`). GTK asks in a small Export Options window, then a `GtkFileDialog`; the Mac puts the check box and the CSV / TSV choice on the save sheet. A name without `.csv` or `.tsv` gets one.
- **Filter > Show Duplicate Voter IDs… / Show Duplicate Voters…:** only the rows that share a Voter ID, or a first, middle and last name and a birth date, with another row (the engine's `EeVoterTable_MarkDuplicate*`), sorted by Voter ID or Name to keep them together, and within the filter. "Show Duplicate Voters" needs a birth date column ("No birth date data is available"); none found is said in the Windows words, and the shown view stays. The status line reads "Showing 4 duplicate Voter IDs of 9 voters", or "duplicate Voter IDs within filter: 2 of 9 voters". A duplicates view is part of the view: the scan runs on the worker thread, and later sorts and filters keep its marks. **Reset Filter** and **Reset View…** show all rows again.

The Precinct and Address reports (added 2026-11-23), as on Windows:
- **Reports > Display Precinct Report… / Display Address Report…** (grayed until a list is loaded): a window each, "Precinct Report - <file>", with a row per distinct value (case-insensitive, shown as first spelled) and its **Number of Voters**, over every loaded row: the filter and a duplicates view are left out. Empty cells make a "(blank)" row when other values exist; a list with none says "No precinct information available" (or address). The status line reads "732 unique precincts", or "… (includes blank)". Choosing the report again brings its window forward; it closes when the list is reloaded or its voter list window closes.
- **Sorted** by the value at first (precincts as numbers), or by a click on either heading (again to reverse), on the UI thread as on Windows.
- **Copy** (Ctrl+C / ⌘C and the right-click menu): "<value> tab <count>" a line. **Right-click** (Windows' order): Copy; Include "value" and Exclude "value" on the value column, which add a rule for each selected row to the voter list's filter ("(blank)" matches the empty cells); **Show in Maps…** for an address, which opens a search in the browser in the Options' map (Google Maps unless changed); Export Selected… and Export All… (`<list>-All_Precincts.csv`, `-Selected_Addresses.csv`; headings "Precinct" or "Address" and "Number of Voters"; no Export Options, as on Windows).
- **The bridge:** `EeUiVoters_Report` over the engine's `EeVoterTable_CollectValueCounts`, returning an `EeUiReport` that keeps its own copy (UTF-8 for showing, the engine's text for sorting with Windows' comparison), with `Sort`, `CopyText`, `Export`, `ExportName`, `Rule` (the Include / Exclude rule) and `MapUrl`.
- **GTK:** a plain `GtkWindow` (not kept above the voter list) with a two-column `GtkColumnView`; the report's actions are a `report.` action group, and Ctrl+C a shortcut on its window. **Mac:** `EeReportWindow`, an `NSTableView` with grid lines and the plain style (rows from edge to edge), the menu built in `menuNeedsUpdate:`, the save sheet with the CSV / TSV choice. Its columns are sized after the window's layout: sized before, the table came out wider than the window and hid the Number of Voters arrow.
- **One arrow:** GTK's column view sorter keeps the earlier column as a secondary sort and still draws its arrow. Both GTK windows' sorter handlers now keep only the clicked column, the voter list's too (where a duplicates view's arrow on Name stayed beside a clicked heading's).

Options (added 2026-11-24), as on Windows:
- **Edit > Options…** on Linux; on the Mac **Election Explorer > Settings…** (⌘,), where a Mac app keeps them, as a sheet on the voter list window. Windows' four options in its words: "Pre-pend normalized data for copies (ID, Precinct, Name, Address)", "Display name in surname-first format", **Zoom** 50–250 %, and **Map engine** (Google Maps, Bing Maps, Apple Maps, Open Street Maps); OK and Cancel (Enter and Esc). Available any time, as on Windows.
- **Kept between runs** in the settings file (`settings_posix.c`) under Windows' value names (`CopyPrependNormalized`, `NameSurnameFirst`, `ZoomPercent`, `MapEngine`): `~/.config/WheelGroupTech/ElectionExplorer.ini` on Linux, `~/Library/Application Support/WheelGroupTech/ElectionExplorer.ini` on the Mac. OK saves them and keeps the file's other settings. The defaults are Windows': both on, 100 %, Google Maps.
- **Copy** follows the first option. Export's "Include normalized data fields" is a separate choice, as on Windows.
- **Names:** OK rebuilds the Name column (`EeVoterTable_SetNameSurnameFirst`) on the UI thread, as on Windows: 0.28 s for Dallas on both platforms. The rebuild rewrites the cells, so it waits for a sort or filter that is being computed and runs once that is done. A load composes the names as the options were when it began. When the shown view is sorted by Name or has a rule on it, a new view is computed in the background. The bridge keeps the engine from re-sorting on the UI thread, since the view's filter map would no longer match.
- **Zoom:** the voter list's text size (Windows zooms the grid only).
  - GTK uses a CSS font size on the table, headings included.
  - The Mac uses the cells' font and the row height; the headings keep their size, and a column stays at least as wide as its heading.
  - The columns' widths scale with the text (the text part, not the padding).
  - The Mac's voter table now has the plain style, rows from edge to edge: the default style inset the rows, with round ends, once the columns no longer filled the window.
- **Map engine:** Show in Maps… opens a search in that map, with Windows' links and encoding (`EeUiOptions_MapUrl`). It is in the Address report, and now also in the voter list's right-click menu on an Address cell (Windows' order: after Include / Exclude).
- **The bridge:** `EeUiOptions` with `_Defaults`, `_Load`, `_Save`, `_ClampZoom`, `_MapName` and `_MapUrl`; `EeUiVoters_Load` takes the name format; `EeUiVoters_SetSurnameFirst` / `_SurnameFirst`; `EeUiReport_MapUrl` takes the map.
- **Digits of one width** (added 2026-11-24, after the user saw Voter IDs of the same length come out of different widths on the Mac): the tables use the system font with its fixed-width digits, as Windows' Segoe UI has them, so IDs, dates and counts line up; letters are unchanged. The Mac uses `monospacedDigitSystemFontOfSize:weight:` (San Francisco's own digits are proportional) in the voter list and the report windows. GTK sets `font-feature-settings: "tnum"` on every `columnview` (once for the display, `add_table_css`) and measures the columns with the same feature (`text_width`); Ubuntu's fonts and DejaVu already have such digits, other fonts may not.

Saved filters (added 2026-11-24), as on Windows:
- **Export Filter…** and **Load Filter…** at the left of the Filter window's bottom row (Windows' place, between Reset and Apply / OK / Cancel; the port keeps Reset by Add and Remove).
- **The file** is Windows' own (`EeFilter_SaveFile` / `EeFilter_LoadFile`), so a filter saved on one platform loads on the others: UTF-8 with a BOM, the heading `Column, Column Number, Relation, Value, Action, Enabled`, a row per listed rule, on or off. Columns are named by title, so a filter loads into a list whose columns are in another order.
- **Export Filter…** saves the listed rules, applied or not. The suggested name is "<list name> Filter.filter.csv". As on Windows, a name ending in .csv or .tsv decides the format; another gets the chosen type's ".filter.csv" or ".filter.tsv", and then the window asks before replacing a file of that name ("… already exists. Do you want to replace it?", Cancel first). With no rules: "There are no filter rules to export."
  - GTK's save dialog does not say which file type was chosen, so a name without an extension gets ".filter.csv" there; the Mac's save sheet has Windows' type list below it (`export_type_popup`), as Export does.
- **Load Filter…** replaces the listed rules; they take effect on Apply or OK. Rules the list cannot use are left out and listed, in Windows' words: "Loaded 1 rule. 1 rule could not be used here:", then a line for each (a column the list lacks, an unknown relation or action, a date that is not one for a date column). A file with no rules: "The file holds no filter rules." A file that is not a saved filter gets the engine's message.
- Both dialogs start in the folder of the last filter exported or loaded in this run, as on Windows.
- **The bridge:** `EeUiFilterFile_Name`, `EeUiFilterFile_Path` (the extension rule), `EeUiVoters_SaveFilter`, `EeUiVoters_LoadFilter` (with Windows' date check and messages).
- **Windows has no Find in the voter list window** (Edit has Copy and Options… only; the Filter window does the narrowing). "Find" was listed here by mistake from 2026-11-22 on, and is dropped (the user's decision, 2026-11-24). The only Find box on Windows is in Window > Windows…, which the port does not have yet (it has one window).

Open link (added 2026-11-24), as on Windows:
- **Open link…** in the right-click menu, after Show in Maps…, on a cell of the file's own columns (Windows' scrolling pane, not Voter ID, Precinct, Name or Address) whose text holds an `https://` address. It opens that address in the browser; if it cannot: "Could not open the link in a browser." Voter lists rarely have such a column, so it is seldom seen.
- **The link** is Windows' (`App_ExtractHttpsUrl`), in the bridge's `EeUiVoters_CellLink`: the first "https://" in the cell, in any case; it ends at a space, tab, line break, < > " ' ( or ), without a trailing . , ; : or ]; "https://" alone is none, and so is "http://".
- On the Mac, an address NSURL will not take as it is (characters such as { } | or non-ASCII ones) is escaped first, leaving its own %XX as they are; GTK hands it to the desktop as it is.
- `test/sample_links.csv` is a made-up list with links in two columns, to try it by hand.
- Show Duplicate Voters Voting came with the roster window (see below).

The Voter Roster window (added 2026-11-25), as on Windows:
- **File > Open Voter Roster…** in both kinds of window: one or more files (Windows' types: ZIP, XLSX, XLS, CSV, TSV, TXT, PDF), loaded by the engine's `EeRoster_LoadFiles` into a **window of its own**, titled "<first file> (+1 more) — Voter Roster". Windows loads behind a progress dialog and then opens the window; here the new window shows the progress itself. A roster that does not load leaves no window: "Could not load the voter roster." is shown over the window it was opened from.
- **Several windows:** Windows opens each list and roster in a window of its own. Here, **Open Voter List…** now loads into the window in front only while it is an empty voter list window, and otherwise into a new window, as Windows does (before, a second list replaced the first). Each window keeps its own options until Options' OK saves them. On the Mac the windows after the first step down from it.
- **Windows' roster columns** (`App_BuildRosterColumns`): Voter ID, Precinct and Name, then Voting Method, Date Voted and the roster's other columns (Party, Notes and such, Source File), without the VUID and name parts behind them. The bridge now has *shown columns*: a column number in the windows, rules, saved filters and sorting is a shown column, mapped to the table's own. A voter list shows every column, so nothing changed there (the list self-tests print the same as before, byte for byte).
- **Windows' roster words and menus:** "11 voter records", "No voter roster loaded."; Export Voter Roster… names `<file>-Roster.csv`, `-Filtered_Roster`, `-Selected_Roster` and writes the roster's own columns without the Export Options question (the file loads back as a roster); Copy never puts the normalized fields first. The Filter menu has no Show Duplicate Voters; Reports has Display Precinct Report… and **Display Load Summary…**, not the Address report. The right-click menu has no Show in Maps… (a roster has no addresses), and Open link… works on any of its columns (on Windows they are all in the scrolling pane). Options shows the names and the zoom only.
  - GTK builds the roster window's own menu. The Mac's menu bar is shared by every window, so `validateMenuItem:` hides Show Duplicate Voters…, Display Address Report… or Display Load Summary… and retitles Export for the window in front.
- **The Load Summary** (Windows' "Voter Roster Load Summary"): what was read per voting method and what was skipped, replaced or doubtful. As on Windows it opens by itself after loading when it says more than the counts (unread or repeated files, recovered or skipped sheets, unusual, missing or repeated Voter IDs). GTK shows it in a text window with OK; the Mac in an alert sheet with a scrolling text box.
- **The bridge:** `EeUiVoters_LoadRoster`, `EeUiVoters_IsRoster`, `EeUiVoters_LoadSummary`, `EeUiVoters_AddressColumn`; `EeUiVoters_CellLink` now takes the list. `EeUiVoters_RosterSelfTest` is `--selftest-roster <files…>`.
- **Snapshots:** `--roster` opens the files named as one roster in its own window, and the PNG is of it; `--load-summary` makes it of the Load Summary. The other snapshot options work on it as on a list.
- `test/sample_roster.csv` and `test/sample_roster_mail.csv` are a made-up roster in two files (8 in-person and 3 mail records; one voter on both), for the self-test and to try it by hand.
- **Display Voting Totals…** (added 2026-11-25), Windows' `RosterTotalsWindow` over the same `EeRoster_ComputeTotals`: a window of its own with voters per Date Voted (and Party, when the roster has one) and Voting Method, over every loaded record (the filter is left out), each Voter ID counted once on its earliest record.
  - Rows and columns as on Windows: a row per date, per party with an "All parties" row when several parties voted that day, then the Total rows; Date Voted, Party, Mail Ballot, Early Vote In-Person, Election Day In-Person, Provisional, Limited, Other (only for other Voting Method values), Total. A method with no file reads "not available", one whose files could not be read (PDF) "not loaded". Total and All parties rows are bold; counts have thousands separators and are at the right. Not sortable, as on Windows.
  - The status line ("552,315 voters, each counted once (49 later records of 49 Voter IDs not counted) — right-click to copy or export"), the title "Voting Totals - <first file>", and the right-click menu Copy, Export Selected…, Export All… (`<roster>-Voting_Totals.csv`, `-Selected_Voting_Totals.csv`; plain numbers, as Windows copies and exports them). Cmd-C / Ctrl+C copies. It closes with its roster window.
  - Windows' column widths, widened where the heading needs it (GTK's bold headings; the window is as wide as its columns).
  - The bridge: `EeUiVoters_Totals` and `EeUiTotals_*` (the layout is Windows' `RosterTotals_Build`, the cells its `RosterTotals_CellText`); the roster now keeps the load's `method_read` / `method_source` for "not available" and "not loaded". `--voting-totals` makes the snapshot of it (and `--export` its Export All…).
- **Show Duplicate Voters Voting…** (added 2026-11-27) in the voter list window's Filter menu, after Show Duplicate Voters…, as Windows' `App_ShowDuplicateVotersVoting`: the list's voters with the same first, middle and last name and birth date who voted (their Voter ID is in an open roster) under two or more different Voter IDs, found by the same `EeVoterTable_MarkDuplicateVotersVoting`. Not in a roster window (hidden on the Mac, left out of GTK's menu), as on Windows.
  - With several rosters open, "Select Voter Roster" asks which ("Several voter rosters are open. Choose the one to check:", the rosters' window titles; Windows' `App_PickItem`): a popup in an alert sheet on the Mac, a small window with a drop-down on GTK.
  - Windows' messages: "Load a voter list before checking for duplicate voters.", "No birth date data is available", "Load a voter roster (File > Open Voter Roster…) to check which duplicate voters voted." (Windows names its own menu item, Load Voter Roster…), "No voters with the same name and date of birth voted under different Voter IDs in <roster>." (the shown view stays). The view is grouped by Name; the status line reads "Showing 2 duplicate voters (name + DOB) voting in <roster's first file> of 9 voters", and "… within filter: 1 of 9 voters" with a filter.
  - The duplicates are found on the UI thread, as on Windows (the roster is another window's, which may close or reload): 0.24 s for the P26 list (920,114 voters) against its roster, 0.36 s for G26. The view is then made by the background job as for the other duplicates views, and a sort or filter keeps them without the roster.
  - The Mac grays the item, as Windows does, until the list has birth dates and a roster is loaded; GTK's menu cannot be updated as it opens, so the item stays on and says why instead (as its other duplicates items do).
  - The bridge: `EeUiVoters_DuplicatesVoting` (an `EeUiMarks` found in advance, with its status words), `EeUiVoters_ComputeViewWith`, `EE_UI_MARKS_DUP_VOTING`. `--selftest-voting <list> <roster files…>` prints it; `--duplicates voting --voting-roster <file>` makes the snapshot of it (each `--voting-roster` file opens as a roster window first).
- **Compare** (added 2026-11-27), Windows' Compare menu and Compare Summary window over the same `EeVoterTable_CompareByVoterIdEx`, for any two open windows (two lists, two rosters, or a roster and a list):
  - **The menu** lists every other window, as Windows' `App_BuildCompareMenu` does: "Compare with <file>", with " (voter roster)" for a roster and " (voter list)" for a list seen from a roster; grayed while that window has no list; "(open another voter list or a voter roster to compare)" alone. On the Mac it is a menu of its own in the menu bar, filled as it opens (`menuNeedsUpdate:`); GTK's menu has a Compare section, refilled whenever a window opens, loads or closes (`refresh_compare_menus`).
  - **What is compared** is Windows' `App_CompareOptions`: two lists Name, Address and Precinct; with a roster no Address, and names on first + last (a roster and a list) or their parts (two rosters, which also compare Voting Method and Date Voted).
  - **Large files** (250,000 rows or more, Windows' `k_ScanModalMinRows`) are compared in the background behind Windows' progress window ("Comparing voter lists", "Matching by Voter ID…", Cancel: a sheet on the Mac, a small window on GTK); smaller ones at once. Meanwhile neither window closes (Windows disables both): GTK makes B unavailable, and both platforms refuse to close either; the Mac's Settings are unavailable there too (they would change the names compared). Cancel says "Compare cancelled." in A's status line; a failure "Could not compare the two voter lists."
  - **The Compare window** ("Compare - <A> vs <B>"), one at a time, as on Windows: Category, the A count and the B count (Windows' 170/150/150 widths, the Category column widened on GTK to fit "Voting Method changed"); Only here, Voter ID repeated, Name (minor / major), Address (minor / major; two lists only), Precinct changed, Voting Method changed and Date Voted changed (two rosters only), Identical; nothing selected at first; "Matched by Voter ID. Right-click a row to show it in a file."; Export Summary… and Export All Records… at the bottom right. It closes when either file's window closes or loads another file.
  - **Show these rows in <file>** (right-click a row; a double click shows them in A, or in B from the B column): that category's rows in that file's window, grouped by Voter ID, as a duplicates view, with Windows' status words ("Showing 1 voters only here vs <other file> of 6 voters"); "No voters in that category." when there are none, and "The file changed since the comparison was run. Run Compare again." Reset View leaves it. The bridge's `EeUiMarks` (found in advance, as for Duplicate Voters Voting) carries the rows.
  - **Export Summary…** (Category, <A>, <B>) and **Export All Records…** (every record of both files: File, Voter ID, Precinct, Name, Address for two lists, Voting Method and Date Voted with a roster, Result, Changed Fields), named "<A>-vs-<B>-Compare_Summary.csv" and "-Compare_Records.csv", UTF-8 with a BOM, CSV or TSV, as on Windows. Right-clicking outside the rows offers only the exports.
  - **Show Differences…** (added 2026-11-27; the Compare window's third button, at the right, as on Windows' `App_ShowDifferences`): a window of its own, "Differences - <A> vs <B>", one at a time and closed with the Compare window, with a row per field that differs for a voter in both files (`EeVoterTable_CollectDifferencesEx` with the compare's options): Voter ID, Field (Name, Address, Precinct, Voting Method, Date Voted), the value in A and the value in B, in the files' order at first. A heading click sorts by it (again: the other way), as Windows' `Diff_Sort` does: Voter IDs of digits as numbers, the rest ignoring case, ties by Voter ID. "2154 differing field(s) — click a header to sort, Ctrl+C to copy" (Cmd-C on the Mac). Copy (Ctrl+C / Cmd-C, or the right-click menu) puts the selected rows tab-separated without a heading; Export Selected… and Export All… write them in the order shown with the headings, named "<A>-vs-<B>-Differences.csv" / "-Selected_Differences.csv". "No differing voters found." when every matched voter is identical; "A file changed since the comparison was run. Run Compare again." Windows' widths (120, 80, 230, 230). As on Windows, the differences are collected on the UI thread (1.4 s for two 958,000-row lists).
  - The bridge: `EeUiCompare_MenuLabel`, `EeUiVoters_Compare` (any thread, with a cancel flag), `EeUiCompare_*` (rows, counts, names, title, status, `EeUiCompare_Marks`, the exports and their names), `EE_UI_MARKS_COMPARE`; `EeUiCompare_Differences` and `EeUiDiff_*` (cells, headings, widths, title, status, sort, Copy, Export). `--selftest-compare list|roster <A> list|roster <B> [--counts]` prints it (`--counts`: no cells, for real files); `--compare list|roster <file>` makes the snapshot of the Compare window (with `--export`, Export All Records…), `--compare-show <row>[:b]` of that row's voters in A or B, and `--compare-diff` of Show Differences… (with `--sort`, a heading clicked; with `--export`, Export All…).
  - On the Mac, AppKit also offers the command line's paths to `application:openFile:` at launch, some taken as an option's value (after `--compare-diff`, the file named last); the file `main()` found now stays, and AppKit's is used only without one (the Finder's).

- **`src/ui/ee_ui_voters.{h,c}`:** the bridge, plain C types only. It wraps `EeVoterTable` and `EeFilterSet` (load with progress and cancel, UTF-8 titles and cells, numeric columns, rules as `EeUiRule`, views with duplicates marks, `CopyText`, `Export`, the status line's count in the Windows words, `Sort` that toggles and `SortTo` with a direction) and holds the shared `--selftest`, which also filters, copies and finds duplicates. The window code never includes the engine's headers: the stand-in `windows.h` defines `BOOL`, which clashes with Objective-C's.
- **macOS, `src/ui/macos/app_main.m`** (ARC): an `NSTableView` that asks for the visible cells only, programmatic menus (⌘O, ⌘W, ⌘C, ⌘A, ⌘L, ⌘, for Settings, recent documents), the Filter window as a sheet (`EeFilterSheet`), the right-click menu built in `menuNeedsUpdate:`, `NSAlert` for errors. CMake target `ee_app` builds `Election Explorer.app` (universal).
- **Linux, `src/ui/gtk/app_main.c`:** a `GtkColumnView` over a `GListModel` of our own that makes a row object only for the rows on screen. The column sorters only show the heading's arrow; the engine sorts, then the model reports its rows changed. Header bar with Open, Filter and a menu (Ctrl+O, Ctrl+W, Ctrl+Q, Ctrl+C, Ctrl+L), a Filter window, an Export Options window, an Options window, a right-click `GtkPopoverMenu` made for each click, `GtkFileDialog`, `GtkAlertDialog`. Needs GTK 4.12+ (Ubuntu 24.04: 4.14, `libgtk-4-dev`); CMake builds `election-explorer` only when pkg-config finds it.
- **Checking without looking:** `--selftest <file>` loads, sorts, filters, copies and finds duplicates without a window and prints what the window would show. `--snapshot <png> [--duplicates ids|voters] [--sort <column>[:desc]] [--include|--exclude <column>=<value>]... [--filter-window] [--export <file>] [--report precinct|address] <file>` opens the window, loads the file, shows a duplicates view as the Filter menu does, sorts it as a heading click does and filters it as the right-click menu does, exports the shown rows (as Export Voter List… without the dialogs), writes the window (or the Filter window) as a PNG and quits. With `--report`, the PNG is of that report's window, `--sort 0|1[:desc]` clicks its heading and `--export` exports the report (Export All… without the dialog). `--zoom <percent>` and `--names given|surname` set those options once the list is loaded, as the Options window's OK does but without saving them, and `--options-window` makes the PNG of the Options window (the Settings sheet on the Mac). `--load-filter <file>` does what the Filter window's Load Filter… does and `--export-filter <file>` its Export Filter… (without the file dialogs; either opens the Filter window, and the PNG is of it). The window draws itself, so this works over SSH, where macOS gives no screen-recording permission. CI runs `--selftest` on both.
  - The snapshot waits until the window has drawn: right after a background sort GTK has not yet laid out the new rows, and the first try finds nothing to draw.
- **Checked on the Mac** (Debug):
  - `test/sample_voters.csv`: 5 rows, 24 columns; sorted by Precinct ascending, descending, ascending again.
  - The snapshot showed the window as expected (dark mode).
  - Dallas `CountyWide_20261101.txt`: 1,499,178 rows and 216 columns in 35 s, 1.87 GB peak memory.
- **Checked on Linux** (WSL Ubuntu 24.04, GTK 4.14.5, Debug, no warnings; WSLg shows the window):
  - `--selftest test/sample_voters.csv` prints the same as on the Mac.
  - The snapshot with `--sort 1:desc` (the GTK window's extra option: it sorts as a heading click does, through the column view's sorter) showed the arrow on Precinct, the rows by precinct descending, and "sorted by Precinct, descending" in the status line.
  - Dallas `CountyWide_20261101.txt`: loaded in 31.5 s; the heading sort took 5.3 s; 2.6 GB peak memory with GTK.
  - WSLg prints libEGL / MESA warnings (no GPU in WSL); GTK falls back to software rendering, and the window is unaffected.
- **Checked with filters (2026-11-23),** on both platforms (Debug; Linux and the Mac give the same results):
  - `--selftest`: Precinct is "101" shows 3 of 5; adding Exclude "101" shows 0; disabling it, in file order, 3 again.
  - Snapshots of the sample: Include Precinct "101", sorted by Name: 3 of 5 voters; Include "101" and Exclude PCTSPT "B", sorted by Voter ID descending: 2 of 5, the arrow and status line right. The Filter window with those two rules matches the Windows layout.
  - Dallas (1,499,178 rows) with a filter that tests every row and a sort: Linux 0.9 s and 1.7 s, the Mac 0.3 s and 2.6 s, on the worker thread. The earlier 5.3 s on Linux was mostly the old descending sort, which sorted ascending first and then again.
- **Checked with Copy, Export and duplicates (2026-11-23),** on both platforms (Debug, no warnings; the same results):
  - `test/sample_duplicates.csv` (made up, 9 rows): 4 rows share a Voter ID (one person twice, and two people with one ID) and 4 share a name and birth date (one under two IDs, and the person listed twice); twins who differ only by middle name are not duplicates. `--selftest` prints "Showing 4 duplicate Voter IDs of 9 voters" and "Showing 4 duplicate voters (name + DOB) of 9 voters", and CI checks both lines.
  - Snapshots: the duplicate Voter IDs grouped by Voter ID; the duplicate voters with Include Precinct "101" (2 rows, sorted by Name); `sample_voters.csv` has none, which is said.
  - The export of that view: the byte order mark, the heading row and the 2 rows, the same on both.
  - Dallas (1,499,178 rows): duplicate Voter IDs (20 rows) in 4.6 s on Linux and 3.8 s on the Mac, duplicate voters in 3.3 s and 3.2 s (Debug, on the worker thread; Linux Release 2.9 s). Exporting every row: 1,499,179 lines (547 MB) in 10.5 s on Linux and 10.1 s on the Mac (Debug), 3.9 s on Linux Release.
- **Checked with the reports (2026-11-23),** on both platforms (Debug, no warnings):
  - `--selftest` on both samples prints the same on Linux and the Mac: `sample_voters.csv` has 3 precincts (101 with 3 voters) and 5 addresses; `sample_duplicates.csv` 5 and 7, and CI checks those two lines. A filter is in place while the reports are made, and they still count every row.
  - Snapshots: the Precinct report by Number of Voters, most first, and the Address report by address, with the arrow on one heading only; the exports of the Address report are byte for byte the same on both.
  - Dallas (1,499,178 rows): 732 precincts, whose counts add up to every row, in 0.2 s, and the export is the same on both; 779,668 addresses in 2.1 s on Linux and 1.9 s on the Mac (Debug), 1.3 s on Linux Release, on the UI thread as on Windows.
- **Checked with Options (2026-11-24),** on both platforms (Debug and Release, no warnings):
  - `--selftest` on both samples prints the same on Linux and the Mac. It covers:
    - the names given name first and back, with the commas counted;
    - sorted by Name, both changes ask for a new view;
    - Copy without the normalized fields (`sample_duplicates.csv`: 256 bytes for two rows, 128 without);
    - the four map links.
    CI checks four of those lines. The self-test uses the default options and reads no settings file.
  - Snapshots on both, with a scratch settings folder:
    - the Options window (Windows' layout);
    - `sample_voters.csv` at 150 % with the names given name first ("Names shown given-name first.");
    - `sample_duplicates.csv` at 60 %, sorted by Name, given name first.
  - Saving (a scratch settings folder on Linux): the options come back after a reload, a zoom of 999 is brought to 250, and a setting the options do not own is kept.
  - Dallas (1,499,178 rows): the Name column rebuilt in 0.28 s on both, then sorted by Name in 4.0 s on Linux and 3.2 s on the Mac (Debug, on the worker thread).
- **Checked with saved filters (2026-11-24),** on both platforms (Debug and Release, no warnings):
  - `--selftest` on both samples prints the same on Linux and the Mac: two rules (one off, with a comma, quotes and a trailing space in its value) saved as CSV and as TSV and loaded back the same; a typed ".TSV" kept; Windows' messages for a column the list lacks and a date that is not one, a file with no rules, no file, and no rules to save. CI checks four of those lines.
  - Snapshots on both: two rules from the right-click menu exported to a name without an extension (it became `mine.filter.csv`); that file loaded and exported again as TSV, with the same rules; exporting again to `mine` asked before replacing `mine.filter.csv` and left it as it was; a filter with a column the list lacks loaded its other rule (off, as saved), with the warning open (on the Mac the sheet is dimmed behind it).
- **Checked with Show Differences (2026-11-27),** on both platforms (Debug and Release, no warnings):
  - `--selftest-compare` now prints Show Differences… too, the same on Linux and the Mac: the two made-up lists' 5 rows (two Names, two Addresses, a Precinct), sorted by Field both ways, by Voter ID and by B's value, Copy, both exports; the rosters' 2 rows (Voting Method, Date Voted); "No differing voters found." for the roster with the list; the changed-file message. CI checks five more lines on both runners.
  - Snapshots on both of the Compare window with its three buttons, Show Differences… as it opens and sorted by Field descending, and its Export All… (the same rows on both).
  - Real Travis files (counts only): the 11-09 and 11-16 lists give 2,154 rows (162 + 203 Name, 517 + 1,268 Address, 4 Precinct, the Compare window's counts) in 1.4 s; the OLRV with the 11-09 roster 1,238 (50 + 83 Name, 1,105 Precinct); the two G26 rosters "No differing voters found." (all matched voters identical).
- **Checked with Compare (2026-11-27),** on both platforms (Debug and Release, no warnings):
  - `--selftest-compare` prints the same on Linux and the Mac for two made-up lists (`test/sample_voters.csv` and its changed copy `test/sample_voters_later.csv`: every category, one each, and a repeated Voter ID), two made-up rosters (one voter's Voting Method and Date Voted changed) and a roster with a list (identical but for the list's Voter ID used twice and the one twice by two people): the menu items, the window, each Show these rows in A and B, Windows' messages, both exports. CI checks twelve of its lines on both runners. The other self-tests print the same as before.
  - Snapshots on both of the Compare window (two lists; two rosters), its Export All Records… (11 rows, the Changed Fields as Windows writes them), and Show these rows in B (the one voter only in B, its status line).
  - Real Travis files (the self-test prints counts only): the 11-09 and 11-16 voter lists (958,038 and 958,880 rows) compared in 1.5 s (Release; 2.5–2.9 s in the Debug windows, in the background, on both); the 11-04 and 11-09 G26 rosters in 0.3 s; the G26 OLRV with the 11-09 roster in 0.5 s. In each, the matched categories count the same on both sides, as rows pair one to one. Export All Records… of the two lists wrote 1,916,918 rows.
- **Checked with Show Duplicate Voters Voting (2026-11-27),** on both platforms (Debug and Release, no warnings):
  - `--selftest-voting` on the made-up list `test/sample_duplicates.csv` and roster `test/sample_roster_voting.csv` prints the same on Linux and the Mac: 2 marked (two Voter IDs of one name and birth date, both voted; a Voter ID listed twice, and twins who differ by middle name, are not), grouped by Name, then sorted by Voter ID and filtered without the roster, the export name, and Windows' messages with no roster, in a roster window, with no birth dates and with none found. CI checks eight of its lines on both runners. The other self-tests print the same as before.
  - Snapshots on both of the view and its export (the two rows), and of none found (the list stays).
  - Real Travis data (the self-test prints counts only): the P26 primary's list (`p26_olvr_primary_voter_data_rep.csv`, 920,114 voters) against the P26 roster marks 2, on Linux and the Mac. They are the one case the county investigated: two college students with the same name and birth date who both voted, confirmed to be two people (the user, 2026-11-27). The G26 OLRV (963,493) against the 11-09 roster marks none; an independent count in Python over the statewide roster's Travis rows agrees (0 groups on first + middle + last + birth date; 13 on first + last + birth date, which the rule leaves out because twins differ by middle name).
- **Checked with Voting Totals (2026-11-25),** on both platforms (Debug and Release, no warnings):
  - `--selftest-roster` now prints every totals cell, the bold rows, the status, Copy, the export names and an export (with a filter on, to show it does not change the totals); the same on Linux and the Mac. CI checks four of its lines. The voter list self-tests print the same as before.
  - Snapshots on both of the made-up roster's totals (11 records, 10 voters, Limited "not available") and its export, and of the P26 primary's (DEM, REP and blank parties, All parties rows in bold, a "(no date)" row).
  - Real Travis rosters on Linux (the self-test prints dates, parties and counts only), each with counted voters plus later records equal to the records loaded: G26 11-09 552,315 voters + 49 = 552,364; P26 274,182 + 1 = 274,183 (95 rows, 0.05 s); the 11-04 ZIP with its mail CSV 550,560 + 17,876 = 568,436. Not tried: a roster with an unreadable PDF ("not loaded").
- **Checked with the Voter Roster window (2026-11-25),** on both platforms (Debug and Release, no warnings):
  - `--selftest-roster` on the made-up roster prints the same on Linux and the Mac: 11 records in 6 columns, sorted by Voting Method, filtered to Mail Ballot (3 of 11), Copy without the normalized fields, the three export names, a saved filter on Voting Method loaded back onto it, the one duplicate Voter ID, the Precinct report, a link in the Voter ID column, and the load summary (notable). CI checks ten of those lines on both runners. The voter list self-tests print the same as before.
  - Snapshots on both: the roster window, its Load Summary, the roster Settings / Options (names and zoom only), the duplicate Voter IDs, and Mail Ballot only with its export, which loads back as a roster of 3.
  - Real Travis rosters on Linux (Release; the self-test prints counts, precincts and file names only): G26 (`G26-Voter-Rosters_2026-11-09.zip`, 61 files) 552,364 records in 3.4 s and 206 MB, 19,657 mail; G24 583,202 records with a Notes column (7 columns); two inputs at once (the 11-04 ZIP and its mail CSV) 568,436. The counts per method are `data_check`'s.
- **Checked with Open link (2026-11-24),** on both platforms (Debug and Release, no warnings): `--selftest` prints the same on Linux and the Mac: Windows' rule on made-up cells (a link in capitals with a trailing period, one in parentheses, one in < >, "https://" alone, "http://", the Address column) and the 4 links in `sample_links.csv`. CI checks those lines. The menu itself is for the user to try (snapshots cannot open a menu).
- **Checked by hand (the user, 2026-11-23):**
  - On WSLg: sorting by a heading, and opening the Dallas list.
  - **WSLg shows the menus behind the window:** the header bar's menu opens in front the first time, and behind the window (a sliver showing) from the second time on. GTK draws each menu as a window of its own; WSLg seems to bring the main window back in front of it. The X11 backend (`GDK_BACKEND=x11`) was hard to try, since WSLg showed no mouse pointer over it.
  - In an Ubuntu 24.04 desktop VM (VMware, the repository on a shared folder): the window ran with no issues, its menus included. So the menus are a WSLg problem, not the window's: use a Linux desktop (or a VM) to try the menus and dialogs.
  - In the VM: Include and Exclude from the right-click menu, and Reset in the Filter window, work. **Remove did nothing** (fixed; the user tried it again in the VM and it works): each rule row was a check button labeled with the rule, so a click on the text toggled the rule instead of selecting the row, and Remove had no selected row. A row is now a check box beside a separate label: a click on the text selects the rule, a click on the box turns it on or off and selects it too, and after Remove the next rule is selected.
  - In the VM: the Precinct and Address report windows work.
  - **Saved filters (the user, 2026-11-24),** in the VM and on the Mac: Export Filter… and Load Filter… with their file dialogs, the replace question, and a filter file saved by Windows Election Explorer.
  - **Show in Maps… (the user, 2026-11-24),** in the VM and on the Mac: on an Address cell's right-click menu, and after changing the map engine in Options.
  - **The other clicks (the user, 2026-11-24):** Add and OK in the Filter window, Copy's paste, and the Export dialogs.
  - **Open link… (the user, 2026-11-24),** on Linux and on the Mac.
- **Not checked yet, one by one:** none of the window's clicks are left (all tried by the user, above). Snapshots cannot open a menu or press a button; the commands they run are the ones the snapshot options run.
- **Known limits:** an export runs on the UI thread, as on Windows (4 s for 1.5 million rows in Release), and builds the whole file in memory first (2.9 GB peak with Dallas loaded, on Linux).

## The Election Results window (2026-11-27)

Windows' Election Results window (`main.c`, "Election Results window (1.5)"), step 1 of its port: loading, the two views, sorting, Copy, the Load Summary and Options. Its Filter, Turnout report, Export and Compare are the next steps.

- **File > Open Election Results…** in every window (Windows' Load Election Results…, with its file types: ZIP, CSV, TSV, TXT, XML, XLS, XLSX, PDF; several files at once). The engine's `EeResults_LoadFiles` reads them in the background behind Windows' progress window ("Loading Election Results", "Loading election results…", a bar and Cancel: a small window on GTK, a sheet on the Mac). Each election opens a **window of its own**, "<election> — Election Results"; files of one election open as one window, the richest shown and the others checked against it. A file that is not results is refused with Windows' message; Cancel opens nothing.
- **The rows and columns** are Windows' (`Res_BuildRows`, `Res_BuildColumns`, `Res_CellText`): a row per contest and choice, with the contest's Over Votes and Under Votes when the files give them; primaries list the party chosen in Options first (Republican by default). Contest, Vote For, Choice, Party, a column per vote type (Options), Total Votes, Percent, at Windows' widths (320, 64, 240, 60, 100 a vote type, 96, 72) for the zoom, wider where a heading needs it; counts at the right. A count the files withhold reads "protected" (it counts as 0 in sums), a withheld total "withheld".
- **View > Totals / By Precinct** (check marks; By Precinct grayed without precinct detail): By Precinct adds a Precinct column and repeats the rows for each precinct in the contest's district. A sort whose column is still shown is kept.
- **Sorting:** a heading click sorts by it; the same heading again turns it around. A new heading sorts text A to Z (whole numbers as numbers: precinct 99 before 100) and counts and percents largest first, as on Windows; ties keep the loaded order. **View > Reset View** puts the rows back in the loaded order (grayed until sorted). The rows are sorted on the UI thread, as on Windows: 0.2–0.5 s for the largest view seen (Harris P24 By Precinct, 526,831 rows).
- **The status line**, Windows' words: the election and its date, contests, precincts, rows (By Precinct), the files' formats, "as of" the files' time, and the differences (or notes).
- **Copy** (Ctrl+C / Cmd-C, or the right-click menu): the selected rows, every column, tab-separated.
- **Reports > Display Load Summary…** (Windows' "Election Results Load Summary"): the files, the one shown, and every note and difference; it opens by itself when the files disagree. GTK shows it in a text window with OK, the Mac in an alert sheet, as for the roster's.
- **Edit > Options…** (Settings… on the Mac; Windows' "Election Results Options"): Zoom, "Show a column for each vote type", "Party to display first in a primary" (Republican / Democratic). Saved under Windows' value names (`ResultsShowVoteTypes`, and the party shared with the CVR tabulation); the zoom is the other windows' too.
- **The bridge, `src/ui/ee_ui_results.{h,c}`:** `EeUiResults_Load` (any thread, with progress and cancel), the title, path, `HasPrecinctDetail`, `HasDifferences`, `LoadSummary`, `SetView` (view, vote types, party; Windows' `Res_Rebuild`), rows, columns (title, width, numeric), `Cell`, `Sort`, `ClickHeading`, `SortColumn`, `StatusText`, `CopyText`, and `EeUiResultsOptions_Load/Save`. Text is converted from the engine's wide strings as cells are drawn; sorting compares the wide strings as Windows does.
- **GTK, `src/ui/gtk/results_window.c`** (new): the window, its menu (File, Edit, View, Reports, About), the table over the shared row model (now declared in `app_gtk.h` with the few helpers both files use), the Load Summary, Options and the load. The voter windows' File menu has Open Election Results…, and a results window's Open Voter List… / Open Voter Roster… open a window of their own.
- **Mac, `src/ui/macos/results_window.m`** (new, ARC): `EeResultsWindow`, its Settings sheet and the load. The menu bar is shared by every window, so its items and menus now carry a tag (`EE_MENU_*` in `app_mac.h`) saying which kind of window shows them: View is shown, and Filter and Compare hidden (until their steps), while a results window is in front; File's Export and Reports' voter reports are hidden there. Open Voter List… from a results window opens a new voter window.
- **Checking:** `--selftest-results <files…>` loads the files and prints, for each election, the title, status line, columns, rows, sorts, Copy, Reset View, the By Precinct view (and the first withheld cell), a sort kept without the vote types, Democrats first and the Load Summary (times on stderr). `--results <files…>` with `--snapshot` makes the PNG of the first election's window, after `--by-precinct`, `--zoom`, `--vote-types 0|1`, `--party-first rep|dem` (as Options' OK, unsaved) and `--sort <column>[:desc]`; `--load-summary` and `--options-window` make it of those. CI runs the self-test on both runners.
- `test/sample_results_detail.xml` and `test/sample_results_summary.csv` are a made-up Clarity primary: DEM and REP contests, a city proposition in two of the three precincts with over and under votes, three vote types, one withheld count, and a summary.csv with one total one higher (the Load Summary's difference).
- **Checked (2026-11-27),** Linux and the Mac, Debug and Release, no warnings:
  - The self-test prints the same on both; the other self-tests are unchanged. Snapshots on both of the window (Totals, By Precinct sorted by precinct, sorted by Total Votes with Democrats first, without vote types at 150%), the Load Summary and Options.
  - Real files, the same output on Linux and the Mac: Travis G24 (four Clarity ZIPs, 283 rows, 22,899 By Precinct), Travis G20 (ES&S PDFs, 3 differences, 20,026 By Precinct; the same once `ent_cmp` was fixed), Harris P24 (four Hart PDFs, 526,831 By Precinct). Also on Linux: Travis P24 (172 rows, Republicans first, 1 note), Dallas G24 (119,529 By Precinct), Harris G24 (399,619). Loading takes 0.5–2.4 s for Clarity and ES&S, 10–12 s for Harris's Hart PDFs (Debug).
  - The Windows smoke suite and Linux `ctest` pass with the `ent_cmp` fix.
- **Not yet tried by hand:** the menus (on the Mac, the menu bar changing with the window in front), the progress window's Cancel, the heading clicks, Copy, Options. (Tried by hand on Linux and the Mac, 2026-11-27.)

**Filter (step 2, 2026-11-27),** Windows' results Filter window (`App_ShowResultsFilter` over the rule window CVR and audit log windows share, `Filter_ShowRuleWindow`):
- **Filter > Filter…** (Ctrl+L / Cmd-L), "Election Explorer Results Filter": "Count and display results matching these conditions:", then "<column> is / is not <value> then Include / Exclude" on Precinct, Contest, Choice, Party and Vote Type (Precinct only with precinct detail, Vote Type only with vote types, as on Windows). The value is chosen from the column's values (Windows' `Res_FilterCollect`: sorted, whole numbers as numbers; the vote types in file order; Choice also has Over Votes and Under Votes); "Choose a value to filter on." without one. Rules turn on and off; Reset, Add, Remove; Export Filter… and Load Filter… ("<first file> Filter.filter.csv"; a filter from another results window loads, the rules results cannot use are listed); OK, Cancel, Apply. **Filter > Reset Filter** removes every rule (grayed while none is listed).
- **What a rule does,** as Windows' `Res_ApplyFilter`: Precinct and Vote Type rules choose what is counted, so every total, percentage and Over/Under Votes figure is counted again from the precincts and vote types left (a vote type left out loses its column; contests with no precinct left go); Contest, Choice and Party rules hide rows. Rules on one column are alternatives, rules on different columns all apply, a matching Exclude always wins. The status line reads "filtered: 1 of 3 precincts" (or "filtered"), and "(some totals cannot be filtered)" when a contest has only summary totals or withheld counts. The view and the sort are kept. Filtering is on the UI thread, as on Windows: about 1 ms even for Harris P24.
- **One Filter window for every kind of window:** the voter list's Filter window (GTK `ee_gtk_filter_window`, Mac `EeFilterSheet`) now serves a host (`EeGtkFilterHost` in `app_gtk.h`, the `EeFilterHost` protocol in `app_mac.h`) that gives its title and prompt, the columns it offers, the relations each column takes, the values to choose from (or none: a typed value, as for voter lists), the rule check, Apply, and the saved-filter name, save and load. The voter list and roster windows are hosts as before; their Filter window and saved filters are unchanged (snapshots and filter files the same on both platforms). The CVR and audit log windows will be hosts too. The port's rule list stays one line per rule, as for voter lists (Windows' rule window has Column, Relation, Value and Action columns), and a selected rule fills the fields, to change it and Add again (Windows' rule window has Edit / Update).
- **The Mac menu bar:** Filter is now shown for results windows too, with Filter… and Reset Filter only (the duplicates items and Reset View… are tagged for voter windows).
- **The bridge:** `EE_UI_RF_*`, `EeUiResults_FilterTitle`, `EeUiResults_FilterValues` / `FreeValues`, `EeUiResults_RuleIsValid`, `EeUiResults_SetRules`, `RuleCount` / `GetRule` / `IsFiltered`, `EeUiResults_FilterFileName`, `EeUiResults_SaveFilter` / `LoadFilter` (is / is not only, as Windows' `relation_mask`).
- **Checking:** `--selftest-results` now prints the filter: each column's values, a rule without a value, precinct 102 (withheld: some totals cannot be filtered), not Mail, party and choice rules, a contest rule with one rule off, a saved filter written and read back, a saved filter with a voter column and a "contains" rule, and Reset. With `--results`, `--include` / `--exclude <column>=<value>` apply "is" rules as OK does, and `--filter-window`, `--load-filter`, `--export-filter` work as on a list. CI checks eight more lines on both runners.
- **Checked (2026-11-27),** Linux and the Mac, Debug and Release, no warnings: the self-test the same on both; snapshots on both of the filtered window (precinct 102 without Mail; a contest By Precinct) and the Filter window (with rules, after Export Filter, after Load Filter of a mixed file); the voter list's Filter window snapshots and saved-filter files as before (GTK pixel for pixel; on the Mac after keeping the relation pop-up at its own width). Travis G24: 287 precincts, 139 contests, 222 choices, 6 parties and 5 vote types offered.
- **Not yet tried by hand:** the Filter window from a results window (choosing values, Apply, OK, Export / Load Filter), Reset Filter, Ctrl+L / Cmd-L. (Tried by hand on Linux and the Mac, 2026-11-28.)

**Turnout report (step 3, 2026-11-28),** Windows' Reports > Display Turnout Report… (`App_ShowResultsTurnout`, `ResTurnout_*`):
- **Reports > Display Turnout Report…** (grayed when the files have no precincts, as on Windows; "These results have no precinct turnout." otherwise): a window of its own, "Turnout Report - <election>", not kept above the results window and closed with it, as on Windows. A row per precinct counted: Precinct, Registered Voters, the ballots cast of each vote type counted (when the files give ballots by vote type, as the Clarity XLS turnout sheet does, and Options shows the vote types), Ballots Cast and Turnout ("24.00%"), at Windows' widths (160, 120, 110 a vote type, 100, 80) for the zoom; counts at the right; a count the files do not give is blank. The window is Windows' width (every column, at least 600), on GTK wider when its bold headings need it.
- **Sorting:** file order until a heading is clicked; the same heading again turns it around; a new heading sorts the precincts A to Z (whole numbers as numbers) and the counts largest first; ties keep the file order.
- **The status line,** Windows' words: the precincts shown ("(filtered)" under a precinct rule), registered voters, ballots cast and turnout of those rows (the files' own totals when no precinct is filtered out: a Clarity primary's registered total is not the precincts' sum), and "right-click to Copy, Include/Exclude or Export".
- **The right-click menu,** Windows': Copy (also Ctrl+C / Cmd-C), every column, tab-separated; Include / Exclude Precinct "<name>" (or the Selected Precincts), which add "Precinct is <name>" rules to the results' filter; Export Selected… / Export All… ("<first file>-Selected_Turnout.csv" / "-All_", CSV or TSV, a UTF-8 BOM and CRLF lines, as Windows writes it).
- **Kept current:** the report is made again with the results (Windows' `Res_Rebuild` calls `ResTurnout_Refresh`), so a filter (its own Include / Exclude too) or Options change its rows and columns; a vote type rule takes that vote type's column away, and Ballots Cast stays the precinct's whole count, as on Windows.
- **The bridge:** `EeUiResults_HasTurnout`, `OpenTurnout`, `TurnoutTitle`, `TurnoutWindowWidth`, `TurnoutRows` / `Columns` / `ColumnTitle` / `ColumnWidth` / `Cell`, `TurnoutSort` / `ClickHeading` / `SortColumn`, `TurnoutStatusText`, `TurnoutCopyText`, `TurnoutMenuText`, `TurnoutFilter`, `TurnoutExport` / `ExportName`; the rows are built with the results' in `SetView` (`build_turnout`).
- **GTK:** `TurnoutWindow` in `results_window.c` (`show_turnout`, `turnout_rebuild`); the export helpers `export_named`, `export_delim` and `export_filters` are now shared through `app_gtk.h`. **Mac:** `EeTurnoutWindow` in `results_window.m`; `export_delim`, `export_type_popup` and `export_type_changed` shared through `app_mac.h`; Reports has Display Turnout Report… and a separator for results windows, and the results menus stay while a Turnout Report is in front (`frontKind`).
- **Checking:** `--selftest-results` now prints the report: its title and width, columns, status line, rows in file order, Turnout sorted twice and Precinct once, Copy, the menu's words, the export's names and file (read back: BOM, CRLF), an Exclude from it (the report and the results' status follow) and Reset. With `--results`, `--turnout` makes the PNG of the report, after the other flags; `--sort` then clicks its heading and `--export <file>` does Export All…. CI checks eight more lines on both runners.
- **Checked (2026-11-28),** Linux and the Mac, Debug and Release, no warnings: the self-test the same on both; snapshots on both of the report, sorted and exported, and filtered at 150%. Real files: Travis G24 (287 precincts, 925,858 registered, 587,090 ballots cast, 63.41%; the XLS ZIP adds Ballot by Mail, Early Voting, Election Day, EV and ED Provisional in a 1,058-wide window, and a Mail rule takes its column away), Harris P24's canvass PDFs (1,172 precincts with ballots but no registered voters: those cells blank), summary-only files ("no precinct turnout").
- **Not yet tried by hand:** the menu item, the window and its heading clicks, the right-click menu (Copy, Include / Exclude, Export), the report following a filter and Options. (Tried by hand on Linux and the Mac, 2026-11-28.)

**Export (step 4, 2026-11-28),** Windows' File > Export Election Results… and right-click Export Selected… (`App_ExportResults`):
- **File > Export Election Results…** asks Windows' question, "Export the election results as:", with its two layouts, the last one chosen in the run first (Displayed view at first): **Displayed view** ("the rows and columns shown (filter, view, sort)": the headings and every row as shown, Totals or By Precinct, the vote-type columns, the filter and the sort) or **All detail** ("(reloadable): every precinct and vote type": the engine's `EeResults_FormatDetailUtf8`, one record per figure with the election, date, timestamp and contest order; while a rule is on, only the counted precincts and vote types and the contests with a row shown). GTK asks in Windows' small "Export Election Results" window, then the Save dialog; the Mac puts the choice in the save sheet, above the file type, as the voter list's Export Options are (a layout change changes the suggested name unless one was typed).
- **Export Selected…** on the right-click menu (after Copy, as on Windows): the selected rows in the displayed view.
- **The file,** as Windows writes it: UTF-8 CSV or TSV (chosen by the type or a typed .csv / .tsv), a BOM, quoted fields where needed, CRLF lines. Windows' names: "<first file>-Results.csv" ("_By_Precinct" in that view, "Filtered_Results" while a rule is on, "Selected_Results"), "<first file>-All_Detail.csv" ("Filtered_Detail"); Windows' messages when the file cannot be created or written.
- **Loading back** (Open Election Results…, the engine's readers, as on Windows): All detail gives the same results, Totals and By Precinct; a By Precinct displayed view gives the same By Precinct rows; a Totals displayed view has no precinct or vote-type detail (its vote-type cells come back blank), and a sorted displayed view splits contests of the same name, as Windows' Help says ("use All detail to reload exactly").
- **The bridge:** `EE_UI_RESULTS_EXPORT_VIEW` / `_DETAIL`, `EeUiResults_ExportLayout` / `SetExportLayout` (the run's last choice), `EeUiResults_ExportName`, `EeUiResults_Export` (the displayed view through the same table writer as the turnout report's export, `export_table`; All detail with Windows' contest mask from `row_passes`).
- **GTK** (`results_window.c`): `export_results` (the layout window), `export_selected`, `export_to`; File has Export Election Results…, the right-click menu Export Selected…. **Mac** (`results_window.m`): `exportRows:` (the save sheet with the layout), `exportResults:`, `exportSelected:`; File's Export Election Results… is tagged for results windows.
- **Checking:** `--selftest-results` now prints the export: the names, the displayed view (Totals, loaded back; By Precinct, loaded back and compared), Export Selected as a TSV, All detail (loaded back and compared in both views), All detail under a precinct rule (loaded back and compared), and a folder that does not exist. With `--results`, `--export <file>` does Export Election Results… in the displayed view and `--export-detail <file>` in All detail, without the dialogs; on GTK `--export-window` makes the PNG of the layout window (the Mac's save sheet cannot be drawn into a PNG). CI checks nine more lines on both runners.
- **Checked (2026-11-28),** Linux and the Mac, Debug and Release, no warnings: the self-test the same on both, and the exported files byte for byte the same on both (a By Precinct view sorted and filtered, as a TSV, and its All detail). Real files, written and loaded back: Travis G24's three ZIPs (All detail 117,630 records; Totals 283 rows and By Precinct 22,899 rows the same after loading back, and the By Precinct displayed view too), Travis G20's ES&S PDFs (62,068 records; 398 and 20,026 rows the same), Dallas G24 (488,140 records; 188 and 119,529 rows the same; 5 s for the whole self-test).
- **Not yet tried by hand:** File > Export Election Results… (GTK's layout window, the Mac's save sheet with the layout), Export Selected…, opening the files in a spreadsheet and loading them back.

## Known gaps and next steps

1. **macOS build:** done on an Intel Mac (above). The arm64 half is tested by CI's Apple Silicon runner (4).
2. **OCR:** macOS has Apple Vision and Linux has Tesseract (above), and glyph outlines are drawn without GDI. Still to do:
   - **Poor scans:** tune the readers for Vision's and Tesseract's output, where both still disagree with Windows OCR (mostly Cameron's ERM scans).
3. **UI:** AppKit and GTK 4 (X7). The voter list window prototype, with filters and saved filters, Copy, Export, duplicates, the Precinct and Address reports and Options, is above, and so is the Voter Roster window (2026-11-25) with its Voting Totals, Show Duplicate Voters Voting and Compare with Show Differences (2026-11-27): the voter list and roster windows are complete. The Election Results window's first step, its Filter (2026-11-27) and its Turnout report and Export (2026-11-28), over `ee_ui_results.h`, are above; next its Compare, then the CVR and audit log windows.
4. **CI (added 2026-11-22):** `.github/workflows/election-explorer.yml` runs on pushes and pull requests that touch `Applications/ElectionExplorer/` (and by hand).
   - **Linux** (`ubuntu-24.04`): installs CMake, Ninja, Tesseract, GTK 4 and Liberation fonts, then builds `linux-x64-release`, runs `ctest` with `OMP_THREAD_LIMIT=1` and the window's `--selftest`.
   - **macOS** (`macos-14`, Apple Silicon): installs Ninja, builds `mac-universal-release`, runs `ctest` and the window's `--selftest`, so the arm64 half is tested. Apple Vision OCR is part of macOS.
   - **Windows** has no job: `ElectionExplorer.vcxproj` needs the VS 18 (v145) toolset, which GitHub's hosted runners do not have yet.
   - Not yet seen running: the workflow runs once the commit is pushed.
5. **`.gitattributes` (added 2026-11-22):**
   - `* text=auto` keeps the stored files LF, as they all are, and gives each platform its own line endings, whatever a machine's `core.autocrlf` says.
   - `*.sh` is always LF; the Visual Studio, MSIX packaging, `.rc` and `.ps1` files are always CRLF.
   - PDFs, images, Office files and executables are binary.
   - No stored file changes: every text file in the index was already LF.
