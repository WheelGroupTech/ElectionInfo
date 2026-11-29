/**
 * @file ee_ui_cvr.h
 * @brief Cast Vote Records for the macOS and Linux windows (AppKit, GTK), over the engine's
 *        EeCvrTable (ee_cvr.h), in plain C types only: Windows' CVR window (main.c, "Cast Vote
 *        Record viewer window" and "CVR loading").
 *
 * The windows' code never includes the engine's headers (see ee_ui_voters.h). Text is UTF-8.
 *
 * A CVR is one load of one vendor's files: ES&S (.xlsx, .csv, .tsv, .txt; files of one layout
 * one after another), Hart (.zip exports and .pdf CVR Reports, scanned ones read by OCR) or
 * Dominion (.zip exports). Its rows are the ballot records (cards) and its columns every column
 * of the files: the key columns (Cast Vote Record, Precinct, Ballot Style, ...) then a column
 * per contest (a "vote for N" contest has N). Rows, cells and sorting run on the UI thread, as
 * on Windows; only loading blocks.
 */
#pragma once

#include "ee_ui_voters.h" /* (EeUiRule, for the steps to come) */

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C"
{
#endif

    typedef struct EeUiCvr EeUiCvr;

    /** EeUiCvr_Load's outcome. */
    enum
    {
        EE_UI_CVR_OK = 0,
        EE_UI_CVR_ERROR,     /* a message in err */
        EE_UI_CVR_CANCELLED, /* (no message: Windows shows none) */
    };

    /** What a load is doing (EeUiCvrProgressFn's @p mode). */
    enum
    {
        EE_UI_CVR_LOADING = 0,  /* @p n ballot records so far */
        EE_UI_CVR_SCANNING = 1, /* Hart's first pass: no records yet */
        EE_UI_CVR_OCR = 2       /* a scanned Hart PDF: page @p n of @p total */
    };

    /** Progress, on the loading thread: return 0 to cancel. */
    typedef int (*EeUiCvrProgressFn)(void *cx, unsigned pct, int mode, unsigned n, unsigned total);

    /**
     * Load Cast Vote Records from @p n files (UTF-8 paths), as Windows' File > Load Cast Vote
     * Records... does: one vendor's files (Windows refuses a mix with its message). Blocks; call
     * it off the UI thread. On success @p *out is the CVR (free it with EeUiCvr_Free).
     */
    int EeUiCvr_Load(const char *const *paths_utf8,
                     uint32_t n,
                     EeUiCvrProgressFn fn,
                     void *user,
                     volatile int32_t *cancel,
                     EeUiCvr **out,
                     char *err,
                     size_t errcap);

    /** The progress window's second line in Windows' words ("12345 ballot records",
     * "Scanning ballots…", "Reading scanned page 3 of 40 (OCR)…"). */
    void EeUiCvr_ProgressText(int mode, unsigned n, unsigned total, char *out, size_t cap);

    void EeUiCvr_Free(EeUiCvr *c);

    /** "<first file's name> — Cast Vote Records", "(+N more)" after the name for more files. */
    const char *EeUiCvr_WindowTitle(const EeUiCvr *c);

    /** The first file loaded (the window's file). */
    const char *EeUiCvr_Path(const EeUiCvr *c);

    /** The loader's note for the user (the OCR summary of a scanned Hart PDF), shown in a
     * "Cast Vote Records Loaded" message once the window is open; NULL when there is none. */
    const char *EeUiCvr_LoadNote(const EeUiCvr *c);

    uint32_t EeUiCvr_Rows(const EeUiCvr *c);
    uint32_t EeUiCvr_Columns(const EeUiCvr *c);

    /** The leading key columns (Cast Vote Record, Precinct, ...): Windows makes them narrower. */
    uint32_t EeUiCvr_KeyColumns(const EeUiCvr *c);

    /** A column's heading (a "vote for N" contest's second column "<contest> (2)", ...). */
    const char *EeUiCvr_ColumnTitle(const EeUiCvr *c, uint32_t col);

    /** Windows' width of a column, in pixels at 100%: 130 for a key column, 190 for a contest. */
    int EeUiCvr_ColumnWidth(const EeUiCvr *c, uint32_t col);

    /** One cell's text (UTF-8) into @p buf ("" for a blank: the contest is not on that
     * ballot); returns @p buf. */
    const char *EeUiCvr_Cell(const EeUiCvr *c, uint32_t row, uint32_t col, char *buf, size_t cap);

    /**
     * A heading clicked, as on Windows: the same column again turns the order around, a new
     * one sorts A to Z (whole numbers as numbers: record 99 before 100; blanks first). Ties
     * keep the files' order.
     */
    void EeUiCvr_ClickHeading(EeUiCvr *c, uint32_t col);

    /** The column the rows are sorted by (and *ascending), or -1 for the files' order. */
    int EeUiCvr_SortColumn(const EeUiCvr *c, int *ascending);

    /** The status line, Windows': "N ballot records • M columns", and "• multi-card: B
     * ballots on S sheets" when the records are ballot cards. */
    const char *EeUiCvr_StatusText(EeUiCvr *c);

    /** Copy: the rows given (display rows), every column, tab-separated, CR LF after each row
     * (malloc'd, or NULL). */
    char *EeUiCvr_CopyText(const EeUiCvr *c, const uint32_t *rows, uint32_t n);

    /**
     * --selftest-cvr: load the files as one CVR without a window and print what the CVR window
     * would show (the title, status line, columns, rows, sorts, Copy); times on stderr. Returns
     * 0 on success.
     */
    int EeUiCvr_SelfTest(const char *const *paths_utf8, uint32_t n);

#ifdef __cplusplus
}
#endif
