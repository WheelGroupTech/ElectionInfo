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
 * per contest (a "vote for N" contest has N). Rows, cells, sorting and filtering run on the UI
 * thread, as on Windows; only loading blocks. The rows shown are the filter's (display rows).
 */
#pragma once

#include "ee_ui_results.h" /* (EE_UI_PARTY_*) */
#include "ee_ui_voters.h"  /* (EeUiRule) */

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

    /** The rows shown (the filter's, in the sort order): the display rows. */
    uint32_t EeUiCvr_Rows(const EeUiCvr *c);

    /** Every ballot record loaded. */
    uint32_t EeUiCvr_AllRows(const EeUiCvr *c);

    uint32_t EeUiCvr_Columns(const EeUiCvr *c);

    /** The leading key columns (Cast Vote Record, Precinct, ...): Windows makes them narrower. */
    uint32_t EeUiCvr_KeyColumns(const EeUiCvr *c);

    /** A column's heading (a "vote for N" contest's second column "<contest> (2)", ...). */
    const char *EeUiCvr_ColumnTitle(const EeUiCvr *c, uint32_t col);

    /** Windows' width of a column, in pixels at 100%: 130 for a key column, 190 for a contest. */
    int EeUiCvr_ColumnWidth(const EeUiCvr *c, uint32_t col);

    /** One cell's text (UTF-8) of display row @p row into @p buf ("" for a blank: the contest
     * is not on that ballot); returns @p buf. */
    const char *EeUiCvr_Cell(const EeUiCvr *c, uint32_t row, uint32_t col, char *buf, size_t cap);

    /**
     * A heading clicked, as on Windows: the same column again turns the order around, a new
     * one sorts A to Z (whole numbers as numbers: record 99 before 100; blanks first). Ties
     * keep the files' order. The filter's rows follow the new order.
     */
    void EeUiCvr_ClickHeading(EeUiCvr *c, uint32_t col);

    /** The column the rows are sorted by (and *ascending), or -1 for the files' order. */
    int EeUiCvr_SortColumn(const EeUiCvr *c, int *ascending);

    /** The status line, Windows': "N ballot records • M columns" ("K of N ballot records •
     * M columns • filtered" while a rule is on), and "• multi-card: B ballots on S sheets" when
     * the records are ballot cards. */
    const char *EeUiCvr_StatusText(EeUiCvr *c);

    /** Copy: the rows given (display rows), every column, tab-separated, CR LF after each row
     * (malloc'd, or NULL). */
    char *EeUiCvr_CopyText(const EeUiCvr *c, const uint32_t *rows, uint32_t n);

    /* ---------------------------------------------------------------------- */
    /* Export (Windows' File > Export Cast Vote Records... and the right-click */
    /* Export Selected...)                                                    */
    /* ---------------------------------------------------------------------- */

    /** The export's suggested name, Windows': "<first file's name>-All_Records.csv"
     * ("-Filtered_Records" while a rule narrows the view, "-Selected_Records" for Export
     * Selected...), the name without its extension. */
    void EeUiCvr_ExportName(const EeUiCvr *c, int selection, char *out, size_t cap);

    /**
     * Export display rows @p rows (NULL: every row shown, in the order shown) to @p path_utf8 as
     * Windows' App_ExportCvrWindow writes it: a UTF-8 byte order mark, a heading row (a "vote for
     * N" contest's later columns headed blank, as the files have them, so the export opens again
     * as the same contests), every column, @p delim ',' (CSV) or '\t' (TSV) between fields,
     * quoted when needed, "\r\n" lines. Returns the records written, or -1 with Windows'
     * message in @p err.
     */
    long EeUiCvr_Export(const EeUiCvr *c,
                        const char *path_utf8,
                        const uint32_t *rows,
                        uint32_t n,
                        char delim,
                        char *err,
                        size_t errcap);

    /* ---------------------------------------------------------------------- */
    /* Filter (Windows' CVR Filter window, "Election Explorer CVR Filter":     */
    /* "is" / "is not" rules on any column, Include or Exclude)                */
    /* ---------------------------------------------------------------------- */

    /**
     * The values of column @p col to choose from (Windows' Cvr_FilterCollect: its distinct
     * non-blank values, case-insensitively sorted, at most 8,000), @p *n of them (free with
     * EeUiCvr_FreeValues). NULL for a column of whole numbers (the Cast Vote Record...): its
     * value is typed, as Windows' value box is then one to type in.
     */
    char **EeUiCvr_FilterValues(const EeUiCvr *c, uint32_t col, uint32_t *n);
    void EeUiCvr_FreeValues(char **values, uint32_t n);

    /** 1 when @p rule can be added; else 0 with Windows' "Choose a value to filter on." */
    int EeUiCvr_RuleIsValid(const EeUiRule *rule, char *why, size_t whycap);

    /**
     * Filter by these rules (EE_UI_REL_IS or _IS_NOT, compared without regard to case;
     * Windows' Cvr_ApplyFilter): includes on one column are alternatives, on different columns
     * all apply, and a matching exclude hides the row. Returns 0 when out of memory (every row
     * is then shown, as on Windows).
     */
    int EeUiCvr_SetRules(EeUiCvr *c, const EeUiRule *rules, uint32_t n);

    uint32_t EeUiCvr_RuleCount(const EeUiCvr *c);
    int EeUiCvr_GetRule(const EeUiCvr *c, uint32_t i, EeUiRule *out);

    /** 1 while a rule is on (the rows are the filter's). */
    int EeUiCvr_IsFiltered(const EeUiCvr *c);

    /** Export Filter's suggested name: "<first file's name> Filter.filter.csv". */
    void EeUiCvr_FilterFileName(const EeUiCvr *c, char *out, size_t cap);

    /** Save @p rules (Export Filter...: all listed, on or off), columns by title; as
     * EeUiVoters_SaveFilter. */
    int EeUiCvr_SaveFilter(const EeUiCvr *c,
                           const char *path_utf8,
                           const EeUiRule *rules,
                           uint32_t n,
                           char delim,
                           char *err,
                           size_t errcap);

    /** Load Filter...: as EeUiVoters_LoadFilter, for this CVR's columns (is / is not only, as
     * on Windows; the rules it cannot use are listed). */
    int EeUiCvr_LoadFilter(const EeUiCvr *c,
                           const char *path_utf8,
                           EeUiRule **rules,
                           uint32_t *n,
                           char *msg,
                           size_t msgcap,
                           char *detail,
                           size_t detailcap);

    /* ---------------------------------------------------------------------- */
    /* Reports (Windows' Reports menu: Tabulate All / Filtered CVR Votes and   */
    /* the value reports; Edit > Options...)                                   */
    /* ---------------------------------------------------------------------- */

    /** The reports: the value reports (Windows' EE_CVRREP_*), the tabulation, the ranked-choice
     * rounds. */
    enum
    {
        EE_UI_CVRREP_BATCH = 0,
        EE_UI_CVRREP_PRECINCT,
        EE_UI_CVRREP_BALLOTSTYLE,
        EE_UI_CVRREP_POLLINGPLACE,
        EE_UI_CVRREP_DEVICESERIAL,
        EE_UI_CVRREP_VOTINGTYPE,
        EE_UI_CVRREP_COUNT,
        EE_UI_CVRREP_TABULATION = EE_UI_CVRREP_COUNT,
        EE_UI_CVRREP_RCV
    };

    /** Windows' CVR Report Options (kept between runs; the party is the results window's
     * too). */
    typedef struct EeUiCvrOptions
    {
        int merge_writeins; /* image and text write-ins counted as one "write-in" */
        int party_first;    /* EE_UI_PARTY_*: in a primary, these contests come first */
    } EeUiCvrOptions;

    /** The options saved last, or Windows' defaults (merged, Republican first). */
    void EeUiCvrOptions_Load(EeUiCvrOptions *out);

    /** Save the options, keeping the other saved settings. Returns 0 when it fails. */
    int EeUiCvrOptions_Save(const EeUiCvrOptions *in);

    /** A value report's menu item ("Display Batch Report…", ...). */
    const char *EeUiCvr_ReportMenuText(int kind);

    /** 1 when a value report's column is in the CVR with data that is not blank or redacted
     * (otherwise its menu item is grayed, as on Windows). */
    int EeUiCvr_ReportAvailable(const EeUiCvr *c, int kind);

    /** The ranked-choice contests (runs of "<contest> (Rank 1)", "(Rank 2)", ... columns): the
     * ranked-choice items are grayed without one, as on Windows. */
    uint32_t EeUiCvr_RcvContests(const EeUiCvr *c);

    /** A report's rows (a tabulation, a value report or the ranked-choice rounds), made when
     * it is opened. */
    typedef struct EeUiCvrReport EeUiCvrReport;

    /**
     * Tabulate All / Filtered CVR Votes (Windows' Cvr_TabulateReport): every contest's
     * selections and their votes, for every record or (@p filtered, while a rule is on) the
     * filter's, with @p o's write-ins and party. NULL with Windows' message ("There are no
     * contest columns to tabulate.", "No selections were found to tabulate." unless
     * @p refresh, out of memory); Windows' title for the messages is "Tabulate CVR Votes".
     */
    EeUiCvrReport *EeUiCvr_Tabulate(const EeUiCvr *c,
                                    int filtered,
                                    const EeUiCvrOptions *o,
                                    int refresh,
                                    char *err,
                                    size_t errcap);

    /**
     * A value report (Windows' App_ShowCvrValueReport): each value of the report's column
     * with its number of ballot records (every record, not the filter's), "(blank)" for those
     * with none, sorted by the value. NULL when the report is not available (no message), or
     * with Windows' message ("No Batch information available.", out of memory); Windows'
     * title for them is "Report".
     */
    EeUiCvrReport *EeUiCvr_ValueReport(const EeUiCvr *c, int kind, char *err, size_t errcap);

    /**
     * Tabulate (Filtered) Ranked-Choice Contests (Windows' CvrRcv_Compute): each ranked-choice
     * contest by single-winner instant runoff (the engine's EeCvr_TabulateRcv, San Francisco's
     * rules), for every record or (@p filtered, while a rule is on) the filter's. A row per
     * candidate in finishing order (Result: "Winner (majority in round N)", "Eliminated round N
     * (tie)", "Runner-up"; a round's votes, blank after the candidate is eliminated), then
     * Continuing Ballots Total, Blanks, Exhausted, Overvotes and Non Transferable Total; a
     * column per round. NULL with Windows' message ("These Cast Vote Records have no
     * ranked-choice contests.", out of memory); its title is "Tabulate Ranked-Choice Contests".
     */
    EeUiCvrReport *EeUiCvr_TabulateRcv(const EeUiCvr *c, int filtered, char *err, size_t errcap);

    void EeUiCvrReport_Free(EeUiCvrReport *r);

    /** EE_UI_CVRREP_*; a tabulation's filtered flag. */
    int EeUiCvrReport_Kind(const EeUiCvrReport *r);
    int EeUiCvrReport_IsFiltered(const EeUiCvrReport *r);

    /** "CVR Tabulation — <the CVR window's title>" ("(Filtered)" after Tabulation), "RCV
     * Tabulation — ...", "Precinct Report - <first file>". */
    const char *EeUiCvrReport_Title(const EeUiCvrReport *r);

    /** Windows' window width (680 a tabulation, 440 a value report, 1000 the ranked-choice
     * rounds; 600 high). */
    int EeUiCvrReport_WindowWidth(const EeUiCvrReport *r);

    uint32_t EeUiCvrReport_Rows(const EeUiCvrReport *r);
    int EeUiCvrReport_Columns(const EeUiCvrReport *r);

    /** Contest, Selection, Votes; the value's label and "Number of Ballot Records"; or
     * Contest, Candidate, Result, Round 1, Round 2, ... */
    const char *EeUiCvrReport_ColumnTitle(const EeUiCvrReport *r, int col);

    /** Windows' widths (a tabulation's or value report's first column takes the rest of the
     * window; the ranked-choice rounds scroll sideways). */
    int EeUiCvrReport_ColumnWidth(const EeUiCvrReport *r, int col);

    /** The widest text a column shows that the window's font must fit at its width ("Winner
     * (majority in round 99)" in the ranked-choice Result column), or NULL. */
    const char *EeUiCvrReport_ColumnFit(const EeUiCvrReport *r, int col);

    /** 1 for a count (at the right). */
    int EeUiCvrReport_ColumnNumeric(const EeUiCvrReport *r, int col);

    const char *EeUiCvrReport_Cell(const EeUiCvrReport *r,
                                   uint32_t row,
                                   int col,
                                   char *buf,
                                   size_t cap);

    /** A value report sorts by a heading click (again turns it around; the values as numbers
     * when all are); the tabulations keep the contests' order, as on Windows. */
    int EeUiCvrReport_Sortable(const EeUiCvrReport *r);
    void EeUiCvrReport_ClickHeading(EeUiCvrReport *r, int col);
    int EeUiCvrReport_SortColumn(const EeUiCvrReport *r, int *ascending);

    /** "N rows — right-click to copy" ("... to Copy or Include/Exclude" for a value report;
     * "N ranked-choice contests — instant runoff, single elimination — right-click to copy"). */
    const char *EeUiCvrReport_StatusText(const EeUiCvrReport *r);

    /** Copy: the rows given, every column, tab-separated, CR LF after each (malloc'd). */
    char *EeUiCvrReport_CopyText(const EeUiCvrReport *r, const uint32_t *rows, uint32_t n);

    /** Export Selected... / Export All...'s suggested name, Windows': "<first file's
     * name>-All_Contests.csv" for a tabulation, "-All_RCV_Rounds.csv" for the ranked-choice
     * rounds, "-All_Precincts.csv" (Batches, Ballot_Styles, Polling_Places, Device_Serials,
     * Voting_Types) for a value report; "Selected" for Export Selected.... */
    void EeUiCvrReport_ExportName(const EeUiCvrReport *r, int selection, char *out, size_t cap);

    /** Export Selected... (@p rows, shown positions) or Export All... (@p rows NULL) to
     * @p path_utf8 as Windows' App_ExportReportModel writes it: a UTF-8 byte order mark, the
     * headings, the rows in the order shown, @p delim between fields (quoted when needed),
     * "\r\n" lines. Returns the rows written, or -1 with Windows' message in @p err. */
    long EeUiCvrReport_Export(const EeUiCvrReport *r,
                              const char *path_utf8,
                              const uint32_t *rows,
                              uint32_t n,
                              char delim,
                              char *err,
                              size_t errcap);

    /** A value report's right-click item for @p row: Include "<value>" (Exclude with
     * @p exclude; a long value cut short, as on Windows). */
    void EeUiCvrReport_MenuText(const EeUiCvrReport *r,
                                uint32_t row,
                                int exclude,
                                char *out,
                                size_t cap);

    /** Include / Exclude: "<column> is <value>" for each of a value report's @p rows, added
     * to the CVR's filter, which is applied again (the CVR window shows the new rows). Returns
     * the rules added, or -1 when out of memory. */
    int EeUiCvr_ReportFilter(EeUiCvr *c,
                             const EeUiCvrReport *r,
                             const uint32_t *rows,
                             uint32_t n,
                             int exclude);

    /**
     * --selftest-cvr: load the files as one CVR without a window and print what the CVR window
     * would show (the title, status line, columns, rows, sorts, Copy, filters and saved
     * filters, reports, the exports and the export opened again); times on stderr. Returns
     * 0 on success.
     */
    int EeUiCvr_SelfTest(const char *const *paths_utf8, uint32_t n);

#ifdef __cplusplus
}
#endif
