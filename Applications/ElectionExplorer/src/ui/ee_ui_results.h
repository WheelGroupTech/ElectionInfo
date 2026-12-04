/**
 * @file ee_ui_results.h
 * @brief Election results for the macOS and Linux windows (AppKit, GTK), over the engine's
 *        EeResults (ee_results.h), in plain C types only: Windows' Election Results window
 *        (main.c, "Election Results window (1.5)").
 *
 * The windows' code never includes the engine's headers (see ee_ui_voters.h). Text is UTF-8.
 *
 * A result is one election: the files of one election load as one result, the richest file
 * shown and the others checked against it (EeResults_LoadFiles). Its *rows* are Windows'
 * list rows: a row per contest and choice (and the contest's Over Votes and Under Votes when
 * the files give them), or, in the By Precinct view, those rows for each precinct in the
 * contest's district; primaries list the party chosen in Options first. Its *columns* are
 * Windows' columns for the view: Contest, Vote For, Choice, Party, (Precinct), a column per
 * vote type when Options asks for them, Total Votes and Percent. Rows, columns, cells and
 * sorting all run on the UI thread, as on Windows; only loading blocks.
 */
#pragma once

#include "ee_ui_voters.h" /* EeUiProgressFn, EE_UI_ZOOM_* */

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C"
{
#endif

    typedef struct EeUiResults EeUiResults;

    /** EeUiResults_Load's outcome. */
    enum
    {
        EE_UI_RESULTS_OK = 0,
        EE_UI_RESULTS_ERROR,     /* a message in err */
        EE_UI_RESULTS_CANCELLED, /* (no message: Windows shows none) */
    };

    /**
     * Load election results from @p n files (UTF-8 paths), as Windows' File > Load Election
     * Results... does: Clarity ZIPs and their files, ES&S, Hart and Dominion results reports,
     * and Election Explorer's results export. Blocks; call it off the UI thread. @p fn gets
     * the percent over the files (rows 0). On success @p out receives one result per election
     * (free each with EeUiResults_Free, the array with free()) and @p nout their number.
     */
    int EeUiResults_Load(const char *const *paths_utf8,
                         uint32_t n,
                         EeUiProgressFn fn,
                         void *user,
                         volatile int32_t *cancel,
                         EeUiResults ***out,
                         uint32_t *nout,
                         char *err,
                         size_t errcap);

    void EeUiResults_Free(EeUiResults *r);

    /** "<election> — Election Results" (the first file's name when the files name none). */
    const char *EeUiResults_WindowTitle(const EeUiResults *r);

    /** The first file loaded (the window's file). */
    const char *EeUiResults_Path(const EeUiResults *r);

    /** 1 when a contest has precinct detail: View > By Precinct is offered. */
    int EeUiResults_HasPrecinctDetail(const EeUiResults *r);

    /** 1 when a file other than the shown one disagrees with it: the Load Summary opens. */
    int EeUiResults_HasDifferences(const EeUiResults *r);

    /**
     * Reports > Display Load Summary...: the files, the one shown, and every note and
     * difference found when the others were checked against it (Windows' text; lines end in
     * "\n"). Owned by @p r.
     */
    const char *EeUiResults_LoadSummary(EeUiResults *r);

    /** Values for EeUiResultsOptions.party_first (settings.h's EE_TAB_PARTY_*). */
    enum
    {
        EE_UI_PARTY_REP = 0,
        EE_UI_PARTY_DEM = 1
    };

    /** Windows' Election Results Options. */
    typedef struct EeUiResultsOptions
    {
        int zoom_percent;    /* the list's text size (shared with the other windows) */
        int show_vote_types; /* a column for each vote type */
        int party_first;     /* EE_UI_PARTY_*: in a primary, these contests come first
                              * (shared with the CVR tabulation) */
    } EeUiResultsOptions;

    /** The options saved last (Windows' value names), or Windows' defaults (100%, vote types
     * shown, Republican first). */
    void EeUiResultsOptions_Load(EeUiResultsOptions *out);

    /** Save the options, keeping the other saved settings. Returns 0 when it fails. */
    int EeUiResultsOptions_Save(const EeUiResultsOptions *in);

    /**
     * Build the rows and columns for a view: Totals or By Precinct (when there is precinct
     * detail), with or without the vote-type columns, primaries' @p party_first contests
     * first. A sort whose column is still shown is kept (Windows' Res_Rebuild). A new result
     * shows Totals, the vote types and Republicans first until this is called. Returns 0
     * when out of memory (no rows then).
     */
    int EeUiResults_SetView(EeUiResults *r, int by_precinct, int show_vote_types, int party_first);

    int EeUiResults_ByPrecinct(const EeUiResults *r);
    int EeUiResults_ShowVoteTypes(const EeUiResults *r);
    int EeUiResults_PartyFirst(const EeUiResults *r);

    uint32_t EeUiResults_Rows(const EeUiResults *r);
    int EeUiResults_Columns(const EeUiResults *r);

    /** A column's heading ("Contest", ..., a vote type's name, "Total Votes", "Percent"). */
    const char *EeUiResults_ColumnTitle(const EeUiResults *r, int col);

    /** Windows' width of a column, in pixels at 100%. */
    int EeUiResults_ColumnWidth(const EeUiResults *r, int col);

    /** 1 for a count or percent column: right-aligned (but never the first column), and a
     * first heading click sorts it largest first. */
    int EeUiResults_ColumnNumeric(const EeUiResults *r, int col);

    /** One cell's text (UTF-8) into @p buf; returns @p buf. */
    const char *EeUiResults_Cell(const EeUiResults *r,
                                 uint32_t row,
                                 int col,
                                 char *buf,
                                 size_t cap);

    /**
     * Sort by @p col (-1: the order the rows had when loaded, Windows' Reset View), ascending
     * or not. Text sorts ignoring case, whole numbers as numbers (precinct 99 before 100);
     * counts and percents as numbers, a blank below 0; ties keep the loaded order.
     */
    void EeUiResults_Sort(EeUiResults *r, int col, int ascending);

    /** A heading click, as on Windows: the sorted column again turns the order around; a new
     * column sorts text A to Z and counts largest first. */
    void EeUiResults_ClickHeading(EeUiResults *r, int col);

    /** The sorted column (-1 for none) and its direction. */
    int EeUiResults_SortColumn(const EeUiResults *r, int *ascending);

    /** The status line, as on Windows: the election and date, contests, precincts, rows (By
     * Precinct), the files' formats, "as of" the files' time, and the differences or notes. */
    const char *EeUiResults_StatusText(EeUiResults *r);

    /**
     * Edit > Copy: the @p n rows given (shown positions, in that order), every column,
     * tab-separated, a line each ("\n"; the window puts them on the clipboard). Heap UTF-8
     * (free()), or NULL when out of memory.
     */
    char *EeUiResults_CopyText(const EeUiResults *r, const uint32_t *rows, uint32_t n);

    /* ---------------------------------------------------------------------- */
    /* Filter (Windows' results Filter window: "is" / "is not" rules, each     */
    /* chosen from the column's values, then Include or Exclude)               */
    /* ---------------------------------------------------------------------- */

    /** The filter's columns (EeUiRule.column). Precinct and Vote Type rules choose what is
     * counted, so every total, percentage and Over/Under Votes figure is recomputed; Contest,
     * Choice and Party rules hide rows. */
    enum
    {
        EE_UI_RF_PRECINCT = 0,
        EE_UI_RF_CONTEST,
        EE_UI_RF_CHOICE,
        EE_UI_RF_PARTY,
        EE_UI_RF_VOTETYPE,
        EE_UI_RF_COUNT
    };

    /** A filter column's title, or NULL when it is not offered (Precinct without precinct
     * detail, Vote Type without vote types), as on Windows. */
    const char *EeUiResults_FilterTitle(const EeUiResults *r, uint32_t column);

    /**
     * The column's distinct values to choose from (Windows' Res_FilterCollect: sorted, whole
     * numbers as numbers; the vote types in file order; Choice also offers Over Votes and Under
     * Votes when a contest has them). UTF-8, malloc()'d; free with EeUiResults_FreeValues. NULL
     * (and 0) for a column not offered.
     */
    char **EeUiResults_FilterValues(const EeUiResults *r, uint32_t column, uint32_t *n);
    void EeUiResults_FreeValues(char **values, uint32_t n);

    /** 0 with Windows' "Choose a value to filter on." when the rule has no value. */
    int EeUiResults_RuleIsValid(const EeUiRule *rule, char *why, size_t whycap);

    /**
     * Filter by these rules (EE_UI_REL_IS or _IS_NOT; Windows' Res_ApplyFilter): rules on one
     * column are alternatives (any included value passes), rules on different columns all apply,
     * a matching Exclude always wins, rules turned off count for nothing. The totals and rows
     * are made again, keeping the view and the sort. Returns 0 when out of memory.
     */
    int EeUiResults_SetRules(EeUiResults *r, const EeUiRule *rules, uint32_t n);

    uint32_t EeUiResults_RuleCount(const EeUiResults *r);
    int EeUiResults_GetRule(const EeUiResults *r, uint32_t i, EeUiRule *out);

    /** 1 while a rule is on (the status line says "filtered"). */
    int EeUiResults_IsFiltered(const EeUiResults *r);

    /** Export Filter's suggested name: "<first file's name> Filter.filter.csv". */
    void EeUiResults_FilterFileName(const EeUiResults *r, char *out, size_t cap);

    /** Save @p rules (Export Filter...: all listed, on or off) to @p path_utf8, columns by
     * title. Returns 1, or 0 with Windows' message in @p err. */
    int EeUiResults_SaveFilter(const EeUiResults *r,
                               const char *path_utf8,
                               const EeUiRule *rules,
                               uint32_t n,
                               char delim,
                               char *err,
                               size_t errcap);

    /** Load Filter...: as EeUiVoters_LoadFilter, for these results' columns (a saved filter
     * from another results window loads; "is" / "is not" rules only). */
    int EeUiResults_LoadFilter(const EeUiResults *r,
                               const char *path_utf8,
                               EeUiRule **rules,
                               uint32_t *n,
                               char *msg,
                               size_t msgcap,
                               char *detail,
                               size_t detailcap);

    /* ---------------------------------------------------------------------- */
    /* Turnout report (Windows' Reports > Display Turnout Report...: a window  */
    /* of a row per precinct counted)                                          */
    /* ---------------------------------------------------------------------- */

    /*
     * Its columns: Precinct, Registered Voters, the ballots cast of each vote type counted
     * (when the files give them by vote type and Options shows the vote types), Ballots Cast
     * and Turnout. Its rows are the precincts the filter counts, in file order until a heading
     * is clicked. They are made again with the results' (EeUiResults_SetView, _SetRules), so
     * a window shows them again after a filter or Options change, as Windows' report does.
     */

    /** 1 when the results have precincts (Display Turnout Report... is offered). */
    int EeUiResults_HasTurnout(const EeUiResults *r);

    /** Open the report: the rows in file order. Returns 0 with Windows' "These results have
     * no precinct turnout." when there are no precincts. */
    int EeUiResults_OpenTurnout(EeUiResults *r, char *err, size_t errcap);

    /** "Turnout Report - <election>" (the first file's name when the files name none). */
    const char *EeUiResults_TurnoutTitle(const EeUiResults *r);

    /** Windows' window width at 100%: wide enough for every column (at least 600). */
    int EeUiResults_TurnoutWindowWidth(const EeUiResults *r);

    uint32_t EeUiResults_TurnoutRows(const EeUiResults *r);
    int EeUiResults_TurnoutColumns(const EeUiResults *r);
    const char *EeUiResults_TurnoutColumnTitle(const EeUiResults *r, int col);

    /** Windows' width of a column, in pixels at 100%. Every column but the first is a count
     * or a percent (right-aligned; a first heading click sorts it largest first). */
    int EeUiResults_TurnoutColumnWidth(const EeUiResults *r, int col);

    /** One cell: the precinct, a count (blank when the files do not give it) or the turnout
     * ("24.00%"). */
    const char *EeUiResults_TurnoutCell(const EeUiResults *r,
                                        uint32_t row,
                                        int col,
                                        char *buf,
                                        size_t cap);

    /** Sort by @p col (-1: file order); precincts as numbers when both are whole numbers. */
    void EeUiResults_TurnoutSort(EeUiResults *r, int col, int ascending);

    /** A heading click, as on Windows: again turns the order around; a new column sorts the
     * precincts A to Z and the counts largest first. */
    void EeUiResults_TurnoutClickHeading(EeUiResults *r, int col);

    int EeUiResults_TurnoutSortColumn(const EeUiResults *r, int *ascending);

    /** Windows' status line: the precincts shown ("(filtered)"), registered voters, ballots
     * cast and turnout (the files' totals when unfiltered), and the right-click hint. */
    const char *EeUiResults_TurnoutStatusText(EeUiResults *r);

    /** Copy: the rows given (shown positions), every column, tab-separated, a line each. Heap
     * UTF-8 (free()), or NULL. */
    char *EeUiResults_TurnoutCopyText(const EeUiResults *r, const uint32_t *rows, uint32_t n);

    /** The right-click menu's Include or Exclude item: Windows' "Include Precinct "<name>""
     * for one row selected, "Include the Selected Precincts" for more (no "&"). */
    void EeUiResults_TurnoutMenuText(const EeUiResults *r,
                                     uint32_t row,
                                     uint32_t nselected,
                                     int exclude,
                                     char *out,
                                     size_t cap);

    /** Include / Exclude: a rule "Precinct is <name>" for each row given, added to the
     * results' filter, which then applies (the results and this report are made again).
     * Returns the rules added, or -1 when out of memory. */
    int EeUiResults_TurnoutFilter(EeUiResults *r, const uint32_t *rows, uint32_t n, int exclude);

    /** Export Selected... / Export All...: the headings and the rows given (NULL: every row)
     * to @p path_utf8, a UTF-8 BOM first, @p delim between fields, "\r\n" lines, as Windows
     * writes it. Returns the rows written, or -1 with a message in @p err. */
    long EeUiResults_TurnoutExport(const EeUiResults *r,
                                   const char *path_utf8,
                                   const uint32_t *rows,
                                   uint32_t n,
                                   char delim,
                                   char *err,
                                   size_t errcap);

    /** The export's suggested name: "<first file's name>-Selected_Turnout.csv" or "-All_". */
    void EeUiResults_TurnoutExportName(const EeUiResults *r, int selection, char *out, size_t cap);

    /* ---------------------------------------------------------------------- */
    /* Export (Windows' File > Export Election Results...: Displayed view or   */
    /* All detail; right-click Export Selected...: the displayed view)        */
    /* ---------------------------------------------------------------------- */

    /** Windows' "Export the election results as:" layouts. */
    enum
    {
        EE_UI_RESULTS_EXPORT_VIEW = 0, /* "Displayed view: the rows and columns shown (filter,
                                        * view, sort)" */
        EE_UI_RESULTS_EXPORT_DETAIL    /* "All detail (reloadable): every precinct and vote type" */
    };

    /** The layout chosen last in this run (Displayed view at first), as Windows keeps it. */
    int EeUiResults_ExportLayout(void);
    void EeUiResults_SetExportLayout(int layout);

    /**
     * The export's suggested name, Windows': "<first file's name>-Results.csv" (with
     * "_By_Precinct" in that view; "Filtered_Results" while a rule is on, "Selected_Results"
     * for Export Selected...), or for All detail "-All_Detail.csv" ("Filtered_Detail").
     */
    void EeUiResults_ExportName(const EeUiResults *r,
                                int layout,
                                int selection,
                                char *out,
                                size_t cap);

    /**
     * Export to @p path_utf8 (a UTF-8 BOM first, @p delim between fields, "\r\n" lines, as
     * Windows writes it). The displayed view: the headings and the rows given (shown positions;
     * NULL: every row). All detail (@p rows NULL): the engine's reloadable file of every
     * precinct, vote type and turnout figure, limited while a rule is on to the counted
     * precincts and vote types and the contests with a row shown. Both load back with Open
     * Election Results.... Returns the rows (records) written, or -1 with Windows' message.
     */
    long EeUiResults_Export(const EeUiResults *r,
                            const char *path_utf8,
                            int layout,
                            const uint32_t *rows,
                            uint32_t n,
                            char delim,
                            char *err,
                            size_t errcap);

    /* ---------------------------------------------------------------------- */
    /* Compare (Windows' Compare > Compare with... in the results window:      */
    /* App_RunResultsCompare and its Compare window, ResCompareWindow)         */
    /* ---------------------------------------------------------------------- */

    typedef struct EeUiResultsCompare EeUiResultsCompare;
    typedef struct EeUiCvr EeUiCvr; /* (ee_ui_cvr.h: a CVR window's records) */

    /** A compared figure's status (EeResultsDiff.status): the row's color on Windows. */
    enum
    {
        EE_UI_RESCMP_MATCH = 0,    /* (no color) */
        EE_UI_RESCMP_DIFFERS,      /* red */
        EE_UI_RESCMP_ONLY_A,       /* yellow: only this window has it */
        EE_UI_RESCMP_ONLY_B,       /* yellow: only the other window has it */
        EE_UI_RESCMP_NOT_REPORTED, /* grey: one side does not report the figure */
    };

    /** The Compare window's columns: Contest, Choice, Precinct, Vote Type, the two windows,
     * Difference and Status. */
    enum
    {
        EE_UI_RESCMP_COLUMNS = 8
    };

    /**
     * The Compare menu's item for the window of @p other: "Compare with <its title>"
     * (Windows' Res_FillCompareMenu); with @p other NULL, the grayed item a results window
     * shows when no other results window, no CVR window and no audit log window is open.
     */
    void EeUiResults_CompareMenuLabel(const EeUiResults *other, char *out, size_t cap);

    /** The Compare menu's item for the CVR window of @p other, "Compare with <its title>"; with
     * @p other NULL, the grayed item a CVR window shows when no results window and no audit log
     * window is open ("(open a results window or an audit log window to compare)"). */
    void EeUiResults_CompareMenuLabelCvr(const EeUiCvr *other, char *out, size_t cap);

    /** Windows' question when the CVR window is filtered: "The Cast Vote Records window is
     * filtered (K of N ballot records). Compare the results with only the filtered ballots?"
     * (Yes: the filtered ballots, No: all ballots, Cancel); "" when it is not filtered. */
    void EeUiResults_CompareCvrQuestion(const EeUiCvr *cvr, char *out, size_t cap);

    /**
     * Compare results @p r with a CVR window's tabulation, as Windows' App_RunResultsCompare
     * does with a CVR side: its records, or the filter's with @p filtered (the question's Yes),
     * tabulated per precinct when it has a Precinct column (a precinct value counted for the
     * results' precinct it stands for: Hart's "315BS14" for 315), write-ins merged with
     * @p merge_writeins (the CVR window's option). With @p cvr_first the CVR window's Compare
     * menu ran it and the CVR is "this window" (the first column of figures). The note says
     * "results filter applied", "CVR write-ins not merged", "multi-card CVR: ballots are its
     * first cards". The export's name is the results' first file's. NULL with Windows'
     * message when out of memory.
     */
    EeUiResultsCompare *EeUiResults_CompareCvr(const EeUiResults *r,
                                               const EeUiCvr *cvr,
                                               int filtered,
                                               int merge_writeins,
                                               int cvr_first,
                                               char *err,
                                               size_t errcap);

    /**
     * Compare @p a (the window whose Compare menu ran it: "this window") with @p b, as Windows'
     * App_RunResultsCompare does (EeResults_Compare): contests and choices by name, each
     * choice's total, Over / Under Votes and Ballots Cast, and every precinct (and vote type)
     * when both have them, only the precincts that differ listed. Each window's filter applies
     * to its side. The compare keeps what it shows: either window may close. NULL with a
     * message when out of memory.
     */
    EeUiResultsCompare *EeUiResults_Compare(const EeUiResults *a,
                                            const EeUiResults *b,
                                            char *err,
                                            size_t errcap);

    void EeUiResultsCompare_Free(EeUiResultsCompare *c);

    /** "Compare: <A> (results) ↔ <B> (results)" ("<B> (CVR)", "(filtered CVR)"). */
    const char *EeUiResultsCompare_Title(const EeUiResultsCompare *c);

    /** A column's heading (the two windows' are "<title> (results)"), Windows' width at 100%,
     * and whether it is a count (at the right). */
    const char *EeUiResultsCompare_ColumnTitle(const EeUiResultsCompare *c, int col);
    int EeUiResultsCompare_ColumnWidth(int col);
    int EeUiResultsCompare_ColumnNumeric(int col);

    /** The rows shown: every figure, or the differences only (View > Show Differences Only). */
    uint32_t EeUiResultsCompare_Rows(const EeUiResultsCompare *c);

    /** Every figure compared (the Window menu's records: Windows' nd). */
    uint32_t EeUiResultsCompare_AllRows(const EeUiResultsCompare *c);
    const char *EeUiResultsCompare_Cell(const EeUiResultsCompare *c,
                                        uint32_t row,
                                        int col,
                                        char *buf,
                                        size_t cap);
    /** A shown row's EE_UI_RESCMP_* (its color). */
    int EeUiResultsCompare_RowStatus(const EeUiResultsCompare *c, uint32_t row);

    void EeUiResultsCompare_SetDiffOnly(EeUiResultsCompare *c, int diff_only);
    int EeUiResultsCompare_DiffOnly(const EeUiResultsCompare *c);

    /** Windows' status line: "Identical: N figures match", or the counts of each status, the
     * precinct / vote type rows that differ, and a note ("results filter applied"). */
    const char *EeUiResultsCompare_StatusText(const EeUiResultsCompare *c);

    /** Copy: the rows given (shown positions), every column, tabs between, "\r\n" lines, no
     * headings (Windows' ResCmp_CopySelected). malloc'd; NULL when there is nothing. */
    char *EeUiResultsCompare_CopyText(const EeUiResultsCompare *c,
                                      const uint32_t *rows,
                                      uint32_t n);

    /** File > Export Compare...'s suggested name: "<this window's first file>-Compare.csv"
     * ("-Compare_Differences.csv" while showing the differences only). */
    void EeUiResultsCompare_ExportName(const EeUiResultsCompare *c, char *out, size_t cap);

    /** Export Compare...: the headings and the rows shown, as Windows' App_ExportResCompare
     * writes them (a UTF-8 BOM, @p delim, "\r\n" lines). Returns the rows written, or -1 with
     * Windows' message. */
    long EeUiResultsCompare_Export(const EeUiResultsCompare *c,
                                   const char *path_utf8,
                                   char delim,
                                   char *err,
                                   size_t errcap);

    /**
     * The windows' `--selftest-results <files...>`: load the files, then print for each
     * election its title, status line, columns, cells, a sort, the By Precinct view, the view
     * without vote types, the other party first, Copy, the filter (its columns and values,
     * precinct, vote type and contest rules, a saved filter), the turnout report (its columns,
     * rows, sorts, Copy, an Exclude, the export), the exports (each layout written and loaded
     * back), Compare (with its All detail loaded back, with the last file alone, and filtered;
     * Show Differences Only, Copy, the export) and the load summary, as the Election Results
     * window would show them. Returns 0, or 1 when the load fails.
     */
    int EeUiResults_SelfTest(const char *const *paths_utf8, uint32_t n);

    /**
     * `--selftest-compare-cvr <results file> <CVR files...>`: load both, then print the
     * Compare menus' items and the compares a CVR window and a results window would show: from
     * the CVR window and from the results window, write-ins not merged, the CVR filtered (the
     * question, its filtered ballots and all ballots), the results filtered, Show Differences
     * Only and the export. Returns 0, or 1 when a load fails.
     */
    int EeUiResults_SelfTestCvr(const char *results_utf8, const char *const *cvr_utf8, uint32_t n);

#ifdef __cplusplus
}
#endif
