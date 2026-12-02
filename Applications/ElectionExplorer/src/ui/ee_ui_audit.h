/**
 * @file ee_ui_audit.h
 * @brief Audit logs for the macOS and Linux windows (AppKit, GTK), over the engine's
 *        EeAuditElection (ee_audit.h), in plain C types only: Windows' Audit Log window (main.c,
 *        "Audit Log window (1.6)").
 *
 * The windows' code never includes the engine's headers (see ee_ui_voters.h). Text is UTF-8.
 *
 * A load reads ES&S Electionware audit log PDFs (the Election and Admin logs), Hart Verity audit
 * log PDFs (VerityCount, VerityCentral, VerityData, VerityBuild; a .zip holding one) and
 * Election Explorer's reloadable exports (.csv, .tsv), and groups their copies by county and
 * election date: each election opens a window of its own. Its Events view shows the logs'
 * events merged (each once, with the copies that hold it) or one copy as printed; its Ballot
 * Batches view (Hart: vDrive Reads) the batches loaded into the EMS in one session (Hart: task).
 * Rows, cells and sorting run on the UI thread, as on Windows; only loading blocks.
 */
#pragma once

#include <stddef.h>
#include <stdint.h>

#include "ee_ui_voters.h" /* (EeUiRule) */

#ifdef __cplusplus
extern "C"
{
#endif

    typedef struct EeUiAudit EeUiAudit;

    /** EeUiAudit_Load's outcome. */
    enum
    {
        EE_UI_AUDIT_OK = 0,
        EE_UI_AUDIT_ERROR,     /* a message in err */
        EE_UI_AUDIT_CANCELLED, /* (no message: Windows shows none) */
    };

    /** Progress, on the loading thread (percent over the files' pages): return 0 to cancel. */
    typedef int (*EeUiAuditProgressFn)(void *cx, unsigned pct);

    /**
     * Load audit logs from @p n files (UTF-8 paths), as Windows' File > Load Audit Logs... does:
     * the copies grouped into elections (by county and election date), ordered by election
     * date. Blocks; call it off the UI thread. On success @p *out is a malloc'd array of
     * @p *nout elections, each for a window of its own (free each with EeUiAudit_Free, then the
     * array with free()).
     */
    int EeUiAudit_Load(const char *const *paths_utf8,
                       uint32_t n,
                       EeUiAuditProgressFn fn,
                       void *user,
                       volatile int32_t *cancel,
                       EeUiAudit ***out,
                       uint32_t *nout,
                       char *err,
                       size_t errcap);

    void EeUiAudit_Free(EeUiAudit *a);

    /** Windows' title: "<county> — <election> (<MM/DD/YYYY>) — Audit Logs". */
    const char *EeUiAudit_WindowTitle(const EeUiAudit *a);

    /** The first copy's file (the window's file). */
    const char *EeUiAudit_Path(const EeUiAudit *a);

    /** Hart Verity logs: the batches are vDrive reads and the sessions tasks. */
    int EeUiAudit_IsHart(const EeUiAudit *a);

    /* ---------------------------------------------------------------------- */
    /* The View menu                                                          */
    /* ---------------------------------------------------------------------- */

    /** EeUiAudit_View */
    enum
    {
        EE_UI_AUDIT_EVENTS = 0,
        EE_UI_AUDIT_BATCHES = 1
    };

    int EeUiAudit_View(const EeUiAudit *a);

    /** View > Ballot Batches (Hart: vDrive Reads) is offered: the logs show a session. */
    int EeUiAudit_HasBatches(const EeUiAudit *a);

    /** "Ballot Batches", Hart "vDrive Reads". */
    const char *EeUiAudit_BatchesMenuText(const EeUiAudit *a);

    /** View > Events or Ballot Batches. Returns 1 when the view changed (its rows and columns
     * are new; the sort is kept while its column is shown, as on Windows). */
    int EeUiAudit_SetView(EeUiAudit *a, int view);

    /**
     * View > Log's items, Windows': 0 (All), then VerityCount, VerityCentral, VerityData,
     * VerityBuild for Hart logs, then Election and Admin (for ES&S logs, or Hart logs loaded with
     * them). Fills @p kinds (log kinds; 0 = All) and returns their number.
     */
    uint32_t EeUiAudit_LogItems(const EeUiAudit *a, int *kinds, uint32_t cap);

    /** "All", "Election", "Admin", "VerityCount", ... */
    const char *EeUiAudit_LogItemText(int kind);

    /** The log has copies (Windows grays the others). */
    int EeUiAudit_LogItemEnabled(const EeUiAudit *a, int kind);

    /** Checked: the merged Events view of that log (0: of every log). */
    int EeUiAudit_LogItemChecked(const EeUiAudit *a, int kind);

    /** View > Log > <kind>: the merged Events view of that log (0: of every log). */
    void EeUiAudit_ShowLog(EeUiAudit *a, int kind);

    /** View > Copy's copies: every copy of every log, in Windows' order (log by log, each in
     * print order), after its All Copies Merged. */
    uint32_t EeUiAudit_CopyItems(const EeUiAudit *a);

    /** A copy's item: "Election log, copy 2 of 5, printed 05/27/2026 09:15:00AM (file.pdf)". */
    void EeUiAudit_CopyItemText(const EeUiAudit *a, uint32_t i, char *out, size_t cap);

    /** Copy @p i is its log's first (Windows' separator before it). */
    int EeUiAudit_CopyItemNewLog(const EeUiAudit *a, uint32_t i);

    /** Checked: copy @p i shown as printed, or (-1) All Copies Merged. */
    int EeUiAudit_CopyItemChecked(const EeUiAudit *a, int i);

    /** View > Copy > copy @p i as printed, or (-1) All Copies Merged: the Events view. */
    void EeUiAudit_ShowCopy(EeUiAudit *a, int i);

    /** View > Reset View is offered: the rows are sorted by a heading. */
    int EeUiAudit_IsSorted(const EeUiAudit *a);

    /** View > Reset View: printed order (newest first; batches in load order). */
    void EeUiAudit_ResetView(EeUiAudit *a);

    /* ---------------------------------------------------------------------- */
    /* Rows, columns, the status line                                         */
    /* ---------------------------------------------------------------------- */

    uint32_t EeUiAudit_Rows(const EeUiAudit *a);

    uint32_t EeUiAudit_Columns(const EeUiAudit *a);

    /** The view's columns, Windows': Timestamp, Log (more than one log shown), Event, Module, User
     * Id, Description, Copies (merged); Hart: Log Date & Time, Log, Event, Device ID, User, Event
     * Data, Copies. Ballot Batches: Committed, Batch ID, Batch Name, Poll Place, Media, Vote
     * Type, Ballots, User Id, Status; vDrive Reads: Read, Read No., Polling Place, vDrive ID,
     * Vote Type, Ballots, User, Status. */
    const char *EeUiAudit_ColumnTitle(const EeUiAudit *a, uint32_t col);

    /** Windows' width, in pixels at 100%. */
    int EeUiAudit_ColumnWidth(const EeUiAudit *a, uint32_t col);

    /** The widest text a column shows that the window's font must fit at its width (a time
     * "12/31/2026 12:59:59PM", the longest log name loaded, "Results Tally & Reporting", ...),
     * or NULL: Windows' widths fit them in its font, a wider font needs more. */
    const char *EeUiAudit_ColumnFit(const EeUiAudit *a, uint32_t col);

    /** Right-aligned, as on Windows (Batch ID, Media, Ballots). */
    int EeUiAudit_ColumnRight(const EeUiAudit *a, uint32_t col);

    /** One cell's text of row @p row into @p buf; returns @p buf. */
    const char *EeUiAudit_Cell(const EeUiAudit *a,
                               uint32_t row,
                               uint32_t col,
                               char *buf,
                               size_t cap);

    /** EeUiAudit_RowStyle */
    enum
    {
        EE_UI_AUDIT_ROW_PLAIN = 0,
        EE_UI_AUDIT_ROW_LACKING = 1, /* an event the final copy of its log lacks: bold red */
        EE_UI_AUDIT_ROW_GREY = 2     /* a batch that no longer counts: grey */
    };

    int EeUiAudit_RowStyle(const EeUiAudit *a, uint32_t row);

    /**
     * A heading clicked, as on Windows: the same column again turns the order around; a new
     * one sorts A to Z, oldest first, Copies and Ballots most first. Ties keep printed order.
     */
    void EeUiAudit_ClickHeading(EeUiAudit *a, uint32_t col);

    /** The column the rows are sorted by (and *ascending), or -1 for printed order. */
    int EeUiAudit_SortColumn(const EeUiAudit *a, int *ascending);

    /**
     * The status line's first part, Windows': the logs' copies, the events shown, the EMS
     * ballots of the election session, and the events the final copies lack; a red flag first
     * when results were output before Election Day. Ballot Batches: the session and its totals.
     */
    const char *EeUiAudit_StatusText(EeUiAudit *a);

    /** Its second part, for the focused row (or none, @p row -1): "First in copy 2 of 3:
     * file.pdf, page 4" ("Page 4" for one copy as printed; "Commit first in copy ..." for a
     * batch, Hart "Read first in copy ..."). */
    const char *EeUiAudit_SelectionText(EeUiAudit *a, long row);

    /** Copy: the rows given, every column, tab-separated, CR LF after each row (malloc'd, or
     * NULL). */
    char *EeUiAudit_CopyText(const EeUiAudit *a, const uint32_t *rows, uint32_t n);

    /** A batch row's double-click or Go to Event: Windows' Aud_GotoBatchEvent. */
    int EeUiAudit_RowIsBatch(const EeUiAudit *a, uint32_t row);

    /**
     * Go to Event: the merged Events view (every log, when another was shown), the batch's commit
     * (Hart: its vDrive read). Returns its row to select and show, or -1 when the filter hides
     * it (*@p hidden 1: Windows' message "The filter hides this event. Filter → Reset Filter shows
     * every event.").
     */
    long EeUiAudit_GotoEvent(EeUiAudit *a, uint32_t row, int *hidden);

    /* ---------------------------------------------------------------------- */
    /* Filter (Windows' "Election Explorer Audit Log Filter": Aud_FilterCollect, */
    /* Aud_FilterRelations, Aud_FilterRelText, Aud_FilterValidate,            */
    /* Aud_FieldsPass)                                                        */
    /* ---------------------------------------------------------------------- */

    /** EeUiRule.column of an audit filter rule (Windows' AF_*). */
    enum
    {
        EE_UI_AUDF_TIMESTAMP = 0,
        EE_UI_AUDF_LOG,
        EE_UI_AUDF_EVENT,
        EE_UI_AUDF_MODULE,
        EE_UI_AUDF_USER,
        EE_UI_AUDF_DESC,
        EE_UI_AUDF_VOTETYPE, /* the Ballot Batches view's */
        EE_UI_AUDF_COUNT
    };

    /** "Timestamp", "Log", "Event", "Module", "User Id", "Description", "Vote Type" (also for
     * Hart logs, as on Windows). */
    const char *EeUiAudit_FilterColumnTitle(uint32_t col);

    /** A column's relations (1u << EE_UI_REL_*): Description contains / does not contain
     * (EXCLUDES), Timestamp on or after (MORE_THAN) / before (LESS_THAN), the others is / is
     * not. */
    unsigned EeUiAudit_FilterRelations(uint32_t col);

    /** Windows' words: "does not contain", "on or after", "before", else the Filter window's. */
    const char *EeUiAudit_RelationText(int relation);

    /** 1 when the value is typed (Timestamp, Description); a Timestamp's values are then only
     * suggestions. */
    int EeUiAudit_FilterTyped(uint32_t col);

    /**
     * The values to choose from (Windows' Aud_FilterCollect), @p *n of them (free with
     * EeUiAudit_FreeValues): Log, the logs loaded; Vote Type, Early voting, Election Day, Mail,
     * Provisional, Other; Event, Module, User Id, the logs' distinct values, sorted; Timestamp,
     * the days that have events, newest first ("MM/DD/YYYY"). NULL for Description (or none).
     */
    char **EeUiAudit_FilterValues(const EeUiAudit *a, uint32_t col, uint32_t *n);
    void EeUiAudit_FreeValues(char **values, uint32_t n);

    /** 1 when @p rule can be added; else 0 with Windows' message ("Choose a value to filter
     * on.", or for a time it cannot read "Enter a date as MM/DD/YYYY, ..."). */
    int EeUiAudit_RuleIsValid(const EeUiRule *rule, char *why, size_t whycap);

    /**
     * Filter by these rules (OK, Apply, Reset Filter; Windows' Aud_ApplyFilter): a matching
     * Exclude hides a row; Include rules on one column are alternatives, except Timestamp rules,
     * which all apply (a range); columns all apply. Text is compared without regard to case. A
     * batch is matched by its commit event and its vote type; a rule on Vote Type leaves the
     * Events view as it is. The sort is kept. Returns 0 when out of memory (every row is then
     * shown).
     */
    int EeUiAudit_SetRules(EeUiAudit *a, const EeUiRule *rules, uint32_t n);

    uint32_t EeUiAudit_RuleCount(const EeUiAudit *a);
    int EeUiAudit_GetRule(const EeUiAudit *a, uint32_t i, EeUiRule *out);

    /** 1 while a rule is on (the status line says "(filtered)", Ballot Batches "filtered: N
     * shown"). */
    int EeUiAudit_IsFiltered(const EeUiAudit *a);

    /** Export Filter's suggested name: "<first copy's file name> Filter.filter.csv". */
    void EeUiAudit_FilterFileName(const EeUiAudit *a, char *out, size_t cap);

    /** Save @p rules (Export Filter...: all listed, on or off), columns by title, as the other
     * windows' filters. */
    int EeUiAudit_SaveFilter(const char *path_utf8,
                             const EeUiRule *rules,
                             uint32_t n,
                             char delim,
                             char *err,
                             size_t errcap);

    /** Load Filter...: the rules for these columns (is / is not, contains / does not contain,
     * more than / less than, as on Windows; the rules it cannot use are listed). Returns 1 with
     * the rules (free() them), 0 with none (a message), -1 failed (a message). */
    int EeUiAudit_LoadFilter(const char *path_utf8,
                             EeUiRule **rules,
                             uint32_t *n,
                             char *msg,
                             size_t msgcap,
                             char *detail,
                             size_t detailcap);

    /**
     * --include / --exclude: "<column><op><value>" with op "=" (is), "!=" (is not), "~"
     * (contains), "!~" (does not contain), ">=" (on or after) or "<" (before), the column by its
     * title. Returns 1 with @p out filled (on, Include), else 0.
     */
    int EeUiAudit_ParseRule(const char *text, EeUiRule *out);

    /* ---------------------------------------------------------------------- */
    /* Reports (Windows' Reports menu: Copies Check..., Ballot Accounting...,  */
    /* L&A Testing Timeline..., Notable Events..., Users and Workstations..., */
    /* Select Session... / Select Task...; a window each, Windows'            */
    /* AudReportWindow)                                                       */
    /* ---------------------------------------------------------------------- */

    typedef struct EeUiAuditReport EeUiAuditReport;

    /** The reports (Windows' AUD_REP_*), in the Reports menu's order. */
    enum
    {
        EE_UI_AUDREP_COPIES = 0,
        EE_UI_AUDREP_ACCT,
        EE_UI_AUDREP_TIMELINE,
        EE_UI_AUDREP_NOTABLE,
        EE_UI_AUDREP_USERS,
        EE_UI_AUDREP_RECON, /* Ballot Reconciliation: made by EeUiAudit_CheckBallotCounts only */
        EE_UI_AUDREP_COUNT
    };

    /** Ballot Accounting's tabs (Windows' AT_*): Sessions, Poll Places, Vote Types, Media Clears,
     * Deleted Batches; Hart: Tasks, Polling Places, Vote Types, Central Transfers. */
    enum
    {
        EE_UI_AUDTAB_SESSIONS = 0,
        EE_UI_AUDTAB_PLACES,
        EE_UI_AUDTAB_VOTETYPES,
        EE_UI_AUDTAB_CLEARS,
        EE_UI_AUDTAB_DELETED
    };

    /** Notable Events' tabs (Windows' NT_*): the categories, and their events (all, or one
     * category's: EeUiAuditReport_ShowCategory). */
    enum
    {
        EE_UI_AUDTAB_CATEGORIES = 0,
        EE_UI_AUDTAB_EVENTS
    };

    /** A report row's look (EeUiAuditReport_RowStyle, bits): Windows' bold (the final copy, the
     * election session, a counting period), grey (a test session, a deletion of nothing loaded,
     * an Information category), red (a copy that lacks events inside its own time span, a
     * counting period without a test before or after it, a red flag), total (bold, kept last
     * when sorted). Red rows are bold too. */
    enum
    {
        EE_UI_AUDREP_BOLD = 1,
        EE_UI_AUDREP_GREY = 2,
        EE_UI_AUDREP_RED = 4,
        EE_UI_AUDREP_TOTAL = 8
    };

    /** "Copies Check…", "Ballot Accounting…", "Users and Workstations…", ... */
    const char *EeUiAudit_ReportMenuText(int kind);

    /** "Select Session…", Hart "Select Task…" (Windows: Ballot Accounting on its first tab;
     * grayed when the logs show no session: EeUiAudit_HasBatches). */
    const char *EeUiAudit_SelectSessionText(const EeUiAudit *a);

    /** The session the Ballot Batches view and the accounting tabs show (-1: none). */
    int EeUiAudit_Session(const EeUiAudit *a);

    /** Use This Session (Windows' Aud_SetSession): 1 when it changed. The window's rows are new
     * when it shows Ballot Batches; an open Ballot Accounting is to be refreshed. */
    int EeUiAudit_SetSession(EeUiAudit *a, int si);

    /** A report's Go to Event (EeUiAuditReport_RowEvent's @p key): as EeUiAudit_GotoEvent. */
    long EeUiAudit_GotoReportEvent(EeUiAudit *a, long key, int *hidden);

    /** Report @p kind of @p a, Ballot Accounting and Notable Events on tab @p tab; NULL when out
     * of memory (and for Ballot Reconciliation). It reads @p a, so free it before @p a. */
    EeUiAuditReport *EeUiAudit_Report(EeUiAudit *a, int kind, int tab);
    void EeUiAuditReport_Free(EeUiAuditReport *r);

    /** Made again from the audit window's state (another session): built order. 0 when out of
     * memory (the summary says so). */
    int EeUiAuditReport_Refresh(EeUiAuditReport *r);

    int EeUiAuditReport_Kind(const EeUiAuditReport *r);

    /** "Ballot Accounting - Sample County — November 3, 2026 General Election (11/03/2026)". */
    const char *EeUiAuditReport_Title(const EeUiAuditReport *r);

    /** Windows' window width (its height is 600). */
    int EeUiAuditReport_WindowWidth(const EeUiAuditReport *r);

    /** Ballot Accounting's and Notable Events' tabs (0 for the others), their names, the one
     * shown; SetTab returns 1 when the tab changed (the report is made again; Notable Events'
     * Events tab chosen by hand shows every category). */
    uint32_t EeUiAuditReport_Tabs(const EeUiAuditReport *r);
    const char *EeUiAuditReport_TabText(const EeUiAuditReport *r, uint32_t i);
    int EeUiAuditReport_Tab(const EeUiAuditReport *r);
    int EeUiAuditReport_SetTab(EeUiAuditReport *r, int tab);

    /** Notable Events: its Events tab with one category's events (EeUiAuditReport_RowCategory);
     * 1 when shown (the report is made again, the host's tabs to follow). */
    int EeUiAuditReport_ShowCategory(EeUiAuditReport *r, int category);

    /** The lines above the table ("\n" between). */
    const char *EeUiAuditReport_Summary(const EeUiAuditReport *r);

    uint32_t EeUiAuditReport_Columns(const EeUiAuditReport *r);
    const char *EeUiAuditReport_ColumnTitle(const EeUiAuditReport *r, uint32_t col);
    int EeUiAuditReport_ColumnWidth(const EeUiAuditReport *r, uint32_t col); /* Windows' */
    int EeUiAuditReport_ColumnRight(const EeUiAuditReport *r, uint32_t col);

    /** "12/31/2026 12:59:59PM" for a column of times, Ballot Reconciliation's longest measure and
     * "Lower bound not met", which the platform's font must fit; else NULL. */
    const char *EeUiAuditReport_ColumnFit(const EeUiAuditReport *r, uint32_t col);

    /** Rows in display order. */
    uint32_t EeUiAuditReport_Rows(const EeUiAuditReport *r);
    const char *EeUiAuditReport_Cell(const EeUiAuditReport *r, uint32_t row, uint32_t col);
    int EeUiAuditReport_RowStyle(const EeUiAuditReport *r, uint32_t row);

    /** A heading clicked, Windows': the same again turns the order around; a new one sorts text A
     * to Z and numbers largest first; totals stay last; ties keep built order. */
    void EeUiAuditReport_ClickHeading(EeUiAuditReport *r, uint32_t col);
    int EeUiAuditReport_SortColumn(const EeUiAuditReport *r, int *ascending);

    /** Copy: the rows given, tab-separated, CR LF after each (malloc'd, or NULL). */
    char *EeUiAuditReport_CopyText(const EeUiAuditReport *r, const uint32_t *rows, uint32_t n);

    /** A Sessions (Tasks) tab row's session, else -1: its double-click and Use This Session. */
    int EeUiAuditReport_RowSession(const EeUiAuditReport *r, uint32_t row);

    /** A Timeline row's first event, a Users row's first event, a notable event, a Deleted
     * Batches row's deletion, else -1: its double-click and Go to Event
     * (EeUiAudit_GotoReportEvent). */
    long EeUiAuditReport_RowEvent(const EeUiAuditReport *r, uint32_t row);

    /** A Notable Events Categories row's category, else -1: its double-click and Show Its Events
     * (EeUiAuditReport_ShowCategory). */
    int EeUiAuditReport_RowCategory(const EeUiAuditReport *r, uint32_t row);

    /** The right-click menu's item for row @p row ("Use This Session", "Use This Task", "Show Its
     * Events", "Go to Event") and whether it is on (the session shown is grayed); NULL: none. */
    const char *EeUiAuditReport_RowAction(const EeUiAuditReport *r, uint32_t row, int *enabled);

    /** Export Selected... / Export All...'s suggested name, Windows' (AudRep_Export): "<first
     * file's name>-<report>[-<tab>].csv", "Selected_" before the report for Export Selected...,
     * a space or "&" after the file's name as "_" ("...-Selected_Ballot_Accounting-Poll_Places"). */
    void EeUiAuditReport_ExportName(const EeUiAuditReport *r, int selection, char *out, size_t cap);

    /** Export Selected... (@p rows, shown positions) or Export All... (@p rows NULL): the tab
     * shown, in the order shown, as Windows' App_ExportReportModel writes it: a UTF-8 byte order
     * mark, the headings, @p delim ',' or '\t' between fields (quoted when needed), "\r\n" lines.
     * Returns the rows written, or -1 with Windows' message in @p err. */
    long EeUiAuditReport_Export(const EeUiAuditReport *r,
                                const char *path_utf8,
                                const uint32_t *rows,
                                uint32_t n,
                                char delim,
                                char *err,
                                size_t errcap);

    /* ---------------------------------------------------------------------- */
    /* Export (Windows' File > Export... and the right-click Export Selected...: */
    /* App_ExportAudit)                                                       */
    /* ---------------------------------------------------------------------- */

    /** Windows' "Export the events as:" layouts. */
    enum
    {
        EE_UI_AUDIT_EXPORT_VIEW = 0, /* "Displayed view: the rows and columns shown (filter, log,
                                      * copy, sort)" */
        EE_UI_AUDIT_EXPORT_RELOAD    /* "Reloadable: every column, in printed order (loads back as
                                      * audit logs)" */
    };

    /** The layout chosen last in this run (Displayed view at first), as Windows keeps it. */
    int EeUiAudit_ExportLayout(void);
    void EeUiAudit_SetExportLayout(int layout);

    /** 1 when File > Export... asks for the layout first ("Export Audit Log"): in the Events view.
     * The Ballot Batches view exports as shown, with the session, as on Windows. */
    int EeUiAudit_ExportAsks(const EeUiAudit *a);

    /**
     * The export's suggested name, Windows': "<first file's name>-Events.csv",
     * "-Events_Reloadable.csv" or "-Ballot_Batches.csv", with "Filtered_" before it while a rule
     * is on and "Selected_" for Export Selected... (always the displayed view).
     */
    void EeUiAudit_ExportName(const EeUiAudit *a, int layout, int selection, char *out, size_t cap);

    /**
     * Export to @p path_utf8 (a UTF-8 byte order mark first, @p delim ',' or '\t', "\r\n" lines,
     * as Windows writes it). The displayed view: the headings and the rows given (shown positions;
     * NULL: every row, in the order shown), and in the Ballot Batches view a last column with the
     * session shown ("Session", Hart "Task"). Reloadable (the Events view, @p rows NULL): every
     * event shown (the filter's, the log's or the one copy's), in printed order whatever the sort,
     * in the engine's reloadable file, which loads back with Open Audit Logs.... Returns the rows
     * (events) written, or -1 with Windows' message in @p err.
     */
    long EeUiAudit_Export(const EeUiAudit *a,
                          const char *path_utf8,
                          int layout,
                          const uint32_t *rows,
                          uint32_t n,
                          char delim,
                          char *err,
                          size_t errcap);

    /* ---------------------------------------------------------------------- */
    /* Options (Windows' Edit > Options..., "Audit Log Options")               */
    /* ---------------------------------------------------------------------- */

#define EE_UI_AUDIT_WORDS_CAP 512 /* bytes of the test words, UTF-8 (Windows: 127 characters) */

    /** Windows' Audit Log Options, kept between runs. */
    typedef struct EeUiAuditOptions
    {
        int zoom_percent; /* the lists' text size (shared with the other windows) */
        /* Hart Verity logs: a task is a test task when its name holds one of these words, comma
         * separated; "" for the built-in list */
        char test_words[EE_UI_AUDIT_WORDS_CAP];
    } EeUiAuditOptions;

    /** The options saved last (Windows' value names), or Windows' defaults (100%, the built-in
     * words). A load also counts with the saved words, as Windows does from its start. */
    void EeUiAuditOptions_Load(EeUiAuditOptions *out);

    /** Save the options, keeping the other saved settings, and count with the words from now on
     * (an open window counts again with EeUiAudit_Recount; the others when opened again, as on
     * Windows). Returns 0 when saving fails. */
    int EeUiAuditOptions_Save(const EeUiAuditOptions *in);

    /** Count with @p o's words from now on without saving them (the command line's options;
     * EeUiAuditOptions_Save does this too). */
    void EeUiAuditOptions_Use(const EeUiAuditOptions *o);

    /** The built-in test words ("LAT, L&A, Test, Training, Logic"). */
    const char *EeUiAudit_DefaultTestWords(void);

    /** The words box's text: the saved words, or the built-in list when none are saved. */
    const char *EeUiAuditOptions_WordsText(const EeUiAuditOptions *o);

    /** Take the words typed, at most 127 characters as Windows' box holds them; the built-in list
     * as it is stays "" (so a later version's list is used, as on Windows). */
    void EeUiAuditOptions_SetWords(EeUiAuditOptions *o, const char *typed);

    /**
     * The test words changed (Windows' Aud_Recount, for Hart logs only): the accounting, notable
     * events and timeline counted again, the election task shown, the view's rows made again (its
     * sort and filter kept). An open report shows them after EeUiAuditReport_Refresh. Returns 1
     * when it counted again, 0 for ES&S logs (whose sessions are not named).
     */
    int EeUiAudit_Recount(EeUiAudit *a);

    /* ---------------------------------------------------------------------- */
    /* Compare (Windows' Compare > Check Ballot Counts with <window> in the   */
    /* audit, CVR and results windows: App_RunBallotRecon and its Ballot      */
    /* Reconciliation report)                                                 */
    /* ---------------------------------------------------------------------- */

    typedef struct EeUiCvr EeUiCvr;         /* (ee_ui_cvr.h: a CVR window's records) */
    typedef struct EeUiResults EeUiResults; /* (ee_ui_results.h: a results window's) */

    /** A Compare menu's item for the window titled @p window_title (a CVR or results window in an
     * audit window's menu, an audit window in theirs): "Check Ballot Counts with <title>", the
     * title cut to 200 characters; NULL: the audit window's grayed "(open a CVR or results window
     * to check ballot counts)". */
    void EeUiAudit_CheckMenuLabel(const char *window_title, char *out, size_t cap);

    /**
     * Check Ballot Counts (Windows' App_RunBallotRecon): the EMS ballots of the session shown
     * (EeUiAudit_Session) against CVR window @p cvr's ballots (its first cards), or against results
     * window @p res's ballots cast and its vote types (each an exact row, or a lower bound from
     * its Vote-For-1 contests); one of the two, titled @p other_title. Each window's filter is
     * left out, as on Windows, and the summary says so. @p *report is the audit window's Ballot
     * Reconciliation: made when NULL, else given the new figures and title (Windows keeps one
     * per audit window). The report keeps its figures until the next check: another session
     * or EeUiAuditReport_Refresh does not change them. Returns 1; or 0 with Windows' message in
     * @p err ("The audit log window has no ballots to compare (no ballot batches or vDrive
     * reads).", "Out of memory.") and @p *report as it was.
     */
    int EeUiAudit_CheckBallotCounts(EeUiAudit *a,
                                    const EeUiCvr *cvr,
                                    const EeUiResults *res,
                                    const char *other_title,
                                    EeUiAuditReport **report,
                                    char *err,
                                    size_t errcap);

    /* ---------------------------------------------------------------------- */
    /* Checking                                                            */
    /* ---------------------------------------------------------------------- */

    /** --selftest-audit <files...>: load the files and print what the windows would show (the
     * titles, menus, status lines, columns, first rows, sorts, views, Go to Event, Copy). Returns
     * the process exit code. */
    int EeUiAudit_SelfTest(const char *const *paths_utf8, uint32_t n);

    /**
     * `--selftest-check-counts <audit files...> [results <file>]... [cvr <file>]...` (@p args,
     * the words after the option): load the audit logs (their first election), each results file
     * in a window of its own and the CVR files as one CVR window, then print the Compare menus'
     * items and each Check Ballot Counts' Ballot Reconciliation (its title, summary, columns, rows
     * and styles, sorts, Copy, the export), that it keeps its figures when another session is
     * chosen, the check against that session, and the other windows filtered. Returns the process
     * exit code.
     */
    int EeUiAudit_SelfTestCheck(const char *const *args, uint32_t n);

#ifdef __cplusplus
}
#endif
