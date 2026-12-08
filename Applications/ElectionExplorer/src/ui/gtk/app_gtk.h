/**
 * @file app_gtk.h
 * @brief What the GTK windows share: the voter list and roster windows (app_main.c), the
 *        Election Results window (results_window.c), the CVR window (cvr_window.c) and the Audit
 *        Log window (audit_window.c).
 */
#pragma once

#include <gtk/gtk.h>

#include <stdint.h>

#include "ee_ui_help.h"    /* EE_UI_HELP_* */
#include "ee_ui_windows.h" /* EE_UI_WIN_* */
#include "ee_ui_voters.h"  /* EeUiRule */

/* A list model that makes a small row object only for the rows on screen (app_main.c): a
 * window's table shows rows 0 .. count - 1 of its bridge, in the bridge's order. */
#define EE_TYPE_ROW (ee_row_get_type())
G_DECLARE_FINAL_TYPE(EeRow, ee_row, EE, ROW, GObject)

struct _EeRow
{
    GObject parent_instance;
    guint index; /* display row */
};

#define EE_TYPE_ROWS (ee_rows_get_type())
G_DECLARE_FINAL_TYPE(EeRows, ee_rows, EE, ROWS, GObject)

struct _EeRows
{
    GObject parent_instance;
    guint count;
};

EeRows *ee_rows_new(guint count);

/* the tables' digits of one width, for the display (once) */
void add_table_css(GdkDisplay *display);

/* @p text's width in @p widget's font, with the tables' digits of one width */
int text_width(GtkWidget *widget, const char *text);

/* a column view's selected rows (below @p count), in order (g_free() it) */
uint32_t *view_selection(GtkColumnView *view, guint count, guint *n);

/* @p section appended to @p menu, then released */
void menu_section(GMenu *menu, GMenu *section);

/* An export's path: as on Windows, a name without .csv or .tsv is a CSV (g_free() it) */
char *export_named(const char *path);

/* the export's field separator, from its extension: tabs for .tsv, else commas */
char export_delim(const char *path);

/* the Save dialog's file types, as on Windows (g_object_unref() it) */
GListModel *export_filters(void);

/* The Window menu (window_menu.c, Windows' "Window list"). A listed window registers what it
 * holds: @p facts gives its kind (EE_UI_WIN_*; -1 while it is closing), its first file (UTF-8, or
 * "") and its records (-1: none), from @p data; the window joins @p app's list, which GTK keeps
 * most recently focused first. */
typedef int (*EeGtkWinFacts)(gpointer data, const char **path, int64_t *records);
void ee_gtk_win_register(GtkApplication *app, GtkWindow *w, EeGtkWinFacts facts, gpointer data);

/* the listed windows of @p app, most recently used first (at most @p max) */
uint32_t ee_gtk_win_collect(GtkApplication *app, EeUiWinInfo *out, uint32_t max);

/* the "Window" section of @p w's menu (@p menu, shown by @p button), filled each time it opens */
void ee_gtk_window_menu(GtkWindow *w, GtkMenuButton *button, GMenu *menu);

/* --print-window-menu: print @p self's Window menu (stdout) before a --snapshot */
extern gboolean ee_gtk_print_window_menus;
void ee_gtk_print_window_menu(GtkWindow *self);

/* Window > Windows... (Windows' EeWin_ShowDialog): the dialog over @p opener (closed with it),
 * or the open one brought forward */
GtkWindow *ee_gtk_show_window_list(GtkWindow *opener);

/* --window-list: the --snapshot is of the dialog, its rows printed (stdout); the open dialog, or
 * NULL */
extern gboolean ee_gtk_window_list_snapshot;
GtkWindow *ee_gtk_window_list_window(void);
void ee_gtk_print_window_list(void);

/* The Help menu (help_window.c, Windows' help_menu): the topics of @p kind (EE_UI_HELP_*) as
 * items of the action "win.help" with the topic's number (each window adds that action and the
 * section, then About) */
GMenu *ee_gtk_help_menu(int kind);

/* Help > <topic> (Windows' App_ShowHelpTopicOn): its window, modal over @p parent */
GtkWindow *ee_gtk_show_help(GtkWindow *parent, int kind, guint topic);

/* --help-window <kind> <topic> with --snapshot: that topic's window over @p parent, its PNG, then
 * quit */
void ee_gtk_help_snapshot(GtkApplication *app,
                          GtkWindow *parent,
                          int kind,
                          guint topic,
                          const char *png);

/* --snapshot: @p target's content as a PNG. 1 written, 0 not drawn yet (try again later),
 * -1 failed (said on stderr) */
int ee_gtk_window_png(GtkWindow *target, const char *png);

/* File > Open Voter List... and Open Voter Roster... from a window that is neither (a results
 * window): the file dialog over @p parent, then a window of its own, as on Windows */
void ee_gtk_choose_voter_list(GtkApplication *app, GtkWindow *parent);
void ee_gtk_choose_roster(GtkApplication *app, GtkWindow *parent);

/* About Election Explorer: Windows' About box over @p parent (help_window.c); --about with
 * --snapshot makes the PNG of it */
GtkWindow *ee_gtk_show_about(GtkWindow *parent);
void ee_gtk_about_snapshot(GtkApplication *app, GtkWindow *parent, const char *png);

/* The Filter window (app_main.c), for the window it filters, its host: Windows' Filter window
 * for a voter list or roster, and its rule window for results (is / is not, a value chosen from
 * the column's). "<column> <relation> <value> then Include/Exclude" rules, each on or off;
 * Reset, Add, Remove; Export Filter... and Load Filter...; OK, Cancel, Apply. */
typedef struct EeGtkFilterHost
{
    const char *title;  /* the window's title */
    const char *prompt; /* "Display entries matching these conditions:" */
    uint32_t ncols;
    /* a column's title, or NULL when the column is not offered */
    const char *(*column_title)(void *ctx, uint32_t column);
    /* the relations a column offers (1u << EE_UI_REL_*); NULL: all of them */
    unsigned (*relations)(void *ctx, uint32_t column);
    /* the values to choose from (g_strfreev() them), or NULL to type one; the callback itself
     * may be NULL (always typed) */
    char **(*values)(void *ctx, uint32_t column);
    /* Optional (NULL: none), for the Audit Log window, as on Windows: a relation's words for a
     * column ("on or after"), and a column whose value is typed, its values only suggestions
     * (a box to type in, with a button that lists them) */
    const char *(*relation_text)(void *ctx, uint32_t column, int relation);
    int (*typed)(void *ctx, uint32_t column);
    int (*rule_is_valid)(void *ctx, const EeUiRule *rule, char *why, size_t whycap);
    void (*apply)(void *ctx, const EeUiRule *rules, uint32_t n); /* OK, Apply */
    void (*file_name)(void *ctx, char *out, size_t cap);         /* Export Filter's name */
    int (*save)(void *ctx,
                const char *path,
                const EeUiRule *rules,
                uint32_t n,
                char delim,
                char *err,
                size_t errcap);
    int (*load)(void *ctx,
                const char *path,
                EeUiRule **rules,
                uint32_t *n,
                char *msg,
                size_t msgcap,
                char *detail,
                size_t detailcap);
    void (*closed)(void *ctx); /* the window has gone */
    void *ctx;
} EeGtkFilterHost;

typedef struct FilterDialog FilterDialog;

/* the Filter window, modal over @p owner, listing @p rules (the host's applied rules) */
FilterDialog *ee_gtk_filter_window(GtkWindow *owner,
                                   const EeGtkFilterHost *host,
                                   const EeUiRule *rules,
                                   guint n);
GtkWindow *ee_gtk_filter_window_widget(FilterDialog *d);

/* --load-filter / --export-filter: Load Filter... and Export Filter... without the dialogs */
void ee_gtk_filter_load(FilterDialog *d, const char *path);
void ee_gtk_filter_export(FilterDialog *d, const char *path);

/* --snapshot of an Election Results window (results_window.c) */
typedef struct EeGtkResultsSnapshot
{
    const char *png;           /* NULL: no snapshot */
    gboolean by_precinct;      /* --by-precinct: View > By Precinct */
    int sort;                  /* --sort <column>[:desc]: a heading click (twice for desc) */
    gboolean ascending;
    gboolean load_summary;     /* --load-summary: the PNG is of the Load Summary */
    gboolean options_window;   /* --options-window: the PNG is of the Options window */
    int zoom;                  /* --zoom <percent>: 0 for none */
    int vote_types;            /* --vote-types 0|1: -1 for none */
    int party_first;           /* --party-first rep|dem: -1 for none */
    gboolean filter_window;    /* --filter-window: the PNG is of the Filter window */
    GPtrArray *rules;          /* --include / --exclude: "+<column>=<value>" / "-..." (or NULL) */
    const char *load_filter;   /* --load-filter <file>: Load Filter... in the Filter window */
    const char *export_filter; /* --export-filter <file>: then Export Filter... */
    gboolean turnout;          /* --turnout: the PNG is of the Turnout Report (--sort clicks
                                * its heading instead) */
    const char *export_to;     /* --export <file>: Export Election Results..., the displayed
                                * view (with --turnout: the report's Export All...) */
    const char *export_detail; /* --export-detail <file>: Export Election Results..., All detail */
    gboolean export_window;    /* --export-window: the PNG is of the Export Election Results
                                * window */
    const char *compare_with;  /* --compare results <file>: Compare with that file's window; the
                                * PNG is of the Compare window (--export: Export Compare...) */
    gboolean compare_diff;     /* --compare-diff: then View > Show Differences Only */
    gboolean compare_cvr;      /* --compare cvr <file>: compare_with is Cast Vote Records,
                                * opened in a CVR window, then Compare with it */
} EeGtkResultsSnapshot;

/* File > Open Election Results... (results_window.c): the file dialog over @p parent, then
 * the files load behind a progress window and each election opens a window */
void ee_gtk_choose_results(GtkApplication *app, GtkWindow *parent);

/* Open these files (char *, kept by the caller) as election results, as the dialog would;
 * @p snap (or NULL) for --snapshot */
void ee_gtk_open_results(GtkApplication *app,
                         GtkWindow *parent,
                         GPtrArray *paths,
                         const EeGtkResultsSnapshot *snap);

/* --snapshot of a CVR window (cvr_window.c) */
typedef struct EeGtkCvrSnapshot
{
    const char *png;           /* NULL: no snapshot */
    int sort;                  /* --sort <column>[:desc]: a heading click (twice for desc) */
    gboolean ascending;
    GPtrArray *rules;          /* --include / --exclude: "+<column>=<value>" / "-..." (or NULL) */
    gboolean filter_window;    /* --filter-window: the PNG is of the Filter window */
    const char *load_filter;   /* --load-filter <file>: Load Filter... in the Filter window */
    const char *export_filter; /* --export-filter <file>: then Export Filter... */
    int report;                /* --cvr-report <name>: -1 none, EE_UI_CVRREP_* (a value report),
                                * 6 the tabulation, 7 filtered, 8 the ranked-choice rounds, 9
                                * filtered; the PNG is of its window, and --sort clicks its
                                * heading */
    gboolean options_window;   /* --options-window: the PNG is of the Options window */
    int merge_writeins;        /* --merge-writeins 0|1: as the Options window's OK, unsaved; -1 */
    int party_first;           /* --party-first rep|dem: the same; -1 for none */
    const char *export_to;     /* --export <file>: File > Export Cast Vote Records... (with
                                * --cvr-report: the report's Export All...; with --compare:
                                * Export Compare...), without the dialog, before the PNG */
    const char *compare_with;  /* --compare results <file>: that file in a results window, then
                                * Compare > Compare with it (the filter's ballots while a rule
                                * is on); the PNG is of the Compare window */
    gboolean compare_diff;     /* --compare-diff: then View > Show Differences Only */
} EeGtkCvrSnapshot;

/* File > Open Cast Vote Records... (cvr_window.c): the file dialog over @p parent, then the
 * files load behind a progress window and open in a window of their own */
void ee_gtk_choose_cvr(GtkApplication *app, GtkWindow *parent);

/* Compare between results and CVR windows (Windows' Res_FillCompareMenu and
 * App_RunResultsCompare): a CVR window's records, name in its Compare menus, Compare section and
 * write-in option (cvr_window.c); FALSE when @p w is not an open CVR window */
typedef struct EeGtkCvrInfo
{
    struct EeUiCvr *cvr;
    guint serial;
    GMenu *compare_menu;
    int merge_writeins;
} EeGtkCvrInfo;
gboolean ee_gtk_cvr_window_info(GtkWindow *w, EeGtkCvrInfo *out);

/* a results window's results and name in the Compare menus (results_window.c); FALSE when @p w
 * is not an open results window */
typedef struct EeGtkResultsInfo
{
    struct EeUiResults *res;
    guint serial;
} EeGtkResultsInfo;
gboolean ee_gtk_results_window_info(GtkWindow *w, EeGtkResultsInfo *out);

/* an audit window's logs, name in the Compare menus and Compare section (audit_window.c); FALSE
 * when @p w is not an open audit window */
typedef struct EeGtkAuditInfo
{
    struct EeUiAudit *aud;
    guint serial;
    GMenu *compare_menu;
} EeGtkAuditInfo;
gboolean ee_gtk_audit_window_info(GtkWindow *w, EeGtkAuditInfo *out);

/* every results, CVR and audit window's Compare menu made again: a window opened or closed
 * (results_window.c) */
void ee_gtk_refresh_compare_menus(GtkApplication *app);

/* Compare > Check Ballot Counts with <window> (Windows' App_RunBallotRecon), from either side:
 * the EMS ballots of the audit window numbered @p audit_serial against @p other (a CVR or results
 * window) in the audit window's Ballot Reconciliation; a message over @p from, the window whose
 * menu ran it (audit_window.c) */
void ee_gtk_check_ballot_counts(GtkApplication *app,
                                guint audit_serial,
                                GtkWindow *other,
                                GtkWindow *from);

/* --check-counts results <file> with --audit: the file loaded as election results (blocking) in
 * a results window of its own; the window, or NULL (results_window.c) */
GtkWindow *ee_gtk_open_results_now(GtkApplication *app, const char *path);

/* a CVR window's Compare > Compare with <results window>: Windows' question first while the CVR
 * is filtered, then the Compare window (results_window.c) */
void ee_gtk_compare_from_cvr(GtkApplication *app, GtkWindow *cvr_window, guint results_serial);

/* --compare results <file> with --cvr: that file in a results window of its own, then the CVR
 * window's Compare with it (the filter's ballots while a rule is on), Show Differences Only with
 * @p diff_only, Export Compare... to @p export_to (or NULL); the Compare window, or NULL
 * (results_window.c) */
GtkWindow *ee_gtk_compare_cvr_snapshot(GtkApplication *app,
                                       GtkWindow *cvr_window,
                                       const char *results_path,
                                       gboolean diff_only,
                                       const char *export_to);

/* --compare cvr <file> with --results: the file loaded as Cast Vote Records (blocking) in a CVR
 * window of its own; the window, or NULL (cvr_window.c) */
GtkWindow *ee_gtk_open_cvr_now(GtkApplication *app, const char *path);

/* Open these files (char *, kept by the caller) as Cast Vote Records, as the dialog would;
 * @p snap (or NULL) for --snapshot */
void ee_gtk_open_cvr(GtkApplication *app,
                     GtkWindow *parent,
                     GPtrArray *paths,
                     const EeGtkCvrSnapshot *snap);

/* --snapshot of an Audit Log window (audit_window.c): of the first election's window */
typedef struct EeGtkAuditSnapshot
{
    const char *png;  /* NULL: no snapshot */
    const char *log;  /* --audit-log <name>: View > Log > that log ("All", "Election", ...) */
    int copy;         /* --audit-copy <n>: View > Copy > the n-th copy listed (from 0); -1 */
    int view;         /* --audit-view events|batches: View > Events or Ballot Batches; -1 */
    int sort;         /* --sort <column>[:desc]: a heading click (twice for desc) */
    gboolean ascending;
    int select;       /* --select <row>: that row selected (the status line's second part); -1 */
    int goto_event;   /* --goto-event <row>: Go to Event from that batch row; -1 */
    GPtrArray *rules; /* --include / --exclude: "+<column><op><value>" / "-..." (or NULL), op
                       * "=", "!=", "~", "!~", ">=", "<" (EeUiAudit_ParseRule) */
    gboolean filter_window;    /* --filter-window: the PNG is of the Filter window */
    const char *load_filter;   /* --load-filter <file>: Load Filter... in the Filter window */
    const char *export_filter; /* --export-filter <file>: then Export Filter... */
    int report;                /* --audit-report copies|accounting|timeline|notable|users:
                                * EE_UI_AUDREP_*, the PNG is of its window and --sort clicks its
                                * heading; -1 */
    int report_tab;            /* --audit-tab <n>: Ballot Accounting's, Notable Events' tab; -1 */
    int report_row;            /* --report-row <row>: that report row double-clicked; -1 */
    int zoom;                  /* --zoom <percent>: as Options' OK sets it, unsaved; 0 none */
    const char *test_words;    /* --test-words <words>: Hart's test words, unsaved; NULL */
    gboolean options_window;   /* --options-window: the PNG is of the Options window */
    gboolean export_window;    /* --export-window: the PNG is of File > Export...'s layout */
    const char *export_to;     /* --export <file>: File > Export... in the displayed view (with
                                * --audit-report, the report's Export All...); NULL */
    const char *export_reload; /* --export-reloadable <file>: File > Export..., Reloadable */
    const char *check_with;    /* --check-counts results|cvr <file>: that file in a window of its
                                * own, then Compare > Check Ballot Counts with it; the PNG is of
                                * the Ballot Reconciliation and --export is its Export All... */
    gboolean check_cvr;        /* (the file is Cast Vote Records) */
} EeGtkAuditSnapshot;

/* File > Open Audit Logs... (audit_window.c): the file dialog over @p parent, then the files
 * load behind a progress window and each election opens a window of its own */
void ee_gtk_choose_audit(GtkApplication *app, GtkWindow *parent);

/* Open these files (char *, kept by the caller) as audit logs, as the dialog would; @p snap (or
 * NULL) for --snapshot */
void ee_gtk_open_audit(GtkApplication *app,
                       GtkWindow *parent,
                       GPtrArray *paths,
                       const EeGtkAuditSnapshot *snap);
