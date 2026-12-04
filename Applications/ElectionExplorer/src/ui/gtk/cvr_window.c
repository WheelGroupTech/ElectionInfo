/**
 * @file cvr_window.c
 * @brief The CVR window in GTK 4, as Windows' (main.c, "Cast Vote Record viewer window" and
 *        "CVR loading"): File > Open Cast Vote Records... loads one vendor's files (ES&S, Hart,
 *        Dominion) behind a progress window with the ballot records read and Cancel, and opens a
 *        window of its own: every column of the files, a heading click to sort (again to
 *        reverse), Copy (Ctrl+C, or the right-click menu), File > Close Cast Vote Records,
 *        File > Export Cast Vote Records... and the right-click Export Selected... (CSV or
 *        TSV),
 *        Filter... (Ctrl+L; the shared Filter window, Windows' CVR rules) and Reset Filter,
 *        Reports (Tabulate All / Filtered CVR Votes, Tabulate (Filtered) Ranked-Choice
 *        Contests, the Batch, Precinct, Ballot Style, Polling Place, Device Serial and Voting
 *        Type reports with Include / Exclude; each with Export Selected... / Export All...),
 *        Compare > Compare with <a results window> (results_window.c's Compare window, the
 *        filter's ballots or all of them), Edit > Options...
 *        (CVR Report Options), and Windows' status line. The loader's note (a scanned Hart PDF's OCR) follows in a message.
 *        The rows come from the engine through ee_ui_cvr.h (plain C).
 */

#include "app_gtk.h"
#include "ee_ui_cvr.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct CvrReportWin CvrReportWin;
typedef struct CvrOptionsWin CvrOptionsWin;

typedef struct CvrWindow
{
    GtkApplication *app;
    GtkWindow *window;
    EeUiCvr *cvr;
    EeRows *rows;
    GtkColumnView *view;
    GtkLabel *status;
    GtkWidget *menu;      /* the right-click menu while it is open */
    FilterDialog *filter; /* the Filter window while it is open */
    CvrReportWin *tab;    /* the tabulation window while it is open */
    CvrReportWin *rcv;    /* the ranked-choice rounds' window while it is open */
    CvrReportWin *values[EE_UI_CVRREP_COUNT]; /* the value reports' windows */
    CvrOptionsWin *options;                   /* the Options window while it is open */
    guint serial;                             /* the Compare menus' name for the window */
    GMenu *compare_menu;                      /* the menu's Compare section: the results windows */
    GtkWindow *snap_compare;                  /* --compare results: its Compare window (weak) */
    gboolean opts_set;     /* --merge-writeins / --party-first: opts, not the saved ones */
    EeUiCvrOptions opts;
    gboolean rebuilding;   /* the arrow being set: ignore the sorter */
    gboolean closed;       /* the window is gone (the struct stays while refs remain) */
    int refs;
    EeGtkCvrSnapshot snap; /* --snapshot (snap.png NULL: none) */
    char *snap_png;
    int snap_tries;
} CvrWindow;

static void cvr_unref(CvrWindow *cw)
{
    if (--cw->refs == 0)
    {
        EeUiCvr_Free(cw->cvr);
        g_clear_object(&cw->rows);
        g_clear_object(&cw->compare_menu);
        g_free(cw->snap_png);
        g_free(cw);
    }
}

static void alert(GtkWindow *over, const char *message, const char *detail)
{
    GtkAlertDialog *d = gtk_alert_dialog_new("%s", message);
    if (detail != NULL)
    {
        gtk_alert_dialog_set_detail(d, detail);
    }
    gtk_alert_dialog_show(d, over);
    g_object_unref(d);
}

/* -------------------------------------------------------------------------- */
/* The table                                                                  */
/* -------------------------------------------------------------------------- */

/* the column sorters only carry the heading's arrow: the bridge sorts the rows */
static int no_compare(gconstpointer a, gconstpointer b, gpointer user)
{
    (void)a;
    (void)b;
    (void)user;
    return 0;
}

/* the heading's arrow where the bridge has sorted (none for the files' order) */
static void show_sort_arrow(CvrWindow *cw)
{
    int asc = 1, col = EeUiCvr_SortColumn(cw->cvr, &asc);
    GtkColumnViewColumn *c =
        col >= 0 ? g_list_model_get_item(gtk_column_view_get_columns(cw->view), (guint)col) : NULL;
    cw->rebuilding = TRUE;
    gtk_column_view_sort_by_column(cw->view, NULL, GTK_SORT_ASCENDING);
    if (c != NULL)
    {
        gtk_column_view_sort_by_column(cw->view, c, asc ? GTK_SORT_ASCENDING : GTK_SORT_DESCENDING);
        g_object_unref(c);
    }
    cw->rebuilding = FALSE;
}

/* the rows again in the bridge's (new) order, or the filter's (new) rows, and the status line */
static void rows_changed(CvrWindow *cw)
{
    guint before = cw->rows->count, after = EeUiCvr_Rows(cw->cvr);
    gtk_selection_model_unselect_all(gtk_column_view_get_model(cw->view));
    cw->rows->count = after;
    g_list_model_items_changed(G_LIST_MODEL(cw->rows), 0, before, after);
    gtk_label_set_text(cw->status, EeUiCvr_StatusText(cw->cvr));
    g_simple_action_set_enabled(
        G_SIMPLE_ACTION(g_action_map_lookup_action(G_ACTION_MAP(cw->window), "tabulate-filtered")),
        EeUiCvr_IsFiltered(cw->cvr)); /* (as on Windows: while a filter narrows the view) */
    g_simple_action_set_enabled(
        G_SIMPLE_ACTION(
            g_action_map_lookup_action(G_ACTION_MAP(cw->window), "tabulate-rcv-filtered")),
        EeUiCvr_RcvContests(cw->cvr) > 0 && EeUiCvr_IsFiltered(cw->cvr));
}

/* a heading clicked: Windows' order (the same column again turns it around; a new one sorts
 * A to Z), sorted on the UI thread, one arrow only */
static void on_sorter_changed(GtkSorter *sorter, GtkSorterChange change, gpointer user)
{
    CvrWindow *cw = (CvrWindow *)user;
    GtkColumnViewColumn *col;
    (void)change;
    if (cw->rebuilding || cw->closed)
    {
        return;
    }
    col = gtk_column_view_sorter_get_primary_sort_column(GTK_COLUMN_VIEW_SORTER(sorter));
    if (col == NULL)
    {
        return;
    }
    EeUiCvr_ClickHeading(cw->cvr, GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(col), "column")));
    show_sort_arrow(cw);
    rows_changed(cw);
}

static void copy_selection(CvrWindow *cw)
{
    guint n = 0;
    uint32_t *rows = view_selection(cw->view, cw->rows->count, &n);
    char *text = n > 0 ? EeUiCvr_CopyText(cw->cvr, rows, n) : NULL;
    if (text != NULL)
    {
        gdk_clipboard_set_text(gtk_widget_get_clipboard(GTK_WIDGET(cw->window)), text);
        free(text);
    }
    g_free(rows);
}

/* -------------------------------------------------------------------------- */
/* Export (Windows' File > Export Cast Vote Records... and the right-click    */
/* Export Selected...: the rows shown, in the order shown, as CSV or TSV)     */
/* -------------------------------------------------------------------------- */

static void cvr_export_to(CvrWindow *cw, const char *path, const uint32_t *rows, guint n)
{
    char err[256];
    gint64 started = g_get_monotonic_time();
    long wrote = EeUiCvr_Export(cw->cvr, path, rows, n, export_delim(path), err, sizeof(err));
    if (wrote < 0)
    {
        fprintf(stderr, "cvr export: %s\n", err);
        alert(cw->window, err, NULL);
        return;
    }
    fprintf(stderr,
            "exported %ld records in %.2f s\n",
            wrote,
            (g_get_monotonic_time() - started) / 1e6);
}

typedef struct CvrExport
{
    CvrWindow *cw;
    uint32_t *rows; /* Export Selected...'s (display rows), or NULL */
    guint n;
} CvrExport;

static void on_cvr_export_chosen(GObject *source, GAsyncResult *result, gpointer user)
{
    CvrExport *e = (CvrExport *)user;
    GFile *file = gtk_file_dialog_save_finish(GTK_FILE_DIALOG(source), result, NULL);
    if (file != NULL)
    {
        char *path = g_file_get_path(file);
        if (path != NULL && !e->cw->closed)
        {
            char *named = export_named(path);
            cvr_export_to(e->cw, named, e->rows, e->n);
            g_free(named);
        }
        g_free(path);
        g_object_unref(file);
    }
    cvr_unref(e->cw);
    g_free(e->rows);
    g_free(e);
}

/* where to save it (UTF-8 CSV or TSV, Windows' suggested name), then the file; nothing when
 * no row is shown or selected, as on Windows */
static void cvr_export(CvrWindow *cw, gboolean selection)
{
    CvrExport *e;
    GtkFileDialog *d;
    GListModel *filters;
    char name[512];
    if (EeUiCvr_Rows(cw->cvr) == 0 || EeUiCvr_Columns(cw->cvr) == 0)
    {
        return;
    }
    e = g_new0(CvrExport, 1);
    if (selection)
    {
        e->rows = view_selection(cw->view, cw->rows->count, &e->n);
        if (e->n == 0)
        {
            g_free(e->rows);
            g_free(e);
            return;
        }
    }
    e->cw = cw;
    cw->refs++;
    d = gtk_file_dialog_new();
    filters = export_filters();
    EeUiCvr_ExportName(cw->cvr, selection, name, sizeof(name));
    gtk_file_dialog_set_title(d, "Export");
    gtk_file_dialog_set_filters(d, filters);
    gtk_file_dialog_set_initial_name(d, name);
    gtk_file_dialog_save(d, cw->window, NULL, on_cvr_export_chosen, e);
    g_object_unref(filters);
    g_object_unref(d);
}

static gboolean drop_menu(gpointer user)
{
    CvrWindow *cw = (CvrWindow *)user;
    if (!cw->closed && cw->menu != NULL && !gtk_widget_get_visible(cw->menu))
    {
        gtk_widget_unparent(cw->menu);
        cw->menu = NULL;
    }
    cvr_unref(cw);
    return G_SOURCE_REMOVE;
}

static void on_menu_closed(GtkPopover *popover, gpointer user)
{
    CvrWindow *cw = (CvrWindow *)user;
    (void)popover;
    cw->refs++;
    g_idle_add(drop_menu, cw); /* (later: the menu's action runs after "closed") */
}

/* the right-click menu, as on Windows: Copy, Export Selected... (the row clicked selected
 * first) */
static void on_right_click(GtkGestureClick *g, int n_press, double x, double y, gpointer user)
{
    CvrWindow *cw = (CvrWindow *)user;
    GtkWidget *label = gtk_event_controller_get_widget(GTK_EVENT_CONTROLLER(g));
    GtkSelectionModel *model = gtk_column_view_get_model(cw->view);
    guint row = GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(label), "row"));
    GMenu *menu, *section;
    graphene_point_t at;
    (void)n_press;
    if (cw->closed || row >= cw->rows->count)
    {
        return;
    }
    if (!gtk_selection_model_is_selected(model, row))
    {
        gtk_selection_model_select_item(model, row, TRUE);
    }
    menu = g_menu_new();
    section = g_menu_new();
    g_menu_append(section, "Copy", "win.copy");
    menu_section(menu, section);
    section = g_menu_new();
    g_menu_append(section, "Export Selected\xE2\x80\xA6", "win.export-selected");
    menu_section(menu, section);
    if (cw->menu != NULL)
    {
        gtk_widget_unparent(cw->menu);
    }
    cw->menu = gtk_popover_menu_new_from_model(G_MENU_MODEL(menu));
    gtk_widget_set_parent(cw->menu, GTK_WIDGET(cw->view));
    gtk_popover_set_has_arrow(GTK_POPOVER(cw->menu), FALSE);
    gtk_widget_set_halign(cw->menu, GTK_ALIGN_START);
    g_signal_connect(cw->menu, "closed", G_CALLBACK(on_menu_closed), cw);
    g_object_unref(menu);
    if (gtk_widget_compute_point(label,
                                 GTK_WIDGET(cw->view),
                                 &GRAPHENE_POINT_INIT((float)x, (float)y),
                                 &at))
    {
        GdkRectangle r = {(int)at.x, (int)at.y, 1, 1};
        gtk_popover_set_pointing_to(GTK_POPOVER(cw->menu), &r);
    }
    gtk_popover_popup(GTK_POPOVER(cw->menu));
    gtk_gesture_set_state(GTK_GESTURE(g), GTK_EVENT_SEQUENCE_CLAIMED);
}

static void cell_setup(GtkSignalListItemFactory *f, GtkListItem *item, gpointer user)
{
    CvrWindow *cw = (CvrWindow *)user;
    GtkWidget *label = gtk_label_new(NULL);
    GtkGesture *click = gtk_gesture_click_new();
    (void)f;
    gtk_label_set_xalign(GTK_LABEL(label), 0.0f);
    gtk_label_set_ellipsize(GTK_LABEL(label), PANGO_ELLIPSIZE_END);
    gtk_label_set_single_line_mode(GTK_LABEL(label), TRUE);
    gtk_gesture_single_set_button(GTK_GESTURE_SINGLE(click), GDK_BUTTON_SECONDARY);
    g_signal_connect(click, "pressed", G_CALLBACK(on_right_click), cw);
    gtk_widget_add_controller(label, GTK_EVENT_CONTROLLER(click));
    gtk_list_item_set_child(item, label);
}

static void cell_bind(GtkSignalListItemFactory *f, GtkListItem *item, gpointer user)
{
    CvrWindow *cw = (CvrWindow *)user;
    EeRow *row = EE_ROW(gtk_list_item_get_item(item));
    GtkWidget *label = gtk_list_item_get_child(item);
    guint c = GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(f), "column"));
    char cell[1024];
    g_object_set_data(G_OBJECT(label), "row", GUINT_TO_POINTER(row->index));
    gtk_label_set_text(GTK_LABEL(label), EeUiCvr_Cell(cw->cvr, row->index, c, cell, sizeof(cell)));
}

/* every column of the files at Windows' widths (a key column wider when its heading needs it;
 * a contest's long heading is cut short, as on Windows), and the row model */
static void build_columns(CvrWindow *cw)
{
    GtkSelectionModel *sel;
    uint32_t c, nc = EeUiCvr_Columns(cw->cvr);
    for (c = 0; c < nc; c++)
    {
        const char *title = EeUiCvr_ColumnTitle(cw->cvr, c);
        GtkListItemFactory *f = gtk_signal_list_item_factory_new();
        GtkColumnViewColumn *col;
        GtkSorter *sorter;
        int width = EeUiCvr_ColumnWidth(cw->cvr, c);
        if (c < EeUiCvr_KeyColumns(cw->cvr))
        {
            /* (the heading in bold, and the arrow) */
            int need = text_width(GTK_WIDGET(cw->window), title) * 11 / 10 + 40;
            width = need > width ? need : width;
        }
        g_object_set_data(G_OBJECT(f), "column", GUINT_TO_POINTER((guint)c));
        g_signal_connect(f, "setup", G_CALLBACK(cell_setup), cw);
        g_signal_connect(f, "bind", G_CALLBACK(cell_bind), cw);
        col = gtk_column_view_column_new(title, f);
        g_object_set_data(G_OBJECT(col), "column", GUINT_TO_POINTER((guint)c));
        gtk_column_view_column_set_resizable(col, TRUE);
        gtk_column_view_column_set_fixed_width(col, width);
        sorter = GTK_SORTER(gtk_custom_sorter_new(no_compare, NULL, NULL));
        gtk_column_view_column_set_sorter(col, sorter);
        g_object_unref(sorter);
        gtk_column_view_append_column(cw->view, col);
        g_object_unref(col);
    }
    cw->rows = ee_rows_new(EeUiCvr_Rows(cw->cvr));
    sel = GTK_SELECTION_MODEL(gtk_multi_selection_new(G_LIST_MODEL(g_object_ref(cw->rows))));
    gtk_column_view_set_model(cw->view, sel);
    g_object_unref(sel);
    gtk_label_set_text(cw->status, EeUiCvr_StatusText(cw->cvr));
}

/* -------------------------------------------------------------------------- */
/* Commands                                                                   */
/* -------------------------------------------------------------------------- */

static void action_open(GSimpleAction *action, GVariant *param, gpointer user)
{
    CvrWindow *cw = (CvrWindow *)user;
    (void)action;
    (void)param;
    ee_gtk_choose_voter_list(cw->app, cw->window);
}

static void action_open_cvr(GSimpleAction *action, GVariant *param, gpointer user)
{
    CvrWindow *cw = (CvrWindow *)user;
    (void)action;
    (void)param;
    ee_gtk_choose_cvr(cw->app, cw->window);
}

static void action_open_roster(GSimpleAction *action, GVariant *param, gpointer user)
{
    CvrWindow *cw = (CvrWindow *)user;
    (void)action;
    (void)param;
    ee_gtk_choose_roster(cw->app, cw->window);
}

static void action_open_results(GSimpleAction *action, GVariant *param, gpointer user)
{
    CvrWindow *cw = (CvrWindow *)user;
    (void)action;
    (void)param;
    ee_gtk_choose_results(cw->app, cw->window);
}

/* File > Open Audit Logs...: a window of its own for each election, as on Windows */
static void action_open_audit(GSimpleAction *action, GVariant *param, gpointer user)
{
    CvrWindow *cw = (CvrWindow *)user;
    (void)action;
    (void)param;
    ee_gtk_choose_audit(cw->app, cw->window);
}

static void action_close(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    gtk_window_close(((CvrWindow *)user)->window);
}

static void action_quit(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    g_application_quit(G_APPLICATION(((CvrWindow *)user)->app));
}

/* File > Export Cast Vote Records... and the right-click Export Selected... */
static void action_export(GSimpleAction *action, GVariant *param, gpointer user)
{
    CvrWindow *cw = (CvrWindow *)user;
    (void)param;
    if (!cw->closed)
    {
        cvr_export(cw, strcmp(g_action_get_name(G_ACTION(action)), "export-selected") == 0);
    }
}

static void action_copy(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    copy_selection((CvrWindow *)user);
}

static void action_about(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    ee_gtk_show_about(((CvrWindow *)user)->window);
}

/* Help > <topic> (Windows' App_ShowHelpTopicOn) */
static void action_help(GSimpleAction *action, GVariant *param, gpointer user)
{
    CvrWindow *w = (CvrWindow *)user;
    (void)action;
    ee_gtk_show_help(w->window, EE_UI_HELP_CVR, g_variant_get_uint32(param));
}

/* -------------------------------------------------------------------------- */
/* Filter (Windows' CVR Filter window, the shared one of app_main.c)          */
/* -------------------------------------------------------------------------- */

/* the rules applied (OK, Apply, Reset Filter): the rows shown, in the sort order */
static void set_rules(CvrWindow *cw, const EeUiRule *rules, uint32_t n)
{
    if (!EeUiCvr_SetRules(cw->cvr, rules, n))
    {
        alert(cw->window, "Out of memory.", NULL);
    }
    rows_changed(cw);
}

static const char *filter_title(void *ctx, uint32_t column)
{
    return EeUiCvr_ColumnTitle(((CvrWindow *)ctx)->cvr, column);
}

static unsigned filter_relations(void *ctx, uint32_t column)
{
    (void)ctx;
    (void)column;
    return (1u << EE_UI_REL_IS) | (1u << EE_UI_REL_IS_NOT); /* (Windows' CVR filter) */
}

/* the column's values to choose from, or NULL to type one (a column of whole numbers) */
static char **filter_values(void *ctx, uint32_t column)
{
    uint32_t n = 0, i;
    char **vals = EeUiCvr_FilterValues(((CvrWindow *)ctx)->cvr, column, &n);
    char **out;
    if (vals == NULL)
    {
        return NULL;
    }
    out = g_new0(char *, n + 1);
    for (i = 0; i < n; i++)
    {
        out[i] = g_strdup(vals[i]);
    }
    EeUiCvr_FreeValues(vals, n);
    return out;
}

static int filter_rule_is_valid(void *ctx, const EeUiRule *rule, char *why, size_t whycap)
{
    (void)ctx;
    return EeUiCvr_RuleIsValid(rule, why, whycap);
}

static void filter_apply(void *ctx, const EeUiRule *rules, uint32_t n)
{
    CvrWindow *cw = (CvrWindow *)ctx;
    if (!cw->closed)
    {
        set_rules(cw, rules, n);
    }
}

static void filter_file_name(void *ctx, char *out, size_t cap)
{
    EeUiCvr_FilterFileName(((CvrWindow *)ctx)->cvr, out, cap);
}

static int filter_save(void *ctx,
                       const char *path,
                       const EeUiRule *rules,
                       uint32_t n,
                       char delim,
                       char *err,
                       size_t errcap)
{
    return EeUiCvr_SaveFilter(((CvrWindow *)ctx)->cvr, path, rules, n, delim, err, errcap);
}

static int filter_load(void *ctx,
                       const char *path,
                       EeUiRule **rules,
                       uint32_t *n,
                       char *msg,
                       size_t msgcap,
                       char *detail,
                       size_t detailcap)
{
    return EeUiCvr_LoadFilter(((CvrWindow *)ctx)->cvr,
                              path,
                              rules,
                              n,
                              msg,
                              msgcap,
                              detail,
                              detailcap);
}

static void filter_closed(void *ctx)
{
    CvrWindow *cw = (CvrWindow *)ctx;
    cw->filter = NULL;
    cvr_unref(cw);
}

/* Filter > Filter... (Ctrl+L): Windows' "Election Explorer CVR Filter" */
static void show_filter(CvrWindow *cw)
{
    EeGtkFilterHost host;
    EeUiRule *rules;
    uint32_t i, n = EeUiCvr_RuleCount(cw->cvr);
    if (cw->filter != NULL)
    {
        gtk_window_present(ee_gtk_filter_window_widget(cw->filter));
        return;
    }
    if (EeUiCvr_AllRows(cw->cvr) == 0 || EeUiCvr_Columns(cw->cvr) == 0)
    {
        return; /* (as on Windows) */
    }
    memset(&host, 0, sizeof(host));
    host.title = "Election Explorer CVR Filter";
    host.prompt = "Display ballot records matching these conditions:";
    host.ncols = EeUiCvr_Columns(cw->cvr);
    host.column_title = filter_title;
    host.relations = filter_relations;
    host.values = filter_values;
    host.rule_is_valid = filter_rule_is_valid;
    host.apply = filter_apply;
    host.file_name = filter_file_name;
    host.save = filter_save;
    host.load = filter_load;
    host.closed = filter_closed;
    host.ctx = cw;
    rules = g_new0(EeUiRule, n > 0 ? n : 1);
    for (i = 0; i < n; i++)
    {
        EeUiCvr_GetRule(cw->cvr, i, &rules[i]);
    }
    cw->refs++; /* (filter_closed) */
    cw->filter = ee_gtk_filter_window(cw->window, &host, rules, n);
    g_free(rules);
}

static void action_filter(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    show_filter((CvrWindow *)user);
}

/* Filter > Reset Filter: every rule removed (never grayed, as on Windows) */
static void action_reset_filter(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    set_rules((CvrWindow *)user, NULL, 0);
}

/* -------------------------------------------------------------------------- */
/* Reports (Windows' Tabulate All / Filtered CVR Votes and value reports: a   */
/* window each, closed with the CVR window)                                   */
/* -------------------------------------------------------------------------- */

struct CvrReportWin
{
    CvrWindow *cw;
    EeUiCvrReport *rep;
    GtkWindow *win;
    GtkColumnView *view;
    GtkLabel *status;
    GtkWidget *menu;     /* the right-click menu while it is open */
    EeRows *rows;
    gboolean rebuilding; /* columns being replaced, or the arrow set: ignore the sorter */
    gboolean closed;
    int refs;            /* the window, and each menu still to finish */
};

static void report_unref(CvrReportWin *rw)
{
    if (--rw->refs == 0)
    {
        EeUiCvrReport_Free(rw->rep);
        g_clear_object(&rw->rows);
        cvr_unref(rw->cw);
        g_free(rw);
    }
}

/* the heading's arrow where a value report is sorted (a tabulation has none) */
static void report_show_arrow(CvrReportWin *rw)
{
    int asc = 1, col = EeUiCvrReport_SortColumn(rw->rep, &asc);
    GtkColumnViewColumn *c =
        col >= 0 ? g_list_model_get_item(gtk_column_view_get_columns(rw->view), (guint)col) : NULL;
    rw->rebuilding = TRUE;
    gtk_column_view_sort_by_column(rw->view, NULL, GTK_SORT_ASCENDING);
    if (c != NULL)
    {
        gtk_column_view_sort_by_column(rw->view, c, asc ? GTK_SORT_ASCENDING : GTK_SORT_DESCENDING);
        g_object_unref(c);
    }
    rw->rebuilding = FALSE;
}

/* a value report's heading clicked: Windows' order (again turns it around, a new column A to Z),
 * one arrow only */
static void on_report_sorter_changed(GtkSorter *sorter, GtkSorterChange change, gpointer user)
{
    CvrReportWin *rw = (CvrReportWin *)user;
    GtkColumnViewColumn *col;
    guint n = rw->rows->count;
    (void)change;
    if (rw->rebuilding || rw->closed)
    {
        return;
    }
    col = gtk_column_view_sorter_get_primary_sort_column(GTK_COLUMN_VIEW_SORTER(sorter));
    if (col == NULL)
    {
        return;
    }
    EeUiCvrReport_ClickHeading(rw->rep,
                               (int)GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(col), "column")));
    report_show_arrow(rw);
    gtk_selection_model_unselect_all(gtk_column_view_get_model(rw->view));
    g_list_model_items_changed(G_LIST_MODEL(rw->rows), 0, n, n);
}

/* Copy (Ctrl+C or the right-click menu): the selected rows, every column, tab-separated */
static void report_copy(CvrReportWin *rw)
{
    guint n = 0;
    uint32_t *rows = view_selection(rw->view, rw->rows->count, &n);
    char *text = n > 0 ? EeUiCvrReport_CopyText(rw->rep, rows, n) : NULL;
    if (text != NULL)
    {
        gdk_clipboard_set_text(gtk_widget_get_clipboard(GTK_WIDGET(rw->win)), text);
        free(text);
    }
    g_free(rows);
}

/* Include / Exclude: "<column> is <value>" for each selected row, in the CVR window's filter */
static void report_filter(CvrReportWin *rw, gboolean exclude)
{
    CvrWindow *cw = rw->cw;
    guint n = 0;
    uint32_t *rows;
    int added;
    if (cw->closed)
    {
        return;
    }
    rows = view_selection(rw->view, rw->rows->count, &n);
    added = n > 0 ? EeUiCvr_ReportFilter(cw->cvr, rw->rep, rows, n, exclude ? 1 : 0) : 0;
    g_free(rows);
    if (added < 0)
    {
        alert(rw->win, "Out of memory.", NULL);
    }
    if (added > 0)
    {
        rows_changed(cw);
    }
}

static void report_export_to(CvrReportWin *rw, const char *path, const uint32_t *rows, guint n)
{
    char err[256];
    long wrote = EeUiCvrReport_Export(rw->rep, path, rows, n, export_delim(path), err, sizeof(err));
    if (wrote < 0)
    {
        fprintf(stderr, "report export: %s\n", err);
        alert(rw->win, err, NULL);
        return;
    }
    fprintf(stderr, "exported %ld report rows\n", wrote);
}

typedef struct ReportExport
{
    CvrReportWin *rw;
    uint32_t *rows; /* Export Selected...'s, or NULL: all */
    guint n;
} ReportExport;

static void on_report_export_chosen(GObject *source, GAsyncResult *result, gpointer user)
{
    ReportExport *e = (ReportExport *)user;
    GFile *file = gtk_file_dialog_save_finish(GTK_FILE_DIALOG(source), result, NULL);
    if (file != NULL)
    {
        char *path = g_file_get_path(file);
        if (path != NULL && !e->rw->closed)
        {
            char *named = export_named(path);
            report_export_to(e->rw, named, e->rows, e->n);
            g_free(named);
        }
        g_free(path);
        g_object_unref(file);
    }
    report_unref(e->rw);
    g_free(e->rows);
    g_free(e);
}

/* Export Selected... / Export All... (Windows' App_ExportCvrTabReport, App_ExportCvrValueReport,
 * App_ExportCvrRcvReport): where to save it (CSV or TSV), then the file */
static void report_export(CvrReportWin *rw, gboolean selection)
{
    ReportExport *e;
    GtkFileDialog *d;
    GListModel *filters;
    char name[512];
    if (EeUiCvrReport_Rows(rw->rep) == 0)
    {
        return;
    }
    e = g_new0(ReportExport, 1);
    if (selection)
    {
        e->rows = view_selection(rw->view, rw->rows->count, &e->n);
        if (e->n == 0)
        {
            g_free(e->rows);
            g_free(e);
            return;
        }
    }
    e->rw = rw;
    rw->refs++;
    d = gtk_file_dialog_new();
    filters = export_filters();
    EeUiCvrReport_ExportName(rw->rep, selection, name, sizeof(name));
    gtk_file_dialog_set_title(d, "Export");
    gtk_file_dialog_set_filters(d, filters);
    gtk_file_dialog_set_initial_name(d, name);
    gtk_file_dialog_save(d, rw->win, NULL, on_report_export_chosen, e);
    g_object_unref(filters);
    g_object_unref(d);
}

static void report_action(GSimpleAction *action, GVariant *param, gpointer user)
{
    CvrReportWin *rw = (CvrReportWin *)user;
    const char *name = g_action_get_name(G_ACTION(action));
    (void)param;
    if (rw->closed)
    {
        return;
    }
    if (strcmp(name, "copy") == 0)
    {
        report_copy(rw);
    }
    else if (strcmp(name, "include") == 0 || strcmp(name, "exclude") == 0)
    {
        report_filter(rw, name[0] == 'e');
    }
    else if (strcmp(name, "export-selected") == 0 || strcmp(name, "export-all") == 0)
    {
        report_export(rw, strcmp(name, "export-selected") == 0);
    }
}

static gboolean report_drop_menu(gpointer user)
{
    CvrReportWin *rw = (CvrReportWin *)user;
    if (!rw->closed && rw->menu != NULL && !gtk_widget_get_visible(rw->menu))
    {
        gtk_widget_unparent(rw->menu);
        rw->menu = NULL;
    }
    report_unref(rw);
    return G_SOURCE_REMOVE;
}

static void on_report_menu_closed(GtkPopover *popover, gpointer user)
{
    CvrReportWin *rw = (CvrReportWin *)user;
    (void)popover;
    rw->refs++;
    g_idle_add(report_drop_menu, rw); /* (later: the menu's action runs after "closed") */
}

/* the right-click menu, as on Windows: Copy; a value report's Include / Exclude "<value>";
 * Export Selected..., Export All... (the row clicked selected first) */
static void on_report_right_click(GtkGestureClick *g,
                                  int n_press,
                                  double x,
                                  double y,
                                  gpointer user)
{
    CvrReportWin *rw = (CvrReportWin *)user;
    GtkWidget *label = gtk_event_controller_get_widget(GTK_EVENT_CONTROLLER(g));
    GtkSelectionModel *model = gtk_column_view_get_model(rw->view);
    guint row = GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(label), "row"));
    GMenu *menu, *section;
    graphene_point_t at;
    char text[256];
    (void)n_press;
    if (rw->closed || row >= rw->rows->count)
    {
        return;
    }
    if (!gtk_selection_model_is_selected(model, row))
    {
        gtk_selection_model_select_item(model, row, TRUE); /* (as on Windows) */
    }
    menu = g_menu_new();
    section = g_menu_new();
    g_menu_append(section, "Copy", "report.copy");
    menu_section(menu, section);
    if (EeUiCvrReport_Sortable(rw->rep))
    {
        section = g_menu_new();
        EeUiCvrReport_MenuText(rw->rep, row, 0, text, sizeof(text));
        g_menu_append(section, text, "report.include");
        EeUiCvrReport_MenuText(rw->rep, row, 1, text, sizeof(text));
        g_menu_append(section, text, "report.exclude");
        menu_section(menu, section);
    }
    section = g_menu_new();
    g_menu_append(section, "Export Selected\xE2\x80\xA6", "report.export-selected");
    g_menu_append(section, "Export All\xE2\x80\xA6", "report.export-all");
    menu_section(menu, section);
    if (rw->menu != NULL)
    {
        gtk_widget_unparent(rw->menu);
    }
    rw->menu = gtk_popover_menu_new_from_model(G_MENU_MODEL(menu));
    gtk_widget_set_parent(rw->menu, GTK_WIDGET(rw->view));
    gtk_popover_set_has_arrow(GTK_POPOVER(rw->menu), FALSE);
    gtk_widget_set_halign(rw->menu, GTK_ALIGN_START);
    g_signal_connect(rw->menu, "closed", G_CALLBACK(on_report_menu_closed), rw);
    g_object_unref(menu);
    if (gtk_widget_compute_point(label,
                                 GTK_WIDGET(rw->view),
                                 &GRAPHENE_POINT_INIT((float)x, (float)y),
                                 &at))
    {
        GdkRectangle r = {(int)at.x, (int)at.y, 1, 1};
        gtk_popover_set_pointing_to(GTK_POPOVER(rw->menu), &r);
    }
    gtk_popover_popup(GTK_POPOVER(rw->menu));
    gtk_gesture_set_state(GTK_GESTURE(g), GTK_EVENT_SEQUENCE_CLAIMED);
}

static void report_cell_setup(GtkSignalListItemFactory *f, GtkListItem *item, gpointer user)
{
    CvrReportWin *rw = (CvrReportWin *)user;
    GtkWidget *label = gtk_label_new(NULL);
    GtkGesture *click = gtk_gesture_click_new();
    gboolean right = GPOINTER_TO_INT(g_object_get_data(G_OBJECT(f), "numeric"));
    gtk_label_set_xalign(GTK_LABEL(label), right ? 1.0f : 0.0f); /* (the count at the right) */
    gtk_label_set_ellipsize(GTK_LABEL(label), PANGO_ELLIPSIZE_END);
    gtk_label_set_single_line_mode(GTK_LABEL(label), TRUE);
    gtk_gesture_single_set_button(GTK_GESTURE_SINGLE(click), GDK_BUTTON_SECONDARY);
    g_signal_connect(click, "pressed", G_CALLBACK(on_report_right_click), rw);
    gtk_widget_add_controller(label, GTK_EVENT_CONTROLLER(click));
    gtk_list_item_set_child(item, label);
}

static void report_cell_bind(GtkSignalListItemFactory *f, GtkListItem *item, gpointer user)
{
    CvrReportWin *rw = (CvrReportWin *)user;
    EeRow *row = EE_ROW(gtk_list_item_get_item(item));
    GtkWidget *label = gtk_list_item_get_child(item);
    int c = (int)GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(f), "column"));
    char cell[1024];
    g_object_set_data(G_OBJECT(label), "row", GUINT_TO_POINTER(row->index));
    gtk_label_set_text(GTK_LABEL(label),
                       EeUiCvrReport_Cell(rw->rep, row->index, c, cell, sizeof(cell)));
}

/* the report's columns at Windows' widths (the first takes the rest of the window; wider when a
 * heading needs it), its rows, arrow, title and status line */
static void report_build(CvrReportWin *rw)
{
    GListModel *cols = gtk_column_view_get_columns(rw->view);
    GtkSelectionModel *sel;
    int c, nc = EeUiCvrReport_Columns(rw->rep);
    rw->rebuilding = TRUE;
    while (g_list_model_get_n_items(cols) > 0)
    {
        GtkColumnViewColumn *col = g_list_model_get_item(cols, 0);
        gtk_column_view_remove_column(rw->view, col);
        g_object_unref(col);
    }
    for (c = 0; c < nc; c++)
    {
        const char *title = EeUiCvrReport_ColumnTitle(rw->rep, c);
        GtkListItemFactory *f = gtk_signal_list_item_factory_new();
        GtkColumnViewColumn *col;
        int width = EeUiCvrReport_ColumnWidth(rw->rep, c);
        int need = text_width(GTK_WIDGET(rw->win), title) * 11 / 10 + 40;
        const char *fit = EeUiCvrReport_ColumnFit(rw->rep, c);
        if (fit != NULL && text_width(GTK_WIDGET(rw->win), fit) + 16 > need)
        {
            need = text_width(GTK_WIDGET(rw->win), fit) + 16; /* (GTK's font is wider) */
        }
        g_object_set_data(G_OBJECT(f), "column", GUINT_TO_POINTER((guint)c));
        g_object_set_data(G_OBJECT(f),
                          "numeric",
                          GINT_TO_POINTER(EeUiCvrReport_ColumnNumeric(rw->rep, c)));
        g_signal_connect(f, "setup", G_CALLBACK(report_cell_setup), rw);
        g_signal_connect(f, "bind", G_CALLBACK(report_cell_bind), rw);
        col = gtk_column_view_column_new(title, f);
        g_object_set_data(G_OBJECT(col), "column", GUINT_TO_POINTER((guint)c));
        gtk_column_view_column_set_resizable(col, TRUE);
        gtk_column_view_column_set_fixed_width(col, need > width ? need : width);
        /* (the rounds scroll sideways; the other reports' first column takes the rest) */
        gtk_column_view_column_set_expand(col,
                                          c == 0 &&
                                              EeUiCvrReport_Kind(rw->rep) != EE_UI_CVRREP_RCV);
        if (EeUiCvrReport_Sortable(rw->rep))
        {
            GtkSorter *sorter = GTK_SORTER(gtk_custom_sorter_new(no_compare, NULL, NULL));
            gtk_column_view_column_set_sorter(col, sorter);
            g_object_unref(sorter);
        }
        gtk_column_view_append_column(rw->view, col);
        g_object_unref(col);
    }
    g_clear_object(&rw->rows);
    rw->rows = ee_rows_new(EeUiCvrReport_Rows(rw->rep));
    sel = GTK_SELECTION_MODEL(gtk_multi_selection_new(G_LIST_MODEL(g_object_ref(rw->rows))));
    gtk_column_view_set_model(rw->view, sel);
    g_object_unref(sel);
    rw->rebuilding = FALSE;
    report_show_arrow(rw);
    gtk_window_set_title(rw->win, EeUiCvrReport_Title(rw->rep));
    gtk_label_set_text(rw->status, EeUiCvrReport_StatusText(rw->rep));
}

static void on_report_destroy(GtkWidget *widget, gpointer user)
{
    CvrReportWin *rw = (CvrReportWin *)user;
    CvrWindow *cw = rw->cw;
    int k;
    (void)widget;
    rw->closed = TRUE;
    if (rw->menu != NULL)
    {
        gtk_widget_unparent(rw->menu);
        rw->menu = NULL;
    }
    if (cw->tab == rw)
    {
        cw->tab = NULL;
    }
    if (cw->rcv == rw)
    {
        cw->rcv = NULL;
    }
    for (k = 0; k < EE_UI_CVRREP_COUNT; k++)
    {
        if (cw->values[k] == rw)
        {
            cw->values[k] = NULL;
        }
    }
    report_unref(rw);
}

/* a report's window, taking @p rep over (Windows' size, below and right of the CVR window's
 * corner, not kept above it) */
/* the Window menu's facts (Windows' EeWin_Describe) */
static int cvr_report_facts(gpointer data, const char **path, int64_t *records)
{
    CvrReportWin *rw = (CvrReportWin *)data;
    if (rw->closed)
    {
        return -1;
    }
    *path = EeUiCvr_Path(rw->cw->cvr);
    *records = (int64_t)EeUiCvrReport_Rows(rw->rep);
    return EE_UI_WIN_REPORT;
}

static int cvr_facts(gpointer data, const char **path, int64_t *records)
{
    CvrWindow *cw = (CvrWindow *)data;
    if (cw->closed)
    {
        return -1;
    }
    *path = EeUiCvr_Path(cw->cvr);
    *records = (int64_t)EeUiCvr_AllRows(cw->cvr);
    return EE_UI_WIN_CVR;
}

static CvrReportWin *report_window_new(CvrWindow *cw, EeUiCvrReport *rep)
{
    static const GActionEntry actions[] = {
        {"copy", report_action, NULL, NULL, NULL, {0}},
        {"include", report_action, NULL, NULL, NULL, {0}},
        {"exclude", report_action, NULL, NULL, NULL, {0}},
        {"export-selected", report_action, NULL, NULL, NULL, {0}},
        {"export-all", report_action, NULL, NULL, NULL, {0}},
    };
    CvrReportWin *rw = g_new0(CvrReportWin, 1);
    GSimpleActionGroup *group;
    GtkEventController *keys;
    GtkWidget *box, *scroll;
    rw->cw = cw;
    rw->rep = rep;
    rw->refs = 1;
    cw->refs++; /* (report_unref) */
    rw->win = GTK_WINDOW(gtk_window_new());
    ee_gtk_win_register(cw->app, rw->win, cvr_report_facts, rw);
    group = g_simple_action_group_new();
    g_action_map_add_action_entries(G_ACTION_MAP(group), actions, G_N_ELEMENTS(actions), rw);
    gtk_widget_insert_action_group(GTK_WIDGET(rw->win), "report", G_ACTION_GROUP(group));
    g_object_unref(group);
    keys = gtk_shortcut_controller_new();
    gtk_shortcut_controller_add_shortcut(
        GTK_SHORTCUT_CONTROLLER(keys),
        gtk_shortcut_new(gtk_keyval_trigger_new(GDK_KEY_c, GDK_CONTROL_MASK),
                         gtk_named_action_new("report.copy")));
    gtk_shortcut_controller_set_scope(GTK_SHORTCUT_CONTROLLER(keys), GTK_SHORTCUT_SCOPE_GLOBAL);
    gtk_widget_add_controller(GTK_WIDGET(rw->win), keys);

    rw->view = GTK_COLUMN_VIEW(gtk_column_view_new(NULL));
    gtk_column_view_set_show_column_separators(rw->view, TRUE);
    gtk_column_view_set_show_row_separators(rw->view, TRUE); /* (Windows' grid lines) */
    gtk_column_view_set_reorderable(rw->view, FALSE);
    gtk_widget_add_css_class(GTK_WIDGET(rw->view), "data-table");
    g_signal_connect(gtk_column_view_get_sorter(rw->view),
                     "changed",
                     G_CALLBACK(on_report_sorter_changed),
                     rw);
    scroll = gtk_scrolled_window_new();
    gtk_scrolled_window_set_child(GTK_SCROLLED_WINDOW(scroll), GTK_WIDGET(rw->view));
    gtk_scrolled_window_set_policy(GTK_SCROLLED_WINDOW(scroll),
                                   EeUiCvrReport_Kind(rep) == EE_UI_CVRREP_RCV
                                       ? GTK_POLICY_AUTOMATIC /* (the rounds scroll sideways) */
                                       : GTK_POLICY_NEVER, /* (Windows' columns fit the window) */
                                   GTK_POLICY_AUTOMATIC);
    gtk_widget_set_vexpand(scroll, TRUE);
    rw->status = GTK_LABEL(gtk_label_new(NULL));
    gtk_label_set_xalign(rw->status, 0.0f);
    gtk_label_set_ellipsize(rw->status, PANGO_ELLIPSIZE_END);
    gtk_widget_set_margin_start(GTK_WIDGET(rw->status), 8);
    gtk_widget_set_margin_end(GTK_WIDGET(rw->status), 8);
    gtk_widget_set_margin_top(GTK_WIDGET(rw->status), 4);
    gtk_widget_set_margin_bottom(GTK_WIDGET(rw->status), 4);
    box = gtk_box_new(GTK_ORIENTATION_VERTICAL, 0);
    gtk_box_append(GTK_BOX(box), scroll);
    gtk_box_append(GTK_BOX(box), GTK_WIDGET(rw->status));
    gtk_window_set_child(rw->win, box);
    report_build(rw);
    gtk_window_set_default_size(rw->win, EeUiCvrReport_WindowWidth(rep), 600); /* (Windows' size) */
    g_signal_connect(rw->win, "destroy", G_CALLBACK(on_report_destroy), rw);
    gtk_window_present(rw->win);
    return rw;
}

/* the options for a tabulation: as saved (Windows' g_settings), or --merge-writeins and
 * --party-first's */
static void current_options(CvrWindow *cw, EeUiCvrOptions *o)
{
    if (cw->opts_set)
    {
        *o = cw->opts;
    }
    else
    {
        EeUiCvrOptions_Load(o);
    }
}

/* the open tabulation made again (Options, or the other kind asked for), as Windows'
 * App_RefreshCvrReport: the old one stays when out of memory */
gboolean ee_gtk_cvr_window_info(GtkWindow *w, EeGtkCvrInfo *out)
{
    CvrWindow *cw = w != NULL ? (CvrWindow *)g_object_get_data(G_OBJECT(w), "ee-cvr-window") : NULL;
    EeUiCvrOptions o;
    if (cw == NULL || cw->closed)
    {
        return FALSE;
    }
    current_options(cw, &o); /* (the write-ins merged as the tabulations merge them) */
    out->cvr = cw->cvr;
    out->serial = cw->serial;
    out->compare_menu = cw->compare_menu;
    out->merge_writeins = o.merge_writeins;
    return TRUE;
}

/* Compare > Compare with <results window> */
static void action_compare(GSimpleAction *action, GVariant *param, gpointer user)
{
    CvrWindow *cw = (CvrWindow *)user;
    (void)action;
    if (!cw->closed)
    {
        ee_gtk_compare_from_cvr(cw->app, cw->window, g_variant_get_uint32(param));
    }
}

/* Compare > Check Ballot Counts with <audit window> */
static void action_check_audit(GSimpleAction *action, GVariant *param, gpointer user)
{
    CvrWindow *cw = (CvrWindow *)user;
    (void)action;
    if (!cw->closed)
    {
        ee_gtk_check_ballot_counts(cw->app, g_variant_get_uint32(param), cw->window, cw->window);
    }
}

static void refresh_tabulation(CvrWindow *cw, gboolean filtered)
{
    EeUiCvrOptions o;
    EeUiCvrReport *rep;
    char err[256];
    current_options(cw, &o);
    rep = EeUiCvr_Tabulate(cw->cvr, filtered ? 1 : 0, &o, 1, err, sizeof(err));
    if (rep == NULL)
    {
        return;
    }
    EeUiCvrReport_Free(cw->tab->rep);
    cw->tab->rep = rep;
    report_build(cw->tab);
}

/* Reports > Tabulate All / Filtered CVR Votes...: one tabulation window per CVR window; asked
 * for again, it is made again of that kind and brought forward */
static void show_tabulation(CvrWindow *cw, gboolean filtered)
{
    EeUiCvrOptions o;
    EeUiCvrReport *rep;
    char err[256];
    if (EeUiCvr_Columns(cw->cvr) <= EeUiCvr_KeyColumns(cw->cvr) || EeUiCvr_AllRows(cw->cvr) == 0)
    {
        alert(cw->window, "There are no contest columns to tabulate.", NULL);
        return;
    }
    if (cw->tab != NULL)
    {
        refresh_tabulation(cw, filtered);
        gtk_window_present(cw->tab->win);
        return;
    }
    current_options(cw, &o);
    rep = EeUiCvr_Tabulate(cw->cvr, filtered ? 1 : 0, &o, 0, err, sizeof(err));
    if (rep == NULL)
    {
        alert(cw->window, err, NULL);
        return;
    }
    cw->tab = report_window_new(cw, rep);
}

/* Reports > Display <value> Report...: one window per report (the open one brought forward) */
static void show_value_report(CvrWindow *cw, int kind)
{
    EeUiCvrReport *rep;
    char err[256];
    if (kind < 0 || kind >= EE_UI_CVRREP_COUNT)
    {
        return;
    }
    if (cw->values[kind] != NULL)
    {
        gtk_window_present(cw->values[kind]->win);
        return;
    }
    rep = EeUiCvr_ValueReport(cw->cvr, kind, err, sizeof(err));
    if (rep == NULL)
    {
        if (err[0] != '\0')
        {
            alert(cw->window, err, NULL);
        }
        return;
    }
    cw->values[kind] = report_window_new(cw, rep);
}

/* Reports > Tabulate (Filtered) Ranked-Choice Contests...: one window per CVR window for both;
 * asked for again, the rounds are counted again of that kind and brought forward (Windows'
 * App_ShowCvrRcvReport; when out of memory the window keeps the rounds it had) */
static void show_rcv(CvrWindow *cw, gboolean filtered)
{
    char err[256];
    EeUiCvrReport *rep = EeUiCvr_TabulateRcv(cw->cvr, filtered ? 1 : 0, err, sizeof(err));
    if (rep == NULL)
    {
        alert(cw->window, err, NULL);
        return;
    }
    if (cw->rcv != NULL)
    {
        EeUiCvrReport_Free(cw->rcv->rep);
        cw->rcv->rep = rep;
        report_build(cw->rcv);
        gtk_window_present(cw->rcv->win);
        return;
    }
    cw->rcv = report_window_new(cw, rep);
}

static const char *const k_report_actions[EE_UI_CVRREP_COUNT] = {"report-batch",
                                                                 "report-precinct",
                                                                 "report-ballot-style",
                                                                 "report-polling-place",
                                                                 "report-device-serial",
                                                                 "report-voting-type"};

static void action_report(GSimpleAction *action, GVariant *param, gpointer user)
{
    CvrWindow *cw = (CvrWindow *)user;
    const char *name = g_action_get_name(G_ACTION(action));
    int k;
    (void)param;
    if (strcmp(name, "tabulate") == 0 || strcmp(name, "tabulate-filtered") == 0)
    {
        show_tabulation(cw, strcmp(name, "tabulate-filtered") == 0);
        return;
    }
    if (strcmp(name, "tabulate-rcv") == 0 || strcmp(name, "tabulate-rcv-filtered") == 0)
    {
        show_rcv(cw, strcmp(name, "tabulate-rcv-filtered") == 0);
        return;
    }
    for (k = 0; k < EE_UI_CVRREP_COUNT; k++)
    {
        if (strcmp(name, k_report_actions[k]) == 0)
        {
            show_value_report(cw, k);
        }
    }
}

/* Edit > Options...: Windows' "CVR Report Options" */
struct CvrOptionsWin
{
    CvrWindow *cw;
    GtkWindow *win;
    GtkCheckButton *merge;
    GtkCheckButton *rep;
    GtkCheckButton *dem;
};

/* the Options window's OK (and --merge-writeins, --party-first): saved, and an open tabulation
 * made again, when changed (Windows' App_ShowCvrOptions) */
static void set_options(CvrWindow *cw, const EeUiCvrOptions *o, gboolean save)
{
    EeUiCvrOptions was;
    current_options(cw, &was);
    if ((was.merge_writeins != 0) == (o->merge_writeins != 0) && was.party_first == o->party_first)
    {
        return;
    }
    if (save)
    {
        if (!EeUiCvrOptions_Save(o))
        {
            fprintf(stderr, "could not save the options\n");
        }
        cw->opts_set = FALSE;
    }
    else
    {
        cw->opts = *o;
        cw->opts_set = TRUE;
    }
    if (cw->tab != NULL)
    {
        refresh_tabulation(cw, EeUiCvrReport_IsFiltered(cw->tab->rep));
    }
}

static void co_on_ok(GtkButton *button, gpointer user)
{
    CvrOptionsWin *d = (CvrOptionsWin *)user;
    CvrWindow *cw = d->cw;
    EeUiCvrOptions o;
    (void)button;
    o.merge_writeins = gtk_check_button_get_active(d->merge) ? 1 : 0;
    o.party_first = gtk_check_button_get_active(d->dem) ? EE_UI_PARTY_DEM : EE_UI_PARTY_REP;
    gtk_window_destroy(d->win);
    if (!cw->closed)
    {
        set_options(cw, &o, TRUE);
    }
}

static void co_on_cancel(GtkButton *button, gpointer user)
{
    (void)button;
    gtk_window_destroy(((CvrOptionsWin *)user)->win);
}

static void co_on_destroy(GtkWidget *widget, gpointer user)
{
    CvrOptionsWin *d = (CvrOptionsWin *)user;
    (void)widget;
    if (d->cw->options == d)
    {
        d->cw->options = NULL;
    }
    cvr_unref(d->cw);
    g_free(d);
}

static void show_options(CvrWindow *cw)
{
    CvrOptionsWin *d;
    EeUiCvrOptions o;
    GtkWidget *box, *label, *bottom, *ok, *cancel, *radios;
    GtkShortcutController *keys;
    if (cw->options != NULL)
    {
        gtk_window_present(cw->options->win);
        return;
    }
    current_options(cw, &o);
    d = g_new0(CvrOptionsWin, 1);
    d->cw = cw;
    cw->refs++;
    cw->options = d;
    d->win = GTK_WINDOW(gtk_window_new());
    gtk_window_set_title(d->win, "CVR Report Options");
    gtk_window_set_transient_for(d->win, cw->window);
    gtk_window_set_modal(d->win, TRUE);
    gtk_window_set_resizable(d->win, FALSE);
    gtk_window_set_destroy_with_parent(d->win, TRUE);
    box = gtk_box_new(GTK_ORIENTATION_VERTICAL, 10);
    gtk_widget_set_margin_start(box, 16);
    gtk_widget_set_margin_end(box, 16);
    gtk_widget_set_margin_top(box, 16);
    gtk_widget_set_margin_bottom(box, 16);
    d->merge = GTK_CHECK_BUTTON(gtk_check_button_new_with_label("Merge image and text write-ins"));
    gtk_check_button_set_active(d->merge, o.merge_writeins != 0);
    gtk_box_append(GTK_BOX(box), GTK_WIDGET(d->merge));
    label = gtk_label_new("Party to display first for tabulation:");
    gtk_label_set_xalign(GTK_LABEL(label), 0.0f);
    gtk_box_append(GTK_BOX(box), label);
    radios = gtk_box_new(GTK_ORIENTATION_HORIZONTAL, 18);
    gtk_widget_set_margin_start(radios, 10);
    d->rep = GTK_CHECK_BUTTON(gtk_check_button_new_with_label("Republican"));
    d->dem = GTK_CHECK_BUTTON(gtk_check_button_new_with_label("Democratic"));
    gtk_check_button_set_group(d->dem, d->rep);
    gtk_check_button_set_active(o.party_first == EE_UI_PARTY_DEM ? d->dem : d->rep, TRUE);
    gtk_box_append(GTK_BOX(radios), GTK_WIDGET(d->rep));
    gtk_box_append(GTK_BOX(radios), GTK_WIDGET(d->dem));
    gtk_box_append(GTK_BOX(box), radios);
    bottom = gtk_box_new(GTK_ORIENTATION_HORIZONTAL, 6);
    gtk_widget_set_halign(bottom, GTK_ALIGN_END);
    gtk_widget_set_margin_top(bottom, 8);
    ok = gtk_button_new_with_mnemonic("_OK");
    gtk_widget_add_css_class(ok, "suggested-action");
    g_signal_connect(ok, "clicked", G_CALLBACK(co_on_ok), d);
    cancel = gtk_button_new_with_mnemonic("_Cancel");
    g_signal_connect(cancel, "clicked", G_CALLBACK(co_on_cancel), d);
    gtk_box_append(GTK_BOX(bottom), ok);
    gtk_box_append(GTK_BOX(bottom), cancel);
    gtk_box_append(GTK_BOX(box), bottom);
    /* Enter is OK, Esc is Cancel, as in a Windows dialog */
    gtk_window_set_default_widget(d->win, ok);
    keys = GTK_SHORTCUT_CONTROLLER(gtk_shortcut_controller_new());
    gtk_shortcut_controller_add_shortcut(
        keys,
        gtk_shortcut_new(gtk_shortcut_trigger_parse_string("Escape"),
                         gtk_named_action_new("window.close")));
    gtk_widget_add_controller(GTK_WIDGET(d->win), GTK_EVENT_CONTROLLER(keys));
    gtk_window_set_child(d->win, box);
    g_signal_connect(d->win, "destroy", G_CALLBACK(co_on_destroy), d);
    gtk_window_present(d->win);
    gtk_widget_grab_focus(GTK_WIDGET(d->merge));
}

static void action_options(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    show_options((CvrWindow *)user);
}


/* -------------------------------------------------------------------------- */
/* The window                                                                 */
/* -------------------------------------------------------------------------- */

static void on_destroy(GtkWidget *widget, gpointer user)
{
    CvrWindow *cw = (CvrWindow *)user;
    int k;
    (void)widget;
    cw->closed = TRUE;
    ee_gtk_refresh_compare_menus(cw->app); /* (the results windows' Compare menus lose it) */
    if (cw->menu != NULL)
    {
        gtk_widget_unparent(cw->menu);
        cw->menu = NULL;
    }
    /* (its reports close with it, as on Windows; on_report_destroy clears each) */
    if (cw->tab != NULL)
    {
        gtk_window_destroy(cw->tab->win);
    }
    if (cw->rcv != NULL)
    {
        gtk_window_destroy(cw->rcv->win);
    }
    for (k = 0; k < EE_UI_CVRREP_COUNT; k++)
    {
        if (cw->values[k] != NULL)
        {
            gtk_window_destroy(cw->values[k]->win);
        }
    }
    cvr_unref(cw);
}

static gboolean snapshot_png(gpointer user);

/* --cvr-report's window (NULL: none, or it did not open) */
static CvrReportWin *snapshot_report(CvrWindow *cw)
{
    int k = cw->snap.report;
    return k >= 8 ? cw->rcv : k >= 6 ? cw->tab : k >= 0 ? cw->values[k] : NULL;
}

/* --snapshot: what the menus would do (a heading click, rules, the Filter window), then the
 * PNG */
static gboolean snapshot_actions(gpointer user)
{
    CvrWindow *cw = (CvrWindow *)user;
    const EeGtkCvrSnapshot *s = &cw->snap;
    if (cw->closed)
    {
        cvr_unref(cw);
        cvr_unref(cw); /* (snapshot_png's too) */
        return G_SOURCE_REMOVE;
    }
    if (s->merge_writeins >= 0 || s->party_first >= 0)
    {
        /* --merge-writeins / --party-first: as the Options window's OK, unsaved */
        EeUiCvrOptions o;
        current_options(cw, &o);
        if (s->merge_writeins >= 0)
        {
            o.merge_writeins = s->merge_writeins;
        }
        if (s->party_first >= 0)
        {
            o.party_first = s->party_first;
        }
        set_options(cw, &o, FALSE);
    }
    if (s->report < 0 && s->sort >= 0 && (uint32_t)s->sort < EeUiCvr_Columns(cw->cvr))
    {
        int asc = 1, k;
        for (k = 0; k < 2; k++)
        {
            /* (a heading click; a second when the first sorted the other way) */
            EeUiCvr_ClickHeading(cw->cvr, (uint32_t)s->sort);
            if (EeUiCvr_SortColumn(cw->cvr, &asc) == s->sort && (asc != 0) == (s->ascending != 0))
            {
                break;
            }
        }
        show_sort_arrow(cw);
        rows_changed(cw);
    }
    if (s->rules != NULL && s->rules->len > 0)
    {
        /* --include / --exclude <column>=<value>: rules "is", as the Filter window's OK applies
         * them */
        GArray *rules = g_array_new(FALSE, TRUE, sizeof(EeUiRule));
        guint i;
        for (i = 0; i < s->rules->len; i++)
        {
            const char *q = (const char *)g_ptr_array_index(s->rules, i);
            const char *eq = strchr(q, '=');
            EeUiRule r;
            if (eq == NULL)
            {
                continue;
            }
            memset(&r, 0, sizeof(r));
            r.column = (uint32_t)atoi(q + 1);
            r.relation = EE_UI_REL_IS;
            r.exclude = q[0] == '-';
            r.enabled = 1;
            g_strlcpy(r.value, eq + 1, sizeof(r.value));
            g_array_append_val(rules, r);
        }
        set_rules(cw, (const EeUiRule *)(void *)rules->data, rules->len);
        g_array_unref(rules);
    }
    if (s->report >= 8)
    {
        show_rcv(cw, s->report == 9);
    }
    else if (s->report >= 6)
    {
        show_tabulation(cw, s->report == 7);
    }
    else if (s->report >= 0)
    {
        show_value_report(cw, s->report);
        if (cw->values[s->report] != NULL && s->sort >= 0)
        {
            /* (a heading click; a second when the first sorted the other way) */
            CvrReportWin *rw = cw->values[s->report];
            int asc = 1, k;
            for (k = 0; k < 2; k++)
            {
                EeUiCvrReport_ClickHeading(rw->rep, s->sort);
                if (EeUiCvrReport_SortColumn(rw->rep, &asc) == s->sort &&
                    (asc != 0) == (s->ascending != 0))
                {
                    break;
                }
            }
            report_show_arrow(rw);
            g_list_model_items_changed(G_LIST_MODEL(rw->rows), 0, rw->rows->count, rw->rows->count);
        }
    }
    if (s->compare_with != NULL)
    {
        /* --compare results <file>: that file in a results window, then Compare with it
         * (--compare-diff, and --export does Export Compare...) */
        cw->snap_compare = ee_gtk_compare_cvr_snapshot(cw->app,
                                                       cw->window,
                                                       s->compare_with,
                                                       s->compare_diff,
                                                       s->export_to);
        if (cw->snap_compare != NULL)
        {
            g_object_add_weak_pointer(G_OBJECT(cw->snap_compare), (gpointer *)&cw->snap_compare);
        }
    }
    else if (s->export_to != NULL)
    {
        /* --export <file>: the report's Export All..., or File > Export Cast Vote Records...
         * (the rows shown), without the dialog */
        if (snapshot_report(cw) != NULL)
        {
            report_export_to(snapshot_report(cw), s->export_to, NULL, 0);
        }
        else if (s->report < 0)
        {
            cvr_export_to(cw, s->export_to, NULL, 0);
        }
    }
    if (s->options_window)
    {
        show_options(cw);
    }
    else if (s->filter_window || s->load_filter != NULL || s->export_filter != NULL)
    {
        show_filter(cw);
        if (cw->filter != NULL && s->load_filter != NULL)
        {
            ee_gtk_filter_load(cw->filter, s->load_filter);
        }
        if (cw->filter != NULL && s->export_filter != NULL)
        {
            ee_gtk_filter_export(cw->filter, s->export_filter);
        }
    }
    cvr_unref(cw);
    g_timeout_add(500, snapshot_png, cw); /* (once drawn) */
    return G_SOURCE_REMOVE;
}

static gboolean snapshot_png(gpointer user)
{
    CvrWindow *cw = (CvrWindow *)user;
    CvrReportWin *report = snapshot_report(cw);
    GtkWindow *target = cw->snap_compare != NULL ? cw->snap_compare
                        : cw->options != NULL    ? cw->options->win
                        : cw->filter != NULL     ? ee_gtk_filter_window_widget(cw->filter)
                        : report != NULL         ? report->win
                                                 : cw->window;
    int wrote = cw->closed ? -1 : ee_gtk_window_png(target, cw->snap_png);
    if (wrote == 0 && ++cw->snap_tries < 15)
    {
        return G_SOURCE_CONTINUE;
    }
    if (wrote == 0)
    {
        fprintf(stderr, "nothing to write: the window has not drawn\n");
    }
    if (cw->snap_compare != NULL)
    {
        g_object_remove_weak_pointer(G_OBJECT(cw->snap_compare), (gpointer *)&cw->snap_compare);
        cw->snap_compare = NULL;
    }
    g_application_quit(G_APPLICATION(cw->app));
    cvr_unref(cw);
    return G_SOURCE_REMOVE;
}

/* a window for the records (Windows' App_CreateCvrWindow), taking @p cvr over */
static CvrWindow *cvr_window_new(GtkApplication *app, EeUiCvr *cvr, const EeGtkCvrSnapshot *snap)
{
    static const GActionEntry actions[] = {
        {"open", action_open, NULL, NULL, NULL, {0}},
        {"open-cvr", action_open_cvr, NULL, NULL, NULL, {0}},
        {"open-roster", action_open_roster, NULL, NULL, NULL, {0}},
        {"open-results", action_open_results, NULL, NULL, NULL, {0}},
        {"open-audit", action_open_audit, NULL, NULL, NULL, {0}},
        {"close", action_close, NULL, NULL, NULL, {0}},
        {"quit", action_quit, NULL, NULL, NULL, {0}},
        {"copy", action_copy, NULL, NULL, NULL, {0}},
        {"export", action_export, NULL, NULL, NULL, {0}},
        {"export-selected", action_export, NULL, NULL, NULL, {0}},
        {"compare", action_compare, "u", NULL, NULL, {0}},
        {"check-audit", action_check_audit, "u", NULL, NULL, {0}},
        {"about", action_about, NULL, NULL, NULL, {0}},
        {"help", action_help, "u", NULL, NULL, {0}},
        {"filter", action_filter, NULL, NULL, NULL, {0}},
        {"reset-filter", action_reset_filter, NULL, NULL, NULL, {0}},
        {"options", action_options, NULL, NULL, NULL, {0}},
        {"tabulate", action_report, NULL, NULL, NULL, {0}},
        {"tabulate-filtered", action_report, NULL, NULL, NULL, {0}},
        {"tabulate-rcv", action_report, NULL, NULL, NULL, {0}},
        {"tabulate-rcv-filtered", action_report, NULL, NULL, NULL, {0}},
        {"report-batch", action_report, NULL, NULL, NULL, {0}},
        {"report-precinct", action_report, NULL, NULL, NULL, {0}},
        {"report-ballot-style", action_report, NULL, NULL, NULL, {0}},
        {"report-polling-place", action_report, NULL, NULL, NULL, {0}},
        {"report-device-serial", action_report, NULL, NULL, NULL, {0}},
        {"report-voting-type", action_report, NULL, NULL, NULL, {0}},
    };
    const char *open_accels[] = {"<Control>o", NULL}, *close_accels[] = {"<Control>w", NULL},
               *quit_accels[] = {"<Control>q", NULL}, *copy_accels[] = {"<Control>c", NULL},
               *filter_accels[] = {"<Control>l", NULL};
    CvrWindow *cw = g_new0(CvrWindow, 1);
    GMenu *menu = g_menu_new(), *file = g_menu_new(), *edit = g_menu_new(), *options = g_menu_new(),
          *filt = g_menu_new(), *reports = g_menu_new(), *values = g_menu_new(),
          *compare = g_menu_new(), *help = g_menu_new();
    int k;
    GtkWidget *header = gtk_header_bar_new(), *menu_button = gtk_menu_button_new();
    GtkWidget *box = gtk_box_new(GTK_ORIENTATION_VERTICAL, 0), *scroll = gtk_scrolled_window_new();

    cw->app = app;
    cw->cvr = cvr;
    cw->refs = 1;
    {
        static guint serials;
        cw->serial = ++serials;
    }
    if (snap != NULL && snap->png != NULL)
    {
        cw->snap = *snap;
        cw->snap_png = g_strdup(snap->png);
    }
    cw->window = GTK_WINDOW(gtk_application_window_new(app));
    g_object_set_data(G_OBJECT(cw->window), "ee-cvr-window", cw);
    ee_gtk_win_register(app, cw->window, cvr_facts, cw);
    gtk_window_set_title(cw->window, EeUiCvr_WindowTitle(cvr));
    gtk_window_set_default_size(cw->window, 900, 560); /* (Windows' size) */
    g_action_map_add_action_entries(G_ACTION_MAP(cw->window), actions, G_N_ELEMENTS(actions), cw);
    gtk_application_set_accels_for_action(app, "win.open", open_accels);
    gtk_application_set_accels_for_action(app, "win.close", close_accels);
    gtk_application_set_accels_for_action(app, "win.quit", quit_accels);
    gtk_application_set_accels_for_action(app, "win.copy", copy_accels);
    gtk_application_set_accels_for_action(app,
                                          "win.filter",
                                          filter_accels); /* (Ctrl+L, as on Windows) */

    /* the menu: Windows' File, Edit, Filter, Reports and Compare (its Help comes later) */
    g_menu_append(file, "Open Voter List\xE2\x80\xA6", "win.open");
    g_menu_append(file, "Open Cast Vote Records\xE2\x80\xA6", "win.open-cvr");
    g_menu_append(file, "Open Voter Roster\xE2\x80\xA6", "win.open-roster");
    g_menu_append(file, "Open Election Results\xE2\x80\xA6", "win.open-results");
    g_menu_append(file, "Open Audit Logs\xE2\x80\xA6", "win.open-audit");
    g_menu_append(file, "Close Cast Vote Records", "win.close");
    g_menu_append(file, "Export Cast Vote Records\xE2\x80\xA6", "win.export");
    g_menu_append(file, "Quit", "win.quit");
    g_menu_append(edit, "Copy", "win.copy");
    g_menu_append(options, "Options\xE2\x80\xA6", "win.options");
    g_menu_append(filt, "Filter\xE2\x80\xA6", "win.filter");
    g_menu_append(filt, "Reset Filter", "win.reset-filter");
    g_menu_append(reports, "Tabulate All CVR Votes\xE2\x80\xA6", "win.tabulate");
    g_menu_append(reports, "Tabulate Filtered CVR Votes\xE2\x80\xA6", "win.tabulate-filtered");
    g_menu_append(reports, "Tabulate Ranked-Choice Contests\xE2\x80\xA6", "win.tabulate-rcv");
    g_menu_append(reports,
                  "Tabulate Filtered Ranked-Choice Contests\xE2\x80\xA6",
                  "win.tabulate-rcv-filtered");
    for (k = 0; k < EE_UI_CVRREP_COUNT; k++)
    {
        char action[64];
        g_snprintf(action, sizeof(action), "win.%s", k_report_actions[k]);
        g_menu_append(values, EeUiCvr_ReportMenuText(k), action);
    }
    g_menu_append(help, "About Election Explorer", "win.about");
    g_menu_append_section(menu, NULL, G_MENU_MODEL(file));
    g_menu_append_section(menu, NULL, G_MENU_MODEL(edit));
    g_menu_append_section(menu, NULL, G_MENU_MODEL(options)); /* (Windows' separator) */
    g_menu_append_section(menu, NULL, G_MENU_MODEL(filt));
    g_menu_append_section(menu, "Reports", G_MENU_MODEL(reports));
    g_menu_append_section(menu, NULL, G_MENU_MODEL(values));       /* (Windows' separator) */
    g_menu_append_section(menu, "Compare", G_MENU_MODEL(compare)); /* (refresh_compare_menus) */
    ee_gtk_window_menu(cw->window, GTK_MENU_BUTTON(menu_button), menu); /* (Window) */
    {
        GMenu *topics = ee_gtk_help_menu(EE_UI_HELP_CVR);
        g_menu_append_section(menu, "Help", G_MENU_MODEL(topics));
        g_object_unref(topics);
    }
    g_menu_append_section(menu, NULL, G_MENU_MODEL(help));
    gtk_menu_button_set_menu_model(GTK_MENU_BUTTON(menu_button), G_MENU_MODEL(menu));
    gtk_menu_button_set_icon_name(GTK_MENU_BUTTON(menu_button), "open-menu-symbolic");
    gtk_header_bar_pack_end(GTK_HEADER_BAR(header), menu_button);
    gtk_window_set_titlebar(cw->window, header);
    g_object_unref(menu);
    g_object_unref(file);
    g_object_unref(edit);
    g_object_unref(options);
    g_object_unref(filt);
    g_object_unref(reports);
    g_object_unref(values);
    g_object_unref(help);
    cw->compare_menu = compare; /* (the menu keeps it too) */
    /* (grayed as on Windows: the value reports whose column the CVR lacks, the filtered
     * tabulation while no rule narrows the view) */
    for (k = 0; k < EE_UI_CVRREP_COUNT; k++)
    {
        g_simple_action_set_enabled(
            G_SIMPLE_ACTION(
                g_action_map_lookup_action(G_ACTION_MAP(cw->window), k_report_actions[k])),
            EeUiCvr_ReportAvailable(cvr, k));
    }
    g_simple_action_set_enabled(
        G_SIMPLE_ACTION(g_action_map_lookup_action(G_ACTION_MAP(cw->window), "tabulate-filtered")),
        FALSE);
    /* (the ranked-choice items need a ranked-choice contest, as on Windows) */
    g_simple_action_set_enabled(
        G_SIMPLE_ACTION(g_action_map_lookup_action(G_ACTION_MAP(cw->window), "tabulate-rcv")),
        EeUiCvr_RcvContests(cvr) > 0);
    g_simple_action_set_enabled(
        G_SIMPLE_ACTION(
            g_action_map_lookup_action(G_ACTION_MAP(cw->window), "tabulate-rcv-filtered")),
        FALSE);

    /* the table: Windows' list with grid lines */
    cw->view = GTK_COLUMN_VIEW(gtk_column_view_new(NULL));
    gtk_column_view_set_show_column_separators(cw->view, TRUE);
    gtk_column_view_set_show_row_separators(cw->view, TRUE);
    gtk_column_view_set_reorderable(cw->view, FALSE);
    gtk_widget_add_css_class(GTK_WIDGET(cw->view), "data-table");
    add_table_css(gtk_widget_get_display(GTK_WIDGET(cw->window)));
    g_signal_connect(gtk_column_view_get_sorter(cw->view),
                     "changed",
                     G_CALLBACK(on_sorter_changed),
                     cw);
    gtk_scrolled_window_set_child(GTK_SCROLLED_WINDOW(scroll), GTK_WIDGET(cw->view));
    gtk_widget_set_vexpand(scroll, TRUE);

    cw->status = GTK_LABEL(gtk_label_new(NULL));
    gtk_label_set_xalign(cw->status, 0.0f);
    gtk_label_set_ellipsize(cw->status, PANGO_ELLIPSIZE_END);
    gtk_widget_set_margin_start(GTK_WIDGET(cw->status), 8);
    gtk_widget_set_margin_end(GTK_WIDGET(cw->status), 8);
    gtk_widget_set_margin_top(GTK_WIDGET(cw->status), 4);
    gtk_widget_set_margin_bottom(GTK_WIDGET(cw->status), 4);
    gtk_box_append(GTK_BOX(box), scroll);
    gtk_box_append(GTK_BOX(box), GTK_WIDGET(cw->status));
    gtk_window_set_child(cw->window, box);
    g_signal_connect(cw->window, "destroy", G_CALLBACK(on_destroy), cw);

    build_columns(cw);
    gtk_window_present(cw->window);
    ee_gtk_refresh_compare_menus(app); /* (every Compare menu lists the new one) */
    if (EeUiCvr_LoadNote(cvr) != NULL)
    {
        /* (e.g. the OCR summary of a scanned Hart PDF: what was repaired, what needs review) */
        if (cw->snap_png != NULL)
        {
            fprintf(stderr, "cvr note: %s\n", EeUiCvr_LoadNote(cvr));
        }
        else
        {
            alert(cw->window, "Cast Vote Records Loaded", EeUiCvr_LoadNote(cvr));
        }
    }
    if (cw->snap_png != NULL)
    {
        cw->refs += 2; /* (snapshot_actions, then snapshot_png) */
        g_timeout_add(400, snapshot_actions, cw);
    }
    return cw;
}

/* -------------------------------------------------------------------------- */
/* Loading (a worker thread behind Windows' progress window)                  */
/* -------------------------------------------------------------------------- */

typedef struct CvrLoad
{
    GtkApplication *app;
    GtkWindow *parent;
    char **paths;
    guint n;
    EeGtkCvrSnapshot snap;
    char *png;
    volatile int32_t cancel;
    volatile gint percent;
    volatile gint mode;  /* EE_UI_CVR_* */
    volatile gint count; /* ballot records, or the page read */
    volatile gint total; /* the pages to read */
    int status;
    EeUiCvr *out;
    char err[600];
    GThread *thread;
    GtkWindow *progress;
    GtkLabel *count_label;
    GtkProgressBar *bar;
    guint timer;
    gint64 started;
} CvrLoad;

static int on_progress(void *user, unsigned percent, int mode, unsigned n, unsigned total)
{
    CvrLoad *job = (CvrLoad *)user;
    g_atomic_int_set(&job->percent, (gint)percent);
    g_atomic_int_set(&job->count, (gint)n);
    g_atomic_int_set(&job->total, (gint)total);
    g_atomic_int_set(&job->mode, mode);
    return job->cancel == 0;
}

static gboolean show_progress(gpointer user)
{
    CvrLoad *job = (CvrLoad *)user;
    char text[96];
    gtk_progress_bar_set_fraction(job->bar, g_atomic_int_get(&job->percent) / 100.0);
    EeUiCvr_ProgressText(g_atomic_int_get(&job->mode),
                         (unsigned)g_atomic_int_get(&job->count),
                         (unsigned)g_atomic_int_get(&job->total),
                         text,
                         sizeof(text));
    gtk_label_set_text(job->count_label, text);
    return G_SOURCE_CONTINUE;
}

GtkWindow *ee_gtk_open_cvr_now(GtkApplication *app, const char *path)
{
    const char *paths[1];
    EeUiCvr *cvr = NULL;
    char err[600];
    paths[0] = path;
    if (EeUiCvr_Load(paths, 1, NULL, NULL, NULL, &cvr, err, sizeof(err)) != EE_UI_CVR_OK)
    {
        fprintf(stderr, "cvr: %s\n", err);
        return NULL;
    }
    return cvr_window_new(app, cvr, NULL)->window;
}

static gboolean load_done(gpointer user)
{
    CvrLoad *job = (CvrLoad *)user;
    g_thread_join(job->thread);
    g_source_remove(job->timer);
    gtk_window_destroy(job->progress);
    fprintf(stderr,
            "cvr: %u files, %u ballot records in %.2f s\n",
            job->n,
            EeUiCvr_Rows(job->out),
            (g_get_monotonic_time() - job->started) / 1e6);
    if (job->status == EE_UI_CVR_OK)
    {
        cvr_window_new(job->app, job->out, job->png != NULL ? &job->snap : NULL);
    }
    else
    {
        if (job->status == EE_UI_CVR_ERROR)
        {
            fprintf(stderr, "cvr: %s\n", job->err);
        }
        if (job->png != NULL)
        {
            g_application_quit(G_APPLICATION(job->app));
        }
        else if (job->status == EE_UI_CVR_ERROR)
        {
            alert(job->parent, job->err, NULL);
        }
    }
    g_strfreev(job->paths);
    g_free(job->png);
    g_object_unref(job->parent);
    g_free(job);
    return G_SOURCE_REMOVE;
}

static gpointer load_worker(gpointer user)
{
    CvrLoad *job = (CvrLoad *)user;
    job->status = EeUiCvr_Load((const char *const *)job->paths,
                               job->n,
                               on_progress,
                               job,
                               &job->cancel,
                               &job->out,
                               job->err,
                               sizeof(job->err));
    g_idle_add(load_done, job);
    return NULL;
}

static void on_cancel(GtkButton *button, gpointer user)
{
    ((CvrLoad *)user)->cancel = 1;
    gtk_widget_set_sensitive(GTK_WIDGET(button), FALSE);
}

void ee_gtk_open_cvr(GtkApplication *app,
                     GtkWindow *parent,
                     GPtrArray *paths,
                     const EeGtkCvrSnapshot *snap)
{
    CvrLoad *job;
    GtkWidget *box, *label, *cancel;
    guint i;
    if (paths == NULL || paths->len == 0)
    {
        return;
    }
    job = g_new0(CvrLoad, 1);
    job->app = app;
    job->parent = GTK_WINDOW(g_object_ref(parent));
    job->n = paths->len;
    job->paths = g_new0(char *, paths->len + 1);
    for (i = 0; i < paths->len; i++)
    {
        job->paths[i] = g_strdup((const char *)g_ptr_array_index(paths, i));
    }
    if (snap != NULL && snap->png != NULL)
    {
        job->snap = *snap;
        job->png = g_strdup(snap->png);
        job->snap.png = job->png;
    }
    job->status = EE_UI_CVR_ERROR;
    job->started = g_get_monotonic_time();

    /* Windows' "Loading Cast Vote Records": the words, the records read, a bar and Cancel,
     * modal over the window */
    job->progress = GTK_WINDOW(gtk_window_new());
    gtk_window_set_title(job->progress, "Loading Cast Vote Records");
    gtk_window_set_transient_for(job->progress, parent);
    gtk_window_set_modal(job->progress, TRUE);
    gtk_window_set_deletable(job->progress, FALSE);
    gtk_window_set_resizable(job->progress, FALSE);
    box = gtk_box_new(GTK_ORIENTATION_VERTICAL, 10);
    gtk_widget_set_margin_start(box, 16);
    gtk_widget_set_margin_end(box, 16);
    gtk_widget_set_margin_top(box, 16);
    gtk_widget_set_margin_bottom(box, 16);
    label = gtk_label_new("Loading Cast Vote Records\xE2\x80\xA6");
    gtk_label_set_xalign(GTK_LABEL(label), 0.0f);
    job->count_label = GTK_LABEL(gtk_label_new("0 ballot records"));
    gtk_label_set_xalign(job->count_label, 0.0f);
    job->bar = GTK_PROGRESS_BAR(gtk_progress_bar_new());
    gtk_widget_set_size_request(GTK_WIDGET(job->bar), 320, -1);
    cancel = gtk_button_new_with_label("Cancel");
    gtk_widget_set_halign(cancel, GTK_ALIGN_END);
    g_signal_connect(cancel, "clicked", G_CALLBACK(on_cancel), job);
    gtk_box_append(GTK_BOX(box), label);
    gtk_box_append(GTK_BOX(box), GTK_WIDGET(job->count_label));
    gtk_box_append(GTK_BOX(box), GTK_WIDGET(job->bar));
    gtk_box_append(GTK_BOX(box), cancel);
    gtk_window_set_child(job->progress, box);
    gtk_window_present(job->progress);
    job->timer = g_timeout_add(100, show_progress, job);
    job->thread = g_thread_new("ee-cvr", load_worker, job);
}

static void on_cvr_chosen(GObject *source, GAsyncResult *result, gpointer user)
{
    GtkWindow *parent = GTK_WINDOW(user);
    GListModel *files = gtk_file_dialog_open_multiple_finish(GTK_FILE_DIALOG(source), result, NULL);
    GPtrArray *paths;
    guint i, n;
    if (files != NULL)
    {
        paths = g_ptr_array_new_with_free_func(g_free);
        n = g_list_model_get_n_items(files);
        for (i = 0; i < n; i++)
        {
            GFile *f = g_list_model_get_item(files, i);
            char *path = g_file_get_path(f);
            if (path != NULL)
            {
                g_ptr_array_add(paths, path);
            }
            g_object_unref(f);
        }
        g_object_unref(files);
        if (paths->len > 0)
        {
            ee_gtk_open_cvr(gtk_window_get_application(parent), parent, paths, NULL);
        }
        g_ptr_array_unref(paths);
    }
    g_object_unref(parent);
}

static GtkFileFilter *file_filter(const char *name, const char *const *suffixes, size_t n)
{
    GtkFileFilter *f = gtk_file_filter_new();
    size_t i;
    gtk_file_filter_set_name(f, name);
    for (i = 0; i < n; i++)
    {
        gtk_file_filter_add_suffix(f, suffixes[i]);
    }
    return f;
}

/* File > Open Cast Vote Records...: one or more files, Windows' types */
void ee_gtk_choose_cvr(GtkApplication *app, GtkWindow *parent)
{
    static const char *const all_types[] = {"xlsx", "csv", "tsv", "txt", "zip", "pdf"};
    static const char *const hart_types[] = {"zip", "pdf"};
    GtkFileDialog *d = gtk_file_dialog_new();
    GtkFileFilter *f[5];
    GListStore *filters = g_list_store_new(GTK_TYPE_FILE_FILTER);
    size_t i;
    (void)app;
    f[0] = file_filter("Cast Vote Records (*.xlsx;*.csv;*.tsv;*.txt;*.zip;*.pdf)", all_types, 6);
    f[1] = file_filter("ES&S (*.xlsx;*.csv;*.tsv;*.txt)", all_types, 4);
    f[2] = file_filter("Hart (*.zip;*.pdf)", hart_types, 2);
    f[3] = file_filter("Dominion (*.zip)", hart_types, 1);
    f[4] = gtk_file_filter_new();
    gtk_file_filter_set_name(f[4], "All files");
    gtk_file_filter_add_pattern(f[4], "*");
    for (i = 0; i < G_N_ELEMENTS(f); i++)
    {
        g_list_store_append(filters, f[i]);
        g_object_unref(f[i]);
    }
    gtk_file_dialog_set_title(d, "Open Cast Vote Records");
    gtk_file_dialog_set_filters(d, G_LIST_MODEL(filters));
    gtk_file_dialog_open_multiple(d, parent, NULL, on_cvr_chosen, g_object_ref(parent));
    g_object_unref(filters);
    g_object_unref(d);
}
