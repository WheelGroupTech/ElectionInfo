/**
 * @file cvr_window.c
 * @brief The CVR window in GTK 4, as Windows' (main.c, "Cast Vote Record viewer window" and
 *        "CVR loading"): File > Open Cast Vote Records... loads one vendor's files (ES&S, Hart,
 *        Dominion) behind a progress window with the ballot records read and Cancel, and opens a
 *        window of its own: every column of the files, a heading click to sort (again to
 *        reverse), Copy (Ctrl+C, or the right-click menu), File > Close Cast Vote Records,
 *        Filter... (Ctrl+L; the shared Filter window, Windows' CVR rules) and Reset Filter, and
 *        Windows' status line. The loader's note (a scanned Hart PDF's OCR) follows in a message.
 *        The rows come from the engine through ee_ui_cvr.h (plain C).
 */

#include "app_gtk.h"
#include "ee_ui_cvr.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct CvrWindow
{
    GtkApplication *app;
    GtkWindow *window;
    EeUiCvr *cvr;
    EeRows *rows;
    GtkColumnView *view;
    GtkLabel *status;
    GtkWidget *menu;       /* the right-click menu while it is open */
    FilterDialog *filter;  /* the Filter window while it is open */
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

/* the right-click menu, as on Windows: Copy (the row clicked selected first; Export
 * Selected... comes with the export) */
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
/* The window                                                                 */
/* -------------------------------------------------------------------------- */

static void on_destroy(GtkWidget *widget, gpointer user)
{
    CvrWindow *cw = (CvrWindow *)user;
    (void)widget;
    cw->closed = TRUE;
    if (cw->menu != NULL)
    {
        gtk_widget_unparent(cw->menu);
        cw->menu = NULL;
    }
    cvr_unref(cw);
}

static gboolean snapshot_png(gpointer user);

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
    if (s->sort >= 0 && (uint32_t)s->sort < EeUiCvr_Columns(cw->cvr))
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
    if (s->filter_window || s->load_filter != NULL || s->export_filter != NULL)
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
    GtkWindow *target = cw->filter != NULL ? ee_gtk_filter_window_widget(cw->filter) : cw->window;
    int wrote = cw->closed ? -1 : ee_gtk_window_png(target, cw->snap_png);
    if (wrote == 0 && ++cw->snap_tries < 15)
    {
        return G_SOURCE_CONTINUE;
    }
    if (wrote == 0)
    {
        fprintf(stderr, "nothing to write: the window has not drawn\n");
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
        {"close", action_close, NULL, NULL, NULL, {0}},
        {"quit", action_quit, NULL, NULL, NULL, {0}},
        {"copy", action_copy, NULL, NULL, NULL, {0}},
        {"about", action_about, NULL, NULL, NULL, {0}},
        {"filter", action_filter, NULL, NULL, NULL, {0}},
        {"reset-filter", action_reset_filter, NULL, NULL, NULL, {0}},
    };
    const char *open_accels[] = {"<Control>o", NULL}, *close_accels[] = {"<Control>w", NULL},
               *quit_accels[] = {"<Control>q", NULL}, *copy_accels[] = {"<Control>c", NULL},
               *filter_accels[] = {"<Control>l", NULL};
    CvrWindow *cw = g_new0(CvrWindow, 1);
    GMenu *menu = g_menu_new(), *file = g_menu_new(), *edit = g_menu_new(), *filt = g_menu_new(),
          *help = g_menu_new();
    GtkWidget *header = gtk_header_bar_new(), *menu_button = gtk_menu_button_new();
    GtkWidget *box = gtk_box_new(GTK_ORIENTATION_VERTICAL, 0), *scroll = gtk_scrolled_window_new();

    cw->app = app;
    cw->cvr = cvr;
    cw->refs = 1;
    if (snap != NULL && snap->png != NULL)
    {
        cw->snap = *snap;
        cw->snap_png = g_strdup(snap->png);
    }
    cw->window = GTK_WINDOW(gtk_application_window_new(app));
    g_object_set_data(G_OBJECT(cw->window), "ee-cvr-window", cw);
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

    /* the menu: Windows' File, Edit and Filter (its Reports, Compare and Help come with their
     * steps) */
    g_menu_append(file, "Open Voter List\xE2\x80\xA6", "win.open");
    g_menu_append(file, "Open Cast Vote Records\xE2\x80\xA6", "win.open-cvr");
    g_menu_append(file, "Open Voter Roster\xE2\x80\xA6", "win.open-roster");
    g_menu_append(file, "Open Election Results\xE2\x80\xA6", "win.open-results");
    g_menu_append(file, "Close Cast Vote Records", "win.close");
    g_menu_append(file, "Quit", "win.quit");
    g_menu_append(edit, "Copy", "win.copy");
    g_menu_append(filt, "Filter\xE2\x80\xA6", "win.filter");
    g_menu_append(filt, "Reset Filter", "win.reset-filter");
    g_menu_append(help, "About Election Explorer", "win.about");
    g_menu_append_section(menu, NULL, G_MENU_MODEL(file));
    g_menu_append_section(menu, NULL, G_MENU_MODEL(edit));
    g_menu_append_section(menu, NULL, G_MENU_MODEL(filt));
    g_menu_append_section(menu, NULL, G_MENU_MODEL(help));
    gtk_menu_button_set_menu_model(GTK_MENU_BUTTON(menu_button), G_MENU_MODEL(menu));
    gtk_menu_button_set_icon_name(GTK_MENU_BUTTON(menu_button), "open-menu-symbolic");
    gtk_header_bar_pack_end(GTK_HEADER_BAR(header), menu_button);
    gtk_window_set_titlebar(cw->window, header);
    g_object_unref(menu);
    g_object_unref(file);
    g_object_unref(edit);
    g_object_unref(filt);
    g_object_unref(help);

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
