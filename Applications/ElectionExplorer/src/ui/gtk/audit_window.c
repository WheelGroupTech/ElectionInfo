/**
 * @file audit_window.c
 * @brief The Audit Log window in GTK 4, as Windows' (main.c, "Audit Log window (1.6)"): File >
 *        Open Audit Logs... loads ES&S and Hart audit log PDFs (and reloadable exports) behind a
 *        progress window with Cancel, and each election opens a window of its own: the Events
 *        view (the logs merged, or one copy as printed: View > Log, View > Copy) and the Ballot
 *        Batches view (Hart: vDrive Reads), a heading click to sort (again to reverse), View >
 *        Reset View, Copy (Ctrl+C, or the right-click menu), Go to Event from a batch (a
 *        double-click or the right-click menu), File > Close Audit Logs, Filter > Filter...
 *        (Ctrl+L; the shared Filter window with Windows' audit rules: is / is not, contains /
 *        does not contain, on or after / before) and Reset Filter, Windows' reports (a window
 *        each), File > Export... (the displayed view or reloadable) and Export Selected...,
 *        Edit > Options... (the zoom, Hart's test words), and Windows' status line in two
 *        parts. The rows come from the engine through ee_ui_audit.h (plain C).
 */

#include "app_gtk.h"
#include "ee_ui_audit.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct AudOptionsWin AudOptionsWin;

typedef struct AuditWindow
{
    GtkApplication *app;
    GtkWindow *window;
    EeUiAudit *aud;
    EeRows *rows;
    GtkColumnView *view;
    GtkLabel *status;        /* Windows' status bar, part 1 */
    GtkLabel *selection;     /* part 2: where the focused row comes from */
    GtkWidget *menu;         /* the right-click menu while it is open */
    GMenu *copy_menu;        /* View > Copy: the copies */
    FilterDialog *filter;    /* the Filter window while it is open */
    AudOptionsWin *options;  /* the Options window while it is open */
    GMenu *compare_menu;     /* the menu's Compare section: the CVR and results windows */
    guint serial;            /* the Compare menus' name for the window */
    GtkWindow *layout_win;   /* File > Export...'s layout window while it is open */
    int zoom;                /* the list's text size (the saved zoom; Options change it) */
    long focus;              /* the row the second part names, or -1 */
    gboolean rebuilding;     /* the arrow being set: ignore the sorter */
    gboolean closed;         /* the window is gone (the struct stays while refs remain) */
    int refs;
    EeGtkAuditSnapshot snap; /* --snapshot (snap.png NULL: none) */
    char *snap_png;
    char *snap_log;
    char *snap_export; /* --export */
    char *snap_reload; /* --export-reloadable */
    char *snap_words;  /* --test-words */
    char *snap_check;  /* --check-counts */
    int snap_tries;
    /* the report windows open (EE_UI_AUDREP_*) */
    struct AuditReportWin *reps[EE_UI_AUDREP_COUNT];
} AuditWindow;

static void audit_unref(AuditWindow *aw)
{
    if (--aw->refs == 0)
    {
        EeUiAudit_Free(aw->aud);
        g_clear_object(&aw->rows);
        g_clear_object(&aw->copy_menu);
        g_clear_object(&aw->compare_menu);
        g_free(aw->snap_png);
        g_free(aw->snap_log);
        g_free(aw->snap_export);
        g_free(aw->snap_reload);
        g_free(aw->snap_words);
        g_free(aw->snap_check);
        g_free(aw);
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

/* the list's look: Windows' bold red for an event the final copy lacks, grey for a batch that no
 * longer counts, the reports' bold, red and grey, and each zoom a class ("audit-zoom-125": a
 * window's and its reports' text size, as Windows' Options set it for that window) */
static void add_audit_css(GdkDisplay *display)
{
    static GtkCssProvider *css;
    GString *text;
    int z;
    if (css != NULL)
    {
        return;
    }
    css = gtk_css_provider_new();
    gtk_style_context_add_provider_for_display(display,
                                               GTK_STYLE_PROVIDER(css),
                                               GTK_STYLE_PROVIDER_PRIORITY_APPLICATION);
    text = g_string_new(
        "columnview.audit-list row:not(:selected) label.audit-lacking { color: rgb(192, 0, 0); }\n"
        "label.audit-lacking { font-weight: bold; }\n"
        "columnview.audit-list row:not(:selected) label.audit-grey { color: rgb(128, 128, 128); }\n"
        /* (the reports' rows: Windows' bold, red and grey) */
        "label.audrep-bold { font-weight: bold; }\n"
        "columnview.audit-list row:not(:selected) label.audrep-red { color: rgb(192, 0, 0); }\n"
        "columnview.audit-list row:not(:selected) label.audrep-grey { color: rgb(128, 128, 128); }\n");
    for (z = EE_UI_ZOOM_MIN; z <= EE_UI_ZOOM_MAX; z++)
    {
        g_string_append_printf(text, "columnview.audit-zoom-%d { font-size: %d%%; }\n", z, z);
    }
    gtk_css_provider_load_from_string(css, text->str);
    g_string_free(text, TRUE);
}

/* -------------------------------------------------------------------------- */
/* The menus' check marks (Windows' WM_INITMENUPOPUP)                         */
/* -------------------------------------------------------------------------- */

static const int k_log_kinds[] = {0, 1, 2, 3, 4, 5, 6}; /* (All, then EE_AUDIT_* kinds) */

static void set_state(AuditWindow *aw, const char *name, gboolean on)
{
    GAction *a = g_action_map_lookup_action(G_ACTION_MAP(aw->window), name);
    if (a != NULL)
    {
        g_simple_action_set_state(G_SIMPLE_ACTION(a), g_variant_new_boolean(on));
    }
}

static void set_enabled(AuditWindow *aw, const char *name, gboolean on)
{
    GAction *a = g_action_map_lookup_action(G_ACTION_MAP(aw->window), name);
    if (a != NULL)
    {
        g_simple_action_set_enabled(G_SIMPLE_ACTION(a), on);
    }
}

static void sync_menus(AuditWindow *aw)
{
    uint32_t i, n = EeUiAudit_CopyItems(aw->aud);
    size_t k;
    set_state(aw, "view-events", EeUiAudit_View(aw->aud) == EE_UI_AUDIT_EVENTS);
    set_state(aw, "view-batches", EeUiAudit_View(aw->aud) == EE_UI_AUDIT_BATCHES);
    set_enabled(aw, "view-batches", EeUiAudit_HasBatches(aw->aud));
    for (k = 0; k < G_N_ELEMENTS(k_log_kinds); k++)
    {
        char name[32];
        g_snprintf(name, sizeof(name), "log-%d", k_log_kinds[k]);
        set_state(aw, name, EeUiAudit_LogItemChecked(aw->aud, k_log_kinds[k]));
        set_enabled(aw, name, EeUiAudit_LogItemEnabled(aw->aud, k_log_kinds[k]));
    }
    set_state(aw, "copy-merged", EeUiAudit_CopyItemChecked(aw->aud, -1));
    for (i = 0; i < n; i++)
    {
        char name[32];
        g_snprintf(name, sizeof(name), "copy-%u", i);
        set_state(aw, name, EeUiAudit_CopyItemChecked(aw->aud, (int)i));
    }
    set_enabled(aw, "reset-view", EeUiAudit_IsSorted(aw->aud));
    set_enabled(aw, "reset-filter", EeUiAudit_RuleCount(aw->aud) > 0); /* (as on Windows) */
    set_enabled(aw, "select-session", EeUiAudit_Session(aw->aud) >= 0);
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

/* the heading's arrow where the bridge has sorted (none for printed order) */
static void show_sort_arrow(AuditWindow *aw)
{
    int asc = 1, col = EeUiAudit_SortColumn(aw->aud, &asc);
    GtkColumnViewColumn *c =
        col >= 0 ? g_list_model_get_item(gtk_column_view_get_columns(aw->view), (guint)col) : NULL;
    aw->rebuilding = TRUE;
    gtk_column_view_sort_by_column(aw->view, NULL, GTK_SORT_ASCENDING);
    if (c != NULL)
    {
        gtk_column_view_sort_by_column(aw->view, c, asc ? GTK_SORT_ASCENDING : GTK_SORT_DESCENDING);
        g_object_unref(c);
    }
    aw->rebuilding = FALSE;
}

static void show_selection(AuditWindow *aw, long row)
{
    aw->focus = row;
    gtk_label_set_text(aw->selection, EeUiAudit_SelectionText(aw->aud, row));
}

/* the rows again in the bridge's (new) order, the status line and the menus */
static void rows_changed(AuditWindow *aw)
{
    guint before = aw->rows->count, after = EeUiAudit_Rows(aw->aud);
    gtk_selection_model_unselect_all(gtk_column_view_get_model(aw->view));
    aw->rows->count = after;
    g_list_model_items_changed(G_LIST_MODEL(aw->rows), 0, before, after);
    gtk_label_set_text(aw->status, EeUiAudit_StatusText(aw->aud));
    show_selection(aw, -1);
    sync_menus(aw);
}

/* a heading clicked: Windows' order (the same column again turns it around), one arrow only */
static void on_sorter_changed(GtkSorter *sorter, GtkSorterChange change, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    GtkColumnViewColumn *col;
    (void)change;
    if (aw->rebuilding || aw->closed)
    {
        return;
    }
    col = gtk_column_view_sorter_get_primary_sort_column(GTK_COLUMN_VIEW_SORTER(sorter));
    if (col == NULL)
    {
        return;
    }
    EeUiAudit_ClickHeading(aw->aud, GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(col), "column")));
    show_sort_arrow(aw);
    rows_changed(aw);
}

/* the second part of the status line follows the row last selected (Windows' focused row) */
static void on_selection_changed(GtkSelectionModel *model, guint position, guint n, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    guint i;
    long row = -1;
    if (aw->closed)
    {
        return;
    }
    for (i = position; i < position + n && i < aw->rows->count; i++)
    {
        if (gtk_selection_model_is_selected(model, i))
        {
            row = (long)i;
            break;
        }
    }
    if (row < 0 && aw->focus >= 0 && (guint)aw->focus < aw->rows->count &&
        gtk_selection_model_is_selected(model, (guint)aw->focus))
    {
        row = aw->focus; /* (still selected) */
    }
    if (row < 0)
    {
        GtkBitset *set = gtk_selection_model_get_selection(model);
        if (!gtk_bitset_is_empty(set))
        {
            row = (long)gtk_bitset_get_minimum(set);
        }
        gtk_bitset_unref(set);
    }
    show_selection(aw, row);
}

static void copy_selection(AuditWindow *aw)
{
    guint n = 0;
    uint32_t *rows = view_selection(aw->view, aw->rows->count, &n);
    char *text = n > 0 ? EeUiAudit_CopyText(aw->aud, rows, n) : NULL;
    if (text != NULL)
    {
        gdk_clipboard_set_text(gtk_widget_get_clipboard(GTK_WIDGET(aw->window)), text);
        free(text);
    }
    g_free(rows);
}

static void build_columns(AuditWindow *aw);
static void show_event(AuditWindow *aw, long at, int hidden);

/* Go to Event (Windows' Aud_GotoBatchEvent): the merged Events view, the batch's commit
 * selected and shown */
static void goto_event(AuditWindow *aw, guint row)
{
    int hidden = 0;
    long at;
    if (!EeUiAudit_RowIsBatch(aw->aud, row))
    {
        return;
    }
    at = EeUiAudit_GotoEvent(aw->aud, row, &hidden);
    show_event(aw, at, hidden);
}

/* the Events view after a Go to Event: row @p at selected and shown, the window in front (or
 * Windows' message when the filter hides it) */
static void show_event(AuditWindow *aw, long at, int hidden)
{
    build_columns(aw);
    if (at >= 0)
    {
        gtk_column_view_scroll_to(aw->view,
                                  (guint)at,
                                  NULL,
                                  GTK_LIST_SCROLL_SELECT | GTK_LIST_SCROLL_FOCUS,
                                  NULL);
        show_selection(aw, at);
    }
    gtk_window_present(aw->window);
    if (at < 0 && hidden)
    {
        alert(aw->window,
              "The filter hides this event. Filter \xE2\x86\x92 Reset Filter shows every event.",
              NULL);
    }
}

/* a double-click on a batch: Go to Event, as on Windows */
static void on_activate(GtkColumnView *view, guint position, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    (void)view;
    if (!aw->closed && EeUiAudit_View(aw->aud) == EE_UI_AUDIT_BATCHES)
    {
        goto_event(aw, position);
    }
}

static gboolean drop_menu(gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    if (!aw->closed && aw->menu != NULL && !gtk_widget_get_visible(aw->menu))
    {
        gtk_widget_unparent(aw->menu);
        aw->menu = NULL;
    }
    audit_unref(aw);
    return G_SOURCE_REMOVE;
}

static void on_menu_closed(GtkPopover *popover, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    (void)popover;
    aw->refs++;
    g_idle_add(drop_menu, aw); /* (later: the menu's action runs after "closed") */
}

/* the right-click menu, as on Windows: Copy; Export Selected...; Go to Event on a batch (the row
 * clicked selected first) */
static void on_right_click(GtkGestureClick *g, int n_press, double x, double y, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    GtkWidget *label = gtk_event_controller_get_widget(GTK_EVENT_CONTROLLER(g));
    GtkSelectionModel *model = gtk_column_view_get_model(aw->view);
    guint row = GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(label), "row"));
    GMenu *menu, *section;
    graphene_point_t at;
    (void)n_press;
    if (aw->closed || row >= aw->rows->count)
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
    if (EeUiAudit_RowIsBatch(aw->aud, row))
    {
        GMenuItem *item = g_menu_item_new("Go to Event", NULL);
        g_menu_item_set_action_and_target_value(item, "win.goto-event", g_variant_new_uint32(row));
        section = g_menu_new();
        g_menu_append_item(section, item);
        g_object_unref(item);
        menu_section(menu, section);
    }
    if (aw->menu != NULL)
    {
        gtk_widget_unparent(aw->menu);
    }
    aw->menu = gtk_popover_menu_new_from_model(G_MENU_MODEL(menu));
    gtk_widget_set_parent(aw->menu, GTK_WIDGET(aw->view));
    gtk_popover_set_has_arrow(GTK_POPOVER(aw->menu), FALSE);
    gtk_widget_set_halign(aw->menu, GTK_ALIGN_START);
    g_signal_connect(aw->menu, "closed", G_CALLBACK(on_menu_closed), aw);
    g_object_unref(menu);
    if (gtk_widget_compute_point(label,
                                 GTK_WIDGET(aw->view),
                                 &GRAPHENE_POINT_INIT((float)x, (float)y),
                                 &at))
    {
        GdkRectangle r = {(int)at.x, (int)at.y, 1, 1};
        gtk_popover_set_pointing_to(GTK_POPOVER(aw->menu), &r);
    }
    gtk_popover_popup(GTK_POPOVER(aw->menu));
    gtk_gesture_set_state(GTK_GESTURE(g), GTK_EVENT_SEQUENCE_CLAIMED);
}

static void cell_setup(GtkSignalListItemFactory *f, GtkListItem *item, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    GtkWidget *label = gtk_label_new(NULL);
    GtkGesture *click = gtk_gesture_click_new();
    gboolean right = GPOINTER_TO_INT(g_object_get_data(G_OBJECT(f), "right"));
    gtk_label_set_xalign(GTK_LABEL(label), right ? 1.0f : 0.0f);
    gtk_label_set_ellipsize(GTK_LABEL(label), PANGO_ELLIPSIZE_END);
    gtk_label_set_single_line_mode(GTK_LABEL(label), TRUE);
    gtk_gesture_single_set_button(GTK_GESTURE_SINGLE(click), GDK_BUTTON_SECONDARY);
    g_signal_connect(click, "pressed", G_CALLBACK(on_right_click), aw);
    gtk_widget_add_controller(label, GTK_EVENT_CONTROLLER(click));
    gtk_list_item_set_child(item, label);
}

static void cell_bind(GtkSignalListItemFactory *f, GtkListItem *item, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    EeRow *row = EE_ROW(gtk_list_item_get_item(item));
    GtkWidget *label = gtk_list_item_get_child(item);
    guint c = GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(f), "column"));
    int style = EeUiAudit_RowStyle(aw->aud, row->index);
    char cell[2048];
    g_object_set_data(G_OBJECT(label), "row", GUINT_TO_POINTER(row->index));
    gtk_label_set_text(GTK_LABEL(label),
                       EeUiAudit_Cell(aw->aud, row->index, c, cell, sizeof(cell)));
    if (style == EE_UI_AUDIT_ROW_LACKING)
    {
        gtk_widget_add_css_class(label, "audit-lacking");
    }
    else
    {
        gtk_widget_remove_css_class(label, "audit-lacking");
    }
    if (style == EE_UI_AUDIT_ROW_GREY)
    {
        gtk_widget_add_css_class(label, "audit-grey");
    }
    else
    {
        gtk_widget_remove_css_class(label, "audit-grey");
    }
}

/* the view's columns at Windows' widths for the zoom (wider when the heading needs it), made
 * again for each view, its rows, the arrow and the status line */
static void build_columns(AuditWindow *aw)
{
    GListModel *cols = gtk_column_view_get_columns(aw->view);
    GtkSelectionModel *sel;
    uint32_t c, nc = EeUiAudit_Columns(aw->aud);
    aw->rebuilding = TRUE;
    while (g_list_model_get_n_items(cols) > 0)
    {
        GtkColumnViewColumn *col = g_list_model_get_item(cols, 0);
        gtk_column_view_remove_column(aw->view, col);
        g_object_unref(col);
    }
    aw->rebuilding = FALSE;
    for (c = 0; c < nc; c++)
    {
        const char *title = EeUiAudit_ColumnTitle(aw->aud, c);
        GtkListItemFactory *f = gtk_signal_list_item_factory_new();
        GtkColumnViewColumn *col;
        GtkSorter *sorter;
        int width = EeUiAudit_ColumnWidth(aw->aud, c) * aw->zoom / 100;
        /* (the heading in bold, and the arrow) */
        int need = text_width(GTK_WIDGET(aw->window), title) * 11 / 10 * aw->zoom / 100 + 40;
        const char *fit = EeUiAudit_ColumnFit(aw->aud, c);
        /* (GTK's font is wider; a bold red row's text a tenth wider again) */
        int fit_w = fit != NULL ? text_width(GTK_WIDGET(aw->window), fit) * 11 / 10 : 0;
        if (fit != NULL && (fit_w + 16) * aw->zoom / 100 > need)
        {
            need = (fit_w + 16) * aw->zoom / 100;
        }
        width = need > width ? need : width;
        g_object_set_data(G_OBJECT(f), "column", GUINT_TO_POINTER((guint)c));
        g_object_set_data(G_OBJECT(f), "right", GINT_TO_POINTER(EeUiAudit_ColumnRight(aw->aud, c)));
        g_signal_connect(f, "setup", G_CALLBACK(cell_setup), aw);
        g_signal_connect(f, "bind", G_CALLBACK(cell_bind), aw);
        col = gtk_column_view_column_new(title, f);
        g_object_set_data(G_OBJECT(col), "column", GUINT_TO_POINTER((guint)c));
        gtk_column_view_column_set_resizable(col, TRUE);
        gtk_column_view_column_set_fixed_width(col, width);
        sorter = GTK_SORTER(gtk_custom_sorter_new(no_compare, NULL, NULL));
        gtk_column_view_column_set_sorter(col, sorter);
        g_object_unref(sorter);
        gtk_column_view_append_column(aw->view, col);
        g_object_unref(col);
    }
    g_clear_object(&aw->rows);
    aw->rows = ee_rows_new(EeUiAudit_Rows(aw->aud));
    sel = GTK_SELECTION_MODEL(gtk_multi_selection_new(G_LIST_MODEL(g_object_ref(aw->rows))));
    g_signal_connect(sel, "selection-changed", G_CALLBACK(on_selection_changed), aw);
    gtk_column_view_set_model(aw->view, sel);
    g_object_unref(sel);
    show_sort_arrow(aw);
    gtk_label_set_text(aw->status, EeUiAudit_StatusText(aw->aud));
    show_selection(aw, -1);
    sync_menus(aw);
}

/* -------------------------------------------------------------------------- */
/* Commands                                                                   */
/* -------------------------------------------------------------------------- */

static void action_open(GSimpleAction *action, GVariant *param, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    (void)action;
    (void)param;
    ee_gtk_choose_voter_list(aw->app, aw->window);
}

static void action_open_cvr(GSimpleAction *action, GVariant *param, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    (void)action;
    (void)param;
    ee_gtk_choose_cvr(aw->app, aw->window);
}

static void action_open_roster(GSimpleAction *action, GVariant *param, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    (void)action;
    (void)param;
    ee_gtk_choose_roster(aw->app, aw->window);
}

static void action_open_results(GSimpleAction *action, GVariant *param, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    (void)action;
    (void)param;
    ee_gtk_choose_results(aw->app, aw->window);
}

static void action_open_audit(GSimpleAction *action, GVariant *param, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    (void)action;
    (void)param;
    ee_gtk_choose_audit(aw->app, aw->window);
}

static void action_close(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    gtk_window_close(((AuditWindow *)user)->window);
}

static void action_quit(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    g_application_quit(G_APPLICATION(((AuditWindow *)user)->app));
}

static void action_copy(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    copy_selection((AuditWindow *)user);
}

static void action_about(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    ee_gtk_show_about(((AuditWindow *)user)->window);
}

/* Help > <topic> (Windows' App_ShowHelpTopicOn) */
static void action_help(GSimpleAction *action, GVariant *param, gpointer user)
{
    AuditWindow *w = (AuditWindow *)user;
    (void)action;
    ee_gtk_show_help(w->window, EE_UI_HELP_AUDIT, g_variant_get_uint32(param));
}

/* View > Events, Ballot Batches (Hart: vDrive Reads) */
static void action_view(GSimpleAction *action, GVariant *param, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    int view = strcmp(g_action_get_name(G_ACTION(action)), "view-batches") == 0
                   ? EE_UI_AUDIT_BATCHES
                   : EE_UI_AUDIT_EVENTS;
    (void)param;
    if (aw->closed)
    {
        return;
    }
    if (EeUiAudit_SetView(aw->aud, view))
    {
        build_columns(aw);
    }
    sync_menus(aw);
}

/* View > Log > All, Election, Admin, VerityCount, ... */
static void action_log(GSimpleAction *action, GVariant *param, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    (void)param;
    if (aw->closed)
    {
        return;
    }
    EeUiAudit_ShowLog(aw->aud, atoi(g_action_get_name(G_ACTION(action)) + 4)); /* "log-<kind>" */
    build_columns(aw);
}

/* View > Copy > All Copies Merged, or one copy as printed */
static void action_copy_shown(GSimpleAction *action, GVariant *param, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    const char *name = g_action_get_name(G_ACTION(action));
    (void)param;
    if (aw->closed)
    {
        return;
    }
    EeUiAudit_ShowCopy(aw->aud,
                       strcmp(name, "copy-merged") == 0 ? -1 : atoi(name + 5)); /* "copy-<i>" */
    build_columns(aw);
}

/* View > Reset View: printed order */
static void action_reset_view(GSimpleAction *action, GVariant *param, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    (void)action;
    (void)param;
    if (aw->closed || !EeUiAudit_IsSorted(aw->aud))
    {
        return;
    }
    EeUiAudit_ResetView(aw->aud);
    show_sort_arrow(aw);
    rows_changed(aw);
}

static void action_goto_event(GSimpleAction *action, GVariant *param, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    (void)action;
    if (!aw->closed)
    {
        goto_event(aw, g_variant_get_uint32(param));
    }
}

/* -------------------------------------------------------------------------- */
/* Filter (Windows' "Election Explorer Audit Log Filter", the shared Filter    */
/* window of app_main.c)                                                      */
/* -------------------------------------------------------------------------- */

/* the rules applied (OK, Apply, Reset Filter): the rows shown, in the sort order */
static void set_rules(AuditWindow *aw, const EeUiRule *rules, uint32_t n)
{
    if (!EeUiAudit_SetRules(aw->aud, rules, n))
    {
        alert(aw->window, "Out of memory.", NULL);
    }
    rows_changed(aw);
}

static const char *filter_title(void *ctx, uint32_t column)
{
    (void)ctx;
    return EeUiAudit_FilterColumnTitle(column);
}

static unsigned filter_relations(void *ctx, uint32_t column)
{
    (void)ctx;
    return EeUiAudit_FilterRelations(column);
}

static const char *filter_relation_text(void *ctx, uint32_t column, int relation)
{
    (void)ctx;
    (void)column;
    return EeUiAudit_RelationText(relation);
}

static int filter_typed(void *ctx, uint32_t column)
{
    (void)ctx;
    return EeUiAudit_FilterTyped(column);
}

/* the column's values to choose from (a Timestamp's days: suggestions), or NULL to type one */
static char **filter_values(void *ctx, uint32_t column)
{
    uint32_t n = 0, i;
    char **vals = EeUiAudit_FilterValues(((AuditWindow *)ctx)->aud, column, &n);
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
    EeUiAudit_FreeValues(vals, n);
    return out;
}

static int filter_rule_is_valid(void *ctx, const EeUiRule *rule, char *why, size_t whycap)
{
    (void)ctx;
    return EeUiAudit_RuleIsValid(rule, why, whycap);
}

static void filter_apply(void *ctx, const EeUiRule *rules, uint32_t n)
{
    AuditWindow *aw = (AuditWindow *)ctx;
    if (!aw->closed)
    {
        set_rules(aw, rules, n);
    }
}

static void filter_file_name(void *ctx, char *out, size_t cap)
{
    EeUiAudit_FilterFileName(((AuditWindow *)ctx)->aud, out, cap);
}

static int filter_save(void *ctx,
                       const char *path,
                       const EeUiRule *rules,
                       uint32_t n,
                       char delim,
                       char *err,
                       size_t errcap)
{
    (void)ctx;
    return EeUiAudit_SaveFilter(path, rules, n, delim, err, errcap);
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
    (void)ctx;
    return EeUiAudit_LoadFilter(path, rules, n, msg, msgcap, detail, detailcap);
}

static void filter_closed(void *ctx)
{
    AuditWindow *aw = (AuditWindow *)ctx;
    aw->filter = NULL;
    audit_unref(aw);
}

/* Filter > Filter... (Ctrl+L): Windows' "Election Explorer Audit Log Filter" */
static void show_filter(AuditWindow *aw)
{
    EeGtkFilterHost host;
    EeUiRule *rules;
    uint32_t i, n = EeUiAudit_RuleCount(aw->aud);
    if (aw->filter != NULL)
    {
        gtk_window_present(ee_gtk_filter_window_widget(aw->filter));
        return;
    }
    memset(&host, 0, sizeof(host));
    host.title = "Election Explorer Audit Log Filter";
    host.prompt = "Show events (and ballot batches) matching these conditions:";
    host.ncols = EE_UI_AUDF_COUNT;
    host.column_title = filter_title;
    host.relations = filter_relations;
    host.relation_text = filter_relation_text;
    host.typed = filter_typed;
    host.values = filter_values;
    host.rule_is_valid = filter_rule_is_valid;
    host.apply = filter_apply;
    host.file_name = filter_file_name;
    host.save = filter_save;
    host.load = filter_load;
    host.closed = filter_closed;
    host.ctx = aw;
    rules = g_new0(EeUiRule, n > 0 ? n : 1);
    for (i = 0; i < n; i++)
    {
        EeUiAudit_GetRule(aw->aud, i, &rules[i]);
    }
    aw->refs++; /* (filter_closed) */
    aw->filter = ee_gtk_filter_window(aw->window, &host, rules, n);
    g_free(rules);
}

static void action_filter(GSimpleAction *action, GVariant *param, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    (void)action;
    (void)param;
    if (!aw->closed)
    {
        show_filter(aw);
    }
}

/* Filter > Reset Filter: every rule removed (grayed while there are none, as on Windows) */
static void action_reset_filter(GSimpleAction *action, GVariant *param, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    (void)action;
    (void)param;
    if (!aw->closed)
    {
        set_rules(aw, NULL, 0);
    }
}

/* -------------------------------------------------------------------------- */
/* Reports (Windows' Copies Check, Ballot Accounting, L&A Testing Timeline,   */
/* Notable Events, Users and Workstations, and Compare's Ballot               */
/* Reconciliation: a window each, closed with the audit window)               */
/* -------------------------------------------------------------------------- */

typedef struct AuditReportWin
{
    AuditWindow *aw;
    EeUiAuditReport *rep;
    GtkWindow *win;
    GtkLabel *summary;   /* the lines above the table */
    GtkNotebook *tabs;   /* Ballot Accounting's, Notable Events' tabs (empty pages), or NULL */
    GtkColumnView *view;
    GtkWidget *menu;     /* the right-click menu while it is open */
    EeRows *rows;
    guint menu_row;      /* the row the right-click menu is for */
    gboolean rebuilding; /* columns being replaced, the arrow or tab set: ignore the signals */
    gboolean closed;
    int refs;            /* the window, and each menu still to finish */
} AuditReportWin;

static void report_build(AuditReportWin *rw);
static void set_zoom_class(GtkWidget *view, int zoom);
static void report_export(AuditReportWin *rw, gboolean selection);

static void report_unref(AuditReportWin *rw)
{
    if (--rw->refs == 0)
    {
        EeUiAuditReport_Free(rw->rep);
        g_clear_object(&rw->rows);
        audit_unref(rw->aw);
        g_free(rw);
    }
}

/* the heading's arrow where the report is sorted (none for built order) */
static void report_show_arrow(AuditReportWin *rw)
{
    int asc = 1, col = EeUiAuditReport_SortColumn(rw->rep, &asc);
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

/* a heading clicked: Windows' order (again turns it around; text A to Z, numbers most first) */
static void on_report_sorter_changed(GtkSorter *sorter, GtkSorterChange change, gpointer user)
{
    AuditReportWin *rw = (AuditReportWin *)user;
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
    EeUiAuditReport_ClickHeading(rw->rep,
                                 GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(col), "column")));
    report_show_arrow(rw);
    gtk_selection_model_unselect_all(gtk_column_view_get_model(rw->view));
    g_list_model_items_changed(G_LIST_MODEL(rw->rows), 0, n, n);
}

static void report_copy(AuditReportWin *rw)
{
    guint n = 0;
    uint32_t *rows = view_selection(rw->view, rw->rows->count, &n);
    char *text = n > 0 ? EeUiAuditReport_CopyText(rw->rep, rows, n) : NULL;
    if (text != NULL)
    {
        gdk_clipboard_set_text(gtk_widget_get_clipboard(GTK_WIDGET(rw->win)), text);
        free(text);
    }
    g_free(rows);
}

/* another session shown (Use This Session): the window's Ballot Batches and an open Ballot
 * Accounting follow (Windows' Aud_SetSession) */
static void session_changed(AuditWindow *aw)
{
    if (EeUiAudit_View(aw->aud) == EE_UI_AUDIT_BATCHES)
    {
        build_columns(aw);
    }
    else
    {
        gtk_label_set_text(aw->status, EeUiAudit_StatusText(aw->aud));
    }
    if (aw->reps[EE_UI_AUDREP_ACCT] != NULL)
    {
        EeUiAuditReport_Refresh(aw->reps[EE_UI_AUDREP_ACCT]->rep);
        report_build(aw->reps[EE_UI_AUDREP_ACCT]);
    }
}

/* a double-click, or the right-click menu's item (Windows' AudRep_Activate): Use This Session
 * on a Sessions row, Show Its Events on a notable category, Go to Event on a row of events */
static void report_activate(AuditReportWin *rw, guint row)
{
    AuditWindow *aw = rw->aw;
    int si = EeUiAuditReport_RowSession(rw->rep, row);
    int category = EeUiAuditReport_RowCategory(rw->rep, row);
    long key = EeUiAuditReport_RowEvent(rw->rep, row);
    if (aw->closed)
    {
        return;
    }
    if (si >= 0)
    {
        if (EeUiAudit_SetSession(aw->aud, si))
        {
            session_changed(aw);
        }
    }
    else if (category >= 0)
    {
        if (EeUiAuditReport_ShowCategory(rw->rep, category))
        {
            report_build(rw); /* (the Events tab) */
        }
    }
    else if (key >= 0)
    {
        int hidden = 0;
        long at = EeUiAudit_GotoReportEvent(aw->aud, key, &hidden);
        show_event(aw, at, hidden);
    }
}

static void on_report_activate(GtkColumnView *view, guint position, gpointer user)
{
    AuditReportWin *rw = (AuditReportWin *)user;
    (void)view;
    if (!rw->closed)
    {
        report_activate(rw, position);
    }
}

static void report_action(GSimpleAction *action, GVariant *param, gpointer user)
{
    AuditReportWin *rw = (AuditReportWin *)user;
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
    else if (strcmp(name, "activate") == 0)
    {
        report_activate(rw, rw->menu_row);
    }
    else if (strcmp(name, "export-selected") == 0 || strcmp(name, "export-all") == 0)
    {
        report_export(rw, strcmp(name, "export-selected") == 0);
    }
}

static gboolean report_drop_menu(gpointer user)
{
    AuditReportWin *rw = (AuditReportWin *)user;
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
    AuditReportWin *rw = (AuditReportWin *)user;
    (void)popover;
    rw->refs++;
    g_idle_add(report_drop_menu, rw); /* (later: the menu's action runs after "closed") */
}

/* the right-click menu, as on Windows: Copy; Export Selected..., Export All...; Use This Session
 * (grayed for the one shown), Show Its Events or Go to Event (the row clicked selected first) */
static void on_report_right_click(GtkGestureClick *g,
                                  int n_press,
                                  double x,
                                  double y,
                                  gpointer user)
{
    AuditReportWin *rw = (AuditReportWin *)user;
    GtkWidget *label = gtk_event_controller_get_widget(GTK_EVENT_CONTROLLER(g));
    GtkSelectionModel *model = gtk_column_view_get_model(rw->view);
    guint row = GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(label), "row"));
    GMenu *menu, *section;
    graphene_point_t at;
    const char *act;
    int on = 1;
    GAction *a;
    (void)n_press;
    if (rw->closed || row >= rw->rows->count)
    {
        return;
    }
    if (!gtk_selection_model_is_selected(model, row))
    {
        gtk_selection_model_select_item(model, row, TRUE);
    }
    rw->menu_row = row;
    menu = g_menu_new();
    section = g_menu_new();
    g_menu_append(section, "Copy", "report.copy");
    menu_section(menu, section);
    section = g_menu_new();
    g_menu_append(section, "Export Selected\xE2\x80\xA6", "report.export-selected");
    g_menu_append(section, "Export All\xE2\x80\xA6", "report.export-all");
    menu_section(menu, section);
    act = EeUiAuditReport_RowAction(rw->rep, row, &on);
    a = g_action_map_lookup_action(
        G_ACTION_MAP(g_object_get_data(G_OBJECT(rw->win), "report-actions")),
        "activate");
    if (a != NULL)
    {
        g_simple_action_set_enabled(G_SIMPLE_ACTION(a), on);
    }
    if (act != NULL)
    {
        section = g_menu_new();
        g_menu_append(section, act, "report.activate");
        menu_section(menu, section);
    }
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
    AuditReportWin *rw = (AuditReportWin *)user;
    GtkWidget *label = gtk_label_new(NULL);
    GtkGesture *click = gtk_gesture_click_new();
    gboolean right = GPOINTER_TO_INT(g_object_get_data(G_OBJECT(f), "right"));
    gtk_label_set_xalign(GTK_LABEL(label), right ? 1.0f : 0.0f);
    gtk_label_set_ellipsize(GTK_LABEL(label), PANGO_ELLIPSIZE_END);
    gtk_label_set_single_line_mode(GTK_LABEL(label), TRUE);
    gtk_gesture_single_set_button(GTK_GESTURE_SINGLE(click), GDK_BUTTON_SECONDARY);
    g_signal_connect(click, "pressed", G_CALLBACK(on_report_right_click), rw);
    gtk_widget_add_controller(label, GTK_EVENT_CONTROLLER(click));
    gtk_list_item_set_child(item, label);
}

static void set_class(GtkWidget *w, const char *name, gboolean on)
{
    if (on)
    {
        gtk_widget_add_css_class(w, name);
    }
    else
    {
        gtk_widget_remove_css_class(w, name);
    }
}

static void report_cell_bind(GtkSignalListItemFactory *f, GtkListItem *item, gpointer user)
{
    AuditReportWin *rw = (AuditReportWin *)user;
    EeRow *row = EE_ROW(gtk_list_item_get_item(item));
    GtkWidget *label = gtk_list_item_get_child(item);
    guint c = GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(f), "column"));
    int style = EeUiAuditReport_RowStyle(rw->rep, row->index);
    g_object_set_data(G_OBJECT(label), "row", GUINT_TO_POINTER(row->index));
    gtk_label_set_text(GTK_LABEL(label), EeUiAuditReport_Cell(rw->rep, row->index, c));
    /* (Windows: bold for the final copy, the election session, totals and red rows) */
    set_class(label,
              "audrep-bold",
              (style & (EE_UI_AUDREP_BOLD | EE_UI_AUDREP_TOTAL | EE_UI_AUDREP_RED)) != 0);
    set_class(label, "audrep-red", (style & EE_UI_AUDREP_RED) != 0);
    set_class(label,
              "audrep-grey",
              (style & EE_UI_AUDREP_RED) == 0 && (style & EE_UI_AUDREP_GREY) != 0);
}

/* the report's summary, tab, columns at Windows' widths for the zoom (wider when the heading or
 * a time needs it), its rows and arrow */
static void report_build(AuditReportWin *rw)
{
    GListModel *cols = gtk_column_view_get_columns(rw->view);
    GtkSelectionModel *sel;
    int zoom = rw->aw->zoom;
    uint32_t c, nc = EeUiAuditReport_Columns(rw->rep);
    rw->rebuilding = TRUE;
    gtk_label_set_text(rw->summary, EeUiAuditReport_Summary(rw->rep));
    if (rw->tabs != NULL)
    {
        gtk_notebook_set_current_page(rw->tabs, EeUiAuditReport_Tab(rw->rep));
    }
    while (g_list_model_get_n_items(cols) > 0)
    {
        GtkColumnViewColumn *col = g_list_model_get_item(cols, 0);
        gtk_column_view_remove_column(rw->view, col);
        g_object_unref(col);
    }
    for (c = 0; c < nc; c++)
    {
        const char *title = EeUiAuditReport_ColumnTitle(rw->rep, c);
        const char *fit = EeUiAuditReport_ColumnFit(rw->rep, c);
        GtkListItemFactory *f = gtk_signal_list_item_factory_new();
        GtkColumnViewColumn *col;
        GtkSorter *sorter;
        int width = EeUiAuditReport_ColumnWidth(rw->rep, c) * zoom / 100;
        int need = text_width(GTK_WIDGET(rw->win), title) * 11 / 10 * zoom / 100 + 40;
        if (fit != NULL)
        {
            /* (GTK's font is wider; a bold row's about 15% wider again) */
            int fit_w = (text_width(GTK_WIDGET(rw->win), fit) * 23 / 20 + 16) * zoom / 100;
            need = fit_w > need ? fit_w : need;
        }
        g_object_set_data(G_OBJECT(f), "column", GUINT_TO_POINTER(c));
        g_object_set_data(G_OBJECT(f),
                          "right",
                          GINT_TO_POINTER(EeUiAuditReport_ColumnRight(rw->rep, c)));
        g_signal_connect(f, "setup", G_CALLBACK(report_cell_setup), rw);
        g_signal_connect(f, "bind", G_CALLBACK(report_cell_bind), rw);
        col = gtk_column_view_column_new(title, f);
        g_object_set_data(G_OBJECT(col), "column", GUINT_TO_POINTER(c));
        gtk_column_view_column_set_resizable(col, TRUE);
        gtk_column_view_column_set_fixed_width(col, need > width ? need : width);
        sorter = GTK_SORTER(gtk_custom_sorter_new(no_compare, NULL, NULL));
        gtk_column_view_column_set_sorter(col, sorter);
        g_object_unref(sorter);
        gtk_column_view_append_column(rw->view, col);
        g_object_unref(col);
    }
    g_clear_object(&rw->rows);
    rw->rows = ee_rows_new(EeUiAuditReport_Rows(rw->rep));
    sel = GTK_SELECTION_MODEL(gtk_multi_selection_new(G_LIST_MODEL(g_object_ref(rw->rows))));
    gtk_column_view_set_model(rw->view, sel);
    g_object_unref(sel);
    rw->rebuilding = FALSE;
    report_show_arrow(rw);
    gtk_window_set_title(rw->win, EeUiAuditReport_Title(rw->rep));
}

/* a Ballot Accounting or Notable Events tab chosen */
static void on_report_tab(GtkNotebook *nb, GtkWidget *page, guint num, gpointer user)
{
    AuditReportWin *rw = (AuditReportWin *)user;
    (void)nb;
    (void)page;
    if (!rw->rebuilding && !rw->closed && EeUiAuditReport_SetTab(rw->rep, (int)num))
    {
        report_build(rw);
    }
}

static void on_report_destroy(GtkWidget *widget, gpointer user)
{
    AuditReportWin *rw = (AuditReportWin *)user;
    int k;
    (void)widget;
    rw->closed = TRUE;
    if (rw->menu != NULL)
    {
        gtk_widget_unparent(rw->menu);
        rw->menu = NULL;
    }
    for (k = 0; k < EE_UI_AUDREP_COUNT; k++)
    {
        if (rw->aw->reps[k] == rw)
        {
            rw->aw->reps[k] = NULL;
        }
    }
    report_unref(rw);
}

/* a report's window, taking @p rep over: Windows' size, the summary above the table (Ballot
 * Accounting's or Notable Events' tabs between), not kept above the audit window */
/* the Window menu's facts (Windows' EeWin_Describe) */
static int audit_report_facts(gpointer data, const char **path, int64_t *records)
{
    AuditReportWin *rw = (AuditReportWin *)data;
    if (rw->closed)
    {
        return -1;
    }
    *path = EeUiAudit_Path(rw->aw->aud);
    *records = (int64_t)EeUiAuditReport_Rows(rw->rep);
    return EE_UI_WIN_REPORT;
}

static AuditReportWin *report_window_new(AuditWindow *aw, EeUiAuditReport *rep)
{
    static const GActionEntry actions[] = {
        {"copy", report_action, NULL, NULL, NULL, {0}},
        {"activate", report_action, NULL, NULL, NULL, {0}},
        {"export-selected", report_action, NULL, NULL, NULL, {0}},
        {"export-all", report_action, NULL, NULL, NULL, {0}},
    };
    AuditReportWin *rw = g_new0(AuditReportWin, 1);
    GSimpleActionGroup *group;
    GtkEventController *keys;
    GtkWidget *box, *scroll, *top;
    uint32_t t;
    rw->aw = aw;
    rw->rep = rep;
    rw->refs = 1;
    aw->refs++; /* (report_unref) */
    rw->win = GTK_WINDOW(gtk_window_new());
    ee_gtk_win_register(aw->app, rw->win, audit_report_facts, rw);
    group = g_simple_action_group_new();
    g_action_map_add_action_entries(G_ACTION_MAP(group), actions, G_N_ELEMENTS(actions), rw);
    gtk_widget_insert_action_group(GTK_WIDGET(rw->win), "report", G_ACTION_GROUP(group));
    g_object_set_data_full(G_OBJECT(rw->win), "report-actions", group, g_object_unref);
    keys = gtk_shortcut_controller_new();
    gtk_shortcut_controller_add_shortcut(
        GTK_SHORTCUT_CONTROLLER(keys),
        gtk_shortcut_new(gtk_keyval_trigger_new(GDK_KEY_c, GDK_CONTROL_MASK),
                         gtk_named_action_new("report.copy")));
    gtk_shortcut_controller_set_scope(GTK_SHORTCUT_CONTROLLER(keys), GTK_SHORTCUT_SCOPE_GLOBAL);
    gtk_widget_add_controller(GTK_WIDGET(rw->win), keys);

    /* the summary: Windows' read-only box above the table, at most a third of the window */
    rw->summary = GTK_LABEL(gtk_label_new(NULL));
    gtk_label_set_xalign(rw->summary, 0.0f);
    gtk_label_set_yalign(rw->summary, 0.0f);
    gtk_label_set_wrap(rw->summary, TRUE);
    gtk_label_set_selectable(rw->summary, TRUE);
    gtk_widget_set_focusable(GTK_WIDGET(rw->summary), FALSE); /* (the table has the focus) */
    gtk_widget_set_margin_start(GTK_WIDGET(rw->summary), 8);
    gtk_widget_set_margin_end(GTK_WIDGET(rw->summary), 8);
    gtk_widget_set_margin_top(GTK_WIDGET(rw->summary), 6);
    gtk_widget_set_margin_bottom(GTK_WIDGET(rw->summary), 6);
    top = gtk_scrolled_window_new();
    gtk_scrolled_window_set_policy(GTK_SCROLLED_WINDOW(top),
                                   GTK_POLICY_NEVER,
                                   GTK_POLICY_AUTOMATIC);
    gtk_scrolled_window_set_propagate_natural_height(GTK_SCROLLED_WINDOW(top), TRUE);
    gtk_scrolled_window_set_max_content_height(GTK_SCROLLED_WINDOW(top), 200);
    gtk_scrolled_window_set_child(GTK_SCROLLED_WINDOW(top), GTK_WIDGET(rw->summary));

    rw->view = GTK_COLUMN_VIEW(gtk_column_view_new(NULL));
    gtk_column_view_set_show_column_separators(rw->view, TRUE);
    gtk_column_view_set_show_row_separators(rw->view, TRUE); /* (Windows' grid lines) */
    gtk_column_view_set_reorderable(rw->view, FALSE);
    gtk_widget_add_css_class(GTK_WIDGET(rw->view), "data-table");
    gtk_widget_add_css_class(GTK_WIDGET(rw->view), "audit-list"); /* (the row colors) */
    set_zoom_class(GTK_WIDGET(rw->view), aw->zoom);
    g_signal_connect(gtk_column_view_get_sorter(rw->view),
                     "changed",
                     G_CALLBACK(on_report_sorter_changed),
                     rw);
    g_signal_connect(rw->view, "activate", G_CALLBACK(on_report_activate), rw);
    scroll = gtk_scrolled_window_new();
    gtk_scrolled_window_set_child(GTK_SCROLLED_WINDOW(scroll), GTK_WIDGET(rw->view));
    gtk_scrolled_window_set_policy(GTK_SCROLLED_WINDOW(scroll),
                                   GTK_POLICY_AUTOMATIC,
                                   GTK_POLICY_AUTOMATIC);
    gtk_widget_set_vexpand(scroll, TRUE);
    box = gtk_box_new(GTK_ORIENTATION_VERTICAL, 0);
    gtk_box_append(GTK_BOX(box), top);
    if (EeUiAuditReport_Tabs(rep) > 0)
    {
        /* (the tabs only: the table below is each tab's) */
        rw->tabs = GTK_NOTEBOOK(gtk_notebook_new());
        for (t = 0; t < EeUiAuditReport_Tabs(rep); t++)
        {
            gtk_notebook_append_page(rw->tabs,
                                     gtk_box_new(GTK_ORIENTATION_VERTICAL, 0),
                                     gtk_label_new(EeUiAuditReport_TabText(rep, t)));
        }
        gtk_notebook_set_show_border(rw->tabs, FALSE);
        g_signal_connect(rw->tabs, "switch-page", G_CALLBACK(on_report_tab), rw);
        gtk_box_append(GTK_BOX(box), GTK_WIDGET(rw->tabs));
    }
    gtk_box_append(GTK_BOX(box), scroll);
    gtk_window_set_child(rw->win, box);
    report_build(rw);
    gtk_window_set_default_size(rw->win,
                                EeUiAuditReport_WindowWidth(rep),
                                600); /* (Windows' size) */
    g_signal_connect(rw->win, "destroy", G_CALLBACK(on_report_destroy), rw);
    gtk_window_set_focus(rw->win, GTK_WIDGET(rw->view));
    gtk_window_present(rw->win);
    return rw;
}

/* Reports > <kind> (Windows' App_ShowAuditReport): its window, or the open one brought forward
 * (Ballot Accounting, Notable Events on tab @p tab; -1 keeps the tab it shows) */
static void show_report(AuditWindow *aw, int kind, int tab)
{
    AuditReportWin *rw = aw->reps[kind];
    EeUiAuditReport *rep;
    if (rw != NULL)
    {
        if (tab >= 0 && EeUiAuditReport_SetTab(rw->rep, tab))
        {
            report_build(rw);
        }
        gtk_window_present(rw->win);
        return;
    }
    rep = EeUiAudit_Report(aw->aud, kind, tab >= 0 ? tab : EE_UI_AUDTAB_SESSIONS);
    if (rep == NULL)
    {
        alert(aw->window, "Out of memory.", NULL);
        return;
    }
    aw->reps[kind] = report_window_new(aw, rep);
}

static void action_report(GSimpleAction *action, GVariant *param, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    const char *name = g_action_get_name(G_ACTION(action));
    (void)param;
    if (aw->closed)
    {
        return;
    }
    if (strcmp(name, "report-copies") == 0)
    {
        show_report(aw, EE_UI_AUDREP_COPIES, -1);
    }
    else if (strcmp(name, "report-acct") == 0)
    {
        show_report(aw, EE_UI_AUDREP_ACCT, -1);
    }
    else if (strcmp(name, "report-timeline") == 0)
    {
        show_report(aw, EE_UI_AUDREP_TIMELINE, -1);
    }
    else if (strcmp(name, "report-notable") == 0)
    {
        show_report(aw, EE_UI_AUDREP_NOTABLE, EE_UI_AUDTAB_CATEGORIES); /* (as on Windows) */
    }
    else if (strcmp(name, "report-users") == 0)
    {
        show_report(aw, EE_UI_AUDREP_USERS, -1);
    }
    else if (strcmp(name, "select-session") == 0)
    {
        show_report(aw, EE_UI_AUDREP_ACCT, EE_UI_AUDTAB_SESSIONS); /* (as on Windows) */
    }
}

/* -------------------------------------------------------------------------- */
/* Export (Windows' File > Export...: in the Events view the layout, then     */
/* where to save it; the right-click Export Selected...; the reports' Export  */
/* Selected... and Export All...)                                             */
/* -------------------------------------------------------------------------- */

typedef struct AudExport
{
    AuditWindow *aw;
    AuditReportWin *rw; /* a report's export, or NULL */
    int layout;         /* EE_UI_AUDIT_EXPORT_* */
    uint32_t *rows;     /* Export Selected...'s (shown positions), or NULL for all */
    guint n;
    GtkWindow *win;     /* the layout window while it is open */
    GtkCheckButton *view;
    GtkCheckButton *reload;
} AudExport;

static AudExport *aud_export_new(AuditWindow *aw, AuditReportWin *rw)
{
    AudExport *e = g_new0(AudExport, 1);
    e->aw = aw;
    aw->refs++; /* (aud_export_free) */
    e->rw = rw;
    if (rw != NULL)
    {
        rw->refs++;
    }
    e->layout = EE_UI_AUDIT_EXPORT_VIEW;
    return e;
}

static void aud_export_free(AudExport *e)
{
    if (e->rw != NULL)
    {
        report_unref(e->rw);
    }
    audit_unref(e->aw);
    g_free(e->rows);
    g_free(e);
}

static gboolean export_gone(const AudExport *e)
{
    return e->rw != NULL ? e->rw->closed : e->aw->closed;
}

/* the export written to @p path (CSV or TSV by its name), or Windows' message */
static void export_to(AudExport *e, const char *path)
{
    char err[256];
    gint64 started = g_get_monotonic_time();
    char delim = export_delim(path);
    long wrote =
        e->rw != NULL
            ? EeUiAuditReport_Export(e->rw->rep, path, e->rows, e->n, delim, err, sizeof(err))
            : EeUiAudit_Export(e->aw->aud, path, e->layout, e->rows, e->n, delim, err, sizeof(err));
    if (wrote < 0)
    {
        fprintf(stderr, "audit export: %s\n", err);
        alert(e->rw != NULL ? e->rw->win : e->aw->window, err, NULL);
        return;
    }
    fprintf(stderr,
            "exported %ld %s in %.2f s\n",
            wrote,
            e->rw == NULL && e->rows == NULL && e->layout == EE_UI_AUDIT_EXPORT_RELOAD
                ? "events (reloadable)"
                : "rows",
            (g_get_monotonic_time() - started) / 1e6);
}

static void on_export_chosen(GObject *source, GAsyncResult *result, gpointer user)
{
    AudExport *e = (AudExport *)user;
    GFile *file = gtk_file_dialog_save_finish(GTK_FILE_DIALOG(source), result, NULL);
    if (file != NULL)
    {
        char *path = g_file_get_path(file);
        if (path != NULL && !export_gone(e))
        {
            char *named = export_named(path);
            export_to(e, named);
            g_free(named);
        }
        g_free(path);
        g_object_unref(file);
    }
    aud_export_free(e);
}

/* the Save dialog (UTF-8 CSV or TSV), with Windows' suggested name */
static void export_choose_file(AudExport *e)
{
    GtkFileDialog *d = gtk_file_dialog_new();
    GListModel *filters = export_filters();
    char name[800];
    if (e->rw != NULL)
    {
        EeUiAuditReport_ExportName(e->rw->rep, e->rows != NULL, name, sizeof(name));
    }
    else
    {
        EeUiAudit_ExportName(e->aw->aud, e->layout, e->rows != NULL, name, sizeof(name));
    }
    gtk_file_dialog_set_title(d, "Export");
    gtk_file_dialog_set_filters(d, filters);
    gtk_file_dialog_set_initial_name(d, name);
    gtk_file_dialog_save(d, e->rw != NULL ? e->rw->win : e->aw->window, NULL, on_export_chosen, e);
    g_object_unref(filters);
    g_object_unref(d);
}

static void on_export_layout_ok(GtkButton *button, gpointer user)
{
    AudExport *e = (AudExport *)user;
    GtkWindow *win = e->win;
    (void)button;
    e->layout = gtk_check_button_get_active(e->reload) ? EE_UI_AUDIT_EXPORT_RELOAD
                                                       : EE_UI_AUDIT_EXPORT_VIEW;
    EeUiAudit_SetExportLayout(e->layout); /* (kept for the next export, as on Windows) */
    e->win = NULL;                        /* (the export goes on: not freed with the window) */
    gtk_window_destroy(win);
    if (export_gone(e))
    {
        aud_export_free(e);
        return;
    }
    export_choose_file(e);
}

static void on_export_layout_cancel(GtkButton *button, gpointer user)
{
    (void)button;
    gtk_window_destroy(((AudExport *)user)->win);
}

static void on_export_layout_destroy(GtkWidget *widget, gpointer user)
{
    AudExport *e = (AudExport *)user;
    if (e->aw->layout_win == GTK_WINDOW(widget))
    {
        e->aw->layout_win = NULL;
    }
    if (e->win != NULL)
    {
        aud_export_free(e); /* (closed without OK) */
    }
}

/* File > Export...: in the Events view Windows' "Export Audit Log" window (Displayed view or
 * Reloadable, the last choice first), then the Save dialog; the Ballot Batches view is exported
 * as shown, with its session */
static void export_audit(AuditWindow *aw)
{
    AudExport *e = aud_export_new(aw, NULL);
    GtkWidget *box, *label, *bottom, *ok, *cancel;
    GtkShortcutController *keys;
    if (!EeUiAudit_ExportAsks(aw->aud))
    {
        export_choose_file(e);
        return;
    }
    e->win = GTK_WINDOW(gtk_window_new());
    aw->layout_win = e->win;
    gtk_window_set_title(e->win, "Export Audit Log");
    gtk_window_set_transient_for(e->win, aw->window);
    gtk_window_set_modal(e->win, TRUE);
    gtk_window_set_resizable(e->win, FALSE);
    gtk_window_set_destroy_with_parent(e->win, TRUE);
    box = gtk_box_new(GTK_ORIENTATION_VERTICAL, 8);
    gtk_widget_set_margin_start(box, 16);
    gtk_widget_set_margin_end(box, 16);
    gtk_widget_set_margin_top(box, 14);
    gtk_widget_set_margin_bottom(box, 14);
    label = gtk_label_new("Export the events as:");
    gtk_label_set_xalign(GTK_LABEL(label), 0.0f);
    gtk_box_append(GTK_BOX(box), label);
    e->view = GTK_CHECK_BUTTON(gtk_check_button_new_with_label(
        "Displayed view: the rows and columns shown (filter, log, copy, sort)"));
    e->reload = GTK_CHECK_BUTTON(gtk_check_button_new_with_label(
        "Reloadable: every column, in printed order (loads back as audit logs)"));
    gtk_check_button_set_group(e->reload, e->view);
    gtk_check_button_set_active(EeUiAudit_ExportLayout() == EE_UI_AUDIT_EXPORT_RELOAD ? e->reload
                                                                                      : e->view,
                                TRUE);
    gtk_widget_set_margin_start(GTK_WIDGET(e->view), 8);
    gtk_widget_set_margin_start(GTK_WIDGET(e->reload), 8);
    gtk_box_append(GTK_BOX(box), GTK_WIDGET(e->view));
    gtk_box_append(GTK_BOX(box), GTK_WIDGET(e->reload));
    bottom = gtk_box_new(GTK_ORIENTATION_HORIZONTAL, 6);
    gtk_widget_set_halign(bottom, GTK_ALIGN_END);
    gtk_widget_set_margin_top(bottom, 10);
    ok = gtk_button_new_with_mnemonic("_OK");
    gtk_widget_add_css_class(ok, "suggested-action");
    g_signal_connect(ok, "clicked", G_CALLBACK(on_export_layout_ok), e);
    cancel = gtk_button_new_with_mnemonic("_Cancel");
    g_signal_connect(cancel, "clicked", G_CALLBACK(on_export_layout_cancel), e);
    gtk_box_append(GTK_BOX(bottom), ok);
    gtk_box_append(GTK_BOX(bottom), cancel);
    gtk_box_append(GTK_BOX(box), bottom);
    gtk_window_set_child(e->win, box);
    gtk_window_set_default_widget(e->win, ok);
    keys = GTK_SHORTCUT_CONTROLLER(gtk_shortcut_controller_new());
    gtk_shortcut_controller_add_shortcut(
        keys,
        gtk_shortcut_new(gtk_shortcut_trigger_parse_string("Escape"),
                         gtk_named_action_new("window.close")));
    gtk_widget_add_controller(GTK_WIDGET(e->win), GTK_EVENT_CONTROLLER(keys));
    g_signal_connect(e->win, "destroy", G_CALLBACK(on_export_layout_destroy), e);
    gtk_window_present(e->win);
    gtk_widget_grab_focus(EeUiAudit_ExportLayout() == EE_UI_AUDIT_EXPORT_RELOAD
                              ? GTK_WIDGET(e->reload)
                              : GTK_WIDGET(e->view));
}

/* the right-click menu's Export Selected...: the selected rows, as shown */
static void export_selected(AuditWindow *aw)
{
    AudExport *e;
    guint n = 0;
    uint32_t *rows = view_selection(aw->view, aw->rows->count, &n);
    if (n == 0)
    {
        g_free(rows);
        return;
    }
    e = aud_export_new(aw, NULL);
    e->rows = rows;
    e->n = n;
    export_choose_file(e);
}

/* a report's Export Selected... / Export All... (Windows' AudRep_Export): the tab shown, in the
 * order shown */
static void report_export(AuditReportWin *rw, gboolean selection)
{
    AudExport *e;
    uint32_t *rows = NULL;
    guint n = 0;
    if (selection)
    {
        rows = view_selection(rw->view, rw->rows->count, &n);
        if (n == 0)
        {
            g_free(rows);
            return;
        }
    }
    e = aud_export_new(rw->aw, rw);
    e->rows = rows;
    e->n = n;
    export_choose_file(e);
}

static void action_export(GSimpleAction *action, GVariant *param, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    (void)action;
    (void)param;
    if (!aw->closed)
    {
        export_audit(aw);
    }
}

static void action_export_selected(GSimpleAction *action, GVariant *param, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    (void)action;
    (void)param;
    if (!aw->closed)
    {
        export_selected(aw);
    }
}

/* -------------------------------------------------------------------------- */
/* Options (Windows' Edit > Options..., "Audit Log Options": the zoom and the */
/* words that make a Hart task a test task)                                   */
/* -------------------------------------------------------------------------- */

struct AudOptionsWin
{
    AuditWindow *aw;
    GtkWindow *win;
    GtkSpinButton *zoom;
    GtkEntry *words;
};

/* the zoom as a class of @p view ("audit-zoom-125"), another zoom's taken away */
static void set_zoom_class(GtkWidget *view, int zoom)
{
    char **classes = gtk_widget_get_css_classes(view), name[32];
    int i;
    for (i = 0; classes != NULL && classes[i] != NULL; i++)
    {
        if (g_str_has_prefix(classes[i], "audit-zoom-"))
        {
            gtk_widget_remove_css_class(view, classes[i]);
        }
    }
    g_strfreev(classes);
    g_snprintf(name, sizeof(name), "audit-zoom-%d", zoom);
    gtk_widget_add_css_class(view, name);
}

/* Options' OK (and --zoom, --test-words): Windows' App_ShowAuditOptions. Words that changed are
 * saved and, for Hart logs, the window counts again (Aud_Recount; other windows when opened
 * again); a new zoom is this window's and its reports' (and the next windows'). @p words NULL
 * keeps them; @p save FALSE (the command line) keeps them for this run only. */
static void set_options(AuditWindow *aw, int zoom, const char *words, gboolean save)
{
    EeUiAuditOptions saved, o;
    gboolean words_changed, zoom_changed, recounted = FALSE;
    int k;
    EeUiAuditOptions_Load(&saved);
    o = saved;
    if (words != NULL)
    {
        EeUiAuditOptions_SetWords(&o, words);
    }
    zoom = EeUiOptions_ClampZoom(zoom);
    words_changed = strcmp(o.test_words, saved.test_words) != 0;
    zoom_changed = zoom != aw->zoom;
    if (zoom_changed)
    {
        o.zoom_percent = zoom;
    }
    if (save && (words_changed || zoom_changed))
    {
        if (!EeUiAuditOptions_Save(&o))
        {
            fprintf(stderr, "could not save the options\n");
        }
    }
    else if (words_changed)
    {
        EeUiAuditOptions_Use(&o);
    }
    if (words_changed)
    {
        recounted = EeUiAudit_Recount(aw->aud) != 0;
    }
    if (zoom_changed)
    {
        aw->zoom = zoom;
        set_zoom_class(GTK_WIDGET(aw->view), zoom);
    }
    if (!recounted && !zoom_changed)
    {
        return;
    }
    build_columns(aw); /* (Windows' Aud_Rebuild: the widths follow the zoom) */
    for (k = 0; k < EE_UI_AUDREP_COUNT; k++)
    {
        AuditReportWin *rw = aw->reps[k];
        if (rw == NULL)
        {
            continue;
        }
        if (recounted)
        {
            EeUiAuditReport_Refresh(rw->rep);
        }
        set_zoom_class(GTK_WIDGET(rw->view), aw->zoom);
        report_build(rw);
    }
}

static void ao_on_ok(GtkButton *button, gpointer user)
{
    AudOptionsWin *d = (AudOptionsWin *)user;
    AuditWindow *aw = d->aw;
    int zoom;
    char *words;
    (void)button;
    gtk_spin_button_update(d->zoom); /* (a number typed but not yet taken) */
    zoom = gtk_spin_button_get_value_as_int(d->zoom);
    words = g_strdup(gtk_editable_get_text(GTK_EDITABLE(d->words)));
    gtk_window_destroy(d->win);
    if (!aw->closed)
    {
        set_options(aw, zoom, words, TRUE);
    }
    g_free(words);
}

static void ao_on_cancel(GtkButton *button, gpointer user)
{
    (void)button;
    gtk_window_destroy(((AudOptionsWin *)user)->win);
}

static void ao_on_destroy(GtkWidget *widget, gpointer user)
{
    AudOptionsWin *d = (AudOptionsWin *)user;
    (void)widget;
    if (d->aw->options == d)
    {
        d->aw->options = NULL;
    }
    audit_unref(d->aw);
    g_free(d);
}

/* Edit > Options...: Windows' "Audit Log Options", OK and Cancel (Esc) */
static void show_options(AuditWindow *aw)
{
    AudOptionsWin *d;
    EeUiAuditOptions o;
    GtkWidget *box, *row, *label, *bottom, *ok, *cancel;
    GtkShortcutController *keys;
    if (aw->options != NULL)
    {
        gtk_window_present(aw->options->win);
        return;
    }
    EeUiAuditOptions_Load(&o);
    d = g_new0(AudOptionsWin, 1);
    d->aw = aw;
    aw->refs++;
    aw->options = d;
    d->win = GTK_WINDOW(gtk_window_new());
    gtk_window_set_title(d->win, "Audit Log Options");
    gtk_window_set_transient_for(d->win, aw->window);
    gtk_window_set_modal(d->win, TRUE);
    gtk_window_set_resizable(d->win, FALSE);
    gtk_window_set_destroy_with_parent(d->win, TRUE);
    box = gtk_box_new(GTK_ORIENTATION_VERTICAL, 10);
    gtk_widget_set_margin_start(box, 16);
    gtk_widget_set_margin_end(box, 16);
    gtk_widget_set_margin_top(box, 16);
    gtk_widget_set_margin_bottom(box, 16);

    row = gtk_box_new(GTK_ORIENTATION_HORIZONTAL, 6);
    gtk_box_append(GTK_BOX(row), gtk_label_new("Zoom (%):"));
    d->zoom = GTK_SPIN_BUTTON(gtk_spin_button_new_with_range(EE_UI_ZOOM_MIN, EE_UI_ZOOM_MAX, 1));
    gtk_spin_button_set_numeric(d->zoom, TRUE);
    gtk_spin_button_set_value(d->zoom, aw->zoom);
    gtk_editable_set_width_chars(GTK_EDITABLE(d->zoom), 4);
    gtk_box_append(GTK_BOX(row), GTK_WIDGET(d->zoom));
    gtk_box_append(GTK_BOX(box), row);

    label = gtk_label_new("Hart Verity logs: a task is a test task when its name holds one of "
                          "these words (comma separated; empty for the built-in list):");
    gtk_label_set_xalign(GTK_LABEL(label), 0.0f);
    gtk_label_set_wrap(GTK_LABEL(label), TRUE);
    gtk_label_set_max_width_chars(GTK_LABEL(label), 56);
    gtk_box_append(GTK_BOX(box), label);
    d->words = GTK_ENTRY(gtk_entry_new());
    gtk_editable_set_text(GTK_EDITABLE(d->words), EeUiAuditOptions_WordsText(&o));
    gtk_entry_set_max_length(d->words, 127); /* (Windows' box) */
    gtk_entry_set_activates_default(d->words, TRUE);
    gtk_box_append(GTK_BOX(box), GTK_WIDGET(d->words));

    bottom = gtk_box_new(GTK_ORIENTATION_HORIZONTAL, 6);
    gtk_widget_set_halign(bottom, GTK_ALIGN_END);
    gtk_widget_set_margin_top(bottom, 8);
    ok = gtk_button_new_with_mnemonic("_OK");
    gtk_widget_add_css_class(ok, "suggested-action");
    g_signal_connect(ok, "clicked", G_CALLBACK(ao_on_ok), d);
    cancel = gtk_button_new_with_mnemonic("_Cancel");
    g_signal_connect(cancel, "clicked", G_CALLBACK(ao_on_cancel), d);
    gtk_box_append(GTK_BOX(bottom), ok);
    gtk_box_append(GTK_BOX(bottom), cancel);
    gtk_box_append(GTK_BOX(box), bottom);

    /* Enter is OK (also in the zoom box), Esc is Cancel, as in a Windows dialog */
    gtk_window_set_default_widget(d->win, ok);
    {
        GtkEditable *text = gtk_editable_get_delegate(GTK_EDITABLE(d->zoom));
        if (GTK_IS_TEXT(text))
        {
            gtk_text_set_activates_default(GTK_TEXT(text), TRUE);
        }
    }
    keys = GTK_SHORTCUT_CONTROLLER(gtk_shortcut_controller_new());
    gtk_shortcut_controller_add_shortcut(
        keys,
        gtk_shortcut_new(gtk_shortcut_trigger_parse_string("Escape"),
                         gtk_named_action_new("window.close")));
    gtk_widget_add_controller(GTK_WIDGET(d->win), GTK_EVENT_CONTROLLER(keys));
    gtk_window_set_child(d->win, box);
    g_signal_connect(d->win, "destroy", G_CALLBACK(ao_on_destroy), d);
    gtk_window_present(d->win);
    gtk_widget_grab_focus(GTK_WIDGET(d->zoom)); /* (Windows' focus, the zoom) */
}

static void action_options(GSimpleAction *action, GVariant *param, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    (void)action;
    (void)param;
    if (!aw->closed)
    {
        show_options(aw);
    }
}

/* -------------------------------------------------------------------------- */
/* Compare (Windows' Compare > Check Ballot Counts with <window>: the Ballot  */
/* Reconciliation report, one per audit window, made again by each check)     */
/* -------------------------------------------------------------------------- */

gboolean ee_gtk_audit_window_info(GtkWindow *w, EeGtkAuditInfo *out)
{
    AuditWindow *aw =
        w != NULL ? (AuditWindow *)g_object_get_data(G_OBJECT(w), "ee-audit-window") : NULL;
    if (aw == NULL || aw->closed)
    {
        return FALSE;
    }
    out->aud = aw->aud;
    out->serial = aw->serial;
    out->compare_menu = aw->compare_menu;
    return TRUE;
}

void ee_gtk_check_ballot_counts(GtkApplication *app,
                                guint audit_serial,
                                GtkWindow *other,
                                GtkWindow *from)
{
    AuditWindow *aw = NULL;
    AuditReportWin *rw;
    EeUiAuditReport *rep;
    EeGtkCvrInfo ci;
    EeGtkResultsInfo ri;
    EeGtkAuditInfo ai;
    const EeUiCvr *cvr = NULL;
    const EeUiResults *res = NULL;
    char err[300];
    GList *l;
    for (l = gtk_application_get_windows(app); l != NULL; l = l->next)
    {
        if (ee_gtk_audit_window_info(GTK_WINDOW(l->data), &ai) && ai.serial == audit_serial)
        {
            aw = (AuditWindow *)g_object_get_data(G_OBJECT(l->data), "ee-audit-window");
        }
    }
    if (aw == NULL || other == NULL)
    {
        return; /* (closed since its menu was made) */
    }
    if (ee_gtk_cvr_window_info(other, &ci))
    {
        cvr = ci.cvr;
    }
    else if (ee_gtk_results_window_info(other, &ri))
    {
        res = ri.res;
    }
    else
    {
        return;
    }
    rw = aw->reps[EE_UI_AUDREP_RECON];
    rep = rw != NULL ? rw->rep : NULL;
    if (!EeUiAudit_CheckBallotCounts(aw->aud,
                                     cvr,
                                     res,
                                     gtk_window_get_title(other),
                                     &rep,
                                     err,
                                     sizeof(err)))
    {
        if (err[0] != '\0')
        {
            alert(from != NULL ? from : aw->window, err, NULL);
        }
        return;
    }
    if (rw != NULL)
    {
        report_build(rw); /* (its new figures and title) */
        gtk_window_present(rw->win);
    }
    else
    {
        aw->reps[EE_UI_AUDREP_RECON] = report_window_new(aw, rep);
    }
    fprintf(stderr,
            "checked ballot counts: %s | %u rows\n",
            EeUiAuditReport_Title(rep),
            EeUiAuditReport_Rows(rep));
}

/* Compare > Check Ballot Counts with <CVR or results window> */
static void action_check(GSimpleAction *action, GVariant *param, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    gboolean cvr = strcmp(g_action_get_name(G_ACTION(action)), "check-cvr") == 0;
    guint serial = g_variant_get_uint32(param);
    GList *l;
    if (aw->closed)
    {
        return;
    }
    for (l = gtk_application_get_windows(aw->app); l != NULL; l = l->next)
    {
        GtkWindow *w = GTK_WINDOW(l->data);
        EeGtkCvrInfo ci;
        EeGtkResultsInfo ri;
        if (cvr ? ee_gtk_cvr_window_info(w, &ci) && ci.serial == serial
                : ee_gtk_results_window_info(w, &ri) && ri.serial == serial)
        {
            ee_gtk_check_ballot_counts(aw->app, aw->serial, w, aw->window);
            return;
        }
    }
}

/* -------------------------------------------------------------------------- */
/* The window                                                                 */
/* -------------------------------------------------------------------------- */

static void on_destroy(GtkWidget *widget, gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    int k;
    (void)widget;
    aw->closed = TRUE;
    if (aw->menu != NULL)
    {
        gtk_widget_unparent(aw->menu);
        aw->menu = NULL;
    }
    /* (its reports close with it, as on Windows; on_report_destroy clears each) */
    for (k = 0; k < EE_UI_AUDREP_COUNT; k++)
    {
        if (aw->reps[k] != NULL)
        {
            gtk_window_destroy(aw->reps[k]->win);
        }
    }
    ee_gtk_refresh_compare_menus(aw->app); /* (the CVR and results windows' menus lose it) */
    audit_unref(aw);
}

static gboolean snapshot_png(gpointer user);

/* --snapshot: what the menus would do (a view, a log or copy, a heading click, a row selected,
 * Go to Event), then the PNG */
static gboolean snapshot_actions(gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    const EeGtkAuditSnapshot *s = &aw->snap;
    if (aw->closed)
    {
        audit_unref(aw);
        audit_unref(aw); /* (snapshot_png's too) */
        return G_SOURCE_REMOVE;
    }
    if (s->log != NULL)
    {
        int kinds[8];
        uint32_t n = EeUiAudit_LogItems(aw->aud, kinds, 8), i;
        for (i = 0; i < n; i++)
        {
            if (g_ascii_strcasecmp(EeUiAudit_LogItemText(kinds[i]), s->log) == 0)
            {
                EeUiAudit_ShowLog(aw->aud, kinds[i]);
            }
        }
    }
    if (s->zoom > 0 || aw->snap_words != NULL)
    {
        /* --zoom / --test-words: as the Options window's OK sets them, but not saved */
        set_options(aw, s->zoom > 0 ? s->zoom : aw->zoom, aw->snap_words, FALSE);
    }
    if (s->copy >= 0)
    {
        EeUiAudit_ShowCopy(aw->aud, s->copy);
    }
    if (s->view >= 0)
    {
        EeUiAudit_SetView(aw->aud, s->view);
    }
    if (s->report < 0 && s->sort >= 0 && (uint32_t)s->sort < EeUiAudit_Columns(aw->aud))
    {
        int asc = 1, k;
        for (k = 0; k < 2; k++)
        {
            /* (a heading click; a second when the first sorted the other way) */
            EeUiAudit_ClickHeading(aw->aud, (uint32_t)s->sort);
            if (EeUiAudit_SortColumn(aw->aud, &asc) == s->sort && (asc != 0) == (s->ascending != 0))
            {
                break;
            }
        }
    }
    if (s->rules != NULL && s->rules->len > 0)
    {
        /* --include / --exclude <column><op><value>: rules, as the Filter window's OK applies
         * them */
        GArray *rules = g_array_new(FALSE, TRUE, sizeof(EeUiRule));
        guint i;
        for (i = 0; i < s->rules->len; i++)
        {
            const char *q = (const char *)g_ptr_array_index(s->rules, i);
            EeUiRule r;
            if (EeUiAudit_ParseRule(q + 1, &r))
            {
                r.exclude = q[0] == '-';
                g_array_append_val(rules, r);
            }
            else
            {
                fprintf(stderr, "not a rule: %s\n", q + 1);
            }
        }
        EeUiAudit_SetRules(aw->aud, (const EeUiRule *)(void *)rules->data, rules->len);
        g_array_unref(rules);
    }
    build_columns(aw);
    if (s->goto_event >= 0)
    {
        goto_event(aw, (guint)s->goto_event);
    }
    else if (s->select >= 0 && (guint)s->select < aw->rows->count)
    {
        gtk_column_view_scroll_to(aw->view,
                                  (guint)s->select,
                                  NULL,
                                  GTK_LIST_SCROLL_SELECT | GTK_LIST_SCROLL_FOCUS,
                                  NULL);
        show_selection(aw, s->select);
    }
    if (s->report >= 0 && s->report < EE_UI_AUDREP_COUNT)
    {
        /* --audit-report: Reports > that report (on --audit-tab), a heading click, a row
         * double-clicked */
        AuditReportWin *rw;
        show_report(aw, s->report, s->report_tab);
        rw = aw->reps[s->report];
        if (rw != NULL && s->sort >= 0 && (uint32_t)s->sort < EeUiAuditReport_Columns(rw->rep))
        {
            int asc = 1, k;
            for (k = 0; k < 2; k++)
            {
                EeUiAuditReport_ClickHeading(rw->rep, (uint32_t)s->sort);
                if (EeUiAuditReport_SortColumn(rw->rep, &asc) == s->sort &&
                    (asc != 0) == (s->ascending != 0))
                {
                    break;
                }
            }
            report_build(rw);
            report_show_arrow(rw);
        }
        if (rw != NULL && s->report_row >= 0 &&
            (uint32_t)s->report_row < EeUiAuditReport_Rows(rw->rep))
        {
            report_activate(rw, (guint)s->report_row);
            rw = aw->reps[s->report];
        }
        if (rw != NULL)
        {
            fprintf(stderr,
                    "report: %s | %u rows | tab %d\n",
                    EeUiAuditReport_Title(rw->rep),
                    EeUiAuditReport_Rows(rw->rep),
                    EeUiAuditReport_Tab(rw->rep));
        }
    }
    fprintf(stderr,
            "audit status: %s | %s\n",
            gtk_label_get_text(aw->status),
            gtk_label_get_text(aw->selection));
    if (s->filter_window || s->load_filter != NULL || s->export_filter != NULL)
    {
        show_filter(aw);
        if (aw->filter != NULL && s->load_filter != NULL)
        {
            ee_gtk_filter_load(aw->filter, s->load_filter);
        }
        if (aw->filter != NULL && s->export_filter != NULL)
        {
            ee_gtk_filter_export(aw->filter, s->export_filter);
        }
    }
    if (aw->snap_check != NULL)
    {
        /* --check-counts results|cvr <file>: that file in a window of its own (as Open Election
         * Results... or Open Cast Vote Records... opens it), then Check Ballot Counts with it */
        GtkWindow *other = s->check_cvr ? ee_gtk_open_cvr_now(aw->app, aw->snap_check)
                                        : ee_gtk_open_results_now(aw->app, aw->snap_check);
        if (other != NULL)
        {
            ee_gtk_refresh_compare_menus(aw->app);
            ee_gtk_check_ballot_counts(aw->app, aw->serial, other, aw->window);
            aw->snap.report = EE_UI_AUDREP_RECON; /* (the PNG, and --export) */
            gtk_window_present(aw->reps[EE_UI_AUDREP_RECON] != NULL
                                   ? aw->reps[EE_UI_AUDREP_RECON]->win
                                   : aw->window);
        }
    }
    if (aw->snap_export != NULL || aw->snap_reload != NULL)
    {
        /* --export: File > Export... in the displayed view (with --audit-report, the report's
         * Export All...); --export-reloadable: Reloadable (without the dialogs) */
        AuditReportWin *rw =
            s->report >= 0 && s->report < EE_UI_AUDREP_COUNT ? aw->reps[s->report] : NULL;
        AudExport *e = aud_export_new(aw, aw->snap_export != NULL ? rw : NULL);
        if (aw->snap_export != NULL)
        {
            export_to(e, aw->snap_export);
        }
        if (aw->snap_reload != NULL)
        {
            if (e->rw != NULL)
            {
                report_unref(e->rw);
                e->rw = NULL;
            }
            e->layout = EE_UI_AUDIT_EXPORT_RELOAD;
            export_to(e, aw->snap_reload);
        }
        aud_export_free(e);
    }
    if (s->options_window)
    {
        show_options(aw);
    }
    else if (s->export_window)
    {
        export_audit(aw);
    }
    audit_unref(aw);
    g_timeout_add(500, snapshot_png, aw); /* (once drawn) */
    return G_SOURCE_REMOVE;
}

static gboolean snapshot_png(gpointer user)
{
    AuditWindow *aw = (AuditWindow *)user;
    AuditReportWin *report = aw->snap.report >= 0 && aw->snap.report < EE_UI_AUDREP_COUNT
                                 ? aw->reps[aw->snap.report]
                                 : NULL;
    GtkWindow *target = aw->options != NULL      ? aw->options->win
                        : aw->layout_win != NULL ? aw->layout_win
                        : aw->filter != NULL     ? ee_gtk_filter_window_widget(aw->filter)
                        : report != NULL         ? report->win
                                                 : aw->window;
    int wrote = aw->closed ? -1 : ee_gtk_window_png(target, aw->snap_png);
    if (wrote == 0 && ++aw->snap_tries < 15)
    {
        return G_SOURCE_CONTINUE;
    }
    if (wrote == 0)
    {
        fprintf(stderr, "nothing to write: the window has not drawn\n");
    }
    g_application_quit(G_APPLICATION(aw->app));
    audit_unref(aw);
    return G_SOURCE_REMOVE;
}

/* the View menu's Copy submenu: All Copies Merged, then each log's copies (a section each, for
 * Windows' separators) */
static void fill_copy_menu(AuditWindow *aw)
{
    GMenu *merged = g_menu_new(), *section = NULL;
    uint32_t i, n = EeUiAudit_CopyItems(aw->aud);
    g_menu_append(merged, "All Copies Merged", "win.copy-merged");
    menu_section(aw->copy_menu, merged);
    for (i = 0; i < n; i++)
    {
        char label[800], action[48];
        if (EeUiAudit_CopyItemNewLog(aw->aud, i))
        {
            if (section != NULL)
            {
                menu_section(aw->copy_menu, section);
            }
            section = g_menu_new();
        }
        EeUiAudit_CopyItemText(aw->aud, i, label, sizeof(label));
        g_snprintf(action, sizeof(action), "win.copy-%u", i);
        g_menu_append(section, label, action);
    }
    if (section != NULL)
    {
        menu_section(aw->copy_menu, section);
    }
}

/* a window for one election (Windows' App_CreateAuditWindow), taking @p aud over */
static int audit_facts(gpointer data, const char **path, int64_t *records)
{
    AuditWindow *aw = (AuditWindow *)data;
    if (aw->closed)
    {
        return -1;
    }
    *path = EeUiAudit_Path(aw->aud);
    *records = (int64_t)EeUiAudit_Rows(aw->aud);
    return EE_UI_WIN_AUDIT;
}

static AuditWindow *audit_window_new(GtkApplication *app,
                                     EeUiAudit *aud,
                                     const EeGtkAuditSnapshot *snap)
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
        {"about", action_about, NULL, NULL, NULL, {0}},
        {"help", action_help, "u", NULL, NULL, {0}},
        {"view-events", action_view, NULL, "false", NULL, {0}},
        {"view-batches", action_view, NULL, "false", NULL, {0}},
        {"log-0", action_log, NULL, "false", NULL, {0}},
        {"log-1", action_log, NULL, "false", NULL, {0}},
        {"log-2", action_log, NULL, "false", NULL, {0}},
        {"log-3", action_log, NULL, "false", NULL, {0}},
        {"log-4", action_log, NULL, "false", NULL, {0}},
        {"log-5", action_log, NULL, "false", NULL, {0}},
        {"log-6", action_log, NULL, "false", NULL, {0}},
        {"copy-merged", action_copy_shown, NULL, "false", NULL, {0}},
        {"reset-view", action_reset_view, NULL, NULL, NULL, {0}},
        {"goto-event", action_goto_event, "u", NULL, NULL, {0}},
        {"filter", action_filter, NULL, NULL, NULL, {0}},
        {"reset-filter", action_reset_filter, NULL, NULL, NULL, {0}},
        {"report-copies", action_report, NULL, NULL, NULL, {0}},
        {"report-acct", action_report, NULL, NULL, NULL, {0}},
        {"report-timeline", action_report, NULL, NULL, NULL, {0}},
        {"report-notable", action_report, NULL, NULL, NULL, {0}},
        {"report-users", action_report, NULL, NULL, NULL, {0}},
        {"select-session", action_report, NULL, NULL, NULL, {0}},
        {"export", action_export, NULL, NULL, NULL, {0}},
        {"export-selected", action_export_selected, NULL, NULL, NULL, {0}},
        {"options", action_options, NULL, NULL, NULL, {0}},
        {"check-results", action_check, "u", NULL, NULL, {0}},
        {"check-cvr", action_check, "u", NULL, NULL, {0}},
    };
    const char *open_accels[] = {"<Control>o", NULL}, *close_accels[] = {"<Control>w", NULL},
               *quit_accels[] = {"<Control>q", NULL}, *copy_accels[] = {"<Control>c", NULL},
               *filter_accels[] = {"<Control>l", NULL};
    AuditWindow *aw = g_new0(AuditWindow, 1);
    GMenu *menu = g_menu_new(), *file = g_menu_new(), *edit = g_menu_new(), *views = g_menu_new(),
          *exports = g_menu_new(), *quit = g_menu_new(), *options = g_menu_new(),
          *subs = g_menu_new(), *logs = g_menu_new(), *reset = g_menu_new(), *filt = g_menu_new(),
          *reports = g_menu_new(), *select = g_menu_new(), *compare = g_menu_new(),
          *help = g_menu_new();
    GtkWidget *header = gtk_header_bar_new(), *menu_button = gtk_menu_button_new();
    GtkWidget *box = gtk_box_new(GTK_ORIENTATION_VERTICAL, 0), *scroll = gtk_scrolled_window_new();
    GtkWidget *bar = gtk_box_new(GTK_ORIENTATION_HORIZONTAL, 12);
    EeUiAuditOptions opts;
    int kinds[8];
    uint32_t i, nlogs, ncopies = EeUiAudit_CopyItems(aud);

    aw->app = app;
    aw->aud = aud;
    aw->refs = 1;
    aw->focus = -1;
    {
        static guint serials;
        aw->serial = ++serials;
    }
    EeUiAuditOptions_Load(&opts);
    aw->zoom = opts.zoom_percent;
    if (snap != NULL && snap->png != NULL)
    {
        aw->snap = *snap;
        aw->snap_png = g_strdup(snap->png);
        aw->snap_log = g_strdup(snap->log);
        aw->snap.png = aw->snap_png;
        aw->snap.log = aw->snap_log;
        aw->snap.export_to = NULL; /* (the caller's strings: their own copies) */
        aw->snap.export_reload = NULL;
        aw->snap.test_words = NULL;
        aw->snap.check_with = NULL;
        aw->snap_check = g_strdup(snap->check_with);
        aw->snap_export = g_strdup(snap->export_to);
        aw->snap_reload = g_strdup(snap->export_reload);
        aw->snap_words = g_strdup(snap->test_words);
    }
    aw->window = GTK_WINDOW(gtk_application_window_new(app));
    g_object_set_data(G_OBJECT(aw->window), "ee-audit-window", aw);
    ee_gtk_win_register(app, aw->window, audit_facts, aw);
    gtk_window_set_title(aw->window, EeUiAudit_WindowTitle(aud));
    gtk_window_set_default_size(aw->window, 1240, 660); /* (Windows' size) */
    g_action_map_add_action_entries(G_ACTION_MAP(aw->window), actions, G_N_ELEMENTS(actions), aw);
    for (i = 0; i < ncopies; i++)
    {
        /* (View > Copy's copies, one action each, as Windows' IDM_AUD_COPY_FIRST + n) */
        char name[32];
        GSimpleAction *a;
        g_snprintf(name, sizeof(name), "copy-%u", i);
        a = g_simple_action_new_stateful(name, NULL, g_variant_new_boolean(FALSE));
        g_signal_connect(a, "activate", G_CALLBACK(action_copy_shown), aw);
        g_action_map_add_action(G_ACTION_MAP(aw->window), G_ACTION(a));
        g_object_unref(a);
    }
    gtk_application_set_accels_for_action(app, "win.open", open_accels);
    gtk_application_set_accels_for_action(app, "win.close", close_accels);
    gtk_application_set_accels_for_action(app, "win.quit", quit_accels);
    gtk_application_set_accels_for_action(app, "win.copy", copy_accels);
    gtk_application_set_accels_for_action(app,
                                          "win.filter",
                                          filter_accels); /* (Ctrl+L, as on Windows) */

    /* the menu: Windows' File, Edit, View, Filter, Reports, Compare and Help */
    g_menu_append(file, "Open Voter List\xE2\x80\xA6", "win.open");
    g_menu_append(file, "Open Cast Vote Records\xE2\x80\xA6", "win.open-cvr");
    g_menu_append(file, "Open Voter Roster\xE2\x80\xA6", "win.open-roster");
    g_menu_append(file, "Open Election Results\xE2\x80\xA6", "win.open-results");
    g_menu_append(file, "Open Audit Logs\xE2\x80\xA6", "win.open-audit");
    g_menu_append(file, "Close Audit Logs", "win.close");
    g_menu_append(exports, "Export\xE2\x80\xA6", "win.export");
    g_menu_append(quit, "Quit", "win.quit");
    g_menu_append(edit, "Copy", "win.copy");
    g_menu_append(options, "Options\xE2\x80\xA6", "win.options");
    g_menu_append(views, "Events", "win.view-events");
    g_menu_append(views, EeUiAudit_BatchesMenuText(aud), "win.view-batches");
    nlogs = EeUiAudit_LogItems(aud, kinds, 8);
    for (i = 0; i < nlogs; i++)
    {
        char action[32];
        g_snprintf(action, sizeof(action), "win.log-%d", kinds[i]);
        g_menu_append(logs, EeUiAudit_LogItemText(kinds[i]), action);
    }
    aw->copy_menu = g_menu_new();
    fill_copy_menu(aw);
    g_menu_append_submenu(subs, "Log", G_MENU_MODEL(logs));
    g_menu_append_submenu(subs, "Copy", G_MENU_MODEL(aw->copy_menu));
    g_menu_append(reset, "Reset View", "win.reset-view");
    g_menu_append(filt, "Filter\xE2\x80\xA6", "win.filter");
    g_menu_append(filt, "Reset Filter", "win.reset-filter");
    g_menu_append(reports, EeUiAudit_ReportMenuText(EE_UI_AUDREP_COPIES), "win.report-copies");
    g_menu_append(reports, EeUiAudit_ReportMenuText(EE_UI_AUDREP_ACCT), "win.report-acct");
    g_menu_append(reports, EeUiAudit_ReportMenuText(EE_UI_AUDREP_TIMELINE), "win.report-timeline");
    g_menu_append(reports, EeUiAudit_ReportMenuText(EE_UI_AUDREP_NOTABLE), "win.report-notable");
    g_menu_append(reports, EeUiAudit_ReportMenuText(EE_UI_AUDREP_USERS), "win.report-users");
    g_menu_append(select, EeUiAudit_SelectSessionText(aud), "win.select-session");
    g_menu_append(help, "About Election Explorer", "win.about");
    g_menu_append_section(menu, NULL, G_MENU_MODEL(file));
    g_menu_append_section(menu, NULL, G_MENU_MODEL(exports)); /* (Windows' separators) */
    g_menu_append_section(menu, NULL, G_MENU_MODEL(quit));
    g_menu_append_section(menu, NULL, G_MENU_MODEL(edit));
    g_menu_append_section(menu, NULL, G_MENU_MODEL(options));
    g_menu_append_section(menu, "View", G_MENU_MODEL(views));
    g_menu_append_section(menu, NULL, G_MENU_MODEL(subs)); /* (Windows' separators) */
    g_menu_append_section(menu, NULL, G_MENU_MODEL(reset));
    g_menu_append_section(menu, "Filter", G_MENU_MODEL(filt));
    g_menu_append_section(menu, "Reports", G_MENU_MODEL(reports));
    g_menu_append_section(menu, NULL, G_MENU_MODEL(select));       /* (Windows' separator) */
    g_menu_append_section(menu, "Compare", G_MENU_MODEL(compare)); /* (refresh_compare_menus) */
    ee_gtk_window_menu(aw->window, GTK_MENU_BUTTON(menu_button), menu); /* (Window) */
    {
        GMenu *topics = ee_gtk_help_menu(EE_UI_HELP_AUDIT);
        g_menu_append_section(menu, "Help", G_MENU_MODEL(topics));
        g_object_unref(topics);
    }
    g_menu_append_section(menu, NULL, G_MENU_MODEL(help));
    gtk_menu_button_set_menu_model(GTK_MENU_BUTTON(menu_button), G_MENU_MODEL(menu));
    gtk_menu_button_set_icon_name(GTK_MENU_BUTTON(menu_button), "open-menu-symbolic");
    gtk_header_bar_pack_end(GTK_HEADER_BAR(header), menu_button);
    gtk_window_set_titlebar(aw->window, header);
    g_object_unref(menu);
    g_object_unref(file);
    g_object_unref(exports);
    g_object_unref(quit);
    g_object_unref(edit);
    g_object_unref(options);
    g_object_unref(views);
    g_object_unref(subs);
    g_object_unref(logs);
    g_object_unref(reset);
    g_object_unref(filt);
    g_object_unref(reports);
    g_object_unref(select);
    aw->compare_menu = compare; /* (the menu keeps it too) */
    g_object_unref(help);

    /* the table: Windows' list with grid lines */
    aw->view = GTK_COLUMN_VIEW(gtk_column_view_new(NULL));
    gtk_column_view_set_show_column_separators(aw->view, TRUE);
    gtk_column_view_set_show_row_separators(aw->view, TRUE);
    gtk_column_view_set_reorderable(aw->view, FALSE);
    gtk_widget_add_css_class(GTK_WIDGET(aw->view), "data-table");
    gtk_widget_add_css_class(GTK_WIDGET(aw->view), "audit-list"); /* (the row colors) */
    add_table_css(gtk_widget_get_display(GTK_WIDGET(aw->window)));
    add_audit_css(gtk_widget_get_display(GTK_WIDGET(aw->window)));
    set_zoom_class(GTK_WIDGET(aw->view), aw->zoom);
    g_signal_connect(gtk_column_view_get_sorter(aw->view),
                     "changed",
                     G_CALLBACK(on_sorter_changed),
                     aw);
    g_signal_connect(aw->view, "activate", G_CALLBACK(on_activate), aw);
    gtk_scrolled_window_set_child(GTK_SCROLLED_WINDOW(scroll), GTK_WIDGET(aw->view));
    gtk_widget_set_vexpand(scroll, TRUE);

    /* the status bar in Windows' two parts: the logs, then (300 pixels) the focused row's copy */
    aw->status = GTK_LABEL(gtk_label_new(NULL));
    gtk_label_set_xalign(aw->status, 0.0f);
    gtk_label_set_ellipsize(aw->status, PANGO_ELLIPSIZE_END);
    gtk_widget_set_hexpand(GTK_WIDGET(aw->status), TRUE);
    aw->selection = GTK_LABEL(gtk_label_new(NULL));
    gtk_label_set_xalign(aw->selection, 0.0f);
    gtk_label_set_ellipsize(aw->selection, PANGO_ELLIPSIZE_END);
    gtk_widget_set_size_request(GTK_WIDGET(aw->selection), 300, -1);
    gtk_widget_set_margin_start(bar, 8);
    gtk_widget_set_margin_end(bar, 8);
    gtk_widget_set_margin_top(bar, 4);
    gtk_widget_set_margin_bottom(bar, 4);
    gtk_box_append(GTK_BOX(bar), GTK_WIDGET(aw->status));
    gtk_box_append(GTK_BOX(bar), gtk_separator_new(GTK_ORIENTATION_VERTICAL));
    gtk_box_append(GTK_BOX(bar), GTK_WIDGET(aw->selection));
    gtk_box_append(GTK_BOX(box), scroll);
    gtk_box_append(GTK_BOX(box), bar);
    gtk_window_set_child(aw->window, box);
    g_signal_connect(aw->window, "destroy", G_CALLBACK(on_destroy), aw);

    build_columns(aw);
    gtk_window_present(aw->window);
    ee_gtk_refresh_compare_menus(app); /* (every Compare menu lists the new one) */
    if (aw->snap_png != NULL)
    {
        aw->refs += 2; /* (snapshot_actions, then snapshot_png) */
        g_timeout_add(400, snapshot_actions, aw);
    }
    return aw;
}

/* -------------------------------------------------------------------------- */
/* Loading (a worker thread behind Windows' progress window)                  */
/* -------------------------------------------------------------------------- */

typedef struct AuditLoad
{
    GtkApplication *app;
    GtkWindow *parent;
    char **paths;
    guint n;
    EeGtkAuditSnapshot snap;
    char *png;
    char *log;
    volatile int32_t cancel;
    volatile gint percent;
    int status;
    EeUiAudit **out;
    uint32_t nout;
    char err[600];
    GThread *thread;
    GtkWindow *progress;
    GtkProgressBar *bar;
    guint timer;
    gint64 started;
} AuditLoad;

static int on_progress(void *user, unsigned percent)
{
    AuditLoad *job = (AuditLoad *)user;
    g_atomic_int_set(&job->percent, (gint)percent);
    return job->cancel == 0;
}

static gboolean show_progress(gpointer user)
{
    AuditLoad *job = (AuditLoad *)user;
    gtk_progress_bar_set_fraction(job->bar, g_atomic_int_get(&job->percent) / 100.0);
    return G_SOURCE_CONTINUE;
}

static gboolean load_done(gpointer user)
{
    AuditLoad *job = (AuditLoad *)user;
    uint32_t g;
    g_thread_join(job->thread);
    g_source_remove(job->timer);
    gtk_window_destroy(job->progress);
    fprintf(stderr,
            "audit: %u files, %u elections in %.2f s\n",
            job->n,
            job->nout,
            (g_get_monotonic_time() - job->started) / 1e6);
    if (job->status == EE_UI_AUDIT_OK)
    {
        /* (each election in a window of its own; a snapshot is of the first) */
        for (g = 0; g < job->nout; g++)
        {
            audit_window_new(job->app, job->out[g], g == 0 && job->png != NULL ? &job->snap : NULL);
        }
        free(job->out);
        if (job->png != NULL && job->nout == 0)
        {
            g_application_quit(G_APPLICATION(job->app));
        }
    }
    else
    {
        if (job->status == EE_UI_AUDIT_ERROR)
        {
            fprintf(stderr, "audit: %s\n", job->err);
        }
        if (job->png != NULL)
        {
            g_application_quit(G_APPLICATION(job->app));
        }
        else if (job->status == EE_UI_AUDIT_ERROR)
        {
            alert(job->parent, job->err, NULL);
        }
    }
    g_strfreev(job->paths);
    g_free(job->png);
    g_free(job->log);
    g_object_unref(job->parent);
    g_free(job);
    return G_SOURCE_REMOVE;
}

static gpointer load_worker(gpointer user)
{
    AuditLoad *job = (AuditLoad *)user;
    job->status = EeUiAudit_Load((const char *const *)job->paths,
                                 job->n,
                                 on_progress,
                                 job,
                                 &job->cancel,
                                 &job->out,
                                 &job->nout,
                                 job->err,
                                 sizeof(job->err));
    g_idle_add(load_done, job);
    return NULL;
}

static void on_cancel(GtkButton *button, gpointer user)
{
    ((AuditLoad *)user)->cancel = 1;
    gtk_widget_set_sensitive(GTK_WIDGET(button), FALSE);
}

void ee_gtk_open_audit(GtkApplication *app,
                       GtkWindow *parent,
                       GPtrArray *paths,
                       const EeGtkAuditSnapshot *snap)
{
    AuditLoad *job;
    GtkWidget *box, *label, *cancel;
    guint i;
    if (paths == NULL || paths->len == 0)
    {
        return;
    }
    job = g_new0(AuditLoad, 1);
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
        job->log = g_strdup(snap->log);
        job->snap.png = job->png;
        job->snap.log = job->log;
    }
    job->status = EE_UI_AUDIT_ERROR;
    job->started = g_get_monotonic_time();

    /* Windows' "Loading Audit Logs": the words, a bar and Cancel, modal over the window */
    job->progress = GTK_WINDOW(gtk_window_new());
    gtk_window_set_title(job->progress, "Loading Audit Logs");
    gtk_window_set_transient_for(job->progress, parent);
    gtk_window_set_modal(job->progress, TRUE);
    gtk_window_set_deletable(job->progress, FALSE);
    gtk_window_set_resizable(job->progress, FALSE);
    box = gtk_box_new(GTK_ORIENTATION_VERTICAL, 10);
    gtk_widget_set_margin_start(box, 16);
    gtk_widget_set_margin_end(box, 16);
    gtk_widget_set_margin_top(box, 16);
    gtk_widget_set_margin_bottom(box, 16);
    label = gtk_label_new("Loading audit logs\xE2\x80\xA6");
    gtk_label_set_xalign(GTK_LABEL(label), 0.0f);
    job->bar = GTK_PROGRESS_BAR(gtk_progress_bar_new());
    gtk_widget_set_size_request(GTK_WIDGET(job->bar), 320, -1);
    cancel = gtk_button_new_with_label("Cancel");
    gtk_widget_set_halign(cancel, GTK_ALIGN_END);
    g_signal_connect(cancel, "clicked", G_CALLBACK(on_cancel), job);
    gtk_box_append(GTK_BOX(box), label);
    gtk_box_append(GTK_BOX(box), GTK_WIDGET(job->bar));
    gtk_box_append(GTK_BOX(box), cancel);
    gtk_window_set_child(job->progress, box);
    gtk_window_present(job->progress);
    job->timer = g_timeout_add(100, show_progress, job);
    job->thread = g_thread_new("ee-audit", load_worker, job);
}

static void on_audit_chosen(GObject *source, GAsyncResult *result, gpointer user)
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
            ee_gtk_open_audit(gtk_window_get_application(parent), parent, paths, NULL);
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

/* File > Open Audit Logs...: one or more files, Windows' types */
void ee_gtk_choose_audit(GtkApplication *app, GtkWindow *parent)
{
    static const char *const all_types[] = {"pdf", "zip", "csv", "tsv"};
    static const char *const export_types[] = {"csv", "tsv"};
    GtkFileDialog *d = gtk_file_dialog_new();
    GtkFileFilter *f[4];
    GListStore *filters = g_list_store_new(GTK_TYPE_FILE_FILTER);
    size_t i;
    (void)app;
    f[0] = file_filter("Audit logs and exports (*.pdf;*.zip;*.csv;*.tsv)", all_types, 4);
    f[1] = file_filter("Audit log PDFs (*.pdf;*.zip)", all_types, 2);
    f[2] = file_filter("Audit log exports (*.csv;*.tsv)", export_types, 2);
    f[3] = gtk_file_filter_new();
    gtk_file_filter_set_name(f[3], "All files");
    gtk_file_filter_add_pattern(f[3], "*");
    for (i = 0; i < G_N_ELEMENTS(f); i++)
    {
        g_list_store_append(filters, f[i]);
        g_object_unref(f[i]);
    }
    gtk_file_dialog_set_title(d, "Open Audit Logs");
    gtk_file_dialog_set_filters(d, G_LIST_MODEL(filters));
    gtk_file_dialog_open_multiple(d, parent, NULL, on_audit_chosen, g_object_ref(parent));
    g_object_unref(filters);
    g_object_unref(d);
}
