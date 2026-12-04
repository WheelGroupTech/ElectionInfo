/**
 * @file results_window.c
 * @brief The Election Results window in GTK 4, as Windows' (main.c, "Election Results window
 *        (1.5)"): File > Open Election Results... loads the files behind a progress window
 *        with Cancel, and each election opens a window of its own: a row per contest and
 *        choice (Over Votes and Under Votes too when the files give them), View > Totals or
 *        By Precinct, Reset View, a heading click to sort (again to reverse; counts largest
 *        first), Copy (Ctrl+C, or the right-click menu), File > Export Election Results...
 *        (Displayed view or All detail) and right-click Export Selected..., Filter... (Ctrl+L;
 *        the shared Filter window, Windows' results rules) and Reset Filter, Reports > Display
 *        Turnout Report...
 *        (a window of a row per precinct counted: sorted by a heading click, with Copy,
 *        Include / Exclude Precinct and Export Selected... / All...) and Display Load Summary...
 *        (open by itself when the files disagree), Compare > Compare with <another results
 *        window or a CVR window> (a window of every figure compared, colored as on Windows,
 *        with Show Differences Only, Copy and Export Compare...; a CVR window's Compare menu
 *        opens it too), Edit > Options... (zoom, a column per
 *        vote type, the party shown first in a primary) and Windows' status line. The rows
 *        come from the engine through ee_ui_results.h (plain C).
 */

#include "app_gtk.h"
#include "ee_ui_audit.h" /* (Check Ballot Counts with an audit window) */
#include "ee_ui_cvr.h"
#include "ee_ui_results.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct ResultsWindow ResultsWindow;
typedef struct ResOptions ResOptions;
typedef struct TurnoutWindow TurnoutWindow;
typedef struct ResCmpWindow ResCmpWindow;

struct ResultsWindow
{
    GtkApplication *app;
    GtkWindow *window;
    EeUiResults *res;
    EeRows *rows;
    GtkColumnView *view;
    GtkLabel *status;
    GtkWindow *summary;        /* the Load Summary while it is open */
    ResOptions *options;       /* the Options window while it is open */
    FilterDialog *filter;      /* the Filter window while it is open */
    TurnoutWindow *turnout;    /* the Turnout Report while it is open */
    GtkWindow *export_win;     /* --export-window: the Export Election Results window */
    GtkWidget *menu;           /* the right-click menu while it is open */
    GMenu *compare_menu;       /* the menu's Compare section: the other results windows */
    guint serial;              /* the Compare menu's name for the window */
    GtkWindow *snap_compare;   /* --compare results: its Compare window (weak) */
    int zoom;                  /* the list's text size (Options) */
    gboolean rebuilding;       /* columns being replaced, or the arrow set: ignore the sorter */
    gboolean closed;           /* the window is gone (the struct stays while refs remain) */
    int refs;
    EeGtkResultsSnapshot snap; /* --snapshot (snap.png NULL: none) */
    char *snap_png;
    int snap_tries;
};

static GtkCssProvider *g_zoom_css; /* the results lists' text size (one zoom for them all) */

static void results_unref(ResultsWindow *rw)
{
    if (--rw->refs == 0)
    {
        EeUiResults_Free(rw->res);
        g_clear_object(&rw->rows);
        g_clear_object(&rw->compare_menu);
        g_free(rw->snap_png);
        g_free(rw);
    }
}

static void alert(GtkWindow *over, const char *message)
{
    GtkAlertDialog *d = gtk_alert_dialog_new("%s", message);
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

static void set_status(ResultsWindow *rw)
{
    gtk_label_set_text(rw->status, EeUiResults_StatusText(rw->res));
}

/* the heading's arrow where the bridge has sorted (none for the loaded order) */
static void show_sort_arrow(ResultsWindow *rw)
{
    int asc = 1, col = EeUiResults_SortColumn(rw->res, &asc);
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
    g_simple_action_set_enabled(
        G_SIMPLE_ACTION(g_action_map_lookup_action(G_ACTION_MAP(rw->window), "reset-view")),
        col >= 0); /* (grayed while the rows are in the loaded order, as on Windows) */
}

/* the rows again in the bridge's (new) order */
static void rows_changed(ResultsWindow *rw)
{
    guint n = rw->rows->count;
    gtk_selection_model_unselect_all(gtk_column_view_get_model(rw->view));
    g_list_model_items_changed(G_LIST_MODEL(rw->rows), 0, n, n);
}

/* a heading clicked: Windows' order (the same column again turns it around; a new one sorts
 * text A to Z, counts largest first), sorted on the UI thread, one arrow only */
static void on_sorter_changed(GtkSorter *sorter, GtkSorterChange change, gpointer user)
{
    ResultsWindow *rw = (ResultsWindow *)user;
    GtkColumnViewColumn *col;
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
    EeUiResults_ClickHeading(rw->res,
                             (int)GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(col), "column")));
    show_sort_arrow(rw);
    rows_changed(rw);
}

static void copy_selection(ResultsWindow *rw)
{
    guint n = 0;
    uint32_t *rows = view_selection(rw->view, rw->rows->count, &n);
    char *text = n > 0 ? EeUiResults_CopyText(rw->res, rows, n) : NULL;
    if (text != NULL)
    {
        gdk_clipboard_set_text(gtk_widget_get_clipboard(GTK_WIDGET(rw->window)), text);
        free(text);
    }
    g_free(rows);
}

static gboolean drop_menu(gpointer user)
{
    ResultsWindow *rw = (ResultsWindow *)user;
    if (!rw->closed && rw->menu != NULL && !gtk_widget_get_visible(rw->menu))
    {
        gtk_widget_unparent(rw->menu);
        rw->menu = NULL;
    }
    results_unref(rw);
    return G_SOURCE_REMOVE;
}

static void on_menu_closed(GtkPopover *popover, gpointer user)
{
    ResultsWindow *rw = (ResultsWindow *)user;
    (void)popover;
    rw->refs++;
    g_idle_add(drop_menu, rw); /* (later: the menu's action runs after "closed") */
}

/* the right-click menu, as on Windows: Copy, Export Selected... (the row clicked selected
 * first) */
static void on_right_click(GtkGestureClick *g, int n_press, double x, double y, gpointer user)
{
    ResultsWindow *rw = (ResultsWindow *)user;
    GtkWidget *label = gtk_event_controller_get_widget(GTK_EVENT_CONTROLLER(g));
    GtkSelectionModel *model = gtk_column_view_get_model(rw->view);
    guint row = GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(label), "row"));
    GMenu *menu, *section;
    graphene_point_t at;
    (void)n_press;
    if (rw->closed || row >= rw->rows->count)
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
    if (rw->menu != NULL)
    {
        gtk_widget_unparent(rw->menu);
    }
    rw->menu = gtk_popover_menu_new_from_model(G_MENU_MODEL(menu));
    gtk_widget_set_parent(rw->menu, GTK_WIDGET(rw->view));
    gtk_popover_set_has_arrow(GTK_POPOVER(rw->menu), FALSE);
    gtk_widget_set_halign(rw->menu, GTK_ALIGN_START);
    g_signal_connect(rw->menu, "closed", G_CALLBACK(on_menu_closed), rw);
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

static void cell_setup(GtkSignalListItemFactory *f, GtkListItem *item, gpointer user)
{
    ResultsWindow *rw = (ResultsWindow *)user;
    GtkWidget *label = gtk_label_new(NULL);
    GtkGesture *click = gtk_gesture_click_new();
    gboolean numeric = GPOINTER_TO_INT(g_object_get_data(G_OBJECT(f), "numeric"));
    gtk_label_set_xalign(GTK_LABEL(label), numeric ? 1.0f : 0.0f);
    gtk_label_set_ellipsize(GTK_LABEL(label), PANGO_ELLIPSIZE_END);
    gtk_label_set_single_line_mode(GTK_LABEL(label), TRUE);
    gtk_gesture_single_set_button(GTK_GESTURE_SINGLE(click), GDK_BUTTON_SECONDARY);
    g_signal_connect(click, "pressed", G_CALLBACK(on_right_click), rw);
    gtk_widget_add_controller(label, GTK_EVENT_CONTROLLER(click));
    gtk_list_item_set_child(item, label);
}

static void cell_bind(GtkSignalListItemFactory *f, GtkListItem *item, gpointer user)
{
    ResultsWindow *rw = (ResultsWindow *)user;
    EeRow *row = EE_ROW(gtk_list_item_get_item(item));
    GtkWidget *label = gtk_list_item_get_child(item);
    int c = (int)GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(f), "column"));
    char cell[1024];
    g_object_set_data(G_OBJECT(label), "row", GUINT_TO_POINTER(row->index));
    gtk_label_set_text(GTK_LABEL(label),
                       EeUiResults_Cell(rw->res, row->index, c, cell, sizeof(cell)));
}

/* the zoom: the results lists' text size, as on Windows */
static void apply_zoom_css(GtkWidget *widget, int zoom)
{
    char css[96];
    if (g_zoom_css == NULL)
    {
        g_zoom_css = gtk_css_provider_new();
        gtk_style_context_add_provider_for_display(gtk_widget_get_display(widget),
                                                   GTK_STYLE_PROVIDER(g_zoom_css),
                                                   GTK_STYLE_PROVIDER_PRIORITY_APPLICATION);
    }
    g_snprintf(css, sizeof(css), "columnview.results-list { font-size: %d%%; }", zoom);
    gtk_css_provider_load_from_string(g_zoom_css, css);
}

static int turnout_rebuild(TurnoutWindow *tw);

/* the columns of the view, at Windows' widths for the zoom (wider when the heading needs it),
 * and a new row model (and the open Turnout Report's, as Windows' Res_Rebuild refreshes it) */
static void rebuild(ResultsWindow *rw)
{
    GListModel *cols = gtk_column_view_get_columns(rw->view);
    GtkSelectionModel *sel;
    int c, nc = EeUiResults_Columns(rw->res);
    rw->rebuilding = TRUE;
    while (g_list_model_get_n_items(cols) > 0)
    {
        GtkColumnViewColumn *col = g_list_model_get_item(cols, 0);
        gtk_column_view_remove_column(rw->view, col);
        g_object_unref(col);
    }
    for (c = 0; c < nc; c++)
    {
        const char *title = EeUiResults_ColumnTitle(rw->res, c);
        GtkListItemFactory *f = gtk_signal_list_item_factory_new();
        GtkColumnViewColumn *col;
        GtkSorter *sorter;
        int width = EeUiResults_ColumnWidth(rw->res, c) * rw->zoom / 100;
        /* (the heading in bold, at the zoom, and the arrow: measured in the window's font, as
         * a new zoom reaches the table's font only when it is next drawn) */
        int need = text_width(GTK_WIDGET(rw->window), title) * 11 / 10 * rw->zoom / 100 + 40;
        g_object_set_data(G_OBJECT(f), "column", GUINT_TO_POINTER((guint)c));
        g_object_set_data(G_OBJECT(f),
                          "numeric",
                          GINT_TO_POINTER(EeUiResults_ColumnNumeric(rw->res, c)));
        g_signal_connect(f, "setup", G_CALLBACK(cell_setup), rw);
        g_signal_connect(f, "bind", G_CALLBACK(cell_bind), rw);
        col = gtk_column_view_column_new(title, f);
        g_object_set_data(G_OBJECT(col), "column", GUINT_TO_POINTER((guint)c));
        gtk_column_view_column_set_resizable(col, TRUE);
        gtk_column_view_column_set_fixed_width(col, need > width ? need : width);
        sorter = GTK_SORTER(gtk_custom_sorter_new(no_compare, NULL, NULL));
        gtk_column_view_column_set_sorter(col, sorter);
        g_object_unref(sorter);
        gtk_column_view_append_column(rw->view, col);
        g_object_unref(col);
    }
    g_clear_object(&rw->rows);
    rw->rows = ee_rows_new(EeUiResults_Rows(rw->res));
    sel = GTK_SELECTION_MODEL(gtk_multi_selection_new(G_LIST_MODEL(g_object_ref(rw->rows))));
    gtk_column_view_set_model(rw->view, sel);
    g_object_unref(sel);
    rw->rebuilding = FALSE;
    show_sort_arrow(rw);
    set_status(rw);
    if (rw->turnout != NULL)
    {
        turnout_rebuild(rw->turnout);
    }
}

/* View's check marks */
static void show_view_state(ResultsWindow *rw)
{
    GAction *a = g_action_map_lookup_action(G_ACTION_MAP(rw->window), "view-totals");
    g_simple_action_set_state(G_SIMPLE_ACTION(a),
                              g_variant_new_boolean(!EeUiResults_ByPrecinct(rw->res)));
    a = g_action_map_lookup_action(G_ACTION_MAP(rw->window), "view-precinct");
    g_simple_action_set_state(G_SIMPLE_ACTION(a),
                              g_variant_new_boolean(EeUiResults_ByPrecinct(rw->res)));
}

/* View > Totals / By Precinct, and Options: the rows and columns again (Windows' Res_Rebuild) */
static void set_view(ResultsWindow *rw, gboolean by_precinct, int show_vt, int party_first)
{
    if (!EeUiResults_SetView(rw->res, by_precinct, show_vt, party_first))
    {
        alert(rw->window, "Out of memory.");
    }
    rebuild(rw);
    show_view_state(rw);
}

/* -------------------------------------------------------------------------- */
/* Load Summary and Options                                                   */
/* -------------------------------------------------------------------------- */

static void on_summary_destroy(GtkWidget *widget, gpointer user)
{
    ResultsWindow *rw = (ResultsWindow *)user;
    (void)widget;
    rw->summary = NULL;
    results_unref(rw);
}

static void on_window_ok(GtkButton *button, gpointer user)
{
    (void)button;
    gtk_window_destroy(GTK_WINDOW(user));
}

/* Reports > Display Load Summary...: the files, the one shown, every note and difference, in
 * a text window with OK, modal over the results, as Windows shows it */
static void show_load_summary(ResultsWindow *rw)
{
    GtkWidget *box, *scroll, *view, *bottom, *ok;
    GtkShortcutController *keys;
    if (rw->summary != NULL)
    {
        gtk_window_present(rw->summary);
        return;
    }
    rw->summary = GTK_WINDOW(gtk_window_new());
    gtk_window_set_title(rw->summary, "Election Results Load Summary");
    gtk_window_set_transient_for(rw->summary, rw->window);
    gtk_window_set_modal(rw->summary, TRUE);
    gtk_window_set_destroy_with_parent(rw->summary, TRUE);
    gtk_window_set_default_size(rw->summary, 640, 400);
    box = gtk_box_new(GTK_ORIENTATION_VERTICAL, 8);
    gtk_widget_set_margin_start(box, 12);
    gtk_widget_set_margin_end(box, 12);
    gtk_widget_set_margin_top(box, 12);
    gtk_widget_set_margin_bottom(box, 12);
    view = gtk_text_view_new();
    gtk_text_view_set_editable(GTK_TEXT_VIEW(view), FALSE);
    gtk_text_view_set_cursor_visible(GTK_TEXT_VIEW(view), FALSE);
    gtk_text_view_set_wrap_mode(GTK_TEXT_VIEW(view), GTK_WRAP_WORD_CHAR);
    gtk_text_view_set_left_margin(GTK_TEXT_VIEW(view), 6);
    gtk_text_view_set_right_margin(GTK_TEXT_VIEW(view), 6);
    gtk_text_view_set_top_margin(GTK_TEXT_VIEW(view), 6);
    gtk_text_buffer_set_text(gtk_text_view_get_buffer(GTK_TEXT_VIEW(view)),
                             EeUiResults_LoadSummary(rw->res),
                             -1);
    scroll = gtk_scrolled_window_new();
    gtk_scrolled_window_set_child(GTK_SCROLLED_WINDOW(scroll), view);
    gtk_scrolled_window_set_has_frame(GTK_SCROLLED_WINDOW(scroll), TRUE);
    gtk_widget_set_vexpand(scroll, TRUE);
    gtk_box_append(GTK_BOX(box), scroll);
    bottom = gtk_box_new(GTK_ORIENTATION_HORIZONTAL, 6);
    gtk_widget_set_halign(bottom, GTK_ALIGN_END);
    ok = gtk_button_new_with_mnemonic("_OK");
    gtk_widget_add_css_class(ok, "suggested-action");
    g_signal_connect(ok, "clicked", G_CALLBACK(on_window_ok), rw->summary);
    gtk_box_append(GTK_BOX(bottom), ok);
    gtk_box_append(GTK_BOX(box), bottom);
    gtk_window_set_child(rw->summary, box);
    gtk_window_set_default_widget(rw->summary, ok);
    keys = GTK_SHORTCUT_CONTROLLER(gtk_shortcut_controller_new());
    gtk_shortcut_controller_add_shortcut(
        keys,
        gtk_shortcut_new(gtk_shortcut_trigger_parse_string("Escape"),
                         gtk_named_action_new("window.close")));
    gtk_widget_add_controller(GTK_WIDGET(rw->summary), GTK_EVENT_CONTROLLER(keys));
    rw->refs++;
    g_signal_connect(rw->summary, "destroy", G_CALLBACK(on_summary_destroy), rw);
    gtk_window_present(rw->summary);
    gtk_widget_grab_focus(ok);
}

struct ResOptions
{
    ResultsWindow *rw;
    GtkWindow *win;
    GtkSpinButton *zoom;
    GtkCheckButton *vote_types;
    GtkCheckButton *rep;
    GtkCheckButton *dem;
};

/* the Options window's OK (and --zoom, --vote-types, --party-first): the view again when the
 * vote types, the party or the zoom changed (Windows' App_ShowResultsOptions) */
static void set_options(ResultsWindow *rw, const EeUiResultsOptions *o, gboolean save)
{
    int zoom = EeUiOptions_ClampZoom(o->zoom_percent);
    gboolean again = zoom != rw->zoom ||
                     (o->show_vote_types != 0) != EeUiResults_ShowVoteTypes(rw->res) ||
                     o->party_first != EeUiResults_PartyFirst(rw->res);
    if (zoom != rw->zoom)
    {
        rw->zoom = zoom;
        apply_zoom_css(GTK_WIDGET(rw->window), zoom);
    }
    if (save)
    {
        EeUiResultsOptions s = *o;
        s.zoom_percent = zoom;
        if (!EeUiResultsOptions_Save(&s))
        {
            fprintf(stderr, "could not save the options\n");
        }
    }
    if (again)
    {
        set_view(rw, EeUiResults_ByPrecinct(rw->res), o->show_vote_types, o->party_first);
    }
}

static void ro_on_ok(GtkButton *button, gpointer user)
{
    ResOptions *d = (ResOptions *)user;
    ResultsWindow *rw = d->rw;
    EeUiResultsOptions o;
    (void)button;
    gtk_spin_button_update(d->zoom); /* (a number typed but not yet taken) */
    o.zoom_percent = gtk_spin_button_get_value_as_int(d->zoom);
    o.show_vote_types = gtk_check_button_get_active(d->vote_types) ? 1 : 0;
    o.party_first = gtk_check_button_get_active(d->dem) ? EE_UI_PARTY_DEM : EE_UI_PARTY_REP;
    gtk_window_destroy(d->win);
    if (!rw->closed)
    {
        set_options(rw, &o, TRUE);
    }
}

static void ro_on_cancel(GtkButton *button, gpointer user)
{
    (void)button;
    gtk_window_destroy(((ResOptions *)user)->win);
}

static void ro_on_destroy(GtkWidget *widget, gpointer user)
{
    ResOptions *d = (ResOptions *)user;
    (void)widget;
    if (d->rw->options == d)
    {
        d->rw->options = NULL;
    }
    results_unref(d->rw);
    g_free(d);
}

/* Edit > Options...: Windows' "Election Results Options", OK and Cancel (Esc) */
static void show_options(ResultsWindow *rw)
{
    ResOptions *d;
    GtkWidget *box, *row, *bottom, *ok, *cancel, *radios;
    GtkShortcutController *keys;
    if (rw->options != NULL)
    {
        gtk_window_present(rw->options->win);
        return;
    }
    d = g_new0(ResOptions, 1);
    d->rw = rw;
    rw->refs++;
    rw->options = d;
    d->win = GTK_WINDOW(gtk_window_new());
    gtk_window_set_title(d->win, "Election Results Options");
    gtk_window_set_transient_for(d->win, rw->window);
    gtk_window_set_modal(d->win, TRUE);
    gtk_window_set_resizable(d->win, FALSE);
    gtk_window_set_destroy_with_parent(d->win, TRUE);
    box = gtk_box_new(GTK_ORIENTATION_VERTICAL, 10);
    gtk_widget_set_margin_start(box, 16);
    gtk_widget_set_margin_end(box, 16);
    gtk_widget_set_margin_top(box, 16);
    gtk_widget_set_margin_bottom(box, 16);

    row = gtk_box_new(GTK_ORIENTATION_HORIZONTAL, 6);
    gtk_box_append(GTK_BOX(row), gtk_label_new("Zoom:"));
    d->zoom = GTK_SPIN_BUTTON(gtk_spin_button_new_with_range(EE_UI_ZOOM_MIN, EE_UI_ZOOM_MAX, 1));
    gtk_spin_button_set_numeric(d->zoom, TRUE);
    gtk_spin_button_set_value(d->zoom, rw->zoom);
    gtk_editable_set_width_chars(GTK_EDITABLE(d->zoom), 4);
    gtk_box_append(GTK_BOX(row), GTK_WIDGET(d->zoom));
    gtk_box_append(GTK_BOX(row), gtk_label_new("%  (50\342\200\223250)")); /* (an en dash) */
    gtk_box_append(GTK_BOX(box), row);

    d->vote_types =
        GTK_CHECK_BUTTON(gtk_check_button_new_with_label("Show a column for each vote type"));
    gtk_check_button_set_active(d->vote_types, EeUiResults_ShowVoteTypes(rw->res) != 0);
    gtk_box_append(GTK_BOX(box), GTK_WIDGET(d->vote_types));

    row = gtk_label_new("Party to display first in a primary:");
    gtk_label_set_xalign(GTK_LABEL(row), 0.0f);
    gtk_box_append(GTK_BOX(box), row);
    radios = gtk_box_new(GTK_ORIENTATION_HORIZONTAL, 18);
    gtk_widget_set_margin_start(radios, 10);
    d->rep = GTK_CHECK_BUTTON(gtk_check_button_new_with_label("Republican"));
    d->dem = GTK_CHECK_BUTTON(gtk_check_button_new_with_label("Democratic"));
    gtk_check_button_set_group(d->dem, d->rep);
    gtk_check_button_set_active(EeUiResults_PartyFirst(rw->res) == EE_UI_PARTY_DEM ? d->dem
                                                                                   : d->rep,
                                TRUE);
    gtk_box_append(GTK_BOX(radios), GTK_WIDGET(d->rep));
    gtk_box_append(GTK_BOX(radios), GTK_WIDGET(d->dem));
    gtk_box_append(GTK_BOX(box), radios);

    bottom = gtk_box_new(GTK_ORIENTATION_HORIZONTAL, 6);
    gtk_widget_set_halign(bottom, GTK_ALIGN_END);
    gtk_widget_set_margin_top(bottom, 8);
    ok = gtk_button_new_with_mnemonic("_OK");
    gtk_widget_add_css_class(ok, "suggested-action");
    g_signal_connect(ok, "clicked", G_CALLBACK(ro_on_ok), d);
    cancel = gtk_button_new_with_mnemonic("_Cancel");
    g_signal_connect(cancel, "clicked", G_CALLBACK(ro_on_cancel), d);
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
    g_signal_connect(d->win, "destroy", G_CALLBACK(ro_on_destroy), d);
    gtk_window_present(d->win);
}

/* -------------------------------------------------------------------------- */
/* Export (Windows' File > Export Election Results...: the layout, then where */
/* to save it; right-click Export Selected...: the displayed view)            */
/* -------------------------------------------------------------------------- */

static void export_to(ResultsWindow *rw,
                      const char *path,
                      int layout,
                      const uint32_t *rows,
                      guint n)
{
    char err[256];
    gint64 started = g_get_monotonic_time();
    long wrote =
        EeUiResults_Export(rw->res, path, layout, rows, n, export_delim(path), err, sizeof(err));
    if (wrote < 0)
    {
        fprintf(stderr, "results export: %s\n", err);
        alert(rw->window, err);
        return;
    }
    fprintf(stderr,
            "exported %ld %s in %.2f s\n",
            wrote,
            layout == EE_UI_RESULTS_EXPORT_DETAIL && rows == NULL ? "detail records" : "rows",
            (g_get_monotonic_time() - started) / 1e6);
}

typedef struct ResExport
{
    ResultsWindow *rw;
    int layout;
    uint32_t *rows; /* Export Selected...'s, or NULL */
    guint n;
    GtkWindow *win; /* the layout window while it is open */
    GtkCheckButton *view;
    GtkCheckButton *detail;
} ResExport;

static void res_export_free(ResExport *e)
{
    results_unref(e->rw);
    g_free(e->rows);
    g_free(e);
}

static void on_export_chosen(GObject *source, GAsyncResult *result, gpointer user)
{
    ResExport *e = (ResExport *)user;
    GFile *file = gtk_file_dialog_save_finish(GTK_FILE_DIALOG(source), result, NULL);
    if (file != NULL)
    {
        char *path = g_file_get_path(file);
        if (path != NULL && !e->rw->closed)
        {
            char *named = export_named(path);
            export_to(e->rw, named, e->layout, e->rows, e->n);
            g_free(named);
        }
        g_free(path);
        g_object_unref(file);
    }
    res_export_free(e);
}

/* the Save dialog (UTF-8 CSV or TSV), with Windows' suggested name */
static void export_choose_file(ResExport *e)
{
    GtkFileDialog *d = gtk_file_dialog_new();
    GListModel *filters = export_filters();
    char name[512];
    EeUiResults_ExportName(e->rw->res, e->layout, e->rows != NULL, name, sizeof(name));
    gtk_file_dialog_set_title(d, "Export");
    gtk_file_dialog_set_filters(d, filters);
    gtk_file_dialog_set_initial_name(d, name);
    gtk_file_dialog_save(d, e->rw->window, NULL, on_export_chosen, e);
    g_object_unref(filters);
    g_object_unref(d);
}

static void on_export_layout_ok(GtkButton *button, gpointer user)
{
    ResExport *e = (ResExport *)user;
    GtkWindow *win = e->win;
    (void)button;
    e->layout = gtk_check_button_get_active(e->detail) ? EE_UI_RESULTS_EXPORT_DETAIL
                                                       : EE_UI_RESULTS_EXPORT_VIEW;
    EeUiResults_SetExportLayout(e->layout); /* (kept for the next export, as on Windows) */
    e->win = NULL;                          /* (the export goes on: not freed with the window) */
    gtk_window_destroy(win);
    if (e->rw->closed)
    {
        res_export_free(e);
        return;
    }
    export_choose_file(e);
}

static void on_export_layout_cancel(GtkButton *button, gpointer user)
{
    (void)button;
    gtk_window_destroy(((ResExport *)user)->win);
}

static void on_export_layout_destroy(GtkWidget *widget, gpointer user)
{
    ResExport *e = (ResExport *)user;
    (void)widget;
    if (e->win != NULL)
    {
        res_export_free(e); /* (closed without OK) */
    }
}

/* File > Export Election Results...: Windows' "Export Election Results" window (Displayed view
 * or All detail, the last choice first), then the Save dialog. Returns the layout window. */
static GtkWindow *export_results(ResultsWindow *rw)
{
    ResExport *e = g_new0(ResExport, 1);
    GtkWidget *box, *label, *bottom, *ok, *cancel;
    GtkShortcutController *keys;
    e->rw = rw;
    rw->refs++; /* (res_export_free) */
    e->win = GTK_WINDOW(gtk_window_new());
    gtk_window_set_title(e->win, "Export Election Results");
    gtk_window_set_transient_for(e->win, rw->window);
    gtk_window_set_modal(e->win, TRUE);
    gtk_window_set_resizable(e->win, FALSE);
    gtk_window_set_destroy_with_parent(e->win, TRUE);
    box = gtk_box_new(GTK_ORIENTATION_VERTICAL, 8);
    gtk_widget_set_margin_start(box, 16);
    gtk_widget_set_margin_end(box, 16);
    gtk_widget_set_margin_top(box, 14);
    gtk_widget_set_margin_bottom(box, 14);
    label = gtk_label_new("Export the election results as:");
    gtk_label_set_xalign(GTK_LABEL(label), 0.0f);
    gtk_box_append(GTK_BOX(box), label);
    e->view = GTK_CHECK_BUTTON(gtk_check_button_new_with_label(
        "Displayed view: the rows and columns shown (filter, view, sort)"));
    e->detail = GTK_CHECK_BUTTON(
        gtk_check_button_new_with_label("All detail (reloadable): every precinct and vote type"));
    gtk_check_button_set_group(e->detail, e->view);
    gtk_check_button_set_active(
        EeUiResults_ExportLayout() == EE_UI_RESULTS_EXPORT_DETAIL ? e->detail : e->view,
        TRUE);
    gtk_widget_set_margin_start(GTK_WIDGET(e->view), 8);
    gtk_widget_set_margin_start(GTK_WIDGET(e->detail), 8);
    gtk_box_append(GTK_BOX(box), GTK_WIDGET(e->view));
    gtk_box_append(GTK_BOX(box), GTK_WIDGET(e->detail));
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
    gtk_widget_grab_focus(EeUiResults_ExportLayout() == EE_UI_RESULTS_EXPORT_DETAIL
                              ? GTK_WIDGET(e->detail)
                              : GTK_WIDGET(e->view));
    return e->win;
}

/* the right-click menu's Export Selected...: the selected rows in the displayed view */
static void export_selected(ResultsWindow *rw)
{
    ResExport *e;
    guint n = 0;
    uint32_t *rows = view_selection(rw->view, rw->rows->count, &n);
    if (n == 0)
    {
        g_free(rows);
        return;
    }
    e = g_new0(ResExport, 1);
    e->rw = rw;
    rw->refs++; /* (res_export_free) */
    e->layout = EE_UI_RESULTS_EXPORT_VIEW;
    e->rows = rows;
    e->n = n;
    export_choose_file(e);
}

/* -------------------------------------------------------------------------- */
/* Commands                                                                   */
/* -------------------------------------------------------------------------- */

static void action_open(GSimpleAction *action, GVariant *param, gpointer user)
{
    ResultsWindow *rw = (ResultsWindow *)user;
    (void)action;
    (void)param;
    ee_gtk_choose_voter_list(rw->app, rw->window);
}

static void action_open_cvr(GSimpleAction *action, GVariant *param, gpointer user)
{
    ResultsWindow *rw = (ResultsWindow *)user;
    (void)action;
    (void)param;
    ee_gtk_choose_cvr(rw->app, rw->window);
}

static void action_open_roster(GSimpleAction *action, GVariant *param, gpointer user)
{
    ResultsWindow *rw = (ResultsWindow *)user;
    (void)action;
    (void)param;
    ee_gtk_choose_roster(rw->app, rw->window);
}

static void action_open_results(GSimpleAction *action, GVariant *param, gpointer user)
{
    ResultsWindow *rw = (ResultsWindow *)user;
    (void)action;
    (void)param;
    ee_gtk_choose_results(rw->app, rw->window);
}

/* File > Open Audit Logs...: a window of its own for each election, as on Windows */
static void action_open_audit(GSimpleAction *action, GVariant *param, gpointer user)
{
    ResultsWindow *rw = (ResultsWindow *)user;
    (void)action;
    (void)param;
    ee_gtk_choose_audit(rw->app, rw->window);
}

static void action_close(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    gtk_window_close(((ResultsWindow *)user)->window);
}

static void action_quit(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    g_application_quit(G_APPLICATION(((ResultsWindow *)user)->app));
}

static void action_copy(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    copy_selection((ResultsWindow *)user);
}

static void action_export(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    export_results((ResultsWindow *)user);
}

static void action_export_selected(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    export_selected((ResultsWindow *)user);
}

static void action_options(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    show_options((ResultsWindow *)user);
}

/* View > Totals and By Precinct: check items, as on Windows (By Precinct grayed without
 * precinct detail) */
static void action_view(GSimpleAction *action, GVariant *value, gpointer user)
{
    ResultsWindow *rw = (ResultsWindow *)user;
    gboolean precinct = strcmp(g_action_get_name(G_ACTION(action)), "view-precinct") == 0;
    (void)value;
    if (precinct != (EeUiResults_ByPrecinct(rw->res) != 0))
    {
        set_view(rw, precinct, EeUiResults_ShowVoteTypes(rw->res), EeUiResults_PartyFirst(rw->res));
    }
    else
    {
        show_view_state(rw); /* (the view shown again: it stays checked, as on Windows) */
    }
}

/* View > Reset View: back to the order the rows had when loaded */
static void action_reset_view(GSimpleAction *action, GVariant *param, gpointer user)
{
    ResultsWindow *rw = (ResultsWindow *)user;
    (void)action;
    (void)param;
    if (EeUiResults_SortColumn(rw->res, NULL) >= 0)
    {
        EeUiResults_Sort(rw->res, -1, 1);
        show_sort_arrow(rw);
        rows_changed(rw);
    }
}

static void action_summary(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    show_load_summary((ResultsWindow *)user);
}

static void action_about(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    ee_gtk_show_about(((ResultsWindow *)user)->window);
}

/* Help > <topic> (Windows' App_ShowHelpTopicOn) */
static void action_help(GSimpleAction *action, GVariant *param, gpointer user)
{
    ResultsWindow *w = (ResultsWindow *)user;
    (void)action;
    ee_gtk_show_help(w->window, EE_UI_HELP_RESULTS, g_variant_get_uint32(param));
}

/* -------------------------------------------------------------------------- */
/* Filter (Windows' results Filter window, the shared one of app_main.c)      */
/* -------------------------------------------------------------------------- */

/* Filter > Reset Filter: available while rules are listed, as on Windows */
static void show_filter_state(ResultsWindow *rw)
{
    g_simple_action_set_enabled(
        G_SIMPLE_ACTION(g_action_map_lookup_action(G_ACTION_MAP(rw->window), "reset-filter")),
        EeUiResults_RuleCount(rw->res) > 0);
}

/* the rules applied (OK, Apply, Reset Filter): what is counted and shown, made again */
static void set_rules(ResultsWindow *rw, const EeUiRule *rules, uint32_t n)
{
    if (!EeUiResults_SetRules(rw->res, rules, n))
    {
        alert(rw->window, "Out of memory.");
    }
    rebuild(rw); /* (a vote type rule takes its column away) */
    show_filter_state(rw);
}

static const char *filter_title(void *ctx, uint32_t column)
{
    return EeUiResults_FilterTitle(((ResultsWindow *)ctx)->res, column);
}

static unsigned filter_relations(void *ctx, uint32_t column)
{
    (void)ctx;
    (void)column;
    return (1u << EE_UI_REL_IS) | (1u << EE_UI_REL_IS_NOT); /* (Windows' results filter) */
}

static char **filter_values(void *ctx, uint32_t column)
{
    uint32_t n = 0, i;
    char **vals = EeUiResults_FilterValues(((ResultsWindow *)ctx)->res, column, &n);
    char **out = g_new0(char *, n + 1);
    for (i = 0; i < n; i++)
    {
        out[i] = g_strdup(vals[i]);
    }
    EeUiResults_FreeValues(vals, n);
    return out;
}

static int filter_rule_is_valid(void *ctx, const EeUiRule *rule, char *why, size_t whycap)
{
    (void)ctx;
    return EeUiResults_RuleIsValid(rule, why, whycap);
}

static void filter_apply(void *ctx, const EeUiRule *rules, uint32_t n)
{
    ResultsWindow *rw = (ResultsWindow *)ctx;
    if (!rw->closed)
    {
        set_rules(rw, rules, n);
    }
}

static void filter_file_name(void *ctx, char *out, size_t cap)
{
    EeUiResults_FilterFileName(((ResultsWindow *)ctx)->res, out, cap);
}

static int filter_save(void *ctx,
                       const char *path,
                       const EeUiRule *rules,
                       uint32_t n,
                       char delim,
                       char *err,
                       size_t errcap)
{
    return EeUiResults_SaveFilter(((ResultsWindow *)ctx)->res, path, rules, n, delim, err, errcap);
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
    return EeUiResults_LoadFilter(((ResultsWindow *)ctx)->res,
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
    ResultsWindow *rw = (ResultsWindow *)ctx;
    rw->filter = NULL;
    results_unref(rw);
}

/* Filter > Filter... (Ctrl+L): Windows' "Election Explorer Results Filter" */
static void show_filter(ResultsWindow *rw)
{
    EeGtkFilterHost host;
    EeUiRule *rules;
    uint32_t i, n = EeUiResults_RuleCount(rw->res);
    if (rw->filter != NULL)
    {
        gtk_window_present(ee_gtk_filter_window_widget(rw->filter));
        return;
    }
    memset(&host, 0, sizeof(host));
    host.title = "Election Explorer Results Filter";
    host.prompt = "Count and display results matching these conditions:";
    host.ncols = EE_UI_RF_COUNT;
    host.column_title = filter_title;
    host.relations = filter_relations;
    host.values = filter_values;
    host.rule_is_valid = filter_rule_is_valid;
    host.apply = filter_apply;
    host.file_name = filter_file_name;
    host.save = filter_save;
    host.load = filter_load;
    host.closed = filter_closed;
    host.ctx = rw;
    rules = g_new0(EeUiRule, n > 0 ? n : 1);
    for (i = 0; i < n; i++)
    {
        EeUiResults_GetRule(rw->res, i, &rules[i]);
    }
    rw->refs++; /* (filter_closed) */
    rw->filter = ee_gtk_filter_window(rw->window, &host, rules, n);
    g_free(rules);
}

static void action_filter(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    show_filter((ResultsWindow *)user);
}

static void action_reset_filter(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    set_rules((ResultsWindow *)user, NULL, 0);
}

/* -------------------------------------------------------------------------- */
/* Turnout Report (Windows' Reports > Display Turnout Report...: a window of  */
/* its own, a row per precinct counted, made again with the results)         */
/* -------------------------------------------------------------------------- */

struct TurnoutWindow
{
    ResultsWindow *rw;
    GtkWindow *win;
    GtkColumnView *view;
    GtkLabel *status;
    GtkWidget *menu;     /* the right-click menu while it is open */
    EeRows *rows;
    gboolean rebuilding; /* columns being replaced, or the arrow set: ignore the sorter */
    gboolean closed;
    int refs;            /* the window, and each export dialog or menu still to finish */
};

static void turnout_unref(TurnoutWindow *tw)
{
    if (--tw->refs == 0)
    {
        g_clear_object(&tw->rows);
        results_unref(tw->rw);
        g_free(tw);
    }
}

/* the heading's arrow where the bridge has sorted (none for file order) */
static void turnout_show_arrow(TurnoutWindow *tw)
{
    int asc = 1, col = EeUiResults_TurnoutSortColumn(tw->rw->res, &asc);
    GtkColumnViewColumn *c =
        col >= 0 ? g_list_model_get_item(gtk_column_view_get_columns(tw->view), (guint)col) : NULL;
    tw->rebuilding = TRUE;
    gtk_column_view_sort_by_column(tw->view, NULL, GTK_SORT_ASCENDING);
    if (c != NULL)
    {
        gtk_column_view_sort_by_column(tw->view, c, asc ? GTK_SORT_ASCENDING : GTK_SORT_DESCENDING);
        g_object_unref(c);
    }
    tw->rebuilding = FALSE;
}

/* a heading clicked: Windows' order (again turns it around; a new column sorts the precincts A
 * to Z, the counts largest first), one arrow only */
static void on_turnout_sorter_changed(GtkSorter *sorter, GtkSorterChange change, gpointer user)
{
    TurnoutWindow *tw = (TurnoutWindow *)user;
    GtkColumnViewColumn *col;
    guint n = tw->rows->count;
    (void)change;
    if (tw->rebuilding || tw->closed)
    {
        return;
    }
    col = gtk_column_view_sorter_get_primary_sort_column(GTK_COLUMN_VIEW_SORTER(sorter));
    if (col == NULL)
    {
        return;
    }
    EeUiResults_TurnoutClickHeading(
        tw->rw->res,
        (int)GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(col), "column")));
    turnout_show_arrow(tw);
    gtk_selection_model_unselect_all(gtk_column_view_get_model(tw->view));
    g_list_model_items_changed(G_LIST_MODEL(tw->rows), 0, n, n);
}

static void turnout_alert(TurnoutWindow *tw, const char *message)
{
    alert(tw->win, message);
}

/* Copy (Ctrl+C or the right-click menu): the selected rows, every column, tab-separated */
static void turnout_copy(TurnoutWindow *tw)
{
    guint n = 0;
    uint32_t *rows = view_selection(tw->view, tw->rows->count, &n);
    char *text = n > 0 ? EeUiResults_TurnoutCopyText(tw->rw->res, rows, n) : NULL;
    if (text != NULL)
    {
        gdk_clipboard_set_text(gtk_widget_get_clipboard(GTK_WIDGET(tw->win)), text);
        free(text);
    }
    g_free(rows);
}

/* Include / Exclude: "Precinct is <name>" for each selected row, in the results' filter (the
 * results and this report are made again) */
static void turnout_filter(TurnoutWindow *tw, gboolean exclude)
{
    ResultsWindow *rw = tw->rw;
    guint n = 0;
    uint32_t *rows;
    int added;
    if (rw->closed)
    {
        return;
    }
    rows = view_selection(tw->view, tw->rows->count, &n);
    added = n > 0 ? EeUiResults_TurnoutFilter(rw->res, rows, n, exclude ? 1 : 0) : 0;
    g_free(rows);
    if (added < 0)
    {
        alert(rw->window, "Out of memory.");
    }
    if (added != 0)
    {
        rebuild(rw); /* (this report too) */
        show_filter_state(rw);
    }
}

static void turnout_export_to(TurnoutWindow *tw, const char *path, const uint32_t *rows, guint n)
{
    char err[256];
    long wrote =
        EeUiResults_TurnoutExport(tw->rw->res, path, rows, n, export_delim(path), err, sizeof(err));
    if (wrote < 0)
    {
        fprintf(stderr, "turnout export: %s\n", err);
        turnout_alert(tw, err);
        return;
    }
    fprintf(stderr, "exported %ld turnout rows\n", wrote);
}

typedef struct TurnoutExport
{
    TurnoutWindow *tw;
    uint32_t *rows; /* NULL: all */
    guint n;
} TurnoutExport;

static void on_turnout_export_chosen(GObject *source, GAsyncResult *result, gpointer user)
{
    TurnoutExport *e = (TurnoutExport *)user;
    GFile *file = gtk_file_dialog_save_finish(GTK_FILE_DIALOG(source), result, NULL);
    if (file != NULL)
    {
        char *path = g_file_get_path(file);
        if (path != NULL && !e->tw->closed)
        {
            char *named = export_named(path);
            turnout_export_to(e->tw, named, e->rows, e->n);
            g_free(named);
        }
        g_free(path);
        g_object_unref(file);
    }
    turnout_unref(e->tw);
    g_free(e->rows);
    g_free(e);
}

/* Export Selected... / Export All...: where to save it (CSV or TSV), then the file */
static void turnout_export(TurnoutWindow *tw, gboolean selection)
{
    TurnoutExport *e = g_new0(TurnoutExport, 1);
    GtkFileDialog *d;
    GListModel *filters;
    char name[512];
    if (selection)
    {
        e->rows = view_selection(tw->view, tw->rows->count, &e->n);
        if (e->n == 0)
        {
            g_free(e->rows);
            g_free(e);
            return;
        }
    }
    e->tw = tw;
    tw->refs++;
    d = gtk_file_dialog_new();
    filters = export_filters();
    EeUiResults_TurnoutExportName(tw->rw->res, selection, name, sizeof(name));
    gtk_file_dialog_set_title(d, "Export");
    gtk_file_dialog_set_filters(d, filters);
    gtk_file_dialog_set_initial_name(d, name);
    gtk_file_dialog_save(d, tw->win, NULL, on_turnout_export_chosen, e);
    g_object_unref(filters);
    g_object_unref(d);
}

static void turnout_action(GSimpleAction *action, GVariant *param, gpointer user)
{
    TurnoutWindow *tw = (TurnoutWindow *)user;
    const char *name = g_action_get_name(G_ACTION(action));
    (void)param;
    if (tw->closed)
    {
        return;
    }
    if (strcmp(name, "copy") == 0)
    {
        turnout_copy(tw);
    }
    else if (strcmp(name, "include") == 0 || strcmp(name, "exclude") == 0)
    {
        turnout_filter(tw, name[0] == 'e');
    }
    else if (strcmp(name, "export-selected") == 0 || strcmp(name, "export-all") == 0)
    {
        turnout_export(tw, name[7] == 's');
    }
}

static gboolean turnout_drop_menu(gpointer user)
{
    TurnoutWindow *tw = (TurnoutWindow *)user;
    if (!tw->closed && tw->menu != NULL && !gtk_widget_get_visible(tw->menu))
    {
        gtk_widget_unparent(tw->menu);
        tw->menu = NULL;
    }
    turnout_unref(tw);
    return G_SOURCE_REMOVE;
}

static void on_turnout_menu_closed(GtkPopover *popover, gpointer user)
{
    TurnoutWindow *tw = (TurnoutWindow *)user;
    (void)popover;
    tw->refs++;
    g_idle_add(turnout_drop_menu, tw); /* (later: the menu's action runs after "closed") */
}

/* the right-click menu, as on Windows: Copy; Include / Exclude Precinct "<name>" (or the
 * Selected Precincts); Export Selected..., Export All... */
static void on_turnout_right_click(GtkGestureClick *g,
                                   int n_press,
                                   double x,
                                   double y,
                                   gpointer user)
{
    TurnoutWindow *tw = (TurnoutWindow *)user;
    GtkWidget *label = gtk_event_controller_get_widget(GTK_EVENT_CONTROLLER(g));
    GtkSelectionModel *model = gtk_column_view_get_model(tw->view);
    guint row = GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(label), "row"));
    GtkBitset *selected;
    guint nsel;
    GMenu *menu, *section;
    graphene_point_t at;
    char text[256];
    (void)n_press;
    if (tw->closed || row >= tw->rows->count)
    {
        return;
    }
    if (!gtk_selection_model_is_selected(model, row))
    {
        gtk_selection_model_select_item(model, row, TRUE); /* (as on Windows) */
    }
    selected = gtk_selection_model_get_selection(model);
    nsel = (guint)gtk_bitset_get_size(selected);
    gtk_bitset_unref(selected);
    menu = g_menu_new();
    section = g_menu_new();
    g_menu_append(section, "Copy", "turnout.copy");
    menu_section(menu, section);
    section = g_menu_new();
    EeUiResults_TurnoutMenuText(tw->rw->res, row, nsel, 0, text, sizeof(text));
    g_menu_append(section, text, "turnout.include");
    EeUiResults_TurnoutMenuText(tw->rw->res, row, nsel, 1, text, sizeof(text));
    g_menu_append(section, text, "turnout.exclude");
    menu_section(menu, section);
    section = g_menu_new();
    g_menu_append(section, "Export Selected\xE2\x80\xA6", "turnout.export-selected");
    g_menu_append(section, "Export All\xE2\x80\xA6", "turnout.export-all");
    menu_section(menu, section);
    if (tw->menu != NULL)
    {
        gtk_widget_unparent(tw->menu);
    }
    tw->menu = gtk_popover_menu_new_from_model(G_MENU_MODEL(menu));
    gtk_widget_set_parent(tw->menu, GTK_WIDGET(tw->view));
    gtk_popover_set_has_arrow(GTK_POPOVER(tw->menu), FALSE);
    gtk_widget_set_halign(tw->menu, GTK_ALIGN_START);
    g_signal_connect(tw->menu, "closed", G_CALLBACK(on_turnout_menu_closed), tw);
    g_object_unref(menu);
    if (gtk_widget_compute_point(label,
                                 GTK_WIDGET(tw->view),
                                 &GRAPHENE_POINT_INIT((float)x, (float)y),
                                 &at))
    {
        GdkRectangle r = {(int)at.x, (int)at.y, 1, 1};
        gtk_popover_set_pointing_to(GTK_POPOVER(tw->menu), &r);
    }
    gtk_popover_popup(GTK_POPOVER(tw->menu));
    gtk_gesture_set_state(GTK_GESTURE(g), GTK_EVENT_SEQUENCE_CLAIMED);
}

static void turnout_cell_setup(GtkSignalListItemFactory *f, GtkListItem *item, gpointer user)
{
    TurnoutWindow *tw = (TurnoutWindow *)user;
    GtkWidget *label = gtk_label_new(NULL);
    GtkGesture *click = gtk_gesture_click_new();
    guint c = GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(f), "column"));
    gtk_label_set_xalign(GTK_LABEL(label), c > 0 ? 1.0f : 0.0f); /* (counts at the right) */
    gtk_label_set_ellipsize(GTK_LABEL(label), PANGO_ELLIPSIZE_END);
    gtk_label_set_single_line_mode(GTK_LABEL(label), TRUE);
    gtk_gesture_single_set_button(GTK_GESTURE_SINGLE(click), GDK_BUTTON_SECONDARY);
    g_signal_connect(click, "pressed", G_CALLBACK(on_turnout_right_click), tw);
    gtk_widget_add_controller(label, GTK_EVENT_CONTROLLER(click));
    gtk_list_item_set_child(item, label);
}

static void turnout_cell_bind(GtkSignalListItemFactory *f, GtkListItem *item, gpointer user)
{
    TurnoutWindow *tw = (TurnoutWindow *)user;
    EeRow *row = EE_ROW(gtk_list_item_get_item(item));
    GtkWidget *label = gtk_list_item_get_child(item);
    int c = (int)GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(f), "column"));
    char cell[512];
    g_object_set_data(G_OBJECT(label), "row", GUINT_TO_POINTER(row->index));
    gtk_label_set_text(GTK_LABEL(label),
                       EeUiResults_TurnoutCell(tw->rw->res, row->index, c, cell, sizeof(cell)));
}

/* the report's columns (a vote type's come and go with the filter and Options) at Windows'
 * widths for the zoom (wider when the heading needs it), its rows, arrow and status line
 * (Windows' ResTurnout_Refresh). Returns the columns' width. */
static int turnout_rebuild(TurnoutWindow *tw)
{
    ResultsWindow *rw = tw->rw;
    GListModel *cols = gtk_column_view_get_columns(tw->view);
    GtkSelectionModel *sel;
    int c, nc = EeUiResults_TurnoutColumns(rw->res), total = 0;
    tw->rebuilding = TRUE;
    while (g_list_model_get_n_items(cols) > 0)
    {
        GtkColumnViewColumn *col = g_list_model_get_item(cols, 0);
        gtk_column_view_remove_column(tw->view, col);
        g_object_unref(col);
    }
    for (c = 0; c < nc; c++)
    {
        const char *title = EeUiResults_TurnoutColumnTitle(rw->res, c);
        GtkListItemFactory *f = gtk_signal_list_item_factory_new();
        GtkColumnViewColumn *col;
        GtkSorter *sorter;
        int width = EeUiResults_TurnoutColumnWidth(rw->res, c) * rw->zoom / 100;
        int need = text_width(GTK_WIDGET(tw->win), title) * 11 / 10 * rw->zoom / 100 + 40;
        g_object_set_data(G_OBJECT(f), "column", GUINT_TO_POINTER((guint)c));
        g_signal_connect(f, "setup", G_CALLBACK(turnout_cell_setup), tw);
        g_signal_connect(f, "bind", G_CALLBACK(turnout_cell_bind), tw);
        col = gtk_column_view_column_new(title, f);
        g_object_set_data(G_OBJECT(col), "column", GUINT_TO_POINTER((guint)c));
        gtk_column_view_column_set_resizable(col, TRUE);
        gtk_column_view_column_set_fixed_width(col, need > width ? need : width);
        total += need > width ? need : width;
        sorter = GTK_SORTER(gtk_custom_sorter_new(no_compare, NULL, NULL));
        gtk_column_view_column_set_sorter(col, sorter);
        g_object_unref(sorter);
        gtk_column_view_append_column(tw->view, col);
        g_object_unref(col);
    }
    g_clear_object(&tw->rows);
    tw->rows = ee_rows_new(EeUiResults_TurnoutRows(rw->res));
    sel = GTK_SELECTION_MODEL(gtk_multi_selection_new(G_LIST_MODEL(g_object_ref(tw->rows))));
    gtk_column_view_set_model(tw->view, sel);
    g_object_unref(sel);
    tw->rebuilding = FALSE;
    turnout_show_arrow(tw);
    gtk_label_set_text(tw->status, EeUiResults_TurnoutStatusText(rw->res));
    return total;
}

static void on_turnout_destroy(GtkWidget *widget, gpointer user)
{
    TurnoutWindow *tw = (TurnoutWindow *)user;
    (void)widget;
    tw->closed = TRUE;
    if (tw->menu != NULL)
    {
        gtk_widget_unparent(tw->menu);
        tw->menu = NULL;
    }
    if (tw->rw->turnout == tw)
    {
        tw->rw->turnout = NULL;
    }
    turnout_unref(tw);
}

/* Reports > Display Turnout Report...: a window of its own (the open one brought forward), as
 * on Windows; it closes with the results window */
/* the Window menu's facts (Windows' EeWin_Describe) */
static int turnout_facts(gpointer data, const char **path, int64_t *records)
{
    TurnoutWindow *tw = (TurnoutWindow *)data;
    if (tw->closed)
    {
        return -1;
    }
    *path = EeUiResults_Path(tw->rw->res);
    *records = (int64_t)EeUiResults_TurnoutRows(tw->rw->res);
    return EE_UI_WIN_REPORT;
}

static void show_turnout(ResultsWindow *rw)
{
    static const GActionEntry actions[] = {
        {"copy", turnout_action, NULL, NULL, NULL, {0}},
        {"include", turnout_action, NULL, NULL, NULL, {0}},
        {"exclude", turnout_action, NULL, NULL, NULL, {0}},
        {"export-selected", turnout_action, NULL, NULL, NULL, {0}},
        {"export-all", turnout_action, NULL, NULL, NULL, {0}},
    };
    TurnoutWindow *tw;
    GSimpleActionGroup *group;
    GtkEventController *keys;
    GtkWidget *box, *scroll;
    char err[256];
    if (rw->turnout != NULL)
    {
        gtk_window_present(rw->turnout->win);
        return;
    }
    if (!EeUiResults_OpenTurnout(rw->res, err, sizeof(err)))
    {
        alert(rw->window, err); /* ("These results have no precinct turnout.") */
        return;
    }
    tw = g_new0(TurnoutWindow, 1);
    tw->rw = rw;
    tw->refs = 1;
    rw->refs++; /* (turnout_unref) */
    rw->turnout = tw;
    tw->win = GTK_WINDOW(gtk_window_new());
    ee_gtk_win_register(rw->app, tw->win, turnout_facts, tw);
    gtk_window_set_title(tw->win, EeUiResults_TurnoutTitle(rw->res));
    group = g_simple_action_group_new();
    g_action_map_add_action_entries(G_ACTION_MAP(group), actions, G_N_ELEMENTS(actions), tw);
    gtk_widget_insert_action_group(GTK_WIDGET(tw->win), "turnout", G_ACTION_GROUP(group));
    g_object_unref(group);
    keys = gtk_shortcut_controller_new();
    gtk_shortcut_controller_add_shortcut(
        GTK_SHORTCUT_CONTROLLER(keys),
        gtk_shortcut_new(gtk_keyval_trigger_new(GDK_KEY_c, GDK_CONTROL_MASK),
                         gtk_named_action_new("turnout.copy")));
    gtk_shortcut_controller_set_scope(GTK_SHORTCUT_CONTROLLER(keys), GTK_SHORTCUT_SCOPE_GLOBAL);
    gtk_widget_add_controller(GTK_WIDGET(tw->win), keys);

    tw->view = GTK_COLUMN_VIEW(gtk_column_view_new(NULL));
    gtk_column_view_set_show_column_separators(tw->view, TRUE);
    gtk_column_view_set_show_row_separators(tw->view, TRUE); /* (Windows' grid lines) */
    gtk_column_view_set_reorderable(tw->view, FALSE);
    gtk_widget_add_css_class(GTK_WIDGET(tw->view), "data-table");
    gtk_widget_add_css_class(GTK_WIDGET(tw->view), "results-list"); /* (the zoom) */
    g_signal_connect(gtk_column_view_get_sorter(tw->view),
                     "changed",
                     G_CALLBACK(on_turnout_sorter_changed),
                     tw);
    scroll = gtk_scrolled_window_new();
    gtk_scrolled_window_set_child(GTK_SCROLLED_WINDOW(scroll), GTK_WIDGET(tw->view));
    gtk_widget_set_vexpand(scroll, TRUE);
    tw->status = GTK_LABEL(gtk_label_new(NULL));
    gtk_label_set_xalign(tw->status, 0.0f);
    gtk_label_set_ellipsize(tw->status, PANGO_ELLIPSIZE_END);
    gtk_widget_set_margin_start(GTK_WIDGET(tw->status), 8);
    gtk_widget_set_margin_end(GTK_WIDGET(tw->status), 8);
    gtk_widget_set_margin_top(GTK_WIDGET(tw->status), 4);
    gtk_widget_set_margin_bottom(GTK_WIDGET(tw->status), 4);
    box = gtk_box_new(GTK_ORIENTATION_VERTICAL, 0);
    gtk_box_append(GTK_BOX(box), scroll);
    gtk_box_append(GTK_BOX(box), GTK_WIDGET(tw->status));
    gtk_window_set_child(tw->win, box);
    {
        /* Windows' size: wide enough for every column (GTK's bold headings can need more) */
        int width = turnout_rebuild(tw) + 24, windows = EeUiResults_TurnoutWindowWidth(rw->res);
        gtk_window_set_default_size(tw->win, width > windows ? width : windows, 560);
    }
    g_signal_connect(tw->win, "destroy", G_CALLBACK(on_turnout_destroy), tw);
    gtk_window_present(tw->win);
}

static void action_turnout(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    show_turnout((ResultsWindow *)user);
}

/* -------------------------------------------------------------------------- */
/* Compare (Windows' Compare > Compare with... and its Compare window)        */
/* -------------------------------------------------------------------------- */

/* a Compare window (Windows' ResCompareWindow): its own window, kept when either results
 * window closes, as many as are made */
struct ResCmpWindow
{
    GtkWindow *win;
    EeUiResultsCompare *c;
    EeRows *rows;
    GtkColumnView *view;
    GtkLabel *status;
    GtkWidget *menu; /* the right-click menu while it is open */
    gboolean closed;
    int refs;
};

static void rescmp_unref(ResCmpWindow *cw)
{
    if (--cw->refs == 0)
    {
        EeUiResultsCompare_Free(cw->c);
        g_clear_object(&cw->rows);
        g_free(cw);
    }
}

/* the rows' colors, Windows' (red differs, yellow only one side has it, grey one side does
 * not report it), in the cells of rows not selected */
static void add_compare_css(GdkDisplay *display)
{
    static GtkCssProvider *css;
    if (css != NULL)
    {
        return;
    }
    css = gtk_css_provider_new();
    gtk_css_provider_load_from_string(
        css,
        "columnview.rescmp-list row:not(:selected) cell.rescmp-differs "
        "{ background-color: rgb(255,222,222); color: black; }\n"
        "columnview.rescmp-list row:not(:selected) cell.rescmp-only "
        "{ background-color: rgb(255,243,196); color: black; }\n"
        "columnview.rescmp-list row:not(:selected) cell.rescmp-unreported "
        "{ background-color: rgb(236,236,236); color: black; }\n");
    gtk_style_context_add_provider_for_display(display,
                                               GTK_STYLE_PROVIDER(css),
                                               GTK_STYLE_PROVIDER_PRIORITY_APPLICATION);
}

/* the rows and status line again (Show Differences Only), as Windows' ResCmp_Rebuild */
static void rescmp_rebuild(ResCmpWindow *cw)
{
    GtkSelectionModel *sel;
    g_clear_object(&cw->rows);
    cw->rows = ee_rows_new(EeUiResultsCompare_Rows(cw->c));
    sel = GTK_SELECTION_MODEL(gtk_multi_selection_new(G_LIST_MODEL(g_object_ref(cw->rows))));
    gtk_column_view_set_model(cw->view, sel);
    g_object_unref(sel);
    gtk_label_set_text(cw->status, EeUiResultsCompare_StatusText(cw->c));
}

/* Copy (Ctrl+C, Edit, or the right-click menu): the selected rows, every column */
static void rescmp_copy(ResCmpWindow *cw)
{
    guint n = 0;
    uint32_t *rows = view_selection(cw->view, cw->rows->count, &n);
    char *text = n > 0 ? EeUiResultsCompare_CopyText(cw->c, rows, n) : NULL;
    if (text != NULL)
    {
        gdk_clipboard_set_text(gtk_widget_get_clipboard(GTK_WIDGET(cw->win)), text);
        free(text);
    }
    g_free(rows);
}

static void rescmp_export_to(ResCmpWindow *cw, const char *path)
{
    char err[256];
    long wrote = EeUiResultsCompare_Export(cw->c, path, export_delim(path), err, sizeof(err));
    if (wrote < 0)
    {
        fprintf(stderr, "compare export: %s\n", err);
        alert(cw->win, err);
        return;
    }
    fprintf(stderr, "exported %ld compare rows\n", wrote);
}

static void on_rescmp_export_chosen(GObject *source, GAsyncResult *result, gpointer user)
{
    ResCmpWindow *cw = (ResCmpWindow *)user;
    GFile *file = gtk_file_dialog_save_finish(GTK_FILE_DIALOG(source), result, NULL);
    if (file != NULL)
    {
        char *path = g_file_get_path(file);
        if (path != NULL && !cw->closed)
        {
            char *named = export_named(path);
            rescmp_export_to(cw, named);
            g_free(named);
        }
        g_free(path);
        g_object_unref(file);
    }
    rescmp_unref(cw);
}

/* File > Export Compare...: the rows shown (all, or the differences only), CSV or TSV */
static void rescmp_export(ResCmpWindow *cw)
{
    GtkFileDialog *d = gtk_file_dialog_new();
    GListModel *filters = export_filters();
    char name[512];
    cw->refs++; /* (on_rescmp_export_chosen) */
    EeUiResultsCompare_ExportName(cw->c, name, sizeof(name));
    gtk_file_dialog_set_title(d, "Export");
    gtk_file_dialog_set_filters(d, filters);
    gtk_file_dialog_set_initial_name(d, name);
    gtk_file_dialog_save(d, cw->win, NULL, on_rescmp_export_chosen, cw);
    g_object_unref(filters);
    g_object_unref(d);
}

static void rescmp_set_diff_only(ResCmpWindow *cw, gboolean on)
{
    GAction *a = g_action_map_lookup_action(
        G_ACTION_MAP(g_object_get_data(G_OBJECT(cw->win), "rescmp-actions")),
        "diff-only");
    EeUiResultsCompare_SetDiffOnly(cw->c, on ? 1 : 0);
    g_simple_action_set_state(G_SIMPLE_ACTION(a), g_variant_new_boolean(on));
    rescmp_rebuild(cw);
}

static void rescmp_action(GSimpleAction *action, GVariant *param, gpointer user)
{
    ResCmpWindow *cw = (ResCmpWindow *)user;
    const char *name = g_action_get_name(G_ACTION(action));
    (void)param;
    if (cw->closed)
    {
        return;
    }
    if (strcmp(name, "copy") == 0)
    {
        rescmp_copy(cw);
    }
    else if (strcmp(name, "export") == 0)
    {
        rescmp_export(cw);
    }
    else if (strcmp(name, "close") == 0)
    {
        gtk_window_destroy(cw->win);
    }
}

/* View > Show Differences Only (a check mark, as on Windows) */
static void rescmp_diff_only(GSimpleAction *action, GVariant *value, gpointer user)
{
    ResCmpWindow *cw = (ResCmpWindow *)user;
    (void)action;
    if (!cw->closed)
    {
        rescmp_set_diff_only(cw, g_variant_get_boolean(value));
    }
}

static gboolean rescmp_drop_menu(gpointer user)
{
    ResCmpWindow *cw = (ResCmpWindow *)user;
    if (!cw->closed && cw->menu != NULL && !gtk_widget_get_visible(cw->menu))
    {
        gtk_widget_unparent(cw->menu);
        cw->menu = NULL;
    }
    rescmp_unref(cw);
    return G_SOURCE_REMOVE;
}

static void on_rescmp_menu_closed(GtkPopover *popover, gpointer user)
{
    ResCmpWindow *cw = (ResCmpWindow *)user;
    (void)popover;
    cw->refs++;
    g_idle_add(rescmp_drop_menu, cw); /* (later: the menu's action runs after "closed") */
}

/* the right-click menu, as on Windows: Copy, Export Compare... */
static void on_rescmp_right_click(GtkGestureClick *g,
                                  int n_press,
                                  double x,
                                  double y,
                                  gpointer user)
{
    ResCmpWindow *cw = (ResCmpWindow *)user;
    GtkWidget *label = gtk_event_controller_get_widget(GTK_EVENT_CONTROLLER(g));
    GtkSelectionModel *model = gtk_column_view_get_model(cw->view);
    guint row = GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(label), "row"));
    GMenu *menu;
    graphene_point_t at;
    (void)n_press;
    if (cw->closed || row >= cw->rows->count)
    {
        return;
    }
    if (!gtk_selection_model_is_selected(model, row))
    {
        gtk_selection_model_select_item(model, row, TRUE); /* (as on Windows) */
    }
    menu = g_menu_new();
    g_menu_append(menu, "Copy", "rescmp.copy");
    g_menu_append(menu, "Export Compare\xE2\x80\xA6", "rescmp.export");
    if (cw->menu != NULL)
    {
        gtk_widget_unparent(cw->menu);
    }
    cw->menu = gtk_popover_menu_new_from_model(G_MENU_MODEL(menu));
    gtk_widget_set_parent(cw->menu, GTK_WIDGET(cw->view));
    gtk_popover_set_has_arrow(GTK_POPOVER(cw->menu), FALSE);
    gtk_widget_set_halign(cw->menu, GTK_ALIGN_START);
    g_signal_connect(cw->menu, "closed", G_CALLBACK(on_rescmp_menu_closed), cw);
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

static void rescmp_cell_setup(GtkSignalListItemFactory *f, GtkListItem *item, gpointer user)
{
    ResCmpWindow *cw = (ResCmpWindow *)user;
    GtkWidget *label = gtk_label_new(NULL);
    GtkGesture *click = gtk_gesture_click_new();
    int c = (int)GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(f), "column"));
    gtk_label_set_xalign(GTK_LABEL(label), EeUiResultsCompare_ColumnNumeric(c) ? 1.0f : 0.0f);
    gtk_label_set_ellipsize(GTK_LABEL(label), PANGO_ELLIPSIZE_END);
    gtk_label_set_single_line_mode(GTK_LABEL(label), TRUE);
    gtk_gesture_single_set_button(GTK_GESTURE_SINGLE(click), GDK_BUTTON_SECONDARY);
    g_signal_connect(click, "pressed", G_CALLBACK(on_rescmp_right_click), cw);
    gtk_widget_add_controller(label, GTK_EVENT_CONTROLLER(click));
    gtk_list_item_set_child(item, label);
}

static void rescmp_cell_bind(GtkSignalListItemFactory *f, GtkListItem *item, gpointer user)
{
    static const char *const k_classes[] = {"rescmp-differs", "rescmp-only", "rescmp-unreported"};
    ResCmpWindow *cw = (ResCmpWindow *)user;
    EeRow *row = EE_ROW(gtk_list_item_get_item(item));
    GtkWidget *label = gtk_list_item_get_child(item), *cell = gtk_widget_get_parent(label);
    int c = (int)GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(f), "column"));
    int st = EeUiResultsCompare_RowStatus(cw->c, row->index);
    char text[1024];
    size_t k;
    g_object_set_data(G_OBJECT(label), "row", GUINT_TO_POINTER(row->index));
    gtk_label_set_text(GTK_LABEL(label),
                       EeUiResultsCompare_Cell(cw->c, row->index, c, text, sizeof(text)));
    if (cell != NULL)
    {
        /* (the cell, not the label: the whole row is colored) */
        for (k = 0; k < G_N_ELEMENTS(k_classes); k++)
        {
            gtk_widget_remove_css_class(cell, k_classes[k]);
        }
        if (st == EE_UI_RESCMP_DIFFERS)
        {
            gtk_widget_add_css_class(cell, k_classes[0]);
        }
        else if (st == EE_UI_RESCMP_ONLY_A || st == EE_UI_RESCMP_ONLY_B)
        {
            gtk_widget_add_css_class(cell, k_classes[1]);
        }
        else if (st == EE_UI_RESCMP_NOT_REPORTED)
        {
            gtk_widget_add_css_class(cell, k_classes[2]);
        }
    }
}

static void on_rescmp_destroy(GtkWidget *widget, gpointer user)
{
    ResCmpWindow *cw = (ResCmpWindow *)user;
    (void)widget;
    cw->closed = TRUE;
    if (cw->menu != NULL)
    {
        gtk_widget_unparent(cw->menu);
        cw->menu = NULL;
    }
    rescmp_unref(cw);
}

/* the Compare window (Windows' App_CreateResCompareWindow), taking @p c over: File (Export
 * Compare..., Close Compare), Edit (Copy), View (Show Differences Only), the colored rows and
 * the status line; at @p zoom, as the results lists */
static int rescmp_facts(gpointer data, const char **path, int64_t *records)
{
    ResCmpWindow *cw = (ResCmpWindow *)data;
    if (cw->closed)
    {
        return -1;
    }
    *path = ""; /* (Windows': none) */
    *records = (int64_t)EeUiResultsCompare_AllRows(cw->c);
    return EE_UI_WIN_COMPARISON;
}

static ResCmpWindow *show_rescmp(GtkApplication *app, EeUiResultsCompare *c, int zoom)
{
    static const GActionEntry actions[] = {
        {"copy", rescmp_action, NULL, NULL, NULL, {0}},
        {"export", rescmp_action, NULL, NULL, NULL, {0}},
        {"close", rescmp_action, NULL, NULL, NULL, {0}},
        {"diff-only", NULL, NULL, "false", rescmp_diff_only, {0}},
    };
    ResCmpWindow *cw = g_new0(ResCmpWindow, 1);
    GSimpleActionGroup *group;
    GtkEventController *keys;
    GtkWidget *box, *scroll, *header = gtk_header_bar_new(), *menu_button = gtk_menu_button_new();
    GMenu *menu = g_menu_new(), *file = g_menu_new(), *edit = g_menu_new(), *view = g_menu_new();
    int col, total = 0;
    cw->c = c;
    cw->refs = 1;
    cw->win = GTK_WINDOW(gtk_window_new());
    gtk_window_set_application(cw->win, app); /* (it keeps the application, as on Windows) */
    ee_gtk_win_register(app, cw->win, rescmp_facts, cw);
    gtk_window_set_title(cw->win, EeUiResultsCompare_Title(c));
    group = g_simple_action_group_new();
    g_action_map_add_action_entries(G_ACTION_MAP(group), actions, G_N_ELEMENTS(actions), cw);
    gtk_widget_insert_action_group(GTK_WIDGET(cw->win), "rescmp", G_ACTION_GROUP(group));
    g_object_set_data_full(G_OBJECT(cw->win), "rescmp-actions", group, g_object_unref);
    keys = gtk_shortcut_controller_new();
    gtk_shortcut_controller_add_shortcut(
        GTK_SHORTCUT_CONTROLLER(keys),
        gtk_shortcut_new(gtk_keyval_trigger_new(GDK_KEY_c, GDK_CONTROL_MASK),
                         gtk_named_action_new("rescmp.copy")));
    gtk_shortcut_controller_set_scope(GTK_SHORTCUT_CONTROLLER(keys), GTK_SHORTCUT_SCOPE_GLOBAL);
    gtk_widget_add_controller(GTK_WIDGET(cw->win), keys);

    /* Windows' menus: File, Edit, View */
    g_menu_append(file, "Export Compare\xE2\x80\xA6", "rescmp.export");
    g_menu_append(file, "Close Compare", "rescmp.close");
    g_menu_append(edit, "Copy", "rescmp.copy");
    g_menu_append(view, "Show Differences Only", "rescmp.diff-only");
    g_menu_append_section(menu, NULL, G_MENU_MODEL(file));
    g_menu_append_section(menu, NULL, G_MENU_MODEL(edit));
    g_menu_append_section(menu, "View", G_MENU_MODEL(view));
    ee_gtk_window_menu(cw->win, GTK_MENU_BUTTON(menu_button), menu); /* (Window, last) */
    gtk_menu_button_set_menu_model(GTK_MENU_BUTTON(menu_button), G_MENU_MODEL(menu));
    gtk_menu_button_set_icon_name(GTK_MENU_BUTTON(menu_button), "open-menu-symbolic");
    gtk_header_bar_pack_end(GTK_HEADER_BAR(header), menu_button);
    gtk_window_set_titlebar(cw->win, header);
    g_object_unref(menu);
    g_object_unref(file);
    g_object_unref(edit);
    g_object_unref(view);

    /* the list: Windows' columns and widths (wider when the heading needs it), no sorting */
    cw->view = GTK_COLUMN_VIEW(gtk_column_view_new(NULL));
    gtk_column_view_set_show_column_separators(cw->view, TRUE);
    gtk_column_view_set_show_row_separators(cw->view, TRUE); /* (Windows' grid lines) */
    gtk_column_view_set_reorderable(cw->view, FALSE);
    gtk_widget_add_css_class(GTK_WIDGET(cw->view), "data-table");
    gtk_widget_add_css_class(GTK_WIDGET(cw->view), "results-list"); /* (the zoom) */
    gtk_widget_add_css_class(GTK_WIDGET(cw->view), "rescmp-list");  /* (the colors) */
    add_table_css(gtk_widget_get_display(GTK_WIDGET(cw->win)));
    add_compare_css(gtk_widget_get_display(GTK_WIDGET(cw->win)));
    for (col = 0; col < EE_UI_RESCMP_COLUMNS; col++)
    {
        const char *title = EeUiResultsCompare_ColumnTitle(c, col);
        GtkListItemFactory *f = gtk_signal_list_item_factory_new();
        GtkColumnViewColumn *column;
        int width = EeUiResultsCompare_ColumnWidth(col) * zoom / 100;
        int need = text_width(GTK_WIDGET(cw->win), title) * 11 / 10 * zoom / 100 + 40;
        if (col == EE_UI_RESCMP_COLUMNS - 1)
        {
            /* (the longest status, which Windows' 160 holds in its smaller font) */
            int longest =
                text_width(GTK_WIDGET(cw->win), "Only in the other window") * zoom / 100 + 24;
            need = longest > need ? longest : need;
        }
        g_object_set_data(G_OBJECT(f), "column", GUINT_TO_POINTER((guint)col));
        g_signal_connect(f, "setup", G_CALLBACK(rescmp_cell_setup), cw);
        g_signal_connect(f, "bind", G_CALLBACK(rescmp_cell_bind), cw);
        column = gtk_column_view_column_new(title, f);
        gtk_column_view_column_set_resizable(column, TRUE);
        gtk_column_view_column_set_fixed_width(column, need > width ? need : width);
        total += need > width ? need : width;
        gtk_column_view_append_column(cw->view, column);
        g_object_unref(column);
    }
    scroll = gtk_scrolled_window_new();
    gtk_scrolled_window_set_child(GTK_SCROLLED_WINDOW(scroll), GTK_WIDGET(cw->view));
    gtk_widget_set_vexpand(scroll, TRUE);
    cw->status = GTK_LABEL(gtk_label_new(NULL));
    gtk_label_set_xalign(cw->status, 0.0f);
    gtk_label_set_ellipsize(cw->status, PANGO_ELLIPSIZE_END);
    gtk_widget_set_margin_start(GTK_WIDGET(cw->status), 8);
    gtk_widget_set_margin_end(GTK_WIDGET(cw->status), 8);
    gtk_widget_set_margin_top(GTK_WIDGET(cw->status), 4);
    gtk_widget_set_margin_bottom(GTK_WIDGET(cw->status), 4);
    box = gtk_box_new(GTK_ORIENTATION_VERTICAL, 0);
    gtk_box_append(GTK_BOX(box), scroll);
    gtk_box_append(GTK_BOX(box), GTK_WIDGET(cw->status));
    gtk_window_set_child(cw->win, box);
    rescmp_rebuild(cw);
    /* Windows' size (1200 x 600), wider when the columns need it */
    gtk_window_set_default_size(cw->win, total + 24 > 1200 ? total + 24 : 1200, 600);
    g_signal_connect(cw->win, "destroy", G_CALLBACK(on_rescmp_destroy), cw);
    gtk_window_present(cw->win);
    return cw;
}

/* Compare with <window> (Windows' App_RunResultsCompare): this window's results with the
 * other's, each window's filter on its side */
static ResCmpWindow *run_compare(ResultsWindow *rw, ResultsWindow *other)
{
    char err[256];
    gint64 started = g_get_monotonic_time();
    EeUiResultsCompare *c;
    if (rw->closed || other->closed || rw == other)
    {
        return NULL;
    }
    c = EeUiResults_Compare(rw->res, other->res, err, sizeof(err));
    if (c == NULL)
    {
        alert(rw->window, err);
        return NULL;
    }
    fprintf(stderr,
            "compared: %u rows in %.3f s\n",
            EeUiResultsCompare_Rows(c),
            (g_get_monotonic_time() - started) / 1e6);
    return show_rescmp(rw->app, c, rw->zoom);
}

static void menu_append_target(GMenu *menu, const char *label, const char *action, guint serial)
{
    GMenuItem *item = g_menu_item_new(label, NULL);
    g_menu_item_set_action_and_target_value(item, action, g_variant_new_uint32(serial));
    g_menu_append_item(menu, item);
    g_object_unref(item);
}

gboolean ee_gtk_results_window_info(GtkWindow *w, EeGtkResultsInfo *out)
{
    ResultsWindow *rw =
        w != NULL ? (ResultsWindow *)g_object_get_data(G_OBJECT(w), "ee-results-window") : NULL;
    if (rw == NULL || rw->closed)
    {
        return FALSE;
    }
    out->res = rw->res;
    out->serial = rw->serial;
    return TRUE;
}

/* Check Ballot Counts with each audit window (Windows' Res_FillCompareMenu lists them too) */
static void append_audit_targets(GtkApplication *app, GMenu *menu, guint *items)
{
    GList *m;
    char label[600];
    for (m = gtk_application_get_windows(app); m != NULL; m = m->next)
    {
        EeGtkAuditInfo ai;
        if (!ee_gtk_audit_window_info(GTK_WINDOW(m->data), &ai))
        {
            continue;
        }
        EeUiAudit_CheckMenuLabel(EeUiAudit_WindowTitle(ai.aud), label, sizeof(label));
        menu_append_target(menu, label, "win.check-audit", ai.serial);
        (*items)++;
    }
}

/* every results window's Compare section: Compare with each other results window and each CVR
 * window, then Check Ballot Counts with each audit window; every CVR window's: Compare with each
 * results window, then the audit windows (Windows' Res_FillCompareMenu); every audit window's:
 * Check Ballot Counts with each results and CVR window; or the grayed note when there is none */
void ee_gtk_refresh_compare_menus(GtkApplication *app)
{
    GList *l, *m;
    char label[600];
    for (l = gtk_application_get_windows(app); l != NULL; l = l->next)
    {
        ResultsWindow *rw =
            (ResultsWindow *)g_object_get_data(G_OBJECT(l->data), "ee-results-window");
        EeGtkCvrInfo ci;
        EeGtkAuditInfo ai;
        guint items = 0;
        if (rw != NULL && !rw->closed && rw->compare_menu != NULL)
        {
            g_menu_remove_all(rw->compare_menu);
            for (m = gtk_application_get_windows(app); m != NULL; m = m->next)
            {
                ResultsWindow *o =
                    (ResultsWindow *)g_object_get_data(G_OBJECT(m->data), "ee-results-window");
                if (o == NULL || o == rw || o->closed)
                {
                    continue;
                }
                EeUiResults_CompareMenuLabel(o->res, label, sizeof(label));
                menu_append_target(rw->compare_menu, label, "win.compare", o->serial);
                items++;
            }
            for (m = gtk_application_get_windows(app); m != NULL; m = m->next)
            {
                EeGtkCvrInfo oc;
                if (!ee_gtk_cvr_window_info(GTK_WINDOW(m->data), &oc))
                {
                    continue;
                }
                EeUiResults_CompareMenuLabelCvr(oc.cvr, label, sizeof(label));
                menu_append_target(rw->compare_menu, label, "win.compare-cvr", oc.serial);
                items++;
            }
            append_audit_targets(app, rw->compare_menu, &items);
            if (items == 0)
            {
                EeUiResults_CompareMenuLabel(NULL, label, sizeof(label));
                g_menu_append(rw->compare_menu,
                              label,
                              "win.compare-none"); /* (no such action: grayed) */
            }
        }
        else if (ee_gtk_cvr_window_info(GTK_WINDOW(l->data), &ci) && ci.compare_menu != NULL)
        {
            g_menu_remove_all(ci.compare_menu);
            for (m = gtk_application_get_windows(app); m != NULL; m = m->next)
            {
                ResultsWindow *o =
                    (ResultsWindow *)g_object_get_data(G_OBJECT(m->data), "ee-results-window");
                if (o == NULL || o->closed)
                {
                    continue;
                }
                EeUiResults_CompareMenuLabel(o->res, label, sizeof(label));
                menu_append_target(ci.compare_menu, label, "win.compare", o->serial);
                items++;
            }
            append_audit_targets(app, ci.compare_menu, &items);
            if (items == 0)
            {
                EeUiResults_CompareMenuLabelCvr(NULL, label, sizeof(label));
                g_menu_append(ci.compare_menu, label, "win.compare-none"); /* (grayed) */
            }
        }
        else if (ee_gtk_audit_window_info(GTK_WINDOW(l->data), &ai) && ai.compare_menu != NULL)
        {
            g_menu_remove_all(ai.compare_menu);
            for (m = gtk_application_get_windows(app); m != NULL; m = m->next)
            {
                ResultsWindow *o =
                    (ResultsWindow *)g_object_get_data(G_OBJECT(m->data), "ee-results-window");
                if (o == NULL || o->closed)
                {
                    continue;
                }
                EeUiAudit_CheckMenuLabel(EeUiResults_WindowTitle(o->res), label, sizeof(label));
                menu_append_target(ai.compare_menu, label, "win.check-results", o->serial);
                items++;
            }
            for (m = gtk_application_get_windows(app); m != NULL; m = m->next)
            {
                EeGtkCvrInfo oc;
                if (!ee_gtk_cvr_window_info(GTK_WINDOW(m->data), &oc))
                {
                    continue;
                }
                EeUiAudit_CheckMenuLabel(EeUiCvr_WindowTitle(oc.cvr), label, sizeof(label));
                menu_append_target(ai.compare_menu, label, "win.check-cvr", oc.serial);
                items++;
            }
            if (items == 0)
            {
                EeUiAudit_CheckMenuLabel(NULL, label, sizeof(label));
                g_menu_append(ai.compare_menu, label, "win.compare-none"); /* (grayed) */
            }
        }
    }
}

/* Compare > Check Ballot Counts with <audit window> */
static void action_check_audit(GSimpleAction *action, GVariant *param, gpointer user)
{
    ResultsWindow *rw = (ResultsWindow *)user;
    (void)action;
    if (!rw->closed)
    {
        ee_gtk_check_ballot_counts(rw->app, g_variant_get_uint32(param), rw->window, rw->window);
    }
}

static ResultsWindow *results_by_serial(GtkApplication *app, guint serial)
{
    GList *l;
    for (l = gtk_application_get_windows(app); l != NULL; l = l->next)
    {
        ResultsWindow *o =
            (ResultsWindow *)g_object_get_data(G_OBJECT(l->data), "ee-results-window");
        if (o != NULL && !o->closed && o->serial == serial)
        {
            return o;
        }
    }
    return NULL;
}

static GtkWindow *cvr_by_serial(GtkApplication *app, guint serial, EeGtkCvrInfo *ci)
{
    GList *l;
    for (l = gtk_application_get_windows(app); l != NULL; l = l->next)
    {
        if (ee_gtk_cvr_window_info(GTK_WINDOW(l->data), ci) && ci->serial == serial)
        {
            return GTK_WINDOW(l->data);
        }
    }
    return NULL;
}

static void action_compare(GSimpleAction *action, GVariant *param, gpointer user)
{
    ResultsWindow *rw = (ResultsWindow *)user;
    ResultsWindow *o = results_by_serial(rw->app, g_variant_get_uint32(param));
    (void)action;
    if (o != NULL)
    {
        run_compare(rw, o);
    }
}

/* Compare a results window and a CVR window (Windows' App_RunResultsCompare with a CVR side):
 * the CVR's records or the filter's, with the CVR window's write-in option; @p from (the window
 * whose menu ran it) shows a message */
static ResCmpWindow *run_compare_cvr(ResultsWindow *rw,
                                     const EeGtkCvrInfo *ci,
                                     GtkWindow *from,
                                     gboolean filtered,
                                     gboolean cvr_first)
{
    char err[256];
    gint64 started = g_get_monotonic_time();
    EeUiResultsCompare *c = EeUiResults_CompareCvr(rw->res,
                                                   ci->cvr,
                                                   filtered ? 1 : 0,
                                                   ci->merge_writeins,
                                                   cvr_first ? 1 : 0,
                                                   err,
                                                   sizeof(err));
    if (c == NULL)
    {
        alert(from, err);
        return NULL;
    }
    fprintf(stderr,
            "compared: %u rows in %.3f s\n",
            EeUiResultsCompare_Rows(c),
            (g_get_monotonic_time() - started) / 1e6);
    return show_rescmp(rw->app, c, rw->zoom);
}

typedef struct CvrCompareAsk
{
    GtkApplication *app;
    guint results; /* the windows, by serial (either may close while it asks) */
    guint cvr;
    gboolean cvr_first;
} CvrCompareAsk;

static void on_cvr_compare_answer(GObject *source, GAsyncResult *result, gpointer user)
{
    CvrCompareAsk *q = (CvrCompareAsk *)user;
    int button = gtk_alert_dialog_choose_finish(GTK_ALERT_DIALOG(source), result, NULL);
    ResultsWindow *rw = results_by_serial(q->app, q->results);
    EeGtkCvrInfo ci;
    GtkWindow *cvr_win = cvr_by_serial(q->app, q->cvr, &ci);
    if ((button == 1 || button == 2) && rw != NULL && cvr_win != NULL)
    {
        /* (Yes: the filtered ballots, No: all ballots) */
        run_compare_cvr(rw, &ci, q->cvr_first ? cvr_win : rw->window, button == 2, q->cvr_first);
    }
    g_free(q);
}

/* Windows' question while the CVR window is filtered (Yes: the filtered ballots, No: all
 * ballots, Cancel), then the compare */
static void compare_cvr(ResultsWindow *rw, GtkWindow *cvr_win, gboolean cvr_first)
{
    EeGtkCvrInfo ci;
    char q[600];
    char *gap;
    GtkAlertDialog *d;
    CvrCompareAsk *ask;
    const char *buttons[] = {"Cancel", "No", "Yes", NULL};
    if (rw == NULL || rw->closed || !ee_gtk_cvr_window_info(cvr_win, &ci))
    {
        return;
    }
    EeUiResults_CompareCvrQuestion(ci.cvr, q, sizeof(q));
    if (q[0] == '\0')
    {
        run_compare_cvr(rw, &ci, cvr_first ? cvr_win : rw->window, FALSE, cvr_first);
        return;
    }
    gap = strstr(q, "\n\n"); /* (the first paragraph the message, the rest its detail) */
    if (gap != NULL)
    {
        *gap = '\0';
    }
    d = gtk_alert_dialog_new("%s", q);
    if (gap != NULL)
    {
        gtk_alert_dialog_set_detail(d, gap + 2);
    }
    gtk_alert_dialog_set_buttons(d, buttons);
    gtk_alert_dialog_set_cancel_button(d, 0);
    gtk_alert_dialog_set_default_button(d, 2); /* (Yes, as on Windows) */
    ask = g_new0(CvrCompareAsk, 1);
    ask->app = rw->app;
    ask->results = rw->serial;
    ask->cvr = ci.serial;
    ask->cvr_first = cvr_first;
    gtk_alert_dialog_choose(d, cvr_first ? cvr_win : rw->window, NULL, on_cvr_compare_answer, ask);
    g_object_unref(d);
}

/* Compare > Compare with <CVR window> */
static void action_compare_cvr(GSimpleAction *action, GVariant *param, gpointer user)
{
    ResultsWindow *rw = (ResultsWindow *)user;
    EeGtkCvrInfo ci;
    GtkWindow *cvr_win = cvr_by_serial(rw->app, g_variant_get_uint32(param), &ci);
    (void)action;
    if (cvr_win != NULL)
    {
        compare_cvr(rw, cvr_win, FALSE);
    }
}

void ee_gtk_compare_from_cvr(GtkApplication *app, GtkWindow *cvr_window, guint results_serial)
{
    compare_cvr(results_by_serial(app, results_serial), cvr_window, TRUE);
}

static ResultsWindow *results_window_new(GtkApplication *app,
                                         EeUiResults *res,
                                         const EeGtkResultsSnapshot *snap);

GtkWindow *ee_gtk_compare_cvr_snapshot(GtkApplication *app,
                                       GtkWindow *cvr_window,
                                       const char *results_path,
                                       gboolean diff_only,
                                       const char *export_to)
{
    const char *paths[1];
    EeUiResults **out = NULL;
    uint32_t nout = 0, k;
    char err[600];
    EeGtkCvrInfo ci;
    ResCmpWindow *cw = NULL;
    paths[0] = results_path;
    if (!ee_gtk_cvr_window_info(cvr_window, &ci))
    {
        return NULL;
    }
    if (EeUiResults_Load(paths, 1, NULL, NULL, NULL, &out, &nout, err, sizeof(err)) !=
            EE_UI_RESULTS_OK ||
        nout == 0)
    {
        fprintf(stderr, "compare: %s\n", err);
        free(out);
        return NULL;
    }
    for (k = 1; k < nout; k++)
    {
        EeUiResults_Free(out[k]);
    }
    cw = run_compare_cvr(results_window_new(app, out[0], NULL),
                         &ci,
                         cvr_window,
                         EeUiCvr_IsFiltered(ci.cvr),
                         TRUE);
    free(out);
    if (cw == NULL)
    {
        return NULL;
    }
    if (diff_only)
    {
        rescmp_set_diff_only(cw, TRUE);
    }
    if (export_to != NULL)
    {
        rescmp_export_to(cw, export_to);
    }
    return cw->win;
}

GtkWindow *ee_gtk_open_results_now(GtkApplication *app, const char *path)
{
    const char *paths[1];
    EeUiResults **out = NULL;
    uint32_t nout = 0, k;
    char err[600];
    ResultsWindow *rw;
    paths[0] = path;
    if (EeUiResults_Load(paths, 1, NULL, NULL, NULL, &out, &nout, err, sizeof(err)) !=
            EE_UI_RESULTS_OK ||
        nout == 0)
    {
        fprintf(stderr, "results: %s\n", err);
        free(out);
        return NULL;
    }
    for (k = 1; k < nout; k++)
    {
        EeUiResults_Free(out[k]);
    }
    rw = results_window_new(app, out[0], NULL);
    free(out);
    return rw->window;
}

/* -------------------------------------------------------------------------- */
/* The window                                                                 */
/* -------------------------------------------------------------------------- */

static void on_destroy(GtkWidget *widget, gpointer user)
{
    ResultsWindow *rw = (ResultsWindow *)user;
    (void)widget;
    rw->closed = TRUE;
    if (rw->turnout != NULL)
    {
        gtk_window_destroy(rw->turnout->win); /* (as on Windows; on_turnout_destroy clears it) */
    }
    if (rw->menu != NULL)
    {
        gtk_widget_unparent(rw->menu);
        rw->menu = NULL;
    }
    ee_gtk_refresh_compare_menus(rw->app); /* (the other windows' Compare menus lose it) */
    results_unref(rw);
}

static gboolean snapshot_png(gpointer user);
static ResultsWindow *results_window_new(GtkApplication *app,
                                         EeUiResults *res,
                                         const EeGtkResultsSnapshot *snap);

/* --snapshot: what the menus would do (View, Options, a heading click), then the PNG */
static gboolean snapshot_actions(gpointer user)
{
    ResultsWindow *rw = (ResultsWindow *)user;
    const EeGtkResultsSnapshot *s = &rw->snap;
    if (rw->closed)
    {
        results_unref(rw);
        results_unref(rw); /* (snapshot_png's too) */
        return G_SOURCE_REMOVE;
    }
    if (rw->summary != NULL && !s->load_summary)
    {
        gtk_window_destroy(rw->summary); /* (opened by itself: the PNG is of the window) */
    }
    if (s->by_precinct)
    {
        set_view(rw, TRUE, EeUiResults_ShowVoteTypes(rw->res), EeUiResults_PartyFirst(rw->res));
    }
    if (s->zoom > 0 || s->vote_types >= 0 || s->party_first >= 0)
    {
        EeUiResultsOptions o;
        o.zoom_percent = s->zoom > 0 ? s->zoom : rw->zoom;
        o.show_vote_types = s->vote_types >= 0 ? s->vote_types : EeUiResults_ShowVoteTypes(rw->res);
        o.party_first = s->party_first >= 0 ? s->party_first : EeUiResults_PartyFirst(rw->res);
        set_options(rw, &o, FALSE); /* (as OK does, without saving) */
    }
    if (s->sort >= 0 && s->sort < EeUiResults_Columns(rw->res) && !s->turnout)
    {
        GtkColumnViewColumn *col =
            g_list_model_get_item(gtk_column_view_get_columns(rw->view), (guint)s->sort);
        int asc = 1, k;
        for (k = 0; k < 2 && col != NULL; k++)
        {
            /* (a heading click; a second when the first sorted the other way) */
            gtk_column_view_sort_by_column(rw->view, NULL, GTK_SORT_ASCENDING);
            gtk_column_view_sort_by_column(rw->view, col, GTK_SORT_ASCENDING);
            if (EeUiResults_SortColumn(rw->res, &asc) == s->sort &&
                (asc != 0) == (s->ascending != 0))
            {
                break;
            }
        }
        g_clear_object(&col);
    }
    if (s->rules != NULL && s->rules->len > 0)
    {
        /* --include / --exclude <column>=<value>: rules "is", as the Filter window's OK applies
         * them (the column: 0 Precinct, 1 Contest, 2 Choice, 3 Party, 4 Vote Type) */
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
        set_rules(rw, (const EeUiRule *)(void *)rules->data, rules->len);
        g_array_unref(rules);
    }
    if (s->turnout)
    {
        /* --turnout: Reports > Display Turnout Report..., then --sort clicks its heading and
         * --export does its Export All... */
        show_turnout(rw);
        if (rw->turnout != NULL && s->sort >= 0 && s->sort < EeUiResults_TurnoutColumns(rw->res))
        {
            TurnoutWindow *tw = rw->turnout;
            GtkColumnViewColumn *col =
                g_list_model_get_item(gtk_column_view_get_columns(tw->view), (guint)s->sort);
            int asc = 1, k;
            for (k = 0; k < 2 && col != NULL; k++)
            {
                gtk_column_view_sort_by_column(tw->view, NULL, GTK_SORT_ASCENDING);
                gtk_column_view_sort_by_column(tw->view, col, GTK_SORT_ASCENDING);
                if (EeUiResults_TurnoutSortColumn(rw->res, &asc) == s->sort &&
                    (asc != 0) == (s->ascending != 0))
                {
                    break;
                }
            }
            g_clear_object(&col);
        }
        if (rw->turnout != NULL && s->export_to != NULL)
        {
            turnout_export_to(rw->turnout, s->export_to, NULL, 0); /* (Export All..., no dialog) */
        }
    }
    if (s->compare_with != NULL && s->compare_cvr)
    {
        /* --compare cvr <file>: that file in a CVR window of its own (as Open Cast Vote
         * Records... opens it), then Compare with it; --compare-diff and --export as below */
        GtkWindow *cvr_win = ee_gtk_open_cvr_now(rw->app, s->compare_with);
        EeGtkCvrInfo ci;
        ResCmpWindow *cw = cvr_win != NULL && ee_gtk_cvr_window_info(cvr_win, &ci)
                               ? run_compare_cvr(rw, &ci, rw->window, FALSE, FALSE)
                               : NULL;
        if (cw != NULL)
        {
            rw->snap_compare = cw->win;
            g_object_add_weak_pointer(G_OBJECT(cw->win), (gpointer *)&rw->snap_compare);
            if (s->compare_diff)
            {
                rescmp_set_diff_only(cw, TRUE);
            }
            if (s->export_to != NULL)
            {
                rescmp_export_to(cw, s->export_to);
            }
        }
    }
    else if (s->compare_with != NULL)
    {
        /* --compare results <file>: that file in a window of its own (as Open Election
         * Results... opens it), then Compare with it; --compare-diff clicks Show Differences
         * Only and --export does Export Compare... (no dialog); the PNG is of the Compare window */
        const char *paths[1];
        EeUiResults **out = NULL;
        uint32_t nout = 0, k;
        char err[600];
        paths[0] = s->compare_with;
        if (EeUiResults_Load(paths, 1, NULL, NULL, NULL, &out, &nout, err, sizeof(err)) ==
                EE_UI_RESULTS_OK &&
            nout > 0)
        {
            ResultsWindow *other = results_window_new(rw->app, out[0], NULL);
            ResCmpWindow *cw = run_compare(rw, other);
            for (k = 1; k < nout; k++)
            {
                EeUiResults_Free(out[k]);
            }
            if (cw != NULL)
            {
                rw->snap_compare = cw->win;
                g_object_add_weak_pointer(G_OBJECT(cw->win), (gpointer *)&rw->snap_compare);
                if (s->compare_diff)
                {
                    rescmp_set_diff_only(cw, TRUE);
                }
                if (s->export_to != NULL)
                {
                    rescmp_export_to(cw, s->export_to);
                }
            }
        }
        else
        {
            fprintf(stderr, "compare: %s\n", err);
        }
        free(out);
    }
    if (!s->turnout && s->compare_with == NULL && s->export_to != NULL)
    {
        /* --export: Export Election Results..., the displayed view (no dialogs) */
        export_to(rw, s->export_to, EE_UI_RESULTS_EXPORT_VIEW, NULL, 0);
    }
    if (s->export_detail != NULL)
    {
        /* --export-detail: Export Election Results..., All detail (no dialogs) */
        export_to(rw, s->export_detail, EE_UI_RESULTS_EXPORT_DETAIL, NULL, 0);
    }
    if (s->export_window)
    {
        rw->export_win = export_results(rw);
    }
    if (s->load_summary)
    {
        show_load_summary(rw);
    }
    else if (s->options_window)
    {
        show_options(rw);
    }
    else if (s->filter_window || s->load_filter != NULL || s->export_filter != NULL)
    {
        show_filter(rw);
        if (s->load_filter != NULL)
        {
            ee_gtk_filter_load(rw->filter, s->load_filter);
        }
        if (s->export_filter != NULL)
        {
            ee_gtk_filter_export(rw->filter, s->export_filter);
        }
    }
    g_timeout_add(500, snapshot_png, rw); /* (once drawn) */
    return G_SOURCE_REMOVE;
}

static gboolean snapshot_png(gpointer user)
{
    ResultsWindow *rw = (ResultsWindow *)user;
    GtkWindow *target = rw->snap_compare != NULL                         ? rw->snap_compare
                        : rw->snap.load_summary && rw->summary != NULL   ? rw->summary
                        : rw->snap.options_window && rw->options != NULL ? rw->options->win
                        : rw->export_win != NULL                         ? rw->export_win
                        : rw->filter != NULL  ? ee_gtk_filter_window_widget(rw->filter)
                        : rw->turnout != NULL ? rw->turnout->win
                                              : rw->window;
    int wrote = rw->closed ? -1 : ee_gtk_window_png(target, rw->snap_png);
    if (wrote == 0 && ++rw->snap_tries < 15)
    {
        return G_SOURCE_CONTINUE;
    }
    if (wrote == 0)
    {
        fprintf(stderr, "nothing to write: the window has not drawn\n");
    }
    if (rw->snap_compare != NULL)
    {
        g_object_remove_weak_pointer(G_OBJECT(rw->snap_compare), (gpointer *)&rw->snap_compare);
        rw->snap_compare = NULL;
    }
    g_application_quit(G_APPLICATION(rw->app));
    results_unref(rw);
    return G_SOURCE_REMOVE;
}

/* a window for one election (Windows' App_CreateResultsWindow), taking @p res over */
static int results_facts(gpointer data, const char **path, int64_t *records)
{
    ResultsWindow *rw = (ResultsWindow *)data;
    if (rw->closed)
    {
        return -1;
    }
    *path = EeUiResults_Path(rw->res);
    *records = (int64_t)EeUiResults_Rows(rw->res);
    return EE_UI_WIN_RESULTS;
}

static ResultsWindow *results_window_new(GtkApplication *app,
                                         EeUiResults *res,
                                         const EeGtkResultsSnapshot *snap)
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
        {"export-selected", action_export_selected, NULL, NULL, NULL, {0}},
        {"options", action_options, NULL, NULL, NULL, {0}},
        {"view-totals", NULL, NULL, "true", action_view, {0}},
        {"view-precinct", NULL, NULL, "false", action_view, {0}},
        {"reset-view", action_reset_view, NULL, NULL, NULL, {0}},
        {"filter", action_filter, NULL, NULL, NULL, {0}},
        {"reset-filter", action_reset_filter, NULL, NULL, NULL, {0}},
        {"report-turnout", action_turnout, NULL, NULL, NULL, {0}},
        {"report-summary", action_summary, NULL, NULL, NULL, {0}},
        {"compare", action_compare, "u", NULL, NULL, {0}},
        {"compare-cvr", action_compare_cvr, "u", NULL, NULL, {0}},
        {"check-audit", action_check_audit, "u", NULL, NULL, {0}},
        {"about", action_about, NULL, NULL, NULL, {0}},
        {"help", action_help, "u", NULL, NULL, {0}},
    };
    const char *open_accels[] = {"<Control>o", NULL}, *close_accels[] = {"<Control>w", NULL},
               *quit_accels[] = {"<Control>q", NULL}, *copy_accels[] = {"<Control>c", NULL},
               *filter_accels[] = {"<Control>l", NULL};
    ResultsWindow *rw = g_new0(ResultsWindow, 1);
    GMenu *menu = g_menu_new(), *file = g_menu_new(), *edit = g_menu_new(), *view = g_menu_new(),
          *reset = g_menu_new(), *filt = g_menu_new(), *reports = g_menu_new(),
          *summary = g_menu_new(), *compare = g_menu_new(), *help = g_menu_new();
    GtkWidget *header = gtk_header_bar_new(), *menu_button = gtk_menu_button_new();
    GtkWidget *box = gtk_box_new(GTK_ORIENTATION_VERTICAL, 0), *scroll = gtk_scrolled_window_new();
    EeUiResultsOptions o;
    GAction *a;

    rw->app = app;
    rw->res = res;
    rw->refs = 1;
    EeUiResultsOptions_Load(&o); /* (as saved last run) */
    rw->zoom = EeUiOptions_ClampZoom(o.zoom_percent);
    if (snap != NULL && snap->png != NULL)
    {
        rw->snap = *snap;
        rw->snap_png = g_strdup(snap->png);
    }
    {
        static guint serials;
        rw->serial = ++serials;
    }
    rw->window = GTK_WINDOW(gtk_application_window_new(app));
    g_object_set_data(G_OBJECT(rw->window), "ee-results-window", rw);
    ee_gtk_win_register(app, rw->window, results_facts, rw);
    gtk_window_set_title(rw->window, EeUiResults_WindowTitle(res));
    gtk_window_set_default_size(rw->window, 1000, 600); /* (Windows' size) */
    g_action_map_add_action_entries(G_ACTION_MAP(rw->window), actions, G_N_ELEMENTS(actions), rw);
    gtk_application_set_accels_for_action(app, "win.open", open_accels);
    gtk_application_set_accels_for_action(app, "win.close", close_accels);
    gtk_application_set_accels_for_action(app, "win.quit", quit_accels);
    gtk_application_set_accels_for_action(app, "win.copy", copy_accels);
    gtk_application_set_accels_for_action(app,
                                          "win.filter",
                                          filter_accels); /* (Ctrl+L, as on Windows) */
    a = g_action_map_lookup_action(G_ACTION_MAP(rw->window), "view-precinct");
    g_simple_action_set_enabled(G_SIMPLE_ACTION(a), EeUiResults_HasPrecinctDetail(res));
    a = g_action_map_lookup_action(G_ACTION_MAP(rw->window), "report-turnout");
    g_simple_action_set_enabled(G_SIMPLE_ACTION(a),
                                EeUiResults_HasTurnout(res)); /* (as on Windows) */

    /* the menu: Windows' File, Edit, View, Filter, Reports and Compare */
    g_menu_append(file, "Open Voter List\xE2\x80\xA6", "win.open");
    g_menu_append(file, "Open Cast Vote Records\xE2\x80\xA6", "win.open-cvr");
    g_menu_append(file, "Open Voter Roster\xE2\x80\xA6", "win.open-roster");
    g_menu_append(file, "Open Election Results\xE2\x80\xA6", "win.open-results");
    g_menu_append(file, "Open Audit Logs\xE2\x80\xA6", "win.open-audit");
    g_menu_append(file, "Close", "win.close");
    g_menu_append(file, "Export Election Results\xE2\x80\xA6", "win.export");
    g_menu_append(file, "Quit", "win.quit");
    g_menu_append(edit, "Copy", "win.copy");
    g_menu_append(edit, "Options\xE2\x80\xA6", "win.options");
    g_menu_append(view, "Totals", "win.view-totals");
    g_menu_append(view, "By Precinct", "win.view-precinct");
    g_menu_append(reset, "Reset View", "win.reset-view");
    g_menu_append(filt, "Filter\xE2\x80\xA6", "win.filter");
    g_menu_append(filt, "Reset Filter", "win.reset-filter");
    g_menu_append(reports, "Display Turnout Report\xE2\x80\xA6", "win.report-turnout");
    g_menu_append(summary, "Display Load Summary\xE2\x80\xA6", "win.report-summary");
    g_menu_append(help, "About Election Explorer", "win.about");
    g_menu_append_section(menu, NULL, G_MENU_MODEL(file));
    g_menu_append_section(menu, NULL, G_MENU_MODEL(edit));
    g_menu_append_section(menu, "View", G_MENU_MODEL(view));
    g_menu_append_section(menu, NULL, G_MENU_MODEL(reset));
    g_menu_append_section(menu, NULL, G_MENU_MODEL(filt));
    g_menu_append_section(menu, "Reports", G_MENU_MODEL(reports));
    g_menu_append_section(menu, NULL, G_MENU_MODEL(summary));      /* (Windows' separator) */
    g_menu_append_section(menu, "Compare", G_MENU_MODEL(compare)); /* (refresh_compare_menus) */
    ee_gtk_window_menu(rw->window, GTK_MENU_BUTTON(menu_button), menu); /* (Window) */
    {
        GMenu *topics = ee_gtk_help_menu(EE_UI_HELP_RESULTS);
        g_menu_append_section(menu, "Help", G_MENU_MODEL(topics));
        g_object_unref(topics);
    }
    g_menu_append_section(menu, NULL, G_MENU_MODEL(help));
    gtk_menu_button_set_menu_model(GTK_MENU_BUTTON(menu_button), G_MENU_MODEL(menu));
    gtk_menu_button_set_icon_name(GTK_MENU_BUTTON(menu_button), "open-menu-symbolic");
    gtk_header_bar_pack_end(GTK_HEADER_BAR(header), menu_button);
    gtk_window_set_titlebar(rw->window, header);
    g_object_unref(menu);
    g_object_unref(file);
    g_object_unref(edit);
    g_object_unref(view);
    g_object_unref(reset);
    g_object_unref(filt);
    g_object_unref(reports);
    g_object_unref(summary);
    g_object_unref(help);
    rw->compare_menu = compare; /* (the menu keeps it too) */

    /* the table: Windows' list with grid lines */
    rw->view = GTK_COLUMN_VIEW(gtk_column_view_new(NULL));
    gtk_column_view_set_show_column_separators(rw->view, TRUE);
    gtk_column_view_set_show_row_separators(rw->view, TRUE);
    gtk_column_view_set_reorderable(rw->view, FALSE);
    gtk_widget_add_css_class(GTK_WIDGET(rw->view), "data-table");
    gtk_widget_add_css_class(GTK_WIDGET(rw->view), "results-list"); /* (the zoom) */
    add_table_css(gtk_widget_get_display(GTK_WIDGET(rw->window)));
    apply_zoom_css(GTK_WIDGET(rw->window), rw->zoom);
    g_signal_connect(gtk_column_view_get_sorter(rw->view),
                     "changed",
                     G_CALLBACK(on_sorter_changed),
                     rw);
    gtk_scrolled_window_set_child(GTK_SCROLLED_WINDOW(scroll), GTK_WIDGET(rw->view));
    gtk_widget_set_vexpand(scroll, TRUE);

    rw->status = GTK_LABEL(gtk_label_new(NULL));
    gtk_label_set_xalign(rw->status, 0.0f);
    gtk_label_set_ellipsize(rw->status, PANGO_ELLIPSIZE_END);
    gtk_widget_set_margin_start(GTK_WIDGET(rw->status), 8);
    gtk_widget_set_margin_end(GTK_WIDGET(rw->status), 8);
    gtk_widget_set_margin_top(GTK_WIDGET(rw->status), 4);
    gtk_widget_set_margin_bottom(GTK_WIDGET(rw->status), 4);
    gtk_box_append(GTK_BOX(box), scroll);
    gtk_box_append(GTK_BOX(box), GTK_WIDGET(rw->status));
    gtk_window_set_child(rw->window, box);
    g_signal_connect(rw->window, "destroy", G_CALLBACK(on_destroy), rw);

    /* the saved options' view (Totals) */
    set_view(rw, FALSE, o.show_vote_types, o.party_first);
    show_filter_state(rw);
    gtk_window_present(rw->window);
    ee_gtk_refresh_compare_menus(app); /* (every Compare menu lists the new one) */
    if (EeUiResults_HasDifferences(res))
    {
        show_load_summary(rw); /* (as on Windows: when the files disagree) */
    }
    if (rw->snap_png != NULL)
    {
        rw->refs += 2; /* (snapshot_actions, then snapshot_png) */
        g_timeout_add(400, snapshot_actions, rw);
    }
    return rw;
}

/* -------------------------------------------------------------------------- */
/* Loading (a worker thread behind Windows' progress window)                  */
/* -------------------------------------------------------------------------- */

typedef struct ResultsLoad
{
    GtkApplication *app;
    GtkWindow *parent;
    char **paths;
    guint n;
    EeGtkResultsSnapshot snap;
    char *png;
    volatile int32_t cancel;
    volatile gint percent;
    int status;
    EeUiResults **out;
    uint32_t nout;
    char err[600];
    GThread *thread;
    GtkWindow *progress;
    GtkProgressBar *bar;
    guint timer;
    gint64 started;
} ResultsLoad;

static int on_progress(void *user, unsigned percent, unsigned rows)
{
    ResultsLoad *job = (ResultsLoad *)user;
    (void)rows;
    g_atomic_int_set(&job->percent, (gint)percent);
    return job->cancel == 0;
}

static gboolean show_progress(gpointer user)
{
    ResultsLoad *job = (ResultsLoad *)user;
    gtk_progress_bar_set_fraction(job->bar, g_atomic_int_get(&job->percent) / 100.0);
    return G_SOURCE_CONTINUE;
}

static gboolean load_done(gpointer user)
{
    ResultsLoad *job = (ResultsLoad *)user;
    uint32_t i;
    g_thread_join(job->thread);
    g_source_remove(job->timer);
    gtk_window_destroy(job->progress);
    fprintf(stderr,
            "results: %u files, %u elections in %.2f s\n",
            job->n,
            job->nout,
            (g_get_monotonic_time() - job->started) / 1e6);
    if (job->status == EE_UI_RESULTS_OK)
    {
        for (i = 0; i < job->nout; i++)
        {
            /* (the first window makes the --snapshot) */
            results_window_new(job->app,
                               job->out[i],
                               i == 0 && job->png != NULL ? &job->snap : NULL);
        }
        if (job->nout == 0 && job->png != NULL)
        {
            g_application_quit(G_APPLICATION(job->app));
        }
    }
    else if (job->status == EE_UI_RESULTS_ERROR)
    {
        fprintf(stderr, "results: %s\n", job->err);
        if (job->png != NULL)
        {
            g_application_quit(G_APPLICATION(job->app));
        }
        else
        {
            alert(job->parent, job->err);
        }
    }
    free(job->out);
    g_strfreev(job->paths);
    g_free(job->png);
    g_object_unref(job->parent);
    g_free(job);
    return G_SOURCE_REMOVE;
}

static gpointer load_worker(gpointer user)
{
    ResultsLoad *job = (ResultsLoad *)user;
    job->status = EeUiResults_Load((const char *const *)job->paths,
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
    ((ResultsLoad *)user)->cancel = 1;
    gtk_widget_set_sensitive(GTK_WIDGET(button), FALSE);
}

void ee_gtk_open_results(GtkApplication *app,
                         GtkWindow *parent,
                         GPtrArray *paths,
                         const EeGtkResultsSnapshot *snap)
{
    ResultsLoad *job;
    GtkWidget *box, *label, *cancel;
    guint i;
    if (paths == NULL || paths->len == 0)
    {
        return;
    }
    job = g_new0(ResultsLoad, 1);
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
    job->status = EE_UI_RESULTS_ERROR;
    job->started = g_get_monotonic_time();

    /* Windows' "Loading Election Results": a label, a bar and Cancel, modal over the window */
    job->progress = GTK_WINDOW(gtk_window_new());
    gtk_window_set_title(job->progress, "Loading Election Results");
    gtk_window_set_transient_for(job->progress, parent);
    gtk_window_set_modal(job->progress, TRUE);
    gtk_window_set_deletable(job->progress, FALSE);
    gtk_window_set_resizable(job->progress, FALSE);
    box = gtk_box_new(GTK_ORIENTATION_VERTICAL, 10);
    gtk_widget_set_margin_start(box, 16);
    gtk_widget_set_margin_end(box, 16);
    gtk_widget_set_margin_top(box, 16);
    gtk_widget_set_margin_bottom(box, 16);
    label = gtk_label_new("Loading election results\xE2\x80\xA6");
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
    job->thread = g_thread_new("ee-results", load_worker, job);
}

static void on_results_chosen(GObject *source, GAsyncResult *result, gpointer user)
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
            ee_gtk_open_results(gtk_window_get_application(parent), parent, paths, NULL);
        }
        g_ptr_array_unref(paths);
    }
    g_object_unref(parent);
}

/* File > Open Election Results...: one or more files, Windows' types */
void ee_gtk_choose_results(GtkApplication *app, GtkWindow *parent)
{
    static const char *const all_types[] =
        {"zip", "csv", "tsv", "txt", "xml", "xls", "xlsx", "pdf"};
    GtkFileDialog *d = gtk_file_dialog_new();
    GtkFileFilter *results = gtk_file_filter_new(), *zips = gtk_file_filter_new(),
                  *pdfs = gtk_file_filter_new(), *all = gtk_file_filter_new();
    GListStore *filters = g_list_store_new(GTK_TYPE_FILE_FILTER);
    size_t i;
    (void)app;
    gtk_file_filter_set_name(results, "Election Results (ZIP, CSV, TSV, TXT, XML, XLS, XLSX, PDF)");
    for (i = 0; i < G_N_ELEMENTS(all_types); i++)
    {
        gtk_file_filter_add_suffix(results, all_types[i]);
    }
    gtk_file_filter_set_name(zips, "Clarity ZIP files (*.zip)");
    gtk_file_filter_add_suffix(zips, "zip");
    gtk_file_filter_set_name(pdfs, "Results report PDFs (*.pdf)");
    gtk_file_filter_add_suffix(pdfs, "pdf");
    gtk_file_filter_set_name(all, "All files");
    gtk_file_filter_add_pattern(all, "*");
    g_list_store_append(filters, results);
    g_list_store_append(filters, zips);
    g_list_store_append(filters, pdfs);
    g_list_store_append(filters, all);
    gtk_file_dialog_set_title(d, "Open Election Results");
    gtk_file_dialog_set_filters(d, G_LIST_MODEL(filters));
    gtk_file_dialog_open_multiple(d, parent, NULL, on_results_chosen, g_object_ref(parent));
    g_object_unref(filters);
    g_object_unref(results);
    g_object_unref(zips);
    g_object_unref(pdfs);
    g_object_unref(all);
    g_object_unref(d);
}
