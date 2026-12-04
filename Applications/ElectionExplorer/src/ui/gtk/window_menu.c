/**
 * @file window_menu.c
 * @brief The GTK windows' Window menu and Windows... dialog, as Windows' (main.c, "Window
 *        list"): a "Window" section of each window's menu, filled each time the menu opens with
 *        Windows..., every listed window, most recently used first (GTK keeps the application's
 *        windows in that order), then Minimize All, Close All <Type> Windows and Close All But
 *        This; and the dialog listing the windows with their files (Find, sorting, Activate,
 *        Close window(s), the right-click menu, its saved size and column widths). GTK cannot
 *        place windows, so Windows' Cascade and tiles are left out (the user's decision W2).
 *        Each listed window registers what it holds (ee_gtk_win_register); the texts, state,
 *        close sets and rows come from ee_ui_windows.h.
 */
#include "app_gtk.h"
#include "ee_ui_windows.h"

#include <stdio.h>
#include <string.h>

#define WIN_MAX 256 /* (Windows' EE_WIN_MAX) */

gboolean ee_gtk_print_window_menus = FALSE;

/* what a registered window holds (on the window as "ee-win") */
typedef struct WinReg
{
    EeGtkWinFacts facts;
    gpointer data;
} WinReg;

void ee_gtk_win_register(GtkApplication *app, GtkWindow *w, EeGtkWinFacts facts, gpointer data)
{
    WinReg *reg = g_new0(WinReg, 1);
    reg->facts = facts;
    reg->data = data;
    g_object_set_data_full(G_OBJECT(w), "ee-win", reg, g_free);
    if (app != NULL && gtk_window_get_application(w) == NULL)
    {
        /* (in the application's list, which keeps the most recently focused first) */
        gtk_window_set_application(w, app);
    }
}

/* a registered window's entry; FALSE when it is not listed (closing, or not shown) */
static gboolean describe(GtkWindow *w, EeUiWinInfo *out)
{
    WinReg *reg = (WinReg *)g_object_get_data(G_OBJECT(w), "ee-win");
    const char *path = "";
    int64_t records = -1;
    int kind;
    if (reg == NULL || !gtk_widget_get_visible(GTK_WIDGET(w)))
    {
        return FALSE;
    }
    kind = reg->facts(reg->data, &path, &records);
    if (kind < 0)
    {
        return FALSE;
    }
    EeUiWin_Set(out, w, kind, gtk_window_get_title(w), path, records);
    return TRUE;
}

uint32_t ee_gtk_win_collect(GtkApplication *app, EeUiWinInfo *out, uint32_t max)
{
    GList *l;
    uint32_t n = 0;
    for (l = gtk_application_get_windows(app); l != NULL && n < max; l = l->next)
    {
        if (describe(GTK_WINDOW(l->data), &out[n]))
        {
            n++;
        }
    }
    return n;
}

/* @p w when it is still one of the application's windows, else NULL */
static GtkWindow *still_open(GtkApplication *app, gpointer w)
{
    GList *l;
    for (l = gtk_application_get_windows(app); l != NULL; l = l->next)
    {
        if (l->data == w)
        {
            return GTK_WINDOW(w);
        }
    }
    return NULL;
}

/* -------------------------------------------------------------------------- */
/* Closing several (Windows' EeWin_CloseSet: more than one asks first)        */
/* -------------------------------------------------------------------------- */

typedef struct CloseJob
{
    GtkApplication *app;
    GPtrArray *wins; /* the windows (pointers only: each is looked up again) */
} CloseJob;

static void close_job_run(CloseJob *job)
{
    guint i;
    for (i = 0; i < job->wins->len; i++)
    {
        GtkWindow *w = still_open(job->app, g_ptr_array_index(job->wins, i));
        if (w != NULL)
        {
            gtk_window_close(w);
        }
    }
    g_ptr_array_unref(job->wins);
    g_free(job);
}

static void on_close_answer(GObject *source, GAsyncResult *result, gpointer user)
{
    CloseJob *job = (CloseJob *)user;
    int button = gtk_alert_dialog_choose_finish(GTK_ALERT_DIALOG(source), result, NULL);
    if (button == 1)
    {
        close_job_run(job); /* (Yes) */
        return;
    }
    g_ptr_array_unref(job->wins);
    g_free(job);
}

/* close the windows @p set of @p wins, asking first over @p over when there is more than one */
static void close_set(GtkApplication *app,
                      GtkWindow *over,
                      const EeUiWinInfo *wins,
                      const uint32_t *set,
                      uint32_t n)
{
    CloseJob *job;
    uint32_t i;
    if (n == 0)
    {
        return;
    }
    job = g_new0(CloseJob, 1);
    job->app = app;
    job->wins = g_ptr_array_new();
    for (i = 0; i < n; i++)
    {
        g_ptr_array_add(job->wins, wins[set[i]].handle);
    }
    if (n == 1)
    {
        close_job_run(job);
    }
    else
    {
        static const char *const buttons[] = {"No", "Yes", NULL};
        char text[200];
        const char *detail = NULL;
        GtkAlertDialog *d;
        EeUiWin_CloseQuestion(n, text, sizeof(text), &detail);
        d = gtk_alert_dialog_new("%s", text);
        gtk_alert_dialog_set_detail(d, detail);
        gtk_alert_dialog_set_buttons(d, buttons);
        gtk_alert_dialog_set_cancel_button(d, 0);
        gtk_alert_dialog_set_default_button(d, 1); /* (Windows' Yes) */
        gtk_alert_dialog_choose(d, over, NULL, on_close_answer, job);
        g_object_unref(d);
    }
}

/* -------------------------------------------------------------------------- */
/* The Window section                                                         */
/* -------------------------------------------------------------------------- */

typedef struct WinMenu
{
    GtkWindow *self;
    GMenu *section;              /* the menu's "Window" section */
    GSimpleActionGroup *actions; /* "eewin" */
    gpointer targets[EE_UI_WIN_MENU_MAX];
    int self_kind;
} WinMenu;

static void win_menu_free(gpointer p)
{
    WinMenu *m = (WinMenu *)p;
    g_clear_object(&m->section);
    g_free(m);
}

static void set_enabled(WinMenu *m, const char *name, gboolean on)
{
    GAction *a = g_action_map_lookup_action(G_ACTION_MAP(m->actions), name);
    if (a != NULL)
    {
        g_simple_action_set_enabled(G_SIMPLE_ACTION(a), on);
    }
}

/* refill the section for the windows open now (Windows' EeWin_BuildWindowPopup) */
static void refill(WinMenu *m)
{
    GtkApplication *app = gtk_window_get_application(m->self);
    EeUiWinInfo *wins = g_new0(EeUiWinInfo, WIN_MAX);
    uint32_t n = app != NULL ? ee_gtk_win_collect(app, wins, WIN_MAX) : 0, i;
    EeUiWinMenu st;
    GMenu *list = g_menu_new(), *arrange = g_menu_new(), *close = g_menu_new();
    char text[1600];
    GAction *go = g_action_map_lookup_action(G_ACTION_MAP(m->actions), "goto");
    EeUiWin_Menu(wins, n, m->self, &st);
    m->self_kind = st.self_kind;
    g_menu_remove_all(m->section);
    g_menu_append(list, EeUiWin_ListText(), "eewin.list");
    for (i = 0; i < st.numbered; i++)
    {
        GMenuItem *item;
        EeUiWin_ItemText(i + 1, wins[i].title, 1, text, sizeof(text));
        item = g_menu_item_new(text, NULL);
        g_menu_item_set_action_and_target_value(item, "eewin.goto", g_variant_new_uint32(i));
        g_menu_append_item(list, item);
        g_object_unref(item);
        m->targets[i] = wins[i].handle;
    }
    if (st.numbered == 0)
    {
        g_menu_append(list, EeUiWin_NoneText(), "eewin.none"); /* (no such action: grayed) */
    }
    else if (st.more > 0)
    {
        EeUiWin_MoreText(st.more, text, sizeof(text));
        g_menu_append(list, text, "eewin.none");
    }
    /* (the window in front shows as chosen, as Windows checks it) */
    g_simple_action_set_state(
        G_SIMPLE_ACTION(go),
        g_variant_new_uint32(st.self_item >= 0 ? (guint)st.self_item : G_MAXUINT32));
    g_menu_append(arrange, EeUiWin_MinimizeAllText(), "eewin.minimize-all");
    EeUiWin_CloseTypeText(st.self_kind, text, sizeof(text));
    g_menu_append(close, text, "eewin.close-type");
    g_menu_append(close, EeUiWin_CloseOthersText(), "eewin.close-others");
    g_menu_append_section(m->section, NULL, G_MENU_MODEL(list));
    g_menu_append_section(m->section, NULL, G_MENU_MODEL(arrange));
    g_menu_append_section(m->section, NULL, G_MENU_MODEL(close));
    g_object_unref(list);
    g_object_unref(arrange);
    g_object_unref(close);
    set_enabled(m, "minimize-all", st.arrange_on);
    set_enabled(m, "close-type", st.close_type_on);
    set_enabled(m, "close-others", st.others_on);
    g_free(wins);
}

/* Windows...: the dialog (Windows' EeWin_ShowDialog) */
static void action_list(GSimpleAction *action, GVariant *param, gpointer user)
{
    (void)action;
    (void)param;
    ee_gtk_show_window_list(((WinMenu *)user)->self);
}

static void action_goto(GSimpleAction *action, GVariant *param, gpointer user)
{
    WinMenu *m = (WinMenu *)user;
    guint i = g_variant_get_uint32(param);
    GtkApplication *app = gtk_window_get_application(m->self);
    GtkWindow *w = app != NULL && i < EE_UI_WIN_MENU_MAX ? still_open(app, m->targets[i]) : NULL;
    (void)action;
    if (w != NULL)
    {
        gtk_window_present(w); /* (restored when minimized: Windows' EeWin_Activate) */
    }
}

static void action_minimize_all(GSimpleAction *action, GVariant *param, gpointer user)
{
    WinMenu *m = (WinMenu *)user;
    GtkApplication *app = gtk_window_get_application(m->self);
    EeUiWinInfo *wins = g_new0(EeUiWinInfo, WIN_MAX);
    uint32_t n = app != NULL ? ee_gtk_win_collect(app, wins, WIN_MAX) : 0, i;
    (void)action;
    (void)param;
    for (i = 0; i < n; i++)
    {
        gtk_window_minimize(GTK_WINDOW(wins[i].handle));
    }
    g_free(wins);
}

static void action_close(GSimpleAction *action, GVariant *param, gpointer user)
{
    WinMenu *m = (WinMenu *)user;
    GtkApplication *app = gtk_window_get_application(m->self);
    EeUiWinInfo *wins = g_new0(EeUiWinInfo, WIN_MAX);
    uint32_t *set = g_new0(uint32_t, WIN_MAX);
    uint32_t n = app != NULL ? ee_gtk_win_collect(app, wins, WIN_MAX) : 0, k = 0;
    EeUiWinMenu st;
    (void)param;
    EeUiWin_Menu(wins, n, m->self, &st);
    if (strcmp(g_action_get_name(G_ACTION(action)), "close-type") == 0)
    {
        k = st.self_kind >= 0 ? EeUiWin_KindSet(wins, n, st.self_kind, set) : 0;
    }
    else
    {
        k = EeUiWin_OthersSet(wins, n, m->self, set);
    }
    close_set(app, m->self, wins, set, k);
    g_free(set);
    g_free(wins);
}

/* (GtkMenuButton: the menu is about to open) */
static void on_menu_popup(GtkMenuButton *button, gpointer user)
{
    (void)button;
    refill((WinMenu *)user);
}

static WinMenu *win_menu_new(GtkWindow *w)
{
    static const GActionEntry actions[] = {
        {"list", action_list, NULL, NULL, NULL, {0}},
        {"goto", action_goto, "u", "uint32 4294967295", NULL, {0}},
        {"minimize-all", action_minimize_all, NULL, NULL, NULL, {0}},
        {"close-type", action_close, NULL, NULL, NULL, {0}},
        {"close-others", action_close, NULL, NULL, NULL, {0}},
    };
    WinMenu *m = g_new0(WinMenu, 1);
    m->self = w;
    m->section = g_menu_new();
    m->actions = g_simple_action_group_new();
    g_action_map_add_action_entries(G_ACTION_MAP(m->actions), actions, G_N_ELEMENTS(actions), m);
    gtk_widget_insert_action_group(GTK_WIDGET(w), "eewin", G_ACTION_GROUP(m->actions));
    g_object_set_data_full(G_OBJECT(w), "ee-win-actions", m->actions, g_object_unref);
    g_object_set_data_full(G_OBJECT(w), "ee-win-menu", m, win_menu_free);
    return m;
}

void ee_gtk_window_menu(GtkWindow *w, GtkMenuButton *button, GMenu *menu)
{
    WinMenu *m = win_menu_new(w);
    g_menu_append_section(menu, "Window", G_MENU_MODEL(m->section));
    gtk_menu_button_set_create_popup_func(button, on_menu_popup, m, NULL);
    refill(m);
}

/* -------------------------------------------------------------------------- */
/* The Windows... dialog (Windows' WinList_*): one at a time, modeless, over  */
/* the window it was opened from (and closed with it)                         */
/* -------------------------------------------------------------------------- */

typedef struct WinListDlg
{
    GtkApplication *app;
    GtkWindow *win;
    GtkWindow *opener; /* the window Windows... was chosen in */
    GtkEntry *find;
    GtkColumnView *view;
    GtkWidget *activate_btn, *close_btn;
    GtkWidget *menu; /* the right-click menu while it is open */
    GSimpleActionGroup *actions;
    EeRows *rows;
    EeUiWinList *list;
    EeUiWinLayout layout; /* as loaded (GTK cannot read a window's place: x and y kept) */
    guint timer;
    guint menu_row;       /* the right-clicked row */
    gboolean rebuilding;  /* the heading's arrow being set: ignore the sorter */
} WinListDlg;

static WinListDlg *g_winlist; /* the open dialog, or NULL */

static void on_wl_selection_changed(GtkSelectionModel *m, guint pos, guint n, gpointer user);
gboolean ee_gtk_window_list_snapshot = FALSE;

static int wl_no_compare(gconstpointer a, gconstpointer b, gpointer user)
{
    (void)a;
    (void)b;
    (void)user;
    return 0;
}

/* the windows open now with their files read (Windows' EeWin_Collect) */
static uint32_t wl_collect(GtkApplication *app, EeUiWinInfo *wins)
{
    uint32_t n = ee_gtk_win_collect(app, wins, WIN_MAX), i;
    for (i = 0; i < n; i++)
    {
        EeUiWin_ReadFile(&wins[i]);
    }
    return n;
}

static guint wl_selected_count(WinListDlg *d)
{
    GtkBitset *set = gtk_selection_model_get_selection(gtk_column_view_get_model(d->view));
    guint n = (guint)gtk_bitset_get_size(set);
    gtk_bitset_unref(set);
    return n;
}

/* the selected rows' windows (Windows' WinList_Selected), as a GPtrArray of handles */
static GPtrArray *wl_selected(WinListDlg *d)
{
    GPtrArray *out = g_ptr_array_new();
    GtkSelectionModel *model = gtk_column_view_get_model(d->view);
    guint r;
    for (r = 0; r < EeUiWinList_Rows(d->list); r++)
    {
        if (gtk_selection_model_is_selected(model, r))
        {
            g_ptr_array_add(out, EeUiWinList_Handle(d->list, r));
        }
    }
    return out;
}

/* Activate needs one row, Close window(s) at least one (Windows' WinList_UpdateButtons) */
static void wl_update_buttons(WinListDlg *d)
{
    guint n = wl_selected_count(d);
    gtk_widget_set_sensitive(d->activate_btn, n == 1);
    gtk_widget_set_sensitive(d->close_btn, n >= 1);
}

static void wl_show_arrow(WinListDlg *d)
{
    int asc = 1, col = EeUiWinList_SortColumn(d->list, &asc);
    GtkColumnViewColumn *c =
        col >= 0 ? g_list_model_get_item(gtk_column_view_get_columns(d->view), (guint)col) : NULL;
    d->rebuilding = TRUE;
    gtk_column_view_sort_by_column(d->view, NULL, GTK_SORT_ASCENDING);
    if (c != NULL)
    {
        gtk_column_view_sort_by_column(d->view, c, asc ? GTK_SORT_ASCENDING : GTK_SORT_DESCENDING);
        g_object_unref(c);
    }
    d->rebuilding = FALSE;
}

/* the rows again from the list, keeping the selection on the same windows (Windows'
 * WinList_Populate) */
static void wl_populate(WinListDlg *d, GPtrArray *keep)
{
    GtkSelectionModel *sel;
    guint r, k;
    g_clear_object(&d->rows);
    d->rows = ee_rows_new(EeUiWinList_Rows(d->list));
    sel = GTK_SELECTION_MODEL(gtk_multi_selection_new(G_LIST_MODEL(g_object_ref(d->rows))));
    gtk_column_view_set_model(d->view, sel);
    g_signal_connect(sel, "selection-changed", G_CALLBACK(on_wl_selection_changed), d);
    for (r = 0; keep != NULL && r < EeUiWinList_Rows(d->list); r++)
    {
        for (k = 0; k < keep->len; k++)
        {
            if (EeUiWinList_Handle(d->list, r) == g_ptr_array_index(keep, k))
            {
                gtk_selection_model_select_item(sel, r, FALSE);
            }
        }
    }
    g_object_unref(sel);
    wl_show_arrow(d);
    wl_update_buttons(d);
}

/* the windows read again (Windows' WinList_Refresh) */
static void wl_refresh(WinListDlg *d)
{
    EeUiWinInfo *wins = g_new0(EeUiWinInfo, WIN_MAX);
    uint32_t n = wl_collect(d->app, wins);
    GPtrArray *keep = d->rows != NULL ? wl_selected(d) : NULL;
    EeUiWinList_SetWindows(d->list, wins, n);
    wl_populate(d, keep);
    if (keep != NULL)
    {
        g_ptr_array_unref(keep);
    }
    g_free(wins);
}

/* once a second: read again only when a window opened or closed (no file read otherwise) */
static gboolean wl_tick(gpointer user)
{
    WinListDlg *d = (WinListDlg *)user;
    EeUiWinInfo *wins = g_new0(EeUiWinInfo, WIN_MAX);
    void **handles = g_new0(void *, WIN_MAX);
    uint32_t n = ee_gtk_win_collect(d->app, wins, WIN_MAX), i;
    for (i = 0; i < n; i++)
    {
        handles[i] = wins[i].handle;
    }
    if (!EeUiWinList_Same(d->list, handles, n))
    {
        wl_refresh(d);
    }
    g_free(handles);
    g_free(wins);
    return G_SOURCE_CONTINUE;
}


/* Activate: the one selected window to the front, the dialog closed first (Windows'
 * WinList_ActivateSelected) */
static void wl_activate_selected(WinListDlg *d)
{
    GPtrArray *sel = wl_selected(d);
    GtkWindow *target = sel->len == 1 ? still_open(d->app, g_ptr_array_index(sel, 0)) : NULL;
    g_ptr_array_unref(sel);
    if (target == NULL)
    {
        return;
    }
    gtk_window_destroy(d->win);
    gtk_window_present(target);
}

/* close these windows (asking first for several); the window the dialog was opened from last, and
 * the dialog with it (Windows' EeWin_CloseSet) */
static void wl_close(WinListDlg *d, GPtrArray *handles)
{
    EeUiWinInfo *wins = g_new0(EeUiWinInfo, WIN_MAX);
    uint32_t *set = g_new0(uint32_t, WIN_MAX);
    uint32_t n = 0, k = 0, i;
    gboolean opener = FALSE;
    for (i = 0; i < handles->len && n < WIN_MAX; i++)
    {
        if (g_ptr_array_index(handles, i) == (gpointer)d->opener)
        {
            opener = TRUE;
            continue;
        }
        wins[n].handle = g_ptr_array_index(handles, i);
        set[k++] = n++;
    }
    if (opener)
    {
        wins[n].handle = d->opener; /* (last: the dialog closes with it) */
        set[k++] = n++;
    }
    close_set(d->app, d->win, wins, set, k);
    g_free(set);
    g_free(wins);
}

static void wl_close_selected(WinListDlg *d)
{
    GPtrArray *sel = wl_selected(d);
    if (sel->len > 0)
    {
        wl_close(d, sel);
    }
    g_ptr_array_unref(sel);
}

static void on_wl_activate_clicked(GtkButton *b, gpointer user)
{
    (void)b;
    wl_activate_selected((WinListDlg *)user);
}

static void on_wl_close_clicked(GtkButton *b, gpointer user)
{
    (void)b;
    wl_close_selected((WinListDlg *)user);
}

static void on_wl_ok_clicked(GtkButton *b, gpointer user)
{
    (void)b;
    gtk_window_destroy(((WinListDlg *)user)->win);
}

/* Enter: the one selected window, else just close (Windows' IDOK) */
static gboolean on_wl_enter(GtkWidget *w, GVariant *args, gpointer user)
{
    WinListDlg *d = (WinListDlg *)user;
    (void)w;
    (void)args;
    if (wl_selected_count(d) == 1)
    {
        wl_activate_selected(d);
    }
    else
    {
        gtk_window_destroy(d->win);
    }
    return TRUE;
}

static void on_wl_find_changed(GtkEditable *e, gpointer user)
{
    WinListDlg *d = (WinListDlg *)user;
    GPtrArray *keep = wl_selected(d);
    EeUiWinList_SetFind(d->list, gtk_editable_get_text(e));
    wl_populate(d, keep);
    g_ptr_array_unref(keep);
}

static void on_wl_sorter_changed(GtkSorter *sorter, GtkSorterChange change, gpointer user)
{
    WinListDlg *d = (WinListDlg *)user;
    GtkColumnViewColumn *col;
    GPtrArray *keep;
    (void)change;
    if (d->rebuilding)
    {
        return;
    }
    col = gtk_column_view_sorter_get_primary_sort_column(GTK_COLUMN_VIEW_SORTER(sorter));
    if (col == NULL)
    {
        return;
    }
    keep = wl_selected(d);
    EeUiWinList_ClickHeading(d->list, GPOINTER_TO_INT(g_object_get_data(G_OBJECT(col), "column")));
    wl_populate(d, keep);
    g_ptr_array_unref(keep);
}

static void on_wl_selection_changed(GtkSelectionModel *m, guint pos, guint n, gpointer user)
{
    (void)m;
    (void)pos;
    (void)n;
    wl_update_buttons((WinListDlg *)user);
}

static void on_wl_row_activate(GtkColumnView *view, guint position, gpointer user)
{
    (void)view;
    (void)position;
    wl_activate_selected((WinListDlg *)user); /* (a double-click) */
}

static void on_wl_active(GObject *o, GParamSpec *p, gpointer user)
{
    (void)p;
    if (gtk_window_is_active(GTK_WINDOW(o)))
    {
        wl_refresh((WinListDlg *)user); /* (Windows' WM_ACTIVATE) */
    }
}

/* the right-click menu's actions (Windows' WinList_OnContextMenu) */
static void wl_action(GSimpleAction *action, GVariant *param, gpointer user)
{
    WinListDlg *d = (WinListDlg *)user;
    const char *name = g_action_get_name(G_ACTION(action));
    void *row_win = EeUiWinList_Handle(d->list, d->menu_row);
    (void)param;
    if (strcmp(name, "activate") == 0)
    {
        wl_activate_selected(d);
    }
    else if (strcmp(name, "close") == 0)
    {
        wl_close_selected(d);
    }
    else if (strcmp(name, "close-type") == 0 || strcmp(name, "close-others") == 0)
    {
        EeUiWinInfo *wins = g_new0(EeUiWinInfo, WIN_MAX);
        uint32_t *set = g_new0(uint32_t, WIN_MAX);
        uint32_t n = ee_gtk_win_collect(d->app, wins, WIN_MAX), k, i;
        GPtrArray *handles = g_ptr_array_new();
        k = strcmp(name, "close-type") == 0
                ? EeUiWin_KindSet(wins, n, EeUiWinList_Kind(d->list, d->menu_row), set)
                : EeUiWin_OthersSet(wins, n, row_win, set);
        for (i = 0; i < k; i++)
        {
            g_ptr_array_add(handles, wins[set[i]].handle);
        }
        wl_close(d, handles);
        g_ptr_array_unref(handles);
        g_free(set);
        g_free(wins);
    }
    else if (strcmp(name, "copy-path") == 0)
    {
        const char *path = EeUiWinList_Path(d->list, d->menu_row);
        if (path[0] != '\0')
        {
            gdk_clipboard_set_text(gtk_widget_get_clipboard(GTK_WIDGET(d->win)), path);
        }
    }
}

static gboolean wl_drop_menu(gpointer user)
{
    WinListDlg *d = (WinListDlg *)user;
    if (g_winlist == d && d->menu != NULL)
    {
        gtk_widget_unparent(d->menu);
        d->menu = NULL;
    }
    return G_SOURCE_REMOVE;
}

static void on_wl_menu_closed(GtkPopover *popover, gpointer user)
{
    (void)popover;
    g_idle_add(wl_drop_menu, user); /* (later: the menu's action runs after "closed") */
}

static void on_wl_right_click(GtkGestureClick *g, int n_press, double x, double y, gpointer user)
{
    WinListDlg *d = (WinListDlg *)user;
    GtkWidget *label = gtk_event_controller_get_widget(GTK_EVENT_CONTROLLER(g));
    GtkSelectionModel *model = gtk_column_view_get_model(d->view);
    guint row = GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(label), "row")), sel;
    GMenu *menu = g_menu_new(), *section;
    graphene_point_t at;
    char text[160];
    int kind;
    (void)n_press;
    if (row >= EeUiWinList_Rows(d->list))
    {
        return;
    }
    if (!gtk_selection_model_is_selected(model, row))
    {
        gtk_selection_model_select_item(model, row, TRUE);
    }
    d->menu_row = row;
    sel = wl_selected_count(d);
    kind = EeUiWinList_Kind(d->list, row);
    g_simple_action_set_enabled(
        G_SIMPLE_ACTION(g_action_map_lookup_action(G_ACTION_MAP(d->actions), "activate")),
        sel == 1);
    g_simple_action_set_enabled(
        G_SIMPLE_ACTION(g_action_map_lookup_action(G_ACTION_MAP(d->actions), "close")),
        sel >= 1);
    g_simple_action_set_enabled(
        G_SIMPLE_ACTION(g_action_map_lookup_action(G_ACTION_MAP(d->actions), "close-others")),
        EeUiWinList_Count(d->list) > 1);
    g_simple_action_set_enabled(
        G_SIMPLE_ACTION(g_action_map_lookup_action(G_ACTION_MAP(d->actions), "copy-path")),
        EeUiWinList_Path(d->list, row)[0] != '\0');
    section = g_menu_new();
    g_menu_append(section, EeUiWin_ActivateText(), "wl.activate");
    g_menu_append(section, EeUiWin_CloseText(), "wl.close");
    menu_section(menu, section);
    section = g_menu_new();
    EeUiWin_CloseTypeText(kind, text, sizeof(text));
    g_menu_append(section, text, "wl.close-type");
    g_menu_append(section, EeUiWin_CloseOthersText(), "wl.close-others");
    menu_section(menu, section);
    section = g_menu_new();
    g_menu_append(section, EeUiWin_CopyPathText(), "wl.copy-path");
    menu_section(menu, section);
    if (d->menu != NULL)
    {
        gtk_widget_unparent(d->menu);
    }
    d->menu = gtk_popover_menu_new_from_model(G_MENU_MODEL(menu));
    gtk_widget_set_parent(d->menu, GTK_WIDGET(d->view));
    gtk_popover_set_has_arrow(GTK_POPOVER(d->menu), FALSE);
    gtk_widget_set_halign(d->menu, GTK_ALIGN_START);
    g_signal_connect(d->menu, "closed", G_CALLBACK(on_wl_menu_closed), d);
    g_object_unref(menu);
    if (gtk_widget_compute_point(label,
                                 GTK_WIDGET(d->view),
                                 &GRAPHENE_POINT_INIT((float)x, (float)y),
                                 &at))
    {
        GdkRectangle r = {(int)at.x, (int)at.y, 1, 1};
        gtk_popover_set_pointing_to(GTK_POPOVER(d->menu), &r);
    }
    gtk_popover_popup(GTK_POPOVER(d->menu));
    gtk_gesture_set_state(GTK_GESTURE(g), GTK_EVENT_SEQUENCE_CLAIMED);
}

static void wl_cell_setup(GtkSignalListItemFactory *f, GtkListItem *item, gpointer user)
{
    GtkWidget *label = gtk_label_new(NULL);
    GtkGesture *click = gtk_gesture_click_new();
    gboolean right = GPOINTER_TO_INT(g_object_get_data(G_OBJECT(f), "right"));
    gtk_label_set_xalign(GTK_LABEL(label), right ? 1.0f : 0.0f);
    gtk_label_set_ellipsize(GTK_LABEL(label), PANGO_ELLIPSIZE_END);
    gtk_label_set_single_line_mode(GTK_LABEL(label), TRUE);
    gtk_gesture_single_set_button(GTK_GESTURE_SINGLE(click), GDK_BUTTON_SECONDARY);
    g_signal_connect(click, "pressed", G_CALLBACK(on_wl_right_click), user);
    gtk_widget_add_controller(label, GTK_EVENT_CONTROLLER(click));
    gtk_list_item_set_child(item, label);
}

static void wl_cell_bind(GtkSignalListItemFactory *f, GtkListItem *item, gpointer user)
{
    WinListDlg *d = (WinListDlg *)user;
    EeRow *row = EE_ROW(gtk_list_item_get_item(item));
    GtkWidget *label = gtk_list_item_get_child(item);
    int c = GPOINTER_TO_INT(g_object_get_data(G_OBJECT(f), "column"));
    char text[1600];
    EeUiWinList_Cell(d->list, row->index, c, text, sizeof(text));
    g_object_set_data(G_OBJECT(label), "row", GUINT_TO_POINTER(row->index));
    gtk_label_set_text(GTK_LABEL(label), text);
}

/* the dialog closed: its size and column widths kept for the next run (Windows'
 * WinList_SaveLayout; GTK cannot read where it is, so the place saved stays) */
static void on_wl_destroy(GtkWidget *w, gpointer user)
{
    WinListDlg *d = (WinListDlg *)user;
    GListModel *cols = gtk_column_view_get_columns(d->view);
    guint c;
    (void)w;
    if (d->timer != 0)
    {
        g_source_remove(d->timer);
    }
    if (d->menu != NULL)
    {
        gtk_widget_unparent(d->menu);
        d->menu = NULL;
    }
    d->layout.w = gtk_widget_get_width(GTK_WIDGET(d->win));
    d->layout.h = gtk_widget_get_height(GTK_WIDGET(d->win));
    for (c = 0; c < g_list_model_get_n_items(cols) && c < EE_UI_WINLIST_COLUMNS; c++)
    {
        GtkColumnViewColumn *col = g_list_model_get_item(cols, c);
        d->layout.cols[c] = gtk_column_view_column_get_fixed_width(col);
        g_object_unref(col);
    }
    if (d->layout.w > 0 && d->layout.h > 0)
    {
        EeUiWin_SaveLayout(&d->layout);
    }
    if (g_winlist == d)
    {
        g_winlist = NULL;
    }
    EeUiWinList_Free(d->list);
    g_clear_object(&d->rows);
    g_free(d);
}

GtkWindow *ee_gtk_show_window_list(GtkWindow *opener)
{
    static const GActionEntry actions[] = {
        {"activate", wl_action, NULL, NULL, NULL, {0}},
        {"close", wl_action, NULL, NULL, NULL, {0}},
        {"close-type", wl_action, NULL, NULL, NULL, {0}},
        {"close-others", wl_action, NULL, NULL, NULL, {0}},
        {"copy-path", wl_action, NULL, NULL, NULL, {0}},
    };
    WinListDlg *d;
    GtkWidget *box, *top, *label, *scroll, *buttons, *ok;
    GtkEventController *keys;
    int c, w, h, min_w, min_h, total = 0;
    if (g_winlist != NULL)
    {
        wl_refresh(g_winlist);
        gtk_window_present(g_winlist->win);
        return g_winlist->win;
    }
    d = g_new0(WinListDlg, 1);
    d->app = gtk_window_get_application(opener);
    d->opener = opener;
    d->list = EeUiWinList_New();
    EeUiWin_LoadLayout(&d->layout);
    EeUiWin_DialogSize(&w, &h, &min_w, &min_h);
    d->win = GTK_WINDOW(gtk_window_new());
    gtk_window_set_title(d->win, EeUiWin_DialogTitle());
    gtk_window_set_transient_for(d->win, opener);     /* (owned by its opener, as on Windows) */
    gtk_window_set_destroy_with_parent(d->win, TRUE); /* (so it closes with it) */
    gtk_widget_set_size_request(GTK_WIDGET(d->win), min_w, min_h);
    d->actions = g_simple_action_group_new();
    g_action_map_add_action_entries(G_ACTION_MAP(d->actions), actions, G_N_ELEMENTS(actions), d);
    gtk_widget_insert_action_group(GTK_WIDGET(d->win), "wl", G_ACTION_GROUP(d->actions));
    g_object_set_data_full(G_OBJECT(d->win), "wl-actions", d->actions, g_object_unref);

    /* Find on top, the list, the buttons along the bottom (Windows' WinList_Layout) */
    box = gtk_box_new(GTK_ORIENTATION_VERTICAL, 8);
    gtk_widget_set_margin_start(box, 10);
    gtk_widget_set_margin_end(box, 10);
    gtk_widget_set_margin_top(box, 10);
    gtk_widget_set_margin_bottom(box, 10);
    top = gtk_box_new(GTK_ORIENTATION_HORIZONTAL, 8);
    label = gtk_label_new(EeUiWin_FindText());
    d->find = GTK_ENTRY(gtk_entry_new());
    gtk_entry_set_max_length(d->find, 95); /* (Windows' 96-character box) */
    gtk_widget_set_hexpand(GTK_WIDGET(d->find), TRUE);
    g_signal_connect(d->find, "changed", G_CALLBACK(on_wl_find_changed), d);
    gtk_box_append(GTK_BOX(top), label);
    gtk_box_append(GTK_BOX(top), GTK_WIDGET(d->find));
    d->view = GTK_COLUMN_VIEW(gtk_column_view_new(NULL));
    gtk_column_view_set_show_column_separators(d->view, TRUE);
    gtk_column_view_set_show_row_separators(d->view, TRUE); /* (Windows' grid lines) */
    gtk_column_view_set_reorderable(d->view, FALSE);
    gtk_widget_add_css_class(GTK_WIDGET(d->view), "data-table");
    add_table_css(gtk_widget_get_display(GTK_WIDGET(d->win)));
    for (c = 0; c < EE_UI_WINLIST_COLUMNS; c++)
    {
        GtkListItemFactory *f = gtk_signal_list_item_factory_new();
        GtkColumnViewColumn *col;
        GtkSorter *sorter;
        g_object_set_data(G_OBJECT(f), "column", GINT_TO_POINTER(c));
        g_object_set_data(G_OBJECT(f), "right", GINT_TO_POINTER(EeUiWin_ColumnRight(c)));
        g_signal_connect(f, "setup", G_CALLBACK(wl_cell_setup), d);
        g_signal_connect(f, "bind", G_CALLBACK(wl_cell_bind), d);
        col = gtk_column_view_column_new(EeUiWin_ColumnTitle(c), f);
        g_object_set_data(G_OBJECT(col), "column", GINT_TO_POINTER(c));
        gtk_column_view_column_set_resizable(col, TRUE);
        if (d->layout.cols[c] > 0)
        {
            gtk_column_view_column_set_fixed_width(col, d->layout.cols[c]); /* (as saved) */
            total += d->layout.cols[c];
        }
        else
        {
            /* Windows' width, wider when the heading or the column's widest text needs it */
            int width = EeUiWin_ColumnWidth(c);
            int need = text_width(GTK_WIDGET(d->win), EeUiWin_ColumnTitle(c)) * 11 / 10 + 40;
            if (EeUiWin_ColumnFit(c) != NULL)
            {
                int fit = text_width(GTK_WIDGET(d->win), EeUiWin_ColumnFit(c)) * 11 / 10 + 24;
                need = fit > need ? fit : need;
            }
            gtk_column_view_column_set_fixed_width(col, need > width ? need : width);
            total += need > width ? need : width;
        }
        sorter = GTK_SORTER(gtk_custom_sorter_new(wl_no_compare, NULL, NULL));
        gtk_column_view_column_set_sorter(col, sorter);
        g_object_unref(sorter);
        gtk_column_view_append_column(d->view, col);
        g_object_unref(col);
    }
    g_signal_connect(gtk_column_view_get_sorter(d->view),
                     "changed",
                     G_CALLBACK(on_wl_sorter_changed),
                     d);
    g_signal_connect(d->view, "activate", G_CALLBACK(on_wl_row_activate), d);
    scroll = gtk_scrolled_window_new();
    gtk_scrolled_window_set_child(GTK_SCROLLED_WINDOW(scroll), GTK_WIDGET(d->view));
    gtk_scrolled_window_set_has_frame(GTK_SCROLLED_WINDOW(scroll), TRUE);
    gtk_widget_set_vexpand(scroll, TRUE);
    buttons = gtk_box_new(GTK_ORIENTATION_HORIZONTAL, 8);
    d->activate_btn = gtk_button_new_with_label(EeUiWin_ActivateText());
    d->close_btn = gtk_button_new_with_label(EeUiWin_CloseText());
    ok = gtk_button_new_with_label(EeUiWin_OkText());
    gtk_widget_set_size_request(d->activate_btn, 96, -1);
    gtk_widget_set_size_request(ok, 96, -1);
    gtk_widget_set_hexpand(d->close_btn, FALSE);
    gtk_widget_set_hexpand(ok, TRUE);
    gtk_widget_set_halign(ok, GTK_ALIGN_END);
    g_signal_connect(d->activate_btn, "clicked", G_CALLBACK(on_wl_activate_clicked), d);
    g_signal_connect(d->close_btn, "clicked", G_CALLBACK(on_wl_close_clicked), d);
    g_signal_connect(ok, "clicked", G_CALLBACK(on_wl_ok_clicked), d);
    gtk_box_append(GTK_BOX(buttons), d->activate_btn);
    gtk_box_append(GTK_BOX(buttons), d->close_btn);
    gtk_box_append(GTK_BOX(buttons), ok);
    gtk_box_append(GTK_BOX(box), top);
    gtk_box_append(GTK_BOX(box), scroll);
    gtk_box_append(GTK_BOX(box), buttons);
    gtk_window_set_child(d->win, box);
    /* (the saved size, else Windows', wider when the columns need it) */
    gtk_window_set_default_size(d->win,
                                d->layout.w > 0 ? d->layout.w : (total + 40 > w ? total + 40 : w),
                                d->layout.h > 0 ? d->layout.h : h);

    /* (Esc closes; Enter activates the one selected window, else closes, as Windows' IDOK) */
    keys = gtk_shortcut_controller_new();
    gtk_shortcut_controller_add_shortcut(GTK_SHORTCUT_CONTROLLER(keys),
                                         gtk_shortcut_new(gtk_keyval_trigger_new(GDK_KEY_Escape, 0),
                                                          gtk_named_action_new("window.close")));
    gtk_shortcut_controller_add_shortcut(
        GTK_SHORTCUT_CONTROLLER(keys),
        gtk_shortcut_new(gtk_keyval_trigger_new(GDK_KEY_Return, 0),
                         gtk_callback_action_new(on_wl_enter, d, NULL)));
    gtk_widget_add_controller(GTK_WIDGET(d->win), keys);
    g_signal_connect(d->win, "destroy", G_CALLBACK(on_wl_destroy), d);
    g_signal_connect(d->win, "notify::is-active", G_CALLBACK(on_wl_active), d);
    g_winlist = d;
    wl_refresh(d);
    d->timer = g_timeout_add(1000, wl_tick, d); /* (windows opened or closed elsewhere) */
    gtk_window_present(d->win);
    gtk_widget_grab_focus(GTK_WIDGET(d->view));
    return d->win;
}

GtkWindow *ee_gtk_window_list_window(void)
{
    return g_winlist != NULL ? g_winlist->win : NULL;
}

void ee_gtk_print_window_list(void)
{
    uint32_t r;
    int c;
    if (g_winlist == NULL)
    {
        return;
    }
    printf("window list: %u of %u rows\n",
           EeUiWinList_Rows(g_winlist->list),
           EeUiWinList_Count(g_winlist->list));
    for (r = 0; r < EeUiWinList_Rows(g_winlist->list); r++)
    {
        printf(" ");
        for (c = 0; c < EE_UI_WINLIST_COLUMNS; c++)
        {
            char text[1600];
            EeUiWinList_Cell(g_winlist->list, r, c, text, sizeof(text));
            printf(" %s |", text);
        }
        printf("\n");
    }
    fflush(stdout);
}

/* -------------------------------------------------------------------------- */
/* --print-window-menu                                                        */
/* -------------------------------------------------------------------------- */

static void print_items(WinMenu *m, GMenuModel *model, gboolean *first)
{
    int i, n = g_menu_model_get_n_items(model);
    for (i = 0; i < n; i++)
    {
        GMenuModel *sub = g_menu_model_get_item_link(model, i, G_MENU_LINK_SECTION);
        char *label = NULL, *action = NULL;
        GVariant *target;
        if (sub != NULL)
        {
            printf("%s-", *first ? "" : " | ");
            *first = FALSE;
            print_items(m, sub, first);
            g_object_unref(sub);
            continue;
        }
        g_menu_model_get_item_attribute(model, i, G_MENU_ATTRIBUTE_LABEL, "s", &label);
        g_menu_model_get_item_attribute(model, i, G_MENU_ATTRIBUTE_ACTION, "s", &action);
        target = g_menu_model_get_item_attribute_value(model,
                                                       i,
                                                       G_MENU_ATTRIBUTE_TARGET,
                                                       G_VARIANT_TYPE_UINT32);
        printf("%s%s", *first ? "" : " | ", label != NULL ? label : "");
        *first = FALSE;
        if (action != NULL && strncmp(action, "eewin.", 6) == 0)
        {
            GVariant *state =
                g_action_group_get_action_state(G_ACTION_GROUP(m->actions), action + 6);
            if (!g_action_group_has_action(G_ACTION_GROUP(m->actions), action + 6) ||
                !g_action_group_get_action_enabled(G_ACTION_GROUP(m->actions), action + 6))
            {
                printf(" (grayed)");
            }
            else if (state != NULL && target != NULL &&
                     g_variant_get_uint32(state) == g_variant_get_uint32(target))
            {
                printf(" (checked)");
            }
            if (state != NULL)
            {
                g_variant_unref(state);
            }
        }
        if (target != NULL)
        {
            g_variant_unref(target);
        }
        g_free(label);
        g_free(action);
    }
}

void ee_gtk_print_window_menu(GtkWindow *self)
{
    WinMenu *m = (WinMenu *)g_object_get_data(G_OBJECT(self), "ee-win-menu");
    gboolean first = TRUE;
    if (m == NULL)
    {
        /* (a report window has no menu: its section as a data window's menu would show it) */
        m = win_menu_new(self);
    }
    refill(m);
    printf("window menu (%s): ", gtk_window_get_title(self));
    print_items(m, G_MENU_MODEL(m->section), &first);
    printf("\n");
    fflush(stdout);
}
