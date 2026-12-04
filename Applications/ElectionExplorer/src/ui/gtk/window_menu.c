/**
 * @file window_menu.c
 * @brief The GTK windows' Window menu, as Windows' (main.c, "Window list"): a "Window" section of
 *        each window's menu, filled each time the menu opens with every listed window, most
 *        recently used first (GTK keeps the application's windows in that order), then Minimize
 *        All, Close All <Type> Windows and Close All But This. GTK cannot place windows, so
 *        Windows' Cascade and tiles are left out (the user's decision). Each listed window
 *        registers what it holds (ee_gtk_win_register); the texts, state and close sets come
 *        from ee_ui_windows.h.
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
    /* Windows... (its dialog comes with step 2: grayed until then) */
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
    set_enabled(m, "list", FALSE);
    set_enabled(m, "minimize-all", st.arrange_on);
    set_enabled(m, "close-type", st.close_type_on);
    set_enabled(m, "close-others", st.others_on);
    g_free(wins);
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
        {"list", NULL, NULL, NULL, NULL, {0}},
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
