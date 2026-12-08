/**
 * @file help_window.c
 * @brief The GTK windows' Help menus, as Windows' (main.c: each window's help_menu and
 *        App_ShowHelpTopicOn): the topics of a kind of window for its menu, and a topic's window,
 *        Windows' "Help — <topic>" dialog (the text, read only, and OK; modal over the window
 *        whose menu opened it). The topics and their text come from ee_ui_help.h.
 *        Also About Election Explorer, Windows' About box (main.c AboutDlgProc).
 */
#include "app_gtk.h"
#include "ee_ui_about.h"
#include "ee_ui_help.h"

#include <stdio.h>

GMenu *ee_gtk_help_menu(int kind)
{
    GMenu *menu = g_menu_new();
    uint32_t t;
    for (t = 0; t < EeUiHelp_Topics(kind); t++)
    {
        GMenuItem *item = g_menu_item_new(EeUiHelp_MenuText(kind, t), NULL);
        g_menu_item_set_action_and_target_value(item, "win.help", g_variant_new_uint32(t));
        g_menu_append_item(menu, item);
        g_object_unref(item);
    }
    return menu;
}

static void on_help_ok(GtkButton *button, gpointer user)
{
    (void)button;
    gtk_window_destroy(GTK_WINDOW(user));
}

GtkWindow *ee_gtk_show_help(GtkWindow *parent, int kind, guint topic)
{
    GtkWindow *win = GTK_WINDOW(gtk_window_new());
    GtkWidget *box = gtk_box_new(GTK_ORIENTATION_VERTICAL, 10);
    GtkWidget *scroll = gtk_scrolled_window_new(), *text = gtk_text_view_new();
    GtkWidget *buttons = gtk_box_new(GTK_ORIENTATION_HORIZONTAL, 0);
    GtkWidget *ok = gtk_button_new_with_label("OK");
    GtkEventController *keys = gtk_shortcut_controller_new();
    gtk_window_set_title(win, EeUiHelp_Title(kind, topic));
    if (parent != NULL)
    {
        gtk_window_set_transient_for(win, parent);
        gtk_window_set_destroy_with_parent(win, TRUE);
    }
    gtk_window_set_modal(win, TRUE);
    gtk_window_set_default_size(win, 470, 360); /* (Windows' size) */
    gtk_text_buffer_set_text(gtk_text_view_get_buffer(GTK_TEXT_VIEW(text)),
                             EeUiHelp_Text(kind, topic),
                             -1);
    gtk_text_view_set_editable(GTK_TEXT_VIEW(text), FALSE); /* (read only, as Windows' box) */
    gtk_text_view_set_cursor_visible(GTK_TEXT_VIEW(text), FALSE);
    gtk_text_view_set_wrap_mode(GTK_TEXT_VIEW(text), GTK_WRAP_WORD_CHAR);
    gtk_text_view_set_left_margin(GTK_TEXT_VIEW(text), 6);
    gtk_text_view_set_right_margin(GTK_TEXT_VIEW(text), 6);
    gtk_text_view_set_top_margin(GTK_TEXT_VIEW(text), 4);
    gtk_text_view_set_bottom_margin(GTK_TEXT_VIEW(text), 4);
    gtk_scrolled_window_set_child(GTK_SCROLLED_WINDOW(scroll), text);
    gtk_scrolled_window_set_policy(GTK_SCROLLED_WINDOW(scroll),
                                   GTK_POLICY_NEVER,
                                   GTK_POLICY_AUTOMATIC);
    gtk_scrolled_window_set_has_frame(GTK_SCROLLED_WINDOW(scroll), TRUE);
    gtk_widget_set_vexpand(scroll, TRUE);
    gtk_widget_set_size_request(ok, 90, -1);
    gtk_widget_set_halign(buttons, GTK_ALIGN_END);
    gtk_box_append(GTK_BOX(buttons), ok);
    gtk_box_append(GTK_BOX(box), scroll);
    gtk_box_append(GTK_BOX(box), buttons);
    gtk_widget_set_margin_start(box, 12);
    gtk_widget_set_margin_end(box, 12);
    gtk_widget_set_margin_top(box, 12);
    gtk_widget_set_margin_bottom(box, 12);
    gtk_window_set_child(win, box);
    g_signal_connect(ok, "clicked", G_CALLBACK(on_help_ok), win);
    /* (Enter is OK, Esc closes, as Windows' dialog) */
    gtk_window_set_default_widget(win, ok);
    gtk_shortcut_controller_add_shortcut(GTK_SHORTCUT_CONTROLLER(keys),
                                         gtk_shortcut_new(gtk_keyval_trigger_new(GDK_KEY_Escape, 0),
                                                          gtk_named_action_new("window.close")));
    gtk_widget_add_controller(GTK_WIDGET(win), keys);
    gtk_window_present(win);
    gtk_widget_grab_focus(ok); /* (the text starts at its top) */
    return win;
}

typedef struct HelpSnap
{
    GtkApplication *app;
    GtkWindow *win;
    char *png;
    int tries;
} HelpSnap;

static gboolean help_snapshot_png(gpointer user)
{
    HelpSnap *s = (HelpSnap *)user;
    int wrote = s->win != NULL ? ee_gtk_window_png(s->win, s->png) : -1;
    if (wrote == 0 && ++s->tries < 15)
    {
        return G_SOURCE_CONTINUE;
    }
    if (wrote == 0)
    {
        fprintf(stderr, "nothing to write: the window has not drawn\n");
    }
    if (s->win != NULL)
    {
        g_object_remove_weak_pointer(G_OBJECT(s->win), (gpointer *)&s->win);
    }
    g_application_quit(G_APPLICATION(s->app));
    g_free(s->png);
    g_free(s);
    return G_SOURCE_REMOVE;
}

void ee_gtk_help_snapshot(GtkApplication *app,
                          GtkWindow *parent,
                          int kind,
                          guint topic,
                          const char *png)
{
    HelpSnap *s = g_new0(HelpSnap, 1);
    s->app = app;
    s->png = g_strdup(png);
    s->win = ee_gtk_show_help(parent, kind, topic);
    g_object_add_weak_pointer(G_OBJECT(s->win), (gpointer *)&s->win);
    fprintf(stderr,
            "help: %s | %u characters\n",
            EeUiHelp_Title(kind, topic),
            (unsigned)g_utf8_strlen(EeUiHelp_Text(kind, topic), -1));
    g_timeout_add(500, help_snapshot_png, s);
}

/* a centered line of the About window; @p markup is Pango markup */
static GtkWidget *about_line(GtkWidget *box, const char *markup, int top)
{
    GtkWidget *label = gtk_label_new(NULL);
    gtk_label_set_markup(GTK_LABEL(label), markup);
    gtk_label_set_wrap(GTK_LABEL(label), TRUE);
    gtk_label_set_max_width_chars(GTK_LABEL(label), 46);
    gtk_label_set_justify(GTK_LABEL(label), GTK_JUSTIFY_CENTER);
    gtk_widget_set_margin_top(label, top);
    gtk_box_append(GTK_BOX(box), label);
    return label;
}

/* a link of the About window: the address, opened in the browser (through the portal in the
 * Flatpak) */
static void about_link(GtkWidget *box, const char *url)
{
    GtkWidget *link = gtk_link_button_new(url);
    gtk_widget_set_halign(link, GTK_ALIGN_CENTER);
    gtk_box_append(GTK_BOX(box), link);
}

GtkWindow *ee_gtk_show_about(GtkWindow *parent)
{
    GtkWindow *win = GTK_WINDOW(gtk_window_new());
    GtkWidget *box = gtk_box_new(GTK_ORIENTATION_VERTICAL, 2);
    GtkWidget *icon = gtk_image_new_from_icon_name(EE_APP_ID); /* (built in: ee_resources.c) */
    GtkWidget *buttons = gtk_box_new(GTK_ORIENTATION_HORIZONTAL, 0);
    GtkWidget *ok = gtk_button_new_with_label("OK");
    GtkWidget *copyright;
    GtkEventController *keys = gtk_shortcut_controller_new();
    gtk_window_set_title(win, "About Election Explorer");
    if (parent != NULL)
    {
        gtk_window_set_transient_for(win, parent);
        gtk_window_set_destroy_with_parent(win, TRUE);
    }
    gtk_window_set_modal(win, TRUE);
    gtk_window_set_resizable(win, FALSE);
    gtk_image_set_pixel_size(GTK_IMAGE(icon), 96);
    gtk_box_append(GTK_BOX(box), icon);
    /* Windows' lines: the name and version, what the app is, its source and privacy policy */
    about_line(box, "<span size='x-large' weight='bold'>Election Explorer</span>", 8);
    about_line(box, "Version " EE_VERSION_STRING, 0);
    about_line(box, EE_ABOUT_DESCRIPTION, 12);
    about_line(box, EE_ABOUT_OPEN_SOURCE, 12);
    about_link(box, EE_ABOUT_REPO_URL);
    about_line(box, EE_ABOUT_PRIVACY, 6);
    about_link(box, EE_ABOUT_PRIVACY_URL);
    copyright = about_line(box, EE_COPYRIGHT_STRING, 12);
    gtk_widget_add_css_class(copyright, "dim-label");
    gtk_widget_set_size_request(ok, 90, -1);
    gtk_widget_set_halign(buttons, GTK_ALIGN_END);
    gtk_widget_set_margin_top(buttons, 16);
    gtk_box_append(GTK_BOX(buttons), ok);
    gtk_box_append(GTK_BOX(box), buttons);
    gtk_widget_set_margin_start(box, 24);
    gtk_widget_set_margin_end(box, 24);
    gtk_widget_set_margin_top(box, 20);
    gtk_widget_set_margin_bottom(box, 12);
    gtk_window_set_child(win, box);
    g_signal_connect(ok, "clicked", G_CALLBACK(on_help_ok), win);
    /* (Enter is OK, Esc closes, as Windows' dialog) */
    gtk_window_set_default_widget(win, ok);
    gtk_shortcut_controller_add_shortcut(GTK_SHORTCUT_CONTROLLER(keys),
                                         gtk_shortcut_new(gtk_keyval_trigger_new(GDK_KEY_Escape, 0),
                                                          gtk_named_action_new("window.close")));
    gtk_widget_add_controller(GTK_WIDGET(win), keys);
    gtk_window_present(win);
    gtk_widget_grab_focus(ok);
    return win;
}

void ee_gtk_about_snapshot(GtkApplication *app, GtkWindow *parent, const char *png)
{
    HelpSnap *s = g_new0(HelpSnap, 1);
    GtkIconTheme *theme =
        gtk_icon_theme_get_for_display(gtk_widget_get_display(GTK_WIDGET(parent)));
    s->app = app;
    s->png = g_strdup(png);
    s->win = ee_gtk_show_about(parent);
    g_object_add_weak_pointer(G_OBJECT(s->win), (gpointer *)&s->win);
    fprintf(stderr,
            "about: Election Explorer %s | icon %s\n",
            EE_VERSION_STRING,
            gtk_icon_theme_has_icon(theme, EE_APP_ID) ? "found" : "missing");
    g_timeout_add(500, help_snapshot_png, s);
}
