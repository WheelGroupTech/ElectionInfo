/**
 * @file ee_ui_help.h
 * @brief The Help menus of the macOS and Linux windows, as Windows' (main.c: each window's Help
 *        menu, App_ShowHelpTopicOn): each kind of window's topics, their titles and their text.
 *        The text is Windows' (ee_ui_help_text.h, made from main.c by test/help_sync.py), with
 *        the port's words where they differ: its File menu opens files ("Open Voter List" for
 *        Windows' "Load Voter List"), its OCR (Apple Vision, Tesseract) and, on the Mac, Cmd for
 *        Ctrl and Settings... for Edit > Options....
 */
#ifndef EE_UI_HELP_H
#define EE_UI_HELP_H

#include <stdint.h>

#ifdef __cplusplus
extern "C"
{
#endif

    /** The kinds of window, each with its own Help menu. */
    enum
    {
        EE_UI_HELP_VOTERS = 0, /* a voter list window */
        EE_UI_HELP_ROSTER,     /* a voter roster window */
        EE_UI_HELP_CVR,        /* a Cast Vote Records window */
        EE_UI_HELP_RESULTS,    /* an Election Results window */
        EE_UI_HELP_AUDIT,      /* an Audit Log window */
        EE_UI_HELP_KINDS
    };

    /** The topics of @p kind's Help menu, in Windows' order (Loading, Options, Filters, Reports,
     * then Export and Compare in that window's order). Windows' Managing Windows comes with the
     * port's Window menu. 0 for an unknown kind. */
    uint32_t EeUiHelp_Topics(int kind);

    /** A topic's menu item ("Loading Voter Lists", "Views and Options", ...), or "". */
    const char *EeUiHelp_MenuText(int kind, uint32_t topic);

    /** A topic's window title, Windows' "Help — Loading Voter Lists", or "". */
    const char *EeUiHelp_Title(int kind, uint32_t topic);

    /** A topic's text for this platform: paragraphs with "\n\n" between them, or "". */
    const char *EeUiHelp_Text(int kind, uint32_t topic);

    /**
     * `--selftest-help`: print each kind of window's Help menu, each topic's title and text as
     * Linux shows it, the paragraphs the Mac words differently, and how often each of the port's
     * words replaces Windows'. Returns the process exit code: 1 when a replacement no longer
     * finds Windows' words (main.c's text changed).
     */
    int EeUiHelp_SelfTest(void);

#ifdef __cplusplus
}
#endif

#endif /* EE_UI_HELP_H */
