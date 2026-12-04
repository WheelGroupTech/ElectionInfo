/**
 * @file ee_ui_help.c
 * @brief The Help menus' topics (ee_ui_help.h): Windows' menus and text (ee_ui_help_text.h),
 *        with the port's words.
 */
#include "ee_ui_help.h"
#include "ee_ui_help_text.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define DASH "\xE2\x80\x94" /* — */
#define DOTS "\xE2\x80\xA6" /* … */

typedef struct HelpTopic
{
    const char *menu;  /* the menu item (Windows' without its "&") */
    const char *title; /* Windows' dialog caption */
    const char *text;  /* Windows' text */
} HelpTopic;

#define HELP_MAX_TOPICS 7

/* each kind's Help menu, Windows' order (main.c: the help_menu of each window) */
static const HelpTopic k_topics[EE_UI_HELP_KINDS][HELP_MAX_TOPICS] = {
    /* the voter list window */
    {{"Loading Voter Lists", "Help " DASH " Loading Voter Lists", k_HelpLoading},
     {"Options", "Help " DASH " Options", k_HelpOptions},
     {"Filters", "Help " DASH " Filters", k_HelpFilters},
     {"Reports", "Help " DASH " Reports", k_HelpReports},
     {"Export", "Help " DASH " Export", k_HelpExport},
     {"Compare", "Help " DASH " Compare", k_HelpCompare},
     {"Managing Windows", "Managing Windows", k_HelpWindows}},
    /* the voter roster window */
    {{"Loading Voter Rosters", "Help " DASH " Loading Voter Rosters", k_HelpRosterLoading},
     {"Options", "Help " DASH " Options", k_RosterHelpOptions},
     {"Filters", "Help " DASH " Filters", k_RosterHelpFilters},
     {"Reports", "Help " DASH " Reports", k_RosterHelpReports},
     {"Compare", "Help " DASH " Compare", k_RosterHelpCompare},
     {"Export", "Help " DASH " Export", k_RosterHelpExport},
     {"Managing Windows", "Managing Windows", k_HelpWindows}},
    /* the Cast Vote Records window (its Compare is the results window's topic) */
    {{"Loading Cast Vote Records", "Help " DASH " Loading Cast Vote Records", k_CvrHelpLoading},
     {"Options", "Help " DASH " Options", k_CvrHelpOptions},
     {"Filters", "Help " DASH " Filters", k_CvrHelpFilters},
     {"Reports", "Help " DASH " Reports", k_CvrHelpReports},
     {"Compare", "Help " DASH " Compare", k_ResHelpCompare},
     {"Export", "Help " DASH " Export", k_CvrHelpExport},
     {"Managing Windows", "Managing Windows", k_HelpWindows}},
    /* the Election Results window */
    {{"Loading Election Results", "Help " DASH " Loading Election Results", k_ResHelpLoading},
     {"Views and Options", "Help " DASH " Views and Options", k_ResHelpOptions},
     {"Filters", "Help " DASH " Filters", k_ResHelpFilters},
     {"Reports", "Help " DASH " Reports", k_ResHelpReports},
     {"Compare", "Help " DASH " Compare", k_ResHelpCompare},
     {"Export", "Help " DASH " Export", k_ResHelpExport},
     {"Managing Windows", "Managing Windows", k_HelpWindows}},
    /* the Audit Log window */
    {{"Loading Audit Logs", "Help " DASH " Loading Audit Logs", k_AudHelpLoading},
     {"Views and Options", "Help " DASH " Views and Options", k_AudHelpOptions},
     {"Filters", "Help " DASH " Filters", k_AudHelpFilters},
     {"Reports", "Help " DASH " Reports", k_AudHelpReports},
     {"Compare", "Help " DASH " Compare", k_AudHelpCompare},
     {"Export", "Help " DASH " Export", k_AudHelpExport},
     {"Managing Windows", "Managing Windows", k_HelpWindows}},
};

/* The port's words for Windows', in order (NULL: Windows' words stay on that platform). */
typedef struct HelpWords
{
    const char *windows;
    const char *linux_words;
    const char *mac_words;
} HelpWords;

static const HelpWords k_words[] = {
    /* the File menu's items open files */
    {"Load Voter List", "Open Voter List", "Open Voter List"},
    {"Load Voter Roster", "Open Voter Roster", "Open Voter Roster"},
    {"Load Cast Vote Records", "Open Cast Vote Records", "Open Cast Vote Records"},
    {"Load Election Results", "Open Election Results", "Open Election Results"},
    {"Load Audit Logs", "Open Audit Logs", "Open Audit Logs"},
    /* the OCR of scanned PDFs */
    {"read with the OCR built into Windows, which needs an OCR language such as English installed "
     "(Settings \xE2\x86\x92 Time & language \xE2\x86\x92 Language & region)",
     "read with Tesseract OCR, which needs its English language data installed (Ubuntu: the "
     "tesseract-ocr-eng package)",
     "read with the OCR built into macOS (Apple Vision)"},
    {"read with the OCR built into Windows (an OCR language such as English must be installed)",
     "read with Tesseract OCR (its English language data must be installed)",
     "read with the OCR built into macOS (Apple Vision)"},
    {"the OCR built into Windows", "Tesseract OCR", "the OCR built into macOS (Apple Vision)"},
    /* the Mac's Settings... and Command key */
    {"Edit \xE2\x86\x92 Options" DOTS, NULL, "Election Explorer \xE2\x86\x92 Settings" DOTS},
    {"Edit \xE2\x86\x92 Options", NULL, "Election Explorer \xE2\x86\x92 Settings" DOTS},
    {"Ctrl+", NULL, "Cmd-"},
    /* Managing Windows: no Alt mnemonics, and GTK cannot place windows */
    {" (or press Alt+W then the digit)", "", ""},
    {"Cascade, Tile Horizontally and Tile Vertically arrange the open windows over the monitor "
     "holding this window; a window you minimized stays minimized. Minimize All puts them all "
     "away.",
     "Minimize All puts the open windows away. (GTK cannot place windows, so Linux has no "
     "Cascade or Tile.)",
     NULL},
};

#define NWORDS (sizeof(k_words) / sizeof(k_words[0]))

/* @p text with the port's words for @p mac (malloc'd, or NULL); @p uses (or NULL) counts each
 * replacement */
static char *port_words(const char *text, int mac, unsigned *uses)
{
    char *s = NULL;
    size_t i, len = strlen(text);
    if ((s = (char *)malloc(len + 1)) == NULL)
    {
        return NULL;
    }
    memcpy(s, text, len + 1);
    for (i = 0; i < NWORDS; i++)
    {
        const char *to = mac ? k_words[i].mac_words : k_words[i].linux_words;
        size_t from_n = strlen(k_words[i].windows), to_n, n = 0;
        const char *p;
        char *out, *o;
        if (to == NULL)
        {
            continue;
        }
        to_n = strlen(to);
        for (p = strstr(s, k_words[i].windows); p != NULL;
             p = strstr(p + from_n, k_words[i].windows))
        {
            n++;
        }
        if (n == 0)
        {
            continue;
        }
        if (uses != NULL)
        {
            uses[i] += (unsigned)n;
        }
        len = strlen(s);
        if ((out = (char *)malloc(len - n * from_n + n * to_n + 1)) == NULL)
        {
            free(s);
            return NULL;
        }
        o = out;
        for (p = s;;)
        {
            const char *q = strstr(p, k_words[i].windows);
            if (q == NULL)
            {
                strcpy(o, p);
                break;
            }
            memcpy(o, p, (size_t)(q - p));
            o += q - p;
            memcpy(o, to, to_n);
            o += to_n;
            p = q + from_n;
        }
        free(s);
        s = out;
    }
    return s;
}

static const HelpTopic *topic_of(int kind, uint32_t topic)
{
    if (kind < 0 || kind >= EE_UI_HELP_KINDS || topic >= HELP_MAX_TOPICS)
    {
        return NULL;
    }
    return &k_topics[kind][topic];
}

uint32_t EeUiHelp_Topics(int kind)
{
    return kind >= 0 && kind < EE_UI_HELP_KINDS ? HELP_MAX_TOPICS : 0;
}

const char *EeUiHelp_MenuText(int kind, uint32_t topic)
{
    const HelpTopic *t = topic_of(kind, topic);
    return t != NULL ? t->menu : "";
}

const char *EeUiHelp_Title(int kind, uint32_t topic)
{
    const HelpTopic *t = topic_of(kind, topic);
    return t != NULL ? t->title : "";
}

const char *EeUiHelp_Text(int kind, uint32_t topic)
{
    /* (made once each, on the UI thread, and kept) */
    static char *made[EE_UI_HELP_KINDS][HELP_MAX_TOPICS];
    const HelpTopic *t = topic_of(kind, topic);
    if (t == NULL)
    {
        return "";
    }
    if (made[kind][topic] == NULL)
    {
#ifdef __APPLE__
        made[kind][topic] = port_words(t->text, 1, NULL);
#else
        made[kind][topic] = port_words(t->text, 0, NULL);
#endif
    }
    return made[kind][topic] != NULL ? made[kind][topic] : t->text;
}

/* -------------------------------------------------------------------------- */
/* Checking (--selftest-help)                                                 */
/* -------------------------------------------------------------------------- */

/* @p s's characters (UTF-8) */
static unsigned utf8_chars(const char *s)
{
    unsigned n = 0;
    for (; *s != '\0'; s++)
    {
        n += ((unsigned char)*s & 0xC0) != 0x80;
    }
    return n;
}

/* @p text's paragraphs, "  | " before each line ("  |" for a blank one) */
static void st_lines(const char *prefix, const char *text)
{
    const char *p = text;
    while (*p != '\0')
    {
        size_t len = strcspn(p, "\n");
        printf("%s%s%.*s\n", prefix, len > 0 ? " " : "", (int)len, p);
        p += len + (p[len] == '\n');
    }
}

int EeUiHelp_SelfTest(void)
{
    static const char *const k_kinds[EE_UI_HELP_KINDS] = {"voter list",
                                                          "voter roster",
                                                          "Cast Vote Records",
                                                          "Election Results",
                                                          "Audit Log"};
    unsigned uses_linux[NWORDS], uses_mac[NWORDS];
    uint32_t t;
    size_t i;
    int k, unused = 0;
    memset(uses_linux, 0, sizeof(uses_linux));
    memset(uses_mac, 0, sizeof(uses_mac));
    for (k = 0; k < EE_UI_HELP_KINDS; k++)
    {
        printf("help menu (%s):", k_kinds[k]);
        for (t = 0; t < EeUiHelp_Topics(k); t++)
        {
            printf(" %s |", EeUiHelp_MenuText(k, t));
        }
        printf(" About Election Explorer\n");
    }
    for (k = 0; k < EE_UI_HELP_KINDS; k++)
    {
        for (t = 0; t < EeUiHelp_Topics(k); t++)
        {
            char *lin = port_words(k_topics[k][t].text, 0, uses_linux);
            char *mac = port_words(k_topics[k][t].text, 1, uses_mac);
            printf("== %s: %s (%u characters)\n",
                   k_kinds[k],
                   EeUiHelp_Title(k, t),
                   utf8_chars(lin != NULL ? lin : ""));
            st_lines("  |", lin != NULL ? lin : "(out of memory)");
            if (lin != NULL && mac != NULL && strcmp(lin, mac) != 0)
            {
                /* the Mac's paragraphs that differ */
                const char *a = lin, *b = mac;
                while (*a != '\0' && *b != '\0')
                {
                    size_t la = strcspn(a, "\n"), lb = strcspn(b, "\n");
                    if (la != lb || memcmp(a, b, la) != 0)
                    {
                        printf("  mac | %.*s\n", (int)lb, b);
                    }
                    a += la + (a[la] == '\n');
                    b += lb + (b[lb] == '\n');
                }
            }
            free(lin);
            free(mac);
        }
    }
    /* (the same text appears in two menus: CVR and results Compare) */
    for (i = 0; i < NWORDS; i++)
    {
        printf("words \"%s\": Linux %u, Mac %u\n", k_words[i].windows, uses_linux[i], uses_mac[i]);
        if ((k_words[i].linux_words != NULL && uses_linux[i] == 0) ||
            (k_words[i].mac_words != NULL && uses_mac[i] == 0))
        {
            unused++;
        }
    }
    printf("words no longer found: %d\n", unused);
    return unused > 0 ? 1 : 0;
}
