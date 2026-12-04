/**
 * @file ee_ui_windows.c
 * @brief The Window menu's texts, state, close sets and arrangements (ee_ui_windows.h), as
 *        Windows' (main.c, "Window list").
 */
#include "ee_ui_windows.h"

#include <ctype.h>
#include <math.h>
#include <stdio.h>
#include <string.h>

#define DASH "\xE2\x80\x94" /* — */
#define DOTS "\xE2\x80\xA6" /* … */

const char *EeUiWin_KindName(int kind)
{
    static const char *const k_names[EE_UI_WIN_KINDS] = {"Voter List",
                                                         "Voter Roster",
                                                         "Cast Vote Record",
                                                         "Election Results",
                                                         "Audit Logs",
                                                         "Report",
                                                         "Comparison"};
    return kind >= 0 && kind < EE_UI_WIN_KINDS ? k_names[kind] : "";
}

int EeUiWin_IsDataKind(int kind)
{
    return kind >= EE_UI_WIN_VOTER_LIST && kind <= EE_UI_WIN_AUDIT;
}

/* @p n bytes of @p a and @p b equal, ignoring ASCII case (Windows' _wcsnicmp) */
static int same_ci(const char *a, const char *b, size_t n)
{
    size_t i;
    for (i = 0; i < n; i++)
    {
        if (tolower((unsigned char)a[i]) != tolower((unsigned char)b[i]))
        {
            return 0;
        }
    }
    return 1;
}

/* the file's name: after the last slash (or backslash) */
static const char *base_name(const char *path)
{
    const char *p, *b = path;
    for (p = path; *p != '\0'; p++)
    {
        if (*p == '/' || *p == '\\')
        {
            b = p + 1;
        }
    }
    return b;
}

void EeUiWin_Set(EeUiWinInfo *w,
                 void *handle,
                 int kind,
                 const char *title,
                 const char *path,
                 int64_t records)
{
    const char *at = NULL, *p;
    size_t plen;
    if (w == NULL)
    {
        return;
    }
    memset(w, 0, sizeof(*w));
    w->handle = handle;
    w->kind = kind;
    w->records = records;
    snprintf(w->path, sizeof(w->path), "%s", path != NULL ? path : "");
    title = title != NULL ? title : "";
    plen = strlen(w->path);
    for (p = title; plen > 0 && strlen(p) >= plen; p++)
    {
        if (same_ci(p, w->path, plen))
        {
            at = p;
            break;
        }
    }
    if (at == NULL)
    {
        snprintf(w->title, sizeof(w->title), "%s", title); /* (it does not name the file) */
        return;
    }
    snprintf(w->title,
             sizeof(w->title),
             "%.*s%s%s",
             (int)(at - title),
             title,
             base_name(w->path),
             at + plen);
}

const char *EeUiWin_ListText(void)
{
    return "Windows" DOTS;
}

void EeUiWin_ItemText(uint32_t number, const char *title, int underline, char *out, size_t cap)
{
    size_t k;
    const char *p;
    if (out == NULL || cap == 0)
    {
        return;
    }
    if (!underline)
    {
        snprintf(out, cap, "%u: %s", number, title != NULL ? title : "");
        return;
    }
    /* (Windows' "&1:" ... "&9:" and "1&0:", as GTK writes a mnemonic) */
    if (number < 10)
    {
        snprintf(out, cap, "_%u: ", number);
    }
    else
    {
        snprintf(out, cap, "1_0: ");
    }
    k = strlen(out);
    for (p = title != NULL ? title : ""; *p != '\0' && k + 3 < cap; p++)
    {
        out[k++] = *p;
        if (*p == '_')
        {
            out[k++] = '_'; /* (drawn as one, not as a mnemonic) */
        }
    }
    out[k] = '\0';
}

const char *EeUiWin_NoneText(void)
{
    return "(no other windows)";
}

void EeUiWin_MoreText(uint32_t more, char *out, size_t cap)
{
    if (out != NULL && cap > 0)
    {
        snprintf(out, cap, "(%u more " DASH " choose Windows" DOTS ")", more);
    }
}

const char *EeUiWin_CascadeText(void)
{
    return "Cascade";
}

const char *EeUiWin_TileHText(void)
{
    return "Tile Horizontally";
}

const char *EeUiWin_TileVText(void)
{
    return "Tile Vertically";
}

const char *EeUiWin_MinimizeAllText(void)
{
    return "Minimize All";
}

const char *EeUiWin_CloseOthersText(void)
{
    return "Close All But This";
}

void EeUiWin_CloseTypeText(int kind, char *out, size_t cap)
{
    if (out != NULL && cap > 0)
    {
        snprintf(out,
                 cap,
                 "Close All %s Windows",
                 kind >= 0 ? EeUiWin_KindName(kind) : "of This Type");
    }
}

void EeUiWin_Menu(const EeUiWinInfo *wins, uint32_t n, const void *self, EeUiWinMenu *out)
{
    uint32_t i, same = 0;
    if (out == NULL)
    {
        return;
    }
    memset(out, 0, sizeof(*out));
    out->self_kind = -1;
    out->self_item = -1;
    for (i = 0; wins != NULL && i < n; i++)
    {
        if (wins[i].handle == self)
        {
            out->self_kind = wins[i].kind;
            if (i < EE_UI_WIN_MENU_MAX)
            {
                out->self_item = (int)i;
            }
        }
    }
    for (i = 0; wins != NULL && i < n; i++)
    {
        same += out->self_kind >= 0 && wins[i].kind == out->self_kind;
    }
    out->numbered = n < EE_UI_WIN_MENU_MAX ? n : EE_UI_WIN_MENU_MAX;
    out->more = n > EE_UI_WIN_MENU_MAX ? n - EE_UI_WIN_MENU_MAX : 0;
    out->close_type_on = out->self_kind >= 0 && same > 0;
    out->others_on = n > 1;
    out->arrange_on = n > 0;
}

uint32_t EeUiWin_KindSet(const EeUiWinInfo *wins, uint32_t n, int kind, uint32_t *out)
{
    uint32_t i, k = 0;
    for (i = 0; wins != NULL && out != NULL && i < n; i++)
    {
        if (wins[i].kind == kind)
        {
            out[k++] = i;
        }
    }
    return k;
}

uint32_t EeUiWin_OthersSet(const EeUiWinInfo *wins, uint32_t n, const void *keep, uint32_t *out)
{
    uint32_t i, k = 0;
    for (i = 0; wins != NULL && out != NULL && i < n; i++)
    {
        if (wins[i].handle != keep)
        {
            out[k++] = i;
        }
    }
    return k;
}

void EeUiWin_CloseQuestion(uint32_t n, char *out, size_t cap, const char **detail)
{
    if (out != NULL && cap > 0)
    {
        snprintf(out, cap, "Close %u Election Explorer windows?", n);
    }
    if (detail != NULL)
    {
        *detail = "Their loaded files are not changed; reopening a window loads its file again.";
    }
}

void EeUiWin_Arrange(int how, uint32_t n, double w, double h, double step, EeUiWinRect *out)
{
    uint32_t i;
    if (out == NULL || n == 0)
    {
        return;
    }
    if (how == EE_UI_WIN_CASCADE)
    {
        /* each three quarters of the area, the least recently used at the top left and the
         * frontmost last (on top); back to the corner when a step would leave the area */
        double cw = w * 0.75, ch = h * 0.75;
        uint32_t per = step > 0 ? (uint32_t)((h - ch) / step) + 1 : n;
        for (i = 0; i < n; i++)
        {
            uint32_t k = (n - 1 - i) % (per > 0 ? per : 1);
            out[i].x = k * step;
            out[i].y = k * step;
            out[i].w = cw;
            out[i].h = ch;
        }
        return;
    }
    {
        /* lines (columns for Tile Vertically, rows for Tile Horizontally): up to three
         * windows in one line each, then about the square root of n lines; the first lines
         * hold fewer when n does not divide evenly */
        uint32_t lines = n <= 3 ? n : (uint32_t)ceil(sqrt((double)n));
        uint32_t idx = 0, l;
        int vertical = how == EE_UI_WIN_TILE_V;
        double line_len = (vertical ? w : h) / lines;
        for (l = 0; l < lines; l++)
        {
            uint32_t left = n - idx, in_line = left / (lines - l);
            uint32_t j;
            double cross = (vertical ? h : w) / (in_line > 0 ? in_line : 1);
            for (j = 0; j < in_line; j++, idx++)
            {
                if (vertical)
                {
                    out[idx].x = l * line_len;
                    out[idx].y = j * cross;
                    out[idx].w = line_len;
                    out[idx].h = cross;
                }
                else
                {
                    out[idx].x = j * cross;
                    out[idx].y = l * line_len;
                    out[idx].w = cross;
                    out[idx].h = line_len;
                }
            }
        }
    }
}

/* -------------------------------------------------------------------------- */
/* Checking (--selftest-windows)                                              */
/* -------------------------------------------------------------------------- */

static void st_arrange(const char *what, int how, uint32_t n)
{
    EeUiWinRect r[16];
    uint32_t i;
    EeUiWin_Arrange(how, n, 1200, 800, 28, r);
    printf("%s %u:", what, n);
    for (i = 0; i < n; i++)
    {
        printf(" (%.0f,%.0f %.0fx%.0f)", r[i].x, r[i].y, r[i].w, r[i].h);
    }
    printf("\n");
}

int EeUiWin_SelfTest(void)
{
    static const int k_kinds[12] = {EE_UI_WIN_RESULTS,
                                    EE_UI_WIN_REPORT,
                                    EE_UI_WIN_VOTER_LIST,
                                    EE_UI_WIN_CVR,
                                    EE_UI_WIN_VOTER_LIST,
                                    EE_UI_WIN_COMPARISON,
                                    EE_UI_WIN_AUDIT,
                                    EE_UI_WIN_VOTER_ROSTER,
                                    EE_UI_WIN_REPORT,
                                    EE_UI_WIN_RESULTS,
                                    EE_UI_WIN_VOTER_LIST,
                                    EE_UI_WIN_REPORT};
    EeUiWinInfo wins[12];
    EeUiWinMenu m;
    uint32_t set[12], n, i;
    char text[900], title[64];
    const char *detail = NULL;
    int k;
    printf("kinds:");
    for (k = 0; k < EE_UI_WIN_KINDS; k++)
    {
        printf(" %s%s |", EeUiWin_KindName(k), EeUiWin_IsDataKind(k) ? " (data)" : "");
    }
    printf("\n");
    EeUiWin_Set(&wins[0],
                NULL,
                EE_UI_WIN_VOTER_LIST,
                "Election Explorer " DASH " /home/u/Lists/Big_County.csv",
                "/home/u/lists/big_county.csv",
                1526);
    printf("short title: %s\n", wins[0].title);
    EeUiWin_Set(&wins[0], NULL, EE_UI_WIN_REPORT, "Precinct Report", "/home/u/a.csv", 5);
    printf("short title (no path in it): %s\n", wins[0].title);
    for (i = 0; i < 12; i++)
    {
        snprintf(title,
                 sizeof(title),
                 "Window_%u " DASH " %s",
                 i + 1,
                 EeUiWin_KindName(k_kinds[i]));
        EeUiWin_Set(&wins[i], &wins[i], k_kinds[i], title, "", (int64_t)i * 100);
    }
    EeUiWin_Menu(wins, 12, &wins[4], &m);
    printf("menu (self = 5 of 12): %s | -", EeUiWin_ListText());
    for (i = 0; i < m.numbered; i++)
    {
        EeUiWin_ItemText(i + 1, wins[i].title, 0, text, sizeof(text));
        printf(" | %s%s", text, (int)i == m.self_item ? " (checked)" : "");
    }
    if (m.more > 0)
    {
        EeUiWin_MoreText(m.more, text, sizeof(text));
        printf(" | %s", text);
    }
    EeUiWin_CloseTypeText(m.self_kind, text, sizeof(text));
    printf(" | - | %s | %s | %s | %s | - | %s%s | %s%s\n",
           EeUiWin_CascadeText(),
           EeUiWin_TileHText(),
           EeUiWin_TileVText(),
           EeUiWin_MinimizeAllText(),
           text,
           m.close_type_on ? "" : " (grayed)",
           EeUiWin_CloseOthersText(),
           m.others_on ? "" : " (grayed)");
    EeUiWin_ItemText(1, "A_B list", 1, text, sizeof(text));
    printf("GTK item 1: %s\n", text);
    EeUiWin_ItemText(10, "Ten", 1, text, sizeof(text));
    printf("GTK item 10: %s\n", text);
    EeUiWin_Menu(wins, 1, &wins[0], &m);
    EeUiWin_CloseTypeText(m.self_kind, text, sizeof(text));
    printf("menu (one window): numbered %u, more %u, self item %d, %s%s, others %s, arrange %s\n",
           m.numbered,
           m.more,
           m.self_item,
           text,
           m.close_type_on ? "" : " (grayed)",
           m.others_on ? "on" : "grayed",
           m.arrange_on ? "on" : "grayed");
    EeUiWin_Menu(wins, 0, NULL, &m);
    EeUiWin_CloseTypeText(m.self_kind, text, sizeof(text));
    printf("menu (none listed): %s, %s%s\n",
           EeUiWin_NoneText(),
           text,
           m.close_type_on ? "" : " (grayed)");
    n = EeUiWin_KindSet(wins, 12, EE_UI_WIN_VOTER_LIST, set);
    printf("close all Voter List windows:");
    for (i = 0; i < n; i++)
    {
        printf(" %u", set[i] + 1);
    }
    n = EeUiWin_OthersSet(wins, 12, &wins[4], set);
    printf("\nclose all but 5: %u windows\n", n);
    EeUiWin_CloseQuestion(n, text, sizeof(text), &detail);
    printf("question: %s | %s\n", text, detail);
    for (i = 1; i <= 5; i++)
    {
        st_arrange("cascade", EE_UI_WIN_CASCADE, i);
    }
    st_arrange("cascade", EE_UI_WIN_CASCADE, 12);
    for (i = 1; i <= 5; i++)
    {
        st_arrange("tile horizontally", EE_UI_WIN_TILE_H, i);
        st_arrange("tile vertically", EE_UI_WIN_TILE_V, i);
    }
    st_arrange("tile vertically", EE_UI_WIN_TILE_V, 10);
    return 0;
}
