/**
 * @file ee_ui_windows.c
 * @brief The Window menu's texts, state, close sets and arrangements, and the Windows...
 *        dialog's rows and layout (ee_ui_windows.h), as Windows' (main.c, "Window list").
 */
#include "ee_ui_windows.h"

#include "settings.h" /* (the dialog's saved layout) */

#include <ctype.h>
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
#include <utime.h>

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
/* The Windows... dialog (Windows' WinList_*)                                 */
/* -------------------------------------------------------------------------- */

_Static_assert(EE_UI_WINLIST_COLUMNS == EE_WINLIST_NCOLS, "the dialog's columns are settings.h's");

const char *EeUiWin_ColumnTitle(int col)
{
    static const char *const k_titles[EE_UI_WINLIST_COLUMNS] =
        {"Name", "Path", "Type", "Size", "Records", "Modified"};
    return col >= 0 && col < EE_UI_WINLIST_COLUMNS ? k_titles[col] : "";
}

int EeUiWin_ColumnWidth(int col)
{
    static const int k_widths[EE_UI_WINLIST_COLUMNS] = {230, 230, 110, 80, 80, 125};
    return col >= 0 && col < EE_UI_WINLIST_COLUMNS ? k_widths[col] : 100;
}

int EeUiWin_ColumnRight(int col)
{
    return col == EE_UI_WINLIST_SIZE || col == EE_UI_WINLIST_RECORDS;
}

const char *EeUiWin_ColumnFit(int col)
{
    switch (col)
    {
        case EE_UI_WINLIST_TYPE:
            return "Election Results";
        case EE_UI_WINLIST_MODIFIED:
            return "2026-12-31 23:59";
        default:
            return NULL;
    }
}

const char *EeUiWin_DialogTitle(void)
{
    return "Windows";
}

const char *EeUiWin_FindText(void)
{
    return "Find:";
}

const char *EeUiWin_ActivateText(void)
{
    return "Activate";
}

const char *EeUiWin_CloseText(void)
{
    return "Close window(s)";
}

const char *EeUiWin_OkText(void)
{
    return "OK";
}

const char *EeUiWin_CopyPathText(void)
{
    return "Copy Path";
}

void EeUiWin_DialogSize(int *w, int *h, int *min_w, int *min_h)
{
    if (w != NULL)
    {
        *w = 880;
    }
    if (h != NULL)
    {
        *h = 460;
    }
    if (min_w != NULL)
    {
        *min_w = 560;
    }
    if (min_h != NULL)
    {
        *min_h = 260;
    }
}

void EeUiWin_ReadFile(EeUiWinInfo *w)
{
    struct stat st;
    if (w == NULL)
    {
        return;
    }
    w->have_file = 0;
    w->size = 0;
    w->mtime = 0;
    if (w->path[0] != '\0' && stat(w->path, &st) == 0)
    {
        w->have_file = 1;
        w->size = (int64_t)st.st_size;
        w->mtime = (int64_t)st.st_mtime;
    }
}

void EeUiWin_DirOf(const char *path, char *out, size_t cap)
{
    const char *base;
    size_t n;
    if (out == NULL || cap == 0)
    {
        return;
    }
    out[0] = '\0';
    if (path == NULL || path[0] == '\0')
    {
        return;
    }
    base = base_name(path);
    n = (size_t)(base - path);
    /* (no trailing slash; the root, "/" or "C:\", kept) */
    while (n > 1 && (path[n - 1] == '/' || path[n - 1] == '\\') && path[n - 2] != ':')
    {
        n--;
    }
    snprintf(out, cap, "%.*s", (int)n, path);
}

void EeUiWin_FormatSize(int64_t bytes, char *out, size_t cap)
{
    if (out == NULL || cap == 0)
    {
        return;
    }
    if (bytes < 1024)
    {
        snprintf(out, cap, "%lld bytes", (long long)bytes);
    }
    else if (bytes < 1024 * 1024)
    {
        snprintf(out, cap, "%.0f KB", (double)bytes / 1024.0);
    }
    else if (bytes < 1024LL * 1024LL * 1024LL)
    {
        snprintf(out, cap, "%.1f MB", (double)bytes / (1024.0 * 1024.0));
    }
    else
    {
        snprintf(out, cap, "%.2f GB", (double)bytes / (1024.0 * 1024.0 * 1024.0));
    }
}

void EeUiWin_FormatTime(int64_t t, char *out, size_t cap)
{
    time_t tt = (time_t)t;
    struct tm tmv;
    if (out == NULL || cap == 0)
    {
        return;
    }
    out[0] = '\0';
    if (localtime_r(&tt, &tmv) != NULL)
    {
        strftime(out, cap, "%Y-%m-%d %H:%M", &tmv);
    }
}

/* Windows' fmt_count_w: "1,234" */
static void count_text(int64_t v, char *out, size_t cap)
{
    char digits[32];
    size_t n, i, k = 0;
    snprintf(digits, sizeof(digits), "%lld", (long long)(v < 0 ? -v : v));
    n = strlen(digits);
    if (v < 0 && k + 1 < cap)
    {
        out[k++] = '-';
    }
    for (i = 0; i < n && k + 2 < cap; i++)
    {
        if (i > 0 && (n - i) % 3 == 0)
        {
            out[k++] = ',';
        }
        out[k++] = digits[i];
    }
    out[k] = '\0';
}

/* @p needle in @p hay, ignoring ASCII case; "" is in everything (Windows' EeWin_ContainsCI) */
static int contains_ci(const char *hay, const char *needle)
{
    size_t n = strlen(needle);
    if (n == 0)
    {
        return 1;
    }
    for (; *hay != '\0'; hay++)
    {
        if (strlen(hay) >= n && same_ci(hay, needle, n))
        {
            return 1;
        }
    }
    return 0;
}

struct EeUiWinList
{
    EeUiWinInfo *items; /* most recently used first */
    uint32_t n;
    uint32_t *shown;    /* indexes into items, in display order */
    uint32_t nshown;
    char find[96];
    int sort_col; /* -1: most recently used first */
    int asc;
};

EeUiWinList *EeUiWinList_New(void)
{
    EeUiWinList *l = (EeUiWinList *)calloc(1, sizeof(EeUiWinList));
    if (l != NULL)
    {
        l->sort_col = -1;
        l->asc = 1;
    }
    return l;
}

void EeUiWinList_Free(EeUiWinList *l)
{
    if (l != NULL)
    {
        free(l->items);
        free(l->shown);
        free(l);
    }
}

typedef struct ListSortCx
{
    const EeUiWinList *l;
} ListSortCx;

/* (Windows' winlist_sort_cmp: the column, then the title so the order never jitters) */
static int list_cmp(void *ctx, const void *pa, const void *pb)
{
    const EeUiWinList *l = ((const ListSortCx *)ctx)->l;
    const EeUiWinInfo *a = &l->items[*(const uint32_t *)pa], *b = &l->items[*(const uint32_t *)pb];
    int c = 0;
    switch (l->sort_col)
    {
        case EE_UI_WINLIST_NAME:
            c = _stricmp(a->title, b->title);
            break;
        case EE_UI_WINLIST_PATH:
        {
            char da[1024], db[1024];
            EeUiWin_DirOf(a->path, da, sizeof(da));
            EeUiWin_DirOf(b->path, db, sizeof(db));
            c = _stricmp(da, db);
            break;
        }
        case EE_UI_WINLIST_TYPE:
            c = a->kind < b->kind ? -1 : (a->kind > b->kind ? 1 : 0);
            break;
        case EE_UI_WINLIST_SIZE:
        {
            int64_t sa = a->have_file ? a->size : -1, sb = b->have_file ? b->size : -1;
            c = sa < sb ? -1 : (sa > sb ? 1 : 0);
            break;
        }
        case EE_UI_WINLIST_RECORDS:
            c = a->records < b->records ? -1 : (a->records > b->records ? 1 : 0);
            break;
        case EE_UI_WINLIST_MODIFIED:
            if (a->have_file != b->have_file)
            {
                c = a->have_file < b->have_file ? -1 : 1;
            }
            else if (a->have_file)
            {
                c = a->mtime < b->mtime ? -1 : (a->mtime > b->mtime ? 1 : 0);
            }
            break;
        default:
            break;
    }
    if (c == 0)
    {
        c = _stricmp(a->title, b->title);
    }
    return l->asc ? c : -c;
}

/* (Windows' WinList_BuildShown: Find, then the sort) */
static void list_build(EeUiWinList *l)
{
    uint32_t i;
    l->nshown = 0;
    for (i = 0; i < l->n; i++)
    {
        const EeUiWinInfo *it = &l->items[i];
        char dir[1024];
        EeUiWin_DirOf(it->path, dir, sizeof(dir));
        if (contains_ci(it->title, l->find) || contains_ci(dir, l->find) ||
            contains_ci(EeUiWin_KindName(it->kind), l->find))
        {
            l->shown[l->nshown++] = i;
        }
    }
    if (l->sort_col >= 0 && l->nshown > 1)
    {
        ListSortCx cx;
        cx.l = l;
        qsort_s(l->shown, l->nshown, sizeof(uint32_t), list_cmp, &cx);
    }
}

void EeUiWinList_SetWindows(EeUiWinList *l, const EeUiWinInfo *wins, uint32_t n)
{
    EeUiWinInfo *items;
    uint32_t *shown;
    if (l == NULL)
    {
        return;
    }
    items = (EeUiWinInfo *)malloc(((size_t)n + 1) * sizeof(EeUiWinInfo));
    shown = (uint32_t *)malloc(((size_t)n + 1) * sizeof(uint32_t));
    if (items == NULL || shown == NULL)
    {
        free(items);
        free(shown);
        return; /* (the rows shown stay as they were) */
    }
    if (n > 0 && wins != NULL)
    {
        memcpy(items, wins, (size_t)n * sizeof(EeUiWinInfo));
    }
    free(l->items);
    free(l->shown);
    l->items = items;
    l->shown = shown;
    l->n = wins != NULL ? n : 0;
    list_build(l);
}

int EeUiWinList_Same(const EeUiWinList *l, void *const *handles, uint32_t n)
{
    uint32_t i;
    if (l == NULL || n != l->n)
    {
        return 0;
    }
    for (i = 0; i < n; i++)
    {
        if (handles[i] != l->items[i].handle)
        {
            return 0;
        }
    }
    return 1;
}

void EeUiWinList_SetFind(EeUiWinList *l, const char *text)
{
    if (l != NULL)
    {
        snprintf(l->find, sizeof(l->find), "%s", text != NULL ? text : "");
        list_build(l);
    }
}

void EeUiWinList_ClickHeading(EeUiWinList *l, int col)
{
    if (l == NULL || col < 0 || col >= EE_UI_WINLIST_COLUMNS)
    {
        return;
    }
    if (col == l->sort_col)
    {
        l->asc = !l->asc;
    }
    else
    {
        l->sort_col = col;
        l->asc = 1;
    }
    list_build(l);
}

int EeUiWinList_SortColumn(const EeUiWinList *l, int *ascending)
{
    if (ascending != NULL)
    {
        *ascending = l != NULL ? l->asc : 1;
    }
    return l != NULL ? l->sort_col : -1;
}

uint32_t EeUiWinList_Rows(const EeUiWinList *l)
{
    return l != NULL ? l->nshown : 0;
}

uint32_t EeUiWinList_Count(const EeUiWinList *l)
{
    return l != NULL ? l->n : 0;
}

static const EeUiWinInfo *list_row(const EeUiWinList *l, uint32_t row)
{
    return l != NULL && row < l->nshown ? &l->items[l->shown[row]] : NULL;
}

void EeUiWinList_Cell(const EeUiWinList *l, uint32_t row, int col, char *out, size_t cap)
{
    const EeUiWinInfo *it = list_row(l, row);
    if (out == NULL || cap == 0)
    {
        return;
    }
    out[0] = '\0';
    if (it == NULL)
    {
        return;
    }
    switch (col)
    {
        case EE_UI_WINLIST_NAME:
            snprintf(out, cap, "%s", it->title);
            break;
        case EE_UI_WINLIST_PATH:
            EeUiWin_DirOf(it->path, out, cap);
            break;
        case EE_UI_WINLIST_TYPE:
            snprintf(out, cap, "%s", EeUiWin_KindName(it->kind));
            break;
        case EE_UI_WINLIST_SIZE:
            if (it->have_file)
            {
                EeUiWin_FormatSize(it->size, out, cap);
            }
            break;
        case EE_UI_WINLIST_RECORDS:
            if (it->records >= 0)
            {
                count_text(it->records, out, cap);
            }
            break;
        case EE_UI_WINLIST_MODIFIED:
            if (it->have_file)
            {
                EeUiWin_FormatTime(it->mtime, out, cap);
            }
            break;
        default:
            break;
    }
}

void *EeUiWinList_Handle(const EeUiWinList *l, uint32_t row)
{
    const EeUiWinInfo *it = list_row(l, row);
    return it != NULL ? it->handle : NULL;
}

int EeUiWinList_Kind(const EeUiWinList *l, uint32_t row)
{
    const EeUiWinInfo *it = list_row(l, row);
    return it != NULL ? it->kind : -1;
}

const char *EeUiWinList_Path(const EeUiWinList *l, uint32_t row)
{
    const EeUiWinInfo *it = list_row(l, row);
    return it != NULL ? it->path : "";
}

void EeUiWin_LoadLayout(EeUiWinLayout *out)
{
    EeSettings s;
    int i;
    if (out == NULL)
    {
        return;
    }
    EeSettings_Load(&s); /* (the defaults, 0, for a value never saved) */
    out->x = s.winlist_x;
    out->y = s.winlist_y;
    out->w = s.winlist_w;
    out->h = s.winlist_h;
    for (i = 0; i < EE_UI_WINLIST_COLUMNS; i++)
    {
        out->cols[i] = s.winlist_cols[i];
    }
}

int EeUiWin_SaveLayout(const EeUiWinLayout *in)
{
    EeSettings s;
    int i;
    if (in == NULL)
    {
        return 0;
    }
    EeSettings_Load(&s); /* (the settings other windows keep stay as they are) */
    s.winlist_x = in->x;
    s.winlist_y = in->y;
    s.winlist_w = in->w;
    s.winlist_h = in->h;
    for (i = 0; i < EE_UI_WINLIST_COLUMNS; i++)
    {
        s.winlist_cols[i] = in->cols[i];
    }
    return EeSettings_Save(&s) ? 1 : 0;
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

/* ---- the dialog's rows (--selftest-windows) ---- */

static char g_st_dir[256]; /* the scratch folder, printed as "<tmp>" */

/* a file of @p size bytes (sparse) last changed at @p mtime */
static void st_file_of(const char *rel, int64_t size, int64_t mtime, char *path, size_t cap)
{
    struct utimbuf ut;
    FILE *f;
    char dir[512];
    snprintf(path, cap, "%s/%s", g_st_dir, rel);
    EeUiWin_DirOf(path, dir, sizeof(dir));
    mkdir(dir, 0700);
    f = fopen(path, "wb");
    if (f != NULL)
    {
        fclose(f);
    }
    if (truncate(path, (off_t)size) != 0)
    {
        printf("could not size %s\n", rel);
    }
    ut.actime = (time_t)mtime;
    ut.modtime = (time_t)mtime;
    utime(path, &ut);
}

static void st_rows(const char *what, const EeUiWinList *l)
{
    uint32_t r;
    int c;
    printf("%s: %u of %u rows\n", what, EeUiWinList_Rows(l), EeUiWinList_Count(l));
    for (r = 0; r < EeUiWinList_Rows(l); r++)
    {
        printf(" ");
        for (c = 0; c < EE_UI_WINLIST_COLUMNS; c++)
        {
            char cell[1100];
            size_t n = strlen(g_st_dir);
            EeUiWinList_Cell(l, r, c, cell, sizeof(cell));
            if (n > 0 && strncmp(cell, g_st_dir, n) == 0)
            {
                printf(" <tmp>%s |", cell + n);
            }
            else
            {
                printf(" %s |", cell);
            }
        }
        printf("\n");
    }
}

static void st_sort(EeUiWinList *l, int col)
{
    int asc = 1, sc;
    uint32_t r;
    char cell[1100];
    EeUiWinList_ClickHeading(l, col);
    sc = EeUiWinList_SortColumn(l, &asc);
    printf("sort by %s (%s):", EeUiWin_ColumnTitle(sc), asc ? "ascending" : "descending");
    for (r = 0; r < EeUiWinList_Rows(l); r++)
    {
        EeUiWinList_Cell(l, r, EE_UI_WINLIST_NAME, cell, sizeof(cell));
        printf(" %s |", cell);
    }
    printf("\n");
}

static void st_list(void)
{
    static const char *const k_dirs[] =
        {"/", "/a", "/a/b/c.csv", "c.csv", "C:\\x\\y.csv", "C:\\y.csv"};
    static const int64_t k_sizes[] = {0, 512, 863232, 13002342, 1342177280};
    EeUiWinInfo wins[6];
    EeUiWinList *l = EeUiWinList_New();
    EeUiWinLayout lay, back;
    char path[3][600], text[256];
    void *handles[6];
    const char *home = getenv("HOME"), *xdg = getenv("XDG_CONFIG_HOME");
    char *home_was = home != NULL ? strdup(home) : NULL,
         *xdg_was = xdg != NULL ? strdup(xdg) : NULL;
    size_t i;
    int c;
    setenv("TZ", "UTC", 1); /* (the times printed the same anywhere) */
    tzset();
    snprintf(g_st_dir, sizeof(g_st_dir), "/tmp/ee_win_selftest_%ld", (long)getpid());
    mkdir(g_st_dir, 0700);
    printf("dialog: \"%s\", %s | %s | %s | %s;",
           EeUiWin_DialogTitle(),
           EeUiWin_FindText(),
           EeUiWin_ActivateText(),
           EeUiWin_CloseText(),
           EeUiWin_OkText());
    {
        int w, h, mw, mh;
        EeUiWin_DialogSize(&w, &h, &mw, &mh);
        printf(" %dx%d, at least %dx%d; right-click adds %s\n",
               w,
               h,
               mw,
               mh,
               EeUiWin_CopyPathText());
    }
    printf("columns:");
    for (c = 0; c < EE_UI_WINLIST_COLUMNS; c++)
    {
        printf(" %s (%d%s%s%s)",
               EeUiWin_ColumnTitle(c),
               EeUiWin_ColumnWidth(c),
               EeUiWin_ColumnRight(c) ? ", right" : "",
               EeUiWin_ColumnFit(c) != NULL ? ", fit " : "",
               EeUiWin_ColumnFit(c) != NULL ? EeUiWin_ColumnFit(c) : "");
    }
    printf("\n");
    for (i = 0; i < sizeof(k_dirs) / sizeof(k_dirs[0]); i++)
    {
        EeUiWin_DirOf(k_dirs[i], text, sizeof(text));
        printf("folder of \"%s\": \"%s\"\n", k_dirs[i], text);
    }
    printf("sizes:");
    for (i = 0; i < sizeof(k_sizes) / sizeof(k_sizes[0]); i++)
    {
        EeUiWin_FormatSize(k_sizes[i], text, sizeof(text));
        printf(" %s |", text);
    }
    EeUiWin_FormatTime(1793714700, text, sizeof(text)); /* (2026-11-03 14:05 UTC) */
    printf("\ntime: %s\n", text);
    st_file_of("lists/voters.csv", 147456, 1793714700, path[0], sizeof(path[0]));
    st_file_of("results/g26.xml", 2202009, 1794060000, path[1], sizeof(path[1]));
    st_file_of("audit/log.pdf", 1342177280, 1793000000, path[2], sizeof(path[2]));
    EeUiWin_Set(&wins[0],
                &wins[0],
                EE_UI_WIN_VOTER_LIST,
                "Election Explorer " DASH " voters.csv",
                path[0],
                1526);
    EeUiWin_Set(&wins[1],
                &wins[1],
                EE_UI_WIN_RESULTS,
                "G26 " DASH " Election Results",
                path[1],
                470);
    EeUiWin_Set(&wins[2], &wins[2], EE_UI_WIN_REPORT, "Precinct Report - voters.csv", path[0], 5);
    EeUiWin_Set(&wins[3],
                &wins[3],
                EE_UI_WIN_AUDIT,
                "Sample County " DASH " Audit Logs",
                path[2],
                151753);
    EeUiWin_Set(&wins[4],
                &wins[4],
                EE_UI_WIN_COMPARISON,
                "Compare: G26 " DASH " G26 export",
                "",
                940);
    EeUiWin_Set(&wins[5], &wins[5], EE_UI_WIN_VOTER_LIST, "Election Explorer", "", 0);
    for (i = 0; i < 6; i++)
    {
        EeUiWin_ReadFile(&wins[i]);
        handles[i] = wins[i].handle;
    }
    EeUiWinList_SetWindows(l, wins, 6);
    st_rows("windows (most recently used first)", l);
    printf("the same windows: %d; one gone: %d; in another order: %d\n",
           EeUiWinList_Same(l, handles, 6),
           EeUiWinList_Same(l, handles, 5),
           EeUiWinList_Same(l, handles + 1, 5));
    EeUiWinList_SetFind(l, "VOTER");
    st_rows("find \"VOTER\"", l);
    EeUiWinList_SetFind(l, "results");
    st_rows("find \"results\"", l);
    EeUiWinList_SetFind(l, "zzz");
    st_rows("find \"zzz\"", l);
    EeUiWinList_SetFind(l, "");
    st_sort(l, EE_UI_WINLIST_SIZE);
    st_sort(l, EE_UI_WINLIST_SIZE);
    st_sort(l, EE_UI_WINLIST_MODIFIED);
    st_sort(l, EE_UI_WINLIST_TYPE);
    st_sort(l, EE_UI_WINLIST_RECORDS);
    st_sort(l, EE_UI_WINLIST_NAME);
    st_sort(l, EE_UI_WINLIST_PATH);
    printf("row 0: kind %s, file %s; row 2: kind %s, file <tmp>%s\n",
           EeUiWin_KindName(EeUiWinList_Kind(l, 0)),
           EeUiWinList_Path(l, 0)[0] != '\0' ? EeUiWinList_Path(l, 0) : "(none)",
           EeUiWin_KindName(EeUiWinList_Kind(l, 2)),
           EeUiWinList_Path(l, 2) + strlen(g_st_dir));
    EeUiWinList_SetWindows(l, wins + 1, 3);
    st_rows("again with 3 windows (the sort kept)", l);
    /* the layout, saved and loaded in a scratch home (the user's settings untouched) */
    setenv("HOME", g_st_dir, 1);
    setenv("XDG_CONFIG_HOME", g_st_dir, 1);
    {
        /* (the Mac's settings folder is in ~/Library/Application Support) */
        char lib[600];
        snprintf(lib, sizeof(lib), "%s/Library", g_st_dir);
        mkdir(lib, 0700);
        snprintf(lib, sizeof(lib), "%s/Library/Application Support", g_st_dir);
        mkdir(lib, 0700);
    }
    EeUiWin_LoadLayout(&lay);
    printf("layout at first: %d,%d %dx%d, columns %d %d %d %d %d %d\n",
           lay.x,
           lay.y,
           lay.w,
           lay.h,
           lay.cols[0],
           lay.cols[1],
           lay.cols[2],
           lay.cols[3],
           lay.cols[4],
           lay.cols[5]);
    lay.x = 40;
    lay.y = 60;
    lay.w = 900;
    lay.h = 500;
    for (c = 0; c < EE_UI_WINLIST_COLUMNS; c++)
    {
        lay.cols[c] = 100 + 10 * c;
    }
    printf("layout saved: %d\n", EeUiWin_SaveLayout(&lay));
    EeUiWin_LoadLayout(&back);
    printf("layout loaded: %d,%d %dx%d, columns %d %d %d %d %d %d\n",
           back.x,
           back.y,
           back.w,
           back.h,
           back.cols[0],
           back.cols[1],
           back.cols[2],
           back.cols[3],
           back.cols[4],
           back.cols[5]);
    if (home_was != NULL)
    {
        setenv("HOME", home_was, 1);
    }
    if (xdg_was != NULL)
    {
        setenv("XDG_CONFIG_HOME", xdg_was, 1);
    }
    else
    {
        unsetenv("XDG_CONFIG_HOME");
    }
    free(home_was);
    free(xdg_was);
    EeUiWinList_Free(l);
    for (i = 0; i < 3; i++)
    {
        remove(path[i]);
    }
    {
        /* (the scratch folders and the settings file the layout made) */
        char cmd[400];
        snprintf(cmd, sizeof(cmd), "rm -rf '%s'", g_st_dir);
        if (system(cmd) != 0)
        {
            printf("could not remove the scratch folder\n");
        }
    }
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
    st_list();
    return 0;
}
