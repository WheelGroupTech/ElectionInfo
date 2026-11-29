/**
 * @file ee_ui_cvr.c
 * @brief The CVR window's data for macOS and Linux (see ee_ui_cvr.h): loading, columns, cells,
 *        sorting, status line, Copy and the filter, as Windows' main.c builds them
 *        (CvrLoadThreadProc, App_BeginOpenCvr, App_CreateCvrWindow, CvrWndProc,
 *        Cvr_UpdateStatus, Cvr_CopySelected, Cvr_ApplyFilter, App_ShowCvrFilter).
 */
#include "ee_ui_cvr.h"
#include "ee_cvr.h"
#include "filter.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strsafe.h>
#include <time.h> /* (clock_gettime: the self-test's times, on stderr; the bridge is POSIX-only) */
#include <unistd.h> /* (getpid: the self-test's scratch file) */

struct EeUiCvr
{
    EeCvrTable table;
    EeCvrCardCounts cards; /* its ballots and ballot sheets (EeCvr_CardCounts) */
    int multi_card;        /* the records are ballot cards (Windows' cw->multi_card) */
    char *path;            /* the first file (UTF-8) */
    char *title;           /* the window's title */
    char *note;            /* the loader's note (UTF-8), or NULL */
    char **col_utf8;       /* headings (UTF-8), ncols */
    int sort_col;          /* -1 = the files' order */
    int sort_asc;
    EeFilterSet filters;   /* the rules (is / is not, Include / Exclude) */
    uint32_t *disp;        /* while filtered: the rows shown (physical rows, sort order) */
    uint32_t disp_count;
    int filt_active;       /* a rule is on (Windows' cw->filt_active) */
    char status[320];
};

/* -------------------------------------------------------------------------- */
/* Text                                                                       */
/* -------------------------------------------------------------------------- */

/* wide -> heap UTF-8 */
static char *utf8_of(const wchar_t *w)
{
    int n;
    char *s;
    if (w == NULL)
    {
        w = L"";
    }
    n = WideCharToMultiByte(CP_UTF8, 0, w, -1, NULL, 0, NULL, NULL);
    s = (char *)malloc(n > 0 ? (size_t)n : 1);
    if (s != NULL && (n <= 0 || WideCharToMultiByte(CP_UTF8, 0, w, -1, s, n, NULL, NULL) <= 0))
    {
        s[0] = '\0';
    }
    return s;
}

/* wide -> UTF-8 into a buffer (cut short when it does not fit) */
static const char *utf8_into(const wchar_t *w, char *buf, size_t cap)
{
    if (buf == NULL || cap == 0)
    {
        return "";
    }
    buf[0] = '\0';
    if (w != NULL && w[0] != L'\0' &&
        WideCharToMultiByte(CP_UTF8,
                            0,
                            w,
                            -1,
                            buf,
                            (int)(cap > 0x7FFFFFFF ? 0x7FFFFFFF : cap),
                            NULL,
                            NULL) <= 0)
    {
        /* (too long: the whole text, cut at a character) */
        char *s = utf8_of(w);
        size_t n;
        if (s == NULL)
        {
            return buf;
        }
        n = strlen(s);
        if (n >= cap)
        {
            n = cap - 1;
            while (n > 0 && ((unsigned char)s[n] & 0xC0) == 0x80)
            {
                n--;
            }
        }
        memcpy(buf, s, n);
        buf[n] = '\0';
        free(s);
    }
    return buf;
}

/* UTF-8 -> heap wide */
static wchar_t *wide_of(const char *s)
{
    int n = MultiByteToWideChar(CP_UTF8, 0, s != NULL ? s : "", -1, NULL, 0);
    wchar_t *w = n > 0 ? (wchar_t *)malloc((size_t)n * sizeof(wchar_t)) : NULL;
    if (w != NULL && MultiByteToWideChar(CP_UTF8, 0, s != NULL ? s : "", -1, w, n) <= 0)
    {
        w[0] = L'\0';
    }
    return w;
}

/* a path's last part (either slash) */
static const char *leaf_of(const char *path)
{
    const char *p, *b;
    if (path == NULL)
    {
        return "";
    }
    for (p = b = path; *p; p++)
    {
        if (*p == '/' || *p == '\\')
        {
            b = p + 1;
        }
    }
    return b;
}

static char *dup_utf8(const char *s)
{
    size_t n = strlen(s != NULL ? s : "") + 1;
    char *d = (char *)malloc(n);
    if (d != NULL)
    {
        memcpy(d, s != NULL ? s : "", n);
    }
    return d;
}

/* a growing UTF-8 text */
typedef struct CBuf
{
    char *p;
    size_t len, cap;
    int failed;
} CBuf;

static void cb_cat(CBuf *b, const char *s, size_t n)
{
    if (b->failed)
    {
        return;
    }
    if (b->len + n + 1 > b->cap)
    {
        size_t cap = b->cap ? b->cap : 4096;
        char *p;
        while (b->len + n + 1 > cap)
        {
            cap *= 2;
        }
        p = (char *)realloc(b->p, cap);
        if (p == NULL)
        {
            b->failed = 1;
            return;
        }
        b->p = p;
        b->cap = cap;
    }
    memcpy(b->p + b->len, s, n);
    b->len += n;
    b->p[b->len] = '\0';
}

/* -------------------------------------------------------------------------- */
/* Loading (Windows' CvrLoadThreadProc and App_BeginOpenCvr)                  */
/* -------------------------------------------------------------------------- */

typedef struct ProgressCx
{
    EeUiCvrProgressFn fn;
    void *user;
} ProgressCx;

/* (Windows' CvrLoadProgressCb: the OCR pass of a scanned PDF reports pages, not rows) */
static BOOL on_progress(const EeLoadProgress *p, void *user)
{
    ProgressCx *c = (ProgressCx *)user;
    unsigned pct = p->percent > 100u ? 100u : p->percent;
    if (c->fn == NULL)
    {
        return TRUE;
    }
    if (p->scanning == 2)
    {
        return c->fn(c->user,
                     pct,
                     EE_UI_CVR_OCR,
                     (unsigned)p->bytes_read,
                     (unsigned)p->bytes_total) != 0;
    }
    return c->fn(c->user,
                 pct,
                 p->scanning ? EE_UI_CVR_SCANNING : EE_UI_CVR_LOADING,
                 (unsigned)p->rows_loaded,
                 0) != 0;
}

/* a name's extension, case-insensitively */
static int has_ext(const wchar_t *path, const wchar_t *ext)
{
    size_t n = path != NULL ? wcslen(path) : 0, e = wcslen(ext), i;
    if (n < e)
    {
        return 0;
    }
    for (i = 0; i < e; i++)
    {
        wchar_t a = path[n - e + i];
        if (a >= L'A' && a <= L'Z')
        {
            a = (wchar_t)(a - L'A' + L'a');
        }
        if (a != ext[i])
        {
            return 0;
        }
    }
    return 1;
}

/* Windows' dispatch: Dominion (.zip of JSON), Hart (.zip of XML and .pdf CVR Reports), ES&S
 * (.xlsx, .csv, .tsv, .txt); one vendor a load */
static EeLoadStatus load_table(const wchar_t *const *paths,
                               int count,
                               EeCvrTable *t,
                               volatile LONG *cancel,
                               ProgressCx *cx,
                               wchar_t *err,
                               size_t cch)
{
    int i, nhart = 0, ndominion = 0;
    for (i = 0; i < count; i++)
    {
        if (has_ext(paths[i], L".zip") && EeCvr_IsDominionZip(paths[i]))
        {
            ndominion++;
        }
        else if (has_ext(paths[i], L".zip") || has_ext(paths[i], L".pdf"))
        {
            nhart++;
        }
    }
    if (ndominion > 0 && ndominion < count)
    {
        StringCchCopyW(err,
                       cch,
                       L"Dominion CVR exports (.zip) cannot be loaded together with other "
                       L"vendors' files. Select files from one vendor.");
        return EeLoadStatus_Error;
    }
    if (ndominion > 0)
    {
        return EeCvr_LoadFromDominionZips(paths, count, t, cancel, on_progress, cx, err, cch);
    }
    if (nhart > 0 && nhart < count)
    {
        StringCchCopyW(err,
                       cch,
                       L"Hart files (.zip, .pdf) and ES&S files (.xlsx, .csv, .tsv, .txt) "
                       L"cannot be loaded together. Select files from one vendor.");
        return EeLoadStatus_Error;
    }
    if (nhart > 0)
    {
        return EeCvr_LoadFromHartFiles(paths, count, t, cancel, on_progress, cx, err, cch);
    }
    return EeCvr_LoadFromFiles(paths, count, t, cancel, on_progress, cx, err, cch);
}

void EeUiCvr_Free(EeUiCvr *c)
{
    uint32_t i;
    if (c == NULL)
    {
        return;
    }
    for (i = 0; c->col_utf8 != NULL && i < c->table.ncols; i++)
    {
        free(c->col_utf8[i]);
    }
    free(c->col_utf8);
    free(c->disp);
    EeFilter_Clear(&c->filters);
    EeCvr_Clear(&c->table);
    free(c->path);
    free(c->title);
    free(c->note);
    free(c);
}

int EeUiCvr_Load(const char *const *paths_utf8,
                 uint32_t n,
                 EeUiCvrProgressFn fn,
                 void *user,
                 volatile int32_t *cancel,
                 EeUiCvr **out,
                 char *err,
                 size_t errcap)
{
    wchar_t **paths;
    wchar_t werr[512];
    EeLoadStatus st;
    ProgressCx cx;
    EeUiCvr *c;
    uint32_t i;
    int ok = 1;
    char title[600];
    if (out != NULL)
    {
        *out = NULL;
    }
    if (err != NULL && errcap > 0)
    {
        err[0] = '\0';
    }
    if (paths_utf8 == NULL || n == 0 || out == NULL)
    {
        return EE_UI_CVR_ERROR;
    }
    c = (EeUiCvr *)calloc(1, sizeof(EeUiCvr));
    paths = (wchar_t **)calloc(n, sizeof(wchar_t *));
    for (i = 0; paths != NULL && i < n && ok; i++)
    {
        paths[i] = wide_of(paths_utf8[i]);
        ok = paths[i] != NULL;
    }
    if (c == NULL || paths == NULL || !ok)
    {
        for (i = 0; paths != NULL && i < n; i++)
        {
            free(paths[i]);
        }
        free(paths);
        free(c);
        StringCchCopyA(err, errcap, "Out of memory.");
        return EE_UI_CVR_ERROR;
    }
    EeCvr_Init(&c->table);
    EeFilter_Init(&c->filters);
    cx.fn = fn;
    cx.user = user;
    werr[0] = L'\0';
    st = load_table((const wchar_t *const *)paths,
                    (int)n,
                    &c->table,
                    (volatile LONG *)cancel,
                    &cx,
                    werr,
                    512);
    for (i = 0; i < n; i++)
    {
        free(paths[i]);
    }
    free(paths);
    if (st == EeLoadStatus_Cancelled)
    {
        EeUiCvr_Free(c);
        return EE_UI_CVR_CANCELLED;
    }
    if (st != EeLoadStatus_Ok)
    {
        EeUiCvr_Free(c);
        utf8_into(werr[0] != L'\0' ? werr : L"Could not load the Cast Vote Records.", err, errcap);
        return EE_UI_CVR_ERROR;
    }
    /* (Windows' App_CreateCvrWindow) */
    c->sort_col = -1;
    c->sort_asc = 1;
    if (!EeCvr_CardCounts(&c->table, NULL, 0, &c->cards))
    {
        c->cards.rows = c->cards.ballots = c->table.nrows;
        c->cards.continuation = 0;
        c->cards.method = EE_CVR_CARDS_ONE_PER_ROW;
    }
    c->multi_card = c->cards.continuation > 0;
    if (n > 1)
    {
        snprintf(title,
                 sizeof(title),
                 "%s (+%u more) \xE2\x80\x94 Cast Vote Records",
                 leaf_of(paths_utf8[0]),
                 n - 1);
    }
    else
    {
        snprintf(title, sizeof(title), "%s \xE2\x80\x94 Cast Vote Records", leaf_of(paths_utf8[0]));
    }
    c->title = dup_utf8(title);
    c->path = dup_utf8(paths_utf8[0]);
    c->note = c->table.load_note != NULL ? utf8_of(c->table.load_note) : NULL;
    c->col_utf8 = (char **)calloc(c->table.ncols > 0 ? c->table.ncols : 1, sizeof(char *));
    ok = c->title != NULL && c->path != NULL && c->col_utf8 != NULL &&
         (c->table.load_note == NULL || c->note != NULL);
    for (i = 0; ok && i < c->table.ncols; i++)
    {
        c->col_utf8[i] = utf8_of(c->table.col_titles[i]);
        ok = c->col_utf8[i] != NULL;
    }
    if (!ok)
    {
        EeUiCvr_Free(c);
        StringCchCopyA(err, errcap, "Out of memory.");
        return EE_UI_CVR_ERROR;
    }
    *out = c;
    return EE_UI_CVR_OK;
}

/* (Windows' CvrLoadDlgProc, EEM_CVR_LOAD_PROGRESS) */
void EeUiCvr_ProgressText(int mode, unsigned n, unsigned total, char *out, size_t cap)
{
    if (out == NULL || cap == 0)
    {
        return;
    }
    if (mode == EE_UI_CVR_OCR)
    {
        snprintf(out, cap, "Reading scanned page %u of %u (OCR)\xE2\x80\xA6", n, total);
    }
    else if (mode == EE_UI_CVR_SCANNING)
    {
        snprintf(out, cap, "Scanning ballots\xE2\x80\xA6");
    }
    else
    {
        snprintf(out, cap, "%u ballot record%s", n, n == 1u ? "" : "s");
    }
}

const char *EeUiCvr_WindowTitle(const EeUiCvr *c)
{
    return c != NULL && c->title != NULL ? c->title : "Cast Vote Records";
}

const char *EeUiCvr_Path(const EeUiCvr *c)
{
    return c != NULL && c->path != NULL ? c->path : "";
}

const char *EeUiCvr_LoadNote(const EeUiCvr *c)
{
    return c != NULL ? c->note : NULL;
}

/* -------------------------------------------------------------------------- */
/* Rows, columns, cells, sorting (Windows' CvrWndProc)                        */
/* -------------------------------------------------------------------------- */

uint32_t EeUiCvr_Rows(const EeUiCvr *c)
{
    return c == NULL ? 0 : c->filt_active ? c->disp_count : c->table.nrows;
}

uint32_t EeUiCvr_AllRows(const EeUiCvr *c)
{
    return c != NULL ? c->table.nrows : 0;
}

uint32_t EeUiCvr_Columns(const EeUiCvr *c)
{
    return c != NULL ? c->table.ncols : 0;
}

uint32_t EeUiCvr_KeyColumns(const EeUiCvr *c)
{
    return c != NULL ? c->table.frozen_count : 0;
}

const char *EeUiCvr_ColumnTitle(const EeUiCvr *c, uint32_t col)
{
    return c != NULL && col < c->table.ncols ? c->col_utf8[col] : "";
}

/* (Windows' WM_CREATE: 130 a key column, 190 a contest; its cap for the list's 32,767-pixel
 * limit is Windows' own) */
int EeUiCvr_ColumnWidth(const EeUiCvr *c, uint32_t col)
{
    return c != NULL && col < c->table.frozen_count ? 130 : 190;
}

const char *EeUiCvr_Cell(const EeUiCvr *c, uint32_t row, uint32_t col, char *buf, size_t cap)
{
    wchar_t cell[1024];
    if (buf == NULL || cap == 0)
    {
        return "";
    }
    buf[0] = '\0';
    if (c == NULL || row >= EeUiCvr_Rows(c) || col >= c->table.ncols)
    {
        return buf;
    }
    cell[0] = L'\0';
    if (c->filt_active)
    {
        EeCvr_GetCellW(&c->table, c->disp[row], col, cell, 1024);
    }
    else
    {
        EeCvr_GetViewCellW(&c->table, row, col, cell, 1024);
    }
    return utf8_into(cell, buf, cap);
}

static void apply_filter(EeUiCvr *c);

/* (Windows' LVN_COLUMNCLICK) */
void EeUiCvr_ClickHeading(EeUiCvr *c, uint32_t col)
{
    if (c == NULL || col >= c->table.ncols)
    {
        return;
    }
    if ((int)col == c->sort_col)
    {
        c->sort_asc = !c->sort_asc;
    }
    else
    {
        c->sort_col = (int)col;
        c->sort_asc = 1;
    }
    EeCvr_SortByColumn(&c->table, col, c->sort_asc ? TRUE : FALSE);
    apply_filter(c); /* (the filter's rows in the new order, as on Windows) */
}

int EeUiCvr_SortColumn(const EeUiCvr *c, int *ascending)
{
    if (ascending != NULL)
    {
        *ascending = c != NULL ? c->sort_asc : 1;
    }
    return c != NULL ? c->sort_col : -1;
}

/* (Windows' Cvr_UpdateStatus) */
const char *EeUiCvr_StatusText(EeUiCvr *c)
{
    if (c == NULL)
    {
        return "";
    }
    if (c->filt_active)
    {
        snprintf(c->status,
                 sizeof(c->status),
                 "%u of %u ballot records  \xE2\x80\xA2  %u columns  \xE2\x80\xA2  filtered",
                 c->disp_count,
                 c->table.nrows,
                 c->table.ncols);
    }
    else
    {
        snprintf(c->status,
                 sizeof(c->status),
                 "%u ballot records  \xE2\x80\xA2  %u columns",
                 c->table.nrows,
                 c->table.ncols);
    }
    if (c->multi_card)
    {
        size_t len = strlen(c->status);
        snprintf(c->status + len,
                 sizeof(c->status) - len,
                 "  \xE2\x80\xA2  multi-card: %u ballots on %u sheets",
                 c->cards.ballots,
                 c->cards.rows);
    }
    return c->status;
}

/* (Windows' Cvr_CopySelected) */
char *EeUiCvr_CopyText(const EeUiCvr *c, const uint32_t *rows, uint32_t n)
{
    CBuf b = {NULL, 0, 0, 0};
    char cell[4096];
    uint32_t i, col;
    if (c == NULL || rows == NULL || n == 0 || c->table.ncols == 0)
    {
        return NULL;
    }
    for (i = 0; i < n; i++)
    {
        for (col = 0; col < c->table.ncols; col++)
        {
            const char *s = EeUiCvr_Cell(c, rows[i], col, cell, sizeof(cell));
            cb_cat(&b, s, strlen(s));
            cb_cat(&b, col + 1 < c->table.ncols ? "\t" : "\r\n", col + 1 < c->table.ncols ? 1 : 2);
        }
    }
    if (b.failed)
    {
        free(b.p);
        return NULL;
    }
    return b.p;
}

/* -------------------------------------------------------------------------- */
/* Filter (Windows' "CVR filter": is / is not, Include / Exclude)              */
/* -------------------------------------------------------------------------- */

/* (Windows' Cvr_RuleMatches: one "is" / "is not" rule against a physical row, without regard
 * to case) */
static int rule_matches(const EeFilterRule *r, const EeCvrTable *t, uint32_t phys)
{
    wchar_t cell[EE_FILTER_VALUE_CCH];
    int eq;
    cell[0] = L'\0';
    EeCvr_GetCellW(t, phys, r->column, cell, EE_FILTER_VALUE_CCH);
    eq = CompareStringOrdinal(cell, -1, r->value, -1, TRUE) == CSTR_EQUAL;
    return r->relation == EeRel_IsNot ? !eq : eq;
}

/* (Windows' Cvr_FilterAccepts: includes on one column ORed, different columns ANDed; any
 * matching exclude hides the row) */
static int filter_accepts(const EeFilterSet *set, const EeCvrTable *t, uint32_t phys)
{
    uint32_t i, j;
    int any_include = 0;
    for (i = 0; i < set->count; i++)
    {
        if (set->rules[i].enabled && set->rules[i].action == EeFilt_Exclude &&
            rule_matches(&set->rules[i], t, phys))
        {
            return 0;
        }
        if (set->rules[i].enabled && set->rules[i].action == EeFilt_Include)
        {
            any_include = 1;
        }
    }
    if (!any_include)
    {
        return 1;
    }
    for (i = 0; i < set->count; i++)
    {
        uint32_t col;
        int matched = 0, seen = 0;
        if (!set->rules[i].enabled || set->rules[i].action != EeFilt_Include)
        {
            continue;
        }
        col = set->rules[i].column;
        for (j = 0; j < i && !seen; j++)
        {
            seen = set->rules[j].enabled && set->rules[j].action == EeFilt_Include &&
                   set->rules[j].column == col;
        }
        if (seen)
        {
            continue; /* (this column's includes were tried with the first of them) */
        }
        for (j = i; j < set->count && !matched; j++)
        {
            matched = set->rules[j].enabled && set->rules[j].action == EeFilt_Include &&
                      set->rules[j].column == col && rule_matches(&set->rules[j], t, phys);
        }
        if (!matched)
        {
            return 0;
        }
    }
    return 1;
}

/* (Windows' Cvr_ApplyFilter: the rows shown, in the sort order; out of memory shows them all) */
static void apply_filter(EeUiCvr *c)
{
    free(c->disp);
    c->disp = NULL;
    c->disp_count = 0;
    c->filt_active = 0;
    if (EeFilter_HasEnabled(&c->filters) && c->table.nrows > 0)
    {
        uint32_t *map = (uint32_t *)malloc((size_t)c->table.nrows * sizeof(uint32_t));
        if (map != NULL)
        {
            uint32_t v, n = 0;
            for (v = 0; v < c->table.nrows; v++)
            {
                uint32_t phys = c->table.view_index[v];
                if (filter_accepts(&c->filters, &c->table, phys))
                {
                    map[n++] = phys;
                }
            }
            c->disp = map;
            c->disp_count = n;
            c->filt_active = 1;
        }
    }
}

/* TRUE for a (signed) run of digits (Windows' cvr_wstr_is_number) */
static int is_number(const wchar_t *s)
{
    int any = 0;
    if (s == NULL)
    {
        return 0;
    }
    if (*s == L'-' || *s == L'+')
    {
        s++;
    }
    for (; *s != L'\0'; s++)
    {
        if (*s < L'0' || *s > L'9')
        {
            return 0;
        }
        any = 1;
    }
    return any;
}

/* (Windows' Cvr_FilterCollect and CvrFilt_FillValues: a column of whole numbers is typed) */
char **EeUiCvr_FilterValues(const EeUiCvr *c, uint32_t col, uint32_t *n)
{
    wchar_t **vals = NULL;
    uint32_t nv = 0, i;
    int numeric, ok = 1;
    char **out;
    if (n != NULL)
    {
        *n = 0;
    }
    if (c == NULL || n == NULL ||
        !EeCvr_CollectColumnValues(&c->table, col, EE_FILTER_MAX_DISTINCT, &vals, &nv))
    {
        return NULL;
    }
    numeric = nv > 0;
    for (i = 0; i < nv && numeric; i++)
    {
        numeric = is_number(vals[i]);
    }
    out = numeric ? NULL : (char **)calloc(nv > 0 ? nv : 1, sizeof(char *));
    for (i = 0; i < nv; i++)
    {
        if (out != NULL && ok)
        {
            out[i] = utf8_of(vals[i]);
            ok = out[i] != NULL;
        }
        free(vals[i]);
    }
    free(vals);
    if (out != NULL && !ok)
    {
        EeUiCvr_FreeValues(out, nv);
        return NULL; /* (out of memory: a value to type) */
    }
    *n = out != NULL ? nv : 0;
    return out;
}

void EeUiCvr_FreeValues(char **values, uint32_t n)
{
    uint32_t i;
    for (i = 0; values != NULL && i < n; i++)
    {
        free(values[i]);
    }
    free(values);
}

int EeUiCvr_RuleIsValid(const EeUiRule *rule, char *why, size_t whycap)
{
    if (why != NULL && whycap > 0)
    {
        why[0] = '\0';
    }
    if (rule == NULL || rule->value[0] == '\0')
    {
        if (why != NULL && whycap > 0)
        {
            StringCchCopyA(why, whycap, "Choose a value to filter on."); /* (Windows' words) */
        }
        return 0;
    }
    return 1;
}

static void to_engine_rule(const EeUiRule *r, EeFilterRule *out)
{
    memset(out, 0, sizeof(*out));
    out->column = r->column;
    out->relation = r->relation == EE_UI_REL_IS_NOT ? EeRel_IsNot : EeRel_Is;
    out->action = r->exclude ? EeFilt_Exclude : EeFilt_Include;
    out->enabled = r->enabled ? TRUE : FALSE;
    if (MultiByteToWideChar(CP_UTF8, 0, r->value, -1, out->value, EE_FILTER_VALUE_CCH) <= 0)
    {
        /* (too long: as much as fits) */
        wchar_t *w = wide_of(r->value);
        StringCchCopyW(out->value, EE_FILTER_VALUE_CCH, w != NULL ? w : L"");
        free(w);
    }
}

static void from_engine_rule(const EeFilterRule *r, EeUiRule *out)
{
    memset(out, 0, sizeof(*out));
    out->column = r->column;
    out->relation = r->relation == EeRel_IsNot ? EE_UI_REL_IS_NOT : EE_UI_REL_IS;
    out->exclude = r->action == EeFilt_Exclude;
    out->enabled = r->enabled != FALSE;
    utf8_into(r->value, out->value, sizeof(out->value));
}

int EeUiCvr_SetRules(EeUiCvr *c, const EeUiRule *rules, uint32_t n)
{
    uint32_t i;
    int ok = 1;
    if (c == NULL)
    {
        return 0;
    }
    EeFilter_Clear(&c->filters);
    for (i = 0; ok && rules != NULL && i < n; i++)
    {
        EeFilterRule e;
        if (rules[i].column >= c->table.ncols)
        {
            continue;
        }
        to_engine_rule(&rules[i], &e);
        ok = EeFilter_Add(&c->filters, &e) ? 1 : 0;
    }
    if (!ok)
    {
        EeFilter_Clear(&c->filters);
    }
    apply_filter(c);
    return ok && (!EeFilter_HasEnabled(&c->filters) || c->filt_active);
}

uint32_t EeUiCvr_RuleCount(const EeUiCvr *c)
{
    return c != NULL ? c->filters.count : 0;
}

int EeUiCvr_GetRule(const EeUiCvr *c, uint32_t i, EeUiRule *out)
{
    if (c == NULL || out == NULL || i >= c->filters.count)
    {
        return 0;
    }
    from_engine_rule(&c->filters.rules[i], out);
    return 1;
}

int EeUiCvr_IsFiltered(const EeUiCvr *c)
{
    return c != NULL && c->filt_active;
}

/* (Windows' FilterFile_Export: "<base name> Filter.filter.csv", the first file's name without
 * its extension, or "Cast Vote Record") */
void EeUiCvr_FilterFileName(const EeUiCvr *c, char *out, size_t cap)
{
    char base[256];
    char *dot;
    if (out == NULL || cap == 0)
    {
        return;
    }
    StringCchCopyA(base, sizeof(base), c != NULL && c->path != NULL ? leaf_of(c->path) : "");
    dot = strrchr(base, '.');
    if (dot != NULL)
    {
        *dot = '\0';
    }
    StringCchPrintfA(out, cap, "%s Filter.filter.csv", base[0] != '\0' ? base : "Cast Vote Record");
}

/* every column by title, as Windows' Filter window gives them to a saved filter (NULL when
 * out of memory) */
static EeFilterColumnRef *filter_columns(const EeUiCvr *c)
{
    uint32_t i;
    EeFilterColumnRef *cols =
        (EeFilterColumnRef *)calloc(c->table.ncols > 0 ? c->table.ncols : 1, sizeof(*cols));
    for (i = 0; cols != NULL && i < c->table.ncols; i++)
    {
        cols[i].column = i;
        cols[i].title = c->table.col_titles[i] != NULL ? c->table.col_titles[i] : L"";
    }
    return cols;
}

/* the engine's message, UTF-8, without its "\r" or a last line end */
static void message_utf8(const wchar_t *w, char *out, size_t cap)
{
    char *d;
    const char *p;
    if (out == NULL || cap == 0)
    {
        return;
    }
    utf8_into(w, out, cap);
    for (p = out, d = out; *p; p++)
    {
        if (*p != '\r')
        {
            *d++ = *p;
        }
    }
    while (d > out && d[-1] == '\n')
    {
        d--;
    }
    *d = '\0';
}

int EeUiCvr_SaveFilter(const EeUiCvr *c,
                       const char *path_utf8,
                       const EeUiRule *rules,
                       uint32_t n,
                       char delim,
                       char *err,
                       size_t errcap)
{
    EeFilterColumnRef *cols;
    EeFilterSet set;
    wchar_t *path, werr[256] = L"";
    uint32_t i;
    int ok = 1;
    if (err != NULL && errcap > 0)
    {
        err[0] = '\0';
    }
    if (n == 0 || rules == NULL)
    {
        StringCchCopyA(err, errcap, "There are no filter rules to export."); /* (Windows' words) */
        return 0;
    }
    if (c == NULL || path_utf8 == NULL || (path = wide_of(path_utf8)) == NULL)
    {
        StringCchCopyA(err, errcap, "Could not create the filter file.");
        return 0;
    }
    if ((cols = filter_columns(c)) == NULL)
    {
        free(path);
        StringCchCopyA(err, errcap, "Out of memory saving the filter.");
        return 0;
    }
    EeFilter_Init(&set);
    for (i = 0; ok && i < n; i++)
    {
        EeFilterRule e;
        to_engine_rule(&rules[i], &e);
        ok = EeFilter_Add(&set, &e) ? 1 : 0;
    }
    if (!ok)
    {
        StringCchCopyA(err, errcap, "Out of memory saving the filter.");
    }
    else if (!EeFilter_SaveFile(path,
                                &set,
                                cols,
                                c->table.ncols,
                                delim == '\t' ? L'\t' : L',',
                                werr,
                                256))
    {
        message_utf8(werr[0] ? werr : L"Could not write the filter file.", err, errcap);
        ok = 0;
    }
    EeFilter_Clear(&set);
    free(cols);
    free(path);
    return ok;
}

int EeUiCvr_LoadFilter(const EeUiCvr *c,
                       const char *path_utf8,
                       EeUiRule **rules,
                       uint32_t *n,
                       char *msg,
                       size_t msgcap,
                       char *detail,
                       size_t detailcap)
{
    EeFilterColumnRef *cols;
    EeFilterSet loaded;
    EeUiRule *out = NULL;
    wchar_t *path, werr[256] = L"", skipped[2048] = L"";
    uint32_t nskip = 0, i;
    BOOL read_ok;
    if (msg != NULL && msgcap > 0)
    {
        msg[0] = '\0';
    }
    if (detail != NULL && detailcap > 0)
    {
        detail[0] = '\0';
    }
    if (rules != NULL)
    {
        *rules = NULL;
    }
    if (n != NULL)
    {
        *n = 0;
    }
    if (c == NULL || path_utf8 == NULL || rules == NULL || n == NULL ||
        (path = wide_of(path_utf8)) == NULL)
    {
        StringCchCopyA(msg, msgcap, "Could not open the filter file.");
        return -1;
    }
    if ((cols = filter_columns(c)) == NULL)
    {
        free(path);
        StringCchCopyA(msg, msgcap, "Out of memory loading the filter.");
        return -1;
    }
    EeFilter_Init(&loaded);
    read_ok = EeFilter_LoadFile(path,
                                cols,
                                c->table.ncols,
                                EE_FILTER_REL_EQUALITY, /* (is / is not, as Windows' CVR filter) */
                                &loaded,
                                &nskip,
                                skipped,
                                2048,
                                werr,
                                256);
    free(cols);
    free(path);
    if (!read_ok)
    {
        message_utf8(werr[0] ? werr : L"Could not read the filter file.", msg, msgcap);
        return -1;
    }
    if (loaded.count == 0 && nskip == 0)
    {
        StringCchCopyA(msg, msgcap, "The file holds no filter rules.");
        EeFilter_Clear(&loaded);
        return 0;
    }
    if (loaded.count > 0 && (out = (EeUiRule *)calloc(loaded.count, sizeof(EeUiRule))) == NULL)
    {
        StringCchCopyA(msg, msgcap, "Out of memory loading the filter.");
        EeFilter_Clear(&loaded);
        return -1;
    }
    for (i = 0; i < loaded.count; i++)
    {
        from_engine_rule(&loaded.rules[i], &out[i]);
    }
    if (nskip > 0)
    {
        if (msg != NULL && msgcap > 0)
        {
            StringCchPrintfA(msg,
                             msgcap,
                             "Loaded %u rule%s. %u rule%s could not be used here:",
                             loaded.count,
                             loaded.count == 1 ? "" : "s",
                             nskip,
                             nskip == 1 ? "" : "s");
        }
        message_utf8(skipped, detail, detailcap);
    }
    *rules = out;
    *n = loaded.count;
    EeFilter_Clear(&loaded);
    return 1;
}

/* -------------------------------------------------------------------------- */
/* Self-test (--selftest-cvr)                                                 */
/* -------------------------------------------------------------------------- */

static double st_now(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
}

static void st_row(const EeUiCvr *c, uint32_t i, uint32_t maxcols)
{
    char cell[512];
    uint32_t col, nc = EeUiCvr_Columns(c) < maxcols ? EeUiCvr_Columns(c) : maxcols;
    printf("row %u:", i);
    for (col = 0; col < nc; col++)
    {
        printf(" %s%s", EeUiCvr_Cell(c, i, col, cell, sizeof(cell)), col + 1 < nc ? " |" : "");
    }
    printf("%s\n", nc < EeUiCvr_Columns(c) ? " | ..." : "");
}

static void st_first(const EeUiCvr *c, const char *what)
{
    char a[256], b[256], y[256], z[256];
    int asc, col = EeUiCvr_SortColumn(c, &asc);
    uint32_t last = EeUiCvr_Rows(c) > 0 ? EeUiCvr_Rows(c) - 1 : 0;
    printf("%s: sorted by %d, ascending %d: first [%s | %s], last [%s | %s]\n",
           what,
           col,
           asc,
           EeUiCvr_Cell(c, 0, 0, a, sizeof(a)),
           col >= 0 ? EeUiCvr_Cell(c, 0, (uint32_t)col, b, sizeof(b)) : "",
           EeUiCvr_Cell(c, last, 0, y, sizeof(y)),
           col >= 0 ? EeUiCvr_Cell(c, last, (uint32_t)col, z, sizeof(z)) : "");
}

static int st_progress(void *user, unsigned percent, int mode, unsigned n, unsigned total)
{
    int *last = (int *)user;
    (void)percent;
    if (mode != *last)
    {
        /* (each kind of progress once: what the progress window's second line says) */
        char text[96];
        EeUiCvr_ProgressText(mode, mode == EE_UI_CVR_LOADING ? 0 : n, total, text, sizeof(text));
        fprintf(stderr, "progress: %s\n", text);
        *last = mode;
    }
    return 1;
}

static void st_rule(EeUiRule *r, uint32_t column, int relation, const char *value, int exclude)
{
    memset(r, 0, sizeof(*r));
    r->column = column;
    r->relation = relation;
    r->exclude = exclude;
    r->enabled = 1;
    StringCchCopyA(r->value, sizeof(r->value), value);
}

static void st_set(EeUiCvr *c, const char *what, const EeUiRule *rules, uint32_t n, uint32_t rows)
{
    double t0 = st_now();
    int ok = EeUiCvr_SetRules(c, rules, n);
    uint32_t i;
    fprintf(stderr, "time: filter %s %.3f s\n", what, st_now() - t0);
    printf("filter %s: ok %d, filtered %d, %u rows\n",
           what,
           ok,
           EeUiCvr_IsFiltered(c),
           EeUiCvr_Rows(c));
    printf("status: %s\n", EeUiCvr_StatusText(c));
    for (i = 0; i < EeUiCvr_Rows(c) && i < rows; i++)
    {
        st_row(c, i, 12);
    }
}

/* the Filter window's values, rules (alternatives, all applying, excludes, is not, a rule off,
 * any case), a sort while filtered, Copy, a saved filter */
static void st_filter(EeUiCvr *c)
{
    EeUiRule rules[6], *loaded = NULL;
    uint32_t col, i, n = 0, nl = 0, first_list = UINT32_MAX, rows[2];
    char path[256], name[300], err[256], msg[256], detail[1024], first_value[256] = "";
    char *copy;
    double t0;
    for (col = 0; col < EeUiCvr_Columns(c) && col < 12; col++)
    {
        char **vals;
        t0 = st_now();
        vals = EeUiCvr_FilterValues(c, col, &n);
        fprintf(stderr, "time: filter values of column %u %.3f s\n", col, st_now() - t0);
        printf("filter column %u: %s:", col, EeUiCvr_ColumnTitle(c, col));
        if (vals == NULL)
        {
            printf(" (typed)\n");
            continue;
        }
        for (i = 0; i < n && i < 12; i++)
        {
            printf(" %s%s", vals[i], i + 1 < n && i + 1 < 12 ? " |" : "");
        }
        printf("%s (%u)\n", n > 12 ? " ..." : "", n);
        if (first_list == UINT32_MAX && n > 0)
        {
            first_list = col;
            StringCchCopyA(first_value, sizeof(first_value), vals[0]);
        }
        EeUiCvr_FreeValues(vals, n);
    }
    st_rule(&rules[0], 3, EE_UI_REL_IS, "", 0);
    printf("rule without a value: %d %s\n", EeUiCvr_RuleIsValid(&rules[0], err, sizeof(err)), err);
    /* any CVR: the first column with values to choose from, its first value */
    if (first_list != UINT32_MAX)
    {
        st_rule(&rules[0], first_list, EE_UI_REL_IS, first_value, 0);
        printf("first value: column %u is \"%s\"\n", first_list, first_value);
        st_set(c, "first value", rules, 1, 3);
        st_rule(&rules[0], first_list, EE_UI_REL_IS_NOT, first_value, 0);
        st_set(c, "not first value", rules, 1, 3);
    }
    /* the sample's: precinct 101 or 102 (typed: a column of whole numbers), and Governor */
    st_rule(&rules[0], 1, EE_UI_REL_IS, "101", 0);
    st_set(c, "precinct is 101", rules, 1, 12);
    st_rule(&rules[1], 1, EE_UI_REL_IS, "102", 0);
    st_rule(&rules[2], 3, EE_UI_REL_IS, "ann lee", 0); /* (any case) */
    st_set(c, "precinct 101 or 102, governor ann lee", rules, 3, 12);
    st_rule(&rules[0], 3, EE_UI_REL_IS, "overvote", 1);
    st_rule(&rules[1], 7, EE_UI_REL_IS_NOT, "Gus Hall", 0);
    st_rule(&rules[2], 1, EE_UI_REL_IS, "103", 1);
    rules[2].enabled = 0; /* (off: counts for nothing) */
    st_set(c, "not governor overvote, judge is not Gus Hall, a rule off", rules, 3, 12);
    /* a heading click while filtered: the filter's rows in the new order */
    EeUiCvr_ClickHeading(c, 0);
    if (EeUiCvr_SortColumn(c, NULL) == 0)
    {
        int asc;
        EeUiCvr_SortColumn(c, &asc);
        if (asc)
        {
            EeUiCvr_ClickHeading(c, 0); /* (Z to A) */
        }
    }
    printf("filtered sort: %u rows\n", EeUiCvr_Rows(c));
    st_first(c, "sort");
    for (i = 0; i < EeUiCvr_Rows(c) && i < 12; i++)
    {
        st_row(c, i, 12);
    }
    rows[0] = 0;
    rows[1] = EeUiCvr_Rows(c) > 0 ? EeUiCvr_Rows(c) - 1 : 0;
    copy = EeUiCvr_Rows(c) > 0 ? EeUiCvr_CopyText(c, rows, 2) : NULL;
    printf("filtered copy: %u bytes\n", copy != NULL ? (unsigned)strlen(copy) : 0u);
    free(copy);
    for (i = 0; i < EeUiCvr_RuleCount(c); i++)
    {
        EeUiRule g;
        EeUiCvr_GetRule(c, i, &g);
        printf("rule %u: column %u, relation %d, exclude %d, enabled %d, \"%s\"\n",
               i,
               g.column,
               g.relation,
               g.exclude,
               g.enabled,
               g.value);
    }
    /* Export Filter... and Load Filter... */
    EeUiCvr_FilterFileName(c, name, sizeof(name));
    printf("filter file name: %s\n", name);
    StringCchPrintfA(path, sizeof(path), "/tmp/ee_cvr_selftest_%ld.filter.csv", (long)getpid());
    printf("save filter: %d %s\n",
           EeUiCvr_SaveFilter(c, path, rules, 3, ',', err, sizeof(err)),
           err);
    printf("load filter: %d %s",
           EeUiCvr_LoadFilter(c, path, &loaded, &nl, msg, sizeof(msg), detail, sizeof(detail)),
           msg);
    printf(", %u rules\n", nl);
    for (i = 0; i < nl; i++)
    {
        printf("loaded rule %u: column %u, relation %d, exclude %d, enabled %d, \"%s\"\n",
               i,
               loaded[i].column,
               loaded[i].relation,
               loaded[i].exclude,
               loaded[i].enabled,
               loaded[i].value);
    }
    free(loaded);
    loaded = NULL;
    /* a saved filter with rules a CVR cannot use: a results column, a "contains" rule */
    {
        FILE *f = fopen(path, "wb");
        if (f != NULL)
        {
            fputs("Column,Relation,Value,Action,Enabled\r\nGovernor,is,Ben Ortiz,Include,Yes\r\n"
                  "Contest,is,Governor,Include,Yes\r\nCounty Judge,contains,Hal,Include,Yes\r\n",
                  f);
            fclose(f);
        }
    }
    printf("load other filter: %d %s",
           EeUiCvr_LoadFilter(c, path, &loaded, &nl, msg, sizeof(msg), detail, sizeof(detail)),
           msg);
    printf(", %u rules\n%s\n", nl, detail);
    free(loaded);
    remove(path);
    printf("save no rules: %d %s\n",
           EeUiCvr_SaveFilter(c, path, rules, 0, ',', err, sizeof(err)),
           err);
    st_set(c, "reset", NULL, 0, 0);
}

int EeUiCvr_SelfTest(const char *const *paths_utf8, uint32_t n)
{
    EeUiCvr *c = NULL;
    char err[600], text[96];
    int last = -1, st;
    uint32_t i, col, rows[4], ncopy, contest;
    double t0 = st_now();
    char *copy;
    st = EeUiCvr_Load(paths_utf8, n, st_progress, &last, NULL, &c, err, sizeof(err));
    fprintf(stderr, "time: load %.2f s\n", st_now() - t0);
    if (st != EE_UI_CVR_OK)
    {
        printf("cvr: load failed: %s\n", err);
        return 1;
    }
    printf("cvr: %u files, \"%s\"\n", n, EeUiCvr_WindowTitle(c));
    printf("note: %s\n", EeUiCvr_LoadNote(c) != NULL ? EeUiCvr_LoadNote(c) : "(none)");
    printf("status: %s\n", EeUiCvr_StatusText(c));
    printf("key columns: %u\n", EeUiCvr_KeyColumns(c));
    printf("columns:");
    for (col = 0; col < EeUiCvr_Columns(c) && col < 40; col++)
    {
        printf(" %s(%d)%s",
               EeUiCvr_ColumnTitle(c, col),
               EeUiCvr_ColumnWidth(c, col),
               col + 1 < EeUiCvr_Columns(c) ? " |" : "");
    }
    printf("%s\n", EeUiCvr_Columns(c) > 40 ? " ..." : "");
    printf("rows: %u\n", EeUiCvr_Rows(c));
    for (i = 0; i < EeUiCvr_Rows(c) && i < 12; i++)
    {
        st_row(c, i, 12);
    }
    /* the progress window's words */
    EeUiCvr_ProgressText(EE_UI_CVR_LOADING, 1, 0, text, sizeof(text));
    printf("progress text: %s", text);
    EeUiCvr_ProgressText(EE_UI_CVR_LOADING, 250, 0, text, sizeof(text));
    printf(" | %s", text);
    EeUiCvr_ProgressText(EE_UI_CVR_SCANNING, 0, 0, text, sizeof(text));
    printf(" | %s", text);
    EeUiCvr_ProgressText(EE_UI_CVR_OCR, 3, 40, text, sizeof(text));
    printf(" | %s\n", text);
    /* heading clicks: the first column twice (A to Z, then Z to A), then the first contest */
    t0 = st_now();
    EeUiCvr_ClickHeading(c, 0);
    fprintf(stderr, "time: sort %u rows %.3f s\n", EeUiCvr_Rows(c), st_now() - t0);
    st_first(c, "sort");
    EeUiCvr_ClickHeading(c, 0);
    st_first(c, "sort");
    contest = EeUiCvr_KeyColumns(c) < EeUiCvr_Columns(c) ? EeUiCvr_KeyColumns(c) : 0;
    t0 = st_now();
    EeUiCvr_ClickHeading(c, contest);
    fprintf(stderr, "time: contest sort %u rows %.3f s\n", EeUiCvr_Rows(c), st_now() - t0);
    st_first(c, "sort");
    for (i = 0; i < EeUiCvr_Rows(c) && i < 6; i++)
    {
        st_row(c, i, 12);
    }
    /* Copy: the first rows shown and the last one */
    ncopy = 0;
    for (i = 0; i < 3 && i < EeUiCvr_Rows(c); i++)
    {
        rows[ncopy++] = i;
    }
    if (EeUiCvr_Rows(c) > 3)
    {
        rows[ncopy++] = EeUiCvr_Rows(c) - 1;
    }
    copy = EeUiCvr_CopyText(c, rows, ncopy);
    if (copy != NULL && strlen(copy) > 2000)
    {
        /* (real files: the length and the first line) */
        char *eol = strstr(copy, "\r\n");
        printf("copy: %u rows, %u bytes, first line %u bytes\n",
               ncopy,
               (unsigned)strlen(copy),
               eol != NULL ? (unsigned)(eol - copy) : 0u);
    }
    else
    {
        char *p;
        for (p = copy; p != NULL && *p; p++)
        {
            if (*p == '\r')
            {
                *p = '~'; /* (CR LF shown as ~) */
            }
        }
        printf("copy:\n%s", copy != NULL ? copy : "(none)\n");
    }
    free(copy);
    st_filter(c);
    EeUiCvr_Free(c);
    return 0;
}
