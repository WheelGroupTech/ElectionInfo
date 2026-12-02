/**
 * @file ee_ui_cvr.c
 * @brief The CVR window's data for macOS and Linux (see ee_ui_cvr.h): loading, columns, cells,
 *        sorting, status line, Copy, the filter, the reports, the exports and the tabulation
 *        a Compare with results uses, as Windows' main.c builds them (CvrLoadThreadProc,
 *        App_BeginOpenCvr, App_CreateCvrWindow, CvrWndProc, Cvr_UpdateStatus,
 *        Cvr_CopySelected, Cvr_ApplyFilter, App_ShowCvrFilter, App_ExportCvrWindow,
 *        App_ExportReportModel, Cvr_BuildResults).
 */
#include "ee_ui_cvr.h"
#include "ee_cvr.h"
#include "ee_ui_bridge.h"
#include "filter.h"
#include "settings.h"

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
    int rep_avail[EE_UI_CVRREP_COUNT];    /* the value reports offered */
    uint32_t rep_col[EE_UI_CVRREP_COUNT]; /* and their columns */
    uint32_t rcv_count;                   /* ranked-choice contests (Windows' cw->rcv_count) */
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

static void find_reports(EeUiCvr *c); /* (Reports) */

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
    find_reports(c);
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
/* Export (Windows' App_ExportCvrWindow, App_ExportReportModel and             */
/* App_WriteExportUtf8)                                                        */
/* -------------------------------------------------------------------------- */

static void set_msg(char *err, size_t errcap, const char *msg)
{
    if (err != NULL && errcap > 0)
    {
        StringCchCopyA(err, errcap, msg);
    }
}

/* the first file's name without its extension (Windows' App_BaseNameNoExt) */
static void base_name(const EeUiCvr *c, char *out, size_t cap)
{
    char *dot;
    StringCchCopyA(out, cap, c != NULL && c->path != NULL ? leaf_of(c->path) : "");
    dot = strrchr(out, '.');
    if (dot != NULL)
    {
        *dot = '\0';
    }
}

/* the export's bytes to @p path_utf8, a UTF-8 BOM first, with Windows' messages; 0 on
 * failure */
static int write_export(const char *path_utf8,
                        const char *data,
                        size_t len,
                        char *err,
                        size_t errcap)
{
    static const unsigned char bom[3] = {0xEF, 0xBB, 0xBF};
    FILE *f = fopen(path_utf8, "wb");
    int ok;
    if (f == NULL)
    {
        set_msg(err, errcap, "Could not create the export file.");
        return 0;
    }
    ok = fwrite(bom, 1, sizeof(bom), f) == sizeof(bom) &&
         (len == 0 || fwrite(data, 1, len, f) == len);
    if (fclose(f) != 0)
    {
        ok = 0;
    }
    if (!ok)
    {
        set_msg(err, errcap, "Could not write the export file.");
        remove(path_utf8);
    }
    return ok;
}

void EeUiCvr_ExportName(const EeUiCvr *c, int selection, char *out, size_t cap)
{
    char base[256];
    if (out == NULL || cap == 0)
    {
        return;
    }
    base_name(c, base, sizeof(base));
    StringCchPrintfA(out,
                     cap,
                     "%s%s.csv",
                     base,
                     selection                     ? "-Selected_Records"
                     : c != NULL && c->filt_active ? "-Filtered_Records"
                                                   : "-All_Records");
}

long EeUiCvr_Export(const EeUiCvr *c,
                    const char *path_utf8,
                    const uint32_t *rows,
                    uint32_t n,
                    char delim,
                    char *err,
                    size_t errcap)
{
    uint32_t *phys, i, shown, count, k = 0;
    char *text = NULL;
    size_t len = 0;
    set_msg(err, errcap, "");
    if (c == NULL || path_utf8 == NULL)
    {
        return -1;
    }
    shown = EeUiCvr_Rows(c);
    count = rows != NULL ? n : shown;
    phys = (uint32_t *)malloc((count > 0 ? count : 1) * sizeof(uint32_t));
    if (phys == NULL)
    {
        set_msg(err, errcap, "Out of memory building the export.");
        return -1;
    }
    for (i = 0; i < count; i++)
    {
        /* (the shown rows' records, in the order shown) */
        uint32_t d = rows != NULL ? rows[i] : i;
        if (d < shown)
        {
            phys[k++] = c->filt_active ? c->disp[d] : c->table.view_index[d];
        }
    }
    if (!EeCvr_FormatDelimitedUtf8(&c->table,
                                   phys,
                                   k,
                                   delim == '\t' ? '\t' : ',',
                                   TRUE,
                                   &text,
                                   &len))
    {
        free(phys);
        set_msg(err, errcap, "Out of memory building the export.");
        return -1;
    }
    free(phys);
    if (!write_export(path_utf8, text != NULL ? text : "", len, err, errcap))
    {
        free(text);
        return -1;
    }
    free(text);
    return (long)k;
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
    if (out == NULL || cap == 0)
    {
        return;
    }
    base_name(c, base, sizeof(base));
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
/* Reports (Windows' Reports menu: Tabulate All / Filtered CVR Votes, the     */
/* value reports; Edit > Options...)                                          */
/* -------------------------------------------------------------------------- */

struct EeUiCvrReport
{
    int kind;                /* EE_UI_CVRREP_* */
    int filtered;            /* a tabulation of the filter's records */
    char *title;             /* the window's title */
    char status[160];
    EeCvrTally *tally;       /* a tabulation's rows */
    EeCvrValueCount *values; /* a value report's rows, in the sort order */
    uint32_t count;
    uint32_t column;         /* a value report's column of the CVR */
    int numeric;             /* every value a run of digits: sorted as numbers */
    int sort_col;            /* 0 the value, 1 the count */
    int sort_asc;
    EeRcvResult *rcv;        /* the ranked-choice rounds: a result per contest */
    uint32_t nrcv;
    uint32_t *row_res;       /* their rows: the contest */
    int32_t *row_kind;       /* and the candidate (>= 0) or the total (RCVROW_*) */
    uint32_t max_rounds;     /* the round columns */
    char base[256];          /* the CVR's first file's name without its extension (exports) */
};

/* (Windows' Cvr_ReportColumnTitle) */
static const wchar_t *const k_report_labels[EE_UI_CVRREP_COUNT] =
    {L"Batch", L"Precinct", L"Ballot Style", L"Polling Place", L"Device Serial", L"Voting Type"};

/* (Windows' Reports menu) */
static const char *const k_report_menu[EE_UI_CVRREP_COUNT] = {
    "Display Batch Report\xE2\x80\xA6",
    "Display Precinct Report\xE2\x80\xA6",
    "Display Ballot Style Report\xE2\x80\xA6",
    "Display Polling Place Report\xE2\x80\xA6",
    "Display Device Serial Report\xE2\x80\xA6",
    "Display Voting Type Report\xE2\x80\xA6"};

/* (Windows' Cvr_FindReportColumn: Hart's "Batch Number"; Dominion's Precinct Portion, Ballot
 * Type and Counting Group) */
static int find_report_column(const EeCvrTable *t, int kind, uint32_t *col)
{
    if (EeCvr_FindColumnByTitle(t, k_report_labels[kind], col))
    {
        return 1;
    }
    switch (kind)
    {
        case EE_UI_CVRREP_BATCH:
            return EeCvr_FindColumnByTitle(t, L"Batch Number", col);
        case EE_UI_CVRREP_PRECINCT:
            return EeCvr_FindColumnByTitle(t, L"Precinct Portion", col);
        case EE_UI_CVRREP_BALLOTSTYLE:
            return EeCvr_FindColumnByTitle(t, L"Ballot Type", col);
        case EE_UI_CVRREP_VOTINGTYPE:
            return EeCvr_FindColumnByTitle(t, L"Counting Group", col);
        default:
            return 0;
    }
}

/* (Windows' App_CreateCvrWindow: which value reports the menu offers, once) */
static void find_reports(EeUiCvr *c)
{
    int k;
    for (k = 0; k < EE_UI_CVRREP_COUNT; k++)
    {
        uint32_t col = 0;
        c->rep_avail[k] =
            find_report_column(&c->table, k, &col) && EeCvr_ColumnHasReportableData(&c->table, col);
        c->rep_col[k] = col;
    }
    c->rcv_count = EeCvr_FindRcvContests(&c->table, NULL, 0);
}

void EeUiCvrOptions_Load(EeUiCvrOptions *out)
{
    EeSettings s;
    if (out == NULL)
    {
        return;
    }
    EeSettings_Load(&s); /* (Windows' defaults for any value never saved) */
    out->merge_writeins = s.cvr_merge_writeins ? 1 : 0;
    out->party_first =
        s.cvr_tab_party_first == EE_TAB_PARTY_DEM ? EE_UI_PARTY_DEM : EE_UI_PARTY_REP;
}

int EeUiCvrOptions_Save(const EeUiCvrOptions *in)
{
    EeSettings s;
    if (in == NULL)
    {
        return 0;
    }
    EeSettings_Load(&s); /* (the settings other windows keep stay as they are) */
    s.cvr_merge_writeins = in->merge_writeins ? TRUE : FALSE;
    s.cvr_tab_party_first =
        in->party_first == EE_UI_PARTY_DEM ? EE_TAB_PARTY_DEM : EE_TAB_PARTY_REP;
    return EeSettings_Save(&s) ? 1 : 0;
}

const char *EeUiCvr_ReportMenuText(int kind)
{
    return kind >= 0 && kind < EE_UI_CVRREP_COUNT ? k_report_menu[kind] : "";
}

int EeUiCvr_ReportAvailable(const EeUiCvr *c, int kind)
{
    return c != NULL && kind >= 0 && kind < EE_UI_CVRREP_COUNT && c->rep_avail[kind];
}

void EeUiCvrReport_Free(EeUiCvrReport *r)
{
    if (r == NULL)
    {
        return;
    }
    if (r->tally != NULL)
    {
        EeCvr_FreeTally(r->tally, r->count);
    }
    if (r->values != NULL)
    {
        EeCvr_FreeColumnCounts(r->values, r->count);
    }
    if (r->rcv != NULL)
    {
        uint32_t i;
        for (i = 0; i < r->nrcv; i++)
        {
            EeCvr_FreeRcvResult(&r->rcv[i]);
        }
        free(r->rcv);
    }
    free(r->row_res);
    free(r->row_kind);
    free(r->title);
    free(r);
}

/* (Windows' Cvr_TabulateReport, Cvr_ReportTitle, App_ShowCvrReport and App_RefreshCvrReport) */
EeUiCvrReport *EeUiCvr_Tabulate(const EeUiCvr *c,
                                int filtered,
                                const EeUiCvrOptions *o,
                                int refresh,
                                char *err,
                                size_t errcap)
{
    EeUiCvrReport *r;
    EeCvrTally *items = NULL;
    uint32_t n = 0;
    BOOL merge = o == NULL || o->merge_writeins ? TRUE : FALSE, ok;
    char title[700];
    if (err != NULL && errcap > 0)
    {
        err[0] = '\0';
    }
    if (c == NULL || c->table.nrows == 0 || c->table.ncols <= c->table.frozen_count)
    {
        StringCchCopyA(err, errcap, "There are no contest columns to tabulate.");
        return NULL;
    }
    if (filtered && c->filt_active)
    {
        ok = EeCvr_TabulateRows(&c->table, c->disp, c->disp_count, merge, &items, &n);
    }
    else
    {
        ok = EeCvr_Tabulate(&c->table, merge, &items, &n);
    }
    r = ok ? (EeUiCvrReport *)calloc(1, sizeof(EeUiCvrReport)) : NULL;
    if (r == NULL)
    {
        if (ok)
        {
            EeCvr_FreeTally(items, n);
        }
        StringCchCopyA(err, errcap, "Out of memory while tabulating the Cast Vote Records.");
        return NULL;
    }
    EeCvr_ReorderTallyByParty(items,
                              n,
                              o != NULL && o->party_first == EE_UI_PARTY_DEM ? EE_TAB_PARTY_DEM
                                                                             : EE_TAB_PARTY_REP);
    r->kind = EE_UI_CVRREP_TABULATION;
    r->filtered = filtered != 0;
    base_name(c, r->base, sizeof(r->base));
    r->tally = items;
    r->count = n;
    r->sort_col = -1;
    r->sort_asc = 1;
    if (n == 0 && !refresh)
    {
        EeUiCvrReport_Free(r);
        StringCchCopyA(err, errcap, "No selections were found to tabulate.");
        return NULL;
    }
    snprintf(title,
             sizeof(title),
             filtered ? "CVR Tabulation (Filtered) \xE2\x80\x94 %s"
                      : "CVR Tabulation \xE2\x80\x94 %s",
             c->title != NULL ? c->title : "");
    r->title = dup_utf8(title);
    if (r->title == NULL)
    {
        EeUiCvrReport_Free(r);
        StringCchCopyA(err, errcap, "Out of memory while tabulating the Cast Vote Records.");
        return NULL;
    }
    snprintf(r->status, sizeof(r->status), "%u rows \xE2\x80\x94 right-click to copy", n);
    return r;
}

/* (Windows' cvr_vreport_sort_cmp; ties by the exact text, so the order is the same on every
 * platform) */
static int value_cmp(void *ctx, const void *a, const void *b)
{
    const EeUiCvrReport *r = (const EeUiCvrReport *)ctx;
    const EeCvrValueCount *pa = (const EeCvrValueCount *)a;
    const EeCvrValueCount *pb = (const EeCvrValueCount *)b;
    const wchar_t *va = pa->value != NULL ? pa->value : L"";
    const wchar_t *vb = pb->value != NULL ? pb->value : L"";
    int c;
    if (r->sort_col == 1)
    {
        c = pa->count < pb->count ? -1 : pa->count > pb->count ? 1 : 0;
    }
    else if (r->numeric)
    {
        unsigned long na = wcstoul(va, NULL, 10), nb = wcstoul(vb, NULL, 10);
        c = na < nb ? -1 : na > nb ? 1 : 0;
    }
    else
    {
        c = 0;
    }
    if (c == 0)
    {
        c = _wcsicmp(va, vb);
    }
    if (c == 0)
    {
        c = wcscmp(va, vb);
    }
    return r->sort_asc ? c : -c;
}

static void sort_values(EeUiCvrReport *r)
{
    if (r->values != NULL && r->count > 1)
    {
        qsort_s(r->values, r->count, sizeof(EeCvrValueCount), value_cmp, r);
    }
}

/* (Windows' App_ShowCvrValueReport) */
EeUiCvrReport *EeUiCvr_ValueReport(const EeUiCvr *c, int kind, char *err, size_t errcap)
{
    EeUiCvrReport *r;
    EeCvrValueCount *items = NULL;
    uint32_t count = 0, blank = 0, i;
    char label[64], base[600], title[700], *suffix;
    int numeric;
    if (err != NULL && errcap > 0)
    {
        err[0] = '\0';
    }
    if (!EeUiCvr_ReportAvailable(c, kind))
    {
        return NULL; /* (the menu item is grayed) */
    }
    utf8_into(k_report_labels[kind], label, sizeof(label));
    if (!EeCvr_CollectColumnCounts(&c->table, c->rep_col[kind], &items, &count, &blank))
    {
        StringCchCopyA(err, errcap, "Out of memory while building the report.");
        return NULL;
    }
    if (count == 0)
    {
        EeCvr_FreeColumnCounts(items, count);
        StringCchPrintfA(err, errcap, "No %s information available.", label);
        return NULL;
    }
    if (blank > 0)
    {
        /* a "(blank)" row for the records with no value in the column */
        EeCvrValueCount *grown =
            (EeCvrValueCount *)realloc(items, ((size_t)count + 1) * sizeof(EeCvrValueCount));
        wchar_t *empty = grown != NULL ? (wchar_t *)calloc(1, sizeof(wchar_t)) : NULL;
        if (grown != NULL)
        {
            items = grown;
        }
        if (empty != NULL)
        {
            items[count].value = empty;
            items[count].count = blank;
            count++;
        }
    }
    numeric = 1; /* (every non-blank value a run of digits) */
    for (i = 0; i < count && numeric; i++)
    {
        const wchar_t *v = items[i].value;
        for (; v != NULL && *v != L'\0' && numeric; v++)
        {
            numeric = *v >= L'0' && *v <= L'9';
        }
    }
    r = (EeUiCvrReport *)calloc(1, sizeof(EeUiCvrReport));
    if (r == NULL)
    {
        EeCvr_FreeColumnCounts(items, count);
        StringCchCopyA(err, errcap, "Out of memory while building the report.");
        return NULL;
    }
    r->kind = kind;
    base_name(c, r->base, sizeof(r->base));
    r->values = items;
    r->count = count;
    r->column = c->rep_col[kind];
    r->numeric = numeric;
    r->sort_col = 0;
    r->sort_asc = 1;
    sort_values(r); /* (by the value, A to Z) */
    /* "<label> Report - <the CVR window's title without " — Cast Vote Records">" */
    StringCchCopyA(base, sizeof(base), c->title != NULL ? c->title : "");
    suffix = strstr(base, " \xE2\x80\x94 Cast Vote Records");
    if (suffix != NULL)
    {
        *suffix = '\0';
    }
    if (base[0] != '\0')
    {
        snprintf(title, sizeof(title), "%s Report - %s", label, base);
    }
    else
    {
        snprintf(title, sizeof(title), "%s Report", label);
    }
    r->title = dup_utf8(title);
    if (r->title == NULL)
    {
        EeUiCvrReport_Free(r);
        StringCchCopyA(err, errcap, "Out of memory while building the report.");
        return NULL;
    }
    snprintf(r->status,
             sizeof(r->status),
             "%u rows \xE2\x80\x94 right-click to Copy or Include/Exclude",
             count);
    return r;
}

/* (Windows' RCVROW_*: after the candidates, these totals, as the official Dominion RCV
 * reports have them) */
enum
{
    RCVROW_CONTINUING = -1,
    RCVROW_BLANKS = -2,
    RCVROW_EXHAUSTED = -3,
    RCVROW_OVERVOTES = -4,
    RCVROW_NONTRANSFER = -5
};

#define RCV_FIXED_COLS 3 /* Contest, Candidate, Result, then Round 1..N */

uint32_t EeUiCvr_RcvContests(const EeUiCvr *c)
{
    return c != NULL ? c->rcv_count : 0;
}

/* (Windows' CvrRcv_Compute: the instant runoff of every ranked-choice contest, then the rows) */
EeUiCvrReport *EeUiCvr_TabulateRcv(const EeUiCvr *c, int filtered, char *err, size_t errcap)
{
    EeUiCvrReport *r;
    uint32_t n, *cols, i, total = 0;
    const uint32_t *rows = NULL;
    uint32_t nrows = 0;
    char title[700];
    int ok = 1;
    if (err != NULL && errcap > 0)
    {
        err[0] = '\0';
    }
    if (c == NULL || c->rcv_count == 0)
    {
        StringCchCopyA(err, errcap, "These Cast Vote Records have no ranked-choice contests.");
        return NULL;
    }
    n = EeCvr_FindRcvContests(&c->table, NULL, 0);
    if (filtered && c->filt_active)
    {
        rows = c->disp;
        nrows = c->disp_count;
    }
    r = (EeUiCvrReport *)calloc(1, sizeof(EeUiCvrReport));
    cols = (uint32_t *)malloc((n > 0 ? n : 1) * sizeof(uint32_t));
    if (r != NULL)
    {
        r->kind = EE_UI_CVRREP_RCV;
        base_name(c, r->base, sizeof(r->base));
        r->filtered = filtered != 0;
        r->sort_col = -1;
        r->sort_asc = 1;
        r->rcv = (EeRcvResult *)calloc(n > 0 ? n : 1, sizeof(EeRcvResult));
    }
    ok = r != NULL && cols != NULL && r->rcv != NULL;
    if (ok)
    {
        EeCvr_FindRcvContests(&c->table, cols, n);
    }
    for (i = 0; ok && i < n; i++)
    {
        EeRcvResult *res = &r->rcv[i];
        ok = EeCvr_TabulateRcv(&c->table, cols[i], rows, rows != NULL ? nrows : 0, res) ? 1 : 0;
        if (ok)
        {
            r->nrcv++;
            total += res->ncand + 5;
            if (res->nrounds > r->max_rounds)
            {
                r->max_rounds = res->nrounds;
            }
        }
    }
    free(cols);
    if (ok)
    {
        r->row_res = (uint32_t *)malloc((total > 0 ? total : 1) * sizeof(uint32_t));
        r->row_kind = (int32_t *)malloc((total > 0 ? total : 1) * sizeof(int32_t));
        ok = r->row_res != NULL && r->row_kind != NULL;
    }
    for (i = 0; ok && i < r->nrcv; i++)
    {
        uint32_t k;
        int32_t t;
        for (k = 0; k < r->rcv[i].ncand; k++)
        {
            r->row_res[r->count] = i;
            r->row_kind[r->count++] = (int32_t)k;
        }
        for (t = RCVROW_CONTINUING; t >= RCVROW_NONTRANSFER; t--)
        {
            r->row_res[r->count] = i;
            r->row_kind[r->count++] = t;
        }
    }
    if (ok)
    {
        snprintf(title,
                 sizeof(title),
                 filtered ? "RCV Tabulation (Filtered) \xE2\x80\x94 %s"
                          : "RCV Tabulation \xE2\x80\x94 %s",
                 c->title != NULL ? c->title : "");
        r->title = dup_utf8(title);
        ok = r->title != NULL;
    }
    if (!ok)
    {
        EeUiCvrReport_Free(r);
        StringCchCopyA(err, errcap, "Out of memory while tabulating the ranked-choice contests.");
        return NULL;
    }
    snprintf(
        r->status,
        sizeof(r->status),
        "%u ranked-choice contest%s \xE2\x80\x94 instant runoff, single elimination \xE2\x80\x94 "
        "right-click to copy",
        r->nrcv,
        r->nrcv == 1 ? "" : "s");
    return r;
}

/* (Windows' CvrRcv_CellText) */
static const char *rcv_cell(const EeUiCvrReport *r, uint32_t row, int col, char *buf, size_t cap)
{
    static const char *const totals[] = {"Continuing Ballots Total",
                                         "Blanks",
                                         "Exhausted",
                                         "Overvotes",
                                         "Non Transferable Total"};
    const EeRcvResult *res = &r->rcv[r->row_res[row]];
    int32_t kind = r->row_kind[row];
    uint32_t k, rnd, v;
    if (col == 0)
    {
        return utf8_into(res->contest, buf, cap);
    }
    if (col == 1)
    {
        if (kind >= 0)
        {
            return utf8_into(res->cand[kind], buf, cap);
        }
        StringCchCopyA(buf, cap, totals[-kind - 1]);
        return buf;
    }
    if (col == 2)
    {
        if (kind < 0)
        {
            return buf;
        }
        if (kind == res->winner)
        {
            if (res->majority_round > 0)
            {
                snprintf(buf, cap, "Winner (majority in round %u)", res->majority_round);
            }
            else
            {
                StringCchCopyA(buf, cap, "Winner");
            }
            return buf;
        }
        for (k = 0; k < res->nrounds; k++)
        {
            if (res->eliminated[k] == kind)
            {
                snprintf(buf,
                         cap,
                         res->elim_tie[k] ? "Eliminated round %u (tie)" : "Eliminated round %u",
                         k + 1);
                return buf;
            }
        }
        StringCchCopyA(buf, cap, "Runner-up");
        return buf;
    }
    rnd = (uint32_t)col - RCV_FIXED_COLS;
    if (rnd >= res->nrounds)
    {
        return buf;
    }
    if (kind >= 0)
    {
        for (k = 0; k < rnd; k++)
        {
            if (res->eliminated[k] == kind)
            {
                return buf; /* (blank after the round the candidate was eliminated) */
            }
        }
        v = res->votes[(size_t)rnd * res->ncand + (uint32_t)kind];
    }
    else if (kind == RCVROW_CONTINUING)
    {
        v = res->continuing[rnd];
    }
    else if (kind == RCVROW_BLANKS)
    {
        v = res->blanks[rnd];
    }
    else if (kind == RCVROW_EXHAUSTED)
    {
        v = res->exhausted[rnd];
    }
    else if (kind == RCVROW_OVERVOTES)
    {
        v = res->overvotes[rnd];
    }
    else
    {
        v = res->blanks[rnd] + res->exhausted[rnd] + res->overvotes[rnd];
    }
    snprintf(buf, cap, "%u", v);
    return buf;
}

int EeUiCvrReport_Kind(const EeUiCvrReport *r)
{
    return r != NULL ? r->kind : -1;
}

int EeUiCvrReport_IsFiltered(const EeUiCvrReport *r)
{
    return r != NULL && r->filtered;
}

const char *EeUiCvrReport_Title(const EeUiCvrReport *r)
{
    return r != NULL && r->title != NULL ? r->title : "";
}

int EeUiCvrReport_WindowWidth(const EeUiCvrReport *r)
{
    /* (Windows' sizes) */
    return r == NULL || r->kind < EE_UI_CVRREP_COUNT ? 440
           : r->kind == EE_UI_CVRREP_RCV             ? 1000
                                                     : 680;
}

uint32_t EeUiCvrReport_Rows(const EeUiCvrReport *r)
{
    return r != NULL ? r->count : 0;
}

int EeUiCvrReport_Columns(const EeUiCvrReport *r)
{
    return r == NULL                            ? 0
           : r->kind == EE_UI_CVRREP_RCV        ? RCV_FIXED_COLS + (int)r->max_rounds
           : r->kind == EE_UI_CVRREP_TABULATION ? 3
                                                : 2;
}

const char *EeUiCvrReport_ColumnTitle(const EeUiCvrReport *r, int col)
{
    static const char *const tab[3] = {"Contest", "Selection", "Votes"};
    static const char *const rcv[RCV_FIXED_COLS] = {"Contest", "Candidate", "Result"};
    static char rounds[64][16]; /* ("Round N": made once) */
    static const char *const labels[EE_UI_CVRREP_COUNT] =
        {"Batch", "Precinct", "Ballot Style", "Polling Place", "Device Serial", "Voting Type"};
    if (r == NULL || col < 0 || col >= EeUiCvrReport_Columns(r))
    {
        return "";
    }
    if (r->kind == EE_UI_CVRREP_TABULATION)
    {
        return tab[col];
    }
    if (r->kind == EE_UI_CVRREP_RCV)
    {
        if (col < RCV_FIXED_COLS)
        {
            return rcv[col];
        }
        if (col - RCV_FIXED_COLS < 64)
        {
            char *t = rounds[col - RCV_FIXED_COLS];
            if (t[0] == '\0')
            {
                snprintf(t, sizeof(rounds[0]), "Round %d", col - RCV_FIXED_COLS + 1);
            }
            return t;
        }
        return "Round";
    }
    return col == 0 ? labels[r->kind] : "Number of Ballot Records";
}

/* (Windows' CvrReport_Layout and CvrValueReport_Layout at the window's first width: the first
 * column takes what is left) */
int EeUiCvrReport_ColumnWidth(const EeUiCvrReport *r, int col)
{
    static const int tab[3] = {356, 213, 90};
    static const int value[2] = {249, 170};
    static const int rcv[RCV_FIXED_COLS] = {230, 210, 190}; /* (Windows' CvrRcv_BuildColumns) */
    if (r == NULL || col < 0 || col >= EeUiCvrReport_Columns(r))
    {
        return 0;
    }
    if (r->kind == EE_UI_CVRREP_RCV)
    {
        return col < RCV_FIXED_COLS ? rcv[col] : 78;
    }
    return r->kind == EE_UI_CVRREP_TABULATION ? tab[col] : value[col];
}

const char *EeUiCvrReport_ColumnFit(const EeUiCvrReport *r, int col)
{
    return r != NULL && r->kind == EE_UI_CVRREP_RCV && col == 2 ? "Winner (majority in round 99)"
                                                                : NULL;
}

int EeUiCvrReport_ColumnNumeric(const EeUiCvrReport *r, int col)
{
    if (r != NULL && r->kind == EE_UI_CVRREP_RCV)
    {
        return col >= RCV_FIXED_COLS;           /* (the rounds' counts, at the right) */
    }
    return col == EeUiCvrReport_Columns(r) - 1; /* (the count, at the right) */
}

const char *EeUiCvrReport_Cell(const EeUiCvrReport *r, uint32_t row, int col, char *buf, size_t cap)
{
    if (buf == NULL || cap == 0)
    {
        return "";
    }
    buf[0] = '\0';
    if (r == NULL || row >= r->count || col < 0 || col >= EeUiCvrReport_Columns(r))
    {
        return buf;
    }
    if (r->kind == EE_UI_CVRREP_RCV)
    {
        return rcv_cell(r, row, col, buf, cap);
    }
    if (r->kind == EE_UI_CVRREP_TABULATION)
    {
        if (col == 2)
        {
            snprintf(buf, cap, "%u", r->tally[row].count);
            return buf;
        }
        return utf8_into(col == 0 ? r->tally[row].contest : r->tally[row].selection, buf, cap);
    }
    if (col == 1)
    {
        snprintf(buf, cap, "%u", r->values[row].count);
        return buf;
    }
    /* (Windows' report_display_value) */
    if (r->values[row].value == NULL || r->values[row].value[0] == L'\0')
    {
        StringCchCopyA(buf, cap, "(blank)");
        return buf;
    }
    return utf8_into(r->values[row].value, buf, cap);
}

int EeUiCvrReport_Sortable(const EeUiCvrReport *r)
{
    return r != NULL && r->kind < EE_UI_CVRREP_COUNT; /* (a value report) */
}

/* (Windows' value report LVN_COLUMNCLICK: again turns it around, a new column A to Z) */
void EeUiCvrReport_ClickHeading(EeUiCvrReport *r, int col)
{
    if (!EeUiCvrReport_Sortable(r) || col < 0 || col > 1)
    {
        return;
    }
    if (col == r->sort_col)
    {
        r->sort_asc = !r->sort_asc;
    }
    else
    {
        r->sort_col = col;
        r->sort_asc = 1;
    }
    sort_values(r);
}

int EeUiCvrReport_SortColumn(const EeUiCvrReport *r, int *ascending)
{
    if (ascending != NULL)
    {
        *ascending = r != NULL ? r->sort_asc : 1;
    }
    return r != NULL ? r->sort_col : -1;
}

const char *EeUiCvrReport_StatusText(const EeUiCvrReport *r)
{
    return r != NULL ? r->status : "";
}

/* (Windows' CvrReport_CopySelected and CvrValueReport_CopySelected) */
char *EeUiCvrReport_CopyText(const EeUiCvrReport *r, const uint32_t *rows, uint32_t n)
{
    CBuf b = {NULL, 0, 0, 0};
    char cell[4096];
    uint32_t i;
    int col, nc = EeUiCvrReport_Columns(r);
    if (r == NULL || rows == NULL || n == 0)
    {
        return NULL;
    }
    for (i = 0; i < n; i++)
    {
        if (rows[i] >= r->count)
        {
            continue;
        }
        for (col = 0; col < nc; col++)
        {
            const char *s = EeUiCvrReport_Cell(r, rows[i], col, cell, sizeof(cell));
            cb_cat(&b, s, strlen(s));
            cb_cat(&b, col + 1 < nc ? "\t" : "\r\n", col + 1 < nc ? 1 : 2);
        }
    }
    if (b.failed)
    {
        free(b.p);
        return NULL;
    }
    return b.p;
}

/* (Windows' CvrValueReport_OnContextMenu: Include "<value>", at most 39 characters shown) */
void EeUiCvrReport_MenuText(const EeUiCvrReport *r,
                            uint32_t row,
                            int exclude,
                            char *out,
                            size_t cap)
{
    wchar_t shown[48];
    const wchar_t *v;
    char text[200];
    if (out == NULL || cap == 0)
    {
        return;
    }
    out[0] = '\0';
    if (!EeUiCvrReport_Sortable(r) || row >= r->count)
    {
        return;
    }
    v = r->values[row].value != NULL && r->values[row].value[0] != L'\0' ? r->values[row].value
                                                                         : L"(blank)";
    StringCchCopyW(shown, 48, v); /* (cut short to fit) */
    if (wcslen(v) >= 40)
    {
        shown[36] = L'.';
        shown[37] = L'.';
        shown[38] = L'.';
        shown[39] = L'\0';
    }
    utf8_into(shown, text, sizeof(text));
    snprintf(out, cap, exclude ? "Exclude \"%s\"" : "Include \"%s\"", text);
}

/* (Windows' CvrValueReport_FilterSelected: "<column> is <value>" for each row, a blank one
 * "is" nothing, in the CVR's filter, which is applied again) */
/* a field for an export, quoted when it holds the delimiter, a quote or a line break
 * (Windows' Utf8Export_AppendFieldW) */
static void export_field(CBuf *b, const char *s, char delim)
{
    const char *p;
    if (strchr(s, delim) == NULL && strpbrk(s, "\"\r\n") == NULL)
    {
        cb_cat(b, s, strlen(s));
        return;
    }
    cb_cat(b, "\"", 1);
    for (p = s; *p != '\0'; p++)
    {
        cb_cat(b, p, 1);
        if (*p == '"')
        {
            cb_cat(b, "\"", 1);
        }
    }
    cb_cat(b, "\"", 1);
}

/* (Windows' App_ExportCvrTabReport, App_ExportCvrValueReport and App_ExportCvrRcvReport) */
void EeUiCvrReport_ExportName(const EeUiCvrReport *r, int selection, char *out, size_t cap)
{
    static const char *const plural[EE_UI_CVRREP_COUNT] = {"Batches",
                                                           "Precincts",
                                                           "Ballot_Styles",
                                                           "Polling_Places",
                                                           "Device_Serials",
                                                           "Voting_Types"};
    const char *what;
    if (out == NULL || cap == 0)
    {
        return;
    }
    if (r == NULL)
    {
        out[0] = '\0';
        return;
    }
    what = r->kind == EE_UI_CVRREP_TABULATION             ? "Contests"
           : r->kind == EE_UI_CVRREP_RCV                  ? "RCV_Rounds"
           : r->kind >= 0 && r->kind < EE_UI_CVRREP_COUNT ? plural[r->kind]
                                                          : "Precincts";
    StringCchPrintfA(out, cap, "%s-%s_%s.csv", r->base, selection ? "Selected" : "All", what);
}

long EeUiCvrReport_Export(const EeUiCvrReport *r,
                          const char *path_utf8,
                          const uint32_t *rows,
                          uint32_t n,
                          char delim,
                          char *err,
                          size_t errcap)
{
    CBuf b = {NULL, 0, 0, 0};
    char cell[4096];
    uint32_t i, count, wrote = 0;
    int c, nc;
    set_msg(err, errcap, "");
    if (r == NULL || path_utf8 == NULL)
    {
        return -1;
    }
    delim = delim == '\t' ? '\t' : ',';
    nc = EeUiCvrReport_Columns(r);
    count = rows != NULL ? n : r->count;
    for (c = 0; c < nc; c++)
    {
        if (c > 0)
        {
            cb_cat(&b, &delim, 1);
        }
        export_field(&b, EeUiCvrReport_ColumnTitle(r, c), delim);
    }
    cb_cat(&b, "\r\n", 2);
    for (i = 0; i < count; i++)
    {
        uint32_t row = rows != NULL ? rows[i] : i;
        if (row >= r->count)
        {
            continue;
        }
        for (c = 0; c < nc; c++)
        {
            if (c > 0)
            {
                cb_cat(&b, &delim, 1);
            }
            export_field(&b, EeUiCvrReport_Cell(r, row, c, cell, sizeof(cell)), delim);
        }
        cb_cat(&b, "\r\n", 2);
        wrote++;
    }
    if (b.failed)
    {
        free(b.p);
        set_msg(err, errcap, "Out of memory building the export.");
        return -1;
    }
    if (!write_export(path_utf8, b.p != NULL ? b.p : "", b.len, err, errcap))
    {
        free(b.p);
        return -1;
    }
    free(b.p);
    return (long)wrote;
}

int EeUiCvr_ReportFilter(EeUiCvr *c,
                         const EeUiCvrReport *r,
                         const uint32_t *rows,
                         uint32_t n,
                         int exclude)
{
    uint32_t i;
    int added = 0, failed = 0;
    if (c == NULL || !EeUiCvrReport_Sortable(r) || rows == NULL)
    {
        return 0;
    }
    for (i = 0; i < n; i++)
    {
        EeFilterRule e;
        if (rows[i] >= r->count || r->values[rows[i]].value == NULL)
        {
            continue;
        }
        memset(&e, 0, sizeof(e));
        e.column = r->column;
        e.relation = EeRel_Is;
        e.action = exclude ? EeFilt_Exclude : EeFilt_Include;
        e.enabled = TRUE;
        StringCchCopyW(e.value, EE_FILTER_VALUE_CCH, r->values[rows[i]].value);
        if (EeFilter_Add(&c->filters, &e))
        {
            added++;
        }
        else
        {
            failed = 1;
        }
    }
    if (added > 0)
    {
        apply_filter(c);
    }
    return failed && added == 0 ? -1 : added;
}

/* -------------------------------------------------------------------------- */
/* Compare with a results window (Windows' Cvr_BuildResults and Cvr_Ballots;  */
/* the Compare itself is ee_ui_results.c's EeUiResults_CompareCvr)            */
/* -------------------------------------------------------------------------- */

int EeUiCvr_MultiCard(const EeUiCvr *c)
{
    return c != NULL && c->multi_card;
}

const EeCvrCardCounts *EeUiCvr_Cards(const EeUiCvr *c)
{
    return c != NULL ? &c->cards : NULL;
}

/* ballots among the rows (all when @p rows is NULL): the rows, or for a multi-card CVR the
 * first cards (EeCvr_CardCounts) */
static int64_t cvr_ballots(const EeUiCvr *c, const uint32_t *rows, uint32_t nrows)
{
    EeCvrCardCounts cc;
    if (!c->multi_card)
    {
        return rows != NULL ? (int64_t)nrows : (int64_t)c->table.nrows;
    }
    if (rows == NULL)
    {
        return (int64_t)c->cards.ballots;
    }
    return EeCvr_CardCounts(&c->table, rows, nrows, &cc) ? (int64_t)cc.ballots : EE_RES_UNKNOWN;
}

/* a precinct's records (Windows' CvrPrecinctGroup) */
typedef struct PrecinctGroup
{
    wchar_t *name;
    uint32_t *rows;
    uint32_t n, cap;
} PrecinctGroup;

static int grow_items(EeResultsTallyItem **items, size_t *cap, size_t need)
{
    if (need > *cap)
    {
        size_t nc = *cap ? *cap * 2 : 1024;
        EeResultsTallyItem *ni;
        while (nc < need)
        {
            nc *= 2;
        }
        ni = (EeResultsTallyItem *)realloc(*items, nc * sizeof(EeResultsTallyItem));
        if (ni == NULL)
        {
            return 0;
        }
        *items = ni;
        *cap = nc;
    }
    return 1;
}

static uint32_t name_hash(const wchar_t *s)
{
    uint32_t h = 2166136261u;
    for (; *s != L'\0'; s++)
    {
        h = (h ^ (uint32_t)*s) * 16777619u;
    }
    return h;
}

/* the records grouped by their precinct, in the order first seen (Windows' open-addressing hash
 * of the names) */
static int group_by_precinct(const EeUiCvr *c,
                             const uint32_t *rows,
                             uint32_t nrows,
                             PrecinctGroup **out,
                             size_t *nout)
{
    const EeCvrTable *t = &c->table;
    uint32_t pcol = c->rep_col[EE_UI_CVRREP_PRECINCT];
    PrecinctGroup *groups = NULL;
    size_t ngroups = 0, gcap = 0;
    uint32_t *slots = NULL; /* name -> group + 1 */
    uint32_t nslots = 0, r, g, s0;
    wchar_t cell[128];
    int ok = 1;
    for (r = 0; r < nrows && ok; r++)
    {
        uint32_t phys = rows != NULL ? rows[r] : r;
        cell[0] = L'\0';
        EeCvr_GetCellW(t, phys, pcol, cell, 128);
        if ((ngroups + 1) * 2 > nslots)
        {
            /* (made again at twice the size) */
            uint32_t ns = nslots ? nslots * 2 : 4096, k;
            uint32_t *nt = (uint32_t *)calloc(ns, sizeof(uint32_t));
            if (nt == NULL)
            {
                ok = 0;
                break;
            }
            for (k = 0; k < ngroups; k++)
            {
                for (s0 = name_hash(groups[k].name) & (ns - 1); nt[s0] != 0;
                     s0 = (s0 + 1) & (ns - 1))
                {
                }
                nt[s0] = k + 1;
            }
            free(slots);
            slots = nt;
            nslots = ns;
        }
        for (s0 = name_hash(cell) & (nslots - 1); slots[s0] != 0; s0 = (s0 + 1) & (nslots - 1))
        {
            if (wcscmp(groups[slots[s0] - 1].name, cell) == 0)
            {
                break;
            }
        }
        g = slots[s0] != 0 ? slots[s0] - 1 : (uint32_t)ngroups;
        if (g == ngroups)
        {
            size_t len = wcslen(cell);
            if (ngroups + 1 > gcap)
            {
                size_t nc = gcap ? gcap * 2 : 256;
                PrecinctGroup *ng = (PrecinctGroup *)realloc(groups, nc * sizeof(PrecinctGroup));
                if (ng == NULL)
                {
                    ok = 0;
                    break;
                }
                groups = ng;
                gcap = nc;
            }
            memset(&groups[ngroups], 0, sizeof(PrecinctGroup));
            groups[ngroups].name = (wchar_t *)malloc((len + 1) * sizeof(wchar_t));
            if (groups[ngroups].name == NULL)
            {
                ok = 0;
                break;
            }
            memcpy(groups[ngroups].name, cell, (len + 1) * sizeof(wchar_t));
            slots[s0] = (uint32_t)ngroups + 1;
            ngroups++;
        }
        if (groups[g].n + 1 > groups[g].cap)
        {
            uint32_t nc = groups[g].cap ? groups[g].cap * 2 : 64;
            uint32_t *nr = (uint32_t *)realloc(groups[g].rows, (size_t)nc * sizeof(uint32_t));
            if (nr == NULL)
            {
                ok = 0;
                break;
            }
            groups[g].rows = nr;
            groups[g].cap = nc;
        }
        groups[g].rows[groups[g].n++] = phys;
    }
    free(slots);
    *out = groups;
    *nout = ngroups;
    return ok;
}

BOOL EeUiCvr_BuildResults(const EeUiCvr *c,
                          int filtered,
                          int merge_writeins,
                          const EeResults *names,
                          EeResults *out)
{
    static const uint32_t none = 0; /* (a filter that shows no record) */
    const EeCvrTable *t;
    const uint32_t *rows;
    uint32_t nrows, i;
    int64_t ballots;
    BOOL merge = merge_writeins ? TRUE : FALSE, ok = TRUE;
    EeResultsTallyItem *items = NULL;
    size_t nitems = 0, cap = 0;
    if (c == NULL || out == NULL)
    {
        return FALSE;
    }
    t = &c->table;
    filtered = filtered && c->filt_active;
    rows = filtered ? (c->disp != NULL ? c->disp : &none) : NULL;
    nrows = filtered ? c->disp_count : t->nrows;
    ballots = cvr_ballots(c, rows, nrows);
    if (!c->rep_avail[EE_UI_CVRREP_PRECINCT])
    {
        /* (no Precinct column: the totals) */
        EeCvrTally *tal = NULL;
        uint32_t ntal = 0;
        ok = filtered ? EeCvr_TabulateRows(t, rows, nrows, merge, &tal, &ntal)
                      : EeCvr_Tabulate(t, merge, &tal, &ntal);
        if (!ok)
        {
            return FALSE;
        }
        items = (EeResultsTallyItem *)calloc((size_t)ntal + 1, sizeof(EeResultsTallyItem));
        if (items == NULL)
        {
            EeCvr_FreeTally(tal, ntal);
            return FALSE;
        }
        for (i = 0; i < ntal; i++)
        {
            items[i].contest_key = tal[i].group;
            items[i].contest = tal[i].contest;
            items[i].choice = tal[i].selection;
            items[i].votes = tal[i].count;
        }
        ok = EeResults_FromTally(items, ntal, ballots, out);
        free(items);
        EeCvr_FreeTally(tal, ntal);
        return ok;
    }
    {
        /* each precinct's records tabulated; the tallies kept until the results are built */
        PrecinctGroup *groups = NULL;
        size_t ngroups = 0, g;
        EeCvrTally **tals = NULL;
        uint32_t *ntals = NULL;
        ok = group_by_precinct(c, rows, nrows, &groups, &ngroups) ? TRUE : FALSE;
        if (ok)
        {
            tals = (EeCvrTally **)calloc(ngroups + 1, sizeof(EeCvrTally *));
            ntals = (uint32_t *)calloc(ngroups + 1, sizeof(uint32_t));
            ok = tals != NULL && ntals != NULL;
        }
        for (g = 0; g < ngroups && ok; g++)
        {
            uint32_t k;
            ok = EeCvr_TabulateRows(t, groups[g].rows, groups[g].n, merge, &tals[g], &ntals[g]);
            for (k = 0; ok && k < ntals[g]; k++)
            {
                if (!grow_items(&items, &cap, nitems + 1))
                {
                    ok = FALSE;
                    break;
                }
                items[nitems].contest_key = tals[g][k].group;
                items[nitems].contest = tals[g][k].contest;
                items[nitems].choice = tals[g][k].selection;
                /* (a blank precinct cell still counts, under "(blank)") */
                items[nitems].precinct = groups[g].name[0] != L'\0' ? groups[g].name : L"(blank)";
                if (names != NULL && groups[g].name[0] != L'\0')
                {
                    const wchar_t *m = EeResults_MatchPrecinctName(names, groups[g].name);
                    if (m != NULL)
                    {
                        items[nitems].precinct = m;
                    }
                }
                items[nitems].votes = tals[g][k].count;
                nitems++;
            }
        }
        if (ok)
        {
            ok = EeResults_FromTally(items, (uint32_t)nitems, ballots, out);
        }
        for (g = 0; g < ngroups; g++)
        {
            if (tals != NULL)
            {
                EeCvr_FreeTally(tals[g], ntals != NULL ? ntals[g] : 0);
            }
            free(groups[g].name);
            free(groups[g].rows);
        }
        free(tals);
        free(ntals);
        free(groups);
    }
    free(items);
    return ok;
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

static void st_report(EeUiCvrReport *r, uint32_t rows)
{
    char cell[512];
    uint32_t i;
    int c, asc, col = EeUiCvrReport_SortColumn(r, &asc);
    printf("report: \"%s\", %d wide, %u rows, sortable %d, sorted by %d ascending %d\n",
           EeUiCvrReport_Title(r),
           EeUiCvrReport_WindowWidth(r),
           EeUiCvrReport_Rows(r),
           EeUiCvrReport_Sortable(r),
           col,
           asc);
    printf("report status: %s\n", EeUiCvrReport_StatusText(r));
    printf("report columns:");
    for (c = 0; c < EeUiCvrReport_Columns(r); c++)
    {
        printf(" %s(%d%s)%s",
               EeUiCvrReport_ColumnTitle(r, c),
               EeUiCvrReport_ColumnWidth(r, c),
               EeUiCvrReport_ColumnNumeric(r, c) ? ", right" : "",
               c + 1 < EeUiCvrReport_Columns(r) ? " |" : "");
    }
    printf("\n");
    for (i = 0; i < EeUiCvrReport_Rows(r) && i < rows; i++)
    {
        printf("report row %u:", i);
        for (c = 0; c < EeUiCvrReport_Columns(r); c++)
        {
            printf(" %s%s",
                   EeUiCvrReport_Cell(r, i, c, cell, sizeof(cell)),
                   c + 1 < EeUiCvrReport_Columns(r) ? " |" : "");
        }
        printf("\n");
    }
    if (EeUiCvrReport_Rows(r) > rows)
    {
        printf("report rows: ... (%u)\n", EeUiCvrReport_Rows(r));
    }
}

/* Reports: the menu, the tabulations (all, filtered, write-ins apart, Democratic first), the
 * value reports (sorts, Copy, the right-click words, Include / Exclude into the filter) */
static void st_reports(EeUiCvr *c)
{
    EeUiCvrOptions o;
    EeUiCvrReport *r;
    EeUiRule rule;
    char err[256], text[256];
    uint32_t rows[2];
    char *copy;
    double t0;
    int k;
    for (k = 0; k < EE_UI_CVRREP_COUNT; k++)
    {
        printf("report menu: %s %s\n",
               EeUiCvr_ReportMenuText(k),
               EeUiCvr_ReportAvailable(c, k) ? "(available)" : "(grayed)");
    }
    o.merge_writeins = 1;
    o.party_first = EE_UI_PARTY_REP;
    t0 = st_now();
    r = EeUiCvr_Tabulate(c, 0, &o, 0, err, sizeof(err));
    fprintf(stderr, "time: tabulate all %.3f s\n", st_now() - t0);
    if (r == NULL)
    {
        printf("tabulate all: %s\n", err);
    }
    else
    {
        st_report(r, 40);
        rows[0] = 0;
        rows[1] = EeUiCvrReport_Rows(r) - 1;
        copy = EeUiCvrReport_CopyText(r, rows, 2);
        for (char *p = copy; p != NULL && *p; p++)
        {
            if (*p == '\r')
            {
                *p = '~';
            }
        }
        printf("report copy:\n%s", copy != NULL ? copy : "(none)\n");
        free(copy);
        EeUiCvrReport_ClickHeading(r, 1); /* (not sortable: nothing happens) */
        printf("tabulation heading click: sorted by %d\n", EeUiCvrReport_SortColumn(r, NULL));
        EeUiCvrReport_Free(r);
    }
    /* filtered: the filter's records (Ballot Style 1's first value, or the sample's precinct) */
    st_rule(&rule, 1, EE_UI_REL_IS, "101", 0);
    EeUiCvr_SetRules(c, &rule, 1);
    t0 = st_now();
    r = EeUiCvr_Tabulate(c, 1, &o, 0, err, sizeof(err));
    fprintf(stderr, "time: tabulate filtered %.3f s\n", st_now() - t0);
    if (r == NULL)
    {
        printf("tabulate filtered: %s\n", err);
    }
    else
    {
        st_report(r, 40);
        EeUiCvrReport_Free(r);
    }
    EeUiCvr_SetRules(c, NULL, 0);
    o.merge_writeins = 0;
    o.party_first = EE_UI_PARTY_DEM;
    r = EeUiCvr_Tabulate(c, 0, &o, 0, err, sizeof(err));
    printf("tabulate write-ins apart, Democratic first: %u rows\n", EeUiCvrReport_Rows(r));
    EeUiCvrReport_Free(r);
    for (k = 0; k < EE_UI_CVRREP_COUNT; k++)
    {
        t0 = st_now();
        r = EeUiCvr_ValueReport(c, k, err, sizeof(err));
        fprintf(stderr, "time: %s %.3f s\n", EeUiCvr_ReportMenuText(k), st_now() - t0);
        if (r == NULL)
        {
            printf("value report %d: none (%s)\n", k, err[0] != '\0' ? err : "grayed");
            continue;
        }
        st_report(r, 12);
        EeUiCvrReport_ClickHeading(r, 1);
        st_report(r, 3);
        EeUiCvrReport_ClickHeading(r, 1);
        st_report(r, 3);
        rows[0] = 0;
        rows[1] = EeUiCvrReport_Rows(r) - 1;
        copy = EeUiCvrReport_CopyText(r, rows, 2);
        for (char *p = copy; p != NULL && *p; p++)
        {
            if (*p == '\r')
            {
                *p = '~';
            }
        }
        printf("report copy:\n%s", copy != NULL ? copy : "(none)\n");
        free(copy);
        EeUiCvrReport_MenuText(r, 0, 0, text, sizeof(text));
        printf("report menu: %s", text);
        EeUiCvrReport_MenuText(r, 0, 1, text, sizeof(text));
        printf(" | %s\n", text);
        /* Include the first row, Exclude the last: rules in the CVR's filter */
        printf("include: %d\n", EeUiCvr_ReportFilter(c, r, rows, 1, 0));
        printf("exclude: %d\n", EeUiCvr_ReportFilter(c, r, rows + 1, 1, 1));
        printf("status: %s\n", EeUiCvr_StatusText(c));
        EeUiCvr_SetRules(c, NULL, 0);
        EeUiCvrReport_Free(r);
    }
    /* the ranked-choice rounds: every record, then precinct 101's */
    printf("ranked-choice contests: %u\n", EeUiCvr_RcvContests(c));
    t0 = st_now();
    r = EeUiCvr_TabulateRcv(c, 0, err, sizeof(err));
    fprintf(stderr, "time: tabulate ranked-choice %.3f s\n", st_now() - t0);
    if (r == NULL)
    {
        printf("tabulate ranked-choice: %s\n", err);
        return;
    }
    st_report(r, 40);
    rows[0] = 0;
    rows[1] = EeUiCvrReport_Rows(r) - 1;
    copy = EeUiCvrReport_CopyText(r, rows, 2);
    for (char *p = copy; p != NULL && *p; p++)
    {
        if (*p == '\r')
        {
            *p = '~';
        }
    }
    printf("report copy:\n%s", copy != NULL ? copy : "(none)\n");
    free(copy);
    EeUiCvrReport_Free(r);
    st_rule(&rule, 1, EE_UI_REL_IS, "101", 0);
    EeUiCvr_SetRules(c, &rule, 1);
    r = EeUiCvr_TabulateRcv(c, 1, err, sizeof(err));
    if (r != NULL)
    {
        st_report(r, 40);
        EeUiCvrReport_Free(r);
    }
    EeUiCvr_SetRules(c, NULL, 0);
}

/* a file's first lines (the BOM, tabs and CR LF shown; long lines cut at 160 bytes) */
static void st_head(const char *what, const char *path, int max)
{
    FILE *f = fopen(path, "rb");
    char line[8192];
    int i = 0;
    while (f != NULL && i < max && fgets(line, sizeof(line), f) != NULL)
    {
        size_t len = strlen(line);
        int bom = i == 0 && (unsigned char)line[0] == 0xEF;
        int crlf = len >= 2 && line[len - 2] == '\r';
        char *t, *shown;
        line[len - (crlf ? 2 : (len > 0 && line[len - 1] == '\n' ? 1 : 0))] = '\0';
        for (t = line; *t != '\0'; t++)
        {
            if (*t == '\t')
            {
                *t = '|'; /* (a tab, shown) */
            }
        }
        shown = line + (bom ? 3 : 0);
        if (strlen(shown) > 160)
        {
            StringCchCopyA(shown + 157, 4, "...");
        }
        printf("%s line: %s%s%s\n", what, bom ? "(BOM) " : "", shown, crlf ? " (CRLF)" : "");
        i++;
    }
    if (f != NULL)
    {
        fclose(f);
    }
}

/* the export opened again as Cast Vote Records: the same columns, records (in the order
 * exported), cells and tabulation, or the first difference */
static void st_reload(const EeUiCvr *c, const char *path)
{
    const char *paths[1];
    EeUiCvr *back = NULL;
    EeUiCvrReport *ta, *tb;
    char err[600], a[1024], b[1024];
    uint32_t i, col;
    int st, same = 1, k;
    double t0 = st_now();
    paths[0] = path;
    st = EeUiCvr_Load(paths, 1, NULL, NULL, NULL, &back, err, sizeof(err));
    fprintf(stderr, "time: export loaded again %.2f s\n", st_now() - t0);
    if (st != EE_UI_CVR_OK)
    {
        printf("export opened again: load failed: %s\n", err);
        return;
    }
    if (EeUiCvr_Rows(back) != EeUiCvr_Rows(c) || EeUiCvr_Columns(back) != EeUiCvr_Columns(c) ||
        EeUiCvr_KeyColumns(back) != EeUiCvr_KeyColumns(c))
    {
        printf("export opened again: %u records, %u columns (%u key); here %u, %u (%u)\n",
               EeUiCvr_Rows(back),
               EeUiCvr_Columns(back),
               EeUiCvr_KeyColumns(back),
               EeUiCvr_Rows(c),
               EeUiCvr_Columns(c),
               EeUiCvr_KeyColumns(c));
        EeUiCvr_Free(back);
        return;
    }
    for (col = 0; col < EeUiCvr_Columns(c) && same; col++)
    {
        if (strcmp(EeUiCvr_ColumnTitle(c, col), EeUiCvr_ColumnTitle(back, col)) != 0)
        {
            printf("export opened again: column %u \"%s\", here \"%s\"\n",
                   col,
                   EeUiCvr_ColumnTitle(back, col),
                   EeUiCvr_ColumnTitle(c, col));
            same = 0;
        }
    }
    for (i = 0; i < EeUiCvr_Rows(c) && same; i++)
    {
        for (col = 0; col < EeUiCvr_Columns(c) && same; col++)
        {
            if (strcmp(EeUiCvr_Cell(c, i, col, a, sizeof(a)),
                       EeUiCvr_Cell(back, i, col, b, sizeof(b))) != 0)
            {
                printf("export opened again: record %u column %u differs\n", i, col);
                same = 0;
            }
        }
    }
    ta = EeUiCvr_Tabulate(c, 0, NULL, 1, err, sizeof(err));
    tb = EeUiCvr_Tabulate(back, 0, NULL, 1, err, sizeof(err));
    if (same && (ta == NULL) != (tb == NULL))
    {
        printf("export opened again: one tabulation failed\n");
        same = 0;
    }
    if (same && ta != NULL && EeUiCvrReport_Rows(ta) != EeUiCvrReport_Rows(tb))
    {
        printf("export opened again: tabulation %u rows, here %u\n",
               EeUiCvrReport_Rows(tb),
               EeUiCvrReport_Rows(ta));
        same = 0;
    }
    for (i = 0; same && ta != NULL && i < EeUiCvrReport_Rows(ta); i++)
    {
        for (k = 0; k < 3 && same; k++)
        {
            if (strcmp(EeUiCvrReport_Cell(ta, i, k, a, sizeof(a)),
                       EeUiCvrReport_Cell(tb, i, k, b, sizeof(b))) != 0)
            {
                printf("export opened again: tabulation row %u differs\n", i);
                same = 0;
            }
        }
    }
    if (same)
    {
        printf("export opened again: the same %u records, %u columns, cells and tabulation "
               "(%u rows)\n",
               EeUiCvr_Rows(c),
               EeUiCvr_Columns(c),
               ta != NULL ? EeUiCvrReport_Rows(ta) : 0u);
    }
    EeUiCvrReport_Free(ta);
    EeUiCvrReport_Free(tb);
    EeUiCvr_Free(back);
}

/* a report's Export All... (TSV with @p tsv) and Export Selected... (its first and last rows) */
static void st_report_export(EeUiCvrReport *r, const char *path, int tsv)
{
    char name[600], err[256];
    uint32_t rows[2];
    long wrote;
    EeUiCvrReport_ExportName(r, 0, name, sizeof(name));
    printf("report export name: %s", name);
    EeUiCvrReport_ExportName(r, 1, name, sizeof(name));
    printf(" | %s\n", name);
    wrote = EeUiCvrReport_Export(r, path, NULL, 0, tsv ? '\t' : ',', err, sizeof(err));
    printf("report export all: %ld rows%s%s\n", wrote, wrote < 0 ? ": " : "", wrote < 0 ? err : "");
    st_head("report export", path, 4);
    rows[0] = EeUiCvrReport_Rows(r) > 0 ? EeUiCvrReport_Rows(r) - 1 : 0;
    rows[1] = 0;
    wrote = EeUiCvrReport_Export(r, path, rows, 2, ',', err, sizeof(err));
    printf("report export selected: %ld rows\n", wrote);
    st_head("report export", path, 3);
}

/* Export: every record shown (after the self-test's sorts: in that order), the export opened
 * again; Export Selected... (TSV); the filter's records; the reports' exports; a folder that
 * is not there */
static void st_export(EeUiCvr *c)
{
    char path[256], name[600], err[256], value[512];
    uint32_t rows[2];
    long wrote;
    double t0;
    EeUiRule rule;
    EeUiCvrReport *r;
    int k;
    StringCchPrintfA(path, sizeof(path), "/tmp/ee_cvr_selftest_%ld.export.csv", (long)getpid());
    EeUiCvr_ExportName(c, 0, name, sizeof(name));
    printf("export name: %s", name);
    EeUiCvr_ExportName(c, 1, name, sizeof(name));
    printf(" | %s\n", name);
    t0 = st_now();
    wrote = EeUiCvr_Export(c, path, NULL, 0, ',', err, sizeof(err));
    fprintf(stderr, "time: export %ld records %.2f s\n", wrote, st_now() - t0);
    printf("export all: %ld records%s%s\n", wrote, wrote < 0 ? ": " : "", wrote < 0 ? err : "");
    st_head("export", path, EeUiCvr_Rows(c) <= 20 ? 21 : 3);
    if (wrote >= 0)
    {
        st_reload(c, path);
    }
    rows[0] = EeUiCvr_Rows(c) > 0 ? EeUiCvr_Rows(c) - 1 : 0;
    rows[1] = 0;
    wrote = EeUiCvr_Export(c, path, rows, 2, '\t', err, sizeof(err));
    printf("export selected (TSV): %ld records\n", wrote);
    st_head("export", path, 3);
    if (EeUiCvr_Columns(c) > 1 && EeUiCvr_Rows(c) > 0)
    {
        /* (the filter: the second column is the first record's) */
        st_rule(&rule, 1, EE_UI_REL_IS, EeUiCvr_Cell(c, 0, 1, value, sizeof(value)), 0);
        EeUiCvr_SetRules(c, &rule, 1);
        EeUiCvr_ExportName(c, 0, name, sizeof(name));
        wrote = EeUiCvr_Export(c, path, NULL, 0, ',', err, sizeof(err));
        printf("export filtered: %s, %ld records (%s)\n", name, wrote, EeUiCvr_StatusText(c));
        EeUiCvr_SetRules(c, NULL, 0);
    }
    /* the reports */
    r = EeUiCvr_Tabulate(c, 0, NULL, 0, err, sizeof(err));
    if (r != NULL)
    {
        st_report_export(r, path, 0);
        EeUiCvrReport_Free(r);
    }
    for (k = 0; k < EE_UI_CVRREP_COUNT; k++)
    {
        if (EeUiCvr_ReportAvailable(c, k))
        {
            r = EeUiCvr_ValueReport(c, k, err, sizeof(err));
            if (r != NULL)
            {
                st_report_export(r, path, 1);
                EeUiCvrReport_Free(r);
            }
            break; /* (the first offered) */
        }
    }
    r = EeUiCvr_TabulateRcv(c, 0, err, sizeof(err));
    if (r != NULL)
    {
        st_report_export(r, path, 0);
        EeUiCvrReport_Free(r);
    }
    remove(path);
    /* a folder that is not there: Windows' message */
    wrote = EeUiCvr_Export(c, "/nonexistent-ee-folder/x.csv", NULL, 0, ',', err, sizeof(err));
    printf("export to a missing folder: %ld: %s\n", wrote, err);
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
    st_reports(c);
    st_export(c);
    EeUiCvr_Free(c);
    return 0;
}
