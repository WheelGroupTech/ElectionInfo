/**
 * @file ee_ui_cvr.c
 * @brief The CVR window's data for macOS and Linux (see ee_ui_cvr.h): loading, columns, cells,
 *        sorting, status line and Copy, as Windows' main.c builds them (CvrLoadThreadProc,
 *        App_BeginOpenCvr, App_CreateCvrWindow, CvrWndProc, Cvr_UpdateStatus,
 *        Cvr_CopySelected).
 */
#include "ee_ui_cvr.h"
#include "ee_cvr.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strsafe.h>
#include <time.h> /* (clock_gettime: the self-test's times, on stderr; the bridge is POSIX-only) */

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
    if (c == NULL || row >= c->table.nrows || col >= c->table.ncols)
    {
        return buf;
    }
    cell[0] = L'\0';
    EeCvr_GetViewCellW(&c->table, row, col, cell, 1024);
    return utf8_into(cell, buf, cap);
}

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
    snprintf(c->status,
             sizeof(c->status),
             "%u ballot records  \xE2\x80\xA2  %u columns",
             c->table.nrows,
             c->table.ncols);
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
    EeUiCvr_Free(c);
    return 0;
}
