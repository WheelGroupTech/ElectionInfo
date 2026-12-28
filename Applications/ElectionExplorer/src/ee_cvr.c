/**
 * @file ee_cvr.c
 * @brief Sparse Cast Vote Record table + multi-file loader. See ee_cvr.h and
 *        docs/cvr-design.md.
 */

#include "ee_cvr.h"
#include "xlsx.h"
#include "csv_sheet.h"

#include <stdlib.h>
#include <string.h>
#include <strsafe.h>
#include <search.h> /* qsort_s */

/* -------------------------------------------------------------------------- */
/* Small helpers                                                              */
/* -------------------------------------------------------------------------- */

static void cvr_set_err(wchar_t *dst, size_t cch, const wchar_t *msg)
{
    if (dst != NULL && cch > 0)
    {
        size_t i = 0;
        for (; msg[i] != L'\0' && i + 1 < cch; i++)
        {
            dst[i] = msg[i];
        }
        dst[i] = L'\0';
    }
}

static wchar_t *utf8_to_wide_alloc(const char *s)
{
    int n = MultiByteToWideChar(CP_UTF8, 0, s, -1, NULL, 0);
    wchar_t *w;
    if (n <= 0)
    {
        n = 1;
    }
    w = (wchar_t *)malloc((size_t)n * sizeof(wchar_t));
    if (w == NULL)
    {
        return NULL;
    }
    if (MultiByteToWideChar(CP_UTF8, 0, s, -1, w, n) <= 0)
    {
        w[0] = L'\0';
    }
    return w;
}

/* A space, a tab or a line break. */
static BOOL is_ws(char c)
{
    return c == ' ' || c == '\t' || c == '\r' || c == '\n';
}

/* Collapse runs of whitespace to a single space and trim both ends, writing the
 * result to @p dst (which must hold at least strlen(src)+1 bytes). Returns the new
 * length. UTF-8 safe: only ASCII bytes are inspected, and those never occur inside
 * a multibyte sequence. Fixes CVR values stored with stray internal spacing (e.g.
 * "John   Cornyn" -> "John Cornyn") or on two lines ("Donald J. Trump\r\nJD Vance"). */
static size_t normalize_ws(const char *src, char *dst)
{
    const char *s = src;
    char *d = dst;
    while (is_ws(*s))
    {
        s++; /* trim leading */
    }
    while (*s != '\0')
    {
        if (is_ws(*s))
        {
            while (is_ws(*s))
            {
                s++;
            }
            if (*s != '\0')
            {
                *d++ = ' '; /* single space, only when non-ws follows (trims trailing) */
            }
        }
        else
        {
            *d++ = *s++;
        }
    }
    *d = '\0';
    return (size_t)(d - dst);
}

/* Put a title written on two or more lines on one: each line break, with the spaces
 * around it, becomes one space. Other spacing is left alone. */
static void wstr_one_line(wchar_t *s)
{
    wchar_t *w = s;
    const wchar_t *r = s;
    if (wcspbrk(s, L"\r\n") == NULL)
    {
        return;
    }
    while (*r != L'\0')
    {
        if (*r != L'\r' && *r != L'\n')
        {
            *w++ = *r++;
            continue;
        }
        while (*r == L'\r' || *r == L'\n' || *r == L' ' || *r == L'\t')
        {
            r++;
        }
        while (w > s && (w[-1] == L' ' || w[-1] == L'\t'))
        {
            w--;
        }
        if (w > s && *r != L'\0')
        {
            *w++ = L' ';
        }
    }
    *w = L'\0';
}

/* -------------------------------------------------------------------------- */
/* Value interning (UTF-8 -> id)                                              */
/* -------------------------------------------------------------------------- */

static uint32_t fnv1a(const char *s, size_t n)
{
    uint32_t h = 2166136261u;
    size_t i;
    for (i = 0; i < n; i++)
    {
        h = (h ^ (unsigned char)s[i]) * 16777619u;
    }
    return h;
}

static BOOL val_pool_reserve(EeCvrTable *t, size_t add)
{
    if (t->val_len + add > t->val_cap)
    {
        size_t ncap = t->val_cap ? t->val_cap * 2 : 4096;
        char *np;
        while (ncap < t->val_len + add)
        {
            ncap *= 2;
        }
        np = (char *)realloc(t->val_pool, ncap);
        if (np == NULL)
        {
            return FALSE;
        }
        t->val_pool = np;
        t->val_cap = ncap;
    }
    return TRUE;
}

static BOOL val_rehash(EeCvrTable *t)
{
    uint32_t ncap = t->val_hash_cap ? t->val_hash_cap * 2 : 1024;
    uint32_t *nh = (uint32_t *)calloc(ncap, sizeof(uint32_t));
    uint32_t id;
    if (nh == NULL)
    {
        return FALSE;
    }
    for (id = 0; id < t->val_count; id++)
    {
        const char *s = t->val_pool + t->val_off[id];
        uint32_t mask = ncap - 1;
        uint32_t i = fnv1a(s, strlen(s)) & mask;
        while (nh[i] != 0)
        {
            i = (i + 1) & mask;
        }
        nh[i] = id + 1;
    }
    free(t->val_hash);
    t->val_hash = nh;
    t->val_hash_cap = ncap;
    return TRUE;
}

static BOOL val_intern(EeCvrTable *t, const char *s, size_t n, uint32_t *out_id)
{
    uint32_t mask;
    uint32_t i;
    if (t->val_hash_cap == 0 || (uint64_t)(t->val_count + 1) * 4 >= (uint64_t)t->val_hash_cap * 3)
    {
        if (!val_rehash(t))
        {
            return FALSE;
        }
    }
    mask = t->val_hash_cap - 1;
    i = fnv1a(s, n) & mask;
    for (;;)
    {
        uint32_t slot = t->val_hash[i];
        if (slot == 0)
        {
            uint32_t id = t->val_count;
            if (id == t->val_cap_ids)
            {
                uint32_t nc = t->val_cap_ids ? t->val_cap_ids * 2 : 256;
                uint32_t *no = (uint32_t *)realloc(t->val_off, (size_t)nc * sizeof(uint32_t));
                if (no == NULL)
                {
                    return FALSE;
                }
                t->val_off = no;
                t->val_cap_ids = nc;
            }
            if (!val_pool_reserve(t, n + 1))
            {
                return FALSE;
            }
            t->val_off[id] = (uint32_t)t->val_len;
            memcpy(t->val_pool + t->val_len, s, n);
            t->val_pool[t->val_len + n] = '\0';
            t->val_len += n + 1;
            t->val_count++;
            t->val_hash[i] = id + 1;
            *out_id = id;
            return TRUE;
        }
        else
        {
            uint32_t id = slot - 1;
            const char *e = t->val_pool + t->val_off[id];
            if (strlen(e) == n && memcmp(e, s, n) == 0)
            {
                *out_id = id;
                return TRUE;
            }
        }
        i = (i + 1) & mask;
    }
}

/* -------------------------------------------------------------------------- */
/* Table lifecycle                                                            */
/* -------------------------------------------------------------------------- */

void EeCvr_Init(EeCvrTable *t)
{
    if (t != NULL)
    {
        ZeroMemory(t, sizeof(*t));
    }
}

void EeCvr_Clear(EeCvrTable *t)
{
    uint32_t i;
    if (t == NULL)
    {
        return;
    }
    if (t->col_titles != NULL)
    {
        for (i = 0; i < t->ncols; i++)
        {
            free(t->col_titles[i]);
        }
        free(t->col_titles);
    }
    free(t->col_group);
    free(t->view_index);
    free(t->row_start);
    free(t->ent_col);
    free(t->ent_val);
    free(t->val_pool);
    free(t->val_off);
    free(t->val_hash);
    free(t->load_note);
    ZeroMemory(t, sizeof(*t));
}

/* -------------------------------------------------------------------------- */
/* Header / frozen-column detection                                           */
/* -------------------------------------------------------------------------- */

static BOOL wcieq_trimmed(const wchar_t *s, const wchar_t *key)
{
    while (*s == L' ' || *s == L'\t')
    {
        s++;
    }
    for (;;)
    {
        wchar_t a = *s;
        wchar_t b = *key;
        if (b == L'\0')
        {
            while (a == L' ' || a == L'\t')
            {
                a = *(++s);
            }
            return a == L'\0';
        }
        if (a >= L'A' && a <= L'Z')
        {
            a = (wchar_t)(a - L'A' + L'a');
        }
        if (a != b)
        {
            return FALSE;
        }
        s++;
        key++;
    }
}

static BOOL cvr_is_key_header(const wchar_t *s)
{
    /* ES&S key columns. */
    if (wcieq_trimmed(s, L"cast vote record") || wcieq_trimmed(s, L"batch") ||
        wcieq_trimmed(s, L"ballot status") || wcieq_trimmed(s, L"precinct") ||
        wcieq_trimmed(s, L"ballot style"))
    {
        return TRUE;
    }
    /* Hart key columns (see hart_cvr.c). Recognized here so a Hart CVR exported to
     * CSV/TSV and reloaded through EeCvr_LoadFromFiles freezes the same leading
     * columns the Hart loader did -- otherwise the scan stops at "CvrGuid" and the
     * remaining key columns (Sheet Number, Batch Sequence, Batch Number, Party,
     * Is Blank, and the PDF report's Voting Type / Polling Place / Device Type /
     * Device Serial / Device Data Id) would be tabulated as if they were contests. */
    return wcieq_trimmed(s, L"cvrguid") || wcieq_trimmed(s, L"sheet number") ||
           wcieq_trimmed(s, L"batch sequence") || wcieq_trimmed(s, L"batch number") ||
           wcieq_trimmed(s, L"party") || wcieq_trimmed(s, L"is blank") ||
           wcieq_trimmed(s, L"voting type") || wcieq_trimmed(s, L"polling place") ||
           wcieq_trimmed(s, L"device type") || wcieq_trimmed(s, L"device serial") ||
           wcieq_trimmed(s, L"device data id") || wcieq_trimmed(s, L"ocr status") ||
           /* Dominion key columns (see dominion_cvr.c). */
           wcieq_trimmed(s, L"cvr number") || wcieq_trimmed(s, L"record id") ||
           wcieq_trimmed(s, L"tabulator") || wcieq_trimmed(s, L"counting group") ||
           wcieq_trimmed(s, L"precinct portion") || wcieq_trimmed(s, L"ballot type") ||
           wcieq_trimmed(s, L"session type") || wcieq_trimmed(s, L"card") ||
           wcieq_trimmed(s, L"adjudicated");
}

/* True if a header cell is blank (empty or only whitespace). */
static BOOL wstr_blank(const wchar_t *s)
{
    if (s == NULL)
    {
        return TRUE;
    }
    for (; *s != L'\0'; s++)
    {
        if (*s != L' ' && *s != L'\t')
        {
            return FALSE;
        }
    }
    return TRUE;
}

/* TRUE if @p s ends with an ES&S contest id: " (digits)", trailing spaces allowed
 * ("Governor (54224)"). A choice code such as "(EC12)" or a "(2)" display suffix on
 * a title is not one: the id needs at least three digits. */
static BOOL wstr_has_contest_id(const wchar_t *s)
{
    size_t n = (s != NULL) ? wcslen(s) : 0;
    size_t k;
    while (n > 0 && (s[n - 1] == L' ' || s[n - 1] == L'\t'))
    {
        n--;
    }
    if (n < 6 || s[n - 1] != L')')
    {
        return FALSE;
    }
    k = n - 1;
    while (k > 0 && s[k - 1] >= L'0' && s[k - 1] <= L'9')
    {
        k--;
    }
    return (n - 1 - k) >= 3 && k >= 2 && s[k - 1] == L'(' && s[k - 2] == L' ';
}

/*
 * Build the effective column titles and contest grouping from a raw header row.
 *
 * A "vote for N" contest spans several columns: the first carries the contest
 * title and each additional column has a BLANK header. Those blank continuation
 * columns each hold one of the voter's selections (or "undervote"); they get the
 * derived title "<contest> (2)", "<contest> (3)", ... and col_group[i] is set to
 * the contest's title column, so they read as part of the contest in the grid and
 * Phase 2 can tabulate a race across all of its columns without parsing the display
 * suffix. Titled columns (and the leading key columns) get col_group[i] == i.
 *
 * A blank header marks a continuation. A title that repeats verbatim WITHOUT an id
 * is a DISTINCT race: Travis County's L26 lists "City of Bee Cave, City
 * Councilmember at Large" (no id) on two adjacent columns, and the official Clarity
 * results show these as two separate single-winner (Vote For 1) races. (By contrast
 * the blank-header contests there are genuinely multi-seat: Briarcliff Alderman =
 * Vote For 3, Ensenadas Director Election = Vote For 5.)
 *
 * A title repeated WITH its contest id can be either, so with @p repeat_id_seats the
 * repeats are made continuations here and EeCvr_LoadFromFiles settles each run from
 * the ballots (cvr_settle_repeat_runs): Travis County's G26 lists "Wells Branch
 * Community Library District Board of Trustees (54581)" on three columns that each
 * ballot fills together -- one Vote For 3 race, as the Ballot Detail Listing and the
 * official results say -- while DeKalb County IL's 2022 primary lists "FOR UNITED
 * STATES SENATOR (150)" twice, once per party, and no ballot fills both. Without
 * @p repeat_id_seats (the Hart and Dominion builders) such repeats stay distinct.
 *
 * On success *out_titles / *out_group are heap arrays of length @p ncells that the
 * caller owns (free each title, then both arrays). On failure everything is freed
 * and both outputs are NULL.
 */
static BOOL cvr_build_titles(const char *const *cells,
                             uint32_t ncells,
                             BOOL repeat_id_seats,
                             wchar_t ***out_titles,
                             uint32_t **out_group)
{
    wchar_t **titles;
    uint32_t *group;
    uint32_t i;
    uint32_t last_title = 0; /* index of the current contest's title column */
    BOOL have_title = FALSE;
    uint32_t choice = 1; /* selections seen so far within the current contest */

    *out_titles = NULL;
    *out_group = NULL;
    titles = (wchar_t **)calloc(ncells, sizeof(wchar_t *));
    group = (uint32_t *)malloc((size_t)ncells * sizeof(uint32_t));
    if (titles == NULL || group == NULL)
    {
        free(titles);
        free(group);
        return FALSE;
    }
    for (i = 0; i < ncells; i++)
    {
        wchar_t *w = utf8_to_wide_alloc(cells[i] != NULL ? cells[i] : "");
        BOOL is_cont;
        if (w == NULL)
        {
            goto oom;
        }
        wstr_one_line(w);
        /* Continuation of the current contest: a blank header, or (for now; the
         * ballots settle it) the same title repeated with its contest id. A repeated
         * identical title with no id is a distinct race (L26). */
        is_cont = have_title &&
                  (wstr_blank(w) || (repeat_id_seats && wstr_has_contest_id(w) &&
                                     wcscmp(w, titles[last_title]) == 0));
        if (!is_cont)
        {
            /* A titled column, or a leading blank before any contest: its own group. */
            titles[i] = w;
            group[i] = i;
            if (!wstr_blank(w))
            {
                last_title = i;
                have_title = TRUE;
                choice = 1;
            }
        }
        else
        {
            const wchar_t *base = titles[last_title];
            size_t need = wcslen(base) + 16; /* base + " (" + digits + ")" + NUL */
            wchar_t *d = (wchar_t *)malloc(need * sizeof(wchar_t));
            free(w);
            if (d == NULL)
            {
                goto oom;
            }
            choice++;
            StringCchPrintfW(d, need, L"%s (%u)", base, choice);
            titles[i] = d;
            group[i] = last_title;
        }
    }
    *out_titles = titles;
    *out_group = group;
    return TRUE;

oom:
    for (i = 0; i < ncells; i++)
    {
        free(titles[i]);
    }
    free(titles);
    free(group);
    return FALSE;
}

/* -------------------------------------------------------------------------- */
/* Loader                                                                     */
/* -------------------------------------------------------------------------- */

/* Seat columns added for ballot values past a header that stops short: Apache POI (the
 * Travis County G26 .xlsx export) writes no blank header cells, so a "vote for N"
 * contest in the last columns has one header cell but N values per ballot. */
typedef struct CvrWidenInfo
{
    uint32_t header_width; /* the first file's header width (after any rejoin) */
    uint32_t rows;         /* ballot rows with a value past header_width */
    const wchar_t *leaf;   /* the first file such a row was found in */
} CvrWidenInfo;

typedef struct CvrLoadCtx
{
    EeCvrTable *t;
    BOOL is_first_file;
    BOOL got_header;
    const wchar_t *path_leaf;
    wchar_t *err;
    size_t errcch;
    BOOL failed;
    uint32_t header_joined;  /* contest names rejoined in this file's header */
    uint32_t header_raw;     /* the header's cell count before the rejoin */
    uint32_t overflow_rows;  /* rows with a value past the rejoined header's width */
    uint8_t **repeat_out;    /* receives the repeated-title continuation flags */
    CvrWidenInfo *widen;     /* shared by every file of the load */
} CvrLoadCtx;

/* UTF-8 twin of wstr_has_contest_id: ends with " (digits)", three digits or more. */
static BOOL str_has_contest_id(const char *s)
{
    size_t n = (s != NULL) ? strlen(s) : 0;
    size_t k;
    while (n > 0 && (s[n - 1] == ' ' || s[n - 1] == '\t'))
    {
        n--;
    }
    if (n < 6 || s[n - 1] != ')')
    {
        return FALSE;
    }
    k = n - 1;
    while (k > 0 && s[k - 1] >= '0' && s[k - 1] <= '9')
    {
        k--;
    }
    return (n - 1 - k) >= 3 && k >= 2 && s[k - 1] == '(' && s[k - 2] == ' ';
}

/* TRUE if a UTF-8 header cell is a piece of a contest name split at a comma: it
 * starts with a space and is not blank. */
static BOOL str_is_split_piece(const char *s)
{
    const char *p;
    if (s == NULL || s[0] != ' ')
    {
        return FALSE;
    }
    for (p = s; *p != '\0'; p++)
    {
        if (*p != ' ' && *p != '\t')
        {
            return TRUE;
        }
    }
    return FALSE;
}

/* The last cell of the contest name that starts at header cell @p i, when that name
 * was split at its commas; @p i when it was not. A split name is a cell that has no
 * contest id, followed by pieces that each start with a space (the text after a
 * ", "), the last of which ends with the contest id: "United States
 * Representative" + " District 10 (54210)". */
static uint32_t cvr_split_name_end(const char *const *cells, uint32_t ncells, uint32_t i)
{
    const char *c = cells[i];
    uint32_t j;
    if (c == NULL || c[0] == '\0' || c[0] == ' ' || str_has_contest_id(c))
    {
        return i;
    }
    for (j = i + 1; j < ncells && str_is_split_piece(cells[j]); j++)
    {
        if (str_has_contest_id(cells[j]))
        {
            wchar_t *w = utf8_to_wide_alloc(c);
            BOOL key = (w == NULL) || cvr_is_key_header(w);
            free(w);
            return key ? i : j;
        }
    }
    return i;
}

/*
 * Rejoin contest names that an unquoted header row split at their commas.
 *
 * Travis County's G26 CVR (an ES&S CSV export, 11/13/26) writes the header row
 * without quotes, so "Travis Central Appraisal District, Travis County, Board of
 * Directors, Place 2 (54404)" reads as four cells; its ballot rows are quoted
 * correctly and padded with blank cells to the header's split width. Every title
 * there ends with its contest id and every piece after a comma starts with a space,
 * so the pieces are rejoined with "," -- 408 cells become 260 columns, which is the
 * ballots' real width. A cell is only joined to the ones after it when the run ends
 * in a contest id, so a properly quoted header (or one with no ids) is untouched.
 *
 * On success *out_cells is a heap array of *out_n heap strings (free each, then
 * the array), or NULL when nothing was joined; *out_joined counts the rejoined
 * names. Returns FALSE only on OOM.
 */
static BOOL cvr_rejoin_header(const char *const *cells,
                              uint32_t ncells,
                              char ***out_cells,
                              uint32_t *out_n,
                              uint32_t *out_joined)
{
    char **out;
    uint32_t i, m = 0, joined = 0;

    *out_cells = NULL;
    *out_n = ncells;
    *out_joined = 0;
    for (i = 0; i < ncells; i++)
    {
        uint32_t j = cvr_split_name_end(cells, ncells, i);
        if (j > i)
        {
            joined++;
            i = j;
        }
    }
    if (joined == 0)
    {
        return TRUE;
    }
    out = (char **)calloc(ncells, sizeof(char *));
    if (out == NULL)
    {
        return FALSE;
    }
    for (i = 0; i < ncells; i++)
    {
        uint32_t j = cvr_split_name_end(cells, ncells, i);
        size_t len = 1;
        uint32_t k;
        for (k = i; k <= j; k++)
        {
            len += strlen(cells[k] != NULL ? cells[k] : "") + 1;
        }
        out[m] = (char *)malloc(len);
        if (out[m] == NULL)
        {
            for (k = 0; k < m; k++)
            {
                free(out[k]);
            }
            free(out);
            return FALSE;
        }
        out[m][0] = '\0';
        for (k = i; k <= j; k++)
        {
            if (k > i)
            {
                StringCchCatA(out[m], len, ",");
            }
            StringCchCatA(out[m], len, cells[k] != NULL ? cells[k] : "");
        }
        m++;
        i = j;
    }
    *out_cells = out;
    *out_n = m;
    *out_joined = joined;
    return TRUE;
}

static BOOL ensure_rows(EeCvrTable *t)
{
    if ((size_t)t->nrows + 1 >= t->cap_rows)
    {
        size_t ncap = t->cap_rows ? t->cap_rows * 2 : 4096;
        uint32_t *nrs = (uint32_t *)realloc(t->row_start, (ncap + 1) * sizeof(uint32_t));
        uint32_t *nvi;
        if (nrs == NULL)
        {
            return FALSE;
        }
        t->row_start = nrs;
        nvi = (uint32_t *)realloc(t->view_index, ncap * sizeof(uint32_t));
        if (nvi == NULL)
        {
            return FALSE;
        }
        t->view_index = nvi;
        t->cap_rows = ncap;
    }
    return TRUE;
}

static BOOL ensure_ent(EeCvrTable *t, size_t add)
{
    if (t->nent + add > t->cap_ent)
    {
        size_t ncap = t->cap_ent ? t->cap_ent * 2 : 8192;
        uint32_t *nc;
        uint32_t *nv;
        while (ncap < t->nent + add)
        {
            ncap *= 2;
        }
        nc = (uint32_t *)realloc(t->ent_col, ncap * sizeof(uint32_t));
        if (nc == NULL)
        {
            return FALSE;
        }
        t->ent_col = nc;
        nv = (uint32_t *)realloc(t->ent_val, ncap * sizeof(uint32_t));
        if (nv == NULL)
        {
            return FALSE;
        }
        t->ent_val = nv;
        t->cap_ent = ncap;
    }
    return TRUE;
}

static BOOL establish_header(CvrLoadCtx *ctx, const char *const *cells, uint32_t ncells)
{
    EeCvrTable *t = ctx->t;
    if (ncells == 0)
    {
        cvr_set_err(ctx->err, ctx->errcch, L"The CVR file has an empty header row.");
        return FALSE;
    }
    if (!cvr_build_titles(cells, ncells, TRUE, &t->col_titles, &t->col_group))
    {
        cvr_set_err(ctx->err, ctx->errcch, L"Out of memory.");
        return FALSE;
    }
    /* Mark the continuations that came from a repeated title + id (not a blank
     * header), for cvr_settle_repeat_runs once every ballot is loaded. */
    if (ctx->repeat_out != NULL)
    {
        uint32_t i;
        uint8_t *rf = (uint8_t *)calloc(ncells, 1);
        if (rf == NULL)
        {
            cvr_set_err(ctx->err, ctx->errcch, L"Out of memory.");
            return FALSE;
        }
        for (i = 0; i < ncells; i++)
        {
            rf[i] = (uint8_t)(t->col_group[i] != i && cells[i] != NULL && cells[i][0] != '\0');
        }
        free(*ctx->repeat_out);
        *ctx->repeat_out = rf;
    }
    t->ncols = ncells;
    if (ctx->widen != NULL)
    {
        ctx->widen->header_width = ncells;
    }
    t->frozen_count = 0;
    while (t->frozen_count < ncells && cvr_is_key_header(t->col_titles[t->frozen_count]))
    {
        t->frozen_count++;
    }
    if (t->frozen_count == 0)
    {
        t->frozen_count = 1;
    }
    if (!ensure_rows(t))
    {
        cvr_set_err(ctx->err, ctx->errcch, L"Out of memory.");
        return FALSE;
    }
    t->row_start[0] = 0;
    return TRUE;
}

/* Public builder entry used by the Hart loader: establish a caller-computed column
 * layout from UTF-8 @p header_cells (blank "" cells become "vote for N" continuation
 * columns, exactly as in a loaded header) with an explicit @p frozen_count. The table
 * is cleared first. Follow with EeCvr_BuildAppendRow per ballot sheet. */
BOOL EeCvr_BuildBegin(EeCvrTable *t,
                      const char *const *header_cells,
                      uint32_t ncells,
                      uint32_t frozen_count)
{
    if (t == NULL || ncells == 0)
    {
        return FALSE;
    }
    EeCvr_Clear(t);
    if (!cvr_build_titles(header_cells, ncells, FALSE, &t->col_titles, &t->col_group))
    {
        return FALSE;
    }
    t->ncols = ncells;
    t->frozen_count = (frozen_count < ncells) ? frozen_count : ncells;
    if (t->frozen_count == 0)
    {
        t->frozen_count = 1;
    }
    if (!ensure_rows(t))
    {
        return FALSE;
    }
    t->row_start[0] = 0;
    return TRUE;
}

/* TRUE if a UTF-8 cell holds something other than spaces and tabs. */
static BOOL cell_has_text(const char *v)
{
    if (v == NULL)
    {
        return FALSE;
    }
    for (; *v != '\0'; v++)
    {
        if (*v != ' ' && *v != '\t')
        {
            return TRUE;
        }
    }
    return FALSE;
}

/* Add columns up to @p ncols_new as further seats of the header's last contest, titled
 * "<contest> (k)" with col_group -> its title column, exactly as blank header cells
 * there would have been (see CvrWidenInfo). *out_added is FALSE, and nothing changes,
 * when the last column is a key column or blank (no contest to extend). Returns FALSE
 * only on OOM. */
static BOOL cvr_add_seat_columns(CvrLoadCtx *ctx, uint32_t ncols_new, BOOL *out_added)
{
    EeCvrTable *t = ctx->t;
    wchar_t **titles;
    uint32_t *group;
    uint32_t g, c, seat = 0;

    *out_added = FALSE;
    if (ncols_new <= t->ncols || t->ncols <= t->frozen_count)
    {
        return TRUE;
    }
    g = t->col_group[t->ncols - 1];
    if (g < t->frozen_count || wstr_blank(t->col_titles[g]))
    {
        return TRUE;
    }
    titles = (wchar_t **)realloc(t->col_titles, (size_t)ncols_new * sizeof(wchar_t *));
    if (titles == NULL)
    {
        return FALSE;
    }
    t->col_titles = titles;
    group = (uint32_t *)realloc(t->col_group, (size_t)ncols_new * sizeof(uint32_t));
    if (group == NULL)
    {
        return FALSE;
    }
    t->col_group = group;
    if (ctx->repeat_out != NULL && *ctx->repeat_out != NULL)
    {
        uint8_t *rf = (uint8_t *)realloc(*ctx->repeat_out, ncols_new);
        if (rf == NULL)
        {
            return FALSE;
        }
        ZeroMemory(rf + t->ncols, ncols_new - t->ncols);
        *ctx->repeat_out = rf;
    }
    for (c = g; c < t->ncols; c++)
    {
        seat += (t->col_group[c] == g) ? 1u : 0u;
    }
    for (c = t->ncols; c < ncols_new; c++)
    {
        size_t need = wcslen(t->col_titles[g]) + 16; /* title + " (" + digits + ")" + NUL */
        wchar_t *d = (wchar_t *)malloc(need * sizeof(wchar_t));
        if (d == NULL)
        {
            while (c > t->ncols)
            {
                free(t->col_titles[--c]);
            }
            return FALSE;
        }
        seat++;
        StringCchPrintfW(d, need, L"%s (%u)", t->col_titles[g], seat);
        t->col_titles[c] = d;
        t->col_group[c] = g;
    }
    t->ncols = ncols_new;
    *out_added = TRUE;
    return TRUE;
}

/* Confirm a later file's header matches the established schema. The two may differ
 * only by unnamed seat columns at the end: a header that stops short (Apache POI writes
 * no blank cells) or one that adds blank cells, which become seats as in the first
 * file. */
static BOOL header_matches(CvrLoadCtx *ctx, const char *const *cells, uint32_t ncells)
{
    EeCvrTable *t = ctx->t;
    const uint8_t *rf = (ctx->repeat_out != NULL) ? *ctx->repeat_out : NULL;
    wchar_t **titles = NULL;
    uint32_t *group = NULL;
    uint32_t i;
    uint32_t n = (ncells < t->ncols) ? ncells : t->ncols;
    BOOL ok = TRUE;

    /* Derive the same effective titles as the first file so a matching "vote for N"
     * layout is accepted (blank continuation columns line up identically). */
    if (!cvr_build_titles(cells, ncells, TRUE, &titles, &group))
    {
        return FALSE;
    }
    for (i = 0; i < n && ok; i++)
    {
        ok = (wcscmp(titles[i], t->col_titles[i]) == 0);
    }
    /* Omitted: only unnamed seat columns (not a named repeat of a contest title). */
    for (i = ncells; i < t->ncols && ok; i++)
    {
        ok = (t->col_group[i] != i && (rf == NULL || rf[i] == 0));
    }
    /* Added: only blank cells continuing the last contest. */
    for (i = t->ncols; i < ncells && ok; i++)
    {
        ok = (group[i] != i && !cell_has_text(cells[i]));
    }
    for (i = 0; i < ncells; i++)
    {
        free(titles[i]);
    }
    free(titles);
    free(group);
    if (ok && ncells > t->ncols)
    {
        BOOL added = FALSE;
        ok = cvr_add_seat_columns(ctx, ncells, &added) && added;
    }
    return ok;
}

/* Intern @p cells into a new physical row. When @p skip_if_no_contest is TRUE a row
 * with no non-blank cell beyond the frozen key columns is discarded (ES&S export
 * artifact guard); when FALSE every row is kept (the Hart builder, where a blank
 * ballot sheet is still a real record). Returns FALSE only on OOM. */
static BOOL cvr_store_row(EeCvrTable *t,
                          const char *const *cells,
                          uint32_t ncells,
                          BOOL skip_if_no_contest,
                          wchar_t *err,
                          size_t errcch)
{
    uint32_t c;
    uint32_t limit = (ncells < t->ncols) ? ncells : t->ncols;
    size_t row_start_ent;
    BOOL saw_contest = FALSE;

    if (!ensure_rows(t))
    {
        cvr_set_err(err, errcch, L"Out of memory loading ballots.");
        return FALSE;
    }
    row_start_ent = t->nent;
    for (c = 0; c < limit; c++)
    {
        const char *v = cells[c];
        char stackbuf[256];
        char *heapbuf = NULL;
        char *dst;
        size_t vlen;
        uint32_t id;
        if (v == NULL || v[0] == '\0')
        {
            continue; /* sparse: skip blanks */
        }
        /* Normalize stray whitespace before interning so equivalent selections
         * (e.g. "John Cornyn" vs "John   Cornyn") share one value + one tally. */
        vlen = strlen(v);
        dst = (vlen < sizeof(stackbuf)) ? stackbuf : (heapbuf = (char *)malloc(vlen + 1));
        if (dst == NULL)
        {
            cvr_set_err(err, errcch, L"Out of memory loading ballots.");
            return FALSE;
        }
        vlen = normalize_ws(v, dst);
        if (vlen == 0)
        {
            free(heapbuf);
            continue; /* value was only whitespace -> treat as blank */
        }
        if (!val_intern(t, dst, vlen, &id))
        {
            free(heapbuf);
            cvr_set_err(err, errcch, L"Out of memory interning values.");
            return FALSE;
        }
        free(heapbuf);
        if (!ensure_ent(t, 1))
        {
            cvr_set_err(err, errcch, L"Out of memory loading ballots.");
            return FALSE;
        }
        t->ent_col[t->nent] = c;
        t->ent_val[t->nent] = id;
        t->nent++;
        if (c >= t->frozen_count)
        {
            saw_contest = TRUE;
        }
    }
    /* Drop a row that carries no contest selection (no non-blank cell beyond the
     * frozen key columns). A real ballot always records a value -- a candidate,
     * `undervote`, or `overvote` -- in every contest on its style, and a
     * continuation card in a multi-card CVR carries its own page's contests, so a
     * row with only key columns (or none) filled is never a countable ballot.
     * This absorbs export artifacts that would otherwise inflate the ballot-record
     * count and trip the multi-card heuristic: the trailing `,,,,` line Excel
     * appends when saving a sheet as CSV, and the occasional record Excel breaks
     * with a spurious unquoted newline after the first field (leaving a lone
     * Cast-Vote-Record-id line plus a headless row whose contests are still
     * column-aligned and tally correctly). Keeps `.xlsx` and delimited-text
     * exports of the same election consistent. */
    if (skip_if_no_contest && !saw_contest)
    {
        t->nent = row_start_ent; /* discard any key-only entries */
        return TRUE;
    }
    t->row_start[t->nrows + 1] = (uint32_t)t->nent;
    t->view_index[t->nrows] = t->nrows;
    t->nrows++;
    return TRUE;
}

static BOOL append_data_row(CvrLoadCtx *ctx, const char *const *cells, uint32_t ncells)
{
    /* After a header rejoin the rows still carry the split width's blank padding;
     * count any row with a value out there, which the rejoin would have dropped. */
    if (ctx->header_joined > 0 && ncells > ctx->t->ncols)
    {
        uint32_t c;
        for (c = ctx->t->ncols; c < ncells; c++)
        {
            if (cells[c] != NULL && cells[c][0] != '\0')
            {
                ctx->overflow_rows++;
                break;
            }
        }
    }
    /* Otherwise a value past a short header is another seat of the last contest
     * (CvrWidenInfo): add the columns it needs before storing the row. */
    else if (ctx->widen != NULL && ncells > ctx->widen->header_width)
    {
        uint32_t last = ncells;
        while (last > ctx->widen->header_width && !cell_has_text(cells[last - 1]))
        {
            last--;
        }
        if (last > ctx->widen->header_width)
        {
            BOOL added = FALSE;
            if (ctx->widen->rows++ == 0)
            {
                ctx->widen->leaf = ctx->path_leaf;
            }
            if (last > ctx->t->ncols && !cvr_add_seat_columns(ctx, last, &added))
            {
                cvr_set_err(ctx->err, ctx->errcch, L"Out of memory.");
                return FALSE;
            }
        }
    }
    return cvr_store_row(ctx->t, cells, ncells, TRUE, ctx->err, ctx->errcch);
}

/* Public builder entry used by the Hart loader: appends a row, keeping blank sheets. */
BOOL EeCvr_BuildAppendRow(EeCvrTable *t, const char *const *cells, uint32_t ncells)
{
    if (t == NULL)
    {
        return FALSE;
    }
    return cvr_store_row(t, cells, ncells, FALSE, NULL, 0);
}

static BOOL cvr_row_sink(void *vctx, const char *const *cells, uint32_t ncells)
{
    CvrLoadCtx *ctx = (CvrLoadCtx *)vctx;

    if (!ctx->got_header)
    {
        char **joined = NULL;
        uint32_t nj = ncells;
        BOOL ok;
        uint32_t k;
        if (ncells == 0)
        {
            return TRUE; /* skip a leading blank row */
        }
        if (!cvr_rejoin_header(cells, ncells, &joined, &nj, &ctx->header_joined))
        {
            cvr_set_err(ctx->err, ctx->errcch, L"Out of memory.");
            ctx->failed = TRUE;
            return FALSE;
        }
        ctx->header_raw = ncells;
        if (joined != NULL)
        {
            cells = (const char *const *)joined;
            ncells = nj;
        }
        ok = ctx->is_first_file ? establish_header(ctx, cells, ncells)
                                : header_matches(ctx, cells, ncells);
        if (joined != NULL)
        {
            for (k = 0; k < nj; k++)
            {
                free(joined[k]);
            }
            free(joined);
        }
        if (!ok && ctx->is_first_file)
        {
            ctx->failed = TRUE;
            return FALSE;
        }
        if (!ok)
        {
            wchar_t msg[400];
            StringCchPrintfW(msg,
                             ARRAYSIZE(msg),
                             L"The file \"%s\" has a different column layout than the "
                             L"first file selected.\n\nAll Cast Vote Record files loaded "
                             L"together must have identical headers. No data was loaded.",
                             (ctx->path_leaf != NULL) ? ctx->path_leaf : L"(unknown)");
            cvr_set_err(ctx->err, ctx->errcch, msg);
            ctx->failed = TRUE;
            return FALSE;
        }
        ctx->got_header = TRUE;
        return TRUE;
    }

    if (!append_data_row(ctx, cells, ncells))
    {
        ctx->failed = TRUE;
        return FALSE;
    }
    return TRUE;
}

/* TRUE if @p path ends (case-insensitively) with @p ext (which includes the dot). */
static BOOL path_has_ext(const wchar_t *path, const wchar_t *ext)
{
    size_t pl = wcslen(path);
    size_t el = wcslen(ext);
    return pl >= el && _wcsicmp(path + (pl - el), ext) == 0;
}

static const wchar_t *path_leaf(const wchar_t *path)
{
    const wchar_t *leaf = path;
    const wchar_t *p;
    for (p = path; *p != L'\0'; p++)
    {
        if (*p == L'\\' || *p == L'/')
        {
            leaf = p + 1;
        }
    }
    return leaf;
}

/* Remap a single file's progress (percent 0..100, per-file row count) into an overall
 * value across a multi-file load, so the UI shows one continuous bar and a cumulative
 * ballot count instead of restarting at each file. */
typedef struct CvrMultiProg
{
    EeLoadProgressFn fn;
    void *user;
    int f;              /* current file index (0-based) */
    int count;          /* total files */
    uint32_t rows_base; /* rows finished in prior files */
} CvrMultiProg;

static BOOL cvr_multi_prog(const EeLoadProgress *pr, void *user)
{
    CvrMultiProg *w = (CvrMultiProg *)user;
    EeLoadProgress o = *pr;
    o.percent =
        (uint32_t)(((uint64_t)(uint32_t)w->f * 100u + pr->percent) / (uint32_t)w->count);
    if (o.percent > 100u)
    {
        o.percent = 100u;
    }
    o.rows_loaded = w->rows_base + pr->rows_loaded;
    o.scanning = 0; /* the ES&S readers have no discovery pass */
    return (w->fn != NULL) ? w->fn(&o, w->user) : TRUE;
}

/*
 * Settle each run of a title repeated with its contest id (marked in @p repeat by
 * establish_header; cvr_build_titles made them continuations for now). When some
 * ballot fills two of the run's columns they are the seats of one "vote for N"
 * contest (Travis County G26: every ballot with "Wells Branch ... (54581)" fills all
 * three). When no ballot does, they are separate races that share a title and id
 * (DeKalb County IL 2022 primary: "FOR UNITED STATES SENATOR (150)" once per party):
 * each column becomes its own contest again, with the plain title. Returns FALSE
 * only on OOM.
 */
static BOOL cvr_settle_repeat_runs(EeCvrTable *t, const uint8_t *repeat)
{
    uint32_t *run_of = NULL; /* column -> run (its title column) + 1, 0 = none */
    uint32_t *last_row = NULL;
    uint8_t *cnt = NULL;
    uint8_t *seats = NULL;
    uint32_t c, r;
    BOOL any = FALSE, ok = FALSE;

    for (c = 0; c < t->ncols; c++)
    {
        any = any || repeat[c] != 0;
    }
    if (!any)
    {
        return TRUE;
    }
    run_of = (uint32_t *)calloc(t->ncols, sizeof(uint32_t));
    last_row = (uint32_t *)malloc((size_t)t->ncols * sizeof(uint32_t));
    cnt = (uint8_t *)calloc(t->ncols, 1);
    seats = (uint8_t *)calloc(t->ncols, 1);
    if (run_of == NULL || last_row == NULL || cnt == NULL || seats == NULL)
    {
        goto done;
    }
    for (c = 0; c < t->ncols; c++)
    {
        last_row[c] = UINT32_MAX;
        if (repeat[c])
        {
            run_of[c] = t->col_group[c] + 1;
            run_of[t->col_group[c]] = t->col_group[c] + 1;
        }
    }
    for (r = 0; r < t->nrows; r++)
    {
        uint32_t e;
        for (e = t->row_start[r]; e < t->row_start[r + 1]; e++)
        {
            uint32_t g = run_of[t->ent_col[e]];
            if (g == 0)
            {
                continue;
            }
            g--;
            if (last_row[g] != r)
            {
                last_row[g] = r;
                cnt[g] = 0;
            }
            if (++cnt[g] >= 2)
            {
                seats[g] = 1;
            }
        }
    }
    for (c = 0; c < t->ncols; c++)
    {
        uint32_t g = t->col_group[c];
        if (repeat[c] && !seats[g])
        {
            size_t n = wcslen(t->col_titles[g]) + 1;
            wchar_t *d = (wchar_t *)malloc(n * sizeof(wchar_t));
            if (d == NULL)
            {
                goto done;
            }
            StringCchCopyW(d, n, t->col_titles[g]);
            free(t->col_titles[c]);
            t->col_titles[c] = d;
            t->col_group[c] = c;
        }
    }
    ok = TRUE;

done:
    free(run_of);
    free(last_row);
    free(cnt);
    free(seats);
    return ok;
}

/* Add to t->load_note what was done with ballot values past the header (CvrWidenInfo):
 * read as more seats of the last contest, or, with no contest to extend, dropped. A
 * failed allocation leaves the note as it was. */
static void cvr_note_widen(EeCvrTable *t, const CvrWidenInfo *w)
{
    const wchar_t *leaf = (w->leaf != NULL) ? w->leaf : L"(unknown)";
    const wchar_t *old = (t->load_note != NULL) ? t->load_note : L"";
    BOOL added = (t->ncols > w->header_width);
    const wchar_t *contest = added ? t->col_titles[t->col_group[t->ncols - 1]] : L"";
    size_t cch = wcslen(old) + wcslen(leaf) + wcslen(contest) + 600;
    wchar_t *note = (wchar_t *)malloc(cch * sizeof(wchar_t));

    if (note == NULL)
    {
        return;
    }
    StringCchCopyW(note, cch, old);
    if (old[0] != L'\0')
    {
        StringCchCatW(note, cch, L"\n\n");
    }
    if (added)
    {
        StringCchPrintfW(note + wcslen(note),
                         cch - wcslen(note),
                         L"The header row of \"%s\" names %u columns, but %u ballot rows have "
                         L"values in the %u columns after them. Election Explorer loaded those "
                         L"as more seats of the last contest, \"%s\", as if their header cells "
                         L"were blank.",
                         leaf,
                         w->header_width,
                         w->rows,
                         t->ncols - w->header_width,
                         contest);
    }
    else
    {
        StringCchPrintfW(note + wcslen(note),
                         cch - wcslen(note),
                         L"Warning: %u ballot rows in \"%s\" have values past the header row's "
                         L"last column (%u columns). Those values were not loaded.",
                         w->rows,
                         leaf,
                         w->header_width);
    }
    free(t->load_note);
    t->load_note = note;
}

EeLoadStatus EeCvr_LoadFromFiles(const wchar_t *const *paths,
                                 int count,
                                 EeCvrTable *out,
                                 volatile LONG *cancel_flag,
                                 EeLoadProgressFn progress_fn,
                                 void *progress_user,
                                 wchar_t *error_message,
                                 size_t error_cch)
{
    int f;
    CvrMultiProg mp;
    EeLoadProgressFn eff_fn = NULL;
    void *eff_user = NULL;
    uint32_t joined = 0, raw = 0, overflow = 0;
    const wchar_t *joined_leaf = NULL;
    uint8_t *repeat = NULL; /* repeated-title continuation flags (establish_header) */
    CvrWidenInfo widen;

    ZeroMemory(&widen, sizeof(widen));
    if (paths == NULL || out == NULL || count <= 0)
    {
        cvr_set_err(error_message, error_cch, L"Invalid arguments.");
        return EeLoadStatus_Error;
    }
    EeCvr_Clear(out);

    if (progress_fn != NULL)
    {
        mp.fn = progress_fn;
        mp.user = progress_user;
        mp.count = count;
        mp.rows_base = 0;
        mp.f = 0;
        eff_fn = cvr_multi_prog;
        eff_user = &mp;
    }

    for (f = 0; f < count; f++)
    {
        CvrLoadCtx ctx;
        EeLoadStatus s;
        ZeroMemory(&ctx, sizeof(ctx));
        ctx.t = out;
        ctx.is_first_file = (f == 0);
        ctx.got_header = FALSE;
        ctx.path_leaf = path_leaf(paths[f]);
        ctx.err = error_message;
        ctx.errcch = error_cch;
        ctx.repeat_out = &repeat;
        ctx.widen = &widen;
        mp.f = f;

        if (path_has_ext(paths[f], L".xlsx"))
        {
            s = EeXlsx_ReadSheet(paths[f],
                                 0,
                                 cvr_row_sink,
                                 &ctx,
                                 cancel_flag,
                                 eff_fn,
                                 eff_user,
                                 error_message,
                                 error_cch);
        }
        else
        {
            /* .csv / .tsv / .txt (or anything else): delimited text. */
            s = EeCsv_ReadSheet(paths[f],
                                cvr_row_sink,
                                &ctx,
                                cancel_flag,
                                eff_fn,
                                eff_user,
                                error_message,
                                error_cch);
        }
        mp.rows_base = out->nrows; /* cumulative rows actually stored so far */
        if (f == 0 && ctx.header_joined > 0)
        {
            joined = ctx.header_joined;
            raw = ctx.header_raw;
            joined_leaf = ctx.path_leaf;
        }
        overflow += ctx.overflow_rows;
        if (ctx.failed)
        {
            EeCvr_Clear(out);
            free(repeat);
            return EeLoadStatus_Error;
        }
        if (s == EeLoadStatus_Cancelled)
        {
            EeCvr_Clear(out);
            free(repeat);
            cvr_set_err(error_message, error_cch, L"Load cancelled.");
            return EeLoadStatus_Cancelled;
        }
        if (s != EeLoadStatus_Ok)
        {
            EeCvr_Clear(out);
            free(repeat);
            return EeLoadStatus_Error;
        }
    }

    if (out->ncols == 0)
    {
        EeCvr_Clear(out);
        free(repeat);
        cvr_set_err(error_message, error_cch, L"No Cast Vote Record data was found.");
        return EeLoadStatus_Error;
    }
    if (repeat != NULL && !cvr_settle_repeat_runs(out, repeat))
    {
        EeCvr_Clear(out);
        free(repeat);
        cvr_set_err(error_message, error_cch, L"Out of memory.");
        return EeLoadStatus_Error;
    }
    free(repeat);
    if (joined > 0)
    {
        /* Say what the rejoin did, so a reader knows the columns were rebuilt. */
        const size_t cch = 900;
        wchar_t *note = (wchar_t *)malloc(cch * sizeof(wchar_t));
        if (note != NULL)
        {
            StringCchPrintfW(note,
                             cch,
                             L"The header row of \"%s\" is not quoted, so %u contest names "
                             L"that contain a comma were split at their commas (%u header "
                             L"cells). Election Explorer rejoined them (each piece after a "
                             L"comma starts with a space, and the name ends with its contest "
                             L"id), giving %u columns.",
                             (joined_leaf != NULL) ? joined_leaf : L"(unknown)",
                             joined,
                             raw,
                             out->ncols);
            if (overflow > 0)
            {
                wchar_t more[300];
                StringCchPrintfW(more,
                                 ARRAYSIZE(more),
                                 L"\n\nWarning: %u ballot rows have a value past the last "
                                 L"rejoined column. Those values were not loaded.",
                                 overflow);
                StringCchCatW(note, cch, more);
            }
            out->load_note = note;
        }
    }
    if (widen.rows > 0)
    {
        cvr_note_widen(out, &widen);
    }
    return EeLoadStatus_Ok;
}

/* -------------------------------------------------------------------------- */
/* Cell access + sorting                                                      */
/* -------------------------------------------------------------------------- */

/* UTF-8 value for a physical row/col, or "" if blank. */
static const char *cvr_cell_utf8(const EeCvrTable *t, uint32_t row, uint32_t col)
{
    uint32_t lo = t->row_start[row];
    uint32_t hi = t->row_start[row + 1];
    while (lo < hi)
    {
        uint32_t mid = lo + (hi - lo) / 2;
        uint32_t mc = t->ent_col[mid];
        if (mc == col)
        {
            return t->val_pool + t->val_off[t->ent_val[mid]];
        }
        if (mc < col)
        {
            lo = mid + 1;
        }
        else
        {
            hi = mid;
        }
    }
    return "";
}

BOOL EeCvr_GetCellW(const EeCvrTable *t, uint32_t row, uint32_t col, wchar_t *buf, size_t cch)
{
    const char *v;
    if (t == NULL || buf == NULL || cch == 0 || row >= t->nrows || col >= t->ncols)
    {
        if (buf != NULL && cch > 0)
        {
            buf[0] = L'\0';
        }
        return FALSE;
    }
    v = cvr_cell_utf8(t, row, col);
    if (v[0] == '\0')
    {
        buf[0] = L'\0';
        return TRUE;
    }
    if (MultiByteToWideChar(CP_UTF8, 0, v, -1, buf, (int)cch) <= 0)
    {
        buf[cch - 1] = L'\0';
    }
    return TRUE;
}

BOOL EeCvr_GetViewCellW(const EeCvrTable *t,
                        uint32_t view_row,
                        uint32_t col,
                        wchar_t *buf,
                        size_t cch)
{
    if (t == NULL || view_row >= t->nrows)
    {
        if (buf != NULL && cch > 0)
        {
            buf[0] = L'\0';
        }
        return FALSE;
    }
    return EeCvr_GetCellW(t, t->view_index[view_row], col, buf, cch);
}

/* -------------------------------------------------------------------------- */
/* Delimited-text export                                                      */
/* -------------------------------------------------------------------------- */

typedef struct CvrTextBuf
{
    char *data;
    size_t len;
    size_t cap;
} CvrTextBuf;

static BOOL cvr_tb_reserve(CvrTextBuf *b, size_t extra)
{
    if (b->len + extra + 1 > b->cap)
    {
        size_t nc = (b->cap == 0) ? 8192 : b->cap;
        char *nb;
        while (nc < b->len + extra + 1)
        {
            if (nc > (size_t)-1 / 2)
            {
                nc = b->len + extra + 1;
                break;
            }
            nc *= 2;
        }
        nb = (char *)realloc(b->data, nc);
        if (nb == NULL)
        {
            return FALSE;
        }
        b->data = nb;
        b->cap = nc;
    }
    return TRUE;
}

static BOOL cvr_tb_append(CvrTextBuf *b, const char *s, size_t n)
{
    if (n == 0)
    {
        return TRUE;
    }
    if (!cvr_tb_reserve(b, n))
    {
        return FALSE;
    }
    memcpy(b->data + b->len, s, n);
    b->len += n;
    b->data[b->len] = '\0';
    return TRUE;
}

/* Append one UTF-8 field, RFC-4180 quoted when it contains the delimiter, a quote,
 * or a newline. */
static BOOL cvr_tb_append_field(CvrTextBuf *b, const char *s, char delim)
{
    const char *p;
    BOOL quote = FALSE;
    if (s == NULL)
    {
        s = "";
    }
    for (p = s; *p != '\0'; p++)
    {
        if (*p == delim || *p == '"' || *p == '\n' || *p == '\r')
        {
            quote = TRUE;
            break;
        }
    }
    if (!quote)
    {
        return cvr_tb_append(b, s, strlen(s));
    }
    if (!cvr_tb_append(b, "\"", 1))
    {
        return FALSE;
    }
    for (p = s; *p != '\0'; p++)
    {
        if (*p == '"')
        {
            if (!cvr_tb_append(b, "\"\"", 2))
            {
                return FALSE;
            }
        }
        else if (!cvr_tb_append(b, p, 1))
        {
            return FALSE;
        }
    }
    return cvr_tb_append(b, "\"", 1);
}

/* Append a wide column title as a UTF-8 field. */
static BOOL cvr_tb_append_wide_field(CvrTextBuf *b, const wchar_t *w, char delim)
{
    char stackbuf[512];
    char *heap = NULL;
    char *u8 = stackbuf;
    int need;
    BOOL ok;
    if (w == NULL)
    {
        w = L"";
    }
    need = WideCharToMultiByte(CP_UTF8, 0, w, -1, NULL, 0, NULL, NULL);
    if (need <= 0)
    {
        return cvr_tb_append_field(b, "", delim);
    }
    if ((size_t)need > sizeof(stackbuf))
    {
        heap = (char *)malloc((size_t)need);
        if (heap == NULL)
        {
            return FALSE;
        }
        u8 = heap;
    }
    WideCharToMultiByte(CP_UTF8, 0, w, -1, u8, need, NULL, NULL);
    ok = cvr_tb_append_field(b, u8, delim);
    free(heap);
    return ok;
}

BOOL EeCvr_FormatDelimitedUtf8(const EeCvrTable *t,
                               const uint32_t *rows,
                               uint32_t n_rows,
                               char delim,
                               BOOL include_header,
                               char **out_text,
                               size_t *out_len)
{
    CvrTextBuf b;
    uint32_t r;
    uint32_t c;

    ZeroMemory(&b, sizeof(b));
    if (out_text == NULL)
    {
        return FALSE;
    }
    *out_text = NULL;
    if (out_len != NULL)
    {
        *out_len = 0;
    }
    if (t == NULL || (n_rows > 0 && rows == NULL))
    {
        return FALSE;
    }
    if (delim == '\0')
    {
        delim = ',';
    }

    if (include_header)
    {
        for (c = 0; c < t->ncols; c++)
        {
            /* A "vote for N" contest occupies several columns; only the first is
             * titled and the continuation columns carry a BLANK header in the source
             * (that is how the loader regroups them via col_group). col_titles holds
             * derived display titles ("<contest> (2)", "(3)") for those columns, so
             * write a blank header for them here instead — otherwise a re-import would
             * see distinct non-blank titles and split the race into N separate
             * single-seat contests, changing the tabulation. */
            const wchar_t *title = t->col_titles[c];
            if (t->col_group != NULL && t->col_group[c] != c)
            {
                title = L"";
            }
            if (c > 0 && !cvr_tb_append(&b, &delim, 1))
            {
                goto fail;
            }
            if (!cvr_tb_append_wide_field(&b, title, delim))
            {
                goto fail;
            }
        }
        if (!cvr_tb_append(&b, "\r\n", 2))
        {
            goto fail;
        }
    }

    for (r = 0; r < n_rows; r++)
    {
        uint32_t phys = rows[r];
        if (phys >= t->nrows)
        {
            continue;
        }
        for (c = 0; c < t->ncols; c++)
        {
            if (c > 0 && !cvr_tb_append(&b, &delim, 1))
            {
                goto fail;
            }
            if (!cvr_tb_append_field(&b, cvr_cell_utf8(t, phys, c), delim))
            {
                goto fail;
            }
        }
        if (!cvr_tb_append(&b, "\r\n", 2))
        {
            goto fail;
        }
    }

    if (b.data == NULL)
    {
        b.data = (char *)malloc(1);
        if (b.data == NULL)
        {
            return FALSE;
        }
        b.data[0] = '\0';
        b.len = 0;
    }
    *out_text = b.data;
    if (out_len != NULL)
    {
        *out_len = b.len;
    }
    return TRUE;

fail:
    free(b.data);
    return FALSE;
}

static int __cdecl cvr_wide_cmp(void *ctx, const void *a, const void *b)
{
    (void)ctx;
    return _wcsicmp(*(const wchar_t *const *)a, *(const wchar_t *const *)b);
}

BOOL EeCvr_CollectColumnValues(const EeCvrTable *t,
                               uint32_t col,
                               uint32_t max_values,
                               wchar_t ***out_values,
                               uint32_t *out_count)
{
    unsigned char *seen;
    wchar_t **vals;
    uint32_t n = 0;
    size_t k;

    if (out_values == NULL || out_count == NULL)
    {
        return FALSE;
    }
    *out_values = NULL;
    *out_count = 0;
    if (t == NULL || col >= t->ncols || t->val_count == 0 || max_values == 0)
    {
        return TRUE;
    }
    seen = (unsigned char *)calloc(t->val_count, 1);
    vals = (wchar_t **)calloc(max_values, sizeof(wchar_t *));
    if (seen == NULL || vals == NULL)
    {
        free(seen);
        free(vals);
        return FALSE;
    }
    /* One interned value id per distinct selection in this column, across all rows.
     * ent_col/ent_val are the flat CSR entry arrays. */
    for (k = 0; k < t->nent && n < max_values; k++)
    {
        uint32_t vid;
        if (t->ent_col[k] != col)
        {
            continue;
        }
        vid = t->ent_val[k];
        if (vid >= t->val_count || seen[vid])
        {
            continue;
        }
        seen[vid] = 1;
        vals[n] = utf8_to_wide_alloc(t->val_pool + t->val_off[vid]);
        if (vals[n] == NULL)
        {
            uint32_t i;
            for (i = 0; i < n; i++)
            {
                free(vals[i]);
            }
            free(vals);
            free(seen);
            return FALSE;
        }
        n++;
    }
    free(seen);
    if (n > 1)
    {
        qsort_s(vals, n, sizeof(wchar_t *), cvr_wide_cmp, NULL);
    }
    *out_values = vals;
    *out_count = n;
    return TRUE;
}

/* TRUE if an interned (UTF-8, non-blank) value is a redaction placeholder such as
 * "<Redacted>" / "<REDACTED>" / "<Redact>": leading '<' (after any spaces) plus the
 * ASCII substring "redact" (case-insensitive). Redaction markers are ASCII, so a
 * byte-wise scan is sufficient. */
static BOOL cvr_is_redaction_marker(const char *s)
{
    const char *p = s;
    const char *q;
    if (s == NULL)
    {
        return FALSE;
    }
    while (*p == ' ' || *p == '\t')
    {
        p++;
    }
    if (*p != '<')
    {
        return FALSE;
    }
    for (q = p; *q != '\0'; q++)
    {
        if ((q[0] == 'r' || q[0] == 'R') && (q[1] == 'e' || q[1] == 'E') &&
            (q[2] == 'd' || q[2] == 'D') && (q[3] == 'a' || q[3] == 'A') &&
            (q[4] == 'c' || q[4] == 'C') && (q[5] == 't' || q[5] == 'T'))
        {
            return TRUE;
        }
    }
    return FALSE;
}

/* Case-insensitive compare of @p s (with leading/trailing ASCII spaces/tabs
 * trimmed) against @p key. Unlike wcieq_trimmed, both sides are case-folded, so the
 * key need not be pre-lowercased. */
static BOOL wcieq_trimmed_both(const wchar_t *s, const wchar_t *key)
{
    const wchar_t *end;
    while (*s == L' ' || *s == L'\t')
    {
        s++;
    }
    end = s;
    while (*end != L'\0')
    {
        end++;
    }
    while (end > s && (end[-1] == L' ' || end[-1] == L'\t'))
    {
        end--;
    }
    for (; s < end; s++, key++)
    {
        wchar_t a = *s;
        wchar_t b = *key;
        if (b == L'\0')
        {
            return FALSE;
        }
        if (a >= L'A' && a <= L'Z')
        {
            a = (wchar_t)(a - L'A' + L'a');
        }
        if (b >= L'A' && b <= L'Z')
        {
            b = (wchar_t)(b - L'A' + L'a');
        }
        if (a != b)
        {
            return FALSE;
        }
    }
    return *key == L'\0';
}

BOOL EeCvr_FindColumnByTitle(const EeCvrTable *t, const wchar_t *title, uint32_t *out_col)
{
    uint32_t c;
    if (out_col != NULL)
    {
        *out_col = 0;
    }
    if (t == NULL || title == NULL || t->col_titles == NULL)
    {
        return FALSE;
    }
    for (c = 0; c < t->ncols; c++)
    {
        if (t->col_titles[c] != NULL && wcieq_trimmed_both(t->col_titles[c], title))
        {
            if (out_col != NULL)
            {
                *out_col = c;
            }
            return TRUE;
        }
    }
    return FALSE;
}

BOOL EeCvr_ColumnHasReportableData(const EeCvrTable *t, uint32_t col)
{
    size_t k;
    if (t == NULL || col >= t->ncols)
    {
        return FALSE;
    }
    for (k = 0; k < t->nent; k++)
    {
        if (t->ent_col[k] != col)
        {
            continue;
        }
        /* Interned values are never blank; a column is reportable once any of its
         * values is real (not a redaction placeholder). */
        if (!cvr_is_redaction_marker(t->val_pool + t->val_off[t->ent_val[k]]))
        {
            return TRUE;
        }
    }
    return FALSE;
}

BOOL EeCvr_CollectColumnCounts(const EeCvrTable *t,
                               uint32_t col,
                               EeCvrValueCount **out_items,
                               uint32_t *out_count,
                               uint32_t *out_blank)
{
    uint32_t *counts;
    EeCvrValueCount *items;
    uint32_t n = 0;
    uint32_t nonblank = 0;
    size_t k;
    uint32_t vid;

    if (out_items == NULL || out_count == NULL || out_blank == NULL)
    {
        return FALSE;
    }
    *out_items = NULL;
    *out_count = 0;
    *out_blank = 0;
    if (t == NULL || col >= t->ncols)
    {
        return FALSE;
    }
    if (t->val_count == 0 || t->nent == 0)
    {
        *out_blank = t->nrows; /* every row is blank in this column */
        return TRUE;
    }
    counts = (uint32_t *)calloc(t->val_count, sizeof(uint32_t));
    if (counts == NULL)
    {
        return FALSE;
    }
    for (k = 0; k < t->nent; k++)
    {
        if (t->ent_col[k] != col)
        {
            continue;
        }
        vid = t->ent_val[k];
        if (vid < t->val_count)
        {
            if (counts[vid] == 0)
            {
                n++;
            }
            counts[vid]++;
            nonblank++;
        }
    }
    *out_blank = (t->nrows > nonblank) ? (t->nrows - nonblank) : 0;
    if (n == 0)
    {
        free(counts);
        return TRUE;
    }
    items = (EeCvrValueCount *)calloc(n, sizeof(EeCvrValueCount));
    if (items == NULL)
    {
        free(counts);
        return FALSE;
    }
    n = 0;
    for (vid = 0; vid < t->val_count; vid++)
    {
        if (counts[vid] == 0)
        {
            continue;
        }
        items[n].value = utf8_to_wide_alloc(t->val_pool + t->val_off[vid]);
        if (items[n].value == NULL)
        {
            uint32_t i;
            for (i = 0; i < n; i++)
            {
                free(items[i].value);
            }
            free(items);
            free(counts);
            return FALSE;
        }
        items[n].count = counts[vid];
        n++;
    }
    free(counts);
    *out_items = items;
    *out_count = n;
    return TRUE;
}

void EeCvr_FreeColumnCounts(EeCvrValueCount *items, uint32_t count)
{
    uint32_t i;
    if (items == NULL)
    {
        return;
    }
    for (i = 0; i < count; i++)
    {
        free(items[i].value);
    }
    free(items);
}

static BOOL all_digits(const char *s)
{
    if (*s == '\0')
    {
        return FALSE;
    }
    for (; *s != '\0'; s++)
    {
        if (*s < '0' || *s > '9')
        {
            return FALSE;
        }
    }
    return TRUE;
}

typedef struct CvrSortCtx
{
    const EeCvrTable *t;
    uint32_t col;
    int dir; /* +1 asc, -1 desc */
} CvrSortCtx;

static int compare_values(const char *a, const char *b)
{
    BOOL na = all_digits(a);
    BOOL nb = all_digits(b);
    if (na && nb)
    {
        size_t la = strlen(a);
        size_t lb = strlen(b);
        /* strip leading zeros for magnitude comparison */
        while (*a == '0' && a[1] != '\0')
        {
            a++;
            la--;
        }
        while (*b == '0' && b[1] != '\0')
        {
            b++;
            lb--;
        }
        if (la != lb)
        {
            return (la < lb) ? -1 : 1;
        }
        return strcmp(a, b);
    }
    return _stricmp(a, b);
}

static int __cdecl cvr_sort_cmp(void *ctxv, const void *pa, const void *pb)
{
    const CvrSortCtx *ctx = (const CvrSortCtx *)ctxv;
    uint32_t ra = *(const uint32_t *)pa;
    uint32_t rb = *(const uint32_t *)pb;
    const char *va = cvr_cell_utf8(ctx->t, ra, ctx->col);
    const char *vb = cvr_cell_utf8(ctx->t, rb, ctx->col);
    int c = compare_values(va, vb);
    if (c == 0)
    {
        /* stable tie-break by physical row */
        c = (ra < rb) ? -1 : (ra > rb) ? 1 : 0;
        return c;
    }
    return ctx->dir * c;
}

void EeCvr_SortByColumn(EeCvrTable *t, uint32_t col, BOOL ascending)
{
    CvrSortCtx ctx;
    if (t == NULL || t->nrows == 0 || col >= t->ncols)
    {
        return;
    }
    ctx.t = t;
    ctx.col = col;
    ctx.dir = ascending ? 1 : -1;
    qsort_s(t->view_index, t->nrows, sizeof(uint32_t), cvr_sort_cmp, &ctx);
}

/* -------------------------------------------------------------------------- */
/* Tabulation (Phase 2): count each selection per contest                     */
/* -------------------------------------------------------------------------- */

/* One aggregated (contest, selection) bucket, keyed by contest title column +
 * interned value id. */
typedef struct AggEntry
{
    uint32_t contest_col; /* col_group of the contest (its title column) */
    uint32_t val_id;      /* interned selection id                       */
    uint32_t count;
} AggEntry;

typedef struct AggMap
{
    int32_t *slots; /* index+1 into ents, 0 = empty */
    uint32_t cap;   /* power of two */
    AggEntry *ents;
    uint32_t n;
    uint32_t ncap;
} AggMap;

static uint32_t agg_hash(uint32_t cc, uint32_t vid)
{
    uint64_t k = ((uint64_t)cc << 32) | vid;
    k ^= k >> 33;
    k *= 0xff51afd7ed558ccdULL;
    k ^= k >> 33;
    return (uint32_t)k;
}

static BOOL agg_grow_slots(AggMap *m)
{
    uint32_t ncap = m->cap ? m->cap * 2 : 1024;
    int32_t *ns = (int32_t *)calloc(ncap, sizeof(int32_t));
    uint32_t i;
    if (ns == NULL)
    {
        return FALSE;
    }
    for (i = 0; i < m->n; i++)
    {
        uint32_t mask = ncap - 1;
        uint32_t h = agg_hash(m->ents[i].contest_col, m->ents[i].val_id) & mask;
        while (ns[h] != 0)
        {
            h = (h + 1) & mask;
        }
        ns[h] = (int32_t)(i + 1);
    }
    free(m->slots);
    m->slots = ns;
    m->cap = ncap;
    return TRUE;
}

static BOOL agg_bump(AggMap *m, uint32_t cc, uint32_t vid)
{
    uint32_t mask;
    uint32_t h;
    if (m->cap == 0 || (uint64_t)(m->n + 1) * 4 >= (uint64_t)m->cap * 3)
    {
        if (!agg_grow_slots(m))
        {
            return FALSE;
        }
    }
    mask = m->cap - 1;
    h = agg_hash(cc, vid) & mask;
    for (;;)
    {
        int32_t slot = m->slots[h];
        if (slot == 0)
        {
            if (m->n == m->ncap)
            {
                uint32_t nc = m->ncap ? m->ncap * 2 : 256;
                AggEntry *ne = (AggEntry *)realloc(m->ents, (size_t)nc * sizeof(AggEntry));
                if (ne == NULL)
                {
                    return FALSE;
                }
                m->ents = ne;
                m->ncap = nc;
            }
            m->ents[m->n].contest_col = cc;
            m->ents[m->n].val_id = vid;
            m->ents[m->n].count = 1;
            m->slots[h] = (int32_t)(m->n + 1);
            m->n++;
            return TRUE;
        }
        else
        {
            AggEntry *e = &m->ents[slot - 1];
            if (e->contest_col == cc && e->val_id == vid)
            {
                e->count++;
                return TRUE;
            }
        }
        h = (h + 1) & mask;
    }
}

/* Rank a selection so real candidates sort ahead of the non-candidate outcomes,
 * which are listed after the candidates in this fixed order: write-in, overvote,
 * undervote. 0 = candidate, 1 = write-in, 2 = overvote, 3 = undervote. */
static int cvr_selection_rank(const char *v)
{
    if (v == NULL || v[0] == '\0')
    {
        return 0;
    }
    if (_stricmp(v, "undervote") == 0)
    {
        return 3;
    }
    if (_stricmp(v, "overvote") == 0)
    {
        return 2;
    }
    if (_stricmp(v, "[write-in]") == 0 || _stricmp(v, "write-in") == 0 ||
        _stricmp(v, "writein") == 0 || _stricmp(v, "write in") == 0 ||
        _stricmp(v, "no image found") == 0)
    {
        /* "No image found" is an ES&S write-in whose scanned image wasn't retrieved;
         * official results count it in the write-in total, so treat it as a write-in
         * variant (grouped after candidates, merged into "write-in" when merging). */
        return 1;
    }
    return 0;
}

/* Sort: contest column asc; within a contest, candidates first (by count desc, then
 * name), then the non-candidate outcomes write-in, overvote, undervote. */
static int __cdecl agg_cmp(void *ctxv, const void *pa, const void *pb)
{
    const EeCvrTable *t = (const EeCvrTable *)ctxv;
    const AggEntry *a = (const AggEntry *)pa;
    const AggEntry *b = (const AggEntry *)pb;
    const char *va = t->val_pool + t->val_off[a->val_id];
    const char *vb = t->val_pool + t->val_off[b->val_id];
    int ra;
    int rb;
    if (a->contest_col != b->contest_col)
    {
        return (a->contest_col < b->contest_col) ? -1 : 1;
    }
    ra = cvr_selection_rank(va);
    rb = cvr_selection_rank(vb);
    if (ra != rb)
    {
        return (ra < rb) ? -1 : 1; /* candidates (0) first, then write-in/over/under */
    }
    if (a->count != b->count)
    {
        return (a->count > b->count) ? -1 : 1; /* higher tally first */
    }
    return _stricmp(va, vb);
}

/* Duplicate a wide string; returns NULL on OOM. */
static wchar_t *wcs_dup(const wchar_t *s)
{
    size_t n = wcslen(s) + 1;
    wchar_t *d = (wchar_t *)malloc(n * sizeof(wchar_t));
    if (d != NULL)
    {
        memcpy(d, s, n * sizeof(wchar_t));
    }
    return d;
}

/* Tabulate over @p rows (an array of @p nrows physical row indices) when @p rows is
 * non-NULL, else over all rows. See EeCvr_Tabulate / EeCvr_TabulateRows. */
static BOOL cvr_tabulate_core(const EeCvrTable *t,
                              const uint32_t *rows,
                              uint32_t nrows,
                              BOOL merge_writeins,
                              EeCvrTally **out_items,
                              uint32_t *out_count)
{
    static const wchar_t k_writein_label[] = L"write-in";
    AggMap m;
    uint32_t rr;
    uint32_t iter_n;
    uint32_t i;
    uint32_t out_n = 0;
    uint32_t prev_cc = 0;
    int prev_is_wi = 0;
    EeCvrTally *items = NULL;

    if (out_items == NULL || out_count == NULL)
    {
        return FALSE;
    }
    *out_items = NULL;
    *out_count = 0;
    if (t == NULL || t->nrows == 0 || t->ncols == 0)
    {
        return TRUE; /* nothing to tabulate */
    }
    iter_n = (rows != NULL) ? nrows : t->nrows;
    ZeroMemory(&m, sizeof(m));

    for (rr = 0; rr < iter_n; rr++)
    {
        uint32_t r = (rows != NULL) ? rows[rr] : rr;
        uint32_t lo;
        uint32_t hi;
        uint32_t k;
        if (r >= t->nrows)
        {
            continue;
        }
        lo = t->row_start[r];
        hi = t->row_start[r + 1];
        for (k = lo; k < hi; k++)
        {
            uint32_t c = t->ent_col[k];
            uint32_t cc;
            if (c < t->frozen_count)
            {
                continue; /* key columns are not contests */
            }
            cc = (t->col_group != NULL) ? t->col_group[c] : c;
            if (!agg_bump(&m, cc, t->ent_val[k]))
            {
                free(m.slots);
                free(m.ents);
                return FALSE;
            }
        }
    }

    if (m.n > 1)
    {
        qsort_s(m.ents, m.n, sizeof(AggEntry), agg_cmp, (void *)t);
    }

    items = (EeCvrTally *)calloc(m.n ? m.n : 1, sizeof(EeCvrTally));
    if (items == NULL)
    {
        free(m.slots);
        free(m.ents);
        return FALSE;
    }
    for (i = 0; i < m.n; i++)
    {
        uint32_t cc = m.ents[i].contest_col;
        const char *val = t->val_pool + t->val_off[m.ents[i].val_id];
        int is_wi = (cvr_selection_rank(val) == 1);

        /* Merge consecutive write-in variants of one contest into a single row.
         * The sort keeps a contest's write-in entries adjacent, so this collapses
         * the [write-in] image marker and any literal "Write-in" text together. */
        if (merge_writeins && is_wi && prev_is_wi && out_n > 0 && prev_cc == cc)
        {
            items[out_n - 1].count += m.ents[i].count;
            continue;
        }

        items[out_n].contest = wcs_dup(t->col_titles[cc]);
        items[out_n].selection =
            (merge_writeins && is_wi) ? wcs_dup(k_writein_label) : utf8_to_wide_alloc(val);
        items[out_n].count = m.ents[i].count;
        items[out_n].group = cc;
        if (items[out_n].contest == NULL || items[out_n].selection == NULL)
        {
            EeCvr_FreeTally(items, out_n + 1);
            free(m.slots);
            free(m.ents);
            return FALSE;
        }
        prev_cc = cc;
        prev_is_wi = is_wi;
        out_n++;
    }

    free(m.slots);
    free(m.ents);
    *out_items = items;
    *out_count = out_n;
    return TRUE;
}

BOOL EeCvr_Tabulate(const EeCvrTable *t,
                    BOOL merge_writeins,
                    EeCvrTally **out_items,
                    uint32_t *out_count)
{
    return cvr_tabulate_core(t, NULL, 0, merge_writeins, out_items, out_count);
}

BOOL EeCvr_TabulateRows(const EeCvrTable *t,
                        const uint32_t *rows,
                        uint32_t nrows,
                        BOOL merge_writeins,
                        EeCvrTally **out_items,
                        uint32_t *out_count)
{
    return cvr_tabulate_core(t, rows, nrows, merge_writeins, out_items, out_count);
}

/* Party rank for a tabulation contest name from its "REP "/"DEM " prefix:
 * 0 = the display-first party, 1 = the other party, 2 = non-partisan. */
static int cvr_tally_party_rank(const wchar_t *contest, int party_first)
{
    BOOL rep = (wcsncmp(contest, L"REP ", 4) == 0);
    BOOL dem = (wcsncmp(contest, L"DEM ", 4) == 0);
    if (!rep && !dem)
    {
        return 2;
    }
    /* party_first: 0 = REP first, 1 = DEM first. */
    if (party_first == 1)
    {
        return dem ? 0 : 1;
    }
    return rep ? 0 : 1;
}

void EeCvr_ReorderTallyByParty(EeCvrTally *items, uint32_t count, int party_first)
{
    /* Stable-partition whole contest groups (consecutive rows sharing a contest) so
     * the display-first party's contests come first, then the other party's, then
     * non-partisan contests -- preserving the category order within each block. Used
     * for primaries where tabulation is grouped by party. */
    EeCvrTally *tmp;
    uint32_t i;
    uint32_t out = 0;
    int pass;

    if (items == NULL || count < 2)
    {
        return;
    }
    tmp = (EeCvrTally *)malloc((size_t)count * sizeof(EeCvrTally));
    if (tmp == NULL)
    {
        return; /* leave order unchanged on OOM */
    }
    for (pass = 0; pass < 3; pass++)
    {
        i = 0;
        while (i < count)
        {
            /* extent of this contest group */
            uint32_t j = i + 1;
            while (j < count && wcscmp(items[j].contest, items[i].contest) == 0)
            {
                j++;
            }
            if (cvr_tally_party_rank(items[i].contest, party_first) == pass)
            {
                uint32_t k;
                for (k = i; k < j; k++)
                {
                    tmp[out++] = items[k];
                }
            }
            i = j;
        }
    }
    memcpy(items, tmp, (size_t)count * sizeof(EeCvrTally));
    free(tmp);
}

void EeCvr_FreeTally(EeCvrTally *items, uint32_t count)
{
    uint32_t i;
    if (items == NULL)
    {
        return;
    }
    for (i = 0; i < count; i++)
    {
        free(items[i].contest);
        free(items[i].selection);
    }
    free(items);
}

/* Case-insensitive substring test; @p needle must already be lowercase. */
static BOOL wcs_contains_ci(const wchar_t *hay, const wchar_t *needle)
{
    size_t nl = wcslen(needle);
    if (nl == 0)
    {
        return TRUE;
    }
    for (; *hay != L'\0'; hay++)
    {
        size_t i = 0;
        while (i < nl)
        {
            wchar_t a = hay[i];
            wchar_t b = needle[i];
            if (a >= L'A' && a <= L'Z')
            {
                a = (wchar_t)(a - L'A' + L'a');
            }
            if (a != b)
            {
                break;
            }
            i++;
        }
        if (i == nl)
        {
            return TRUE;
        }
    }
    return FALSE;
}

/* The top-of-ballot statewide contests that appear on page 1 of EVERY ballot
 * style (in every U.S. county/state): President, Governor, U.S. Senator. Excludes
 * "Lieutenant Governor". Matches the (possibly party-prefixed) contest title. */
static BOOL cvr_is_reference_contest(const wchar_t *title)
{
    return wcs_contains_ci(title, L"president") ||
           wcs_contains_ci(title, L"united states senator") ||
           (wcs_contains_ci(title, L"governor") && !wcs_contains_ci(title, L"lieutenant"));
}

BOOL EeCvr_HasMultiCard(const EeCvrTable *t)
{
    char *isref;
    uint32_t c;
    uint32_t r;
    uint32_t nref = 0;
    uint32_t extra = 0;

    if (t == NULL || t->nrows == 0 || t->ncols == 0)
    {
        return FALSE;
    }
    /* Hart CVRs record one row per ballot SHEET with an explicit "Sheet Number" key
     * column, and Dominion one row per scanned card with a "Card" column, so multi-card
     * is exact: any sheet/card numbered >= 2 means multi-card. (A Dominion ballot-marking
     * device session that holds every card of a ballot reads "1,2,..." -- one row per
     * ballot, so it does not count.) */
    for (c = 0; c < t->frozen_count && c < t->ncols; c++)
    {
        const wchar_t *title = t->col_titles[c];
        if (title != NULL &&
            (wcs_contains_ci(title, L"sheet number") || wcs_contains_ci(title, L"sheetnumber") ||
             wcieq_trimmed_both(title, L"card")))
        {
            wchar_t buf[32];
            for (r = 0; r < t->nrows; r++)
            {
                EeCvr_GetCellW(t, r, c, buf, ARRAYSIZE(buf));
                if (buf[0] != L'\0' && _wtoi(buf) >= 2)
                {
                    return TRUE;
                }
            }
            return FALSE;
        }
    }
    if (t->ncols <= t->frozen_count)
    {
        return FALSE;
    }
    /* Gate on the presence of a top-of-ballot reference contest. Without one (e.g. a
     * purely local election, or a runoff lacking these races) we do not judge. */
    isref = (char *)calloc(t->ncols, 1);
    if (isref == NULL)
    {
        return FALSE;
    }
    for (c = t->frozen_count; c < t->ncols; c++)
    {
        if (cvr_is_reference_contest(t->col_titles[c]))
        {
            isref[c] = 1;
            nref++;
        }
    }
    if (nref == 0)
    {
        free(isref);
        return FALSE;
    }
    /* A page-1 ballot always carries a reference contest; a continuation page carries
     * none. Count rows with no reference contest -- those are extra sheets. */
    for (r = 0; r < t->nrows; r++)
    {
        uint32_t a = t->row_start[r];
        uint32_t b = t->row_start[r + 1];
        uint32_t e;
        BOOL has = FALSE;
        for (e = a; e < b; e++)
        {
            if (isref[t->ent_col[e]])
            {
                has = TRUE;
                break;
            }
        }
        if (!has)
        {
            extra++;
        }
    }
    free(isref);

    /* Continuation sheets are a minority; the majority of rows are page-1 ballots
     * that carry a reference contest. (Combined-party CVRs never trip this: every
     * ballot carries its own party's top race, so extra == 0.) */
    return (extra > 0 && (uint64_t)extra * 2u < (uint64_t)t->nrows);
}

/* The sheet / card column of a Hart or Dominion CVR, or -1. */
static int cvr_sheet_column(const EeCvrTable *t)
{
    uint32_t c;
    for (c = 0; c < t->frozen_count && c < t->ncols; c++)
    {
        const wchar_t *title = t->col_titles[c];
        if (title != NULL && (wcs_contains_ci(title, L"sheet number") || wcs_contains_ci(title, L"sheetnumber") ||
                              wcieq_trimmed_both(title, L"card")))
        {
            return (int)c;
        }
    }
    return -1;
}

/* A row's ballot style without ES&S's " [2]" suffix (a style's other card variant), into @p out. */
static void cvr_base_style(const EeCvrTable *t, uint32_t r, int col, wchar_t *out, size_t cch)
{
    size_t n;
    out[0] = L'\0';
    if (col < 0)
    {
        return;
    }
    EeCvr_GetCellW(t, r, (uint32_t)col, out, cch);
    n = wcslen(out);
    while (n > 0 && out[n - 1] == L' ')
    {
        out[--n] = L'\0';
    }
    if (n > 2 && out[n - 1] == L']')
    {
        size_t k = n - 1;
        while (k > 0 && out[k - 1] >= L'0' && out[k - 1] <= L'9')
        {
            k--;
        }
        if (k > 0 && k < n - 1 && out[k - 1] == L'[')
        {
            k--;
            while (k > 0 && out[k - 1] == L' ')
            {
                k--;
            }
            out[k] = L'\0';
        }
    }
}

/* Ballots among @p rows of an ES&S multi-card CVR (no sheet column). A row with an entry in a
 * top-of-ballot contest (President, U.S. Senator, Governor; an "undervote" is an entry) is a
 * ballot's first card. ES&S writes "undervote" for each contest on a card, so a ballot style's
 * first-card contests are on (nearly) all of its first cards. Another row is a first card too
 * (a ballot whose top races are empty) when it holds at least half of those common contests,
 * and a continuation card otherwise. Ballot styles are compared without the " [2]" suffix.
 * Dallas County's November 2024 CVR: 873,455 rows, 858,562 ballots (its second cards hold only
 * the City of Dallas propositions G-U); Travis County's: 587,090 rows, each a ballot (235 of
 * them without the top races). */
static BOOL cvr_count_page_one(const EeCvrTable *t, const uint32_t *rows, uint32_t n, uint32_t *ballots)
{
    int style_col = -1;
    uint32_t c, r, i, nstyles = 0, cap = 0, hcap;
    char *isref = (char *)calloc(t->ncols ? t->ncols : 1, 1);
    uint32_t *row_style = (uint32_t *)malloc(((size_t)t->nrows + 1) * sizeof(uint32_t));
    wchar_t **keys = NULL;
    uint32_t *hash = NULL;
    uint32_t *nref = NULL;  /* per style: rows with a top-of-ballot contest */
    uint32_t *cnt = NULL;   /* [style][col]: those rows with an entry in col */
    uint32_t *nstrong = NULL; /* per style: its common contests */
    BOOL ok = FALSE;
    *ballots = 0;
    if (isref == NULL || row_style == NULL)
    {
        goto done;
    }
    for (c = t->frozen_count; c < t->ncols; c++)
    {
        isref[c] = (char)cvr_is_reference_contest(t->col_titles[c]);
    }
    for (c = 0; c < t->frozen_count && c < t->ncols; c++)
    {
        if (t->col_titles[c] != NULL &&
            (wcs_contains_ci(t->col_titles[c], L"ballot style") || wcs_contains_ci(t->col_titles[c], L"ballotstyle")))
        {
            style_col = (int)c;
            break;
        }
    }
    /* style ids, by an open-addressed hash of the base style names */
    hcap = 1024;
    while (hcap < t->nrows / 4 + 16 && hcap < (1u << 24))
    {
        hcap <<= 1;
    }
    hash = (uint32_t *)calloc(hcap, sizeof(uint32_t));
    if (hash == NULL)
    {
        goto done;
    }
    for (r = 0; r < t->nrows; r++)
    {
        wchar_t st[128];
        uint32_t h = 2166136261u, slot;
        const wchar_t *p;
        cvr_base_style(t, r, style_col, st, ARRAYSIZE(st));
        for (p = st; *p != L'\0'; p++)
        {
            h = (h ^ (uint32_t)*p) * 16777619u;
        }
        for (slot = h & (hcap - 1); hash[slot] != 0; slot = (slot + 1) & (hcap - 1))
        {
            if (wcscmp(keys[hash[slot] - 1], st) == 0)
            {
                break;
            }
        }
        if (hash[slot] == 0)
        {
            if (nstyles == cap)
            {
                uint32_t nc = cap ? cap * 2 : 64;
                wchar_t **nk = (wchar_t **)realloc(keys, nc * sizeof(wchar_t *));
                if (nk == NULL)
                {
                    goto done;
                }
                keys = nk;
                cap = nc;
            }
            if (nstyles + 1 >= hcap / 2 || (keys[nstyles] = _wcsdup(st)) == NULL)
            {
                goto done; /* far more styles than any election has */
            }
            hash[slot] = ++nstyles;
        }
        row_style[r] = hash[slot] - 1;
    }
    nref = (uint32_t *)calloc(nstyles ? nstyles : 1, sizeof(uint32_t));
    cnt = (uint32_t *)calloc((size_t)(nstyles ? nstyles : 1) * t->ncols, sizeof(uint32_t));
    if (nref == NULL || cnt == NULL)
    {
        goto done;
    }
    for (r = 0; r < t->nrows; r++)
    {
        uint32_t e, s = row_style[r];
        BOOL has = FALSE;
        for (e = t->row_start[r]; e < t->row_start[r + 1] && !has; e++)
        {
            has = isref[t->ent_col[e]] != 0;
        }
        if (has)
        {
            nref[s]++;
            for (e = t->row_start[r]; e < t->row_start[r + 1]; e++)
            {
                cnt[(size_t)s * t->ncols + t->ent_col[e]]++;
            }
        }
    }
    /* a style's common contests: on at least 99% of its first cards (not the top races) */
    nstrong = (uint32_t *)calloc(nstyles ? nstyles : 1, sizeof(uint32_t));
    if (nstrong == NULL)
    {
        goto done;
    }
    for (r = 0; r < nstyles; r++)
    {
        for (c = t->frozen_count; c < t->ncols; c++)
        {
            if (!isref[c] && nref[r] > 0 && (uint64_t)cnt[(size_t)r * t->ncols + c] * 100u >= (uint64_t)nref[r] * 99u)
            {
                nstrong[r]++;
            }
        }
    }
    for (i = 0; i < n; i++)
    {
        uint32_t e, s, held = 0;
        BOOL first;
        r = rows != NULL ? rows[i] : i;
        s = row_style[r];
        first = nref[s] == 0; /* nothing known of this style's cards */
        for (e = t->row_start[r]; e < t->row_start[r + 1] && !first; e++)
        {
            c = t->ent_col[e];
            if (c < t->frozen_count) /* the key columns (record, precinct, style) are on every row */
            {
                continue;
            }
            if (isref[c])
            {
                first = TRUE;
            }
            else if ((uint64_t)cnt[(size_t)s * t->ncols + c] * 100u >= (uint64_t)nref[s] * 99u)
            {
                held++;
            }
        }
        /* a first card whose top races are empty still holds most of the common contests; a
         * continuation card holds few (or, where most first cards come from ballot-marking
         * devices that print every contest, only the second card's) */
        /* (a style whose first cards hold only the top races has no other first card) */
        first = first || (nstrong[s] > 0 && held * 2u >= nstrong[s]);
        *ballots += first ? 1u : 0u;
    }
    ok = TRUE;
done:
    for (i = 0; keys != NULL && i < nstyles; i++)
    {
        free(keys[i]);
    }
    free(keys);
    free(hash);
    free(nref);
    free(cnt);
    free(nstrong);
    free(row_style);
    free(isref);
    return ok;
}

BOOL EeCvr_CardCounts(const EeCvrTable *t, const uint32_t *rows, uint32_t nrows, EeCvrCardCounts *out)
{
    uint32_t i, n;
    int sheet;
    if (t == NULL || out == NULL)
    {
        return FALSE;
    }
    n = rows != NULL ? nrows : t->nrows;
    out->rows = n;
    out->ballots = n;
    out->continuation = 0;
    out->method = EE_CVR_CARDS_ONE_PER_ROW;
    if (n == 0)
    {
        return TRUE;
    }
    sheet = cvr_sheet_column(t);
    if (sheet >= 0)
    {
        /* a row numbered 1 (or not numbered) starts a ballot: "1", "1,2" (a session) */
        out->method = EE_CVR_CARDS_SHEET_COLUMN;
        out->ballots = 0;
        for (i = 0; i < n; i++)
        {
            wchar_t buf[32];
            EeCvr_GetCellW(t, rows != NULL ? rows[i] : i, (uint32_t)sheet, buf, ARRAYSIZE(buf));
            if (buf[0] == L'\0' || _wtoi(buf) <= 1)
            {
                out->ballots++;
            }
        }
    }
    else if (EeCvr_HasMultiCard(t))
    {
        out->method = EE_CVR_CARDS_PAGE_ONE;
        if (!cvr_count_page_one(t, rows, n, &out->ballots))
        {
            return FALSE;
        }
    }
    out->continuation = out->rows - out->ballots;
    return TRUE;
}
