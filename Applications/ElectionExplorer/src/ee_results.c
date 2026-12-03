/**
 * @file ee_results.c
 * @brief Election results model, Clarity loaders, multi-file cross-check, tabulation and
 *        the reloadable export. See ee_results.h and docs/election-results-design.md.
 */

#include "ee_results.h"
#include "csv_sheet.h"
#include "ee_results_pdf.h"
#include "ee_results_dom.h"
#include "xlsx.h"

#include "third_party/miniz/miniz.h"

#include <stdlib.h>
#include <string.h>
#include <wchar.h>
#include <wctype.h>
#include <strsafe.h>

/* -------------------------------------------------------------------------- */
/* Small helpers                                                              */
/* -------------------------------------------------------------------------- */

/* Largest results file read into memory (Clarity detail files are tens of MB). */
#define RES_MAX_FILE_BYTES (1024u * 1024u * 1024u)
/* Detailed cross-check issues kept per source before the rest are only counted. */
#define RES_MAX_ISSUES_PER_SOURCE 100u

static void res_set_err(wchar_t *dst, size_t cch, const wchar_t *msg)
{
    if (dst != NULL && cch > 0)
    {
        StringCchCopyW(dst, cch, msg);
    }
}

static BOOL res_grow(void **arr, size_t *cap, size_t need, size_t elem)
{
    if (need > *cap)
    {
        size_t ncap = *cap ? *cap : 16;
        void *np;
        while (ncap < need)
        {
            if (ncap > ((size_t)1 << 40) / elem)
            {
                return FALSE;
            }
            ncap *= 2;
        }
        np = realloc(*arr, ncap * elem);
        if (np == NULL)
        {
            return FALSE;
        }
        *arr = np;
        *cap = ncap;
    }
    return TRUE;
}

static wchar_t *wdupn(const wchar_t *s, size_t n)
{
    wchar_t *d = (wchar_t *)malloc((n + 1) * sizeof(wchar_t));
    if (d != NULL)
    {
        if (n > 0)
        {
            memcpy(d, s, n * sizeof(wchar_t));
        }
        d[n] = L'\0';
    }
    return d;
}

static wchar_t *wdup(const wchar_t *s)
{
    return s != NULL ? wdupn(s, wcslen(s)) : NULL;
}

/* UTF-8 (n bytes, or -1 for NUL-terminated) -> new wide string. */
static wchar_t *u8dup(const char *s, int n)
{
    int wn;
    wchar_t *w;
    if (s == NULL)
    {
        return NULL;
    }
    if (n < 0)
    {
        n = (int)strlen(s);
    }
    wn = n > 0 ? MultiByteToWideChar(CP_UTF8, 0, s, n, NULL, 0) : 0;
    w = (wchar_t *)malloc(((size_t)wn + 1) * sizeof(wchar_t));
    if (w == NULL)
    {
        return NULL;
    }
    if (wn > 0)
    {
        MultiByteToWideChar(CP_UTF8, 0, s, n, w, wn);
    }
    w[wn] = L'\0';
    return w;
}

static BOOL is_ws(wchar_t c)
{
    return c == L' ' || c == L'\t' || c == L'\r' || c == L'\n' || c == 0x00A0;
}

/* Copy @p s into @p out with whitespace runs collapsed to one space and the ends trimmed
 * (exporters write "John   Cornyn"); truncated to @p cch. */
static void wnorm_buf(const wchar_t *s, wchar_t *out, size_t cch)
{
    size_t k = 0;
    BOOL space = FALSE;
    if (cch == 0)
    {
        return;
    }
    for (; s != NULL && *s != L'\0'; s++)
    {
        if (is_ws(*s))
        {
            space = k > 0;
            continue;
        }
        if (space && k + 1 < cch)
        {
            out[k++] = L' ';
        }
        space = FALSE;
        if (k + 1 < cch)
        {
            out[k++] = *s;
        }
    }
    out[k] = L'\0';
}

/* Heap copy of @p s with whitespace collapsed (see wnorm_buf). */
static wchar_t *wdup_norm(const wchar_t *s)
{
    size_t n = s != NULL ? wcslen(s) : 0;
    wchar_t *d = (wchar_t *)malloc((n + 1) * sizeof(wchar_t));
    if (d != NULL)
    {
        wnorm_buf(s != NULL ? s : L"", d, n + 1);
    }
    return d;
}

/* Trimmed copy of s[0..n). */
static wchar_t *wdup_trim(const wchar_t *s, size_t n)
{
    while (n > 0 && is_ws(s[0]))
    {
        s++;
        n--;
    }
    while (n > 0 && is_ws(s[n - 1]))
    {
        n--;
    }
    return wdupn(s, n);
}

/* Trim in place; returns s. */
static wchar_t *wtrim(wchar_t *s)
{
    size_t n = wcslen(s);
    size_t a = 0;
    while (a < n && is_ws(s[a]))
    {
        a++;
    }
    while (n > a && is_ws(s[n - 1]))
    {
        n--;
    }
    if (a > 0)
    {
        memmove(s, s + a, (n - a) * sizeof(wchar_t));
    }
    s[n - a] = L'\0';
    return s;
}

/* Case-insensitive substring search. */
static const wchar_t *wcsistr(const wchar_t *hay, const wchar_t *needle)
{
    size_t n = wcslen(needle);
    for (; *hay != L'\0'; hay++)
    {
        if (_wcsnicmp(hay, needle, n) == 0)
        {
            return hay;
        }
    }
    return NULL;
}

static BOOL wieq(const wchar_t *a, const wchar_t *b)
{
    return a != NULL && b != NULL && _wcsicmp(a, b) == 0;
}

/* Case-insensitive equality after trimming @p a. */
static BOOL wieq_trim(const wchar_t *a, const wchar_t *b)
{
    size_t n, m;
    if (a == NULL || b == NULL)
    {
        return FALSE;
    }
    while (is_ws(*a))
    {
        a++;
    }
    n = wcslen(a);
    while (n > 0 && is_ws(a[n - 1]))
    {
        n--;
    }
    m = wcslen(b);
    return n == m && _wcsnicmp(a, b, n) == 0;
}

/* Parse an integer allowing surrounding spaces and thousands separators. */
static BOOL parse_i64w(const wchar_t *s, int64_t *out)
{
    int64_t v = 0;
    BOOL neg = FALSE;
    BOOL digits = FALSE;
    if (s == NULL)
    {
        return FALSE;
    }
    while (is_ws(*s))
    {
        s++;
    }
    if (*s == L'-')
    {
        neg = TRUE;
        s++;
    }
    for (; *s != L'\0'; s++)
    {
        if (*s >= L'0' && *s <= L'9')
        {
            if (v > (INT64_MAX - 9) / 10)
            {
                return FALSE;
            }
            v = v * 10 + (*s - L'0');
            digits = TRUE;
        }
        else if (*s == L',' && digits)
        {
            continue;
        }
        else
        {
            break;
        }
    }
    while (is_ws(*s))
    {
        s++;
    }
    if (!digits || *s != L'\0')
    {
        return FALSE;
    }
    *out = neg ? -v : v;
    return TRUE;
}

static BOOL parse_i64a(const char *s, size_t n, int64_t *out)
{
    wchar_t buf[48];
    size_t i;
    if (s == NULL || n == 0 || n >= ARRAYSIZE(buf))
    {
        return FALSE;
    }
    for (i = 0; i < n; i++)
    {
        buf[i] = (wchar_t)(unsigned char)s[i];
    }
    buf[n] = L'\0';
    return parse_i64w(buf, out);
}

static int32_t clamp32(int64_t v)
{
    return v > INT32_MAX ? INT32_MAX : (v < INT32_MIN ? INT32_MIN : (int32_t)v);
}

/* 1234567 -> "1,234,567". */
static void fmt_count(int64_t v, wchar_t *out, size_t cch)
{
    wchar_t digits[32];
    wchar_t tmp[48];
    size_t n, i, k = 0;
    BOOL neg = v < 0;
    uint64_t u = neg ? (uint64_t)(-(v + 1)) + 1u : (uint64_t)v;
    StringCchPrintfW(digits, ARRAYSIZE(digits), L"%llu", (unsigned long long)u);
    n = wcslen(digits);
    if (neg)
    {
        tmp[k++] = L'-';
    }
    for (i = 0; i < n; i++)
    {
        if (i > 0 && (n - i) % 3 == 0)
        {
            tmp[k++] = L',';
        }
        tmp[k++] = digits[i];
    }
    tmp[k] = L'\0';
    StringCchCopyW(out, cch, tmp);
}

static const wchar_t *base_name(const wchar_t *p)
{
    const wchar_t *b = p;
    for (; p != NULL && *p != L'\0'; p++)
    {
        if (*p == L'\\' || *p == L'/')
        {
            b = p + 1;
        }
    }
    return b;
}

static BOOL is_valid_utf8(const uint8_t *s, size_t n)
{
    size_t i = 0;
    while (i < n)
    {
        uint8_t c = s[i];
        size_t k;
        if (c < 0x80)
        {
            i++;
            continue;
        }
        if (c >= 0xC2 && c <= 0xDF)
        {
            k = 1;
        }
        else if (c >= 0xE0 && c <= 0xEF)
        {
            k = 2;
        }
        else if (c >= 0xF0 && c <= 0xF4)
        {
            k = 3;
        }
        else
        {
            return FALSE;
        }
        for (; k > 0; k--)
        {
            i++;
            if (i >= n || (s[i] & 0xC0) != 0x80)
            {
                return FALSE;
            }
        }
        i++;
    }
    return TRUE;
}

/* Decode a text file: UTF-8 / UTF-16 BOMs honored, BOM-less valid UTF-8 as UTF-8,
 * otherwise the ANSI code page. Returns a NUL-terminated wide buffer (free()). */
static wchar_t *decode_text(const uint8_t *d, size_t n, size_t *out_len)
{
    wchar_t *w = NULL;
    size_t wn = 0;
    *out_len = 0;
    if (n > 0x7FFFFFF0u)
    {
        return NULL;
    }
    if (n >= 2 && ((d[0] == 0xFF && d[1] == 0xFE) || (d[0] == 0xFE && d[1] == 0xFF)))
    {
        BOOL be = d[0] == 0xFE;
        size_t i;
        wn = (n - 2) / 2;
        w = (wchar_t *)malloc((wn + 1) * sizeof(wchar_t));
        if (w == NULL)
        {
            return NULL;
        }
        for (i = 0; i < wn; i++)
        {
            const uint8_t *p = d + 2 + i * 2;
            w[i] = be ? (wchar_t)((p[0] << 8) | p[1]) : (wchar_t)((p[1] << 8) | p[0]);
        }
    }
    else
    {
        UINT cp = CP_UTF8;
        if (n >= 3 && d[0] == 0xEF && d[1] == 0xBB && d[2] == 0xBF)
        {
            d += 3;
            n -= 3;
        }
        else if (!is_valid_utf8(d, n))
        {
            cp = CP_ACP;
        }
        wn = n > 0 ? (size_t)MultiByteToWideChar(cp, 0, (const char *)d, (int)n, NULL, 0) : 0;
        w = (wchar_t *)malloc((wn + 1) * sizeof(wchar_t));
        if (w == NULL)
        {
            return NULL;
        }
        if (wn > 0)
        {
            MultiByteToWideChar(cp, 0, (const char *)d, (int)n, w, (int)wn);
        }
    }
    w[wn] = L'\0';
    *out_len = wn;
    return w;
}

/* A quote mark: Clarity writes a nickname 'Lulu' and an ES&S CVR "Lulu" (curly ones too). */
static BOOL is_quote(wchar_t c)
{
    return c == L'\'' || c == L'"' || c == 0x2018 || c == 0x2019 || c == 0x201C || c == 0x201D ||
           c == L'`';
}

BOOL EeResults_NamesMatch(const wchar_t *a, const wchar_t *b)
{
    wchar_t prev = L'\0'; /* the last character compared */
    if (a == NULL || b == NULL)
    {
        return a == b;
    }
    while (is_ws(*a))
    {
        a++;
    }
    while (is_ws(*b))
    {
        b++;
    }
    for (;;)
    {
        BOOL sa = FALSE, sb = FALSE;
        while (is_ws(*a))
        {
            a++;
            sa = TRUE;
        }
        while (is_ws(*b))
        {
            b++;
            sb = TRUE;
        }
        if (*a == L'\0' || *b == L'\0')
        {
            return *a == *b;
        }
        if ((*a == L'/' && *b != L'/' && sb) || (*b == L'/' && *a != L'/' && sa))
        {
            /* a slash for a word break (a Hart CVR writes "Donald J. Trump JD Vance", the
             * results "Donald J. Trump/JD Vance") */
            if (*a == L'/')
            {
                a++;
            }
            else
            {
                b++;
            }
            prev = L'/';
            continue;
        }
        if (sa != sb && prev != L'/' && !(*a == L'/' && *b == L'/'))
        {
            /* a word break on one side only (spaces around a slash do not count: an HVS CVR
             * writes "Donald J. Trump/JD Vance", the results "Donald J. Trump / JD Vance") */
            return FALSE;
        }
        if (*a == L'?' || *b == L'?')
        {
            /* a '?' stands for one character (a surrogate pair is one character) */
            if (*a == L'?' && *b != L'?' && IS_HIGH_SURROGATE(*b) && IS_LOW_SURROGATE(b[1]))
            {
                b++;
            }
            else if (*b == L'?' && *a != L'?' && IS_HIGH_SURROGATE(*a) && IS_LOW_SURROGATE(a[1]))
            {
                a++;
            }
        }
        else if (towupper(*a) != towupper(*b) && !(is_quote(*a) && is_quote(*b)))
        {
            return FALSE;
        }
        prev = *a;
        a++;
        b++;
    }
}

/* -------------------------------------------------------------------------- */
/* Builder                                                                    */
/* -------------------------------------------------------------------------- */

#define RES_OVER      0xFFFFFFFEu
#define RES_UNDER     0xFFFFFFFDu
#define RES_PROTECTED INT32_MIN

typedef struct ResEntry
{
    uint32_t contest;
    uint32_t choice; /* local choice index, RES_OVER or RES_UNDER */
    uint32_t pre;    /* global precinct index */
    uint32_t vt;     /* vote type index (0 when there are none) */
    int32_t votes;   /* RES_PROTECTED: the source withheld this cell */
} ResEntry;

typedef struct ResBuilder
{
    EeResults *r;
    size_t cap_vt, cap_pre, cap_contests, cap_choices, cap_issues;
    uint32_t *pre_hash; /* slot -> index + 1 (0 = empty) */
    uint32_t pre_hash_cap;
    ResEntry *ent;
    size_t nent, cap_ent;
    ResEntry *tvt;             /* turnout ballots by vote type: pre, vt, votes */
    size_t ntvt, cap_tvt;
    int64_t *vt_ballots_total; /* nvt, from a turnout Totals row */
    size_t cap_vtb;
    BOOL oom;
    BOOL bad; /* the parser met something it cannot read */
    wchar_t bad_msg[256];
    BOOL quiet; /* combining files already checked: b_finish's checks add no notes */
    wchar_t *place; /* the voting place a report covers alone (EeRpdfDoc.place), or NULL */
} ResBuilder;

static void b_init(ResBuilder *b, EeResults *r)
{
    ZeroMemory(b, sizeof(*b));
    b->r = r;
    EeResults_Init(r);
}

static void b_free(ResBuilder *b)
{
    free(b->pre_hash);
    free(b->ent);
    free(b->tvt);
    free(b->vt_ballots_total);
    free(b->place);
    b->pre_hash = NULL;
    b->ent = NULL;
    b->tvt = NULL;
    b->vt_ballots_total = NULL;
    b->place = NULL;
}

static void b_fail(ResBuilder *b, const wchar_t *msg)
{
    if (!b->bad)
    {
        b->bad = TRUE;
        StringCchCopyW(b->bad_msg, ARRAYSIZE(b->bad_msg), msg);
    }
}

static void b_issue(ResBuilder *b, const wchar_t *text)
{
    EeResults *r = b->r;
    if (b->quiet)
    {
        return;
    }
    if (!res_grow((void **)&r->issues,
                  &b->cap_issues,
                  (size_t)r->nissues + 1,
                  sizeof(EeResultsIssue)))
    {
        b->oom = TRUE;
        return;
    }
    r->issues[r->nissues].source = 0;
    r->issues[r->nissues].text = wdup(text);
    if (r->issues[r->nissues].text == NULL)
    {
        b->oom = TRUE;
        return;
    }
    r->nissues++;
}

/* Index of vote type @p name, added when new. */
static uint32_t b_vt(ResBuilder *b, const wchar_t *raw)
{
    EeResults *r = b->r;
    wchar_t name[256];
    uint32_t i;
    wnorm_buf(raw, name, ARRAYSIZE(name));
    for (i = 0; i < r->nvt; i++)
    {
        if (wieq(r->vote_types[i], name))
        {
            return i;
        }
    }
    if (!res_grow((void **)&r->vote_types, &b->cap_vt, (size_t)r->nvt + 1, sizeof(wchar_t *)) ||
        (r->vote_types[r->nvt] = wdup(name)) == NULL)
    {
        b->oom = TRUE;
        return 0;
    }
    return r->nvt++;
}

static uint32_t hash_w(const wchar_t *s)
{
    uint32_t h = 2166136261u;
    for (; *s != L'\0'; s++)
    {
        h = (h ^ (uint32_t)*s) * 16777619u;
    }
    return h;
}

static BOOL b_rehash(ResBuilder *b, uint32_t cap)
{
    EeResults *r = b->r;
    uint32_t *nh = (uint32_t *)calloc(cap, sizeof(uint32_t));
    uint32_t i;
    if (nh == NULL)
    {
        return FALSE;
    }
    for (i = 0; i < r->nprecincts; i++)
    {
        uint32_t s = hash_w(r->precincts[i].name) & (cap - 1);
        while (nh[s] != 0)
        {
            s = (s + 1) & (cap - 1);
        }
        nh[s] = i + 1;
    }
    free(b->pre_hash);
    b->pre_hash = nh;
    b->pre_hash_cap = cap;
    return TRUE;
}

/* Index of precinct @p name (trimmed by the caller), added when new. */
static uint32_t b_pre(ResBuilder *b, const wchar_t *raw)
{
    EeResults *r = b->r;
    wchar_t name[512];
    uint32_t s;
    wnorm_buf(raw, name, ARRAYSIZE(name));
    if (b->pre_hash_cap == 0 || (r->nprecincts + 1) * 2 > b->pre_hash_cap)
    {
        if (!b_rehash(b, b->pre_hash_cap ? b->pre_hash_cap * 2 : 1024))
        {
            b->oom = TRUE;
            return 0;
        }
    }
    s = hash_w(name) & (b->pre_hash_cap - 1);
    while (b->pre_hash[s] != 0)
    {
        if (wcscmp(r->precincts[b->pre_hash[s] - 1].name, name) == 0)
        {
            return b->pre_hash[s] - 1;
        }
        s = (s + 1) & (b->pre_hash_cap - 1);
    }
    if (!res_grow((void **)&r->precincts,
                  &b->cap_pre,
                  (size_t)r->nprecincts + 1,
                  sizeof(EeResultsPrecinct)) ||
        (r->precincts[r->nprecincts].name = wdup(name)) == NULL)
    {
        b->oom = TRUE;
        return 0;
    }
    r->precincts[r->nprecincts].registered = EE_RES_UNKNOWN;
    r->precincts[r->nprecincts].ballots = EE_RES_UNKNOWN;
    b->pre_hash[s] = r->nprecincts + 1;
    return r->nprecincts++;
}

/* Strip a trailing "(Vote For N)" (summary) or "( N)" (detail) from @p title in place.
 * With @p any_label, any words may stand before N: the detail files always end a title
 * with the Vote For suffix, and some counties' setups label it oddly ("(Voter Turnout 1)"
 * in Rockwall). */
static void split_title(wchar_t *title, uint32_t *vote_for, BOOL any_label)
{
    size_t n;
    wchar_t *open;
    wchar_t *p;
    uint32_t v = 0;
    BOOL digits = FALSE;
    BOOL neg = FALSE;
    wtrim(title);
    n = wcslen(title);
    if (n < 3 || title[n - 1] != L')')
    {
        return;
    }
    open = wcsrchr(title, L'(');
    if (open == NULL)
    {
        return;
    }
    p = open + 1;
    while (*p == L' ')
    {
        p++;
    }
    if (_wcsnicmp(p, L"Vote For", 8) == 0)
    {
        p += 8;
    }
    else if (any_label)
    {
        while ((*p >= L'A' && *p <= L'Z') || (*p >= L'a' && *p <= L'z') || *p == L' ')
        {
            p++;
        }
    }
    while (*p == L' ')
    {
        p++;
    }
    if (*p == L'-')
    {
        neg = TRUE; /* "(Vote For -1)": not set up in the county's system */
        p++;
    }
    for (; *p >= L'0' && *p <= L'9'; p++)
    {
        v = v * 10 + (uint32_t)(*p - L'0');
        digits = TRUE;
        if (v > 100000)
        {
            return;
        }
    }
    if (!digits || *p != L')' || p[1] != L'\0')
    {
        return;
    }
    *open = L'\0';
    wtrim(title);
    *vote_for = neg ? 0 : v;
}

/* Start a contest; @p title is copied. Returns its index. */
static uint32_t b_contest(ResBuilder *b, const wchar_t *title, uint32_t vote_for, int8_t isq)
{
    EeResults *r = b->r;
    EeResultsContest *c;
    if (!res_grow((void **)&r->contests,
                  &b->cap_contests,
                  (size_t)r->ncontests + 1,
                  sizeof(EeResultsContest)))
    {
        b->oom = TRUE;
        return r->ncontests ? r->ncontests - 1 : 0;
    }
    c = &r->contests[r->ncontests];
    ZeroMemory(c, sizeof(*c));
    c->title = wdup_norm(title);
    if (c->title == NULL)
    {
        b->oom = TRUE;
    }
    c->vote_for = vote_for;
    c->is_question = isq;
    c->first_choice = r->nchoices;
    c->registered = EE_RES_UNKNOWN;
    c->ballots = EE_RES_UNKNOWN;
    c->precincts_total = EE_RES_UNKNOWN;
    c->precincts_reporting = EE_RES_UNKNOWN;
    return r->ncontests++;
}

/* Add a choice to the last contest; returns its local index. */
static uint32_t b_choice(ResBuilder *b, const wchar_t *name, const wchar_t *party, int64_t total)
{
    EeResults *r = b->r;
    EeResultsContest *c;
    EeResultsChoice *ch;
    if (r->ncontests == 0)
    {
        return 0;
    }
    c = &r->contests[r->ncontests - 1];
    if (!res_grow((void **)&r->choices,
                  &b->cap_choices,
                  (size_t)r->nchoices + 1,
                  sizeof(EeResultsChoice)))
    {
        b->oom = TRUE;
        return 0;
    }
    ch = &r->choices[r->nchoices];
    ch->name = wdup_norm(name != NULL ? name : L"");
    ch->party = (party != NULL && party[0] != L'\0') ? wdup_norm(party) : NULL;
    ch->total = total;
    if (ch->name == NULL)
    {
        b->oom = TRUE;
    }
    r->nchoices++;
    return c->nchoices++;
}

static void b_count(ResBuilder *b,
                    uint32_t contest,
                    uint32_t choice,
                    uint32_t pre,
                    uint32_t vt,
                    int64_t votes)
{
    ResEntry *e;
    if (!res_grow((void **)&b->ent, &b->cap_ent, b->nent + 1, sizeof(ResEntry)))
    {
        b->oom = TRUE;
        return;
    }
    e = &b->ent[b->nent++];
    e->contest = contest;
    e->choice = choice;
    e->pre = pre;
    e->vt = vt;
    e->votes = votes == RES_PROTECTED ? RES_PROTECTED : clamp32(votes);
}

static void b_turnout_vt(ResBuilder *b, uint32_t pre, uint32_t vt, int64_t ballots)
{
    ResEntry *e;
    if (!res_grow((void **)&b->tvt, &b->cap_tvt, b->ntvt + 1, sizeof(ResEntry)))
    {
        b->oom = TRUE;
        return;
    }
    e = &b->tvt[b->ntvt++];
    e->contest = 0;
    e->choice = 0;
    e->pre = pre;
    e->vt = vt;
    e->votes = clamp32(ballots);
}

static void b_vt_ballots_total(ResBuilder *b, uint32_t vt, int64_t ballots)
{
    size_t old = b->cap_vtb;
    if (!res_grow((void **)&b->vt_ballots_total, &b->cap_vtb, (size_t)vt + 1, sizeof(int64_t)))
    {
        b->oom = TRUE;
        return;
    }
    if (b->cap_vtb > old)
    {
        size_t i;
        for (i = old; i < b->cap_vtb; i++)
        {
            b->vt_ballots_total[i] = EE_RES_UNKNOWN;
        }
    }
    b->vt_ballots_total[vt] = ballots;
}

/* Primary party prefixes Clarity puts on contest titles (DEM United States Senator). */
static BOOL known_party_prefix(const wchar_t *tok, size_t n)
{
    static const wchar_t *const k[] = {L"DEM", L"REP", L"LIB", L"GRN", L"GRE"};
    size_t i;
    for (i = 0; i < ARRAYSIZE(k); i++)
    {
        if (wcslen(k[i]) == n && wcsncmp(tok, k[i], n) == 0)
        {
            return TRUE;
        }
    }
    return FALSE;
}

/* A contest's party: its title's first word when that is a party prefix every choice
 * carries, or a known primary prefix. */
static void derive_contest_party(EeResults *r, EeResultsContest *c)
{
    const wchar_t *t = c->title;
    size_t n = 0;
    uint32_t k;
    BOOL all = c->nchoices > 0;
    if (t == NULL)
    {
        return;
    }
    while (t[n] >= L'A' && t[n] <= L'Z')
    {
        n++;
    }
    if (n < 2 || n > 4 || t[n] != L' ')
    {
        return;
    }
    for (k = 0; k < c->nchoices; k++)
    {
        const wchar_t *p = r->choices[c->first_choice + k].party;
        if (p == NULL || wcslen(p) != n || wcsncmp(p, t, n) != 0)
        {
            all = FALSE;
            break;
        }
    }
    if (all || known_party_prefix(t, n))
    {
        c->party = wdupn(t, n);
    }
}

static int __cdecl ent_cmp(const void *pa, const void *pb)
{
    const ResEntry *a = (const ResEntry *)pa;
    const ResEntry *b = (const ResEntry *)pb;
    if (a->contest != b->contest)
    {
        return a->contest < b->contest ? -1 : 1;
    }
    /* (then the precincts in the order the files list them, which is each contest's precinct
     * order: qsort keeps no order among equals, and MSVC's, macOS's and glibc's differ) */
    if (a->pre != b->pre)
    {
        return a->pre < b->pre ? -1 : 1;
    }
    return 0;
}

/* Turn the collected entries into the dense per-contest arrays and run the internal
 * consistency checks (choice totals vs precinct sums). */
static BOOL b_finish(ResBuilder *b)
{
    EeResults *r = b->r;
    uint32_t nvt = EE_RESULTS_NVT(r);
    uint32_t *local = NULL;
    uint32_t *order = NULL;
    size_t i = 0;
    uint32_t c;

    if (b->oom)
    {
        return FALSE;
    }
    /* Entries arrive contest by contest, but keep this robust to any order. */
    {
        BOOL sorted = TRUE;
        for (i = 1; i < b->nent; i++)
        {
            if (b->ent[i].contest < b->ent[i - 1].contest)
            {
                sorted = FALSE;
                break;
            }
        }
        if (!sorted)
        {
            qsort(b->ent, b->nent, sizeof(ResEntry), ent_cmp); /* contest, then precinct order */
        }
    }
    local = (uint32_t *)malloc(((size_t)r->nprecincts + 1) * sizeof(uint32_t));
    order = (uint32_t *)malloc(((size_t)r->nprecincts + 1) * sizeof(uint32_t));
    if (local == NULL || order == NULL)
    {
        free(local);
        free(order);
        return FALSE;
    }
    for (i = 0; i < r->nprecincts; i++)
    {
        local[i] = UINT32_MAX;
    }

    i = 0;
    for (c = 0; c < r->ncontests; c++)
    {
        EeResultsContest *ct = &r->contests[c];
        size_t s = i, e;
        size_t cells;
        uint32_t npre = 0;
        uint32_t k;
        BOOL any_ou = FALSE;
        while (i < b->nent && b->ent[i].contest < c)
        {
            i++; /* stray entry for a missing contest */
        }
        s = i;
        while (i < b->nent && b->ent[i].contest == c)
        {
            i++;
        }
        e = i;
        for (k = (uint32_t)s; k < e; k++)
        {
            uint32_t p = b->ent[k].pre;
            if (local[p] == UINT32_MAX)
            {
                local[p] = npre;
                order[npre++] = p;
            }
            if ((b->ent[k].choice == RES_OVER || b->ent[k].choice == RES_UNDER) &&
                b->ent[k].votes != RES_PROTECTED)
            {
                any_ou = TRUE;
            }
        }
        cells = (size_t)ct->nchoices * npre * nvt;
        if (npre > 0)
        {
            ct->npre = npre;
            ct->pre = (uint32_t *)malloc((size_t)npre * sizeof(uint32_t));
            ct->counts = (int32_t *)calloc(cells ? cells : 1, sizeof(int32_t));
            if (ct->pre == NULL || ct->counts == NULL)
            {
                b->oom = TRUE;
                break;
            }
            memcpy(ct->pre, order, (size_t)npre * sizeof(uint32_t));
            if (any_ou)
            {
                ct->over = (int32_t *)calloc(npre, sizeof(int32_t));
                ct->under = (int32_t *)calloc(npre, sizeof(int32_t));
                if (ct->over == NULL || ct->under == NULL)
                {
                    b->oom = TRUE;
                    break;
                }
                ct->has_over_under = TRUE;
            }
            for (k = (uint32_t)s; k < e; k++)
            {
                const ResEntry *en = &b->ent[k];
                uint32_t lp = local[en->pre];
                if (en->votes == RES_PROTECTED)
                {
                    if (en->choice < ct->nchoices && en->vt < nvt)
                    {
                        if (ct->protected_cells == NULL)
                        {
                            ct->protected_cells = (uint8_t *)calloc(cells ? cells : 1, 1);
                            if (ct->protected_cells == NULL)
                            {
                                b->oom = TRUE;
                                break;
                            }
                        }
                        ct->protected_cells[((size_t)en->choice * npre + lp) * nvt + en->vt] = 1;
                        ct->nprotected++;
                    }
                    continue;
                }
                if (en->choice == RES_OVER)
                {
                    ct->over[lp] += en->votes;
                }
                else if (en->choice == RES_UNDER)
                {
                    ct->under[lp] += en->votes;
                }
                else if (en->choice < ct->nchoices && en->vt < nvt)
                {
                    ct->counts[((size_t)en->choice * npre + lp) * nvt + en->vt] += en->votes;
                }
            }
            for (k = 0; k < npre; k++)
            {
                local[order[k]] = UINT32_MAX;
            }
            /* Choice totals: reported vs the precinct sum. */
            for (k = 0; k < ct->nchoices; k++)
            {
                EeResultsChoice *ch = &r->choices[ct->first_choice + k];
                const int32_t *row = ct->counts + (size_t)k * npre * nvt;
                int64_t sum = 0;
                size_t q;
                for (q = 0; q < (size_t)npre * nvt; q++)
                {
                    sum += row[q];
                }
                if (ch->total == EE_RES_UNKNOWN)
                {
                    /* not reported: the precinct sum, unless cells were withheld (then the
                     * total stays unknown until another file supplies it) */
                    if (ct->nprotected == 0)
                    {
                        ch->total = sum;
                    }
                }
                else if (ch->total != sum && ct->nprotected == 0)
                {
                    wchar_t msg[600], a[32], bb[32];
                    fmt_count(ch->total, a, ARRAYSIZE(a));
                    fmt_count(sum, bb, ARRAYSIZE(bb));
                    StringCchPrintfW(msg,
                                     ARRAYSIZE(msg),
                                     L"%s \x2014 %s: the reported total %s differs from the sum "
                                     L"of its precincts, %s.",
                                     ct->title,
                                     ch->name,
                                     a,
                                     bb);
                    b_issue(b, msg);
                }
            }
            if (any_ou)
            {
                int64_t so = 0, su = 0;
                for (k = 0; k < npre; k++)
                {
                    so += ct->over[k];
                    su += ct->under[k];
                }
                if (ct->over_total == 0 && ct->under_total == 0)
                {
                    ct->over_total = so;
                    ct->under_total = su;
                }
            }
        }
        else
        {
            for (k = 0; k < ct->nchoices; k++)
            {
                if (r->choices[ct->first_choice + k].total == EE_RES_UNKNOWN)
                {
                    r->choices[ct->first_choice + k].total = 0;
                }
            }
        }
        derive_contest_party(r, ct);
    }

    {
        uint64_t prot = 0;
        for (c = 0; c < r->ncontests; c++)
        {
            prot += r->contests[c].nprotected;
        }
        if (prot > 0)
        {
            wchar_t msg[300], a[32];
            fmt_count((int64_t)prot, a, ARRAYSIZE(a));
            StringCchPrintfW(msg,
                             ARRAYSIZE(msg),
                             L"%s precinct counts are withheld (\"protected\") in the file; they "
                             L"count as 0, so precinct sums can be below the reported totals.",
                             a);
            b_issue(b, msg);
        }
    }

    /* Turnout ballots by vote type. */
    if (!b->oom && b->ntvt > 0 && r->nvt > 0 && r->nprecincts > 0)
    {
        r->prec_ballots_vt = (int32_t *)calloc((size_t)r->nprecincts * r->nvt, sizeof(int32_t));
        r->ballots_vt = (int64_t *)calloc(r->nvt, sizeof(int64_t));
        if (r->prec_ballots_vt == NULL || r->ballots_vt == NULL)
        {
            b->oom = TRUE;
        }
        else
        {
            for (i = 0; i < b->ntvt; i++)
            {
                const ResEntry *en = &b->tvt[i];
                if (en->pre < r->nprecincts && en->vt < r->nvt)
                {
                    r->prec_ballots_vt[(size_t)en->pre * r->nvt + en->vt] += en->votes;
                    r->ballots_vt[en->vt] += en->votes;
                }
            }
            for (c = 0; c < r->nvt && b->vt_ballots_total != NULL; c++)
            {
                if (c < b->cap_vtb && b->vt_ballots_total[c] != EE_RES_UNKNOWN &&
                    b->vt_ballots_total[c] != r->ballots_vt[c])
                {
                    wchar_t msg[300], a[32], bb[32];
                    fmt_count(b->vt_ballots_total[c], a, ARRAYSIZE(a));
                    fmt_count(r->ballots_vt[c], bb, ARRAYSIZE(bb));
                    StringCchPrintfW(msg,
                                     ARRAYSIZE(msg),
                                     L"Ballots cast (%s): the file's Total row says %s, but its "
                                     L"precincts add up to %s.",
                                     r->vote_types[c],
                                     a,
                                     bb);
                    b_issue(b, msg);
                }
            }
        }
    }
    /* A county total of 0, or precincts that all say 0, means registered voters are not
     * reported (Galveston withholds them; its TXT/XLS Total rows then say 0). */
    if (r->registered_total == 0)
    {
        r->registered_total = EE_RES_UNKNOWN; /* a county never has 0: not reported */
    }
    if (r->nprecincts > 0 && r->registered_total != 0)
    {
        BOOL all_zero = TRUE;
        for (c = 0; c < r->nprecincts && all_zero; c++)
        {
            all_zero = r->precincts[c].registered == 0;
        }
        for (c = 0; c < r->nprecincts && all_zero; c++)
        {
            r->precincts[c].registered = EE_RES_UNKNOWN;
        }
    }
    /* Overall turnout from the precincts when no total was reported. */
    if (r->nprecincts > 0)
    {
        int64_t reg = 0, bal = 0;
        BOOL have_reg = TRUE, have_bal = TRUE;
        for (c = 0; c < r->nprecincts; c++)
        {
            if (r->precincts[c].registered == EE_RES_UNKNOWN)
            {
                have_reg = FALSE;
            }
            else
            {
                reg += r->precincts[c].registered;
            }
            if (r->precincts[c].ballots == EE_RES_UNKNOWN)
            {
                have_bal = FALSE;
            }
            else
            {
                bal += r->precincts[c].ballots;
            }
        }
        if (r->registered_total == EE_RES_UNKNOWN && have_reg)
        {
            r->registered_total = reg;
        }
        else if (have_reg && r->registered_total != reg)
        {
            /* Clarity's XML total can differ from its own precinct sum (about half of it in a
             * primary); note it, since the TXT/XLS totals are that sum. */
            wchar_t msg[300], a[32], bb[32];
            fmt_count(r->registered_total, a, ARRAYSIZE(a));
            fmt_count(reg, bb, ARRAYSIZE(bb));
            StringCchPrintfW(msg,
                             ARRAYSIZE(msg),
                             L"Registered voters: the reported total %s is not the sum of the "
                             L"precincts' registered voters, %s.",
                             a,
                             bb);
            b_issue(b, msg);
        }
        if (r->ballots_total == EE_RES_UNKNOWN && have_bal)
        {
            r->ballots_total = bal;
        }
        else if (have_bal && r->ballots_total != bal)
        {
            /* as for registered voters (Nueces G22, Hidalgo PR20 XML) */
            wchar_t msg[300], a[32], bb[32];
            fmt_count(r->ballots_total, a, ARRAYSIZE(a));
            fmt_count(bal, bb, ARRAYSIZE(bb));
            StringCchPrintfW(msg,
                             ARRAYSIZE(msg),
                             L"Ballots cast: the reported total %s is not the sum of the "
                             L"precincts' ballots cast, %s.",
                             a,
                             bb);
            b_issue(b, msg);
        }
    }
    free(local);
    free(order);
    return !b->oom;
}

/* -------------------------------------------------------------------------- */
/* Clarity summary.csv                                                        */
/* -------------------------------------------------------------------------- */

typedef struct SumCtx
{
    ResBuilder *b;
    BOOL header_done;
    int col_contest, col_choice, col_party, col_total, col_pct, col_reg, col_bal;
    int col_ptot, col_prpt, col_over, col_under;
    int col_cum;   /* "Cumulative votes" (cumulative voting contests), or -1 */
    BOOL in_cum;   /* the last choice was a cumulative-voting candidate */
    char *cur_raw; /* current contest's raw name (UTF-8) */
    double pct_sum;
    int64_t cur_reg, cur_bal;
    BOOL any_ou; /* any non-zero over/under value in the file */
} SumCtx;

static double parse_pct(const char *s)
{
    return (s != NULL && s[0] != '\0') ? atof(s) : 0.0;
}

static const char *cell_at(const char *const *cells, uint32_t n, int col)
{
    return (col >= 0 && (uint32_t)col < n) ? cells[col] : NULL;
}

static int64_t cell_i64(const char *const *cells, uint32_t n, int col)
{
    const char *s = cell_at(cells, n, col);
    int64_t v;
    if (s == NULL || !parse_i64a(s, strlen(s), &v))
    {
        return EE_RES_UNKNOWN;
    }
    return v;
}

static BOOL sum_header(SumCtx *sc, const char *const *cells, uint32_t n)
{
    uint32_t i;
    sc->col_contest = sc->col_choice = sc->col_party = sc->col_total = sc->col_pct = -1;
    sc->col_reg = sc->col_bal = sc->col_ptot = sc->col_prpt = sc->col_over = sc->col_under = -1;
    sc->col_cum = -1;
    for (i = 0; i < n; i++)
    {
        const char *c = cells[i];
        size_t len = strlen(c);
        if (_stricmp(c, "contest name") == 0)
            sc->col_contest = (int)i;
        else if (_stricmp(c, "choice name") == 0)
            sc->col_choice = (int)i;
        else if (_stricmp(c, "party name") == 0)
            sc->col_party = (int)i;
        else if (_stricmp(c, "total votes") == 0)
            sc->col_total = (int)i;
        else if (_stricmp(c, "percent of votes") == 0)
            sc->col_pct = (int)i;
        else if (_stricmp(c, "cumulative votes") == 0)
            sc->col_cum = (int)i;
        else if (_stricmp(c, "registered voters") == 0)
            sc->col_reg = (int)i;
        else if (_stricmp(c, "ballots cast") == 0)
            sc->col_bal = (int)i;
        else if (_stricmp(c, "over votes") == 0)
            sc->col_over = (int)i;
        else if (_stricmp(c, "under votes") == 0)
            sc->col_under = (int)i;
        else if (len > 10 && _strnicmp(c, "num ", 4) == 0 && _stricmp(c + len - 6, " total") == 0)
            sc->col_ptot = (int)i;
        else if (len > 9 && _strnicmp(c, "num ", 4) == 0 && _stricmp(c + len - 5, " rptg") == 0)
            sc->col_prpt = (int)i;
    }
    return sc->col_contest >= 0 && sc->col_choice >= 0 && sc->col_total >= 0;
}

static BOOL sum_sink(void *ctx, const char *const *cells, uint32_t n)
{
    SumCtx *sc = (SumCtx *)ctx;
    ResBuilder *b = sc->b;
    EeResults *r = b->r;
    const char *raw, *choice;
    wchar_t *wchoice, *wparty;
    int64_t total, reg, bal;
    double pct;
    BOOL fresh;

    if (!sc->header_done)
    {
        if (n == 0)
        {
            return TRUE;
        }
        if (!sum_header(sc, cells, n))
        {
            b_fail(b,
                   L"The summary file's header has no contest name, choice name or total "
                   L"votes column.");
            return FALSE;
        }
        sc->header_done = TRUE;
        return TRUE;
    }
    raw = cell_at(cells, n, sc->col_contest);
    choice = cell_at(cells, n, sc->col_choice);
    if (raw == NULL || raw[0] == '\0' || choice == NULL)
    {
        return TRUE; /* blank line */
    }
    total = cell_i64(cells, n, sc->col_total);
    if (total == EE_RES_UNKNOWN)
    {
        total = 0;
    }
    pct = parse_pct(cell_at(cells, n, sc->col_pct));
    reg = cell_i64(cells, n, sc->col_reg);
    bal = cell_i64(cells, n, sc->col_bal);
    if (sc->col_cum >= 0)
    {
        /* Cumulative voting: a candidate row carries its total in "Cumulative votes"; the
         * rows after it named " 1", " 2", " 3" split it by ballot oval. */
        int64_t cum = cell_i64(cells, n, sc->col_cum);
        const char *q = choice;
        while (*q == ' ')
        {
            q++;
        }
        if (cum != EE_RES_UNKNOWN)
        {
            total = cum;
            sc->in_cum = TRUE;
        }
        else if (sc->in_cum && *q >= '0' && *q <= '9' && strspn(q, "0123456789 ") == strlen(q))
        {
            if (r->ncontests > 0 && r->contests[r->ncontests - 1].registered == EE_RES_UNKNOWN)
            {
                r->contests[r->ncontests - 1].registered = reg;
                r->contests[r->ncontests - 1].ballots = bal;
            }
            return TRUE;
        }
        else
        {
            sc->in_cum = FALSE;
        }
    }
    wchoice = u8dup(choice, -1);
    if (wchoice == NULL)
    {
        b->oom = TRUE;
        return FALSE;
    }
    wtrim(wchoice);

    /* A new contest starts when the name changes, or (for back-to-back contests with the
     * same name) when a choice repeats, the contest figures change or the percentages
     * pass 100. A repeated choice whose percentage still fits under 100 stays: Dallas's L26
     * lists each CFBISD at-large candidate twice in one contest (the shares add to 100). */
    fresh = sc->cur_raw == NULL || strcmp(sc->cur_raw, raw) != 0;
    if (!fresh && r->ncontests > 0)
    {
        const EeResultsContest *c = &r->contests[r->ncontests - 1];
        double cap = 100.0 + 0.01 + 0.006 * (double)c->nchoices;
        BOOL fits = sc->col_pct >= 0 && pct > 0.0 && sc->pct_sum > 0.0 && sc->pct_sum + pct <= cap;
        uint32_t k;
        for (k = 0; k < c->nchoices && !fresh && !fits; k++)
        {
            if (wcscmp(r->choices[c->first_choice + k].name, wchoice) == 0)
            {
                fresh = TRUE;
            }
        }
        if (reg != sc->cur_reg || bal != sc->cur_bal)
        {
            fresh = TRUE;
        }
        if (sc->col_pct >= 0 && pct > 0.0 && sc->pct_sum + pct > cap)
        {
            fresh = TRUE;
        }
    }
    if (fresh)
    {
        wchar_t *title = u8dup(raw, -1);
        uint32_t vote_for = 0;
        uint32_t ci;
        EeResultsContest *c;
        int64_t v;
        if (title == NULL)
        {
            free(wchoice);
            b->oom = TRUE;
            return FALSE;
        }
        split_title(title, &vote_for, TRUE);
        ci = b_contest(b, title, vote_for, -1);
        free(title);
        if (b->oom)
        {
            free(wchoice);
            return FALSE;
        }
        c = &r->contests[ci];
        c->registered = reg;
        c->ballots = bal;
        v = cell_i64(cells, n, sc->col_ptot);
        c->precincts_total = v == EE_RES_UNKNOWN ? EE_RES_UNKNOWN : clamp32(v);
        v = cell_i64(cells, n, sc->col_prpt);
        c->precincts_reporting = v == EE_RES_UNKNOWN ? EE_RES_UNKNOWN : clamp32(v);
        v = cell_i64(cells, n, sc->col_over);
        c->over_total = v == EE_RES_UNKNOWN ? 0 : v;
        v = cell_i64(cells, n, sc->col_under);
        c->under_total = v == EE_RES_UNKNOWN ? 0 : v;
        if (c->over_total != 0 || c->under_total != 0)
        {
            sc->any_ou = TRUE;
        }
        free(sc->cur_raw);
        sc->cur_raw = _strdup(raw);
        sc->pct_sum = 0.0;
        sc->cur_reg = reg;
        sc->cur_bal = bal;
    }
    sc->pct_sum += pct;
    wparty = sc->col_party >= 0 ? u8dup(cell_at(cells, n, sc->col_party), -1) : NULL;
    if (wparty != NULL)
    {
        wtrim(wparty);
    }
    b_choice(b, wchoice, wparty, total);
    free(wchoice);
    free(wparty);
    return !b->oom;
}

static void parse_clarity_summary(ResBuilder *b, const uint8_t *d, size_t n, const wchar_t *name)
{
    SumCtx sc;
    wchar_t err[256] = L"";
    EeLoadStatus st;
    uint32_t c;
    ZeroMemory(&sc, sizeof(sc));
    sc.b = b;
    st = EeCsv_ReadSheetMem(d, n, name, sum_sink, &sc, NULL, NULL, NULL, err, ARRAYSIZE(err));
    free(sc.cur_raw);
    if (st != EeLoadStatus_Ok && !b->bad && !b->oom)
    {
        b_fail(b, err[0] ? err : L"The summary file could not be read.");
    }
    /* Over/under columns: Travis fills them with 0 (not reported); a file with any
     * non-zero value reports them for every contest. */
    for (c = 0; c < b->r->ncontests; c++)
    {
        EeResultsContest *ct = &b->r->contests[c];
        ct->has_over_under = sc.any_ou && sc.col_over >= 0 && sc.col_under >= 0;
        if (!ct->has_over_under)
        {
            ct->over_total = 0;
            ct->under_total = 0;
        }
    }
}

/* -------------------------------------------------------------------------- */
/* Clarity detail.xml                                                         */
/* -------------------------------------------------------------------------- */

/* Append the UTF-8 encoding of @p cp to buf[*k] (bounded by cap). */
static void put_utf8(char *buf, size_t cap, size_t *k, uint32_t cp)
{
    char tmp[4];
    size_t n, i;
    if (cp < 0x80)
    {
        tmp[0] = (char)cp;
        n = 1;
    }
    else if (cp < 0x800)
    {
        tmp[0] = (char)(0xC0 | (cp >> 6));
        tmp[1] = (char)(0x80 | (cp & 0x3F));
        n = 2;
    }
    else if (cp < 0x10000)
    {
        tmp[0] = (char)(0xE0 | (cp >> 12));
        tmp[1] = (char)(0x80 | ((cp >> 6) & 0x3F));
        tmp[2] = (char)(0x80 | (cp & 0x3F));
        n = 3;
    }
    else
    {
        tmp[0] = (char)(0xF0 | (cp >> 18));
        tmp[1] = (char)(0x80 | ((cp >> 12) & 0x3F));
        tmp[2] = (char)(0x80 | ((cp >> 6) & 0x3F));
        tmp[3] = (char)(0x80 | (cp & 0x3F));
        n = 4;
    }
    for (i = 0; i < n && *k + 1 < cap; i++)
    {
        buf[(*k)++] = tmp[i];
    }
}

/* Decode XML text s[0..n) (entities) into buf as UTF-8. */
static void xml_decode(const char *s, size_t n, char *buf, size_t cap)
{
    size_t i = 0, k = 0;
    while (i < n && k + 1 < cap)
    {
        if (s[i] == '&')
        {
            const char *semi = memchr(s + i, ';', n - i < 12 ? n - i : 12);
            if (semi != NULL)
            {
                size_t len = (size_t)(semi - (s + i)) - 1;
                const char *e = s + i + 1;
                uint32_t cp = 0;
                BOOL ok = TRUE;
                if (len == 3 && strncmp(e, "amp", 3) == 0)
                    cp = '&';
                else if (len == 2 && strncmp(e, "lt", 2) == 0)
                    cp = '<';
                else if (len == 2 && strncmp(e, "gt", 2) == 0)
                    cp = '>';
                else if (len == 4 && strncmp(e, "quot", 4) == 0)
                    cp = '"';
                else if (len == 4 && strncmp(e, "apos", 4) == 0)
                    cp = '\'';
                else if (len >= 2 && len < 11 && e[0] == '#')
                {
                    char num[12];
                    memcpy(num, e + 1, len - 1);
                    num[len - 1] = '\0';
                    cp = (num[0] == 'x' || num[0] == 'X') ? (uint32_t)strtoul(num + 1, NULL, 16)
                                                          : (uint32_t)strtoul(num, NULL, 10);
                    ok = cp > 0 && cp <= 0x10FFFF;
                }
                else
                {
                    ok = FALSE;
                }
                if (ok)
                {
                    put_utf8(buf, cap, &k, cp);
                    i = (size_t)(semi - s) + 1;
                    continue;
                }
            }
        }
        buf[k++] = s[i++];
    }
    buf[k] = '\0';
}

/* Find attribute @p name in the start tag s..e and decode its value into buf. */
static BOOL xattr(const char *s, const char *e, const char *name, char *buf, size_t cap)
{
    size_t nl = strlen(name);
    const char *q;
    buf[0] = '\0';
    for (q = s + 1; q + nl + 2 < e; q++)
    {
        if ((q[-1] == ' ' || q[-1] == '\t' || q[-1] == '\r' || q[-1] == '\n') &&
            strncmp(q, name, nl) == 0)
        {
            const char *v = q + nl;
            while (v < e && (*v == ' ' || *v == '\t'))
            {
                v++;
            }
            if (v < e && *v == '=')
            {
                char quote;
                const char *ve;
                v++;
                while (v < e && (*v == ' ' || *v == '\t'))
                {
                    v++;
                }
                if (v >= e || (*v != '"' && *v != '\''))
                {
                    return FALSE;
                }
                quote = *v++;
                ve = memchr(v, quote, (size_t)(e - v));
                if (ve == NULL)
                {
                    return FALSE;
                }
                xml_decode(v, (size_t)(ve - v), buf, cap);
                return TRUE;
            }
        }
    }
    return FALSE;
}

static int64_t xattr_i64(const char *s, const char *e, const char *name)
{
    char buf[48];
    int64_t v;
    if (!xattr(s, e, name, buf, sizeof(buf)) || !parse_i64a(buf, strlen(buf), &v))
    {
        return EE_RES_UNKNOWN;
    }
    return v;
}

static wchar_t *xattr_w(const char *s, const char *e, const char *name)
{
    char buf[2048];
    wchar_t *w;
    if (!xattr(s, e, name, buf, sizeof(buf)))
    {
        return NULL;
    }
    w = u8dup(buf, -1);
    if (w != NULL)
    {
        wtrim(w);
    }
    return w;
}

static BOOL tag_is(const char *name, size_t nlen, const char *want)
{
    return strlen(want) == nlen && memcmp(name, want, nlen) == 0;
}

/* The '>' ending a tag that starts before s, skipping quoted attribute values. */
static const char *tag_end(const char *s, const char *end)
{
    char quote = 0;
    for (; s < end; s++)
    {
        if (quote != 0)
        {
            if (*s == quote)
            {
                quote = 0;
            }
        }
        else if (*s == '"' || *s == '\'')
        {
            quote = *s;
        }
        else if (*s == '>')
        {
            return s;
        }
    }
    return NULL;
}

static void parse_clarity_xml(ResBuilder *b, const char *x, size_t n)
{
    EeResults *r = b->r;
    const char *end = x + n;
    const char *p = x;
    BOOL in_turnout = FALSE;
    int64_t contest = -1;
    int64_t choice = -1;
    int mode = 0; /* 0 none, 1 choice vote type, 2 over, 3 under, 4 skip */
    uint32_t cur_vt = 0;

    if (n >= 3 && (uint8_t)x[0] == 0xEF && (uint8_t)x[1] == 0xBB && (uint8_t)x[2] == 0xBF)
    {
        p += 3;
    }
    while (p < end && !b->oom)
    {
        const char *lt = memchr(p, '<', (size_t)(end - p));
        const char *gt;
        const char *name;
        size_t nlen = 0;
        BOOL closing, self_close;
        if (lt == NULL)
        {
            break;
        }
        if (lt + 4 <= end && strncmp(lt, "<!--", 4) == 0)
        {
            const char *ce = NULL;
            const char *q;
            for (q = lt + 4; q + 3 <= end; q++)
            {
                if (q[0] == '-' && q[1] == '-' && q[2] == '>')
                {
                    ce = q;
                    break;
                }
            }
            p = ce != NULL ? ce + 3 : end;
            continue;
        }
        gt = tag_end(lt + 1, end);
        if (gt == NULL)
        {
            break;
        }
        p = gt + 1;
        if (lt[1] == '?' || lt[1] == '!')
        {
            continue;
        }
        closing = lt[1] == '/';
        name = lt + (closing ? 2 : 1);
        while (name + nlen < gt && name[nlen] != ' ' && name[nlen] != '\t' && name[nlen] != '\r' &&
               name[nlen] != '\n' && name[nlen] != '/')
        {
            nlen++;
        }
        self_close = gt[-1] == '/';
        if (closing)
        {
            if (tag_is(name, nlen, "VoterTurnout"))
            {
                in_turnout = FALSE;
            }
            else if (tag_is(name, nlen, "Contest"))
            {
                contest = -1;
                choice = -1;
                mode = 0;
            }
            else if (tag_is(name, nlen, "Choice"))
            {
                choice = -1;
                mode = 0;
            }
            else if (tag_is(name, nlen, "VoteType"))
            {
                mode = 0;
            }
            continue;
        }
        if (tag_is(name, nlen, "Precinct"))
        {
            wchar_t *pn = xattr_w(lt, gt, "name");
            if (pn == NULL)
            {
                continue;
            }
            if (contest >= 0 && mode >= 1 && mode <= 3)
            {
                int64_t v = xattr_i64(lt, gt, "votes");
                uint32_t pi = b_pre(b, pn);
                if (v == EE_RES_UNKNOWN)
                {
                    char vb[32];
                    v = (xattr(lt, gt, "votes", vb, sizeof(vb)) && _stricmp(vb, "protected") == 0)
                            ? RES_PROTECTED
                            : 0;
                }
                if (mode == 1)
                {
                    b_count(b, (uint32_t)contest, (uint32_t)choice, pi, cur_vt, v);
                }
                else
                {
                    b_count(b, (uint32_t)contest, mode == 2 ? RES_OVER : RES_UNDER, pi, 0, v);
                }
            }
            else if (in_turnout && contest < 0)
            {
                uint32_t pi = b_pre(b, pn);
                if (!b->oom)
                {
                    r->precincts[pi].registered = xattr_i64(lt, gt, "totalVoters");
                    r->precincts[pi].ballots = xattr_i64(lt, gt, "ballotsCast");
                }
            }
            free(pn);
        }
        else if (tag_is(name, nlen, "VoteType"))
        {
            wchar_t *vn = xattr_w(lt, gt, "name");
            if (vn == NULL)
            {
                mode = 4;
            }
            else if (choice >= 0)
            {
                cur_vt = b_vt(b, vn);
                mode = 1;
            }
            else if (contest >= 0)
            {
                EeResultsContest *c = &r->contests[contest];
                int64_t v = xattr_i64(lt, gt, "votes");
                char vb[32];
                /* votes="protected": withheld, so unknown (another file may supply it) */
                BOOL withheld = v == EE_RES_UNKNOWN && xattr(lt, gt, "votes", vb, sizeof(vb)) &&
                                _stricmp(vb, "protected") == 0;
                if (wieq(vn, L"Undervotes") || wieq(vn, L"Under Votes"))
                {
                    mode = 3;
                    c->has_over_under = TRUE;
                    c->under_total = withheld ? EE_RES_UNKNOWN : (v == EE_RES_UNKNOWN ? 0 : v);
                }
                else if (wieq(vn, L"Overvotes") || wieq(vn, L"Over Votes"))
                {
                    mode = 2;
                    c->has_over_under = TRUE;
                    c->over_total = withheld ? EE_RES_UNKNOWN : (v == EE_RES_UNKNOWN ? 0 : v);
                }
                else
                {
                    mode = 4; /* regVotersCounty and other contest-level placeholders */
                }
            }
            free(vn);
            if (self_close)
            {
                mode = 0;
            }
        }
        else if (tag_is(name, nlen, "Choice"))
        {
            wchar_t *cn = xattr_w(lt, gt, "text");
            wchar_t *party = xattr_w(lt, gt, "party");
            if (contest >= 0)
            {
                choice = b_choice(b, cn != NULL ? cn : L"", party, xattr_i64(lt, gt, "totalVotes"));
            }
            free(cn);
            free(party);
            if (self_close)
            {
                choice = -1;
            }
        }
        else if (tag_is(name, nlen, "Contest"))
        {
            wchar_t *t = xattr_w(lt, gt, "text");
            char q[16];
            int64_t vf = xattr_i64(lt, gt, "voteFor");
            int8_t isq = -1;
            if (xattr(lt, gt, "isQuestion", q, sizeof(q)))
            {
                isq = (_stricmp(q, "true") == 0) ? 1 : 0;
            }
            contest = b_contest(b, t != NULL ? t : L"", vf > 0 ? (uint32_t)vf : 0, isq);
            free(t);
            choice = -1;
            mode = 0;
            if (self_close)
            {
                contest = -1;
            }
        }
        else if (tag_is(name, nlen, "VoterTurnout"))
        {
            r->registered_total = xattr_i64(lt, gt, "totalVoters");
            r->ballots_total = xattr_i64(lt, gt, "ballotsCast");
            in_turnout = !self_close;
        }
        else if (!self_close &&
                 (tag_is(name, nlen, "ElectionName") || tag_is(name, nlen, "ElectionDate") ||
                  tag_is(name, nlen, "Region") || tag_is(name, nlen, "Timestamp")))
        {
            const char *te = memchr(p, '<', (size_t)(end - p));
            char buf[1024];
            wchar_t **dst = tag_is(name, nlen, "ElectionName")   ? &r->election_name
                            : tag_is(name, nlen, "ElectionDate") ? &r->election_date
                            : tag_is(name, nlen, "Region")       ? &r->region
                                                                 : &r->timestamp;
            if (te == NULL)
            {
                break;
            }
            xml_decode(p, (size_t)(te - p), buf, sizeof(buf));
            free(*dst);
            *dst = u8dup(buf, -1);
            if (*dst != NULL)
            {
                wtrim(*dst);
            }
            p = te;
        }
    }
    if (r->ncontests == 0 && !b->oom)
    {
        b_fail(b, L"The XML file holds no Clarity <Contest> results.");
    }
}

/* -------------------------------------------------------------------------- */
/* Clarity detail.txt and detail.xls(x): precinct grids                       */
/* -------------------------------------------------------------------------- */

enum
{
    GR_NONE = 0,
    GR_REG,          /* registered voters */
    GR_VOTE,         /* one choice, one vote type */
    GR_CHOICE_TOTAL, /* one choice's total */
    GR_TOTAL,        /* the contest total */
    GR_BALLOTS_VT,   /* turnout: ballots cast by vote type */
    GR_BALLOTS       /* turnout: ballots cast */
};

#define GRID_MAX_COLS 4096

typedef struct Grid
{
    BOOL turnout;
    uint32_t ncols;
    uint32_t nchoices;
    uint8_t role[GRID_MAX_COLS];
    uint32_t vt[GRID_MAX_COLS];
    uint32_t choice[GRID_MAX_COLS];
    uint32_t gstart[GRID_MAX_COLS]; /* per choice: first and last (total) column */
    uint32_t gend[GRID_MAX_COLS];
    uint8_t merged[GRID_MAX_COLS];  /* per contest choice: several column groups add up */
} Grid;

static BOOL is_total_label(const wchar_t *s)
{
    /* also "Total Cumulative James Allen" after a cumulative-voting candidate's ovals */
    return wieq(s, L"Total") || wieq(s, L"Total Votes") || wieq(s, L"Totals") ||
           wieq(s, L"Choice Total") || _wcsnicmp(s, L"Total ", 6) == 0;
}

/* The label of a grid's first column: "Precinct", or "County" / "Area" in setups that
 * report by another unit name. */
static BOOL is_area_label(const wchar_t *s)
{
    return wieq(s, L"Precinct") || wieq(s, L"County") || wieq(s, L"Area");
}

/* A grid header row: the area label (or a blank first cell) then "Registered Voters", or
 * the area label then any column titles (older exports have no Registered Voters). */
static BOOL is_grid_header(wchar_t *const *cells, uint32_t n)
{
    return n >= 2 && (is_area_label(cells[0]) || wieq(cells[1], L"Registered Voters"));
}

static BOOL is_total_row(const wchar_t *s)
{
    return wieq(s, L"Total:") || wieq(s, L"Totals:") || wieq(s, L"Total") || wieq(s, L"Totals");
}

/* Read a header row (cells trimmed). Returns FALSE when it is not a Clarity grid header. */
static BOOL grid_header(Grid *g, ResBuilder *b, wchar_t *const *cells, uint32_t n)
{
    uint32_t i;
    BOOL in_group = FALSE;
    ZeroMemory(g->role, sizeof(g->role));
    g->ncols = n < GRID_MAX_COLS ? n : GRID_MAX_COLS;
    g->nchoices = 0;
    g->turnout = FALSE;
    if (!is_grid_header(cells, g->ncols))
    {
        return FALSE;
    }
    for (i = 1; i < g->ncols; i++)
    {
        if (wieq(cells[i], L"Ballots Cast"))
        {
            g->turnout = TRUE;
        }
    }
    if (g->turnout)
    {
        BOOL before = TRUE;
        for (i = 1; i < g->ncols; i++)
        {
            const wchar_t *c = cells[i];
            if (wieq(c, L"Registered Voters"))
            {
                g->role[i] = GR_REG;
            }
            else if (wieq(c, L"Ballots Cast"))
            {
                g->role[i] = GR_BALLOTS;
                before = FALSE;
            }
            else if (before && c[0] != L'\0' && !wieq(c, L"Voter Turnout"))
            {
                g->role[i] = GR_BALLOTS_VT;
                g->vt[i] = b_vt(b, c);
            }
        }
        return TRUE;
    }
    for (i = 1; i < g->ncols; i++)
    {
        const wchar_t *c = cells[i];
        if (i == 1 && wieq(c, L"Registered Voters"))
        {
            g->role[i] = GR_REG;
        }
        else if (is_total_label(c))
        {
            if (in_group)
            {
                g->role[i] = GR_CHOICE_TOTAL;
                g->choice[i] = g->nchoices;
                g->gend[g->nchoices] = i;
                g->nchoices++;
                in_group = FALSE;
            }
            else
            {
                g->role[i] = GR_TOTAL;
            }
        }
        else if (c[0] != L'\0')
        {
            if (!in_group)
            {
                g->gstart[g->nchoices] = i;
                in_group = TRUE;
            }
            g->role[i] = GR_VOTE;
            g->vt[i] = b_vt(b, c);
            g->choice[i] = g->nchoices;
        }
    }
    return g->nchoices > 0;
}

/* One data row (cells[0] = precinct, trimmed). */
static void grid_row(Grid *g, ResBuilder *b, uint32_t contest, wchar_t *const *cells, uint32_t n)
{
    EeResults *r = b->r;
    BOOL total = is_total_row(cells[0]);
    uint32_t pi = 0;
    uint32_t i;
    if (cells[0][0] == L'\0')
    {
        return;
    }
    if (!total)
    {
        pi = b_pre(b, cells[0]);
        if (b->oom)
        {
            return;
        }
    }
    for (i = 1; i < n && i < g->ncols; i++)
    {
        int64_t v;
        if (g->role[i] == GR_NONE || g->role[i] == GR_TOTAL)
        {
            continue;
        }
        if (!parse_i64w(cells[i], &v))
        {
            if (wieq(cells[i], L"protected"))
            {
                /* a withheld count: a vote cell is recorded as withheld; a turnout or
                 * total cell stays unknown */
                if (g->role[i] == GR_VOTE && !total)
                {
                    b_count(b, contest, g->choice[i], pi, g->vt[i], RES_PROTECTED);
                }
            }
            else if (cells[i][0] != L'\0')
            {
                wchar_t msg[400];
                StringCchPrintfW(msg,
                                 ARRAYSIZE(msg),
                                 L"Precinct %s: \"%s\" is not a number.",
                                 cells[0],
                                 cells[i]);
                b_issue(b, msg);
            }
            continue;
        }
        switch (g->role[i])
        {
            case GR_REG:
                if (total)
                {
                    if (g->turnout)
                    {
                        r->registered_total = v;
                    }
                }
                else if (g->turnout || r->precincts[pi].registered == EE_RES_UNKNOWN)
                {
                    r->precincts[pi].registered = v;
                }
                break;
            case GR_BALLOTS:
                if (total)
                {
                    r->ballots_total = v;
                }
                else
                {
                    r->precincts[pi].ballots = v;
                }
                break;
            case GR_BALLOTS_VT:
                if (total)
                {
                    b_vt_ballots_total(b, g->vt[i], v);
                }
                else
                {
                    b_turnout_vt(b, pi, g->vt[i], v);
                }
                break;
            case GR_VOTE:
                if (!total)
                {
                    b_count(b, contest, g->choice[i], pi, g->vt[i], v);
                }
                break;
            case GR_CHOICE_TOTAL:
                if (total && contest < r->ncontests &&
                    g->choice[i] < r->contests[contest].nchoices && !g->merged[g->choice[i]])
                {
                    r->choices[r->contests[contest].first_choice + g->choice[i]].total = v;
                }
                break;
            default:
                break;
        }
    }
}

/* Start a contest from a grid header: choices named from the names row. */
static uint32_t grid_contest(Grid *g,
                             ResBuilder *b,
                             const wchar_t *title_raw,
                             wchar_t *const *names,
                             uint32_t nnames)
{
    wchar_t *title = wdup(title_raw);
    uint32_t vote_for = 0;
    uint32_t ci, k;
    if (title == NULL)
    {
        b->oom = TRUE;
        return 0;
    }
    split_title(title, &vote_for, TRUE);
    ci = b_contest(b, title, vote_for, -1);
    free(title);
    {
        /* A cumulative-voting contest gives each candidate one column group per ballot oval
         * ("James Allen - Ballot Oval Selection 1", "... 2", "... 3"); they add up to the
         * candidate, as in detail.xml. Older detail.xls files give the candidate's own
         * group the sums and follow it with bare "Ballot Oval Selection N" groups, which are
         * dropped. remap: column group -> contest choice, or UINT32_MAX to drop. */
        uint32_t remap[GRID_MAX_COLS];
        uint32_t nch = 0, col;
        ZeroMemory(g->merged, sizeof(g->merged));
        for (k = 0; k < g->nchoices && !b->oom; k++)
        {
            const wchar_t *nm = L"";
            const wchar_t *oval;
            wchar_t base[512];
            uint32_t c, j;
            for (c = g->gstart[k]; c <= g->gend[k] && c < nnames; c++)
            {
                if (names[c] != NULL && names[c][0] != L'\0')
                {
                    nm = names[c];
                    break;
                }
            }
            if (nch > 0 && _wcsnicmp(nm, L"Ballot Oval Selection ", 22) == 0)
            {
                remap[k] = UINT32_MAX;
                continue;
            }
            StringCchCopyW(base, ARRAYSIZE(base), nm);
            oval = wcsistr(base, L" - Ballot Oval Selection ");
            if (oval != NULL)
            {
                base[oval - base] = L'\0';
            }
            for (j = 0; oval != NULL && j < nch; j++)
            {
                const EeResultsContest *ct = &b->r->contests[ci];
                if (wcscmp(b->r->choices[ct->first_choice + j].name, base) == 0)
                {
                    break;
                }
            }
            if (oval != NULL && j < nch)
            {
                remap[k] = j;
                g->merged[j] = 1;
                continue;
            }
            remap[k] = b_choice(b, base, NULL, EE_RES_UNKNOWN);
            nch++;
        }
        for (col = 0; col < g->ncols; col++)
        {
            if ((g->role[col] == GR_VOTE || g->role[col] == GR_CHOICE_TOTAL) &&
                remap[g->choice[col]] == UINT32_MAX)
            {
                g->role[col] = GR_NONE;
            }
            else if (g->role[col] == GR_VOTE || g->role[col] == GR_CHOICE_TOTAL)
            {
                g->choice[col] = remap[g->choice[col]];
            }
        }
    }
    return ci;
}

/* --- detail.txt (fixed 30-character columns) ------------------------------ */

#define TXT_COL 30

typedef struct TxtLine
{
    const wchar_t *s;
    size_t n; /* without trailing whitespace */
} TxtLine;

/* Could @p ln be a grid header: "Registered Voters" in the second column, or the area
 * label alone in the first? */
static BOOL txt_header_line(const TxtLine *ln)
{
    size_t k;
    if (ln->n >= TXT_COL + 17 && wcsncmp(ln->s + TXT_COL, L"Registered Voters", 17) == 0)
    {
        return TRUE;
    }
    if (ln->n <= TXT_COL)
    {
        return FALSE;
    }
    for (k = 0; k < 3; k++)
    {
        static const wchar_t *const k_lab[] = {L"Precinct", L"County", L"Area"};
        size_t n = wcslen(k_lab[k]);
        size_t i;
        if (wcsncmp(ln->s, k_lab[k], n) != 0)
        {
            continue;
        }
        for (i = n; i < TXT_COL && is_ws(ln->s[i]); i++)
        {
        }
        if (i == TXT_COL && !is_ws(ln->s[TXT_COL]))
        {
            return TRUE;
        }
    }
    return FALSE;
}

/* Split @p ln into 30-character cells (trimmed) in scratch storage. */
static uint32_t txt_cells(const TxtLine *ln, wchar_t *scratch, wchar_t **cells, uint32_t maxc)
{
    uint32_t nc = (uint32_t)((ln->n + TXT_COL - 1) / TXT_COL);
    uint32_t k;
    wchar_t *w = scratch;
    if (nc > maxc)
    {
        nc = maxc;
    }
    for (k = 0; k < nc; k++)
    {
        size_t a = (size_t)k * TXT_COL;
        size_t e = a + TXT_COL < ln->n ? a + TXT_COL : ln->n;
        size_t len;
        while (a < e && is_ws(ln->s[a]))
        {
            a++;
        }
        while (e > a && is_ws(ln->s[e - 1]))
        {
            e--;
        }
        len = e - a;
        memcpy(w, ln->s + a, len * sizeof(wchar_t));
        w[len] = L'\0';
        cells[k] = w;
        w += len + 1;
    }
    return nc;
}

/* TRUE when one of the first @p nk labels starts at @p s and ends at a space or the
 * end of the line. */
static BOOL txt_known_label_at(const wchar_t *s, size_t n, wchar_t *const *known, uint32_t nk)
{
    uint32_t k;
    for (k = 0; k < nk; k++)
    {
        size_t len = wcslen(known[k]);
        if (len > 0 && len <= n && wcsncmp(s, known[k], len) == 0 && (len == n || is_ws(s[len])))
        {
            return TRUE;
        }
    }
    return FALSE;
}

/* Split a contest header line into cells. Each label is padded to 30 characters, but a
 * longer one ("Total Cumulative Ileana Garza-Rojas") is written whole and pushes the
 * rest of the line right. A full cell glued to the next text is extended up to where a
 * label already seen on the line starts ("...Garza-" + "Rojas" + "EV In-person"). */
static uint32_t txt_header_cells(const TxtLine *ln, wchar_t *scratch, wchar_t **cells, uint32_t maxc)
{
    uint32_t nc = 0;
    size_t a = 0;
    wchar_t *w = scratch;
    while (a < ln->n && nc < maxc)
    {
        size_t e = a + TXT_COL < ln->n ? a + TXT_COL : ln->n;
        size_t s = a, len;
        if (e < ln->n && !is_ws(ln->s[e - 1]) && !is_ws(ln->s[e]))
        {
            size_t k;
            for (k = 0; k <= 2 * TXT_COL && e + k < ln->n; k++)
            {
                if (txt_known_label_at(ln->s + e + k, ln->n - e - k, cells, nc))
                {
                    break;
                }
            }
            if (e + k < ln->n && k <= 2 * TXT_COL)
            {
                e += k;
            }
        }
        a = e;
        while (s < e && is_ws(ln->s[s]))
        {
            s++;
        }
        while (e > s && is_ws(ln->s[e - 1]))
        {
            e--;
        }
        len = e - s;
        memcpy(w, ln->s + s, len * sizeof(wchar_t));
        w[len] = L'\0';
        cells[nc++] = w;
        w += len + 1;
    }
    return nc;
}

/* A detail.txt value: digits (with , or .), a percentage, or "protected". */
static BOOL txt_value_token(const wchar_t *s, size_t n)
{
    size_t i;
    BOOL digit = FALSE;
    if (n == 9 && _wcsnicmp(s, L"protected", 9) == 0)
    {
        return TRUE;
    }
    for (i = 0; i < n; i++)
    {
        if (s[i] >= L'0' && s[i] <= L'9')
        {
            digit = TRUE;
        }
        else if (s[i] != L',' && s[i] != L'.' && s[i] != L'%' && !(i == 0 && s[i] == L'-'))
        {
            return FALSE;
        }
    }
    return digit;
}

/* Split a data row into the precinct name and its last @p ntok values. A precinct name
 * longer than its 30-character column overwrites the values after it, so when fewer
 * than @p ntok values follow the name, the leftmost value cells are left blank. */
static BOOL txt_split_right(const TxtLine *ln,
                            uint32_t ntok,
                            size_t *pos,
                            wchar_t *scratch,
                            wchar_t **cells)
{
    size_t e = ln->n;
    size_t *starts = pos;
    size_t *ends = pos + GRID_MAX_COLS;
    uint32_t k;
    uint32_t got = 0;
    wchar_t *w = scratch;
    size_t a;
    if (ntok + 1 >= GRID_MAX_COLS)
    {
        return FALSE;
    }
    for (k = ntok; k > 0; k--)
    {
        size_t s;
        size_t ee = e;
        while (ee > 0 && is_ws(ln->s[ee - 1]))
        {
            ee--;
        }
        s = ee;
        while (s > 0 && !is_ws(ln->s[s - 1]))
        {
            s--;
        }
        if (s == ee || !txt_value_token(ln->s + s, ee - s))
        {
            break; /* the name's end: the remaining cells were overwritten */
        }
        starts[k] = s;
        ends[k] = ee;
        e = s;
        got++;
    }
    if (got == 0 || ntok - got > 2)
    {
        return FALSE;
    }
    for (; k > 0; k--)
    {
        starts[k] = ends[k] = 0; /* blank */
    }
    a = 0;
    while (a < e && is_ws(ln->s[a]))
    {
        a++;
    }
    while (e > a && is_ws(ln->s[e - 1]))
    {
        e--;
    }
    if (e == a)
    {
        return FALSE;
    }
    starts[0] = a;
    ends[0] = e;
    for (k = 0; k <= ntok; k++)
    {
        size_t len = ends[k] - starts[k];
        memcpy(w, ln->s + starts[k], len * sizeof(wchar_t));
        w[len] = L'\0';
        cells[k] = w;
        w += len + 1;
    }
    return TRUE;
}

/* A data row read by its 30-character columns: Clarity cuts a precinct name to 30
 * characters, so the next column can follow it with no space ("...and BS17" + "63").
 * FALSE when a value column holds something other than a number. */
static BOOL txt_fixed_row(const TxtLine *ln, uint32_t ncols, wchar_t *scratch, wchar_t **cells)
{
    static wchar_t empty[1] = {L'\0'};
    uint32_t nc = txt_cells(ln, scratch, cells, ncols), k;
    if (nc < 2 || nc > ncols || cells[0][0] == L'\0')
    {
        return FALSE;
    }
    for (k = 1; k < nc; k++)
    {
        if (cells[k][0] != L'\0' && !txt_value_token(cells[k], wcslen(cells[k])))
        {
            return FALSE;
        }
    }
    for (k = nc; k < ncols; k++)
    {
        cells[k] = empty;
    }
    return TRUE;
}

static void parse_clarity_txt(ResBuilder *b, const wchar_t *w, size_t wn)
{
    TxtLine *lines = NULL;
    size_t nlines = 0, cap = 0;
    size_t i;
    Grid *g = (Grid *)calloc(1, sizeof(Grid));
    wchar_t **cells = (wchar_t **)malloc(GRID_MAX_COLS * sizeof(wchar_t *));
    wchar_t **names = (wchar_t **)malloc(GRID_MAX_COLS * sizeof(wchar_t *));
    size_t *pos = (size_t *)malloc(2 * GRID_MAX_COLS * sizeof(size_t));
    wchar_t *scratch = NULL;
    wchar_t *nscratch = NULL;
    size_t maxlen = 0;
    BOOL any = FALSE;

    if (g == NULL || cells == NULL || names == NULL || pos == NULL)
    {
        b->oom = TRUE;
        goto cleanup;
    }
    {
        size_t s = 0;
        for (i = 0; i <= wn; i++)
        {
            if (i == wn || w[i] == L'\n')
            {
                size_t e = i;
                while (e > s && is_ws(w[e - 1]))
                {
                    e--;
                }
                if (!res_grow((void **)&lines, &cap, nlines + 1, sizeof(TxtLine)))
                {
                    b->oom = TRUE;
                    goto cleanup;
                }
                lines[nlines].s = w + s;
                lines[nlines].n = e - s;
                if (e - s > maxlen)
                {
                    maxlen = e - s;
                }
                nlines++;
                s = i + 1;
            }
        }
    }
    scratch = (wchar_t *)malloc((maxlen + GRID_MAX_COLS + 2) * sizeof(wchar_t));
    nscratch = (wchar_t *)malloc((maxlen + GRID_MAX_COLS + 2) * sizeof(wchar_t));
    if (scratch == NULL || nscratch == NULL)
    {
        b->oom = TRUE;
        goto cleanup;
    }

    for (i = 0; i < nlines && !b->oom; i++)
    {
        const TxtLine *ln = &lines[i];
        uint32_t nc, contest = 0;
        size_t j;
        if (!txt_header_line(ln))
        {
            continue;
        }
        nc = txt_header_cells(ln, scratch, cells, GRID_MAX_COLS);
        if (!grid_header(g, b, cells, nc))
        {
            continue;
        }
        if (!g->turnout)
        {
            const TxtLine *nl, *tl;
            wchar_t *title;
            wchar_t *nw = nscratch;
            uint32_t k;
            size_t up = i;
            /* Some files put a line of only spaces between the choice names and the
             * header (a trimmed line that still starts with a space). */
            if (up >= 3 && lines[up - 1].n == 0 && lines[up - 1].s[0] == L' ')
            {
                up--;
            }
            if (up < 2 || lines[up - 1].n == 0 || lines[up - 2].n == 0)
            {
                b_issue(b, L"A contest header without its title and choice names was skipped.");
                continue;
            }
            nl = &lines[up - 1];
            tl = &lines[up - 2];
            for (k = 0; k < g->ncols; k++)
            {
                names[k] = NULL;
            }
            /* Choice names start at their group's first column. */
            for (k = 0; k < g->nchoices; k++)
            {
                size_t a = (size_t)g->gstart[k] * TXT_COL;
                size_t e = ((size_t)g->gend[k] + 1) * TXT_COL;
                size_t len;
                if (e > nl->n)
                {
                    e = nl->n;
                }
                if (a > e)
                {
                    a = e;
                }
                while (a < e && is_ws(nl->s[a]))
                {
                    a++;
                }
                while (e > a && is_ws(nl->s[e - 1]))
                {
                    e--;
                }
                len = e - a;
                memcpy(nw, nl->s + a, len * sizeof(wchar_t));
                nw[len] = L'\0';
                names[g->gstart[k]] = nw;
                nw += len + 1;
            }
            title = wdup_trim(tl->s, tl->n);
            if (title == NULL)
            {
                b->oom = TRUE;
                break;
            }
            contest = grid_contest(g, b, title, names, g->ncols);
            free(title);
        }
        any = TRUE;
        for (j = i + 1; j < nlines; j++)
        {
            const TxtLine *dl = &lines[j];
            if (dl->n == 0)
            {
                break;
            }
            if (!txt_fixed_row(dl, g->ncols, scratch, cells) &&
                !txt_split_right(dl, g->ncols - 1, pos, scratch, cells))
            {
                wchar_t msg[200];
                StringCchPrintfW(msg,
                                 ARRAYSIZE(msg),
                                 L"Line %zu does not have the header's %u columns; skipped.",
                                 j + 1,
                                 g->ncols);
                b_issue(b, msg);
                continue;
            }
            grid_row(g, b, contest, cells, g->ncols);
            if (is_total_row(cells[0]))
            {
                j++;
                break;
            }
        }
        i = j - 1;
    }
    if (!any && !b->oom)
    {
        b_fail(b, L"The text file holds no Clarity precinct tables.");
    }

cleanup:
    free(lines);
    free(g);
    free(cells);
    free(names);
    free(pos);
    free(scratch);
    free(nscratch);
}

/* --- ES&S Electionware precinct text export (fixed width) ------------------ */

/*
 * One line per contest x choice x precinct, in contest, choice, precinct order, every
 * field at a fixed character position (Travis County's G26 "Precinct_Text_Groups6.txt",
 * 263 characters a line):
 *
 *   [0,4) contest id   [4,7) choice id   [7,11) precinct sequence   [11,17) total
 *   [17,101) 14 result groups of 6 digits (vote types; unnamed)
 *   [101,104) party ("NON" throughout, even for "Ken Paxton (REP)")
 *   [104,111) district type and code ("CON0G10")   [111,167) contest name (cut to 56)
 *   [167,205) choice name   [205,235) precinct name   [235,260) district name
 *   [260,262) Vote For   [262] "Y" for a proposition
 *
 * The contests "REGISTERED VOTERS - TOTAL", "BALLOTS CAST - TOTAL" and "BALLOTS CAST -
 * BLANK" carry the precincts' turnout; the choices "OVER VOTES" and "UNDER VOTES" carry
 * each contest's over and under votes. See docs/election-results-design.md.
 */
#define ESS_TXT_GROUPS   14
#define ESS_TXT_NAME_LEN 56
#define ESS_TXT_MIN_LEN  236 /* through the precinct name */

static BOOL ess_txt_digits(const wchar_t *s, size_t n)
{
    size_t i;
    for (i = 0; i < n; i++)
    {
        if (s[i] < L'0' || s[i] > L'9')
        {
            return FALSE;
        }
    }
    return TRUE;
}

/* TRUE when a line (without its line end) is a line of the export. */
static BOOL ess_txt_line_ok(const wchar_t *s, size_t n)
{
    return n >= ESS_TXT_MIN_LEN && ess_txt_digits(s, 101);
}

static int64_t ess_txt_num(const wchar_t *s, size_t at, size_t len)
{
    int64_t v = 0;
    size_t i;
    for (i = 0; i < len; i++)
    {
        v = v * 10 + (s[at + i] - L'0');
    }
    return v;
}

/* Field [@p at, @p at + @p len) of a line of @p n characters, trimmed, into @p buf. */
static void ess_txt_field(const wchar_t *s, size_t n, size_t at, size_t len, wchar_t *buf, size_t cch)
{
    size_t e = at + len;
    if (at >= n)
    {
        buf[0] = L'\0';
        return;
    }
    if (e > n)
    {
        e = n;
    }
    while (at < e && is_ws(s[at]))
    {
        at++;
    }
    while (e > at && is_ws(s[e - 1]))
    {
        e--;
    }
    if (e - at >= cch)
    {
        e = at + cch - 1;
    }
    wmemcpy(buf, s + at, e - at);
    buf[e - at] = L'\0';
}

static void parse_ess_text(ResBuilder *b, const wchar_t *w, size_t wn)
{
    uint32_t nvt = 0;          /* result groups in use: the highest one with a count */
    uint32_t contest = 0;
    uint32_t choice = 0;       /* local index, RES_OVER or RES_UNDER */
    wchar_t cur_cid[5] = L"";  /* the current contest's and choice's ids */
    wchar_t cur_chid[4] = L"";
    wchar_t title[ESS_TXT_NAME_LEN + 1], name[64], pre_name[64], party[8], cut_example[64];
    uint32_t ncontests = 0, ncut = 0, nsum = 0;
    int64_t blank = EE_RES_UNKNOWN;
    BOOL have_reg = FALSE; /* the file reports registered voters */
    size_t s, i, line_no;
    int pass;

    cut_example[0] = L'\0';
    for (pass = 0; pass < 2 && !b->oom && !b->bad; pass++)
    {
        line_no = 0;
        for (s = 0; s < wn; s = i + 1)
        {
            size_t n;
            const wchar_t *ln = w + s;
            int64_t g[ESS_TXT_GROUPS], total, sum = 0;
            uint32_t k, pre, vote_for;
            for (i = s; i < wn && w[i] != L'\n'; i++)
            {
            }
            n = i - s;
            while (n > 0 && (ln[n - 1] == L'\r' || ln[n - 1] == L'\0'))
            {
                n--;
            }
            line_no++;
            if (n == 0)
            {
                continue;
            }
            if (!ess_txt_line_ok(ln, n))
            {
                wchar_t msg[160];
                StringCchPrintfW(msg,
                                 ARRAYSIZE(msg),
                                 L"Line %u is not a line of an ES&S results text export (its first "
                                 L"101 characters must be digits).",
                                 (unsigned)line_no);
                b_fail(b, msg);
                break;
            }
            total = ess_txt_num(ln, 11, 6);
            for (k = 0; k < ESS_TXT_GROUPS; k++)
            {
                g[k] = ess_txt_num(ln, 17 + 6 * (size_t)k, 6);
                sum += g[k];
            }
            ess_txt_field(ln, n, 111, ESS_TXT_NAME_LEN, title, ARRAYSIZE(title));
            if (pass == 0)
            {
                /* The groups in use (registered voters have none). */
                if (_wcsicmp(title, L"REGISTERED VOTERS - TOTAL") != 0)
                {
                    for (k = ESS_TXT_GROUPS; k > nvt; k--)
                    {
                        if (g[k - 1] != 0)
                        {
                            nvt = k;
                            break;
                        }
                    }
                }
                continue;
            }
            ess_txt_field(ln, n, 205, 30, pre_name, ARRAYSIZE(pre_name));
            pre = b_pre(b, pre_name);
            if (_wcsicmp(title, L"REGISTERED VOTERS - TOTAL") == 0)
            {
                b->r->precincts[pre].registered = total;
                have_reg = TRUE;
                continue;
            }
            if (_wcsicmp(title, L"BALLOTS CAST - TOTAL") == 0)
            {
                b->r->precincts[pre].ballots = total;
                for (k = 0; k < nvt; k++)
                {
                    b_turnout_vt(b, pre, k, g[k]);
                }
                continue;
            }
            if (_wcsnicmp(title, L"BALLOTS CAST - ", 15) == 0 ||
                _wcsnicmp(title, L"REGISTERED VOTERS - ", 20) == 0)
            {
                if (_wcsicmp(title, L"BALLOTS CAST - BLANK") == 0)
                {
                    blank = (blank == EE_RES_UNKNOWN ? 0 : blank) + total;
                }
                continue;
            }
            if (nvt > 0 && sum != total)
            {
                nsum++;
            }
            if (wcsncmp(ln, cur_cid, 4) != 0)
            {
                if (cur_cid[0] != L'\0' && wcsncmp(ln, cur_cid, 4) < 0)
                {
                    b_fail(b, L"The file's lines are not in contest order.");
                    break;
                }
                wmemcpy(cur_cid, ln, 4);
                cur_cid[4] = L'\0';
                cur_chid[0] = L'\0';
                vote_for = (uint32_t)(n >= 262 && ess_txt_digits(ln + 260, 2) ? ess_txt_num(ln, 260, 2) : 0);
                contest = b_contest(b, title, vote_for, (int8_t)(n >= 263 && (ln[262] == L'Y' || ln[262] == L'y')));
                ncontests++;
                /* A name that (nearly) fills the field may be cut: G26's "Travis Central
                 * Appraisal District, Travis County, Board" stops at a word, one space
                 * short of the field's end. */
                if (wcslen(title) >= ESS_TXT_NAME_LEN - 1)
                {
                    if (ncut++ == 0)
                    {
                        StringCchCopyW(cut_example, ARRAYSIZE(cut_example), title);
                    }
                }
            }
            if (wcsncmp(ln + 4, cur_chid, 3) != 0)
            {
                wmemcpy(cur_chid, ln + 4, 3);
                cur_chid[3] = L'\0';
                ess_txt_field(ln, n, 167, 38, name, ARRAYSIZE(name));
                ess_txt_field(ln, n, 101, 3, party, ARRAYSIZE(party));
                if (_wcsicmp(name, L"OVER VOTES") == 0)
                {
                    choice = RES_OVER;
                }
                else if (_wcsicmp(name, L"UNDER VOTES") == 0)
                {
                    choice = RES_UNDER;
                }
                else
                {
                    choice = b_choice(b,
                                      name,
                                      _wcsicmp(party, L"NON") == 0 ? NULL : party,
                                      EE_RES_UNKNOWN);
                }
            }
            if (choice == RES_OVER || choice == RES_UNDER || nvt == 0)
            {
                b_count(b, contest, choice, pre, 0, total);
            }
            else
            {
                for (k = 0; k < nvt; k++)
                {
                    b_count(b, contest, choice, pre, k, g[k]);
                }
            }
        }
        if (pass == 0)
        {
            uint32_t k;
            for (k = 0; k < nvt; k++)
            {
                wchar_t vt[32];
                StringCchPrintfW(vt, ARRAYSIZE(vt), L"Group %u", k + 1);
                b_vt(b, vt);
            }
        }
    }
    if (b->oom || b->bad)
    {
        return;
    }
    /* A precinct with no registered voters has no REGISTERED VOTERS line (Bexar G20: 59 of
     * 766 precincts, all with no ballots; 19 others list 0). */
    if (have_reg)
    {
        uint32_t q;
        for (q = 0; q < b->r->nprecincts; q++)
        {
            if (b->r->precincts[q].registered == EE_RES_UNKNOWN)
            {
                b->r->precincts[q].registered = 0;
            }
        }
    }
    /* Marks the result's titles as shortened, so cross-checks pair them with full ones. */
    b->r->formats |= EE_RES_FMT_ESS_TEXT;
    if (ncontests == 0)
    {
        b_fail(b, L"The ES&S results text export has no contests.");
        return;
    }
    if (nvt > 0)
    {
        wchar_t msg[300];
        StringCchPrintfW(msg,
                         ARRAYSIZE(msg),
                         L"The file does not name its vote types (ES&S result groups); they are "
                         L"shown as Group 1 to Group %u, in the file's order.",
                         nvt);
        b_issue(b, msg);
    }
    if (ncut > 0)
    {
        wchar_t msg[400];
        StringCchPrintfW(msg,
                         ARRAYSIZE(msg),
                         L"%u contest names fill the file's %u-character field, so they may be cut "
                         L"short (for example \"%s\"). Load the county's other results files with "
                         L"it to check them against full names.",
                         ncut,
                         (unsigned)ESS_TXT_NAME_LEN,
                         cut_example);
        b_issue(b, msg);
    }
    if (nsum > 0)
    {
        wchar_t msg[300];
        StringCchPrintfW(msg,
                         ARRAYSIZE(msg),
                         L"%u lines have a total that is not the sum of their vote types; the "
                         L"vote types are counted.",
                         nsum);
        b_issue(b, msg);
    }
    if (blank != EE_RES_UNKNOWN)
    {
        wchar_t msg[200], a[32];
        fmt_count(blank, a, ARRAYSIZE(a));
        StringCchPrintfW(msg, ARRAYSIZE(msg), L"Blank ballots (BALLOTS CAST - BLANK): %s.", a);
        b_issue(b, msg);
    }
}

/* --- detail.xls / detail.xlsx (one sheet per contest) ---------------------- */

typedef struct XlsCtx
{
    ResBuilder *b;
    Grid *g;
    int state; /* 0 first row, 1 names row, 2 header row, 3 data rows, 4 done/skip */
    wchar_t *title;
    wchar_t **names;
    uint32_t nnames;
    uint32_t contest;
    wchar_t **cells;
    BOOL any;
} XlsCtx;

static void xls_free_names(XlsCtx *xc)
{
    uint32_t i;
    for (i = 0; i < xc->nnames; i++)
    {
        free(xc->names[i]);
        xc->names[i] = NULL;
    }
    xc->nnames = 0;
}

static BOOL xls_sheet(void *ctx, int index, const char *name)
{
    XlsCtx *xc = (XlsCtx *)ctx;
    (void)index;
    xls_free_names(xc);
    free(xc->title);
    xc->title = NULL;
    xc->state = (_stricmp(name, "Table of Contents") == 0) ? 4 : 0;
    return TRUE;
}

static BOOL xls_row(void *ctx, const char *const *cells8, uint32_t n)
{
    XlsCtx *xc = (XlsCtx *)ctx;
    ResBuilder *b = xc->b;
    uint32_t i;
    BOOL blank = TRUE;
    if (xc->state == 4 || n == 0)
    {
        return TRUE;
    }
    if (n > GRID_MAX_COLS)
    {
        n = GRID_MAX_COLS;
    }
    for (i = 0; i < n; i++)
    {
        xc->cells[i] = u8dup(cells8[i], -1);
        if (xc->cells[i] == NULL)
        {
            n = i;
            b->oom = TRUE;
            goto done;
        }
        wtrim(xc->cells[i]);
        if (xc->cells[i][0] != L'\0')
        {
            blank = FALSE;
        }
    }
    if (blank)
    {
        goto done;
    }
    switch (xc->state)
    {
        case 0:
            if (is_grid_header(xc->cells, n))
            {
                if (grid_header(xc->g, b, xc->cells, n) && xc->g->turnout)
                {
                    xc->state = 3;
                    xc->any = TRUE;
                }
                else
                {
                    xc->state = 4;
                }
            }
            else if (wieq(xc->cells[0], L"Table of Contents"))
            {
                xc->state = 4;
            }
            else
            {
                for (i = 0; i < n && xc->cells[i][0] == L'\0'; i++)
                {
                }
                xc->title = wdup(xc->cells[i < n ? i : 0]);
                xc->state = 1;
            }
            break;
        case 1:
            for (i = 0; i < n; i++)
            {
                xc->names[i] = xc->cells[i];
                xc->cells[i] = NULL; /* now owned by names */
            }
            xc->nnames = n;
            xc->state = 2;
            break;
        case 2:
            if (grid_header(xc->g, b, xc->cells, n) && !xc->g->turnout && xc->title != NULL)
            {
                xc->contest = grid_contest(xc->g, b, xc->title, xc->names, xc->nnames);
                xc->state = 3;
                xc->any = TRUE;
            }
            else
            {
                xc->state = 4;
            }
            break;
        case 3:
            if (n < xc->g->ncols)
            {
                for (i = n; i < xc->g->ncols; i++)
                {
                    xc->cells[i] = wdup(L"");
                    if (xc->cells[i] == NULL)
                    {
                        n = i;
                        b->oom = TRUE;
                        goto done;
                    }
                }
                n = xc->g->ncols;
            }
            grid_row(xc->g, b, xc->contest, xc->cells, n);
            if (is_total_row(xc->cells[0]))
            {
                xc->state = 4;
            }
            break;
        default:
            break;
    }
done:
    for (i = 0; i < n; i++)
    {
        free(xc->cells[i]);
        xc->cells[i] = NULL;
    }
    return !b->oom;
}

/* --- Excel 2003 XML Spreadsheet (Clarity's detail.xls before 2025) --------- */

/* Local name of an element or attribute at s (after any "prefix:"), length in *len. */
static const char *xml_local(const char *s, size_t n, size_t *len)
{
    const char *colon = memchr(s, ':', n);
    if (colon != NULL)
    {
        *len = n - (size_t)(colon + 1 - s);
        return colon + 1;
    }
    *len = n;
    return s;
}

/* Attribute by local name (any prefix): "ss:Index", "s:Index" and "Index" all match. */
static BOOL xattr_local(const char *s, const char *e, const char *local, char *buf, size_t cap)
{
    size_t ll = strlen(local);
    const char *q;
    buf[0] = '\0';
    for (q = s + 1; q + ll + 1 < e; q++)
    {
        if ((q[-1] == ':' || q[-1] == ' ' || q[-1] == '\t' || q[-1] == '\r' || q[-1] == '\n') &&
            strncmp(q, local, ll) == 0 && (q[ll] == '=' || q[ll] == ' '))
        {
            const char *v = q + ll;
            while (v < e && *v == ' ')
            {
                v++;
            }
            if (v < e && *v == '=')
            {
                char quote;
                const char *ve;
                v++;
                while (v < e && *v == ' ')
                {
                    v++;
                }
                if (v >= e || (*v != '"' && *v != '\''))
                {
                    return FALSE;
                }
                quote = *v++;
                ve = memchr(v, quote, (size_t)(e - v));
                if (ve == NULL)
                {
                    return FALSE;
                }
                xml_decode(v, (size_t)(ve - v), buf, cap);
                return TRUE;
            }
        }
    }
    return FALSE;
}

typedef struct SmlRow
{
    char **cells; /* GRID_MAX_COLS slots (NULL = blank) */
    uint32_t n;
} SmlRow;

static BOOL sml_set(SmlRow *row, uint32_t col, const char *s, size_t len)
{
    char *d;
    if (col >= GRID_MAX_COLS)
    {
        return TRUE;
    }
    d = (char *)malloc(len + 1);
    if (d == NULL)
    {
        return FALSE;
    }
    memcpy(d, s, len);
    d[len] = '\0';
    free(row->cells[col]);
    row->cells[col] = d;
    if (col + 1 > row->n)
    {
        row->n = col + 1;
    }
    return TRUE;
}

static BOOL sml_emit(XlsCtx *xc, SmlRow *row)
{
    const char **cells = (const char **)malloc(((size_t)row->n + 1) * sizeof(char *));
    uint32_t i;
    BOOL ok;
    if (cells == NULL)
    {
        return FALSE;
    }
    for (i = 0; i < row->n; i++)
    {
        cells[i] = row->cells[i] != NULL ? row->cells[i] : "";
    }
    ok = xls_row(xc, cells, row->n);
    free(cells);
    for (i = 0; i < row->n; i++)
    {
        free(row->cells[i]);
        row->cells[i] = NULL;
    }
    row->n = 0;
    return ok;
}

/* Stream an Excel 2003 XML Spreadsheet's worksheets through the XlsCtx row handler. */
static BOOL parse_spreadsheetml(XlsCtx *xc, const char *x, size_t n)
{
    const char *end = x + n;
    const char *p = x;
    SmlRow row;
    uint32_t col = 0;
    int sheet = -1;
    BOOL in_row = FALSE;
    BOOL ok = TRUE;
    char *text = (char *)malloc(65536);
    ZeroMemory(&row, sizeof(row));
    row.cells = (char **)calloc(GRID_MAX_COLS, sizeof(char *));
    if (text == NULL || row.cells == NULL)
    {
        free(text);
        free(row.cells);
        return FALSE;
    }
    while (p < end && ok)
    {
        const char *lt = memchr(p, '<', (size_t)(end - p));
        const char *gt, *name, *local;
        size_t nlen = 0, llen = 0;
        BOOL closing, self_close;
        if (lt == NULL)
        {
            break;
        }
        gt = tag_end(lt + 1, end);
        if (gt == NULL)
        {
            break;
        }
        p = gt + 1;
        if (lt[1] == '?' || lt[1] == '!')
        {
            continue;
        }
        closing = lt[1] == '/';
        name = lt + (closing ? 2 : 1);
        while (name + nlen < gt && name[nlen] != ' ' && name[nlen] != '\t' && name[nlen] != '\r' &&
               name[nlen] != '\n' && name[nlen] != '/')
        {
            nlen++;
        }
        local = xml_local(name, nlen, &llen);
        self_close = gt[-1] == '/';
        if (tag_is(local, llen, "Worksheet") && !closing)
        {
            char nm[256];
            xattr_local(lt, gt, "Name", nm, sizeof(nm));
            ok = xls_sheet(xc, ++sheet, nm);
        }
        else if (tag_is(local, llen, "Row"))
        {
            if (closing || self_close)
            {
                if (in_row || self_close)
                {
                    ok = sml_emit(xc, &row);
                }
                in_row = FALSE;
            }
            else
            {
                in_row = TRUE;
                col = 0;
            }
        }
        else if (tag_is(local, llen, "Cell") && !closing && in_row)
        {
            char buf[32];
            if (xattr_local(lt, gt, "Index", buf, sizeof(buf)) && atoi(buf) > 0)
            {
                col = (uint32_t)atoi(buf) - 1;
            }
            if (!self_close)
            {
                /* The cell's text: everything up to </Cell>, tags (Data, Font, …) dropped. */
                size_t k = 0;
                const char *q = p;
                for (;;)
                {
                    const char *t = memchr(q, '<', (size_t)(end - q));
                    const char *te, *tn, *tl;
                    size_t tnl = 0, tll = 0;
                    if (t == NULL)
                    {
                        q = end;
                        break;
                    }
                    if (k + (size_t)(t - q) < 65535)
                    {
                        xml_decode(q, (size_t)(t - q), text + k, 65536 - k);
                        k += strlen(text + k);
                    }
                    te = tag_end(t + 1, end);
                    if (te == NULL)
                    {
                        q = end;
                        break;
                    }
                    tn = t + (t[1] == '/' ? 2 : 1);
                    while (tn + tnl < te && tn[tnl] != ' ' && tn[tnl] != '/' && tn[tnl] != '>')
                    {
                        tnl++;
                    }
                    tl = xml_local(tn, tnl, &tll);
                    q = te + 1;
                    if (t[1] == '/' && tag_is(tl, tll, "Cell"))
                    {
                        break;
                    }
                }
                p = q;
                text[k] = '\0';
                ok = sml_set(&row, col, text, k);
            }
            if (xattr_local(lt, gt, "MergeAcross", buf, sizeof(buf)) && atoi(buf) > 0)
            {
                col += (uint32_t)atoi(buf);
            }
            col++;
        }
    }
    if (ok && row.n > 0)
    {
        ok = sml_emit(xc, &row);
    }
    {
        uint32_t i;
        for (i = 0; i < GRID_MAX_COLS; i++)
        {
            free(row.cells[i]);
        }
    }
    free(row.cells);
    free(text);
    return ok;
}

static BOOL is_spreadsheetml(const uint8_t *d, size_t n)
{
    size_t head = n < 4096 ? n : 4096;
    size_t i = 0;
    if (head >= 3 && d[0] == 0xEF && d[1] == 0xBB && d[2] == 0xBF)
    {
        i = 3;
    }
    while (i < head && (d[i] == ' ' || d[i] == '\r' || d[i] == '\n' || d[i] == '\t'))
    {
        i++;
    }
    if (i >= head || d[i] != '<')
    {
        return FALSE;
    }
    for (; i + 43 < head; i++)
    {
        if (memcmp(d + i, "urn:schemas-microsoft-com:office:spreadsheet", 44) == 0)
        {
            return TRUE;
        }
    }
    return FALSE;
}

static void parse_clarity_xls(ResBuilder *b, const uint8_t *d, size_t n)
{
    XlsCtx xc;
    wchar_t err[256] = L"";
    EeLoadStatus st;
    ZeroMemory(&xc, sizeof(xc));
    xc.b = b;
    xc.g = (Grid *)calloc(1, sizeof(Grid));
    xc.names = (wchar_t **)calloc(GRID_MAX_COLS, sizeof(wchar_t *));
    xc.cells = (wchar_t **)calloc(GRID_MAX_COLS, sizeof(wchar_t *));
    if (xc.g == NULL || xc.names == NULL || xc.cells == NULL)
    {
        b->oom = TRUE;
    }
    else
    {
        if (is_spreadsheetml(d, n))
        {
            st =
                parse_spreadsheetml(&xc, (const char *)d, n) ? EeLoadStatus_Ok : EeLoadStatus_Error;
            if (st != EeLoadStatus_Ok && !b->oom)
            {
                b->oom = TRUE;
            }
        }
        else
        {
            st = EeXlsx_ReadAllSheetsMem(d, n, xls_sheet, xls_row, &xc, NULL, err, ARRAYSIZE(err));
        }
        if (st != EeLoadStatus_Ok && !b->oom)
        {
            b_fail(b, err[0] ? err : L"The workbook could not be read.");
        }
        else if (!xc.any && !b->oom)
        {
            b_fail(b, L"The workbook holds no Clarity precinct tables.");
        }
        xls_free_names(&xc);
    }
    free(xc.title);
    free(xc.g);
    free(xc.names);
    free(xc.cells);
}

/* -------------------------------------------------------------------------- */
/* Election Explorer results export (long form)                               */
/* -------------------------------------------------------------------------- */

static const char *const k_ExportCols[] = {"Record Type",
                                           "Election",
                                           "Date",
                                           "Contest Order",
                                           "Contest",
                                           "Vote For",
                                           "Choice",
                                           "Party",
                                           "Precinct",
                                           "Vote Type",
                                           "Votes"};
enum
{
    XC_TYPE,
    XC_ELECTION,
    XC_DATE,
    XC_ORDER,
    XC_CONTEST,
    XC_VOTEFOR,
    XC_CHOICE,
    XC_PARTY,
    XC_PRECINCT,
    XC_VT,
    XC_VOTES,
    XC_COUNT
};

typedef struct OutBuf
{
    char *p;
    size_t len, cap;
    BOOL oom;
} OutBuf;

static void ob_put(OutBuf *o, const char *s, size_t n)
{
    if (o->oom)
    {
        return;
    }
    if (!res_grow((void **)&o->p, &o->cap, o->len + n + 1, 1))
    {
        o->oom = TRUE;
        return;
    }
    memcpy(o->p + o->len, s, n);
    o->len += n;
    o->p[o->len] = '\0';
}

/* One field, RFC-4180 quoted when it holds the delimiter, a quote or a line break. */
static void ob_field_a(OutBuf *o, const char *s, char delim)
{
    size_t n = s != NULL ? strlen(s) : 0;
    size_t i;
    BOOL q = FALSE;
    for (i = 0; i < n; i++)
    {
        if (s[i] == delim || s[i] == '"' || s[i] == '\r' || s[i] == '\n')
        {
            q = TRUE;
            break;
        }
    }
    if (!q)
    {
        ob_put(o, s != NULL ? s : "", n);
        return;
    }
    ob_put(o, "\"", 1);
    for (i = 0; i < n; i++)
    {
        if (s[i] == '"')
        {
            ob_put(o, "\"\"", 2);
        }
        else
        {
            ob_put(o, s + i, 1);
        }
    }
    ob_put(o, "\"", 1);
}

static void ob_field_w(OutBuf *o, const wchar_t *w, char delim)
{
    char stack[512];
    char *u = stack;
    int n;
    if (w == NULL || w[0] == L'\0')
    {
        return;
    }
    n = WideCharToMultiByte(CP_UTF8, 0, w, -1, NULL, 0, NULL, NULL);
    if (n <= 0)
    {
        return;
    }
    if ((size_t)n > sizeof(stack))
    {
        u = (char *)malloc((size_t)n);
        if (u == NULL)
        {
            o->oom = TRUE;
            return;
        }
    }
    WideCharToMultiByte(CP_UTF8, 0, w, -1, u, n, NULL, NULL);
    ob_field_a(o, u, delim);
    if (u != stack)
    {
        free(u);
    }
}

/* Fields of one export record (wide strings; NULL = blank). */
typedef struct XRec
{
    const wchar_t *f[XC_COUNT];
    int64_t votes;
    BOOL has_votes;
    uint32_t order; /* 0 = blank */
    uint32_t vote_for;
} XRec;

static void ob_record(OutBuf *o, const EeResults *r, const XRec *x, char delim)
{
    char num[32];
    int k;
    for (k = 0; k < XC_COUNT; k++)
    {
        if (k > 0)
        {
            ob_put(o, &delim, 1);
        }
        switch (k)
        {
            case XC_ELECTION:
                ob_field_w(o, r->election_name, delim);
                break;
            case XC_DATE:
                ob_field_w(o, r->election_date, delim);
                break;
            case XC_ORDER:
                if (x->order > 0)
                {
                    StringCchPrintfA(num, sizeof(num), "%u", x->order);
                    ob_put(o, num, strlen(num));
                }
                break;
            case XC_VOTEFOR:
                if (x->vote_for > 0)
                {
                    StringCchPrintfA(num, sizeof(num), "%u", x->vote_for);
                    ob_put(o, num, strlen(num));
                }
                break;
            case XC_VOTES:
                if (x->has_votes)
                {
                    StringCchPrintfA(num, sizeof(num), "%lld", (long long)x->votes);
                    ob_put(o, num, strlen(num));
                }
                else
                {
                    ob_field_w(o, x->f[XC_VOTES], delim);
                }
                break;
            default:
                ob_field_w(o, x->f[k], delim);
                break;
        }
    }
    ob_put(o, "\r\n", 2);
}

static void xr_init(XRec *x, const wchar_t *type)
{
    ZeroMemory(x, sizeof(*x));
    x->f[XC_TYPE] = type;
}

static void xr_votes(XRec *x, int64_t v)
{
    if (v != EE_RES_UNKNOWN)
    {
        x->votes = v;
        x->has_votes = TRUE;
    }
}

BOOL EeResults_FormatDetailUtf8(const EeResults *r,
                                char delim,
                                const uint8_t *precinct_mask,
                                const uint8_t *vt_mask,
                                const uint8_t *contest_mask,
                                char **out,
                                size_t *out_len)
{
    OutBuf o = {0};
    XRec x;
    uint32_t nvt = EE_RESULTS_NVT(r);
    int64_t *tot = NULL, *ovr = NULL, *und = NULL;
    BOOL masked = precinct_mask != NULL || vt_mask != NULL;
    uint32_t c, k, p, v;

    *out = NULL;
    *out_len = 0;
    tot = (int64_t *)calloc((size_t)r->nchoices + 1, sizeof(int64_t));
    ovr = (int64_t *)calloc((size_t)r->ncontests + 1, sizeof(int64_t));
    und = (int64_t *)calloc((size_t)r->ncontests + 1, sizeof(int64_t));
    if (tot == NULL || ovr == NULL || und == NULL)
    {
        goto fail;
    }
    EeResults_Tabulate(r, precinct_mask, vt_mask, tot, NULL, ovr, und);

    for (k = 0; k < XC_COUNT; k++)
    {
        if (k > 0)
        {
            ob_put(&o, &delim, 1);
        }
        ob_field_a(&o, k_ExportCols[k], delim);
    }
    ob_put(&o, "\r\n", 2);

    if (r->region != NULL)
    {
        xr_init(&x, L"Info");
        x.f[XC_CONTEST] = L"Region";
        x.f[XC_CHOICE] = r->region;
        ob_record(&o, r, &x, delim);
    }
    if (r->timestamp != NULL)
    {
        xr_init(&x, L"Info");
        x.f[XC_CONTEST] = L"Timestamp";
        x.f[XC_CHOICE] = r->timestamp;
        ob_record(&o, r, &x, delim);
    }
    for (v = 0; v < r->nvt; v++)
    {
        if (vt_mask == NULL || vt_mask[v])
        {
            xr_init(&x, L"Vote Type");
            x.f[XC_VT] = r->vote_types[v];
            ob_record(&o, r, &x, delim);
        }
    }
    /* Turnout: the overall figures (unfiltered only), then each precinct. */
    if (!masked)
    {
        xr_init(&x, L"Registered Voters");
        xr_votes(&x, r->registered_total);
        ob_record(&o, r, &x, delim);
        xr_init(&x, L"Ballots Cast");
        xr_votes(&x, r->ballots_total);
        ob_record(&o, r, &x, delim);
    }
    for (p = 0; p < r->nprecincts; p++)
    {
        if (precinct_mask != NULL && !precinct_mask[p])
        {
            continue;
        }
        xr_init(&x, L"Registered Voters");
        x.f[XC_PRECINCT] = r->precincts[p].name;
        xr_votes(&x, r->precincts[p].registered);
        ob_record(&o, r, &x, delim);
        if (vt_mask == NULL)
        {
            xr_init(&x, L"Ballots Cast");
            x.f[XC_PRECINCT] = r->precincts[p].name;
            xr_votes(&x, r->precincts[p].ballots);
            ob_record(&o, r, &x, delim);
        }
        if (r->prec_ballots_vt != NULL)
        {
            for (v = 0; v < r->nvt; v++)
            {
                if (vt_mask == NULL || vt_mask[v])
                {
                    xr_init(&x, L"Ballots Cast");
                    x.f[XC_PRECINCT] = r->precincts[p].name;
                    x.f[XC_VT] = r->vote_types[v];
                    xr_votes(&x, r->prec_ballots_vt[(size_t)p * r->nvt + v]);
                    ob_record(&o, r, &x, delim);
                }
            }
        }
    }

    for (c = 0; c < r->ncontests; c++)
    {
        const EeResultsContest *ct = &r->contests[c];
        if (contest_mask != NULL && !contest_mask[c])
        {
            continue;
        }
        xr_init(&x, L"Contest");
        x.order = c + 1;
        x.f[XC_CONTEST] = ct->title;
        x.vote_for = ct->vote_for;
        x.f[XC_PARTY] = ct->party;
        ob_record(&o, r, &x, delim);
        if (ct->is_question >= 0)
        {
            xr_init(&x, L"Contest Is Question");
            x.order = c + 1;
            x.f[XC_CONTEST] = ct->title;
            xr_votes(&x, ct->is_question);
            ob_record(&o, r, &x, delim);
        }
        if (!masked)
        {
            static const wchar_t *const k_fig[] = {L"Contest Registered Voters",
                                                   L"Contest Ballots Cast",
                                                   L"Contest Precincts",
                                                   L"Contest Precincts Reporting"};
            int64_t vals[4];
            int f;
            vals[0] = ct->registered;
            vals[1] = ct->ballots;
            vals[2] = ct->precincts_total;
            vals[3] = ct->precincts_reporting;
            for (f = 0; f < 4; f++)
            {
                if (vals[f] != EE_RES_UNKNOWN)
                {
                    xr_init(&x, k_fig[f]);
                    x.order = c + 1;
                    x.f[XC_CONTEST] = ct->title;
                    xr_votes(&x, vals[f]);
                    ob_record(&o, r, &x, delim);
                }
            }
        }
        for (k = 0; k < ct->nchoices; k++)
        {
            const EeResultsChoice *ch = &r->choices[ct->first_choice + k];
            xr_init(&x, L"Choice");
            x.order = c + 1;
            x.f[XC_CONTEST] = ct->title;
            x.vote_for = ct->vote_for;
            x.f[XC_CHOICE] = ch->name;
            x.f[XC_PARTY] = ch->party;
            xr_votes(&x, tot[ct->first_choice + k]);
            ob_record(&o, r, &x, delim);
            for (p = 0; p < ct->npre && ct->counts != NULL; p++)
            {
                if (precinct_mask != NULL && !precinct_mask[ct->pre[p]])
                {
                    continue;
                }
                for (v = 0; v < nvt; v++)
                {
                    if (r->nvt > 0 && vt_mask != NULL && !vt_mask[v])
                    {
                        continue;
                    }
                    xr_init(&x, L"Choice");
                    x.order = c + 1;
                    x.f[XC_CONTEST] = ct->title;
                    x.vote_for = ct->vote_for;
                    x.f[XC_CHOICE] = ch->name;
                    x.f[XC_PARTY] = ch->party;
                    x.f[XC_PRECINCT] = r->precincts[ct->pre[p]].name;
                    x.f[XC_VT] = r->nvt > 0 ? r->vote_types[v] : NULL;
                    if (ct->protected_cells != NULL &&
                        ct->protected_cells[((size_t)k * ct->npre + p) * nvt + v])
                    {
                        x.f[XC_VOTES] = L"protected";
                    }
                    else
                    {
                        xr_votes(&x, ct->counts[((size_t)k * ct->npre + p) * nvt + v]);
                    }
                    ob_record(&o, r, &x, delim);
                }
            }
        }
        if (ct->has_over_under)
        {
            int side;
            for (side = 0; side < 2; side++)
            {
                const int32_t *arr = side == 0 ? ct->over : ct->under;
                xr_init(&x, side == 0 ? L"Over Votes" : L"Under Votes");
                x.order = c + 1;
                x.f[XC_CONTEST] = ct->title;
                xr_votes(&x, side == 0 ? ovr[c] : und[c]);
                ob_record(&o, r, &x, delim);
                for (p = 0; p < ct->npre && arr != NULL && vt_mask == NULL; p++)
                {
                    if (precinct_mask != NULL && !precinct_mask[ct->pre[p]])
                    {
                        continue;
                    }
                    xr_init(&x, side == 0 ? L"Over Votes" : L"Under Votes");
                    x.order = c + 1;
                    x.f[XC_CONTEST] = ct->title;
                    x.f[XC_PRECINCT] = r->precincts[ct->pre[p]].name;
                    xr_votes(&x, arr[p]);
                    ob_record(&o, r, &x, delim);
                }
            }
        }
    }
    if (o.oom)
    {
        goto fail;
    }
    free(tot);
    free(ovr);
    free(und);
    if (o.p == NULL)
    {
        ob_put(&o, "", 0);
    }
    *out = o.p;
    *out_len = o.len;
    return TRUE;

fail:
    free(tot);
    free(ovr);
    free(und);
    free(o.p);
    return FALSE;
}

typedef struct ExpCtx
{
    ResBuilder *b;
    BOOL header_done;
    int col[XC_COUNT];
    int64_t contest; /* current contest index, -1 none */
    int64_t choice;  /* current choice (local), -1 none */
} ExpCtx;

static BOOL exp_sink(void *ctx, const char *const *cells, uint32_t n)
{
    ExpCtx *ec = (ExpCtx *)ctx;
    ResBuilder *b = ec->b;
    EeResults *r = b->r;
    wchar_t *f[XC_COUNT];
    int64_t votes = EE_RES_UNKNOWN;
    const wchar_t *type;
    int k;

    if (!ec->header_done)
    {
        uint32_t i;
        if (n == 0)
        {
            return TRUE;
        }
        for (k = 0; k < XC_COUNT; k++)
        {
            ec->col[k] = -1;
            for (i = 0; i < n; i++)
            {
                if (_stricmp(cells[i], k_ExportCols[k]) == 0)
                {
                    ec->col[k] = (int)i;
                    break;
                }
            }
        }
        if (ec->col[XC_TYPE] < 0 || ec->col[XC_VOTES] < 0 || ec->col[XC_CONTEST] < 0)
        {
            b_fail(b, L"The results export's header is missing Record Type, Contest or Votes.");
            return FALSE;
        }
        ec->header_done = TRUE;
        return TRUE;
    }
    for (k = 0; k < XC_COUNT; k++)
    {
        const char *s = cell_at(cells, n, ec->col[k]);
        f[k] = u8dup(s != NULL ? s : "", -1);
        if (f[k] == NULL)
        {
            b->oom = TRUE;
            for (--k; k >= 0; k--)
            {
                free(f[k]);
            }
            return FALSE;
        }
        wtrim(f[k]);
    }
    type = f[XC_TYPE];
    if (f[XC_VOTES][0] != L'\0' && !parse_i64w(f[XC_VOTES], &votes))
    {
        votes = EE_RES_UNKNOWN;
    }
    if (r->election_name == NULL && f[XC_ELECTION][0] != L'\0')
    {
        r->election_name = wdup(f[XC_ELECTION]);
    }
    if (r->election_date == NULL && f[XC_DATE][0] != L'\0')
    {
        r->election_date = wdup(f[XC_DATE]);
    }

    if (wieq(type, L"Info"))
    {
        if (wieq(f[XC_CONTEST], L"Region"))
        {
            free(r->region);
            r->region = wdup(f[XC_CHOICE]);
        }
        else if (wieq(f[XC_CONTEST], L"Timestamp"))
        {
            free(r->timestamp);
            r->timestamp = wdup(f[XC_CHOICE]);
        }
    }
    else if (wieq(type, L"Vote Type"))
    {
        b_vt(b, f[XC_VT]);
    }
    else if (wieq(type, L"Registered Voters"))
    {
        if (f[XC_PRECINCT][0] == L'\0')
        {
            r->registered_total = votes;
        }
        else
        {
            uint32_t pi = b_pre(b, f[XC_PRECINCT]);
            if (!b->oom)
            {
                r->precincts[pi].registered = votes;
            }
        }
    }
    else if (wieq(type, L"Ballots Cast"))
    {
        if (f[XC_PRECINCT][0] == L'\0')
        {
            if (f[XC_VT][0] == L'\0')
            {
                r->ballots_total = votes;
            }
        }
        else
        {
            uint32_t pi = b_pre(b, f[XC_PRECINCT]);
            if (b->oom)
            {
            }
            else if (f[XC_VT][0] == L'\0')
            {
                r->precincts[pi].ballots = votes;
            }
            else if (votes != EE_RES_UNKNOWN)
            {
                b_turnout_vt(b, pi, b_vt(b, f[XC_VT]), votes);
            }
        }
    }
    else if (wieq(type, L"Contest"))
    {
        int64_t vf = 0;
        uint32_t ci;
        parse_i64w(f[XC_VOTEFOR], &vf);
        ci = b_contest(b, f[XC_CONTEST], vf > 0 ? (uint32_t)vf : 0, -1);
        if (!b->oom && f[XC_PARTY][0] != L'\0')
        {
            r->contests[ci].party = wdup(f[XC_PARTY]);
        }
        ec->contest = ci;
        ec->choice = -1;
    }
    else if (ec->contest >= 0 && ec->contest < r->ncontests)
    {
        EeResultsContest *ct = &r->contests[ec->contest];
        if (wieq(type, L"Contest Is Question"))
            ct->is_question = votes == 1 ? 1 : 0;
        else if (wieq(type, L"Contest Registered Voters"))
            ct->registered = votes;
        else if (wieq(type, L"Contest Ballots Cast"))
            ct->ballots = votes;
        else if (wieq(type, L"Contest Precincts"))
            ct->precincts_total = votes == EE_RES_UNKNOWN ? EE_RES_UNKNOWN : clamp32(votes);
        else if (wieq(type, L"Contest Precincts Reporting"))
            ct->precincts_reporting = votes == EE_RES_UNKNOWN ? EE_RES_UNKNOWN : clamp32(votes);
        else if (wieq(type, L"Choice"))
        {
            if (f[XC_PRECINCT][0] == L'\0' && f[XC_VT][0] == L'\0')
            {
                ec->choice = b_choice(b, f[XC_CHOICE], f[XC_PARTY], votes);
            }
            else if (ec->choice >= 0 && f[XC_PRECINCT][0] != L'\0' &&
                     (votes != EE_RES_UNKNOWN || wieq(f[XC_VOTES], L"protected")))
            {
                if (votes == EE_RES_UNKNOWN)
                {
                    votes = RES_PROTECTED;
                }
                uint32_t pi = b_pre(b, f[XC_PRECINCT]);
                uint32_t vi = f[XC_VT][0] != L'\0' ? b_vt(b, f[XC_VT]) : 0;
                b_count(b, (uint32_t)ec->contest, (uint32_t)ec->choice, pi, vi, votes);
            }
        }
        else if (wieq(type, L"Over Votes") || wieq(type, L"Under Votes"))
        {
            BOOL over = wieq(type, L"Over Votes");
            ct->has_over_under = TRUE;
            if (f[XC_PRECINCT][0] == L'\0')
            {
                if (over)
                    ct->over_total = votes; /* blank = withheld (unknown) */
                else
                    ct->under_total = votes;
            }
            else if (votes != EE_RES_UNKNOWN)
            {
                b_count(b,
                        (uint32_t)ec->contest,
                        over ? RES_OVER : RES_UNDER,
                        b_pre(b, f[XC_PRECINCT]),
                        0,
                        votes);
            }
        }
    }
    for (k = 0; k < XC_COUNT; k++)
    {
        free(f[k]);
    }
    return !b->oom;
}

static void parse_ee_export(ResBuilder *b, const uint8_t *d, size_t n, const wchar_t *name)
{
    ExpCtx ec;
    wchar_t err[256] = L"";
    EeLoadStatus st;
    size_t i, tabs = 0, commas = 0;
    ZeroMemory(&ec, sizeof(ec));
    ec.b = b;
    ec.contest = -1;
    ec.choice = -1;
    /* The delimiter comes from the header line, not the extension (a renamed file). */
    for (i = 0; i < n && d[i] != '\n'; i++)
    {
        tabs += d[i] == '\t';
        commas += d[i] == ',';
    }
    (void)name;
    st = EeCsv_ReadSheetMem(d,
                            n,
                            tabs > commas ? L"export.tsv" : L"export.csv",
                            exp_sink,
                            &ec,
                            NULL,
                            NULL,
                            NULL,
                            err,
                            ARRAYSIZE(err));
    if (st != EeLoadStatus_Ok && !b->bad && !b->oom)
    {
        b_fail(b, err[0] ? err : L"The results export could not be read.");
    }
    else if (b->r->ncontests == 0 && !b->bad && !b->oom)
    {
        b_fail(b, L"The results export holds no contests.");
    }
}

/* --- Election Explorer "displayed view" export ---------------------------- */

#define VIEW_MAX_VT 256

typedef struct ViewCtx
{
    ResBuilder *b;
    BOOL header_done;
    int col_contest, col_votefor, col_choice, col_party, col_precinct, col_total, col_pct;
    int vt_col[VIEW_MAX_VT];
    uint32_t vt_idx[VIEW_MAX_VT];
    int nvt;
    wchar_t *cur_title; /* current contest's title */
    double pct_sum;     /* totals view: percentages so far in the contest */
    wchar_t *cur_pre;   /* precinct view: the precinct of the rows so far */
    wchar_t **seen;     /* precincts already finished in the current contest */
    uint32_t nseen;
    size_t seen_cap;
    uint32_t pre_rows; /* rows of the current precinct */
} ViewCtx;

static void view_reset_contest(ViewCtx *vc)
{
    uint32_t i;
    for (i = 0; i < vc->nseen; i++)
    {
        free(vc->seen[i]);
    }
    vc->nseen = 0;
    free(vc->cur_pre);
    vc->cur_pre = NULL;
    vc->pct_sum = 0.0;
    vc->pre_rows = 0;
}

/* Local index of choice @p name in the last contest, or UINT32_MAX. */
static uint32_t view_find_choice(const EeResults *r, const wchar_t *name)
{
    const EeResultsContest *c;
    uint32_t k;
    if (r->ncontests == 0)
    {
        return UINT32_MAX;
    }
    c = &r->contests[r->ncontests - 1];
    for (k = 0; k < c->nchoices; k++)
    {
        if (wcscmp(r->choices[c->first_choice + k].name, name) == 0)
        {
            return k;
        }
    }
    return UINT32_MAX;
}

static BOOL view_header(ViewCtx *vc, const char *const *cells, uint32_t n)
{
    uint32_t i;
    int after = -1; /* vote type columns lie between Party/Precinct and Total Votes */
    vc->col_contest = vc->col_votefor = vc->col_choice = vc->col_party = -1;
    vc->col_precinct = vc->col_total = vc->col_pct = -1;
    for (i = 0; i < n; i++)
    {
        const char *c = cells[i];
        if (_stricmp(c, "Contest") == 0)
            vc->col_contest = (int)i;
        else if (_stricmp(c, "Vote For") == 0)
            vc->col_votefor = (int)i;
        else if (_stricmp(c, "Choice") == 0)
            vc->col_choice = (int)i;
        else if (_stricmp(c, "Party") == 0)
            vc->col_party = (int)i;
        else if (_stricmp(c, "Precinct") == 0)
            vc->col_precinct = (int)i;
        else if (_stricmp(c, "Total Votes") == 0)
            vc->col_total = (int)i;
        else if (_stricmp(c, "Percent") == 0)
            vc->col_pct = (int)i;
    }
    if (vc->col_contest < 0 || vc->col_choice < 0 || vc->col_total < 0)
    {
        return FALSE;
    }
    after = vc->col_precinct >= 0 ? vc->col_precinct : vc->col_party;
    if (after < vc->col_choice)
    {
        after = vc->col_choice;
    }
    vc->nvt = 0;
    for (i = (uint32_t)after + 1; (int)i < vc->col_total && vc->nvt < VIEW_MAX_VT; i++)
    {
        wchar_t *w = u8dup(cells[i], -1);
        if (w == NULL)
        {
            vc->b->oom = TRUE;
            return FALSE;
        }
        vc->vt_col[vc->nvt] = (int)i;
        vc->vt_idx[vc->nvt] = b_vt(vc->b, w);
        vc->nvt++;
        free(w);
    }
    return TRUE;
}

/* A count cell: a number, "protected" (precinct view) or blank / "withheld" (unknown). */
static int64_t view_count(const char *const *cells, uint32_t n, int col)
{
    const char *s = cell_at(cells, n, col);
    int64_t v;
    if (s == NULL)
    {
        return EE_RES_UNKNOWN;
    }
    if (_stricmp(s, "protected") == 0)
    {
        return RES_PROTECTED;
    }
    if (!parse_i64a(s, strlen(s), &v))
    {
        return EE_RES_UNKNOWN;
    }
    return v;
}

static BOOL view_sink(void *ctx, const char *const *cells, uint32_t n)
{
    ViewCtx *vc = (ViewCtx *)ctx;
    ResBuilder *b = vc->b;
    EeResults *r = b->r;
    wchar_t *title = NULL, *choice = NULL, *party = NULL, *pre = NULL;
    BOOL fresh, special_over, special_under;
    double pct;
    int64_t total;
    int k;

    if (!vc->header_done)
    {
        if (n == 0)
        {
            return TRUE;
        }
        if (!view_header(vc, cells, n))
        {
            if (!b->oom)
            {
                b_fail(b, L"The export's header has no Contest, Choice or Total Votes column.");
            }
            return FALSE;
        }
        vc->header_done = TRUE;
        return TRUE;
    }
    if (cell_at(cells, n, vc->col_contest) == NULL || cell_at(cells, n, vc->col_contest)[0] == '\0')
    {
        return TRUE;
    }
    title = u8dup(cell_at(cells, n, vc->col_contest), -1);
    choice =
        u8dup(cell_at(cells, n, vc->col_choice) != NULL ? cell_at(cells, n, vc->col_choice) : "",
              -1);
    party =
        u8dup(cell_at(cells, n, vc->col_party) != NULL ? cell_at(cells, n, vc->col_party) : "", -1);
    if (vc->col_precinct >= 0 && cell_at(cells, n, vc->col_precinct) != NULL)
    {
        pre = u8dup(cell_at(cells, n, vc->col_precinct), -1);
    }
    if (title == NULL || choice == NULL || party == NULL)
    {
        b->oom = TRUE;
        goto done;
    }
    wtrim(title);
    wtrim(choice);
    wtrim(party);
    if (pre != NULL)
    {
        wtrim(pre);
        if (pre[0] == L'\0' || wcscmp(pre, L"(all)") == 0)
        {
            free(pre);
            pre = NULL; /* a contest without precinct detail */
        }
    }
    special_over = party[0] == L'\0' && wieq(choice, L"Over Votes");
    special_under = party[0] == L'\0' && wieq(choice, L"Under Votes");
    pct = parse_pct(cell_at(cells, n, vc->col_pct));
    total = view_count(cells, n, vc->col_total);

    /* A new contest: another title, or (for back-to-back contests with one title) a choice
     * repeating in the precinct, a precinct coming back, or the percentages passing 100. */
    fresh = vc->cur_title == NULL || wcscmp(vc->cur_title, title) != 0;
    if (!fresh)
    {
        if (pre != NULL)
        {
            if (vc->cur_pre == NULL || wcscmp(vc->cur_pre, pre) != 0)
            {
                uint32_t i;
                for (i = 0; i < vc->nseen && !fresh; i++)
                {
                    fresh = wcscmp(vc->seen[i], pre) == 0;
                }
                if (!fresh && vc->cur_pre != NULL)
                {
                    if (res_grow((void **)&vc->seen,
                                 &vc->seen_cap,
                                 (size_t)vc->nseen + 1,
                                 sizeof(wchar_t *)))
                    {
                        vc->seen[vc->nseen++] = vc->cur_pre;
                        vc->cur_pre = NULL;
                    }
                }
                vc->pct_sum = 0.0;
            }
            else if (!special_over && !special_under && view_find_choice(r, choice) != UINT32_MAX)
            {
                /* the choice again in the same precinct: the same name's next contest, unless
                 * this precinct has not listed it yet */
                fresh = vc->pre_rows >= r->contests[r->ncontests - 1].nchoices;
            }
        }
        else if (!special_over && !special_under)
        {
            fresh = view_find_choice(r, choice) != UINT32_MAX ||
                    (vc->col_pct >= 0 && pct > 0.0 &&
                     vc->pct_sum + pct >
                         100.0 + 0.01 + 0.006 * (double)r->contests[r->ncontests - 1].nchoices);
        }
    }
    if (fresh)
    {
        int64_t vf = 0;
        const char *vfs = cell_at(cells, n, vc->col_votefor);
        if (vfs != NULL)
        {
            parse_i64a(vfs, strlen(vfs), &vf);
        }
        b_contest(b, title, vf > 0 ? (uint32_t)vf : 0, -1);
        free(vc->cur_title);
        vc->cur_title = title;
        title = NULL;
        view_reset_contest(vc);
    }
    if (pre != NULL && vc->cur_pre == NULL)
    {
        vc->cur_pre = wdup(pre);
        vc->pre_rows = 0;
    }
    if (b->oom || r->ncontests == 0)
    {
        goto done;
    }
    if (special_over || special_under)
    {
        EeResultsContest *ct = &r->contests[r->ncontests - 1];
        ct->has_over_under = TRUE;
        if (pre == NULL)
        {
            if (special_over)
                ct->over_total = total; /* blank = withheld (unknown) */
            else
                ct->under_total = total;
        }
        else if (total != EE_RES_UNKNOWN)
        {
            b_count(b,
                    r->ncontests - 1,
                    special_over ? RES_OVER : RES_UNDER,
                    b_pre(b, pre),
                    0,
                    total);
        }
        goto done;
    }
    {
        uint32_t ci = view_find_choice(r, choice);
        if (ci == UINT32_MAX)
        {
            ci = b_choice(b,
                          choice,
                          party,
                          pre != NULL ? EE_RES_UNKNOWN
                                      : (total == RES_PROTECTED ? EE_RES_UNKNOWN : total));
        }
        vc->pct_sum += pct;
        if (pre != NULL)
        {
            uint32_t pi = b_pre(b, pre);
            vc->pre_rows++;
            if (vc->nvt > 0)
            {
                for (k = 0; k < vc->nvt; k++)
                {
                    int64_t v = view_count(cells, n, vc->vt_col[k]);
                    if (v != EE_RES_UNKNOWN)
                    {
                        b_count(b, r->ncontests - 1, ci, pi, vc->vt_idx[k], v);
                    }
                }
            }
            else if (total != EE_RES_UNKNOWN)
            {
                b_count(b, r->ncontests - 1, ci, pi, 0, total);
            }
        }
    }
done:
    free(title);
    free(choice);
    free(party);
    free(pre);
    return !b->oom;
}

static void parse_ee_view(ResBuilder *b, const uint8_t *d, size_t n)
{
    ViewCtx vc;
    wchar_t err[256] = L"";
    EeLoadStatus st;
    size_t i, tabs = 0, commas = 0;
    ZeroMemory(&vc, sizeof(vc));
    vc.b = b;
    for (i = 0; i < n && d[i] != '\n'; i++)
    {
        tabs += d[i] == '\t';
        commas += d[i] == ',';
    }
    st = EeCsv_ReadSheetMem(d,
                            n,
                            tabs > commas ? L"view.tsv" : L"view.csv",
                            view_sink,
                            &vc,
                            NULL,
                            NULL,
                            NULL,
                            err,
                            ARRAYSIZE(err));
    view_reset_contest(&vc);
    free(vc.seen);
    free(vc.cur_title);
    if (st != EeLoadStatus_Ok && !b->bad && !b->oom)
    {
        b_fail(b, err[0] ? err : L"The results export could not be read.");
    }
    else if (b->r->ncontests == 0 && !b->bad && !b->oom)
    {
        b_fail(b, L"The results export holds no contests.");
    }
}

/* -------------------------------------------------------------------------- */
/* Format detection and single-file loading                                  */
/* -------------------------------------------------------------------------- */

/* A file combined into another of the same election and format (combine_split). */
typedef struct ParsedPart
{
    wchar_t *path;
    wchar_t *member;
    uint32_t ncontests, nchoices, nprecincts;
} ParsedPart;

typedef struct Parsed
{
    EeResults r; /* its issues' source: 0 = this file, k = parts[k - 1] */
    wchar_t *path;
    wchar_t *member;
    uint32_t format;
    uint32_t group;
    ParsedPart *parts; /* files of the same election combined into this one */
    uint32_t nparts;
    uint32_t own_contests, own_choices, own_precincts; /* this file's, before combining */
    wchar_t **places; /* the voting places of reports that each cover one (summed into this) */
    uint32_t nplaces;
} Parsed;

/* sniff_format: a PDF, whose report kind (and so its EE_RES_FMT_*) the parser decides */
#define RES_FMT_PDF 0x80000000u

/* Build the results from a report read into the intermediate model (an ES&S, Hart or
 * Dominion report: ee_results_pdf.c, ee_results_dom.c), which is freed. Returns the report's
 * format (EE_RES_FMT_*), with @p dom_summary_fmt for a Dominion Election Summary Report (it
 * comes as XML, XLSX or PDF), or 0 out of memory. */
static uint32_t res_from_rpdf(ResBuilder *b, EeRpdfDoc *pdoc, uint32_t dom_summary_fmt)
{
    EeResults *r = b->r;
    EeRpdfDoc doc = *pdoc;
    uint32_t *vtmap = NULL, *pmap = NULL;
    uint32_t c, k;
    size_t i;
    uint32_t fmt = 0;

    ZeroMemory(pdoc, sizeof(*pdoc));
    vtmap = (uint32_t *)malloc(((size_t)doc.nvt + 1) * sizeof(uint32_t));
    pmap = (uint32_t *)malloc(((size_t)doc.nprecincts + 1) * sizeof(uint32_t));
    if (vtmap == NULL || pmap == NULL)
    {
        b->oom = TRUE;
        goto done;
    }
    r->election_name = doc.election_name != NULL ? wdup_norm(doc.election_name) : NULL;
    r->election_date = doc.election_date != NULL ? wdup(doc.election_date) : NULL;
    r->region = doc.region != NULL ? wdup(doc.region) : NULL;
    r->timestamp = doc.timestamp != NULL ? wdup(doc.timestamp) : NULL;
    for (k = 0; k < doc.nvt; k++)
    {
        vtmap[k] = b_vt(b, doc.vote_types[k]);
    }
    for (k = 0; k < doc.nprecincts; k++)
    {
        pmap[k] = b_pre(b, doc.precincts[k].name);
        if (!b->oom)
        {
            r->precincts[pmap[k]].registered = doc.precincts[k].registered;
            r->precincts[pmap[k]].ballots = doc.precincts[k].ballots;
        }
    }
    for (c = 0; c < doc.ncontests && !b->oom; c++)
    {
        const EeRpdfContest *dc = &doc.contests[c];
        uint32_t ci = b_contest(b, dc->title, dc->vote_for, -1);
        EeResultsContest *ct;
        for (k = 0; k < dc->nchoices; k++)
        {
            b_choice(b, dc->choices[k].name, dc->choices[k].party, dc->choices[k].total);
        }
        if (b->oom)
        {
            break;
        }
        ct = &r->contests[ci];
        ct->ballots = dc->ballots;
        if (dc->has_over_under)
        {
            ct->has_over_under = TRUE;
            ct->over_total = dc->over == EE_RPDF_UNKNOWN ? 0 : dc->over;
            ct->under_total = dc->under == EE_RPDF_UNKNOWN ? 0 : dc->under;
        }
    }
    for (i = 0; i < doc.ncounts && !b->oom; i++)
    {
        const EeRpdfCount *e = &doc.counts[i];
        uint32_t choice = e->choice == EE_RPDF_OVER    ? RES_OVER
                          : e->choice == EE_RPDF_UNDER ? RES_UNDER
                                                       : e->choice;
        b_count(b, e->contest, choice, pmap[e->pre], e->vt == EE_RPDF_NO_VT ? 0 : vtmap[e->vt],
                e->votes == EE_RPDF_PROTECTED ? RES_PROTECTED : e->votes);
    }
    for (i = 0; i < doc.nturnout && !b->oom; i++)
    {
        b_turnout_vt(b, pmap[doc.turnout[i].pre], vtmap[doc.turnout[i].vt], doc.turnout[i].votes);
    }
    r->registered_total = doc.registered_total;
    r->ballots_total = doc.ballots_total;
    if (doc.ballots_vt_total != NULL && r->nvt > 0 && doc.nprecincts == 0)
    {
        /* a summary report's ballots cast by vote type */
        BOOL all = TRUE;
        for (k = 0; k < doc.nvt; k++)
        {
            all = all && doc.ballots_vt_total[k] != EE_RPDF_UNKNOWN;
        }
        if (all)
        {
            r->ballots_vt = (int64_t *)calloc(r->nvt, sizeof(int64_t));
            if (r->ballots_vt == NULL)
            {
                b->oom = TRUE;
                goto done;
            }
            for (k = 0; k < doc.nvt; k++)
            {
                r->ballots_vt[vtmap[k]] = doc.ballots_vt_total[k];
            }
        }
    }
    for (k = 0; k < doc.nnotes; k++)
    {
        b_issue(b, doc.notes[k]);
    }
    switch (doc.kind)
    {
        case EE_RPDF_ESS_PRECINCT:
            fmt = EE_RES_FMT_ESS_PRECINCT;
            break;
        case EE_RPDF_HART_SUMMARY:
            fmt = EE_RES_FMT_HART_SUMMARY;
            break;
        case EE_RPDF_HART_PRECINCT:
            fmt = EE_RES_FMT_HART_PRECINCT;
            break;
        case EE_RPDF_HART_PCT_REPORT:
            fmt = EE_RES_FMT_HART_PCT_REPORT;
            break;
        case EE_RPDF_DOM_SUMMARY:
            fmt = dom_summary_fmt;
            break;
        case EE_RPDF_DOM_SOVC:
            fmt = EE_RES_FMT_DOM_SOVC;
            break;
        case EE_RPDF_SOS_CANVASS:
            fmt = EE_RES_FMT_SOS_CANVASS;
            break;
        default:
            fmt = EE_RES_FMT_ESS_SUMMARY;
            break;
    }

done:
    free(vtmap);
    free(pmap);
    free(b->place);
    b->place = doc.place;
    doc.place = NULL;
    EeRpdf_Free(&doc);
    return b->oom ? 0 : fmt;
}

/* The load in progress on this thread (EeResults_LoadFiles), for a scanned report's pages. */
typedef struct ResLoadCtl
{
    volatile LONG *cancel_flag;
    EeLoadProgressFn progress_fn;
    void *progress_user;
    uint32_t file, nfiles;
} ResLoadCtl;

static __declspec(thread) const ResLoadCtl *t_load;

/* A scanned report's page read by OCR: progress within the file's share, and cancel. */
static BOOL res_pdf_page(uint32_t done, uint32_t total, void *user)
{
    const ResLoadCtl *c = (const ResLoadCtl *)user;
    if (c == NULL)
    {
        return TRUE;
    }
    if (c->cancel_flag != NULL && *c->cancel_flag != 0)
    {
        return FALSE;
    }
    if (c->progress_fn != NULL && total > 0 && c->nfiles > 0)
    {
        EeLoadProgress pr;
        uint64_t part = (uint64_t)c->file * total + done; /* of nfiles * total */
        ZeroMemory(&pr, sizeof(pr));
        pr.percent = (uint32_t)(part * 90u / ((uint64_t)c->nfiles * total));
        pr.bytes_read = c->file;
        pr.bytes_total = c->nfiles;
        return c->progress_fn(&pr, c->progress_user);
    }
    return TRUE;
}

/* A Hart primary report whose heading names no party (Burnet County's 2024 runoff: "Cumulative
 * Report", "Precinct Report", "Canvass Report"): its contests take the party code every candidate
 * carries (the cumulative report's Party column), else the party its file name gives ("...
 * Official Republican Precinct (PDF).pdf"), as a primary's titles do ("REP Sheriff"). */
static void hart_primary_party(EeRpdfDoc *doc, const wchar_t *name)
{
    const wchar_t *code = NULL;
    const wchar_t *leaf = name;
    uint32_t c, k;
    if ((doc->kind != EE_RPDF_HART_SUMMARY && doc->kind != EE_RPDF_HART_PRECINCT &&
         doc->kind != EE_RPDF_HART_PCT_REPORT) ||
        doc->election_name == NULL || wcsistr(doc->election_name, L"PRIMARY") == NULL ||
        wcsistr(doc->election_name, L" Party)") != NULL)
    {
        return;
    }
    for (c = 0; c < doc->ncontests; c++)
    {
        const wchar_t *t = doc->contests[c].title;
        const wchar_t *sp = t != NULL ? wcschr(t, L' ') : NULL;
        if (sp != NULL && known_party_prefix(t, (size_t)(sp - t)))
        {
            return; /* the titles already name it */
        }
        for (k = 0; k < doc->contests[c].nchoices; k++)
        {
            const wchar_t *p = doc->contests[c].choices[k].party;
            if (p == NULL)
            {
                continue;
            }
            if (code != NULL && wcscmp(code, p) != 0)
            {
                return; /* candidates of more than one party: not one party's primary */
            }
            code = p;
        }
    }
    if (code == NULL && name != NULL)
    {
        const wchar_t *p;
        for (p = name; *p != L'\0'; p++)
        {
            if (*p == L'\\' || *p == L'/')
            {
                leaf = p + 1;
            }
        }
        code = wcsistr(leaf, L"Republican") != NULL ? L"REP" : wcsistr(leaf, L"Democrat") != NULL ? L"DEM" : NULL;
    }
    if (code == NULL || !known_party_prefix(code, wcslen(code)))
    {
        return;
    }
    for (c = 0; c < doc->ncontests; c++)
    {
        EeRpdfContest *ct = &doc->contests[c];
        size_t len = (ct->title != NULL ? wcslen(ct->title) : 0) + wcslen(code) + 2;
        wchar_t *t = (wchar_t *)malloc(len * sizeof(wchar_t));
        if (t == NULL)
        {
            return;
        }
        StringCchPrintfW(t, len, L"%s %s", code, ct->title != NULL ? ct->title : L"");
        free(ct->title);
        ct->title = t;
    }
    {
        const wchar_t *pn = wcscmp(code, L"REP") == 0   ? L"Republican Party"
                            : wcscmp(code, L"DEM") == 0 ? L"Democratic Party"
                            : wcscmp(code, L"LIB") == 0 ? L"Libertarian Party"
                                                        : L"Green Party";
        size_t len = wcslen(doc->election_name) + wcslen(pn) + 4;
        wchar_t *e = (wchar_t *)malloc(len * sizeof(wchar_t));
        if (e != NULL)
        {
            StringCchPrintfW(e, len, L"%s (%s)", doc->election_name, pn);
            free(doc->election_name);
            doc->election_name = e;
        }
    }
}

/* A results report PDF (ES&S Electionware, Hart, Dominion; a scanned ES&S report by OCR),
 * read by ee_results_pdf.c. Returns its format (EE_RES_FMT_*), or 0 after b_fail. */
static uint32_t parse_results_pdf(ResBuilder *b, const uint8_t *d, size_t n, const wchar_t *name)
{
    EeRpdfDoc doc;
    wchar_t err[400] = L"";
    if (!EeRpdf_ParseEx(d, n, &doc, res_pdf_page, (void *)t_load, err, ARRAYSIZE(err)))
    {
        b_fail(b, err);
        return 0;
    }
    hart_primary_party(&doc, name);
    return res_from_rpdf(b, &doc, EE_RES_FMT_DOM_SUMMARY_PDF);
}

/* A Dominion Election Summary Report saved as XML or as a workbook (@p fmt). Returns @p fmt,
 * or 0 after b_fail. */
static uint32_t parse_dom_summary(ResBuilder *b, const uint8_t *d, size_t n, uint32_t fmt)
{
    EeRpdfDoc doc;
    wchar_t err[400] = L"";
    BOOL ok = fmt == EE_RES_FMT_DOM_SUMMARY_XML ? EeRdom_ParseSummaryXml(d, n, &doc, err, ARRAYSIZE(err))
                                                : EeRdom_ParseSummaryXlsx(d, n, &doc, err, ARRAYSIZE(err));
    if (!ok)
    {
        b_fail(b, err);
        return 0;
    }
    return res_from_rpdf(b, &doc, fmt);
}

static uint32_t sniff_format(const uint8_t *d, size_t n)
{
    static const uint8_t k_ole[8] = {0xD0, 0xCF, 0x11, 0xE0, 0xA1, 0xB1, 0x1A, 0xE1};
    size_t head = n < 16384 ? n : 16384;
    size_t wn = 0;
    wchar_t *w;
    uint32_t fmt = 0;
    size_t i, lines = 0;
    if (n >= 8 && memcmp(d, k_ole, 8) == 0)
    {
        return EE_RES_FMT_CLARITY_XLS;
    }
    if (EeRpdf_LooksLikePdf(d, n))
    {
        return RES_FMT_PDF;
    }
    if (n >= 4 && d[0] == 'P' && d[1] == 'K' && d[2] == 3 && d[3] == 4)
    {
        return EE_RES_FMT_CLARITY_XLS; /* .xlsx (the caller has ruled out a plain ZIP) */
    }
    w = decode_text(d, head, &wn);
    if (w == NULL)
    {
        return 0;
    }
    for (i = 0; i < wn && is_ws(w[i]); i++)
    {
    }
    if (i < wn && w[i] == L'<')
    {
        if (wcsstr(w, L"<ElectionResult") != NULL)
        {
            fmt = EE_RES_FMT_CLARITY_XML;
        }
        else if (EeRdom_IsSummaryXml(d, head))
        {
            fmt = EE_RES_FMT_DOM_SUMMARY_XML;
        }
        else if (wcsstr(w, L"urn:schemas-microsoft-com:office:spreadsheet") != NULL)
        {
            fmt = EE_RES_FMT_CLARITY_XLS; /* Excel 2003 XML Spreadsheet saved as .xls */
        }
        free(w);
        return fmt;
    }
    /* Look at the first lines: a CSV header, or the TXT's "Precinct  Registered Voters". */
    for (i = 0; i < wn && lines < 60 && fmt == 0; lines++)
    {
        size_t e = i;
        wchar_t save;
        while (e < wn && w[e] != L'\n')
        {
            e++;
        }
        save = w[e < wn ? e : wn];
        w[e < wn ? e : wn] = L'\0';
        if (lines == 0 || fmt == 0)
        {
            const wchar_t *line = w + i;
            if (wcsistr(line, L"contest name") != NULL && wcsistr(line, L"choice name") != NULL)
            {
                fmt = EE_RES_FMT_CLARITY_SUMMARY;
            }
            else if (wcsistr(line, L"Record Type") != NULL &&
                     wcsistr(line, L"Contest Order") != NULL)
            {
                fmt = EE_RES_FMT_EE_EXPORT;
            }
            else if (lines == 0 && wcsistr(line, L"Contest") != NULL &&
                     wcsistr(line, L"Choice") != NULL && wcsistr(line, L"Total Votes") != NULL)
            {
                fmt = EE_RES_FMT_EE_VIEW; /* the results window's displayed-view export */
            }
            else if (lines == 0 && ess_txt_line_ok(line, (e > i && w[e - 1] == L'\r') ? e - i - 1 : e - i))
            {
                fmt = EE_RES_FMT_ESS_TEXT; /* ES&S fixed-width precinct text export */
            }
            else if ((e - i > 47 && wcsncmp(line + 30, L"Registered Voters", 17) == 0) ||
                     (e - i > 42 &&
                      (wcsncmp(line, L"County                        Ballots Cast", 42) == 0 ||
                       wcsncmp(line, L"Precinct                      Ballots Cast", 42) == 0)))
            {
                fmt = EE_RES_FMT_CLARITY_TXT; /* the 30-character grid of detail.txt */
            }
        }
        w[e < wn ? e : wn] = save;
        i = e + 1;
    }
    free(w);
    return fmt;
}

static const wchar_t *format_label(uint32_t fmt)
{
    switch (fmt)
    {
        case EE_RES_FMT_CLARITY_SUMMARY:
            return L"Clarity summary (CSV)";
        case EE_RES_FMT_CLARITY_TXT:
            return L"Clarity detail (TXT)";
        case EE_RES_FMT_CLARITY_XLS:
            return L"Clarity detail (XLS)";
        case EE_RES_FMT_CLARITY_XML:
            return L"Clarity detail (XML)";
        case EE_RES_FMT_EE_EXPORT:
            return L"Election Explorer export";
        case EE_RES_FMT_EE_VIEW:
            return L"Election Explorer export (displayed view)";
        case EE_RES_FMT_ESS_SUMMARY:
            return L"ES&S summary report (PDF)";
        case EE_RES_FMT_ESS_PRECINCT:
            return L"ES&S precinct report (PDF)";
        case EE_RES_FMT_HART_SUMMARY:
            return L"Hart cumulative report (PDF)";
        case EE_RES_FMT_HART_PRECINCT:
            return L"Hart canvass report (PDF)";
        case EE_RES_FMT_HART_PCT_REPORT:
            return L"Hart precinct report (PDF)";
        case EE_RES_FMT_DOM_SUMMARY_XML:
            return L"Dominion summary report (XML)";
        case EE_RES_FMT_DOM_SUMMARY_XLSX:
            return L"Dominion summary report (XLSX)";
        case EE_RES_FMT_DOM_SUMMARY_PDF:
            return L"Dominion summary report (PDF)";
        case EE_RES_FMT_DOM_SOVC:
            return L"Dominion Statement of Votes Cast (PDF)";
        case EE_RES_FMT_SOS_CANVASS:
            return L"Texas SOS canvass report (PDF)";
        case EE_RES_FMT_ESS_TEXT:
            return L"ES&S precinct text export (TXT)";
        default:
            return L"results";
    }
}

/* Parse one in-memory file into @p out. Returns FALSE with a message on failure. */
static BOOL parse_buffer(const uint8_t *d,
                         size_t n,
                         const wchar_t *name,
                         Parsed *out,
                         wchar_t *err,
                         size_t errcch)
{
    ResBuilder b;
    uint32_t fmt = sniff_format(d, n);
    b_init(&b, &out->r);
    out->format = fmt;
    switch (fmt)
    {
        case EE_RES_FMT_CLARITY_SUMMARY:
            parse_clarity_summary(&b, d, n, name);
            break;
        case EE_RES_FMT_CLARITY_XML:
            parse_clarity_xml(&b, (const char *)d, n);
            break;
        case EE_RES_FMT_CLARITY_XLS:
            if (EeRdom_IsSummaryXlsx(d, n))
            {
                out->format = parse_dom_summary(&b, d, n, EE_RES_FMT_DOM_SUMMARY_XLSX);
            }
            else
            {
                parse_clarity_xls(&b, d, n);
            }
            break;
        case EE_RES_FMT_DOM_SUMMARY_XML:
            out->format = parse_dom_summary(&b, d, n, EE_RES_FMT_DOM_SUMMARY_XML);
            break;
        case EE_RES_FMT_EE_EXPORT:
            parse_ee_export(&b, d, n, name);
            break;
        case EE_RES_FMT_EE_VIEW:
            parse_ee_view(&b, d, n);
            break;
        case RES_FMT_PDF:
            out->format = parse_results_pdf(&b, d, n, name);
            break;
        case EE_RES_FMT_CLARITY_TXT:
        case EE_RES_FMT_ESS_TEXT:
        {
            size_t wn = 0;
            wchar_t *w = decode_text(d, n, &wn);
            if (w == NULL)
            {
                b.oom = TRUE;
            }
            else
            {
                if (fmt == EE_RES_FMT_ESS_TEXT)
                {
                    parse_ess_text(&b, w, wn);
                }
                else
                {
                    parse_clarity_txt(&b, w, wn);
                }
                free(w);
            }
            break;
        }
        default:
            b_fail(&b,
                   L"It is not a recognized election results file (Clarity summary.csv, "
                   L"detail.txt, detail.xls, detail.xlsx or detail.xml, an ES&S Electionware, "
                   L"Hart or Dominion results report, an ES&S results text export, or an "
                   L"Election Explorer results export).");
            break;
    }
    if (!b.bad && !b.oom)
    {
        b_finish(&b);
    }
    if (b.oom || b.bad)
    {
        res_set_err(err, errcch, b.oom ? L"Out of memory loading the results." : b.bad_msg);
        b_free(&b);
        EeResults_Clear(&out->r);
        return FALSE;
    }
    if (b.place != NULL)
    {
        out->places = (wchar_t **)malloc(sizeof(wchar_t *));
        if (out->places != NULL)
        {
            out->places[0] = b.place;
            out->nplaces = 1;
            b.place = NULL;
        }
    }
    b_free(&b);
    return TRUE;
}

static BOOL read_whole_file(const wchar_t *path, uint8_t **out, size_t *out_len)
{
    HANDLE h;
    LARGE_INTEGER sz;
    uint8_t *buf;
    size_t total = 0;
    *out = NULL;
    *out_len = 0;
    h = CreateFileW(path,
                    GENERIC_READ,
                    FILE_SHARE_READ | FILE_SHARE_WRITE,
                    NULL,
                    OPEN_EXISTING,
                    FILE_ATTRIBUTE_NORMAL | FILE_FLAG_SEQUENTIAL_SCAN,
                    NULL);
    if (h == INVALID_HANDLE_VALUE)
    {
        return FALSE;
    }
    if (!GetFileSizeEx(h, &sz) || sz.QuadPart < 0 || (uint64_t)sz.QuadPart > RES_MAX_FILE_BYTES)
    {
        CloseHandle(h);
        return FALSE;
    }
    buf = (uint8_t *)malloc((size_t)sz.QuadPart + 1);
    if (buf == NULL)
    {
        CloseHandle(h);
        return FALSE;
    }
    while (total < (size_t)sz.QuadPart)
    {
        DWORD got = 0;
        DWORD want =
            (DWORD)(((size_t)sz.QuadPart - total) > 0x10000000u ? 0x10000000u
                                                                : ((size_t)sz.QuadPart - total));
        if (!ReadFile(h, buf + total, want, &got, NULL) || got == 0)
        {
            break;
        }
        total += got;
    }
    CloseHandle(h);
    if (total != (size_t)sz.QuadPart)
    {
        free(buf);
        return FALSE;
    }
    buf[total] = 0;
    *out = buf;
    *out_len = total;
    return TRUE;
}

/* Is this ZIP an .xlsx workbook rather than an archive of results files? */
static BOOL zip_is_workbook(mz_zip_archive *z)
{
    return mz_zip_reader_locate_file(z, "xl/workbook.xml", NULL, 0) >= 0;
}

typedef struct ParsedList
{
    Parsed *p;
    size_t n, cap;
} ParsedList;

static Parsed *pl_add(ParsedList *pl)
{
    Parsed *p;
    if (!res_grow((void **)&pl->p, &pl->cap, pl->n + 1, sizeof(Parsed)))
    {
        return NULL;
    }
    p = &pl->p[pl->n];
    ZeroMemory(p, sizeof(*p));
    return p;
}

static void parsed_free(Parsed *p)
{
    uint32_t k;
    EeResults_Clear(&p->r);
    free(p->path);
    free(p->member);
    for (k = 0; k < p->nparts; k++)
    {
        free(p->parts[k].path);
        free(p->parts[k].member);
    }
    free(p->parts);
    for (k = 0; k < p->nplaces; k++)
    {
        free(p->places[k]);
    }
    free(p->places);
    p->path = NULL;
    p->member = NULL;
    p->parts = NULL;
    p->nparts = 0;
    p->places = NULL;
    p->nplaces = 0;
}

/* Load @p path (a results file or a ZIP of them) into @p pl. */
static BOOL load_path(const wchar_t *path, ParsedList *pl, wchar_t *err, size_t errcch)
{
    uint8_t *d = NULL;
    size_t n = 0;
    wchar_t msg[MAX_PATH + 400];
    wchar_t perr[300];
    BOOL ok = FALSE;

    if (!read_whole_file(path, &d, &n))
    {
        StringCchPrintfW(msg, ARRAYSIZE(msg), L"Could not read %s.", base_name(path));
        res_set_err(err, errcch, msg);
        return FALSE;
    }
    if (n >= 4 && d[0] == 'P' && d[1] == 'K' && d[2] == 3 && d[3] == 4)
    {
        mz_zip_archive z;
        mz_zip_zero_struct(&z);
        if (!mz_zip_reader_init_mem(&z, d, n, 0))
        {
            StringCchPrintfW(msg, ARRAYSIZE(msg), L"%s is not a valid ZIP file.", base_name(path));
            res_set_err(err, errcch, msg);
            free(d);
            return FALSE;
        }
        if (zip_is_workbook(&z))
        {
            mz_zip_reader_end(&z);
            goto single;
        }
        {
            mz_uint e, cnt = mz_zip_reader_get_num_files(&z);
            size_t found = 0, first_found = 0;
            uint32_t skipped = 0;
            wchar_t skip_first[MAX_PATH + 400] = L"";
            ok = TRUE;
            for (e = 0; e < cnt && ok; e++)
            {
                mz_zip_archive_file_stat st;
                wchar_t wname[MAX_PATH];
                uint8_t *ed;
                size_t elen = 0;
                Parsed *pp;
                if (!mz_zip_reader_file_stat(&z, e, &st) ||
                    mz_zip_reader_is_file_a_directory(&z, e) ||
                    strncmp(st.m_filename, "__MACOSX/", 9) == 0 ||
                    st.m_uncomp_size > RES_MAX_FILE_BYTES)
                {
                    continue;
                }
                if (MultiByteToWideChar(CP_UTF8,
                                        MB_ERR_INVALID_CHARS,
                                        st.m_filename,
                                        -1,
                                        wname,
                                        ARRAYSIZE(wname)) == 0)
                {
                    MultiByteToWideChar(CP_ACP, 0, st.m_filename, -1, wname, ARRAYSIZE(wname));
                }
                ed = (uint8_t *)mz_zip_reader_extract_to_heap(&z, e, &elen, 0);
                if (ed == NULL)
                {
                    StringCchPrintfW(msg,
                                     ARRAYSIZE(msg),
                                     L"Could not extract %s from %s.",
                                     wname,
                                     base_name(path));
                    res_set_err(err, errcch, msg);
                    ok = FALSE;
                    break;
                }
                pp = pl_add(pl);
                if (pp == NULL)
                {
                    mz_free(ed);
                    res_set_err(err, errcch, L"Out of memory loading the results.");
                    ok = FALSE;
                    break;
                }
                if (!parse_buffer(ed, elen, wname, pp, perr, ARRAYSIZE(perr)))
                {
                    /* A county's ZIP can hold other files beside the results (Hart puts
                     * CSV exports next to its PDFs): skip them, with a note. */
                    if (skipped++ == 0)
                    {
                        size_t pl_len = wcslen(perr);
                        if (pl_len > 0 && perr[pl_len - 1] == L'.')
                        {
                            perr[pl_len - 1] = 0; /* the note supplies the full stop */
                        }
                        StringCchPrintfW(skip_first, ARRAYSIZE(skip_first), L"%s: %s", wname, perr);
                    }
                    mz_free(ed);
                    continue;
                }
                mz_free(ed);
                pp->path = wdup(path);
                pp->member = wdup(wname);
                if (found == 0)
                {
                    first_found = pl->n;
                }
                pl->n++;
                found++;
            }
            if (ok && found == 0)
            {
                if (skipped > 0)
                {
                    StringCchPrintfW(msg, ARRAYSIZE(msg), L"%s (%s)", base_name(path), skip_first);
                }
                else
                {
                    StringCchPrintfW(msg,
                                     ARRAYSIZE(msg),
                                     L"%s holds no election results files.",
                                     base_name(path));
                }
                res_set_err(err, errcch, msg);
                ok = FALSE;
            }
            else if (ok && skipped > 0)
            {
                /* the note goes with the first file read from the ZIP */
                EeResults *r0 = &pl->p[first_found].r;
                EeResultsIssue *ni =
                    (EeResultsIssue *)realloc(r0->issues, ((size_t)r0->nissues + 1) * sizeof(EeResultsIssue));
                if (ni != NULL)
                {
                    wchar_t note[MAX_PATH + 600];
                    r0->issues = ni;
                    if (skipped == 1)
                    {
                        StringCchPrintfW(note, ARRAYSIZE(note), L"1 file in %s was not read (%s).", base_name(path),
                                         skip_first);
                    }
                    else
                    {
                        StringCchPrintfW(note, ARRAYSIZE(note), L"%u files in %s were not read; the first: %s.",
                                         skipped, base_name(path), skip_first);
                    }
                    r0->issues[r0->nissues].source = 0;
                    r0->issues[r0->nissues].text = wdup(note);
                    if (r0->issues[r0->nissues].text != NULL)
                    {
                        r0->nissues++;
                    }
                }
            }
        }
        mz_zip_reader_end(&z);
        free(d);
        return ok;
    }
single:
{
    Parsed *pp = pl_add(pl);
    if (pp == NULL)
    {
        res_set_err(err, errcch, L"Out of memory loading the results.");
    }
    else if (!parse_buffer(d, n, base_name(path), pp, perr, ARRAYSIZE(perr)))
    {
        StringCchPrintfW(msg, ARRAYSIZE(msg), L"%s: %s", base_name(path), perr);
        res_set_err(err, errcch, msg);
    }
    else
    {
        pp->path = wdup(path);
        pl->n++;
        ok = TRUE;
    }
}
    free(d);
    return ok;
}

/* -------------------------------------------------------------------------- */
/* Grouping and cross-checking                                                */
/* -------------------------------------------------------------------------- */

typedef struct FlatRow
{
    const wchar_t *contest;
    const wchar_t *choice;
    int64_t total;
    uint32_t ci;  /* contest index */
    uint32_t occ; /* earlier contests with the same title (repeated names in order) */
    BOOL cut;     /* the file shortens titles (ES&S text export): see titles_pair */
} FlatRow;

static FlatRow *flat_rows(const EeResults *r, size_t *out_n)
{
    FlatRow *f = (FlatRow *)malloc(((size_t)r->nchoices + 1) * sizeof(FlatRow));
    uint32_t c, k;
    size_t n = 0;
    if (f == NULL)
    {
        *out_n = 0;
        return NULL;
    }
    for (c = 0; c < r->ncontests; c++)
    {
        const EeResultsContest *ct = &r->contests[c];
        uint32_t occ = 0, e;
        for (e = 0; e < c; e++)
        {
            if (r->contests[e].title != NULL && ct->title != NULL &&
                wcscmp(r->contests[e].title, ct->title) == 0)
            {
                occ++;
            }
        }
        for (k = 0; k < ct->nchoices; k++)
        {
            f[n].contest = ct->title;
            f[n].choice = r->choices[ct->first_choice + k].name;
            f[n].total = r->choices[ct->first_choice + k].total;
            f[n].ci = c;
            f[n].occ = occ;
            f[n].cut = (r->formats & EE_RES_FMT_ESS_TEXT) != 0;
            n++;
        }
    }
    *out_n = n;
    return f;
}

static BOOL cmp_title_extends(const wchar_t *s, const wchar_t *long_t);

/* Could @p s be @p l as a file that shortens titles writes it? ES&S's text export keeps 56
 * characters (Travis G26: "Travis Central Appraisal District, Travis County, Board" is
 * "..., Board of Directors, Place 1"), and drops endings the results keep ("City of Austin
 * Proposition C" is "... - Full Purpose" and "... - Limited Purpose"; "Travis County ESD
 * No. 4 Proposition A" is "... (Existing)" and "... (To Be Annexed)"). Both files list the
 * contests in the same order, so the in-order alignment pairs the repeats correctly. */
static BOOL title_shortens(const wchar_t *s, const wchar_t *l)
{
    size_t ns;
    if (s == NULL || l == NULL)
    {
        return FALSE;
    }
    ns = wcslen(s);
    if (ns >= ESS_TXT_NAME_LEN - 1 && wcslen(l) > ns && wcsncmp(s, l, ns) == 0)
    {
        return TRUE;
    }
    return cmp_title_extends(s, l);
}

/* Contest titles of two files that name the same contest; @p a_cut / @p b_cut say a file
 * shortens its titles (FlatRow.cut). */
static BOOL titles_pair(const wchar_t *a, BOOL a_cut, const wchar_t *b, BOOL b_cut)
{
    return EeResults_NamesMatch(a, b) || (a_cut && title_shortens(a, b)) ||
           (b_cut && title_shortens(b, a));
}

static BOOL rows_match(const FlatRow *a, const FlatRow *b)
{
    return titles_pair(a->contest, a->cut, b->contest, b->cut) &&
           EeResults_NamesMatch(a->choice, b->choice);
}

/* TRUE when at least half of the contests of the shorter list have a title in the other. */
static BOOL titles_overlap(const FlatRow *a, size_t na, const FlatRow *b, size_t nb)
{
    size_t ca = 0, cb = 0, common = 0, i, j;
    for (j = 0; j < nb; j++)
    {
        cb += (j == 0 || b[j].ci != b[j - 1].ci);
    }
    for (i = 0; i < na; i++)
    {
        if (i > 0 && a[i].ci == a[i - 1].ci)
        {
            continue;
        }
        ca++;
        for (j = 0; j < nb; j++)
        {
            if ((j == 0 || b[j].ci != b[j - 1].ci) && EeResults_NamesMatch(a[i].contest, b[j].contest))
            {
                common++;
                break;
            }
        }
    }
    return common * 2 >= (ca < cb ? ca : cb) && common > 0;
}

/* Align two flat row lists (in order, tolerating insertions on either side). pair[i] =
 * index in b matched to a[i], or SIZE_MAX. Returns the number of matched rows. */
static size_t align_rows(const FlatRow *a, size_t na, const FlatRow *b, size_t nb, size_t *pair)
{
    size_t i = 0, j = 0, matched = 0;
    size_t k;
    for (k = 0; k < na; k++)
    {
        pair[k] = SIZE_MAX;
    }
    while (i < na && j < nb)
    {
        size_t la, lb;
        if (rows_match(&a[i], &b[j]))
        {
            pair[i++] = j++;
            matched++;
            continue;
        }
        /* Look ahead on each side for the nearer resynchronization point. */
        for (la = 1; la <= 64 && i + la < na; la++)
        {
            if (rows_match(&a[i + la], &b[j]))
            {
                break;
            }
        }
        for (lb = 1; lb <= 64 && j + lb < nb; lb++)
        {
            if (rows_match(&a[i], &b[j + lb]))
            {
                break;
            }
        }
        if (la <= 64 && i + la < na && (lb > 64 || j + lb >= nb || la <= lb))
        {
            i += la;
        }
        else if (lb <= 64 && j + lb < nb)
        {
            j += lb;
        }
        else
        {
            i++;
            j++;
        }
    }
    /* Contests in another order (a precinct report knows no order for contests that never
     * share a ballot): pair what is left by name and repeat number. Skipped when the files
     * have little in common, so unrelated elections stay quick to tell apart; Grayson's
     * precinct reports order contests too differently for the in-order pass, so sharing
     * half the contest titles is also enough. */
    if (matched < na && matched < nb &&
        (matched * 10 >= (na < nb ? na : nb) * 3 || titles_overlap(a, na, b, nb)))
    {
        uint8_t *used = (uint8_t *)calloc(nb + 1, 1);
        if (used != NULL)
        {
            for (k = 0; k < na; k++)
            {
                if (pair[k] != SIZE_MAX)
                {
                    used[pair[k]] = 1;
                }
            }
            for (k = 0; k < na; k++)
            {
                size_t m;
                if (pair[k] != SIZE_MAX)
                {
                    continue;
                }
                for (m = 0; m < nb; m++)
                {
                    if (!used[m] && a[k].occ == b[m].occ && rows_match(&a[k], &b[m]))
                    {
                        pair[k] = m;
                        used[m] = 1;
                        matched++;
                        break;
                    }
                }
            }
            /* A cut title repeats where the full ones differ (Bexar G20's text export writes
             * all five "North East Independent School District Trustee, Place No. N" as
             * "..., Place No"), so its repeat number says nothing about the other file's:
             * pair what is left when the row's choice fits one row only, each way (candidates
             * do; "For" / "Against" of repeated cut propositions do not). */
            for (k = 0; k < na; k++)
            {
                size_t m, hit = SIZE_MAX, nhit = 0, back = 0, i2;
                if (pair[k] != SIZE_MAX)
                {
                    continue;
                }
                for (m = 0; m < nb && nhit < 2; m++)
                {
                    if (!used[m] && (a[k].cut || b[m].cut) && rows_match(&a[k], &b[m]))
                    {
                        hit = m;
                        nhit++;
                    }
                }
                if (nhit != 1)
                {
                    continue;
                }
                for (i2 = 0; i2 < na && back < 2; i2++)
                {
                    back += pair[i2] == SIZE_MAX && rows_match(&a[i2], &b[hit]);
                }
                if (back == 1)
                {
                    pair[k] = hit;
                    used[hit] = 1;
                    matched++;
                }
            }
            free(used);
        }
    }
    return matched;
}

static int format_rank(uint32_t fmt)
{
    switch (fmt)
    {
        case EE_RES_FMT_CLARITY_XML:
            return 5;
        case EE_RES_FMT_EE_EXPORT:
            return 4;
        case EE_RES_FMT_CLARITY_XLS:
        case EE_RES_FMT_ESS_PRECINCT:
        case EE_RES_FMT_HART_PRECINCT:
        case EE_RES_FMT_HART_PCT_REPORT:
        case EE_RES_FMT_DOM_SOVC:
            return 3;
        case EE_RES_FMT_CLARITY_TXT:
        case EE_RES_FMT_EE_VIEW:
        case EE_RES_FMT_DOM_SUMMARY_XML: /* totals, ballots by vote type and Vote For */
        case EE_RES_FMT_ESS_TEXT:        /* precinct detail, but cut names, unnamed groups */
            return 2;
        default:
            return 1;
    }
}

/* Fraction (0..1) of rows two results share, in order. */
static double similarity(const EeResults *a, const EeResults *b)
{
    size_t na = 0, nb = 0, m;
    FlatRow *fa = flat_rows(a, &na);
    FlatRow *fb = flat_rows(b, &nb);
    size_t *pair = (size_t *)malloc((na + 1) * sizeof(size_t));
    double s = 0.0;
    if (fa != NULL && fb != NULL && pair != NULL && na > 0 && nb > 0)
    {
        m = align_rows(fa, na, fb, nb, pair);
        s = (double)m / (double)(na > nb ? na : nb);
    }
    free(fa);
    free(fb);
    free(pair);
    return s;
}

typedef struct IssueSink
{
    EeResults *r;
    size_t cap;
    uint32_t source;
    uint32_t count; /* issues for this source, including the ones not kept */
    BOOL oom;
} IssueSink;

static void is_add(IssueSink *s, const wchar_t *text)
{
    EeResults *r = s->r;
    s->count++;
    if (s->count > RES_MAX_ISSUES_PER_SOURCE || s->oom)
    {
        return;
    }
    if (!res_grow((void **)&r->issues, &s->cap, (size_t)r->nissues + 1, sizeof(EeResultsIssue)))
    {
        s->oom = TRUE;
        return;
    }
    r->issues[r->nissues].source = s->source;
    r->issues[r->nissues].text = wdup(text);
    if (r->issues[r->nissues].text != NULL)
    {
        r->nissues++;
    }
}

static void is_finish(IssueSink *s)
{
    if (s->count > RES_MAX_ISSUES_PER_SOURCE)
    {
        wchar_t msg[160];
        uint32_t keep = s->count;
        StringCchPrintfW(msg,
                         ARRAYSIZE(msg),
                         L"\x2026 and %u more differences.",
                         keep - RES_MAX_ISSUES_PER_SOURCE);
        s->count = 0; /* let the note through */
        is_add(s, msg);
        s->count = keep;
    }
}

/* Sum of the precincts' registered voters (or ballots), over the precincts that report
 * them (some precincts appear only inside contests); FALSE when none does. */
static BOOL precinct_sum(const EeResults *r, BOOL registered, int64_t *out)
{
    uint32_t p;
    int64_t s = 0;
    BOOL any = FALSE;
    for (p = 0; p < r->nprecincts; p++)
    {
        int64_t v = registered ? r->precincts[p].registered : r->precincts[p].ballots;
        if (v != EE_RES_UNKNOWN)
        {
            s += v;
            any = TRUE;
        }
    }
    *out = s;
    return any;
}

static void check_turnout(IssueSink *is, const EeResults *prim, const EeResults *oth)
{
    wchar_t msg[600], a[32], b[32];
    uint32_t p;
    int64_t psum = 0, osum = 0;
    BOOL same_basis = FALSE;
    /* A total that equals the other file's precinct sum is the same figure computed the
     * other way (Clarity primaries), not a disagreement. */
    if (precinct_sum(prim, TRUE, &psum) && psum == oth->registered_total)
    {
        same_basis = TRUE;
    }
    if (precinct_sum(oth, TRUE, &osum) && osum == prim->registered_total)
    {
        same_basis = TRUE;
    }
    if (prim->registered_total != EE_RES_UNKNOWN && oth->registered_total != EE_RES_UNKNOWN &&
        prim->registered_total != oth->registered_total && !same_basis)
    {
        fmt_count(oth->registered_total, a, ARRAYSIZE(a));
        fmt_count(prim->registered_total, b, ARRAYSIZE(b));
        StringCchPrintfW(msg,
                         ARRAYSIZE(msg),
                         L"Registered voters: %s here, %s in the shown file.",
                         a,
                         b);
        is_add(is, msg);
    }
    same_basis = FALSE;
    if (precinct_sum(prim, FALSE, &psum) && psum == oth->ballots_total)
    {
        same_basis = TRUE;
    }
    if (precinct_sum(oth, FALSE, &osum) && osum == prim->ballots_total)
    {
        same_basis = TRUE;
    }
    if (prim->ballots_total != EE_RES_UNKNOWN && oth->ballots_total != EE_RES_UNKNOWN &&
        prim->ballots_total != oth->ballots_total && !same_basis)
    {
        fmt_count(oth->ballots_total, a, ARRAYSIZE(a));
        fmt_count(prim->ballots_total, b, ARRAYSIZE(b));
        StringCchPrintfW(msg,
                         ARRAYSIZE(msg),
                         L"Ballots cast: %s here, %s in the shown file.",
                         a,
                         b);
        is_add(is, msg);
    }
    /* Per precinct (by name). */
    for (p = 0; p < oth->nprecincts; p++)
    {
        const EeResultsPrecinct *op = &oth->precincts[p];
        uint32_t q;
        for (q = 0; q < prim->nprecincts; q++)
        {
            if (wcscmp(prim->precincts[q].name, op->name) == 0)
            {
                break;
            }
        }
        if (q == prim->nprecincts)
        {
            continue;
        }
        if (op->registered != EE_RES_UNKNOWN && prim->precincts[q].registered != EE_RES_UNKNOWN &&
            op->registered != prim->precincts[q].registered)
        {
            fmt_count(op->registered, a, ARRAYSIZE(a));
            fmt_count(prim->precincts[q].registered, b, ARRAYSIZE(b));
            StringCchPrintfW(msg,
                             ARRAYSIZE(msg),
                             L"Precinct %s registered voters: %s here, %s in the shown file.",
                             op->name,
                             a,
                             b);
            is_add(is, msg);
        }
        if (op->ballots != EE_RES_UNKNOWN && prim->precincts[q].ballots != EE_RES_UNKNOWN &&
            op->ballots != prim->precincts[q].ballots)
        {
            fmt_count(op->ballots, a, ARRAYSIZE(a));
            fmt_count(prim->precincts[q].ballots, b, ARRAYSIZE(b));
            StringCchPrintfW(msg,
                             ARRAYSIZE(msg),
                             L"Precinct %s ballots cast: %s here, %s in the shown file.",
                             op->name,
                             a,
                             b);
            is_add(is, msg);
        }
    }
}

/* Precinct × vote type counts of contests that line up one to one. */
/* Does contest @p c of @p prim and of @p oth (results with as many contests) name the same
 * contest, with precinct counts and as many choices? */
static BOOL precinct_contests_pair(const EeResults *prim, const EeResults *oth, uint32_t c, uint32_t d)
{
    const EeResultsContest *pc = &prim->contests[c];
    const EeResultsContest *oc = &oth->contests[d];
    uint32_t k;
    if (pc->counts == NULL || oc->counts == NULL || pc->nchoices != oc->nchoices ||
        !titles_pair(pc->title,
                     (prim->formats & EE_RES_FMT_ESS_TEXT) != 0,
                     oc->title,
                     (oth->formats & EE_RES_FMT_ESS_TEXT) != 0))
    {
        return FALSE;
    }
    if (EeResults_NamesMatch(pc->title, oc->title))
    {
        return TRUE;
    }
    /* a cut title fits several contests (Travis G26's text export writes Del Valle ISD's
     * "Single Member District 3".."9" all as "..., Single Member District"): the choices
     * must be the same too */
    for (k = 0; k < pc->nchoices; k++)
    {
        if (!EeResults_NamesMatch(prim->choices[pc->first_choice + k].name,
                                  oth->choices[oc->first_choice + k].name))
        {
            return FALSE;
        }
    }
    return TRUE;
}

/* The contest of @p oth whose precinct counts go with contest @p c of @p prim (results with
 * as many contests), or UINT32_MAX: the one in the same place when it pairs; else the one
 * contest that pairs with the same choices in the same order and is not in its own place
 * (Bexar G20's text export and precinct report list some contests in another order, and cut
 * five "North East Independent School District Trustee, Place No. N" to one name). */
static uint32_t precinct_partner(const EeResults *prim, const EeResults *oth, uint32_t c)
{
    const EeResultsContest *pc = &prim->contests[c];
    uint32_t d, hit = UINT32_MAX, nhit = 0;
    if (precinct_contests_pair(prim, oth, c, c))
    {
        return c;
    }
    for (d = 0; d < oth->ncontests && nhit < 2; d++)
    {
        const EeResultsContest *oc = &oth->contests[d];
        uint32_t k;
        BOOL same = d != c && precinct_contests_pair(prim, oth, c, d) && !precinct_contests_pair(prim, oth, d, d);
        for (k = 0; same && k < pc->nchoices; k++)
        {
            same = EeResults_NamesMatch(prim->choices[pc->first_choice + k].name,
                                        oth->choices[oc->first_choice + k].name);
        }
        if (same)
        {
            hit = d;
            nhit++;
        }
    }
    return nhit == 1 ? hit : UINT32_MAX;
}

/* ES&S's text export numbers its result groups ("Group 1".."Group N") instead of naming
 * them. When no vote type of @p oth was matched by name, match each to the vote type of
 * @p prim whose contest totals it equals, contest by contest, in at least nine in ten of the
 * paired contests where the group has votes, when exactly one vote type does and no other
 * group matches it (Travis G26: Group 1 = Ballot by Mail ... Group 5 = ED Provisional), and
 * note it. Contest by contest, so that a few miscounted contests do not hide the match:
 * Bexar G20's precinct report prints Write-In Totals that do not add up in four precincts. */
static void map_groups_by_totals(IssueSink *is,
                                 const EeResults *prim,
                                 const EeResults *oth,
                                 const uint32_t *partner,
                                 uint32_t *vmap)
{
    uint32_t pv = prim->nvt, ov = oth->nvt, v, w, c, nmapped = 0;
    int64_t *tp, *to;
    uint32_t *agree, *nz;
    wchar_t msg[900];
    for (v = 0; v < ov; v++)
    {
        if (vmap[v] != UINT32_MAX)
        {
            return; /* named alike: the names say which is which */
        }
    }
    tp = (int64_t *)calloc((size_t)pv + 1, sizeof(int64_t));
    to = (int64_t *)calloc((size_t)ov + 1, sizeof(int64_t));
    agree = (uint32_t *)calloc((size_t)ov * pv + 1, sizeof(uint32_t));
    nz = (uint32_t *)calloc((size_t)ov + 1, sizeof(uint32_t));
    if (tp == NULL || to == NULL || agree == NULL || nz == NULL)
    {
        goto done;
    }
    for (c = 0; c < prim->ncontests; c++)
    {
        const EeResultsContest *pc = &prim->contests[c];
        const EeResultsContest *oc;
        size_t i;
        if (partner[c] == UINT32_MAX)
        {
            continue;
        }
        oc = &oth->contests[partner[c]];
        memset(tp, 0, (size_t)pv * sizeof(int64_t));
        memset(to, 0, (size_t)ov * sizeof(int64_t));
        for (i = 0; i < (size_t)pc->nchoices * pc->npre * pv; i++)
        {
            tp[i % pv] += pc->counts[i];
        }
        for (i = 0; i < (size_t)oc->nchoices * oc->npre * ov; i++)
        {
            to[i % ov] += oc->counts[i];
        }
        for (v = 0; v < ov; v++)
        {
            if (to[v] == 0)
            {
                continue;
            }
            nz[v]++;
            for (w = 0; w < pv; w++)
            {
                agree[(size_t)v * pv + w] += tp[w] == to[v] ? 1u : 0u;
            }
        }
    }
    StringCchCopyW(msg,
                   ARRAYSIZE(msg),
                   L"Result groups matched to the shown file's vote types by their vote totals:");
    for (v = 0; v < ov; v++)
    {
        uint32_t hit = UINT32_MAX, nhit = 0, u, nsame = 0;
        if (nz[v] == 0)
        {
            continue;
        }
        for (w = 0; w < pv; w++)
        {
            if ((uint64_t)agree[(size_t)v * pv + w] * 10u >= (uint64_t)nz[v] * 9u)
            {
                hit = w;
                nhit++;
            }
        }
        for (u = 0; u < ov && nhit == 1; u++)
        {
            nsame += nz[u] > 0 && (uint64_t)agree[(size_t)u * pv + hit] * 10u >= (uint64_t)nz[u] * 9u ? 1u : 0u;
        }
        if (nhit == 1 && nsame == 1)
        {
            wchar_t part[160];
            vmap[v] = hit;
            StringCchPrintfW(part,
                             ARRAYSIZE(part),
                             L"%s %s = %s",
                             nmapped > 0 ? L"," : L"",
                             oth->vote_types[v],
                             prim->vote_types[hit]);
            StringCchCatW(msg, ARRAYSIZE(msg), part);
            nmapped++;
        }
    }
    if (nmapped > 0)
    {
        StringCchCatW(msg, ARRAYSIZE(msg), L". Their counts are compared by precinct.");
        is_add(is, msg);
    }
done:
    free(tp);
    free(to);
    free(agree);
    free(nz);
}

static void check_precincts(IssueSink *is, const EeResults *prim, const EeResults *oth)
{
    uint32_t c;
    uint32_t pv = EE_RESULTS_NVT(prim), ov = EE_RESULTS_NVT(oth);
    uint32_t *vmap = NULL; /* oth vote type -> prim vote type, or UINT32_MAX */
    uint32_t *pmap = NULL; /* oth precinct -> prim precinct, or UINT32_MAX */
    uint32_t *lmap = NULL; /* prim precinct -> local index in the current prim contest */
    uint32_t *partner = NULL; /* prim contest -> oth contest, or UINT32_MAX */
    uint32_t v, p;
    if (prim->ncontests != oth->ncontests || !EeResults_HasPrecinctDetail(prim) ||
        !EeResults_HasPrecinctDetail(oth))
    {
        return;
    }
    vmap = (uint32_t *)malloc((size_t)ov * sizeof(uint32_t));
    pmap = (uint32_t *)malloc(((size_t)oth->nprecincts + 1) * sizeof(uint32_t));
    lmap = (uint32_t *)malloc(((size_t)prim->nprecincts + 1) * sizeof(uint32_t));
    partner = (uint32_t *)malloc(((size_t)prim->ncontests + 1) * sizeof(uint32_t));
    if (vmap == NULL || pmap == NULL || lmap == NULL || partner == NULL)
    {
        goto done;
    }
    for (c = 0; c < prim->ncontests; c++)
    {
        partner[c] = precinct_partner(prim, oth, c);
    }
    for (v = 0; v < ov; v++)
    {
        uint32_t w;
        vmap[v] = UINT32_MAX;
        for (w = 0; w < pv; w++)
        {
            if ((oth->nvt == 0 && prim->nvt == 0) ||
                (oth->nvt > 0 && prim->nvt > 0 && wieq(oth->vote_types[v], prim->vote_types[w])))
            {
                vmap[v] = w;
                break;
            }
        }
    }
    if (((prim->formats | oth->formats) & EE_RES_FMT_ESS_TEXT) != 0 && oth->nvt > 0 &&
        prim->nvt > 0)
    {
        map_groups_by_totals(is, prim, oth, partner, vmap);
    }
    for (p = 0; p < oth->nprecincts; p++)
    {
        uint32_t q;
        pmap[p] = UINT32_MAX;
        for (q = 0; q < prim->nprecincts; q++)
        {
            if (wcscmp(prim->precincts[q].name, oth->precincts[p].name) == 0)
            {
                pmap[p] = q;
                break;
            }
        }
    }
    for (p = 0; p < prim->nprecincts; p++)
    {
        lmap[p] = UINT32_MAX;
    }
    for (c = 0; c < prim->ncontests; c++)
    {
        const EeResultsContest *pc = &prim->contests[c];
        const EeResultsContest *oc;
        uint32_t k;
        if (partner[c] == UINT32_MAX)
        {
            continue;
        }
        oc = &oth->contests[partner[c]];
        for (p = 0; p < pc->npre; p++)
        {
            lmap[pc->pre[p]] = p;
        }
        for (k = 0; k < oc->nchoices; k++)
        {
            for (p = 0; p < oc->npre; p++)
            {
                uint32_t gp = pmap[oc->pre[p]];
                uint32_t lp = gp == UINT32_MAX ? UINT32_MAX : lmap[gp];
                for (v = 0; v < ov; v++)
                {
                    int64_t ovv = oc->counts[((size_t)k * oc->npre + p) * ov + v];
                    int64_t pvv = 0;
                    if (vmap[v] == UINT32_MAX)
                    {
                        continue;
                    }
                    if (lp != UINT32_MAX)
                    {
                        pvv = pc->counts[((size_t)k * pc->npre + lp) * pv + vmap[v]];
                    }
                    if (ovv != pvv)
                    {
                        wchar_t msg[900], a[32], bb[32];
                        fmt_count(ovv, a, ARRAYSIZE(a));
                        fmt_count(pvv, bb, ARRAYSIZE(bb));
                        StringCchPrintfW(msg,
                                         ARRAYSIZE(msg),
                                         L"%s \x2014 %s, precinct %s%s%s: %s here, %s in the "
                                         L"shown file.",
                                         pc->title,
                                         prim->choices[pc->first_choice + k].name,
                                         oth->precincts[oc->pre[p]].name,
                                         oth->nvt > 0 ? L", " : L"",
                                         oth->nvt > 0 ? oth->vote_types[v] : L"",
                                         a,
                                         bb);
                        is_add(is, msg);
                    }
                }
            }
        }
        for (p = 0; p < pc->npre; p++)
        {
            lmap[pc->pre[p]] = UINT32_MAX;
        }
    }
done:
    free(vmap);
    free(pmap);
    free(lmap);
    free(partner);
}

/* Cross-check @p oth against the shown result @p prim; issues go to @p dst. */
static void cross_check(EeResults *dst,
                        size_t *issue_cap,
                        uint32_t source,
                        const EeResults *prim,
                        const EeResults *oth)
{
    IssueSink is;
    size_t na = 0, nb = 0, i;
    FlatRow *fa = flat_rows(prim, &na);
    FlatRow *fb = flat_rows(oth, &nb);
    size_t *pair = (size_t *)malloc((na + 1) * sizeof(size_t));
    uint8_t *used = (uint8_t *)calloc(nb + 1, 1);
    uint32_t last_vf_contest = UINT32_MAX;
    wchar_t msg[900], a[32], b[32];

    ZeroMemory(&is, sizeof(is));
    is.r = dst;
    is.cap = *issue_cap;
    is.source = source;
    if (fa == NULL || fb == NULL || pair == NULL || used == NULL)
    {
        goto done;
    }
    align_rows(fa, na, fb, nb, pair);
    for (i = 0; i < na; i++)
    {
        const FlatRow *pr = &fa[i];
        if (pair[i] == SIZE_MAX)
        {
            StringCchPrintfW(msg,
                             ARRAYSIZE(msg),
                             L"%s \x2014 %s: missing here.",
                             pr->contest,
                             pr->choice);
            is_add(&is, msg);
            continue;
        }
        used[pair[i]] = 1;
        {
            const FlatRow *orow = &fb[pair[i]];
            const EeResultsContest *pc = &prim->contests[pr->ci];
            const EeResultsContest *oc = &oth->contests[orow->ci];
            if (orow->total != pr->total && orow->total != EE_RES_UNKNOWN &&
                pr->total != EE_RES_UNKNOWN)
            {
                fmt_count(orow->total, a, ARRAYSIZE(a));
                fmt_count(pr->total, b, ARRAYSIZE(b));
                StringCchPrintfW(msg,
                                 ARRAYSIZE(msg),
                                 L"%s \x2014 %s: %s votes here, %s in the shown file.",
                                 pr->contest,
                                 pr->choice,
                                 a,
                                 b);
                is_add(&is, msg);
            }
            if (pr->ci != last_vf_contest)
            {
                last_vf_contest = pr->ci;
                if (pc->vote_for != 0 && oc->vote_for != 0 && pc->vote_for != oc->vote_for)
                {
                    StringCchPrintfW(msg,
                                     ARRAYSIZE(msg),
                                     L"%s: vote for %u here, %u in the shown file.",
                                     pc->title,
                                     oc->vote_for,
                                     pc->vote_for);
                    is_add(&is, msg);
                }
                if (pc->has_over_under && oc->has_over_under && pc->over_total != EE_RES_UNKNOWN &&
                    oc->over_total != EE_RES_UNKNOWN && pc->under_total != EE_RES_UNKNOWN &&
                    oc->under_total != EE_RES_UNKNOWN &&
                    (pc->over_total != oc->over_total || pc->under_total != oc->under_total))
                {
                    wchar_t c1[32], c2[32];
                    fmt_count(oc->over_total, a, ARRAYSIZE(a));
                    fmt_count(oc->under_total, b, ARRAYSIZE(b));
                    fmt_count(pc->over_total, c1, ARRAYSIZE(c1));
                    fmt_count(pc->under_total, c2, ARRAYSIZE(c2));
                    StringCchPrintfW(msg,
                                     ARRAYSIZE(msg),
                                     L"%s: over/under votes %s/%s here, %s/%s in the shown file.",
                                     pc->title,
                                     a,
                                     b,
                                     c1,
                                     c2);
                    is_add(&is, msg);
                }
            }
        }
    }
    for (i = 0; i < nb; i++)
    {
        if (!used[i])
        {
            fmt_count(fb[i].total, a, ARRAYSIZE(a));
            StringCchPrintfW(msg,
                             ARRAYSIZE(msg),
                             L"%s \x2014 %s (%s votes): not in the shown file.",
                             fb[i].contest,
                             fb[i].choice,
                             a);
            is_add(&is, msg);
        }
    }
    check_turnout(&is, prim, oth);
    check_precincts(&is, prim, oth);
    is_finish(&is);
done:
    *issue_cap = is.cap;
    free(fa);
    free(fb);
    free(pair);
    free(used);
}

/* Take figures the shown result lacks from another file of the same election: contest
 * registered voters / ballots cast / precinct counts / over-under (summary.csv), and
 * ballots cast by vote type (the XLS turnout sheet). */
static void adopt_figures(EeResults *dst, const EeResults *oth)
{
    size_t na = 0, nb = 0, i;
    FlatRow *fa = flat_rows(dst, &na);
    FlatRow *fb = flat_rows(oth, &nb);
    size_t *pair = (size_t *)malloc((na + 1) * sizeof(size_t));
    uint32_t last = UINT32_MAX;
    if (fa != NULL && fb != NULL && pair != NULL)
    {
        align_rows(fa, na, fb, nb, pair);
        for (i = 0; i < na; i++)
        {
            EeResultsContest *pc;
            const EeResultsContest *oc;
            if (pair[i] == SIZE_MAX)
            {
                continue;
            }
            /* a choice total the shown file withholds */
            {
                const EeResultsContest *pc0 = &dst->contests[fa[i].ci];
                uint32_t k;
                for (k = 0; k < pc0->nchoices; k++)
                {
                    EeResultsChoice *ch = &dst->choices[pc0->first_choice + k];
                    if (ch->name == fa[i].choice && ch->total == EE_RES_UNKNOWN)
                    {
                        ch->total = fb[pair[i]].total;
                    }
                }
            }
            if (fa[i].ci == last)
            {
                continue;
            }
            last = fa[i].ci;
            pc = &dst->contests[fa[i].ci];
            oc = &oth->contests[fb[pair[i]].ci];
            if (pc->registered == EE_RES_UNKNOWN)
                pc->registered = oc->registered;
            if (pc->ballots == EE_RES_UNKNOWN)
                pc->ballots = oc->ballots;
            if (pc->precincts_total == EE_RES_UNKNOWN)
                pc->precincts_total = oc->precincts_total;
            if (pc->precincts_reporting == EE_RES_UNKNOWN)
                pc->precincts_reporting = oc->precincts_reporting;
            if (oc->has_over_under && (!pc->has_over_under || pc->over_total == EE_RES_UNKNOWN ||
                                       pc->under_total == EE_RES_UNKNOWN))
            {
                /* not reported, or withheld, in the shown file */
                pc->has_over_under = TRUE;
                if (pc->over_total == EE_RES_UNKNOWN || pc->over_total == 0)
                {
                    pc->over_total = oc->over_total;
                }
                if (pc->under_total == EE_RES_UNKNOWN || pc->under_total == 0)
                {
                    pc->under_total = oc->under_total;
                }
            }
            if (pc->vote_for == 0)
                pc->vote_for = oc->vote_for;
        }
    }
    free(fa);
    free(fb);
    free(pair);

    /* Ballots cast by vote type, when the vote types are the same. */
    if (dst->prec_ballots_vt == NULL && oth->prec_ballots_vt != NULL && dst->nvt == oth->nvt &&
        dst->nvt > 0 && dst->nprecincts > 0)
    {
        uint32_t *vmap = (uint32_t *)malloc((size_t)oth->nvt * sizeof(uint32_t));
        uint32_t v, w, p, q;
        BOOL ok = vmap != NULL;
        for (v = 0; ok && v < oth->nvt; v++)
        {
            vmap[v] = UINT32_MAX;
            for (w = 0; w < dst->nvt; w++)
            {
                if (wieq(oth->vote_types[v], dst->vote_types[w]))
                {
                    vmap[v] = w;
                    break;
                }
            }
            ok = vmap[v] != UINT32_MAX;
        }
        if (ok)
        {
            dst->prec_ballots_vt =
                (int32_t *)calloc((size_t)dst->nprecincts * dst->nvt, sizeof(int32_t));
            dst->ballots_vt = (int64_t *)calloc(dst->nvt, sizeof(int64_t));
            if (dst->prec_ballots_vt == NULL || dst->ballots_vt == NULL)
            {
                free(dst->prec_ballots_vt);
                free(dst->ballots_vt);
                dst->prec_ballots_vt = NULL;
                dst->ballots_vt = NULL;
            }
            else
            {
                for (q = 0; q < oth->nprecincts; q++)
                {
                    for (p = 0; p < dst->nprecincts; p++)
                    {
                        if (wcscmp(dst->precincts[p].name, oth->precincts[q].name) == 0)
                        {
                            break;
                        }
                    }
                    if (p == dst->nprecincts)
                    {
                        continue;
                    }
                    for (v = 0; v < oth->nvt; v++)
                    {
                        int32_t val = oth->prec_ballots_vt[(size_t)q * oth->nvt + v];
                        dst->prec_ballots_vt[(size_t)p * dst->nvt + vmap[v]] = val;
                        dst->ballots_vt[vmap[v]] += val;
                    }
                }
            }
        }
        free(vmap);
    }

    /* Election-wide figures the shown file does not print (an ES&S precinct report whose
     * statistics give only turnout; its summary report has them). */
    if (dst->registered_total == EE_RES_UNKNOWN)
    {
        dst->registered_total = oth->registered_total;
    }
    if (dst->ballots_total == EE_RES_UNKNOWN)
    {
        dst->ballots_total = oth->ballots_total;
    }
    if (dst->ballots_vt == NULL && oth->ballots_vt != NULL && dst->nvt == oth->nvt && dst->nvt > 0)
    {
        int64_t *bv = (int64_t *)calloc(dst->nvt, sizeof(int64_t));
        uint32_t v, w, found = 0;
        for (v = 0; bv != NULL && v < oth->nvt; v++)
        {
            for (w = 0; w < dst->nvt; w++)
            {
                if (wieq(oth->vote_types[v], dst->vote_types[w]))
                {
                    bv[w] = oth->ballots_vt[v];
                    found++;
                    break;
                }
            }
        }
        if (bv != NULL && found == dst->nvt)
        {
            dst->ballots_vt = bv;
        }
        else
        {
            free(bv);
        }
    }
}

static BOOL add_source(EeResults *dst, size_t *cap, const Parsed *p, BOOL primary)
{
    EeResultsSource *s;
    if (!res_grow((void **)&dst->sources, cap, (size_t)dst->nsources + 1, sizeof(EeResultsSource)))
    {
        return FALSE;
    }
    s = &dst->sources[dst->nsources];
    ZeroMemory(s, sizeof(*s));
    s->path = wdup(p->path);
    s->member = p->member != NULL ? wdup(p->member) : NULL;
    s->format = p->format;
    s->primary = primary;
    s->ncontests = p->nparts > 0 ? p->own_contests : p->r.ncontests;
    s->nchoices = p->nparts > 0 ? p->own_choices : p->r.nchoices;
    s->nprecincts = p->nparts > 0 ? p->own_precincts : p->r.nprecincts;
    dst->nsources++;
    dst->formats |= p->format;
    {
        /* the files combined into it (combine_split), shown with it */
        uint32_t k;
        for (k = 0; k < p->nparts; k++)
        {
            if (!res_grow((void **)&dst->sources, cap, (size_t)dst->nsources + 1, sizeof(EeResultsSource)))
            {
                return FALSE;
            }
            s = &dst->sources[dst->nsources];
            ZeroMemory(s, sizeof(*s));
            s->path = wdup(p->parts[k].path);
            s->member = p->parts[k].member != NULL ? wdup(p->parts[k].member) : NULL;
            s->format = p->format;
            s->primary = primary;
            s->ncontests = p->parts[k].ncontests;
            s->nchoices = p->parts[k].nchoices;
            s->nprecincts = p->parts[k].nprecincts;
            dst->nsources++;
        }
    }
    return TRUE;
}

/* -------------------------------------------------------------------------- */
/* Public API                                                                 */
/* -------------------------------------------------------------------------- */

void EeResults_Init(EeResults *r)
{
    ZeroMemory(r, sizeof(*r));
    r->registered_total = EE_RES_UNKNOWN;
    r->ballots_total = EE_RES_UNKNOWN;
}

void EeResults_Clear(EeResults *r)
{
    uint32_t i;
    if (r == NULL)
    {
        return;
    }
    free(r->election_name);
    free(r->election_date);
    free(r->region);
    free(r->timestamp);
    for (i = 0; i < r->nvt; i++)
    {
        free(r->vote_types[i]);
    }
    free(r->vote_types);
    for (i = 0; i < r->nprecincts; i++)
    {
        free(r->precincts[i].name);
    }
    free(r->precincts);
    free(r->prec_ballots_vt);
    free(r->ballots_vt);
    for (i = 0; i < r->ncontests; i++)
    {
        EeResultsContest *c = &r->contests[i];
        free(c->title);
        free(c->party);
        free(c->pre);
        free(c->counts);
        free(c->protected_cells);
        free(c->over);
        free(c->under);
    }
    free(r->contests);
    for (i = 0; i < r->nchoices; i++)
    {
        free(r->choices[i].name);
        free(r->choices[i].party);
    }
    free(r->choices);
    for (i = 0; i < r->nsources; i++)
    {
        free(r->sources[i].path);
        free(r->sources[i].member);
    }
    free(r->sources);
    for (i = 0; i < r->nissues; i++)
    {
        free(r->issues[i].text);
    }
    free(r->issues);
    EeResults_Init(r);
}

void EeResults_FreeArray(EeResults *arr, uint32_t count)
{
    uint32_t i;
    if (arr == NULL)
    {
        return;
    }
    for (i = 0; i < count; i++)
    {
        EeResults_Clear(&arr[i]);
    }
    free(arr);
}

BOOL EeResults_HasPrecinctDetail(const EeResults *r)
{
    uint32_t c;
    for (c = 0; c < r->ncontests; c++)
    {
        if (r->contests[c].counts != NULL)
        {
            return TRUE;
        }
    }
    return FALSE;
}

/* Fill in name/date/region/timestamp the shown file lacks from another source. */
static void adopt_meta(EeResults *dst, EeResults *src)
{
    wchar_t **d[4];
    wchar_t **s[4];
    int i;
    d[0] = &dst->election_name;
    d[1] = &dst->election_date;
    d[2] = &dst->region;
    d[3] = &dst->timestamp;
    s[0] = &src->election_name;
    s[1] = &src->election_date;
    s[2] = &src->region;
    s[3] = &src->timestamp;
    for (i = 0; i < 4; i++)
    {
        if (*d[i] == NULL && *s[i] != NULL)
        {
            *d[i] = *s[i];
            *s[i] = NULL;
        }
    }
}

/* -------------------------------------------------------------------------- */
/* Files of one election split by entity                                      */
/* -------------------------------------------------------------------------- */

/* Feed the counts of contest @p ct of @p s into contest @p ci of builder @p b: its choice k is
 * the builder's @p chm[k] (k itself when @p chm is NULL), its vote types and precincts go
 * through @p vtm and @p pm. */
static void feed_counts(ResBuilder *b,
                        uint32_t ci,
                        const EeResults *s,
                        const EeResultsContest *ct,
                        const uint32_t *chm,
                        const uint32_t *vtm,
                        const uint32_t *pm)
{
    uint32_t nvt = EE_RESULTS_NVT(s), p, k, v;
    for (p = 0; ct->counts != NULL && p < ct->npre && !b->oom; p++)
    {
        for (k = 0; k < ct->nchoices; k++)
        {
            for (v = 0; v < nvt; v++)
            {
                size_t idx = ((size_t)k * ct->npre + p) * nvt + v;
                b_count(b, ci, chm != NULL ? chm[k] : k, pm[ct->pre[p]], s->nvt != 0 ? vtm[v] : 0,
                        ct->protected_cells != NULL && ct->protected_cells[idx] ? RES_PROTECTED : ct->counts[idx]);
            }
        }
        if (ct->over != NULL)
        {
            b_count(b, ci, RES_OVER, pm[ct->pre[p]], 0, ct->over[p]);
            b_count(b, ci, RES_UNDER, pm[ct->pre[p]], 0, ct->under[p]);
        }
    }
}

/* Feed result @p s into builder @p b, leaving out the contests flagged in @p skip (kept from
 * the other file). A precinct keeps the larger figures of two files (a city's report may count
 * only its part of a split precinct); @p fed marks precincts whose ballots by vote type are in. */
static void res_feed(ResBuilder *b, const EeResults *s, const uint8_t *skip, uint8_t *fed)
{
    EeResults *r = b->r;
    uint32_t *vtm = (uint32_t *)malloc(((size_t)s->nvt + 1) * sizeof(uint32_t));
    uint32_t *pm = (uint32_t *)malloc(((size_t)s->nprecincts + 1) * sizeof(uint32_t));
    uint32_t c, k, p, v;
    if (vtm == NULL || pm == NULL)
    {
        b->oom = TRUE;
        goto done;
    }
    for (v = 0; v < s->nvt; v++)
    {
        vtm[v] = b_vt(b, s->vote_types[v]);
    }
    for (p = 0; p < s->nprecincts && !b->oom; p++)
    {
        EeResultsPrecinct *d;
        pm[p] = b_pre(b, s->precincts[p].name);
        if (b->oom)
        {
            break;
        }
        d = &r->precincts[pm[p]];
        if (s->precincts[p].registered > d->registered)
        {
            d->registered = s->precincts[p].registered;
        }
        if (s->precincts[p].ballots > d->ballots)
        {
            d->ballots = s->precincts[p].ballots;
        }
    }
    for (c = 0; c < s->ncontests && !b->oom; c++)
    {
        const EeResultsContest *ct = &s->contests[c];
        EeResultsContest *dc;
        uint32_t ci;
        if (skip != NULL && skip[c])
        {
            continue;
        }
        ci = b_contest(b, ct->title, ct->vote_for, ct->is_question);
        if (b->oom)
        {
            break;
        }
        dc = &r->contests[ci];
        dc->registered = ct->registered;
        dc->ballots = ct->ballots;
        dc->precincts_total = ct->precincts_total;
        dc->precincts_reporting = ct->precincts_reporting;
        if (ct->has_over_under)
        {
            dc->has_over_under = TRUE;
            dc->over_total = ct->over_total;
            dc->under_total = ct->under_total;
        }
        for (k = 0; k < ct->nchoices; k++)
        {
            const EeResultsChoice *ch = &s->choices[ct->first_choice + k];
            b_choice(b, ch->name, ch->party, ch->total);
        }
        feed_counts(b, ci, s, ct, NULL, vtm, pm);
    }
    for (p = 0; s->prec_ballots_vt != NULL && s->nvt != 0 && p < s->nprecincts && !b->oom; p++)
    {
        if (!fed[pm[p]])
        {
            fed[pm[p]] = 1;
            for (v = 0; v < s->nvt; v++)
            {
                b_turnout_vt(b, pm[p], vtm[v], s->prec_ballots_vt[(size_t)p * s->nvt + v]);
            }
        }
    }
done:
    free(vtm);
    free(pm);
}

/* @p x + @p y, unknown when either is. */
static int64_t add_known(int64_t x, int64_t y)
{
    return x == EE_RES_UNKNOWN || y == EE_RES_UNKNOWN ? EE_RES_UNKNOWN : x + y;
}

/* Feed the sum of @p x and @p y into builder @p b: reports of the ballots cast at different
 * voting places of one election (Brazos posts a precinct report of each vote center, each with
 * every contest). A contest titled the same in both is one contest: its choices are matched by
 * name and their totals, counts and over/under votes add up. A precinct's ballots add up; its
 * registered voters are the larger figure (the same voters in both). */
static void res_feed_sum(ResBuilder *b, const EeResults *x, const EeResults *y)
{
    EeResults *r = b->r;
    const EeResults *src[2];
    uint32_t *vtm[2] = {NULL, NULL}, *pm[2] = {NULL, NULL};
    uint32_t *xm = (uint32_t *)malloc(((size_t)x->ncontests + 1) * sizeof(uint32_t));   /* x's contest -> y's */
    uint32_t *ychm = (uint32_t *)malloc(((size_t)y->nchoices + 1) * sizeof(uint32_t)); /* y's choice -> local */
    uint8_t *yused = (uint8_t *)calloc((size_t)y->ncontests + 1, 1);
    uint32_t s, c, d, k, j, p, v;
    src[0] = x;
    src[1] = y;
    if (xm == NULL || ychm == NULL || yused == NULL)
    {
        b->oom = TRUE;
        goto done;
    }
    for (s = 0; s < 2 && !b->oom; s++)
    {
        vtm[s] = (uint32_t *)malloc(((size_t)src[s]->nvt + 1) * sizeof(uint32_t));
        pm[s] = (uint32_t *)malloc(((size_t)src[s]->nprecincts + 1) * sizeof(uint32_t));
        if (vtm[s] == NULL || pm[s] == NULL)
        {
            b->oom = TRUE;
            break;
        }
        for (v = 0; v < src[s]->nvt; v++)
        {
            vtm[s][v] = b_vt(b, src[s]->vote_types[v]);
        }
        for (p = 0; p < src[s]->nprecincts && !b->oom; p++)
        {
            const EeResultsPrecinct *sp = &src[s]->precincts[p];
            EeResultsPrecinct *dp;
            pm[s][p] = b_pre(b, sp->name);
            if (b->oom)
            {
                break;
            }
            dp = &r->precincts[pm[s][p]];
            if (sp->registered > dp->registered)
            {
                dp->registered = sp->registered;
            }
            if (sp->ballots != EE_RES_UNKNOWN)
            {
                dp->ballots = dp->ballots == EE_RES_UNKNOWN ? sp->ballots : dp->ballots + sp->ballots;
            }
        }
    }
    if (b->oom)
    {
        goto done;
    }
    for (c = 0; c < y->nchoices; c++)
    {
        ychm[c] = UINT32_MAX;
    }
    for (c = 0; c < x->ncontests; c++)
    {
        const EeResultsContest *a = &x->contests[c];
        xm[c] = UINT32_MAX;
        for (d = 0; d < y->ncontests; d++)
        {
            const EeResultsContest *e = &y->contests[d];
            if (!yused[d] && EeResults_NamesMatch(a->title, e->title) &&
                (a->vote_for == e->vote_for || a->vote_for == 0 || e->vote_for == 0))
            {
                xm[c] = d;
                yused[d] = 1;
                break;
            }
        }
    }
    /* x's contests (each with y's of its title), then y's others */
    for (c = 0; c < x->ncontests + y->ncontests && !b->oom; c++)
    {
        const EeResultsContest *a = c < x->ncontests ? &x->contests[c] : NULL;
        const EeResultsContest *e = a != NULL ? (xm[c] != UINT32_MAX ? &y->contests[xm[c]] : NULL)
                                              : (!yused[c - x->ncontests] ? &y->contests[c - x->ncontests] : NULL);
        const EeResultsContest *f = a != NULL ? a : e;
        EeResultsContest *dc;
        uint32_t ci, local = 0;
        if (f == NULL)
        {
            continue;
        }
        ci = b_contest(b, f->title, f->vote_for != 0 || e == NULL ? f->vote_for : e->vote_for, f->is_question);
        for (k = 0; a != NULL && k < a->nchoices && !b->oom; k++)
        {
            const EeResultsChoice *ch = &x->choices[a->first_choice + k];
            int64_t total = ch->total;
            for (j = 0; e != NULL && j < e->nchoices; j++)
            {
                const EeResultsChoice *ych = &y->choices[e->first_choice + j];
                if (ychm[e->first_choice + j] == UINT32_MAX && EeResults_NamesMatch(ch->name, ych->name))
                {
                    ychm[e->first_choice + j] = k;
                    total = add_known(total, ych->total);
                    break;
                }
            }
            if (e != NULL && j == e->nchoices)
            {
                total = EE_RES_UNKNOWN; /* not in y: the sum of its precincts */
            }
            b_choice(b, ch->name, ch->party, total);
            local++;
        }
        for (j = 0; e != NULL && j < e->nchoices && !b->oom; j++)
        {
            const EeResultsChoice *ych = &y->choices[e->first_choice + j];
            if (ychm[e->first_choice + j] == UINT32_MAX)
            {
                ychm[e->first_choice + j] = local++;
                b_choice(b, ych->name, ych->party, a != NULL ? EE_RES_UNKNOWN : ych->total);
            }
        }
        if (b->oom)
        {
            break;
        }
        dc = &r->contests[ci];
        dc->registered = a != NULL && e != NULL ? (a->registered > e->registered ? a->registered : e->registered)
                                                : f->registered;
        dc->ballots = a != NULL && e != NULL ? add_known(a->ballots, e->ballots) : f->ballots;
        dc->precincts_total = f->precincts_total;
        dc->precincts_reporting = f->precincts_reporting;
        if ((a != NULL && a->has_over_under) || (e != NULL && e->has_over_under))
        {
            dc->has_over_under = TRUE;
            dc->over_total = (a != NULL ? a->over_total : 0) + (e != NULL ? e->over_total : 0);
            dc->under_total = (a != NULL ? a->under_total : 0) + (e != NULL ? e->under_total : 0);
        }
        if (a != NULL)
        {
            feed_counts(b, ci, x, a, NULL, vtm[0], pm[0]);
        }
        if (e != NULL)
        {
            feed_counts(b, ci, y, e, ychm + e->first_choice, vtm[1], pm[1]);
        }
    }
    for (s = 0; s < 2 && !b->oom; s++)
    {
        for (p = 0; src[s]->prec_ballots_vt != NULL && src[s]->nvt != 0 && p < src[s]->nprecincts; p++)
        {
            for (v = 0; v < src[s]->nvt; v++)
            {
                b_turnout_vt(b, pm[s][p], vtm[s][v], src[s]->prec_ballots_vt[(size_t)p * src[s]->nvt + v]);
            }
        }
    }
done:
    for (s = 0; s < 2; s++)
    {
        free(vtm[s]);
        free(pm[s]);
    }
    free(xm);
    free(ychm);
    free(yused);
}

/* Contest @p ca of @p ra is contest @p cb of @p rb: the same title, half their choices'
 * names in common and one choice total the same (or none reported). Two cities' "Board of
 * Trustees-At Large" or "Proposition A" share a title (and "For" / "Against") but not totals. */
static BOOL same_contest(const EeResults *ra, uint32_t ca, const EeResults *rb, uint32_t cb)
{
    const EeResultsContest *a = &ra->contests[ca];
    const EeResultsContest *b = &rb->contests[cb];
    uint32_t i, j, names = 0, minch = a->nchoices < b->nchoices ? a->nchoices : b->nchoices;
    BOOL total_same = FALSE, any_total = FALSE;
    if (!EeResults_NamesMatch(a->title, b->title))
    {
        return FALSE;
    }
    for (i = 0; i < a->nchoices; i++)
    {
        const EeResultsChoice *x = &ra->choices[a->first_choice + i];
        for (j = 0; j < b->nchoices; j++)
        {
            const EeResultsChoice *y = &rb->choices[b->first_choice + j];
            if (EeResults_NamesMatch(x->name, y->name))
            {
                names++;
                if (x->total != EE_RES_UNKNOWN && y->total != EE_RES_UNKNOWN)
                {
                    any_total = TRUE;
                    total_same = total_same || x->total == y->total;
                }
                break;
            }
        }
    }
    if (names * 2 < minch)
    {
        return FALSE;
    }
    if (total_same || !any_total)
    {
        return TRUE;
    }
    /* a city's precinct report covers an ISD's contest in the city's precincts only (McLennan
     * L22 Lorena): the same contest when every precinct both have counts the same */
    if (a->counts != NULL && b->counts != NULL && EE_RESULTS_NVT(ra) == EE_RESULTS_NVT(rb))
    {
        uint32_t nvt = EE_RESULTS_NVT(ra), p, q, v, shared = 0;
        for (p = 0; p < a->npre; p++)
        {
            for (q = 0; q < b->npre; q++)
            {
                if (wcscmp(ra->precincts[a->pre[p]].name, rb->precincts[b->pre[q]].name) != 0)
                {
                    continue;
                }
                shared++;
                for (i = 0; i < a->nchoices; i++)
                {
                    for (j = 0; j < b->nchoices; j++)
                    {
                        if (!EeResults_NamesMatch(ra->choices[a->first_choice + i].name,
                                                  rb->choices[b->first_choice + j].name))
                        {
                            continue;
                        }
                        for (v = 0; v < nvt; v++)
                        {
                            if (a->counts[((size_t)i * a->npre + p) * nvt + v] !=
                                b->counts[((size_t)j * b->npre + q) * nvt + v])
                            {
                                return FALSE;
                            }
                        }
                    }
                }
                break;
            }
        }
        return shared > 0;
    }
    return FALSE;
}

/* Combine @p b into @p a (same format, same election): McLennan posts a report per city and
 * ISD besides (or instead of) the county's, Cameron a summary per entity. A contest in both
 * is kept from the file with more contests, and the other's totals are checked against it.
 * With @p add the two count different ballots (Brazos's report of each vote center) and are
 * summed (res_feed_sum). @p b is freed. Returns FALSE when out of memory. */
static BOOL combine_into(Parsed *a, Parsed *b, BOOL add)
{
    EeResults out;
    ResBuilder bld;
    BOOL a_big = a->r.ncontests >= b->r.ncontests;
    const EeResults *big = a_big ? &a->r : &b->r;
    const EeResults *small = a_big ? &b->r : &a->r;
    const Parsed *bigp = a_big ? a : b;
    uint32_t small_src = a_big ? a->nparts + 1 : 0; /* where the small file's notes go */
    uint8_t *skip = (uint8_t *)calloc((size_t)small->ncontests + 1, 1);
    uint8_t *fed = (uint8_t *)calloc((size_t)a->r.nprecincts + b->r.nprecincts + 1, 1);
    EeResultsIssue *cmp = NULL; /* the checks of contests in both */
    size_t ncmp = 0, cap_cmp = 0, cap_issues = 0, cap_parts = 0;
    const wchar_t *bigname;
    uint32_t c, d, k, j;
    BOOL ok = FALSE;

    if (skip == NULL || fed == NULL)
    {
        goto done;
    }
    bigname = wcsrchr(bigp->path, L'\\') != NULL ? wcsrchr(bigp->path, L'\\') + 1 : bigp->path;
    if (wcsrchr(bigname, L'/') != NULL)
    {
        bigname = wcsrchr(bigname, L'/') + 1;
    }
    for (c = 0; !add && c < small->ncontests; c++)
    {
        const EeResultsContest *sc = &small->contests[c];
        for (d = 0; d < big->ncontests && !skip[c]; d++)
        {
            const EeResultsContest *bc = &big->contests[d];
            if (!same_contest(small, c, big, d))
            {
                continue;
            }
            skip[c] = 1;
            for (k = 0; k < sc->nchoices; k++)
            {
                const EeResultsChoice *sch = &small->choices[sc->first_choice + k];
                for (j = 0; j < bc->nchoices; j++)
                {
                    const EeResultsChoice *bch = &big->choices[bc->first_choice + j];
                    if (EeResults_NamesMatch(sch->name, bch->name) && sch->total != EE_RES_UNKNOWN &&
                        bch->total != EE_RES_UNKNOWN && sch->total != bch->total)
                    {
                        wchar_t msg[700], x[32], y[32];
                        fmt_count(sch->total, x, ARRAYSIZE(x));
                        fmt_count(bch->total, y, ARRAYSIZE(y));
                        StringCchPrintfW(msg, ARRAYSIZE(msg), L"%s \x2014 %s: %s votes here, %s in %s.", sc->title,
                                         sch->name, x, y, bigname);
                        if (res_grow((void **)&cmp, &cap_cmp, ncmp + 1, sizeof(EeResultsIssue)) &&
                            (cmp[ncmp].text = wdup(msg)) != NULL)
                        {
                            cmp[ncmp++].source = small_src;
                        }
                    }
                }
            }
        }
    }
    b_init(&bld, &out);
    bld.quiet = TRUE; /* each file ran its own checks */
    if (add)
    {
        res_feed_sum(&bld, &a->r, &b->r);
    }
    else
    {
        res_feed(&bld, big, NULL, fed);
        res_feed(&bld, small, skip, fed);
    }
    out.registered_total = a->r.registered_total > b->r.registered_total ? a->r.registered_total : b->r.registered_total;
    out.ballots_total = add ? add_known(a->r.ballots_total, b->r.ballots_total)
                      : a->r.ballots_total > b->r.ballots_total ? a->r.ballots_total
                                                                : b->r.ballots_total;
    if (!b_finish(&bld))
    {
        b_free(&bld);
        EeResults_Clear(&out);
        goto done;
    }
    b_free(&bld);
    adopt_meta(&out, &a->r);
    adopt_meta(&out, &b->r);
    /* notes: a's (sources 0..nparts), b's after them, then the checks */
    for (k = 0; k < a->r.nissues + b->r.nissues + (uint32_t)ncmp; k++)
    {
        EeResultsIssue *src = k < a->r.nissues                 ? &a->r.issues[k]
                              : k < a->r.nissues + b->r.nissues ? &b->r.issues[k - a->r.nissues]
                                                                : &cmp[k - a->r.nissues - b->r.nissues];
        if (!res_grow((void **)&out.issues, &cap_issues, (size_t)out.nissues + 1, sizeof(EeResultsIssue)))
        {
            EeResults_Clear(&out);
            goto done;
        }
        out.issues[out.nissues].text = src->text;
        out.issues[out.nissues].source =
            k >= a->r.nissues && k < a->r.nissues + b->r.nissues ? src->source + a->nparts + 1 : src->source;
        src->text = NULL;
        out.nissues++;
    }
    /* b becomes a's parts */
    if (a->nparts == 0)
    {
        a->own_contests = a->r.ncontests;
        a->own_choices = a->r.nchoices;
        a->own_precincts = a->r.nprecincts;
    }
    cap_parts = a->nparts;
    if (!res_grow((void **)&a->parts, &cap_parts, (size_t)a->nparts + 1 + b->nparts, sizeof(ParsedPart)))
    {
        EeResults_Clear(&out);
        goto done;
    }
    if (b->nplaces > 0)
    {
        wchar_t **places = (wchar_t **)realloc(a->places, ((size_t)a->nplaces + b->nplaces) * sizeof(wchar_t *));
        if (places == NULL)
        {
            EeResults_Clear(&out);
            goto done;
        }
        a->places = places;
    }
    a->parts[a->nparts].path = b->path;
    a->parts[a->nparts].member = b->member;
    a->parts[a->nparts].ncontests = b->nparts > 0 ? b->own_contests : b->r.ncontests;
    a->parts[a->nparts].nchoices = b->nparts > 0 ? b->own_choices : b->r.nchoices;
    a->parts[a->nparts].nprecincts = b->nparts > 0 ? b->own_precincts : b->r.nprecincts;
    a->nparts++;
    for (k = 0; k < b->nparts; k++)
    {
        a->parts[a->nparts++] = b->parts[k];
    }
    free(b->parts);
    b->parts = NULL;
    b->nparts = 0;
    b->path = NULL;
    b->member = NULL;
    for (k = 0; k < b->nplaces; k++)
    {
        a->places[a->nplaces++] = b->places[k];
    }
    free(b->places);
    b->places = NULL;
    b->nplaces = 0;
    EeResults_Clear(&a->r);
    a->r = out;
    EeResults_Clear(&b->r);
    ok = TRUE;
done:
    for (k = 0; k < ncmp; k++)
    {
        free(cmp[k].text);
    }
    free(cmp);
    free(skip);
    free(fed);
    return ok;
}

/* The same letters and digits, ignoring case ("Cameron County,TX" and "Cameron County, TX"). */
static BOOL alnum_eq(const wchar_t *a, const wchar_t *b)
{
    for (;;)
    {
        while (*a != L'\0' && !iswalnum(*a))
        {
            a++;
        }
        while (*b != L'\0' && !iswalnum(*b))
        {
            b++;
        }
        if (*a == L'\0' || *b == L'\0')
        {
            return *a == *b;
        }
        if (towlower(*a) != towlower(*b))
        {
            return FALSE;
        }
        a++;
        b++;
    }
}

/* The primary party of every contest with one (contest.party), or NULL when none has one or
 * they differ. */
static const wchar_t *res_one_party(const EeResults *r)
{
    const wchar_t *p = NULL;
    uint32_t c;
    for (c = 0; c < r->ncontests; c++)
    {
        const wchar_t *q = r->contests[c].party;
        if (q == NULL)
        {
            continue;
        }
        if (p != NULL && wcscmp(p, q) != 0)
        {
            return NULL;
        }
        p = q;
    }
    return p;
}

enum
{
    PLACES_NONE,  /* not reports of voting places */
    PLACES_SAME,  /* a place in both: another snapshot of its report (they stay apart) */
    PLACES_APART  /* different places of one election: their counts add up */
};

/* How @p a and @p b relate by voting place. Brazos posts a Hart precinct report of the ballots
 * cast at each vote center; two such reports count different ballots (PLACES_APART) when they
 * name different places, the same county-wide registered voters, and at least half their
 * contests' titles in common. */
static int places_apart(const Parsed *a, const Parsed *b)
{
    const EeResults *big = a->r.ncontests >= b->r.ncontests ? &a->r : &b->r;
    const EeResults *small = big == &a->r ? &b->r : &a->r;
    uint32_t i, k, common = 0;
    if (a->format != EE_RES_FMT_HART_PCT_REPORT || b->format != EE_RES_FMT_HART_PCT_REPORT || a->nplaces == 0 ||
        b->nplaces == 0)
    {
        return PLACES_NONE;
    }
    for (i = 0; i < a->nplaces; i++)
    {
        for (k = 0; k < b->nplaces; k++)
        {
            if (alnum_eq(a->places[i], b->places[k]))
            {
                return PLACES_SAME;
            }
        }
    }
    if (a->r.registered_total == EE_RES_UNKNOWN || a->r.registered_total != b->r.registered_total)
    {
        return PLACES_NONE;
    }
    for (i = 0; i < small->ncontests; i++)
    {
        for (k = 0; k < big->ncontests; k++)
        {
            if (EeResults_NamesMatch(small->contests[i].title, big->contests[k].title))
            {
                common++;
                break;
            }
        }
    }
    return big->ncontests > 0 && common * 2 >= big->ncontests ? PLACES_APART : PLACES_NONE;
}

/* Combine files of one election that one county splits by entity (results report PDFs of
 * the same format, election, date and region with less than half their contests in
 * common; two snapshots of an election share them all and stay apart), or by voting place
 * (places_apart: their counts add up). */
static BOOL combine_split(ParsedList *pl)
{
    size_t i, j, w;
    for (i = 0; i < pl->n; i++)
    {
        Parsed *a = &pl->p[i];
        if (a->path == NULL || (a->format & (EE_RES_FMT_ESS_SUMMARY | EE_RES_FMT_ESS_PRECINCT | EE_RES_FMT_HART_SUMMARY |
                                             EE_RES_FMT_HART_PRECINCT | EE_RES_FMT_HART_PCT_REPORT)) == 0 ||
            a->r.election_name == NULL || a->r.election_date == NULL || a->r.region == NULL)
        {
            continue;
        }
        for (j = i + 1; j < pl->n; j++)
        {
            Parsed *b = &pl->p[j];
            const EeResults *big, *small;
            uint32_t c, d, common = 0;
            int places;
            if (b->path == NULL || b->format != a->format || b->r.election_name == NULL || b->r.election_date == NULL ||
                b->r.region == NULL || !alnum_eq(a->r.election_name, b->r.election_name) ||
                !alnum_eq(a->r.election_date, b->r.election_date) || !alnum_eq(a->r.region, b->r.region))
            {
                continue;
            }
            {
                /* a primary's two parties stay two elections (Cameron's P26 summaries name no
                 * party in the election) */
                const wchar_t *pa = res_one_party(&a->r), *pb = res_one_party(&b->r);
                if (pa != NULL && pb != NULL && wcscmp(pa, pb) != 0)
                {
                    continue;
                }
            }
            places = places_apart(a, b);
            if (places == PLACES_SAME)
            {
                continue;
            }
            if (places == PLACES_APART)
            {
                if (!combine_into(a, b, TRUE))
                {
                    return FALSE;
                }
                continue;
            }
            big = a->r.ncontests >= b->r.ncontests ? &a->r : &b->r;
            small = big == &a->r ? &b->r : &a->r;
            for (c = 0; c < small->ncontests; c++)
            {
                for (d = 0; d < big->ncontests; d++)
                {
                    if (same_contest(small, c, big, d))
                    {
                        common++;
                        break;
                    }
                }
            }
            if (common * 2 >= big->ncontests && big->ncontests > 0)
            {
                continue;
            }
            if (!combine_into(a, b, FALSE))
            {
                return FALSE;
            }
        }
    }
    for (i = 0, w = 0; i < pl->n; i++)
    {
        if (pl->p[i].path != NULL)
        {
            pl->p[w++] = pl->p[i];
        }
        else
        {
            parsed_free(&pl->p[i]);
        }
    }
    pl->n = w;
    return TRUE;
}

EeLoadStatus EeResults_LoadFiles(const wchar_t *const *paths,
                                 uint32_t count,
                                 EeResults **out,
                                 uint32_t *out_count,
                                 volatile LONG *cancel_flag,
                                 EeLoadProgressFn progress_fn,
                                 void *progress_user,
                                 wchar_t *error_message,
                                 size_t error_cch)
{
    ParsedList pl = {0};
    ResLoadCtl ctl = {0};
    EeResults *res = NULL;
    uint32_t ngroups = 0;
    uint32_t *gfirst = NULL; /* per group: index of its first member */
    uint32_t i, g;
    EeLoadStatus status = EeLoadStatus_Error;

    if (out != NULL)
    {
        *out = NULL;
    }
    if (out_count != NULL)
    {
        *out_count = 0;
    }
    if (paths == NULL || count == 0 || out == NULL || out_count == NULL)
    {
        res_set_err(error_message, error_cch, L"Invalid arguments.");
        return EeLoadStatus_Error;
    }
    ctl.cancel_flag = cancel_flag;
    ctl.progress_fn = progress_fn;
    ctl.progress_user = progress_user;
    ctl.nfiles = count;
    t_load = &ctl;
    for (i = 0; i < count; i++)
    {
        ctl.file = i;
        if (cancel_flag != NULL && *cancel_flag != 0)
        {
            status = EeLoadStatus_Cancelled;
            goto cleanup;
        }
        if (progress_fn != NULL)
        {
            EeLoadProgress pr;
            ZeroMemory(&pr, sizeof(pr));
            pr.percent = (uint32_t)((uint64_t)i * 90u / count);
            pr.bytes_read = i;
            pr.bytes_total = count;
            if (!progress_fn(&pr, progress_user))
            {
                status = EeLoadStatus_Cancelled;
                goto cleanup;
            }
        }
        if (!load_path(paths[i], &pl, error_message, error_cch))
        {
            if (cancel_flag != NULL && *cancel_flag != 0)
            {
                status = EeLoadStatus_Cancelled;
            }
            goto cleanup;
        }
    }
    t_load = NULL;

    if (!combine_split(&pl))
    {
        res_set_err(error_message, error_cch, L"Out of memory loading the results.");
        goto cleanup;
    }
    /* Group: same contest list, one file per format per group. */
    gfirst = (uint32_t *)malloc((pl.n + 1) * sizeof(uint32_t));
    if (gfirst == NULL)
    {
        res_set_err(error_message, error_cch, L"Out of memory loading the results.");
        goto cleanup;
    }
    for (i = 0; i < (uint32_t)pl.n; i++)
    {
        uint32_t found = UINT32_MAX;
        for (g = 0; g < ngroups && found == UINT32_MAX; g++)
        {
            uint32_t j;
            BOOL clash = FALSE;
            for (j = 0; j < i; j++)
            {
                if (pl.p[j].group == g && pl.p[j].format == pl.p[i].format)
                {
                    clash = TRUE;
                    break;
                }
            }
            if (!clash && similarity(&pl.p[gfirst[g]].r, &pl.p[i].r) >= 0.8)
            {
                found = g;
            }
        }
        if (found == UINT32_MAX)
        {
            found = ngroups;
            gfirst[ngroups++] = i;
        }
        pl.p[i].group = found;
    }

    res = (EeResults *)calloc(ngroups, sizeof(EeResults));
    if (res == NULL)
    {
        res_set_err(error_message, error_cch, L"Out of memory loading the results.");
        goto cleanup;
    }
    for (g = 0; g < ngroups; g++)
    {
        uint32_t prim = UINT32_MAX;
        size_t src_cap = 0, issue_cap = 0;
        uint32_t own_issues;
        EeResults *dst = &res[g];
        EeResults_Init(dst);
        for (i = 0; i < (uint32_t)pl.n; i++)
        {
            if (pl.p[i].group == g && (prim == UINT32_MAX || format_rank(pl.p[i].format) >
                                                                 format_rank(pl.p[prim].format)))
            {
                prim = i;
            }
        }
        /* The shown file's data moves into the result, with its own load issues. */
        *dst = pl.p[prim].r;
        EeResults_Init(&pl.p[prim].r);
        own_issues = dst->nissues;
        issue_cap = dst->nissues;
        (void)own_issues; /* (their sources: this file 0, its combined parts 1..) */
        dst->sources = NULL;
        dst->nsources = 0;
        dst->formats = 0;
        pl.p[prim].r.ncontests = dst->ncontests; /* for the source summary */
        pl.p[prim].r.nchoices = dst->nchoices;
        pl.p[prim].r.nprecincts = dst->nprecincts;
        if (!add_source(dst, &src_cap, &pl.p[prim], TRUE))
        {
            res_set_err(error_message, error_cch, L"Out of memory loading the results.");
            goto cleanup;
        }
        pl.p[prim].r.ncontests = pl.p[prim].r.nchoices = pl.p[prim].r.nprecincts = 0;
        for (i = 0; i < (uint32_t)pl.n; i++)
        {
            Parsed *p = &pl.p[i];
            uint32_t k;
            uint32_t sidx;
            if (p->group != g || i == prim)
            {
                continue;
            }
            sidx = dst->nsources;
            if (!add_source(dst, &src_cap, p, FALSE))
            {
                res_set_err(error_message, error_cch, L"Out of memory loading the results.");
                goto cleanup;
            }
            /* The other file's own load notes (one another file of the election already gave,
             * such as the same report saved in another format, is not repeated), then the
             * cross-check. */
            for (k = 0; k < p->r.nissues; k++)
            {
                uint32_t e;
                for (e = 0; e < dst->nissues && wcscmp(dst->issues[e].text, p->r.issues[k].text) != 0; e++)
                {
                }
                if (e < dst->nissues)
                {
                    continue;
                }
                if (res_grow((void **)&dst->issues,
                             &issue_cap,
                             (size_t)dst->nissues + 1,
                             sizeof(EeResultsIssue)))
                {
                    dst->issues[dst->nissues].source = sidx + p->r.issues[k].source;
                    dst->issues[dst->nissues].text = p->r.issues[k].text;
                    p->r.issues[k].text = NULL;
                    dst->nissues++;
                }
            }
            cross_check(dst, &issue_cap, sidx, dst, &p->r);
            adopt_meta(dst, &p->r);
            adopt_figures(dst, &p->r);
        }
    }
    if (progress_fn != NULL)
    {
        EeLoadProgress pr;
        ZeroMemory(&pr, sizeof(pr));
        pr.percent = 100;
        pr.bytes_read = count;
        pr.bytes_total = count;
        progress_fn(&pr, progress_user);
    }
    *out = res;
    *out_count = ngroups;
    res = NULL;
    status = EeLoadStatus_Ok;

cleanup:
    t_load = NULL;
    if (res != NULL)
    {
        EeResults_FreeArray(res, ngroups);
    }
    for (i = 0; i < (uint32_t)pl.n; i++)
    {
        parsed_free(&pl.p[i]);
    }
    free(pl.p);
    free(gfirst);
    return status;
}

BOOL EeResults_Tabulate(const EeResults *r,
                        const uint8_t *precinct_mask,
                        const uint8_t *vt_mask,
                        int64_t *choice_totals,
                        int64_t *choice_vt,
                        int64_t *over,
                        int64_t *under)
{
    uint32_t nvt = EE_RESULTS_NVT(r);
    BOOL exact = TRUE;
    BOOL masked = precinct_mask != NULL || vt_mask != NULL;
    uint32_t c, k, p, v;
    if (choice_vt != NULL)
    {
        memset(choice_vt, 0, (size_t)r->nchoices * r->nvt * sizeof(int64_t));
    }
    for (c = 0; c < r->ncontests; c++)
    {
        const EeResultsContest *ct = &r->contests[c];
        if (ct->counts == NULL || !masked)
        {
            for (k = 0; k < ct->nchoices; k++)
            {
                choice_totals[ct->first_choice + k] = r->choices[ct->first_choice + k].total;
            }
            if (ct->counts == NULL && masked)
            {
                exact = FALSE;
            }
        }
        else
        {
            if (ct->nprotected > 0)
            {
                exact = FALSE;
            }
            for (k = 0; k < ct->nchoices; k++)
            {
                int64_t sum = 0;
                for (p = 0; p < ct->npre; p++)
                {
                    const int32_t *cell = ct->counts + ((size_t)k * ct->npre + p) * nvt;
                    if (precinct_mask != NULL && !precinct_mask[ct->pre[p]])
                    {
                        continue;
                    }
                    for (v = 0; v < nvt; v++)
                    {
                        if (r->nvt > 0 && vt_mask != NULL && !vt_mask[v])
                        {
                            continue;
                        }
                        sum += cell[v];
                    }
                }
                choice_totals[ct->first_choice + k] = sum;
            }
        }
        if (choice_vt != NULL && ct->counts != NULL && r->nvt > 0)
        {
            for (k = 0; k < ct->nchoices; k++)
            {
                for (p = 0; p < ct->npre; p++)
                {
                    const int32_t *cell = ct->counts + ((size_t)k * ct->npre + p) * nvt;
                    if (precinct_mask != NULL && !precinct_mask[ct->pre[p]])
                    {
                        continue;
                    }
                    for (v = 0; v < r->nvt; v++)
                    {
                        choice_vt[(size_t)(ct->first_choice + k) * r->nvt + v] += cell[v];
                    }
                }
            }
        }
        if (over != NULL || under != NULL)
        {
            int64_t so = 0, su = 0;
            if (!ct->has_over_under)
            {
                /* not reported */
            }
            else if (ct->over == NULL || precinct_mask == NULL)
            {
                so = ct->over_total;
                su = ct->under_total;
                if (ct->over == NULL && precinct_mask != NULL)
                {
                    exact = FALSE;
                }
            }
            else
            {
                for (p = 0; p < ct->npre; p++)
                {
                    if (precinct_mask[ct->pre[p]])
                    {
                        so += ct->over[p];
                        su += ct->under[p];
                    }
                }
            }
            if (over != NULL)
            {
                over[c] = so;
            }
            if (under != NULL)
            {
                under[c] = su;
            }
        }
    }
    return exact;
}

const wchar_t *EeResults_FormatLabel(uint32_t format)
{
    return format_label(format);
}

/* -------------------------------------------------------------------------- */
/* Results from another source's tabulation (a CVR), and compare             */
/* -------------------------------------------------------------------------- */

/* "Mayor (45918)" -> "Mayor": drop a trailing " (digits)" (a CVR contest id). */
/* N for a ranked-choice contest's rank column "MAYOR (Rank N)" (dominion_cvr.c), else 0. */
static int tally_rank(const wchar_t *s)
{
    const wchar_t *p = wcsstr(s, L" (Rank ");
    const wchar_t *q;
    int n = 0;
    if (p == NULL)
    {
        return 0;
    }
    for (q = p + 7; *q >= L'0' && *q <= L'9'; q++)
    {
        n = n * 10 + (*q - L'0');
    }
    return q > p + 7 && q[0] == L')' && q[1] == L'\0' ? n : 0;
}

static wchar_t *tally_contest_name(const wchar_t *s)
{
    wchar_t *d = wdup_norm(s);
    size_t n, k;
    if (d == NULL)
    {
        return NULL;
    }
    if (tally_rank(d) == 1)
    {
        *wcsstr(d, L" (Rank ") = L'\0'; /* first choices: results report these */
    }
    n = wcslen(d);
    if (n >= 4 && d[n - 1] == L')')
    {
        k = n - 1;
        while (k > 0 && d[k - 1] >= L'0' && d[k - 1] <= L'9')
        {
            k--;
        }
        if (k < n - 1 && k >= 2 && d[k - 1] == L'(' && d[k - 2] == L' ')
        {
            d[k - 2] = L'\0';
        }
    }
    return d;
}

/* "Kara King (EC12)" -> "Kara King": drop a trailing " (code)" whose code has a digit and
 * no space (a CVR choice id; "(R) Ted Cruz" and "(DEM)" are kept). */
static wchar_t *tally_choice_name(const wchar_t *s)
{
    wchar_t *d = wdup_norm(s);
    wchar_t *open;
    size_t n;
    if (d == NULL)
    {
        return NULL;
    }
    n = wcslen(d);
    if (n >= 4 && d[n - 1] == L')' && (open = wcsrchr(d, L'(')) != NULL && open > d &&
        open[-1] == L' ')
    {
        const wchar_t *q;
        BOOL digit = FALSE, space = FALSE;
        for (q = open + 1; q < d + n - 1; q++)
        {
            digit = digit || (*q >= L'0' && *q <= L'9');
            space = space || is_ws(*q);
        }
        if (digit && !space && (size_t)((d + n - 1) - (open + 1)) <= 12)
        {
            open[-1] = L'\0';
        }
    }
    return d;
}

/* 1 = over votes, 2 = under votes, 0 = a choice. */
static int tally_special(const wchar_t *c)
{
    if (wieq(c, L"overvote") || wieq(c, L"overvotes") || wieq(c, L"over votes"))
    {
        return 1;
    }
    if (wieq(c, L"undervote") || wieq(c, L"undervotes") || wieq(c, L"under votes"))
    {
        return 2;
    }
    return 0;
}

typedef struct TallyContest
{
    uint32_t key;
    wchar_t *title;
    wchar_t **choices;
    int64_t *tot;
    uint32_t nch;
    size_t cap;
    BOOL ou;
    int64_t over, under;
} TallyContest;

/* After a hyphen and any spaces past it, when a letter follows: where it starts, else NULL. */
static const wchar_t *pct_hyphen_letter(const wchar_t *s)
{
    if (*s != L'-')
    {
        return NULL;
    }
    do
    {
        s++;
    } while (*s == L' ');
    return iswalpha(*s) ? s : NULL;
}

/* The same precinct name, ignoring case and spaces beside a hyphen ("9-MFISD" in a Hart HVS
 * CVR, "9 - MFISD" in its results). Between a digit and a letter the hyphen may be missing
 * on one side (Tarrant G20's Hart CVR writes limited ballot split "2112L01", its Clarity
 * results "2112 - L01"). */
static BOOL pct_name_eq(const wchar_t *a, const wchar_t *b)
{
    wchar_t prev = L'\0';
    for (;;)
    {
        const wchar_t *t;
        if (*a == L' ' && (a[1] == L'-' || (a[1] == L' ' && a[2] == L'-')))
        {
            a++;
            continue;
        }
        if (*b == L' ' && (b[1] == L'-' || (b[1] == L' ' && b[2] == L'-')))
        {
            b++;
            continue;
        }
        if (iswdigit(prev) && *a != *b)
        {
            if ((t = pct_hyphen_letter(a)) != NULL && iswalpha(*b))
            {
                a = t;
            }
            else if ((t = pct_hyphen_letter(b)) != NULL && iswalpha(*a))
            {
                b = t;
            }
        }
        if (towupper(*a) != towupper(*b))
        {
            return FALSE;
        }
        if (*a == L'\0')
        {
            return TRUE;
        }
        prev = *a;
        if (*a == L'-')
        {
            do
            {
                a++;
            } while (*a == L' ');
            do
            {
                b++;
            } while (*b == L' ');
            continue;
        }
        a++;
        b++;
    }
}

const wchar_t *EeResults_MatchPrecinctName(const EeResults *r, const wchar_t *name)
{
    const wchar_t *best = NULL;
    size_t best_len = 0;
    uint32_t p;
    if (r == NULL || name == NULL)
    {
        return NULL;
    }
    for (p = 0; p < r->nprecincts; p++)
    {
        const wchar_t *pn = r->precincts[p].name;
        if (pn != NULL && pn[0] != L'\0' && (wcscmp(pn, name) == 0 || pct_name_eq(pn, name)))
        {
            return pn;
        }
    }
    for (p = 0; p < r->nprecincts; p++)
    {
        const wchar_t *pn = r->precincts[p].name;
        size_t len;
        if (pn == NULL || pn[0] == L'\0')
        {
            continue;
        }
        len = wcslen(pn);
        if (len > best_len && wcsncmp(name, pn, len) == 0 && !iswdigit(name[len]))
        {
            best = pn;
            best_len = len;
        }
    }
    if (best == NULL && iswdigit(name[0]))
    {
        /* A Hart precinct and 3-digit ballot style with no separator (Tarrant G24's
         * "2112132" is precinct 2112, style 132; the same CVR also writes "2112-132"): when
         * every all-digit results precinct is N digits, an N + 3 digit name counts for the
         * precinct its first N digits name. Names with other characters do not count toward
         * N (Tarrant L26's Clarity results also list empty entity portions, "1158 - SAR",
         * beside "1158", which carries all its votes). */
        size_t n = wcslen(name), plen = 0, k;
        BOOL uniform = TRUE;
        for (k = 0; k < n; k++)
        {
            if (!iswdigit(name[k]))
            {
                return NULL;
            }
        }
        for (p = 0; p < r->nprecincts && uniform; p++)
        {
            const wchar_t *pn = r->precincts[p].name;
            size_t len;
            if (pn == NULL || pn[0] == L'\0')
            {
                continue;
            }
            len = wcslen(pn);
            for (k = 0; k < len && iswdigit(pn[k]); k++)
            {
            }
            if (k < len)
            {
                continue; /* not all digits */
            }
            if (plen == 0)
            {
                plen = len;
            }
            uniform = len == plen;
        }
        if (uniform && plen > 0 && n == plen + 3)
        {
            for (p = 0; p < r->nprecincts; p++)
            {
                const wchar_t *pn = r->precincts[p].name;
                if (pn != NULL && wcslen(pn) == plen && iswdigit(pn[0]) && wcsncmp(name, pn, plen) == 0)
                {
                    return pn;
                }
            }
        }
    }
    return best;
}

BOOL EeResults_FromTally(const EeResultsTallyItem *items,
                         uint32_t n,
                         int64_t ballots,
                         EeResults *out)
{
    TallyContest *tc = NULL;
    size_t ntc = 0, captc = 0;
    uint32_t *ic = NULL, *ich = NULL;
    BOOL ok = TRUE, by_precinct = FALSE;
    uint32_t i, last = UINT32_MAX;
    size_t t;
    ResBuilder b;

    EeResults_Init(out);
    ic = (uint32_t *)malloc(((size_t)n + 1) * sizeof(uint32_t));
    ich = (uint32_t *)malloc(((size_t)n + 1) * sizeof(uint32_t));
    if (ic == NULL || ich == NULL)
    {
        free(ic);
        free(ich);
        return FALSE;
    }
    for (i = 0; i < n; i++)
    {
        by_precinct = by_precinct || items[i].precinct != NULL;
    }
    /* Pass 1: contests and choices in first-seen order. */
    for (i = 0; i < n && ok; i++)
    {
        const EeResultsTallyItem *it = &items[i];
        TallyContest *c;
        int sp;
        if (it->contest != NULL && tally_rank(it->contest) >= 2)
        {
            ic[i] = UINT32_MAX; /* a later choice of a ranked-choice contest: results report the first */
            continue;
        }
        if (last == UINT32_MAX || tc[last].key != it->contest_key)
        {
            for (last = 0; last < ntc && tc[last].key != it->contest_key; last++)
            {
            }
            if (last == ntc)
            {
                if (!res_grow((void **)&tc, &captc, ntc + 1, sizeof(TallyContest)))
                {
                    ok = FALSE;
                    break;
                }
                ZeroMemory(&tc[ntc], sizeof(TallyContest));
                tc[ntc].key = it->contest_key;
                tc[ntc].title = tally_contest_name(it->contest != NULL ? it->contest : L"");
                ok = tc[ntc].title != NULL;
                ntc++;
            }
        }
        c = &tc[last];
        ic[i] = last;
        sp = tally_special(it->choice != NULL ? it->choice : L"");
        if (sp != 0)
        {
            c->ou = TRUE;
            ich[i] = sp == 1 ? RES_OVER : RES_UNDER;
            if (sp == 1)
            {
                c->over += it->votes;
            }
            else
            {
                c->under += it->votes;
            }
        }
        else
        {
            wchar_t *name = tally_choice_name(it->choice != NULL ? it->choice : L"");
            uint32_t k;
            if (name == NULL)
            {
                ok = FALSE;
                break;
            }
            for (k = 0; k < c->nch && wcscmp(c->choices[k], name) != 0; k++)
            {
            }
            if (k == c->nch)
            {
                size_t cap = c->cap;
                if (!res_grow((void **)&c->choices, &cap, (size_t)c->nch + 1, sizeof(wchar_t *)) ||
                    !res_grow((void **)&c->tot, &c->cap, (size_t)c->nch + 1, sizeof(int64_t)))
                {
                    free(name);
                    ok = FALSE;
                    break;
                }
                if (cap > c->cap) /* keep both arrays at the larger capacity */
                {
                    ok = res_grow((void **)&c->tot, &c->cap, cap, sizeof(int64_t));
                }
                c->choices[c->nch] = name;
                c->tot[c->nch] = 0;
                c->nch++;
            }
            else
            {
                free(name);
            }
            c->tot[k] += it->votes;
            ich[i] = k;
        }
    }
    /* Build. */
    if (ok)
    {
        b_init(&b, out);
        for (t = 0; t < ntc && !b.oom; t++)
        {
            uint32_t ci = b_contest(&b, tc[t].title, 0, -1);
            uint32_t k;
            if (b.oom)
            {
                break;
            }
            out->contests[ci].has_over_under = tc[t].ou;
            if (!by_precinct)
            {
                out->contests[ci].over_total = tc[t].over;
                out->contests[ci].under_total = tc[t].under;
            }
            for (k = 0; k < tc[t].nch; k++)
            {
                b_choice(&b, tc[t].choices[k], NULL, by_precinct ? EE_RES_UNKNOWN : tc[t].tot[k]);
            }
        }
        if (by_precinct)
        {
            for (i = 0; i < n && !b.oom; i++)
            {
                if (items[i].precinct != NULL && ic[i] != UINT32_MAX)
                {
                    b_count(&b, ic[i], ich[i], b_pre(&b, items[i].precinct), 0, items[i].votes);
                }
            }
        }
        ok = !b.oom && b_finish(&b);
        b_free(&b);
        if (ok)
        {
            out->ballots_total = ballots;
        }
        else
        {
            EeResults_Clear(out);
        }
    }
    for (t = 0; t < ntc; t++)
    {
        uint32_t k;
        for (k = 0; k < tc[t].nch; k++)
        {
            free(tc[t].choices[k]);
        }
        free(tc[t].choices);
        free(tc[t].tot);
        free(tc[t].title);
    }
    free(tc);
    free(ic);
    free(ich);
    return ok;
}

typedef struct DiffList
{
    EeResultsDiff *d;
    size_t n, cap;
    BOOL oom;
} DiffList;

static void dl_add(DiffList *l,
                   const wchar_t *contest,
                   const wchar_t *choice,
                   const wchar_t *precinct,
                   const wchar_t *vote_type,
                   uint8_t kind,
                   int64_t a,
                   int64_t b,
                   uint8_t status)
{
    EeResultsDiff *d;
    if (l->oom || !res_grow((void **)&l->d, &l->cap, l->n + 1, sizeof(EeResultsDiff)))
    {
        l->oom = TRUE;
        return;
    }
    d = &l->d[l->n];
    ZeroMemory(d, sizeof(*d));
    d->contest = contest != NULL ? wdup(contest) : NULL;
    d->choice = choice != NULL ? wdup(choice) : NULL;
    d->precinct = precinct != NULL ? wdup(precinct) : NULL;
    d->vote_type = vote_type != NULL ? wdup(vote_type) : NULL;
    d->kind = kind;
    d->status = status;
    d->a = a;
    d->b = b;
    l->n++;
    if ((contest != NULL && d->contest == NULL) || (choice != NULL && d->choice == NULL) ||
        (precinct != NULL && d->precinct == NULL) || (vote_type != NULL && d->vote_type == NULL))
    {
        l->oom = TRUE;
    }
}

static uint8_t diff_status(int64_t a, int64_t b)
{
    if (a == EE_RES_UNKNOWN || b == EE_RES_UNKNOWN)
    {
        return a == b ? EE_DIFF_MATCH : EE_DIFF_NOT_REPORTED;
    }
    return a == b ? EE_DIFF_MATCH : EE_DIFF_DIFFERS;
}

/* Is a contest counted under a precinct mask (a contest with no included precinct is
 * not, like in the results window)? */
static BOOL contest_counted(const EeResultsContest *ct, const uint8_t *pmask)
{
    uint32_t p;
    if (pmask == NULL || ct->counts == NULL)
    {
        return TRUE;
    }
    for (p = 0; p < ct->npre; p++)
    {
        if (pmask[ct->pre[p]])
        {
            return TRUE;
        }
    }
    return FALSE;
}

/* Ballots cast (or registered voters) over the included precincts. */
static int64_t turnout_of(const EeResults *r, const uint8_t *pmask, BOOL registered)
{
    int64_t s = 0;
    uint32_t p;
    if (pmask == NULL)
    {
        return registered ? r->registered_total : r->ballots_total;
    }
    for (p = 0; p < r->nprecincts; p++)
    {
        int64_t v = registered ? r->precincts[p].registered : r->precincts[p].ballots;
        if (!pmask[p])
        {
            continue;
        }
        if (v == EE_RES_UNKNOWN)
        {
            return EE_RES_UNKNOWN;
        }
        s += v;
    }
    return s;
}

/* One precinct's votes for a choice (local precinct p), over the included vote types. */
static int64_t cell_votes(const EeResults *r,
                          const EeResultsContest *ct,
                          uint32_t k,
                          uint32_t p,
                          const uint8_t *vmask)
{
    uint32_t nvt = EE_RESULTS_NVT(r);
    const int32_t *cell = ct->counts + ((size_t)k * ct->npre + p) * nvt;
    int64_t s = 0;
    uint32_t v;
    for (v = 0; v < nvt; v++)
    {
        if (r->nvt == 0 || vmask == NULL || vmask[v])
        {
            s += cell[v];
        }
    }
    return s;
}

typedef struct CmpCtx
{
    const EeResults *a, *b;
    const uint8_t *apm, *avm, *bpm, *bvm;
    int64_t *ta, *tb, *tva, *tvb, *oa, *ua, *ob, *ub;
    uint32_t *a2b_pre; /* a precinct -> b precinct (by name), or UINT32_MAX */
    uint32_t *blocal;  /* b precinct -> local index in the current b contest */
    uint8_t *bseen;    /* b local precincts matched in the current choice */
    uint32_t *vmap;    /* a vote type -> b vote type, or NULL when not comparable */
    const uint32_t *ga, *gb; /* the current contests' choice groups (cmp_choice_groups) */
    DiffList *l;
} CmpCtx;

/* Each choice's group in a contest: the first choice of the same name (EeResults_NamesMatch).
 * A group is compared as one choice: Dallas's Clarity results list each CFBISD at-large
 * candidate twice (two ballot styles order the contest differently), the CVR once. */
static uint32_t *cmp_choice_groups(const EeResults *r, const EeResultsContest *ct)
{
    uint32_t *g = (uint32_t *)malloc(((size_t)ct->nchoices + 1) * sizeof(uint32_t));
    uint32_t i, k;
    if (g == NULL)
    {
        return NULL;
    }
    for (i = 0; i < ct->nchoices; i++)
    {
        const wchar_t *name = r->choices[ct->first_choice + i].name;
        for (k = 0; k < i; k++)
        {
            if (g[k] == k && EeResults_NamesMatch(name, r->choices[ct->first_choice + k].name))
            {
                break;
            }
        }
        g[i] = k;
    }
    return g;
}

/* A group's figure: t holds stride figures per choice (contest-wide), off picks one. */
static int64_t cmp_group_sum(const int64_t *t,
                             const EeResultsContest *ct,
                             const uint32_t *grp,
                             uint32_t lead,
                             size_t stride,
                             size_t off)
{
    int64_t s = 0;
    uint32_t k;
    for (k = lead; k < ct->nchoices; k++)
    {
        if (grp[k] == lead)
        {
            int64_t v = t[(size_t)(ct->first_choice + k) * stride + off];
            if (v == EE_RES_UNKNOWN)
            {
                return EE_RES_UNKNOWN;
            }
            s += v;
        }
    }
    return s;
}

/* A group's votes in one precinct (local p): over the included vote types, or in vote type
 * vt when vt >= 0. */
static int64_t cmp_group_cell(const EeResults *r,
                              const EeResultsContest *ct,
                              const uint32_t *grp,
                              uint32_t lead,
                              uint32_t p,
                              const uint8_t *vmask,
                              int vt)
{
    uint32_t nvt = EE_RESULTS_NVT(r), k;
    int64_t s = 0;
    for (k = lead; k < ct->nchoices; k++)
    {
        if (grp[k] == lead)
        {
            s += vt < 0 ? cell_votes(r, ct, k, p, vmask)
                        : ct->counts[((size_t)k * ct->npre + p) * nvt + (uint32_t)vt];
        }
    }
    return s;
}

/* A choice name without what one source adds to it: a translation in parentheses at the end
 * (Dallas's Clarity results "For (A Favor)" / "Against (En Contra)", its CVR "For" /
 * "Against") and a no-party mark at the end ("NP", "(NP)"). FALSE when nothing was dropped
 * or nothing would be left. */
static BOOL cmp_choice_core(const wchar_t *s, wchar_t *buf, size_t cch)
{
    BOOL cut = FALSE;
    if (s == NULL || FAILED(StringCchCopyW(buf, cch, s)))
    {
        return FALSE;
    }
    for (;;)
    {
        size_t n = wcslen(buf);
        while (n > 0 && is_ws(buf[n - 1]))
        {
            n--;
        }
        buf[n] = L'\0';
        if (n > 1 && buf[n - 1] == L')')
        {
            size_t o = n - 1;
            int depth = 0;
            for (;;)
            {
                if (buf[o] == L')')
                {
                    depth++;
                }
                else if (buf[o] == L'(' && --depth == 0)
                {
                    break;
                }
                if (o == 0)
                {
                    break;
                }
                o--;
            }
            if (depth == 0 && o > 0 && is_ws(buf[o - 1]))
            {
                buf[o] = L'\0';
                cut = TRUE;
                continue;
            }
        }
        else if (n > 3 && towupper(buf[n - 2]) == L'N' && towupper(buf[n - 1]) == L'P' && is_ws(buf[n - 3]))
        {
            buf[n - 2] = L'\0';
            cut = TRUE;
            continue;
        }
        break;
    }
    {
        const wchar_t *t = buf;
        while (is_ws(*t))
        {
            t++;
        }
        return cut && *t != L'\0';
    }
}

/* Do two choice names match once what one source adds is dropped (cmp_choice_core)? */
static BOOL cmp_choice_loose(const wchar_t *a, const wchar_t *b)
{
    wchar_t ka[512], kb[512];
    BOOL ca = cmp_choice_core(a, ka, ARRAYSIZE(ka));
    BOOL cb = cmp_choice_core(b, kb, ARRAYSIZE(kb));
    if (!ca && !cb)
    {
        return FALSE;
    }
    return EeResults_NamesMatch(ca ? ka : a, cb ? kb : b);
}

/* Precinct (and vote type) rows of one matched choice (choice groups i and j): only the
 * differing ones. */
static void cmp_precincts(CmpCtx *x,
                          const EeResultsContest *pc,
                          uint32_t i,
                          const EeResultsContest *qc,
                          uint32_t j)
{
    const EeResults *a = x->a, *b = x->b;
    const wchar_t *choice = a->choices[pc->first_choice + i].name;
    uint32_t p, q, v;
    for (q = 0; q < qc->npre; q++)
    {
        x->blocal[qc->pre[q]] = q;
        x->bseen[q] = 0;
    }
    for (p = 0; p < pc->npre; p++)
    {
        uint32_t ag = pc->pre[p];
        uint32_t bg = x->a2b_pre[ag];
        uint32_t lq = bg != UINT32_MAX ? x->blocal[bg] : UINT32_MAX;
        BOOL ain = x->apm == NULL || x->apm[ag];
        BOOL bin = lq != UINT32_MAX && (x->bpm == NULL || x->bpm[bg]);
        int64_t va = ain ? cmp_group_cell(a, pc, x->ga, i, p, x->avm, -1) : EE_RES_UNKNOWN;
        int64_t vb = bin ? cmp_group_cell(b, qc, x->gb, j, lq, x->bvm, -1) : EE_RES_UNKNOWN;
        if (lq != UINT32_MAX)
        {
            x->bseen[lq] = 1;
        }
        if (!ain && !bin)
        {
            continue;
        }
        if (va == EE_RES_UNKNOWN || vb == EE_RES_UNKNOWN)
        {
            int64_t only = va != EE_RES_UNKNOWN ? va : vb;
            if (only != 0)
            {
                dl_add(x->l,
                       pc->title,
                       choice,
                       a->precincts[ag].name,
                       NULL,
                       EE_DIFFROW_CHOICE,
                       va,
                       vb,
                       va != EE_RES_UNKNOWN ? EE_DIFF_ONLY_A : EE_DIFF_ONLY_B);
            }
            continue;
        }
        if (va != vb)
        {
            dl_add(x->l,
                   pc->title,
                   choice,
                   a->precincts[ag].name,
                   NULL,
                   EE_DIFFROW_CHOICE,
                   va,
                   vb,
                   EE_DIFF_DIFFERS);
        }
        if (x->vmap != NULL)
        {
            for (v = 0; v < a->nvt; v++)
            {
                int64_t ca, cb;
                if ((x->avm != NULL && !x->avm[v]) || (x->bvm != NULL && !x->bvm[x->vmap[v]]))
                {
                    continue;
                }
                ca = cmp_group_cell(a, pc, x->ga, i, p, NULL, (int)v);
                cb = cmp_group_cell(b, qc, x->gb, j, lq, NULL, (int)x->vmap[v]);
                if (ca != cb)
                {
                    dl_add(x->l,
                           pc->title,
                           choice,
                           a->precincts[ag].name,
                           a->vote_types[v],
                           EE_DIFFROW_CHOICE,
                           ca,
                           cb,
                           EE_DIFF_DIFFERS);
                }
            }
        }
    }
    for (q = 0; q < qc->npre; q++)
    {
        uint32_t bg = qc->pre[q];
        if (!x->bseen[q] && (x->bpm == NULL || x->bpm[bg]))
        {
            int64_t vb = cmp_group_cell(b, qc, x->gb, j, q, x->bvm, -1);
            if (vb != 0)
            {
                dl_add(x->l,
                       pc->title,
                       choice,
                       b->precincts[bg].name,
                       NULL,
                       EE_DIFFROW_CHOICE,
                       EE_RES_UNKNOWN,
                       vb,
                       EE_DIFF_ONLY_B);
            }
        }
        x->blocal[bg] = UINT32_MAX;
    }
}

static void cmp_contests(CmpCtx *x, uint32_t c, uint32_t k)
{
    const EeResults *a = x->a, *b = x->b;
    const EeResultsContest *pc = &a->contests[c];
    const EeResultsContest *qc = &b->contests[k];
    uint8_t *used = (uint8_t *)calloc((size_t)qc->nchoices + 1, 1);
    uint32_t *pair = (uint32_t *)malloc(((size_t)pc->nchoices + 1) * sizeof(uint32_t));
    uint32_t *ga = cmp_choice_groups(a, pc), *gb = cmp_choice_groups(b, qc);
    BOOL detail = pc->counts != NULL && qc->counts != NULL;
    uint32_t i, j, v;
    if (used == NULL || pair == NULL || ga == NULL || gb == NULL)
    {
        x->l->oom = TRUE;
        free(used);
        free(pair);
        free(ga);
        free(gb);
        return;
    }
    x->ga = ga;
    x->gb = gb;
    /* Pair the choice groups by name; then the ones left whose names differ only by what one
     * source adds (cmp_choice_loose), when each has just one such partner. */
    for (i = 0; i < pc->nchoices; i++)
    {
        const wchar_t *name = a->choices[pc->first_choice + i].name;
        pair[i] = UINT32_MAX;
        if (ga[i] != i)
        {
            continue;
        }
        for (j = 0; j < qc->nchoices; j++)
        {
            if (gb[j] == j && !used[j] && EeResults_NamesMatch(name, b->choices[qc->first_choice + j].name))
            {
                pair[i] = j;
                used[j] = 1;
                break;
            }
        }
    }
    for (i = 0; i < pc->nchoices; i++)
    {
        const wchar_t *name = a->choices[pc->first_choice + i].name;
        uint32_t found = UINT32_MAX, n = 0, i2, back = 0;
        if (ga[i] != i || pair[i] != UINT32_MAX)
        {
            continue;
        }
        for (j = 0; j < qc->nchoices; j++)
        {
            if (gb[j] == j && !used[j] && cmp_choice_loose(name, b->choices[qc->first_choice + j].name))
            {
                found = j;
                n++;
            }
        }
        if (n != 1)
        {
            continue;
        }
        for (i2 = 0; i2 < pc->nchoices; i2++)
        {
            if (ga[i2] == i2 && pair[i2] == UINT32_MAX &&
                cmp_choice_loose(a->choices[pc->first_choice + i2].name, b->choices[qc->first_choice + found].name))
            {
                back++;
            }
        }
        if (back == 1)
        {
            pair[i] = found;
            used[found] = 1;
        }
    }
    for (i = 0; i < pc->nchoices; i++)
    {
        const wchar_t *name = a->choices[pc->first_choice + i].name;
        int64_t va;
        if (ga[i] != i)
        {
            continue;
        }
        va = cmp_group_sum(x->ta, pc, ga, i, 1, 0);
        j = pair[i];
        if (j == UINT32_MAX)
        {
            dl_add(x->l,
                   pc->title,
                   name,
                   NULL,
                   NULL,
                   EE_DIFFROW_CHOICE,
                   va,
                   va == 0 ? 0 : EE_RES_UNKNOWN,
                   va == 0 ? EE_DIFF_MATCH : EE_DIFF_ONLY_A);
            continue;
        }
        {
            int64_t vb = cmp_group_sum(x->tb, qc, gb, j, 1, 0);
            dl_add(x->l,
                   pc->title,
                   name,
                   NULL,
                   NULL,
                   EE_DIFFROW_CHOICE,
                   va,
                   vb,
                   diff_status(va, vb));
        }
        if (detail && x->vmap != NULL)
        {
            for (v = 0; v < a->nvt; v++)
            {
                int64_t ca, cb;
                if ((x->avm != NULL && !x->avm[v]) || (x->bvm != NULL && !x->bvm[x->vmap[v]]))
                {
                    continue;
                }
                ca = cmp_group_sum(x->tva, pc, ga, i, a->nvt, v);
                cb = cmp_group_sum(x->tvb, qc, gb, j, b->nvt, x->vmap[v]);
                if (ca != cb)
                {
                    dl_add(x->l,
                           pc->title,
                           name,
                           NULL,
                           a->vote_types[v],
                           EE_DIFFROW_CHOICE,
                           ca,
                           cb,
                           EE_DIFF_DIFFERS);
                }
            }
        }
        if (detail)
        {
            cmp_precincts(x, pc, i, qc, j);
        }
    }
    for (j = 0; j < qc->nchoices; j++)
    {
        if (gb[j] == j && !used[j])
        {
            int64_t vb = cmp_group_sum(x->tb, qc, gb, j, 1, 0);
            dl_add(x->l,
                   pc->title,
                   b->choices[qc->first_choice + j].name,
                   NULL,
                   NULL,
                   EE_DIFFROW_CHOICE,
                   vb == 0 ? 0 : EE_RES_UNKNOWN,
                   vb,
                   vb == 0 ? EE_DIFF_MATCH : EE_DIFF_ONLY_B);
        }
    }
    if (pc->has_over_under || qc->has_over_under)
    {
        int64_t oa = pc->has_over_under ? x->oa[c] : EE_RES_UNKNOWN;
        int64_t ob = qc->has_over_under ? x->ob[k] : EE_RES_UNKNOWN;
        int64_t ua = pc->has_over_under ? x->ua[c] : EE_RES_UNKNOWN;
        int64_t ub = qc->has_over_under ? x->ub[k] : EE_RES_UNKNOWN;
        dl_add(x->l,
               pc->title,
               L"Over Votes",
               NULL,
               NULL,
               EE_DIFFROW_OVER,
               oa,
               ob,
               diff_status(oa, ob));
        dl_add(x->l,
               pc->title,
               L"Under Votes",
               NULL,
               NULL,
               EE_DIFFROW_UNDER,
               ua,
               ub,
               diff_status(ua, ub));
    }
    x->ga = NULL;
    x->gb = NULL;
    free(used);
    free(pair);
    free(ga);
    free(gb);
}

/* All rows of a contest only one side has. */
static void cmp_one_side(DiffList *l,
                         const EeResults *r,
                         const EeResultsContest *ct,
                         const int64_t *tot,
                         const int64_t *ovr,
                         const int64_t *und,
                         uint32_t c,
                         BOOL side_a)
{
    uint32_t i;
    int k;
    for (i = 0; i <= ct->nchoices + 1; i++)
    {
        /* the choices, then Over and Under Votes when reported. A figure of 0 equals a
         * missing one (a contest no ballot carried); anything else is only on this side. */
        const wchar_t *name;
        uint8_t kind = EE_DIFFROW_CHOICE;
        int64_t v, other;
        if (i < ct->nchoices)
        {
            name = r->choices[ct->first_choice + i].name;
            v = tot[ct->first_choice + i];
        }
        else if (!ct->has_over_under)
        {
            break;
        }
        else
        {
            k = (int)(i - ct->nchoices);
            name = k == 0 ? L"Over Votes" : L"Under Votes";
            kind = k == 0 ? EE_DIFFROW_OVER : EE_DIFFROW_UNDER;
            v = k == 0 ? ovr[c] : und[c];
        }
        other = v == 0 ? 0 : EE_RES_UNKNOWN;
        dl_add(l,
               ct->title,
               name,
               NULL,
               NULL,
               kind,
               side_a ? v : other,
               side_a ? other : v,
               v == 0 ? EE_DIFF_MATCH : (side_a ? EE_DIFF_ONLY_A : EE_DIFF_ONLY_B));
    }
}

/* A primary party code ("DEM", "REP", "LIB", "GRN") for a party name or code, else NULL:
 * "REP", "Rep", "Republican", "Republican Party". */
static const wchar_t *cmp_party_code(const wchar_t *s, size_t n)
{
    static const wchar_t *const k_code[] = {L"DEM", L"REP", L"LIB", L"GRN"};
    static const wchar_t *const k_name[] = {L"Democratic", L"Republican", L"Libertarian", L"Green"};
    size_t i;
    while (n > 0 && is_ws(s[n - 1]))
    {
        n--;
    }
    if (n > 6 && _wcsnicmp(s + n - 6, L" Party", 6) == 0)
    {
        n -= 6;
    }
    for (i = 0; i < ARRAYSIZE(k_code); i++)
    {
        if ((n == 3 && _wcsnicmp(s, k_code[i], 3) == 0) ||
            (n == wcslen(k_name[i]) && _wcsnicmp(s, k_name[i], n) == 0))
        {
            return k_code[i];
        }
    }
    return NULL;
}

/* A contest's primary party and its title without it, for pairing contests that name their
 * party differently: a "REP " prefix (Hart CVRs, Clarity "Dem Governor"), a " - Republican
 * Party" suffix (Wichita's Electionware reports), or no party in the title when every choice
 * that has a party has the same one (a Clarity combined primary, Tarrant's "Governor" with
 * party="REP" choices). A trailing " - Vote for ..." is dropped from the title too (Wichita
 * "PRESIDENT/VICE PRESIDENT - VOTE FOR ONE OR NONE"). Returns the party code or NULL. */
static const wchar_t *cmp_party_title(const EeResults *r, const EeResultsContest *c, wchar_t *base, size_t cch)
{
    const wchar_t *t = c->title != NULL ? c->title : L"";
    const wchar_t *party = NULL, *sp = wcschr(t, L' '), *dash;
    uint32_t k, with = 0;
    if (sp != NULL && sp - t == 3 && (party = cmp_party_code(t, 3)) != NULL)
    {
        t = sp + 1; /* a code only: "Republican Party Proposition 1" keeps its title */
    }
    StringCchCopyW(base, cch, t);
    for (dash = wcsstr(base, L" - "); dash != NULL; dash = wcsstr(dash + 3, L" - "))
    {
        const wchar_t *p;
        if (_wcsnicmp(dash + 3, L"Vote for", 8) == 0)
        {
            base[dash - base] = L'\0'; /* " - Vote for none or one." and what follows */
            break;
        }
        if (party == NULL && (p = cmp_party_code(dash + 3, wcslen(dash + 3))) != NULL)
        {
            party = p;
            base[dash - base] = L'\0';
            break;
        }
    }
    if (party != NULL)
    {
        return party;
    }
    for (k = 0; k < c->nchoices; k++)
    {
        const wchar_t *cp = r->choices[c->first_choice + k].party;
        const wchar_t *code = cp != NULL ? cmp_party_code(cp, wcslen(cp)) : NULL;
        if (cp == NULL || cp[0] == L'\0')
        {
            continue; /* a write-in row */
        }
        if (code == NULL || (party != NULL && wcscmp(code, party) != 0))
        {
            return NULL; /* not a party code, or two parties: a general election's contest */
        }
        party = code;
        with++;
    }
    return with * 2 >= c->nchoices ? party : NULL;
}

/* Is long_t the title s plus one or more whole words at the end (EeResults_NamesMatch)?
 * Dallas G24: the CVR's "State Senator, District 23 State" is the results' "State Senator,
 * District 23"; "… District 13- Unexpired Term" is "… District 13- Unexpired". */
static BOOL cmp_title_extends(const wchar_t *s, const wchar_t *long_t)
{
    wchar_t buf[512];
    size_t i, n;
    if (s == NULL || long_t == NULL || FAILED(StringCchCopyW(buf, ARRAYSIZE(buf), long_t)))
    {
        return FALSE;
    }
    n = wcslen(buf);
    for (i = n; i-- > 1;)
    {
        if (is_ws(buf[i]) && !is_ws(buf[i - 1]))
        {
            buf[i] = L'\0';
            if (EeResults_NamesMatch(s, buf))
            {
                return TRUE;
            }
        }
    }
    return FALSE;
}

/* Is long_t one or more whole words and then the title s, commas aside (EeResults_NamesMatch)?
 * Tarrant G24: the Hart CVR's "Place 4" is the results' "City of White Settlement Place 4",
 * and "School Board, Place 6" is "Lake Worth ISD School Board Place 6". */
static BOOL cmp_title_leads(const wchar_t *s, const wchar_t *long_t)
{
    wchar_t bs[512], bl[512];
    size_t i, n;
    const wchar_t *src;
    wchar_t *dst;
    if (s == NULL || long_t == NULL || wcslen(s) >= ARRAYSIZE(bs) || wcslen(long_t) >= ARRAYSIZE(bl))
    {
        return FALSE;
    }
    for (src = s, dst = bs; *src != L'\0'; src++)
    {
        if (*src != L',')
        {
            *dst++ = *src;
        }
    }
    *dst = L'\0';
    for (src = long_t, dst = bl; *src != L'\0'; src++)
    {
        if (*src != L',')
        {
            *dst++ = *src;
        }
    }
    *dst = L'\0';
    n = wcslen(bl);
    for (i = 1; i < n; i++)
    {
        if (!is_ws(bl[i]) && is_ws(bl[i - 1]) && EeResults_NamesMatch(bs, bl + i))
        {
            return TRUE;
        }
    }
    return FALSE;
}

/* Do two contests carry the same choices: at least one in common, and every choice of the
 * one with fewer choices found in the other (by name, or cmp_choice_loose)? */
static BOOL cmp_choices_agree(const EeResults *a,
                              const EeResultsContest *pc,
                              const EeResults *b,
                              const EeResultsContest *qc)
{
    const EeResults *sr = a, *lr = b;
    const EeResultsContest *sc = pc, *lc = qc;
    uint32_t i, j;
    if (qc->nchoices < pc->nchoices)
    {
        sr = b;
        lr = a;
        sc = qc;
        lc = pc;
    }
    if (sc->nchoices == 0)
    {
        return FALSE;
    }
    for (i = 0; i < sc->nchoices; i++)
    {
        const wchar_t *name = sr->choices[sc->first_choice + i].name;
        for (j = 0; j < lc->nchoices; j++)
        {
            const wchar_t *other = lr->choices[lc->first_choice + j].name;
            if (EeResults_NamesMatch(name, other) || cmp_choice_loose(name, other))
            {
                break;
            }
        }
        if (j == lc->nchoices)
        {
            return FALSE;
        }
    }
    return TRUE;
}

/* @p t without the suffix the Hart CVR loader adds to a title that several races share
 * (" (Linda Martin …)", " (Against … #2)", " (#1)"), into @p buf; TRUE when there was one. */
static BOOL cmp_title_core(const wchar_t *t, wchar_t *buf, size_t cch)
{
    const wchar_t *open;
    size_t n;
    if (t == NULL || FAILED(StringCchCopyW(buf, cch, t)))
    {
        return FALSE;
    }
    n = wcslen(buf);
    if (n < 4 || buf[n - 1] != L')')
    {
        return FALSE;
    }
    open = wcsrchr(buf, L'(');
    if (open == NULL || open == buf || open[-1] != L' ' ||
        (wcschr(open, L'\x2026') == NULL && !(open[1] == L'#' && iswdigit(open[2]))))
    {
        return FALSE;
    }
    buf[open - buf - 1] = L'\0';
    return TRUE;
}

/* May contests c (of a) and k (of b), both unpaired, pair by a title that adds words at the
 * end or at the front, their choices agreeing? A title the Hart loader marked as shared by
 * several races ("Mayor (Linda Martin …)") counts as its bare title ("Mayor"), which may
 * then also equal the other's. */
static BOOL cmp_title_fits(const EeResults *a, uint32_t c, const EeResults *b, uint32_t k)
{
    const EeResultsContest *pc = &a->contests[c], *qc = &b->contests[k];
    wchar_t ta[512], tb[512];
    BOOL sa = cmp_title_core(pc->title, ta, ARRAYSIZE(ta));
    BOOL sb = cmp_title_core(qc->title, tb, ARRAYSIZE(tb));
    const wchar_t *pt = sa ? ta : pc->title, *qt = sb ? tb : qc->title;
    /* A name ES&S's text export cut at 56 characters, mid-word ("Hidden Lakes MUD No. 1 of
     * Travis County, Board of Direct"), is the start of the CVR's. */
    return (((sa || sb) && EeResults_NamesMatch(pt, qt)) || cmp_title_extends(pt, qt) ||
            cmp_title_extends(qt, pt) || cmp_title_leads(pt, qt) || cmp_title_leads(qt, pt) ||
            ((a->formats & EE_RES_FMT_ESS_TEXT) != 0 && title_shortens(pt, qt)) ||
            ((b->formats & EE_RES_FMT_ESS_TEXT) != 0 && title_shortens(qt, pt))) &&
           cmp_choices_agree(a, pc, b, qc);
}

/* How many precincts the districts of two contests share, by name. */
static uint32_t cmp_pre_shared(const EeResults *a, const EeResultsContest *pc, const EeResults *b,
                               const EeResultsContest *qc)
{
    uint32_t i, j, n = 0;
    for (i = 0; i < pc->npre; i++)
    {
        const wchar_t *pn = a->precincts[pc->pre[i]].name;
        for (j = 0; pn != NULL && j < qc->npre; j++)
        {
            const wchar_t *qn = b->precincts[qc->pre[j]].name;
            if (qn != NULL && wcscmp(pn, qn) == 0)
            {
                n++;
                break;
            }
        }
    }
    return n;
}

/* Of the contests @p cand[0..n) of @p y, the one whose district shares the most precincts
 * with contest @p pc of @p x, when none other shares as many; UINT32_MAX otherwise. Tarrant
 * G25's results list two "Tarrant County Emergency Services District No. 1 Proposition A",
 * both For / Against: one district has 51 precincts, the other 2 (one of them in both). */
static uint32_t cmp_most_shared(const EeResults *x, const EeResultsContest *pc, const EeResults *y,
                                const uint32_t *cand, uint32_t n)
{
    uint32_t i, best = UINT32_MAX, top = 0, second = 0;
    for (i = 0; i < n; i++)
    {
        uint32_t s = cmp_pre_shared(x, pc, y, &y->contests[cand[i]]);
        if (s > top)
        {
            second = top;
            top = s;
            best = cand[i];
        }
        else if (s > second)
        {
            second = s;
        }
    }
    return top > 0 && top > second ? best : UINT32_MAX;
}

/* Do contest @p c of a and @p k of b have the same choices, each with the same total (and
 * some votes)? */
static BOOL cmp_totals_equal(const CmpCtx *x, uint32_t c, uint32_t k)
{
    const EeResultsContest *pc = &x->a->contests[c], *qc = &x->b->contests[k];
    uint32_t i, j;
    BOOL any = FALSE;
    if (pc->nchoices == 0 || pc->nchoices != qc->nchoices)
    {
        return FALSE;
    }
    for (i = 0; i < pc->nchoices; i++)
    {
        const wchar_t *name = x->a->choices[pc->first_choice + i].name;
        int64_t va = x->ta[pc->first_choice + i];
        for (j = 0; j < qc->nchoices; j++)
        {
            const wchar_t *other = x->b->choices[qc->first_choice + j].name;
            if (EeResults_NamesMatch(name, other) || cmp_choice_loose(name, other))
            {
                break;
            }
        }
        if (j == qc->nchoices || va != x->tb[qc->first_choice + j])
        {
            return FALSE;
        }
        any = any || va != 0;
    }
    return any;
}

/* Contests of each side that every title of the other fits alike (cmp_title_fits), as many on
 * each side: Travis G26's results name "City of Austin Proposition C - Full Purpose" and
 * "... - Limited Purpose", "Travis County ESD No. 9 Proposition A (Existing)" and "... (To Be
 * Annexed)", where its CVR names both races "City of Austin Proposition C" (ids 53505 and
 * 53561). Pairs a contest with the one whose choice totals all agree, when only one does,
 * and the rest in their order, as the first pass pairs repeated names. @p ag is scratch. */
static void cmp_pair_alike(CmpCtx *x,
                           uint32_t *apair,
                           uint8_t *bused,
                           uint32_t *cand,
                           uint32_t *ag)
{
    const EeResults *a = x->a, *b = x->b;
    uint32_t c, k, i, j;
    for (c = 0; c < a->ncontests; c++)
    {
        uint32_t n = 0, m = 0, next = 0;
        BOOL all = TRUE;
        if (apair[c] != UINT32_MAX || !contest_counted(&a->contests[c], x->apm))
        {
            continue;
        }
        for (k = 0; k < b->ncontests; k++)
        {
            if (!bused[k] && contest_counted(&b->contests[k], x->bpm) && cmp_title_fits(a, c, b, k))
            {
                cand[n++] = k;
            }
        }
        if (n < 2)
        {
            continue;
        }
        for (i = 0; i < a->ncontests; i++)
        {
            if (apair[i] == UINT32_MAX && contest_counted(&a->contests[i], x->apm) &&
                cmp_title_fits(a, i, b, cand[0]))
            {
                ag[m++] = i;
            }
        }
        for (i = 0; i < m && all; i++)
        {
            for (j = 0; j < n && all; j++)
            {
                all = cmp_title_fits(a, ag[i], b, cand[j]);
            }
        }
        if (m != n || !all)
        {
            continue;
        }
        /* the one pair whose totals agree, both ways */
        for (i = 0; i < m; i++)
        {
            uint32_t hit = UINT32_MAX, nhit = 0, back = 0;
            for (j = 0; j < n; j++)
            {
                if (!bused[cand[j]] && cmp_totals_equal(x, ag[i], cand[j]))
                {
                    hit = cand[j];
                    nhit++;
                }
            }
            if (nhit != 1)
            {
                continue;
            }
            for (j = 0; j < m; j++)
            {
                back += apair[ag[j]] == UINT32_MAX && cmp_totals_equal(x, ag[j], hit) ? 1u : 0u;
            }
            if (back == 1)
            {
                apair[ag[i]] = hit;
                bused[hit] = 1;
            }
        }
        /* the rest in order */
        for (i = 0; i < m; i++)
        {
            if (apair[ag[i]] != UINT32_MAX)
            {
                continue;
            }
            while (next < n && bused[cand[next]])
            {
                next++;
            }
            if (next == n)
            {
                break;
            }
            apair[ag[i]] = cand[next];
            bused[cand[next]] = 1;
        }
    }
}

/* The same choices, as many, for two contests with at least two. */
static BOOL cmp_same_choices(const EeResults *a,
                             const EeResultsContest *pc,
                             const EeResults *b,
                             const EeResultsContest *qc)
{
    return pc->nchoices >= 2 && pc->nchoices == qc->nchoices && cmp_choices_agree(a, pc, b, qc);
}

/* How many contests of @p r (all, paired or not) have the choices of @p pc of @p pr. */
static uint32_t cmp_count_same_choices(const EeResults *pr, const EeResultsContest *pc, const EeResults *r)
{
    uint32_t k, n = 0;
    for (k = 0; k < r->ncontests; k++)
    {
        n += cmp_same_choices(pr, pc, r, &r->contests[k]) ? 1u : 0u;
    }
    return n;
}

/* Do two titles begin with the same word (commas aside, case ignored)? */
static BOOL cmp_first_word_same(const wchar_t *s, const wchar_t *t)
{
    size_t ns = 0, nt = 0;
    if (s == NULL || t == NULL)
    {
        return FALSE;
    }
    while (is_ws(*s))
    {
        s++;
    }
    while (is_ws(*t))
    {
        t++;
    }
    while (s[ns] != L'\0' && !is_ws(s[ns]) && s[ns] != L',')
    {
        ns++;
    }
    while (t[nt] != L'\0' && !is_ws(t[nt]) && t[nt] != L',')
    {
        nt++;
    }
    return ns > 0 && ns == nt && _wcsnicmp(s, t, ns) == 0;
}

/* Contests left whose titles differ inside ("Hidden Lakes MUD No. 1, Board of Directors" and
 * the CVR's "Hidden Lakes MUD No. 1 of Travis County, Board of Directors"; "Williamson-Travis
 * Counties MUD No. 1, Directors" and "..., Director"): paired when they have the same
 * candidates, no other contest of either side has them (so not For / Against), and the
 * titles begin with the same word. */
static void cmp_pair_by_choices(const CmpCtx *x, uint32_t *apair, uint8_t *bused)
{
    const EeResults *a = x->a, *b = x->b;
    uint32_t c, k;
    for (c = 0; c < a->ncontests; c++)
    {
        const EeResultsContest *pc = &a->contests[c];
        uint32_t found = UINT32_MAX;
        if (apair[c] != UINT32_MAX || !contest_counted(pc, x->apm) ||
            cmp_count_same_choices(a, pc, a) != 1 || cmp_count_same_choices(a, pc, b) != 1)
        {
            continue;
        }
        for (k = 0; k < b->ncontests; k++)
        {
            if (cmp_same_choices(a, pc, b, &b->contests[k]))
            {
                found = k;
                break;
            }
        }
        if (found != UINT32_MAX && !bused[found] && contest_counted(&b->contests[found], x->bpm) &&
            cmp_count_same_choices(b, &b->contests[found], b) == 1 &&
            cmp_first_word_same(pc->title, b->contests[found].title))
        {
            apair[c] = found;
            bused[found] = 1;
        }
    }
}

BOOL EeResults_Compare(const EeResults *a,
                       const uint8_t *a_pmask,
                       const uint8_t *a_vmask,
                       const EeResults *b,
                       const uint8_t *b_pmask,
                       const uint8_t *b_vmask,
                       EeResultsDiff **out,
                       uint32_t *out_count)
{
    DiffList l;
    CmpCtx x;
    uint8_t *bused = NULL;
    uint32_t *apair = NULL; /* a contest -> its b contest, or UINT32_MAX */
    uint32_t *cand = NULL;  /* contests that fit one title (last pairing pass) */
    uint32_t *ag = NULL;    /* a's contests that fit them (cmp_pair_alike) */
    uint32_t c, k, p;
    BOOL ok = FALSE;

    *out = NULL;
    *out_count = 0;
    ZeroMemory(&l, sizeof(l));
    ZeroMemory(&x, sizeof(x));
    x.a = a;
    x.b = b;
    x.apm = a_pmask;
    x.avm = a_vmask;
    x.bpm = b_pmask;
    x.bvm = b_vmask;
    x.l = &l;
    x.ta = (int64_t *)calloc((size_t)a->nchoices + 1, sizeof(int64_t));
    x.tb = (int64_t *)calloc((size_t)b->nchoices + 1, sizeof(int64_t));
    x.tva = (int64_t *)calloc((size_t)a->nchoices * EE_RESULTS_NVT(a) + 1, sizeof(int64_t));
    x.tvb = (int64_t *)calloc((size_t)b->nchoices * EE_RESULTS_NVT(b) + 1, sizeof(int64_t));
    x.oa = (int64_t *)calloc((size_t)a->ncontests + 1, sizeof(int64_t));
    x.ua = (int64_t *)calloc((size_t)a->ncontests + 1, sizeof(int64_t));
    x.ob = (int64_t *)calloc((size_t)b->ncontests + 1, sizeof(int64_t));
    x.ub = (int64_t *)calloc((size_t)b->ncontests + 1, sizeof(int64_t));
    x.a2b_pre = (uint32_t *)malloc(((size_t)a->nprecincts + 1) * sizeof(uint32_t));
    x.blocal = (uint32_t *)malloc(((size_t)b->nprecincts + 1) * sizeof(uint32_t));
    x.bseen = (uint8_t *)calloc((size_t)b->nprecincts + 1, 1);
    bused = (uint8_t *)calloc((size_t)b->ncontests + 1, 1);
    apair = (uint32_t *)malloc(((size_t)a->ncontests + 1) * sizeof(uint32_t));
    cand = (uint32_t *)malloc(
        ((size_t)(a->ncontests > b->ncontests ? a->ncontests : b->ncontests) + 1) * sizeof(uint32_t));
    ag = (uint32_t *)malloc(((size_t)a->ncontests + 1) * sizeof(uint32_t));
    if (x.ta == NULL || x.tb == NULL || x.tva == NULL || x.tvb == NULL || x.oa == NULL ||
        x.ua == NULL || x.ob == NULL || x.ub == NULL || x.a2b_pre == NULL || x.blocal == NULL ||
        x.bseen == NULL || bused == NULL || apair == NULL || cand == NULL || ag == NULL)
    {
        goto done;
    }
    EeResults_Tabulate(a, a_pmask, a_vmask, x.ta, a->nvt > 0 ? x.tva : NULL, x.oa, x.ua);
    EeResults_Tabulate(b, b_pmask, b_vmask, x.tb, b->nvt > 0 ? x.tvb : NULL, x.ob, x.ub);
    /* Precincts by name, and vote types when both sides have the same ones. */
    for (p = 0; p < a->nprecincts; p++)
    {
        uint32_t q;
        x.a2b_pre[p] = UINT32_MAX;
        for (q = 0; q < b->nprecincts; q++)
        {
            if (wcscmp(a->precincts[p].name, b->precincts[q].name) == 0)
            {
                x.a2b_pre[p] = q;
                break;
            }
        }
    }
    for (p = 0; p < b->nprecincts; p++)
    {
        x.blocal[p] = UINT32_MAX;
    }
    if (a->nvt > 0 && a->nvt == b->nvt)
    {
        x.vmap = (uint32_t *)malloc((size_t)a->nvt * sizeof(uint32_t));
        for (p = 0; x.vmap != NULL && p < a->nvt; p++)
        {
            uint32_t q;
            for (q = 0; q < b->nvt && !wieq(a->vote_types[p], b->vote_types[q]); q++)
            {
            }
            if (q == b->nvt)
            {
                free(x.vmap);
                x.vmap = NULL;
                break;
            }
            x.vmap[p] = q;
        }
    }

    /* Election-wide figures. */
    {
        int64_t ba = turnout_of(a, a_pmask, FALSE), bb = turnout_of(b, b_pmask, FALSE);
        int64_t ra = turnout_of(a, a_pmask, TRUE), rb = turnout_of(b, b_pmask, TRUE);
        if (ba != EE_RES_UNKNOWN || bb != EE_RES_UNKNOWN)
        {
            dl_add(&l,
                   NULL,
                   L"Ballots Cast",
                   NULL,
                   NULL,
                   EE_DIFFROW_BALLOTS,
                   ba,
                   bb,
                   diff_status(ba, bb));
        }
        if (ra != EE_RES_UNKNOWN && rb != EE_RES_UNKNOWN)
        {
            dl_add(&l,
                   NULL,
                   L"Registered Voters",
                   NULL,
                   NULL,
                   EE_DIFFROW_REGISTERED,
                   ra,
                   rb,
                   diff_status(ra, rb));
        }
    }
    /* Contests by name, repeated names in order. */
    for (c = 0; c < a->ncontests; c++)
    {
        const EeResultsContest *pc = &a->contests[c];
        apair[c] = UINT32_MAX;
        if (!contest_counted(pc, a_pmask))
        {
            continue;
        }
        for (k = 0; k < b->ncontests; k++)
        {
            if (!bused[k] && contest_counted(&b->contests[k], b_pmask) &&
                EeResults_NamesMatch(pc->title, b->contests[k].title))
            {
                break;
            }
        }
        if (k == b->ncontests)
        {
            /* the same contest with its party named another way (cmp_party_title): a Clarity
             * combined primary's "Governor" with REP choices is a Hart CVR's "REP Governor" */
            wchar_t ta[512], tb[512];
            const wchar_t *pa = cmp_party_title(a, pc, ta, ARRAYSIZE(ta));
            int pass;
            /* the same party first; then a side with no party (a primary's proposition, whose
             * Yes / No choices carry none: "Republican Party Proposition 1") */
            for (pass = 0, k = b->ncontests; pass < 2 && k == b->ncontests; pass++)
            {
                for (k = 0; k < b->ncontests; k++)
                {
                    const wchar_t *pb;
                    BOOL same;
                    if (bused[k] || !contest_counted(&b->contests[k], b_pmask))
                    {
                        continue;
                    }
                    pb = cmp_party_title(b, &b->contests[k], tb, ARRAYSIZE(tb));
                    same = (pa == NULL && pb == NULL) || (pa != NULL && pb != NULL && wcscmp(pa, pb) == 0);
                    if ((pass == 0 ? same : (pa == NULL) != (pb == NULL)) && EeResults_NamesMatch(ta, tb))
                    {
                        break;
                    }
                }
            }
        }
        if (k < b->ncontests)
        {
            apair[c] = k;
            bused[k] = 1;
        }
    }
    /* Then the contests left whose titles differ only by words added at the end or the front
     * (cmp_title_extends, cmp_title_leads), when their choices agree and each has just one
     * such partner (after all exact pairs, so none is taken from a contest whose exact title
     * comes later). With several such partners, the one whose district shares the most
     * precincts counts as the only one (cmp_most_shared), both ways. */
    for (c = 0; c < a->ncontests; c++)
    {
        uint32_t found = UINT32_MAX, n = 0, c2, back = 0;
        if (apair[c] != UINT32_MAX || !contest_counted(&a->contests[c], a_pmask))
        {
            continue;
        }
        for (k = 0; k < b->ncontests; k++)
        {
            if (!bused[k] && contest_counted(&b->contests[k], b_pmask) && cmp_title_fits(a, c, b, k))
            {
                cand[n++] = k;
            }
        }
        found = n == 1 ? cand[0] : n > 1 ? cmp_most_shared(a, &a->contests[c], b, cand, n)
                                         : UINT32_MAX;
        if (found == UINT32_MAX)
        {
            continue;
        }
        for (c2 = 0; c2 < a->ncontests; c2++)
        {
            if (apair[c2] == UINT32_MAX && contest_counted(&a->contests[c2], a_pmask) &&
                cmp_title_fits(a, c2, b, found))
            {
                cand[back++] = c2;
            }
        }
        if ((back == 1 && cand[0] == c) ||
            (back > 1 && cmp_most_shared(b, &b->contests[found], a, cand, back) == c))
        {
            apair[c] = found;
            bused[found] = 1;
        }
    }
    cmp_pair_alike(&x, apair, bused, cand, ag);
    cmp_pair_by_choices(&x, apair, bused);
    for (c = 0; c < a->ncontests && !l.oom; c++)
    {
        const EeResultsContest *pc = &a->contests[c];
        if (!contest_counted(pc, a_pmask))
        {
            continue;
        }
        if (apair[c] == UINT32_MAX)
        {
            cmp_one_side(&l, a, pc, x.ta, x.oa, x.ua, c, TRUE);
            continue;
        }
        cmp_contests(&x, c, apair[c]);
    }
    for (k = 0; k < b->ncontests && !l.oom; k++)
    {
        if (!bused[k] && contest_counted(&b->contests[k], b_pmask))
        {
            cmp_one_side(&l, b, &b->contests[k], x.tb, x.ob, x.ub, k, FALSE);
        }
    }
    ok = !l.oom;

done:
    if (ok)
    {
        *out = l.d;
        *out_count = (uint32_t)l.n;
    }
    else
    {
        EeResults_FreeDiff(l.d, (uint32_t)l.n);
    }
    free(x.ta);
    free(x.tb);
    free(x.tva);
    free(x.tvb);
    free(x.oa);
    free(x.ua);
    free(x.ob);
    free(x.ub);
    free(x.a2b_pre);
    free(x.blocal);
    free(x.bseen);
    free(x.vmap);
    free(bused);
    free(apair);
    free(cand);
    free(ag);
    return ok;
}

void EeResults_FreeDiff(EeResultsDiff *d, uint32_t count)
{
    uint32_t i;
    if (d == NULL)
    {
        return;
    }
    for (i = 0; i < count; i++)
    {
        free(d[i].contest);
        free(d[i].choice);
        free(d[i].precinct);
        free(d[i].vote_type);
    }
    free(d);
}
