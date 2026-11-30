/**
 * @file ee_ui_audit.c
 * @brief The Audit Log window's data for macOS and Linux (see ee_ui_audit.h): loading, the
 *        Events and Ballot Batches views, View > Log and Copy, sorting, the status line, Copy
 *        and Go to Event, as Windows' main.c builds them ("Audit Log window (1.6)":
 *        AudLoadThreadProc, App_CreateAuditWindow, Aud_BuildRows, Aud_BuildColumns, Aud_CellText,
 *        Aud_SortCmp, Aud_BatchSortCmp, Aud_UpdateStatus, Aud_UpdateSelectionStatus,
 *        Aud_CopySelected, Aud_GotoEvent, AuditWndProc).
 */
#include "ee_ui_audit.h"
#include "ee_audit.h"
#include "filter.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strsafe.h>
#include <time.h> /* (clock_gettime: the self-test's times, on stderr; the bridge is POSIX-only) */
#include <unistd.h> /* (getpid: the self-test's scratch filter file) */

/* Columns of the Events view (Windows' AC_*). */
enum
{
    AC_TIMESTAMP = 0,
    AC_LOG,
    AC_EVENT,
    AC_MODULE,
    AC_USER,
    AC_DESC,
    AC_COPIES,
    AC_COUNT
};

/* Columns of the Ballot Batches view (Windows' BC_*; col_kind holds either kind). */
enum
{
    BC_COMMITTED = 16,
    BC_ID,
    BC_NAME,
    BC_PLACE,
    BC_MEDIA,
    BC_VOTETYPE,
    BC_BALLOTS,
    BC_USER,
    BC_STATUS,
    BC_END
};

#define AUD_MAX_COLS 16
#define AUD_MERGED   (-1) /* show_copy: every copy merged */

typedef struct AudRow
{
    uint32_t idx; /* merged event of the log, the event of the copy shown, or a batch */
    uint32_t seq; /* position in printed order, the sort's tie-break */
    uint8_t log;  /* index in EeAuditElection.logs */
} AudRow;

struct EeUiAudit
{
    EeAuditElection *el;    /* one election (an array of 1, freed with EeAudit_FreeElections) */
    EeAuditAccounting acct; /* the ballot accounting (Election log, or Hart VerityCount log) */
    int have_acct;
    EeAuditNotes notes;     /* notable events (the status line's red flag) */
    int have_notes;
    int show_log;           /* View > Log: 0 = all, else the kind shown */
    int show_copy_log;      /* View > Copy: the log (index in el->logs) of the copy shown */
    int show_copy;          /* the copy shown as printed, or AUD_MERGED */
    int view;               /* EE_UI_AUDIT_* */
    int session;            /* the session the Ballot Batches view shows; -1 none */
    AudRow *rows;
    uint32_t nrows;
    uint32_t nrows_all;    /* rows of the view before the filter */
    int filt_active;       /* a rule is on: the filter narrows the view */
    EeUiRule *rules;       /* the Filter window's rules (on or off) */
    uint32_t nrules;
    struct AudRule *match; /* the rules on, ready to match */
    uint32_t nmatch;
    int sort_col;          /* -1 = printed order */
    int sort_asc;
    int ncols;
    uint8_t col_kind[AUD_MAX_COLS];
    uint32_t lacking[EE_AUDIT_NLOGS]; /* merged events each log's final copy lacks */
    char *path;                       /* the first copy's file (UTF-8) */
    char *title;
    char status[1600];
    char selection[600];
};

/* -------------------------------------------------------------------------- */
/* Text                                                                       */
/* -------------------------------------------------------------------------- */

#define BULLET "  \xE2\x80\xA2  " /* Windows' "  •  " */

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
        buf[0] = '\0';
    }
    return buf;
}

/* wide -> heap UTF-8 */
static char *utf8_of(const wchar_t *w)
{
    int n = WideCharToMultiByte(CP_UTF8, 0, w != NULL ? w : L"", -1, NULL, 0, NULL, NULL);
    char *s = (char *)malloc(n > 0 ? (size_t)n : 1);
    if (s != NULL &&
        (n <= 0 || WideCharToMultiByte(CP_UTF8, 0, w != NULL ? w : L"", -1, s, n, NULL, NULL) <= 0))
    {
        s[0] = '\0';
    }
    return s;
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

/* a copy's file name, UTF-8 (Windows' App_PathBaseName: after either slash) */
static const char *leaf_utf8(const wchar_t *path, char *buf, size_t cap)
{
    const wchar_t *name = path != NULL ? path : L"", *p;
    for (p = name; *p != L'\0'; p++)
    {
        if (*p == L'\\' || *p == L'/')
        {
            name = p + 1;
        }
    }
    return utf8_into(name, buf, cap);
}

/* Windows' fmt_count_w: "1,234" */
static const char *count_text(int64_t v, char *out, size_t cap)
{
    char digits[32];
    size_t n, i, k = 0;
    int neg = v < 0;
    snprintf(digits, sizeof(digits), "%lld", (long long)(neg ? -v : v));
    n = strlen(digits);
    if (cap < 2)
    {
        if (cap == 1)
        {
            out[0] = '\0';
        }
        return out;
    }
    if (neg && k + 1 < cap)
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
    return out;
}

/* @p ts as the report prints it, "11/05/2024 09:25:36PM" */
static const char *time_text(int64_t ts, char *out, size_t cap)
{
    EeAudit_FormatTime(ts, out, cap);
    return out;
}

static void cat(char *buf, size_t cap, const char *s)
{
    size_t len = strlen(buf);
    if (len + 1 < cap)
    {
        snprintf(buf + len, cap - len, "%s", s);
    }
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
/* The election's logs (Windows' Aud_Log, Aud_Hart, ...)                      */
/* -------------------------------------------------------------------------- */

static const EeAuditLog *log_of(const EeUiAudit *a, int li)
{
    return &a->el->logs[li];
}

static int is_hart(const EeUiAudit *a)
{
    return a->have_acct ? a->acct.hart : EeAudit_IsHart(a->el);
}

/* the logs loaded (with copies) */
static int num_logs(const EeUiAudit *a)
{
    int li, n = 0;
    for (li = 0; li < EE_AUDIT_NLOGS; li++)
    {
        n += a->el->logs[li].ncopies > 0;
    }
    return n;
}

/* the event of row @p row and the copy whose strings it uses */
static const EeAuditEvent *row_event(const EeUiAudit *a,
                                     const AudRow *row,
                                     const EeAuditCopy **copy)
{
    const EeAuditLog *log = log_of(a, row->log);
    if (a->show_copy != AUD_MERGED)
    {
        *copy = &log->copies[a->show_copy];
        return &(*copy)->events[row->idx];
    }
    return EeAudit_MergedEvent(log, row->idx, copy);
}

static uint32_t pop_count(uint64_t v)
{
    uint32_t n = 0;
    while (v != 0)
    {
        v &= v - 1;
        n++;
    }
    return n;
}

/* copies of its log that hold row @p row's event (merged Events view), else 0 */
static uint32_t row_copies(const EeUiAudit *a, const AudRow *row)
{
    return a->view == EE_UI_AUDIT_EVENTS && a->show_copy == AUD_MERGED
               ? pop_count(log_of(a, row->log)->events[row->idx].copies)
               : 0;
}

/* the final copy of its log lacks row @p row's event (merged Events view) */
static int row_lacking(const EeUiAudit *a, const AudRow *row)
{
    const EeAuditLog *log = log_of(a, row->log);
    return a->view == EE_UI_AUDIT_EVENTS && a->show_copy == AUD_MERGED && log->ncopies > 1 &&
           (log->events[row->idx].copies & (1ull << (log->ncopies - 1))) == 0;
}

/* a log's name, UTF-8 */
static const char *log_name(int kind)
{
    return EeAudit_LogNameA(kind);
}

/* the session shown at first: the election session, else the last one; -1 when none */
static int default_session(const EeUiAudit *a)
{
    if (!a->have_acct || a->acct.nsessions == 0)
    {
        return -1;
    }
    return a->acct.election_session >= 0 ? a->acct.election_session : (int)a->acct.nsessions - 1;
}

/* Windows' Aud_SessionKind */
static const char *session_kind(const EeUiAudit *a, uint32_t si)
{
    const EeAuditSession *s = &a->acct.sessions[si];
    if (a->acct.hart)
    {
        return (int)si == a->acct.election_session ? "Election task"
               : s->test                           ? "Test task"
               : s->nbatches == 0                  ? "No vDrives read"
                                                   : "Official task";
    }
    if ((int)si == a->acct.election_session)
    {
        return "Election session";
    }
    if (s->nbatches == 0)
    {
        return "No batches";
    }
    return s->test ? "L&A test" : "Other (not test decks)";
}

/* a batch's commit event (Hart: its vDrive read) in the merged log, and the copy of its strings */
static const EeAuditEvent *batch_event(const EeUiAudit *a,
                                       const EeAuditBatch *b,
                                       const EeAuditCopy **copy)
{
    return EeAudit_MergedEvent(log_of(a, a->acct.log), b->event, copy);
}

/* Windows' Aud_BatchStatus */
static void batch_status(const EeUiAudit *a, const EeAuditBatch *b, char *out, size_t cap)
{
    char st[200], t[48];
    if (b->status == EE_AUDIT_BATCH_CLEARED && b->clear < a->acct.nclears)
    {
        snprintf(st,
                 sizeof(st),
                 "Removed by media clear at %s",
                 time_text(a->acct.clears[b->clear].ts, t, sizeof(t)));
    }
    else if (b->status == EE_AUDIT_BATCH_REPLACED)
    {
        snprintf(st,
                 sizeof(st),
                 "%s",
                 a->acct.hart ? "Replaced: the vDrive was read into the task again"
                              : "Replaced: its batch ID was committed again");
    }
    else if (b->status == EE_AUDIT_BATCH_DELETED && b->deleted < a->acct.machine_deleted)
    {
        snprintf(st,
                 sizeof(st),
                 "Deleted at the scanner (Machine Deleted Batch at %s)",
                 time_text(a->acct.deletions[b->deleted].ts, t, sizeof(t)));
    }
    else
    {
        snprintf(st, sizeof(st), "Counted");
    }
    if (b->test)
    {
        snprintf(out,
                 cap,
                 a->acct.hart ? "Test task \xE2\x80\x94 %s" : "L&A test deck \xE2\x80\x94 %s",
                 st);
    }
    else
    {
        snprintf(out, cap, "%s", st);
    }
}

/* EeAudit_VoteTypeName, UTF-8 */
static const char *vote_type_name(int vt, char *buf, size_t cap)
{
    return utf8_into(EeAudit_VoteTypeName(vt), buf, cap);
}

/* Windows' Aud_BatchCellText */
static void batch_cell(const EeUiAudit *a,
                       const EeAuditBatch *b,
                       uint8_t kind,
                       char *out,
                       size_t cap)
{
    const EeAuditCopy *copy = NULL;
    out[0] = '\0';
    switch (kind)
    {
        case BC_COMMITTED:
            time_text(b->ts, out, cap);
            break;
        case BC_ID:
            if (b->revision > 0)
            {
                snprintf(out, cap, "%u (revision %u)", b->id, b->revision);
            }
            else
            {
                snprintf(out, cap, "%u", b->id);
            }
            break;
        case BC_NAME:
            snprintf(out, cap, "%s", b->name != NULL ? b->name : "");
            break;
        case BC_PLACE:
            snprintf(out, cap, "%s", b->place != NULL ? b->place : "");
            break;
        case BC_MEDIA:
            if (b->device != NULL)
            {
                snprintf(out, cap, "%s", b->device); /* Hart: the vDrive ID */
            }
            else if (b->media >= 0)
            {
                snprintf(out, cap, b->central ? "%d (central)" : "%d", b->media);
            }
            break;
        case BC_VOTETYPE:
            vote_type_name(b->vote_type, out, cap);
            break;
        case BC_BALLOTS:
            count_text(b->ballots, out, cap);
            break;
        case BC_USER:
        {
            const EeAuditEvent *ev = batch_event(a, b, &copy);
            snprintf(out, cap, "%s", EeAudit_Str(copy, ev->user));
            break;
        }
        case BC_STATUS:
            batch_status(a, b, out, cap);
            break;
        default:
            break;
    }
}

/* -------------------------------------------------------------------------- */
/* Rows, columns, sorting (Windows' Aud_BuildRows, Aud_BuildColumns, Aud_Sort) */
/* -------------------------------------------------------------------------- */

typedef struct SortCx
{
    const EeUiAudit *a;
    uint8_t kind;
    int asc;
} SortCx;

static int cmp_i64(int64_t x, int64_t y)
{
    return x < y ? -1 : (x > y ? 1 : 0);
}

/* the UTF-8 text a text column sorts by */
static const char *sort_text(const EeUiAudit *a, const AudRow *row, uint8_t kind)
{
    const EeAuditCopy *copy = NULL;
    const EeAuditEvent *ev = row_event(a, row, &copy);
    switch (kind)
    {
        case AC_EVENT:
            return EeAudit_Str(copy, ev->level);
        case AC_MODULE:
            return EeAudit_Str(copy, ev->module);
        case AC_USER:
            return EeAudit_Str(copy, ev->user);
        case AC_DESC:
            return EeAudit_Desc(copy, ev);
        default:
            return "";
    }
}

/* Windows' Aud_SortCmp */
static int event_cmp(void *ctx, const void *pa, const void *pb)
{
    const SortCx *sc = (const SortCx *)ctx;
    const AudRow *a = (const AudRow *)pa;
    const AudRow *b = (const AudRow *)pb;
    int r = 0;
    switch (sc->kind)
    {
        case AC_TIMESTAMP:
        {
            const EeAuditCopy *ca = NULL, *cb = NULL;
            int64_t x = row_event(sc->a, a, &ca)->ts;
            int64_t y = row_event(sc->a, b, &cb)->ts;
            r = cmp_i64(x, y);
            if (r == 0)
            {
                /* one second: printed order is newest first */
                r = a->seq > b->seq ? -1 : (a->seq < b->seq ? 1 : 0);
            }
            break;
        }
        case AC_LOG:
            r = (int)a->log - (int)b->log;
            break;
        case AC_COPIES:
        {
            uint32_t x = row_copies(sc->a, a), y = row_copies(sc->a, b);
            r = x < y ? -1 : (x > y ? 1 : 0);
            break;
        }
        default:
            r = _stricmp(sort_text(sc->a, a, sc->kind), sort_text(sc->a, b, sc->kind));
            break;
    }
    if (!sc->asc)
    {
        r = -r;
    }
    if (r == 0)
    {
        r = a->seq < b->seq ? -1 : (a->seq > b->seq ? 1 : 0);
    }
    return r;
}

/* Windows' Aud_BatchSortCmp: numbers and times by value, text A-Z, status by kind then time */
static int batch_cmp(void *ctx, const void *pa, const void *pb)
{
    const SortCx *sc = (const SortCx *)ctx;
    const AudRow *ra = (const AudRow *)pa;
    const AudRow *rb = (const AudRow *)pb;
    const EeAuditBatch *a = &sc->a->acct.batches[ra->idx];
    const EeAuditBatch *b = &sc->a->acct.batches[rb->idx];
    int r = 0;
    switch (sc->kind)
    {
        case BC_COMMITTED:
            r = cmp_i64(a->ts, b->ts);
            break;
        case BC_ID:
            r = cmp_i64(a->id, b->id);
            break;
        case BC_NAME:
            r = _stricmp(a->name != NULL ? a->name : "", b->name != NULL ? b->name : "");
            break;
        case BC_PLACE:
            r = _stricmp(a->place != NULL ? a->place : "", b->place != NULL ? b->place : "");
            break;
        case BC_MEDIA:
            if (a->device != NULL && b->device != NULL)
            {
                r = strcmp(a->device, b->device);
                break;
            }
            r = cmp_i64(a->media, b->media);
            if (r == 0)
            {
                r = (int)a->central - (int)b->central;
            }
            break;
        case BC_VOTETYPE:
            r = a->vote_type - b->vote_type;
            break;
        case BC_BALLOTS:
            r = cmp_i64(a->ballots, b->ballots);
            break;
        case BC_USER:
        {
            const EeAuditCopy *ca = NULL, *cb = NULL;
            const EeAuditEvent *ea = batch_event(sc->a, a, &ca);
            const EeAuditEvent *eb = batch_event(sc->a, b, &cb);
            r = _stricmp(EeAudit_Str(ca, ea->user), EeAudit_Str(cb, eb->user));
            break;
        }
        case BC_STATUS:
            r = (int)a->test - (int)b->test;
            if (r == 0)
            {
                r = a->status - b->status;
            }
            if (r == 0 && a->status == EE_AUDIT_BATCH_CLEARED)
            {
                r = cmp_i64(a->clear, b->clear);
            }
            break;
        default:
            break;
    }
    if (!sc->asc)
    {
        r = -r;
    }
    if (r == 0)
    {
        r = ra->seq < rb->seq ? -1 : (ra->seq > rb->seq ? 1 : 0);
    }
    return r;
}

static int seq_cmp(const void *pa, const void *pb)
{
    const AudRow *a = (const AudRow *)pa;
    const AudRow *b = (const AudRow *)pb;
    return a->seq < b->seq ? -1 : (a->seq > b->seq ? 1 : 0);
}

static void sort_rows(EeUiAudit *a)
{
    if (a->nrows < 2)
    {
        return;
    }
    if (a->sort_col < 0 || a->sort_col >= a->ncols)
    {
        qsort(a->rows, a->nrows, sizeof(AudRow), seq_cmp);
    }
    else
    {
        SortCx sc;
        sc.a = a;
        sc.kind = a->col_kind[a->sort_col];
        sc.asc = a->sort_asc;
        qsort_s(a->rows,
                a->nrows,
                sizeof(AudRow),
                a->view == EE_UI_AUDIT_BATCHES ? batch_cmp : event_cmp,
                &sc);
    }
}

/* -------------------------------------------------------------------------- */
/* Filter: matching (Windows' Aud_ParseTime, Aud_RuleMatches, Aud_FieldsPass,  */
/* Aud_EventPasses, Aud_BatchPasses, Aud_CompileFilter)                       */
/* -------------------------------------------------------------------------- */

/* a rule that is on, ready to match: its text, or its time */
typedef struct AudRule
{
    uint32_t column;
    int relation;
    int exclude;
    const char *text; /* (in a->rules) */
    int64_t ts;
} AudRule;

/* A typed time: "MM/DD/YYYY", optionally followed by "hh:mm[:ss]" and AM / PM (24-hour without),
 * or "YYYY-MM-DD[ hh:mm[:ss]]". 0 when it is not one. */
static int parse_time(const char *s, int64_t *out)
{
    unsigned y = 0, mo = 0, d = 0, h = 0, mi = 0, sec = 0;
    int used = 0;
    const char *p;
    while (*s == ' ')
    {
        s++;
    }
    if (sscanf(s, "%4u-%2u-%2u%n", &y, &mo, &d, &used) == 3 ||
        sscanf(s, "%2u/%2u/%4u%n", &mo, &d, &y, &used) == 3)
    {
        p = s + used;
    }
    else
    {
        return 0;
    }
    if (y < 1900 || y > 2199 || mo < 1 || mo > 12 || d < 1 || d > 31)
    {
        return 0;
    }
    while (*p == ' ')
    {
        p++;
    }
    if (*p != '\0')
    {
        used = 0;
        if (sscanf(p, "%2u:%2u%n", &h, &mi, &used) != 2)
        {
            return 0;
        }
        p += used;
        if (*p == ':')
        {
            used = 0;
            if (sscanf(p + 1, "%2u%n", &sec, &used) != 1)
            {
                return 0;
            }
            p += 1 + used;
        }
        while (*p == ' ')
        {
            p++;
        }
        if ((p[0] == 'A' || p[0] == 'a' || p[0] == 'P' || p[0] == 'p') &&
            (p[1] == 'M' || p[1] == 'm'))
        {
            if (h < 1 || h > 12)
            {
                return 0;
            }
            h = (h % 12) + ((p[0] == 'P' || p[0] == 'p') ? 12u : 0u);
            p += 2;
        }
        while (*p == ' ')
        {
            p++;
        }
        if (*p != '\0' || h > 23 || mi > 59 || sec > 59)
        {
            return 0;
        }
    }
    *out = EeAudit_MakeTime((int)y, (int)mo, (int)d, (int)h, (int)mi, (int)sec);
    return 1;
}

static char lower_ascii(char c)
{
    return (c >= 'A' && c <= 'Z') ? (char)(c - 'A' + 'a') : c;
}

/* @p needle in @p hay, ASCII letters compared without case */
static int contains_i(const char *hay, const char *needle)
{
    size_t i, k;
    if (needle[0] == '\0')
    {
        return 1;
    }
    for (i = 0; hay[i] != '\0'; i++)
    {
        for (k = 0; needle[k] != '\0' && hay[i + k] != '\0' &&
                    lower_ascii(hay[i + k]) == lower_ascii(needle[k]);
             k++)
        {
        }
        if (needle[k] == '\0')
        {
            return 1;
        }
    }
    return 0;
}

static int rule_matches(const AudRule *r, const char *text, int64_t ts)
{
    switch (r->relation)
    {
        case EE_UI_REL_IS_NOT:
            return _stricmp(text, r->text) != 0;
        case EE_UI_REL_CONTAINS:
            return contains_i(text, r->text);
        case EE_UI_REL_EXCLUDES:
            return !contains_i(text, r->text);
        case EE_UI_REL_MORE_THAN: /* on or after */
            return ts >= r->ts;
        case EE_UI_REL_LESS_THAN: /* before */
            return ts < r->ts;
        default:
            return _stricmp(text, r->text) == 0;
    }
}

/* A row's fields (@p text indexed by EE_UI_AUDF_*; NULL = not in this view) pass the rules: a
 * matching Exclude hides it; Include rules on one column are alternatives, except Timestamp
 * rules, which all apply (so "on or after" and "before" give a range); columns all apply. */
static int fields_pass(const EeUiAudit *a, const char *const *text, int64_t ts)
{
    int any_inc[EE_UI_AUDF_COUNT] = {0}, inc[EE_UI_AUDF_COUNT] = {0};
    uint32_t i;
    int c;
    for (i = 0; i < a->nmatch; i++)
    {
        const AudRule *r = &a->match[i];
        int m;
        if (r->column >= EE_UI_AUDF_COUNT || text[r->column] == NULL)
        {
            continue; /* a rule for the other view */
        }
        m = rule_matches(r, text[r->column], ts);
        if (r->exclude)
        {
            if (m)
            {
                return 0;
            }
        }
        else if (r->column == EE_UI_AUDF_TIMESTAMP)
        {
            if (!m)
            {
                return 0;
            }
        }
        else
        {
            any_inc[r->column] = 1;
            inc[r->column] = inc[r->column] || m;
        }
    }
    for (c = 0; c < EE_UI_AUDF_COUNT; c++)
    {
        if (any_inc[c] && !inc[c])
        {
            return 0;
        }
    }
    return 1;
}

static int event_passes(const EeUiAudit *a, int li, const EeAuditCopy *copy, const EeAuditEvent *ev)
{
    const char *text[EE_UI_AUDF_COUNT];
    text[EE_UI_AUDF_TIMESTAMP] = "";
    text[EE_UI_AUDF_LOG] = EeAudit_LogNameA(log_of(a, li)->kind);
    text[EE_UI_AUDF_EVENT] = EeAudit_Str(copy, ev->level);
    text[EE_UI_AUDF_MODULE] = EeAudit_Str(copy, ev->module);
    text[EE_UI_AUDF_USER] = EeAudit_Str(copy, ev->user);
    text[EE_UI_AUDF_DESC] = EeAudit_Desc(copy, ev);
    text[EE_UI_AUDF_VOTETYPE] = NULL;
    return fields_pass(a, text, ev->ts);
}

/* a batch passes by its commit event's fields and its vote type */
static int batch_passes(const EeUiAudit *a, const EeAuditBatch *b)
{
    static const char *const k_vt[EE_AUDIT_VT_COUNT] = {"Other",
                                                        "Early voting",
                                                        "Election Day",
                                                        "Mail",
                                                        "Provisional"};
    const EeAuditCopy *copy = NULL;
    const EeAuditEvent *ev = batch_event(a, b, &copy);
    const char *text[EE_UI_AUDF_COUNT];
    text[EE_UI_AUDF_TIMESTAMP] = "";
    text[EE_UI_AUDF_LOG] = EeAudit_LogNameA(a->acct.log + 1);
    text[EE_UI_AUDF_EVENT] = EeAudit_Str(copy, ev->level);
    text[EE_UI_AUDF_MODULE] = EeAudit_Str(copy, ev->module);
    text[EE_UI_AUDF_USER] = EeAudit_Str(copy, ev->user);
    text[EE_UI_AUDF_DESC] = EeAudit_Desc(copy, ev);
    text[EE_UI_AUDF_VOTETYPE] =
        (b->vote_type >= 0 && b->vote_type < EE_AUDIT_VT_COUNT) ? k_vt[b->vote_type] : "Other";
    return fields_pass(a, text, b->ts);
}

/* the rules that are on, ready to match; 0 when out of memory (no filter then) */
static int compile_filter(EeUiAudit *a)
{
    uint32_t i;
    free(a->match);
    a->match = NULL;
    a->nmatch = 0;
    a->filt_active = 0;
    for (i = 0; i < a->nrules; i++)
    {
        a->filt_active = a->filt_active || a->rules[i].enabled;
    }
    if (!a->filt_active)
    {
        return 1;
    }
    a->match = (AudRule *)calloc(a->nrules, sizeof(AudRule));
    if (a->match == NULL)
    {
        a->filt_active = 0;
        return 0;
    }
    for (i = 0; i < a->nrules; i++)
    {
        const EeUiRule *f = &a->rules[i];
        AudRule *r = &a->match[a->nmatch];
        if (!f->enabled || f->column >= EE_UI_AUDF_COUNT)
        {
            continue;
        }
        r->column = f->column;
        r->relation = f->relation;
        r->exclude = f->exclude != 0;
        r->text = f->value;
        if (f->column == EE_UI_AUDF_TIMESTAMP && !parse_time(f->value, &r->ts))
        {
            continue; /* (refused when added; a loaded file's bad time is skipped) */
        }
        a->nmatch++;
    }
    return 1;
}

/* the rows of the view in printed order: the session's batches in load order, one copy as
 * printed, or the merged events of the logs shown, the logs interleaved newest first */
static int build_rows(EeUiAudit *a)
{
    uint32_t n = 0, cap;
    free(a->rows);
    a->rows = NULL;
    a->nrows = 0;
    a->nrows_all = 0;
    if (a->view == EE_UI_AUDIT_BATCHES)
    {
        const EeAuditSession *s;
        uint32_t i;
        if (a->session < 0 || (uint32_t)a->session >= a->acct.nsessions)
        {
            return 1;
        }
        s = &a->acct.sessions[a->session];
        a->rows = (AudRow *)malloc(((size_t)s->nbatches + 1) * sizeof(AudRow));
        if (a->rows == NULL)
        {
            return 0;
        }
        for (i = 0; i < s->nbatches; i++)
        {
            a->rows[n].idx = s->first_batch + i;
            a->rows[n].log = (uint8_t)a->acct.log;
            a->rows[n].seq = n;
            n++;
        }
    }
    else if (a->show_copy != AUD_MERGED)
    {
        const EeAuditCopy *c = &log_of(a, a->show_copy_log)->copies[a->show_copy];
        uint32_t i;
        cap = c->nevents;
        a->rows = (AudRow *)malloc(((size_t)cap + 1) * sizeof(AudRow));
        if (a->rows == NULL)
        {
            return 0;
        }
        for (i = 0; i < c->nevents; i++)
        {
            a->rows[n].idx = i;
            a->rows[n].log = (uint8_t)a->show_copy_log;
            a->rows[n].seq = n;
            n++;
        }
    }
    else
    {
        uint32_t next[EE_AUDIT_NLOGS], ne[EE_AUDIT_NLOGS];
        int li;
        cap = 0;
        for (li = 0; li < EE_AUDIT_NLOGS; li++)
        {
            const EeAuditLog *log = log_of(a, li);
            next[li] = 0;
            ne[li] = a->show_log == 0 || a->show_log == log->kind ? log->nevents : 0;
            cap += ne[li];
        }
        a->rows = (AudRow *)malloc(((size_t)cap + 1) * sizeof(AudRow));
        if (a->rows == NULL)
        {
            return 0;
        }
        for (;;)
        {
            /* the newest next event of the logs (the lower log on a tie) */
            int take = -1;
            int64_t best = 0;
            for (li = 0; li < EE_AUDIT_NLOGS; li++)
            {
                if (next[li] < ne[li])
                {
                    const EeAuditCopy *c = NULL;
                    int64_t ts = EeAudit_MergedEvent(log_of(a, li), next[li], &c)->ts;
                    if (take < 0 || ts > best)
                    {
                        take = li;
                        best = ts;
                    }
                }
            }
            if (take < 0)
            {
                break;
            }
            a->rows[n].idx = next[take]++;
            a->rows[n].log = (uint8_t)take;
            a->rows[n].seq = n;
            n++;
        }
    }
    a->nrows_all = n;
    if (a->filt_active)
    {
        /* the rows that pass the filter, in order */
        uint32_t i, k = 0;
        for (i = 0; i < n; i++)
        {
            const AudRow *row = &a->rows[i];
            int pass;
            if (a->view == EE_UI_AUDIT_BATCHES)
            {
                pass = batch_passes(a, &a->acct.batches[row->idx]);
            }
            else
            {
                const EeAuditCopy *copy = NULL;
                const EeAuditEvent *ev = row_event(a, row, &copy);
                pass = event_passes(a, row->log, copy, ev);
            }
            if (pass)
            {
                a->rows[k++] = *row;
            }
        }
        n = k;
    }
    a->nrows = n;
    return 1;
}

typedef struct ColDef
{
    uint8_t kind;
    const char *title;
    int width;
    int right;
} ColDef;

static const ColDef k_events[AC_COUNT] = {{AC_TIMESTAMP, "Timestamp", 150, 0},
                                          {AC_LOG, "Log", 64, 0},
                                          {AC_EVENT, "Event", 64, 0},
                                          {AC_MODULE, "Module", 140, 0},
                                          {AC_USER, "User Id", 110, 0},
                                          {AC_DESC, "Description", 480, 0},
                                          {AC_COPIES, "Copies", 70, 0}};
static const ColDef k_batches[BC_END - BC_COMMITTED] = {{BC_COMMITTED, "Committed", 150, 0},
                                                        {BC_ID, "Batch ID", 70, 1},
                                                        {BC_NAME, "Batch Name", 220, 0},
                                                        {BC_PLACE, "Poll Place", 180, 0},
                                                        {BC_MEDIA, "Media", 80, 1},
                                                        {BC_VOTETYPE, "Vote Type", 96, 0},
                                                        {BC_BALLOTS, "Ballots", 70, 1},
                                                        {BC_USER, "User Id", 100, 0},
                                                        {BC_STATUS, "Status", 260, 0}};
/* Hart: the Event Data, the Device ID; a batch is a vDrive read */
static const ColDef k_hart_events[AC_COUNT] = {{AC_TIMESTAMP, "Log Date & Time", 150, 0},
                                               {AC_LOG, "Log", 96, 0},
                                               {AC_EVENT, "Event", 170, 0},
                                               {AC_MODULE, "Device ID", 100, 0},
                                               {AC_USER, "User", 90, 0},
                                               {AC_DESC, "Event Data", 520, 0},
                                               {AC_COPIES, "Copies", 70, 0}};
static const ColDef k_hart_batches[] = {{BC_COMMITTED, "Read", 150, 0},
                                        {BC_ID, "Read No.", 64, 1},
                                        {BC_PLACE, "Polling Place", 220, 0},
                                        {BC_MEDIA, "vDrive ID", 190, 0},
                                        {BC_VOTETYPE, "Vote Type", 96, 0},
                                        {BC_BALLOTS, "Ballots", 70, 1},
                                        {BC_USER, "User", 100, 0},
                                        {BC_STATUS, "Status", 260, 0}};

static const ColDef *col_defs(const EeUiAudit *a, int *n)
{
    int hart = is_hart(a);
    if (a->view == EE_UI_AUDIT_BATCHES)
    {
        *n = hart ? (int)(sizeof(k_hart_batches) / sizeof(k_hart_batches[0]))
                  : (int)(sizeof(k_batches) / sizeof(k_batches[0]));
        return hart ? k_hart_batches : k_batches;
    }
    *n = AC_COUNT;
    return hart ? k_hart_events : k_events;
}

static const ColDef *col_def(const EeUiAudit *a, uint32_t col)
{
    int n, i;
    const ColDef *defs = col_defs(a, &n);
    if (col >= (uint32_t)a->ncols)
    {
        return NULL;
    }
    for (i = 0; i < n; i++)
    {
        if (defs[i].kind == a->col_kind[col])
        {
            return &defs[i];
        }
    }
    return NULL;
}

/* the view's columns: Copies only merged, Log only for more than one log shown merged */
static void build_columns(EeUiAudit *a)
{
    int ndefs, i, n = 0;
    const ColDef *defs = col_defs(a, &ndefs);
    for (i = 0; i < ndefs && n < AUD_MAX_COLS; i++)
    {
        if (defs[i].kind == AC_COPIES && a->show_copy != AUD_MERGED)
        {
            continue; /* one copy as printed */
        }
        if (defs[i].kind == AC_LOG &&
            (a->show_copy != AUD_MERGED || a->show_log != 0 || num_logs(a) < 2))
        {
            continue; /* one log */
        }
        a->col_kind[n++] = defs[i].kind;
    }
    a->ncols = n;
}

/* rows and columns again after a view change; the sort is kept while its column is shown
 * (Windows' Aud_Rebuild) */
static void rebuild(EeUiAudit *a)
{
    uint8_t sort_kind =
        (a->sort_col >= 0 && a->sort_col < a->ncols) ? a->col_kind[a->sort_col] : 0xFF;
    int i;
    if (!build_rows(a))
    {
        a->nrows = 0; /* (Windows: "Out of memory.") */
        a->nrows_all = 0;
    }
    build_columns(a);
    a->sort_col = -1;
    for (i = 0; i < a->ncols && sort_kind != 0xFF; i++)
    {
        if (a->col_kind[i] == sort_kind)
        {
            a->sort_col = i;
            break;
        }
    }
    sort_rows(a);
}

/* -------------------------------------------------------------------------- */
/* Loading (Windows' AudLoadThreadProc, App_BeginOpenAudit, App_CreateAuditWindow) */
/* -------------------------------------------------------------------------- */

typedef struct ProgressCx
{
    EeUiAuditProgressFn fn;
    void *user;
} ProgressCx;

static BOOL on_progress(const EeLoadProgress *p, void *user)
{
    ProgressCx *c = (ProgressCx *)user;
    return c->fn == NULL || c->fn(c->user, p->percent > 100u ? 100u : p->percent) != 0;
}

void EeUiAudit_Free(EeUiAudit *a)
{
    if (a == NULL)
    {
        return;
    }
    free(a->rows);
    free(a->rules);
    free(a->match);
    if (a->have_notes)
    {
        EeAudit_FreeNotes(&a->notes);
    }
    if (a->have_acct)
    {
        EeAudit_FreeAccounting(&a->acct);
    }
    if (a->el != NULL)
    {
        EeAudit_FreeElections(a->el, 1);
    }
    free(a->path);
    free(a->title);
    free(a);
}

/* "05/26/2026" from yyyymmdd (Windows' Aud_FormatDate) */
static void date_text(int yyyymmdd, char *out, size_t cap)
{
    if (yyyymmdd <= 0)
    {
        snprintf(out, cap, "date unknown");
        return;
    }
    snprintf(out, cap, "%02d/%02d/%04d", yyyymmdd / 100 % 100, yyyymmdd % 100, yyyymmdd / 10000);
}

/* a window for one election (Windows' App_CreateAuditWindow), taking @p el over (moved; the
 * source is zeroed) */
static EeUiAudit *audit_new(EeAuditElection *el)
{
    EeUiAudit *a = (EeUiAudit *)calloc(1, sizeof(EeUiAudit));
    EeAuditElection *mine = (EeAuditElection *)malloc(sizeof(EeAuditElection));
    char date[32], title[800];
    const char *cust, *name;
    int li;
    if (a == NULL || mine == NULL)
    {
        free(a);
        free(mine); /* (@p el stays with the caller, who frees it) */
        return NULL;
    }
    *mine = *el; /* move */
    memset(el, 0, sizeof(*el));
    a->el = mine;
    a->show_copy = AUD_MERGED;
    a->sort_col = -1;
    a->sort_asc = 1;
    for (li = 0; li < EE_AUDIT_NLOGS && a->path == NULL; li++)
    {
        if (mine->logs[li].ncopies > 0)
        {
            a->path = utf8_of(mine->logs[li].copies[0].path);
        }
    }
    for (li = 0; li < EE_AUDIT_NLOGS; li++)
    {
        const EeAuditLog *log = &mine->logs[li];
        uint32_t i;
        if (log->ncopies < 2)
        {
            continue;
        }
        for (i = 0; i < log->nevents; i++)
        {
            if ((log->events[i].copies & (1ull << (log->ncopies - 1))) == 0)
            {
                a->lacking[li]++;
            }
        }
    }
    if (mine->logs[0].ncopies > 0 || EeAudit_IsHart(mine))
    {
        a->have_acct = EeAudit_ElectionAccounting(mine, &a->acct) ? 1 : 0;
    }
    a->session = default_session(a);
    a->have_notes = EeAudit_Notable(mine, &a->notes) ? 1 : 0;
    /* "Travis County — 2026 Primary Runoff (05/26/2026) — Audit Logs" (Windows' Aud_ElectionLabel) */
    cust = mine->customer != NULL ? mine->customer : "";
    name = mine->election != NULL ? mine->election : "";
    date_text(mine->election_date, date, sizeof(date));
    snprintf(title,
             sizeof(title),
             "%s%s%s (%s) \xE2\x80\x94 Audit Logs",
             cust,
             cust[0] != '\0' && name[0] != '\0' ? " \xE2\x80\x94 " : "",
             name,
             date);
    a->title = dup_utf8(title);
    if (a->title == NULL || (a->path == NULL && num_logs(a) > 0))
    {
        EeUiAudit_Free(a);
        return NULL;
    }
    rebuild(a);
    return a;
}

int EeUiAudit_Load(const char *const *paths_utf8,
                   uint32_t n,
                   EeUiAuditProgressFn fn,
                   void *user,
                   volatile int32_t *cancel,
                   EeUiAudit ***out,
                   uint32_t *nout,
                   char *err,
                   size_t errcap)
{
    wchar_t **paths;
    wchar_t werr[512];
    EeAuditElection *els = NULL;
    uint32_t nels = 0, i, k = 0;
    EeLoadStatus st;
    ProgressCx cx;
    EeUiAudit **arr;
    int ok = 1;
    if (out != NULL)
    {
        *out = NULL;
    }
    if (nout != NULL)
    {
        *nout = 0;
    }
    if (err != NULL && errcap > 0)
    {
        err[0] = '\0';
    }
    if (paths_utf8 == NULL || n == 0 || out == NULL || nout == NULL)
    {
        return EE_UI_AUDIT_ERROR;
    }
    paths = (wchar_t **)calloc(n, sizeof(wchar_t *));
    for (i = 0; paths != NULL && i < n && ok; i++)
    {
        paths[i] = wide_of(paths_utf8[i]);
        ok = paths[i] != NULL;
    }
    if (paths == NULL || !ok)
    {
        for (i = 0; paths != NULL && i < n; i++)
        {
            free(paths[i]);
        }
        free(paths);
        StringCchCopyA(err, errcap, "Out of memory.");
        return EE_UI_AUDIT_ERROR;
    }
    cx.fn = fn;
    cx.user = user;
    werr[0] = L'\0';
    st = EeAudit_LoadFiles((const wchar_t *const *)paths,
                           n,
                           &els,
                           &nels,
                           (volatile LONG *)cancel,
                           on_progress,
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
        return EE_UI_AUDIT_CANCELLED;
    }
    if (st != EeLoadStatus_Ok)
    {
        utf8_into(werr[0] != L'\0' ? werr : L"Could not load the audit logs.", err, errcap);
        return EE_UI_AUDIT_ERROR;
    }
    arr = (EeUiAudit **)calloc(nels > 0 ? nels : 1, sizeof(EeUiAudit *));
    for (i = 0; arr != NULL && i < nels; i++)
    {
        EeUiAudit *a = audit_new(&els[i]);
        if (a != NULL)
        {
            arr[k++] = a;
        }
    }
    EeAudit_FreeElections(els, nels);
    if (arr == NULL || k < nels)
    {
        for (i = 0; arr != NULL && i < k; i++)
        {
            EeUiAudit_Free(arr[i]);
        }
        free(arr);
        StringCchCopyA(err, errcap, "Out of memory.");
        return EE_UI_AUDIT_ERROR;
    }
    *out = arr;
    *nout = k;
    return EE_UI_AUDIT_OK;
}

const char *EeUiAudit_WindowTitle(const EeUiAudit *a)
{
    return a != NULL && a->title != NULL ? a->title : "Audit Logs";
}

const char *EeUiAudit_Path(const EeUiAudit *a)
{
    return a != NULL && a->path != NULL ? a->path : "";
}

int EeUiAudit_IsHart(const EeUiAudit *a)
{
    return a != NULL && is_hart(a);
}

/* -------------------------------------------------------------------------- */
/* The View menu (Windows' App_CreateAuditMenu, WM_INITMENUPOPUP, WM_COMMAND)  */
/* -------------------------------------------------------------------------- */

int EeUiAudit_View(const EeUiAudit *a)
{
    return a != NULL ? a->view : EE_UI_AUDIT_EVENTS;
}

int EeUiAudit_HasBatches(const EeUiAudit *a)
{
    return a != NULL && a->session >= 0;
}

const char *EeUiAudit_BatchesMenuText(const EeUiAudit *a)
{
    return a != NULL && is_hart(a) ? "vDrive Reads" : "Ballot Batches";
}

int EeUiAudit_SetView(EeUiAudit *a, int view)
{
    int want = view == EE_UI_AUDIT_BATCHES ? EE_UI_AUDIT_BATCHES : EE_UI_AUDIT_EVENTS;
    if (a == NULL || want == a->view || (want == EE_UI_AUDIT_BATCHES && a->session < 0))
    {
        return 0;
    }
    a->view = want;
    rebuild(a);
    return 1;
}

uint32_t EeUiAudit_LogItems(const EeUiAudit *a, int *kinds, uint32_t cap)
{
    int list[1 + EE_AUDIT_NLOGS];
    uint32_t n = 0, i;
    if (a == NULL)
    {
        return 0;
    }
    list[n++] = 0;
    if (is_hart(a))
    {
        list[n++] = EE_AUDIT_HART_COUNT;
        list[n++] = EE_AUDIT_HART_CENTRAL;
        list[n++] = EE_AUDIT_HART_DATA;
        list[n++] = EE_AUDIT_HART_BUILD;
    }
    if (!is_hart(a) || log_of(a, 0)->ncopies > 0 || log_of(a, 1)->ncopies > 0)
    {
        list[n++] = EE_AUDIT_ELECTION;
        list[n++] = EE_AUDIT_ADMIN;
    }
    for (i = 0; kinds != NULL && i < n && i < cap; i++)
    {
        kinds[i] = list[i];
    }
    return n;
}

const char *EeUiAudit_LogItemText(int kind)
{
    return kind == 0 ? "All" : log_name(kind);
}

int EeUiAudit_LogItemEnabled(const EeUiAudit *a, int kind)
{
    return a != NULL &&
           (kind == 0 || (kind >= 1 && kind <= EE_AUDIT_NLOGS && log_of(a, kind - 1)->ncopies > 0));
}

int EeUiAudit_LogItemChecked(const EeUiAudit *a, int kind)
{
    return a != NULL && a->view == EE_UI_AUDIT_EVENTS && a->show_copy == AUD_MERGED &&
           a->show_log == kind;
}

void EeUiAudit_ShowLog(EeUiAudit *a, int kind)
{
    if (a == NULL)
    {
        return;
    }
    a->show_log = kind >= 1 && kind <= EE_AUDIT_NLOGS ? kind : 0;
    a->view = EE_UI_AUDIT_EVENTS;
    a->show_copy = AUD_MERGED;
    rebuild(a);
}

/* copy @p i (of every log's, in order): its log and number */
static int copy_at(const EeUiAudit *a, uint32_t i, int *li, uint32_t *ci)
{
    int l;
    for (l = 0; l < EE_AUDIT_NLOGS; l++)
    {
        if (i < log_of(a, l)->ncopies)
        {
            *li = l;
            *ci = i;
            return 1;
        }
        i -= log_of(a, l)->ncopies;
    }
    return 0;
}

uint32_t EeUiAudit_CopyItems(const EeUiAudit *a)
{
    uint32_t n = 0;
    int li;
    for (li = 0; a != NULL && li < EE_AUDIT_NLOGS; li++)
    {
        n += log_of(a, li)->ncopies;
    }
    return n;
}

/* Windows' Aud_CopyLabel */
void EeUiAudit_CopyItemText(const EeUiAudit *a, uint32_t i, char *out, size_t cap)
{
    int li;
    uint32_t ci;
    const EeAuditLog *log;
    const EeAuditCopy *c;
    char printed[64] = "print time unknown", t[48], name[512];
    if (out == NULL || cap == 0)
    {
        return;
    }
    out[0] = '\0';
    if (a == NULL || !copy_at(a, i, &li, &ci))
    {
        return;
    }
    log = log_of(a, li);
    c = &log->copies[ci];
    if (c->printed != 0)
    {
        snprintf(printed, sizeof(printed), "printed %s", time_text(c->printed, t, sizeof(t)));
    }
    snprintf(out,
             cap,
             "%s log, copy %u of %u, %s (%s)",
             log_name(log->kind),
             ci + 1,
             log->ncopies,
             printed,
             leaf_utf8(c->path, name, sizeof(name)));
}

int EeUiAudit_CopyItemNewLog(const EeUiAudit *a, uint32_t i)
{
    int li;
    uint32_t ci;
    return a != NULL && copy_at(a, i, &li, &ci) && ci == 0;
}

int EeUiAudit_CopyItemChecked(const EeUiAudit *a, int i)
{
    int li;
    uint32_t ci;
    if (a == NULL || a->view != EE_UI_AUDIT_EVENTS)
    {
        return 0;
    }
    if (i < 0)
    {
        return a->show_copy == AUD_MERGED;
    }
    return copy_at(a, (uint32_t)i, &li, &ci) && a->show_copy != AUD_MERGED &&
           a->show_copy_log == li && a->show_copy == (int)ci;
}

void EeUiAudit_ShowCopy(EeUiAudit *a, int i)
{
    int li;
    uint32_t ci;
    if (a == NULL)
    {
        return;
    }
    if (i < 0)
    {
        if (a->show_copy != AUD_MERGED || a->view != EE_UI_AUDIT_EVENTS)
        {
            a->view = EE_UI_AUDIT_EVENTS;
            a->show_copy = AUD_MERGED;
            rebuild(a);
        }
        return;
    }
    if (copy_at(a, (uint32_t)i, &li, &ci))
    {
        a->view = EE_UI_AUDIT_EVENTS;
        a->show_copy_log = li;
        a->show_copy = (int)ci;
        rebuild(a);
    }
}

int EeUiAudit_IsSorted(const EeUiAudit *a)
{
    return a != NULL && a->sort_col >= 0;
}

void EeUiAudit_ResetView(EeUiAudit *a)
{
    if (a != NULL && a->sort_col >= 0)
    {
        a->sort_col = -1;
        sort_rows(a);
    }
}

/* -------------------------------------------------------------------------- */
/* Rows, columns, cells (Windows' Aud_CellText, LVN_COLUMNCLICK, Aud_CustomDraw) */
/* -------------------------------------------------------------------------- */

uint32_t EeUiAudit_Rows(const EeUiAudit *a)
{
    return a != NULL ? a->nrows : 0;
}

uint32_t EeUiAudit_Columns(const EeUiAudit *a)
{
    return a != NULL ? (uint32_t)a->ncols : 0;
}

const char *EeUiAudit_ColumnTitle(const EeUiAudit *a, uint32_t col)
{
    const ColDef *d = a != NULL ? col_def(a, col) : NULL;
    return d != NULL ? d->title : "";
}

int EeUiAudit_ColumnWidth(const EeUiAudit *a, uint32_t col)
{
    const ColDef *d = a != NULL ? col_def(a, col) : NULL;
    return d != NULL ? d->width : 100;
}

const char *EeUiAudit_ColumnFit(const EeUiAudit *a, uint32_t col)
{
    const ColDef *d = a != NULL ? col_def(a, col) : NULL;
    if (d == NULL)
    {
        return NULL;
    }
    switch (d->kind)
    {
        case AC_TIMESTAMP:
        case BC_COMMITTED:
            return "12/31/2026 12:59:59PM";
        case AC_LOG:
        {
            /* (the longest name of the logs loaded) */
            const char *best = NULL;
            int li;
            for (li = 0; li < EE_AUDIT_NLOGS; li++)
            {
                if (log_of(a, li)->ncopies > 0 &&
                    (best == NULL || strlen(log_name(li + 1)) > strlen(best)))
                {
                    best = log_name(li + 1);
                }
            }
            return best;
        }
        case AC_EVENT:
            return is_hart(a) ? NULL : "Warning";
        case AC_MODULE:
            return is_hart(a) ? NULL : "Results Tally & Reporting";
        case AC_COPIES:
            return "10 of 10";
        case BC_ID:
            return "100000";
        case BC_MEDIA:
            return is_hart(a) ? NULL : "24 (central)";
        case BC_VOTETYPE:
            return "Election Day";
        case BC_BALLOTS:
            return "100,000";
        default:
            return NULL;
    }
}

int EeUiAudit_ColumnRight(const EeUiAudit *a, uint32_t col)
{
    const ColDef *d = a != NULL ? col_def(a, col) : NULL;
    return d != NULL && col > 0 && d->right; /* (column 0 is always left-aligned) */
}

const char *EeUiAudit_Cell(const EeUiAudit *a, uint32_t row, uint32_t col, char *buf, size_t cap)
{
    const AudRow *r;
    const EeAuditCopy *copy = NULL;
    const EeAuditEvent *ev;
    if (buf == NULL || cap == 0)
    {
        return "";
    }
    buf[0] = '\0';
    if (a == NULL || row >= a->nrows || col >= (uint32_t)a->ncols)
    {
        return buf;
    }
    r = &a->rows[row];
    if (a->view == EE_UI_AUDIT_BATCHES)
    {
        batch_cell(a, &a->acct.batches[r->idx], a->col_kind[col], buf, cap);
        return buf;
    }
    ev = row_event(a, r, &copy);
    switch (a->col_kind[col])
    {
        case AC_TIMESTAMP:
            time_text(ev->ts, buf, cap);
            break;
        case AC_LOG:
            snprintf(buf, cap, "%s", log_name(log_of(a, r->log)->kind));
            break;
        case AC_EVENT:
            snprintf(buf, cap, "%s", EeAudit_Str(copy, ev->level));
            break;
        case AC_MODULE:
            snprintf(buf, cap, "%s", EeAudit_Str(copy, ev->module));
            break;
        case AC_USER:
            snprintf(buf, cap, "%s", EeAudit_Str(copy, ev->user));
            break;
        case AC_DESC:
            snprintf(buf, cap, "%s", EeAudit_Desc(copy, ev));
            break;
        case AC_COPIES:
            snprintf(buf, cap, "%u of %u", row_copies(a, r), log_of(a, r->log)->ncopies);
            break;
        default:
            break;
    }
    return buf;
}

int EeUiAudit_RowStyle(const EeUiAudit *a, uint32_t row)
{
    if (a == NULL || row >= a->nrows)
    {
        return EE_UI_AUDIT_ROW_PLAIN;
    }
    if (a->view == EE_UI_AUDIT_BATCHES)
    {
        return a->acct.batches[a->rows[row].idx].status != EE_AUDIT_BATCH_COUNTED
                   ? EE_UI_AUDIT_ROW_GREY
                   : EE_UI_AUDIT_ROW_PLAIN;
    }
    return row_lacking(a, &a->rows[row]) ? EE_UI_AUDIT_ROW_LACKING : EE_UI_AUDIT_ROW_PLAIN;
}

void EeUiAudit_ClickHeading(EeUiAudit *a, uint32_t col)
{
    if (a == NULL || col >= (uint32_t)a->ncols)
    {
        return;
    }
    if ((int)col == a->sort_col)
    {
        a->sort_asc = !a->sort_asc;
    }
    else
    {
        a->sort_col = (int)col;
        /* copy and ballot counts sort most first; times oldest first (printed order is newest
         * first, and Reset View returns to it) */
        a->sort_asc = a->col_kind[col] != AC_COPIES && a->col_kind[col] != BC_BALLOTS;
    }
    sort_rows(a);
}

int EeUiAudit_SortColumn(const EeUiAudit *a, int *ascending)
{
    if (ascending != NULL)
    {
        *ascending = a != NULL ? a->sort_asc : 1;
    }
    return a != NULL ? a->sort_col : -1;
}

/* -------------------------------------------------------------------------- */
/* The status line (Windows' Aud_UpdateStatus, Aud_UpdateBatchStatus,          */
/* Aud_UpdateSelectionStatus)                                                  */
/* -------------------------------------------------------------------------- */

static void batch_status_line(EeUiAudit *a)
{
    char *buf = a->status;
    size_t cap = sizeof(a->status);
    char n1[32], n2[32], n3[32], part[200];
    int hart = is_hart(a);
    buf[0] = '\0';
    if (!a->have_acct || log_of(a, a->acct.log)->ncopies == 0)
    {
        snprintf(buf,
                 cap,
                 "%s",
                 hart ? "No VerityCount log is loaded, so there are no vDrive reads."
                      : "No Election log is loaded, so there are no ballot batches.");
        return;
    }
    if (a->session < 0)
    {
        snprintf(buf,
                 cap,
                 "%s",
                 hart ? "The VerityCount log shows no vDrive reads."
                      : "The Election log shows no ballot batches.");
        return;
    }
    {
        const EeAuditSession *s = &a->acct.sessions[a->session];
        /* (the session's times are in Ballot Accounting, so the rest fits) */
        if (hart)
        {
            snprintf(buf,
                     cap,
                     "Task %d of %u, %s (%s)",
                     a->session + 1,
                     a->acct.nsessions,
                     s->name != NULL ? s->name : "",
                     session_kind(a, (uint32_t)a->session));
        }
        else
        {
            snprintf(buf,
                     cap,
                     "Session %d of %u (%s)",
                     a->session + 1,
                     a->acct.nsessions,
                     session_kind(a, (uint32_t)a->session));
        }
        cat(buf, cap, BULLET);
        cat(buf, cap, count_text((int64_t)s->nbatches, n1, sizeof(n1)));
        cat(buf, cap, hart ? " vDrive reads, " : " batches, ");
        cat(buf, cap, count_text((int64_t)s->counted, n2, sizeof(n2)));
        cat(buf, cap, hart ? " counted" BULLET "ballots: " : " counted" BULLET "EMS ballots: ");
        cat(buf, cap, count_text(s->ballots, n3, sizeof(n3)));
        if (s->nclears > 0)
        {
            snprintf(part,
                     sizeof(part),
                     BULLET "%u media clear%s",
                     s->nclears,
                     s->nclears == 1 ? "" : "s");
            cat(buf, cap, part);
        }
        if (a->filt_active)
        {
            snprintf(part,
                     sizeof(part),
                     BULLET "filtered: %s shown",
                     count_text((int64_t)a->nrows, n1, sizeof(n1)));
            cat(buf, cap, part);
        }
    }
}

const char *EeUiAudit_StatusText(EeUiAudit *a)
{
    char buf[1600], part[400], n1[32], n2[32];
    uint32_t total = 0;
    int li;
    if (a == NULL)
    {
        return "";
    }
    if (a->view == EE_UI_AUDIT_BATCHES)
    {
        batch_status_line(a);
        return a->status;
    }
    buf[0] = '\0'; /* (the county, election and date are in the title bar) */
    if (a->have_notes && a->notes.per_category[EE_AUDIT_N_RESULTS_EARLY] > 0)
    {
        /* first, so it is never cut off */
        snprintf(
            part,
            sizeof(part),
            BULLET
            "RED FLAG: %u results output%s before Election Day (Reports \xE2\x86\x92 Notable Events)",
            a->notes.per_category[EE_AUDIT_N_RESULTS_EARLY],
            a->notes.per_category[EE_AUDIT_N_RESULTS_EARLY] == 1 ? "" : "s");
        cat(buf, sizeof(buf), part);
    }
    for (li = 0; li < EE_AUDIT_NLOGS; li++)
    {
        const EeAuditLog *log = log_of(a, li);
        if (log->ncopies == 0)
        {
            continue;
        }
        total += log->nevents;
        snprintf(part,
                 sizeof(part),
                 BULLET "%s log: %u cop%s",
                 log_name(log->kind),
                 log->ncopies,
                 log->ncopies == 1 ? "y" : "ies");
        cat(buf, sizeof(buf), part);
    }
    if (a->show_copy != AUD_MERGED)
    {
        const EeAuditLog *log = log_of(a, a->show_copy_log);
        snprintf(part,
                 sizeof(part),
                 BULLET "showing %s log copy %d of %u as printed: %s of %s events",
                 log_name(log->kind),
                 a->show_copy + 1,
                 log->ncopies,
                 count_text((int64_t)a->nrows, n1, sizeof(n1)),
                 count_text((int64_t)a->nrows_all, n2, sizeof(n2)));
    }
    else
    {
        snprintf(part,
                 sizeof(part),
                 BULLET "%s of %s events",
                 count_text((int64_t)a->nrows, n1, sizeof(n1)),
                 count_text((int64_t)total, n2, sizeof(n2)));
    }
    cat(buf, sizeof(buf), part);
    if (a->filt_active)
    {
        cat(buf, sizeof(buf), " (filtered)");
    }
    if (a->have_acct && a->acct.election_session >= 0)
    {
        snprintf(part,
                 sizeof(part),
                 a->acct.hart ? BULLET "ballots (election task): %s"
                              : BULLET "EMS ballots (election session): %s",
                 count_text(a->acct.sessions[a->acct.election_session].ballots, n1, sizeof(n1)));
        cat(buf, sizeof(buf), part);
    }
    for (li = 0; li < EE_AUDIT_NLOGS; li++)
    {
        if (a->lacking[li] > 0)
        {
            const EeAuditLog *log = log_of(a, li);
            uint32_t outside = log->checks[log->ncopies - 1].lacks_outside;
            snprintf(part,
                     sizeof(part),
                     BULLET "final %s log copy lacks %s event%s",
                     log_name(log->kind),
                     count_text((int64_t)a->lacking[li], n1, sizeof(n1)),
                     a->lacking[li] == 1 ? "" : "s");
            cat(buf, sizeof(buf), part);
            if (outside > 0)
            {
                snprintf(part,
                         sizeof(part),
                         " (%s outside its date range)",
                         count_text((int64_t)outside, n2, sizeof(n2)));
                cat(buf, sizeof(buf), part);
            }
        }
    }
    /* (every part starts with a separator: drop the first) */
    snprintf(a->status,
             sizeof(a->status),
             "%s",
             strncmp(buf, BULLET, strlen(BULLET)) == 0 ? buf + strlen(BULLET) : buf);
    return a->status;
}

const char *EeUiAudit_SelectionText(EeUiAudit *a, long row)
{
    char name[512];
    if (a == NULL)
    {
        return "";
    }
    a->selection[0] = '\0';
    if (row < 0 || (uint32_t)row >= a->nrows)
    {
        return a->selection;
    }
    if (a->view == EE_UI_AUDIT_BATCHES)
    {
        const EeAuditBatch *b = &a->acct.batches[a->rows[row].idx];
        const EeAuditCopy *copy = NULL;
        const EeAuditEvent *ev = batch_event(a, b, &copy);
        const EeAuditLog *log = log_of(a, a->acct.log);
        snprintf(a->selection,
                 sizeof(a->selection),
                 a->acct.hart ? "Read first in copy %u of %u: %s, page %u"
                              : "Commit first in copy %u of %u: %s, page %u",
                 log->events[b->event].copy + 1,
                 log->ncopies,
                 leaf_utf8(copy->path, name, sizeof(name)),
                 ev->page);
    }
    else
    {
        const AudRow *r = &a->rows[row];
        const EeAuditCopy *copy = NULL;
        const EeAuditEvent *ev = row_event(a, r, &copy);
        if (a->show_copy != AUD_MERGED)
        {
            snprintf(a->selection, sizeof(a->selection), "Page %u", ev->page);
        }
        else
        {
            const EeAuditLog *log = log_of(a, r->log);
            snprintf(a->selection,
                     sizeof(a->selection),
                     "First in copy %u of %u: %s, page %u",
                     log->events[r->idx].copy + 1,
                     log->ncopies,
                     leaf_utf8(copy->path, name, sizeof(name)),
                     ev->page);
        }
    }
    return a->selection;
}

/* (Windows' Aud_CopySelected) */
char *EeUiAudit_CopyText(const EeUiAudit *a, const uint32_t *rows, uint32_t n)
{
    CBuf b = {NULL, 0, 0, 0};
    char cell[4096];
    uint32_t i;
    int col;
    if (a == NULL || rows == NULL || n == 0 || a->ncols == 0)
    {
        return NULL;
    }
    for (i = 0; i < n; i++)
    {
        for (col = 0; col < a->ncols; col++)
        {
            const char *s = EeUiAudit_Cell(a, rows[i], (uint32_t)col, cell, sizeof(cell));
            cb_cat(&b, s, strlen(s));
            cb_cat(&b, col + 1 < a->ncols ? "\t" : "\r\n", col + 1 < a->ncols ? 1 : 2);
        }
    }
    if (b.failed)
    {
        free(b.p);
        return NULL;
    }
    return b.p;
}

int EeUiAudit_RowIsBatch(const EeUiAudit *a, uint32_t row)
{
    return a != NULL && a->view == EE_UI_AUDIT_BATCHES && row < a->nrows;
}

/* (Windows' Aud_GotoEvent, Aud_GotoBatchEvent) */
long EeUiAudit_GotoEvent(EeUiAudit *a, uint32_t row, int *hidden)
{
    int li;
    uint32_t ev, i;
    if (hidden != NULL)
    {
        *hidden = 0;
    }
    if (!EeUiAudit_RowIsBatch(a, row))
    {
        return -1;
    }
    li = a->acct.log;
    ev = a->acct.batches[a->rows[row].idx].event;
    a->view = EE_UI_AUDIT_EVENTS;
    a->show_copy = AUD_MERGED;
    if (a->show_log != 0 && a->show_log != log_of(a, li)->kind)
    {
        a->show_log = 0;
    }
    rebuild(a);
    for (i = 0; i < a->nrows; i++)
    {
        if (a->rows[i].log == (uint8_t)li && a->rows[i].idx == ev)
        {
            return (long)i;
        }
    }
    if (hidden != NULL && a->filt_active)
    {
        *hidden = 1;
    }
    return -1;
}

/* -------------------------------------------------------------------------- */
/* Filter: the Filter window's host (Windows' Aud_FilterCollect,              */
/* Aud_FilterRelations, Aud_FilterRelText, Aud_FilterValidate, App_ShowAuditFilter) */
/* -------------------------------------------------------------------------- */

static const char *const k_filter_titles[EE_UI_AUDF_COUNT] =
    {"Timestamp", "Log", "Event", "Module", "User Id", "Description", "Vote Type"};
static const wchar_t *const k_filter_wtitles[EE_UI_AUDF_COUNT] =
    {L"Timestamp", L"Log", L"Event", L"Module", L"User Id", L"Description", L"Vote Type"};

const char *EeUiAudit_FilterColumnTitle(uint32_t col)
{
    return col < EE_UI_AUDF_COUNT ? k_filter_titles[col] : NULL;
}

unsigned EeUiAudit_FilterRelations(uint32_t col)
{
    if (col == EE_UI_AUDF_DESC)
    {
        return (1u << EE_UI_REL_CONTAINS) | (1u << EE_UI_REL_EXCLUDES);
    }
    if (col == EE_UI_AUDF_TIMESTAMP)
    {
        return (1u << EE_UI_REL_MORE_THAN) | (1u << EE_UI_REL_LESS_THAN);
    }
    return (1u << EE_UI_REL_IS) | (1u << EE_UI_REL_IS_NOT);
}

const char *EeUiAudit_RelationText(int relation)
{
    switch (relation)
    {
        case EE_UI_REL_EXCLUDES:
            return "does not contain";
        case EE_UI_REL_MORE_THAN:
            return "on or after";
        case EE_UI_REL_LESS_THAN:
            return "before";
        default:
            return EeUiVoters_RelationName(relation);
    }
}

int EeUiAudit_FilterTyped(uint32_t col)
{
    return (EeUiAudit_FilterRelations(col) & (1u << EE_UI_REL_IS)) == 0;
}

/* Windows' Res_CompareText: two runs of digits as numbers, else without regard to case */
static int value_cmp(const void *pa, const void *pb)
{
    const char *a = *(const char *const *)pa, *b = *(const char *const *)pb;
    if (a[0] >= '0' && a[0] <= '9' && b[0] >= '0' && b[0] <= '9')
    {
        char *ea, *eb;
        unsigned long long na = strtoull(a, &ea, 10), nb = strtoull(b, &eb, 10);
        if (*ea == '\0' && *eb == '\0')
        {
            return na < nb ? -1 : (na > nb ? 1 : 0);
        }
    }
    return _stricmp(a, b);
}

/* @p v added unless blank or present (without regard to case), at most 8,000 (Windows'
 * Res_AddValue); 0 when out of memory */
static int add_value(char ***vals, uint32_t *n, uint32_t *cap, const char *v)
{
    uint32_t i;
    if (v == NULL || v[0] == '\0' || *n >= EE_FILTER_MAX_DISTINCT)
    {
        return 1;
    }
    for (i = 0; i < *n; i++)
    {
        if (_stricmp((*vals)[i], v) == 0)
        {
            return 1;
        }
    }
    if (*n + 1 > *cap)
    {
        uint32_t nc = *cap ? *cap * 2 : 64;
        char **p = (char **)realloc(*vals, (size_t)nc * sizeof(char *));
        if (p == NULL)
        {
            return 0;
        }
        *vals = p;
        *cap = nc;
    }
    if (((*vals)[*n] = dup_utf8(v)) == NULL)
    {
        return 0;
    }
    (*n)++;
    return 1;
}

static int i64_cmp(const void *pa, const void *pb)
{
    int64_t a = *(const int64_t *)pa, b = *(const int64_t *)pb;
    return a < b ? -1 : (a > b ? 1 : 0);
}

/* the days that have events, newest first: suggestions for a typed date */
static int collect_days(const EeUiAudit *a, char ***vals, uint32_t *n, uint32_t *cap)
{
    int64_t *days;
    uint32_t nd = 0, total = 0, i, k;
    int li, ok = 1;
    for (li = 0; li < EE_AUDIT_NLOGS; li++)
    {
        total += log_of(a, li)->nevents;
    }
    if (total == 0)
    {
        return 1;
    }
    if ((days = (int64_t *)malloc((size_t)total * sizeof(int64_t))) == NULL)
    {
        return 0;
    }
    for (li = 0; li < EE_AUDIT_NLOGS; li++)
    {
        const EeAuditLog *log = log_of(a, li);
        for (i = 0; i < log->nevents; i++)
        {
            const EeAuditCopy *c = NULL;
            int64_t ts = EeAudit_MergedEvent(log, i, &c)->ts;
            days[nd++] = ts >= 0 ? ts / 86400 : (ts - 86399) / 86400;
        }
    }
    qsort(days, nd, sizeof(int64_t), i64_cmp);
    for (k = nd; k-- > 0 && ok;)
    {
        if (k + 1 == nd || days[k] != days[k + 1])
        {
            char t[48];
            time_text(days[k] * 86400, t, sizeof(t));
            t[10] = '\0'; /* (the date of "MM/DD/YYYY hh:mm:ssAM") */
            ok = add_value(vals, n, cap, t);
        }
    }
    free(days);
    return ok;
}

/* Event, Module, User Id: the distinct strings of the logs' merged events, sorted */
static int collect_strings(const EeUiAudit *a,
                           uint32_t col,
                           char ***vals,
                           uint32_t *n,
                           uint32_t *cap)
{
    const char **uniq = NULL;
    uint32_t nu = 0, capu = 0, i, k;
    const char *last = NULL;
    int li, ok = 1;
    for (li = 0; li < EE_AUDIT_NLOGS && ok; li++)
    {
        const EeAuditLog *log = log_of(a, li);
        for (i = 0; i < log->nevents && ok; i++)
        {
            const EeAuditCopy *c = NULL;
            const EeAuditEvent *ev = EeAudit_MergedEvent(log, i, &c);
            const char *s = EeAudit_Str(c,
                                        col == EE_UI_AUDF_EVENT    ? ev->level
                                        : col == EE_UI_AUDF_MODULE ? ev->module
                                                                   : ev->user);
            if (s == last || s[0] == '\0')
            {
                continue;
            }
            last = s;
            for (k = 0; k < nu && strcmp(uniq[k], s) != 0; k++)
            {
            }
            if (k < nu)
            {
                continue;
            }
            if (nu == capu)
            {
                uint32_t nc = capu ? capu * 2 : 64;
                const char **p = (const char **)realloc((void *)uniq, nc * sizeof(char *));
                if (p == NULL)
                {
                    ok = 0;
                    break;
                }
                uniq = p;
                capu = nc;
            }
            uniq[nu++] = s;
        }
    }
    for (k = 0; k < nu && ok; k++)
    {
        ok = add_value(vals, n, cap, uniq[k]);
    }
    free((void *)uniq);
    if (ok && *n > 1)
    {
        qsort(*vals, *n, sizeof(char *), value_cmp);
    }
    return ok;
}

char **EeUiAudit_FilterValues(const EeUiAudit *a, uint32_t col, uint32_t *n)
{
    static const char *const k_vt[] = {"Early voting",
                                       "Election Day",
                                       "Mail",
                                       "Provisional",
                                       "Other"};
    char **vals = NULL;
    uint32_t nv = 0, cap = 0, i;
    int ok = 1, li;
    if (n != NULL)
    {
        *n = 0;
    }
    if (a == NULL || n == NULL)
    {
        return NULL;
    }
    switch (col)
    {
        case EE_UI_AUDF_LOG:
            for (li = 0; li < EE_AUDIT_NLOGS && ok; li++)
            {
                if (log_of(a, li)->ncopies > 0)
                {
                    ok = add_value(&vals, &nv, &cap, log_name(log_of(a, li)->kind));
                }
            }
            break;
        case EE_UI_AUDF_VOTETYPE:
            for (i = 0; i < sizeof(k_vt) / sizeof(k_vt[0]) && ok; i++)
            {
                ok = add_value(&vals, &nv, &cap, k_vt[i]);
            }
            break;
        case EE_UI_AUDF_DESC:
            return NULL; /* (typed: "contains") */
        case EE_UI_AUDF_TIMESTAMP:
            ok = collect_days(a, &vals, &nv, &cap);
            break;
        case EE_UI_AUDF_EVENT:
        case EE_UI_AUDF_MODULE:
        case EE_UI_AUDF_USER:
            ok = collect_strings(a, col, &vals, &nv, &cap);
            break;
        default:
            return NULL;
    }
    if (!ok || nv == 0)
    {
        EeUiAudit_FreeValues(vals, nv);
        return NULL;
    }
    *n = nv;
    return vals;
}

void EeUiAudit_FreeValues(char **values, uint32_t n)
{
    uint32_t i;
    for (i = 0; values != NULL && i < n; i++)
    {
        free(values[i]);
    }
    free(values);
}

int EeUiAudit_RuleIsValid(const EeUiRule *rule, char *why, size_t whycap)
{
    int64_t ts;
    if (why != NULL && whycap > 0)
    {
        why[0] = '\0';
    }
    if (rule == NULL || rule->value[0] == '\0')
    {
        StringCchCopyA(why, whycap, "Choose a value to filter on."); /* (Windows' words) */
        return 0;
    }
    if (rule->column == EE_UI_AUDF_TIMESTAMP && !parse_time(rule->value, &ts))
    {
        StringCchCopyA(why,
                       whycap,
                       "Enter a date as MM/DD/YYYY, or a date and time such as 11/05/2024 7:00 PM "
                       "(or 19:00).");
        return 0;
    }
    return 1;
}

int EeUiAudit_SetRules(EeUiAudit *a, const EeUiRule *rules, uint32_t n)
{
    EeUiRule *copy = NULL;
    int ok = 1;
    if (a == NULL)
    {
        return 0;
    }
    if (n > 0 && rules != NULL)
    {
        copy = (EeUiRule *)malloc((size_t)n * sizeof(EeUiRule));
        if (copy == NULL)
        {
            ok = 0;
            n = 0;
        }
        else
        {
            memcpy(copy, rules, (size_t)n * sizeof(EeUiRule));
        }
    }
    else
    {
        n = 0;
    }
    free(a->rules);
    a->rules = copy;
    a->nrules = n;
    if (!compile_filter(a))
    {
        ok = 0;
    }
    rebuild(a);
    return ok;
}

uint32_t EeUiAudit_RuleCount(const EeUiAudit *a)
{
    return a != NULL ? a->nrules : 0;
}

int EeUiAudit_GetRule(const EeUiAudit *a, uint32_t i, EeUiRule *out)
{
    if (a == NULL || out == NULL || i >= a->nrules)
    {
        return 0;
    }
    *out = a->rules[i];
    return 1;
}

int EeUiAudit_IsFiltered(const EeUiAudit *a)
{
    return a != NULL && a->filt_active;
}

/* (Windows' FilterFile_Export: "<base name> Filter.filter.csv", the first copy's file name
 * without its extension, App_BaseNameNoExt, or "Audit Log") */
void EeUiAudit_FilterFileName(const EeUiAudit *a, char *out, size_t cap)
{
    char base[256] = "";
    const char *name = a != NULL && a->path != NULL ? a->path : "", *p;
    char *dot;
    if (out == NULL || cap == 0)
    {
        return;
    }
    for (p = name; *p != '\0'; p++)
    {
        if (*p == '/' || *p == '\\')
        {
            name = p + 1;
        }
    }
    snprintf(base, sizeof(base), "%s", name);
    if ((dot = strrchr(base, '.')) != NULL)
    {
        *dot = '\0';
    }
    snprintf(out, cap, "%s Filter.filter.csv", base[0] != '\0' ? base : "Audit Log");
}

static void to_engine_rule(const EeUiRule *r, EeFilterRule *out)
{
    memset(out, 0, sizeof(*out));
    out->column = r->column;
    out->relation = (EeFilterRelation)(r->relation >= 0 && r->relation < EE_UI_REL_COUNT
                                           ? r->relation
                                           : EE_UI_REL_IS); /* (the same order) */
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
    out->relation = (int)r->relation;
    out->exclude = r->action == EeFilt_Exclude;
    out->enabled = r->enabled != FALSE;
    utf8_into(r->value, out->value, sizeof(out->value));
}

static void filter_columns(EeFilterColumnRef *cols)
{
    uint32_t i;
    for (i = 0; i < EE_UI_AUDF_COUNT; i++)
    {
        cols[i].column = i;
        cols[i].title = k_filter_wtitles[i];
    }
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

int EeUiAudit_SaveFilter(const char *path_utf8,
                         const EeUiRule *rules,
                         uint32_t n,
                         char delim,
                         char *err,
                         size_t errcap)
{
    EeFilterColumnRef cols[EE_UI_AUDF_COUNT];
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
    if (path_utf8 == NULL || (path = wide_of(path_utf8)) == NULL)
    {
        StringCchCopyA(err, errcap, "Could not create the filter file.");
        return 0;
    }
    filter_columns(cols);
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
                                EE_UI_AUDF_COUNT,
                                delim == '\t' ? L'\t' : L',',
                                werr,
                                256))
    {
        message_utf8(werr[0] ? werr : L"Could not write the filter file.", err, errcap);
        ok = 0;
    }
    EeFilter_Clear(&set);
    free(path);
    return ok;
}

int EeUiAudit_LoadFilter(const char *path_utf8,
                         EeUiRule **rules,
                         uint32_t *n,
                         char *msg,
                         size_t msgcap,
                         char *detail,
                         size_t detailcap)
{
    EeFilterColumnRef cols[EE_UI_AUDF_COUNT];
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
    if (path_utf8 == NULL || rules == NULL || n == NULL || (path = wide_of(path_utf8)) == NULL)
    {
        StringCchCopyA(msg, msgcap, "Could not open the filter file.");
        return -1;
    }
    filter_columns(cols);
    EeFilter_Init(&loaded);
    read_ok =
        EeFilter_LoadFile(path,
                          cols,
                          EE_UI_AUDF_COUNT,
                          /* (Windows' audit filter's relations) */
                          EE_FILTER_REL_EQUALITY | (1u << EeRel_Contains) | (1u << EeRel_Excludes) |
                              (1u << EeRel_MoreThan) | (1u << EeRel_LessThan),
                          &loaded,
                          &nskip,
                          skipped,
                          2048,
                          werr,
                          256);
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

int EeUiAudit_ParseRule(const char *text, EeUiRule *out)
{
    static const struct
    {
        const char *op;
        int relation;
    } k_ops[] = {{"!=", EE_UI_REL_IS_NOT},
                 {"!~", EE_UI_REL_EXCLUDES},
                 {">=", EE_UI_REL_MORE_THAN},
                 {"=", EE_UI_REL_IS},
                 {"~", EE_UI_REL_CONTAINS},
                 {"<", EE_UI_REL_LESS_THAN}};
    const char *p;
    size_t k;
    uint32_t c;
    if (text == NULL || out == NULL)
    {
        return 0;
    }
    for (p = text; *p != '\0'; p++)
    {
        for (k = 0; k < sizeof(k_ops) / sizeof(k_ops[0]); k++)
        {
            size_t len = strlen(k_ops[k].op);
            if (strncmp(p, k_ops[k].op, len) != 0)
            {
                continue;
            }
            for (c = 0; c < EE_UI_AUDF_COUNT; c++)
            {
                if (strlen(k_filter_titles[c]) == (size_t)(p - text) &&
                    _strnicmp(text, k_filter_titles[c], (size_t)(p - text)) == 0)
                {
                    memset(out, 0, sizeof(*out));
                    out->column = c;
                    out->relation = k_ops[k].relation;
                    out->enabled = 1;
                    snprintf(out->value, sizeof(out->value), "%s", p + len);
                    return 1;
                }
            }
            return 0;
        }
    }
    return 0;
}

/* -------------------------------------------------------------------------- */
/* Checking (--selftest-audit)                                                */
/* -------------------------------------------------------------------------- */

static double st_now(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + ts.tv_nsec / 1e9;
}

static void st_columns(const EeUiAudit *a)
{
    uint32_t c;
    printf("columns:");
    for (c = 0; c < EeUiAudit_Columns(a); c++)
    {
        const char *fit = EeUiAudit_ColumnFit(a, c);
        printf(" %s (%d%s%s%s)",
               EeUiAudit_ColumnTitle(a, c),
               EeUiAudit_ColumnWidth(a, c),
               EeUiAudit_ColumnRight(a, c) ? ", right" : "",
               fit != NULL ? ", fit " : "",
               fit != NULL ? fit : "");
    }
    printf("\n");
}

static void st_rows(const EeUiAudit *a, uint32_t max)
{
    static const char *const k_style[] = {"", " [bold red]", " [grey]"};
    uint32_t r, c;
    char cell[600];
    for (r = 0; r < EeUiAudit_Rows(a) && r < max; r++)
    {
        printf("  [%u]", r);
        for (c = 0; c < EeUiAudit_Columns(a); c++)
        {
            printf(" %s |", EeUiAudit_Cell(a, r, c, cell, sizeof(cell)));
        }
        printf("%s\n", k_style[EeUiAudit_RowStyle(a, r)]);
    }
}

static void st_menus(const EeUiAudit *a)
{
    int kinds[8];
    uint32_t n = EeUiAudit_LogItems(a, kinds, 8), i;
    char label[800];
    printf("view: Events%s | %s%s%s\n",
           EeUiAudit_View(a) == EE_UI_AUDIT_EVENTS ? " (checked)" : "",
           EeUiAudit_BatchesMenuText(a),
           EeUiAudit_View(a) == EE_UI_AUDIT_BATCHES ? " (checked)" : "",
           EeUiAudit_HasBatches(a) ? "" : " (grayed)");
    printf("log menu:");
    for (i = 0; i < n; i++)
    {
        printf(" %s%s%s",
               EeUiAudit_LogItemText(kinds[i]),
               EeUiAudit_LogItemEnabled(a, kinds[i]) ? "" : " (grayed)",
               EeUiAudit_LogItemChecked(a, kinds[i]) ? " (checked)" : "");
        printf(i + 1 < n ? " |" : "\n");
    }
    printf("copy menu: All Copies Merged%s\n",
           EeUiAudit_CopyItemChecked(a, -1) ? " (checked)" : "");
    for (i = 0; i < EeUiAudit_CopyItems(a); i++)
    {
        EeUiAudit_CopyItemText(a, i, label, sizeof(label));
        printf("  %s%s%s\n",
               EeUiAudit_CopyItemNewLog(a, i) ? "-- " : "   ",
               label,
               EeUiAudit_CopyItemChecked(a, (int)i) ? " (checked)" : "");
    }
    printf("reset view: %s\n", EeUiAudit_IsSorted(a) ? "offered" : "grayed");
}

static void st_sort(EeUiAudit *a, const char *title)
{
    uint32_t c;
    int asc = 1;
    for (c = 0; c < EeUiAudit_Columns(a); c++)
    {
        if (strcmp(EeUiAudit_ColumnTitle(a, c), title) == 0)
        {
            double t0 = st_now();
            EeUiAudit_ClickHeading(a, c);
            fprintf(stderr, "sort by %s: %.3f s\n", title, st_now() - t0);
            EeUiAudit_SortColumn(a, &asc);
            printf("sort by %s (%s):\n", title, asc ? "ascending" : "descending");
            st_rows(a, 4);
            return;
        }
    }
    printf("sort by %s: no such column\n", title);
}

/* rules from --include-style texts ("+" Include, "-" Exclude, "0" off), applied */
static void st_apply(EeUiAudit *a, const char *what, const char *const *texts, uint32_t n)
{
    EeUiRule rules[8];
    uint32_t i, k = 0;
    double t0;
    for (i = 0; i < n && k < 8; i++)
    {
        if (EeUiAudit_ParseRule(texts[i] + 1, &rules[k]))
        {
            rules[k].exclude = texts[i][0] == '-';
            rules[k].enabled = texts[i][0] != '0';
            k++;
        }
        else
        {
            printf("rule not read: %s\n", texts[i]);
        }
    }
    t0 = st_now();
    EeUiAudit_SetRules(a, rules, k);
    fprintf(stderr, "filter %s: %.3f s\n", what, st_now() - t0);
    printf("filter %s: %s\n", what, EeUiAudit_StatusText(a));
}

static void st_rule_text(const EeUiRule *r)
{
    printf("%s %s \"%s\" then %s%s\n",
           EeUiAudit_FilterColumnTitle(r->column),
           EeUiAudit_RelationText(r->relation),
           r->value,
           r->exclude ? "Exclude" : "Include",
           r->enabled ? "" : " (off)");
}

/* Filter...: the Filter window's columns, relations and values, its checks, rules applied in
 * both views, Export Filter... and Load Filter..., Reset Filter */
static void st_filter(EeUiAudit *a)
{
    static const char *const k_day[] = {"+Timestamp>=11/03/2026", "+Timestamp<11/04/2026"};
    static const char *const k_warn[] = {"+Event=Warning", "+Event=error", "-Description~cleared"};
    static const char *const k_user[] = {"+User Id=jsmith", "-Description!~batch", "-Log=Admin"};
    static const char *const k_mail[] = {"+Vote Type=Mail", "+Timestamp>=10/31/2026 9:05 AM"};
    static const char *const k_off[] = {"0Event=Warning"};
    static const char *const k_export[] = {"+User Id=jsmith",
                                           "-Description!~batch",
                                           "-Log=Admin",
                                           "+Timestamp<11/03/2026 7:00 PM",
                                           "0Event=Warning"};
    static const char *const k_bad[] = {"+Event", "+Copies=2 of 3", "+Description=x"};
    const char *checks[] = {"",
                            "13/40/2026",
                            "11/03/2026 25:00",
                            "11/03/2026 7:00 PM",
                            "2026-11-03 19:00:05",
                            "11/3/2026 7:00pm"};
    char why[256], name[300], path[160], err[300], msg[300], detail[2048], line[400];
    EeUiRule r, *loaded = NULL;
    uint32_t c, i, n, nl = 0;
    FILE *f;
    int asc = 0;
    printf("-- filter --\n");
    for (c = 0; c < EE_UI_AUDF_COUNT; c++)
    {
        char **vals = EeUiAudit_FilterValues(a, c, &n);
        int rel;
        printf("filter column %s:", EeUiAudit_FilterColumnTitle(c));
        for (rel = 0; rel < EE_UI_REL_COUNT; rel++)
        {
            if (EeUiAudit_FilterRelations(c) & (1u << rel))
            {
                printf(" [%s]", EeUiAudit_RelationText(rel));
            }
        }
        printf("%s, %u value%s", EeUiAudit_FilterTyped(c) ? " typed" : "", n, n == 1 ? "" : "s");
        for (i = 0; i < n && i < 8; i++)
        {
            printf("%s%s", i == 0 ? ": " : " | ", vals[i]);
        }
        printf("%s\n", n > 8 ? " | ..." : "");
        EeUiAudit_FreeValues(vals, n);
    }
    memset(&r, 0, sizeof(r));
    r.column = EE_UI_AUDF_TIMESTAMP;
    r.relation = EE_UI_REL_MORE_THAN;
    for (i = 0; i < sizeof(checks) / sizeof(checks[0]); i++)
    {
        snprintf(r.value, sizeof(r.value), "%s", checks[i]);
        printf("timestamp \"%s\": %d %s\n",
               checks[i],
               EeUiAudit_RuleIsValid(&r, why, sizeof(why)),
               why);
    }
    for (i = 0; i < sizeof(k_bad) / sizeof(k_bad[0]); i++)
    {
        int ok = EeUiAudit_ParseRule(k_bad[i] + 1, &r);
        printf("parse \"%s\": %d", k_bad[i] + 1, ok);
        if (ok)
        {
            printf(" -> ");
            st_rule_text(&r);
        }
        else
        {
            printf("\n");
        }
    }
    printf("filtered before: %d, rules %u\n", EeUiAudit_IsFiltered(a), EeUiAudit_RuleCount(a));
    st_apply(a, "11/03/2026", k_day, 2);
    st_rows(a, 3);
    st_sort(a, "Event");
    st_apply(a, "Warning or Error, not cleared", k_warn, 3);
    c = (uint32_t)EeUiAudit_SortColumn(a, &asc);
    printf("sorted by %d (ascending %d)\n", (int)c, asc);
    st_rows(a, 4);
    EeUiAudit_ResetView(a);
    st_apply(a, "jsmith's batches, not Admin", k_user, 3);
    st_rows(a, 3);
    for (i = 0; i < EeUiAudit_RuleCount(a); i++)
    {
        EeUiRule g;
        EeUiAudit_GetRule(a, i, &g);
        printf("rule %u: ", i);
        st_rule_text(&g);
    }
    st_apply(a, "rule off", k_off, 1);
    printf("filtered: %d, rules %u\n", EeUiAudit_IsFiltered(a), EeUiAudit_RuleCount(a));
    st_apply(a, "Mail since 10/31/2026 9:05 AM (events)", k_mail, 2);
    if (EeUiAudit_SetView(a, EE_UI_AUDIT_BATCHES))
    {
        printf("%s: %s\n", EeUiAudit_BatchesMenuText(a), EeUiAudit_StatusText(a));
        st_rows(a, 4);
        if (EeUiAudit_Rows(a) > 0)
        {
            int hidden = 0;
            long at = EeUiAudit_GotoEvent(a, 0, &hidden);
            printf("go to event: row %ld%s\n", at, hidden ? " (hidden by the filter)" : "");
        }
        EeUiAudit_SetView(a, EE_UI_AUDIT_EVENTS);
    }
    /* Export Filter... and Load Filter... */
    st_apply(a, "to export", k_export, 5);
    EeUiAudit_FilterFileName(a, name, sizeof(name));
    printf("filter file name: %s\n", name);
    {
        EeUiRule rules[8];
        n = EeUiAudit_RuleCount(a);
        for (i = 0; i < n && i < 8; i++)
        {
            EeUiAudit_GetRule(a, i, &rules[i]);
        }
        StringCchPrintfA(path, sizeof(path), "/tmp/ee_aud_selftest_%ld.filter.csv", (long)getpid());
        printf("save filter: %d %s\n",
               EeUiAudit_SaveFilter(path, rules, n, ',', err, sizeof(err)),
               err);
    }
    if ((f = fopen(path, "rb")) != NULL)
    {
        while (fgets(line, sizeof(line), f) != NULL)
        {
            line[strcspn(line, "\r\n")] = '\0';
            printf("  file: %s\n", line);
        }
        fclose(f);
    }
    printf("load filter: %d %s",
           EeUiAudit_LoadFilter(path, &loaded, &nl, msg, sizeof(msg), detail, sizeof(detail)),
           msg);
    printf(", %u rules\n", nl);
    for (i = 0; i < nl; i++)
    {
        printf("loaded rule %u: ", i);
        st_rule_text(&loaded[i]);
    }
    EeUiAudit_SetRules(a, loaded, nl);
    printf("filter loaded: %s\n", EeUiAudit_StatusText(a));
    free(loaded);
    loaded = NULL;
    /* a saved filter with rules the audit window cannot use: a CVR column, "begins with" */
    if ((f = fopen(path, "wb")) != NULL)
    {
        fputs("Column,Relation,Value,Action,Enabled\r\nPrecinct,is,101,Include,Yes\r\n"
              "User Id,begins with,j,Include,Yes\r\nEvent,is not,Info,Include,No\r\n",
              f);
        fclose(f);
    }
    printf("load other filter: %d %s",
           EeUiAudit_LoadFilter(path, &loaded, &nl, msg, sizeof(msg), detail, sizeof(detail)),
           msg);
    printf(", %u rules\n%s\n", nl, detail);
    for (i = 0; i < nl; i++)
    {
        printf("loaded rule %u: ", i);
        st_rule_text(&loaded[i]);
    }
    free(loaded);
    remove(path);
    printf("save no rules: %d %s\n",
           EeUiAudit_SaveFilter(path, NULL, 0, ',', err, sizeof(err)),
           err);
    EeUiAudit_SetRules(a, NULL, 0);
    printf("reset filter: %s (filtered %d, rules %u)\n",
           EeUiAudit_StatusText(a),
           EeUiAudit_IsFiltered(a),
           EeUiAudit_RuleCount(a));
}

static void st_election(EeUiAudit *a, uint32_t rows)
{
    uint32_t sel[2] = {0, 1};
    char *copy;
    int hidden = 0;
    long at;
    printf("window: \"%s\"\n", EeUiAudit_WindowTitle(a));
    printf("file: %s\n", EeUiAudit_Path(a));
    printf("hart: %s\n", EeUiAudit_IsHart(a) ? "yes" : "no");
    printf("status: %s\n", EeUiAudit_StatusText(a));
    printf("selection (row 0): %s\n", EeUiAudit_SelectionText(a, 0));
    printf("selection (none): \"%s\"\n", EeUiAudit_SelectionText(a, -1));
    st_menus(a);
    st_columns(a);
    printf("rows: %u\n", EeUiAudit_Rows(a));
    st_rows(a, rows);
    {
        /* (the rows drawn bold red: the events the final copies lack) */
        uint32_t r, k = 0;
        char t[48];
        printf("bold red rows:");
        for (r = 0; r < EeUiAudit_Rows(a); r++)
        {
            if (EeUiAudit_RowStyle(a, r) == EE_UI_AUDIT_ROW_LACKING && k++ < 10)
            {
                printf(" %u (%s)", r, EeUiAudit_Cell(a, r, 0, t, sizeof(t)));
            }
        }
        printf(k > 10 ? " ... %u in all\n" : " (%u)\n", k);
    }
    st_sort(a, EeUiAudit_IsHart(a) ? "Log Date & Time" : "Timestamp");
    st_sort(a, EeUiAudit_IsHart(a) ? "Log Date & Time" : "Timestamp");
    st_sort(a, "Copies");
    st_sort(a, "Event");
    printf("reset view: %s\n", EeUiAudit_IsSorted(a) ? "offered" : "grayed");
    EeUiAudit_ResetView(a);
    printf("after reset view: %s\n", EeUiAudit_IsSorted(a) ? "sorted" : "printed order");
    st_rows(a, 2);
    copy = EeUiAudit_CopyText(a, sel, EeUiAudit_Rows(a) > 1 ? 2 : EeUiAudit_Rows(a));
    printf("copy: %s", copy != NULL ? copy : "(nothing)\n");
    free(copy);
    {
        int kinds[8];
        uint32_t n = EeUiAudit_LogItems(a, kinds, 8), i;
        for (i = 1; i < n; i++)
        {
            if (EeUiAudit_LogItemEnabled(a, kinds[i]))
            {
                EeUiAudit_ShowLog(a, kinds[i]);
                printf("log %s: %s\n", EeUiAudit_LogItemText(kinds[i]), EeUiAudit_StatusText(a));
                st_columns(a);
                st_rows(a, 2);
            }
        }
        EeUiAudit_ShowLog(a, 0);
    }
    if (EeUiAudit_CopyItems(a) > 0)
    {
        char label[800];
        EeUiAudit_ShowCopy(a, 0);
        EeUiAudit_CopyItemText(a, 0, label, sizeof(label));
        printf("copy %s: %s\n", label, EeUiAudit_StatusText(a));
        st_columns(a);
        st_rows(a, 2);
        printf("selection (row 0): %s\n", EeUiAudit_SelectionText(a, 0));
        st_menus(a);
        EeUiAudit_ShowCopy(a, -1);
        printf("merged again: %s\n", EeUiAudit_StatusText(a));
    }
    st_sort(a, "Description");
    if (EeUiAudit_SetView(a, EE_UI_AUDIT_BATCHES))
    {
        printf("%s: %s\n", EeUiAudit_BatchesMenuText(a), EeUiAudit_StatusText(a));
        printf("sorted after the view change: %s\n", EeUiAudit_IsSorted(a) ? "yes" : "no");
        st_columns(a);
        printf("rows: %u\n", EeUiAudit_Rows(a));
        st_rows(a, rows);
        printf("selection (row 0): %s\n", EeUiAudit_SelectionText(a, 0));
        st_sort(a, "Ballots");
        st_sort(a, "Status");
        EeUiAudit_ResetView(a);
        at = EeUiAudit_GotoEvent(a, 0, &hidden);
        printf("go to event: row %ld%s, view %s\n",
               at,
               hidden ? " (hidden by the filter)" : "",
               EeUiAudit_View(a) == EE_UI_AUDIT_EVENTS ? "Events" : "batches");
        if (at >= 0)
        {
            st_rows(a, 0);
            printf("  ->");
            {
                char cell[600];
                uint32_t c;
                for (c = 0; c < EeUiAudit_Columns(a); c++)
                {
                    printf(" %s |", EeUiAudit_Cell(a, (uint32_t)at, c, cell, sizeof(cell)));
                }
            }
            printf("\n");
            printf("selection (row %ld): %s\n", at, EeUiAudit_SelectionText(a, at));
        }
    }
    else
    {
        printf("%s: not offered\n", EeUiAudit_BatchesMenuText(a));
    }
    st_filter(a);
}

static int st_progress(void *user, unsigned pct)
{
    (void)user;
    (void)pct;
    return 1;
}

int EeUiAudit_SelfTest(const char *const *paths_utf8, uint32_t n)
{
    EeUiAudit **els = NULL;
    uint32_t nels = 0, i;
    char err[600];
    double t0 = st_now();
    int st = EeUiAudit_Load(paths_utf8, n, st_progress, NULL, NULL, &els, &nels, err, sizeof(err));
    if (st != EE_UI_AUDIT_OK)
    {
        printf("load: %s\n", st == EE_UI_AUDIT_CANCELLED ? "cancelled" : err);
        return 1;
    }
    fprintf(stderr, "load: %.3f s\n", st_now() - t0);
    printf("elections: %u\n", nels);
    for (i = 0; i < nels; i++)
    {
        printf("== election %u ==\n", i + 1);
        st_election(els[i], 12);
        EeUiAudit_Free(els[i]);
    }
    free(els);
    return 0;
}
