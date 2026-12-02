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
#include "ee_ui_bridge.h" /* (Check Ballot Counts: a CVR's or results' figures) */
#include "filter.h"
#include "settings.h"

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
    EeAuditTimeline tl;     /* the L&A testing timeline (from the accounting) */
    int have_tl;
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
    EeAudit_FreeTimeline(&a->tl); /* (whatever a failed build left) */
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
    a->have_tl = a->have_acct && EeAudit_Timeline(mine, &a->acct, &a->tl) ? 1 : 0;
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

static void apply_words(const char *words);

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
    {
        /* the saved Hart test words (Windows sets them at start and on Options' OK) */
        EeUiAuditOptions o;
        EeUiAuditOptions_Load(&o);
        apply_words(o.test_words);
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

/* merged event @p ev of log @p li in the merged Events view (Windows' Aud_GotoEvent): its row, or
 * -1 (*@p hidden 1 when the filter hides it) */
static long goto_log_event(EeUiAudit *a, int li, uint32_t ev, int *hidden)
{
    uint32_t i;
    if (hidden != NULL)
    {
        *hidden = 0;
    }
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

/* (Windows' Aud_GotoBatchEvent) */
long EeUiAudit_GotoEvent(EeUiAudit *a, uint32_t row, int *hidden)
{
    if (hidden != NULL)
    {
        *hidden = 0;
    }
    if (!EeUiAudit_RowIsBatch(a, row))
    {
        return -1;
    }
    return goto_log_event(a, a->acct.log, a->acct.batches[a->rows[row].idx].event, hidden);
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
/* Reports: Copies Check, Ballot Accounting, L&A Testing Timeline, Notable    */
/* Events, Users and Workstations (Windows' AudReportWindow: AudRep_Build*,   */
/* AudRep_Sort, AudRep_CopySelected, AudRep_Activate)                         */
/* -------------------------------------------------------------------------- */

#define REP_MAX_COLS 12
#define REP_CELL     768 /* bytes of a report cell, built (Windows: 256 characters) */

static const char *const k_rep_titles[EE_UI_AUDREP_COUNT] = {"Copies Check",
                                                             "Ballot Accounting",
                                                             "L&A Testing Timeline",
                                                             "Notable Events",
                                                             "Users and Workstations",
                                                             "Ballot Reconciliation"};

struct EeUiAuditReport
{
    EeUiAudit *a;
    int kind; /* EE_UI_AUDREP_* */
    int tab;  /* Ballot Accounting's, Notable Events': EE_UI_AUDTAB_* */
    /* Notable Events' Events tab: one category (EE_AUDIT_N_*), or -1 for all */
    int cat_filter;
    int ncols;
    const char *col_title[REP_MAX_COLS];
    int col_width[REP_MAX_COLS];
    int col_right[REP_MAX_COLS];
    char **cells;    /* nrows * REP_MAX_COLS, each malloc'd (NULL = "") */
    uint8_t *flags;  /* EE_UI_AUDREP_BOLD ... per row */
    int *keys;       /* per row: its session (Sessions tab), its category (Notable Events'
                      * Categories), its event (log + NLOGS * merged event: the Timeline, Notable
                      * Events' Events, Users, Deleted Batches), else -1 */
    uint32_t *order; /* display order: row indexes */
    uint32_t nrows, cap;
    int sort_col;    /* -1: built order */
    int sort_asc;
    CBuf summary;    /* lines, "\n" between */
    char title[1500];
    /* Ballot Reconciliation: the figures of its check (Windows' AudReconRow snapshot) */
    struct ReconRow *recon;
    uint32_t nrecon;
    char *recon_summary;  /* its lines, "\n" between */
    char other_title[16]; /* the other side's column: "CVR" or "Results" */
};

/* a reconciliation row's status (Windows' AUD_RS_*) */
#define RS_MATCH         0
#define RS_DIFFERS       1
#define RS_BOUND_MET     2
#define RS_BOUND_NOT_MET 3
#define RS_NOT_REPORTED  4
#define RS_INFO          5 /* shown, not compared */

static int rep_build_recon(EeUiAuditReport *r);
static const char *recon_status_text(int st);

#define REP_KEY(log, ev) ((int)(log) + EE_AUDIT_NLOGS * (int)(ev))

static void rep_free_rows(EeUiAuditReport *r)
{
    uint32_t i;
    int c;
    for (i = 0; i < r->nrows; i++)
    {
        for (c = 0; c < REP_MAX_COLS; c++)
        {
            free(r->cells[(size_t)i * REP_MAX_COLS + c]);
        }
    }
    free(r->cells);
    free(r->flags);
    free(r->keys);
    free(r->order);
    r->cells = NULL;
    r->flags = NULL;
    r->keys = NULL;
    r->order = NULL;
    r->nrows = r->cap = 0;
}

static void rep_columns(EeUiAuditReport *r,
                        int n,
                        const char *const *titles,
                        const int *widths,
                        const int *right)
{
    int c;
    r->ncols = n < REP_MAX_COLS ? n : REP_MAX_COLS;
    for (c = 0; c < r->ncols; c++)
    {
        r->col_title[c] = titles[c];
        r->col_width[c] = widths[c];
        r->col_right[c] = right[c];
    }
}

/* a row of r->ncols cells (copied); 0 when out of memory */
static int rep_add_row(EeUiAuditReport *r, uint8_t flags, int key, char cells[][REP_CELL])
{
    int c;
    if (r->nrows == r->cap)
    {
        uint32_t nc = r->cap ? r->cap * 2 : 64;
        char **pc = (char **)realloc(r->cells, (size_t)nc * REP_MAX_COLS * sizeof(char *));
        uint8_t *pf;
        int *pk;
        if (pc == NULL)
        {
            return 0;
        }
        r->cells = pc;
        if ((pf = (uint8_t *)realloc(r->flags, nc)) == NULL)
        {
            return 0;
        }
        r->flags = pf;
        if ((pk = (int *)realloc(r->keys, (size_t)nc * sizeof(int))) == NULL)
        {
            return 0;
        }
        r->keys = pk;
        r->cap = nc;
    }
    for (c = 0; c < REP_MAX_COLS; c++)
    {
        r->cells[(size_t)r->nrows * REP_MAX_COLS + c] =
            (c < r->ncols && cells[c][0] != '\0') ? dup_utf8(cells[c]) : NULL;
    }
    r->flags[r->nrows] = flags;
    r->keys[r->nrows] = key;
    r->nrows++;
    return 1;
}

/* built row @p row's cell */
static const char *rep_cell(const EeUiAuditReport *r, uint32_t row, int col)
{
    const char *s = r->cells[(size_t)row * REP_MAX_COLS + col];
    return s != NULL ? s : "";
}

static void rep_line(EeUiAuditReport *r, const char *line)
{
    if (r->summary.len > 0)
    {
        cb_cat(&r->summary, "\n", 1);
    }
    cb_cat(&r->summary, line, strlen(line));
}

/* Windows' Aud_SessionLabel: "Session 14 of 16 (Election session), <start> to <end>"; Hart:
 * "Task 1 of 4, <name> (Election task), <start> to <end>" */
static void session_label(const EeUiAudit *a, uint32_t si, char *out, size_t cap)
{
    const EeAuditSession *s = &a->acct.sessions[si];
    char t0[48], t1[48];
    time_text(s->start, t0, sizeof(t0));
    time_text(s->end, t1, sizeof(t1));
    if (a->acct.hart)
    {
        snprintf(out,
                 cap,
                 "Task %u of %u, %s (%s), %s to %s",
                 si + 1,
                 a->acct.nsessions,
                 s->name != NULL ? s->name : "",
                 session_kind(a, si),
                 t0,
                 t1);
        return;
    }
    snprintf(out,
             cap,
             "Session %u of %u (%s), %s to %s",
             si + 1,
             a->acct.nsessions,
             session_kind(a, si),
             t0,
             t1);
}

/* ---- Copies Check ---- */

static int rep_build_copies(EeUiAuditReport *r)
{
    static const char *const k_titles[12] = {"Log",
                                             "Copy",
                                             "File",
                                             "Printed",
                                             "Election",
                                             "First Event",
                                             "Last Event",
                                             "Events",
                                             "New Events",
                                             "Lacks: Outside Span",
                                             "Lacks: Missing",
                                             "Printed Incomplete"};
    static const int k_widths[12] = {64, 56, 220, 150, 170, 150, 150, 70, 80, 124, 100, 120};
    static const int k_right[12] = {0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 1};
    const EeUiAudit *a = r->a;
    int li;
    rep_columns(r, 12, k_titles, k_widths, k_right);
    for (li = 0; li < EE_AUDIT_NLOGS; li++)
    {
        const EeAuditLog *log = log_of(a, li);
        const char *name = log_name(log->kind);
        uint32_t ci;
        char line[1400], n1[32], n2[32], n3[32], leaf[400];
        if (log->ncopies == 0)
        {
            continue;
        }
        for (ci = 0; ci < log->ncopies; ci++)
        {
            const EeAuditCopy *c = &log->copies[ci];
            const EeAuditCopyCheck *k = &log->checks[ci];
            char cells[REP_MAX_COLS][REP_CELL];
            uint8_t fl = 0;
            memset(cells, 0, sizeof(cells));
            snprintf(cells[0], REP_CELL, "%s", name);
            snprintf(cells[1], REP_CELL, "%u of %u", ci + 1, log->ncopies);
            leaf_utf8(c->path, cells[2], REP_CELL);
            if (c->missing_rows > 0)
            {
                fl |= EE_UI_AUDREP_RED;
            }
            if (c->printed != 0)
            {
                time_text(c->printed, cells[3], REP_CELL);
            }
            snprintf(cells[4], REP_CELL, "%s", c->election != NULL ? c->election : "");
            if (k->events > 0)
            {
                time_text(k->first_ts, cells[5], REP_CELL);
                time_text(k->last_ts, cells[6], REP_CELL);
            }
            count_text((int64_t)k->events, cells[7], REP_CELL);
            count_text((int64_t)k->new_events, cells[8], REP_CELL);
            count_text((int64_t)k->lacks_outside, cells[9], REP_CELL);
            count_text((int64_t)k->lacks_missing, cells[10], REP_CELL);
            count_text((int64_t)k->incomplete, cells[11], REP_CELL);
            if (ci + 1 == log->ncopies)
            {
                fl |= EE_UI_AUDREP_BOLD;
            }
            if (k->lacks_missing > 0)
            {
                fl |= EE_UI_AUDREP_RED;
            }
            if (!rep_add_row(r, fl, -1, cells))
            {
                return 0;
            }
        }
        /* the verdict on the final copy */
        {
            const EeAuditCopy *last = &log->copies[log->ncopies - 1];
            const EeAuditCopyCheck *k = &log->checks[log->ncopies - 1];
            leaf_utf8(last->path, leaf, sizeof(leaf));
            count_text((int64_t)log->nevents, n3, sizeof(n3));
            if (log->ncopies == 1)
            {
                snprintf(
                    line,
                    sizeof(line),
                    "%s log: one copy (%s, %s events), so there is no earlier copy to compare it "
                    "with.",
                    name,
                    leaf,
                    n3);
            }
            else if (k->lacks_outside == 0 && k->lacks_missing == 0)
            {
                snprintf(
                    line,
                    sizeof(line),
                    "%s log: the final copy (%s) contains every event of the %u earlier cop%s (%s "
                    "events merged).",
                    name,
                    leaf,
                    log->ncopies - 1,
                    log->ncopies == 2 ? "y" : "ies",
                    n3);
            }
            else if (k->lacks_missing == 0)
            {
                snprintf(
                    line,
                    sizeof(line),
                    "%s log: the final copy (%s) lacks %s events that earlier copies hold, all "
                    "outside its own time span (it was printed for a date range), so none is "
                    "missing.",
                    name,
                    leaf,
                    count_text((int64_t)k->lacks_outside, n1, sizeof(n1)));
            }
            else
            {
                snprintf(
                    line,
                    sizeof(line),
                    "%s log: the final copy (%s) lacks %s events that earlier copies hold: %s "
                    "outside its own time span (a copy printed for a date range) and %s inside it "
                    "(missing).",
                    name,
                    leaf,
                    count_text((int64_t)k->lacks_outside + k->lacks_missing, n1, sizeof(n1)),
                    count_text((int64_t)k->lacks_outside, n2, sizeof(n2)),
                    count_text((int64_t)k->lacks_missing, n3, sizeof(n3)));
            }
            rep_line(r, line);
            for (ci = 0; ci + 1 < log->ncopies; ci++)
            {
                if (log->checks[ci].lacks_missing > 0)
                {
                    rep_line(
                        r,
                        "   An earlier copy lacks events inside its own time span: see the red "
                        "rows.");
                    break;
                }
            }
            for (ci = 0; ci < log->ncopies; ci++)
            {
                uint32_t i, h;
                if (log->checks[ci].incomplete == 0)
                {
                    continue;
                }
                for (i = 0; i < log->nevents; i++)
                {
                    const EeAuditCopy *wc;
                    const EeAuditEvent *we;
                    const EeAuditCopy *pc = &log->copies[ci];
                    char t1[48];
                    uint32_t page = 0;
                    if ((log->events[i].partial & (1ull << ci)) == 0)
                    {
                        continue;
                    }
                    we = EeAudit_MergedEvent(log, i, &wc);
                    for (h = 0; h + 1 < pc->nevents && page == 0; h++)
                    {
                        if (pc->events[h].ts == we->ts &&
                            pc->events[h + 1].page > pc->events[h].page)
                        {
                            page = pc->events[h].page;
                        }
                    }
                    leaf_utf8(pc->path, leaf, sizeof(leaf));
                    /* (Windows' description is cut at 159 characters) */
                    snprintf(
                        line,
                        sizeof(line),
                        "   Copy %u (%s) printed the %s event \"%.159s\" with part of its text lost "
                        "where it breaks from page %u to %u; copy %u prints it whole, so it is the "
                        "same event, not missing.",
                        ci + 1,
                        leaf,
                        time_text(we->ts, t1, sizeof(t1)),
                        EeAudit_Desc(wc, we),
                        page,
                        page + 1,
                        (unsigned)(wc - log->copies) + 1u);
                    rep_line(r, line);
                }
            }
            if (log->names_differ)
            {
                snprintf(line,
                         sizeof(line),
                         "   The %s log copies' headers name more than one election (see the "
                         "Election column).",
                         name);
                rep_line(r, line);
            }
            for (ci = 0; ci < log->ncopies; ci++)
            {
                const EeAuditCopy *c = &log->copies[ci];
                if (c->component != NULL && c->missing_rows == 0)
                {
                    snprintf(line,
                             sizeof(line),
                             "   Copy %u (%s): rows numbered 1 to %u, none missing.",
                             ci + 1,
                             c->component,
                             c->nevents);
                    rep_line(r, line);
                }
                else if (c->component != NULL)
                {
                    snprintf(
                        line,
                        sizeof(line),
                        "   Copy %u (%s): %u row number%s missing from its numbering (shown in "
                        "red).",
                        ci + 1,
                        c->component,
                        c->missing_rows,
                        c->missing_rows == 1 ? " is" : "s are");
                    rep_line(r, line);
                }
            }
        }
    }
    if (r->summary.len == 0)
    {
        rep_line(r, "No copies loaded.");
    }
    return 1;
}

/* ---- Ballot Accounting ---- */

static int rep_build_sessions(EeUiAuditReport *r)
{
    static const char *const k_titles[9] = {"Session",
                                            "Start",
                                            "End",
                                            "Started By",
                                            "Batches",
                                            "Counted",
                                            "Ballots",
                                            "Media Clears",
                                            "Kind"};
    static const int k_widths[9] = {64, 150, 150, 100, 70, 70, 80, 90, 220};
    static const int k_right[9] = {1, 0, 0, 0, 1, 1, 1, 1, 0};
    static const char *const k_hart_titles[8] =
        {"Task", "Name", "First Opened", "Last Event", "vDrives", "Counted", "Ballots", "Kind"};
    static const int k_hart_widths[8] = {48, 220, 150, 150, 70, 70, 80, 200};
    static const int k_hart_right[8] = {1, 0, 0, 0, 1, 1, 1, 0};
    const EeUiAudit *a = r->a;
    int hart = a->acct.hart;
    uint32_t si;
    if (hart)
    {
        rep_columns(r, 8, k_hart_titles, k_hart_widths, k_hart_right);
    }
    else
    {
        rep_columns(r, 9, k_titles, k_widths, k_right);
    }
    for (si = 0; si < a->acct.nsessions; si++)
    {
        const EeAuditSession *s = &a->acct.sessions[si];
        char cells[REP_MAX_COLS][REP_CELL];
        const char *shown = (int)si == a->session ? " \xE2\x80\x94 shown" : "";
        uint8_t fl = 0;
        memset(cells, 0, sizeof(cells));
        snprintf(cells[0], REP_CELL, "%u", si + 1);
        if (hart)
        {
            snprintf(cells[1], REP_CELL, "%s", s->name != NULL ? s->name : "");
            time_text(s->start, cells[2], REP_CELL);
            time_text(s->end, cells[3], REP_CELL);
            count_text((int64_t)s->nbatches, cells[4], REP_CELL);
            count_text((int64_t)s->counted, cells[5], REP_CELL);
            count_text(s->ballots, cells[6], REP_CELL);
            snprintf(cells[7], REP_CELL, "%s%s", session_kind(a, si), shown);
        }
        else
        {
            time_text(s->start, cells[1], REP_CELL);
            time_text(s->end, cells[2], REP_CELL);
            snprintf(cells[3], REP_CELL, "%s", s->after_clear ? "Full clear" : "Start of log");
            count_text((int64_t)s->nbatches, cells[4], REP_CELL);
            count_text((int64_t)s->counted, cells[5], REP_CELL);
            count_text(s->ballots, cells[6], REP_CELL);
            count_text((int64_t)s->nclears, cells[7], REP_CELL);
            snprintf(cells[8], REP_CELL, "%s%s", session_kind(a, si), shown);
        }
        if ((int)si == a->acct.election_session)
        {
            fl |= EE_UI_AUDREP_BOLD;
        }
        else if (s->test || s->nbatches == 0)
        {
            fl |= EE_UI_AUDREP_GREY;
        }
        if (!rep_add_row(r, fl, (int)si, cells))
        {
            return 0;
        }
    }
    return 1;
}

typedef struct PlaceSum
{
    const char *place;
    int vote_type;
    uint32_t counted;
    int64_t ballots;
    uint32_t removed;
    uint32_t replaced;
    uint32_t deleted;
} PlaceSum;

static int rep_build_places(EeUiAuditReport *r, const EeAuditSession *s)
{
    static const char *const k_titles[7] = {"Poll Place",
                                            "Vote Type",
                                            "Batches Counted",
                                            "Ballots",
                                            "Removed by Media Clears",
                                            "Replaced",
                                            "Deleted at Scanner"};
    static const int k_widths[7] = {260, 110, 110, 90, 160, 80, 130};
    static const int k_right[7] = {0, 0, 1, 1, 1, 1, 1};
    static const char *const k_hart_titles[5] = {"Polling Place",
                                                 "Vote Type",
                                                 "vDrives Counted",
                                                 "Ballots",
                                                 "Read Again"};
    const EeUiAudit *a = r->a;
    int hart = a->acct.hart;
    PlaceSum *sums = NULL, tot;
    uint32_t nsums = 0, i, k;
    int ok = 1;
    rep_columns(r, hart ? 5 : 7, hart ? k_hart_titles : k_titles, k_widths, k_right);
    memset(&tot, 0, sizeof(tot));
    if (s->nbatches > 0 && (sums = (PlaceSum *)calloc(s->nbatches, sizeof(PlaceSum))) == NULL)
    {
        return 0;
    }
    for (i = s->first_batch; i < s->first_batch + s->nbatches; i++)
    {
        const EeAuditBatch *b = &a->acct.batches[i];
        for (k = 0; k < nsums && strcmp(sums[k].place, b->place) != 0; k++)
        {
        }
        if (k == nsums)
        {
            sums[nsums].place = b->place;
            sums[nsums].vote_type = b->vote_type;
            nsums++;
        }
        if (b->status == EE_AUDIT_BATCH_COUNTED)
        {
            sums[k].counted++;
            sums[k].ballots += b->ballots;
        }
        else if (b->status == EE_AUDIT_BATCH_CLEARED)
        {
            sums[k].removed++;
        }
        else if (b->status == EE_AUDIT_BATCH_DELETED)
        {
            sums[k].deleted++;
        }
        else
        {
            sums[k].replaced++;
        }
    }
    for (k = 0; k <= nsums && ok; k++)
    {
        const PlaceSum *p = k < nsums ? &sums[k] : &tot;
        char cells[REP_MAX_COLS][REP_CELL];
        memset(cells, 0, sizeof(cells));
        if (k < nsums)
        {
            snprintf(cells[0],
                     REP_CELL,
                     "%s",
                     p->place != NULL && p->place[0] != '\0' ? p->place : "(none named)");
            vote_type_name(p->vote_type, cells[1], REP_CELL);
            tot.counted += p->counted;
            tot.ballots += p->ballots;
            tot.removed += p->removed;
            tot.replaced += p->replaced;
            tot.deleted += p->deleted;
        }
        else
        {
            snprintf(cells[0],
                     REP_CELL,
                     hart ? "Total (%u polling places)" : "Total (%u poll places)",
                     nsums);
        }
        count_text((int64_t)p->counted, cells[2], REP_CELL);
        count_text(p->ballots, cells[3], REP_CELL);
        count_text((int64_t)(hart ? p->replaced : p->removed), cells[4], REP_CELL);
        if (!hart)
        {
            count_text((int64_t)p->replaced, cells[5], REP_CELL);
            count_text((int64_t)p->deleted, cells[6], REP_CELL);
        }
        ok = rep_add_row(r, k < nsums ? 0 : EE_UI_AUDREP_TOTAL, -1, cells);
    }
    free(sums);
    return ok;
}

static int rep_build_vote_types(EeUiAuditReport *r, const EeAuditSession *s)
{
    static const char *const k_titles[4] = {"Vote Type", "Batches Counted", "Ballots", "Share"};
    static const char *const k_hart_titles[4] = {"Vote Type",
                                                 "vDrives Counted",
                                                 "Ballots",
                                                 "Share"};
    static const int k_widths[4] = {160, 120, 100, 80};
    static const int k_right[4] = {0, 1, 1, 1};
    static const int k_order[EE_AUDIT_VT_COUNT] = {EE_AUDIT_VT_EARLY,
                                                   EE_AUDIT_VT_ELECTION_DAY,
                                                   EE_AUDIT_VT_MAIL,
                                                   EE_AUDIT_VT_PROVISIONAL,
                                                   EE_AUDIT_VT_OTHER};
    const EeUiAudit *a = r->a;
    uint32_t counted[EE_AUDIT_VT_COUNT] = {0}, total_counted = 0, i;
    int k;
    rep_columns(r, 4, a->acct.hart ? k_hart_titles : k_titles, k_widths, k_right);
    for (i = s->first_batch; i < s->first_batch + s->nbatches; i++)
    {
        const EeAuditBatch *b = &a->acct.batches[i];
        if (b->status == EE_AUDIT_BATCH_COUNTED && b->vote_type >= 0 &&
            b->vote_type < EE_AUDIT_VT_COUNT)
        {
            counted[b->vote_type]++;
            total_counted++;
        }
    }
    for (k = 0; k <= EE_AUDIT_VT_COUNT; k++)
    {
        char cells[REP_MAX_COLS][REP_CELL];
        int64_t ballots = k < EE_AUDIT_VT_COUNT ? s->ballots_vt[k_order[k]] : s->ballots;
        memset(cells, 0, sizeof(cells));
        if (k < EE_AUDIT_VT_COUNT && counted[k_order[k]] == 0 && ballots == 0)
        {
            continue;
        }
        if (k < EE_AUDIT_VT_COUNT)
        {
            vote_type_name(k_order[k], cells[0], REP_CELL);
        }
        else
        {
            snprintf(cells[0], REP_CELL, "Total");
        }
        count_text((int64_t)(k < EE_AUDIT_VT_COUNT ? counted[k_order[k]] : total_counted),
                   cells[1],
                   REP_CELL);
        count_text(ballots, cells[2], REP_CELL);
        if (s->ballots > 0)
        {
            snprintf(cells[3], REP_CELL, "%.1f%%", 100.0 * (double)ballots / (double)s->ballots);
        }
        if (!rep_add_row(r, k < EE_AUDIT_VT_COUNT ? 0 : EE_UI_AUDREP_TOTAL, -1, cells))
        {
            return 0;
        }
    }
    return 1;
}

/* Hart: VerityCentral's vDrives and VerityCount's reads of them */
static int rep_build_transfers(EeUiAuditReport *r)
{
    static const char *const k_titles[8] = {"Written",
                                            "Central Batches",
                                            "Ballots Written",
                                            "vDrive ID",
                                            "Read Into Count",
                                            "Ballots Read",
                                            "Difference",
                                            "Status"};
    static const int k_widths[8] = {150, 200, 110, 190, 150, 100, 80, 260};
    static const int k_right[8] = {0, 0, 1, 0, 0, 1, 1, 0};
    const EeUiAudit *a = r->a;
    uint32_t i;
    rep_columns(r, 8, k_titles, k_widths, k_right);
    for (i = 0; i < a->acct.ntransfers; i++)
    {
        const EeAuditTransfer *t = &a->acct.transfers[i];
        char cells[REP_MAX_COLS][REP_CELL];
        uint8_t fl = 0;
        memset(cells, 0, sizeof(cells));
        time_text(t->ts, cells[0], REP_CELL);
        snprintf(cells[1], REP_CELL, "%s", t->batches != NULL ? t->batches : "");
        count_text(t->ballots, cells[2], REP_CELL);
        snprintf(cells[3],
                 REP_CELL,
                 "%s",
                 t->device != NULL ? t->device : "(no vDrive closed logged)");
        if (t->read_batch >= 0)
        {
            time_text(a->acct.batches[t->read_batch].ts, cells[4], REP_CELL);
            count_text(t->read_ballots, cells[5], REP_CELL);
            snprintf(cells[6], REP_CELL, "%+lld", (long long)(t->read_ballots - t->ballots));
        }
        switch (t->status)
        {
            case EE_AUDIT_XFER_MATCHED:
                snprintf(cells[7],
                         REP_CELL,
                         "%s",
                         t->by_count ? "Match (by ballots and time: no vDrive ID logged)"
                                     : "Match");
                break;
            case EE_AUDIT_XFER_DIFFERS:
                snprintf(cells[7], REP_CELL, "Differs");
                fl |= EE_UI_AUDREP_RED;
                break;
            case EE_AUDIT_XFER_UNREAD:
                snprintf(cells[7], REP_CELL, "No read of this vDrive in the VerityCount log");
                fl |= EE_UI_AUDREP_RED;
                break;
            default:
                snprintf(cells[7], REP_CELL, "No VerityCount log loaded");
                break;
        }
        if (!rep_add_row(r, fl, -1, cells))
        {
            return 0;
        }
    }
    return 1;
}

static int rep_build_clears(EeUiAuditReport *r, const EeAuditSession *s)
{
    static const char *const k_titles[9] = {"Cleared At",
                                            "Media",
                                            "Device",
                                            "Poll Place",
                                            "Batches Removed",
                                            "Ballots Removed",
                                            "Places on Media",
                                            "Total If None Removed",
                                            "Total If All Places Removed"};
    static const int k_widths[9] = {140, 50, 96, 170, 120, 110, 110, 150, 180};
    static const int k_right[9] = {0, 1, 0, 0, 1, 1, 1, 1, 1};
    const EeUiAudit *a = r->a;
    uint32_t i;
    rep_columns(r, 9, k_titles, k_widths, k_right);
    for (i = s->first_clear; i < s->first_clear + s->nclears; i++)
    {
        const EeAuditMediaClear *mc = &a->acct.clears[i];
        char cells[REP_MAX_COLS][REP_CELL];
        memset(cells, 0, sizeof(cells));
        time_text(mc->ts, cells[0], REP_CELL);
        snprintf(cells[1], REP_CELL, "%d", mc->media);
        snprintf(cells[2],
                 REP_CELL,
                 "%s",
                 mc->device == 1   ? "Central count"
                 : mc->device == 2 ? "Poll place"
                                   : "Not named");
        if (mc->place != NULL)
        {
            snprintf(cells[3], REP_CELL, "%s", mc->place);
        }
        else
        {
            snprintf(cells[3],
                     REP_CELL,
                     "%s",
                     mc->places == 0 ? "(no batches on this media)"
                                     : "(not known: nothing removed)");
        }
        count_text((int64_t)mc->removed, cells[4], REP_CELL);
        count_text(mc->removed_ballots, cells[5], REP_CELL);
        count_text((int64_t)mc->places, cells[6], REP_CELL);
        count_text(s->ballots + mc->removed_ballots, cells[7], REP_CELL);
        count_text(s->ballots - (mc->all_ballots - mc->removed_ballots), cells[8], REP_CELL);
        if (!rep_add_row(r, 0, -1, cells))
        {
            return 0;
        }
    }
    return 1;
}

/* the batches deleted at the scanner in the session shown: what each removed, the scanner and
 * load the deletion came in, and a later batch of the same poll place and ballot count */
static int rep_build_deleted(EeUiAuditReport *r)
{
    static const char *const k_titles[10] = {"Deleted At",
                                             "Batch Name",
                                             "Scanner (Machine SN)",
                                             "Media (Poll ID)",
                                             "Came In Load",
                                             "Batches Found",
                                             "New Batches in Load",
                                             "Loaded Earlier",
                                             "Ballots Removed",
                                             "Possibly Scanned Again As"};
    static const int k_widths[10] = {140, 220, 140, 110, 140, 100, 150, 190, 110, 300};
    static const int k_right[10] = {0, 0, 0, 0, 0, 1, 0, 0, 1, 0};
    const EeUiAudit *a = r->a;
    const EeAuditAccounting *acct = &a->acct;
    uint32_t i;
    rep_columns(r, 10, k_titles, k_widths, k_right);
    for (i = 0; i < acct->machine_deleted; i++)
    {
        const EeAuditDeletion *x = &acct->deletions[i];
        char cells[REP_MAX_COLS][REP_CELL], t1[48], n1[32];
        if (a->session >= 0 && x->session != (uint32_t)a->session)
        {
            continue;
        }
        memset(cells, 0, sizeof(cells));
        time_text(x->ts, cells[0], REP_CELL);
        snprintf(cells[1], REP_CELL, "%s", x->name != NULL ? x->name : "");
        snprintf(cells[2], REP_CELL, "%s", x->machine != NULL ? x->machine : "(not logged)");
        if (x->media >= 0)
        {
            snprintf(cells[3], REP_CELL, "%d (%lld)", x->media, (long long)x->poll_id);
        }
        if (x->load != UINT32_MAX)
        {
            time_text(x->load_ts, cells[4], REP_CELL);
            if (x->load_found > 0)
            {
                snprintf(cells[5], REP_CELL, "%u", x->load_found);
            }
            snprintf(cells[6],
                     REP_CELL,
                     "%u (%s ballots)",
                     x->load_new,
                     count_text(x->load_new_ballots, n1, sizeof(n1)));
        }
        if (x->batch >= 0)
        {
            const EeAuditBatch *b = &acct->batches[x->batch];
            snprintf(cells[7], REP_CELL, "%s, ID %u", time_text(b->ts, t1, sizeof(t1)), b->id);
            count_text(b->ballots, cells[8], REP_CELL);
        }
        else
        {
            snprintf(cells[7], REP_CELL, "Not loaded");
            snprintf(cells[8], REP_CELL, "0");
        }
        if (x->rescan >= 0)
        {
            const EeAuditBatch *b = &acct->batches[x->rescan];
            snprintf(cells[9],
                     REP_CELL,
                     "%.300s at %s (%s ballots)",
                     b->name != NULL ? b->name : "",
                     time_text(b->ts, t1, sizeof(t1)),
                     count_text(b->ballots, n1, sizeof(n1)));
        }
        if (!rep_add_row(r,
                         x->batch >= 0 ? 0 : EE_UI_AUDREP_GREY,
                         REP_KEY(acct->log, x->event),
                         cells))
        {
            return 0;
        }
    }
    return 1;
}

/* Hart: tasks, the election task, the task shown, rejected vDrives and the Central transfers */
static void rep_hart_acct_summary(EeUiAuditReport *r)
{
    const EeUiAudit *a = r->a;
    const EeAuditAccounting *acct = &a->acct;
    char line[1400], lab[600], n1[32], n2[32], n3[32], n4[32], n5[32], n6[32];
    uint32_t si, tests = 0, differ = 0;
    for (si = 0; si < acct->nsessions; si++)
    {
        tests += acct->sessions[si].test ? 1u : 0u;
    }
    snprintf(
        line,
        sizeof(line),
        "The VerityCount log shows %u task%s (%u test task%s, told by name) and %s vDrive%s read "
        "(State Read).",
        acct->nsessions,
        acct->nsessions == 1 ? "" : "s",
        tests,
        tests == 1 ? "" : "s",
        count_text((int64_t)acct->nbatches, n1, sizeof(n1)),
        acct->nbatches == 1 ? "" : "s");
    rep_line(r, line);
    if (acct->election_session >= 0)
    {
        const EeAuditSession *s = &acct->sessions[acct->election_session];
        session_label(a, (uint32_t)acct->election_session, lab, sizeof(lab));
        snprintf(
            line,
            sizeof(line),
            "Election task (the official task read into last): %s. %s ballots on %s vDrives (by "
            "polling place name: early voting %s, Election Day %s, mail %s, other %s).",
            lab,
            count_text(s->ballots, n1, sizeof(n1)),
            count_text((int64_t)s->counted, n2, sizeof(n2)),
            count_text(s->ballots_vt[EE_AUDIT_VT_EARLY], n3, sizeof(n3)),
            count_text(s->ballots_vt[EE_AUDIT_VT_ELECTION_DAY], n4, sizeof(n4)),
            count_text(s->ballots_vt[EE_AUDIT_VT_MAIL], n5, sizeof(n5)),
            count_text(s->ballots_vt[EE_AUDIT_VT_PROVISIONAL] + s->ballots_vt[EE_AUDIT_VT_OTHER],
                       n6,
                       sizeof(n6)));
    }
    else
    {
        snprintf(line,
                 sizeof(line),
                 "No official task (a name without a test word) had vDrives read.");
    }
    rep_line(r, line);
    if (a->session >= 0 && a->session != acct->election_session)
    {
        session_label(a, (uint32_t)a->session, lab, sizeof(lab));
        snprintf(line, sizeof(line), "Shown in vDrive Reads and these tabs: %s.", lab);
        rep_line(r, line);
    }
    if (acct->rejected > 0)
    {
        snprintf(line,
                 sizeof(line),
                 "%u vDrive%s rejected (not counted).",
                 acct->rejected,
                 acct->rejected == 1 ? " was" : "s were");
        rep_line(r, line);
    }
    for (si = 0; si < acct->ntransfers; si++)
    {
        differ += acct->transfers[si].status == EE_AUDIT_XFER_DIFFERS ||
                  acct->transfers[si].status == EE_AUDIT_XFER_UNREAD;
    }
    if (acct->ntransfers > 0)
    {
        snprintf(
            line,
            sizeof(line),
            "VerityCentral wrote %u vDrive%s of CVRs; %u %s not read into VerityCount with the "
            "same ballots (Central Transfers tab).",
            acct->ntransfers,
            acct->ntransfers == 1 ? "" : "s",
            differ,
            differ == 1 ? "was" : "were");
        rep_line(r, line);
    }
    rep_line(
        r,
        "Ballots are each vDrive read's Ballot count. A vDrive read into a task again replaces "
        "its earlier read. Test tasks are told by name (Edit \xE2\x86\x92 Options\xE2\x80\xA6).");
}

/* the lines above the accounting tabs: sessions, the election session and the session shown,
 * the media clears' other readings, and the load errors (Windows' AudRep_AcctSummary) */
static void rep_acct_summary(EeUiAuditReport *r)
{
    const EeUiAudit *a = r->a;
    const EeAuditAccounting *acct = &a->acct;
    char line[1400], lab[600], n1[32], n2[32], n3[32], n4[32], n5[32], n6[32];
    uint32_t si, tests = 0;
    if (acct->hart)
    {
        rep_hart_acct_summary(r);
        return;
    }
    for (si = 0; si < acct->nsessions; si++)
    {
        tests += acct->sessions[si].test && acct->sessions[si].nbatches > 0 ? 1u : 0u;
    }
    snprintf(line,
             sizeof(line),
             "The Election log shows %u session%s (each full clear starts one; %u L&A test "
             "session%s), %s batch commits and %u media clear%s.",
             acct->nsessions,
             acct->nsessions == 1 ? "" : "s",
             tests,
             tests == 1 ? "" : "s",
             count_text((int64_t)acct->nbatches, n1, sizeof(n1)),
             acct->nclears,
             acct->nclears == 1 ? "" : "s");
    rep_line(r, line);
    if (acct->election_session >= 0)
    {
        const EeAuditSession *s = &acct->sessions[acct->election_session];
        session_label(a, (uint32_t)acct->election_session, lab, sizeof(lab));
        snprintf(
            line,
            sizeof(line),
            "Election session: %s. %s ballots in %s batches still loaded at its end (early voting "
            "%s, Election Day %s, mail %s, provisional and other %s).",
            lab,
            count_text(s->ballots, n1, sizeof(n1)),
            count_text((int64_t)s->counted, n2, sizeof(n2)),
            count_text(s->ballots_vt[EE_AUDIT_VT_EARLY], n3, sizeof(n3)),
            count_text(s->ballots_vt[EE_AUDIT_VT_ELECTION_DAY], n4, sizeof(n4)),
            count_text(s->ballots_vt[EE_AUDIT_VT_MAIL], n5, sizeof(n5)),
            count_text(s->ballots_vt[EE_AUDIT_VT_PROVISIONAL] + s->ballots_vt[EE_AUDIT_VT_OTHER],
                       n6,
                       sizeof(n6)));
    }
    else
    {
        snprintf(line, sizeof(line), "No session loaded batches other than L&A test decks.");
    }
    rep_line(r, line);
    if (a->session >= 0 && a->session != acct->election_session)
    {
        session_label(a, (uint32_t)a->session, lab, sizeof(lab));
        snprintf(line, sizeof(line), "Shown in Ballot Batches and these tabs: %s.", lab);
        rep_line(r, line);
    }
    if (a->session >= 0 && acct->sessions[a->session].nclears > 0)
    {
        const EeAuditSession *s = &acct->sessions[a->session];
        int64_t none = s->ballots, every = s->ballots;
        for (si = s->first_clear; si < s->first_clear + s->nclears; si++)
        {
            none += acct->clears[si].removed_ballots;
            every -= acct->clears[si].all_ballots - acct->clears[si].removed_ballots;
        }
        snprintf(
            line,
            sizeof(line),
            "Media clears: the session holds %s ballots with each clear removing the poll place "
            "loaded next; %s had they removed nothing, %s had each removed every poll place's "
            "batches on its media.",
            count_text(s->ballots, n3, sizeof(n3)),
            count_text(none, n1, sizeof(n1)),
            count_text(every, n2, sizeof(n2)));
        rep_line(r, line);
    }
    if (acct->machine_deleted > 0)
    {
        int64_t gone = 0;
        uint32_t k;
        for (k = 0; k < acct->nbatches; k++)
        {
            if (acct->batches[k].status == EE_AUDIT_BATCH_DELETED)
            {
                gone += acct->batches[k].ballots;
            }
        }
        snprintf(line,
                 sizeof(line),
                 "%s batch%s deleted at the scanner (\"Committing Machine Deleted Batch\"): %u had "
                 "been loaded, and their %s ballots no longer count (see the Deleted Batches tab).",
                 count_text((int64_t)acct->machine_deleted, n1, sizeof(n1)),
                 acct->machine_deleted == 1 ? " was" : "es were",
                 acct->machine_deleted_hits,
                 count_text(gone, n2, sizeof(n2)));
        rep_line(r, line);
        if (acct->machine_deleted_hits > 0)
        {
            uint32_t named = 0, rescans = 0;
            for (k = 0; k < acct->machine_deleted; k++)
            {
                const EeAuditDeletion *x = &acct->deletions[k];
                if (x->batch >= 0)
                {
                    named += x->machine != NULL ? 1u : 0u;
                    rescans += x->rescan >= 0 ? 1u : 0u;
                }
            }
            snprintf(
                line,
                sizeof(line),
                "How: a deletion is logged when a later media of the same scanner is loaded, so "
                "the batches were deleted on the scanner after their media had been exported and "
                "loaded, and the next media carried the deletion. %u of the %u loaded batches "
                "deleted name the scanner (\"Reloading media with images \xE2\x80\xA6 Machine "
                "SN\"). %u ha%s a later batch of the same poll place and ballot count, possibly "
                "the same ballots scanned again (a hint only: many batches hold the same count).",
                named,
                acct->machine_deleted_hits,
                rescans,
                rescans == 1 ? "s" : "ve");
            rep_line(r, line);
        }
    }
    if (acct->previously_loaded > 0)
    {
        snprintf(line,
                 sizeof(line),
                 "%s batch%s reported as \"previously loaded\" (not loaded again).",
                 count_text((int64_t)acct->previously_loaded, n1, sizeof(n1)),
                 acct->previously_loaded == 1 ? " was" : "es were");
        rep_line(r, line);
    }
    if (acct->sheet_errors > 0)
    {
        snprintf(line,
                 sizeof(line),
                 "%s ballot sheet load errors (%s sheet IDs).",
                 count_text((int64_t)acct->sheet_errors, n2, sizeof(n2)),
                 count_text((int64_t)acct->sheet_error_ids, n3, sizeof(n3)));
        rep_line(r, line);
    }
    rep_line(r, "Ballots are each commit's Number of Ballots: ballots, not ballot sheets.");
}

static int rep_build_acct(EeUiAuditReport *r)
{
    static const EeAuditSession k_empty;
    const EeUiAudit *a = r->a;
    const EeAuditSession *s;
    if (!a->have_acct || (log_of(a, a->acct.log)->ncopies == 0 && a->acct.ntransfers == 0))
    {
        static const char *const k_t[1] = {"Ballot Accounting"};
        static const int k_w[1] = {400};
        static const int k_r[1] = {0};
        rep_columns(r, 1, k_t, k_w, k_r);
        rep_line(r,
                 is_hart(a)
                     ? "No VerityCount log is loaded: the ballot accounting comes from its vDrive "
                       "reads."
                     : "No Election log is loaded: the ballot accounting comes from the Election "
                       "log.");
        return 1;
    }
    rep_acct_summary(r);
    s = a->session >= 0 ? &a->acct.sessions[a->session] : &k_empty;
    switch (r->tab)
    {
        case EE_UI_AUDTAB_PLACES:
            return rep_build_places(r, s);
        case EE_UI_AUDTAB_VOTETYPES:
            return rep_build_vote_types(r, s);
        case EE_UI_AUDTAB_CLEARS:
            return a->acct.hart ? rep_build_transfers(r) : rep_build_clears(r, s);
        case EE_UI_AUDTAB_DELETED:
            return rep_build_deleted(r);
        default:
            return rep_build_sessions(r);
    }
}

/* @p s cut to at most @p units UTF-16 characters, on a character (Windows' wide buffers: a
 * report cell holds 255) */
static void utf8_cut(char *s, unsigned units)
{
    size_t i = 0;
    unsigned n = 0;
    while (s[i] != '\0')
    {
        unsigned char c = (unsigned char)s[i];
        size_t len = c >= 0xF0 ? 4 : c >= 0xE0 ? 3 : c >= 0xC0 ? 2 : 1;
        unsigned u = len == 4 ? 2u : 1u;
        size_t k = 1;
        while (k < len && s[i + k] != '\0')
        {
            k++;
        }
        if (k < len || n + u > units)
        {
            break;
        }
        n += u;
        i += len;
    }
    s[i] = '\0';
}

/* a row's cells as Windows' 256-character cells hold them */
static void rep_fit_cells(EeUiAuditReport *r, char cells[][REP_CELL])
{
    int c;
    for (c = 0; c < r->ncols; c++)
    {
        utf8_cut(cells[c], 255);
    }
}

/* ---- L&A Testing Timeline (Windows' AudRep_BuildTimeline) ---- */

/* Windows' Aud_AcctLogName */
static const char *acct_log_name(const EeUiAudit *a)
{
    return is_hart(a) ? "VerityCount" : "Election";
}

/* midnight of Election Day, or 0 when the headers give no date */
static int64_t election_day(const EeUiAudit *a)
{
    int d = a->el->election_date;
    return d > 0 ? EeAudit_MakeTime(d / 10000, d / 100 % 100, d % 100, 0, 0, 0) : 0;
}

/* "12 min", "2 h 45 min", "3 d 4 h" (Windows' Aud_Duration) */
static const char *duration_text(int64_t secs, char *out, size_t cap)
{
    if (secs < 0)
    {
        secs = -secs;
    }
    if (secs < 60)
    {
        snprintf(out, cap, "under a minute");
    }
    else if (secs < 3600)
    {
        snprintf(out, cap, "%lld min", (long long)(secs / 60));
    }
    else if (secs < 86400)
    {
        snprintf(out,
                 cap,
                 "%lld h %lld min",
                 (long long)(secs / 3600),
                 (long long)(secs % 3600 / 60));
    }
    else
    {
        snprintf(out,
                 cap,
                 "%lld d %lld h",
                 (long long)(secs / 86400),
                 (long long)(secs % 86400 / 3600));
    }
    return out;
}

/* "05/26 01:11PM", or "01:11PM" without the date (Windows' Aud_ShortTime) */
static const char *short_time(int64_t ts, int with_date, char *out, size_t cap)
{
    char t[48];
    time_text(ts, t, sizeof(t)); /* MM/DD/YYYY hh:mm:ssAM */
    if (strlen(t) < 21)
    {
        snprintf(out, cap, "%s", t);
    }
    else if (with_date)
    {
        snprintf(out, cap, "%.5s %.5s%.2s", t, t + 11, t + 19);
    }
    else
    {
        snprintf(out, cap, "%.5s%.2s", t + 11, t + 19);
    }
    return out;
}

/* Windows' Aud_TestLabel */
static void test_label(const EeUiAudit *a, const EeAuditTest *t, char *out, size_t cap)
{
    char nm[600], n1[32];
    if (t->kind == EE_AUDIT_TEST_SESSION && a->acct.hart && t->session < a->acct.nsessions)
    {
        const char *name = a->acct.sessions[t->session].name;
        snprintf(nm, sizeof(nm), "%s", name != NULL ? name : "");
        utf8_cut(nm, 199);
        snprintf(out,
                 cap,
                 "Test task %s: %u vDrive%s read, %s ballots",
                 nm,
                 t->batches,
                 t->batches == 1 ? "" : "s",
                 count_text(t->ballots, n1, sizeof(n1)));
        return;
    }
    if (t->kind == EE_AUDIT_TEST_SESSION)
    {
        snprintf(out,
                 cap,
                 "Test session %u in the Election log: %u test batch%s, %s ballots",
                 t->session + 1,
                 t->batches,
                 t->batches == 1 ? "" : "es",
                 count_text(t->ballots, n1, sizeof(n1)));
        return;
    }
    snprintf(nm, sizeof(nm), "%s", t->name != NULL ? t->name : "");
    utf8_cut(nm, 199);
    snprintf(out,
             cap,
             t->kind == EE_AUDIT_TEST_RESTORED ? "Test copy restored and opened: %s"
                                               : "Test copy opened: %s",
             nm);
}

/* "05/23 10:49AM, 2 h 44 min before (Election log)", or "No test found in these logs"
 * (Windows' Aud_TestRef) */
static void test_ref(const EeAuditTimeline *tl,
                     int ti,
                     int64_t at,
                     int before,
                     char *out,
                     size_t cap)
{
    char when[32], dur[48];
    if (ti < 0)
    {
        snprintf(out, cap, "No test found in these logs");
        return;
    }
    short_time(tl->tests[ti].start, 1, when, sizeof(when));
    duration_text(before ? at - tl->tests[ti].start : tl->tests[ti].start - at, dur, sizeof(dur));
    snprintf(out,
             cap,
             "%s, %s %s (%s log)",
             when,
             dur,
             before ? "before" : "after",
             log_name(tl->tests[ti].log + 1));
}

static int rep_build_timeline(EeUiAuditReport *r)
{
    static const char *const k_titles[7] =
        {"Start", "End", "Kind", "Log", "What", "Test Before", "Test After"};
    static const int k_widths[7] = {140, 140, 110, 64, 330, 290, 290};
    static const int k_right[7] = {0, 0, 0, 0, 0, 0, 0};
    const EeUiAudit *a = r->a;
    const EeAuditTimeline *tl = &a->tl;
    uint32_t ti = 0, pi = 0, missing = 0, el_tests = 0, k;
    char line[1400], n1[32], date[32];
    rep_columns(r, 7, k_titles, k_widths, k_right);
    if (!a->have_tl)
    {
        rep_line(r,
                 log_of(a, a->acct.log)->ncopies == 0
                     ? (is_hart(a) ? "No VerityCount log is loaded: the timeline needs its vDrive "
                                     "reads."
                                   : "No Election log is loaded: the timeline needs its batch "
                                     "loads.")
                     : "The timeline could not be built.");
        return 1;
    }
    /* tests and counting periods in time order */
    while (ti < tl->ntests || pi < tl->nperiods)
    {
        char cells[REP_MAX_COLS][REP_CELL];
        int test =
            pi >= tl->nperiods || (ti < tl->ntests && tl->tests[ti].start <= tl->periods[pi].first);
        uint8_t fl = 0;
        int key;
        memset(cells, 0, sizeof(cells));
        if (test)
        {
            const EeAuditTest *t = &tl->tests[ti++];
            time_text(t->start, cells[0], REP_CELL);
            time_text(t->end, cells[1], REP_CELL);
            snprintf(cells[2], REP_CELL, "L&A test");
            snprintf(cells[3], REP_CELL, "%s", log_name(t->log + 1));
            test_label(a, t, cells[4], REP_CELL);
            key = REP_KEY(t->log, t->event);
            el_tests += t->kind == EE_AUDIT_TEST_SESSION ? 1u : 0u;
        }
        else
        {
            const EeAuditPeriod *p = &tl->periods[pi++];
            time_text(p->first, cells[0], REP_CELL);
            time_text(p->last, cells[1], REP_CELL);
            snprintf(cells[2], REP_CELL, "Counting period");
            snprintf(cells[3], REP_CELL, "%s", acct_log_name(a));
            count_text(p->ballots, n1, sizeof(n1));
            if (a->acct.hart)
            {
                snprintf(cells[4],
                         REP_CELL,
                         "%u vDrive%s read into official tasks, %s ballots",
                         p->batches,
                         p->batches == 1 ? "" : "s",
                         n1);
            }
            else
            {
                snprintf(cells[4],
                         REP_CELL,
                         "%u batch%s loaded, %s ballots",
                         p->batches,
                         p->batches == 1 ? "" : "es",
                         n1);
            }
            for (k = p->first_pause; k < p->first_pause + p->npauses; k++)
            {
                const EeAuditPause *ps = &tl->pauses[k];
                char t1[32], t2[32], part[128];
                int days = ps->to / 86400 != ps->from / 86400;
                snprintf(part,
                         sizeof(part),
                         "%s %s\xE2\x80\x93%s%s",
                         k == p->first_pause ? "; pauses" : ",",
                         short_time(ps->from, days, t1, sizeof(t1)),
                         short_time(ps->to, days, t2, sizeof(t2)),
                         ps->closed ? " (election closed)" : "");
                cat(cells[4], REP_CELL, part);
            }
            test_ref(tl, p->test_before, p->first, 1, cells[5], REP_CELL);
            test_ref(tl, p->test_after, p->last, 0, cells[6], REP_CELL);
            key = REP_KEY(a->acct.log, p->first_event);
            fl = EE_UI_AUDREP_BOLD;
            if (p->test_before < 0 || p->test_after < 0)
            {
                fl |= EE_UI_AUDREP_RED;
                missing++;
            }
        }
        rep_fit_cells(r, cells);
        if (!rep_add_row(r, fl, key, cells))
        {
            return 0;
        }
    }
    /* summary */
    date_text(a->el->election_date, date, sizeof(date));
    if (tl->ntests > 0)
    {
        char first[48];
        int64_t eday = election_day(a);
        time_text(tl->tests[0].start, first, sizeof(first));
        if (eday != 0)
        {
            snprintf(
                line,
                sizeof(line),
                "Election Day: %s. The first test found: %s, %lld days before Election Day (%s "
                "log).",
                date,
                first,
                (long long)((eday - tl->tests[0].start + 86399) / 86400),
                log_name(tl->tests[0].log + 1));
        }
        else
        {
            snprintf(line,
                     sizeof(line),
                     "The first test found: %s (%s log).",
                     first,
                     log_name(tl->tests[0].log + 1));
        }
    }
    else
    {
        snprintf(line, sizeof(line), "Election Day: %s. No test was found in these logs.", date);
    }
    rep_line(r, line);
    if (a->acct.hart)
    {
        snprintf(
            line,
            sizeof(line),
            "%u test%s (vDrives read into test tasks, one test per task and day) and %u "
            "counting period%s of vDrives read into official tasks, each running from one test "
            "to the next.",
            tl->ntests,
            tl->ntests == 1 ? "" : "s",
            tl->nperiods,
            tl->nperiods == 1 ? "" : "s");
    }
    else
    {
        snprintf(line,
                 sizeof(line),
                 "%u test%s (%u test session%s in the Election log, %u test cop%s opened in the "
                 "Admin log) and %u counting period%s of ballots (not test decks), each running "
                 "from one test to the next.",
                 tl->ntests,
                 tl->ntests == 1 ? "" : "s",
                 el_tests,
                 el_tests == 1 ? "" : "s",
                 tl->ntests - el_tests,
                 tl->ntests - el_tests == 1 ? "y" : "ies",
                 tl->nperiods,
                 tl->nperiods == 1 ? "" : "s");
    }
    rep_line(r, line);
    if (missing > 0)
    {
        snprintf(line,
                 sizeof(line),
                 "%u counting period%s %s no test found before or after it in these logs (red).",
                 missing,
                 missing == 1 ? "" : "s",
                 missing == 1 ? "has" : "have");
        rep_line(r, line);
    }
    else if (tl->nperiods > 0)
    {
        rep_line(r, "Every counting period has a test found before it and after it.");
    }
    if (tl->other_copies > 0)
    {
        char nm[600];
        snprintf(nm, sizeof(nm), "%s", tl->other_copy != NULL ? tl->other_copy : "");
        utf8_cut(nm, 159);
        snprintf(
            line,
            sizeof(line),
            "%u test cop%s of other elections in the Admin log %s left out (for example %s): a "
            "test copy counts as this election's when one of its restores follows a backup of "
            "this election.",
            tl->other_copies,
            tl->other_copies == 1 ? "y" : "ies",
            tl->other_copies == 1 ? "is" : "are",
            nm);
        rep_line(r, line);
    }
    if (tl->other_loads > 0)
    {
        snprintf(line,
                 sizeof(line),
                 "%u load%s while the Election log shows another election open (the database's "
                 "earlier life as a copy of that election) %s left out.",
                 tl->other_loads,
                 tl->other_loads == 1 ? "" : "s",
                 tl->other_loads == 1 ? "is" : "are");
        rep_line(r, line);
    }
    rep_line(
        r,
        a->acct.hart
            ? "Test tasks are told by name (Edit \xE2\x86\x92 Options\xE2\x80\xA6). The timeline "
              "reports what the logs show; it does not judge compliance."
            : "A test copy's own log is not loaded, so its test shows only as the Admin log's "
              "restore and open. The timeline reports what the logs show; it does not judge "
              "compliance.");
    return 1;
}

/* ---- Notable Events (Windows' AudRep_BuildNotable) ---- */

static const char *severity_name(int sev)
{
    return sev == EE_AUDIT_SEV_RED      ? "Red flag"
           : sev == EE_AUDIT_SEV_REVIEW ? "Review"
                                        : "Information";
}

static uint8_t severity_flags(int sev)
{
    return sev == EE_AUDIT_SEV_RED    ? EE_UI_AUDREP_RED
           : sev == EE_AUDIT_SEV_INFO ? EE_UI_AUDREP_GREY
                                      : 0;
}

/* the event a note points to, and its copy (Windows' Aud_NoteEvent) */
static const EeAuditEvent *note_event(const EeUiAudit *a,
                                      const EeAuditNote *n,
                                      const EeAuditCopy **copy)
{
    return EeAudit_MergedEvent(log_of(a, n->log), n->event, copy);
}

/* Windows' Aud_NoteDetail */
static void note_detail(const EeUiAudit *a, const EeAuditNote *n, char *out, size_t cap)
{
    char n1[32], dur[48];
    out[0] = '\0';
    switch (n->category)
    {
        case EE_AUDIT_N_RESULTS_EARLY:
            snprintf(out,
                     cap,
                     "%u batch%s, %s ballots loaded",
                     n->batches,
                     n->batches == 1 ? "" : "es",
                     count_text(n->value, n1, sizeof(n1)));
            break;
        case EE_AUDIT_N_RESULTS_TEST:
            if (n->batches > 0)
            {
                snprintf(out,
                         cap,
                         "%u test batch%s loaded",
                         n->batches,
                         n->batches == 1 ? "" : "es");
            }
            else
            {
                snprintf(out, cap, "no ballots loaded");
            }
            break;
        case EE_AUDIT_N_LOADED_EARLY:
        {
            const EeAuditCopy *c;
            const EeAuditEvent *e = note_event(a, n, &c);
            snprintf(out,
                     cap,
                     "%s ballots, %lld days before Election Day",
                     count_text(n->value, n1, sizeof(n1)),
                     (long long)((election_day(a) - e->ts + 86399) / 86400));
            break;
        }
        case EE_AUDIT_N_CLOCK:
            duration_text(n->value, dur, sizeof(dur));
            if (EE_AUDIT_IS_HART(log_of(a, n->log)->kind))
            {
                snprintf(out,
                         cap,
                         "logged %s %s its Time read",
                         dur,
                         n->value < 0 ? "before" : "after");
            }
            else
            {
                snprintf(out, cap, "%s later than the event printed above it", dur);
            }
            break;
        case EE_AUDIT_N_MACHINE_DELETED:
            if (n->value > 0)
            {
                snprintf(out,
                         cap,
                         "%s ballot%s of this batch's earlier load no longer count",
                         count_text(n->value, n1, sizeof(n1)),
                         n->value == 1 ? "" : "s");
            }
            else
            {
                snprintf(out, cap, "no ballots: the batch had not been loaded");
            }
            break;
        case EE_AUDIT_N_BALLOTS_AFTER:
        {
            const EeAuditCopy *c;
            const EeAuditEvent *e = note_event(a, n, &c);
            const char *d = EeAudit_Desc(c, e);
            const char *comma = strchr(d, ',');
            const char *num = strstr(d, "starting ballot #: ");
            char first[24] = "";
            size_t k = 0, len = comma != NULL ? (size_t)(comma - d) : strlen(d);
            while (num != NULL && k + 1 < sizeof(first) && num[19 + k] >= '0' && num[19 + k] <= '9')
            {
                first[k] = num[19 + k];
                k++;
            }
            first[k] = '\0';
            snprintf(out,
                     cap,
                     "%s ballot%s of style %.*s%s%s, %lld days after Election Day",
                     count_text(n->value, n1, sizeof(n1)),
                     n->value == 1 ? "" : "s",
                     (int)(len < 63 ? len : 63), /* (Windows' style[64]) */
                     d,
                     first[0] != '\0' ? ", from #" : "",
                     first,
                     (long long)((e->ts - election_day(a)) / 86400));
            break;
        }
        case EE_AUDIT_N_MANUAL_VOTES:
            if (n->value > 0)
            {
                snprintf(out,
                         cap,
                         "%s ballot%s",
                         count_text(n->value, n1, sizeof(n1)),
                         n->value == 1 ? "" : "s");
            }
            break;
        case EE_AUDIT_N_TRANSFER:
            if (n->value != 0)
            {
                snprintf(out,
                         cap,
                         "VerityCount read %lld ballot%s %s than written",
                         (long long)(n->value < 0 ? -n->value : n->value),
                         n->value == 1 || n->value == -1 ? "" : "s",
                         n->value < 0 ? "fewer" : "more");
            }
            else
            {
                snprintf(out, cap, "no read of this vDrive in the VerityCount log");
            }
            break;
        default:
            break;
    }
}

static int rep_build_notable(EeUiAuditReport *r)
{
    const EeUiAudit *a = r->a;
    const EeAuditNotes *nt = &a->notes;
    char line[2800], n1[32], name[400];
    int cat_i, sev;
    uint32_t i;
    if (!a->have_notes)
    {
        static const char *const k_t[1] = {"Notable Events"};
        static const int k_w[1] = {400};
        static const int k_r[1] = {0};
        rep_columns(r, 1, k_t, k_w, k_r);
        rep_line(r, "The notable events could not be found (out of memory).");
        return 1;
    }
    /* summary */
    if (nt->per_category[EE_AUDIT_N_RESULTS_EARLY] > 0)
    {
        const EeAuditNote *first = NULL;
        const EeAuditCopy *c;
        const EeAuditEvent *e;
        char when[48], user[400];
        for (i = 0; i < nt->count && first == NULL; i++)
        {
            if (nt->notes[i].category == EE_AUDIT_N_RESULTS_EARLY)
            {
                first = &nt->notes[i];
            }
        }
        e = note_event(a, first, &c);
        snprintf(user, sizeof(user), "%s", EeAudit_Str(c, e->user));
        utf8_cut(user, 63);
        snprintf(
            line,
            sizeof(line),
            "RED FLAG: %u results report%s printed, saved to a file or exported before "
            "Election Day while ballots (not test decks%s) were loaded; the first at %s by %s. "
            "Ballots may be tabulated early (in a county of 100,000 or more, from %d days "
            "before Election Day), but results are not to be printed or released before "
            "Election Day.",
            nt->per_category[EE_AUDIT_N_RESULTS_EARLY],
            nt->per_category[EE_AUDIT_N_RESULTS_EARLY] == 1 ? " was" : "s were",
            is_hart(a) ? "; read into the official task open at the time" : "",
            time_text(e->ts, when, sizeof(when)),
            user,
            EE_AUDIT_EARLY_COUNT_DAYS);
        rep_line(r, line);
    }
    else if (a->el->election_date > 0)
    {
        rep_line(r,
                 "No results report was printed, saved to a file or exported before Election Day "
                 "while ballots (not test decks) were loaded.");
    }
    else
    {
        rep_line(r,
                 "The reports' headers give no election date, so no event is compared with "
                 "Election Day.");
    }
    for (sev = EE_AUDIT_SEV_REVIEW; sev >= EE_AUDIT_SEV_INFO; sev--)
    {
        int any = 0;
        snprintf(line,
                 sizeof(line),
                 "%s",
                 sev == EE_AUDIT_SEV_REVIEW ? "For review: " : "Information: ");
        for (cat_i = 0; cat_i < EE_AUDIT_N_COUNT; cat_i++)
        {
            if (EeAudit_NoteSeverity(cat_i) != sev || nt->per_category[cat_i] == 0)
            {
                continue;
            }
            if (any)
            {
                cat(line, sizeof(line), "; ");
            }
            cat(line, sizeof(line), utf8_into(EeAudit_NoteName(cat_i), name, sizeof(name)));
            cat(line, sizeof(line), " ");
            cat(line, sizeof(line), count_text((int64_t)nt->per_category[cat_i], n1, sizeof(n1)));
            any = 1;
        }
        if (any)
        {
            cat(line, sizeof(line), ".");
            rep_line(r, line);
        }
    }
    if (nt->other_events > 0)
    {
        char nm[600];
        snprintf(nm, sizeof(nm), "%s", nt->other_election != NULL ? nt->other_election : "");
        utf8_cut(nm, 159);
        snprintf(line,
                 sizeof(line),
                 "%s Election log events while %s was open (the database's earlier life as a copy "
                 "of that election) are not checked.",
                 count_text((int64_t)nt->other_events, n1, sizeof(n1)),
                 nm[0] != '\0' ? nm : "another election");
        rep_line(r, line);
    }
    rep_line(r,
             is_hart(a)
                 ? "A task is official unless its name holds a test word (Edit \xE2\x86\x92 "
                   "Options\xE2\x80\xA6). Double-click a category to list its events, and an event "
                   "to see it in the Events view."
                 : "The Admin log covers the whole system, so its deletes, restores and user "
                   "changes may concern other elections. Double-click a category to list its "
                   "events, and an event to see it in the Events view.");

    if (r->tab == EE_UI_AUDTAB_CATEGORIES)
    {
        static const char *const k_titles[6] =
            {"Severity", "Category", "Events", "First", "Last", "What It Means"};
        static const int k_widths[6] = {90, 280, 70, 150, 150, 560};
        static const int k_right[6] = {0, 0, 1, 0, 0, 0};
        rep_columns(r, 6, k_titles, k_widths, k_right);
        for (cat_i = 0; cat_i < EE_AUDIT_N_COUNT; cat_i++)
        {
            char cells[REP_MAX_COLS][REP_CELL];
            int64_t first = 0, last = 0;
            int any = 0;
            if (nt->per_category[cat_i] == 0)
            {
                continue;
            }
            for (i = 0; i < nt->count; i++)
            {
                if (nt->notes[i].category == cat_i)
                {
                    const EeAuditCopy *c;
                    int64_t ts = note_event(a, &nt->notes[i], &c)->ts;
                    first = !any || ts < first ? ts : first;
                    last = !any || ts > last ? ts : last;
                    any = 1;
                }
            }
            memset(cells, 0, sizeof(cells));
            snprintf(cells[0], REP_CELL, "%s", severity_name(EeAudit_NoteSeverity(cat_i)));
            utf8_into(EeAudit_NoteName(cat_i), cells[1], REP_CELL);
            count_text((int64_t)nt->per_category[cat_i], cells[2], REP_CELL);
            time_text(first, cells[3], REP_CELL);
            time_text(last, cells[4], REP_CELL);
            utf8_into(EeAudit_NoteMeaning(cat_i), cells[5], REP_CELL);
            rep_fit_cells(r, cells);
            if (!rep_add_row(r, severity_flags(EeAudit_NoteSeverity(cat_i)), cat_i, cells))
            {
                return 0;
            }
        }
        if (r->nrows == 0)
        {
            rep_line(r, "No notable events.");
        }
        return 1;
    }
    {
        static const char *const k_titles[7] =
            {"Severity", "Category", "Timestamp", "Log", "User Id", "Description", "Detail"};
        static const int k_widths[7] = {90, 240, 150, 90, 100, 440, 240};
        static const int k_right[7] = {0, 0, 0, 0, 0, 0, 0};
        uint32_t shown = 0;
        rep_columns(r, 7, k_titles, k_widths, k_right);
        for (cat_i = 0; cat_i < EE_AUDIT_N_COUNT; cat_i++)
        {
            if (r->cat_filter >= 0 && cat_i != r->cat_filter)
            {
                continue;
            }
            for (i = 0; i < nt->count; i++)
            {
                const EeAuditNote *n = &nt->notes[i];
                const EeAuditCopy *c;
                const EeAuditEvent *e;
                char cells[REP_MAX_COLS][REP_CELL];
                if (n->category != cat_i)
                {
                    continue;
                }
                e = note_event(a, n, &c);
                memset(cells, 0, sizeof(cells));
                snprintf(cells[0], REP_CELL, "%s", severity_name(EeAudit_NoteSeverity(cat_i)));
                utf8_into(EeAudit_NoteName(cat_i), cells[1], REP_CELL);
                time_text(e->ts, cells[2], REP_CELL);
                snprintf(cells[3], REP_CELL, "%s", log_name(n->log + 1));
                snprintf(cells[4], REP_CELL, "%s", EeAudit_Str(c, e->user));
                snprintf(cells[5], REP_CELL, "%s", EeAudit_Desc(c, e));
                note_detail(a, n, cells[6], REP_CELL);
                rep_fit_cells(r, cells);
                if (!rep_add_row(r,
                                 severity_flags(EeAudit_NoteSeverity(cat_i)),
                                 REP_KEY(n->log, n->event),
                                 cells))
                {
                    return 0;
                }
                shown++;
            }
        }
        count_text((int64_t)shown, n1, sizeof(n1));
        if (r->cat_filter >= 0)
        {
            snprintf(line,
                     sizeof(line),
                     "Showing %s: %s event%s (the Events tab chosen by hand shows all).",
                     utf8_into(EeAudit_NoteName(r->cat_filter), name, sizeof(name)),
                     n1,
                     shown == 1 ? "" : "s");
        }
        else
        {
            snprintf(line, sizeof(line), "Showing all %s notable events, most serious first.", n1);
        }
        rep_line(r, line);
    }
    return 1;
}

/* ---- Users and Workstations ---- */

#define USER_MAX_ITEMS 24

typedef struct UserSum
{
    const char *user;
    uint32_t events[EE_AUDIT_NLOGS];
    int64_t first, last;
    uint32_t first_log, first_event;
    const char *modules[USER_MAX_ITEMS];
    uint32_t nmodules;
    char stations[USER_MAX_ITEMS][40];
    uint32_t nstations;
} UserSum;

/* the workstation an event names ("... on WORKSTATION-11.", "from machine TCC12"), or 0
 * (Windows' Aud_Workstation) */
static int workstation(const char *d, char *out, size_t cap)
{
    const char *p = strstr(d, " from machine ");
    const char *best = NULL;
    size_t n = 0;
    if (p != NULL)
    {
        best = p + 14;
    }
    else
    {
        for (p = strstr(d, " on "); p != NULL; p = strstr(p + 1, " on "))
        {
            const char *q = p + 4;
            int digit = 0;
            size_t k = 0;
            while ((q[k] >= 'A' && q[k] <= 'Z') || (q[k] >= '0' && q[k] <= '9') || q[k] == '-' ||
                   q[k] == '_')
            {
                digit = digit || (q[k] >= '0' && q[k] <= '9') || q[k] == '-';
                k++;
            }
            if (k >= 3 && digit && (q[k] == '\0' || q[k] == '.' || q[k] == ' ' || q[k] == ','))
            {
                best = q;
            }
        }
    }
    if (best == NULL)
    {
        return 0;
    }
    while (best[n] != '\0' && best[n] != ' ' && best[n] != '.' && best[n] != ',' && n + 1 < cap)
    {
        n++;
    }
    memcpy(out, best, n);
    out[n] = '\0';
    return n > 0;
}

/* @p items joined with ", " into @p out */
static void join_items(const char *const *items, uint32_t n, char *out, size_t cap)
{
    uint32_t k;
    out[0] = '\0';
    for (k = 0; k < n; k++)
    {
        if (k > 0)
        {
            cat(out, cap, ", ");
        }
        cat(out, cap, items[k]);
    }
}

static int rep_build_users(EeUiAuditReport *r)
{
    static const char *const k_titles[8] = {"User Id",
                                            "Events",
                                            "Election Log",
                                            "Admin Log",
                                            "First",
                                            "Last",
                                            "Modules",
                                            "Workstations"};
    static const int k_widths[8] = {120, 80, 90, 80, 150, 150, 330, 230};
    static const int k_right[8] = {0, 1, 1, 1, 0, 0, 0, 0};
    /* Hart: one count per component log; the Device ID is the workstation */
    static const char *const k_hart_titles[9] = {"User",
                                                 "Events",
                                                 "VerityCount",
                                                 "VerityCentral",
                                                 "VerityData",
                                                 "VerityBuild",
                                                 "First",
                                                 "Last",
                                                 "Device IDs"};
    static const int k_hart_widths[9] = {120, 70, 90, 100, 90, 90, 150, 150, 300};
    static const int k_hart_right[9] = {0, 1, 1, 1, 1, 1, 0, 0, 0};
    const EeUiAudit *a = r->a;
    int hart = is_hart(a);
    UserSum *sums = NULL;
    uint32_t nsums = 0, cap = 0, i, k;
    int li;
    char all_stations[USER_MAX_ITEMS * 2][40];
    const char *all_ptrs[USER_MAX_ITEMS * 2];
    uint32_t nall = 0;
    char line[3000], list[2000];
    rep_columns(r,
                hart ? 9 : 8,
                hart ? k_hart_titles : k_titles,
                hart ? k_hart_widths : k_widths,
                hart ? k_hart_right : k_right);
    for (li = 0; li < EE_AUDIT_NLOGS; li++)
    {
        const EeAuditLog *log = log_of(a, li);
        for (i = log->nevents; i-- > 0;) /* oldest first */
        {
            const EeAuditCopy *c;
            const EeAuditEvent *e = EeAudit_MergedEvent(log, i, &c);
            const char *user = EeAudit_Str(c, e->user);
            const char *module = EeAudit_Str(c, e->module);
            char ws[40];
            UserSum *u = NULL;
            if (user[0] == '\0')
            {
                continue;
            }
            for (k = 0; k < nsums; k++)
            {
                if (strcmp(sums[k].user, user) == 0)
                {
                    u = &sums[k];
                    break;
                }
            }
            if (u == NULL)
            {
                if (nsums == cap)
                {
                    uint32_t nc = cap ? cap * 2 : 32;
                    UserSum *p = (UserSum *)realloc(sums, nc * sizeof(UserSum));
                    if (p == NULL)
                    {
                        free(sums);
                        return 0;
                    }
                    sums = p;
                    cap = nc;
                }
                u = &sums[nsums++];
                memset(u, 0, sizeof(*u));
                u->user = user;
                u->first = e->ts;
                u->first_log = (uint32_t)li;
                u->first_event = i;
                u->last = e->ts;
            }
            u->events[li]++;
            if (e->ts < u->first)
            {
                u->first = e->ts;
                u->first_log = (uint32_t)li;
                u->first_event = i;
            }
            u->last = e->ts > u->last ? e->ts : u->last;
            for (k = 0; k < u->nmodules && strcmp(u->modules[k], module) != 0; k++)
            {
            }
            if (k == u->nmodules && u->nmodules < USER_MAX_ITEMS && module[0] != '\0')
            {
                u->modules[u->nmodules++] = module;
            }
            if (workstation(EeAudit_Desc(c, e), ws, sizeof(ws)))
            {
                for (k = 0; k < u->nstations && strcmp(u->stations[k], ws) != 0; k++)
                {
                }
                if (k == u->nstations && u->nstations < USER_MAX_ITEMS)
                {
                    snprintf(u->stations[u->nstations++], 40, "%s", ws);
                }
                for (k = 0; k < nall && strcmp(all_stations[k], ws) != 0; k++)
                {
                }
                if (k == nall && nall < USER_MAX_ITEMS * 2)
                {
                    snprintf(all_stations[nall++], 40, "%s", ws);
                }
            }
        }
    }
    for (i = 0; i < nsums; i++)
    {
        const UserSum *u = &sums[i];
        const char *st[USER_MAX_ITEMS];
        char cells[REP_MAX_COLS][REP_CELL];
        memset(cells, 0, sizeof(cells));
        snprintf(cells[0], REP_CELL, "%s", u->user);
        if (hart)
        {
            count_text((int64_t)u->events[2] + u->events[3] + u->events[4] + u->events[5],
                       cells[1],
                       REP_CELL);
            count_text((int64_t)u->events[2], cells[2], REP_CELL);
            count_text((int64_t)u->events[3], cells[3], REP_CELL);
            count_text((int64_t)u->events[4], cells[4], REP_CELL);
            count_text((int64_t)u->events[5], cells[5], REP_CELL);
            time_text(u->first, cells[6], REP_CELL);
            time_text(u->last, cells[7], REP_CELL);
            join_items(u->modules, u->nmodules, cells[8], REP_CELL);
        }
        else
        {
            count_text((int64_t)u->events[0] + u->events[1], cells[1], REP_CELL);
            count_text((int64_t)u->events[0], cells[2], REP_CELL);
            count_text((int64_t)u->events[1], cells[3], REP_CELL);
            time_text(u->first, cells[4], REP_CELL);
            time_text(u->last, cells[5], REP_CELL);
            join_items(u->modules, u->nmodules, cells[6], REP_CELL);
            for (k = 0; k < u->nstations; k++)
            {
                st[k] = u->stations[k];
            }
            join_items(st, u->nstations, cells[7], REP_CELL);
        }
        if (!rep_add_row(r, 0, REP_KEY(u->first_log, u->first_event), cells))
        {
            free(sums);
            return 0;
        }
    }
    snprintf(line, sizeof(line), "%u user%s in these logs.", nsums, nsums == 1 ? "" : "s");
    if (nall > 0)
    {
        for (k = 0; k < nall; k++)
        {
            all_ptrs[k] = all_stations[k];
        }
        join_items(all_ptrs, nall, list, sizeof(list));
        cat(line, sizeof(line), " Workstations the events name: ");
        cat(line, sizeof(line), list);
        cat(line, sizeof(line), ".");
    }
    rep_line(r, line);
    rep_line(
        r,
        hart ? "Device IDs are the workstations the events were logged on. Double-click a user "
               "to see their first event in the Events view."
             : "A workstation is listed when an event names it (\"Load Results activated by ... "
               "on WORKSTATION-11\", \"from machine ...\"). Double-click a user to see their "
               "first event in the Events view.");
    free(sums);
    return 1;
}

/* ---- sorting (Windows' AudRep_Key, AudRep_SortCmp) ---- */

/* a number ("1,234", "12.5%") or a report time ("11/05/2024 09:25:36PM") as a sort key */
static int rep_key(const char *s, double *out)
{
    char digits[64];
    size_t n = 0;
    const char *p;
    unsigned mo, d, y, h, mi, sec;
    char ap[3] = "";
    if (sscanf(s, "%2u/%2u/%4u %2u:%2u:%2u%2s", &mo, &d, &y, &h, &mi, &sec, ap) == 7)
    {
        h %= 12;
        if (ap[0] == 'P')
        {
            h += 12;
        }
        *out = (double)EeAudit_MakeTime((int)y, (int)mo, (int)d, (int)h, (int)mi, (int)sec);
        return 1;
    }
    for (p = s; *p != '\0' && n + 1 < sizeof(digits); p++)
    {
        if (*p == ',')
        {
            continue;
        }
        if (!((*p >= '0' && *p <= '9') || *p == '.' || (*p == '-' && n == 0) ||
              (*p == '%' && p[1] == '\0')))
        {
            return 0;
        }
        if (*p != '%')
        {
            digits[n++] = *p;
        }
    }
    digits[n] = '\0';
    if (n == 0)
    {
        return 0;
    }
    *out = strtod(digits, NULL);
    return 1;
}

typedef struct RepSortCx
{
    const EeUiAuditReport *r;
    int col;
    int asc;
} RepSortCx;

static int rep_sort_cmp(void *ctx, const void *pa, const void *pb)
{
    const RepSortCx *sc = (const RepSortCx *)ctx;
    uint32_t a = *(const uint32_t *)pa, b = *(const uint32_t *)pb;
    int ta = (sc->r->flags[a] & EE_UI_AUDREP_TOTAL) != 0,
        tb = (sc->r->flags[b] & EE_UI_AUDREP_TOTAL) != 0;
    const char *x = rep_cell(sc->r, a, sc->col), *y = rep_cell(sc->r, b, sc->col);
    double kx, ky;
    int r;
    if (ta != tb)
    {
        return ta ? 1 : -1; /* totals stay last */
    }
    if (rep_key(x, &kx) && rep_key(y, &ky))
    {
        r = kx < ky ? -1 : (kx > ky ? 1 : 0);
    }
    else
    {
        r = _stricmp(x, y);
    }
    if (!sc->asc)
    {
        r = -r;
    }
    return r != 0 ? r : (a < b ? -1 : (a > b ? 1 : 0));
}

static void rep_sort(EeUiAuditReport *r)
{
    uint32_t i;
    for (i = 0; i < r->nrows; i++)
    {
        r->order[i] = i;
    }
    if (r->sort_col >= 0 && r->sort_col < r->ncols && r->nrows > 1)
    {
        RepSortCx sc;
        sc.r = r;
        sc.col = r->sort_col;
        sc.asc = r->sort_asc;
        qsort_s(r->order, r->nrows, sizeof(uint32_t), rep_sort_cmp, &sc);
    }
}

/* ---- the report's API ---- */

const char *EeUiAudit_ReportMenuText(int kind)
{
    switch (kind)
    {
        case EE_UI_AUDREP_COPIES:
            return "Copies Check\xE2\x80\xA6";
        case EE_UI_AUDREP_ACCT:
            return "Ballot Accounting\xE2\x80\xA6";
        case EE_UI_AUDREP_TIMELINE:
            return "L&A Testing Timeline\xE2\x80\xA6";
        case EE_UI_AUDREP_NOTABLE:
            return "Notable Events\xE2\x80\xA6";
        case EE_UI_AUDREP_USERS:
            return "Users and Workstations\xE2\x80\xA6";
        default:
            return "";
    }
}

const char *EeUiAudit_SelectSessionText(const EeUiAudit *a)
{
    return a != NULL && is_hart(a) ? "Select Task\xE2\x80\xA6" : "Select Session\xE2\x80\xA6";
}

int EeUiAudit_Session(const EeUiAudit *a)
{
    return a != NULL ? a->session : -1;
}

/* (Windows' Aud_SetSession; the window shows the new rows when its view is Ballot Batches, and
 * refreshes an open Ballot Accounting) */
int EeUiAudit_SetSession(EeUiAudit *a, int si)
{
    if (a == NULL || !a->have_acct || si < 0 || (uint32_t)si >= a->acct.nsessions ||
        si == a->session)
    {
        return 0;
    }
    a->session = si;
    if (a->view == EE_UI_AUDIT_BATCHES)
    {
        rebuild(a);
    }
    return 1;
}

long EeUiAudit_GotoReportEvent(EeUiAudit *a, long key, int *hidden)
{
    int li;
    if (hidden != NULL)
    {
        *hidden = 0;
    }
    if (a == NULL || key < 0)
    {
        return -1;
    }
    li = (int)(key % EE_AUDIT_NLOGS);
    if ((uint32_t)(key / EE_AUDIT_NLOGS) >= log_of(a, li)->nevents)
    {
        return -1;
    }
    return goto_log_event(a, li, (uint32_t)(key / EE_AUDIT_NLOGS), hidden);
}

int EeUiAuditReport_Refresh(EeUiAuditReport *r)
{
    int ok;
    if (r == NULL)
    {
        return 0;
    }
    rep_free_rows(r);
    r->summary.len = 0;
    if (r->summary.p != NULL)
    {
        r->summary.p[0] = '\0';
    }
    r->summary.failed = 0;
    r->ncols = 0;
    switch (r->kind)
    {
        case EE_UI_AUDREP_COPIES:
            ok = rep_build_copies(r);
            break;
        case EE_UI_AUDREP_TIMELINE:
            ok = rep_build_timeline(r);
            break;
        case EE_UI_AUDREP_NOTABLE:
            ok = rep_build_notable(r);
            break;
        case EE_UI_AUDREP_USERS:
            ok = rep_build_users(r);
            break;
        case EE_UI_AUDREP_RECON:
            ok = rep_build_recon(r);
            break;
        default:
            ok = rep_build_acct(r);
            break;
    }
    r->order = (uint32_t *)malloc(((size_t)r->nrows + 1) * sizeof(uint32_t));
    r->sort_col = -1; /* (as on Windows: built order again) */
    r->sort_asc = 1;
    if (!ok || r->order == NULL || r->summary.failed)
    {
        rep_free_rows(r);
        r->summary.len = 0;
        r->summary.failed = 0;
        cb_cat(&r->summary, "Out of memory.", 14);
        return 0;
    }
    rep_sort(r);
    return 1;
}

/* Windows' Aud_ElectionLabel: "Sample County — November 3, 2026 General Election (11/03/2026)",
 * the window's title without its " — Audit Logs" */
static void election_label(const EeUiAudit *a, char *out, size_t cap)
{
    const char *t = EeUiAudit_WindowTitle(a);
    size_t n = strlen(t);
    if (n >= 15 && strcmp(t + n - 15, " \xE2\x80\x94 Audit Logs") == 0)
    {
        n -= 15;
    }
    snprintf(out, cap, "%.*s", (int)n, t);
}

static EeUiAuditReport *rep_new(EeUiAudit *a, int kind, int tab)
{
    EeUiAuditReport *r;
    char label[700];
    if ((r = (EeUiAuditReport *)calloc(1, sizeof(EeUiAuditReport))) == NULL)
    {
        return NULL;
    }
    r->a = a;
    r->kind = kind;
    r->tab = tab >= 0 && (uint32_t)tab < EeUiAuditReport_Tabs(r) ? tab : 0;
    r->cat_filter = -1;
    /* "Copies Check - Sample County — November 3, 2026 General Election (11/03/2026)" */
    election_label(a, label, sizeof(label));
    snprintf(r->title, sizeof(r->title), "%s - %s", k_rep_titles[kind], label);
    EeUiAuditReport_Refresh(r);
    return r;
}

EeUiAuditReport *EeUiAudit_Report(EeUiAudit *a, int kind, int tab)
{
    if (a == NULL || kind < 0 || kind >= EE_UI_AUDREP_COUNT || kind == EE_UI_AUDREP_RECON)
    {
        return NULL; /* (Ballot Reconciliation: EeUiAudit_CheckBallotCounts) */
    }
    return rep_new(a, kind, tab);
}

void EeUiAuditReport_Free(EeUiAuditReport *r)
{
    if (r != NULL)
    {
        rep_free_rows(r);
        free(r->summary.p);
        free(r->recon);
        free(r->recon_summary);
        free(r);
    }
}

int EeUiAuditReport_Kind(const EeUiAuditReport *r)
{
    return r != NULL ? r->kind : -1;
}

const char *EeUiAuditReport_Title(const EeUiAuditReport *r)
{
    return r != NULL ? r->title : "";
}

int EeUiAuditReport_WindowWidth(const EeUiAuditReport *r)
{
    static const int k_widths[EE_UI_AUDREP_COUNT] = {1360, 1160, 1420, 1320, 1180, 1400};
    return r != NULL && r->kind >= 0 && r->kind < EE_UI_AUDREP_COUNT ? k_widths[r->kind] : 1200;
}

uint32_t EeUiAuditReport_Tabs(const EeUiAuditReport *r)
{
    if (r != NULL && r->kind == EE_UI_AUDREP_NOTABLE)
    {
        return 2;
    }
    if (r == NULL || r->kind != EE_UI_AUDREP_ACCT)
    {
        return 0;
    }
    return is_hart(r->a) ? 4 : 5;
}

const char *EeUiAuditReport_TabText(const EeUiAuditReport *r, uint32_t i)
{
    static const char *const k_tabs[5] = {"Sessions",
                                          "Poll Places",
                                          "Vote Types",
                                          "Media Clears",
                                          "Deleted Batches"};
    static const char *const k_hart_tabs[4] = {"Tasks",
                                               "Polling Places",
                                               "Vote Types",
                                               "Central Transfers"};
    static const char *const k_note_tabs[2] = {"Categories", "Events"};
    if (i >= EeUiAuditReport_Tabs(r))
    {
        return "";
    }
    if (r->kind == EE_UI_AUDREP_NOTABLE)
    {
        return k_note_tabs[i];
    }
    return is_hart(r->a) ? k_hart_tabs[i] : k_tabs[i];
}

int EeUiAuditReport_Tab(const EeUiAuditReport *r)
{
    return r != NULL ? r->tab : 0;
}

int EeUiAuditReport_SetTab(EeUiAuditReport *r, int tab)
{
    if (r == NULL || tab < 0 || (uint32_t)tab >= EeUiAuditReport_Tabs(r) || tab == r->tab)
    {
        return 0;
    }
    r->tab = tab;
    r->cat_filter = -1; /* (Windows: a tab chosen by hand shows every event) */
    EeUiAuditReport_Refresh(r);
    return 1;
}

/* (Windows' AudRep_ShowNotableEvents) */
int EeUiAuditReport_ShowCategory(EeUiAuditReport *r, int category)
{
    if (r == NULL || r->kind != EE_UI_AUDREP_NOTABLE || category < 0 ||
        category >= EE_AUDIT_N_COUNT)
    {
        return 0;
    }
    r->cat_filter = category;
    r->tab = EE_UI_AUDTAB_EVENTS;
    EeUiAuditReport_Refresh(r);
    return 1;
}

const char *EeUiAuditReport_Summary(const EeUiAuditReport *r)
{
    return r != NULL && r->summary.p != NULL ? r->summary.p : "";
}

uint32_t EeUiAuditReport_Columns(const EeUiAuditReport *r)
{
    return r != NULL ? (uint32_t)r->ncols : 0;
}

const char *EeUiAuditReport_ColumnTitle(const EeUiAuditReport *r, uint32_t col)
{
    return r != NULL && col < (uint32_t)r->ncols ? r->col_title[col] : "";
}

int EeUiAuditReport_ColumnWidth(const EeUiAuditReport *r, uint32_t col)
{
    return r != NULL && col < (uint32_t)r->ncols ? r->col_width[col] : 80;
}

int EeUiAuditReport_ColumnRight(const EeUiAuditReport *r, uint32_t col)
{
    return r != NULL && col < (uint32_t)r->ncols && col > 0 && r->col_right[col]; /* (as Windows) */
}

/* a column of times must fit one in the platform's font (Windows' widths fit its own) */
const char *EeUiAuditReport_ColumnFit(const EeUiAuditReport *r, uint32_t col)
{
    uint32_t i;
    if (r == NULL || col >= (uint32_t)r->ncols)
    {
        return NULL;
    }
    if (r->kind == EE_UI_AUDREP_RECON && (col == 0 || col == 4))
    {
        /* (Ballot Reconciliation: its longest measure, "Ballots: Election Day (lower bound)",
         * and status, "Lower bound not met", which Windows' 300 and 140 hold in its font) */
        const char *longest = NULL;
        for (i = 0; i < r->nrows; i++)
        {
            const char *c = rep_cell(r, i, (int)col);
            if (longest == NULL || strlen(c) > strlen(longest))
            {
                longest = c;
            }
        }
        return col == 4 ? recon_status_text(RS_BOUND_NOT_MET) : longest;
    }
    for (i = 0; i < r->nrows; i++)
    {
        const char *s = rep_cell(r, i, (int)col);
        unsigned mo, d, y, h, mi, sec;
        char ap[3];
        if (s[0] == '\0')
        {
            continue;
        }
        return sscanf(s, "%2u/%2u/%4u %2u:%2u:%2u%2s", &mo, &d, &y, &h, &mi, &sec, ap) == 7
                   ? "12/31/2026 12:59:59PM"
                   : NULL;
    }
    return NULL;
}

uint32_t EeUiAuditReport_Rows(const EeUiAuditReport *r)
{
    return r != NULL ? r->nrows : 0;
}

const char *EeUiAuditReport_Cell(const EeUiAuditReport *r, uint32_t row, uint32_t col)
{
    if (r == NULL || row >= r->nrows || col >= (uint32_t)r->ncols)
    {
        return "";
    }
    return rep_cell(r, r->order[row], (int)col);
}

int EeUiAuditReport_RowStyle(const EeUiAuditReport *r, uint32_t row)
{
    return r != NULL && row < r->nrows ? r->flags[r->order[row]] : 0;
}

/* (Windows: the same heading again turns the order around; a new one A to Z, numbers largest
 * first; totals stay last) */
void EeUiAuditReport_ClickHeading(EeUiAuditReport *r, uint32_t col)
{
    if (r == NULL || col >= (uint32_t)r->ncols || r->order == NULL)
    {
        return;
    }
    if ((int)col == r->sort_col)
    {
        r->sort_asc = !r->sort_asc;
    }
    else
    {
        r->sort_col = (int)col;
        r->sort_asc = !r->col_right[col];
    }
    rep_sort(r);
}

int EeUiAuditReport_SortColumn(const EeUiAuditReport *r, int *ascending)
{
    if (ascending != NULL)
    {
        *ascending = r != NULL ? r->sort_asc : 1;
    }
    return r != NULL ? r->sort_col : -1;
}

char *EeUiAuditReport_CopyText(const EeUiAuditReport *r, const uint32_t *rows, uint32_t n)
{
    CBuf b = {NULL, 0, 0, 0};
    uint32_t i;
    int c;
    if (r == NULL || rows == NULL)
    {
        return NULL;
    }
    for (i = 0; i < n; i++)
    {
        if (rows[i] >= r->nrows)
        {
            continue;
        }
        for (c = 0; c < r->ncols; c++)
        {
            const char *cell = rep_cell(r, r->order[rows[i]], c);
            cb_cat(&b, cell, strlen(cell));
            cb_cat(&b, c + 1 < r->ncols ? "\t" : "\r\n", c + 1 < r->ncols ? 1 : 2);
        }
    }
    if (b.failed || b.p == NULL)
    {
        free(b.p);
        return NULL;
    }
    return b.p;
}

/* (Windows' AudRep_RowSession) */
int EeUiAuditReport_RowSession(const EeUiAuditReport *r, uint32_t row)
{
    if (r == NULL || r->kind != EE_UI_AUDREP_ACCT || r->tab != EE_UI_AUDTAB_SESSIONS ||
        row >= r->nrows)
    {
        return -1;
    }
    return r->keys[r->order[row]];
}

/* (Windows' AudRep_RowEvent: the Timeline's, the Users report's, Notable Events' Events tab's and
 * the Deleted Batches tab's rows) */
long EeUiAuditReport_RowEvent(const EeUiAuditReport *r, uint32_t row)
{
    int events = r != NULL && (r->kind == EE_UI_AUDREP_TIMELINE || r->kind == EE_UI_AUDREP_USERS ||
                               (r->kind == EE_UI_AUDREP_NOTABLE && r->tab == EE_UI_AUDTAB_EVENTS) ||
                               (r->kind == EE_UI_AUDREP_ACCT && r->tab == EE_UI_AUDTAB_DELETED));
    if (!events || row >= r->nrows)
    {
        return -1;
    }
    return r->keys[r->order[row]];
}

/* (Windows' AudRep_RowCategory) */
int EeUiAuditReport_RowCategory(const EeUiAuditReport *r, uint32_t row)
{
    if (r == NULL || r->kind != EE_UI_AUDREP_NOTABLE || r->tab != EE_UI_AUDTAB_CATEGORIES ||
        row >= r->nrows)
    {
        return -1;
    }
    return r->keys[r->order[row]];
}

const char *EeUiAuditReport_RowAction(const EeUiAuditReport *r, uint32_t row, int *enabled)
{
    int si = EeUiAuditReport_RowSession(r, row);
    if (enabled != NULL)
    {
        *enabled = 1;
    }
    if (si >= 0)
    {
        if (enabled != NULL)
        {
            *enabled = si != r->a->session; /* (Windows grays the session shown) */
        }
        return r->a->acct.hart ? "Use This Task" : "Use This Session";
    }
    if (EeUiAuditReport_RowCategory(r, row) >= 0)
    {
        return "Show Its Events";
    }
    return EeUiAuditReport_RowEvent(r, row) >= 0 ? "Go to Event" : NULL;
}

/* -------------------------------------------------------------------------- */
/* Export (Windows' File > Export..., the right-click Export Selected...,     */
/* App_ExportAudit, and the reports' Export Selected... / Export All...,      */
/* AudRep_Export through App_ExportReportModel; App_WriteExportUtf8)          */
/* -------------------------------------------------------------------------- */

static void set_msg(char *err, size_t errcap, const char *msg)
{
    if (err != NULL && errcap > 0)
    {
        StringCchCopyA(err, errcap, msg);
    }
}

/* a field, quoted when it holds the delimiter, a quote or a line break (Windows'
 * Utf8Export_AppendFieldW) */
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

/* the export's bytes to @p path_utf8, a UTF-8 BOM first, with Windows' messages
 * (App_WriteExportUtf8); 0 on failure */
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

/* the first copy's file name without its extension (Windows' AuditWindow.base_name,
 * App_BaseNameNoExt) */
static void base_name(const EeUiAudit *a, char *out, size_t cap)
{
    const char *path = a != NULL && a->path != NULL ? a->path : "", *leaf = path, *p, *dot = NULL;
    size_t n;
    for (p = path; *p != '\0'; p++)
    {
        if (*p == '/' || *p == '\\')
        {
            leaf = p + 1;
        }
    }
    for (p = leaf; *p != '\0'; p++)
    {
        if (*p == '.')
        {
            dot = p;
        }
    }
    n = dot != NULL ? (size_t)(dot - leaf) : strlen(leaf);
    if (n >= cap)
    {
        n = cap - 1;
    }
    memcpy(out, leaf, n);
    out[n] = '\0';
}

static int g_export_layout = EE_UI_AUDIT_EXPORT_VIEW; /* (Windows' s_reload: this run's last) */

int EeUiAudit_ExportLayout(void)
{
    return g_export_layout;
}

void EeUiAudit_SetExportLayout(int layout)
{
    g_export_layout =
        layout == EE_UI_AUDIT_EXPORT_RELOAD ? EE_UI_AUDIT_EXPORT_RELOAD : EE_UI_AUDIT_EXPORT_VIEW;
}

int EeUiAudit_ExportAsks(const EeUiAudit *a)
{
    return a != NULL && a->view == EE_UI_AUDIT_EVENTS;
}

/* (the reloadable export: the Events view's every row, not a selection) */
static int export_reloads(const EeUiAudit *a, int layout, int selection)
{
    return layout == EE_UI_AUDIT_EXPORT_RELOAD && !selection && EeUiAudit_ExportAsks(a);
}

void EeUiAudit_ExportName(const EeUiAudit *a, int layout, int selection, char *out, size_t cap)
{
    char base[600];
    if (out == NULL || cap == 0)
    {
        return;
    }
    base_name(a, base, sizeof(base));
    snprintf(out,
             cap,
             "%s-%s%s.csv",
             base,
             selection ? "Selected_" : (a != NULL && a->filt_active ? "Filtered_" : ""),
             a != NULL && a->view == EE_UI_AUDIT_BATCHES
                 ? "Ballot_Batches"
                 : (export_reloads(a, layout, selection) ? "Events_Reloadable" : "Events"));
}

long EeUiAudit_Export(const EeUiAudit *a,
                      const char *path_utf8,
                      int layout,
                      const uint32_t *rows,
                      uint32_t n,
                      char delim,
                      char *err,
                      size_t errcap)
{
    CBuf b = {NULL, 0, 0, 0};
    char cell[4096], session[600];
    uint32_t i, count, wrote = 0;
    int c, batches;
    set_msg(err, errcap, "");
    if (a == NULL || path_utf8 == NULL)
    {
        return -1;
    }
    delim = delim == '\t' ? '\t' : ',';
    batches = a->view == EE_UI_AUDIT_BATCHES;
    if (export_reloads(a, layout, rows != NULL))
    {
        /* every column, in printed order whatever the sort (EeAudit_FormatExportUtf8) */
        AudRow *ord = (AudRow *)malloc(((size_t)a->nrows + 1) * sizeof(AudRow));
        EeAuditExportRow *ex =
            (EeAuditExportRow *)malloc(((size_t)a->nrows + 1) * sizeof(EeAuditExportRow));
        char *buf = NULL;
        size_t len = 0;
        BOOL ok = ord != NULL && ex != NULL;
        if (ok)
        {
            memcpy(ord, a->rows, (size_t)a->nrows * sizeof(AudRow));
            qsort(ord, a->nrows, sizeof(AudRow), seq_cmp);
            for (i = 0; i < a->nrows; i++)
            {
                ex[i].log = ord[i].log;
                ex[i].index = ord[i].idx;
            }
            ok = EeAudit_FormatExportUtf8(a->el,
                                          a->show_copy_log,
                                          a->show_copy,
                                          ex,
                                          a->nrows,
                                          delim,
                                          &buf,
                                          &len);
        }
        free(ord);
        free(ex);
        if (!ok)
        {
            free(buf);
            set_msg(err, errcap, "Out of memory building the export.");
            return -1;
        }
        if (!write_export(path_utf8, buf != NULL ? buf : "", len, err, errcap))
        {
            free(buf);
            return -1;
        }
        free(buf);
        return (long)a->nrows;
    }
    /* the displayed view: the columns shown, the rows given (or all, in the order shown); the
     * Ballot Batches view adds its session (Windows' Aud_SessionLabel) */
    session[0] = '\0';
    if (batches && a->have_acct && a->session >= 0 && (uint32_t)a->session < a->acct.nsessions)
    {
        session_label(a, (uint32_t)a->session, session, sizeof(session));
    }
    for (c = 0; c < a->ncols; c++)
    {
        if (c > 0)
        {
            cb_cat(&b, &delim, 1);
        }
        export_field(&b, EeUiAudit_ColumnTitle(a, (uint32_t)c), delim);
    }
    if (batches)
    {
        cb_cat(&b, &delim, 1);
        export_field(&b, a->acct.hart ? "Task" : "Session", delim);
    }
    cb_cat(&b, "\r\n", 2);
    count = rows != NULL ? n : a->nrows;
    for (i = 0; i < count; i++)
    {
        uint32_t row = rows != NULL ? rows[i] : i;
        if (row >= a->nrows)
        {
            continue;
        }
        for (c = 0; c < a->ncols; c++)
        {
            if (c > 0)
            {
                cb_cat(&b, &delim, 1);
            }
            export_field(&b, EeUiAudit_Cell(a, row, (uint32_t)c, cell, sizeof(cell)), delim);
        }
        if (batches)
        {
            cb_cat(&b, &delim, 1);
            export_field(&b, session, delim);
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

void EeUiAuditReport_ExportName(const EeUiAuditReport *r, int selection, char *out, size_t cap)
{
    char base[600];
    const char *tab = r != NULL && EeUiAuditReport_Tabs(r) > 0
                          ? EeUiAuditReport_TabText(r, (uint32_t)r->tab)
                          : "";
    size_t start;
    char *p;
    if (out == NULL || cap == 0)
    {
        return;
    }
    base_name(r != NULL ? r->a : NULL, base, sizeof(base));
    snprintf(out,
             cap,
             "%s-%s%s%s%s",
             base,
             selection ? "Selected_" : "",
             r != NULL && r->kind >= 0 && r->kind < EE_UI_AUDREP_COUNT ? k_rep_titles[r->kind]
                                                                       : "Report",
             tab[0] != '\0' ? "-" : "",
             tab);
    /* (after the file's name, Windows' "_" for a space and "&") */
    start = strlen(base) < strlen(out) ? strlen(base) : strlen(out);
    for (p = out + start; *p != '\0'; p++)
    {
        if (*p == ' ' || *p == '&')
        {
            *p = '_';
        }
    }
    cat(out, cap, ".csv");
}

long EeUiAuditReport_Export(const EeUiAuditReport *r,
                            const char *path_utf8,
                            const uint32_t *rows,
                            uint32_t n,
                            char delim,
                            char *err,
                            size_t errcap)
{
    CBuf b = {NULL, 0, 0, 0};
    uint32_t i, count, wrote = 0;
    int c;
    set_msg(err, errcap, "");
    if (r == NULL || path_utf8 == NULL)
    {
        return -1;
    }
    delim = delim == '\t' ? '\t' : ',';
    for (c = 0; c < r->ncols; c++)
    {
        if (c > 0)
        {
            cb_cat(&b, &delim, 1);
        }
        export_field(&b, r->col_title[c], delim);
    }
    cb_cat(&b, "\r\n", 2);
    count = rows != NULL ? n : r->nrows;
    for (i = 0; i < count; i++)
    {
        uint32_t row = rows != NULL ? rows[i] : i;
        if (row >= r->nrows)
        {
            continue;
        }
        for (c = 0; c < r->ncols; c++)
        {
            if (c > 0)
            {
                cb_cat(&b, &delim, 1);
            }
            export_field(&b, rep_cell(r, r->order[row], c), delim);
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

/* -------------------------------------------------------------------------- */
/* Options (Windows' Edit > Options..., "Audit Log Options": AudOptionsDlgProc, */
/* App_ShowAuditOptions, Aud_Recount)                                         */
/* -------------------------------------------------------------------------- */

#define WORDS_UNITS 127 /* (Windows' box holds 127 characters) */

const char *EeUiAudit_DefaultTestWords(void)
{
    static char words[EE_UI_AUDIT_WORDS_CAP];
    if (words[0] == '\0')
    {
        utf8_into(EeAudit_DefaultTestTaskWords(), words, sizeof(words));
    }
    return words;
}

/* the words as the engine takes them ("" for its built-in list) */
static void apply_words(const char *words)
{
    wchar_t *w = wide_of(words != NULL ? words : "");
    EeAudit_SetTestTaskWords(w != NULL ? w : L"");
    free(w);
}

void EeUiAuditOptions_Load(EeUiAuditOptions *out)
{
    EeSettings s;
    if (out == NULL)
    {
        return;
    }
    EeSettings_Load(&s); /* (the defaults for any value never saved) */
    out->zoom_percent = EeUiOptions_ClampZoom(s.zoom_percent);
    utf8_into(s.audit_test_words, out->test_words, sizeof(out->test_words));
}

int EeUiAuditOptions_Save(const EeUiAuditOptions *in)
{
    EeSettings s;
    wchar_t *w;
    if (in == NULL)
    {
        return 0;
    }
    EeSettings_Load(&s); /* (the settings other windows keep stay as they are) */
    s.zoom_percent = EeUiOptions_ClampZoom(in->zoom_percent);
    w = wide_of(in->test_words);
    StringCchCopyW(s.audit_test_words, ARRAYSIZE(s.audit_test_words), w != NULL ? w : L"");
    free(w);
    EeUiAuditOptions_Use(in); /* (Windows' EeAudit_SetTestTaskWords on OK) */
    return EeSettings_Save(&s) ? 1 : 0;
}

void EeUiAuditOptions_Use(const EeUiAuditOptions *o)
{
    if (o != NULL)
    {
        apply_words(o->test_words);
    }
}

const char *EeUiAuditOptions_WordsText(const EeUiAuditOptions *o)
{
    return o != NULL && o->test_words[0] != '\0' ? o->test_words : EeUiAudit_DefaultTestWords();
}

void EeUiAuditOptions_SetWords(EeUiAuditOptions *o, const char *typed)
{
    if (o == NULL)
    {
        return;
    }
    snprintf(o->test_words, sizeof(o->test_words), "%s", typed != NULL ? typed : "");
    utf8_cut(o->test_words, WORDS_UNITS);
    if (strcmp(o->test_words, EeUiAudit_DefaultTestWords()) == 0)
    {
        o->test_words[0] = '\0'; /* (the built-in list, kept as it changes: Windows) */
    }
}

int EeUiAudit_Recount(EeUiAudit *a)
{
    if (a == NULL || !is_hart(a))
    {
        return 0; /* (only Hart tasks are named; Windows counts an ES&S election as it was) */
    }
    if (a->have_notes)
    {
        EeAudit_FreeNotes(&a->notes);
    }
    EeAudit_FreeTimeline(&a->tl);
    memset(&a->tl, 0, sizeof(a->tl));
    if (a->have_acct)
    {
        EeAudit_FreeAccounting(&a->acct);
    }
    memset(&a->acct, 0, sizeof(a->acct));
    a->have_acct = EeAudit_ElectionAccounting(a->el, &a->acct) ? 1 : 0;
    a->session = default_session(a);
    a->have_notes = EeAudit_Notable(a->el, &a->notes) ? 1 : 0;
    a->have_tl = a->have_acct && EeAudit_Timeline(a->el, &a->acct, &a->tl) ? 1 : 0;
    rebuild(a);
    return 1;
}

/* -------------------------------------------------------------------------- */
/* Compare: Check Ballot Counts and the Ballot Reconciliation report          */
/* (Windows' App_RunBallotRecon, Aud_BuildReconSnapshot, AudRep_BuildRecon)   */
/* -------------------------------------------------------------------------- */

#define ARROW    "\xE2\x86\x92" /* → */
#define ELLIPSIS "\xE2\x80\xA6" /* … */

/* a row of a reconciliation (Windows' AudReconRow: the figures of the check) */
struct ReconRow
{
    char measure[200];
    int64_t ems;   /* EE_RES_UNKNOWN when the audit log has no such figure */
    int64_t other; /* EE_RES_UNKNOWN when the other window does not report it */
    int status;    /* RS_* */
    char note[440];
};

static const char *recon_status_text(int st)
{
    switch (st)
    {
        case RS_MATCH:
            return "Match";
        case RS_DIFFERS:
            return "Differs";
        case RS_BOUND_MET:
            return "Lower bound met";
        case RS_BOUND_NOT_MET:
            return "Lower bound not met";
        case RS_NOT_REPORTED:
            return "Not reported";
        default:
            return "";
    }
}

/* (Windows' AudRep_BuildRecon: the report from its figures) */
static int rep_build_recon(EeUiAuditReport *r)
{
    static const char *const k_titles[6] =
        {"Measure", "Audit Log (EMS)", "Other Window", "Difference", "Status", "Note"};
    static const int k_widths[6] = {300, 130, 130, 100, 140, 520};
    static const int k_right[6] = {0, 1, 1, 1, 0, 0};
    const char *titles[6];
    char cells[REP_MAX_COLS][REP_CELL];
    uint32_t i;
    memcpy(titles, k_titles, sizeof(titles));
    titles[2] = r->other_title;
    rep_columns(r, 6, titles, k_widths, k_right);
    for (i = 0; i < r->nrecon; i++)
    {
        const struct ReconRow *x = &r->recon[i];
        uint8_t fl = 0;
        memset(cells, 0, sizeof(cells));
        snprintf(cells[0], REP_CELL, "%s", x->measure);
        if (x->ems != EE_RES_UNKNOWN)
        {
            count_text(x->ems, cells[1], REP_CELL);
        }
        if (x->other != EE_RES_UNKNOWN)
        {
            count_text(x->other, cells[2], REP_CELL);
        }
        else if (x->status == RS_NOT_REPORTED)
        {
            snprintf(cells[2], REP_CELL, "not reported");
        }
        if (x->ems != EE_RES_UNKNOWN && x->other != EE_RES_UNKNOWN)
        {
            int64_t d = x->ems - x->other;
            char n[32];
            count_text(d < 0 ? -d : d, n, sizeof(n));
            /* (Windows' "+" or its minus sign, U+2212) */
            snprintf(cells[3], REP_CELL, "%s%s", d > 0 ? "+" : d < 0 ? "\xE2\x88\x92" : "", n);
        }
        snprintf(cells[4], REP_CELL, "%s", recon_status_text(x->status));
        snprintf(cells[5], REP_CELL, "%s", x->note);
        if (x->status == RS_DIFFERS || x->status == RS_BOUND_NOT_MET)
        {
            fl = EE_UI_AUDREP_RED;
        }
        else if (x->status == RS_INFO || x->status == RS_NOT_REPORTED)
        {
            fl = EE_UI_AUDREP_GREY;
        }
        else if (i == 0)
        {
            fl = EE_UI_AUDREP_BOLD;
        }
        rep_fit_cells(r, cells);
        if (!rep_add_row(r, fl, -1, cells))
        {
            return 0;
        }
    }
    if (r->recon_summary != NULL)
    {
        cb_cat(&r->summary, r->recon_summary, strlen(r->recon_summary));
    }
    return 1;
}

/* a row of the figures; 0 when out of memory */
static int recon_add(struct ReconRow **rows,
                     uint32_t *n,
                     const char *measure,
                     int64_t ems,
                     int64_t other,
                     int status,
                     const char *note)
{
    struct ReconRow *p =
        (struct ReconRow *)realloc(*rows, ((size_t)*n + 1) * sizeof(struct ReconRow));
    if (p == NULL)
    {
        return 0;
    }
    *rows = p;
    p = &p[(*n)++];
    snprintf(p->measure, sizeof(p->measure), "%s", measure);
    p->ems = ems;
    p->other = other;
    p->status = status;
    snprintf(p->note, sizeof(p->note), "%s", note != NULL ? note : "");
    return 1;
}

/* the audit vote type (EE_AUDIT_VT_*) a results vote type's name points to (Windows'
 * Aud_ResultsVoteType) */
static int results_vote_type(const wchar_t *name)
{
    char u8[160];
    if (name == NULL)
    {
        return EE_AUDIT_VT_OTHER;
    }
    utf8_into(name, u8, sizeof(u8));
    return u8[0] != '\0' ? EeAudit_VoteTypeOf(u8) : EE_AUDIT_VT_OTHER;
}

/* For audit vote type @p a: the most votes any Vote-For-1 contest got in the results' vote types
 * that map to it (every ballot of that type that held the contest cast at most one), and that
 * contest's title; -1 when no contest has vote-type detail (Windows' Aud_ResultsVtBound) */
static int64_t results_vt_bound(const EeResults *res,
                                const int *vt_map,
                                int a,
                                const wchar_t **title)
{
    int64_t best = -1;
    uint32_t ci;
    uint32_t nvt = EE_RESULTS_NVT(res);
    *title = NULL;
    if (res->nvt == 0)
    {
        return -1;
    }
    for (ci = 0; ci < res->ncontests; ci++)
    {
        const EeResultsContest *ct = &res->contests[ci];
        int64_t sum = 0;
        uint32_t k, p, v;
        if (ct->vote_for != 1 || ct->counts == NULL || ct->npre == 0)
        {
            continue;
        }
        for (k = 0; k < ct->nchoices; k++)
        {
            for (p = 0; p < ct->npre; p++)
            {
                for (v = 0; v < res->nvt; v++)
                {
                    if (vt_map[v] == a)
                    {
                        sum += ct->counts[((size_t)k * ct->npre + p) * nvt + v];
                    }
                }
            }
        }
        if (sum > best)
        {
            best = sum;
            *title = ct->title;
        }
    }
    return best;
}

static void recon_line(CBuf *b, const char *line)
{
    if (b->len > 0)
    {
        cb_cat(b, "\n", 1);
    }
    cb_cat(b, line, strlen(line));
}

/* "The EMS has 12 more ballots than the CVR." */
static void recon_verdict(CBuf *b, int64_t d, const char *than)
{
    char n[32], line[200];
    count_text(d < 0 ? -d : d, n, sizeof(n));
    snprintf(line,
             sizeof(line),
             "The EMS has %s %s ballot%s than %s.",
             n,
             d > 0 ? "more" : "fewer",
             (d == 1 || d == -1) ? "" : "s",
             than);
    recon_line(b, line);
}

/* the CVR side (Windows' Aud_BuildReconSnapshot with a CVR window) */
static int recon_cvr(const EeAuditSession *s,
                     const EeCvrCardCounts *cc,
                     int filtered,
                     struct ReconRow **rows,
                     uint32_t *n,
                     CBuf *sum)
{
    char line[900], n1[32], n2[32], note[400];
    const char *how =
        cc->method == EE_CVR_CARDS_SHEET_COLUMN
            ? "the rows its Sheet Number / Card column numbers 1"
        : cc->method == EE_CVR_CARDS_PAGE_ONE
            ? "its first cards: rows with a top-of-ballot contest (President, U.S. Senator, "
              "Governor), or with most of their ballot style's common contests"
            : "one row per ballot";
    count_text((int64_t)cc->rows, n1, sizeof(n1));
    count_text((int64_t)cc->ballots, n2, sizeof(n2));
    snprintf(line,
             sizeof(line),
             "Cast vote records: %s rows; %s ballots, counted as %s.%s",
             n1,
             n2,
             how,
             filtered ? " The CVR window's filter is not applied: every row is counted." : "");
    recon_line(sum, line);
    if (!recon_add(rows,
                   n,
                   "Ballots",
                   s->ballots,
                   (int64_t)cc->ballots,
                   s->ballots == (int64_t)cc->ballots ? RS_MATCH : RS_DIFFERS,
                   cc->continuation > 0 ? "the CVR's first cards (ballots), not its rows"
                                        : "one CVR row per ballot"))
    {
        return 0;
    }
    count_text((int64_t)cc->continuation, n1, sizeof(n1));
    if (cc->continuation > 0)
    {
        snprintf(note,
                 sizeof(note),
                 "rows = ballots + %s continuation sheets (second and later cards)",
                 n1);
    }
    else
    {
        snprintf(note, sizeof(note), "each row is a ballot");
    }
    if (!recon_add(rows,
                   n,
                   "CVR rows (ballot sheets)",
                   EE_RES_UNKNOWN,
                   (int64_t)cc->rows,
                   RS_INFO,
                   note) ||
        !recon_add(rows,
                   n,
                   "Continuation sheets",
                   EE_RES_UNKNOWN,
                   (int64_t)cc->continuation,
                   RS_INFO,
                   "second and later cards of multi-card ballots"))
    {
        return 0;
    }
    if (s->ballots == (int64_t)cc->ballots)
    {
        recon_line(sum, "The EMS ballots and the CVR ballots match.");
    }
    else
    {
        recon_verdict(sum, s->ballots - (int64_t)cc->ballots, "the CVR");
    }
    return 1;
}

/* the results side (Windows' Aud_BuildReconSnapshot with a results window) */
static int recon_results(const EeUiAudit *a,
                         const EeAuditSession *s,
                         const EeResults *res,
                         int filtered,
                         struct ReconRow **rows,
                         uint32_t *n,
                         CBuf *sum)
{
    int vt_map[64];
    uint32_t v;
    int k, bounds = 0, exact_vt = res->ballots_vt != NULL && res->nvt > 0;
    char line[900], n1[32], note[440], measure[200], name[160], title[600];
    for (v = 0; v < res->nvt && v < 64; v++)
    {
        vt_map[v] = results_vote_type(res->vote_types[v]);
    }
    if (res->ballots_total != EE_RES_UNKNOWN)
    {
        count_text(res->ballots_total, n1, sizeof(n1));
        snprintf(line, sizeof(line), "Election results: ballots cast %s.", n1);
    }
    else
    {
        snprintf(line, sizeof(line), "Election results: the files do not report ballots cast.");
    }
    if (filtered)
    {
        cat(line,
            sizeof(line),
            " The results window's filter is not applied: the county totals are used.");
    }
    recon_line(sum, line);
    if (!recon_add(rows,
                   n,
                   "Ballots cast",
                   s->ballots,
                   res->ballots_total,
                   res->ballots_total == EE_RES_UNKNOWN ? RS_NOT_REPORTED
                   : res->ballots_total == s->ballots   ? RS_MATCH
                                                        : RS_DIFFERS,
                   "the results' ballots cast"))
    {
        return 0;
    }
    if (a->acct.hart)
    {
        /* a central count vDrive names no polling place and holds mail, provisional and other
         * ballots */
        recon_line(sum,
                   "Hart vDrive reads give no reliable vote type (a central count vDrive names no "
                   "polling place), so only the totals are compared.");
    }
    for (k = 1; !a->acct.hart && k <= EE_AUDIT_VT_COUNT && res->nvt > 0 && res->nvt <= 64; k++)
    {
        int vt = k % EE_AUDIT_VT_COUNT; /* early, Election Day, mail, provisional, then other */
        int64_t ems = s->ballots_vt[vt];
        int mapped = 0;
        for (v = 0; v < res->nvt; v++)
        {
            mapped = mapped || vt_map[v] == vt;
        }
        if (!mapped && ems == 0)
        {
            continue;
        }
        utf8_into(EeAudit_VoteTypeName(vt), name, sizeof(name));
        if (exact_vt)
        {
            int64_t total = 0;
            int unknown = !mapped;
            for (v = 0; v < res->nvt; v++)
            {
                if (vt_map[v] == vt)
                {
                    unknown = unknown || res->ballots_vt[v] == EE_RES_UNKNOWN;
                    total += res->ballots_vt[v] == EE_RES_UNKNOWN ? 0 : res->ballots_vt[v];
                }
            }
            snprintf(measure, sizeof(measure), "Ballots cast: %s", name);
            if (!recon_add(rows,
                           n,
                           measure,
                           ems,
                           unknown ? EE_RES_UNKNOWN : total,
                           unknown        ? RS_NOT_REPORTED
                           : total == ems ? RS_MATCH
                                          : RS_DIFFERS,
                           "EMS vote type from the batches' poll place names"))
            {
                return 0;
            }
        }
        else
        {
            const wchar_t *wt = NULL;
            int64_t bound = mapped ? results_vt_bound(res, vt_map, vt, &wt) : -1;
            snprintf(measure, sizeof(measure), "Ballots: %s (lower bound)", name);
            if (bound < 0)
            {
                if (!recon_add(rows,
                               n,
                               measure,
                               ems,
                               EE_RES_UNKNOWN,
                               RS_NOT_REPORTED,
                               "no results vote type points to it"))
                {
                    return 0;
                }
                continue;
            }
            utf8_into(wt, title, sizeof(title));
            utf8_cut(title, 120); /* (Windows' "%.120s") */
            snprintf(note,
                     sizeof(note),
                     "votes in \"%.360s\" (Vote For 1) of this vote type",
                     title);
            bounds = 1;
            if (!recon_add(rows,
                           n,
                           measure,
                           ems,
                           bound,
                           ems >= bound ? RS_BOUND_MET : RS_BOUND_NOT_MET,
                           note))
            {
                return 0;
            }
        }
    }
    if (bounds)
    {
        recon_line(sum,
                   "The results give votes by vote type but not ballots, so each vote type is a "
                   "lower bound: the EMS ballots of that type must be at least the votes of the "
                   "Vote-For-1 contest with the most votes of that type. EMS vote types come from "
                   "the batches' poll place names, results vote types from their names.");
    }
    if (res->ballots_total != EE_RES_UNKNOWN)
    {
        if (res->ballots_total == s->ballots)
        {
            recon_line(sum, "The EMS ballots and the results' ballots cast match.");
        }
        else
        {
            recon_verdict(sum, s->ballots - res->ballots_total, "the results report");
        }
    }
    return 1;
}

/* the figures of a check (Windows' Aud_BuildReconSnapshot): the audit log's lines, then the
 * CVR's or the results' */
static int recon_snapshot(const EeUiAudit *a,
                          const EeUiCvr *cvr,
                          const EeUiResults *res,
                          struct ReconRow **rows,
                          uint32_t *n,
                          CBuf *sum)
{
    const EeAuditSession *s = &a->acct.sessions[a->session];
    const EeAuditLog *alog = log_of(a, a->acct.log);
    const EeResults *er = res != NULL ? EeUiResults_Res(res) : NULL;
    char line[1200], n1[32], n2[32];
    count_text(s->ballots, n1, sizeof(n1));
    count_text((int64_t)s->counted, n2, sizeof(n2));
    if (a->acct.hart)
    {
        snprintf(line,
                 sizeof(line),
                 "Audit log: task %d of %u, %s (%s): %s ballots on %s vDrives read into "
                 "VerityCount (each read's Ballot count). Reports " ARROW " Select Task" ELLIPSIS
                 " picks another task.",
                 a->session + 1,
                 a->acct.nsessions,
                 s->name != NULL ? s->name : "",
                 session_kind(a, (uint32_t)a->session),
                 n1,
                 n2);
    }
    else
    {
        snprintf(
            line,
            sizeof(line),
            "Audit log: Session %d of %u (%s): %s ballots in %s batches still loaded into the "
            "EMS at its end (each commit's Number of Ballots: ballots, not sheets). Reports " ARROW
            " Select Session" ELLIPSIS " picks another session.",
            a->session + 1,
            a->acct.nsessions,
            session_kind(a, (uint32_t)a->session),
            n1,
            n2);
    }
    recon_line(sum, line);
    if (alog->ncopies > 0 && alog->nevents > 0)
    {
        /* a log printed before the last ballots were loaded (a final canvass) lacks them */
        const EeAuditCopy *last = &alog->copies[alog->ncopies - 1];
        const EeAuditCopy *c = NULL;
        char printed[48] = "(print time unknown)", newest[48];
        if (last->printed != 0)
        {
            time_text(last->printed, printed, sizeof(printed));
        }
        time_text(EeAudit_MergedEvent(alog, 0, &c)->ts, newest, sizeof(newest));
        snprintf(line,
                 sizeof(line),
                 "The %s log's last copy was printed %s; its newest event is at %s. A log printed "
                 "before the last ballots were loaded (a final canvass) does not show them.",
                 log_name(alog->kind),
                 printed,
                 newest);
        if (er != NULL && er->timestamp != NULL && er->timestamp[0] != L'\0')
        {
            char ts[400];
            utf8_into(er->timestamp, ts, sizeof(ts));
            utf8_cut(ts, 80); /* (Windows' "%.80s") */
            cat(line, sizeof(line), " The results file's timestamp: ");
            cat(line, sizeof(line), ts);
            cat(line, sizeof(line), ".");
        }
        recon_line(sum, line);
    }
    if (cvr != NULL)
    {
        return recon_cvr(s, EeUiCvr_Cards(cvr), EeUiCvr_IsFiltered(cvr), rows, n, sum);
    }
    return recon_results(a, s, er, EeUiResults_IsFiltered(res), rows, n, sum);
}

void EeUiAudit_CheckMenuLabel(const char *window_title, char *out, size_t cap)
{
    char title[1024];
    if (out == NULL || cap == 0)
    {
        return;
    }
    if (window_title == NULL)
    {
        snprintf(out, cap, "(open a CVR or results window to check ballot counts)");
        return;
    }
    snprintf(title, sizeof(title), "%s", window_title);
    utf8_cut(title, 200); /* (Windows' "%.200s") */
    snprintf(out, cap, "Check Ballot Counts with %s", title);
}

int EeUiAudit_CheckBallotCounts(EeUiAudit *a,
                                const EeUiCvr *cvr,
                                const EeUiResults *res,
                                const char *other_title,
                                EeUiAuditReport **report,
                                char *err,
                                size_t errcap)
{
    struct ReconRow *rows = NULL;
    uint32_t n = 0;
    CBuf sum = {NULL, 0, 0, 0};
    EeUiAuditReport *r;
    char label[700], other[1024];
    set_msg(err, errcap, "");
    if (a == NULL || report == NULL || (cvr == NULL) == (res == NULL))
    {
        return 0;
    }
    if (!a->have_acct || a->session < 0 || (uint32_t)a->session >= a->acct.nsessions)
    {
        set_msg(err,
                errcap,
                "The audit log window has no ballots to compare (no ballot batches or vDrive "
                "reads).");
        return 0;
    }
    if (!recon_snapshot(a, cvr, res, &rows, &n, &sum) || sum.failed || sum.p == NULL ||
        (r = *report != NULL ? *report : rep_new(a, EE_UI_AUDREP_RECON, 0)) == NULL)
    {
        free(rows);
        free(sum.p);
        set_msg(err, errcap, "Out of memory.");
        return 0;
    }
    free(r->recon);
    free(r->recon_summary);
    r->recon = rows;
    r->nrecon = n;
    r->recon_summary = sum.p;
    snprintf(r->other_title, sizeof(r->other_title), "%s", cvr != NULL ? "CVR" : "Results");
    snprintf(other, sizeof(other), "%s", other_title != NULL ? other_title : "");
    utf8_cut(other, 240); /* (Windows' "%.240s") */
    election_label(a, label, sizeof(label));
    snprintf(r->title,
             sizeof(r->title),
             "Ballot Reconciliation - %.699s with %.720s",
             label,
             other);
    EeUiAuditReport_Refresh(r);
    *report = r;
    return 1;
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

/* a report as its window shows it: title, tabs, the summary, columns, rows with their looks
 * and actions */
static void st_report_show(const EeUiAuditReport *r, uint32_t rows)
{
    uint32_t c, i, n = EeUiAuditReport_Tabs(r);
    const char *p = EeUiAuditReport_Summary(r);
    printf("report: \"%s\", %d wide, %u rows\n",
           EeUiAuditReport_Title(r),
           EeUiAuditReport_WindowWidth(r),
           EeUiAuditReport_Rows(r));
    if (n > 0)
    {
        printf("tabs:");
        for (i = 0; i < n; i++)
        {
            printf(" %s%s",
                   EeUiAuditReport_TabText(r, i),
                   (int)i == EeUiAuditReport_Tab(r) ? " (shown)" : "");
        }
        printf("\n");
    }
    while (*p != '\0')
    {
        size_t len = strcspn(p, "\n");
        printf("summary: %.*s\n", (int)len, p);
        p += len + (p[len] == '\n');
    }
    printf("columns:");
    for (c = 0; c < EeUiAuditReport_Columns(r); c++)
    {
        const char *fit = EeUiAuditReport_ColumnFit(r, c);
        printf(" %s (%d%s%s%s)",
               EeUiAuditReport_ColumnTitle(r, c),
               EeUiAuditReport_ColumnWidth(r, c),
               EeUiAuditReport_ColumnRight(r, c) ? ", right" : "",
               fit != NULL ? ", fit " : "",
               fit != NULL ? fit : "");
    }
    printf("\n");
    for (i = 0; i < EeUiAuditReport_Rows(r) && i < rows; i++)
    {
        int st = EeUiAuditReport_RowStyle(r, i), on = 0;
        const char *act = EeUiAuditReport_RowAction(r, i, &on);
        printf("  [%u]", i);
        for (c = 0; c < EeUiAuditReport_Columns(r); c++)
        {
            printf(" %s |", EeUiAuditReport_Cell(r, i, c));
        }
        printf("%s%s%s%s",
               st & EE_UI_AUDREP_BOLD ? " [bold]" : "",
               st & EE_UI_AUDREP_GREY ? " [grey]" : "",
               st & EE_UI_AUDREP_RED ? " [red]" : "",
               st & EE_UI_AUDREP_TOTAL ? " [total]" : "");
        if (act != NULL)
        {
            printf(" {%s%s}", act, on ? "" : ", grayed");
        }
        printf("\n");
    }
}

static void st_report_sort(EeUiAuditReport *r, uint32_t col, uint32_t rows)
{
    int asc = 1;
    uint32_t i;
    EeUiAuditReport_ClickHeading(r, col);
    EeUiAuditReport_SortColumn(r, &asc);
    printf("report sort by %s (%s):",
           EeUiAuditReport_ColumnTitle(r, col),
           asc ? "ascending" : "descending");
    for (i = 0; i < EeUiAuditReport_Rows(r) && i < rows; i++)
    {
        printf(" %s |", EeUiAuditReport_Cell(r, i, col));
    }
    printf("\n");
}

/* a report row's Go to Event, and the event it shows */
static void st_report_goto(EeUiAudit *a, const EeUiAuditReport *r, uint32_t row)
{
    int hidden = 0;
    long at;
    if (row >= EeUiAuditReport_Rows(r))
    {
        return;
    }
    at = EeUiAudit_GotoReportEvent(a, EeUiAuditReport_RowEvent(r, row), &hidden);
    printf("report go to event: row %ld%s, view %s\n",
           at,
           hidden ? " (hidden by the filter)" : "",
           EeUiAudit_View(a) == EE_UI_AUDIT_EVENTS ? "Events" : "batches");
    if (at >= 0)
    {
        printf("selection (row %ld): %s\n", at, EeUiAudit_SelectionText(a, at));
    }
}

/* Reports: Copies Check, Ballot Accounting's tabs, Use This Session, the L&A Testing Timeline,
 * Notable Events' tabs and Show Its Events, Users and Workstations, and their Go to Event */
static void st_reports(EeUiAudit *a, uint32_t rows)
{
    EeUiAuditReport *r;
    uint32_t t, i, sel[2] = {0, 1};
    char *copy;
    double t0;
    printf("-- reports --\n");
    printf("reports menu: %s | %s | %s | %s | %s | %s (%s)\n",
           EeUiAudit_ReportMenuText(EE_UI_AUDREP_COPIES),
           EeUiAudit_ReportMenuText(EE_UI_AUDREP_ACCT),
           EeUiAudit_ReportMenuText(EE_UI_AUDREP_TIMELINE),
           EeUiAudit_ReportMenuText(EE_UI_AUDREP_NOTABLE),
           EeUiAudit_ReportMenuText(EE_UI_AUDREP_USERS),
           EeUiAudit_SelectSessionText(a),
           EeUiAudit_HasBatches(a) ? "offered" : "grayed");
    t0 = st_now();
    r = EeUiAudit_Report(a, EE_UI_AUDREP_COPIES, 0);
    fprintf(stderr, "report Copies Check: %.3f s\n", st_now() - t0);
    if (r != NULL)
    {
        st_report_show(r, rows);
        st_report_sort(r, 7, rows); /* (Events: most first) */
        copy = EeUiAuditReport_CopyText(r, sel, 2);
        printf("report copy: %s", copy != NULL ? copy : "(nothing)\n");
        free(copy);
        EeUiAuditReport_Free(r);
    }
    t0 = st_now();
    r = EeUiAudit_Report(a, EE_UI_AUDREP_ACCT, EE_UI_AUDTAB_SESSIONS);
    fprintf(stderr, "report Ballot Accounting: %.3f s\n", st_now() - t0);
    if (r != NULL)
    {
        for (t = 0; t < EeUiAuditReport_Tabs(r); t++)
        {
            EeUiAuditReport_SetTab(r, (int)t);
            st_report_show(r, rows);
        }
        EeUiAuditReport_SetTab(r, EE_UI_AUDTAB_PLACES);
        st_report_sort(r, 3, rows); /* (Ballots: most first, the total last) */
        EeUiAuditReport_SetTab(r, EE_UI_AUDTAB_SESSIONS);
        for (i = 0; i < EeUiAuditReport_Rows(r); i++)
        {
            int si = EeUiAuditReport_RowSession(r, i);
            if (si >= 0 && si != EeUiAudit_Session(a))
            {
                EeUiAudit_SetView(a, EE_UI_AUDIT_BATCHES);
                printf("use this session (row %u): %d\n", i, EeUiAudit_SetSession(a, si));
                EeUiAuditReport_Refresh(r);
                st_report_show(r, rows);
                printf("%s: %s\n", EeUiAudit_BatchesMenuText(a), EeUiAudit_StatusText(a));
                printf("rows: %u\n", EeUiAudit_Rows(a));
                break;
            }
        }
        EeUiAudit_SetSession(a, a->acct.election_session >= 0 ? a->acct.election_session : 0);
        EeUiAudit_SetView(a, EE_UI_AUDIT_EVENTS);
        EeUiAuditReport_Free(r);
    }
    t0 = st_now();
    r = EeUiAudit_Report(a, EE_UI_AUDREP_TIMELINE, 0);
    fprintf(stderr, "report L&A Testing Timeline: %.3f s\n", st_now() - t0);
    if (r != NULL)
    {
        st_report_show(r, rows);
        st_report_sort(r, 2, rows); /* (Kind: A to Z) */
        st_report_goto(a, r, EeUiAuditReport_Rows(r) - 1);
        EeUiAuditReport_Free(r);
    }
    t0 = st_now();
    r = EeUiAudit_Report(a, EE_UI_AUDREP_NOTABLE, EE_UI_AUDTAB_CATEGORIES);
    fprintf(stderr, "report Notable Events: %.3f s\n", st_now() - t0);
    if (r != NULL)
    {
        st_report_show(r, rows);
        st_report_sort(r, 2, rows); /* (Events: most first) */
        if (EeUiAuditReport_Rows(r) > 0)
        {
            int c = EeUiAuditReport_RowCategory(r, 0);
            printf("show its events (row 0): %d\n", EeUiAuditReport_ShowCategory(r, c));
            st_report_show(r, rows);
            st_report_goto(a, r, 0);
        }
        printf("events tab by hand: %d\n", EeUiAuditReport_SetTab(r, EE_UI_AUDTAB_EVENTS));
        EeUiAuditReport_SetTab(r, EE_UI_AUDTAB_CATEGORIES);
        printf("events tab by hand: %d\n", EeUiAuditReport_SetTab(r, EE_UI_AUDTAB_EVENTS));
        st_report_show(r, rows);
        EeUiAuditReport_Free(r);
    }
    t0 = st_now();
    r = EeUiAudit_Report(a, EE_UI_AUDREP_USERS, 0);
    fprintf(stderr, "report Users and Workstations: %.3f s\n", st_now() - t0);
    if (r != NULL)
    {
        st_report_show(r, rows);
        st_report_sort(r, 1, rows); /* (Events: most first) */
        st_report_goto(a, r, 0);
        EeUiAuditReport_Free(r);
    }
}

/* a file an export wrote: its size, byte order mark, lines (each ending in CR LF?) and the first
 * @p max of them */
static void st_file(const char *what, const char *path, uint32_t max)
{
    FILE *f = fopen(path, "rb");
    char *buf = NULL;
    long len = 0, i, start;
    uint32_t lines = 0, shown = 0;
    int crlf = 1, bom;
    if (f != NULL && fseek(f, 0, SEEK_END) == 0 && (len = ftell(f)) >= 0 &&
        fseek(f, 0, SEEK_SET) == 0)
    {
        buf = (char *)malloc((size_t)len + 1);
        if (buf != NULL && fread(buf, 1, (size_t)len, f) != (size_t)len)
        {
            free(buf);
            buf = NULL;
        }
    }
    if (f != NULL)
    {
        fclose(f);
    }
    if (buf == NULL)
    {
        printf("%s: not written\n", what);
        return;
    }
    buf[len] = '\0';
    bom = len >= 3 && (unsigned char)buf[0] == 0xEF && (unsigned char)buf[1] == 0xBB &&
          (unsigned char)buf[2] == 0xBF;
    for (i = 0; i < len; i++)
    {
        if (buf[i] == '\n')
        {
            lines++;
            crlf = crlf && i > 0 && buf[i - 1] == '\r';
        }
    }
    printf("%s: %ld bytes, %s, %u lines, %s\n",
           what,
           len,
           bom ? "a byte order mark" : "no byte order mark",
           lines,
           crlf ? "CR LF" : "not all CR LF");
    for (start = bom ? 3 : 0, i = start; i < len && shown < max; i++)
    {
        if (buf[i] == '\n')
        {
            long end = i > start && buf[i - 1] == '\r' ? i - 1 : i;
            printf("  | %.*s\n", (int)(end - start), buf + start);
            shown++;
            start = i + 1;
        }
    }
    free(buf);
}

/* the rows of every column, as Copy gives them (to compare a window with its export loaded back) */
static char *st_all_rows(const EeUiAudit *a)
{
    uint32_t i, n = EeUiAudit_Rows(a);
    uint32_t *all = (uint32_t *)malloc(((size_t)n + 1) * sizeof(uint32_t));
    char *text;
    if (all == NULL)
    {
        return NULL;
    }
    for (i = 0; i < n; i++)
    {
        all[i] = i;
    }
    text = EeUiAudit_CopyText(a, all, n);
    free(all);
    return text;
}

/* the reloadable export at @p path opened again as audit logs: its status line and rows, and
 * (@p same) whether they are @p a's */
static void st_reload(const EeUiAudit *a, const char *path, int same)
{
    EeUiAudit **els = NULL;
    uint32_t nels = 0, i;
    char err[600];
    const char *paths[1];
    double t0 = st_now();
    paths[0] = path;
    if (EeUiAudit_Load(paths, 1, NULL, NULL, NULL, &els, &nels, err, sizeof(err)) != EE_UI_AUDIT_OK)
    {
        printf("loaded back: %s\n", err);
        return;
    }
    fprintf(stderr, "loaded back: %.3f s\n", st_now() - t0);
    printf("loaded back: %u election%s\n", nels, nels == 1 ? "" : "s");
    if (nels > 0)
    {
        char *mine = same ? st_all_rows(a) : NULL, *back = same ? st_all_rows(els[0]) : NULL;
        printf("loaded back: %s\n", EeUiAudit_StatusText(els[0]));
        printf("loaded back: \"%s\", %u rows%s%s\n",
               EeUiAudit_WindowTitle(els[0]),
               EeUiAudit_Rows(els[0]),
               same ? ", the same rows: " : "",
               !same ? ""
                     : (mine != NULL && back != NULL && strcmp(mine, back) == 0 ? "yes" : "no"));
        free(mine);
        free(back);
    }
    for (i = 0; i < nels; i++)
    {
        EeUiAudit_Free(els[i]);
    }
    free(els);
}

/* File > Export... (both layouts, a selection, a sort, a filter, one copy, the Ballot Batches
 * view), the reports' Export All... and Export Selected..., a folder that is not there; then the
 * Options' test words */
static void st_export(EeUiAudit *a)
{
    static const char *const k_layouts[2] = {"Displayed view", "Reloadable"};
    char path[300], tsv[300], name[700], err[300];
    uint32_t sel[2] = {0, 1};
    EeUiAuditReport *r;
    EeUiAuditOptions o;
    EeUiRule rule;
    long wrote;
    int k;
    double t0;
    printf("-- export --\n");
    StringCchPrintfA(path, sizeof(path), "/tmp/ee_aud_selftest_%ld.csv", (long)getpid());
    StringCchPrintfA(tsv, sizeof(tsv), "/tmp/ee_aud_selftest_%ld.tsv", (long)getpid());
    EeUiAudit_SetView(a, EE_UI_AUDIT_EVENTS);
    EeUiAudit_ShowLog(a, 0);
    EeUiAudit_ShowCopy(a, -1);
    EeUiAudit_ResetView(a);
    printf("export asks the layout: %s; first %s\n",
           EeUiAudit_ExportAsks(a) ? "yes" : "no",
           k_layouts[EeUiAudit_ExportLayout()]);
    for (k = 0; k < 2; k++)
    {
        EeUiAudit_ExportName(a, k, 0, name, sizeof(name));
        printf("export name (%s): %s\n", k_layouts[k], name);
        EeUiAudit_ExportName(a, k, 1, name, sizeof(name));
        printf("export selected name (%s): %s\n", k_layouts[k], name);
    }
    t0 = st_now();
    wrote = EeUiAudit_Export(a, path, EE_UI_AUDIT_EXPORT_VIEW, NULL, 0, ',', err, sizeof(err));
    fprintf(stderr, "export (Displayed view): %.3f s\n", st_now() - t0);
    printf("export (Displayed view): %ld rows%s%s\n", wrote, err[0] != '\0' ? ": " : "", err);
    st_file("file", path, 3);
    wrote = EeUiAudit_Export(a, tsv, EE_UI_AUDIT_EXPORT_VIEW, sel, 2, '\t', err, sizeof(err));
    printf("export selected (rows 0, 1, TSV): %ld rows%s%s\n",
           wrote,
           err[0] != '\0' ? ": " : "",
           err);
    st_file("file", tsv, 3);
    st_sort(a, "Event");
    wrote = EeUiAudit_Export(a, path, EE_UI_AUDIT_EXPORT_VIEW, NULL, 0, ',', err, sizeof(err));
    printf("export sorted (Displayed view): %ld rows\n", wrote);
    st_file("file", path, 3);
    t0 = st_now();
    wrote = EeUiAudit_Export(a, path, EE_UI_AUDIT_EXPORT_RELOAD, NULL, 0, ',', err, sizeof(err));
    fprintf(stderr, "export (Reloadable): %.3f s\n", st_now() - t0);
    printf("export sorted (Reloadable): %ld events%s%s\n", wrote, err[0] != '\0' ? ": " : "", err);
    st_file("file", path, 3);
    EeUiAudit_ResetView(a);
    st_reload(a, path, 1);
    if (EeUiAudit_ParseRule("Event=Warning", &rule))
    {
        rule.exclude = 0;
        EeUiAudit_SetRules(a, &rule, 1);
        EeUiAudit_ExportName(a, EE_UI_AUDIT_EXPORT_RELOAD, 0, name, sizeof(name));
        printf("filtered export name: %s\n", name);
        wrote =
            EeUiAudit_Export(a, tsv, EE_UI_AUDIT_EXPORT_RELOAD, NULL, 0, '\t', err, sizeof(err));
        printf("export filtered (Reloadable, TSV): %ld events\n", wrote);
        st_file("file", tsv, 0);
        st_reload(a, tsv, 0); /* (one log: no Log column) */
        EeUiAudit_SetRules(a, NULL, 0);
    }
    if (EeUiAudit_CopyItems(a) > 0)
    {
        char label[800];
        EeUiAudit_ShowCopy(a, 0);
        EeUiAudit_CopyItemText(a, 0, label, sizeof(label));
        wrote =
            EeUiAudit_Export(a, path, EE_UI_AUDIT_EXPORT_RELOAD, NULL, 0, ',', err, sizeof(err));
        printf("export %s (Reloadable): %ld events\n", label, wrote);
        st_file("file", path, 0);
        st_reload(a, path, 0);
        EeUiAudit_ShowCopy(a, -1);
    }
    if (EeUiAudit_SetView(a, EE_UI_AUDIT_BATCHES))
    {
        printf("%s: export asks the layout: %s\n",
               EeUiAudit_BatchesMenuText(a),
               EeUiAudit_ExportAsks(a) ? "yes" : "no");
        EeUiAudit_ExportName(a, EE_UI_AUDIT_EXPORT_RELOAD, 0, name, sizeof(name));
        printf("export name: %s\n", name);
        wrote =
            EeUiAudit_Export(a, path, EE_UI_AUDIT_EXPORT_RELOAD, NULL, 0, ',', err, sizeof(err));
        printf("export %s: %ld rows\n", EeUiAudit_BatchesMenuText(a), wrote);
        st_file("file", path, 2);
        EeUiAudit_SetView(a, EE_UI_AUDIT_EVENTS);
    }
    for (k = 0; k < EE_UI_AUDREP_COUNT; k++)
    {
        int tab = k == EE_UI_AUDREP_ACCT ? EE_UI_AUDTAB_PLACES
                                         : (k == EE_UI_AUDREP_NOTABLE ? EE_UI_AUDTAB_EVENTS : 0);
        r = EeUiAudit_Report(a, k, tab);
        if (r == NULL)
        {
            continue;
        }
        EeUiAuditReport_ExportName(r, 0, name, sizeof(name));
        printf("report export name: %s\n", name);
        EeUiAuditReport_ExportName(r, 1, name, sizeof(name));
        printf("report export selected name: %s\n", name);
        wrote = EeUiAuditReport_Export(r, path, NULL, 0, ',', err, sizeof(err));
        printf("report export all: %ld rows%s%s\n", wrote, err[0] != '\0' ? ": " : "", err);
        st_file("file", path, 2);
        if (k == EE_UI_AUDREP_ACCT)
        {
            st_report_sort(r, 3, 0); /* (Ballots: most first, the total last) */
            wrote = EeUiAuditReport_Export(r, tsv, sel, 1, '\t', err, sizeof(err));
            printf("report export selected (row 0, TSV): %ld rows\n", wrote);
            st_file("file", tsv, 2);
        }
        EeUiAuditReport_Free(r);
    }
    remove(path);
    remove(tsv);
    wrote = EeUiAudit_Export(a,
                             "/nonexistent-ee-folder/x.csv",
                             EE_UI_AUDIT_EXPORT_VIEW,
                             NULL,
                             0,
                             ',',
                             err,
                             sizeof(err));
    printf("export into a folder that is not there: %ld %s\n", wrote, err);

    printf("-- options --\n");
    printf("test words built in: %s\n", EeUiAudit_DefaultTestWords());
    memset(&o, 0, sizeof(o));
    o.zoom_percent = 100;
    printf("words box (none saved): %s\n", EeUiAuditOptions_WordsText(&o));
    EeUiAuditOptions_SetWords(&o, EeUiAudit_DefaultTestWords());
    printf("the built-in list typed: \"%s\"\n", o.test_words);
    EeUiAuditOptions_SetWords(&o, "LAT, Mock Election");
    printf("words typed: \"%s\", box %s\n", o.test_words, EeUiAuditOptions_WordsText(&o));
    {
        char longer[400];
        memset(longer, 'x', 300);
        longer[300] = '\0';
        EeUiAuditOptions_SetWords(&o, longer);
        printf("300 letters typed: %u kept\n", (unsigned)strlen(o.test_words));
    }
    printf("count again (%s): %d\n", EeUiAudit_IsHart(a) ? "Hart" : "ES&S", EeUiAudit_Recount(a));
    printf("status: %s\n", EeUiAudit_StatusText(a));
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
    st_reports(a, rows);
    st_export(a);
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

/* ---- --selftest-check-counts ---- */

/* one Check Ballot Counts into @p *r, and the report */
static int st_check(EeUiAudit *a,
                    EeUiAuditReport **r,
                    const EeUiCvr *cvr,
                    const EeUiResults *res,
                    const char *title,
                    uint32_t rows)
{
    char err[300];
    const EeUiAuditReport *was = *r;
    int ok = EeUiAudit_CheckBallotCounts(a, cvr, res, title, r, err, sizeof(err));
    printf("check ballot counts with \"%s\": %s%s%s\n",
           title,
           ok ? "ok" : "failed: ",
           ok ? "" : err,
           ok && was != NULL ? (was == *r ? ", the same report" : ", a new report") : "");
    if (ok)
    {
        st_report_show(*r, rows);
    }
    return ok;
}

/* the summary's lines that hold @p text */
static void st_summary_lines(const EeUiAuditReport *r, const char *what, const char *text)
{
    const char *p = EeUiAuditReport_Summary(r);
    while (*p != '\0')
    {
        size_t len = strcspn(p, "\n");
        char line[2000];
        snprintf(line, sizeof(line), "%.*s", (int)len, p);
        if (strstr(line, text) != NULL)
        {
            printf("%s: %s\n", what, line);
        }
        p += len + (p[len] == '\n');
    }
}

/* (the self-test's words: the audit files, then "results <file>" and "cvr <file>" pairs) */
static int st_check_counts(const char *const *audit_utf8,
                           uint32_t naudit,
                           const char *const *results_utf8,
                           uint32_t nresults,
                           const char *const *cvr_utf8,
                           uint32_t ncvr)
{
    EeUiAudit **els = NULL, *a;
    EeUiResults **res = NULL;
    EeUiCvr *cvr = NULL;
    EeUiAuditReport *r = NULL;
    EeUiRule rule;
    uint32_t nels = 0, i, k;
    char err[600], label[1200], path[256], name[700], value[512];
    const char *paths[1];
    long wrote;
    if (EeUiAudit_Load(audit_utf8,
                       naudit,
                       st_progress,
                       NULL,
                       NULL,
                       &els,
                       &nels,
                       err,
                       sizeof(err)) != EE_UI_AUDIT_OK ||
        nels == 0)
    {
        printf("audit: load failed: %s\n", err);
        free(els);
        return 1;
    }
    a = els[0];
    for (i = 1; i < nels; i++)
    {
        EeUiAudit_Free(els[i]);
    }
    free(els);
    res = (EeUiResults **)calloc(nresults + 1, sizeof(EeUiResults *));
    for (i = 0; res != NULL && i < nresults; i++)
    {
        EeUiResults **out = NULL;
        uint32_t nout = 0;
        paths[0] = results_utf8[i];
        if (EeUiResults_Load(paths, 1, NULL, NULL, NULL, &out, &nout, err, sizeof(err)) !=
                EE_UI_RESULTS_OK ||
            nout == 0)
        {
            printf("results: load failed: %s\n", err);
            free(out);
            continue;
        }
        res[i] = out[0];
        for (k = 1; k < nout; k++)
        {
            EeUiResults_Free(out[k]);
        }
        free(out);
    }
    if (ncvr > 0 &&
        EeUiCvr_Load(cvr_utf8, ncvr, NULL, NULL, NULL, &cvr, err, sizeof(err)) != EE_UI_CVR_OK)
    {
        printf("cvr: load failed: %s\n", err);
        cvr = NULL;
    }
    printf("audit: \"%s\"\n", EeUiAudit_WindowTitle(a));
    printf("status: %s\n", EeUiAudit_StatusText(a));
    /* the Compare menus: the audit window's, and its item in the CVR and results windows' */
    printf("audit window's compare menu:");
    for (i = 0; res != NULL && i < nresults; i++)
    {
        if (res[i] != NULL)
        {
            EeUiAudit_CheckMenuLabel(EeUiResults_WindowTitle(res[i]), label, sizeof(label));
            printf(" %s |", label);
        }
    }
    if (cvr != NULL)
    {
        EeUiAudit_CheckMenuLabel(EeUiCvr_WindowTitle(cvr), label, sizeof(label));
        printf(" %s |", label);
    }
    EeUiAudit_CheckMenuLabel(NULL, label, sizeof(label));
    printf(" none: %s\n", label);
    EeUiAudit_CheckMenuLabel(EeUiAudit_WindowTitle(a), label, sizeof(label));
    printf("cvr and results windows' compare menus: %s\n", label);
    EeUiResults_CompareMenuLabel(NULL, label, sizeof(label));
    printf("results window, none: %s\n", label);
    EeUiResults_CompareMenuLabelCvr(NULL, label, sizeof(label));
    printf("cvr window, none: %s\n", label);
    /* each window checked, into one report (Windows keeps one per audit window) */
    for (i = 0; res != NULL && i < nresults; i++)
    {
        if (res[i] != NULL)
        {
            st_check(a, &r, NULL, res[i], EeUiResults_WindowTitle(res[i]), 20);
        }
    }
    if (cvr != NULL)
    {
        st_check(a, &r, cvr, NULL, EeUiCvr_WindowTitle(cvr), 20);
    }
    if (r == NULL)
    {
        printf("no report\n");
    }
    else
    {
        uint32_t row = 0;
        char *copy;
        int was = EeUiAudit_Session(a);
        st_report_sort(r, 4, 20); /* (Status) */
        st_report_sort(r, 3, 20); /* (Difference: Windows' minus sign is text, sorted as such) */
        st_report_sort(r, 3, 20);
        EeUiAuditReport_ExportName(r, 0, name, sizeof(name));
        printf("report export name: %s\n", name);
        EeUiAuditReport_ExportName(r, 1, name, sizeof(name));
        printf("report export selected name: %s\n", name);
        snprintf(path, sizeof(path), "/tmp/ee_aud_check_selftest_%ld.csv", (long)getpid());
        wrote = EeUiAuditReport_Export(r, path, NULL, 0, ',', err, sizeof(err));
        printf("report export all: %ld rows%s%s\n", wrote, err[0] != '\0' ? ": " : "", err);
        st_file("file", path, 8);
        remove(path);
        copy = EeUiAuditReport_CopyText(r, &row, 1);
        printf("copy row 0: %s", copy != NULL ? copy : "(none)\n");
        free(copy);
        printf("row 0 action: %s\n",
               EeUiAuditReport_RowAction(r, 0, NULL) != NULL ? EeUiAuditReport_RowAction(r, 0, NULL)
                                                             : "(none)");
        /* another session: the report keeps its figures until checked again */
        if (EeUiAudit_SetSession(a, 0))
        {
            EeUiAuditReport_Refresh(r);
            printf("session 1 chosen, refreshed: %s | %s | %s |\n",
                   EeUiAuditReport_Cell(r, 0, 0),
                   EeUiAuditReport_Cell(r, 0, 1),
                   EeUiAuditReport_Cell(r, 0, 4));
            if (cvr != NULL)
            {
                st_check(a, &r, cvr, NULL, EeUiCvr_WindowTitle(cvr), 3);
            }
            else if (res != NULL && nresults > 0 && res[0] != NULL)
            {
                st_check(a, &r, NULL, res[0], EeUiResults_WindowTitle(res[0]), 3);
            }
            EeUiAudit_SetSession(a, was);
        }
    }
    /* the other windows filtered: their filters are left out, and the summary says so */
    if (cvr != NULL && EeUiCvr_Columns(cvr) > 1 && EeUiCvr_Rows(cvr) > 0)
    {
        memset(&rule, 0, sizeof(rule));
        rule.column = 1;
        rule.relation = EE_UI_REL_IS;
        rule.enabled = 1;
        snprintf(rule.value,
                 sizeof(rule.value),
                 "%s",
                 EeUiCvr_Cell(cvr, 0, 1, value, sizeof(value)));
        EeUiCvr_SetRules(cvr, &rule, 1);
        if (EeUiAudit_CheckBallotCounts(a, cvr, NULL, "filtered CVR", &r, err, sizeof(err)))
        {
            printf("filtered cvr: %s | %s |\n",
                   EeUiAuditReport_Cell(r, 0, 2),
                   EeUiAuditReport_Cell(r, 0, 4));
            st_summary_lines(r, "filtered cvr summary", "filter");
        }
        EeUiCvr_SetRules(cvr, NULL, 0);
    }
    for (i = 0; res != NULL && i < nresults; i++)
    {
        uint32_t nv = 0;
        char **values;
        if (res[i] == NULL || EeUiResults_FilterTitle(res[i], EE_UI_RF_PRECINCT) == NULL)
        {
            continue;
        }
        values = EeUiResults_FilterValues(res[i], EE_UI_RF_PRECINCT, &nv);
        if (values != NULL && nv > 0)
        {
            memset(&rule, 0, sizeof(rule));
            rule.column = EE_UI_RF_PRECINCT;
            rule.relation = EE_UI_REL_IS;
            rule.enabled = 1;
            snprintf(rule.value, sizeof(rule.value), "%s", values[0]);
            EeUiResults_SetRules(res[i], &rule, 1);
            if (EeUiAudit_CheckBallotCounts(a,
                                            NULL,
                                            res[i],
                                            "filtered results",
                                            &r,
                                            err,
                                            sizeof(err)))
            {
                printf("filtered results: %s | %s |\n",
                       EeUiAuditReport_Cell(r, 0, 2),
                       EeUiAuditReport_Cell(r, 0, 4));
                st_summary_lines(r, "filtered results summary", "filter");
            }
            EeUiResults_SetRules(res[i], NULL, 0);
        }
        EeUiResults_FreeValues(values, nv);
        break;
    }
    /* neither or both windows: nothing */
    printf("check with neither window: %d\n",
           EeUiAudit_CheckBallotCounts(a, NULL, NULL, "none", &r, err, sizeof(err)));
    EeUiAuditReport_Free(r);
    for (i = 0; res != NULL && i < nresults; i++)
    {
        EeUiResults_Free(res[i]);
    }
    free(res);
    EeUiCvr_Free(cvr);
    EeUiAudit_Free(a);
    return 0;
}

int EeUiAudit_SelfTestCheck(const char *const *args, uint32_t n)
{
    const char **results = (const char **)calloc(n + 1, sizeof(char *));
    const char **cvr = (const char **)calloc(n + 1, sizeof(char *));
    uint32_t i, naudit = 0, nresults = 0, ncvr = 0;
    int rc = 1;
    while (naudit < n && strcmp(args[naudit], "results") != 0 && strcmp(args[naudit], "cvr") != 0)
    {
        naudit++;
    }
    if (results != NULL && cvr != NULL && naudit > 0)
    {
        rc = 0;
        for (i = naudit; i < n && rc == 0; i += 2)
        {
            if (i + 1 >= n)
            {
                printf("expected a file after \"%s\"\n", args[i]);
                rc = 1;
            }
            else if (strcmp(args[i], "results") == 0)
            {
                results[nresults++] = args[i + 1];
            }
            else if (strcmp(args[i], "cvr") == 0)
            {
                cvr[ncvr++] = args[i + 1];
            }
            else
            {
                printf("expected results <file> or cvr <file>, not \"%s\"\n", args[i]);
                rc = 1;
            }
        }
        if (rc == 0)
        {
            rc = st_check_counts(args, naudit, results, nresults, cvr, ncvr);
        }
    }
    free((void *)results);
    free((void *)cvr);
    return rc;
}
