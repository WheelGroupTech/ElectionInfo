/**
 * @file smoke_load.c
 * @brief Console smoke test for EeVoterTable_LoadFromFile.
 */

#include "filter.h"
#include "settings.h"
#include "voter_table.h"
#include "ee_cvr.h"
#include "ocr_win.h"
#include "voter_roster.h"
#include "xls.h"
#include "ee_results.h"
#include "ee_audit.h"
#include "pdf_reader.h"

#include "third_party/miniz/miniz.h"

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strsafe.h>
#include <windows.h>
#ifndef _WIN32
#include "tdraw.h" /* the fixtures' text drawing in place of GDI */
#endif

/** Travis-style history exports currently have ~389 source columns. */
static const uint32_t k_WideSourceColumns = 400;

static int load_sample(const wchar_t *path, const wchar_t *label)
{
    EeVoterTable t;
    wchar_t err[256];
    EeLoadStatus s;
    uint32_t i;

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    wprintf(L"%s status=%d rows=%u cols=%u err=%s\n",
            label,
            (int)s,
            t.row_count,
            t.column_count,
            err);
    if (s == EeLoadStatus_Ok && t.row_count > 0)
    {
        wchar_t buf[128];
        for (i = 0; i < t.column_count && i < 6; i++)
        {
            wprintf(L"  col%u: %s\n", i, t.column_titles[i]);
        }
        EeVoterTable_GetViewCellW(&t, 0, 0, buf, ARRAYSIZE(buf));
        wprintf(L"  row0 VoterID=%s\n", buf);
        EeVoterTable_GetViewCellW(&t, 0, EE_COL_NAME, buf, ARRAYSIZE(buf));
        wprintf(L"  row0 Name=%s\n", buf);
    }
    EeVoterTable_Clear(&t);
    return (s == EeLoadStatus_Ok) ? 0 : 1;
}

static int load_wide_history(void)
{
    wchar_t path[MAX_PATH];
    wchar_t err[256];
    FILE *fp = NULL;
    EeVoterTable t;
    EeLoadStatus s;
    uint32_t i;
    DWORD n;
    int rc = 1;

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path))
    {
        wprintf(L"wide: GetTempPathW failed\n");
        return 1;
    }
    if (FAILED(StringCchCatW(path, ARRAYSIZE(path), L"ee_wide_voters.csv")))
    {
        wprintf(L"wide: path too long\n");
        return 1;
    }

    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"wide: could not create %s\n", path);
        return 1;
    }

    fputs("VUIDNO,LSTNAM,FSTNAM", fp);
    for (i = 3; i < k_WideSourceColumns; i++)
    {
        fprintf(fp, ",H%u", i);
    }
    fputs("\n100001,Smith,John", fp);
    for (i = 3; i < k_WideSourceColumns; i++)
    {
        fputs(",Y", fp);
    }
    fputs("\n", fp);
    fclose(fp);
    fp = NULL;

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    wprintf(L"wide status=%d rows=%u cols=%u err=%s\n", (int)s, t.row_count, t.column_count, err);
    if (s == EeLoadStatus_Ok && t.row_count == 1 &&
        t.column_count == k_WideSourceColumns + EE_FROZEN_COLUMN_COUNT)
    {
        wchar_t buf[128];
        EeVoterTable_GetViewCellW(&t, 0, 0, buf, ARRAYSIZE(buf));
        if (wcscmp(buf, L"100001") == 0)
        {
            EeVoterTable_GetViewCellW(&t, 0, EE_COL_NAME, buf, ARRAYSIZE(buf));
            if (wcscmp(buf, L"Smith, John") == 0)
            {
                rc = 0;
            }
        }
    }
    EeVoterTable_Clear(&t);
    DeleteFileW(path);
    return rc;
}

static int test_copy_format(void)
{
    EeVoterTable t;
    wchar_t err[256];
    char *text = NULL;
    uint32_t rows[2];
    int rc = 1;

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    if (EeVoterTable_LoadFromFile(L"test\\sample_voters.csv",
                                  &t,
                                  NULL,
                                  NULL,
                                  NULL,
                                  err,
                                  ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"copy: csv load failed %s\n", err);
        goto done;
    }
    if (t.delimiter != ',')
    {
        wprintf(L"copy: expected comma delimiter\n");
        goto done;
    }
    rows[0] = 0;
    if (!EeVoterTable_FormatCopyUtf8(&t, rows, 1, FALSE, &text, NULL) || text == NULL)
    {
        wprintf(L"copy: raw format failed\n");
        goto done;
    }
    if (strncmp(text, "100001,101,", 11) != 0)
    {
        wprintf(L"copy: raw prefix mismatch\n");
        goto done;
    }
    free(text);
    text = NULL;
    if (!EeVoterTable_FormatCopyUtf8(&t, rows, 1, TRUE, &text, NULL) || text == NULL)
    {
        wprintf(L"copy: prepend format failed\n");
        goto done;
    }
    {
        const char *pfx =
            "100001,101,\"Smith, John A\",\"123 Main ST, Austin, TX 78701\",100001,";
        if (strncmp(text, pfx, strlen(pfx)) != 0)
        {
            wprintf(L"copy: prepend prefix mismatch\n");
            goto done;
        }
    }
    free(text);
    text = NULL;
    EeVoterTable_Clear(&t);

    if (EeVoterTable_LoadFromFile(L"test\\sample_voters.txt",
                                  &t,
                                  NULL,
                                  NULL,
                                  NULL,
                                  err,
                                  ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"copy: txt load failed %s\n", err);
        goto done;
    }
    if (t.delimiter != '\t')
    {
        wprintf(L"copy: expected tab delimiter\n");
        goto done;
    }
    rows[0] = 0;
    rows[1] = 1;
    if (!EeVoterTable_FormatCopyUtf8(&t, rows, 2, FALSE, &text, NULL) || text == NULL)
    {
        wprintf(L"copy: tab format failed\n");
        goto done;
    }
    if (strncmp(text, "200001\tC-1\t", 11) != 0)
    {
        wprintf(L"copy: tab prefix mismatch\n");
        goto done;
    }
    if (strstr(text, "\r\n200002\t") == NULL)
    {
        wprintf(L"copy: missing second tab row\n");
        goto done;
    }
    free(text);
    text = NULL;
    EeVoterTable_Clear(&t);

    if (EeVoterTable_LoadFromFile(L"test\\sample_voters.csv",
                                  &t,
                                  NULL,
                                  NULL,
                                  NULL,
                                  err,
                                  ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"copy: csv reload failed\n");
        goto done;
    }
    {
        wchar_t buf[128];
        EeVoterTable_GetViewCellW(&t, 0, EE_COL_NAME, buf, ARRAYSIZE(buf));
        if (wcscmp(buf, L"Smith, John A") != 0)
        {
            wprintf(L"copy: default surname-first mismatch (%s)\n", buf);
            goto done;
        }
        EeVoterTable_GetViewCellW(&t, 0, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
        if (wcscmp(buf, L"123 Main ST, Austin, TX 78701") != 0)
        {
            wprintf(L"copy: address mismatch (%s)\n", buf);
            goto done;
        }
        if (!EeVoterTable_SetNameSurnameFirst(&t, FALSE, NULL, NULL))
        {
            wprintf(L"copy: set given-first failed\n");
            goto done;
        }
        EeVoterTable_GetViewCellW(&t, 0, EE_COL_NAME, buf, ARRAYSIZE(buf));
        if (wcscmp(buf, L"John A Smith") != 0)
        {
            wprintf(L"copy: given-first mismatch (%s)\n", buf);
            goto done;
        }
        if (!EeVoterTable_SetNameSurnameFirst(&t, TRUE, NULL, NULL))
        {
            wprintf(L"copy: restore surname-first failed\n");
            goto done;
        }
        EeVoterTable_GetViewCellW(&t, 0, EE_COL_NAME, buf, ARRAYSIZE(buf));
        if (wcscmp(buf, L"Smith, John A") != 0)
        {
            wprintf(L"copy: restored surname-first mismatch (%s)\n", buf);
            goto done;
        }
    }

    rc = 0;
    wprintf(L"copy format ok\n");

done:
    free(text);
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"copy format test failed\n");
    }
    return rc;
}

/* Voter delimited export: EeVoterTable_FormatDelimitedUtf8 emits a header row of
 * column titles and honors an explicit delimiter (tag: vexport). */
static int test_voter_export(void)
{
    EeVoterTable t;
    wchar_t err[256];
    char *text = NULL;
    uint32_t rows[1];
    int rc = 1;

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    if (EeVoterTable_LoadFromFile(L"test\\sample_voters.csv", &t, NULL, NULL, NULL, err,
                                  ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"vexport: load failed %s\n", err);
        goto done;
    }
    rows[0] = 0;
    /* With header + normalized columns, comma delimiter. */
    if (!EeVoterTable_FormatDelimitedUtf8(&t, rows, 1, TRUE, ',', TRUE, &text, NULL) ||
        text == NULL)
    {
        wprintf(L"vexport: csv format failed\n");
        goto done;
    }
    /* First line is a header (starts with the normalized Voter ID column title, not a
     * data value), and the data row for voter 100001 follows on the next line. */
    if (strstr(text, "100001,101,") == NULL || strstr(text, "\r\n100001,101,") == NULL)
    {
        wprintf(L"vexport: expected header + data row:\n%hs\n", text);
        goto done;
    }
    free(text);
    text = NULL;
    /* Tab delimiter, no header, source columns only: first field is the raw Voter ID. */
    if (!EeVoterTable_FormatDelimitedUtf8(&t, rows, 1, FALSE, '\t', FALSE, &text, NULL) ||
        text == NULL)
    {
        wprintf(L"vexport: tsv format failed\n");
        goto done;
    }
    if (strncmp(text, "100001\t", 7) != 0)
    {
        wprintf(L"vexport: tsv prefix mismatch:\n%hs\n", text);
        goto done;
    }
    rc = 0;
    wprintf(L"vexport ok\n");

done:
    free(text);
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"vexport test failed\n");
    }
    return rc;
}

static int test_zip4_omits_zeros(void)
{
    wchar_t path[MAX_PATH];
    wchar_t err[256];
    wchar_t buf[128];
    FILE *fp = NULL;
    EeVoterTable t;
    EeLoadStatus s;
    DWORD n;
    int rc = 1;

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path) ||
        FAILED(StringCchCatW(path, ARRAYSIZE(path), L"ee_zip4_voters.csv")))
    {
        wprintf(L"zip4: temp path failed\n");
        return 1;
    }
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"zip4: could not create %s\n", path);
        return 1;
    }
    fputs("VUIDNO,LSTNAM,FSTNAM,BLKNUM,STRNAM,STRTYP,RSCITY,RZIPCD,RZIP+4\n", fp);
    fputs("1,Smith,John,123,Main,ST,Austin,78701,0000\n", fp);
    fputs("2,Jones,Jane,456,Oak,AVE,Austin,78702,1234\n", fp);
    fputs("3,Lee,Ann,789,Pine,RD,Austin,78703,\n", fp);
    fputs("4,Ng,Tom,10,Elm,CT,Austin,787010000,\n", fp);
    fputs("5,Ortiz,Ana,20,Ash,LN,Austin,78701-0000,\n", fp);
    fputs("6,Park,Kim,30,Bay,DR,Austin,787011111,\n", fp);
    fclose(fp);

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok || t.row_count != 6)
    {
        wprintf(L"zip4: load failed %s\n", err);
        EeVoterTable_Clear(&t);
        return 1;
    }

    EeVoterTable_GetViewCellW(&t, 0, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"123 Main ST, Austin, TX 78701") != 0)
    {
        wprintf(L"zip4: zero +4 field mismatch (%s)\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 1, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"456 Oak AVE, Austin, TX 78702-1234") != 0)
    {
        wprintf(L"zip4: real +4 field mismatch (%s)\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 2, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"789 Pine RD, Austin, TX 78703") != 0)
    {
        wprintf(L"zip4: missing +4 mismatch (%s)\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 3, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"10 Elm CT, Austin, TX 78701") != 0)
    {
        wprintf(L"zip4: combined 0000 mismatch (%s)\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 4, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"20 Ash LN, Austin, TX 78701") != 0)
    {
        wprintf(L"zip4: hyphen 0000 mismatch (%s)\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 5, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"30 Bay DR, Austin, TX 78701-1111") != 0)
    {
        wprintf(L"zip4: combined 1111 mismatch (%s)\n", buf);
        goto done;
    }
    rc = 0;
    wprintf(L"zip4 ok\n");

done:
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"zip4 test failed\n");
    }
    return rc;
}

static int test_res_addr_fields(void)
{
    wchar_t path[MAX_PATH];
    wchar_t err[256];
    wchar_t buf[160];
    FILE *fp = NULL;
    EeVoterTable t;
    EeLoadStatus s;
    DWORD n;
    int rc = 1;

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path) ||
        FAILED(StringCchCatW(path, ARRAYSIZE(path), L"ee_res_addr.csv")))
    {
        wprintf(L"resaddr: temp path failed\n");
        return 1;
    }
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"resaddr: could not create %s\n", path);
        return 1;
    }
    fputs("COUNTY_CODE,LAST_NAME,FIRST_NAME,MIDDLE_NAME,VUID,RES_ADDR,RESIDENT_CITY,"
          "RESIDENT_ZIP_CODE,MAIL_ADRS_1,MAIL_CITY,MAIL_POSTAL_CODE\n",
          fp);
    fputs("227,Smith,John,A,100001,123 Main St,Austin,78701,PO Box 9,Dallas,75201\n", fp);
    fclose(fp);

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok || t.row_count != 1)
    {
        wprintf(L"resaddr: load failed %s\n", err);
        EeVoterTable_Clear(&t);
        return 1;
    }
    EeVoterTable_GetViewCellW(&t, 0, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"123 Main St, Austin, TX 78701") != 0)
    {
        wprintf(L"resaddr: mismatch (%s)\n", buf);
        EeVoterTable_Clear(&t);
        return 1;
    }
    rc = 0;
    wprintf(L"resaddr ok\n");
    EeVoterTable_Clear(&t);
    return rc;
}

static int test_res_addr_no_duplicate_city_state_zip(void)
{
    wchar_t path[MAX_PATH];
    wchar_t err[256];
    wchar_t buf[200];
    FILE *fp = NULL;
    EeVoterTable t;
    EeLoadStatus s;
    DWORD n;
    int rc = 1;

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path) ||
        FAILED(StringCchCatW(path, ARRAYSIZE(path), L"ee_res_dup.csv")))
    {
        wprintf(L"resdup: temp path failed\n");
        return 1;
    }
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"resdup: could not create %s\n", path);
        return 1;
    }
    fputs("VUID,NAME,Residential Address,City,State,Zip Code 5\n", fp);
    fputs("100001,Smith John,1109 N IH 35  NB AUSTIN TX 78702,AUSTIN,TX,78702\n", fp);
    fputs("100002,Jones Jane,123 Main St,Austin,TX,78701\n", fp);
    fclose(fp);

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok || t.row_count != 2)
    {
        wprintf(L"resdup: load failed %s\n", err);
        EeVoterTable_Clear(&t);
        return 1;
    }
    EeVoterTable_GetViewCellW(&t, 0, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"1109 N IH 35  NB, AUSTIN, TX 78702") != 0)
    {
        wprintf(L"resdup: duplicate city/state/zip (%s)\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 1, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"123 Main St, Austin, TX 78701") != 0)
    {
        wprintf(L"resdup: street-only append mismatch (%s)\n", buf);
        goto done;
    }
    rc = 0;
    wprintf(L"resdup ok\n");

done:
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"resdup test failed\n");
    }
    return rc;
}

/* A full Residential Address that already ends with its own ZIP must not get
 * unrelated jurisdiction/district columns appended. Travis exports name a
 * district-code column "CITY" (e.g. "C10") and "STATE BOARD OF EDUCATION"
 * (e.g. "5"), which the header heuristics classify as city/state (tag: distcode). */
static int test_district_codes_not_appended(void)
{
    wchar_t path[MAX_PATH];
    wchar_t err[256];
    wchar_t buf[220];
    FILE *fp = NULL;
    EeVoterTable t;
    EeLoadStatus s;
    DWORD n;
    int rc = 1;

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path) ||
        FAILED(StringCchCatW(path, ARRAYSIZE(path), L"ee_distcode.csv")))
    {
        wprintf(L"distcode: temp path failed\n");
        return 1;
    }
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"distcode: could not create %s\n", path);
        return 1;
    }
    fputs("VUID,NAME,Residential Address,Precinct,STATE BOARD OF EDUCATION,CITY\n", fp);
    fputs("2128393968,ABAGARO MOSISA,1109 N IH 35  NB AUSTIN TX 78702 ,P 100,5,C10\n", fp);
    /* A confidential row has no ZIP tail of its own, so only the value-based column check
     * (the "CITY" values are digit-bearing district codes) keeps "C10" off it. */
    fputs("2128393969,REDACTED VOTER,****,P 100,5,C10\n", fp);
    fclose(fp);

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok || t.row_count != 2)
    {
        wprintf(L"distcode: load failed %s\n", err);
        EeVoterTable_Clear(&t);
        return 1;
    }
    EeVoterTable_GetViewCellW(&t, 0, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"1109 N IH 35  NB AUSTIN TX 78702") != 0)
    {
        wprintf(L"distcode: district codes appended (%s)\n", buf);
        EeVoterTable_Clear(&t);
        return 1;
    }
    EeVoterTable_GetViewCellW(&t, 1, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"****") != 0)
    {
        wprintf(L"distcode: district code on redacted row (%s)\n", buf);
        EeVoterTable_Clear(&t);
        return 1;
    }
    EeVoterTable_Clear(&t);
    rc = 0;
    wprintf(L"distcode ok\n");
    return rc;
}

/* Some exports (e.g. the Texas SOS registered-voter list) carry residence city and ZIP
 * in their own columns but omit residence STATE entirely, and the RES_ADDR line ends in a
 * unit number that must not be mistaken for a ZIP. The composed address must keep the real
 * city/ZIP AND gain the dataset-inferred state (plurality of residence ZIPs), which is
 * also applied to rows whose own ZIP is blank/redacted (tag: resstate). */
static int test_infer_residence_state(void)
{
    wchar_t path[MAX_PATH];
    wchar_t err[256];
    wchar_t buf[220];
    FILE *fp = NULL;
    EeVoterTable t;
    EeLoadStatus s;
    DWORD n;
    int rc = 1;

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path) ||
        FAILED(StringCchCatW(path, ARRAYSIZE(path), L"ee_resstate.csv")))
    {
        wprintf(L"resstate: temp path failed\n");
        return 1;
    }
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"resstate: could not create %s\n", path);
        return 1;
    }
    fputs("COUNTY_CODE,LAST_NAME,FIRST_NAME,VUID,RES_ADDR,RESIDENT_CITY,RESIDENT_ZIP_CODE\n", fp);
    /* Row 0: RES_ADDR ends in a unit number (11210) that must not read as a ZIP. */
    fputs("227,Tovar,Leslie,1,8000 W US 290 HWY 11210,AUSTIN,78736\n", fp);
    fputs("227,Rohan,Johanna,2,6804 COVERED BRIDGE DR 12104,AUSTIN,78736\n", fp);
    /* Row 2: blank ZIP -- gets the dataset's inferred state (TX) even so. */
    fputs("227,Doe,Jane,3,100 MAIN ST,AUSTIN,\n", fp);
    /* Row 3: confidential voter -- stays masked, no inferred state appended. */
    fputs("227,Hall,Steven,4,*****,*****,*****\n", fp);
    fclose(fp);

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok || t.row_count != 4)
    {
        wprintf(L"resstate: load failed %s\n", err);
        EeVoterTable_Clear(&t);
        return 1;
    }
    EeVoterTable_GetViewCellW(&t, 0, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"8000 W US 290 HWY 11210, AUSTIN, TX 78736") != 0)
    {
        wprintf(L"resstate: unit-number row (%s)\n", buf);
        EeVoterTable_Clear(&t);
        return 1;
    }
    EeVoterTable_GetViewCellW(&t, 2, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"100 MAIN ST, AUSTIN, TX") != 0)
    {
        wprintf(L"resstate: blank-zip row did not get inferred state (%s)\n", buf);
        EeVoterTable_Clear(&t);
        return 1;
    }
    EeVoterTable_GetViewCellW(&t, 3, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"*****") != 0)
    {
        wprintf(L"resstate: redacted row should stay masked (%s)\n", buf);
        EeVoterTable_Clear(&t);
        return 1;
    }
    EeVoterTable_Clear(&t);
    rc = 0;
    wprintf(L"resstate ok\n");
    return rc;
}

/* El Paso County layout: a generic "VoterID" is the Voter ID when no VUID column exists;
 * "Apartment_Number", "Street_Number_Suffix" and "Street_Dir_Suffix" are address parts;
 * the pure "City_Name" beats an earlier combined "City_State"; and the district column
 * "STATE BOARD OF EDU 23" (value "1") is not the residence state -- the state is inferred
 * (TX). A file that also has an explicit VUID column uses it over "VoterID" (tag: elpaso). */
static int test_el_paso_layout(void)
{
    static const char *k_hdr =
        "VoterID,Voter_Name,City_State,Zip_Country,Street_Number,Street_Number_Suffix,"
        "Street_Dir,Street_Name,Street_Type,Street_Dir_Suffix,Unit_Type,Apartment_Number,"
        "Zip_Code,City_Name,Precinct,STATE BOARD OF EDU 23\n";
    wchar_t path[MAX_PATH];
    wchar_t err[256];
    wchar_t buf[220];
    FILE *fp = NULL;
    EeVoterTable t;
    EeLoadStatus s;
    DWORD n;
    int rc = 1;

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path) ||
        FAILED(StringCchCatW(path, ARRAYSIZE(path), L"ee_elpaso.csv")))
    {
        wprintf(L"elpaso: temp path failed\n");
        return 1;
    }
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"elpaso: could not create %s\n", path);
        return 1;
    }
    fputs(k_hdr, fp);
    fputs("2208823355,\"A CENICEROS, ISABEL G\",EL PASO TX,79907,1009,1/2,N,MACADAMIA,CIR,E,"
          "SPC,27,79907,EL PASO,195.1,1\n",
          fp);
    fclose(fp);

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.row_count != 1)
    {
        wprintf(L"elpaso: load failed %s\n", err);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 0, EE_COL_VOTER_ID, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"2208823355") != 0)
    {
        wprintf(L"elpaso: VoterID not used (%s)\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 0, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"1009 1/2 N MACADAMIA CIR E SPC 27, EL PASO, TX 79907") != 0)
    {
        wprintf(L"elpaso: address (%s)\n", buf);
        goto done;
    }
    EeVoterTable_Clear(&t);

    /* With an explicit VUID column present, it wins over the generic VoterID. */
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"elpaso: could not recreate %s\n", path);
        return 1;
    }
    fputs("VoterID,VUID,Voter_Name\n111,2208823355,\"DOE, JANE\"\n", fp);
    fclose(fp);
    EeVoterTable_Init(&t);
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.row_count != 1)
    {
        wprintf(L"elpaso: second load failed %s\n", err);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 0, EE_COL_VOTER_ID, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"2208823355") != 0)
    {
        wprintf(L"elpaso: VUID should beat VoterID (%s)\n", buf);
        goto done;
    }
    rc = 0;
    wprintf(L"elpaso ok\n");

done:
    DeleteFileW(path);
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"elpaso test failed\n");
    }
    return rc;
}

/* Travis County's TEAM FPCA spreadsheet titles the VUID "PERMANENT VUID (SC91)" and redacts the
 * birth date (tag: fpca). */
static int test_fpca_layout(void)
{
    wchar_t path[MAX_PATH];
    wchar_t err[256];
    wchar_t buf[220];
    FILE *fp = NULL;
    EeVoterTable t;
    EeLoadStatus s;
    DWORD n;
    int rc = 1;

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path) || FAILED(StringCchCatW(path, ARRAYSIZE(path), L"ee_fpca.csv")))
    {
        wprintf(L"fpca: temp path failed\n");
        return 1;
    }
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"fpca: could not create %s\n", path);
        return 1;
    }
    fputs("PERMANENT VUID (SC91),Last Name,First Name,DOB,FPCA RECEIVED DATE,VOTER REG. STATUS WHEN "
          "PREP'ING,FPCA ELIGIBILITY REASON,Precinct,Precinct Split,Ballot type,BBM DELIVERY METHOD\r\n"
          "3300000001,DOE,JANE,<REDACTED>,9/1/2026,Applicant was already registered to vote,Affirmation C,"
          "101,P 101.1,Federal,Email\r\n",
          fp);
    fclose(fp);

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.row_count != 1)
    {
        wprintf(L"fpca: load failed %s\n", err);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 0, EE_COL_VOTER_ID, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"3300000001") != 0)
    {
        wprintf(L"fpca: PERMANENT VUID not used (%s)\n", buf);
        goto done;
    }
    rc = 0;
    wprintf(L"fpca ok\n");

done:
    DeleteFileW(path);
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"fpca test failed\n");
    }
    return rc;
}

static int test_res_addr_zip_dash_and_unit(void)
{
    wchar_t path[MAX_PATH];
    wchar_t err[256];
    wchar_t buf[220];
    FILE *fp = NULL;
    EeVoterTable t;
    EeLoadStatus s;
    DWORD n;
    int rc = 1;

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path) ||
        FAILED(StringCchCatW(path, ARRAYSIZE(path), L"ee_res_zipdash.csv")))
    {
        wprintf(L"zipdash: temp path failed\n");
        return 1;
    }
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"zipdash: could not create %s\n", path);
        return 1;
    }
    fputs("VUID,NAME,Residential Address,Street Number 1,Street Name 1,Unit,Unit Type,"
          "City,State,Zip Code 5,Zip Code 4\n",
          fp);
    fputs("2163340117,\"MULRY, CAILIN LORAINE\",3001 MEDICAL ARTS ST AUSTIN TX 78705 -,3001,"
          "MEDICAL ARTS ST,116,APT,AUSTIN,TX,78705,\n",
          fp);
    fputs("2149934808,\"NDEDA, SHANE MARCUS AGANYO\",3400 HARMON AVE AUSTIN TX 78705 -2119,3400,"
          "HARMON AVE,367,APT,AUSTIN,TX,78705,2119\n",
          fp);
    fputs("3382566260,\"NEWHOUSE, MARIE ELIZABETH\",3502 RED RIVER ST AUSTIN TX 78705 -,3502,"
          "RED RIVER ST,,,AUSTIN,TX,78705,\n",
          fp);
    fclose(fp);

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok || t.row_count != 3)
    {
        wprintf(L"zipdash: load failed %s\n", err);
        EeVoterTable_Clear(&t);
        return 1;
    }

    EeVoterTable_GetViewCellW(&t, 0, 0, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"2163340117") != 0)
    {
        wprintf(L"zipdash: VUID mismatch (%s)\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 0, EE_COL_NAME, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"MULRY, CAILIN LORAINE") != 0)
    {
        wprintf(L"zipdash: NAME mismatch (%s)\n", buf);
        goto done;
    }
    /* Built from parts now: the unit (from Unit/Unit Type) is included and the
     * tail is emitted in the consistent "street, city, STATE zip" style. */
    EeVoterTable_GetViewCellW(&t, 0, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"3001 MEDICAL ARTS ST APT 116, AUSTIN, TX 78705") != 0)
    {
        wprintf(L"zipdash: empty +4 mismatch (%s)\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 1, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"3400 HARMON AVE APT 367, AUSTIN, TX 78705-2119") != 0)
    {
        wprintf(L"zipdash: zip+4 mismatch (%s)\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 2, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"3502 RED RIVER ST, AUSTIN, TX 78705") != 0)
    {
        wprintf(L"zipdash: no-unit empty +4 mismatch (%s)\n", buf);
        goto done;
    }
    rc = 0;
    wprintf(L"zipdash ok\n");

done:
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"zipdash test failed\n");
    }
    return rc;
}

static int find_column(const EeVoterTable *t, const wchar_t *title)
{
    uint32_t i;
    if (t == NULL || title == NULL)
    {
        return -1;
    }
    for (i = 0; i < t->column_count; i++)
    {
        if (t->column_titles[i] != NULL && _wcsicmp(t->column_titles[i], title) == 0)
        {
            return (int)i;
        }
    }
    return -1;
}

static int test_house_number_dot_zero(void)
{
    wchar_t path[MAX_PATH];
    wchar_t err[256];
    wchar_t buf[160];
    FILE *fp = NULL;
    EeVoterTable t;
    EeLoadStatus s;
    DWORD n;
    int rc = 1;

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path) ||
        FAILED(StringCchCatW(path, ARRAYSIZE(path), L"ee_blk_dot.csv")))
    {
        wprintf(L"blkdot: temp path failed\n");
        return 1;
    }
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"blkdot: could not create %s\n", path);
        return 1;
    }
    fputs("VUID,LSTNAM,FSTNAM,BLKNUM,STRNAM,STRTYP,RSCITY,RZIPCD\n", fp);
    fputs("1,Smith,John,6007.0,SUN VISTA,DR,Austin,78749\n", fp);
    fputs("2,Jones,Jane,12,OAK,ST,Austin,78701\n", fp);
    fputs("3,Lee,Ann,100.50,PINE,RD,Austin,78702\n", fp);
    fclose(fp);

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok || t.row_count != 3)
    {
        wprintf(L"blkdot: load failed %s\n", err);
        EeVoterTable_Clear(&t);
        return 1;
    }
    EeVoterTable_GetViewCellW(&t, 0, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"6007 SUN VISTA DR, Austin, TX 78749") != 0)
    {
        wprintf(L"blkdot: .0 house number mismatch (%s)\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 1, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"12 OAK ST, Austin, TX 78701") != 0)
    {
        wprintf(L"blkdot: plain house number mismatch (%s)\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 2, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"100.50 PINE RD, Austin, TX 78702") != 0)
    {
        wprintf(L"blkdot: non-zero fraction should remain (%s)\n", buf);
        goto done;
    }
    rc = 0;
    wprintf(L"blkdot ok\n");

done:
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"blkdot test failed\n");
    }
    return rc;
}

static int test_lot_unit_ignored(void)
{
    wchar_t path[MAX_PATH];
    wchar_t err[256];
    wchar_t buf[160];
    FILE *fp = NULL;
    EeVoterTable t;
    EeLoadStatus s;
    DWORD n;
    int rc = 1;

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path) ||
        FAILED(StringCchCatW(path, ARRAYSIZE(path), L"ee_lot_unit.csv")))
    {
        wprintf(L"lotunit: temp path failed\n");
        return 1;
    }
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"lotunit: could not create %s\n", path);
        return 1;
    }
    fputs("VUID,LSTNAM,FSTNAM,BLKNUM,STRNAM,STRTYP,UNITYP,UNITNO,RSCITY,RZIPCD\n", fp);
    fputs("1,Smith,John,12,Oak,ST,LOT,4,Austin,78701\n", fp);
    fputs("2,Jones,Jane,90,Pine,RD,APT,2,Austin,78702\n", fp);
    fclose(fp);

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok || t.row_count != 2)
    {
        wprintf(L"lotunit: load failed %s\n", err);
        EeVoterTable_Clear(&t);
        return 1;
    }
    EeVoterTable_GetViewCellW(&t, 0, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"12 Oak ST, Austin, TX 78701") != 0)
    {
        wprintf(L"lotunit: LOT should be omitted (%s)\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 1, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"90 Pine RD APT 2, Austin, TX 78702") != 0)
    {
        wprintf(L"lotunit: APT should remain (%s)\n", buf);
        goto done;
    }
    rc = 0;
    wprintf(L"lotunit ok\n");

done:
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"lotunit test failed\n");
    }
    return rc;
}

static EeFilterRule make_rule(uint32_t column,
                              EeFilterRelation rel,
                              EeFilterAction action,
                              const wchar_t *value,
                              BOOL enabled)
{
    EeFilterRule r;
    ZeroMemory(&r, sizeof(r));
    r.column = column;
    r.relation = rel;
    r.action = action;
    r.enabled = enabled;
    if (value != NULL)
    {
        StringCchCopyW(r.value, ARRAYSIZE(r.value), value);
    }
    return r;
}

static uint32_t count_accepted(const EeFilterSet *set, const EeVoterTable *t)
{
    uint32_t i;
    uint32_t n = 0;
    for (i = 0; i < t->row_count; i++)
    {
        if (EeFilter_AcceptsViewRow(set, t, i))
        {
            n++;
        }
    }
    return n;
}

static int test_filter_logic(void)
{
    EeVoterTable t;
    EeFilterSet set;
    EeFilterRule r;
    wchar_t err[256];
    uint32_t *map = NULL;
    uint32_t map_n = 0;
    int city;
    int pct;
    int gender;
    int edr;
    int rc = 1;

    EeVoterTable_Init(&t);
    EeFilter_Init(&set);
    err[0] = L'\0';
    if (EeVoterTable_LoadFromFile(L"test\\sample_voters.csv",
                                  &t,
                                  NULL,
                                  NULL,
                                  NULL,
                                  err,
                                  ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"filter: csv load failed %s\n", err);
        goto done;
    }
    city = find_column(&t, L"RSCITY");
    pct = find_column(&t, L"PCTCOD");
    gender = find_column(&t, L"GENDER");
    edr = find_column(&t, L"EDRDAT");
    if (city < 0 || pct < 0 || gender < 0 || edr < 0 || t.row_count != 5)
    {
        wprintf(L"filter: unexpected columns/rows city=%d pct=%d gender=%d rows=%u\n",
                city,
                pct,
                gender,
                t.row_count);
        goto done;
    }

    if (EeFilter_HasEnabled(&set) || count_accepted(&set, &t) != 5)
    {
        wprintf(L"filter: empty set should accept every row\n");
        goto done;
    }
    if (!EeFilter_BuildMap(&set, &t, &map, &map_n) || map != NULL || map_n != 5)
    {
        wprintf(L"filter: empty BuildMap should return NULL map\n");
        goto done;
    }

    r = make_rule((uint32_t)city, EeRel_Is, EeFilt_Exclude, L"Austin", TRUE);
    if (!EeFilter_Add(&set, &r) || count_accepted(&set, &t) != 1)
    {
        wprintf(L"filter: exclude Austin expected 1 row\n");
        goto done;
    }

    EeFilter_Clear(&set);
    r = make_rule((uint32_t)city, EeRel_Is, EeFilt_Include, L"Austin", TRUE);
    if (!EeFilter_Add(&set, &r) || count_accepted(&set, &t) != 4)
    {
        wprintf(L"filter: include Austin expected 4 rows\n");
        goto done;
    }

    r = make_rule((uint32_t)city, EeRel_Is, EeFilt_Include, L"Round Rock", TRUE);
    if (!EeFilter_Add(&set, &r) || count_accepted(&set, &t) != 5)
    {
        wprintf(L"filter: same-column includes should OR\n");
        goto done;
    }

    r = make_rule((uint32_t)pct, EeRel_Is, EeFilt_Include, L"101", TRUE);
    if (!EeFilter_Add(&set, &r) || count_accepted(&set, &t) != 3)
    {
        wprintf(L"filter: different-column includes should AND (expected 3)\n");
        goto done;
    }

    r = make_rule((uint32_t)gender, EeRel_Is, EeFilt_Exclude, L"M", TRUE);
    if (!EeFilter_Add(&set, &r) || count_accepted(&set, &t) != 0)
    {
        wprintf(L"filter: exclude matching include group should hide all\n");
        goto done;
    }

    set.rules[set.count - 1].enabled = FALSE;
    if (count_accepted(&set, &t) != 3)
    {
        wprintf(L"filter: disabled exclude should be ignored\n");
        goto done;
    }

    EeFilter_Clear(&set);
    r = make_rule((uint32_t)gender, EeRel_IsNot, EeFilt_Include, L"F", TRUE);
    if (!EeFilter_Add(&set, &r) || count_accepted(&set, &t) != 3)
    {
        wprintf(L"filter: is not F expected 3 rows\n");
        goto done;
    }

    EeFilter_Clear(&set);
    r = make_rule(EE_COL_ADDRESS, EeRel_Contains, EeFilt_Include, L"Oak", TRUE);
    if (!EeFilter_Add(&set, &r) || count_accepted(&set, &t) != 1)
    {
        wprintf(L"filter: contains Oak expected 1 row\n");
        goto done;
    }

    EeFilter_Clear(&set);
    r = make_rule(EE_COL_NAME, EeRel_BeginsWith, EeFilt_Include, L"Smith", TRUE);
    if (!EeFilter_Add(&set, &r) || count_accepted(&set, &t) != 1)
    {
        wprintf(L"filter: begins with Smith expected 1 row\n");
        goto done;
    }

    EeFilter_Clear(&set);
    r = make_rule((uint32_t)pct, EeRel_LessThan, EeFilt_Include, L"102", TRUE);
    if (!EeFilter_Add(&set, &r) || count_accepted(&set, &t) != 3)
    {
        wprintf(L"filter: PCTCOD less than 102 expected 3 rows\n");
        goto done;
    }

    EeFilter_Clear(&set);
    r = make_rule((uint32_t)pct, EeRel_MoreThan, EeFilt_Include, L"102", TRUE);
    if (!EeFilter_Add(&set, &r) || count_accepted(&set, &t) != 1)
    {
        wprintf(L"filter: PCTCOD more than 102 expected 1 row\n");
        goto done;
    }

    EeFilter_Clear(&set);
    r = make_rule((uint32_t)edr, EeRel_LessThan, EeFilt_Include, L"abc", TRUE);
    if (EeFilter_RuleIsValid(&r, &t))
    {
        wprintf(L"filter: date less-than should reject non-date value\n");
        goto done;
    }
    r = make_rule((uint32_t)edr, EeRel_LessThan, EeFilt_Include, L"20200101", TRUE);
    if (!EeFilter_RuleIsValid(&r, &t) || !EeFilter_Add(&set, &r) || count_accepted(&set, &t) != 2)
    {
        wprintf(L"filter: EDRDAT less than 20200101 expected 2 rows\n");
        goto done;
    }

    EeFilter_Clear(&set);
    r = make_rule((uint32_t)edr, EeRel_MoreThan, EeFilt_Include, L"1/1/2020", TRUE);
    if (!EeFilter_RuleIsValid(&r, &t) || !EeFilter_Add(&set, &r) || count_accepted(&set, &t) != 3)
    {
        wprintf(L"filter: EDRDAT more than 1/1/2020 expected 3 rows\n");
        goto done;
    }

    {
        wchar_t **vals = NULL;
        uint32_t n = 0;
        if (!EeFilter_CollectDistinct(&t, (uint32_t)city, EE_FILTER_MAX_DISTINCT, &vals, &n) ||
            n != 2)
        {
            wprintf(L"filter: CollectDistinct RSCITY expected 2 values, got %u\n", n);
            goto done;
        }
        if (_wcsicmp(vals[0], L"Austin") != 0 || _wcsicmp(vals[1], L"Round Rock") != 0)
        {
            wprintf(L"filter: CollectDistinct order/values mismatch\n");
            goto done;
        }
        {
            uint32_t i;
            for (i = 0; i < n; i++)
            {
                free(vals[i]);
            }
        }
        free(vals);
    }

    EeFilter_Clear(&set);
    r = make_rule((uint32_t)city, EeRel_Is, EeFilt_Exclude, L"Austin", TRUE);
    if (!EeFilter_Add(&set, &r) || !EeFilter_BuildMap(&set, &t, &map, &map_n) || map == NULL ||
        map_n != 1)
    {
        wprintf(L"filter: BuildMap exclude Austin expected 1 row\n");
        goto done;
    }
    free(map);
    map = NULL;

    if (!EeVoterTable_ColumnIsNumericOrDate(&t, EE_COL_VOTER_ID) ||
        !EeVoterTable_ColumnIsNumericOrDate(&t, EE_COL_PRECINCT) ||
        EeVoterTable_ColumnIsNumericOrDate(&t, EE_COL_NAME) ||
        EeVoterTable_ColumnIsNumericOrDate(&t, EE_COL_ADDRESS) ||
        !EeVoterTable_ColumnIsNumericOrDate(&t, (uint32_t)pct) ||
        EeVoterTable_ColumnIsNumericOrDate(&t, (uint32_t)city) ||
        EeVoterTable_ColumnIsNumericOrDate(&t, (uint32_t)gender))
    {
        wprintf(L"filter: column kind mismatch id=%d pct=%d name=%d addr=%d srcpct=%d city=%d "
                L"gender=%d\n",
                (int)EeVoterTable_ColumnIsNumericOrDate(&t, EE_COL_VOTER_ID),
                (int)EeVoterTable_ColumnIsNumericOrDate(&t, EE_COL_PRECINCT),
                (int)EeVoterTable_ColumnIsNumericOrDate(&t, EE_COL_NAME),
                (int)EeVoterTable_ColumnIsNumericOrDate(&t, EE_COL_ADDRESS),
                (int)EeVoterTable_ColumnIsNumericOrDate(&t, (uint32_t)pct),
                (int)EeVoterTable_ColumnIsNumericOrDate(&t, (uint32_t)city),
                (int)EeVoterTable_ColumnIsNumericOrDate(&t, (uint32_t)gender));
        goto done;
    }
    {
        int split = find_column(&t, L"PCTSPT");
        int dob = find_column(&t, L"EDRDAT");
        if (split < 0 || EeVoterTable_ColumnIsNumericOrDate(&t, (uint32_t)split) || dob < 0 ||
            !EeVoterTable_ColumnIsNumericOrDate(&t, (uint32_t)dob))
        {
            wprintf(L"filter: PCTSPT/EDRDAT kind mismatch\n");
            goto done;
        }
    }

    rc = 0;
    wprintf(L"filter ok\n");

done:
    free(map);
    EeFilter_Clear(&set);
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"filter test failed\n");
    }
    return rc;
}

static int test_empty_numeric_header(void)
{
    wchar_t path[MAX_PATH];
    wchar_t err[256];
    FILE *fp = NULL;
    EeVoterTable t;
    EeLoadStatus s;
    DWORD n;
    int age;
    int rc = 1;

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path) ||
        FAILED(StringCchCatW(path, ARRAYSIZE(path), L"ee_empty_age.csv")))
    {
        wprintf(L"agehdr: temp path failed\n");
        return 1;
    }
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"agehdr: could not create %s\n", path);
        return 1;
    }
    fputs("VUIDNO,AGE,LSTNAM\n1,,Smith\n", fp);
    fclose(fp);

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok || t.row_count != 1)
    {
        wprintf(L"agehdr: load failed %s\n", err);
        EeVoterTable_Clear(&t);
        return 1;
    }
    age = find_column(&t, L"AGE");
    if (age < 0 || !EeVoterTable_ColumnIsNumericOrDate(&t, (uint32_t)age) ||
        !EeVoterTable_ColumnIsNumericOrDate(&t, EE_COL_VOTER_ID) ||
        EeVoterTable_ColumnIsNumericOrDate(&t, EE_COL_NAME))
    {
        wprintf(L"agehdr: expected empty AGE to be numeric by header\n");
        EeVoterTable_Clear(&t);
        return 1;
    }
    rc = 0;
    wprintf(L"agehdr ok\n");
    EeVoterTable_Clear(&t);
    return rc;
}

static int test_date_sort(void)
{
    wchar_t path[MAX_PATH];
    wchar_t err[256];
    wchar_t buf[64];
    FILE *fp = NULL;
    EeVoterTable t;
    EeLoadStatus s;
    DWORD n;
    int reg;
    int edr;
    int rc = 1;

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path) ||
        FAILED(StringCchCatW(path, ARRAYSIZE(path), L"ee_dates.csv")))
    {
        wprintf(L"datesort: temp path failed\n");
        return 1;
    }
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"datesort: could not create %s\n", path);
        return 1;
    }
    fputs("VUID,Registration Date,EDR,Status Date,Candidate\n", fp);
    fputs("1,12/1/2019,20190115,1/15/2020,Smith\n", fp);
    fputs("2,1/2/2020,20200615,12/1/2019,Jones\n", fp);
    fputs("3,3/1/2019,20181201,2/1/2020,Garcia\n", fp);
    fclose(fp);

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok || t.row_count != 3)
    {
        wprintf(L"datesort: load failed %s\n", err);
        EeVoterTable_Clear(&t);
        return 1;
    }

    reg = find_column(&t, L"Registration Date");
    edr = find_column(&t, L"EDR");
    if (reg < 0 || edr < 0 || find_column(&t, L"Candidate") < 0)
    {
        wprintf(L"datesort: missing columns\n");
        goto done;
    }
    if (!t.column_is_date[reg] || !t.column_is_date[edr] ||
        !t.column_is_date[find_column(&t, L"Status Date")] ||
        t.column_is_date[find_column(&t, L"Candidate")])
    {
        wprintf(L"datesort: date-column flags mismatch\n");
        goto done;
    }

    if (!EeVoterTable_SortByColumn(&t, (uint32_t)reg))
    {
        wprintf(L"datesort: sort Registration Date failed\n");
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 0, (uint32_t)reg, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"3/1/2019") != 0)
    {
        wprintf(L"datesort: expected 3/1/2019 first, got %s\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 1, (uint32_t)reg, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"12/1/2019") != 0)
    {
        wprintf(L"datesort: expected 12/1/2019 second, got %s\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 2, (uint32_t)reg, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"1/2/2020") != 0)
    {
        wprintf(L"datesort: expected 1/2/2020 third, got %s\n", buf);
        goto done;
    }

    if (!EeVoterTable_SortByColumn(&t, (uint32_t)edr))
    {
        wprintf(L"datesort: sort EDR failed\n");
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 0, (uint32_t)edr, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"20181201") != 0)
    {
        wprintf(L"datesort: expected 20181201 first EDR, got %s\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 2, (uint32_t)edr, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"20200615") != 0)
    {
        wprintf(L"datesort: expected 20200615 last EDR, got %s\n", buf);
        goto done;
    }

    rc = 0;
    wprintf(L"datesort ok\n");

done:
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"datesort test failed\n");
    }
    return rc;
}

static int test_name_last_first_no_address(void)
{
    wchar_t path[MAX_PATH];
    wchar_t err[256];
    wchar_t buf[160];
    FILE *fp = NULL;
    EeVoterTable t;
    EeLoadStatus s;
    DWORD n;
    int rc = 1;

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path) ||
        FAILED(StringCchCatW(path, ARRAYSIZE(path), L"ee_name_parts.csv")))
    {
        wprintf(L"nameparts: temp path failed\n");
        return 1;
    }
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"nameparts: could not create %s\n", path);
        return 1;
    }
    fputs("ID_County_VR,Reg_Precinct,VID,VUID,Name_Last,Name_First,Name_Middle,Name_Suffix,"
          "Date_Last_Voted,Date_Last_Election,Birth_Month,Birth_Day,Birth_Year,"
          "Birth_Calculated_Age,Reg_Date,Date_Last_Contact,Date_Last_Modfied,Reg_Status,"
          "section,finding,DOD,SubmissionURL,created_at,created_by,id\n",
          fp);
    fputs("11,101,99,100001,Smith,John,A,Jr,1/1/2020,11/5/2019,3,15,1970,54,1/2/2018,"
          "2/2/2024,3/3/2024,Active,A,ok,,https://example.com/x,2024-01-01,admin,7\n",
          fp);
    fclose(fp);

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok || t.row_count != 1)
    {
        wprintf(L"nameparts: load failed %s\n", err);
        EeVoterTable_Clear(&t);
        return 1;
    }
    EeVoterTable_GetViewCellW(&t, 0, 0, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"100001") != 0)
    {
        wprintf(L"nameparts: VUID mismatch (%s)\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 0, EE_COL_NAME, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"Smith, John A Jr") != 0)
    {
        wprintf(L"nameparts: Name mismatch (%s)\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 0, EE_COL_PRECINCT, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"101") != 0)
    {
        wprintf(L"nameparts: Precinct mismatch (%s)\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 0, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (buf[0] != L'\0')
    {
        wprintf(L"nameparts: expected empty Address, got (%s)\n", buf);
        goto done;
    }
    rc = 0;
    wprintf(L"nameparts ok\n");

done:
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"nameparts test failed\n");
    }
    return rc;
}

static int test_precinct_normalize(void)
{
    wchar_t path[MAX_PATH];
    wchar_t err[256];
    wchar_t buf[64];
    FILE *fp = NULL;
    EeVoterTable t;
    EeLoadStatus s;
    DWORD n;
    int rc = 1;

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path) ||
        FAILED(StringCchCatW(path, ARRAYSIZE(path), L"ee_precinct.csv")))
    {
        wprintf(L"pct: temp path failed\n");
        return 1;
    }
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"pct: could not create %s\n", path);
        return 1;
    }
    fputs("VUID,PCTCOD,PCTSPT,LSTNAM,FSTNAM\n", fp);
    fputs("1,234,A,Smith,John\n", fp);
    fputs("2,P 204,B,Jones,Jane\n", fp);
    fputs("3,425.6,C,Lee,Ann\n", fp);
    fputs("4,1006.10,D,Ng,Tom\n", fp);
    fputs("5,2.3,E,Park,Kim\n", fp);
    fputs("6,234 S,F,Ortiz,Ana\n", fp);
    fputs("7,S2,G,Brown,Rob\n", fp);
    fclose(fp);

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok || t.row_count != 7)
    {
        wprintf(L"pct: load failed %s\n", err);
        EeVoterTable_Clear(&t);
        return 1;
    }

    {
        static const wchar_t *expect[] = {L"234", L"204", L"425", L"1006", L"2", L"234", L"2"};
        uint32_t i;
        for (i = 0; i < t.row_count; i++)
        {
            EeVoterTable_GetViewCellW(&t, i, EE_COL_PRECINCT, buf, ARRAYSIZE(buf));
            if (wcscmp(buf, expect[i]) != 0)
            {
                wprintf(L"pct: row %u expected %s got %s\n", i, expect[i], buf);
                goto done;
            }
        }
    }

    if (!EeVoterTable_SortByColumn(&t, EE_COL_PRECINCT))
    {
        wprintf(L"pct: sort failed\n");
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 0, EE_COL_PRECINCT, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"2") != 0)
    {
        wprintf(L"pct: expected 2 first after sort, got %s\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 6, EE_COL_PRECINCT, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"1006") != 0)
    {
        wprintf(L"pct: expected 1006 last after sort, got %s\n", buf);
        goto done;
    }

    rc = 0;
    wprintf(L"pct ok\n");

done:
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"pct test failed\n");
    }
    return rc;
}

static int test_duplicate_voter_ids(void)
{
    wchar_t path[MAX_PATH];
    wchar_t err[256];
    FILE *fp = NULL;
    EeVoterTable t;
    EeLoadStatus s;
    DWORD n;
    wchar_t **ids = NULL;
    uint32_t n_ids = 0;
    int rc = 1;

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path) ||
        FAILED(StringCchCatW(path, ARRAYSIZE(path), L"ee_dup_vuid.csv")))
    {
        wprintf(L"dupvuid: temp path failed\n");
        return 1;
    }
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"dupvuid: could not create %s\n", path);
        return 1;
    }
    fputs("VUID,LSTNAM,FSTNAM\n", fp);
    fputs("100,Smith,John\n", fp);
    fputs("200,Jones,Jane\n", fp);
    fputs("100,Smith,Jon\n", fp);
    fputs("300,Lee,Ann\n", fp);
    fputs("200,Jones,Janet\n", fp);
    fputs("200,Jones,Jan\n", fp);
    fclose(fp);

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok || t.row_count != 6)
    {
        wprintf(L"dupvuid: load failed %s\n", err);
        EeVoterTable_Clear(&t);
        return 1;
    }
    if (!EeVoterTable_CollectDuplicateVoterIds(&t, &ids, &n_ids) || n_ids != 2 || ids == NULL)
    {
        wprintf(L"dupvuid: expected 2 duplicate IDs, got %u\n", n_ids);
        goto done;
    }
    if (!((wcscmp(ids[0], L"100") == 0 && wcscmp(ids[1], L"200") == 0) ||
          (wcscmp(ids[0], L"200") == 0 && wcscmp(ids[1], L"100") == 0)))
    {
        wprintf(L"dupvuid: unexpected IDs %s %s\n", ids[0], ids[1]);
        goto done;
    }
    {
        uint32_t i;
        for (i = 0; i < n_ids; i++)
        {
            free(ids[i]);
        }
    }
    free(ids);
    ids = NULL;

    EeVoterTable_Clear(&t);
    EeVoterTable_Init(&t);
    if (EeVoterTable_LoadFromFile(L"test\\sample_voters.csv",
                                  &t,
                                  NULL,
                                  NULL,
                                  NULL,
                                  err,
                                  ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"dupvuid: sample load failed %s\n", err);
        goto done;
    }
    if (!EeVoterTable_CollectDuplicateVoterIds(&t, &ids, &n_ids) || n_ids != 0)
    {
        wprintf(L"dupvuid: sample should have no duplicates, got %u\n", n_ids);
        goto done;
    }

    rc = 0;
    wprintf(L"dupvuid ok\n");

done:
    if (ids != NULL)
    {
        uint32_t i;
        for (i = 0; i < n_ids; i++)
        {
            free(ids[i]);
        }
        free(ids);
    }
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"dupvuid test failed\n");
    }
    return rc;
}

static void free_wide_ids(wchar_t **ids, uint32_t n)
{
    uint32_t i;
    if (ids == NULL)
    {
        return;
    }
    for (i = 0; i < n; i++)
    {
        free(ids[i]);
    }
    free(ids);
}

static BOOL wide_ids_contain(wchar_t **ids, uint32_t n, const wchar_t *want)
{
    uint32_t i;
    for (i = 0; i < n; i++)
    {
        if (ids[i] != NULL && wcscmp(ids[i], want) == 0)
        {
            return TRUE;
        }
    }
    return FALSE;
}

static int test_duplicate_voters(void)
{
    wchar_t path[MAX_PATH];
    wchar_t err[256];
    FILE *fp = NULL;
    EeVoterTable t;
    EeLoadStatus s;
    DWORD n;
    wchar_t **ids = NULL;
    uint32_t n_ids = 0;
    int rc = 1;

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path) ||
        FAILED(StringCchCatW(path, ARRAYSIZE(path), L"ee_dup_voters.csv")))
    {
        wprintf(L"dupvoter: temp path failed\n");
        return 1;
    }

    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"dupvoter: could not create %s\n", path);
        return 1;
    }
    fputs("VUID,LSTNAM,FSTNAM\n", fp);
    fputs("100,Smith,John\n", fp);
    fputs("101,Smith,John\n", fp);
    fclose(fp);

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok || t.row_count != 2)
    {
        wprintf(L"dupvoter: no-dob load failed %s\n", err);
        EeVoterTable_Clear(&t);
        return 1;
    }
    if (EeVoterTable_FindBirthdateColumn(&t) != -1)
    {
        wprintf(L"dupvoter: expected no birth date column\n");
        goto done;
    }
    if (!EeVoterTable_CollectDuplicateVotersByNameDob(&t, &ids, &n_ids) || n_ids != 0)
    {
        wprintf(L"dupvoter: no-dob collect expected 0, got %u\n", n_ids);
        goto done;
    }
    EeVoterTable_Clear(&t);

    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"dupvoter: could not create %s\n", path);
        return 1;
    }
    fputs("VUID,LSTNAM,FSTNAM,Birth Date\n", fp);
    fputs("100,Smith,John,1/15/1990\n", fp);
    fputs("200,Jones,Jane,2/20/1985\n", fp);
    fputs("101,Smith,John,01/15/1990\n", fp);
    fputs("300,Smith,John,3/1/1991\n", fp);
    fputs("400,Lee,Ann,1/15/1990\n", fp);
    fputs("201,Jones,Jane,2/20/1985\n", fp);
    fputs(",Smith,John,1/15/1990\n", fp);
    fclose(fp);

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok || t.row_count != 7)
    {
        wprintf(L"dupvoter: load failed %s\n", err);
        goto done;
    }
    if (EeVoterTable_FindBirthdateColumn(&t) < 0)
    {
        wprintf(L"dupvoter: Birth Date column not found\n");
        goto done;
    }
    if (!EeVoterTable_CollectDuplicateVotersByNameDob(&t, &ids, &n_ids) || n_ids != 4 ||
        ids == NULL)
    {
        wprintf(L"dupvoter: expected 4 duplicate voter IDs, got %u\n", n_ids);
        goto done;
    }
    if (!wide_ids_contain(ids, n_ids, L"100") || !wide_ids_contain(ids, n_ids, L"101") ||
        !wide_ids_contain(ids, n_ids, L"200") || !wide_ids_contain(ids, n_ids, L"201"))
    {
        wprintf(L"dupvoter: unexpected IDs\n");
        goto done;
    }
    if (wide_ids_contain(ids, n_ids, L"300") || wide_ids_contain(ids, n_ids, L"400"))
    {
        wprintf(L"dupvoter: unique name/DOB rows were treated as duplicates\n");
        goto done;
    }
    free_wide_ids(ids, n_ids);
    ids = NULL;
    n_ids = 0;
    EeVoterTable_Clear(&t);

    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"dupvoter: could not create %s\n", path);
        return 1;
    }
    fputs("VUID,LSTNAM,FSTNAM,DOB\n", fp);
    fputs("1,Able,Ann,1/1/2000\n", fp);
    fputs("2,Baker,Bob,1/1/2000\n", fp);
    fclose(fp);

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok)
    {
        wprintf(L"dupvoter: dob-header load failed %s\n", err);
        goto done;
    }
    if (EeVoterTable_FindBirthdateColumn(&t) < 0)
    {
        wprintf(L"dupvoter: DOB column not found\n");
        goto done;
    }
    if (!EeVoterTable_CollectDuplicateVotersByNameDob(&t, &ids, &n_ids) || n_ids != 0)
    {
        wprintf(L"dupvoter: unique names expected 0, got %u\n", n_ids);
        goto done;
    }
    EeVoterTable_Clear(&t);

    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"dupvoter: could not create %s\n", path);
        return 1;
    }
    fputs("VUID,LSTNAM,FSTNAM,Birth_Day,EDRDAT\n", fp);
    fputs("1,Smith,John,15,20200115\n", fp);
    fputs("2,Smith,John,15,20200115\n", fp);
    fclose(fp);

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok)
    {
        wprintf(L"dupvoter: birth-day load failed %s\n", err);
        goto done;
    }
    if (EeVoterTable_FindBirthdateColumn(&t) != -1)
    {
        wprintf(L"dupvoter: Birth_Day / EDRDAT should not count as DOB\n");
        goto done;
    }

    EeVoterTable_Clear(&t);
    EeVoterTable_Init(&t);
    if (EeVoterTable_LoadFromFile(L"test\\sample_voters.csv",
                                  &t,
                                  NULL,
                                  NULL,
                                  NULL,
                                  err,
                                  ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"dupvoter: sample load failed %s\n", err);
        goto done;
    }
    if (EeVoterTable_FindBirthdateColumn(&t) != -1)
    {
        wprintf(L"dupvoter: sample should have no birth date column\n");
        goto done;
    }

    rc = 0;
    wprintf(L"dupvoter ok\n");

done:
    free_wide_ids(ids, n_ids);
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"dupvoter test failed\n");
    }
    return rc;
}

static int test_partial_birthdate(void)
{
    wchar_t path[MAX_PATH];
    wchar_t err[256];
    wchar_t buf[64];
    FILE *fp = NULL;
    EeVoterTable t;
    EeFilterSet set;
    EeFilterRule r;
    EeLoadStatus s;
    DWORD n;
    int dob;
    int rc = 1;

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path) ||
        FAILED(StringCchCatW(path, ARRAYSIZE(path), L"ee_dob_partial.csv")))
    {
        wprintf(L"dobpart: temp path failed\n");
        return 1;
    }
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"dobpart: could not create %s\n", path);
        return 1;
    }
    fputs("VUID,Birthdate\n", fp);
    fputs("1,2004\n", fp);
    fputs("2,*/*/2005\n", fp);
    fputs("3,**/**/2005\n", fp);
    fputs("4,6/15/2005\n", fp);
    fputs("5,2006\n", fp);
    fclose(fp);

    EeVoterTable_Init(&t);
    EeFilter_Init(&set);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok || t.row_count != 5)
    {
        wprintf(L"dobpart: load failed %s\n", err);
        goto done;
    }
    dob = find_column(&t, L"Birthdate");
    if (dob < 0 || !t.column_is_date[dob] || !EeVoterTable_ColumnIsNumericOrDate(&t, (uint32_t)dob))
    {
        wprintf(L"dobpart: Birthdate should be a date column\n");
        goto done;
    }
    if (!EeVoterTable_ParseDateYmdW(L"2004", NULL) ||
        !EeVoterTable_ParseDateYmdW(L"*/*/2005", NULL) ||
        !EeVoterTable_ParseDateYmdW(L"**/**/2005", NULL) ||
        EeVoterTable_ParseDateYmdW(L"abc", NULL))
    {
        wprintf(L"dobpart: year/mask parse mismatch\n");
        goto done;
    }

    if (!EeVoterTable_SortByColumn(&t, (uint32_t)dob))
    {
        wprintf(L"dobpart: sort failed\n");
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 0, (uint32_t)dob, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"2004") != 0)
    {
        wprintf(L"dobpart: expected 2004 first, got %s\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 3, (uint32_t)dob, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"6/15/2005") != 0)
    {
        wprintf(L"dobpart: expected 6/15/2005 after year-only 2005, got %s\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 4, (uint32_t)dob, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"2006") != 0)
    {
        wprintf(L"dobpart: expected 2006 last, got %s\n", buf);
        goto done;
    }

    r = make_rule((uint32_t)dob, EeRel_LessThan, EeFilt_Include, L"2006", TRUE);
    if (!EeFilter_RuleIsValid(&r, &t) || !EeFilter_Add(&set, &r) || count_accepted(&set, &t) != 4)
    {
        wprintf(L"dobpart: less than 2006 expected 4 rows\n");
        goto done;
    }

    rc = 0;
    wprintf(L"dobpart ok\n");

done:
    EeFilter_Clear(&set);
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"dobpart test failed\n");
    }
    return rc;
}

static int test_mark_duplicates(void)
{
    wchar_t path[MAX_PATH];
    wchar_t err[256];
    FILE *fp = NULL;
    EeVoterTable t;
    EeLoadStatus s;
    DWORD n;
    uint8_t *marks = NULL;
    uint32_t count = 0;
    int rc = 1;

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path) ||
        FAILED(StringCchCatW(path, ARRAYSIZE(path), L"ee_mark_dups.csv")))
    {
        wprintf(L"markdup: temp path failed\n");
        return 1;
    }

    /* Voter-ID duplicates: 100 x2, 200 x3, 300 x1 -> 5 marked physical rows. */
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"markdup: could not create %s\n", path);
        return 1;
    }
    fputs("VUID,LSTNAM,FSTNAM\n", fp);
    fputs("100,Smith,John\n", fp);
    fputs("200,Jones,Jane\n", fp);
    fputs("100,Smith,Jon\n", fp);
    fputs("300,Lee,Ann\n", fp);
    fputs("200,Jones,Janet\n", fp);
    fputs("200,Jones,Jan\n", fp);
    fclose(fp);

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok || t.row_count != 6)
    {
        wprintf(L"markdup: vuid load failed %s\n", err);
        EeVoterTable_Clear(&t);
        return 1;
    }
    marks = (uint8_t *)calloc(t.row_count, 1);
    if (marks == NULL)
    {
        wprintf(L"markdup: out of memory\n");
        goto done;
    }
    if (!EeVoterTable_MarkDuplicateVoterIds(&t, marks, &count, NULL, NULL, NULL) || count != 5)
    {
        wprintf(L"markdup: vuid expected 5 marked, got %u\n", count);
        goto done;
    }
    if (!marks[0] || !marks[1] || !marks[2] || marks[3] || !marks[4] || !marks[5])
    {
        wprintf(L"markdup: vuid marked the wrong rows\n");
        goto done;
    }
    free(marks);
    marks = NULL;
    count = 0;
    EeVoterTable_Clear(&t);

    /* Name + DOB duplicates, including an empty-VUID row: rows 0/2/6 share
     * Smith/John/1990-01-15 and rows 1/5 share Jones/Jane -> 5 marked. */
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"markdup: could not create %s\n", path);
        return 1;
    }
    fputs("VUID,LSTNAM,FSTNAM,Birth Date\n", fp);
    fputs("100,Smith,John,1/15/1990\n", fp);
    fputs("200,Jones,Jane,2/20/1985\n", fp);
    fputs("101,Smith,John,01/15/1990\n", fp);
    fputs("300,Smith,John,3/1/1991\n", fp);
    fputs("400,Lee,Ann,1/15/1990\n", fp);
    fputs("201,Jones,Jane,2/20/1985\n", fp);
    fputs(",Smith,John,1/15/1990\n", fp);
    fclose(fp);

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok || t.row_count != 7)
    {
        wprintf(L"markdup: namedob load failed %s\n", err);
        goto done;
    }
    marks = (uint8_t *)calloc(t.row_count, 1);
    if (marks == NULL)
    {
        wprintf(L"markdup: out of memory\n");
        goto done;
    }
    if (!EeVoterTable_MarkDuplicateVotersByNameDob(&t, marks, &count, NULL, NULL, NULL) ||
        count != 5)
    {
        wprintf(L"markdup: namedob expected 5 marked, got %u\n", count);
        goto done;
    }
    if (!marks[0] || !marks[1] || !marks[2] || marks[3] || marks[4] || !marks[5] || !marks[6])
    {
        wprintf(L"markdup: namedob marked the wrong rows\n");
        goto done;
    }

    rc = 0;
    wprintf(L"markdup ok\n");

done:
    free(marks);
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"markdup test failed\n");
    }
    return rc;
}

static int test_value_counts(void)
{
    wchar_t path[MAX_PATH];
    wchar_t err[256];
    FILE *fp = NULL;
    EeVoterTable t;
    EeLoadStatus s;
    DWORD n;
    EeValueCount *items = NULL;
    uint32_t count = 0;
    uint32_t blank = 0;
    int col;
    uint32_t i;
    uint32_t austin = 0, dallas = 0, houston = 0, other = 0;
    int rc = 1;

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path) ||
        FAILED(StringCchCatW(path, ARRAYSIZE(path), L"ee_valcounts.csv")))
    {
        wprintf(L"valcount: temp path failed\n");
        return 1;
    }
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        wprintf(L"valcount: could not create %s\n", path);
        return 1;
    }
    fputs("VUID,City\n", fp);
    fputs("1,Austin\n", fp);
    fputs("2,austin\n", fp); /* case-insensitive grouping with row 1 */
    fputs("3,Dallas\n", fp);
    fputs("4,Austin\n", fp);
    fputs("5,Houston\n", fp);
    fputs("6,\n", fp); /* empty -> ignored */
    fclose(fp);

    EeVoterTable_Init(&t);
    err[0] = L'\0';
    s = EeVoterTable_LoadFromFile(path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok || t.row_count != 6)
    {
        wprintf(L"valcount: load failed %s\n", err);
        EeVoterTable_Clear(&t);
        return 1;
    }
    col = find_column(&t, L"City");
    if (col < 0)
    {
        wprintf(L"valcount: City column not found\n");
        goto done;
    }
    if (!EeVoterTable_CollectValueCounts(&t, (uint32_t)col, &items, &count, &blank) || count != 3 ||
        blank != 1 || items == NULL)
    {
        wprintf(L"valcount: expected 3 distinct cities + 1 blank, got %u / %u\n", count, blank);
        goto done;
    }
    for (i = 0; i < count; i++)
    {
        if (_wcsicmp(items[i].value, L"Austin") == 0)
        {
            austin = items[i].count;
        }
        else if (_wcsicmp(items[i].value, L"Dallas") == 0)
        {
            dallas = items[i].count;
        }
        else if (_wcsicmp(items[i].value, L"Houston") == 0)
        {
            houston = items[i].count;
        }
        else
        {
            other++;
        }
    }
    if (austin != 3 || dallas != 1 || houston != 1 || other != 0)
    {
        wprintf(L"valcount: bad counts austin=%u dallas=%u houston=%u other=%u\n",
                austin,
                dallas,
                houston,
                other);
        goto done;
    }

    rc = 0;
    wprintf(L"valcount ok\n");

done:
    EeVoterTable_FreeValueCounts(items, count);
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"valcount test failed\n");
    }
    return rc;
}

/* Write @p contents to a temp file named @p leaf; load it into @p t.
 * Returns TRUE on success (caller clears @p t and deletes nothing else). */
static BOOL cmp_write_and_load(const wchar_t *leaf, const char *contents, EeVoterTable *t)
{
    wchar_t path[MAX_PATH];
    wchar_t err[256];
    FILE *fp = NULL;
    DWORD n;

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path) || FAILED(StringCchCatW(path, ARRAYSIZE(path), leaf)))
    {
        return FALSE;
    }
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL)
    {
        return FALSE;
    }
    fputs(contents, fp);
    fclose(fp);

    EeVoterTable_Init(t);
    err[0] = L'\0';
    if (EeVoterTable_LoadFromFile(path, t, NULL, NULL, NULL, err, ARRAYSIZE(err)) !=
        EeLoadStatus_Ok)
    {
        DeleteFileW(path);
        wprintf(L"cmp: load failed %s\n", err);
        return FALSE;
    }
    DeleteFileW(path);
    return TRUE;
}

static int test_compare(void)
{
    EeVoterTable a;
    EeVoterTable b;
    uint8_t *class_a = NULL;
    uint8_t *class_b = NULL;
    EeCompareResult r;
    int rc = 1;
    BOOL a_ok = FALSE;
    BOOL b_ok = FALSE;

    /* Header maps Voter ID / Precinct / Name (Last+First) / Address. Each matched
     * row exercises one change kind; only the intended field differs per row. */
    a_ok = cmp_write_and_load(L"ee_cmp_a.csv",
                              "VUID,PCTCOD,LSTNAM,FSTNAM,Residential Address\n"
                              "1,101,Smith,John,100 Main St\n"    /* identical */
                              "2,101,Meyer,Anne,200 Oak Ave\n"    /* name minor (Meyer->Meyers) */
                              "3,101,Garcia,Carlos,300 Pine Rd\n" /* addr minor (300->301) */
                              "4,101,Brown,Robert,400 Elm St\n"   /* addr major (moved) */
                              "5,101,Lee,Ann,500 Cedar Ln\n"      /* precinct changed (101->205) */
                              "6,102,Davis,Major,600 Birch St\n"  /* name major */
                              "7,103,Only,Aaa,700 Only Rd\n"      /* only in A */
                              ",104,Blank,Voter,800 Blank St\n",  /* blank ID -> only in A */
                              &a);
    b_ok = cmp_write_and_load(
        L"ee_cmp_b.csv",
        "VUID,PCTCOD,LSTNAM,FSTNAM,Residential Address\n"
        "1,101,Smith,John,100 Main St\n"              /* identical */
        "2,101,Meyers,Anne,200 Oak Ave\n"             /* name minor */
        "3,101,Garcia,Carlos,301 Pine Rd\n"           /* addr minor */
        "4,210,Brown,Robert,9900 Zephyr Blvd Apt 7\n" /* addr major (+pct: suppressed) */
        "5,205,Lee,Ann,500 Cedar Ln\n"                /* precinct changed */
        "6,102,Wellington,Bartholomew,600 Birch St\n" /* name major */
        "8,103,New,Bbb,900 New Rd\n"                  /* only in B */
        ",105,Other,Blank,950 Other St\n",            /* blank ID -> only in B */
        &b);
    if (!a_ok || !b_ok)
    {
        goto done;
    }
    if (a.row_count != 8 || b.row_count != 8)
    {
        wprintf(L"cmp: expected 8 rows each, got %u / %u\n", a.row_count, b.row_count);
        goto done;
    }

    class_a = (uint8_t *)calloc(a.row_count, 1);
    class_b = (uint8_t *)calloc(b.row_count, 1);
    if (class_a == NULL || class_b == NULL)
    {
        wprintf(L"cmp: out of memory\n");
        goto done;
    }
    if (!EeVoterTable_CompareByVoterId(&a, &b, class_a, class_b, &r, NULL, NULL, NULL))
    {
        wprintf(L"cmp: compare failed\n");
        goto done;
    }

    if (r.only_a != 2 || r.identical_a != 1 || r.name_minor_a != 1 || r.name_major_a != 1 ||
        r.addr_minor_a != 1 || r.addr_major_a != 1 || r.pct_changed_a != 1)
    {
        wprintf(L"cmp: bad A counts only=%u id=%u nmin=%u nmaj=%u amin=%u amaj=%u pct=%u\n",
                r.only_a,
                r.identical_a,
                r.name_minor_a,
                r.name_major_a,
                r.addr_minor_a,
                r.addr_major_a,
                r.pct_changed_a);
        goto done;
    }
    if (r.only_b != 2 || r.identical_b != 1 || r.name_minor_b != 1 || r.name_major_b != 1 ||
        r.addr_minor_b != 1 || r.addr_major_b != 1 || r.pct_changed_b != 1)
    {
        wprintf(L"cmp: bad B counts only=%u id=%u nmin=%u nmaj=%u amin=%u amaj=%u pct=%u\n",
                r.only_b,
                r.identical_b,
                r.name_minor_b,
                r.name_major_b,
                r.addr_minor_b,
                r.addr_major_b,
                r.pct_changed_b);
        goto done;
    }
    /* Spot-check a few per-row bit sets on the A side. */
    if (!(class_a[0] & EE_CMP_MATCHED) || (class_a[0] & EE_CMP_CHANGE_BITS) != 0)
    {
        wprintf(L"cmp: row0 should be identical, got 0x%02X\n", class_a[0]);
        goto done;
    }
    if (class_a[1] != (uint8_t)(EE_CMP_MATCHED | EE_CMP_NAME_MINOR) ||
        class_a[3] != (uint8_t)(EE_CMP_MATCHED | EE_CMP_ADDR_MAJOR) ||
        class_a[4] != (uint8_t)(EE_CMP_MATCHED | EE_CMP_PCT_CHANGED) ||
        class_a[6] != EE_CMP_ONLY_HERE || class_a[7] != EE_CMP_ONLY_HERE)
    {
        wprintf(L"cmp: bad A bits n=0x%02X am=0x%02X pct=0x%02X only=0x%02X blank=0x%02X\n",
                class_a[1],
                class_a[3],
                class_a[4],
                class_a[6],
                class_a[7]);
        goto done;
    }

    rc = 0;
    wprintf(L"cmp ok\n");

done:
    free(class_a);
    free(class_b);
    if (a_ok)
    {
        EeVoterTable_Clear(&a);
    }
    if (b_ok)
    {
        EeVoterTable_Clear(&b);
    }
    if (rc != 0)
    {
        wprintf(L"cmp test failed\n");
    }
    return rc;
}

static int test_preamble_skip(void)
{
    EeVoterTable t;
    int rc = 1;
    BOOL loaded;

    /* Line 1 is a portal banner padded with empty cells; the real header is on
     * line 2 (no address columns). The loader must skip the banner. */
    loaded = cmp_write_and_load(
        L"ee_preamble.csv",
        "TX 20260501 Submissions 07-23-2026_09-21-12,,,,,,,,\n"
        "ID_County_VR,Reg_Precinct,VID,VUID,Name_Last,Name_First,Name_Middle,Name_Suffix,DOD\n"
        "Travis,358,TX1002114877,1002114877,HUDSON,BERTHA,DEAN,,2016-11-02\n",
        &t);
    if (!loaded)
    {
        wprintf(L"preamble: load failed\n");
        return 1;
    }
    if (t.row_count != 1)
    {
        wprintf(L"preamble: expected 1 data row, got %u\n", t.row_count);
        goto done;
    }
    if (strcmp(EeVoterTable_GetCellUtf8(&t, 0, EE_COL_VOTER_ID), "1002114877") != 0)
    {
        wprintf(L"preamble: Voter ID not normalized (got '%S')\n",
                EeVoterTable_GetCellUtf8(&t, 0, EE_COL_VOTER_ID));
        goto done;
    }
    if (strcmp(EeVoterTable_GetCellUtf8(&t, 0, EE_COL_PRECINCT), "358") != 0)
    {
        wprintf(L"preamble: Precinct wrong (got '%S')\n",
                EeVoterTable_GetCellUtf8(&t, 0, EE_COL_PRECINCT));
        goto done;
    }
    if (strstr(EeVoterTable_GetCellUtf8(&t, 0, EE_COL_NAME), "HUDSON") == NULL)
    {
        wprintf(L"preamble: Name missing (got '%S')\n",
                EeVoterTable_GetCellUtf8(&t, 0, EE_COL_NAME));
        goto done;
    }

    rc = 0;
    wprintf(L"preamble ok\n");

done:
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"preamble test failed\n");
    }
    return rc;
}

static int test_id_voter_header(void)
{
    EeVoterTable t;
    int rc = 1;

    /* "ID_VOTER" should map to the normalized Voter ID column. */
    if (!cmp_write_and_load(L"ee_idvoter.csv",
                            "ID_VOTER,PCTCOD,LSTNAM,FSTNAM\n"
                            "1002114877,358,HUDSON,BERTHA\n",
                            &t))
    {
        wprintf(L"idvoter: load failed\n");
        return 1;
    }
    if (t.row_count != 1)
    {
        wprintf(L"idvoter: expected 1 row, got %u\n", t.row_count);
        goto done;
    }
    if (strcmp(EeVoterTable_GetCellUtf8(&t, 0, EE_COL_VOTER_ID), "1002114877") != 0)
    {
        wprintf(L"idvoter: Voter ID not mapped (got '%S')\n",
                EeVoterTable_GetCellUtf8(&t, 0, EE_COL_VOTER_ID));
        goto done;
    }
    EeVoterTable_Clear(&t);

    /* Dallas County in-person roster style: "State ID" is Texas's statewide voter ID
     * (VUID), not the residence State column. It must map to Voter ID, and must not
     * leak into the normalized Address. */
    if (!cmp_write_and_load(L"ee_stateid.csv",
                            "Name,State ID,Address,Polling Place,Date,Precinct,Split,Party\n"
                            "\"Hudson, Bertha\",1002114877,100 MAIN ST,Site 3,03/03/2026,358,A,REP\n",
                            &t))
    {
        wprintf(L"idvoter: State ID load failed\n");
        return 1;
    }
    if (strcmp(EeVoterTable_GetCellUtf8(&t, 0, EE_COL_VOTER_ID), "1002114877") != 0)
    {
        wprintf(L"idvoter: 'State ID' not mapped to Voter ID (got '%S')\n",
                EeVoterTable_GetCellUtf8(&t, 0, EE_COL_VOTER_ID));
        goto done;
    }
    if (strstr(EeVoterTable_GetCellUtf8(&t, 0, EE_COL_ADDRESS), "1002114877") != NULL)
    {
        wprintf(L"idvoter: 'State ID' leaked into Address ('%S')\n",
                EeVoterTable_GetCellUtf8(&t, 0, EE_COL_ADDRESS));
        goto done;
    }

    rc = 0;
    wprintf(L"idvoter ok\n");

done:
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"idvoter test failed\n");
    }
    return rc;
}

static int test_compare_formatting(void)
{
    EeVoterTable a;
    EeVoterTable b;
    uint8_t *class_a = NULL;
    uint8_t *class_b = NULL;
    EeCompareResult r;
    int rc = 1;
    BOOL a_ok = FALSE;
    BOOL b_ok = FALSE;

    /* Same voter/address; the addresses differ only by commas before city/state
     * (as happens when one file supplies a full address line and the other parts).
     * The compare must treat them as unchanged. */
    a_ok = cmp_write_and_load(L"ee_cmpfmt_a.csv",
                              "VUID,PCTCOD,LSTNAM,FSTNAM,Residential Address\n"
                              "1,101,Smith,John,100 MAIN ST AUSTIN TX 78701\n",
                              &a);
    b_ok = cmp_write_and_load(L"ee_cmpfmt_b.csv",
                              "VUID,PCTCOD,LSTNAM,FSTNAM,Residential Address\n"
                              "1,101,Smith,John,\"100 MAIN ST, AUSTIN, TX 78701\"\n",
                              &b);
    if (!a_ok || !b_ok)
    {
        goto done;
    }
    class_a = (uint8_t *)calloc(a.row_count ? a.row_count : 1, 1);
    class_b = (uint8_t *)calloc(b.row_count ? b.row_count : 1, 1);
    if (class_a == NULL || class_b == NULL)
    {
        wprintf(L"cmpfmt: out of memory\n");
        goto done;
    }
    if (!EeVoterTable_CompareByVoterId(&a, &b, class_a, class_b, &r, NULL, NULL, NULL))
    {
        wprintf(L"cmpfmt: compare failed\n");
        goto done;
    }
    if (r.identical_a != 1 || r.addr_minor_a != 0 || r.addr_major_a != 0 || r.name_minor_a != 0 ||
        r.name_major_a != 0 || r.pct_changed_a != 0 || r.only_a != 0)
    {
        wprintf(L"cmpfmt: comma-only address flagged as change "
                L"(id=%u amin=%u amaj=%u nmin=%u nmaj=%u pct=%u only=%u)\n",
                r.identical_a,
                r.addr_minor_a,
                r.addr_major_a,
                r.name_minor_a,
                r.name_major_a,
                r.pct_changed_a,
                r.only_a);
        goto done;
    }

    rc = 0;
    wprintf(L"cmpfmt ok\n");

done:
    free(class_a);
    free(class_b);
    if (a_ok)
    {
        EeVoterTable_Clear(&a);
    }
    if (b_ok)
    {
        EeVoterTable_Clear(&b);
    }
    if (rc != 0)
    {
        wprintf(L"cmpfmt test failed\n");
    }
    return rc;
}

static int test_compare_missing_state(void)
{
    EeVoterTable a;
    EeVoterTable b;
    uint8_t *class_a = NULL;
    uint8_t *class_b = NULL;
    EeCompareResult r;
    int rc = 1;
    BOOL a_ok = FALSE;
    BOOL b_ok = FALSE;

    /* File A has the state token; file B omits it. Same residence -> not a change
     * (ZIP already encodes the state). Voter 2 is address-confidential and the two
     * exports mask it differently (A: inferred state appended to a single mask, as the
     * SOS list does; B: every part masked) -> the same redacted value, not a change. */
    a_ok = cmp_write_and_load(L"ee_cmpstate_a.csv",
                              "VUID,PCTCOD,LSTNAM,FSTNAM,Residential Address\n"
                              "1,101,Smith,John,100 MAIN ST AUSTIN TX 78701\n"
                              "2,126,Hall,Steven,\"*****, TX\"\n"
                              "3,127,Doe,Jane,\"*****, TX\"\n",
                              &a);
    /* Voter 3's mask leaves the street type and ZIP+4 dash visible -- still redacted. */
    b_ok = cmp_write_and_load(L"ee_cmpstate_b.csv",
                              "VUID,PCTCOD,LSTNAM,FSTNAM,Residential Address\n"
                              "1,101,Smith,John,100 MAIN ST AUSTIN 78701\n"
                              "2,126,Hall,Steven,\"*** *** *** ***, ***, ***\"\n"
                              "3,127,Doe,Jane,\"*** *** RD *** -***, ***, ***\"\n",
                              &b);
    if (!a_ok || !b_ok)
    {
        goto done;
    }
    class_a = (uint8_t *)calloc(a.row_count ? a.row_count : 1, 1);
    class_b = (uint8_t *)calloc(b.row_count ? b.row_count : 1, 1);
    if (class_a == NULL || class_b == NULL)
    {
        wprintf(L"cmpstate: out of memory\n");
        goto done;
    }
    if (!EeVoterTable_CompareByVoterId(&a, &b, class_a, class_b, &r, NULL, NULL, NULL))
    {
        wprintf(L"cmpstate: compare failed\n");
        goto done;
    }
    if (r.identical_a != 3 || r.addr_minor_a != 0 || r.addr_major_a != 0)
    {
        wprintf(L"cmpstate: missing-state or masked address flagged (id=%u amin=%u amaj=%u)\n",
                r.identical_a,
                r.addr_minor_a,
                r.addr_major_a);
        goto done;
    }

    rc = 0;
    wprintf(L"cmpstate ok\n");

done:
    free(class_a);
    free(class_b);
    if (a_ok)
    {
        EeVoterTable_Clear(&a);
    }
    if (b_ok)
    {
        EeVoterTable_Clear(&b);
    }
    if (rc != 0)
    {
        wprintf(L"cmpstate test failed\n");
    }
    return rc;
}

static int test_compare_zip4(void)
{
    EeVoterTable a;
    EeVoterTable b;
    uint8_t *class_a = NULL;
    uint8_t *class_b = NULL;
    EeCompareResult r;
    int rc = 1;
    BOOL a_ok = FALSE;
    BOOL b_ok = FALSE;

    /* Same residence; one file has ZIP5, the other ZIP5-4. Not a change. */
    a_ok = cmp_write_and_load(L"ee_cmpzip_a.csv",
                              "VUID,PCTCOD,LSTNAM,FSTNAM,Residential Address\n"
                              "1,101,Smith,John,100 MAIN ST AUSTIN TX 78702\n",
                              &a);
    b_ok = cmp_write_and_load(L"ee_cmpzip_b.csv",
                              "VUID,PCTCOD,LSTNAM,FSTNAM,Residential Address\n"
                              "1,101,Smith,John,100 MAIN ST AUSTIN TX 78702-1234\n",
                              &b);
    if (!a_ok || !b_ok)
    {
        goto done;
    }
    class_a = (uint8_t *)calloc(a.row_count ? a.row_count : 1, 1);
    class_b = (uint8_t *)calloc(b.row_count ? b.row_count : 1, 1);
    if (class_a == NULL || class_b == NULL)
    {
        wprintf(L"cmpzip: out of memory\n");
        goto done;
    }
    if (!EeVoterTable_CompareByVoterId(&a, &b, class_a, class_b, &r, NULL, NULL, NULL))
    {
        wprintf(L"cmpzip: compare failed\n");
        goto done;
    }
    if (r.identical_a != 1 || r.addr_minor_a != 0 || r.addr_major_a != 0)
    {
        wprintf(L"cmpzip: ZIP+4-only difference flagged (id=%u amin=%u amaj=%u)\n",
                r.identical_a,
                r.addr_minor_a,
                r.addr_major_a);
        goto done;
    }

    rc = 0;
    wprintf(L"cmpzip ok\n");

done:
    free(class_a);
    free(class_b);
    if (a_ok)
    {
        EeVoterTable_Clear(&a);
    }
    if (b_ok)
    {
        EeVoterTable_Clear(&b);
    }
    if (rc != 0)
    {
        wprintf(L"cmpzip test failed\n");
    }
    return rc;
}

static int test_compare_diffs(void)
{
    EeVoterTable a;
    EeVoterTable b;
    EeCompareDiff *diffs = NULL;
    uint32_t n = 0;
    int rc = 1;
    BOOL a_ok = FALSE;
    BOOL b_ok = FALSE;

    a_ok = cmp_write_and_load(L"ee_cmpdiff_a.csv",
                              "VUID,PCTCOD,LSTNAM,FSTNAM,Residential Address\n"
                              "1,101,Smith,John,100 Main St\n"  /* identical */
                              "2,101,Jones,Jane,200 Oak Ave\n", /* name minor + addr major */
                              &a);
    b_ok = cmp_write_and_load(L"ee_cmpdiff_b.csv",
                              "VUID,PCTCOD,LSTNAM,FSTNAM,Residential Address\n"
                              "1,101,Smith,John,100 Main St\n"
                              "2,101,Jones,Janet,999 New Blvd\n",
                              &b);
    if (!a_ok || !b_ok)
    {
        goto done;
    }
    if (!EeVoterTable_CollectDifferences(&a, &b, &diffs, &n, NULL, NULL, NULL))
    {
        wprintf(L"cmpdiff: collect failed\n");
        goto done;
    }
    if (n != 1 || diffs == NULL)
    {
        wprintf(L"cmpdiff: expected 1 diff, got %u\n", n);
        goto done;
    }
    if (diffs[0].row_a != 1 || diffs[0].row_b != 1)
    {
        wprintf(L"cmpdiff: bad pairing a=%u b=%u\n", diffs[0].row_a, diffs[0].row_b);
        goto done;
    }
    if (!(diffs[0].bits & EE_CMP_NAME_MINOR) || !(diffs[0].bits & EE_CMP_ADDR_MAJOR) ||
        (diffs[0].bits & EE_CMP_PCT_CHANGED))
    {
        wprintf(L"cmpdiff: bad bits 0x%02X\n", diffs[0].bits);
        goto done;
    }

    rc = 0;
    wprintf(L"cmpdiff ok\n");

done:
    free(diffs);
    if (a_ok)
    {
        EeVoterTable_Clear(&a);
    }
    if (b_ok)
    {
        EeVoterTable_Clear(&b);
    }
    if (rc != 0)
    {
        wprintf(L"cmpdiff test failed\n");
    }
    return rc;
}

/* Round-trip the registry-backed settings through a throwaway test key so the
 * user's real options are never touched (tag: settings). */
static int test_settings_roundtrip(void)
{
    static const wchar_t k_TestKey[] = L"Software\\WheelGroupTech\\ElectionExplorer Test";
    EeSettings a;
    EeSettings b;
    int rc = 0;

    /* A missing key must yield defaults and report FALSE. */
    RegDeleteKeyW(HKEY_CURRENT_USER, k_TestKey);
    EeSettings_Defaults(&a);
    ZeroMemory(&b, sizeof(b));
    if (EeSettings_LoadFrom(k_TestKey, &b))
    {
        wprintf(L"settings: load of absent key should return FALSE\n");
        rc = 1;
    }
    if (b.zoom_percent != a.zoom_percent || b.map_engine != a.map_engine ||
        b.copy_prepend_normalized != a.copy_prepend_normalized ||
        b.name_surname_first != a.name_surname_first ||
        b.cvr_merge_writeins != a.cvr_merge_writeins)
    {
        wprintf(L"settings: absent key did not yield defaults\n");
        rc = 1;
    }
    if (!a.cvr_merge_writeins || !a.results_show_vote_types || !b.results_show_vote_types)
    {
        wprintf(L"settings: cvr_merge_writeins / results_show_vote_types default should be TRUE\n");
        rc = 1;
    }
    /* The Windows… dialog's remembered placement starts out "not saved" (all zero), which
     * is what makes the dialog center itself on the window that opened it. */
    {
        int i;
        if (b.winlist_x != 0 || b.winlist_y != 0 || b.winlist_w != 0 || b.winlist_h != 0)
        {
            wprintf(L"settings: window-list placement should default to 0\n");
            rc = 1;
        }
        for (i = 0; i < EE_WINLIST_NCOLS; i++)
        {
            if (b.winlist_cols[i] != 0)
            {
                wprintf(L"settings: window-list column %d should default to 0\n", i);
                rc = 1;
            }
        }
    }

    /* Round-trip a non-default set of options. */
    a.zoom_percent = 175;
    a.map_engine = 3;
    a.copy_prepend_normalized = FALSE;
    a.name_surname_first = FALSE;
    a.cvr_merge_writeins = FALSE;
    a.results_show_vote_types = FALSE;
    a.winlist_x = -1280; /* a saved position on a monitor left of the primary */
    a.winlist_y = 40;
    a.winlist_w = 1024;
    a.winlist_h = 512;
    {
        int i;
        for (i = 0; i < EE_WINLIST_NCOLS; i++)
        {
            a.winlist_cols[i] = 90 + 10 * i; /* each column its own width */
        }
    }
    if (!EeSettings_SaveTo(k_TestKey, &a))
    {
        wprintf(L"settings: SaveTo failed\n");
        rc = 1;
    }
    ZeroMemory(&b, sizeof(b));
    if (!EeSettings_LoadFrom(k_TestKey, &b))
    {
        wprintf(L"settings: LoadFrom of saved key failed\n");
        rc = 1;
    }
    if (b.zoom_percent != 175 || b.map_engine != 3 || b.copy_prepend_normalized ||
        b.name_surname_first || b.cvr_merge_writeins || b.results_show_vote_types)
    {
        wprintf(L"settings: round-trip mismatch (zoom=%d map=%d pre=%d sur=%d mrg=%d)\n",
                b.zoom_percent,
                b.map_engine,
                (int)b.copy_prepend_normalized,
                (int)b.name_surname_first,
                (int)b.cvr_merge_writeins);
        rc = 1;
    }
    if (b.winlist_x != -1280 || b.winlist_y != 40 || b.winlist_w != 1024 || b.winlist_h != 512)
    {
        wprintf(L"settings: window-list placement round-trip mismatch (%d,%d %dx%d)\n", b.winlist_x,
                b.winlist_y, b.winlist_w, b.winlist_h);
        rc = 1;
    }
    {
        /* One registry value per column, so a width must come back on its own column. */
        int i;
        for (i = 0; i < EE_WINLIST_NCOLS; i++)
        {
            if (b.winlist_cols[i] != 90 + 10 * i)
            {
                wprintf(L"settings: window-list column %d round-trip mismatch (%d)\n", i,
                        b.winlist_cols[i]);
                rc = 1;
            }
        }
    }

    RegDeleteKeyW(HKEY_CURRENT_USER, k_TestKey);
    wprintf(L"settings roundtrip: %s\n", rc == 0 ? L"ok" : L"FAIL");
    return rc;
}

/* Author a minimal .xlsx in memory (miniz) that uses the SHARED-STRING table
 * (which the openpyxl fixture does not), a numeric cell, a boolean, and an error
 * cell, load it via EeVoterTable_LoadXlsxSheet, and verify the pipeline output
 * (tag: xlsx). */
static int test_xlsx_roundtrip(void)
{
    static const char *k_workbook =
        "<?xml version=\"1.0\"?><workbook "
        "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\" "
        "xmlns:r=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships\">"
        "<sheets><sheet name=\"Voters\" sheetId=\"1\" r:id=\"rId1\"/></sheets></workbook>";
    static const char *k_rels =
        "<?xml version=\"1.0\"?><Relationships "
        "xmlns=\"http://schemas.openxmlformats.org/package/2006/relationships\">"
        "<Relationship Id=\"rId1\" "
        "Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet\" "
        "Target=\"worksheets/sheet1.xml\"/></Relationships>";
    static const char *k_shared =
        "<?xml version=\"1.0\"?><sst "
        "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\" count=\"7\" "
        "uniqueCount=\"7\"><si><t>VUID</t></si><si><t>NAME</t></si>"
        "<si><t>Residential Address</t></si><si><t>Active</t></si><si><t>Note</t></si>"
        "<si><t>Smith, John</t></si><si><t>100 Main St Austin TX 78701</t></si></sst>";
    static const char *k_sheet =
        "<?xml version=\"1.0\"?><worksheet "
        "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\"><sheetData>"
        "<row r=\"1\"><c r=\"A1\" t=\"s\"><v>0</v></c><c r=\"B1\" t=\"s\"><v>1</v></c>"
        "<c r=\"C1\" t=\"s\"><v>2</v></c><c r=\"D1\" t=\"s\"><v>3</v></c>"
        "<c r=\"E1\" t=\"s\"><v>4</v></c></row>"
        "<row r=\"2\"><c r=\"A2\"><v>100</v></c><c r=\"B2\" t=\"s\"><v>5</v></c>"
        "<c r=\"C2\" t=\"s\"><v>6</v></c><c r=\"D2\" t=\"b\"><v>1</v></c>"
        "<c r=\"E2\" t=\"e\"><v>#DIV/0!</v></c></row></sheetData></worksheet>";

    wchar_t path[MAX_PATH];
    wchar_t err[256] = L"";
    wchar_t buf[128];
    FILE *fp = NULL;
    EeVoterTable t;
    EeLoadStatus s;
    DWORD n;
    int rc = 1;
    mz_zip_archive zip;
    void *zbuf = NULL;
    size_t zsize = 0;

    mz_zip_zero_struct(&zip);
    if (!mz_zip_writer_init_heap(&zip, 0, 0) ||
        !mz_zip_writer_add_mem(&zip,
                               "xl/workbook.xml",
                               k_workbook,
                               strlen(k_workbook),
                               MZ_DEFAULT_COMPRESSION) ||
        !mz_zip_writer_add_mem(&zip,
                               "xl/_rels/workbook.xml.rels",
                               k_rels,
                               strlen(k_rels),
                               MZ_DEFAULT_COMPRESSION) ||
        !mz_zip_writer_add_mem(&zip,
                               "xl/sharedStrings.xml",
                               k_shared,
                               strlen(k_shared),
                               MZ_DEFAULT_COMPRESSION) ||
        !mz_zip_writer_add_mem(&zip,
                               "xl/worksheets/sheet1.xml",
                               k_sheet,
                               strlen(k_sheet),
                               MZ_DEFAULT_COMPRESSION) ||
        !mz_zip_writer_finalize_heap_archive(&zip, &zbuf, &zsize))
    {
        wprintf(L"xlsx: failed to author test workbook\n");
        mz_zip_writer_end(&zip);
        return 1;
    }

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path) ||
        FAILED(StringCchCatW(path, ARRAYSIZE(path), L"ee_roundtrip.xlsx")))
    {
        wprintf(L"xlsx: temp path failed\n");
        mz_free(zbuf);
        mz_zip_writer_end(&zip);
        return 1;
    }
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL || fwrite(zbuf, 1, zsize, fp) != zsize)
    {
        wprintf(L"xlsx: could not write %s\n", path);
        if (fp != NULL)
            fclose(fp);
        mz_free(zbuf);
        mz_zip_writer_end(&zip);
        return 1;
    }
    fclose(fp);
    mz_free(zbuf);
    mz_zip_writer_end(&zip);

    EeVoterTable_Init(&t);
    s = EeVoterTable_LoadXlsxSheet(path, 0, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok || t.row_count != 1 || t.column_count != 9)
    {
        wprintf(L"xlsx: load failed s=%d rows=%u cols=%u err=%s\n",
                (int)s,
                t.row_count,
                t.column_count,
                err);
        EeVoterTable_Clear(&t);
        return 1;
    }
    /* Frozen: 0=Voter ID 1=Precinct 2=Name 3=Address; source: 4=VUID 5=NAME
     * 6=Residential Address 7=Active 8=Note. */
    EeVoterTable_GetViewCellW(&t, 0, EE_COL_VOTER_ID, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"100") != 0)
    {
        wprintf(L"xlsx: Voter ID (%s)\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 0, EE_COL_ADDRESS, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"100 Main St Austin TX 78701") != 0)
    {
        wprintf(L"xlsx: Address (%s)\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 0, 7, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"TRUE") != 0)
    {
        wprintf(L"xlsx: boolean (%s)\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 0, 8, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"#DIV/0!") != 0)
    {
        wprintf(L"xlsx: error cell (%s)\n", buf);
        goto done;
    }
    rc = 0;
    wprintf(L"xlsx ok\n");

done:
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"xlsx test failed\n");
    }
    return rc;
}

/* Phase 3: a numeric cell styled as a date must load as a date string, and a
 * number styled with a zero-pad format (e.g. a ZIP "00000") must keep its leading
 * zero. Authors a workbook with styles.xml (tag: xlsxfmt). */
static int test_xlsx_styles(void)
{
    static const char *k_workbook =
        "<?xml version=\"1.0\"?><workbook "
        "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\" "
        "xmlns:r=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships\">"
        "<sheets><sheet name=\"S\" sheetId=\"1\" r:id=\"rId1\"/></sheets></workbook>";
    static const char *k_rels =
        "<?xml version=\"1.0\"?><Relationships "
        "xmlns=\"http://schemas.openxmlformats.org/package/2006/relationships\">"
        "<Relationship Id=\"rId1\" "
        "Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet\" "
        "Target=\"worksheets/sheet1.xml\"/></Relationships>";
    static const char *k_shared =
        "<?xml version=\"1.0\"?><sst "
        "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\" count=\"3\" "
        "uniqueCount=\"3\"><si><t>VUID</t></si><si><t>BirthDate</t></si>"
        "<si><t>Postal</t></si></sst>";
    static const char *k_styles =
        "<?xml version=\"1.0\"?><styleSheet "
        "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\">"
        "<numFmts count=\"1\"><numFmt numFmtId=\"164\" formatCode=\"00000\"/></numFmts>"
        "<cellXfs count=\"3\"><xf numFmtId=\"0\"/><xf numFmtId=\"14\"/>"
        "<xf numFmtId=\"164\"/></cellXfs></styleSheet>";
    static const char *k_sheet =
        "<?xml version=\"1.0\"?><worksheet "
        "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\"><sheetData>"
        "<row r=\"1\"><c r=\"A1\" t=\"s\"><v>0</v></c><c r=\"B1\" t=\"s\"><v>1</v></c>"
        "<c r=\"C1\" t=\"s\"><v>2</v></c></row>"
        "<row r=\"2\"><c r=\"A2\"><v>100</v></c><c r=\"B2\" s=\"1\"><v>43831</v></c>"
        "<c r=\"C2\" s=\"2\"><v>7001</v></c></row></sheetData></worksheet>";

    wchar_t path[MAX_PATH];
    wchar_t err[256] = L"";
    wchar_t buf[128];
    FILE *fp = NULL;
    EeVoterTable t;
    EeLoadStatus s;
    DWORD n;
    int rc = 1;
    mz_zip_archive zip;
    void *zbuf = NULL;
    size_t zsize = 0;

    mz_zip_zero_struct(&zip);
    if (!mz_zip_writer_init_heap(&zip, 0, 0) ||
        !mz_zip_writer_add_mem(&zip,
                               "xl/workbook.xml",
                               k_workbook,
                               strlen(k_workbook),
                               MZ_DEFAULT_COMPRESSION) ||
        !mz_zip_writer_add_mem(&zip,
                               "xl/_rels/workbook.xml.rels",
                               k_rels,
                               strlen(k_rels),
                               MZ_DEFAULT_COMPRESSION) ||
        !mz_zip_writer_add_mem(&zip,
                               "xl/sharedStrings.xml",
                               k_shared,
                               strlen(k_shared),
                               MZ_DEFAULT_COMPRESSION) ||
        !mz_zip_writer_add_mem(&zip,
                               "xl/styles.xml",
                               k_styles,
                               strlen(k_styles),
                               MZ_DEFAULT_COMPRESSION) ||
        !mz_zip_writer_add_mem(&zip,
                               "xl/worksheets/sheet1.xml",
                               k_sheet,
                               strlen(k_sheet),
                               MZ_DEFAULT_COMPRESSION) ||
        !mz_zip_writer_finalize_heap_archive(&zip, &zbuf, &zsize))
    {
        wprintf(L"xlsxfmt: failed to author test workbook\n");
        mz_zip_writer_end(&zip);
        return 1;
    }

    n = GetTempPathW(ARRAYSIZE(path), path);
    if (n == 0 || n >= ARRAYSIZE(path) ||
        FAILED(StringCchCatW(path, ARRAYSIZE(path), L"ee_xlsxfmt.xlsx")))
    {
        wprintf(L"xlsxfmt: temp path failed\n");
        mz_free(zbuf);
        mz_zip_writer_end(&zip);
        return 1;
    }
    if (_wfopen_s(&fp, path, L"wb") != 0 || fp == NULL || fwrite(zbuf, 1, zsize, fp) != zsize)
    {
        wprintf(L"xlsxfmt: could not write %s\n", path);
        if (fp != NULL)
            fclose(fp);
        mz_free(zbuf);
        mz_zip_writer_end(&zip);
        return 1;
    }
    fclose(fp);
    mz_free(zbuf);
    mz_zip_writer_end(&zip);

    EeVoterTable_Init(&t);
    s = EeVoterTable_LoadXlsxSheet(path, 0, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok || t.row_count != 1)
    {
        wprintf(L"xlsxfmt: load failed s=%d rows=%u err=%s\n", (int)s, t.row_count, err);
        EeVoterTable_Clear(&t);
        return 1;
    }
    /* Source cols: 4=VUID 5=BirthDate 6=Postal. */
    EeVoterTable_GetViewCellW(&t, 0, 5, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"2020-01-01") != 0)
    {
        wprintf(L"xlsxfmt: date serial not converted (%s)\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 0, 6, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"07001") != 0)
    {
        wprintf(L"xlsxfmt: zero-pad not applied (%s)\n", buf);
        goto done;
    }
    rc = 0;
    wprintf(L"xlsxfmt ok\n");

done:
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"xlsxfmt test failed\n");
    }
    return rc;
}

/* Package a minimal .xlsx (given the full <worksheet> body) at @p path. */
static BOOL cvr_write_xlsx(const wchar_t *path, const char *sheet_xml)
{
    static const char *k_workbook =
        "<?xml version=\"1.0\"?><workbook "
        "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\" "
        "xmlns:r=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships\">"
        "<sheets><sheet name=\"CVR\" sheetId=\"1\" r:id=\"rId1\"/></sheets></workbook>";
    static const char *k_rels =
        "<?xml version=\"1.0\"?><Relationships "
        "xmlns=\"http://schemas.openxmlformats.org/package/2006/relationships\">"
        "<Relationship Id=\"rId1\" "
        "Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet\" "
        "Target=\"worksheets/sheet1.xml\"/></Relationships>";
    mz_zip_archive zip;
    void *zbuf = NULL;
    size_t zsize = 0;
    FILE *fp = NULL;
    BOOL ok = FALSE;

    mz_zip_zero_struct(&zip);
    if (mz_zip_writer_init_heap(&zip, 0, 0) &&
        mz_zip_writer_add_mem(&zip,
                              "xl/workbook.xml",
                              k_workbook,
                              strlen(k_workbook),
                              MZ_DEFAULT_COMPRESSION) &&
        mz_zip_writer_add_mem(&zip,
                              "xl/_rels/workbook.xml.rels",
                              k_rels,
                              strlen(k_rels),
                              MZ_DEFAULT_COMPRESSION) &&
        mz_zip_writer_add_mem(&zip,
                              "xl/worksheets/sheet1.xml",
                              sheet_xml,
                              strlen(sheet_xml),
                              MZ_DEFAULT_COMPRESSION) &&
        mz_zip_writer_finalize_heap_archive(&zip, &zbuf, &zsize))
    {
        if (_wfopen_s(&fp, path, L"wb") == 0 && fp != NULL && fwrite(zbuf, 1, zsize, fp) == zsize)
        {
            ok = TRUE;
        }
        if (fp != NULL)
        {
            fclose(fp);
        }
    }
    if (zbuf != NULL)
    {
        mz_free(zbuf);
    }
    mz_zip_writer_end(&zip);
    return ok;
}

static BOOL cvr_temp_path(wchar_t *buf, size_t cch, const wchar_t *name)
{
    DWORD n = GetTempPathW((DWORD)cch, buf);
    return (n != 0 && n < cch && SUCCEEDED(StringCchCatW(buf, cch, name)));
}

/* CVR loader: identical-schema concatenation, sparse cells, mismatch rejection,
 * sort (tag: cvr). */
static int test_cvr(void)
{
    static const char *k_hdr =
        "<row r=\"1\"><c r=\"A1\" t=\"inlineStr\"><is><t>Cast Vote Record</t></is></c>"
        "<c r=\"B1\" t=\"inlineStr\"><is><t>Precinct</t></is></c>"
        "<c r=\"C1\" t=\"inlineStr\"><is><t>Ballot Style</t></is></c>"
        "<c r=\"D1\" t=\"inlineStr\"><is><t>Governor</t></is></c>"
        "<c r=\"E1\" t=\"inlineStr\"><is><t>Senator</t></is></c></row>";
    static const char *k_head =
        "<?xml version=\"1.0\"?><worksheet "
        "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\"><sheetData>";
    /* File A: two ballots; CVR stored as a float (ES&S P26 style) -> "1"/"2".
     * One ballot has a blank Governor cell (D3 omitted). */
    static const char *k_a = "<row r=\"2\"><c r=\"A2\"><v>1.0</v></c>"
                             "<c r=\"B2\" t=\"inlineStr\"><is><t>P1</t></is></c>"
                             "<c r=\"C2\" t=\"inlineStr\"><is><t>A</t></is></c>"
                             "<c r=\"D2\" t=\"inlineStr\"><is><t>Alice</t></is></c>"
                             "<c r=\"E2\" t=\"inlineStr\"><is><t>undervote</t></is></c></row>"
                             "<row r=\"3\"><c r=\"A3\"><v>2.0</v></c>"
                             "<c r=\"B3\" t=\"inlineStr\"><is><t>P2</t></is></c>"
                             "<c r=\"C3\" t=\"inlineStr\"><is><t>B</t></is></c>"
                             "<c r=\"E3\" t=\"inlineStr\"><is><t>Bob</t></is></c></row>";
    /* File B: same schema, one ballot. */
    static const char *k_b = "<row r=\"2\"><c r=\"A2\"><v>3.0</v></c>"
                             "<c r=\"B2\" t=\"inlineStr\"><is><t>P1</t></is></c>"
                             "<c r=\"C2\" t=\"inlineStr\"><is><t>A</t></is></c>"
                             "<c r=\"D2\" t=\"inlineStr\"><is><t>Carol</t></is></c>"
                             "<c r=\"E2\" t=\"inlineStr\"><is><t>Dave</t></is></c></row>";

    wchar_t pa[MAX_PATH], pb[MAX_PATH], pc[MAX_PATH];
    wchar_t err[512];
    wchar_t buf[128];
    char sheet[4096];
    const wchar_t *pair[2];
    EeCvrTable t;
    EeLoadStatus s;
    int rc = 1;

    if (!cvr_temp_path(pa, ARRAYSIZE(pa), L"ee_cvr_a.xlsx") ||
        !cvr_temp_path(pb, ARRAYSIZE(pb), L"ee_cvr_b.xlsx") ||
        !cvr_temp_path(pc, ARRAYSIZE(pc), L"ee_cvr_c.xlsx"))
    {
        wprintf(L"cvr: temp path failed\n");
        return 1;
    }
    StringCchPrintfA(sheet, ARRAYSIZE(sheet), "%s%s%s</sheetData></worksheet>", k_head, k_hdr, k_a);
    if (!cvr_write_xlsx(pa, sheet))
    {
        wprintf(L"cvr: write A failed\n");
        return 1;
    }
    StringCchPrintfA(sheet, ARRAYSIZE(sheet), "%s%s%s</sheetData></worksheet>", k_head, k_hdr, k_b);
    if (!cvr_write_xlsx(pb, sheet))
    {
        wprintf(L"cvr: write B failed\n");
        return 1;
    }
    /* File C: different last header -> schema mismatch. */
    StringCchPrintfA(sheet,
                     ARRAYSIZE(sheet),
                     "%s<row r=\"1\"><c r=\"A1\" t=\"inlineStr\"><is><t>Cast Vote Record</t></is>"
                     "</c><c r=\"B1\" t=\"inlineStr\"><is><t>Precinct</t></is></c>"
                     "<c r=\"C1\" t=\"inlineStr\"><is><t>Ballot Style</t></is></c>"
                     "<c r=\"D1\" t=\"inlineStr\"><is><t>Governor</t></is></c>"
                     "<c r=\"E1\" t=\"inlineStr\"><is><t>Attorney General</t></is></c></row>"
                     "<row r=\"2\"><c r=\"A2\"><v>9</v></c></row></sheetData></worksheet>",
                     k_head);
    if (!cvr_write_xlsx(pc, sheet))
    {
        wprintf(L"cvr: write C failed\n");
        return 1;
    }

    /* Same-schema concatenation. */
    EeCvr_Init(&t);
    pair[0] = pa;
    pair[1] = pb;
    s = EeCvr_LoadFromFiles(pair, 2, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.ncols != 5 || t.frozen_count != 3 || t.nrows != 3)
    {
        wprintf(L"cvr: concat load s=%d cols=%u frozen=%u rows=%u err=%s\n",
                (int)s,
                t.ncols,
                t.frozen_count,
                t.nrows,
                err);
        goto done;
    }
    EeCvr_GetViewCellW(&t, 0, 0, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"1") != 0)
    {
        wprintf(L"cvr: row0 col0 (%s)\n", buf);
        goto done;
    }
    EeCvr_GetViewCellW(&t, 0, 4, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"undervote") != 0)
    {
        wprintf(L"cvr: row0 senator (%s)\n", buf);
        goto done;
    }
    EeCvr_GetViewCellW(&t, 1, 3, buf, ARRAYSIZE(buf)); /* blank Governor */
    if (buf[0] != L'\0')
    {
        wprintf(L"cvr: row1 governor not blank (%s)\n", buf);
        goto done;
    }
    EeCvr_GetViewCellW(&t, 2, 3, buf, ARRAYSIZE(buf)); /* from file B */
    if (wcscmp(buf, L"Carol") != 0)
    {
        wprintf(L"cvr: row2 governor (%s)\n", buf);
        goto done;
    }
    EeCvr_SortByColumn(&t, 0, FALSE); /* descending by Cast Vote Record */
    EeCvr_GetViewCellW(&t, 0, 0, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"3") != 0)
    {
        wprintf(L"cvr: desc sort top (%s)\n", buf);
        goto done;
    }
    EeCvr_Clear(&t);

    /* Mismatched schema must be rejected with no data. */
    EeCvr_Init(&t);
    pair[0] = pa;
    pair[1] = pc;
    s = EeCvr_LoadFromFiles(pair, 2, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Error || t.nrows != 0)
    {
        wprintf(L"cvr: mismatch not rejected s=%d rows=%u\n", (int)s, t.nrows);
        goto done;
    }
    rc = 0;
    wprintf(L"cvr ok\n");

done:
    EeCvr_Clear(&t);
    DeleteFileW(pa);
    DeleteFileW(pb);
    DeleteFileW(pc);
    if (rc != 0)
    {
        wprintf(L"cvr test failed\n");
    }
    return rc;
}

/* "Vote for N" contests: the first column is titled and the following BLANK-header
 * columns continue it. The continuation columns must be attributed to the contest
 * (derived title "<contest> (2)"/"(3)", col_group -> the title column), and their
 * per-selection data must load. A repeated identical title WITHOUT a contest id, by
 * contrast, is a distinct race and must NOT be merged (Travis County L26). The same
 * title repeated WITH its contest id continues the contest when a ballot fills two
 * of its columns (Travis County G26, verified against official results), and stays
 * separate races when no ballot does (DeKalb County IL 2022 primary, one column per
 * party) -- see docs/cvr-design.md (tag: cvrmulti). */
static int test_cvr_multiselect(void)
{
    static const char *k_head =
        "<?xml version=\"1.0\"?><worksheet "
        "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\"><sheetData>";
    /* Header: 3 key columns, then a vote-for-3 "City Council (100)" contest whose
     * 2nd/3rd columns have blank headers (explicit empty cells set the width), then
     * two single-winner "School Board" races (a repeated title with no id), then a
     * vote-for-2 "Trustees (300)" contest encoded as its title and id repeated, then
     * two "Senator (150)" races (title and id repeated, one per party). */
    static const char *k_hdr =
        "<row r=\"1\"><c r=\"A1\" t=\"inlineStr\"><is><t>Cast Vote Record</t></is></c>"
        "<c r=\"B1\" t=\"inlineStr\"><is><t>Precinct</t></is></c>"
        "<c r=\"C1\" t=\"inlineStr\"><is><t>Ballot Style</t></is></c>"
        "<c r=\"D1\" t=\"inlineStr\"><is><t>City Council (100)</t></is></c>"
        "<c r=\"E1\"/><c r=\"F1\"/>"
        "<c r=\"G1\" t=\"inlineStr\"><is><t>School Board</t></is></c>"
        "<c r=\"H1\" t=\"inlineStr\"><is><t>School Board</t></is></c>"
        "<c r=\"I1\" t=\"inlineStr\"><is><t>Trustees (300)</t></is></c>"
        "<c r=\"J1\" t=\"inlineStr\"><is><t>Trustees (300)</t></is></c>"
        "<c r=\"K1\" t=\"inlineStr\"><is><t>Senator (150)</t></is></c>"
        "<c r=\"L1\" t=\"inlineStr\"><is><t>Senator (150)</t></is></c></row>";
    /* Ballot 1: two picks then an undervote for the third allowed selection; the
     * two same-named School Board columns are separate single-winner races; one
     * Trustees pick and an undervote; the first party's Senator. Ballot 2 votes only
     * the other party's Senator, so no ballot fills both Senator columns. */
    static const char *k_row =
        "<row r=\"2\"><c r=\"A2\"><v>1</v></c>"
        "<c r=\"B2\" t=\"inlineStr\"><is><t>P1</t></is></c>"
        "<c r=\"C2\" t=\"inlineStr\"><is><t>A</t></is></c>"
        "<c r=\"D2\" t=\"inlineStr\"><is><t>Alice (E1)</t></is></c>"
        "<c r=\"E2\" t=\"inlineStr\"><is><t>Bob (E2)</t></is></c>"
        "<c r=\"F2\" t=\"inlineStr\"><is><t>undervote</t></is></c>"
        "<c r=\"G2\" t=\"inlineStr\"><is><t>Carol (E3)</t></is></c>"
        "<c r=\"H2\" t=\"inlineStr\"><is><t>undervote</t></is></c>"
        "<c r=\"I2\" t=\"inlineStr\"><is><t>Dan (E4)</t></is></c>"
        "<c r=\"J2\" t=\"inlineStr\"><is><t>undervote</t></is></c>"
        "<c r=\"K2\" t=\"inlineStr\"><is><t>Ann (E5)</t></is></c></row>"
        "<row r=\"3\"><c r=\"A3\"><v>2</v></c>"
        "<c r=\"B3\" t=\"inlineStr\"><is><t>P1</t></is></c>"
        "<c r=\"C3\" t=\"inlineStr\"><is><t>B</t></is></c>"
        "<c r=\"L3\" t=\"inlineStr\"><is><t>Bea (E6)</t></is></c></row>";

    wchar_t path[MAX_PATH];
    wchar_t err[512] = L"";
    wchar_t buf[128];
    char sheet[4096];
    const wchar_t *one[1];
    EeCvrTable t;
    EeLoadStatus s;
    int rc = 1;

    if (!cvr_temp_path(path, ARRAYSIZE(path), L"ee_cvr_multi.xlsx"))
    {
        wprintf(L"cvrmulti: temp path failed\n");
        return 1;
    }
    StringCchPrintfA(sheet, ARRAYSIZE(sheet), "%s%s%s</sheetData></worksheet>", k_head, k_hdr, k_row);
    if (!cvr_write_xlsx(path, sheet))
    {
        wprintf(L"cvrmulti: write failed\n");
        return 1;
    }

    EeCvr_Init(&t);
    one[0] = path;
    s = EeCvr_LoadFromFiles(one, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.ncols != 12 || t.frozen_count != 3 || t.nrows != 2)
    {
        wprintf(L"cvrmulti: load s=%d cols=%u frozen=%u rows=%u err=%s\n",
                (int)s,
                t.ncols,
                t.frozen_count,
                t.nrows,
                err);
        goto done;
    }
    /* Blank-header continuations are suffixed; the two same-named School Board
     * columns stay separate (each keeps the plain title); the repeated Trustees
     * title with its id is suffixed like a blank continuation; the Senator columns,
     * never filled together, keep the plain title. */
    if (wcscmp(t.col_titles[3], L"City Council (100)") != 0 ||
        wcscmp(t.col_titles[4], L"City Council (100) (2)") != 0 ||
        wcscmp(t.col_titles[5], L"City Council (100) (3)") != 0 ||
        wcscmp(t.col_titles[6], L"School Board") != 0 ||
        wcscmp(t.col_titles[7], L"School Board") != 0 ||
        wcscmp(t.col_titles[8], L"Trustees (300)") != 0 ||
        wcscmp(t.col_titles[9], L"Trustees (300) (2)") != 0 ||
        wcscmp(t.col_titles[10], L"Senator (150)") != 0 ||
        wcscmp(t.col_titles[11], L"Senator (150)") != 0)
    {
        wprintf(L"cvrmulti: titles [3]=%s [4]=%s [5]=%s [6]=%s [7]=%s [8]=%s [9]=%s "
                L"[10]=%s [11]=%s\n",
                t.col_titles[3],
                t.col_titles[4],
                t.col_titles[5],
                t.col_titles[6],
                t.col_titles[7],
                t.col_titles[8],
                t.col_titles[9],
                t.col_titles[10],
                t.col_titles[11]);
        goto done;
    }
    /* Grouping: blank continuations point at the title column; the repeated-title
     * columns without an id are independent groups (7 -> 7, not 6); the title
     * repeated with its id continues the contest when filled together (9 -> 8) and
     * not when never filled together (11 -> 11). */
    if (t.col_group == NULL || t.col_group[3] != 3 || t.col_group[4] != 3 ||
        t.col_group[5] != 3 || t.col_group[6] != 6 || t.col_group[7] != 7 ||
        t.col_group[8] != 8 || t.col_group[9] != 8 || t.col_group[10] != 10 ||
        t.col_group[11] != 11 ||
        t.col_group[0] != 0 || t.col_group[2] != 2)
    {
        wprintf(L"cvrmulti: col_group mismatch\n");
        goto done;
    }
    /* Each selection loads in its own column. */
    EeCvr_GetViewCellW(&t, 0, 3, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"Alice (E1)") != 0)
    {
        wprintf(L"cvrmulti: col3 (%s)\n", buf);
        goto done;
    }
    EeCvr_GetViewCellW(&t, 0, 4, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"Bob (E2)") != 0)
    {
        wprintf(L"cvrmulti: col4 (%s)\n", buf);
        goto done;
    }
    EeCvr_GetViewCellW(&t, 0, 5, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"undervote") != 0)
    {
        wprintf(L"cvrmulti: col5 (%s)\n", buf);
        goto done;
    }
    EeCvr_GetViewCellW(&t, 0, 6, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"Carol (E3)") != 0)
    {
        wprintf(L"cvrmulti: col6 (%s)\n", buf);
        goto done;
    }
    EeCvr_GetViewCellW(&t, 0, 7, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"undervote") != 0)
    {
        wprintf(L"cvrmulti: col7 (%s)\n", buf);
        goto done;
    }
    EeCvr_GetViewCellW(&t, 0, 8, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"Dan (E4)") != 0)
    {
        wprintf(L"cvrmulti: col8 (%s)\n", buf);
        goto done;
    }
    EeCvr_GetViewCellW(&t, 1, 11, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"Bea (E6)") != 0)
    {
        wprintf(L"cvrmulti: row1 col11 (%s)\n", buf);
        goto done;
    }
    rc = 0;
    wprintf(L"cvrmulti ok\n");

done:
    EeCvr_Clear(&t);
    DeleteFileW(path);
    if (rc != 0)
    {
        wprintf(L"cvrmulti test failed\n");
    }
    return rc;
}

/* Phase 2 tabulation: EeCvr_Tabulate counts each selection per contest, summing a
 * multi-column ("vote for N") contest across its columns. Within a contest,
 * candidates come first (count desc), then write-in, overvote, undervote — even when
 * a special outcome has a higher count than a candidate (tag: cvrtab). */
static int test_cvr_tabulate(void)
{
    static const char *k_head =
        "<?xml version=\"1.0\"?><worksheet "
        "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\"><sheetData>";
    /* 3 key columns; a vote-for-2 "Council (10)" contest = D + blank continuation E. */
    static const char *k_hdr =
        "<row r=\"1\"><c r=\"A1\" t=\"inlineStr\"><is><t>Cast Vote Record</t></is></c>"
        "<c r=\"B1\" t=\"inlineStr\"><is><t>Precinct</t></is></c>"
        "<c r=\"C1\" t=\"inlineStr\"><is><t>Ballot Style</t></is></c>"
        "<c r=\"D1\" t=\"inlineStr\"><is><t>Council (10)</t></is></c>"
        "<c r=\"E1\"/></row>";
/* Author one ballot row: CVR number @n, Council selections @d (col D) and @e (col E). */
#define CVRTAB_ROW(n, d, e)                                                                        \
    "<row r=\"" n "\"><c r=\"A" n "\"><v>" n "</v></c>"                                             \
    "<c r=\"B" n "\" t=\"inlineStr\"><is><t>P1</t></is></c>"                                        \
    "<c r=\"C" n "\" t=\"inlineStr\"><is><t>X</t></is></c>"                                         \
    "<c r=\"D" n "\" t=\"inlineStr\"><is><t>" d "</t></is></c>"                                     \
    "<c r=\"E" n "\" t=\"inlineStr\"><is><t>" e "</t></is></c></row>"
    /* Combined D+E tallies: Alice 6, Bob 4, [write-in] 1, overvote 2, undervote 3.
     * Note undervote/overvote out-count [write-in] yet must still list after it. */
    static const char *k_rows = CVRTAB_ROW("2", "Alice", "Bob")           /* Alice, Bob         */
        CVRTAB_ROW("3", "Alice", "[write-in]")                            /* Alice, write-in    */
        CVRTAB_ROW("4", "Alice", "undervote")                            /* Alice, undervote   */
        CVRTAB_ROW("5", "Bob", "overvote")                               /* Bob, overvote      */
        CVRTAB_ROW("6", "undervote", "undervote")                        /* undervote x2       */
        CVRTAB_ROW("7", "Alice", "Bob")                                  /* Alice, Bob         */
        CVRTAB_ROW("8", "Bob", "Alice")                                  /* Bob, Alice         */
        CVRTAB_ROW("9", "overvote", "Alice");                            /* overvote, Alice    */
#undef CVRTAB_ROW

    wchar_t path[MAX_PATH];
    wchar_t err[512] = L"";
    char sheet[4096];
    const wchar_t *one[1];
    EeCvrTable t;
    EeCvrTally *items = NULL;
    uint32_t count = 0;
    EeLoadStatus s;
    int rc = 1;

    if (!cvr_temp_path(path, ARRAYSIZE(path), L"ee_cvr_tab.xlsx"))
    {
        wprintf(L"cvrtab: temp path failed\n");
        return 1;
    }
    StringCchPrintfA(sheet, ARRAYSIZE(sheet), "%s%s%s</sheetData></worksheet>", k_head, k_hdr,
                     k_rows);
    if (!cvr_write_xlsx(path, sheet))
    {
        wprintf(L"cvrtab: write failed\n");
        return 1;
    }

    EeCvr_Init(&t);
    one[0] = path;
    s = EeCvr_LoadFromFiles(one, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok)
    {
        wprintf(L"cvrtab: load s=%d err=%s\n", (int)s, err);
        goto done;
    }
    if (!EeCvr_Tabulate(&t, FALSE, &items, &count)) /* keep write-in variants separate */
    {
        wprintf(L"cvrtab: tabulate failed\n");
        goto done;
    }
    /* Candidates first by count desc (Alice 6, Bob 4), then the specials in the
     * fixed order write-in, overvote, undervote — regardless of their counts. */
    if (count != 5)
    {
        wprintf(L"cvrtab: count=%u (want 5)\n", count);
        goto done;
    }
    {
        struct
        {
            const wchar_t *contest;
            const wchar_t *sel;
            uint32_t n;
        } want[5] = {
            {L"Council (10)", L"Alice", 6},
            {L"Council (10)", L"Bob", 4},
            {L"Council (10)", L"[write-in]", 1},
            {L"Council (10)", L"overvote", 2},
            {L"Council (10)", L"undervote", 3},
        };
        uint32_t i;
        for (i = 0; i < 5; i++)
        {
            if (wcscmp(items[i].contest, want[i].contest) != 0 ||
                wcscmp(items[i].selection, want[i].sel) != 0 || items[i].count != want[i].n)
            {
                wprintf(L"cvrtab: row %u = (%s | %s | %u), want (%s | %s | %u)\n",
                        i,
                        items[i].contest,
                        items[i].selection,
                        items[i].count,
                        want[i].contest,
                        want[i].sel,
                        want[i].n);
                goto done;
            }
        }
    }
    rc = 0;
    wprintf(L"cvrtab ok\n");

done:
    EeCvr_FreeTally(items, count);
    EeCvr_Clear(&t);
    DeleteFileW(path);
    if (rc != 0)
    {
        wprintf(L"cvrtab test failed\n");
    }
    return rc;
}

/* Write-in merge option: a contest with both the [write-in] image marker and a
 * literal "Write-in" text value tabulates as a single "write-in" row when merging is
 * on, or as separate rows when off (tag: cvrmerge). */
static int test_cvr_merge_writeins(void)
{
    static const char *k_head =
        "<?xml version=\"1.0\"?><worksheet "
        "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\"><sheetData>";
    static const char *k_hdr =
        "<row r=\"1\"><c r=\"A1\" t=\"inlineStr\"><is><t>Cast Vote Record</t></is></c>"
        "<c r=\"B1\" t=\"inlineStr\"><is><t>Precinct</t></is></c>"
        "<c r=\"C1\" t=\"inlineStr\"><is><t>Mayor (10)</t></is></c></row>";
/* Mayor selections: Alice x1, [write-in] x2, Write-in x1, No image found x1,
 * undervote x1 -- three distinct write-in variants. */
#define CVRMRG_ROW(n, sel)                                                                         \
    "<row r=\"" n "\"><c r=\"A" n "\"><v>" n "</v></c>"                                             \
    "<c r=\"B" n "\" t=\"inlineStr\"><is><t>P1</t></is></c>"                                        \
    "<c r=\"C" n "\" t=\"inlineStr\"><is><t>" sel "</t></is></c></row>"
    static const char *k_rows =
        CVRMRG_ROW("2", "Alice") CVRMRG_ROW("3", "[write-in]") CVRMRG_ROW("4", "[write-in]")
            CVRMRG_ROW("5", "Write-in") CVRMRG_ROW("6", "No image found")
                CVRMRG_ROW("7", "undervote");
#undef CVRMRG_ROW

    wchar_t path[MAX_PATH];
    wchar_t err[512] = L"";
    char sheet[4096];
    const wchar_t *one[1];
    EeCvrTable t;
    EeCvrTally *items = NULL;
    uint32_t count = 0;
    EeLoadStatus s;
    int rc = 1;

    if (!cvr_temp_path(path, ARRAYSIZE(path), L"ee_cvr_merge.xlsx"))
    {
        wprintf(L"cvrmerge: temp path failed\n");
        return 1;
    }
    StringCchPrintfA(sheet, ARRAYSIZE(sheet), "%s%s%s</sheetData></worksheet>", k_head, k_hdr,
                     k_rows);
    if (!cvr_write_xlsx(path, sheet))
    {
        wprintf(L"cvrmerge: write failed\n");
        return 1;
    }

    EeCvr_Init(&t);
    one[0] = path;
    s = EeCvr_LoadFromFiles(one, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok)
    {
        wprintf(L"cvrmerge: load s=%d err=%s\n", (int)s, err);
        goto done;
    }

    /* Merge ON: Alice 1, write-in 4 ([write-in] 2 + Write-in 1 + No image found 1),
     * undervote 1. */
    if (!EeCvr_Tabulate(&t, TRUE, &items, &count) || count != 3)
    {
        wprintf(L"cvrmerge: merged count=%u (want 3)\n", count);
        goto done;
    }
    if (wcscmp(items[0].selection, L"Alice") != 0 || items[0].count != 1 ||
        wcscmp(items[1].selection, L"write-in") != 0 || items[1].count != 4 ||
        wcscmp(items[2].selection, L"undervote") != 0 || items[2].count != 1)
    {
        wprintf(L"cvrmerge: merged rows (%s=%u, %s=%u, %s=%u)\n",
                items[0].selection,
                items[0].count,
                items[1].selection,
                items[1].count,
                items[2].selection,
                items[2].count);
        goto done;
    }
    EeCvr_FreeTally(items, count);
    items = NULL;
    count = 0;

    /* Merge OFF: Alice 1, then the write-in variants by count desc then name
     * ([write-in] 2, then "No image found" 1 and "Write-in" 1 tie -> "No image
     * found" sorts first), then undervote 1. */
    if (!EeCvr_Tabulate(&t, FALSE, &items, &count) || count != 5)
    {
        wprintf(L"cvrmerge: unmerged count=%u (want 5)\n", count);
        goto done;
    }
    if (wcscmp(items[0].selection, L"Alice") != 0 ||
        wcscmp(items[1].selection, L"[write-in]") != 0 || items[1].count != 2 ||
        wcscmp(items[2].selection, L"No image found") != 0 || items[2].count != 1 ||
        wcscmp(items[3].selection, L"Write-in") != 0 || items[3].count != 1 ||
        wcscmp(items[4].selection, L"undervote") != 0)
    {
        wprintf(L"cvrmerge: unmerged rows (%s, %s=%u, %s=%u, %s=%u, %s)\n",
                items[0].selection,
                items[1].selection,
                items[1].count,
                items[2].selection,
                items[2].count,
                items[3].selection,
                items[3].count,
                items[4].selection);
        goto done;
    }
    rc = 0;
    wprintf(L"cvrmerge ok\n");

done:
    EeCvr_FreeTally(items, count);
    EeCvr_Clear(&t);
    DeleteFileW(path);
    if (rc != 0)
    {
        wprintf(L"cvrmerge test failed\n");
    }
    return rc;
}

/* Multi-card detection. Three cases:
 *  A) a long ballot style split across two cards (a continuation row blank in the
 *     top contest, which is on every style's first page) -> flagged;
 *  B) a clean one-row-per-ballot CVR -> not flagged;
 *  C) a combined-party primary where the leading contest is blank on the other
 *     party's (full) ballots -> not flagged (that blank fraction isn't a card).
 * (tag: cvrmc) */
static int test_cvr_multicard(void)
{
    static const char *k_head =
        "<?xml version=\"1.0\"?><worksheet "
        "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\"><sheetData>";
    static const char *k_hdr =
        "<row r=\"1\"><c r=\"A1\" t=\"inlineStr\"><is><t>Cast Vote Record</t></is></c>"
        "<c r=\"B1\" t=\"inlineStr\"><is><t>Precinct</t></is></c>"
        "<c r=\"C1\" t=\"inlineStr\"><is><t>Ballot Style</t></is></c>"
        "<c r=\"D1\" t=\"inlineStr\"><is><t>President</t></is></c>"
        "<c r=\"E1\" t=\"inlineStr\"><is><t>Judge</t></is></c></row>";
    /* Cells: President (col D, a reference contest) and Judge (col E, down-ballot),
     * each present or omitted (blank). */
#define MCP "<c r=\"D%d\" t=\"inlineStr\"><is><t>P</t></is></c>"
#define MCJ "<c r=\"E%d\" t=\"inlineStr\"><is><t>J</t></is></c>"

    wchar_t patha[MAX_PATH], pathb[MAX_PATH], pathc[MAX_PATH];
    wchar_t err[512] = L"";
    char sheet[8192];
    char row[512];
    const wchar_t *one[1];
    EeCvrTable t;
    EeLoadStatus s;
    int rc = 1;
    int i;
    size_t used;

    if (!cvr_temp_path(patha, ARRAYSIZE(patha), L"ee_cvr_mc_a.xlsx") ||
        !cvr_temp_path(pathb, ARRAYSIZE(pathb), L"ee_cvr_mc_b.xlsx") ||
        !cvr_temp_path(pathc, ARRAYSIZE(pathc), L"ee_cvr_mc_c.xlsx"))
    {
        wprintf(L"cvrmc: temp path failed\n");
        return 1;
    }

    /* File A (multi-card): 5 short-ballot rows (President+Judge on one card), then a
     * long ballot split into a page-1 row (President, Judge blank) and a page-2 row
     * (President blank, Judge). President filled 6/7, Judge 6/7 -> max 85.7%, blank
     * one row -> flagged. */
    StringCchCopyA(sheet, ARRAYSIZE(sheet), k_head);
    StringCchCatA(sheet, ARRAYSIZE(sheet), k_hdr);
    for (i = 2; i <= 6; i++) /* short ballots */
    {
        StringCchPrintfA(row, ARRAYSIZE(row),
                         "<row r=\"%d\"><c r=\"A%d\"><v>%d</v></c>"
                         "<c r=\"B%d\" t=\"inlineStr\"><is><t>P1</t></is></c>"
                         "<c r=\"C%d\" t=\"inlineStr\"><is><t>S1</t></is></c>" MCP MCJ "</row>",
                         i, i, i, i, i, i, i);
        StringCchCatA(sheet, ARRAYSIZE(sheet), row);
    }
    /* long-ballot page 1: President, Judge omitted */
    StringCchPrintfA(row, ARRAYSIZE(row),
                     "<row r=\"7\"><c r=\"A7\"><v>7</v></c>"
                     "<c r=\"B7\" t=\"inlineStr\"><is><t>P1</t></is></c>"
                     "<c r=\"C7\" t=\"inlineStr\"><is><t>S2</t></is></c>" MCP "</row>", 7);
    StringCchCatA(sheet, ARRAYSIZE(sheet), row);
    /* long-ballot page 2: President omitted, Judge present */
    StringCchPrintfA(row, ARRAYSIZE(row),
                     "<row r=\"8\"><c r=\"A8\"><v>8</v></c>"
                     "<c r=\"B8\" t=\"inlineStr\"><is><t>P1</t></is></c>"
                     "<c r=\"C8\" t=\"inlineStr\"><is><t>S2 [2]</t></is></c>" MCJ "</row>", 8);
    StringCchCatA(sheet, ARRAYSIZE(sheet), row);
    StringCchCatA(sheet, ARRAYSIZE(sheet), "</sheetData></worksheet>");
    if (!cvr_write_xlsx(patha, sheet))
    {
        wprintf(L"cvrmc: write A failed\n");
        return 1;
    }

    /* File B (clean): every row has President + Judge -> no contest blank -> not flagged. */
    StringCchCopyA(sheet, ARRAYSIZE(sheet), k_head);
    StringCchCatA(sheet, ARRAYSIZE(sheet), k_hdr);
    for (i = 2; i <= 6; i++)
    {
        StringCchPrintfA(row, ARRAYSIZE(row),
                         "<row r=\"%d\"><c r=\"A%d\"><v>%d</v></c>"
                         "<c r=\"B%d\" t=\"inlineStr\"><is><t>P1</t></is></c>"
                         "<c r=\"C%d\" t=\"inlineStr\"><is><t>S1</t></is></c>" MCP MCJ "</row>",
                         i, i, i, i, i, i, i);
        StringCchCatA(sheet, ARRAYSIZE(sheet), row);
    }
    StringCchCatA(sheet, ARRAYSIZE(sheet), "</sheetData></worksheet>");
    if (!cvr_write_xlsx(pathb, sheet))
    {
        wprintf(L"cvrmc: write B failed\n");
        return 1;
    }

    /* File C (combined primary): each party ballot carries its OWN top race, both
     * reference contests ("Dem President"/"Rep President"). 6 DEM rows fill col D, 4
     * REP rows fill col E. Every row has a reference contest -> extra == 0 -> not
     * flagged, even though each party's race is blank on the other party's ballots. */
    {
        static const char *k_hdr_c =
            "<row r=\"1\"><c r=\"A1\" t=\"inlineStr\"><is><t>Cast Vote Record</t></is></c>"
            "<c r=\"B1\" t=\"inlineStr\"><is><t>Precinct</t></is></c>"
            "<c r=\"C1\" t=\"inlineStr\"><is><t>Ballot Style</t></is></c>"
            "<c r=\"D1\" t=\"inlineStr\"><is><t>Dem President</t></is></c>"
            "<c r=\"E1\" t=\"inlineStr\"><is><t>Rep President</t></is></c></row>";
        StringCchCopyA(sheet, ARRAYSIZE(sheet), k_head);
        StringCchCatA(sheet, ARRAYSIZE(sheet), k_hdr_c);
        for (i = 2; i <= 11; i++)
        {
            char cell[128];
            StringCchPrintfA(cell, ARRAYSIZE(cell), (i <= 7) ? MCP : MCJ, i); /* 6 DEM, 4 REP */
            StringCchPrintfA(row, ARRAYSIZE(row),
                             "<row r=\"%d\"><c r=\"A%d\"><v>%d</v></c>"
                             "<c r=\"B%d\" t=\"inlineStr\"><is><t>P1</t></is></c>"
                             "<c r=\"C%d\" t=\"inlineStr\"><is><t>S1</t></is></c>%s</row>",
                             i, i, i, i, i, cell);
            StringCchCatA(sheet, ARRAYSIZE(sheet), row);
        }
        StringCchCatA(sheet, ARRAYSIZE(sheet), "</sheetData></worksheet>");
    }
    used = strlen(sheet);
    (void)used;
    if (!cvr_write_xlsx(pathc, sheet))
    {
        wprintf(L"cvrmc: write C failed\n");
        return 1;
    }
#undef MCP
#undef MCJ

    /* A -> flagged; B -> not; C -> not. */
    EeCvr_Init(&t);
    one[0] = patha;
    s = EeCvr_LoadFromFiles(one, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || !EeCvr_HasMultiCard(&t))
    {
        wprintf(L"cvrmc: multi-card file not detected (s=%d rows=%u)\n", (int)s, t.nrows);
        EeCvr_Clear(&t);
        goto done;
    }
    {
        /* 7 rows: 6 ballots (the long ballot's page 2, style "S2 [2]", is a continuation) */
        EeCvrCardCounts cc;
        uint32_t two[2] = {5, 6}; /* the long ballot's two pages */
        if (!EeCvr_CardCounts(&t, NULL, 0, &cc) || cc.rows != 7 || cc.ballots != 6 || cc.continuation != 1 ||
            cc.method != EE_CVR_CARDS_PAGE_ONE || !EeCvr_CardCounts(&t, two, 2, &cc) || cc.ballots != 1)
        {
            wprintf(L"cvrmc: card counts %u rows %u ballots method %d\n", cc.rows, cc.ballots, cc.method);
            EeCvr_Clear(&t);
            goto done;
        }
    }
    EeCvr_Clear(&t);

    EeCvr_Init(&t);
    one[0] = pathb;
    s = EeCvr_LoadFromFiles(one, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || EeCvr_HasMultiCard(&t))
    {
        wprintf(L"cvrmc: clean file wrongly flagged (s=%d)\n", (int)s);
        EeCvr_Clear(&t);
        goto done;
    }
    {
        EeCvrCardCounts cc;
        if (!EeCvr_CardCounts(&t, NULL, 0, &cc) || cc.ballots != 5 || cc.continuation != 0 ||
            cc.method != EE_CVR_CARDS_ONE_PER_ROW)
        {
            wprintf(L"cvrmc: clean file card counts\n");
            EeCvr_Clear(&t);
            goto done;
        }
    }
    EeCvr_Clear(&t);

    EeCvr_Init(&t);
    one[0] = pathc;
    s = EeCvr_LoadFromFiles(one, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || EeCvr_HasMultiCard(&t))
    {
        wprintf(L"cvrmc: combined-primary file wrongly flagged (s=%d)\n", (int)s);
        EeCvr_Clear(&t);
        goto done;
    }
    EeCvr_Clear(&t);
    rc = 0;
    wprintf(L"cvrmc ok\n");

done:
    DeleteFileW(patha);
    DeleteFileW(pathb);
    DeleteFileW(pathc);
    if (rc != 0)
    {
        wprintf(L"cvrmc test failed\n");
    }
    return rc;
}

/* CVR filter primitives: EeCvr_CollectColumnValues returns a column's distinct
 * selections (sorted, blanks excluded) for the value dropdown, and EeCvr_GetCellW
 * reads a physical-row cell (tag: cvrfilt). */
static int test_cvr_filter_values(void)
{
    static const char *k_head =
        "<?xml version=\"1.0\"?><worksheet "
        "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\"><sheetData>";
    static const char *k_hdr =
        "<row r=\"1\"><c r=\"A1\" t=\"inlineStr\"><is><t>Cast Vote Record</t></is></c>"
        "<c r=\"B1\" t=\"inlineStr\"><is><t>Precinct</t></is></c>"
        "<c r=\"C1\" t=\"inlineStr\"><is><t>Mayor (10)</t></is></c>"
        "<c r=\"D1\" t=\"inlineStr\"><is><t>Council (11)</t></is></c></row>";
    /* Mayor: Bob, Alice, undervote, Alice, (blank). Distinct = Alice, Bob, undervote.
     * A second contest (Council) is filled on every ballot so the last ballot, which
     * is blank in Mayor, is still a real ballot (a row with no contest at all is
     * dropped as export padding), letting us exercise a genuine blank contest cell. */
    static const char *k_rows =
        "<row r=\"2\"><c r=\"A2\"><v>1</v></c>"
        "<c r=\"B2\" t=\"inlineStr\"><is><t>P1</t></is></c>"
        "<c r=\"C2\" t=\"inlineStr\"><is><t>Bob</t></is></c>"
        "<c r=\"D2\" t=\"inlineStr\"><is><t>Yes</t></is></c></row>"
        "<row r=\"3\"><c r=\"A3\"><v>2</v></c>"
        "<c r=\"B3\" t=\"inlineStr\"><is><t>P1</t></is></c>"
        "<c r=\"C3\" t=\"inlineStr\"><is><t>Alice</t></is></c>"
        "<c r=\"D3\" t=\"inlineStr\"><is><t>Yes</t></is></c></row>"
        "<row r=\"4\"><c r=\"A4\"><v>3</v></c>"
        "<c r=\"B4\" t=\"inlineStr\"><is><t>P1</t></is></c>"
        "<c r=\"C4\" t=\"inlineStr\"><is><t>undervote</t></is></c>"
        "<c r=\"D4\" t=\"inlineStr\"><is><t>No</t></is></c></row>"
        "<row r=\"5\"><c r=\"A5\"><v>4</v></c>"
        "<c r=\"B5\" t=\"inlineStr\"><is><t>P1</t></is></c>"
        "<c r=\"C5\" t=\"inlineStr\"><is><t>Alice</t></is></c>"
        "<c r=\"D5\" t=\"inlineStr\"><is><t>Yes</t></is></c></row>"
        "<row r=\"6\"><c r=\"A6\"><v>5</v></c>"
        "<c r=\"B6\" t=\"inlineStr\"><is><t>P1</t></is></c>"
        "<c r=\"D6\" t=\"inlineStr\"><is><t>No</t></is></c></row>";

    wchar_t path[MAX_PATH];
    wchar_t err[512] = L"";
    wchar_t buf[128];
    char sheet[4096];
    const wchar_t *one[1];
    EeCvrTable t;
    EeLoadStatus s;
    wchar_t **vals = NULL;
    uint32_t n = 0;
    uint32_t r;
    int rc = 1;

    if (!cvr_temp_path(path, ARRAYSIZE(path), L"ee_cvr_filt.xlsx"))
    {
        wprintf(L"cvrfilt: temp path failed\n");
        return 1;
    }
    StringCchPrintfA(sheet, ARRAYSIZE(sheet), "%s%s%s</sheetData></worksheet>", k_head, k_hdr,
                     k_rows);
    if (!cvr_write_xlsx(path, sheet))
    {
        wprintf(L"cvrfilt: write failed\n");
        return 1;
    }
    EeCvr_Init(&t);
    one[0] = path;
    s = EeCvr_LoadFromFiles(one, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.nrows != 5)
    {
        wprintf(L"cvrfilt: load s=%d rows=%u err=%s\n", (int)s, t.nrows, err);
        goto done;
    }
    if (!EeCvr_CollectColumnValues(&t, 2, 100, &vals, &n) || n != 3)
    {
        wprintf(L"cvrfilt: distinct count=%u (want 3)\n", n);
        goto done;
    }
    if (wcscmp(vals[0], L"Alice") != 0 || wcscmp(vals[1], L"Bob") != 0 ||
        wcscmp(vals[2], L"undervote") != 0)
    {
        wprintf(L"cvrfilt: distinct order (%s, %s, %s)\n", vals[0], vals[1], vals[2]);
        goto done;
    }
    /* EeCvr_GetCellW reads by physical row; find the blank Mayor cell (5th ballot). */
    {
        BOOL saw_blank = FALSE;
        for (r = 0; r < t.nrows; r++)
        {
            EeCvr_GetCellW(&t, r, 2, buf, ARRAYSIZE(buf));
            if (buf[0] == L'\0')
            {
                saw_blank = TRUE;
            }
        }
        if (!saw_blank)
        {
            wprintf(L"cvrfilt: expected a blank Mayor cell\n");
            goto done;
        }
    }
    rc = 0;
    wprintf(L"cvrfilt ok\n");

done:
    if (vals != NULL)
    {
        for (r = 0; r < n; r++)
        {
            free(vals[r]);
        }
        free(vals);
    }
    EeCvr_Clear(&t);
    DeleteFileW(path);
    if (rc != 0)
    {
        wprintf(L"cvrfilt test failed\n");
    }
    return rc;
}

/* Write raw bytes to a file (returns TRUE on success). */
static BOOL cvr_write_bytes(const wchar_t *path, const void *data, size_t len)
{
    HANDLE h = CreateFileW(path, GENERIC_WRITE, 0, NULL, CREATE_ALWAYS,
                           FILE_ATTRIBUTE_NORMAL, NULL);
    DWORD wrote = 0;
    BOOL ok;
    if (h == INVALID_HANDLE_VALUE)
    {
        return FALSE;
    }
    ok = WriteFile(h, data, (DWORD)len, &wrote, NULL) && wrote == (DWORD)len;
    CloseHandle(h);
    return ok;
}

/* CSV / TSV loading: the CVR loader accepts delimited-text exports as well as
 * .xlsx. Covers RFC-4180 quoting (a contest name and a selection each carrying a
 * comma), a sparse blank contest cell, tab-delimited .tsv, a UTF-16LE (BOM)
 * export, and concatenating a .csv with a .tsv of identical schema (tag: cvrcsv). */
static int test_cvr_delimited(void)
{
    /* Header quotes a contest name that contains a comma; row 2 quotes a value that
     * contains a comma; row 3 is blank in Mayor. A second contest (Prop A) is filled
     * on every ballot so the Mayor-blank ballot is still a real ballot -- a row with
     * no contest selection at all is dropped as export padding. */
    static const char *k_csv =
        "Cast Vote Record,Precinct,\"Mayor, City of X (10)\",Prop A (11)\r\n"
        "1,P1,Alice,Yes\r\n"
        "2,P1,\"Bob, Jr.\",Yes\r\n"
        "3,P1,,No\r\n"
        /* Export artifacts that must be dropped (no contest selection): a lone
         * Cast-Vote-Record-id line (Excel occasionally breaks a record with a
         * spurious newline after the first field) and the trailing all-empty line
         * Excel appends when saving a sheet as CSV. Neither is a countable ballot. */
        "98\r\n"
        ",,,\r\n";
    /* Same schema, tab-delimited, two more ballots (no quoting needed). */
    static const char *k_tsv =
        "Cast Vote Record\tPrecinct\tMayor, City of X (10)\tProp A (11)\n"
        "4\tP2\tAlice\tYes\n"
        "5\tP2\tundervote\tNo\n";

    wchar_t pcsv[MAX_PATH];
    wchar_t ptsv[MAX_PATH];
    wchar_t pu16[MAX_PATH];
    wchar_t err[512] = L"";
    wchar_t buf[128];
    const wchar_t *pair[2];
    const wchar_t *one[1];
    EeCvrTable t;
    EeLoadStatus s;
    uint32_t r;
    int rc = 1;
    BOOL saw_bobjr = FALSE, saw_blank = FALSE;

    if (!cvr_temp_path(pcsv, ARRAYSIZE(pcsv), L"ee_cvr_d.csv") ||
        !cvr_temp_path(ptsv, ARRAYSIZE(ptsv), L"ee_cvr_d.tsv") ||
        !cvr_temp_path(pu16, ARRAYSIZE(pu16), L"ee_cvr_u16.csv"))
    {
        wprintf(L"cvrcsv: temp path failed\n");
        return 1;
    }
    if (!cvr_write_bytes(pcsv, k_csv, strlen(k_csv)) ||
        !cvr_write_bytes(ptsv, k_tsv, strlen(k_tsv)))
    {
        wprintf(L"cvrcsv: write failed\n");
        return 1;
    }

    /* --- CSV + TSV concatenation (identical schema) --- */
    EeCvr_Init(&t);
    pair[0] = pcsv;
    pair[1] = ptsv;
    s = EeCvr_LoadFromFiles(pair, 2, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.ncols != 4 || t.nrows != 5)
    {
        wprintf(L"cvrcsv: load s=%d cols=%u rows=%u err=%s\n", (int)s, t.ncols, t.nrows,
                err);
        goto done;
    }
    if (wcscmp(t.col_titles[2], L"Mayor, City of X (10)") != 0)
    {
        wprintf(L"cvrcsv: quoted header parsed as \"%s\"\n", t.col_titles[2]);
        goto done;
    }
    for (r = 0; r < t.nrows; r++)
    {
        EeCvr_GetCellW(&t, r, 2, buf, ARRAYSIZE(buf));
        if (wcscmp(buf, L"Bob, Jr.") == 0)
        {
            saw_bobjr = TRUE; /* quoted value with an embedded comma survived */
        }
        if (buf[0] == L'\0')
        {
            saw_blank = TRUE; /* blank Mayor cell stayed sparse */
        }
    }
    if (!saw_bobjr || !saw_blank)
    {
        wprintf(L"cvrcsv: quoted-comma=%d blank=%d\n", saw_bobjr, saw_blank);
        goto done;
    }
    EeCvr_Clear(&t);

    /* --- UTF-16LE (BOM) export decodes correctly --- */
    {
        /* Build a UTF-16LE byte image with a BOM from a wide literal. */
        static const wchar_t k_w[] =
            L"Cast Vote Record,Precinct,Mayor\r\n"
            L"1,P1,Ren\x00e9\r\n"; /* René exercises non-ASCII transcoding */
        size_t nwch = ARRAYSIZE(k_w) - 1; /* drop the terminating NUL */
        size_t nbytes = 2 + nwch * 2;
        unsigned char *img = (unsigned char *)malloc(nbytes);
        BOOL wrote_ok;
        if (img == NULL)
        {
            wprintf(L"cvrcsv: oom\n");
            goto done;
        }
        img[0] = 0xFF;
        img[1] = 0xFE;
        {
            /* unit by unit: wchar_t is 4 bytes on macOS and Linux */
            size_t i;
            for (i = 0; i < nwch; i++)
            {
                img[2 + i * 2] = (unsigned char)(k_w[i] & 0xFF);
                img[3 + i * 2] = (unsigned char)((k_w[i] >> 8) & 0xFF);
            }
        }
        wrote_ok = cvr_write_bytes(pu16, img, nbytes);
        free(img);
        if (!wrote_ok)
        {
            wprintf(L"cvrcsv: u16 write failed\n");
            goto done;
        }
    }
    EeCvr_Init(&t);
    one[0] = pu16;
    s = EeCvr_LoadFromFiles(one, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.ncols != 3 || t.nrows != 1)
    {
        wprintf(L"cvrcsv: u16 load s=%d cols=%u rows=%u err=%s\n", (int)s, t.ncols,
                t.nrows, err);
        goto done;
    }
    EeCvr_GetCellW(&t, 0, 2, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"Ren\x00e9") != 0)
    {
        wprintf(L"cvrcsv: u16 value \"%s\"\n", buf);
        goto done;
    }

    rc = 0;
    wprintf(L"cvrcsv ok\n");

done:
    EeCvr_Clear(&t);
    DeleteFileW(pcsv);
    DeleteFileW(ptsv);
    DeleteFileW(pu16);
    if (rc != 0)
    {
        wprintf(L"cvrcsv test failed\n");
    }
    return rc;
}

/* An unquoted header (Travis County's G26 ES&S CSV): contest names with commas are
 * split into several cells while the ballot rows are quoted and padded with blanks to
 * the split width. The loader rejoins a name's pieces (each starts with a space; the
 * last ends with the contest id), keeps a title with no id on its own, groups the
 * repeated title + id as one vote-for-2 contest, loads the ballots in the right
 * columns, and notes the rejoin plus a row with a value past the rebuilt width
 * (tag: cvrjoin). */
static int test_cvr_unquoted_header(void)
{
    /* 13 raw header cells -> 9 columns. Row 3 has a stray value in the padding. */
    static const char k_csv[] =
        "Cast Vote Record,Precinct,Ballot Style,United States Representative, District 10 "
        "(54210),Travis Central Appraisal District, Travis County, Board of Directors, "
        "Place 2 (54404),Travis County ESD No. 4 Proposition A,Wells Branch Board (54581),"
        "Wells Branch Board (54581),Mayor (45918)\r\n"
        "1,P1,S1,Greg Casar (DEM) (EC10),Brian Pe\xc3\xb1" "a (EC106),FOR,Ann (EC1),"
        "undervote,Mo (EC9),,,,\r\n"
        "2,P2,S2,Lauren B. Pe\xc3\xb1" "a (REP) (EC11),undervote,,\"Bob \"\"B\"\" Lee (EC2)\","
        "Ann (EC1),,,,,\r\n"
        "3,P1,S1,undervote,undervote,AGAINST,Ann (EC1),undervote,Mo (EC9),,,stray,\r\n";
    wchar_t path[MAX_PATH];
    wchar_t err[512] = L"";
    wchar_t buf[160];
    const wchar_t *one[1];
    EeCvrTable t;
    EeLoadStatus s;
    int rc = 1;

    EeCvr_Init(&t);
    if (!cvr_temp_path(path, ARRAYSIZE(path), L"ee_cvr_unquoted.csv") ||
        !cvr_write_bytes(path, k_csv, sizeof(k_csv) - 1))
    {
        wprintf(L"cvrjoin: write failed\n");
        return 1;
    }
    one[0] = path;
    s = EeCvr_LoadFromFiles(one, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.ncols != 9 || t.frozen_count != 3 || t.nrows != 3)
    {
        wprintf(L"cvrjoin: load s=%d cols=%u frozen=%u rows=%u err=%s\n",
                (int)s,
                t.ncols,
                t.frozen_count,
                t.nrows,
                err);
        goto done;
    }
    if (wcscmp(t.col_titles[3], L"United States Representative, District 10 (54210)") != 0 ||
        wcscmp(t.col_titles[4],
               L"Travis Central Appraisal District, Travis County, Board of Directors, "
               L"Place 2 (54404)") != 0 ||
        wcscmp(t.col_titles[5], L"Travis County ESD No. 4 Proposition A") != 0 ||
        wcscmp(t.col_titles[6], L"Wells Branch Board (54581)") != 0 ||
        wcscmp(t.col_titles[7], L"Wells Branch Board (54581) (2)") != 0 ||
        wcscmp(t.col_titles[8], L"Mayor (45918)") != 0)
    {
        wprintf(L"cvrjoin: titles [3]=%s [4]=%s [5]=%s [6]=%s [7]=%s [8]=%s\n",
                t.col_titles[3],
                t.col_titles[4],
                t.col_titles[5],
                t.col_titles[6],
                t.col_titles[7],
                t.col_titles[8]);
        goto done;
    }
    if (t.col_group[5] != 5 || t.col_group[6] != 6 || t.col_group[7] != 6 ||
        t.col_group[8] != 8)
    {
        wprintf(L"cvrjoin: col_group mismatch\n");
        goto done;
    }
    EeCvr_GetViewCellW(&t, 0, 4, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"Brian Pe\x00f1" L"a (EC106)") != 0)
    {
        wprintf(L"cvrjoin: row0 col4 (%s)\n", buf);
        goto done;
    }
    EeCvr_GetViewCellW(&t, 0, 5, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"FOR") != 0)
    {
        wprintf(L"cvrjoin: row0 col5 (%s)\n", buf);
        goto done;
    }
    EeCvr_GetViewCellW(&t, 1, 6, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"Bob \"B\" Lee (EC2)") != 0)
    {
        wprintf(L"cvrjoin: row1 col6 (%s)\n", buf);
        goto done;
    }
    EeCvr_GetViewCellW(&t, 2, 8, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"Mo (EC9)") != 0)
    {
        wprintf(L"cvrjoin: row2 col8 (%s)\n", buf);
        goto done;
    }
    if (t.load_note == NULL || wcsstr(t.load_note, L"2 contest names") == NULL ||
        wcsstr(t.load_note, L"(13 header cells)") == NULL ||
        wcsstr(t.load_note, L"giving 9 columns") == NULL ||
        wcsstr(t.load_note, L"Warning: 1 ballot rows") == NULL)
    {
        wprintf(L"cvrjoin: note (%s)\n", t.load_note != NULL ? t.load_note : L"(none)");
        goto done;
    }
    rc = 0;
    wprintf(L"cvrjoin ok\n");

done:
    EeCvr_Clear(&t);
    DeleteFileW(path);
    if (rc != 0)
    {
        wprintf(L"cvrjoin test failed\n");
    }
    return rc;
}

/* Count of @p selection in the contest titled @p contest, or -1 if it has no tally row. */
static long cvrwide_count(const EeCvrTally *items,
                          uint32_t n,
                          const wchar_t *contest,
                          const wchar_t *selection)
{
    uint32_t i;
    for (i = 0; i < n; i++)
    {
        if (wcscmp(items[i].contest, contest) == 0 && wcscmp(items[i].selection, selection) == 0)
        {
            return (long)items[i].count;
        }
    }
    return -1;
}

/* A header that stops short of the ballots' values (Apache POI writes no blank header
 * cells, as in Travis County's G26 .xlsx CVR, where "Wells Branch ... (54581)" is vote
 * for 3 but has one header cell): the values past it load as more seats of the last
 * contest, files whose headers differ only by those unnamed seats load together in
 * either order, a named extra header cell is still a mismatch, and with no contest to
 * extend the values are dropped with a warning (tag: cvrwide). */
static int test_cvr_short_header(void)
{
    static const char *k_head =
        "<?xml version=\"1.0\"?><worksheet "
        "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\"><sheetData>";
    static const char *k_hdr4 =
        "<row r=\"1\"><c r=\"A1\" t=\"inlineStr\"><is><t>Cast Vote Record</t></is></c>"
        "<c r=\"B1\" t=\"inlineStr\"><is><t>Precinct</t></is></c>"
        "<c r=\"C1\" t=\"inlineStr\"><is><t>Mayor (100)</t></is></c>"
        "<c r=\"D1\" t=\"inlineStr\"><is><t>Board (54581)</t></is></c>";
    /* A (POI): 4 header cells, ballots fill up to 6. Row 4 leaves seats 2-3 empty. */
    static const char *k_a = "</row>"
                             "<row r=\"2\"><c r=\"A2\"><v>1</v></c>"
                             "<c r=\"B2\" t=\"inlineStr\"><is><t>P1</t></is></c>"
                             "<c r=\"C2\" t=\"inlineStr\"><is><t>Ann</t></is></c>"
                             "<c r=\"D2\" t=\"inlineStr\"><is><t>Xu</t></is></c>"
                             "<c r=\"E2\" t=\"inlineStr\"><is><t>Yi</t></is></c>"
                             "<c r=\"F2\" t=\"inlineStr\"><is><t>Zo</t></is></c>"
                             "</row><row r=\"3\"><c r=\"A3\"><v>2</v></c>"
                             "<c r=\"B3\" t=\"inlineStr\"><is><t>P2</t></is></c>"
                             "<c r=\"C3\" t=\"inlineStr\"><is><t>Bob</t></is></c>"
                             "<c r=\"D3\" t=\"inlineStr\"><is><t>Xu</t></is></c>"
                             "<c r=\"E3\" t=\"inlineStr\"><is><t>undervote</t></is></c>"
                             "<c r=\"F3\" t=\"inlineStr\"><is><t>undervote</t></is></c>"
                             "</row><row r=\"4\"><c r=\"A4\"><v>3</v></c>"
                             "<c r=\"B4\" t=\"inlineStr\"><is><t>P1</t></is></c>"
                             "<c r=\"C4\" t=\"inlineStr\"><is><t>Ann</t></is></c>"
                             "<c r=\"D4\" t=\"inlineStr\"><is><t>undervote</t></is></c>"
                             "<c r=\"E4\" t=\"inlineStr\"><is><t></t></is></c>"
                             "<c r=\"F4\" t=\"inlineStr\"><is><t></t></is></c>"
                             "</row>";
    /* B (Excel): the same header with its two blank seat cells written out. */
    static const char *k_b = "<c r=\"E1\" t=\"inlineStr\"><is><t></t></is></c>"
                             "<c r=\"F1\" t=\"inlineStr\"><is><t></t></is></c>"
                             "</row><row r=\"2\"><c r=\"A2\"><v>4</v></c>"
                             "<c r=\"B2\" t=\"inlineStr\"><is><t>P2</t></is></c>"
                             "<c r=\"C2\" t=\"inlineStr\"><is><t>Bob</t></is></c>"
                             "<c r=\"D2\" t=\"inlineStr\"><is><t>Yi</t></is></c>"
                             "<c r=\"E2\" t=\"inlineStr\"><is><t>Zo</t></is></c>"
                             "<c r=\"F2\" t=\"inlineStr\"><is><t>Xu</t></is></c>"
                             "</row>";
    /* C (POI again). */
    static const char *k_c = "</row>"
                             "<row r=\"2\"><c r=\"A2\"><v>5</v></c>"
                             "<c r=\"B2\" t=\"inlineStr\"><is><t>P1</t></is></c>"
                             "<c r=\"C2\" t=\"inlineStr\"><is><t>Ann</t></is></c>"
                             "<c r=\"D2\" t=\"inlineStr\"><is><t>Zo</t></is></c>"
                             "<c r=\"E2\" t=\"inlineStr\"><is><t>undervote</t></is></c>"
                             "<c r=\"F2\" t=\"inlineStr\"><is><t>undervote</t></is></c>"
                             "</row>";
    /* D: a fifth header cell that names another contest -> mismatch. */
    static const char *k_d = "<c r=\"E1\" t=\"inlineStr\"><is><t>Treasurer (7)</t></is></c>"
                             "</row><row r=\"2\"><c r=\"A2\"><v>6</v></c>"
                             "<c r=\"B2\" t=\"inlineStr\"><is><t>P1</t></is></c>"
                             "<c r=\"C2\" t=\"inlineStr\"><is><t>Ann</t></is></c>"
                             "<c r=\"E2\" t=\"inlineStr\"><is><t>Lu</t></is></c>"
                             "</row>";
    /* E: key columns only; the ballot's value has no contest to join. */
    static const char *k_e = "<row r=\"1\">"
                             "<c r=\"A1\" t=\"inlineStr\"><is><t>Cast Vote Record</t></is></c>"
                             "<c r=\"B1\" t=\"inlineStr\"><is><t>Precinct</t></is></c>"
                             "</row><row r=\"2\"><c r=\"A2\"><v>7</v></c>"
                             "<c r=\"B2\" t=\"inlineStr\"><is><t>P1</t></is></c>"
                             "<c r=\"C2\" t=\"inlineStr\"><is><t>Ann</t></is></c>"
                             "</row>";
    static const wchar_t k_board[] = L"Board (54581)";
    wchar_t pa[MAX_PATH], pb[MAX_PATH], pc[MAX_PATH], pd[MAX_PATH], pe[MAX_PATH];
    wchar_t err[512] = L"";
    char sheet[4096];
    const wchar_t *files[3];
    EeCvrTable t;
    EeCvrTally *items = NULL;
    uint32_t nitems = 0;
    EeLoadStatus s;
    int rc = 1;

    EeCvr_Init(&t);
    if (!cvr_temp_path(pa, ARRAYSIZE(pa), L"ee_cvrwide_a.xlsx") ||
        !cvr_temp_path(pb, ARRAYSIZE(pb), L"ee_cvrwide_b.xlsx") ||
        !cvr_temp_path(pc, ARRAYSIZE(pc), L"ee_cvrwide_c.xlsx") ||
        !cvr_temp_path(pd, ARRAYSIZE(pd), L"ee_cvrwide_d.xlsx") ||
        !cvr_temp_path(pe, ARRAYSIZE(pe), L"ee_cvrwide_e.xlsx"))
    {
        wprintf(L"cvrwide: temp path failed\n");
        return 1;
    }
    if (FAILED(StringCchPrintfA(sheet,
                                ARRAYSIZE(sheet),
                                "%s%s%s</sheetData></worksheet>",
                                k_head,
                                k_hdr4,
                                k_a)) ||
        !cvr_write_xlsx(pa, sheet) ||
        FAILED(StringCchPrintfA(sheet,
                                ARRAYSIZE(sheet),
                                "%s%s%s</sheetData></worksheet>",
                                k_head,
                                k_hdr4,
                                k_b)) ||
        !cvr_write_xlsx(pb, sheet) ||
        FAILED(StringCchPrintfA(sheet,
                                ARRAYSIZE(sheet),
                                "%s%s%s</sheetData></worksheet>",
                                k_head,
                                k_hdr4,
                                k_c)) ||
        !cvr_write_xlsx(pc, sheet) ||
        FAILED(StringCchPrintfA(sheet,
                                ARRAYSIZE(sheet),
                                "%s%s%s</sheetData></worksheet>",
                                k_head,
                                k_hdr4,
                                k_d)) ||
        !cvr_write_xlsx(pd, sheet) ||
        FAILED(StringCchPrintfA(sheet,
                                ARRAYSIZE(sheet),
                                "%s%s</sheetData></worksheet>",
                                k_head,
                                k_e)) ||
        !cvr_write_xlsx(pe, sheet))
    {
        wprintf(L"cvrwide: write failed\n");
        goto done;
    }

    /* A + B + C: seats 2-3 come from the values past A's and C's header. */
    files[0] = pa;
    files[1] = pb;
    files[2] = pc;
    s = EeCvr_LoadFromFiles(files, 3, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.ncols != 6 || t.frozen_count != 2 || t.nrows != 5)
    {
        wprintf(L"cvrwide: load s=%d cols=%u frozen=%u rows=%u err=%s\n",
                (int)s,
                t.ncols,
                t.frozen_count,
                t.nrows,
                err);
        goto done;
    }
    if (wcscmp(t.col_titles[4], L"Board (54581) (2)") != 0 ||
        wcscmp(t.col_titles[5], L"Board (54581) (3)") != 0 || t.col_group[3] != 3 ||
        t.col_group[4] != 3 || t.col_group[5] != 3)
    {
        wprintf(L"cvrwide: seats [4]=%s g%u [5]=%s g%u\n",
                t.col_titles[4],
                t.col_group[4],
                t.col_titles[5],
                t.col_group[5]);
        goto done;
    }
    if (!EeCvr_Tabulate(&t, FALSE, &items, &nitems) ||
        cvrwide_count(items, nitems, k_board, L"Xu") != 3 ||
        cvrwide_count(items, nitems, k_board, L"Yi") != 2 ||
        cvrwide_count(items, nitems, k_board, L"Zo") != 3 ||
        cvrwide_count(items, nitems, k_board, L"undervote") != 5 ||
        cvrwide_count(items, nitems, L"Mayor (100)", L"Ann") != 3)
    {
        wprintf(L"cvrwide: tally Xu=%ld Yi=%ld Zo=%ld under=%ld\n",
                cvrwide_count(items, nitems, k_board, L"Xu"),
                cvrwide_count(items, nitems, k_board, L"Yi"),
                cvrwide_count(items, nitems, k_board, L"Zo"),
                cvrwide_count(items, nitems, k_board, L"undervote"));
        goto done;
    }
    if (t.load_note == NULL ||
        wcsstr(t.load_note, L"\"ee_cvrwide_a.xlsx\" names 4 columns") == NULL ||
        wcsstr(t.load_note, L"4 ballot rows") == NULL ||
        wcsstr(t.load_note, L"the 2 columns after them") == NULL ||
        wcsstr(t.load_note, L"\"Board (54581)\"") == NULL)
    {
        wprintf(L"cvrwide: note (%s)\n", t.load_note != NULL ? t.load_note : L"(none)");
        goto done;
    }
    EeCvr_FreeTally(items, nitems);
    items = NULL;
    EeCvr_Clear(&t);

    /* B first: its blank header cells make the seats; A's shorter header still matches. */
    files[0] = pb;
    files[1] = pa;
    s = EeCvr_LoadFromFiles(files, 2, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.ncols != 6 || t.nrows != 4 || t.load_note != NULL)
    {
        wprintf(L"cvrwide: B+A s=%d cols=%u rows=%u note=%s err=%s\n",
                (int)s,
                t.ncols,
                t.nrows,
                t.load_note != NULL ? t.load_note : L"(none)",
                err);
        goto done;
    }
    EeCvr_Clear(&t);

    /* A named fifth header cell is a different layout. */
    files[0] = pa;
    files[1] = pd;
    s = EeCvr_LoadFromFiles(files, 2, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Error || t.nrows != 0)
    {
        wprintf(L"cvrwide: named extra header not rejected s=%d rows=%u\n", (int)s, t.nrows);
        goto done;
    }
    EeCvr_Clear(&t);

    /* No contest to extend: the value is dropped, and the note says so. */
    files[0] = pe;
    s = EeCvr_LoadFromFiles(files, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.ncols != 2 || t.load_note == NULL ||
        wcsstr(t.load_note, L"Warning: 1 ballot rows") == NULL ||
        wcsstr(t.load_note, L"were not loaded") == NULL)
    {
        wprintf(L"cvrwide: key-only s=%d cols=%u note=%s err=%s\n",
                (int)s,
                t.ncols,
                t.load_note != NULL ? t.load_note : L"(none)",
                err);
        goto done;
    }
    rc = 0;
    wprintf(L"cvrwide ok\n");

done:
    EeCvr_FreeTally(items, nitems);
    EeCvr_Clear(&t);
    DeleteFileW(pa);
    DeleteFileW(pb);
    DeleteFileW(pc);
    DeleteFileW(pd);
    DeleteFileW(pe);
    if (rc != 0)
    {
        wprintf(L"cvrwide test failed\n");
    }
    return rc;
}

/* Per-column value reports: EeCvr_FindColumnByTitle locates a key column by header,
 * EeCvr_ColumnHasReportableData is FALSE for an all-redacted column, and
 * EeCvr_CollectColumnCounts returns per-value ballot-record counts + a blank tally
 * (tag: cvrcnt). */
static int test_cvr_colcounts(void)
{
    static const char *k_head =
        "<?xml version=\"1.0\"?><worksheet "
        "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\"><sheetData>";
    /* A=Cast Vote Record, B=Batch, C=Precinct, D=Ballot Style (all key), E=Mayor. */
    static const char *k_hdr =
        "<row r=\"1\"><c r=\"A1\" t=\"inlineStr\"><is><t>Cast Vote Record</t></is></c>"
        "<c r=\"B1\" t=\"inlineStr\"><is><t>Batch</t></is></c>"
        "<c r=\"C1\" t=\"inlineStr\"><is><t>Precinct</t></is></c>"
        "<c r=\"D1\" t=\"inlineStr\"><is><t>Ballot Style</t></is></c>"
        "<c r=\"E1\" t=\"inlineStr\"><is><t>Mayor (10)</t></is></c></row>";
    /* Batch is entirely redacted (mixed spellings). Precinct: P1 x3, P2 x1, blank x1.
     * Every row has a Mayor selection so none is dropped as an empty ballot. */
    static const char *k_rows =
        "<row r=\"2\"><c r=\"A2\"><v>1</v></c>"
        "<c r=\"B2\" t=\"inlineStr\"><is><t>&lt;Redacted&gt;</t></is></c>"
        "<c r=\"C2\" t=\"inlineStr\"><is><t>P1</t></is></c>"
        "<c r=\"D2\" t=\"inlineStr\"><is><t>S1</t></is></c>"
        "<c r=\"E2\" t=\"inlineStr\"><is><t>Alice</t></is></c></row>"
        "<row r=\"3\"><c r=\"A3\"><v>2</v></c>"
        "<c r=\"B3\" t=\"inlineStr\"><is><t>&lt;REDACTED&gt;</t></is></c>"
        "<c r=\"C3\" t=\"inlineStr\"><is><t>P1</t></is></c>"
        "<c r=\"D3\" t=\"inlineStr\"><is><t>S1</t></is></c>"
        "<c r=\"E3\" t=\"inlineStr\"><is><t>Bob</t></is></c></row>"
        "<row r=\"4\"><c r=\"A4\"><v>3</v></c>"
        "<c r=\"B4\" t=\"inlineStr\"><is><t>&lt;Redact&gt;</t></is></c>"
        "<c r=\"C4\" t=\"inlineStr\"><is><t>P2</t></is></c>"
        "<c r=\"D4\" t=\"inlineStr\"><is><t>S2</t></is></c>"
        "<c r=\"E4\" t=\"inlineStr\"><is><t>Alice</t></is></c></row>"
        "<row r=\"5\"><c r=\"A5\"><v>4</v></c>"
        "<c r=\"B5\" t=\"inlineStr\"><is><t>&lt;Redacted&gt;</t></is></c>"
        "<c r=\"D5\" t=\"inlineStr\"><is><t>S2</t></is></c>"
        "<c r=\"E5\" t=\"inlineStr\"><is><t>Bob</t></is></c></row>"
        "<row r=\"6\"><c r=\"A6\"><v>5</v></c>"
        "<c r=\"B6\" t=\"inlineStr\"><is><t>&lt;Redacted&gt;</t></is></c>"
        "<c r=\"C6\" t=\"inlineStr\"><is><t>P1</t></is></c>"
        "<c r=\"D6\" t=\"inlineStr\"><is><t>S1</t></is></c>"
        "<c r=\"E6\" t=\"inlineStr\"><is><t>Alice</t></is></c></row>";

    wchar_t path[MAX_PATH];
    wchar_t err[512] = L"";
    char sheet[6144];
    const wchar_t *one[1];
    EeCvrTable t;
    EeLoadStatus s;
    EeCvrValueCount *items = NULL;
    uint32_t count = 0;
    uint32_t blank = 0;
    uint32_t colBatch = 99, colPrec = 99, colStyle = 99, colBogus = 99;
    uint32_t p1 = 0, p2 = 0;
    uint32_t i;
    int rc = 1;

    if (!cvr_temp_path(path, ARRAYSIZE(path), L"ee_cvr_cnt.xlsx"))
    {
        wprintf(L"cvrcnt: temp path failed\n");
        return 1;
    }
    StringCchPrintfA(sheet, ARRAYSIZE(sheet), "%s%s%s</sheetData></worksheet>", k_head, k_hdr,
                     k_rows);
    if (!cvr_write_xlsx(path, sheet))
    {
        wprintf(L"cvrcnt: write failed\n");
        return 1;
    }
    EeCvr_Init(&t);
    one[0] = path;
    s = EeCvr_LoadFromFiles(one, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.nrows != 5)
    {
        wprintf(L"cvrcnt: load s=%d rows=%u err=%s\n", (int)s, t.nrows, err);
        goto done;
    }
    if (!EeCvr_FindColumnByTitle(&t, L"Batch", &colBatch) ||
        !EeCvr_FindColumnByTitle(&t, L"Precinct", &colPrec) ||
        !EeCvr_FindColumnByTitle(&t, L"Ballot Style", &colStyle) ||
        colBatch != 1 || colPrec != 2 || colStyle != 3)
    {
        wprintf(L"cvrcnt: find columns batch=%u prec=%u style=%u\n", colBatch, colPrec, colStyle);
        goto done;
    }
    if (EeCvr_FindColumnByTitle(&t, L"Nonexistent", &colBogus))
    {
        wprintf(L"cvrcnt: found a nonexistent column\n");
        goto done;
    }
    /* Redacted Batch is not reportable; Precinct and Ballot Style are. */
    if (EeCvr_ColumnHasReportableData(&t, colBatch) ||
        !EeCvr_ColumnHasReportableData(&t, colPrec) ||
        !EeCvr_ColumnHasReportableData(&t, colStyle))
    {
        wprintf(L"cvrcnt: reportable batch=%d prec=%d style=%d\n",
                EeCvr_ColumnHasReportableData(&t, colBatch),
                EeCvr_ColumnHasReportableData(&t, colPrec),
                EeCvr_ColumnHasReportableData(&t, colStyle));
        goto done;
    }
    if (!EeCvr_CollectColumnCounts(&t, colPrec, &items, &count, &blank) || count != 2 || blank != 1)
    {
        wprintf(L"cvrcnt: precinct count=%u blank=%u (want 2,1)\n", count, blank);
        goto done;
    }
    for (i = 0; i < count; i++)
    {
        if (wcscmp(items[i].value, L"P1") == 0)
        {
            p1 = items[i].count;
        }
        else if (wcscmp(items[i].value, L"P2") == 0)
        {
            p2 = items[i].count;
        }
    }
    if (p1 != 3 || p2 != 1)
    {
        wprintf(L"cvrcnt: precinct P1=%u P2=%u (want 3,1)\n", p1, p2);
        goto done;
    }
    rc = 0;
    wprintf(L"cvrcnt ok\n");

done:
    EeCvr_FreeColumnCounts(items, count);
    EeCvr_Clear(&t);
    DeleteFileW(path);
    if (rc != 0)
    {
        wprintf(L"cvrcnt test failed\n");
    }
    return rc;
}

/* CVR delimited export: EeCvr_FormatDelimitedUtf8 emits a header row + rows with the
 * requested delimiter and RFC-4180 quoting (a comma-bearing contest name/value is
 * quoted for CSV but not for TSV) (tag: cvrexp). */
static int test_cvr_export(void)
{
    static const char *k_head =
        "<?xml version=\"1.0\"?><worksheet "
        "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\"><sheetData>";
    /* Contest header carries a comma so CSV must quote it. */
    static const char *k_hdr =
        "<row r=\"1\"><c r=\"A1\" t=\"inlineStr\"><is><t>Cast Vote Record</t></is></c>"
        "<c r=\"B1\" t=\"inlineStr\"><is><t>Precinct</t></is></c>"
        "<c r=\"C1\" t=\"inlineStr\"><is><t>Mayor, City X (10)</t></is></c></row>";
    static const char *k_rows =
        "<row r=\"2\"><c r=\"A2\"><v>1</v></c>"
        "<c r=\"B2\" t=\"inlineStr\"><is><t>P1</t></is></c>"
        "<c r=\"C2\" t=\"inlineStr\"><is><t>Bob, Jr.</t></is></c></row>"
        "<row r=\"3\"><c r=\"A3\"><v>2</v></c>"
        "<c r=\"B3\" t=\"inlineStr\"><is><t>P1</t></is></c>"
        "<c r=\"C3\" t=\"inlineStr\"><is><t>Alice</t></is></c></row>";

    wchar_t path[MAX_PATH];
    wchar_t err[512] = L"";
    char sheet[4096];
    const wchar_t *one[1];
    EeCvrTable t;
    EeLoadStatus s;
    uint32_t rows[8];
    uint32_t i;
    char *text = NULL;
    size_t len = 0;
    int rc = 1;

    if (!cvr_temp_path(path, ARRAYSIZE(path), L"ee_cvr_exp.xlsx"))
    {
        wprintf(L"cvrexp: temp path failed\n");
        return 1;
    }
    StringCchPrintfA(sheet, ARRAYSIZE(sheet), "%s%s%s</sheetData></worksheet>", k_head, k_hdr,
                     k_rows);
    if (!cvr_write_xlsx(path, sheet))
    {
        wprintf(L"cvrexp: write failed\n");
        return 1;
    }
    EeCvr_Init(&t);
    one[0] = path;
    s = EeCvr_LoadFromFiles(one, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.nrows != 2)
    {
        wprintf(L"cvrexp: load s=%d rows=%u err=%s\n", (int)s, t.nrows, err);
        goto done;
    }
    for (i = 0; i < t.nrows; i++)
    {
        rows[i] = i;
    }

    /* CSV: comma-bearing fields are quoted, header present. */
    if (!EeCvr_FormatDelimitedUtf8(&t, rows, t.nrows, ',', TRUE, &text, &len))
    {
        wprintf(L"cvrexp: csv format failed\n");
        goto done;
    }
    if (strstr(text, "Cast Vote Record,Precinct,\"Mayor, City X (10)\"\r\n") == NULL ||
        strstr(text, "1,P1,\"Bob, Jr.\"\r\n") == NULL ||
        strstr(text, "2,P1,Alice\r\n") == NULL)
    {
        wprintf(L"cvrexp: csv content unexpected:\n%hs\n", text);
        goto done;
    }
    free(text);
    text = NULL;

    /* TSV: no comma quoting needed (fields hold no tab). */
    if (!EeCvr_FormatDelimitedUtf8(&t, rows, t.nrows, '\t', TRUE, &text, &len))
    {
        wprintf(L"cvrexp: tsv format failed\n");
        goto done;
    }
    if (strstr(text, "Cast Vote Record\tPrecinct\tMayor, City X (10)\r\n") == NULL ||
        strstr(text, "1\tP1\tBob, Jr.\r\n") == NULL)
    {
        wprintf(L"cvrexp: tsv content unexpected:\n%hs\n", text);
        goto done;
    }
    rc = 0;
    wprintf(L"cvrexp ok\n");

done:
    free(text);
    EeCvr_Clear(&t);
    DeleteFileW(path);
    if (rc != 0)
    {
        wprintf(L"cvrexp test failed\n");
    }
    return rc;
}

/* Export round-trip fidelity for a "vote for N" contest: a contest's blank
 * continuation columns must export with BLANK headers (not their derived "(2)"
 * display titles), so re-importing the exported CSV regroups the columns into one
 * contest and tabulation is unchanged (tag: cvrrt). */
static int test_cvr_roundtrip(void)
{
    static const char *k_head =
        "<?xml version=\"1.0\"?><worksheet "
        "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\"><sheetData>";
    /* Column C is a titled 2-seat contest; column D is its BLANK continuation. */
    static const char *k_hdr =
        "<row r=\"1\"><c r=\"A1\" t=\"inlineStr\"><is><t>Cast Vote Record</t></is></c>"
        "<c r=\"B1\" t=\"inlineStr\"><is><t>Precinct</t></is></c>"
        "<c r=\"C1\" t=\"inlineStr\"><is><t>Council 2 Seats (10)</t></is></c>"
        "<c r=\"D1\"/>"
        "<c r=\"E1\" t=\"inlineStr\"><is><t>Mayor (11)</t></is></c></row>";
    static const char *k_rows =
        "<row r=\"2\"><c r=\"A2\"><v>1</v></c>"
        "<c r=\"B2\" t=\"inlineStr\"><is><t>P1</t></is></c>"
        "<c r=\"C2\" t=\"inlineStr\"><is><t>Alice</t></is></c>"
        "<c r=\"D2\" t=\"inlineStr\"><is><t>Bob</t></is></c>"
        "<c r=\"E2\" t=\"inlineStr\"><is><t>Xavier</t></is></c></row>"
        "<row r=\"3\"><c r=\"A3\"><v>2</v></c>"
        "<c r=\"B3\" t=\"inlineStr\"><is><t>P1</t></is></c>"
        "<c r=\"C3\" t=\"inlineStr\"><is><t>Bob</t></is></c>"
        "<c r=\"D3\" t=\"inlineStr\"><is><t>Alice</t></is></c>"
        "<c r=\"E3\" t=\"inlineStr\"><is><t>Yolanda</t></is></c></row>";

    wchar_t xpath[MAX_PATH];
    wchar_t cpath[MAX_PATH];
    wchar_t err[512] = L"";
    char sheet[4096];
    const wchar_t *one[1];
    EeCvrTable t;
    EeLoadStatus s;
    EeCvrTally *ta = NULL;
    EeCvrTally *tb = NULL;
    uint32_t na = 0, nb = 0, i;
    uint32_t *rows = NULL;
    char *csv = NULL;
    size_t csvlen = 0;
    int rc = 1;

    if (!cvr_temp_path(xpath, ARRAYSIZE(xpath), L"ee_cvr_rt.xlsx") ||
        !cvr_temp_path(cpath, ARRAYSIZE(cpath), L"ee_cvr_rt.csv"))
    {
        wprintf(L"cvrrt: temp path failed\n");
        return 1;
    }
    StringCchPrintfA(sheet, ARRAYSIZE(sheet), "%s%s%s</sheetData></worksheet>", k_head, k_hdr,
                     k_rows);
    if (!cvr_write_xlsx(xpath, sheet))
    {
        wprintf(L"cvrrt: write xlsx failed\n");
        return 1;
    }
    EeCvr_Init(&t);
    one[0] = xpath;
    s = EeCvr_LoadFromFiles(one, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.nrows != 2)
    {
        wprintf(L"cvrrt: xlsx load s=%d rows=%u err=%s\n", (int)s, t.nrows, err);
        goto done;
    }
    /* Baseline tally from the .xlsx (Council summed across C+D: Alice 2, Bob 2). */
    if (!EeCvr_Tabulate(&t, TRUE, &ta, &na))
    {
        wprintf(L"cvrrt: baseline tabulate failed\n");
        goto done;
    }
    /* Export all rows as CSV. */
    rows = (uint32_t *)malloc((size_t)t.nrows * sizeof(uint32_t));
    for (i = 0; i < t.nrows; i++)
    {
        rows[i] = i;
    }
    if (!EeCvr_FormatDelimitedUtf8(&t, rows, t.nrows, ',', TRUE, &csv, &csvlen))
    {
        wprintf(L"cvrrt: export failed\n");
        goto done;
    }
    /* The continuation column's header must be blank in the export. */
    if (strstr(csv, "Council 2 Seats (10),,Mayor (11)") == NULL)
    {
        wprintf(L"cvrrt: continuation header not blank in export:\n%hs\n", csv);
        goto done;
    }
    if (!cvr_write_bytes(cpath, csv, csvlen))
    {
        wprintf(L"cvrrt: write csv failed\n");
        goto done;
    }
    EeCvr_Clear(&t);
    EeCvr_Init(&t);
    one[0] = cpath;
    s = EeCvr_LoadFromFiles(one, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok)
    {
        wprintf(L"cvrrt: csv reload s=%d err=%s\n", (int)s, err);
        goto done;
    }
    if (!EeCvr_Tabulate(&t, TRUE, &tb, &nb))
    {
        wprintf(L"cvrrt: reloaded tabulate failed\n");
        goto done;
    }
    /* Tallies must be identical: same contest count and per-row values (no split
     * "Council 2 Seats (10) (2)" contest). */
    if (na != nb)
    {
        wprintf(L"cvrrt: tally count differs baseline=%u reloaded=%u\n", na, nb);
        goto done;
    }
    for (i = 0; i < na; i++)
    {
        if (wcscmp(ta[i].contest, tb[i].contest) != 0 ||
            wcscmp(ta[i].selection, tb[i].selection) != 0 || ta[i].count != tb[i].count)
        {
            wprintf(L"cvrrt: row %u differs (%s/%s/%u vs %s/%s/%u)\n", i, ta[i].contest,
                    ta[i].selection, ta[i].count, tb[i].contest, tb[i].selection, tb[i].count);
            goto done;
        }
    }
    rc = 0;
    wprintf(L"cvrrt ok\n");

done:
    EeCvr_FreeTally(ta, na);
    EeCvr_FreeTally(tb, nb);
    free(rows);
    free(csv);
    EeCvr_Clear(&t);
    DeleteFileW(xpath);
    DeleteFileW(cpath);
    if (rc != 0)
    {
        wprintf(L"cvrrt test failed\n");
    }
    return rc;
}

/* Author a zip of (name, xml) entries at @p path. */
static BOOL hart_write_zip(const wchar_t *path, const char *const *names,
                           const char *const *xmls, int n)
{
    mz_zip_archive zip;
    void *zbuf = NULL;
    size_t zsize = 0;
    FILE *fp = NULL;
    int i;
    BOOL ok = TRUE;
    memset(&zip, 0, sizeof(zip));
    if (!mz_zip_writer_init_heap(&zip, 0, 0))
    {
        return FALSE;
    }
    for (i = 0; i < n && ok; i++)
    {
        ok = mz_zip_writer_add_mem(&zip, names[i], xmls[i], strlen(xmls[i]),
                                   MZ_DEFAULT_COMPRESSION);
    }
    ok = ok && mz_zip_writer_finalize_heap_archive(&zip, &zbuf, &zsize);
    if (ok)
    {
        ok = (_wfopen_s(&fp, path, L"wb") == 0 && fp != NULL &&
              fwrite(zbuf, 1, zsize, fp) == zsize);
        if (fp != NULL)
        {
            fclose(fp);
        }
    }
    mz_free(zbuf);
    mz_zip_writer_end(&zip);
    return ok;
}

/* Find a tabulation entry's count by (contest, selection); -1 if absent. */
static long hart_find_count(EeCvrTally *items, uint32_t n, const wchar_t *contest,
                            const wchar_t *sel)
{
    uint32_t i;
    for (i = 0; i < n; i++)
    {
        if (wcscmp(items[i].contest, contest) == 0 && wcscmp(items[i].selection, sel) == 0)
        {
            return (long)items[i].count;
        }
    }
    return -1;
}

/* Export @p src to a CSV, reload it through the file loader, and verify the reloaded
 * table freezes @p want_frozen leading key columns and tabulates identically to @p src.
 * Guards the round-trip bug where a Hart export's key columns (Sheet Number, Batch
 * Sequence, Party, Is Blank, ...) were re-tabulated as contests because the CSV frozen-
 * column detector only knew the ES&S key names. Returns TRUE on success. */
static BOOL hart_csv_roundtrip_ok(const EeCvrTable *src, uint32_t want_frozen)
{
    wchar_t cpath[MAX_PATH] = L"";
    wchar_t err[512] = L"";
    const wchar_t *one[1];
    EeCvrTable t2;
    EeCvrTally *ba = NULL, *rb = NULL;
    uint32_t nba = 0, nrb = 0, i;
    uint32_t *rows = NULL;
    char *csv = NULL;
    size_t csvlen = 0;
    BOOL ok = FALSE;

    EeCvr_Init(&t2);
    if (!EeCvr_Tabulate(src, TRUE, &ba, &nba))
    {
        wprintf(L"hart-rt: baseline tabulate failed\n");
        goto out;
    }
    rows = (uint32_t *)malloc((size_t)src->nrows * sizeof(uint32_t));
    if (rows == NULL)
    {
        goto out;
    }
    for (i = 0; i < src->nrows; i++)
    {
        rows[i] = i;
    }
    if (!EeCvr_FormatDelimitedUtf8(src, rows, src->nrows, ',', TRUE, &csv, &csvlen))
    {
        wprintf(L"hart-rt: export failed\n");
        goto out;
    }
    if (!cvr_temp_path(cpath, ARRAYSIZE(cpath), L"ee_hart_rt.csv") ||
        !cvr_write_bytes(cpath, csv, csvlen))
    {
        wprintf(L"hart-rt: write csv failed\n");
        goto out;
    }
    one[0] = cpath;
    if (EeCvr_LoadFromFiles(one, 1, &t2, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"hart-rt: csv reload failed: %s\n", err);
        goto out;
    }
    if (t2.frozen_count != want_frozen)
    {
        wprintf(L"hart-rt: reloaded frozen=%u (want %u)\n", t2.frozen_count, want_frozen);
        goto out;
    }
    if (!EeCvr_Tabulate(&t2, TRUE, &rb, &nrb))
    {
        wprintf(L"hart-rt: reloaded tabulate failed\n");
        goto out;
    }
    if (nba != nrb)
    {
        wprintf(L"hart-rt: tally count differs baseline=%u reloaded=%u\n", nba, nrb);
        goto out;
    }
    for (i = 0; i < nba; i++)
    {
        if (wcscmp(ba[i].contest, rb[i].contest) != 0 ||
            wcscmp(ba[i].selection, rb[i].selection) != 0 || ba[i].count != rb[i].count)
        {
            wprintf(L"hart-rt: row %u differs (%s/%s/%u vs %s/%s/%u)\n", i, ba[i].contest,
                    ba[i].selection, ba[i].count, rb[i].contest, rb[i].selection, rb[i].count);
            goto out;
        }
    }
    ok = TRUE;

out:
    EeCvr_FreeTally(ba, nba);
    EeCvr_FreeTally(rb, nrb);
    free(rows);
    free(csv);
    EeCvr_Clear(&t2);
    DeleteFileW(cpath);
    return ok;
}

/* A Hart GENERAL-election export has no Party column, so its key block is 6 columns
 * (CvrGuid, Sheet Number, Batch Sequence, Batch Number, Precinct, Is Blank). Verify a
 * CSV with that header reloads with frozen_count == 6 and that the key columns are not
 * tabulated as contests. Returns TRUE on success. */
static BOOL hart_ge_reload_ok(void)
{
    static const char *k_csv =
        "CvrGuid,Sheet Number,Batch Sequence,Batch Number,Precinct,Is Blank,"
        "President,United States Senator\r\n"
        "AAA,1,1,1,101,false,Alice,Bob\r\n"
        "BBB,1,2,1,101,false,Alice,Carol\r\n";
    wchar_t cpath[MAX_PATH] = L"";
    wchar_t err[512] = L"";
    const wchar_t *one[1];
    EeCvrTable t;
    EeCvrTally *items = NULL;
    uint32_t nt = 0;
    BOOL ok = FALSE;

    EeCvr_Init(&t);
    if (!cvr_temp_path(cpath, ARRAYSIZE(cpath), L"ee_hart_ge.csv") ||
        !cvr_write_bytes(cpath, k_csv, strlen(k_csv)))
    {
        wprintf(L"hart-ge: write csv failed\n");
        goto out;
    }
    one[0] = cpath;
    if (EeCvr_LoadFromFiles(one, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"hart-ge: load failed: %s\n", err);
        goto out;
    }
    if (t.frozen_count != 6)
    {
        wprintf(L"hart-ge: frozen=%u (want 6)\n", t.frozen_count);
        goto out;
    }
    if (!EeCvr_Tabulate(&t, TRUE, &items, &nt))
    {
        wprintf(L"hart-ge: tabulate failed\n");
        goto out;
    }
    /* Real contests are counted; key columns are not. */
    if (hart_find_count(items, nt, L"President", L"Alice") != 2 ||
        hart_find_count(items, nt, L"United States Senator", L"Bob") != 1 ||
        hart_find_count(items, nt, L"Sheet Number", L"1") != -1 ||
        hart_find_count(items, nt, L"Is Blank", L"false") != -1 ||
        hart_find_count(items, nt, L"Batch Sequence", L"1") != -1)
    {
        wprintf(L"hart-ge: key column tabulated as a contest\n");
        goto out;
    }
    ok = TRUE;

out:
    EeCvr_FreeTally(items, nt);
    EeCvr_Clear(&t);
    DeleteFileW(cpath);
    return ok;
}

/* Hart races that share a title but not a contest Id (Tarrant G20's five cities' "Mayor")
 * get their own columns: "Mayor (Ed Lopez …)" and "Mayor (Linda Martin …)", by first
 * candidate; two "Proposition A"s that both start with Against are numbered by Id; a title
 * with one Id ("Sheriff") keeps its plain name. */
static BOOL hart_shared_titles_ok(void)
{
#define HART_ONE(GUID, CNAME, CID, OPT)                                                        \
    "<?xml version=\"1.0\" encoding=\"utf-8\"?><Cvr><Contests><Contest><Name>" CNAME             \
    "</Name><Id>" CID "</Id><Options><Option><Name>" OPT "</Name><Id>o</Id><Value>1</Value>"   \
    "</Option></Options></Contest><Contest><Name>Sheriff</Name><Id>sh</Id><Options><Option>"   \
    "<Name>Sam</Name><Id>s</Id><Value>1</Value></Option></Options></Contest></Contests>"       \
    "<SheetNumber>1</SheetNumber><PrecinctSplit><Name>101</Name><Id>x</Id></PrecinctSplit>"   \
    "<BatchSequence>1</BatchSequence><BatchNumber>1</BatchNumber><CvrGuid>" GUID              \
    "</CvrGuid><IsBlank>false</IsBlank></Cvr>"
    static const char *const k_xml[] = {
        HART_ONE("G1", "Mayor", "m1", "Tupou Helu Uhatafe"), HART_ONE("G2", "Mayor", "m2", "Ed Lopez"),
        HART_ONE("G3", "Mayor", "m1", "Linda Martin"),       HART_ONE("G4", "Proposition A", "pa", "For"),
        HART_ONE("G5", "Proposition A", "pb", "Against"),    HART_ONE("G6", "Proposition A", "pa", "Against"),
    };
#undef HART_ONE
    static const char *const k_names[] = {"1_G1.xml", "1_G2.xml", "1_G3.xml", "1_G4.xml", "1_G5.xml", "1_G6.xml"};
    wchar_t zpath[MAX_PATH], err[512] = L"";
    const wchar_t *one[1];
    EeCvrTable t;
    EeCvrTally *items = NULL;
    uint32_t nt = 0, col;
    BOOL ok = FALSE;
    if (!cvr_temp_path(zpath, ARRAYSIZE(zpath), L"ee_hart_shared.zip") ||
        !hart_write_zip(zpath, k_names, k_xml, (int)ARRAYSIZE(k_xml)))
    {
        wprintf(L"hart: shared titles: write zip failed\n");
        return FALSE;
    }
    EeCvr_Init(&t);
    one[0] = zpath;
    if (EeCvr_LoadFromHartZips(one, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok ||
        t.nrows != 6 || !EeCvr_Tabulate(&t, TRUE, &items, &nt))
    {
        wprintf(L"hart: shared titles: load %s\n", err);
        goto out;
    }
    if (hart_find_count(items, nt, L"Mayor (Linda Martin \x2026)", L"Linda Martin") != 1 ||
        hart_find_count(items, nt, L"Mayor (Linda Martin \x2026)", L"Tupou Helu Uhatafe") != 1 ||
        hart_find_count(items, nt, L"Mayor (Ed Lopez \x2026)", L"Ed Lopez") != 1 ||
        hart_find_count(items, nt, L"Proposition A (Against \x2026 #1)", L"For") != 1 ||
        hart_find_count(items, nt, L"Proposition A (Against \x2026 #1)", L"Against") != 1 ||
        hart_find_count(items, nt, L"Proposition A (Against \x2026 #2)", L"Against") != 1 ||
        hart_find_count(items, nt, L"Sheriff", L"Sam") != 6 || EeCvr_FindColumnByTitle(&t, L"Mayor", &col))
    {
        wprintf(L"hart: shared titles: tally mismatch\n");
        goto out;
    }
    ok = TRUE;
out:
    EeCvr_FreeTally(items, nt);
    EeCvr_Clear(&t);
    DeleteFileW(zpath);
    return ok;
}

/* Names a CVR breaks onto two lines, as Parker County's G24 Hart export writes them, are on one
 * line, from a Hart zip and from a CSV: a table cell shows only the first line on macOS. */
static BOOL cvr_two_line_names_ok(void)
{
#define HART_TWO(GUID, CNAME, CID, OPT)                                                        \
    "<?xml version=\"1.0\" encoding=\"utf-8\"?><Cvr><Contests><Contest><Name>" CNAME             \
    "</Name><Id>" CID "</Id><Options><Option><Name>" OPT "</Name><Id>o</Id><Value>1</Value>"   \
    "</Option></Options></Contest></Contests><SheetNumber>1</SheetNumber><PrecinctSplit>"      \
    "<Name>101</Name><Id>x</Id></PrecinctSplit><BatchSequence>1</BatchSequence>"               \
    "<BatchNumber>1</BatchNumber><CvrGuid>" GUID "</CvrGuid><IsBlank>false</IsBlank></Cvr>"
    static const char *const k_xml[] = {
        HART_TWO("G1", "United States Representative,\r\nDistrict 12", "r12", "Ann Lee"),
        HART_TWO("G2", "United States Representative,\r\nDistrict 25", "r25", "Bo Diaz"),
        HART_TWO("G3", "State Representative, \r\nDistrict 60", "s60", "Cy  Fox"),
        HART_TWO("G4", "President", "p", "\r\nDee Hall\nEli Moss\r\n"),
    };
#undef HART_TWO
    static const char *const k_names[] = {"1_G1.xml", "1_G2.xml", "1_G3.xml", "1_G4.xml"};
    static const char *k_csv =
        "Cast Vote Record,Precinct,Ballot Style,\"United States Representative,\r\nDistrict 12\",President\r\n"
        "1,101,A,Ann Lee,\"Dee Hall\r\nEli Moss\"\r\n"
        "2,101,A,Ann Lee,Dee Hall Eli Moss\r\n";
    static const wchar_t *const k_files[] = {L"ee_two_line.zip", L"ee_two_line.csv"};
    int pass;
    for (pass = 0; pass < 2; pass++)
    {
        wchar_t path[MAX_PATH], err[512] = L"";
        const wchar_t *one[1];
        EeCvrTable t;
        EeCvrTally *items = NULL;
        uint32_t nt = 0;
        EeLoadStatus st;
        BOOL ok;
        if (!cvr_temp_path(path, ARRAYSIZE(path), k_files[pass]) ||
            !(pass == 0 ? hart_write_zip(path, k_names, k_xml, (int)ARRAYSIZE(k_xml))
                        : cvr_write_bytes(path, k_csv, strlen(k_csv))))
        {
            wprintf(L"hart: two-line names: write failed\n");
            return FALSE;
        }
        EeCvr_Init(&t);
        one[0] = path;
        st = pass == 0 ? EeCvr_LoadFromHartZips(one, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err))
                       : EeCvr_LoadFromFiles(one, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
        ok = st == EeLoadStatus_Ok && EeCvr_Tabulate(&t, TRUE, &items, &nt);
        if (ok && pass == 0)
        {
            ok = hart_find_count(items, nt, L"United States Representative, District 12", L"Ann Lee") == 1 &&
                 hart_find_count(items, nt, L"United States Representative, District 25", L"Bo Diaz") == 1 &&
                 hart_find_count(items, nt, L"State Representative, District 60", L"Cy Fox") == 1 &&
                 hart_find_count(items, nt, L"President", L"Dee Hall Eli Moss") == 1;
        }
        else if (ok)
        {
            ok = hart_find_count(items, nt, L"United States Representative, District 12", L"Ann Lee") == 2 &&
                 hart_find_count(items, nt, L"President", L"Dee Hall Eli Moss") == 2;
        }
        if (!ok)
        {
            wprintf(L"hart: two-line names: pass %d: %u rows %s\n", pass, t.nrows, err);
        }
        EeCvr_FreeTally(items, nt);
        EeCvr_Clear(&t);
        DeleteFileW(path);
        if (!ok)
        {
            return FALSE;
        }
    }
    return TRUE;
}

/* Hart CVR loader: a zip of per-sheet XML files -> one row each; category-ordered
 * contests; vote-for-N expansion; write-in/overvote/undervote; multi-card via
 * SheetNumber (tag: hart). */
static int test_hart_cvr(void)
{
    /* Sheet 1: Governor listed BEFORE President (to prove federal-first reordering);
     * a write-in Senator, a vote-for-2 City Council, and an overvoted Attorney
     * General. Sheet 2: a proposition (SheetNumber 2 -> multi-card). */
    static const char *k_sheet1 =
        "<?xml version=\"1.0\" encoding=\"utf-8\"?>"
        "<Cvr xmlns=\"http://tempuri.org/CVRDesign.xsd\"><Contests>"
        "<Contest><Name>Governor</Name><Id>g1</Id><Options /><Undervotes>1</Undervotes></Contest>"
        "<Contest><Name>President</Name><Id>p1</Id><Options><Option><Name>Alice</Name><Id>a1</Id>"
        "<Value>1</Value></Option></Options></Contest>"
        /* Two US Rep districts in NON-numeric XML order, to prove natural-order sorting. */
        "<Contest><Name>United States Representative, District 33</Name><Id>r33</Id><Options>"
        "<Option><Name>Cand33</Name><Id>c33</Id><Value>1</Value></Option></Options></Contest>"
        "<Contest><Name>United States Representative, District 6</Name><Id>r6</Id><Options>"
        "<Option><Name>Cand6</Name><Id>c6</Id><Value>1</Value></Option></Options></Contest>"
        "<Contest><Name>United States Senator</Name><Id>s1</Id><Options><Option><Name /><Id>w1</Id>"
        "<Value>1</Value><WriteInData><OriginalText>ZZ</OriginalText>"
        "<WriteInDataStatus>Unresolved</WriteInDataStatus></WriteInData></Option></Options></Contest>"
        "<Contest><Name>City Council</Name><Id>c1</Id><Options>"
        "<Option><Name>Bob</Name><Id>b1</Id><Value>1</Value></Option>"
        "<Option><Name>Carol</Name><Id>c2</Id><Value>1</Value></Option></Options></Contest>"
        "<Contest><Name>Attorney General</Name><Id>ag1</Id><Options>"
        "<Option><Name>Dan</Name><Id>d1</Id><Value>1</Value></Option>"
        "<Option><Name>Eve</Name><Id>e1</Id><Value>1</Value></Option></Options><Overvoted /></Contest>"
        "</Contests><SheetNumber>1</SheetNumber>"
        "<PrecinctSplit><Name>101</Name><Id>x</Id></PrecinctSplit>"
        "<Party><Name>Democratic Party Ballot</Name><Id>y</Id></Party>"
        "<BatchSequence>1</BatchSequence><BatchNumber>1</BatchNumber>"
        "<CvrGuid>AAA</CvrGuid><IsBlank>false</IsBlank></Cvr>";
    static const char *k_sheet2 =
        "<?xml version=\"1.0\" encoding=\"utf-8\"?>"
        "<Cvr xmlns=\"http://tempuri.org/CVRDesign.xsd\"><Contests>"
        "<Contest><Name>Proposition 1</Name><Id>pr1</Id><Options>"
        "<Option><Name>Yes</Name><Id>yy</Id><Value>1</Value></Option></Options></Contest>"
        "</Contests><SheetNumber>2</SheetNumber>"
        "<PrecinctSplit><Name>101</Name><Id>x</Id></PrecinctSplit>"
        "<Party><Name>Democratic Party Ballot</Name><Id>y</Id></Party>"
        "<BatchSequence>1</BatchSequence><BatchNumber>1</BatchNumber>"
        "<CvrGuid>BBB</CvrGuid><IsBlank>false</IsBlank></Cvr>";
    /* A Republican ballot -> its President is a separate contest ("REP President"). */
    static const char *k_sheet3 =
        "<?xml version=\"1.0\" encoding=\"utf-8\"?>"
        "<Cvr xmlns=\"http://tempuri.org/CVRDesign.xsd\"><Contests>"
        "<Contest><Name>President</Name><Id>rp1</Id><Options><Option><Name>Zach</Name><Id>z1</Id>"
        "<Value>1</Value></Option></Options></Contest>"
        "</Contests><SheetNumber>1</SheetNumber>"
        "<PrecinctSplit><Name>101</Name><Id>x</Id></PrecinctSplit>"
        "<Party><Name>Republican Party Ballot</Name><Id>r</Id></Party>"
        "<BatchSequence>1</BatchSequence><BatchNumber>1</BatchNumber>"
        "<CvrGuid>CCC</CvrGuid><IsBlank>false</IsBlank></Cvr>";
    const char *names[3] = {"1_AAA.xml", "BBB.xml", "1_CCC.xml"};
    const char *xmls[3];
    wchar_t zpath[MAX_PATH];
    wchar_t err[512] = L"";
    const wchar_t *one[1];
    EeCvrTable t;
    EeLoadStatus s;
    EeCvrTally *items = NULL;
    uint32_t nt = 0;
    uint32_t colPres = 0, colGov = 0;
    int rc = 1;

    xmls[0] = k_sheet1;
    xmls[1] = k_sheet2;
    xmls[2] = k_sheet3;

    if (!cvr_temp_path(zpath, ARRAYSIZE(zpath), L"ee_hart.zip"))
    {
        wprintf(L"hart: temp path failed\n");
        return 1;
    }
    if (!hart_write_zip(zpath, names, xmls, 3))
    {
        wprintf(L"hart: write zip failed\n");
        return 1;
    }
    EeCvr_Init(&t);
    one[0] = zpath;
    s = EeCvr_LoadFromHartZips(one, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.nrows != 3)
    {
        wprintf(L"hart: load s=%d rows=%u err=%s\n", (int)s, t.nrows, err);
        goto done;
    }
    /* Frozen keys: CvrGuid, Sheet Number, Batch Sequence, Batch Number, Precinct,
     * Party, Is Blank -> 7 (Party present). */
    if (t.frozen_count != 7)
    {
        wprintf(L"hart: frozen=%u (want 7)\n", t.frozen_count);
        goto done;
    }
    if (!EeCvr_HasMultiCard(&t))
    {
        wprintf(L"hart: multi-card not detected\n");
        goto done;
    }
    {
        /* 3 sheets: 2 ballots (one sheet numbered 2) */
        EeCvrCardCounts cc;
        if (!EeCvr_CardCounts(&t, NULL, 0, &cc) || cc.rows != 3 || cc.ballots != 2 ||
            cc.method != EE_CVR_CARDS_SHEET_COLUMN)
        {
            wprintf(L"hart: card counts %u rows %u ballots method %d\n", cc.rows, cc.ballots, cc.method);
            goto done;
        }
    }
    /* Primary: contests are party-prefixed; federal (President) sorts before state
     * (Governor) despite the XML order. */
    if (!EeCvr_FindColumnByTitle(&t, L"DEM President", &colPres) ||
        !EeCvr_FindColumnByTitle(&t, L"DEM Governor", &colGov) || !(colPres < colGov))
    {
        wprintf(L"hart: ordering DEM President=%u DEM Governor=%u\n", colPres, colGov);
        goto done;
    }
    if (!EeCvr_Tabulate(&t, TRUE, &items, &nt))
    {
        wprintf(L"hart: tabulate failed\n");
        goto done;
    }
    if (hart_find_count(items, nt, L"DEM President", L"Alice") != 1 ||
        hart_find_count(items, nt, L"REP President", L"Zach") != 1 ||
        hart_find_count(items, nt, L"DEM United States Senator", L"write-in") != 1 ||
        hart_find_count(items, nt, L"DEM Governor", L"undervote") != 1 ||
        hart_find_count(items, nt, L"DEM Attorney General", L"overvote") != 1 ||
        hart_find_count(items, nt, L"DEM City Council", L"Bob") != 1 ||
        hart_find_count(items, nt, L"DEM City Council", L"Carol") != 1 ||
        hart_find_count(items, nt, L"DEM Proposition 1", L"Yes") != 1)
    {
        wprintf(L"hart: tally mismatch\n");
        goto done;
    }
    /* Natural contest order: District 6 must sort before District 33 (numeric, not
     * lexicographic and not XML order, which put 33 first). */
    {
        uint32_t cR6 = 0, cR33 = 0;
        if (!EeCvr_FindColumnByTitle(&t, L"DEM United States Representative, District 6", &cR6) ||
            !EeCvr_FindColumnByTitle(&t, L"DEM United States Representative, District 33", &cR33) ||
            cR6 >= cR33)
        {
            wprintf(L"hart: district natural order R6=%u R33=%u\n", cR6, cR33);
            goto done;
        }
    }
    /* Party-first reorder: REP-first puts a REP contest at the top; DEM-first a DEM. */
    EeCvr_ReorderTallyByParty(items, nt, EE_TAB_PARTY_REP);
    if (wcsncmp(items[0].contest, L"REP ", 4) != 0)
    {
        wprintf(L"hart: REP-first put %s at top\n", items[0].contest);
        goto done;
    }
    EeCvr_ReorderTallyByParty(items, nt, EE_TAB_PARTY_DEM);
    if (wcsncmp(items[0].contest, L"DEM ", 4) != 0)
    {
        wprintf(L"hart: DEM-first put %s at top\n", items[0].contest);
        goto done;
    }
    /* CSV round-trip: export this primary table (7 frozen keys incl. Party) and reload
     * it through the file loader; the key columns must stay frozen, not tabulated. */
    if (!hart_csv_roundtrip_ok(&t, 7))
    {
        goto done;
    }
    /* General-election reload: no Party column -> 6 frozen keys, none tabulated. */
    if (!hart_ge_reload_ok())
    {
        goto done;
    }
    if (!hart_shared_titles_ok())
    {
        goto done;
    }
    if (!cvr_two_line_names_ok())
    {
        goto done;
    }
    rc = 0;
    wprintf(L"hart ok\n");

done:
    EeCvr_FreeTally(items, nt);
    EeCvr_Clear(&t);
    DeleteFileW(zpath);
    if (rc != 0)
    {
        wprintf(L"hart test failed\n");
    }
    return rc;
}

/* ---- Hart PDF CVR Report fixtures ------------------------------------------------- */

/* Growable byte buffer for authoring test PDFs. */
typedef struct TBuf
{
    char *p;
    size_t len;
    size_t cap;
} TBuf;

static BOOL tb_add(TBuf *b, const void *s, size_t n)
{
    if (b->len + n + 1 > b->cap)
    {
        size_t nc = b->cap ? b->cap * 2 : 4096;
        char *np;
        while (nc < b->len + n + 1)
        {
            nc *= 2;
        }
        np = (char *)realloc(b->p, nc);
        if (np == NULL)
        {
            return FALSE;
        }
        b->p = np;
        b->cap = nc;
    }
    memcpy(b->p + b->len, s, n);
    b->len += n;
    b->p[b->len] = '\0';
    return TRUE;
}

static BOOL tb_printf(TBuf *b, const char *fmt, ...)
{
    char tmp[2048];
    va_list ap;
    va_start(ap, fmt);
    if (FAILED(StringCchVPrintfA(tmp, ARRAYSIZE(tmp), fmt, ap)))
    {
        va_end(ap);
        return FALSE;
    }
    va_end(ap);
    return tb_add(b, tmp, strlen(tmp));
}

/* One Reporting-Services-style cell: a clip rectangle with one text line per entry of
 * @p lines (NULL-terminated). A line starting with '<' is emitted as a hex string in
 * the Type0 font F255; anything else is a literal string in the WinAnsi font F5. */
static BOOL tpdf_cell(TBuf *c, double x, double y, double w, double h, const char *const *lines)
{
    int i, n = 0;
    BOOL ok;
    while (lines[n] != NULL)
    {
        n++;
    }
    ok = tb_printf(c, "q %.1f %.3f %.1f %.2f re W n\n", x, y, w, h);
    for (i = 0; i < n && ok; i++)
    {
        double ty = y + h - 10.8 - 13.32 * i;
        if (lines[i][0] == '<')
        {
            ok = tb_printf(c, "BT /F255 9.999 Tf 0 0 0 rg 523.653 TL %.3f %.3f Td %s Tj T* ET\n",
                           x + 0.016, ty, lines[i]);
        }
        else
        {
            ok = tb_printf(c, "BT /F5 9.999 Tf 0 0 0 rg 418.896 TL %.3f %.3f Td (", x + 0.016, ty);
            {
                const char *s;
                for (s = lines[i]; *s && ok; s++)
                {
                    if (*s == '(' || *s == ')' || *s == '\\')
                    {
                        ok = tb_add(c, "\\", 1);
                    }
                    ok = ok && tb_add(c, s, 1);
                }
            }
            ok = ok && tb_printf(c, ") Tj T* ET\n");
        }
    }
    return ok && tb_printf(c, "Q\n");
}

static BOOL tpdf_cell1(TBuf *c, double x, double y, double w, double h, const char *text)
{
    const char *lines[2];
    lines[0] = text;
    lines[1] = NULL;
    return tpdf_cell(c, x, y, w, h, lines);
}

/* A Hart CVR Report page header block + table header. */
typedef struct TPdfHdr
{
    const char *precinct;
    const char *party;
    const char *pplace;
    const char *vtype;
    const char *dtype;
    const char *dserial;
    const char *ddata;
    const char *cvrid;
    const char *batch;
} TPdfHdr;

static BOOL tpdf_header(TBuf *c, const TPdfHdr *h, int page, int pages)
{
    char tmp[256];
    BOOL ok = tpdf_cell1(c, 20.0, 741.4, 147.2, 24.8, "CVR Report");
    StringCchPrintfA(tmp, ARRAYSIZE(tmp), "Page %d of %d", page, pages);
    ok = ok && tpdf_cell1(c, 172.2, 688.8, 269.6, 10.4, tmp);
/* A NULL value models a county redaction: the label's cell is removed entirely. */
#define TPDF_LABEL(x, y, label, val)                                                   \
    if ((val) != NULL)                                                                 \
    {                                                                                  \
        StringCchPrintfA(tmp, ARRAYSIZE(tmp), "%s%s", label, val);                     \
        ok = ok && tpdf_cell1(c, x, y, 270.8, 14.4, tmp);                              \
    }
    TPDF_LABEL(23.0, 632.1, "Precinct: ", h->precinct);
    TPDF_LABEL(23.0, 617.7, "Party: ", h->party);
    TPDF_LABEL(23.0, 603.3, "Polling Place: ", h->pplace);
    TPDF_LABEL(23.0, 588.9, "Voting Type: ", h->vtype);
    TPDF_LABEL(318.2, 632.1, "Device Type: ", h->dtype);
    TPDF_LABEL(318.2, 617.7, "Device Serial: ", h->dserial);
    TPDF_LABEL(318.2, 603.3, "Device Data Id: ", h->ddata);
    TPDF_LABEL(318.2, 588.9, "Cvr Id: ", h->cvrid);
    TPDF_LABEL(23.0, 574.5, "Central Batch Id: ", h->batch);
#undef TPDF_LABEL
    ok = ok && tpdf_cell1(c, 20.0, 555.6, 269.6, 17.0, "Contest Title");
    ok = ok && tpdf_cell1(c, 315.2, 555.6, 269.6, 17.0, "Option");
    return ok;
}

/* One table row at row index @p r (top row 0): title + option(s). A title may be given
 * as two lines (wrapped -> a taller cell, options vertically centred). */
static BOOL tpdf_row(TBuf *c, double *y_top, const char *t1, const char *t2,
                     const char *const *opts)
{
    const char *tl[3];
    int nopt = 0, k;
    double h, y;
    BOOL ok;
    while (opts[nopt] != NULL)
    {
        nopt++;
    }
    tl[0] = t1;
    tl[1] = t2;
    tl[2] = NULL;
    h = (t2 != NULL || nopt > 1) ? 26.64 : 13.32;
    y = *y_top - h;
    ok = tpdf_cell(c, 27.2, y, 269.6, h, tl);
    for (k = 0; k < nopt && ok; k++)
    {
        double oy = (nopt == 1) ? y + (h - 13.32) / 2 : y + h - 13.32 * (k + 1);
        ok = tpdf_cell1(c, 315.2, oy, 269.6, 13.32, opts[k]);
    }
    *y_top = y - 4.0;
    return ok;
}

/* The Info Producer tpdf_write writes; NULL = Microsoft Reporting Services (Hart). */
static const char *g_tpdf_producer = NULL;
/* The Info Title tpdf_write writes; NULL = "Count_CvrReport" (a Hart CVR Report). */
static const char *g_tpdf_title = NULL;
/* The Info Creator tpdf_write writes (PDF string syntax); NULL = none. */
static const char *g_tpdf_creator = NULL;
/* tpdf_write: content streams as /Filter [/ASCII85Decode /FlateDecode] (ReportLab). */
static BOOL g_tpdf_a85 = FALSE;
/* tpdf_write: font F5 carries Helvetica /Widths (glyph runs then have widths). */
static BOOL g_tpdf_widths = FALSE;
static double rpdf_w(const char *s, double size);

/* ASCII85-encode @p n bytes into @p out (with the "~>" end mark). */
static BOOL tpdf_a85(TBuf *out, const unsigned char *d, size_t n)
{
    size_t i;
    BOOL ok = TRUE;
    for (i = 0; i < n && ok; i += 4)
    {
        size_t m = n - i < 4 ? n - i : 4, k;
        uint32_t v = 0;
        char g[5];
        for (k = 0; k < 4; k++)
        {
            v = (v << 8) | (k < m ? d[i + k] : 0);
        }
        if (v == 0 && m == 4)
        {
            ok = tb_add(out, "z", 1);
            continue;
        }
        for (k = 5; k-- > 0;)
        {
            g[k] = (char)('!' + v % 85);
            v /= 85;
        }
        ok = tb_add(out, g, m + 1);
    }
    return ok && tb_add(out, "~>", 2);
}

/* Write a PDF whose pages have the given content streams. @p hart adds the Info Title
 * and the Type0/ToUnicode font; @p break_startxref writes a bogus negative startxref so
 * the reader must rebuild its object index by scanning. */
static BOOL tpdf_write(const wchar_t *path, TBuf *pages, int npages, BOOL break_startxref)
{
    static const char k_Cmap[] =
        "/CIDInit /ProcSet findresource begin\n12 dict begin\nbegincmap\n"
        "/CMapName /Adobe-Identity-UCS def\n/CMapType 2 def\n"
        "1 begincodespacerange\n<0000> <FFFF>\nendcodespacerange\n"
        "1 beginbfchar\n<0078> <00f1>\nendbfchar\n"
        "1 beginbfrange\n<0003> <0061> <0020>\nendbfrange\n"
        "endcmap\nCMapName currentdict /CMap defineresource pop\nend\nend\n";
    TBuf b = {0};
    uint64_t offs[64];
    int nobj, i, xref_num;
    BOOL ok = TRUE;
    FILE *fp = NULL;
    uint64_t xref_off;

    /* objects: 1 catalog, 2 pages, 3 F5, 4 F255, 5 cmap, 6 info,
     * then per page: page, content, length (3 each), then the xref stream. */
    nobj = 6 + npages * 3;
    xref_num = nobj + 1;
    if (xref_num >= (int)ARRAYSIZE(offs))
    {
        return FALSE;
    }
    ok = tb_printf(&b, "%%PDF-1.7\r\n");
#define OBJ(n) (offs[n] = b.len, ok = ok && tb_printf(&b, "%d 0 obj\r\n", n))
    OBJ(1);
    ok = ok && tb_printf(&b, "<< /Type /Catalog /Pages 2 0 R >>\r\nendobj\r\n");
    OBJ(2);
    ok = ok && tb_printf(&b, "<< /Type /Pages /Count %d /Kids [", npages);
    for (i = 0; i < npages; i++)
    {
        ok = ok && tb_printf(&b, " %d 0 R", 7 + i * 3);
    }
    ok = ok && tb_printf(&b, " ] >>\r\nendobj\r\n");
    OBJ(3);
    ok = ok && tb_printf(&b, "<< /Type /Font /Subtype /TrueType /BaseFont /ABCDEE+Segoe#20UI "
                             "/Encoding /WinAnsiEncoding");
    if (g_tpdf_widths)
    {
        char ch[2] = {0, 0};
        ok = ok && tb_printf(&b, " /FirstChar 32 /LastChar 126 /Widths [");
        for (ch[0] = ' '; ch[0] <= '~' && ok; ch[0]++)
        {
            ok = tb_printf(&b, " %d", (int)(rpdf_w(ch, 1000.0) + 0.5));
        }
        ok = ok && tb_printf(&b, " ]");
    }
    ok = ok && tb_printf(&b, " >>\r\nendobj\r\n");
    OBJ(4);
    ok = ok && tb_printf(&b, "<< /Type /Font /Subtype /Type0 /BaseFont /ABCDEE+Segoe#20UI "
                             "/Encoding /Identity-H /ToUnicode 5 0 R >>\r\nendobj\r\n");
    OBJ(5);
    ok = ok && tb_printf(&b, "<< /Length %u >>\r\nstream\r\n", (unsigned)strlen(k_Cmap));
    ok = ok && tb_add(&b, k_Cmap, strlen(k_Cmap));
    ok = ok && tb_printf(&b, "\r\nendstream\r\nendobj\r\n");
    OBJ(6);
    ok = ok && tb_printf(&b, "<< /Title (%s) /Producer (%s)%s%s%s >>\r\nendobj\r\n",
                         g_tpdf_title != NULL ? g_tpdf_title : "Count_CvrReport",
                         g_tpdf_producer != NULL ? g_tpdf_producer
                                                 : "Microsoft Reporting Services PDF Rendering Extension 2019.11.0.0",
                         g_tpdf_creator != NULL ? " /Creator (" : "", g_tpdf_creator != NULL ? g_tpdf_creator : "",
                         g_tpdf_creator != NULL ? ")" : "");
    for (i = 0; i < npages && ok; i++)
    {
        int pn = 7 + i * 3;
        mz_ulong clen = mz_compressBound((mz_ulong)pages[i].len);
        unsigned char *z = (unsigned char *)malloc(clen);
        if (z == NULL ||
            mz_compress(z, &clen, (const unsigned char *)pages[i].p, (mz_ulong)pages[i].len) != MZ_OK)
        {
            free(z);
            ok = FALSE;
            break;
        }
        OBJ(pn);
        ok = ok && tb_printf(&b, "<< /Type /Page /Parent 2 0 R /MediaBox [ 0 0 612 792 ] "
                                 "/Contents %d 0 R /Resources << /Font << /F5 3 0 R "
                                 "/F255 4 0 R >> >> >>\r\nendobj\r\n", pn + 1);
        OBJ(pn + 1);
        if (g_tpdf_a85)
        {
            TBuf a = {0};
            ok = ok && tpdf_a85(&a, z, clen);
            clen = (mz_ulong)a.len;
            ok = ok && tb_printf(&b, "<</Length %d 0 R\r\n/Filter [ /ASCII85Decode /FlateDecode ] >>\r\nstream\r\n",
                                 pn + 2);
            ok = ok && tb_add(&b, a.p, a.len);
            free(a.p);
        }
        else
        {
            /* /Length is an indirect object written AFTER the stream (as SSRS does). */
            ok = ok && tb_printf(&b, "<</Length %d 0 R\r\n/Filter /FlateDecode >>\r\nstream\r\n", pn + 2);
            ok = ok && tb_add(&b, z, clen);
        }
        ok = ok && tb_printf(&b, "\r\nendstream\r\nendobj\r\n");
        OBJ(pn + 2);
        ok = ok && tb_printf(&b, "%lu\r\nendobj\r\n", (unsigned long)clen);
        free(z);
    }
    /* xref stream: W [1 4 2], one entry per object 0..xref_num */
    xref_off = b.len;
    offs[xref_num] = xref_off;
    if (ok)
    {
        unsigned char raw[64 * 7];
        mz_ulong clen = mz_compressBound(sizeof(raw));
        unsigned char *z = (unsigned char *)malloc(clen);
        int nent = xref_num + 1;
        for (i = 0; i < nent; i++)
        {
            unsigned char *e = raw + i * 7;
            uint64_t o = (i == 0) ? 0 : offs[i];
            e[0] = (unsigned char)(i == 0 ? 0 : 1);
            e[1] = (unsigned char)(o >> 24);
            e[2] = (unsigned char)(o >> 16);
            e[3] = (unsigned char)(o >> 8);
            e[4] = (unsigned char)o;
            e[5] = (unsigned char)(i == 0 ? 0xFF : 0);
            e[6] = (unsigned char)(i == 0 ? 0xFF : 0);
        }
        if (z == NULL || mz_compress(z, &clen, raw, (mz_ulong)(nent * 7)) != MZ_OK)
        {
            ok = FALSE;
        }
        else
        {
            ok = tb_printf(&b, "%d 0 obj\r\n<< /Type /XRef /Index [ 0 %d ] /W [ 1 4 2 ] "
                               "/Filter /FlateDecode /Size %d /Length %lu /Root 1 0 R "
                               "/Info 6 0 R >>\r\nstream\r\n",
                           xref_num, nent, nent, (unsigned long)clen) &&
                 tb_add(&b, z, clen) && tb_printf(&b, "\r\nendstream\r\nendobj\r\n");
        }
        free(z);
    }
#undef OBJ
    ok = ok && tb_printf(&b, "startxref\r\n%s%lu\r\n%%%%EOF", break_startxref ? "-" : "",
                         break_startxref ? 1234ul : (unsigned long)xref_off);
    if (ok)
    {
        ok = (_wfopen_s(&fp, path, L"wb") == 0 && fp != NULL && fwrite(b.p, 1, b.len, fp) == b.len);
        if (fp != NULL)
        {
            fclose(fp);
        }
    }
    free(b.p);
    return ok;
}

/* Build the 3-page Hart CVR Report fixture: record A (DEM) spans pages 1-2, record B
 * (REP) is page 3. @p guid_a / @p guid_b set the Cvr Ids. */
static BOOL tpdf_hart_fixture(const wchar_t *path, const char *guid_a, const char *guid_b,
                              BOOL break_startxref)
{
    static const char *o_alice[] = {"Alice", NULL};
    static const char *o_under[] = {"Undervotes: 1", NULL};
    static const char *o_over[] = {"Overvote", NULL};
    static const char *o_wi[] = {"Write-in", NULL};
    static const char *o_council[] = {"Bob", "Carol", NULL};
    /* "Perla Mu\xf1oz" through the Type0 font: ASCII c -> code c - 29, n-tilde -> 0x0078 */
    static const char *o_munoz[] = {"<003300480055004f004400030030005800780052005d>", NULL};
    static const char *o_yes[] = {"Yes", NULL};
    static const char *o_zach[] = {"Zach", NULL};
    TBuf pg[3];
    TPdfHdr ha, hb;
    double y;
    BOOL ok;
    int i;
    ZeroMemory(pg, sizeof(pg));
    ZeroMemory(&ha, sizeof(ha));
    ha.precinct = "101 - 001"; /* PDF spacing; loads as "101-001" like the XML */
    ha.party = "Democratic Party Ballot";
    ha.pplace = "Central Library";
    ha.vtype = "Election Day Voting";
    ha.dtype = "Scan";
    ha.dserial = "S1902990909";
    ha.ddata = "XY(1)Z";
    ha.cvrid = guid_a;
    ha.batch = "";
    hb = ha;
    hb.party = "Republican Party Ballot";
    hb.pplace = "EV - Town Hall";
    hb.vtype = "Early Voting";
    hb.cvrid = guid_b;

    ok = tpdf_header(&pg[0], &ha, 1, 3);
    y = 551.9;
    ok = ok && tpdf_row(&pg[0], &y, "Governor", NULL, o_under); /* listed before President */
    ok = ok && tpdf_row(&pg[0], &y, "President", NULL, o_alice);
    ok = ok && tpdf_row(&pg[0], &y, "Attorney General", NULL, o_over);
    ok = ok && tpdf_row(&pg[0], &y, "United States Senator", NULL, o_wi);
    ok = ok && tpdf_row(&pg[0], &y, "City Council", NULL, o_council);
    ok = ok && tpdf_header(&pg[1], &ha, 2, 3); /* same Cvr Id: continuation page */
    y = 551.9;
    ok = ok && tpdf_row(&pg[1], &y, "Lieutenant Governor", NULL, o_munoz);
    ok = ok && tpdf_row(&pg[1], &y, "Proposition ", "1", o_yes); /* wrapped title */
    ok = ok && tpdf_header(&pg[2], &hb, 3, 3);
    y = 551.9;
    ok = ok && tpdf_row(&pg[2], &y, "President", NULL, o_zach);
    ok = ok && tpdf_write(path, pg, 3, break_startxref);
    for (i = 0; i < 3; i++)
    {
        free(pg[i].p);
    }
    return ok;
}

/* A one-page PDF that is not a Hart CVR Report. */
static BOOL tpdf_other_fixture(const wchar_t *path)
{
    TBuf pg = {0};
    BOOL ok = tpdf_cell1(&pg, 72.0, 700.0, 300.0, 14.0, "Cast Vote Record Export") &&
              tpdf_cell1(&pg, 72.0, 680.0, 300.0, 14.0, "Ballot ID: 1 Precinct: 101") &&
              tpdf_write(path, &pg, 1, FALSE);
    free(pg.p);
    return ok;
}

/* Ballot-record count of @p value in the column titled @p title (what a CVR value
 * report shows); -1 if the column is missing, not reportable, or lacks the value. */
static long hart_value_count(const EeCvrTable *t, const wchar_t *title, const wchar_t *value)
{
    uint32_t col = 0, n = 0, blank = 0, i;
    EeCvrValueCount *items = NULL;
    long found = -1;
    if (!EeCvr_FindColumnByTitle(t, title, &col) || !EeCvr_ColumnHasReportableData(t, col) ||
        !EeCvr_CollectColumnCounts(t, col, &items, &n, &blank))
    {
        return -1;
    }
    for (i = 0; i < n; i++)
    {
        if (wcscmp(items[i].value, value) == 0)
        {
            found = (long)items[i].count;
        }
    }
    EeCvr_FreeColumnCounts(items, n);
    return found;
}

/* A redacted Hart report (Burnet County style): only Precinct and Cvr Id remain in the
 * header, and a vote-for-3 contest is printed as one row per seat with its title
 * repeated. Two records. */
static BOOL tpdf_redacted_fixture(const wchar_t *path)
{
    static const char *o_under[] = {"Undervotes: 1", NULL};
    static const char *o_ann[] = {"Ann", NULL};
    static const char *o_ben[] = {"Ben", NULL};
    static const char *o_cy[] = {"Cy", NULL};
    static const char *o_dee[] = {"Dee", NULL};
    static const char *o_yes[] = {"YES", NULL};
    TBuf pg[2];
    TPdfHdr h;
    double y;
    BOOL ok;
    ZeroMemory(pg, sizeof(pg));
    ZeroMemory(&h, sizeof(h)); /* every field NULL = redacted */
    h.precinct = "BURNT";
    h.cvrid = "DDDDDDDD-1111-2222-3333-444444444444";
    ok = tpdf_header(&pg[0], &h, 1, 2);
    y = 551.9;
    ok = ok && tpdf_row(&pg[0], &y, "CITY COUNCIL MEMBERS", NULL, o_under);
    ok = ok && tpdf_row(&pg[0], &y, "CITY COUNCIL MEMBERS", NULL, o_ann);
    ok = ok && tpdf_row(&pg[0], &y, "CITY COUNCIL MEMBERS", NULL, o_ben);
    ok = ok && tpdf_row(&pg[0], &y, "PROPOSITION A", NULL, o_yes);
    h.precinct = "18 - 03";
    h.cvrid = "EEEEEEEE-1111-2222-3333-444444444444";
    ok = ok && tpdf_header(&pg[1], &h, 2, 2);
    y = 551.9;
    ok = ok && tpdf_row(&pg[1], &y, "CITY COUNCIL MEMBERS", NULL, o_ann);
    ok = ok && tpdf_row(&pg[1], &y, "CITY COUNCIL MEMBERS", NULL, o_cy);
    ok = ok && tpdf_row(&pg[1], &y, "CITY COUNCIL MEMBERS", NULL, o_dee);
    ok = ok && tpdf_write(path, pg, 2, FALSE);
    free(pg[0].p);
    free(pg[1].p);
    return ok;
}

/* One line of text at (@p x, @p y) in font F5 (no /Widths: the reader estimates its width). */
static BOOL hvs_run(TBuf *b, double x, double y, double size, const char *text)
{
    return tb_printf(b, "BT /F5 %.1f Tf 1 0 0 1 %.1f %.1f Tm (%s) Tj ET\n", size, x, y, text);
}

/* The page header of a Hart HVS "Votes by Precinct" report. The title is drawn in two touching
 * pieces as PostScript copies draw it; @p at_label draws the precinct and party values at their
 * labels' own position (Burnet County's PR24 Democratic copies). */
static BOOL hvs_header(TBuf *b, const char *precinct, BOOL at_label, int page, int pages)
{
    char foot[32];
    StringCchPrintfA(foot, ARRAYSIZE(foot), "Page %d of %d", page, pages);
    return hvs_run(b, 245.0, 766.0, 14.0, "V") && hvs_run(b, 252.7, 766.0, 14.0, "otes by Precinct") &&
           hvs_run(b, 220.0, 752.0, 12.0, "November 2026 Early Voting") &&
           hvs_run(b, 26.0, 729.0, 10.5, "Precinct: ") && hvs_run(b, at_label ? 26.0 : 74.0, 729.0, 10.5, precinct) &&
           hvs_run(b, 26.0, 715.0, 10.5, "Party: ") && hvs_run(b, at_label ? 26.0 : 59.0, 715.0, 10.5, "NP") &&
           hvs_run(b, 26.0, 688.0, 10.5, "Contest Title") && hvs_run(b, 317.0, 688.0, 10.5, "Candidate/Option") &&
           hvs_run(b, 26.0, 19.5, 9.0, "10/30/2026  1:51:31PM") && hvs_run(b, 519.0, 19.5, 9.0, foot);
}

/* One contest row (title, choice, and a write-in's name beside "Write-in") at line @p *y. */
static BOOL hvs_row(TBuf *b, double *y, const char *title, const char *choice, const char *writein)
{
    BOOL ok = hvs_run(b, 26.0, *y, 8.8, title) && hvs_run(b, 317.0, *y, 8.9, choice) &&
              (writein == NULL || hvs_run(b, 435.5, *y, 8.9, writein));
    *y -= 13.0;
    return ok;
}

/* Hart HVS "Votes by Precinct" CVR report (tag: hvspdf; needs src\hart_hvs.c): one ballot per
 * page, read with the Hart loader. Page 2 is printed with two contest titles cut short to the
 * same text (completed by ballot order: the first is Place 2, the second Place 3), its precinct
 * value drawn at the label, and a written-in name wrapped onto a second line; "PROPOSITION 1"
 * beside "PROPOSITION 10" on every ballot is not a cut title. */
static int test_hvs_pdf(void)
{
    TBuf pg[3];
    wchar_t pdf[MAX_PATH];
    wchar_t err[512] = L"";
    wchar_t buf[256];
    const wchar_t *paths[1];
    EeCvrTable t;
    EeCvrTally *items = NULL;
    uint32_t nt = 0, col = 0;
    double y;
    BOOL ok;
    int rc = 1;

    ZeroMemory(pg, sizeof(pg));
    EeCvr_Init(&t);
    ok = cvr_temp_path(pdf, ARRAYSIZE(pdf), L"G26_Early Voting CVRs.pdf");
    y = 674.0;
    ok = ok && hvs_header(&pg[0], "7", FALSE, 1, 3) &&
         hvs_row(&pg[0], &y, "PRESIDENT / VICE-PRESIDENT", "Write-in", "SOME BODY") &&
         hvs_row(&pg[0], &y, "JUSTICE, COURT OF APPEALS, PLACE 2", "Ann", NULL) &&
         hvs_row(&pg[0], &y, "JUSTICE, COURT OF APPEALS, PLACE 3", "No Selection", NULL) &&
         hvs_row(&pg[0], &y, "PROPOSITION 1", "YES", NULL) && hvs_row(&pg[0], &y, "PROPOSITION 10", "NO", NULL);
    y = 674.0;
    ok = ok && hvs_header(&pg[1], "7", TRUE, 2, 3) &&
         hvs_row(&pg[1], &y, "PRESIDENT / VICE-PRESIDENT", "Write-in", "A NAME TOO LONG TO F") &&
         hvs_run(&pg[1], 435.5, y + 6.5, 8.9, "IT") && /* the name's wrapped end, between the rows */
         hvs_row(&pg[1], &y, "JUSTICE, COURT OF APPEALS, P", "Bea", NULL) &&
         hvs_row(&pg[1], &y, "JUSTICE, COURT OF APPEALS, P", "Cy", NULL) &&
         hvs_row(&pg[1], &y, "PROPOSITION 1", "NO", NULL) && hvs_row(&pg[1], &y, "PROPOSITION 10", "YES", NULL);
    y = 674.0;
    ok = ok && hvs_header(&pg[2], "8", FALSE, 3, 3) &&
         hvs_row(&pg[2], &y, "PRESIDENT / VICE-PRESIDENT", "Zed/Ann Smith", NULL) &&
         hvs_row(&pg[2], &y, "JUSTICE, COURT OF APPEALS, PLACE 2", "Dan", NULL) &&
         hvs_row(&pg[2], &y, "JUSTICE, COURT OF APPEALS, PLACE 3", "Eve", NULL) &&
         hvs_row(&pg[2], &y, "PROPOSITION 1", "YES", NULL) && hvs_row(&pg[2], &y, "PROPOSITION 10", "NO", NULL);
    if (!ok || !tpdf_write(pdf, pg, 3, FALSE))
    {
        wprintf(L"hvspdf: write pdf failed\n");
        goto done;
    }
    if (!EeCvr_IsHartCvrPdf(pdf, err, ARRAYSIZE(err)))
    {
        wprintf(L"hvspdf: not detected: %s\n", err);
        goto done;
    }
    paths[0] = pdf;
    if (EeCvr_LoadFromHartFiles(paths, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok ||
        t.nrows != 3)
    {
        wprintf(L"hvspdf: load rows=%u err=%s\n", t.nrows, err);
        goto done;
    }
    EeCvr_GetCellW(&t, 1, 0, buf, ARRAYSIZE(buf));
    if (!EeCvr_FindColumnByTitle(&t, L"Report Page", &col) || col != 0 || wcscmp(buf, L"G26_Early Voting CVRs p.2") != 0)
    {
        wprintf(L"hvspdf: report page column (%s)\n", buf);
        goto done;
    }
    if (!EeCvr_FindColumnByTitle(&t, L"Precinct", &col) ||
        (EeCvr_GetCellW(&t, 1, col, buf, ARRAYSIZE(buf)), wcscmp(buf, L"7") != 0) ||
        !EeCvr_FindColumnByTitle(&t, L"Voting Type", &col) ||
        (EeCvr_GetCellW(&t, 2, col, buf, ARRAYSIZE(buf)), wcscmp(buf, L"Early Voting") != 0) ||
        EeCvr_FindColumnByTitle(&t, L"JUSTICE, COURT OF APPEALS, P", &col))
    {
        wprintf(L"hvspdf: precinct / voting type / cut title (%s)\n", buf);
        goto done;
    }
    if (!EeCvr_Tabulate(&t, TRUE, &items, &nt) ||
        hart_find_count(items, nt, L"JUSTICE, COURT OF APPEALS, PLACE 2", L"Bea") != 1 ||
        hart_find_count(items, nt, L"JUSTICE, COURT OF APPEALS, PLACE 3", L"Cy") != 1 ||
        hart_find_count(items, nt, L"JUSTICE, COURT OF APPEALS, PLACE 3", L"undervote") != 1 ||
        hart_find_count(items, nt, L"PRESIDENT / VICE-PRESIDENT", L"write-in") != 2 ||
        hart_find_count(items, nt, L"PRESIDENT / VICE-PRESIDENT", L"Zed/Ann Smith") != 1 ||
        hart_find_count(items, nt, L"PROPOSITION 1", L"NO") != 1 ||
        hart_find_count(items, nt, L"PROPOSITION 10", L"YES") != 1)
    {
        uint32_t k;
        wprintf(L"hvspdf: tally mismatch\n");
        for (k = 0; k < nt; k++)
        {
            wprintf(L"   %s | %s | %u\n", items[k].contest, items[k].selection, items[k].count);
        }
        goto done;
    }
    if (t.load_note == NULL || wcsstr(t.load_note, L"Votes by Precinct") == NULL ||
        wcsstr(t.load_note, L"2 were completed") == NULL || wcsstr(t.load_note, L"without a choice") != NULL)
    {
        wprintf(L"hvspdf: note: %s\n", t.load_note ? t.load_note : L"(none)");
        goto done;
    }
    rc = 0;
    wprintf(L"hvspdf ok\n");
done:
    EeCvr_FreeTally(items, nt);
    EeCvr_Clear(&t);
    DeleteFileW(pdf);
    free(pg[0].p);
    free(pg[1].p);
    free(pg[2].p);
    if (rc != 0)
    {
        wprintf(L"hvspdf test failed\n");
    }
    return rc;
}

/* Hart PDF CVR Report loading (tag: hartpdf): PDF-only rows/keys/tallies (incl. a
 * record continued across pages, a wrapped title, vote-for-2, overvote, undervote,
 * write-in, and a ToUnicode-mapped accented name); object-index rebuild after a bogus
 * startxref; rejection of a non-Hart PDF; ZIP+PDF decoration by Cvr Id; an error
 * when a ZIP and PDF share no Cvr Id; and a county-redacted report (header fields
 * removed -> no columns for them; a vote-for-3 contest printed as repeated rows). */
static int test_hart_pdf(void)
{
    static const char *k_GuidA = "AAAAAAAA-1111-2222-3333-444444444444";
    static const char *k_GuidB = "BBBBBBBB-1111-2222-3333-444444444444";
    static const char *k_xa =
        "<?xml version=\"1.0\" encoding=\"utf-8\"?><Cvr><Contests>"
        "<Contest><Name>President</Name><Id>p</Id><Options><Option><Name>Alice</Name><Id>a</Id>"
        "<Value>1</Value></Option></Options></Contest></Contests>"
        "<BatchSequence>7</BatchSequence><BatchNumber>12</BatchNumber><SheetNumber>1</SheetNumber>"
        "<PrecinctSplit><Name>101-001</Name><Id>x</Id></PrecinctSplit>"
        "<Party><Name>Democratic Party Ballot</Name><Id>y</Id></Party>"
        "<CvrGuid>aaaaaaaa-1111-2222-3333-444444444444</CvrGuid><IsBlank>false</IsBlank></Cvr>";
    static const char *k_xc =
        "<?xml version=\"1.0\" encoding=\"utf-8\"?><Cvr><Contests>"
        "<Contest><Name>President</Name><Id>p</Id><Options><Option><Name>Zed</Name><Id>z</Id>"
        "<Value>1</Value></Option></Options></Contest></Contests>"
        "<BatchSequence>8</BatchSequence><BatchNumber>12</BatchNumber><SheetNumber>1</SheetNumber>"
        "<PrecinctSplit><Name>101-001</Name><Id>x</Id></PrecinctSplit>"
        "<Party><Name>Democratic Party Ballot</Name><Id>y</Id></Party>"
        "<CvrGuid>cccccccc-1111-2222-3333-444444444444</CvrGuid><IsBlank>false</IsBlank></Cvr>";
    wchar_t pdf[MAX_PATH], pdf_broken[MAX_PATH], pdf_other[MAX_PATH], zip_ok[MAX_PATH],
        zip_none[MAX_PATH], pdf_redacted[MAX_PATH];
    wchar_t err[512] = L"";
    wchar_t buf[256];
    const wchar_t *paths[2];
    const char *names[2];
    const char *xmls[2];
    EeCvrTable t;
    EeLoadStatus s;
    EeCvrTally *items = NULL;
    uint32_t nt = 0, col = 0, col2 = 0;
    int rc = 1;

    EeCvr_Init(&t);
    if (!cvr_temp_path(pdf, ARRAYSIZE(pdf), L"ee_hart.pdf") ||
        !cvr_temp_path(pdf_broken, ARRAYSIZE(pdf_broken), L"ee_hart_broken.pdf") ||
        !cvr_temp_path(pdf_other, ARRAYSIZE(pdf_other), L"ee_other.pdf") ||
        !cvr_temp_path(zip_ok, ARRAYSIZE(zip_ok), L"ee_hart_pdf.zip") ||
        !cvr_temp_path(zip_none, ARRAYSIZE(zip_none), L"ee_hart_pdf_none.zip") ||
        !cvr_temp_path(pdf_redacted, ARRAYSIZE(pdf_redacted), L"ee_hart_redacted.pdf"))
    {
        wprintf(L"hartpdf: temp path failed\n");
        return 1;
    }
    if (!tpdf_hart_fixture(pdf, k_GuidA, k_GuidB, FALSE) ||
        !tpdf_hart_fixture(pdf_broken, k_GuidA, k_GuidB, TRUE) || !tpdf_other_fixture(pdf_other) ||
        !tpdf_redacted_fixture(pdf_redacted))
    {
        wprintf(L"hartpdf: write pdf failed\n");
        goto done;
    }

    /* ---- detection ---- */
    if (!EeCvr_IsHartCvrPdf(pdf, err, ARRAYSIZE(err)))
    {
        wprintf(L"hartpdf: fixture not detected as Hart: %s\n", err);
        goto done;
    }
    if (EeCvr_IsHartCvrPdf(pdf_other, err, ARRAYSIZE(err)) || wcsstr(err, L"not a Hart") == NULL)
    {
        wprintf(L"hartpdf: non-Hart PDF accepted (err=%s)\n", err);
        goto done;
    }
    paths[0] = pdf_other;
    s = EeCvr_LoadFromHartFiles(paths, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Error || wcsstr(err, L"ee_other.pdf") == NULL)
    {
        wprintf(L"hartpdf: non-Hart load s=%d err=%s\n", (int)s, err);
        goto done;
    }

    /* ---- PDF only ---- */
    paths[0] = pdf;
    s = EeCvr_LoadFromHartFiles(paths, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.nrows != 2)
    {
        wprintf(L"hartpdf: load s=%d rows=%u err=%s\n", (int)s, t.nrows, err);
        goto done;
    }
    /* CvrGuid, Precinct, Party, Voting Type, Polling Place, Device Type, Device Serial,
     * Device Data Id -- no Batch Number: the fixture's Central Batch Id is blank on every
     * record, so (like a redacted field) it gets no column. */
    if (t.frozen_count != 8 || !EeCvr_FindColumnByTitle(&t, L"Polling Place", &col) ||
        EeCvr_FindColumnByTitle(&t, L"Batch Number", &col2))
    {
        wprintf(L"hartpdf: frozen=%u (want 8) / Polling Place / Batch Number\n",
                t.frozen_count);
        goto done;
    }
    EeCvr_GetCellW(&t, 0, 0, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"aaaaaaaa-1111-2222-3333-444444444444") != 0)
    {
        wprintf(L"hartpdf: guid (%s)\n", buf);
        goto done;
    }
    EeCvr_GetCellW(&t, 0, col, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"Central Library") != 0)
    {
        wprintf(L"hartpdf: polling place (%s)\n", buf);
        goto done;
    }
    if (!EeCvr_FindColumnByTitle(&t, L"Precinct", &col) ||
        (EeCvr_GetCellW(&t, 0, col, buf, ARRAYSIZE(buf)), wcscmp(buf, L"101-001") != 0))
    {
        wprintf(L"hartpdf: precinct (%s)\n", buf);
        goto done;
    }
    if (!EeCvr_FindColumnByTitle(&t, L"Device Data Id", &col) ||
        (EeCvr_GetCellW(&t, 0, col, buf, ARRAYSIZE(buf)), wcscmp(buf, L"XY(1)Z") != 0))
    {
        wprintf(L"hartpdf: device data id (%s)\n", buf);
        goto done;
    }
    {
        uint32_t cPres = 0, cGov = 0;
        if (!EeCvr_FindColumnByTitle(&t, L"DEM President", &cPres) ||
            !EeCvr_FindColumnByTitle(&t, L"DEM Governor", &cGov) || cPres >= cGov)
        {
            wprintf(L"hartpdf: contest order President=%u Governor=%u\n", cPres, cGov);
            goto done;
        }
    }
    if (!EeCvr_Tabulate(&t, TRUE, &items, &nt))
    {
        wprintf(L"hartpdf: tabulate failed\n");
        goto done;
    }
    if (hart_find_count(items, nt, L"DEM President", L"Alice") != 1 ||
        hart_find_count(items, nt, L"REP President", L"Zach") != 1 ||
        hart_find_count(items, nt, L"DEM Governor", L"undervote") != 1 ||
        hart_find_count(items, nt, L"DEM Attorney General", L"overvote") != 1 ||
        hart_find_count(items, nt, L"DEM United States Senator", L"write-in") != 1 ||
        hart_find_count(items, nt, L"DEM City Council", L"Bob") != 1 ||
        hart_find_count(items, nt, L"DEM City Council", L"Carol") != 1 ||
        hart_find_count(items, nt, L"DEM Lieutenant Governor", L"Perla Mu\x00F1oz") != 1 ||
        hart_find_count(items, nt, L"DEM Proposition 1", L"Yes") != 1)
    {
        uint32_t k;
        wprintf(L"hartpdf: tally mismatch\n");
        for (k = 0; k < nt; k++)
        {
            wprintf(L"   %s | %s | %u\n", items[k].contest, items[k].selection, items[k].count);
        }
        goto done;
    }
    EeCvr_FreeTally(items, nt);
    items = NULL;
    nt = 0;
    /* Value reports on the PDF key columns (Reports -> Polling Place / Device Serial /
     * Voting Type). The fixture's Central Batch Id is blank, so there is no Batch Number
     * column (the Batch report is greyed). */
    if (hart_value_count(&t, L"Polling Place", L"Central Library") != 1 ||
        hart_value_count(&t, L"Polling Place", L"EV - Town Hall") != 1 ||
        hart_value_count(&t, L"Device Serial", L"S1902990909") != 2 ||
        hart_value_count(&t, L"Voting Type", L"Election Day Voting") != 1 ||
        hart_value_count(&t, L"Voting Type", L"Early Voting") != 1)
    {
        wprintf(L"hartpdf: polling place / device serial / voting type counts\n");
        goto done;
    }
    if (EeCvr_FindColumnByTitle(&t, L"Batch Number", &col) &&
        EeCvr_ColumnHasReportableData(&t, col))
    {
        wprintf(L"hartpdf: blank Batch Number reported as reportable\n");
        goto done;
    }
    /* The PDF key columns must stay frozen (not tabulated) after a CSV round trip. */
    if (!hart_csv_roundtrip_ok(&t, 8))
    {
        goto done;
    }

    /* ---- bogus startxref: the object index is rebuilt by scanning ---- */
    paths[0] = pdf_broken;
    s = EeCvr_LoadFromHartFiles(paths, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.nrows != 2)
    {
        wprintf(L"hartpdf: broken-xref load s=%d rows=%u err=%s\n", (int)s, t.nrows, err);
        goto done;
    }

    /* ---- ZIP + PDF: votes from the zip, device/polling fields from the PDF ---- */
    names[0] = "1_aaaaaaaa-1111-2222-3333-444444444444.xml";
    names[1] = "1_cccccccc-1111-2222-3333-444444444444.xml";
    xmls[0] = k_xa;
    xmls[1] = k_xc;
    if (!hart_write_zip(zip_ok, names, xmls, 2) || !hart_write_zip(zip_none, names + 1, xmls + 1, 1))
    {
        wprintf(L"hartpdf: write zip failed\n");
        goto done;
    }
    paths[0] = zip_ok;
    paths[1] = pdf;
    s = EeCvr_LoadFromHartFiles(paths, 2, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.nrows != 2)
    {
        wprintf(L"hartpdf: zip+pdf load s=%d rows=%u err=%s\n", (int)s, t.nrows, err);
        goto done;
    }
    /* CvrGuid, Sheet Number, Batch Sequence, Batch Number, Precinct, Party, Voting Type,
     * Polling Place, Device Type, Device Serial, Device Data Id, Is Blank */
    if (t.frozen_count != 12 || !EeCvr_FindColumnByTitle(&t, L"Device Serial", &col))
    {
        wprintf(L"hartpdf: zip+pdf frozen=%u (want 12)\n", t.frozen_count);
        goto done;
    }
    {
        uint32_t r, matched = 0, blank = 0;
        for (r = 0; r < t.nrows; r++)
        {
            wchar_t g[64];
            EeCvr_GetCellW(&t, r, 0, g, ARRAYSIZE(g));
            EeCvr_GetCellW(&t, r, col, buf, ARRAYSIZE(buf));
            if (wcscmp(g, L"aaaaaaaa-1111-2222-3333-444444444444") == 0 &&
                wcscmp(buf, L"S1902990909") == 0)
            {
                matched++;
            }
            if (wcscmp(g, L"cccccccc-1111-2222-3333-444444444444") == 0 && buf[0] == L'\0')
            {
                blank++; /* no PDF record for this sheet: left blank */
            }
        }
        if (matched != 1 || blank != 1)
        {
            wprintf(L"hartpdf: zip+pdf decoration matched=%u blank=%u\n", matched, blank);
            goto done;
        }
    }
    if (!EeCvr_Tabulate(&t, TRUE, &items, &nt) ||
        hart_find_count(items, nt, L"DEM President", L"Alice") != 1 ||
        hart_find_count(items, nt, L"DEM President", L"Zed") != 1 ||
        hart_find_count(items, nt, L"REP President", L"Zach") != -1)
    {
        wprintf(L"hartpdf: zip+pdf tallies must come from the zip\n");
        goto done;
    }
    EeCvr_FreeTally(items, nt);
    items = NULL;
    nt = 0;
    /* Hart's batch column is "Batch Number" (the Batch report accepts it). */
    if (hart_value_count(&t, L"Batch Number", L"12") != 2 ||
        hart_value_count(&t, L"Polling Place", L"Central Library") != 1)
    {
        wprintf(L"hartpdf: zip+pdf Batch Number / Polling Place counts\n");
        goto done;
    }

    /* ---- ZIP + PDF with no Cvr Id in common -> error ---- */
    paths[0] = zip_none;
    paths[1] = pdf;
    s = EeCvr_LoadFromHartFiles(paths, 2, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Error || wcsstr(err, L"do not match") == NULL)
    {
        wprintf(L"hartpdf: mismatched zip+pdf s=%d err=%s\n", (int)s, err);
        goto done;
    }
    /* ---- county-redacted report ---- */
    if (!EeCvr_IsHartCvrPdf(pdf_redacted, err, ARRAYSIZE(err)))
    {
        wprintf(L"hartpdf: redacted report not detected: %s\n", err);
        goto done;
    }
    paths[0] = pdf_redacted;
    s = EeCvr_LoadFromHartFiles(paths, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.nrows != 2)
    {
        wprintf(L"hartpdf: redacted load s=%d rows=%u err=%s\n", (int)s, t.nrows, err);
        goto done;
    }
    /* Only CvrGuid + Precinct survive redaction; the removed fields get no column. */
    if (t.frozen_count != 2 || EeCvr_FindColumnByTitle(&t, L"Polling Place", &col))
    {
        wprintf(L"hartpdf: redacted frozen=%u (want 2)\n", t.frozen_count);
        goto done;
    }
    /* Repeated "CITY COUNCIL MEMBERS" rows are one vote-for-3 contest: a titled column
     * plus two continuation columns, tallied together. */
    if (!EeCvr_FindColumnByTitle(&t, L"CITY COUNCIL MEMBERS", &col) ||
        t.col_group[col + 1] != col || t.col_group[col + 2] != col ||
        (col + 3 < t.ncols && t.col_group[col + 3] == col))
    {
        wprintf(L"hartpdf: vote-for-3 columns not grouped\n");
        goto done;
    }
    if (!EeCvr_Tabulate(&t, TRUE, &items, &nt) ||
        hart_find_count(items, nt, L"CITY COUNCIL MEMBERS", L"Ann") != 2 ||
        hart_find_count(items, nt, L"CITY COUNCIL MEMBERS", L"Ben") != 1 ||
        hart_find_count(items, nt, L"CITY COUNCIL MEMBERS", L"Cy") != 1 ||
        hart_find_count(items, nt, L"CITY COUNCIL MEMBERS", L"Dee") != 1 ||
        hart_find_count(items, nt, L"CITY COUNCIL MEMBERS", L"undervote") != 1 ||
        hart_find_count(items, nt, L"PROPOSITION A", L"YES") != 1 ||
        hart_value_count(&t, L"Precinct", L"18-03") != 1)
    {
        wprintf(L"hartpdf: redacted tallies\n");
        goto done;
    }
    EeCvr_FreeTally(items, nt);
    items = NULL;
    nt = 0;
    rc = 0;
    wprintf(L"hartpdf ok\n");

done:
    EeCvr_FreeTally(items, nt);
    EeCvr_Clear(&t);
    DeleteFileW(pdf);
    DeleteFileW(pdf_broken);
    DeleteFileW(pdf_other);
    DeleteFileW(zip_ok);
    DeleteFileW(zip_none);
    DeleteFileW(pdf_redacted);
    if (rc != 0)
    {
        wprintf(L"hartpdf test failed\n");
    }
    return rc;
}

/* ---- Scanned (image-only) Hart CVR Report: OCR path ----------------------------- */

#ifdef _WIN32 /* GDI (macOS: CoreGraphics and CoreText below) */
/* A gray page bitmap drawn with GDI at 144 dpi (2 px per PDF point, letter size). */
typedef struct TPage
{
    HDC dc;
    HBITMAP bmp;
    HGDIOBJ old_bmp;
    HFONT font;
    HGDIOBJ old_font;
    unsigned char *bits; /* 24bpp top-down BGR */
    int w, h, stride;
} TPage;

static BOOL tpage_begin(TPage *p)
{
    BITMAPINFO bi;
    ZeroMemory(p, sizeof(*p));
    p->w = 1224;
    p->h = 1584;
    p->stride = ((p->w * 3) + 3) & ~3;
    ZeroMemory(&bi, sizeof(bi));
    bi.bmiHeader.biSize = sizeof(BITMAPINFOHEADER);
    bi.bmiHeader.biWidth = p->w;
    bi.bmiHeader.biHeight = -p->h; /* top-down */
    bi.bmiHeader.biPlanes = 1;
    bi.bmiHeader.biBitCount = 24;
    bi.bmiHeader.biCompression = BI_RGB;
    p->dc = CreateCompatibleDC(NULL);
    if (p->dc == NULL)
    {
        return FALSE;
    }
    p->bmp = CreateDIBSection(p->dc, &bi, DIB_RGB_COLORS, (void **)&p->bits, NULL, 0);
    if (p->bmp == NULL)
    {
        DeleteDC(p->dc);
        return FALSE;
    }
    p->old_bmp = SelectObject(p->dc, p->bmp);
    PatBlt(p->dc, 0, 0, p->w, p->h, WHITENESS);
    p->font = CreateFontW(-22, 0, 0, 0, FW_NORMAL, FALSE, FALSE, FALSE, DEFAULT_CHARSET,
                          OUT_DEFAULT_PRECIS, CLIP_DEFAULT_PRECIS, CLEARTYPE_QUALITY,
                          DEFAULT_PITCH, L"Segoe UI");
    p->old_font = SelectObject(p->dc, p->font);
    SetBkMode(p->dc, TRANSPARENT);
    SetTextColor(p->dc, RGB(0, 0, 0));
    return TRUE;
}

static void tpage_text(TPage *p, int x, int y, const wchar_t *s)
{
    TextOutW(p->dc, x, y, s, (int)wcslen(s));
}

/* Copy the page out as 8-bit gray (caller frees) and release GDI objects. */
static unsigned char *tpage_end(TPage *p)
{
    unsigned char *g = (unsigned char *)malloc((size_t)p->w * p->h);
    int x, y;
    GdiFlush();
    if (g != NULL)
    {
        for (y = 0; y < p->h; y++)
        {
            const unsigned char *row = p->bits + (size_t)y * p->stride;
            for (x = 0; x < p->w; x++)
            {
                g[(size_t)y * p->w + x] =
                    (unsigned char)((row[3 * x] + row[3 * x + 1] + row[3 * x + 2]) / 3);
            }
        }
    }
    SelectObject(p->dc, p->old_font);
    SelectObject(p->dc, p->old_bmp);
    DeleteObject(p->font);
    DeleteObject(p->bmp);
    DeleteDC(p->dc);
    return g;
}
#endif /* _WIN32 */

#ifndef _WIN32
/* The same page drawn by test/tdraw_apple.c (macOS, Helvetica) or test/tdraw_ttf.c (Linux,
 * Liberation Sans) in place of Segoe UI, 22 pixels to the em. */
typedef struct TPage
{
    TDrawPage *pg;
} TPage;

static BOOL tpage_begin(TPage *p)
{
    p->pg = TDraw_PageBegin(1224, 1584, 22.0);
    return p->pg != NULL;
}

static void tpage_text(TPage *p, int x, int y, const wchar_t *s)
{
    char u8[512];
    if (WideCharToMultiByte(CP_UTF8, 0, s, -1, u8, (int)sizeof(u8), NULL, NULL) > 0)
    {
        TDraw_Text(p->pg, x, y, u8);
    }
}

static unsigned char *tpage_end(TPage *p)
{
    unsigned char *g = TDraw_PageEnd(p->pg);
    p->pg = NULL;
    return g;
}
#endif /* !_WIN32 */

/* Hart page banner (dropped by the reader as page furniture). */
static void tpage_banner(TPage *p, const wchar_t *page_of)
{
    tpage_text(p, 40, 56, L"CVR Report");
    tpage_text(p, 456, 64, L"COUNTY OF EXAMPLE");
    tpage_text(p, 560, 188, page_of);
    tpage_text(p, 1010, 116, L"10 of 20 = 50.00%");
}

/* Header block at y (5 rows, 29 px apart) and the table header below it; returns the
 * y of the first table row. */
static int tpage_header(TPage *p, int y, const wchar_t *precinct, const wchar_t *cvrid,
                        const wchar_t *batch)
{
    wchar_t buf[128];
    StringCchPrintfW(buf, ARRAYSIZE(buf), L"Precinct: %s", precinct);
    tpage_text(p, 47, y, buf);
    tpage_text(p, 637, y, L"Device Type: Central");
    tpage_text(p, 47, y + 29, L"Party:");
    tpage_text(p, 637, y + 29, L"Device Serial: S1902990909");
    tpage_text(p, 47, y + 58, L"Polling Place:");
    tpage_text(p, 637, y + 58, L"Device Data Id: KQ7");
    tpage_text(p, 47, y + 87, L"Voting Type: Vote-By-Mail");
    StringCchPrintfW(buf, ARRAYSIZE(buf), L"Cvr Id: %s", cvrid);
    tpage_text(p, 637, y + 87, buf);
    StringCchPrintfW(buf, ARRAYSIZE(buf), L"Central Batch Id: %s", batch);
    tpage_text(p, 47, y + 116, buf);
    tpage_text(p, 259, y + 152, L"Contest Title");
    tpage_text(p, 873, y + 152, L"Option");
    return y + 190;
}

static int tpage_row(TPage *p, int y, const wchar_t *title, const wchar_t *option)
{
    tpage_text(p, 56, y, title);
    tpage_text(p, 630, y, option);
    return y + 35;
}

/* Write a PDF whose pages are each one full-page 8-bit gray Flate image (no text). */
static BOOL tpdf_write_images(const wchar_t *path, unsigned char *const *pages, int npages,
                              int w, int h)
{
    TBuf b = {0};
    uint64_t offs[64];
    uint64_t xref_off;
    int i, nobj = 2 + npages * 3;
    BOOL ok = TRUE;
    FILE *fp = NULL;
    if (nobj + 1 >= (int)ARRAYSIZE(offs))
    {
        return FALSE;
    }
#define IOBJ(n) (offs[n] = b.len, ok = ok && tb_printf(&b, "%d 0 obj\n", n))
    ok = tb_printf(&b, "%%PDF-1.6\n");
    IOBJ(1);
    ok = ok && tb_printf(&b, "<< /Type /Catalog /Pages 2 0 R >>\nendobj\n");
    IOBJ(2);
    ok = ok && tb_printf(&b, "<< /Type /Pages /Count %d /Kids [", npages);
    for (i = 0; i < npages; i++)
    {
        ok = ok && tb_printf(&b, " %d 0 R", 3 + i * 3);
    }
    ok = ok && tb_printf(&b, " ] >>\nendobj\n");
    for (i = 0; i < npages && ok; i++)
    {
        static const char k_Content[] = "q 612 0 0 792 0 0 cm /Im0 Do Q ";
        int pn = 3 + i * 3;
        mz_ulong clen = mz_compressBound((mz_ulong)((size_t)w * h));
        unsigned char *z = (unsigned char *)malloc(clen);
        if (z == NULL || mz_compress(z, &clen, pages[i], (mz_ulong)((size_t)w * h)) != MZ_OK)
        {
            free(z);
            ok = FALSE;
            break;
        }
        IOBJ(pn);
        ok = ok && tb_printf(&b, "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
                                 "/Contents %d 0 R /Resources << /XObject << /Im0 %d 0 R >> "
                                 ">> >>\nendobj\n", pn + 1, pn + 2);
        IOBJ(pn + 1);
        ok = ok && tb_printf(&b, "<< /Length %u >>\nstream\n%s\nendstream\nendobj\n",
                             (unsigned)strlen(k_Content), k_Content);
        IOBJ(pn + 2);
        ok = ok && tb_printf(&b, "<< /Type /XObject /Subtype /Image /Width %d /Height %d "
                                 "/ColorSpace /DeviceGray /BitsPerComponent 8 "
                                 "/Filter /FlateDecode /Length %lu >>\nstream\n",
                             w, h, (unsigned long)clen);
        ok = ok && tb_add(&b, z, clen) && tb_printf(&b, "\nendstream\nendobj\n");
        free(z);
    }
    /* classic xref table */
    xref_off = b.len;
    ok = ok && tb_printf(&b, "xref\n0 %d\n0000000000 65535 f \n", nobj + 1);
    for (i = 1; i <= nobj && ok; i++)
    {
        ok = tb_printf(&b, "%010lu 00000 n \n", (unsigned long)offs[i]);
    }
    ok = ok && tb_printf(&b, "trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%lu\n%%%%EOF\n",
                         nobj + 1, (unsigned long)xref_off);
#undef IOBJ
    if (ok)
    {
        ok = (_wfopen_s(&fp, path, L"wb") == 0 && fp != NULL && fwrite(b.p, 1, b.len, fp) == b.len);
        if (fp != NULL)
        {
            fclose(fp);
        }
    }
    free(b.p);
    return ok;
}

/* Scanned Hart CVR Report (tag: hartocr): a PDF of page images with two records on
 * page 1, the second continued on page 2 under a repeated header; loaded through Windows
 * OCR -- one row per ballot sheet, a vote-for-2 contest from repeated title rows, an
 * undervote, the OCR Status key column and the load note. Skipped (passes) when Windows
 * OCR is unavailable on the machine. */
static int test_hart_ocr(void)
{
    wchar_t path[MAX_PATH];
    wchar_t err[512] = L"";
    unsigned char *pages[2] = {NULL, NULL};
    const wchar_t *one[1];
    EeCvrTable t;
    EeCvrTally *items = NULL;
    uint32_t nt = 0, col = 0;
    TPage p;
    EeLoadStatus s;
    int y, rc = 1;
    {
        /* skip when the machine has no OCR language */
        EeOcr *probe = NULL;
        if (!EeOcr_Create(&probe, err, ARRAYSIZE(err)))
        {
            wprintf(L"hartocr skipped (%s)\n", err);
            return 0;
        }
        EeOcr_Destroy(probe);
    }
#ifndef _WIN32
    if (!TDraw_Available())
    {
        wprintf(L"hartocr skipped (no TrueType font to draw its test pages)\n");
        return 0;
    }
#endif
    EeCvr_Init(&t);
    if (!cvr_temp_path(path, ARRAYSIZE(path), L"ee_hart_scanned.pdf"))
    {
        return 1;
    }
    /* page 1: record A complete, record B starts */
    if (!tpage_begin(&p))
    {
        goto done;
    }
    tpage_banner(&p, L"Page 1 of 2");
    y = tpage_header(&p, 300, L"Downtown", L"59B5246A-B349-4D4E-9CD4-0018DFAEDCC7", L"11");
    y = tpage_row(&p, y, L"PRESIDENT AND VICE PRESIDENT", L"ALICE SMITH");
    y = tpage_row(&p, y, L"UNITED STATES SENATOR", L"Undervotes: 1");
    y = tpage_row(&p, y, L"CITY COUNCIL", L"BOB JONES");
    y = tpage_row(&p, y, L"CITY COUNCIL", L"CAROL WHITE");
    y = tpage_row(&p, y, L"PROPOSITION 2", L"YES");
    y = tpage_header(&p, y + 10, L"Uptown", L"266421B9-A1A2-46FA-A503-00318FFB990A", L"18");
    y = tpage_row(&p, y, L"PRESIDENT AND VICE PRESIDENT", L"DAVID BROWN");
    tpage_row(&p, y, L"UNITED STATES SENATOR", L"EVE GREEN");
    pages[0] = tpage_end(&p);
    /* page 2: repeated header of record B, its remaining contests */
    if (!tpage_begin(&p))
    {
        goto done;
    }
    tpage_banner(&p, L"Page 2 of 2");
    y = tpage_header(&p, 300, L"Uptown", L"266421B9-A1A2-46FA-A503-00318FFB990A", L"18");
    y = tpage_row(&p, y, L"CITY COUNCIL", L"BOB JONES");
    y = tpage_row(&p, y, L"CITY COUNCIL", L"Undervotes: 1");
    tpage_row(&p, y, L"PROPOSITION 2", L"NO");
    pages[1] = tpage_end(&p);
    if (pages[0] == NULL || pages[1] == NULL ||
        !tpdf_write_images(path, pages, 2, 1224, 1584))
    {
        wprintf(L"hartocr: write pdf failed\n");
        goto done;
    }
    if (!EeCvr_IsHartCvrPdf(path, err, ARRAYSIZE(err)))
    {
        wprintf(L"hartocr: scanned report not detected: %s\n", err);
        goto done;
    }
    one[0] = path;
    s = EeCvr_LoadFromHartFiles(one, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.nrows != 2)
    {
        wprintf(L"hartocr: load s=%d rows=%u err=%s\n", (int)s, t.nrows, err);
        goto done;
    }
    if (!EeCvr_FindColumnByTitle(&t, L"OCR Status", &col) || t.load_note == NULL ||
        wcsstr(t.load_note, EeOcr_EngineName()) == NULL)
    {
        wprintf(L"hartocr: OCR Status column / load note missing\n");
        goto done;
    }
    if (!EeCvr_FindColumnByTitle(&t, L"CITY COUNCIL", &col) || t.col_group[col + 1] != col)
    {
        wprintf(L"hartocr: vote-for-2 contest not grouped\n");
        goto done;
    }
    if (!EeCvr_Tabulate(&t, TRUE, &items, &nt) ||
        hart_find_count(items, nt, L"PRESIDENT AND VICE PRESIDENT", L"ALICE SMITH") != 1 ||
        hart_find_count(items, nt, L"PRESIDENT AND VICE PRESIDENT", L"DAVID BROWN") != 1 ||
        hart_find_count(items, nt, L"UNITED STATES SENATOR", L"undervote") != 1 ||
        hart_find_count(items, nt, L"UNITED STATES SENATOR", L"EVE GREEN") != 1 ||
        hart_find_count(items, nt, L"CITY COUNCIL", L"BOB JONES") != 2 ||
        hart_find_count(items, nt, L"CITY COUNCIL", L"CAROL WHITE") != 1 ||
        hart_find_count(items, nt, L"CITY COUNCIL", L"undervote") != 1 ||
        hart_find_count(items, nt, L"PROPOSITION 2", L"YES") != 1 ||
        hart_find_count(items, nt, L"PROPOSITION 2", L"NO") != 1)
    {
        uint32_t k;
        wprintf(L"hartocr: tally mismatch\n");
        for (k = 0; k < nt; k++)
        {
            wprintf(L"   %s | %s | %u\n", items[k].contest, items[k].selection, items[k].count);
        }
        goto done;
    }
    rc = 0;
    wprintf(L"hartocr ok\n");
done:
    EeCvr_FreeTally(items, nt);
    EeCvr_Clear(&t);
    free(pages[0]);
    free(pages[1]);
    DeleteFileW(path);
    if (rc != 0)
    {
        wprintf(L"hartocr test failed\n");
    }
    return rc;
}

/* Whitespace normalization: CVR selection values with stray internal spacing or
 * leading/trailing spaces are normalized at load, so the grid shows them cleanly and
 * equivalent selections share one tally (tag: cvrws). */
static int test_cvr_whitespace(void)
{
    static const char *k_head =
        "<?xml version=\"1.0\"?><worksheet "
        "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\"><sheetData>";
    static const char *k_hdr =
        "<row r=\"1\"><c r=\"A1\" t=\"inlineStr\"><is><t>Cast Vote Record</t></is></c>"
        "<c r=\"B1\" t=\"inlineStr\"><is><t>Precinct</t></is></c>"
        "<c r=\"C1\" t=\"inlineStr\"><is><t>Senate (10)</t></is></c></row>";
    /* Ballot 1: "John   Cornyn" (3 spaces); ballot 2: "John Cornyn" (1 space) -> must
     * merge. Ballot 3: "  Jane Doe  " (leading/trailing) -> trimmed. */
    static const char *k_rows =
        "<row r=\"2\"><c r=\"A2\"><v>1</v></c>"
        "<c r=\"B2\" t=\"inlineStr\"><is><t>P1</t></is></c>"
        "<c r=\"C2\" t=\"inlineStr\"><is><t>John   Cornyn</t></is></c></row>"
        "<row r=\"3\"><c r=\"A3\"><v>2</v></c>"
        "<c r=\"B3\" t=\"inlineStr\"><is><t>P1</t></is></c>"
        "<c r=\"C3\" t=\"inlineStr\"><is><t>John Cornyn</t></is></c></row>"
        "<row r=\"4\"><c r=\"A4\"><v>3</v></c>"
        "<c r=\"B4\" t=\"inlineStr\"><is><t>P1</t></is></c>"
        "<c r=\"C4\" t=\"inlineStr\"><is><t>  Jane Doe  </t></is></c></row>";

    wchar_t path[MAX_PATH];
    wchar_t err[512] = L"";
    wchar_t buf[128];
    char sheet[4096];
    const wchar_t *one[1];
    EeCvrTable t;
    EeCvrTally *items = NULL;
    uint32_t count = 0;
    EeLoadStatus s;
    int rc = 1;

    if (!cvr_temp_path(path, ARRAYSIZE(path), L"ee_cvr_ws.xlsx"))
    {
        wprintf(L"cvrws: temp path failed\n");
        return 1;
    }
    StringCchPrintfA(sheet, ARRAYSIZE(sheet), "%s%s%s</sheetData></worksheet>", k_head, k_hdr,
                     k_rows);
    if (!cvr_write_xlsx(path, sheet))
    {
        wprintf(L"cvrws: write failed\n");
        return 1;
    }

    EeCvr_Init(&t);
    one[0] = path;
    s = EeCvr_LoadFromFiles(one, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.nrows != 3)
    {
        wprintf(L"cvrws: load s=%d rows=%u err=%s\n", (int)s, t.nrows, err);
        goto done;
    }
    /* Both spellings collapse to "John Cornyn"; leading/trailing trimmed. */
    EeCvr_GetViewCellW(&t, 0, 2, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"John Cornyn") != 0)
    {
        wprintf(L"cvrws: row0 (%s)\n", buf);
        goto done;
    }
    EeCvr_GetViewCellW(&t, 1, 2, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"John Cornyn") != 0)
    {
        wprintf(L"cvrws: row1 (%s)\n", buf);
        goto done;
    }
    EeCvr_GetViewCellW(&t, 2, 2, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"Jane Doe") != 0)
    {
        wprintf(L"cvrws: row2 (%s)\n", buf);
        goto done;
    }
    /* The two Cornyn spellings tabulate as a single selection with count 2. */
    if (!EeCvr_Tabulate(&t, FALSE, &items, &count) || count != 2)
    {
        wprintf(L"cvrws: tabulate count=%u (want 2)\n", count);
        goto done;
    }
    if (wcscmp(items[0].selection, L"John Cornyn") != 0 || items[0].count != 2 ||
        wcscmp(items[1].selection, L"Jane Doe") != 0 || items[1].count != 1)
    {
        wprintf(L"cvrws: tally (%s=%u, %s=%u)\n",
                items[0].selection,
                items[0].count,
                items[1].selection,
                items[1].count);
        goto done;
    }
    rc = 0;
    wprintf(L"cvrws ok\n");

done:
    EeCvr_FreeTally(items, count);
    EeCvr_Clear(&t);
    DeleteFileW(path);
    if (rc != 0)
    {
        wprintf(L"cvrws test failed\n");
    }
    return rc;
}

/* Write-in detection: a worksheet whose drawing anchors a picture onto an
 * otherwise-empty contest cell (ES&S write-in) must surface as "[write-in]",
 * while an ordinary selection is untouched (tag: writein). */
static int test_xlsx_writein(void)
{
    static const char *k_workbook =
        "<?xml version=\"1.0\"?><workbook "
        "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\" "
        "xmlns:r=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships\">"
        "<sheets><sheet name=\"CVR\" sheetId=\"1\" r:id=\"rId1\"/></sheets></workbook>";
    static const char *k_rels =
        "<?xml version=\"1.0\"?><Relationships "
        "xmlns=\"http://schemas.openxmlformats.org/package/2006/relationships\">"
        "<Relationship Id=\"rId1\" "
        "Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet\" "
        "Target=\"worksheets/sheet1.xml\"/></Relationships>";
    /* Header + two ballots. Row 2 (data row 0) picks "Smith" for President;
     * row 3 (data row 1) leaves President (col C, 0-based 2) blank -- a write-in
     * image is anchored there. */
    static const char *k_sheet =
        "<?xml version=\"1.0\"?><worksheet "
        "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\" "
        "xmlns:r=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships\"><sheetData>"
        "<row r=\"1\"><c r=\"A1\" t=\"inlineStr\"><is><t>Cast Vote Record</t></is></c>"
        "<c r=\"B1\" t=\"inlineStr\"><is><t>Precinct</t></is></c>"
        "<c r=\"C1\" t=\"inlineStr\"><is><t>President</t></is></c></row>"
        "<row r=\"2\"><c r=\"A2\"><v>1</v></c>"
        "<c r=\"B2\" t=\"inlineStr\"><is><t>P1</t></is></c>"
        "<c r=\"C2\" t=\"inlineStr\"><is><t>Smith</t></is></c></row>"
        "<row r=\"3\"><c r=\"A3\"><v>2</v></c>"
        "<c r=\"B3\" t=\"inlineStr\"><is><t>P2</t></is></c></row>"
        "</sheetData><drawing r:id=\"rId1\"/></worksheet>";
    static const char *k_sheet_rels =
        "<?xml version=\"1.0\"?><Relationships "
        "xmlns=\"http://schemas.openxmlformats.org/package/2006/relationships\">"
        "<Relationship Id=\"rId1\" "
        "Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/drawing\" "
        "Target=\"../drawings/drawing1.xml\"/></Relationships>";
    /* One anchor at (col 2, row 2) 0-based == cell C3 == data row 1, President. */
    static const char *k_drawing =
        "<?xml version=\"1.0\"?><xdr:wsDr "
        "xmlns:xdr=\"http://schemas.openxmlformats.org/drawingml/2006/spreadsheetDrawing\" "
        "xmlns:a=\"http://schemas.openxmlformats.org/drawingml/2006/main\">"
        "<xdr:twoCellAnchor editAs=\"oneCell\">"
        "<xdr:from><xdr:col>2</xdr:col><xdr:colOff>0</xdr:colOff>"
        "<xdr:row>2</xdr:row><xdr:rowOff>0</xdr:rowOff></xdr:from>"
        "<xdr:to><xdr:col>3</xdr:col><xdr:colOff>0</xdr:colOff>"
        "<xdr:row>3</xdr:row><xdr:rowOff>0</xdr:rowOff></xdr:to>"
        "<xdr:pic><xdr:nvPicPr/><xdr:blipFill><a:blip r:embed=\"rId1\"/></xdr:blipFill>"
        "</xdr:pic><xdr:clientData/></xdr:twoCellAnchor></xdr:wsDr>";

    wchar_t path[MAX_PATH];
    wchar_t err[512] = L"";
    wchar_t buf[128];
    FILE *fp = NULL;
    mz_zip_archive zip;
    void *zbuf = NULL;
    size_t zsize = 0;
    EeCvrTable t;
    EeLoadStatus s;
    const wchar_t *one[1];
    int rc = 1;

    mz_zip_zero_struct(&zip);
    if (!mz_zip_writer_init_heap(&zip, 0, 0) ||
        !mz_zip_writer_add_mem(&zip, "xl/workbook.xml", k_workbook, strlen(k_workbook),
                               MZ_DEFAULT_COMPRESSION) ||
        !mz_zip_writer_add_mem(&zip, "xl/_rels/workbook.xml.rels", k_rels, strlen(k_rels),
                               MZ_DEFAULT_COMPRESSION) ||
        !mz_zip_writer_add_mem(&zip, "xl/worksheets/sheet1.xml", k_sheet, strlen(k_sheet),
                               MZ_DEFAULT_COMPRESSION) ||
        !mz_zip_writer_add_mem(&zip, "xl/worksheets/_rels/sheet1.xml.rels", k_sheet_rels,
                               strlen(k_sheet_rels), MZ_DEFAULT_COMPRESSION) ||
        !mz_zip_writer_add_mem(&zip, "xl/drawings/drawing1.xml", k_drawing, strlen(k_drawing),
                               MZ_DEFAULT_COMPRESSION) ||
        !mz_zip_writer_finalize_heap_archive(&zip, &zbuf, &zsize))
    {
        wprintf(L"writein: failed to author test workbook\n");
        mz_zip_writer_end(&zip);
        return 1;
    }
    if (!cvr_temp_path(path, ARRAYSIZE(path), L"ee_writein.xlsx") ||
        _wfopen_s(&fp, path, L"wb") != 0 || fp == NULL || fwrite(zbuf, 1, zsize, fp) != zsize)
    {
        wprintf(L"writein: could not write temp file\n");
        if (fp != NULL)
            fclose(fp);
        mz_free(zbuf);
        mz_zip_writer_end(&zip);
        return 1;
    }
    fclose(fp);
    mz_free(zbuf);
    mz_zip_writer_end(&zip);

    EeCvr_Init(&t);
    one[0] = path;
    s = EeCvr_LoadFromFiles(one, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.ncols != 3 || t.nrows != 2)
    {
        wprintf(L"writein: load s=%d cols=%u rows=%u err=%s\n", (int)s, t.ncols, t.nrows, err);
        goto done;
    }
    /* Data row 0 (CVR 1): ordinary selection preserved. */
    EeCvr_GetViewCellW(&t, 0, 2, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"Smith") != 0)
    {
        wprintf(L"writein: row0 President (%s)\n", buf);
        goto done;
    }
    /* Data row 1 (CVR 2): blank President cell carries a write-in image. */
    EeCvr_GetViewCellW(&t, 1, 2, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"[write-in]") != 0)
    {
        wprintf(L"writein: row1 President (%s)\n", buf);
        goto done;
    }
    rc = 0;
    wprintf(L"writein ok\n");

done:
    EeCvr_Clear(&t);
    DeleteFileW(path);
    if (rc != 0)
    {
        wprintf(L"writein test failed\n");
    }
    return rc;
}

/* Copy @p s replacing ' with " so JSON fixtures stay readable in C source. */
static char *dom_json(const char *s)
{
    size_t n = strlen(s);
    char *d = (char *)malloc(n + 1);
    size_t i;
    if (d == NULL)
    {
        return NULL;
    }
    for (i = 0; i <= n; i++)
    {
        d[i] = (s[i] == '\'') ? '"' : s[i];
    }
    return d;
}

/* Write a zip of JSON entries given with ' for ". */
static BOOL dom_write_zip(const wchar_t *path,
                          const char *const *names,
                          const char *const *json,
                          int n)
{
    char *conv[16];
    int i;
    BOOL ok = TRUE;
    if (n > 16)
    {
        return FALSE;
    }
    for (i = 0; i < n; i++)
    {
        conv[i] = dom_json(json[i]);
        ok = ok && conv[i] != NULL;
    }
    ok = ok && hart_write_zip(path, names, (const char *const *)conv, n);
    for (i = 0; i < n; i++)
    {
        free(conv[i]);
    }
    return ok;
}

/* Cell text of physical row @p r, column titled @p title ("" if absent). */
static void dom_cell(const EeCvrTable *t,
                     uint32_t r,
                     const wchar_t *title,
                     wchar_t *buf,
                     size_t cch)
{
    uint32_t col = 0;
    buf[0] = L'\0';
    if (EeCvr_FindColumnByTitle(t, title, &col))
    {
        EeCvr_GetCellW(t, r, col, buf, cch);
    }
}

/* Dominion CVR export loading (tag: dominion): manifests + CvrExport_<n>.json ordering,
 * key columns, adjudicated (Modified) sessions, vote-for-2 with overvote/undervote,
 * an ambiguous mark ignored, ranked-choice columns (duplicate ranking, overvoted
 * rank, two write-in lines at one rank = overvote), a county-redacted contest and
 * ballot type, multi-card via the Card column, a 5.2-format export (no Cards; lower
 * rankings and overvoted marks flagged IsVote=false), detection, a multi-zip layout
 * mismatch, and a CSV round trip that keeps the key columns frozen and the RCV
 * contest recognizable. */
static int test_dominion_cvr(void)
{
    static const char *k_contests =
        "{'Version':'5.10.50.85','List':["
        "{'Description':'GOVERNOR','Id':1,'ExternalId':'','DistrictId':1,'VoteFor':1,"
        "'NumOfRanks':0,'Disabled':0},"
        "{'Description':'BOARD','Id':2,'VoteFor':2,'NumOfRanks':0,'Disabled':0},"
        "{'Description':'OLD CONTEST','Id':4,'VoteFor':1,'NumOfRanks':0,'Disabled':1},"
        "{'Description':' MAYOR ','Id':3,'VoteFor':1,'NumOfRanks':3,'Disabled':0}]}";
    static const char *k_cands =
        "{'Version':'5.10.50.85','List':["
        "{'Description':'ANN','Id':10,'ContestId':1,'Type':'Regular'},"
        "{'Description':'BOB','Id':11,'ContestId':1,'Type':'Regular'},"
        "{'Description':'CY','Id':20,'ContestId':2,'Type':'Regular'},"
        "{'Description':'DI','Id':21,'ContestId':2,'Type':'Regular'},"
        "{'Description':'ED','Id':22,'ContestId':2,'Type':'Regular'},"
        "{'Description':'FAY','Id':30,'ContestId':3,'Type':'Regular'},"
        "{'Description':'GUS','Id':31,'ContestId':3,'Type':'Regular'},"
        "{'Description':'HAL \\u00c9','Id':32,'ContestId':3,'Type':'Regular'},"
        "{'Description':'Write-in','Id':33,'ContestId':3,'Type':'WriteIn'}]}";
    static const char *k_portions =
        "{'Version':'x','List':[{'Description':'PCT 1101','Id':1,'ExternalId':'1101-1'}]}";
    static const char *k_btypes =
        "{'Version':'x','List':[{'Description':'Ballot Type 1','Id':1,'ExternalId':'VBM'}]}";
    static const char *k_groups = "{'Version':'x','List':[{'Description':'Election Day','Id':1},"
                                  "{'Description':'Vote by Mail','Id':2}]}";
    static const char *k_tabs =
        "{'Version':'x','List':[{'Description':'ICC01 Vote by Mail','Id':5,"
        "'VotingLocationNumber':1,'VotingLocationName':'City Hall','Type':'ImagecastCentral'}]}";
    /* CvrExport_2.json: S1 (plain), S2 (adjudicated: Modified is current). */
    static const char *k_cvr2 =
        "{'Version':'5.10.50.85','ElectionId':'Test','Sessions':["
        "{'TabulatorId':5,'BatchId':1,'RecordId':1,'CountingGroupId':2,"
        "'ImageMask':'D:\\\\NAS\\\\Batch001\\\\00005_00001_000001*.*','SessionType':'ScannedVote',"
        "'VotingSessionIdentifier':'','UniqueVotingIdentifier':'',"
        "'Original':{'PrecinctPortionId':1,'BallotTypeId':1,'IsCurrent':true,'Cards':[{'Id':1,"
        "'KeyInId':1,'PaperIndex':0,'Contests':["
        "{'Id':1,'Undervotes':0,'Overvotes':0,'OutstackConditionIds':[],'Marks':[{'CandidateId':10,"
        "'Rank':1,'MarkDensity':90,'IsAmbiguous':false,'IsVote':true,'OutstackConditionIds':[]}]},"
        "{'Id':2,'Undervotes':0,'Overvotes':0,'Marks':[{'CandidateId':20,'Rank':1,"
        "'IsAmbiguous':false,'IsVote':true},{'CandidateId':21,'Rank':1,'IsAmbiguous':false,"
        "'IsVote':true}]},"
        "{'Id':3,'Undervotes':0,'Overvotes':0,'Marks':[{'CandidateId':30,'Rank':1,"
        "'IsAmbiguous':false,'IsVote':true},{'CandidateId':31,'Rank':2,'IsAmbiguous':false,"
        "'IsVote':true},{'CandidateId':31,'Rank':3,'IsAmbiguous':false,'IsVote':true}]}],"
        "'OutstackConditionIds':[]}]}},"
        "{'TabulatorId':5,'BatchId':1,'RecordId':2,'CountingGroupId':2,"
        "'ImageMask':'D:\\\\NAS\\\\Batch001\\\\00005_00001_000002*.*','SessionType':'ScannedVote',"
        "'Original':{'PrecinctPortionId':1,'BallotTypeId':1,'IsCurrent':false,'Cards':[{'PaperIndex':0,"
        "'Contests':[{'Id':1,'Undervotes':0,'Overvotes':0,'Marks':[{'CandidateId':11,'Rank':1,"
        "'IsAmbiguous':false,'IsVote':true}]}]}]},"
        "'Modified':{'PrecinctPortionId':1,'BallotTypeId':1,'IsCurrent':true,'Cards':[{'PaperIndex':0,"
        "'Contests':["
        "{'Id':1,'Undervotes':0,'Overvotes':0,'Marks':[{'CandidateId':10,'Rank':1,"
        "'IsAmbiguous':false,'IsVote':true}]},"
        "{'Id':2,'Undervotes':0,'Overvotes':1,'Marks':[{'CandidateId':20,'Rank':1,"
        "'IsAmbiguous':false,'IsVote':false},{'CandidateId':21,'Rank':1,'IsAmbiguous':false,"
        "'IsVote':false},{'CandidateId':22,'Rank':1,'IsAmbiguous':false,'IsVote':false}]},"
        "{'Id':3,'Undervotes':0,'Overvotes':0,'Marks':[{'CandidateId':30,'Rank':1,"
        "'IsAmbiguous':false,'IsVote':true},{'CandidateId':31,'Rank':1,'IsAmbiguous':false,"
        "'IsVote':true},{'CandidateId':32,'Rank':2,'IsAmbiguous':false,'IsVote':true}]}]}]}}]}";
    /* CvrExport_10.json: S3 (card 2; ambiguous mark; write-in), S4 (redacted contest and
     * ballot type), S5 (two write-in lines at rank 1). */
    static const char *k_cvr10 =
        "{'Version':'5.10.50.85','ElectionId':'Test','Sessions':["
        "{'TabulatorId':5,'BatchId':2,'RecordId':'X','CountingGroupId':1,"
        "'ImageMask':'D:\\\\NAS\\\\Batch002\\\\00005_00002_000007*.*','SessionType':'QRVote',"
        "'Original':{'PrecinctPortionId':1,'BallotTypeId':1,'IsCurrent':true,'Cards':[{'PaperIndex':1,"
        "'Contests':["
        "{'Id':1,'Undervotes':1,'Overvotes':0,'Marks':[{'CandidateId':11,'Rank':1,"
        "'IsAmbiguous':true,'IsVote':false}]},"
        "{'Id':2,'Undervotes':1,'Overvotes':0,'Marks':[{'CandidateId':22,'Rank':1,"
        "'IsAmbiguous':false,'IsVote':true}]},"
        "{'Id':3,'Undervotes':0,'Overvotes':0,'Marks':[{'CandidateId':33,'Rank':1,'WriteinIndex':0,"
        "'IsAmbiguous':false,'IsVote':true},{'CandidateId':32,'Rank':2,'IsAmbiguous':false,"
        "'IsVote':true}]}]}]}},"
        "{'TabulatorId':5,'BatchId':2,'RecordId':'X','CountingGroupId':1,"
        "'ImageMask':'D:\\\\NAS\\\\Batch002\\\\00005_00002_000008*.*','SessionType':'ScannedVote',"
        "'Original':{'PrecinctPortionId':1,'BallotTypeId':'*** REDACTED ***','IsCurrent':true,"
        "'Cards':[{'PaperIndex':0,'Contests':["
        "{'Id':1,'Undervotes':0,'Overvotes':0,'Marks':[{'CandidateId':11,'Rank':1,"
        "'IsAmbiguous':false,'IsVote':true}]},"
        "{'Id':3,'Undervotes':'*** REDACTED ***','Overvotes':'*** REDACTED ***',"
        "'OutstackConditionIds':'*** REDACTED ***','Marks':'*** REDACTED ***'}]}]}},"
        "{'TabulatorId':5,'BatchId':2,'RecordId':'X','CountingGroupId':1,"
        "'ImageMask':'D:\\\\NAS\\\\Batch002\\\\00005_00002_000009*.*','SessionType':'ScannedVote',"
        "'Original':{'PrecinctPortionId':1,'BallotTypeId':1,'IsCurrent':true,'Cards':[{'PaperIndex':0,"
        "'Contests':[{'Id':3,'Undervotes':0,'Overvotes':1,'Marks':[{'CandidateId':33,'Rank':1,"
        "'WriteinIndex':0,'IsAmbiguous':false,'IsVote':true},{'CandidateId':33,'Rank':1,"
        "'WriteinIndex':1,'IsAmbiguous':false,'IsVote':true}]}]}]}}]}";
    /* A 5.2-format export: no Cards/SessionType, no contest counts; lower rankings and
     * overvoted marks carry IsVote=false. */
    static const char *k_old_contests =
        "{'Version':'5.2.18.2','List':[{'Description':'MAYOR','Id':1,'VoteFor':1,'NumOfRanks':2},"
        "{'Description':'PROP A','Id':2,'VoteFor':1,'NumOfRanks':0}]}";
    static const char *k_old_cands =
        "{'Version':'5.2.18.2','List':[{'Description':'FAY','Id':30,'ContestId':1,'Type':'Regular'},"
        "{'Description':'GUS','Id':31,'ContestId':1,'Type':'Regular'},"
        "{'Description':'YES','Id':40,'ContestId':2,'Type':'Regular'},"
        "{'Description':'NO','Id':41,'ContestId':2,'Type':'Regular'}]}";
    static const char *k_old_tabs =
        "{'Version':'5.2.18.2','List':[{'Description':'BSM 1101','Id':1101}]}";
    static const char *k_old_cvr =
        "{'Version':'5.2.18.2','ElectionId':'Old','Sessions':["
        "{'TabulatorId':1101,'BatchId':1,'RecordId':1,'CountingGroupId':1,"
        "'ImageMask':'D:\\\\NAS\\\\01101_00001_000001*.*','Original':{'PrecinctPortionId':1,"
        "'BallotTypeId':1,'IsCurrent':true,'Contests':["
        "{'Id':1,'Marks':[{'CandidateId':30,'PartyId':0,'Rank':1,'MarkDensity':85,"
        "'IsAmbiguous':false,'IsVote':true},{'CandidateId':31,'Rank':2,'IsAmbiguous':false,"
        "'IsVote':false}]},"
        "{'Id':2,'Marks':[{'CandidateId':40,'Rank':1,'IsAmbiguous':false,'IsVote':false},"
        "{'CandidateId':41,'Rank':1,'IsAmbiguous':false,'IsVote':false}]}]}},"
        "{'TabulatorId':1101,'BatchId':1,'RecordId':2,'CountingGroupId':1,"
        "'ImageMask':'D:\\\\NAS\\\\01101_00001_000002*.*','Original':{'PrecinctPortionId':1,"
        "'BallotTypeId':1,'IsCurrent':true,'Contests':["
        "{'Id':1,'Marks':[{'CandidateId':30,'Rank':1,'IsAmbiguous':false,'IsVote':false},"
        "{'CandidateId':31,'Rank':1,'IsAmbiguous':false,'IsVote':false}]},"
        "{'Id':2,'Marks':[{'CandidateId':40,'Rank':1,'IsAmbiguous':false,'IsVote':true}]}]}}]}";
    /* Entry order deliberately puts _10 before _2: rows must follow the export number. */
    const char *names[8] = {"ContestManifest.json",
                            "CandidateManifest.json",
                            "PrecinctPortionManifest.json",
                            "BallotTypeManifest.json",
                            "CountingGroupManifest.json",
                            "TabulatorManifest.json",
                            "CvrExport_10.json",
                            "CvrExport_2.json"};
    const char *json[8];
    const char *old_names[6] = {"ContestManifest.json",
                                "CandidateManifest.json",
                                "PrecinctPortionManifest.json",
                                "BallotTypeManifest.json",
                                "TabulatorManifest.json",
                                "CvrExport.json"};
    const char *old_json[6];
    wchar_t zpath[MAX_PATH];
    wchar_t opath[MAX_PATH];
    wchar_t hpath[MAX_PATH];
    wchar_t cpath[MAX_PATH];
    wchar_t err[512] = L"";
    wchar_t buf[128];
    const wchar_t *paths[2];
    EeCvrTable t;
    EeCvrTable t2;
    EeLoadStatus s;
    EeCvrTally *items = NULL;
    uint32_t nt = 0;
    uint32_t rcv[4];
    int rc = 1;

    json[0] = k_contests;
    json[1] = k_cands;
    json[2] = k_portions;
    json[3] = k_btypes;
    json[4] = k_groups;
    json[5] = k_tabs;
    json[6] = k_cvr10;
    json[7] = k_cvr2;
    old_json[0] = k_old_contests;
    old_json[1] = k_old_cands;
    old_json[2] = k_portions;
    old_json[3] = k_btypes;
    old_json[4] = k_old_tabs;
    old_json[5] = k_old_cvr;

    EeCvr_Init(&t);
    EeCvr_Init(&t2);
    if (!cvr_temp_path(zpath, ARRAYSIZE(zpath), L"ee_dominion.zip") ||
        !cvr_temp_path(opath, ARRAYSIZE(opath), L"ee_dominion_52.zip") ||
        !cvr_temp_path(hpath, ARRAYSIZE(hpath), L"ee_dominion_not.zip") ||
        !cvr_temp_path(cpath, ARRAYSIZE(cpath), L"ee_dominion_rt.csv") ||
        !dom_write_zip(zpath, names, json, 8) || !dom_write_zip(opath, old_names, old_json, 6))
    {
        wprintf(L"dominion: fixture write failed\n");
        return 1;
    }
    {
        const char *hn[1] = {"1_AAA.xml"};
        const char *hx[1] = {"<Cvr><Contests /></Cvr>"};
        if (!hart_write_zip(hpath, hn, hx, 1))
        {
            wprintf(L"dominion: hart fixture write failed\n");
            return 1;
        }
    }
    if (!EeCvr_IsDominionZip(zpath) || !EeCvr_IsDominionZip(opath) || EeCvr_IsDominionZip(hpath))
    {
        wprintf(L"dominion: detection wrong\n");
        return 1;
    }

    paths[0] = zpath;
    s = EeCvr_LoadFromDominionZips(paths, 1, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t.nrows != 5)
    {
        wprintf(L"dominion: load s=%d rows=%u err=%s\n", (int)s, t.nrows, err);
        goto done;
    }
    /* Keys: Record Id, Tabulator, Batch, Counting Group, Polling Place, Precinct Portion,
     * Ballot Type, Session Type, Card, Adjudicated; then GOVERNOR, BOARD x2, MAYOR x3
     * (the disabled contest has no column). */
    if (t.frozen_count != 10 || t.ncols != 16 || wcscmp(t.col_titles[0], L"Record Id") != 0 ||
        wcscmp(t.col_titles[11], L"BOARD") != 0 || wcscmp(t.col_titles[12], L"BOARD (2)") != 0 ||
        wcscmp(t.col_titles[13], L"MAYOR (Rank 1)") != 0 ||
        wcscmp(t.col_titles[15], L"MAYOR (Rank 3)") != 0)
    {
        wprintf(L"dominion: layout frozen=%u ncols=%u\n", t.frozen_count, t.ncols);
        goto done;
    }
    dom_cell(&t, 0, L"Record Id", buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"00005_00001_000001") != 0)
    {
        wprintf(L"dominion: row order / record id = %s\n", buf);
        goto done;
    }
    dom_cell(&t, 0, L"Batch", buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"00005-00001") != 0)
    {
        wprintf(L"dominion: batch = %s\n", buf);
        goto done;
    }
    dom_cell(&t, 0, L"Polling Place", buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"City Hall") != 0)
    {
        wprintf(L"dominion: polling place = %s\n", buf);
        goto done;
    }
    dom_cell(&t, 1, L"Adjudicated", buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"Yes") != 0)
    {
        wprintf(L"dominion: adjudicated = %s\n", buf);
        goto done;
    }
    dom_cell(&t, 2, L"Card", buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"2") != 0)
    {
        wprintf(L"dominion: card = %s\n", buf);
        goto done;
    }
    dom_cell(&t, 3, L"Ballot Type", buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"<Redacted>") != 0)
    {
        wprintf(L"dominion: redacted ballot type = %s\n", buf);
        goto done;
    }
    dom_cell(&t, 0, L"MAYOR (Rank 3)", buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"GUS") != 0)
    {
        wprintf(L"dominion: duplicate ranking = %s\n", buf);
        goto done;
    }
    dom_cell(&t, 1, L"MAYOR (Rank 2)", buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"HAL \x00C9") != 0) /* \u escape decoded to UTF-8 */
    {
        wprintf(L"dominion: unicode name = %s\n", buf);
        goto done;
    }
    if (!EeCvr_HasMultiCard(&t))
    {
        wprintf(L"dominion: multi-card (Card 2) not detected\n");
        goto done;
    }
    if (EeCvr_FindRcvContests(&t, rcv, 4) != 1 || rcv[0] != 13)
    {
        wprintf(L"dominion: rcv contests\n");
        goto done;
    }
    if (!EeCvr_Tabulate(&t, FALSE, &items, &nt))
    {
        wprintf(L"dominion: tabulate failed\n");
        goto done;
    }
    /* GOVERNOR: adjudicated ANN, ANN, BOB; S3's ambiguous mark is not a vote. */
    if (hart_find_count(items, nt, L"GOVERNOR", L"ANN") != 2 ||
        hart_find_count(items, nt, L"GOVERNOR", L"BOB") != 1 ||
        hart_find_count(items, nt, L"GOVERNOR", L"undervote") != 1 ||
        /* BOARD (vote for 2): CY+DI, overvoted (2 cells), ED + one unused vote. */
        hart_find_count(items, nt, L"BOARD", L"CY") != 1 ||
        hart_find_count(items, nt, L"BOARD", L"ED") != 1 ||
        hart_find_count(items, nt, L"BOARD", L"overvote") != 2 ||
        hart_find_count(items, nt, L"BOARD", L"undervote") != 1 ||
        /* MAYOR rank 1: FAY, overvote (FAY+GUS), Write-in, <Redacted>, overvote (two
         * write-in lines). */
        hart_find_count(items, nt, L"MAYOR (Rank 1)", L"FAY") != 1 ||
        hart_find_count(items, nt, L"MAYOR (Rank 1)", L"overvote") != 2 ||
        hart_find_count(items, nt, L"MAYOR (Rank 1)", L"Write-in") != 1 ||
        hart_find_count(items, nt, L"MAYOR (Rank 1)", L"<Redacted>") != 1)
    {
        wprintf(L"dominion: tallies wrong\n");
        goto done;
    }

    /* Two exports with different contests do not load together. */
    paths[1] = opath;
    s = EeCvr_LoadFromDominionZips(paths, 2, &t2, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Error || wcsstr(err, L"ee_dominion_52.zip") == NULL)
    {
        wprintf(L"dominion: mismatch not rejected s=%d err=%s\n", (int)s, err);
        goto done;
    }

    /* 5.2 format. */
    paths[0] = opath;
    s = EeCvr_LoadFromDominionZips(paths, 1, &t2, NULL, NULL, NULL, err, ARRAYSIZE(err));
    if (s != EeLoadStatus_Ok || t2.nrows != 2 || t2.frozen_count != 7)
    {
        wprintf(L"dominion: 5.2 load s=%d rows=%u frozen=%u err=%s\n",
                (int)s,
                t2.nrows,
                t2.frozen_count,
                err);
        goto done;
    }
    {
        wchar_t r2[64], ov[64], pa[64], pb[64];
        dom_cell(&t2, 0, L"MAYOR (Rank 2)", r2, ARRAYSIZE(r2));
        dom_cell(&t2, 1, L"MAYOR (Rank 1)", ov, ARRAYSIZE(ov));
        dom_cell(&t2, 0, L"PROP A", pa, ARRAYSIZE(pa));
        dom_cell(&t2, 1, L"PROP A", pb, ARRAYSIZE(pb));
        if (wcscmp(r2, L"GUS") != 0 || wcscmp(ov, L"overvote") != 0 ||
            wcscmp(pa, L"overvote") != 0 || wcscmp(pb, L"YES") != 0)
        {
            wprintf(L"dominion: 5.2 cells r2=%s ov=%s pa=%s pb=%s\n", r2, ov, pa, pb);
            goto done;
        }
    }
    EeCvr_Clear(&t2);

    /* CSV round trip: the Dominion key columns stay frozen; the RCV contest survives. */
    {
        uint32_t *rows = (uint32_t *)malloc(t.nrows * sizeof(uint32_t));
        char *text = NULL;
        size_t len = 0;
        FILE *fp = NULL;
        uint32_t i;
        BOOL ok = rows != NULL;
        for (i = 0; ok && i < t.nrows; i++)
        {
            rows[i] = i;
        }
        ok = ok && EeCvr_FormatDelimitedUtf8(&t, rows, t.nrows, ',', TRUE, &text, &len);
        ok = ok && _wfopen_s(&fp, cpath, L"wb") == 0 && fp != NULL &&
             fwrite(text, 1, len, fp) == len;
        if (fp != NULL)
        {
            fclose(fp);
        }
        free(rows);
        free(text);
        paths[0] = cpath;
        if (!ok ||
            EeCvr_LoadFromFiles(paths, 1, &t2, NULL, NULL, NULL, err, ARRAYSIZE(err)) !=
                EeLoadStatus_Ok ||
            t2.frozen_count != 10 || EeCvr_FindRcvContests(&t2, NULL, 0) != 1)
        {
            wprintf(L"dominion: csv round trip frozen=%u err=%s\n", t2.frozen_count, err);
            goto done;
        }
    }
    wprintf(L"dominion ok\n");
    rc = 0;

done:
    EeCvr_FreeTally(items, nt);
    EeCvr_Clear(&t);
    EeCvr_Clear(&t2);
    DeleteFileW(zpath);
    DeleteFileW(opath);
    DeleteFileW(hpath);
    DeleteFileW(cpath);
    return rc;
}

/* Ranked-choice instant runoff (tag: rcv): rounds, transfers, a tie for last broken by
 * name then by the earlier round, a skipped first ranking, an overvoted ranking (stops
 * the ballot when reached), an unresolved write-in (excluded -> blank), blanks, rows
 * without the contest, exhausted ballots, majority round, finishing order, and a
 * filtered subset. */
static int test_rcv(void)
{
    static const char *k_hdr[6] =
        {"Id", "X (Rank 1)", "X (Rank 2)", "X (Rank 3)", "Solo (Rank 1)", "Other"};
    /* ballots: rank1, rank2, rank3 ("" = contest absent) */
    static const char *k_rows[][3] = {{"A", "undervote", "undervote"},
                                      {"A", "undervote", "undervote"},
                                      {"A", "undervote", "undervote"},
                                      {"A", "undervote", "undervote"},
                                      {"B", "C", "undervote"},
                                      {"B", "C", "undervote"},
                                      {"B", "C", "undervote"},
                                      {"C", "B", "undervote"},
                                      {"C", "B", "undervote"},
                                      {"D", "overvote", "A"},
                                      {"undervote", "D", "C"},
                                      {"Write-in", "undervote", "undervote"},
                                      {"undervote", "undervote", "undervote"},
                                      {"overvote", "A", "B"},
                                      {"", "", ""}};
    const uint32_t nrows = (uint32_t)ARRAYSIZE(k_rows);
    EeCvrTable t;
    EeRcvResult r;
    uint32_t i;
    uint32_t first[4];
    uint32_t sub[7] = {0, 1, 2, 3, 4, 5, 6};
    int rc = 1;

    EeCvr_Init(&t);
    ZeroMemory(&r, sizeof(r));
    if (!EeCvr_BuildBegin(&t, k_hdr, 6, 1))
    {
        wprintf(L"rcv: build failed\n");
        return 1;
    }
    for (i = 0; i < nrows; i++)
    {
        char id[8];
        const char *cells[6];
        StringCchPrintfA(id, ARRAYSIZE(id), "%u", i + 1);
        cells[0] = id;
        cells[1] = k_rows[i][0];
        cells[2] = k_rows[i][1];
        cells[3] = k_rows[i][2];
        cells[4] = "";
        cells[5] = (i == nrows - 1) ? "yes" : "";
        if (!EeCvr_BuildAppendRow(&t, cells, 6))
        {
            wprintf(L"rcv: append failed\n");
            goto done;
        }
    }
    /* "Solo (Rank 1)" without a Rank 2 is not a ranked-choice contest. */
    if (EeCvr_FindRcvContests(&t, first, 4) != 1 || first[0] != 1)
    {
        wprintf(L"rcv: find contests\n");
        goto done;
    }
    if (!EeCvr_TabulateRcv(&t, 1, NULL, 0, &r))
    {
        wprintf(L"rcv: tabulate failed\n");
        goto done;
    }
    /* Round 1: A4 B3 C2 D2 (D via the skipped rank 1), blanks 2 (all-undervote and the
     * write-in-only ballot), overvotes 1. C/D tie -> D (later name) out, flagged.
     * Round 2: the D,overvote ballot stops (overvotes 2); the skip,D,C ballot moves to C:
     * A4 B3 C3 -> B/C tie broken by round 1 (C had 2) -> C out. Round 3: B5 A4, the
     * skip,D,C ballot exhausts. Finishing order B, A, C, D. */
    if (wcscmp(r.contest, L"X") != 0 || r.nranks != 3 || r.ncand != 4 || r.nrounds != 3 ||
        r.winner != 0 || wcscmp(r.cand[0], L"B") != 0 || wcscmp(r.cand[1], L"A") != 0 ||
        wcscmp(r.cand[2], L"C") != 0 || wcscmp(r.cand[3], L"D") != 0)
    {
        wprintf(L"rcv: shape rounds=%u ncand=%u\n", r.nrounds, r.ncand);
        goto done;
    }
    if (r.votes[0 * 4 + 0] != 3 || r.votes[0 * 4 + 1] != 4 || r.votes[0 * 4 + 2] != 2 ||
        r.votes[0 * 4 + 3] != 2 || r.votes[1 * 4 + 2] != 3 || r.votes[1 * 4 + 3] != 0 ||
        r.votes[2 * 4 + 0] != 5 || r.votes[2 * 4 + 1] != 4)
    {
        wprintf(L"rcv: votes wrong\n");
        goto done;
    }
    if (r.continuing[0] != 11 || r.blanks[0] != 2 || r.overvotes[0] != 1 || r.exhausted[0] != 0 ||
        r.continuing[1] != 10 || r.overvotes[1] != 2 || r.continuing[2] != 9 ||
        r.exhausted[2] != 1 || r.blanks[2] != 2)
    {
        wprintf(L"rcv: totals wrong\n");
        goto done;
    }
    if (r.eliminated[0] != 3 || !r.elim_tie[0] || r.eliminated[1] != 2 || !r.elim_tie[1] ||
        r.eliminated[2] != -1 || r.majority_round != 3)
    {
        wprintf(L"rcv: eliminations wrong\n");
        goto done;
    }
    EeCvr_FreeRcvResult(&r);
    /* Filtered subset (the A and B,C ballots): C (ranked only second) has no first-round
     * votes and goes out after round 1; A wins with a majority from round 1. */
    if (!EeCvr_TabulateRcv(&t, 1, sub, 7, &r) || r.nrounds != 2 || r.winner != 0 ||
        wcscmp(r.cand[0], L"A") != 0 || r.majority_round != 1 || r.continuing[0] != 7)
    {
        wprintf(L"rcv: filtered subset wrong\n");
        goto done;
    }
    wprintf(L"rcv ok\n");
    rc = 0;

done:
    EeCvr_FreeRcvResult(&r);
    EeCvr_Clear(&t);
    return rc;
}

/* ---- Voter roster helpers: author .xlsx workbooks and a .zip in memory ---- */

typedef struct RtBuf
{
    char *p;
    size_t len;
    size_t cap;
} RtBuf;

static void rt_cat(RtBuf *b, const char *s, size_t n)
{
    if (b->len + n + 1 > b->cap)
    {
        size_t nc = b->cap ? b->cap * 2 : 4096;
        char *np;
        while (b->len + n + 1 > nc)
        {
            nc *= 2;
        }
        np = (char *)realloc(b->p, nc);
        if (np == NULL)
        {
            return;
        }
        b->p = np;
        b->cap = nc;
    }
    memcpy(b->p + b->len, s, n);
    b->len += n;
    b->p[b->len] = '\0';
}

static void rt_cats(RtBuf *b, const char *s)
{
    rt_cat(b, s, strlen(s));
}

/* Worksheet XML from rows whose cells are separated by '|' (inline strings). */
static char *rt_sheet_xml(const char *const *rows, int nrows)
{
    RtBuf b = {0};
    int r;
    rt_cats(&b,
            "<?xml version=\"1.0\"?><worksheet "
            "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\"><sheetData>");
    for (r = 0; r < nrows; r++)
    {
        char tmp[64];
        const char *p = rows[r];
        int c = 0;
        StringCchPrintfA(tmp, ARRAYSIZE(tmp), "<row r=\"%d\">", r + 1);
        rt_cats(&b, tmp);
        for (;;)
        {
            const char *e = strchr(p, '|');
            size_t n = (e != NULL) ? (size_t)(e - p) : strlen(p);
            if (n > 0)
            {
                size_t i;
                StringCchPrintfA(tmp, ARRAYSIZE(tmp), "<c r=\"%c%d\" t=\"inlineStr\"><is><t>", 'A' + c,
                                 r + 1);
                rt_cats(&b, tmp);
                for (i = 0; i < n; i++)
                {
                    if (p[i] == '&')
                        rt_cats(&b, "&amp;");
                    else if (p[i] == '<')
                        rt_cats(&b, "&lt;");
                    else
                        rt_cat(&b, p + i, 1);
                }
                rt_cats(&b, "</t></is></c>");
            }
            c++;
            if (e == NULL)
            {
                break;
            }
            p = e + 1;
        }
        rt_cats(&b, "</row>");
    }
    rt_cats(&b, "</sheetData></worksheet>");
    return b.p;
}

/* A workbook (heap bytes, free with mz_free) with @p n sheets. */
static BOOL rt_xlsx(const char *const *names, char *const *sheets, int n, void **out, size_t *out_size)
{
    RtBuf wb = {0};
    RtBuf rels = {0};
    mz_zip_archive zip;
    BOOL ok;
    int i;
    char tmp[256];
    rt_cats(&wb,
            "<?xml version=\"1.0\"?><workbook "
            "xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\" "
            "xmlns:r=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships\"><sheets>");
    rt_cats(&rels,
            "<?xml version=\"1.0\"?><Relationships "
            "xmlns=\"http://schemas.openxmlformats.org/package/2006/relationships\">");
    for (i = 0; i < n; i++)
    {
        StringCchPrintfA(tmp, ARRAYSIZE(tmp), "<sheet name=\"%s\" sheetId=\"%d\" r:id=\"rId%d\"/>", names[i],
                         i + 1, i + 1);
        rt_cats(&wb, tmp);
        StringCchPrintfA(tmp,
                         ARRAYSIZE(tmp),
                         "<Relationship Id=\"rId%d\" Type=\"http://schemas.openxmlformats.org/"
                         "officeDocument/2006/relationships/worksheet\" Target=\"worksheets/sheet%d.xml\"/>",
                         i + 1,
                         i + 1);
        rt_cats(&rels, tmp);
    }
    rt_cats(&wb, "</sheets></workbook>");
    rt_cats(&rels, "</Relationships>");
    mz_zip_zero_struct(&zip);
    ok = mz_zip_writer_init_heap(&zip, 0, 0) &&
         mz_zip_writer_add_mem(&zip, "xl/workbook.xml", wb.p, wb.len, MZ_DEFAULT_COMPRESSION) &&
         mz_zip_writer_add_mem(&zip, "xl/_rels/workbook.xml.rels", rels.p, rels.len, MZ_DEFAULT_COMPRESSION);
    for (i = 0; ok && i < n; i++)
    {
        StringCchPrintfA(tmp, ARRAYSIZE(tmp), "xl/worksheets/sheet%d.xml", i + 1);
        ok = mz_zip_writer_add_mem(&zip, tmp, sheets[i], strlen(sheets[i]), MZ_DEFAULT_COMPRESSION);
    }
    ok = ok && mz_zip_writer_finalize_heap_archive(&zip, out, out_size);
    mz_zip_writer_end(&zip);
    free(wb.p);
    free(rels.p);
    return ok;
}

/* One-sheet workbook from rows. */
static BOOL rt_xlsx1(const char *sheet_name, const char *const *rows, int nrows, void **out, size_t *out_size)
{
    char *xml = rt_sheet_xml(rows, nrows);
    BOOL ok = (xml != NULL) && rt_xlsx(&sheet_name, &xml, 1, out, out_size);
    free(xml);
    return ok;
}

/* Value of the column titled @p title (wide) at view row @p row, into @p buf. */
static void rt_cell(const EeVoterTable *t, uint32_t row, const wchar_t *title, wchar_t *buf, size_t cch)
{
    uint32_t c;
    buf[0] = L'\0';
    for (c = EE_FROZEN_COLUMN_COUNT; c < t->column_count; c++)
    {
        if (t->column_titles[c] != NULL && wcscmp(t->column_titles[c], title) == 0)
        {
            EeVoterTable_GetViewCellW(t, row, c, buf, cch);
            return;
        }
    }
}

/* View row whose Last Name and First Name are @p last / @p first, or UINT32_MAX. */
static uint32_t rt_find(const EeVoterTable *t, const wchar_t *last, const wchar_t *first)
{
    uint32_t r;
    for (r = 0; r < t->row_count; r++)
    {
        wchar_t l[64], f[64];
        rt_cell(t, r, L"Last Name", l, ARRAYSIZE(l));
        rt_cell(t, r, L"First Name", f, ARRAYSIZE(f));
        if (wcscmp(l, last) == 0 && wcscmp(f, first) == 0)
        {
            return r;
        }
    }
    return UINT32_MAX;
}

/* Expect column @p title at the row of @p last/@p first to equal @p want. */
static BOOL rt_expect(const EeVoterTable *t, const wchar_t *last, const wchar_t *first, const wchar_t *title,
                      const wchar_t *want)
{
    wchar_t got[256];
    uint32_t r = rt_find(t, last, first);
    if (r == UINT32_MAX)
    {
        wprintf(L"roster: no row for %s, %s\n", last, first);
        return FALSE;
    }
    rt_cell(t, r, title, got, ARRAYSIZE(got));
    if (wcscmp(got, want) != 0)
    {
        wprintf(L"roster: %s, %s [%s] = '%s' (want '%s')\n", last, first, title, got, want);
        return FALSE;
    }
    return TRUE;
}

/* Voter roster loader: Travis's G26 corrections -- "_UPDATED" replaced by "_UPDATED_2",
 * and "(UPDATE)" -- each replace the files before them, so no voter is listed twice
 * (tag: rosterrev). */
static int test_roster_revisions(void)
{
    static const char *v1[] = {"Travis County Ballot By Mail Roster", "2026-10-05", "Election",
                               "VUID|Precinct|First Name|Last Name", "1000000101|101|ANN|ABLE"};
    static const char *v2[] = {"Travis County Ballot By Mail Roster", "2026-10-05", "Election",
                               "VUID|Precinct|First Name|Last Name", "1000000101|101|ANN|ABLE",
                               "1000000102|102|BEN|BAKER"};
    static const char *v3[] = {"Travis County Ballot By Mail Roster", "2026-10-05", "Election",
                               "VUID|Precinct|First Name|Last Name", "1000000101|101|ANN|ABLE",
                               "1000000102|102|BEN|BAKER", "1000000103|103|CY|COLE"};
    static const char *w1[] = {"Travis County Ballot By Mail Roster", "2026-10-28", "Election",
                               "VUID|Precinct|First Name|Last Name", "1000000201|201|DEE|DANE"};
    static const char *w2[] = {"Travis County Ballot By Mail Roster", "2026-10-28", "Election",
                               "VUID|Precinct|First Name|Last Name", "1000000201|201|DEE|DANE",
                               "1000000202|202|EVE|EGAN"};
    const char *entry[5] = {"10.05.2026 Ballot by Mail.xlsx", "10.05.2026 Ballot by Mail_UPDATED_2.xlsx",
                            "10.05.2026 Ballot by Mail_UPDATED.xlsx", "10.28.2026 Ballot by Mail.xlsx",
                            "10.28.2026 Ballot by Mail (UPDATE).xlsx"};
    void *data[5] = {0};
    size_t size[5] = {0};
    wchar_t zpath[MAX_PATH], err[512] = L"";
    const wchar_t *one[1];
    EeVoterTable t;
    EeRosterLoadInfo info;
    mz_zip_archive zip;
    void *zbuf = NULL;
    size_t zsize = 0;
    BOOL ok;
    int rc = 1;
    int i;

    ZeroMemory(&info, sizeof(info));
    EeVoterTable_Init(&t);
    if (!cvr_temp_path(zpath, ARRAYSIZE(zpath), L"ee_roster_rev.zip"))
    {
        wprintf(L"rosterrev: temp path failed\n");
        return 1;
    }
    ok = rt_xlsx1("report", v1, ARRAYSIZE(v1), &data[0], &size[0]) &&
         rt_xlsx1("report", v3, ARRAYSIZE(v3), &data[1], &size[1]) &&
         rt_xlsx1("report", v2, ARRAYSIZE(v2), &data[2], &size[2]) &&
         rt_xlsx1("report", w1, ARRAYSIZE(w1), &data[3], &size[3]) &&
         rt_xlsx1("report", w2, ARRAYSIZE(w2), &data[4], &size[4]);
    mz_zip_zero_struct(&zip);
    ok = ok && mz_zip_writer_init_heap(&zip, 0, 0);
    for (i = 0; ok && i < 5; i++)
    {
        ok = mz_zip_writer_add_mem(&zip, entry[i], data[i], size[i], MZ_DEFAULT_COMPRESSION);
    }
    ok = ok && mz_zip_writer_finalize_heap_archive(&zip, &zbuf, &zsize);
    mz_zip_writer_end(&zip);
    ok = ok && cvr_write_bytes(zpath, zbuf, zsize);
    if (!ok)
    {
        wprintf(L"rosterrev: could not author the test zip\n");
        goto done;
    }
    one[0] = zpath;
    if (EeRoster_LoadFiles(one, 1, &t, &info, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"rosterrev: load failed: %s\n", err);
        goto done;
    }
    /* 3 voters from _UPDATED_2 + 2 from (UPDATE); the other three files are replaced. */
    if (t.row_count != 5 || info.superseded_files != 3 || info.vuids_duplicated != 0 ||
        !rt_expect(&t, L"COLE", L"CY", L"Source File", L"10.05.2026 Ballot by Mail_UPDATED_2.xlsx") ||
        !rt_expect(&t, L"EGAN", L"EVE", L"Source File", L"10.28.2026 Ballot by Mail (UPDATE).xlsx") ||
        !rt_expect(&t, L"DANE", L"DEE", L"Source File", L"10.28.2026 Ballot by Mail (UPDATE).xlsx"))
    {
        wprintf(L"rosterrev: rows=%u superseded=%u dup=%u\n%s\n", t.row_count, info.superseded_files,
                info.vuids_duplicated, info.note ? info.note : L"");
        goto done;
    }
    rc = 0;

done:
    for (i = 0; i < 5; i++)
    {
        mz_free(data[i]);
    }
    mz_free(zbuf);
    EeRoster_FreeInfo(&info);
    EeVoterTable_Clear(&t);
    DeleteFileW(zpath);
    wprintf(L"rosterrev: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* Voter roster loader: a Travis-style ZIP with every clerical quirk found in the
 * survey -- title rows, several header layouts, a correction (_Updated) replacing its
 * original, a primary workbook whose Republican sheet lacks its header row, pasted
 * Voter IDs, "No ballots received." and footer totals rows, blank / 9-digit Voter IDs,
 * an unlabeled notes column, a combined "LAST,FIRST MIDDLE" name, a Limited Ballot form,
 * a misnamed Early Vote copy of the Election Day roster, and a PDF -- then a TSV export
 * reloaded into an identical table (tag: roster). */
static int test_voter_roster(void)
{
    static const char *mail[] = {"Travis County Ballot By Mail Roster",
                                 "2024-10-21",
                                 "November 5, 2024 Joint General and Special Elections",
                                 "VUID|Precinct|First Name|Last Name",
                                 "1000000001|101|ALICE|ADAMS",
                                 "1000000002|102|BOB|BROWN|CHAPTER 102",
                                 "1000000003",
                                 "No ballots received.",
                                 "|103|CAROL|CLARK",
                                 "100000004|104|DAN|DAVIS"};
    static const char *ev_orig[] = {"Travis County Early Vote Roster", "2024-10-22", "Election",
                                    "VUID|Last Name|First Name|PCT", "1000000010|EVANS|ERIN|110"};
    static const char *ev_upd[] = {"Travis County Early Vote Roster", "2024-10-22", "Election",
                                   "VUID|Last Name|First Name|PCT", "1000000010|EVANS|ERIN|110",
                                   "1000000011|FOX|FRANK|111"};
    static const char *dem[] = {"Travis County Early Vote Roster", "2024-02-27", "Democratic Primary",
                                "March 5, 2024 Primary Election", "VUID|PCT|First Name|Last Name|Party Ballot",
                                "1000000020|120|GINA|GREEN|DEM"};
    static const char *rep[] = {"Travis County Early Vote Roster", "2024-02-27", "Republican Primary",
                                "March 5, 2024 Primary Election", "1000000021|121|HANK|HILL|REP"};
    static const char *combined[] = {"Travis County Early Vote Roster", "2024-11-01", "Election",
                                     "Precinct|VUID|Voter Name", "130|1000000030|IVES,IRENE MAE",
                                     "Total Voters|Total Suspense|Total Early Voting", "16|0|0"};
    static const char *limited[] = {"Limited Ballot Roster",
                                    "2024-11-04",
                                    "Election",
                                    "||Information on Person Assisting Voter",
                                    "No.|Name of Voter|Name|Address",
                                    "1|JANE Q PUBLIC|HELPER PERSON|1 MAIN ST",
                                    "2|JOHN DOE JR||",
                                    "3|||"};
    const char *entry[9] = {"10.21.2024 Ballot By Mail.xlsx",   "10.22.2024 Early Vote.xlsx",
                            "10.22.2024 Early Vote_Updated.xlsx", "02.27.2024 Early Vote.xlsx",
                            "11.01.2024 Early Vote.xlsx",       "11.04.2024 Limited Ballot.xlsx",
                            "11.05.2024 Election Day.xlsx",     "11.05.2024 Early Vote.xlsx",
                            "10.23.2024 Limited Ballot.pdf"};
    void *data[9] = {0};
    size_t size[9] = {0};
    char *big_rows[124];
    char big_buf[120][48];
    char *prim_xml[2] = {NULL, NULL};
    const char *prim_names[2] = {"Democrat", "Republican"};
    wchar_t zpath[MAX_PATH], tpath[MAX_PATH], err[512] = L"";
    const wchar_t *one[1];
    EeVoterTable t, t2;
    EeRosterLoadInfo info, info2;
    mz_zip_archive zip;
    void *zbuf = NULL;
    size_t zsize = 0;
    char *text = NULL;
    size_t text_len = 0;
    uint32_t *rows = NULL;
    BOOL ok;
    int rc = 1;
    int i;

    ZeroMemory(&info, sizeof(info));
    ZeroMemory(&info2, sizeof(info2));
    EeVoterTable_Init(&t);
    EeVoterTable_Init(&t2);
    if (!cvr_temp_path(zpath, ARRAYSIZE(zpath), L"ee_roster.zip") ||
        !cvr_temp_path(tpath, ARRAYSIZE(tpath), L"ee_roster.tsv"))
    {
        wprintf(L"roster: temp path failed\n");
        return 1;
    }
    /* 120 Election Day voters, and the same 120 again in a misnamed Early Vote file. */
    big_rows[0] = "Travis County Election Day Roster";
    big_rows[1] = "2024-11-05";
    big_rows[2] = "Election";
    big_rows[3] = "VUID|PCT|First Name|Last Name";
    for (i = 0; i < 120; i++)
    {
        StringCchPrintfA(big_buf[i], ARRAYSIZE(big_buf[i]), "2000000%03d|200|VOTER%d|COPY", i, i);
        big_rows[4 + i] = big_buf[i];
    }
    prim_xml[0] = rt_sheet_xml(dem, ARRAYSIZE(dem));
    prim_xml[1] = rt_sheet_xml(rep, ARRAYSIZE(rep));
    ok = rt_xlsx1("report", mail, ARRAYSIZE(mail), &data[0], &size[0]) &&
         rt_xlsx1("EarlyVote", ev_orig, ARRAYSIZE(ev_orig), &data[1], &size[1]) &&
         rt_xlsx1("EarlyVote", ev_upd, ARRAYSIZE(ev_upd), &data[2], &size[2]) &&
         rt_xlsx(prim_names, prim_xml, 2, &data[3], &size[3]) &&
         rt_xlsx1("EarlyVote", combined, ARRAYSIZE(combined), &data[4], &size[4]) &&
         rt_xlsx1("Limited Ballot Roster", limited, ARRAYSIZE(limited), &data[5], &size[5]) &&
         rt_xlsx1("ElectionDay", (const char *const *)big_rows, 124, &data[6], &size[6]) &&
         rt_xlsx1("EarlyVote", (const char *const *)big_rows, 124, &data[7], &size[7]);
    data[8] = (void *)"%PDF-1.4 not really a pdf";
    size[8] = strlen((const char *)data[8]);
    mz_zip_zero_struct(&zip);
    ok = ok && mz_zip_writer_init_heap(&zip, 0, 0);
    for (i = 0; ok && i < 9; i++)
    {
        ok = mz_zip_writer_add_mem(&zip, entry[i], data[i], size[i], MZ_DEFAULT_COMPRESSION);
    }
    ok = ok && mz_zip_writer_finalize_heap_archive(&zip, &zbuf, &zsize);
    mz_zip_writer_end(&zip);
    ok = ok && cvr_write_bytes(zpath, zbuf, zsize);
    if (!ok)
    {
        wprintf(L"roster: could not author the test zip\n");
        goto done;
    }

    one[0] = zpath;
    if (EeRoster_LoadFiles(one, 1, &t, &info, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"roster: load failed: %s\n", err);
        goto done;
    }
    /* 4 mail + 2 corrected EV + 2 primary EV + 1 combined-name EV + 2 limited + 120 ED */
    if (t.row_count != 131 || info.method_rows[EE_VM_MAIL] != 4 || info.method_rows[EE_VM_EARLY] != 5 ||
        info.method_rows[EE_VM_ELECTION_DAY] != 120 || info.method_rows[EE_VM_LIMITED] != 2)
    {
        wprintf(L"roster: rows=%u mail=%u ev=%u ed=%u ltd=%u\n%s\n", t.row_count, info.method_rows[EE_VM_MAIL],
                info.method_rows[EE_VM_EARLY], info.method_rows[EE_VM_ELECTION_DAY],
                info.method_rows[EE_VM_LIMITED], info.note ? info.note : L"");
        goto done;
    }
    if (info.superseded_files != 1 || info.copy_files != 1 || info.unsupported_files != 1 ||
        info.recovered_sheets != 1 || info.rows_vuid_only != 1 || info.rows_non_voter != 3 ||
        info.vuids_malformed != 1 || info.vuids_missing != 1 || info.vuids_duplicated != 0 ||
        !info.has_party || !info.method_source[EE_VM_LIMITED])
    {
        wprintf(L"roster: info sup=%u copy=%u pdf=%u rec=%u vonly=%u nonv=%u bad=%u miss=%u dup=%u\n%s\n",
                info.superseded_files, info.copy_files, info.unsupported_files, info.recovered_sheets,
                info.rows_vuid_only, info.rows_non_voter, info.vuids_malformed, info.vuids_missing,
                info.vuids_duplicated, info.note ? info.note : L"");
        goto done;
    }
    if (!rt_expect(&t, L"ADAMS", L"ALICE", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"ADAMS", L"ALICE", L"Date Voted", L"10/21/2024") ||
        !rt_expect(&t, L"BROWN", L"BOB", L"Notes", L"CHAPTER 102") ||
        !rt_expect(&t, L"CLARK", L"CAROL", L"VUID", L"") ||
        !rt_expect(&t, L"FOX", L"FRANK", L"Source File", L"10.22.2024 Early Vote_Updated.xlsx") ||
        !rt_expect(&t, L"GREEN", L"GINA", L"Party", L"DEM") ||
        !rt_expect(&t, L"HILL", L"HANK", L"Party", L"REP") ||
        !rt_expect(&t, L"HILL", L"HANK", L"Date Voted", L"02/27/2024") ||
        !rt_expect(&t, L"IVES", L"IRENE", L"Middle Name", L"MAE") ||
        !rt_expect(&t, L"PUBLIC", L"JANE", L"Voting Method", L"Limited") ||
        !rt_expect(&t, L"PUBLIC", L"JANE", L"Assisting Person", L"HELPER PERSON") ||
        !rt_expect(&t, L"DOE", L"JOHN", L"Name Suffix", L"JR") ||
        !rt_expect(&t, L"COPY", L"VOTER7", L"Voting Method", L"Election Day In-Person"))
    {
        goto done;
    }
    {
        wchar_t nm[64];
        EeVoterTable_GetViewCellW(&t, rt_find(&t, L"IVES", L"IRENE"), EE_COL_NAME, nm, ARRAYSIZE(nm));
        if (wcscmp(nm, L"IVES, IRENE MAE") != 0)
        {
            wprintf(L"roster: normalized name '%s'\n", nm);
            goto done;
        }
    }

    /* Round trip: export every source column as TSV, reload, compare cell by cell. */
    rows = (uint32_t *)malloc(t.row_count * sizeof(uint32_t));
    for (i = 0; rows != NULL && i < (int)t.row_count; i++)
    {
        rows[i] = (uint32_t)i;
    }
    if (rows == NULL ||
        !EeVoterTable_FormatDelimitedUtf8(&t, rows, t.row_count, FALSE, '\t', TRUE, &text, &text_len) ||
        !cvr_write_bytes(tpath, text, text_len))
    {
        wprintf(L"roster: export failed\n");
        goto done;
    }
    one[0] = tpath;
    if (EeRoster_LoadFiles(one, 1, &t2, &info2, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"roster: reload failed: %s\n", err);
        goto done;
    }
    if (t2.row_count != t.row_count || t2.column_count != t.column_count)
    {
        wprintf(L"roster: reload shape %ux%u vs %ux%u\n", t2.row_count, t2.column_count, t.row_count,
                t.column_count);
        goto done;
    }
    {
        uint32_t r, c;
        for (c = 0; c < t.column_count; c++)
        {
            if (wcscmp(t.column_titles[c], t2.column_titles[c]) != 0)
            {
                wprintf(L"roster: reload column %u '%s' vs '%s'\n", c, t2.column_titles[c], t.column_titles[c]);
                goto done;
            }
        }
        for (r = 0; r < t.row_count; r++)
        {
            for (c = 0; c < t.column_count; c++)
            {
                wchar_t a[256], b[256];
                EeVoterTable_GetViewCellW(&t, r, c, a, ARRAYSIZE(a));
                EeVoterTable_GetViewCellW(&t2, r, c, b, ARRAYSIZE(b));
                if (wcscmp(a, b) != 0)
                {
                    wprintf(L"roster: reload row %u col %s: '%s' vs '%s'\n", r, t.column_titles[c], b, a);
                    goto done;
                }
            }
        }
    }
    rc = 0;
    wprintf(L"roster ok\n");

done:
    for (i = 0; i < 8; i++)
    {
        if (data[i] != NULL)
        {
            mz_free(data[i]);
        }
    }
    free(prim_xml[0]);
    free(prim_xml[1]);
    if (zbuf != NULL)
    {
        mz_free(zbuf);
    }
    free(text);
    free(rows);
    EeRoster_FreeInfo(&info);
    EeRoster_FreeInfo(&info2);
    EeVoterTable_Clear(&t);
    EeVoterTable_Clear(&t2);
    DeleteFileW(zpath);
    DeleteFileW(tpath);
    if (rc != 0)
    {
        wprintf(L"roster test failed\n");
    }
    return rc;
}

/* Build a roster-shaped table through the builder from '|'-separated rows. */
static BOOL tot_build(EeVoterTable *t, const char *header, const char *const *rows, int nrows)
{
    char hbuf[512];
    const char *cols[16];
    int ncols = 0;
    char *p;
    int i;
    wchar_t err[256];
    EeVoterTableBuilder *b;
    StringCchCopyA(hbuf, sizeof(hbuf), header);
    for (p = hbuf; ncols < 16;)
    {
        char *bar = strchr(p, '|');
        cols[ncols++] = p;
        if (bar == NULL)
            break;
        *bar = '\0';
        p = bar + 1;
    }
    b = EeVoterTable_BuilderBegin(t, cols, (uint32_t)ncols, err, ARRAYSIZE(err));
    if (b == NULL)
        return FALSE;
    for (i = 0; i < nrows; i++)
    {
        char rbuf[512];
        const char *cells[16];
        int n = 0;
        StringCchCopyA(rbuf, sizeof(rbuf), rows[i]);
        for (p = rbuf; n < 16;)
        {
            char *bar = strchr(p, '|');
            cells[n++] = p;
            if (bar == NULL)
                break;
            *bar = '\0';
            p = bar + 1;
        }
        if (!EeVoterTable_BuilderAppend(b, cells, (uint32_t)n, err, ARRAYSIZE(err)))
        {
            EeVoterTable_BuilderEnd(b, FALSE);
            return FALSE;
        }
    }
    EeVoterTable_BuilderEnd(b, TRUE);
    return TRUE;
}

static int test_roster_totals(void)
{
    static const char *rows[] = {
        "1000000001|101|ADAMS|ALICE|Mail Ballot|10/21/2024|DEM|a.xlsx",
        "1000000002|102|BROWN|BOB|Early Vote In-Person|10/22/2024|DEM|b.xlsx",
        "1000000003|103|CLARK|CAROL|Early Vote In-Person|10/22/2024|REP|b.xlsx",
        "1000000002|102|BROWN|BOB|Election Day In-Person|11/05/2024|DEM|c.xlsx",
        "1000000004|104|DAVIS|DAN|Election Day In-Person|11/05/2024|REP|c.xlsx",
        "1000000004|104|DAVIS|DAN|Early Vote In-Person|10/22/2024|REP|b.xlsx",
        "|105|EVANS|ERIN|Provisional|11/05/2024|REP|d.xlsx",
        "1000000005|106|FOX|FRANK|Limited||DEM|e.xlsx",
        "1000000006|107|GRAY|GUS|Curbside|11/05/2024|REP|f.xlsx"};
    static const char *plain[] = {"1000000001|101|ADAMS|ALICE|Mail Ballot|10/21/2024|a.xlsx",
                                  "1000000001|101|ADAMS|ALICE|Mail Ballot|10/21/2024|a.xlsx"};
    EeVoterTable t;
    EeRosterTotals tot;
    int rc = 1;
#define TOT(d, p, m) tot.counts[((size_t)(d) * tot.nparties + (p)) * EE_VM_COUNT + (m)]

    EeVoterTable_Init(&t);
    ZeroMemory(&tot, sizeof(tot));
    if (!tot_build(&t, "VUID|Precinct|Last Name|First Name|Voting Method|Date Voted|Party|Source File",
                   rows, 9) ||
        !EeRoster_ComputeTotals(&t, &tot))
    {
        wprintf(L"totals: build/compute failed\n");
        goto done;
    }
    if (tot.records != 9 || tot.counted != 7 || tot.repeats != 2 || tot.repeated_ids != 2 ||
        tot.ndates != 4 || tot.dates[0] != 0 || tot.dates[1] != 20241021u ||
        tot.dates[3] != 20241105u || tot.nparties != 2 || !tot.has_party ||
        strcmp(tot.parties[0], "DEM") != 0 || strcmp(tot.parties[1], "REP") != 0)
    {
        wprintf(L"totals: shape records=%u counted=%u repeats=%u ids=%u dates=%u parties=%u\n",
                tot.records, tot.counted, tot.repeats, tot.repeated_ids, tot.ndates, tot.nparties);
        goto done;
    }
    if (TOT(0, 0, EE_VM_LIMITED) != 1 || TOT(1, 0, EE_VM_MAIL) != 1 || TOT(2, 0, EE_VM_EARLY) != 1 ||
        TOT(2, 1, EE_VM_EARLY) != 2 || TOT(3, 0, EE_VM_ELECTION_DAY) != 0 ||
        TOT(3, 1, EE_VM_ELECTION_DAY) != 0 || TOT(3, 1, EE_VM_PROVISIONAL) != 1 ||
        TOT(3, 1, EE_VM_NONE) != 1 || !tot.method_present[EE_VM_ELECTION_DAY] ||
        !tot.method_present[EE_VM_NONE])
    {
        wprintf(L"totals: counts wrong\n");
        goto done;
    }
    EeRoster_FreeTotals(&tot);
    EeVoterTable_Clear(&t);
    if (!tot_build(&t, "VUID|Precinct|Last Name|First Name|Voting Method|Date Voted|Source File", plain, 2) ||
        !EeRoster_ComputeTotals(&t, &tot) || tot.has_party || tot.nparties != 1 || tot.counted != 1 ||
        tot.method_present[EE_VM_PROVISIONAL])
    {
        wprintf(L"totals: no-party table wrong\n");
        goto done;
    }
    rc = 0;
    wprintf(L"rtotals ok\n");
done:
#undef TOT
    EeRoster_FreeTotals(&tot);
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"rtotals test failed\n");
    }
    return rc;
}

static int test_roster_compare(void)
{
    static const char *ra[] = {
        "1000000001|0101|ADAMS|ALICE|MAE|Mail Ballot|10/21/2024|a.xlsx",
        "1000000002|102|BROWN|BOB||Early Vote In-Person|10/22/2024|b.xlsx",
        "1000000002|102|BROWN|BOB||Election Day In-Person|11/05/2024|c.xlsx",
        "1000000003|103|CLARK|CAROL||Early Vote In-Person|10/22/2024|b.xlsx",
        "1000000004|104|DAVIS|DAN||Early Vote In-Person|10/23/2024|b.xlsx",
        "|106|FOX|FAY||Provisional|11/05/2024|d.xlsx",
        "1000000006|107|GRAY|GUS||Election Day In-Person|11/05/2024|c.xlsx",
        "1000000006|108|GRAY|GUS||Election Day In-Person|11/05/2024|c.xlsx"};
    static const char *rb[] = {
        "1000000002|102|BROWN|BOB||Election Day In-Person|11/05/2024|c.xlsx",
        "1000000002|102|BROWN|BOB||Early Vote In-Person|10/22/2024|b.xlsx",
        "1000000001|101|ADAMS|ALICE|MAE|Mail Ballot|10/21/2024|a.xlsx",
        "1000000003|103|CLARK|CAROL||Mail Ballot|10/22/2024|a.xlsx",
        "1000000004|104|DAVIS|DAN||Early Vote In-Person|10/24/2024|b.xlsx",
        "1000000005|105|EVANS|ERIN||Mail Ballot|10/21/2024|a.xlsx",
        "1000000006|108|GRAY|GUS||Election Day In-Person|11/05/2024|c.xlsx",
        "1000000006|107|GRAY|GUS||Election Day In-Person|11/05/2024|c.xlsx",
        "|106|FOX|FAY||Provisional|11/05/2024|d.xlsx"};
    static const char *rl[] = {"1000000001|101|ADAMS|ALICE||1 MAIN ST",
                               "1000000002|102|BROWN|ROBERT||2 MAIN ST",
                               "1000000003|999|CLARK|CAROL||3 MAIN ST"};
    /* Travis list style: one full-name column, "P nnn" precincts. */
    static const char *rf[] = {"1000000001,\"ADAMS, ALICE MAE \",P 101,1 MAIN ST",
                               "1000000003,\"CLARK, CAROLINE\",P 0103,3 MAIN ST",
                               "1000000004,DAN Q DAVIS JR,P 104,4 MAIN ST"};
    static const char *k_roster_hdr =
        "VUID|Precinct|Last Name|First Name|Middle Name|Voting Method|Date Voted|Source File";
    EeVoterTable a, b, l, f;
    uint16_t ca[16], cb[16];
    EeCompareResult r;
    EeCompareOptions o;
    EeCompareDiff *diffs = NULL;
    uint32_t nd = 0;
    int rc = 1;

    EeVoterTable_Init(&a);
    EeVoterTable_Init(&b);
    EeVoterTable_Init(&l);
    EeVoterTable_Init(&f);
    if (!tot_build(&a, k_roster_hdr, ra, 8) || !tot_build(&b, k_roster_hdr, rb, 9) ||
        !tot_build(&l, "Voter ID|Precinct|Last Name|First Name|Middle Name|Address", rl, 3))
    {
        wprintf(L"rcmp: build failed\n");
        goto done;
    }

    /* Roster vs roster: voting records compared; a repeated Voter ID pairs with its closest
     * row (by method + date, then precinct); blank Voter IDs match identical blank-ID rows. */
    ZeroMemory(&o, sizeof(o));
    o.loose_precinct = TRUE;
    o.names = EE_CMP_NAMES_PARTS;
    o.compare_vote = TRUE;
    if (!EeVoterTable_CompareByVoterIdEx(&a, &b, &o, ca, cb, &r, NULL, NULL, NULL))
    {
        wprintf(L"rcmp: compare failed\n");
        goto done;
    }
    if (ca[0] != EE_CMP_MATCHED || ca[1] != EE_CMP_MATCHED || ca[2] != EE_CMP_MATCHED ||
        ca[3] != (EE_CMP_MATCHED | EE_CMP_METHOD_CHANGED) ||
        ca[4] != (EE_CMP_MATCHED | EE_CMP_DATE_CHANGED) || cb[5] != EE_CMP_ONLY_HERE ||
        ca[5] != EE_CMP_MATCHED || ca[6] != EE_CMP_MATCHED || ca[7] != EE_CMP_MATCHED ||
        cb[8] != EE_CMP_MATCHED || r.identical_a != 6 || r.method_changed_a != 1 ||
        r.date_changed_a != 1 || r.only_a != 0 || r.only_b != 1 || r.identical_b != 6)
    {
        wprintf(L"rcmp: roster classes %X %X %X %X %X / %X\n", ca[0], ca[1], ca[2], ca[3], ca[4], cb[5]);
        goto done;
    }
    if (!EeVoterTable_CollectDifferencesEx(&a, &b, &o, &diffs, &nd, NULL, NULL, NULL) || nd != 2 ||
        diffs[0].row_a != 3 || diffs[0].row_b != 3 || diffs[0].bits != (EE_CMP_MATCHED | EE_CMP_METHOD_CHANGED) ||
        diffs[1].row_a != 4)
    {
        wprintf(L"rcmp: roster differences (%u)\n", nd);
        goto done;
    }

    /* Roster vs voter list (D3): first + last decide; no address; "0101" == "101". */
    ZeroMemory(&o, sizeof(o));
    o.loose_precinct = TRUE;
    o.names = EE_CMP_NAMES_FIRST_LAST;
    if (!EeVoterTable_CompareByVoterIdEx(&a, &l, &o, ca, cb, &r, NULL, NULL, NULL))
    {
        wprintf(L"rcmp: list compare failed\n");
        goto done;
    }
    /* BROWN is on two roster rows but one list row: one row pairs, the other is
     * "Voter ID repeated" (rows pair one to one). */
    if (ca[0] != EE_CMP_MATCHED || !(ca[1] & (EE_CMP_NAME_MINOR | EE_CMP_NAME_MAJOR)) ||
        (ca[1] & EE_CMP_ADDR_MAJOR) || ca[2] != EE_CMP_REPEATED ||
        ca[3] != (EE_CMP_MATCHED | EE_CMP_PCT_CHANGED) || ca[4] != EE_CMP_ONLY_HERE ||
        r.identical_a != 1 || r.only_a != 4 || r.identical_b != 1 || r.repeated_a != 1 ||
        r.repeated_b != 0)
    {
        wprintf(L"rcmp: list classes %X %X %X %X %X\n", ca[0], ca[1], ca[2], ca[3], ca[4]);
        goto done;
    }
    /* A full-name list: "ADAMS, ALICE MAE" and "DAN Q DAVIS JR" split into first + last;
     * "P 101" == "0101"; CAROLINE vs CAROL is a name change. */
    {
        char *csv = NULL;
        wchar_t fpath[MAX_PATH];
        wchar_t ferr[256];
        size_t k;
        const char *hdr = "VUID,NAME,Precinct,Residential Address\r\n";
        size_t len = strlen(hdr);
        for (k = 0; k < 3; k++)
            len += strlen(rf[k]) + 2;
        csv = (char *)malloc(len + 1);
        if (csv == NULL)
            goto done;
        StringCchCopyA(csv, len + 1, hdr);
        for (k = 0; k < 3; k++)
        {
            StringCchCatA(csv, len + 1, rf[k]);
            StringCchCatA(csv, len + 1, "\r\n");
        }
        GetTempPathW(MAX_PATH, fpath);
        StringCchCatW(fpath, MAX_PATH, L"ee_rcmp_list.csv");
        if (!cvr_write_bytes(fpath, csv, strlen(csv)) ||
            EeVoterTable_LoadFromFile(fpath, &f, NULL, NULL, NULL, ferr, ARRAYSIZE(ferr)) != EeLoadStatus_Ok)
        {
            free(csv);
            DeleteFileW(fpath);
            wprintf(L"rcmp: full-name list load failed\n");
            goto done;
        }
        free(csv);
        DeleteFileW(fpath);
    }
    if (!EeVoterTable_CompareByVoterIdEx(&a, &f, &o, ca, cb, &r, NULL, NULL, NULL) ||
        ca[0] != EE_CMP_MATCHED || ca[3] != (EE_CMP_MATCHED | EE_CMP_NAME_MINOR) ||
        ca[4] != EE_CMP_MATCHED || ca[1] != EE_CMP_ONLY_HERE)
    {
        wprintf(L"rcmp: full-name classes %X %X %X %X\n", ca[0], ca[1], ca[3], ca[4]);
        goto done;
    }

    /* Voter lists with a duplicated voter (a county export repeats a row): both files
     * count the same identical voters; the extra row is "Voter ID repeated". */
    {
        static const char *rl2[] = {"1000000001|101|ADAMS|ALICE||1 MAIN ST",
                                    "1000000002|102|BROWN|ROBERT||2 MAIN ST",
                                    "1000000001|101|ADAMS|ALICE||1 MAIN ST",
                                    "1000000003|999|CLARK|CAROL||3 MAIN ST"};
        EeVoterTable l2;
        uint8_t c8a[8], c8b[8];
        EeVoterTable_Init(&l2);
        if (!tot_build(&l2, "Voter ID|Precinct|Last Name|First Name|Middle Name|Address", rl2, 4) ||
            !EeVoterTable_CompareByVoterIdEx(&l2, &l, NULL, ca, cb, &r, NULL, NULL, NULL) ||
            r.identical_a != 3 || r.identical_b != 3 || r.repeated_a != 1 || r.repeated_b != 0 ||
            ca[2] != EE_CMP_REPEATED ||
            !EeVoterTable_CompareByVoterId(&l2, &l, c8a, c8b, &r, NULL, NULL, NULL) ||
            c8a[2] != EE_CMP_ONLY_HERE)
        {
            wprintf(L"rcmp: duplicated list voter: ident %u/%u repeated %u/%u\n", r.identical_a,
                    r.identical_b, r.repeated_a, r.repeated_b);
            EeVoterTable_Clear(&l2);
            goto done;
        }
        EeVoterTable_Clear(&l2);
    }

    /* The voter-list default (full names + address) would see the middle name and address. */
    if (!EeVoterTable_CompareByVoterIdEx(&a, &l, NULL, ca, cb, &r, NULL, NULL, NULL) ||
        ca[0] == EE_CMP_MATCHED)
    {
        wprintf(L"rcmp: default options should differ\n");
        goto done;
    }
    rc = 0;
    wprintf(L"rcmp ok\n");
done:
    free(diffs);
    EeVoterTable_Clear(&a);
    EeVoterTable_Clear(&b);
    EeVoterTable_Clear(&l);
    EeVoterTable_Clear(&f);
    if (rc != 0)
    {
        wprintf(L"rcmp test failed\n");
    }
    return rc;
}

static int test_dup_voters_voting(void)
{
    static const char *list_rows[] = {"1000000001|101|SMITH|JOHN||01/02/1980",
                                      "1000000002|102|SMITH|JOHN||01/02/1980",
                                      "1000000003|103|SMITH|JOHN||01/02/1980",
                                      "1000000004|104|JONES|MARY||03/04/1990",
                                      "1000000005|105|JONES|MARY||03/04/1990",
                                      "1000000006|106|LEE|BOB||05/06/1970",
                                      "1000000006|106|LEE|BOB||05/06/1970",
                                      "1000000007|107|KIM|ANN||1985-07-08",
                                      "1000000008|108|KIM|ANN||07/08/1985"};
    static const char *roster_rows[] = {
        "1000000001|101|SMITH|JOHN|Early Vote In-Person|02/20/2026|a.xlsx",
        "1000000002|102|SMITH|JOHN|Mail Ballot|02/21/2026|b.xlsx",
        "1000000002|102|SMITH|JOHN|Mail Ballot|02/21/2026|b.xlsx",
        "1000000004|104|JONES|MARY|Early Vote In-Person|02/20/2026|a.xlsx",
        "1000000006|106|LEE|BOB|Early Vote In-Person|02/20/2026|a.xlsx",
        "1000000007|107|KIM|ANN|Election Day In-Person|03/03/2026|c.xlsx",
        "1000000008|108|KIM|ANN|Election Day In-Person|03/03/2026|c.xlsx"};
    EeVoterTable list, roster, nodob;
    uint8_t marks[16];
    uint32_t count = 0, groups = 0;
    int rc = 1;

    EeVoterTable_Init(&list);
    EeVoterTable_Init(&roster);
    EeVoterTable_Init(&nodob);
    ZeroMemory(marks, sizeof(marks));
    if (!tot_build(&list, "Voter ID|Precinct|Last Name|First Name|Middle Name|Date of Birth", list_rows, 9) ||
        !tot_build(&roster, "VUID|Precinct|Last Name|First Name|Voting Method|Date Voted|Source File",
                   roster_rows, 7))
    {
        wprintf(L"dupvote: build failed\n");
        goto done;
    }
    if (EeVoterTable_FindBirthdateColumn(&list) < 0)
    {
        wprintf(L"dupvote: no DOB column recognized\n");
        goto done;
    }
    /* SMITH 1001 + 1002 voted (1003 did not); JONES: one voted; LEE: one Voter ID on two
     * rows; KIM: two Voter IDs, same DOB written two ways. */
    if (!EeVoterTable_MarkDuplicateVotersVoting(&list, &roster, marks, &count, &groups, NULL, NULL, NULL) ||
        count != 4 || groups != 2 || !marks[0] || !marks[1] || marks[2] || marks[3] || marks[4] ||
        marks[5] || marks[6] || !marks[7] || !marks[8])
    {
        wprintf(L"dupvote: count %u groups %u marks %d%d%d%d%d%d%d%d%d\n", count, groups, marks[0],
                marks[1], marks[2], marks[3], marks[4], marks[5], marks[6], marks[7], marks[8]);
        goto done;
    }
    /* A list without birth dates: nothing to find. */
    ZeroMemory(marks, sizeof(marks));
    if (!tot_build(&nodob, "Voter ID|Precinct|Last Name|First Name|Middle Name|Address", list_rows, 9) ||
        !EeVoterTable_MarkDuplicateVotersVoting(&nodob, &roster, marks, &count, &groups, NULL, NULL, NULL) ||
        count != 0)
    {
        wprintf(L"dupvote: no-DOB list should mark nothing\n");
        goto done;
    }
    rc = 0;
    wprintf(L"dupvote ok\n");
done:
    EeVoterTable_Clear(&list);
    EeVoterTable_Clear(&roster);
    EeVoterTable_Clear(&nodob);
    if (rc != 0)
    {
        wprintf(L"dupvote test failed\n");
    }
    return rc;
}

/* Tarrant County rosters (tag: tarrant): tab-delimited text inside ZIPs, cumulative per
 * method; the newer layout (NPA party with the party in the file name, 6-digit precinct
 * = precinct + subcode, a repeated "City" title, "--Redacted--" protected voters, an ISO
 * mail Return Date), the older layout with P24's damaged header (first four titles
 * blank) and an anonymous protected row, and the post-canvass full roster's Vote_Type
 * codes -- in two ZIPs (the open-ZIP array must not move) -- then a TSV round trip. */
static int test_tarrant_roster(void)
{
    static const char *ev2 =
        "ID Number\tName\tAddress Line1\tAddress Line2\tCity\tState\tZip\tPrecinct\tParty of Ballot Issued\t"
        "Election Code\tSOS Voter ID\tUS Rep\tSt Senate\tSt Rep\tCommissioner\tCity\tCSM\tISD\tSSM\tWater\t"
        "College\tJP\tSBE\tMMD\tEmergency\tLibrary\r\n"
        "1571219\t\"CONNER, WINNIE M\"\t1114 E ANNIE ST\t\tFORT WORTH\tTX\t76104\t100501\tNPA\t512\t1047504109\t"
        "12\t09\t95\t01\tFTW\tFW8\tFTW\tFW4\tTRW\tTC6\t05\t13\t\t\t\r\n"
        "--Redacted--\t--Redacted--\t--Redacted--\t--Redacted--\t--Redacted--\t--Redacted--\t--Redacted--\t"
        "100501\tNpa\t512\t--Redacted--\t12\t09\t95\t01\tFTW\tFW8\tFTW\tFW4\tTRW\tTC6\t05\t13\t\t\t\r\n";
    static const char *mail2 =
        "Certificate\tVoter_Name\tAddress Line1\tAddress Line2\tAddress Line3\tCity\tState\tZip\tPrecinct\t"
        "Party of Ballot Issued\tElection_Number\tSOS Voter ID\tDate_Abs_Requested\tReturn Date\tUSREP\tSTSEN\t"
        "STREP\tCOMM\tJP\tCITY1\tCSM\tISD\r\n"
        "1000538\tEVANS, ROBERT S\t1317 RIDGEWOOD TER\t\t\tARLINGTON\tTX\t76012\t202601\tNPA\t512\t1045765408\t"
        "2026-01-23\t2026-02-20\t25\t09\t94\t02\t02\tARL\tAR1\tARL\r\n";
    static const char *ev1 =
        "\t\t\t\tCity\tState\tZip\tZip4\tPrecinct\tPrecinct Subcode\tBallotstyle\tParty of Ballot Issued\t"
        "Party of Voter\tElection Code\tPhone Area Code\tPhone Prefix\tPhone Number\tFirstname\tMiddlename\t"
        "Lastname\tVoting Unit\tBallot ID\tSOS Voter ID\tElection Subcode\tUS Rep\tState Senate\tState Rep\t"
        "Commissioner\tCity\tCity Single Member\tISD\tISD Single\tWater\tCOLG\tJP\tSBOE\tMMD\tEMRGCY\r\n"
        "401\tROBERT LARRY ABSHIRE\t401 MEADOWHILL DR\t \tFORT WORTH\tTX\t76126\t\t1719\t01\t\tREP\t\tPM24\t \t"
        " \t \tROBERT\tLARRY\tABSHIRE\t\t\t1043894819\t00\t12\t09\t97\t01\tBEN\t\tFTW\tFW7\tBEN\tTC7\t06\t11\r\n"
        "\t\t\t\t\t\t\t\t2262\t01\t\tDEM\t\tPM24\t\t\t\t\t\t\t\t\t\t00\t12\t09\t97\t01\tBEN\t\tFTW\tFW7\tBEN\t"
        "TC7\t06\t11\r\n";
    static const char *full =
        "ID Number\tName\tAddress Line1\tAddress Line2\tCity\tState\tZip_Code\tPrecinct\t"
        "Party of Ballot Issued\tElection Code\tVote_Type\tSOS Voter ID\tUS Rep\tSt Senate\tSt Rep\t"
        "Commissioner\tCity.1\tCSM\tISD\r\n"
        "30008889\tBOATMAN, JOSEPH A\t1101 E CANNON ST\t\tFORT WORTH\tTX\t76104\t1005\tDEM\t512\tF\t1139836712\t"
        "12\t09\t95\t01\tFTW\tFW8\tFTW\r\n"
        "30008890\tSMITH, ANN\t1 MAIN ST\t\tFORT WORTH\tTX\t76104\t1005\tDEM\t512\tL\t1000000001\t12\t09\t95\t01\t"
        "FTW\tFW8\tFTW\r\n"
        "30008891\tJONES, BOB\t2 MAIN ST\t\tFORT WORTH\tTX\t76104\t1005\tDEM\t512\tY\t1000000002\t12\t09\t95\t01\t"
        "FTW\tFW8\tFTW\r\n";
    const char *names1[3] = {"Early_voting_in_person_report_Dem.txt", "absentee_returned_voter_report_Dem.txt",
                             "ev_vtrex_tc.txt"};
    const char *data1[3];
    const char *names2[1] = {"DEM_Election Roster_Redacted.txt"};
    const char *data2[1];
    wchar_t z1[MAX_PATH], z2[MAX_PATH], tp[MAX_PATH];
    const wchar_t *paths[2];
    EeVoterTable t, t2;
    EeRosterLoadInfo info, info2;
    wchar_t err[256];
    char *text = NULL;
    size_t text_len = 0;
    uint32_t *rows = NULL;
    uint32_t i;
    int rc = 1;

    data1[0] = ev2;
    data1[1] = mail2;
    data1[2] = ev1;
    data2[0] = full;
    GetTempPathW(MAX_PATH, z1);
    StringCchCopyW(z2, MAX_PATH, z1);
    StringCchCopyW(tp, MAX_PATH, z1);
    StringCchCatW(z1, MAX_PATH, L"ee_tarrant_1.zip");
    StringCchCatW(z2, MAX_PATH, L"ee_tarrant_2.zip");
    StringCchCatW(tp, MAX_PATH, L"ee_tarrant_rt.tsv");
    EeVoterTable_Init(&t);
    EeVoterTable_Init(&t2);
    ZeroMemory(&info, sizeof(info));
    ZeroMemory(&info2, sizeof(info2));
    if (!hart_write_zip(z1, names1, data1, 3) || !hart_write_zip(z2, names2, data2, 1))
    {
        wprintf(L"tarrant: could not write the ZIPs\n");
        goto done;
    }
    paths[0] = z1;
    paths[1] = z2;
    if (EeRoster_LoadFiles(paths, 2, &t, &info, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"tarrant: load failed: %s\n", err);
        goto done;
    }
    if (t.row_count != 8 || info.rows_redacted != 2 || info.recovered_sheets != 1 ||
        info.method_rows[EE_VM_EARLY] != 4 || info.method_rows[EE_VM_MAIL] != 1 ||
        info.method_rows[EE_VM_PROVISIONAL] != 1 || info.method_rows[EE_VM_LIMITED] != 1 ||
        info.method_rows[EE_VM_ELECTION_DAY] != 1 || info.rows_non_voter != 0)
    {
        wprintf(L"tarrant: rows %u redacted %u recovered %u ev %u mail %u prov %u lim %u ed %u nonvoter %u\n",
                t.row_count, info.rows_redacted, info.recovered_sheets, info.method_rows[EE_VM_EARLY],
                info.method_rows[EE_VM_MAIL], info.method_rows[EE_VM_PROVISIONAL],
                info.method_rows[EE_VM_LIMITED], info.method_rows[EE_VM_ELECTION_DAY], info.rows_non_voter);
        goto done;
    }
    if (!rt_expect(&t, L"CONNER", L"WINNIE", L"Precinct", L"1005") ||
        !rt_expect(&t, L"CONNER", L"WINNIE", L"Precinct Subcode", L"01") ||
        !rt_expect(&t, L"CONNER", L"WINNIE", L"Party", L"DEM") ||
        !rt_expect(&t, L"CONNER", L"WINNIE", L"Voting Method", L"Early Vote In-Person") ||
        !rt_expect(&t, L"CONNER", L"WINNIE", L"Date Voted", L"") ||
        !rt_expect(&t, L"CONNER", L"WINNIE", L"City", L"FORT WORTH") ||
        !rt_expect(&t, L"CONNER", L"WINNIE", L"City 2", L"FTW") ||
        !rt_expect(&t, L"CONNER", L"WINNIE", L"ID Number", L"1571219") ||
        !rt_expect(&t, L"EVANS", L"ROBERT", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"EVANS", L"ROBERT", L"Date Voted", L"02/20/2026") ||
        !rt_expect(&t, L"EVANS", L"ROBERT", L"Party", L"DEM") ||
        !rt_expect(&t, L"EVANS", L"ROBERT", L"Precinct", L"2026") ||
        !rt_expect(&t, L"ABSHIRE", L"ROBERT", L"Middle Name", L"LARRY") ||
        !rt_expect(&t, L"ABSHIRE", L"ROBERT", L"Party", L"REP") ||
        !rt_expect(&t, L"ABSHIRE", L"ROBERT", L"Precinct", L"1719") ||
        !rt_expect(&t, L"ABSHIRE", L"ROBERT", L"VUID", L"1043894819") ||
        !rt_expect(&t, L"BOATMAN", L"JOSEPH", L"Voting Method", L"Provisional") ||
        !rt_expect(&t, L"BOATMAN", L"JOSEPH", L"Vote Type", L"F") ||
        !rt_expect(&t, L"SMITH", L"ANN", L"Voting Method", L"Limited") ||
        !rt_expect(&t, L"JONES", L"BOB", L"Voting Method", L"Election Day In-Person") ||
        !rt_expect(&t, L"(Redacted)", L"", L"VUID", L"") ||
        !rt_expect(&t, L"(Redacted)", L"", L"Precinct", L"1005") ||
        !rt_expect(&t, L"(Redacted)", L"", L"City", L""))
    {
        goto done;
    }
    for (i = 0; i < t.column_count; i++)
    {
        if (wcscmp(t.column_titles[i], L"Notes") == 0 || wcsncmp(t.column_titles[i], L"Column ", 7) == 0)
        {
            wprintf(L"tarrant: unexpected column %s\n", t.column_titles[i]);
            goto done;
        }
    }

    /* Round trip: TSV export, reload, every cell equal. */
    rows = (uint32_t *)malloc(t.row_count * sizeof(uint32_t));
    for (i = 0; rows != NULL && i < t.row_count; i++)
        rows[i] = i;
    if (rows == NULL ||
        !EeVoterTable_FormatDelimitedUtf8(&t, rows, t.row_count, FALSE, '\t', TRUE, &text, &text_len) ||
        !cvr_write_bytes(tp, text, text_len))
    {
        wprintf(L"tarrant: export failed\n");
        goto done;
    }
    paths[0] = tp;
    if (EeRoster_LoadFiles(paths, 1, &t2, &info2, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok ||
        t2.row_count != t.row_count || t2.column_count != t.column_count)
    {
        wprintf(L"tarrant: reload failed (%s) %u x %u\n", err, t2.row_count, t2.column_count);
        goto done;
    }
    {
        uint32_t r, c;
        for (r = 0; r < t.row_count; r++)
        {
            for (c = 0; c < t.column_count; c++)
            {
                wchar_t a[256], b[256];
                EeVoterTable_GetViewCellW(&t, r, c, a, ARRAYSIZE(a));
                EeVoterTable_GetViewCellW(&t2, r, c, b, ARRAYSIZE(b));
                if (wcscmp(a, b) != 0)
                {
                    wprintf(L"tarrant: reload row %u [%s] '%s' vs '%s'\n", r, t.column_titles[c], b, a);
                    goto done;
                }
            }
        }
    }
    rc = 0;
    wprintf(L"tarrant ok\n");
done:
    free(text);
    free(rows);
    EeRoster_FreeInfo(&info);
    EeRoster_FreeInfo(&info2);
    EeVoterTable_Clear(&t);
    EeVoterTable_Clear(&t2);
    DeleteFileW(z1);
    DeleteFileW(z2);
    DeleteFileW(tp);
    if (rc != 0)
    {
        wprintf(L"tarrant test failed\n");
    }
    return rc;
}

/* Harris County rosters (tag: harris): CSVs inside ZIPs -- the daily mail (BBM) and
 * early voting (EV, a two-digit-year file date) files with ActivityDate as the voting
 * day and N~P = no party, a blank-VUID mail row, and the Election Day roster's
 * "Election Day" VoteType; the post-canvass voter history with Harris's own vote-type
 * codes (E election day, P early, M / A mail, Z provisional, 1 limited), PRECINCT
 * preferred over OLDPRECINCT and NEWPRECINCT used when PRECINCT is missing; the
 * official roster (VoteType "In Person" / "Mail", an export timestamp in its name)
 * whose ActivityDate is not a voting day; a disclaimer and a polling-place list
 * (reference files, not read) -- then a TSV round trip. */
static int test_harris_roster(void)
{
    static const char *k_head =
        "ElectionCode,IDNumber,StateVoterID,Party,Name,VoterAddress,VoterCity,VoterZIP,Precinct,ActivityDate,"
        "Dist02,Dist03,Dist04,Dist05,Dist06,Dist07\r\n";
    static const char *bbm_rows =
        "1125,92087172,2177328880,N~P,\"KRESS, CARSON SAMUEL\",\"17810  BURNT LEAF \",SPRING,77379,0514,"
        "09/26/2025,CONGRESSIONAL DIST 02,STATE SENATORIAL DIST 07,STATE REP DISTRICT 126,Commissioner Precinct 3,"
        "STATE BOARD OF EDUC DIST 06,JP/Constable Precinct 04\r\n"
        "1125,5548813,,N~P,\"ROSE, JESSE B\",5006  NOLDALE,HOUSTON,77016,0252,9/29/2025,CONGRESSIONAL DIST 18,"
        "STATE SENATORIAL DIST 13,STATE REP DISTRICT 141,Commissioner Precinct 1,STATE BOARD OF EDUC DIST 04,"
        "JP/Constable Precinct 03\r\n";
    static const char *ev_rows =
        "1125,84623156,2167864385,N~P,\"PRUDOT GONZALEZ, EMILY MELISSA\",\"17915  OBELISK BAY \",CYPRESS,77429,"
        "0817,10/20/2025,CONGRESSIONAL DIST 38,STATE SENATORIAL DIST 07,STATE REP DISTRICT 130,"
        "Commissioner Precinct 3,STATE BOARD OF EDUC DIST 06,JP/Constable Precinct 04\r\n";
    static const char *ed =
        "ElectionCode,IDNumber,StateVoterID,Party,Name,VoterAddress,VoterCity,VoterZIP,BirthDate,Sex,VoteType,"
        "Precinct,ActivityDate,Dist02,Dist03,Dist04,Dist05,Dist06,Dist07\r\n"
        "1125,81145211,2150054628,N~P,\"CABRERA, MARCO ROMEO\",\"15303  STABLE RUN \",CYPRESS,77429,1971,M,"
        "Election Day,0691,11/04/2025,CONGRESSIONAL DIST 38,STATE SENATORIAL DIST 07,STATE REP DISTRICT 130,"
        "Commissioner Precinct 3,STATE BOARD OF EDUC DIST 06,JP/Constable Precinct 04\r\n";
    static const char *disclaimer =
        "Early Voting Election Rosters\r\n-----------------------------\r\n\r\n"
        "Disclaimer: The early voting election rosters are unofficial lists of voters.\r\n";
    static const char *history =
        "ELECTION_CODE,IDNUMBER,VUID,STATUS,VOTE_TYPE,FIRSTNAME,MIDDLENAME,LASTNAME,ADDRESS,CITY,ZIP,DATE_VOTED,"
        "ACTIVITY_DATE,OLDPRECINCT,NEWPRECINCT,PRECINCT,PRECSUB,Dist01\r\n"
        "1125,1,1000000001,A,E,ALICE,,ADAMS,1 MAIN ST,HOUSTON,77001,2025-11-04,2025-12-01,0099,0001,0001,02,"
        "HARRIS COUNTY\r\n"
        "1125,2,1000000002,A,P,BOB,,BAKER,2 MAIN ST,HOUSTON,77001,2025-10-30,2025-12-01,0001,0001,0001,02,"
        "HARRIS COUNTY\r\n"
        "1125,3,1000000003,A,M,CAROL,,CLARK,3 MAIN ST,HOUSTON,77001,2025-10-23,2025-12-01,0001,0001,0001,02,"
        "HARRIS COUNTY\r\n"
        "1125,4,1000000004,A,A,DAN,,DAVIS,4 MAIN ST,HOUSTON,77001,2025-10-15,2025-12-01,0001,0001,0001,02,"
        "HARRIS COUNTY\r\n"
        "1125,5,1000000005,A,Z,EVE,,EVANS,5 MAIN ST,HOUSTON,77001,,2025-12-01,0001,0001,0001,02,HARRIS COUNTY\r\n"
        "1125,6,1000000006,A,1,FRANK,,FOX,6 MAIN ST,HOUSTON,77001,2025-10-31,2025-12-01,0001,0001,0001,02,"
        "HARRIS COUNTY\r\n"
        "1125,7,1000000007,A,P,GINA,,GREEN,7 MAIN ST,HOUSTON,77001,2025-10-28,2025-12-01,0711,0711\r\n";
    static const char *locations = "Poll Codes,Type,Location\r\n12153,ED,A B Anderson Academy\r\n";
    static const char *official =
        "ElectionCode,IDNumber,StateVoterID,Party,VoteType,Name,VoterAddress,Precinct,ActivityDate,fileName\r\n"
        "0326,78426376,2135610638,D,In Person,\"ST LAURENT, GERARD JOSEPH JR\",1707 SAGE ST HOUSTON 77009,0001,"
        "03-23-2026,0326_OffiicalRoster_001\r\n"
        "0326,33063777,1115760081,R,Mail,\"NGUYEN, TAI PHUC\",412 PECORE ST HOUSTON 77009,0001,04-02-2026,"
        "0326_OffiicalRoster_001\r\n";
    char bbm[2048], ev[1024];
    const char *names1[4] = {"Cumulative_BBM_1125.csv", "Cumulative_EV_1125_10-20-25.csv",
                             "VoterRoster - ELECTION DAY ONLY_1125_1.csv", "DISCLAIMER.TXT"};
    const char *data1[4];
    const char *names2[3] = {"1125_VoterHistory (Set 1 of 2).csv", "1125 Locations with Poll Codes.csv",
                             "0326_OfficialRoster_001_2026-07-09-14-36-38.csv"};
    const char *data2[3];
    wchar_t z1[MAX_PATH], z2[MAX_PATH], tp[MAX_PATH];
    const wchar_t *paths[2];
    EeVoterTable t, t2;
    EeRosterLoadInfo info, info2;
    wchar_t err[256];
    char *text = NULL;
    size_t text_len = 0;
    uint32_t *rows = NULL;
    uint32_t i;
    int rc = 1;

    StringCchCopyA(bbm, ARRAYSIZE(bbm), k_head);
    StringCchCatA(bbm, ARRAYSIZE(bbm), bbm_rows);
    StringCchCopyA(ev, ARRAYSIZE(ev), k_head);
    StringCchCatA(ev, ARRAYSIZE(ev), ev_rows);
    data1[0] = bbm;
    data1[1] = ev;
    data1[2] = ed;
    data1[3] = disclaimer;
    data2[0] = history;
    data2[1] = locations;
    data2[2] = official;
    GetTempPathW(MAX_PATH, z1);
    StringCchCopyW(z2, MAX_PATH, z1);
    StringCchCopyW(tp, MAX_PATH, z1);
    StringCchCatW(z1, MAX_PATH, L"ee_harris_1.zip");
    StringCchCatW(z2, MAX_PATH, L"ee_harris_2.zip");
    StringCchCatW(tp, MAX_PATH, L"ee_harris_rt.tsv");
    EeVoterTable_Init(&t);
    EeVoterTable_Init(&t2);
    ZeroMemory(&info, sizeof(info));
    ZeroMemory(&info2, sizeof(info2));
    if (!hart_write_zip(z1, names1, data1, 4) || !hart_write_zip(z2, names2, data2, 3))
    {
        wprintf(L"harris: could not write the ZIPs\n");
        goto done;
    }
    paths[0] = z1;
    paths[1] = z2;
    if (EeRoster_LoadFiles(paths, 2, &t, &info, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"harris: load failed: %s\n", err);
        goto done;
    }
    if (t.row_count != 13 || info.reference_files != 2 || info.skipped_sheets != 0 ||
        info.method_rows[EE_VM_MAIL] != 5 || info.method_rows[EE_VM_EARLY] != 3 ||
        info.method_rows[EE_VM_ELECTION_DAY] != 2 || info.method_rows[EE_VM_PROVISIONAL] != 1 ||
        info.method_rows[EE_VM_LIMITED] != 1 || info.method_rows[EE_VM_NONE] != 1 || info.vuids_missing != 1)
    {
        wprintf(L"harris: rows %u ref %u skipped %u mail %u ev %u ed %u prov %u lim %u none %u missing %u\n",
                t.row_count, info.reference_files, info.skipped_sheets, info.method_rows[EE_VM_MAIL],
                info.method_rows[EE_VM_EARLY], info.method_rows[EE_VM_ELECTION_DAY],
                info.method_rows[EE_VM_PROVISIONAL], info.method_rows[EE_VM_LIMITED],
                info.method_rows[EE_VM_NONE], info.vuids_missing);
        goto done;
    }
    if (!rt_expect(&t, L"KRESS", L"CARSON", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"KRESS", L"CARSON", L"Date Voted", L"09/26/2025") ||
        !rt_expect(&t, L"KRESS", L"CARSON", L"Party", L"") ||
        !rt_expect(&t, L"KRESS", L"CARSON", L"Precinct", L"0514") ||
        !rt_expect(&t, L"KRESS", L"CARSON", L"ActivityDate", L"") ||
        !rt_expect(&t, L"KRESS", L"CARSON", L"Dist02", L"CONGRESSIONAL DIST 02") ||
        !rt_expect(&t, L"ROSE", L"JESSE", L"VUID", L"") ||
        !rt_expect(&t, L"ROSE", L"JESSE", L"IDNumber", L"5548813") ||
        !rt_expect(&t, L"ROSE", L"JESSE", L"Date Voted", L"09/29/2025") ||
        !rt_expect(&t, L"PRUDOT GONZALEZ", L"EMILY", L"Voting Method", L"Early Vote In-Person") ||
        !rt_expect(&t, L"PRUDOT GONZALEZ", L"EMILY", L"Date Voted", L"10/20/2025") ||
        !rt_expect(&t, L"CABRERA", L"MARCO", L"Voting Method", L"Election Day In-Person") ||
        !rt_expect(&t, L"CABRERA", L"MARCO", L"Date Voted", L"11/04/2025") ||
        !rt_expect(&t, L"CABRERA", L"MARCO", L"Vote Type", L"Election Day") ||
        !rt_expect(&t, L"CABRERA", L"MARCO", L"BirthDate", L"1971") ||
        !rt_expect(&t, L"ADAMS", L"ALICE", L"Voting Method", L"Election Day In-Person") ||
        !rt_expect(&t, L"ADAMS", L"ALICE", L"Date Voted", L"11/04/2025") ||
        !rt_expect(&t, L"ADAMS", L"ALICE", L"Precinct", L"0001") ||
        !rt_expect(&t, L"ADAMS", L"ALICE", L"OLDPRECINCT", L"0099") ||
        !rt_expect(&t, L"ADAMS", L"ALICE", L"ACTIVITY_DATE", L"2025-12-01") ||
        !rt_expect(&t, L"BAKER", L"BOB", L"Voting Method", L"Early Vote In-Person") ||
        !rt_expect(&t, L"CLARK", L"CAROL", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"DAVIS", L"DAN", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"EVANS", L"EVE", L"Voting Method", L"Provisional") ||
        !rt_expect(&t, L"EVANS", L"EVE", L"Date Voted", L"") ||
        !rt_expect(&t, L"FOX", L"FRANK", L"Voting Method", L"Limited") ||
        !rt_expect(&t, L"GREEN", L"GINA", L"Precinct", L"0711") ||
        !rt_expect(&t, L"GREEN", L"GINA", L"Date Voted", L"10/28/2025") ||
        !rt_expect(&t, L"ST LAURENT", L"GERARD", L"Voting Method", L"") ||
        !rt_expect(&t, L"ST LAURENT", L"GERARD", L"Date Voted", L"") ||
        !rt_expect(&t, L"ST LAURENT", L"GERARD", L"ActivityDate", L"03-23-2026") ||
        !rt_expect(&t, L"ST LAURENT", L"GERARD", L"Party", L"DEM") ||
        !rt_expect(&t, L"ST LAURENT", L"GERARD", L"Name Suffix", L"JR") ||
        !rt_expect(&t, L"NGUYEN", L"TAI", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"NGUYEN", L"TAI", L"Date Voted", L"") ||
        !rt_expect(&t, L"NGUYEN", L"TAI", L"Party", L"REP"))
    {
        goto done;
    }

    /* Round trip: TSV export, reload, every cell equal. */
    rows = (uint32_t *)malloc(t.row_count * sizeof(uint32_t));
    for (i = 0; rows != NULL && i < t.row_count; i++)
        rows[i] = i;
    if (rows == NULL ||
        !EeVoterTable_FormatDelimitedUtf8(&t, rows, t.row_count, FALSE, '\t', TRUE, &text, &text_len) ||
        !cvr_write_bytes(tp, text, text_len))
    {
        wprintf(L"harris: export failed\n");
        goto done;
    }
    paths[0] = tp;
    if (EeRoster_LoadFiles(paths, 1, &t2, &info2, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok ||
        t2.row_count != t.row_count || t2.column_count != t.column_count)
    {
        wprintf(L"harris: reload failed (%s) %u x %u\n", err, t2.row_count, t2.column_count);
        goto done;
    }
    {
        uint32_t r, c;
        for (r = 0; r < t.row_count; r++)
        {
            for (c = 0; c < t.column_count; c++)
            {
                wchar_t a[256], b[256];
                EeVoterTable_GetViewCellW(&t, r, c, a, ARRAYSIZE(a));
                EeVoterTable_GetViewCellW(&t2, r, c, b, ARRAYSIZE(b));
                if (wcscmp(a, b) != 0)
                {
                    wprintf(L"harris: reload row %u [%s] '%s' vs '%s'\n", r, t.column_titles[c], b, a);
                    goto done;
                }
            }
        }
    }
    rc = 0;
    wprintf(L"harris ok\n");
done:
    free(text);
    free(rows);
    EeRoster_FreeInfo(&info);
    EeRoster_FreeInfo(&info2);
    EeVoterTable_Clear(&t);
    EeVoterTable_Clear(&t2);
    DeleteFileW(z1);
    DeleteFileW(z2);
    DeleteFileW(tp);
    if (rc != 0)
    {
        wprintf(L"harris test failed\n");
    }
    return rc;
}

/* A workbook written with every SpreadsheetML element under a namespace prefix
 * ("<x:row>", "<x:c>" -- the OpenXML SDK; Harris County's 2020 Election Day roster),
 * a BOM, and a package-absolute worksheet target ("/xl/worksheets/sheet2.xml"): the
 * cells, shared strings (one holding a literal "<x:b>" as text) and a date style must
 * read as in an ordinary workbook (tag: xlsxns). */
static int test_xlsx_prefixed(void)
{
    static const char *k_workbook =
        "\xEF\xBB\xBF<?xml version=\"1.0\" encoding=\"utf-8\"?><x:workbook "
        "xmlns:r=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships\" "
        "xmlns:x=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\">"
        "<x:sheets><x:sheet name=\"Sheet1\" sheetId=\"2\" r:id=\"rId5\" /></x:sheets></x:workbook>";
    static const char *k_rels =
        "\xEF\xBB\xBF<?xml version=\"1.0\" encoding=\"utf-8\"?><Relationships "
        "xmlns=\"http://schemas.openxmlformats.org/package/2006/relationships\">"
        "<Relationship Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet\" "
        "Target=\"/xl/worksheets/sheet2.xml\" Id=\"rId5\" /></Relationships>";
    static const char *k_shared =
        "<?xml version=\"1.0\" encoding=\"utf-8\"?><x:sst "
        "xmlns:x=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\">"
        "<x:si><x:t>VUID</x:t></x:si><x:si><x:t>Name</x:t></x:si><x:si><x:t>Voted</x:t></x:si>"
        "<x:si><x:t>MORAN, CARY &lt;x:b&gt;</x:t></x:si></x:sst>";
    static const char *k_styles =
        "<?xml version=\"1.0\" encoding=\"utf-8\"?><x:styleSheet "
        "xmlns:x=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\">"
        "<x:cellXfs count=\"2\"><x:xf numFmtId=\"0\" /><x:xf numFmtId=\"14\" /></x:cellXfs></x:styleSheet>";
    static const char *k_sheet =
        "\xEF\xBB\xBF<?xml version=\"1.0\" encoding=\"utf-8\"?><x:worksheet "
        "xmlns:r=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships\" "
        "xmlns:x=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\"><x:sheetData>"
        "<x:row r=\"1\"><x:c r=\"A1\" t=\"s\"><x:v>0</x:v></x:c><x:c r=\"B1\" t=\"s\"><x:v>1</x:v></x:c>"
        "<x:c r=\"C1\" t=\"s\"><x:v>2</x:v></x:c></x:row>"
        "<x:row r=\"2\"><x:c r=\"A2\"><x:v>1108595320</x:v></x:c><x:c r=\"B2\" t=\"s\"><x:v>3</x:v></x:c>"
        "<x:c r=\"C2\" s=\"1\"><x:v>44138</x:v></x:c></x:row></x:sheetData></x:worksheet>";
    const char *names[5] = {"xl/workbook.xml", "xl/_rels/workbook.xml.rels", "xl/sharedStrings.xml",
                            "xl/styles.xml", "xl/worksheets/sheet2.xml"};
    const char *parts[5];
    wchar_t path[MAX_PATH];
    wchar_t err[256] = L"";
    wchar_t buf[128];
    EeVoterTable t;
    EeLoadStatus s;
    int rc = 1;

    parts[0] = k_workbook;
    parts[1] = k_rels;
    parts[2] = k_shared;
    parts[3] = k_styles;
    parts[4] = k_sheet;
    GetTempPathW(MAX_PATH, path);
    StringCchCatW(path, MAX_PATH, L"ee_xlsxns.xlsx");
    if (!hart_write_zip(path, names, parts, 5))
    {
        wprintf(L"xlsxns: could not write the workbook\n");
        return 1;
    }
    EeVoterTable_Init(&t);
    s = EeVoterTable_LoadXlsxSheet(path, 0, &t, NULL, NULL, NULL, err, ARRAYSIZE(err));
    DeleteFileW(path);
    if (s != EeLoadStatus_Ok || t.row_count != 1)
    {
        wprintf(L"xlsxns: load failed s=%d rows=%u err=%s\n", (int)s, t.row_count, err);
        EeVoterTable_Clear(&t);
        return 1;
    }
    /* Source cols: 4=VUID 5=Name 6=Voted. */
    EeVoterTable_GetViewCellW(&t, 0, 4, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"1108595320") != 0)
    {
        wprintf(L"xlsxns: VUID (%s)\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 0, 5, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"MORAN, CARY <x:b>") != 0)
    {
        wprintf(L"xlsxns: shared string (%s)\n", buf);
        goto done;
    }
    EeVoterTable_GetViewCellW(&t, 0, 6, buf, ARRAYSIZE(buf));
    if (wcscmp(buf, L"2020-11-03") != 0)
    {
        wprintf(L"xlsxns: date style (%s)\n", buf);
        goto done;
    }
    rc = 0;
    wprintf(L"xlsxns ok\n");
done:
    EeVoterTable_Clear(&t);
    if (rc != 0)
    {
        wprintf(L"xlsxns test failed\n");
    }
    return rc;
}

/* Dallas County rosters (tag: dallas): the mail returns report (a "TOTAL RECORDS" line
 * above the header, "State Voter ID" chosen over the earlier "County Voter ID", Excel
 * date serials with no date format in Return Date / Date Printed, a blank VUID), the
 * Election Day "Website Roster" ("Election-Day" in the file name, "Total Voters" line,
 * NP = no party), the 2026 layout ("State ID", "Date", one "FIRST MIDDLE LAST" name,
 * "ED" in the file name), and a precinct early-voting roster ("StateIDNumber",
 * "LAST - FIRST" names with a hyphenated surname, the "P=InPerson M=Mail" column,
 * DD-MON-YY dates, a row whose unquoted comma shifted a ZIP code into the party column,
 * and a file name with two spaces) -- then a TSV round trip. */
static int test_dallas_roster(void)
{
    static const char *mail =
        "TOTAL RECORDS,,2,,,,,,,,\r\n"
        "County Voter ID,State Voter ID,Name,Address,City,ZIP,Precinct,PrecinctSub,Ballot Party,Date Printed,"
        "Return Date\r\n"
        "4144412,1205497227,\"LOSSON, DAVID  \",1264 BARNES ST NW   ,ATLANTA,30318,2613,01,R,46038.7053356481,"
        "46070.0013888889\r\n"
        "5565978,,\"SHEVELL, MONICA KAREN  \",KORTE OUDERKERKERDIJK 1,NETHERLANDS,,2108,02,D,46038.7053356481,"
        "46074\r\n";
    static const char *website =
        "Total Voters,,1,,,,,,,,,,,,,,,,\r\n"
        "SITE ID,County Voter ID,State Voter ID,FIRSTNAME,MIDDLENAME,LASTNAME,STREETNUMBER,STREETPREDIR,"
        "STREETNAME,STREETTYPE,STREETPOSTDIR,UNIT,CITY,ZIP,PRECINCT,PRECINCT SUB,BALLOTSTYLE,PARTY,DATE VOTED\r\n"
        "V2302,5059245,2184048127,TINA,CARMICHAEL,BRIDGEMAN,12343,,VERONICA,RD,,,FARMERS BRANCH,75234,2310,02,"
        "2310-02,NP,45965.4649189815\r\n";
    static const char *ed26 =
        "Name,State ID,Address,Polling Place,Date,Precinct,Split,Party\r\n"
        "LINDA DALE TOMLINSON,1000118423,\"1613 BLACKHAWK LN GARLAND, TX 75043\",V2713R,46084.6006944444,1716,01,"
        "REP\r\n";
    static const char *pct =
        "Precinct,Precinct Sub,StateIDNumber,Voter Name,P=InPerson M=Mail,Date Ballot Request,Date Ballot Mailed,"
        "Date Ballot Returned,Residence Address,Residence City,Residence Zip,Party Code,Election Code\r\n"
        "4000,01,1078471293,PUGH-MAXWELL - SHARLET DENISE,P,27-OCT-25,27-OCT-25,27-OCT-25,"
        "10106 TECHNOLOGY BLVD W #1426 DA 75220,DA,75220,,1125-00\r\n"
        "2000,01,1083611298,BARBARA - DAVID MICHAEL ,M,18-SEP-25,24-SEP-25,21-OCT-25,2219 JOE FIELD RD DA 75229,"
        "DA,75229,,1125-00\r\n"
        "4073,01,1124579519,GARZA - ESMERALDA ,P,21-OCT-25,21-OCT-25,21-OCT-25,2738 W DAVIS ST #106, B DA 75211,"
        "DA,75211,,1125-00\r\n";
    const char *names[4] = {"Mail-Ballot-Returns-Report_03.03.26.csv", "Election-Day-Website-Roster-1.csv",
                            "030326-ED-In-Person-Roster.csv", "Precincts 1000 -  1731.csv"};
    const char *data[4];
    wchar_t z1[MAX_PATH], tp[MAX_PATH];
    const wchar_t *paths[1];
    EeVoterTable t, t2;
    EeRosterLoadInfo info, info2;
    wchar_t err[256];
    char *text = NULL;
    size_t text_len = 0;
    uint32_t *rows = NULL;
    uint32_t i;
    int rc = 1;

    data[0] = mail;
    data[1] = website;
    data[2] = ed26;
    data[3] = pct;
    GetTempPathW(MAX_PATH, z1);
    StringCchCopyW(tp, MAX_PATH, z1);
    StringCchCatW(z1, MAX_PATH, L"ee_dallas.zip");
    StringCchCatW(tp, MAX_PATH, L"ee_dallas_rt.tsv");
    EeVoterTable_Init(&t);
    EeVoterTable_Init(&t2);
    ZeroMemory(&info, sizeof(info));
    ZeroMemory(&info2, sizeof(info2));
    if (!hart_write_zip(z1, names, data, 4))
    {
        wprintf(L"dallas: could not write the ZIP\n");
        goto done;
    }
    paths[0] = z1;
    if (EeRoster_LoadFiles(paths, 1, &t, &info, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"dallas: load failed: %s\n", err);
        goto done;
    }
    if (t.row_count != 7 || info.method_rows[EE_VM_MAIL] != 3 || info.method_rows[EE_VM_EARLY] != 2 ||
        info.method_rows[EE_VM_ELECTION_DAY] != 2 || info.method_rows[EE_VM_NONE] != 0 ||
        info.vuids_missing != 1 || info.rows_no_date != 0 || info.skipped_sheets != 0)
    {
        wprintf(L"dallas: rows %u mail %u ev %u ed %u none %u missing %u nodate %u skipped %u\n", t.row_count,
                info.method_rows[EE_VM_MAIL], info.method_rows[EE_VM_EARLY], info.method_rows[EE_VM_ELECTION_DAY],
                info.method_rows[EE_VM_NONE], info.vuids_missing, info.rows_no_date, info.skipped_sheets);
        goto done;
    }
    if (!rt_expect(&t, L"LOSSON", L"DAVID", L"VUID", L"1205497227") ||
        !rt_expect(&t, L"LOSSON", L"DAVID", L"County Voter ID", L"4144412") ||
        !rt_expect(&t, L"LOSSON", L"DAVID", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"LOSSON", L"DAVID", L"Date Voted", L"02/17/2026") ||
        !rt_expect(&t, L"LOSSON", L"DAVID", L"Date Printed", L"2026-01-16") ||
        !rt_expect(&t, L"LOSSON", L"DAVID", L"Party", L"REP") ||
        !rt_expect(&t, L"SHEVELL", L"MONICA", L"VUID", L"") ||
        !rt_expect(&t, L"SHEVELL", L"MONICA", L"Date Voted", L"02/21/2026") ||
        !rt_expect(&t, L"BRIDGEMAN", L"TINA", L"VUID", L"2184048127") ||
        !rt_expect(&t, L"BRIDGEMAN", L"TINA", L"Voting Method", L"Election Day In-Person") ||
        !rt_expect(&t, L"BRIDGEMAN", L"TINA", L"Date Voted", L"11/04/2025") ||
        !rt_expect(&t, L"BRIDGEMAN", L"TINA", L"Party", L"") ||
        !rt_expect(&t, L"TOMLINSON", L"LINDA", L"Middle Name", L"DALE") ||
        !rt_expect(&t, L"TOMLINSON", L"LINDA", L"VUID", L"1000118423") ||
        !rt_expect(&t, L"TOMLINSON", L"LINDA", L"Voting Method", L"Election Day In-Person") ||
        !rt_expect(&t, L"TOMLINSON", L"LINDA", L"Date Voted", L"03/03/2026") ||
        !rt_expect(&t, L"TOMLINSON", L"LINDA", L"Party", L"REP") ||
        !rt_expect(&t, L"PUGH-MAXWELL", L"SHARLET", L"Middle Name", L"DENISE") ||
        !rt_expect(&t, L"PUGH-MAXWELL", L"SHARLET", L"VUID", L"1078471293") ||
        !rt_expect(&t, L"PUGH-MAXWELL", L"SHARLET", L"Voting Method", L"Early Vote In-Person") ||
        !rt_expect(&t, L"PUGH-MAXWELL", L"SHARLET", L"Date Voted", L"10/27/2025") ||
        !rt_expect(&t, L"PUGH-MAXWELL", L"SHARLET", L"Vote Type", L"P") ||
        !rt_expect(&t, L"PUGH-MAXWELL", L"SHARLET", L"Source File", L"Precincts 1000 -  1731.csv") ||
        !rt_expect(&t, L"BARBARA", L"DAVID", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"BARBARA", L"DAVID", L"Date Voted", L"10/21/2025") ||
        !rt_expect(&t, L"GARZA", L"ESMERALDA", L"Voting Method", L"Early Vote In-Person") ||
        !rt_expect(&t, L"GARZA", L"ESMERALDA", L"Party", L""))
    {
        goto done;
    }

    /* Round trip: TSV export, reload, every cell equal. */
    rows = (uint32_t *)malloc(t.row_count * sizeof(uint32_t));
    for (i = 0; rows != NULL && i < t.row_count; i++)
        rows[i] = i;
    if (rows == NULL ||
        !EeVoterTable_FormatDelimitedUtf8(&t, rows, t.row_count, FALSE, '\t', TRUE, &text, &text_len) ||
        !cvr_write_bytes(tp, text, text_len))
    {
        wprintf(L"dallas: export failed\n");
        goto done;
    }
    paths[0] = tp;
    if (EeRoster_LoadFiles(paths, 1, &t2, &info2, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok ||
        t2.row_count != t.row_count || t2.column_count != t.column_count)
    {
        wprintf(L"dallas: reload failed (%s) %u x %u\n", err, t2.row_count, t2.column_count);
        goto done;
    }
    {
        uint32_t r, c;
        for (r = 0; r < t.row_count; r++)
        {
            for (c = 0; c < t.column_count; c++)
            {
                wchar_t a[256], b[256];
                EeVoterTable_GetViewCellW(&t, r, c, a, ARRAYSIZE(a));
                EeVoterTable_GetViewCellW(&t2, r, c, b, ARRAYSIZE(b));
                if (wcscmp(a, b) != 0)
                {
                    wprintf(L"dallas: reload row %u [%s] '%s' vs '%s'\n", r, t.column_titles[c], b, a);
                    goto done;
                }
            }
        }
    }
    rc = 0;
    wprintf(L"dallas ok\n");
done:
    free(text);
    free(rows);
    EeRoster_FreeInfo(&info);
    EeRoster_FreeInfo(&info2);
    EeVoterTable_Clear(&t);
    EeVoterTable_Clear(&t2);
    DeleteFileW(z1);
    DeleteFileW(tp);
    if (rc != 0)
    {
        wprintf(L"dallas test failed\n");
    }
    return rc;
}

/* One text line of a PDF roster page: a run centered at @p cx (a 600-unit monospaced
 * font at 10 pt: 6 pt per character). */
static BOOL proster_text(TBuf *b, double cx, double y, const char *s)
{
    double x = cx - 3.0 * (double)strlen(s);
    return s[0] == '\0' || tb_printf(b, "BT /F1 10 Tf 1 0 0 1 %.2f %.2f Tm (%s) Tj ET\n", x, y, s);
}

/* Write a PDF (classic xref table, uncompressed content) whose pages have the given
 * content streams; font F1 is a TrueType font with /Widths (all 600), F2 one with a width
 * for the space only (as Gregg's). */
static BOOL proster_write(const wchar_t *path, TBuf *pages, int npages)
{
    TBuf b = {0};
    long offs[16];
    int i, nobj;
    BOOL ok;
    FILE *fp = NULL;
    long xref;
    nobj = 4 + npages * 2; /* 1 catalog, 2 pages, 3-4 fonts, then page + content per page */
    if (nobj + 1 > (int)ARRAYSIZE(offs))
    {
        return FALSE;
    }
    ok = tb_printf(&b, "%%PDF-1.4\n");
#define POBJ(n) (offs[n] = (long)b.len, ok = ok && tb_printf(&b, "%d 0 obj\n", n))
    POBJ(1);
    ok = ok && tb_printf(&b, "<< /Type /Catalog /Pages 2 0 R >>\nendobj\n");
    POBJ(2);
    ok = ok && tb_printf(&b, "<< /Type /Pages /Count %d /Kids [", npages);
    for (i = 0; i < npages; i++)
    {
        ok = ok && tb_printf(&b, " %d 0 R", 5 + i * 2);
    }
    ok = ok && tb_printf(&b, " ] >>\nendobj\n");
    POBJ(3);
    ok = ok && tb_printf(&b, "<< /Type /Font /Subtype /TrueType /BaseFont /Courier /FirstChar 32 /LastChar 126 "
                             "/Encoding /WinAnsiEncoding /Widths [");
    for (i = 32; i <= 126; i++)
    {
        ok = ok && tb_printf(&b, " 600");
    }
    ok = ok && tb_printf(&b, " ] >>\nendobj\n");
    POBJ(4);
    ok = ok && tb_printf(&b, "<< /Type /Font /Subtype /TrueType /BaseFont /MicrosoftSansSerif /FirstChar 32 "
                             "/LastChar 32 /Encoding /WinAnsiEncoding /Widths [ 266 ] >>\nendobj\n");
    for (i = 0; i < npages && ok; i++)
    {
        POBJ(5 + i * 2);
        ok = ok && tb_printf(&b, "<< /Type /Page /Parent 2 0 R /MediaBox [ 0 0 612 792 ] /Contents %d 0 R "
                                 "/Resources << /Font << /F1 3 0 R /F2 4 0 R >> >> >>\nendobj\n", 6 + i * 2);
        POBJ(6 + i * 2);
        ok = ok && tb_printf(&b, "<< /Length %u >>\nstream\n", (unsigned)pages[i].len) &&
             tb_add(&b, pages[i].p, pages[i].len) && tb_printf(&b, "\nendstream\nendobj\n");
    }
    xref = (long)b.len;
    ok = ok && tb_printf(&b, "xref\n0 %d\n0000000000 65535 f \n", nobj + 1);
    for (i = 1; i <= nobj && ok; i++)
    {
        ok = tb_printf(&b, "%010ld 00000 n \n", offs[i]);
    }
    ok = ok && tb_printf(&b, "trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%ld\n%%%%EOF\n", nobj + 1, xref);
#undef POBJ
    ok = ok && _wfopen_s(&fp, path, L"wb") == 0 && fp != NULL && fwrite(b.p, 1, b.len, fp) == b.len;
    if (fp != NULL)
    {
        fclose(fp);
    }
    free(b.p);
    return ok;
}

/* PDF rosters (tag: pdfroster): a Bexar-style mail list printed to PDF from Excel --
 * cells centered under their headers, a title line above the header, a second page with
 * no header row and a "Page 2 of 2" footer, a name suffix column, a blank middle name --
 * a Bell-style roster (a short name, left-aligned under a centered NAME title, nearer the
 * Voter ID title) and a PDF with no roster table (listed as not readable). */
static int test_pdf_roster(void)
{
    static const double k_cx[7] = {70, 150, 215, 270, 360, 450, 525};
    static const char *k_head[7] = {"VUID", "Last Name", "Suffix", "First Name", "Middle Name",
                                    "Ballot Received Date", "Precinct"};
    static const char *k_rows[4][7] = {
        {"1064047867", "ABNEY", "", "BRENDA", "JEAN", "10/5/2026", "P 3079"},
        {"1068064818", "ALFARO", "SR", "JOSE", "ANTONIO", "10/5/2026", "P 4017"},
        {"1182074030", "ADAMIUK", "", "JOAO", "", "10/5/2026", "S 3089.01"},
        {"2166120393", "ALEMAN REYES", "", "DAVID", "MANUEL", "10/6/2026", "S 3072.01"}};
    TBuf pages[2] = {{0}, {0}};
    TBuf other = {0};
    TBuf bell = {0};
    wchar_t p1[MAX_PATH], p2[MAX_PATH], p3[MAX_PATH];
    const wchar_t *paths[3];
    EeVoterTable t;
    EeRosterLoadInfo info;
    wchar_t err[256];
    BOOL ok = TRUE;
    int r, c;
    int rc = 1;

    ok = proster_text(&pages[0], 300, 770, "Bexar County Mail Ballots Received");
    for (c = 0; c < 7 && ok; c++)
    {
        ok = proster_text(&pages[0], k_cx[c], 740, k_head[c]);
    }
    for (r = 0; r < 3 && ok; r++)
    {
        for (c = 0; c < 7 && ok; c++)
        {
            ok = proster_text(&pages[0], k_cx[c], 720 - 14 * r, k_rows[r][c]);
        }
    }
    for (c = 0; c < 7 && ok; c++)
    {
        ok = proster_text(&pages[1], k_cx[c], 740, k_rows[3][c]);
    }
    ok = ok && proster_text(&pages[1], 300, 40, "Page 2 of 2");
    ok = ok && proster_text(&other, 300, 700, "Poll List for Limited Ballot Voters");
    /* Bell: names left-aligned under a centered "NAME"; a short one lies nearer the
     * Voter ID title but belongs to the Name column. */
    ok = ok && tb_printf(&bell, "BT /F1 10 Tf 1 0 0 1 38 740 Tm (SOS_VOTERID) Tj ET\n"
                                "BT /F1 10 Tf 1 0 0 1 233 740 Tm (NAME) Tj ET\n"
                                "BT /F1 10 Tf 1 0 0 1 391 740 Tm (PRECINCT) Tj ET\n"
                                "BT /F1 10 Tf 1 0 0 1 477 740 Tm (ACTIVITYDATE) Tj ET\n"
                                "BT /F1 10 Tf 1 0 0 1 42 724 Tm (2119903329) Tj ET\n"
                                "BT /F1 10 Tf 1 0 0 1 123 724 Tm (LEE, AL) Tj ET\n"
                                "BT /F1 10 Tf 1 0 0 1 406 724 Tm (105) Tj ET\n"
                                "BT /F1 10 Tf 1 0 0 1 485 724 Tm (19-OCT-26) Tj ET\n");
    GetTempPathW(MAX_PATH, p1);
    StringCchCopyW(p2, MAX_PATH, p1);
    StringCchCatW(p1, MAX_PATH, L"G26_ABBM_Recvd_10052026.pdf");
    StringCchCopyW(p3, MAX_PATH, p2);
    StringCchCatW(p2, MAX_PATH, L"10.22.2025 Limited Ballot.pdf");
    StringCchCatW(p3, MAX_PATH, L"G26_20261019_EV.pdf");
    EeVoterTable_Init(&t);
    ZeroMemory(&info, sizeof(info));
    if (!ok || !proster_write(p1, pages, 2) || !proster_write(p2, &other, 1) || !proster_write(p3, &bell, 1))
    {
        wprintf(L"pdfroster: could not write the PDFs\n");
        goto done;
    }
    paths[0] = p1;
    paths[1] = p2;
    paths[2] = p3;
    if (EeRoster_LoadFiles(paths, 3, &t, &info, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"pdfroster: load failed: %s\n", err);
        goto done;
    }
    if (t.row_count != 5 || info.method_rows[EE_VM_MAIL] != 4 || info.unsupported_files != 1 ||
        info.rows_non_voter != 0 || info.rows_no_date != 0 || info.files_read != 2)
    {
        wprintf(L"pdfroster: rows %u mail %u unsupported %u nonvoter %u nodate %u files %u\n", t.row_count,
                info.method_rows[EE_VM_MAIL], info.unsupported_files, info.rows_non_voter, info.rows_no_date,
                info.files_read);
        goto done;
    }
    if (!rt_expect(&t, L"ABNEY", L"BRENDA", L"VUID", L"1064047867") ||
        !rt_expect(&t, L"ABNEY", L"BRENDA", L"Middle Name", L"JEAN") ||
        !rt_expect(&t, L"ABNEY", L"BRENDA", L"Name Suffix", L"") ||
        !rt_expect(&t, L"ABNEY", L"BRENDA", L"Date Voted", L"10/05/2026") ||
        !rt_expect(&t, L"ABNEY", L"BRENDA", L"Precinct", L"P 3079") ||
        !rt_expect(&t, L"ALFARO", L"JOSE", L"Name Suffix", L"SR") ||
        !rt_expect(&t, L"ALFARO", L"JOSE", L"Middle Name", L"ANTONIO") ||
        !rt_expect(&t, L"ADAMIUK", L"JOAO", L"Middle Name", L"") ||
        !rt_expect(&t, L"ADAMIUK", L"JOAO", L"Precinct", L"S 3089.01") ||
        !rt_expect(&t, L"ALEMAN REYES", L"DAVID", L"Date Voted", L"10/06/2026") ||
        !rt_expect(&t, L"ALEMAN REYES", L"DAVID", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"ALEMAN REYES", L"DAVID", L"Source File", L"G26_ABBM_Recvd_10052026.pdf") ||
        !rt_expect(&t, L"LEE", L"AL", L"VUID", L"2119903329") ||
        !rt_expect(&t, L"LEE", L"AL", L"Precinct", L"105") ||
        !rt_expect(&t, L"LEE", L"AL", L"Voting Method", L"Early Vote In-Person"))
    {
        goto done;
    }
    /* Only an unreadable PDF: the error names it and says why. */
    {
        wchar_t err2[512] = L"";
        EeVoterTable t3;
        EeVoterTable_Init(&t3);
        paths[0] = p2;
        if (EeRoster_LoadFiles(paths, 1, &t3, NULL, NULL, NULL, NULL, err2, ARRAYSIZE(err2)) != EeLoadStatus_Error ||
            wcsstr(err2, L"10.22.2025 Limited Ballot.pdf") == NULL || wcsstr(err2, L"printed from a spreadsheet") == NULL)
        {
            wprintf(L"pdfroster: unreadable-PDF message: %s\n", err2);
            EeVoterTable_Clear(&t3);
            goto done;
        }
        EeVoterTable_Clear(&t3);
    }
    rc = 0;
    wprintf(L"pdfroster ok\n");
done:
    free(pages[0].p);
    free(pages[1].p);
    free(other.p);
    free(bell.p);
    EeRoster_FreeInfo(&info);
    EeVoterTable_Clear(&t);
    DeleteFileW(p1);
    DeleteFileW(p2);
    DeleteFileW(p3);
    if (rc != 0)
    {
        wprintf(L"pdfroster test failed\n");
    }
    return rc;
}

/* Set a file's last-write time to noon UTC of the given day. */
static BOOL set_write_day(const wchar_t *path, WORD y, WORD m, WORD d)
{
    SYSTEMTIME st = {0};
    FILETIME ft;
    HANDLE h;
    BOOL ok;
    st.wYear = y;
    st.wMonth = m;
    st.wDay = d;
    st.wHour = 12;
    if (!SystemTimeToFileTime(&st, &ft))
    {
        return FALSE;
    }
    h = CreateFileW(path, FILE_WRITE_ATTRIBUTES, FILE_SHARE_READ, NULL, OPEN_EXISTING, 0, NULL);
    if (h == INVALID_HANDLE_VALUE)
    {
        return FALSE;
    }
    ok = SetFileTime(h, NULL, NULL, &ft);
    CloseHandle(h);
    return ok;
}

/* PDF roster pieces (tag: pdfpieces; needs src\pdf_reader.c): column titles drawn in two
 * pieces, one of them in its cell's clip and the other not ("V" + "UID", "PC" + "T":
 * Guadalupe from October 27, 2026); a row drawn after a one-glyph font was selected between
 * q and Q, whose widths must come from the font restored by Q (Gregg's October 27 page 32);
 * and a file name whose year is after the file was written (Bexar's
 * "EV_VoterCheckins_10272028.pdf"): Date Voted is that day in the year written, and noted --
 * but not when the file was written later than that year. */
static int test_pdf_pieces(void)
{
    TBuf page = {0};
    wchar_t p1[MAX_PATH];
    const wchar_t *paths[1];
    EeVoterTable t;
    EeRosterLoadInfo info;
    wchar_t err[256];
    int pass;
    int rc = 1;

    BOOL ok = tb_printf(&page, "BT /F1 10 Tf 1 0 0 1 40 740 Tm (NAME) Tj ET\n"
                               "q 200 738 24 10 re W n BT /F1 10 Tf 1 0 0 1 200 740 Tm (V) Tj ET Q\n"
                               "BT /F1 10 Tf 1 0 0 1 206 740 Tm (UID) Tj ET\n"
                               "BT /F1 10 Tf 1 0 0 1 300 740 Tm (PC) Tj ET\n"
                               "q 300 738 18 10 re W n BT /F1 10 Tf 1 0 0 1 312 740 Tm (T) Tj ET Q\n"
                               "BT /F1 10 Tf 1 0 0 1 40 725 Tm (SMITH, ANNA) Tj ET\n"
                               "BT /F1 10 Tf 1 0 0 1 200 725 Tm [(1064047867) -4000 (105)] TJ ET\n"
                               "BT /F1 10 Tf 1 0 0 1 40 711 Tm (JONES, BOB) Tj ET\n"
                               "q 280 709 0.12 12 re W n BT /F2 11 Tf 1 0 0 1 280 711 Tm ( ) Tj ET Q\n"
                               "BT 1 0 0 1 200 711 Tm [(2166120393) -4000 (212)] TJ ET\n");
    GetTempPathW(MAX_PATH, p1);
    StringCchCatW(p1, MAX_PATH, L"G26_EV_VoterCheckins_10272028.pdf");
    EeVoterTable_Init(&t);
    ZeroMemory(&info, sizeof(info));
    if (!ok || !proster_write(p1, &page, 1))
    {
        wprintf(L"pdfpieces: could not write the PDF\n");
        goto done;
    }
    /* The reader: "212" lies at x 300 (the 600-unit widths of F1, restored by Q), not at
     * 244 (F2's zero widths, 11 pt). */
    {
        EePdf *pdf = NULL;
        EePdfPageText pt;
        uint32_t i;
        float x = -1.0f;
        EePdf_PageTextInit(&pt);
        pt.split_gaps = 1;
        if (EePdf_Open(p1, &pdf, NULL, 0) && EePdf_ExtractPageText(pdf, 0, &pt))
        {
            for (i = 0; i < pt.nruns; i++)
            {
                if (pt.runs[i].text_len == 3 && memcmp(pt.text + pt.runs[i].text_off, "212", 3) == 0)
                {
                    x = pt.runs[i].x;
                }
            }
        }
        EePdf_PageTextFree(&pt);
        EePdf_Close(pdf);
        if (x < 299.5f || x > 300.5f)
        {
            wprintf(L"pdfpieces: \"212\" at x %.1f, not 300 (font not restored on Q)\n", x);
            goto done;
        }
    }
    paths[0] = p1;
    for (pass = 0; pass < 2; pass++)
    {
        BOOL fixed = (pass == 0);
        if (!set_write_day(p1, fixed ? 2026 : 2029, fixed ? 10 : 1, fixed ? 28 : 5))
        {
            wprintf(L"pdfpieces: could not set the file time\n");
            goto done;
        }
        EeRoster_FreeInfo(&info);
        EeVoterTable_Clear(&t);
        EeVoterTable_Init(&t);
        if (EeRoster_LoadFiles(paths, 1, &t, &info, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok)
        {
            wprintf(L"pdfpieces: load failed: %s\n", err);
            goto done;
        }
        if (t.row_count != 2 || info.rows_non_voter != 0 || info.rows_no_date != 0)
        {
            wprintf(L"pdfpieces: rows %u nonvoter %u nodate %u\n", t.row_count, info.rows_non_voter,
                    info.rows_no_date);
            goto done;
        }
        if (!rt_expect(&t, L"SMITH", L"ANNA", L"VUID", L"1064047867") ||
            !rt_expect(&t, L"SMITH", L"ANNA", L"Precinct", L"105") ||
            !rt_expect(&t, L"SMITH", L"ANNA", L"Voting Method", L"Early Vote In-Person") ||
            !rt_expect(&t, L"JONES", L"BOB", L"VUID", L"2166120393") ||
            !rt_expect(&t, L"JONES", L"BOB", L"Precinct", L"212") ||
            !rt_expect(&t, L"JONES", L"BOB", L"Date Voted", fixed ? L"10/27/2026" : L"10/27/2028"))
        {
            goto done;
        }
        if ((info.note != NULL && wcsstr(info.note, L"after the file was written") != NULL &&
             wcsstr(info.note, L"G26_EV_VoterCheckins_10272028.pdf") != NULL) != fixed)
        {
            wprintf(L"pdfpieces: note: %s\n", info.note ? info.note : L"(none)");
            goto done;
        }
    }
    rc = 0;
    wprintf(L"pdfpieces ok\n");
done:
    free(page.p);
    EeRoster_FreeInfo(&info);
    EeVoterTable_Clear(&t);
    DeleteFileW(p1);
    if (rc != 0)
    {
        wprintf(L"pdfpieces test failed\n");
    }
    return rc;
}

/* One left-aligned text run of a form page (font F1, 10 pt, 6 pt per character). */
static BOOL lform_text(TBuf *b, double x, double y, const char *s)
{
    return tb_printf(b, "BT /F1 10 Tf 1 0 0 1 %.2f %.2f Tm (%s) Tj ET\n", x, y, s);
}

/* The title block and column titles of SOS form 5-38; the election date "3/3/2026" is
 * drawn in pieces, as Print To PDF sometimes does. */
static BOOL lform_titles(TBuf *b)
{
    return lform_text(b, 36, 770, "5-38") && lform_text(b, 110, 730, "POLL LIST FOR VOTERS") &&
           lform_text(b, 103, 716, "VOTING LIMITED BALLOT") && lform_text(b, 97, 702, "BY PERSONAL APPEARANCE") &&
           lform_text(b, 306, 730, "Date of Election") && lform_text(b, 302, 716, "3") &&
           lform_text(b, 308, 716, "/3") && lform_text(b, 320, 716, "/202") && lform_text(b, 344, 716, "6") &&
           lform_text(b, 415, 716, "TRAVIS COUNTY") &&
           lform_text(b, 349, 690, "Information on Person Assisting Voter") && lform_text(b, 36, 600, "No.") &&
           lform_text(b, 148, 601, "Name of Voter") && lform_text(b, 360, 602, "Name  Address") &&
           lform_text(b, 36, 588, "(Num)") && lform_text(b, 136, 588, "(Nombre del Votante)") &&
           lform_text(b, 357, 588, "(Nombre)  (Direccion)") && lform_text(b, 470, 60, "Completed Set") &&
           lform_text(b, 430, 48, "No. _____ of _____ Pages");
}

/* Limited Ballot poll lists printed to PDF (tag: limitedpdf; needs src\pdf_reader.c):
 * Travis County's SOS form 5-38 -- names as separate fields (a two-word first name, a
 * two-word surname, an empty middle name with "BABIN Jr" in the last-name field, a
 * surname drawn in two pieces) or as one run ("..., JR"), a row number that is a symbol
 * glyph, an assisting person, an unused numbered line, a second page; and, inside a ZIP,
 * a form whose file name has the wrong year (Date Voted blank, noted). */
static int test_limited_pdf(void)
{
    TBuf pages[2] = {{0}, {0}};
    TBuf third = {0};
    wchar_t dir[MAX_PATH], p1[MAX_PATH], p2[MAX_PATH], zp[MAX_PATH], tp[MAX_PATH];
    const wchar_t *paths[2];
    EeVoterTable t, t2;
    EeRosterLoadInfo info, info2;
    wchar_t err[256];
    mz_zip_archive zip;
    void *zbuf = NULL;
    size_t zsize = 0;
    unsigned char *pdf2 = NULL;
    long pdf2_len = 0;
    FILE *fp = NULL;
    char *text = NULL;
    size_t text_len = 0;
    uint32_t *rows = NULL;
    uint32_t i;
    BOOL ok;
    int rc = 1;

    ok = lform_titles(&pages[0]) && lform_text(&pages[0], 36, 570, "1") &&
         lform_text(&pages[0], 73, 569, "AUDREY KATE") && lform_text(&pages[0], 139, 569, " ") &&
         lform_text(&pages[0], 145, 569, "KATE") && lform_text(&pages[0], 169, 569, " ") &&
         lform_text(&pages[0], 175, 569, "MCCA") && lform_text(&pages[0], 199, 569, "FFITY") &&
         lform_text(&pages[0], 36, 554, "\\225") && lform_text(&pages[0], 73, 553, "ZYANYA") &&
         lform_text(&pages[0], 109, 553, " ") && lform_text(&pages[0], 115, 553, "NEFERTITI") &&
         lform_text(&pages[0], 169, 553, " ") && lform_text(&pages[0], 175, 553, "PEREYRA REYES") &&
         lform_text(&pages[0], 36, 538, "3") && lform_text(&pages[0], 73, 537, "PATRICK") &&
         lform_text(&pages[0], 115, 537, " ") && lform_text(&pages[0], 121, 537, " ") &&
         lform_text(&pages[0], 127, 537, "BABIN Jr") && lform_text(&pages[0], 36, 522, "4") &&
         lform_text(&pages[0], 73, 521, "RONNEY JAMES GONZALES JR") && lform_text(&pages[0], 36, 506, "5") &&
         lform_text(&pages[0], 73, 505, "JACK LEE THOMPSON, JR") && lform_text(&pages[0], 36, 490, "6") &&
         lform_text(&pages[0], 73, 489, "LUCIA CONCHAS") && lform_text(&pages[0], 310, 489, "MARIA CONCHAS") &&
         lform_text(&pages[0], 420, 489, "100 MAIN ST AUSTIN TX") && lform_text(&pages[0], 36, 474, "7");
    ok = ok && lform_titles(&pages[1]) && lform_text(&pages[1], 36, 570, "1") &&
         lform_text(&pages[1], 73, 569, "DAVID LOUIS HARPER");
    ok = ok && lform_titles(&third) && lform_text(&third, 36, 570, "1") &&
         lform_text(&third, 73, 569, "ANNA MARIE SMITH");
    GetTempPathW(MAX_PATH, dir);
    StringCchPrintfW(p1, MAX_PATH, L"%s02.26.2026 Limited Ballot.pdf", dir);
    StringCchPrintfW(p2, MAX_PATH, L"%s02.26.2027 Limited Ballot.pdf", dir);
    StringCchPrintfW(zp, MAX_PATH, L"%sP26_Limited_Rosters.zip", dir);
    StringCchPrintfW(tp, MAX_PATH, L"%slimited_roundtrip.tsv", dir);
    EeVoterTable_Init(&t);
    EeVoterTable_Init(&t2);
    ZeroMemory(&info, sizeof(info));
    ZeroMemory(&info2, sizeof(info2));
    mz_zip_zero_struct(&zip);
    /* The misdated form goes into a ZIP (read from memory). */
    ok = ok && proster_write(p1, pages, 2) && proster_write(p2, &third, 1) && _wfopen_s(&fp, p2, L"rb") == 0 &&
         fp != NULL;
    if (ok)
    {
        fseek(fp, 0, SEEK_END);
        pdf2_len = ftell(fp);
        fseek(fp, 0, SEEK_SET);
        pdf2 = (unsigned char *)malloc((size_t)pdf2_len);
        ok = pdf2 != NULL && fread(pdf2, 1, (size_t)pdf2_len, fp) == (size_t)pdf2_len;
    }
    if (fp != NULL)
    {
        fclose(fp);
    }
    DeleteFileW(p2);
    ok = ok && mz_zip_writer_init_heap(&zip, 0, 0) &&
         mz_zip_writer_add_mem(&zip, "02.26.2027 Limited Ballot.pdf", pdf2, (size_t)pdf2_len, MZ_DEFAULT_COMPRESSION) &&
         mz_zip_writer_finalize_heap_archive(&zip, &zbuf, &zsize) && cvr_write_bytes(zp, zbuf, zsize);
    mz_zip_writer_end(&zip);
    if (!ok)
    {
        wprintf(L"limitedpdf: could not write the PDFs\n");
        goto done;
    }
    paths[0] = p1;
    paths[1] = zp;
    if (EeRoster_LoadFiles(paths, 2, &t, &info, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"limitedpdf: load failed: %s\n", err);
        goto done;
    }
    if (t.row_count != 8 || info.method_rows[EE_VM_LIMITED] != 8 || info.rows_non_voter != 0 ||
        info.vuids_missing != 0 || info.unsupported_files != 0 || info.rows_no_date != 1 || info.files_read != 2)
    {
        wprintf(L"limitedpdf: rows %u limited %u nonvoter %u blank %u unsupported %u nodate %u files %u\n",
                t.row_count, info.method_rows[EE_VM_LIMITED], info.rows_non_voter, info.vuids_missing,
                info.unsupported_files, info.rows_no_date, info.files_read);
        goto done;
    }
    if (!rt_expect(&t, L"MCCAFFITY", L"AUDREY", L"Middle Name", L"KATE KATE") ||
        !rt_expect(&t, L"MCCAFFITY", L"AUDREY", L"VUID", L"") ||
        !rt_expect(&t, L"MCCAFFITY", L"AUDREY", L"Precinct", L"") ||
        !rt_expect(&t, L"MCCAFFITY", L"AUDREY", L"Voting Method", L"Limited") ||
        !rt_expect(&t, L"MCCAFFITY", L"AUDREY", L"Date Voted", L"02/26/2026") ||
        !rt_expect(&t, L"PEREYRA REYES", L"ZYANYA", L"Middle Name", L"NEFERTITI") ||
        !rt_expect(&t, L"BABIN", L"PATRICK", L"Name Suffix", L"Jr") ||
        !rt_expect(&t, L"BABIN", L"PATRICK", L"Middle Name", L"") ||
        !rt_expect(&t, L"GONZALES", L"RONNEY", L"Name Suffix", L"JR") ||
        !rt_expect(&t, L"GONZALES", L"RONNEY", L"Middle Name", L"JAMES") ||
        !rt_expect(&t, L"THOMPSON", L"JACK", L"Name Suffix", L"JR") ||
        !rt_expect(&t, L"THOMPSON", L"JACK", L"Middle Name", L"LEE") ||
        !rt_expect(&t, L"CONCHAS", L"LUCIA", L"Assisting Person", L"MARIA CONCHAS") ||
        !rt_expect(&t, L"CONCHAS", L"LUCIA", L"Assisting Address", L"100 MAIN ST AUSTIN TX") ||
        !rt_expect(&t, L"HARPER", L"DAVID", L"Middle Name", L"LOUIS") ||
        !rt_expect(&t, L"HARPER", L"DAVID", L"Date Voted", L"02/26/2026") ||
        !rt_expect(&t, L"SMITH", L"ANNA", L"Date Voted", L"") ||
        !rt_expect(&t, L"SMITH", L"ANNA", L"Voting Method", L"Limited") ||
        !rt_expect(&t, L"SMITH", L"ANNA", L"Source File", L"02.26.2027 Limited Ballot.pdf"))
    {
        goto done;
    }
    if (info.note == NULL || wcsstr(info.note, L"form 5-38") == NULL ||
        wcsstr(info.note, L"not during early voting") == NULL ||
        wcsstr(info.note, L"02.26.2027 Limited Ballot.pdf") == NULL)
    {
        wprintf(L"limitedpdf: note: %s\n", info.note ? info.note : L"(none)");
        goto done;
    }

    /* Round trip: TSV export, reload, every cell equal. */
    rows = (uint32_t *)malloc(t.row_count * sizeof(uint32_t));
    for (i = 0; rows != NULL && i < t.row_count; i++)
        rows[i] = i;
    if (rows == NULL ||
        !EeVoterTable_FormatDelimitedUtf8(&t, rows, t.row_count, FALSE, '\t', TRUE, &text, &text_len) ||
        !cvr_write_bytes(tp, text, text_len))
    {
        wprintf(L"limitedpdf: export failed\n");
        goto done;
    }
    paths[0] = tp;
    if (EeRoster_LoadFiles(paths, 1, &t2, &info2, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok ||
        t2.row_count != t.row_count || t2.column_count != t.column_count)
    {
        wprintf(L"limitedpdf: reload failed (%s) %u x %u\n", err, t2.row_count, t2.column_count);
        goto done;
    }
    {
        uint32_t r, c;
        for (r = 0; r < t.row_count; r++)
        {
            for (c = 0; c < t.column_count; c++)
            {
                wchar_t a[256], b[256];
                EeVoterTable_GetViewCellW(&t, r, c, a, ARRAYSIZE(a));
                EeVoterTable_GetViewCellW(&t2, r, c, b, ARRAYSIZE(b));
                if (wcscmp(a, b) != 0)
                {
                    wprintf(L"limitedpdf: reload row %u [%s] '%s' vs '%s'\n", r, t.column_titles[c], b, a);
                    goto done;
                }
            }
        }
    }
    rc = 0;
    wprintf(L"limitedpdf ok\n");
done:
    free(text);
    free(rows);
    free(pdf2);
    mz_free(zbuf);
    free(pages[0].p);
    free(pages[1].p);
    free(third.p);
    EeRoster_FreeInfo(&info);
    EeRoster_FreeInfo(&info2);
    EeVoterTable_Clear(&t);
    EeVoterTable_Clear(&t2);
    DeleteFileW(p1);
    DeleteFileW(zp);
    DeleteFileW(tp);
    if (rc != 0)
    {
        wprintf(L"limitedpdf test failed\n");
    }
    return rc;
}

/* More county rosters (tag: counties), all as loose CSV files:
 * - Hidalgo: a check-in roster whose file name names no method -- "EV-..." / "ED-..." SITE
 *   values do -- with CERT (the VUID) and CHECK-IN dates; a mail (ABBM) list with
 *   RETURNDATE "11-FEB-20" and STATE_VOTER_ID; a VoterName list whose file name spells out
 *   the election date (not a voting date);
 * - Bexar: early voting files named only by election and date: the Texas election
 *   calendar makes 10-21-2024 early voting and 11-05-2024 Election Day;
 * - Brazoria: an "IN PERSON" file with a mail list's "Ballot Received Date" title (still in
 *   person), and a 2026 bilingual roster (title rows, a "(...)" translation row, the VUID
 *   and name columns swapped under their titles);
 * - Montgomery: one row per jurisdiction on the ballot (merged, Election_Name joined),
 *   "BBM Recvd Oct  9 2024  1:00PM" dates, CountyElectionPrecinct over Voting_Precinct;
 * - Galveston's "WARD  SHARON MARIE" (LAST, two spaces, FIRST MIDDLE) vs a Dallas sheet's
 *   "SANDRA  GLEDHILL" (an empty middle name);
 * - Williamson: Voting Method "AV" (mail) on a 10/13 ballot -- before early voting, which
 *   starts at most 17 days before Nov 3 -- and a row whose method cell is blank;
 * - Collin: a mail list that also lists a ballot not received yet ("-": skipped, noted), an
 *   early voting check-in sheet ("CertificateNumber" = the VUID, "VoteDate"), and the
 *   combined early + Election Day list, whose file name names no method: "VotedPhase"
 *   gives it, and VoteType "Provisional" still wins (made-up voters);
 * - Fort Bend: a 2024 mail list named "EV-BBM-10-21" (BBM wins over the earlier EV). */
static int test_county_rosters(void)
{
    static const struct
    {
        const wchar_t *name;
        const char *text;
    } k_files[] = {
        {L"G22_11042022_202211050805420981.csv",
         "ID,CERT,LASTNAME,FIRSTNAME,MIDDLENAME,SUFFIX,ADDRESS,CHECK-IN,PRECINCT,SITE,BALLOT STYLE\r\n"
         "281584,1053976901,AABERG,ALICE,FAY,,\"1423 CHARLENE ST, EDINBURG 78539\",10/27/2022 18:01,151.01,"
         "EV-Elections Annex Bldg.,BS 15\r\n"
         "371248,1054383330,ABAD,FIDEL,,JR,\"1112 HOUSTON WAY, SAN JUAN 78589\",11/8/2022 17:43,214.01,"
         "ED-San Juan Memorial Library,BS 5\r\n"},
        {L"P20_ABBM REPORT MARCH 3, 2020 (FEBRUARY 18, 2020) DEMOCRAT.csv",
         "LASTNAME,FIRSTNAME,MIDDLENAME,NAMESUFFIX,DELIVERY_ADDR1,DELIVERY_CITY,DELIVERY_STATE,DELIVERY_ZIP,"
         "IDNUMBER,PRECINCT,PRECSUB,BALLOTSTYLE,RETURNDATE,STATE_VOTER_ID\r\n"
         "ALANIZ,THEODORA,V,,11843 FM 1425,MERCEDES,TX,78570,10088363,1,1,DEM BS 1,11-FEB-20,1185895904\r\n"},
        {L"G25_ED Roster November 4, 2025 (Cumulative).csv",
         "VoterName,VoterAddress,VUID\r\n"
         "\"ABAD, MARILU L\",\"1402 FRANCES ST, PALMV, TX   78572\",1054878640\r\n"},
        {L"G24_November 5 2024 General Special and Charter Election - 10-21-2024 (CSV).csv",
         "VUID,Precinct,Name\r\n1071497081,3146,\"TORRES, LINDA MARIE\"\r\n"},
        {L"G24_November 5 2024 General Special and Charter Election - 11-05-2024 (CSV).csv",
         "VUID,Precinct,Name\r\n1071497075,3071,\"STOCKTON, THADDEUS CLARK\"\r\n"},
        {L"G23_2023-11-02-IN PERSON.csv",
         "Precinct,Ballot Style,VUID,Voter Name,Residence Address,Ballot Received Date\r\n"
         "1,,1015924817,\"ALLEN, DONNA SUE\",905 ROBINHOOD LANE ANGLETON TX 77515,2023-11-02\r\n"},
        {L"P26_2026-02-19-IN PERSON-DEM.csv",
         "Roster for Early Voting In Person,,,,\r\n"
         "For the Democrat - Joint Primary Election to be held on Tuesday March 3 2026,,,,\r\n"
         "Precinct Number*,VUID Number,Name of Early Voter,Residence Address,Date\r\n"
         "(Numero de Precinto),(Numero de VUID),(Nombre del Votante),(Direccion de Residencia),(Fecha)\r\n"
         "S 1.1,ADDIE BROWN AYRES,1016170716,501 CATALPA ST ANGLETON TX 77515,2/19/2026\r\n"
         "S 1.1,CAROL FORD WOODARD,1017132920,508 W MIMOSA ST ANGLETON TX 77515,2/19/2026\r\n"
         "S 1.1,CATHERINE WOODARD KEYS,1016062797,505 HOLLY ST ANGLETON TX 77515,2/19/2026\r\n"
         "S 1.1,DEBORAH OAKLEY VESPER,1016964660,235 E PHILLIPS RD ANGLETON TX 77515,2/19/2026\r\n"
         "S 1.1,DOLORES SALAZAR PEREZ,1017047261,404 S HANCOCK ST ANGLETON TX 77515,2/19/2026\r\n"},
        {L"GEN110524_10.09.2024.csv",
         "\"LastName\",\"FirstName\",\"MiddleName\",\"VUID\",\"Voting_Precinct\",\"Voted_Party\",\"DateVoted\","
         "\"VoteType\",\"Election_Name\",\"CountyElectionPrecinct\"\r\n"
         "\"DOBSON\",\"JOSEPH\",\"MATTHEW\",\"2223465307\",\"DH\",\" \",\"BBM Recvd Oct  9 2024  1:00PM\",\"A\","
         "\"The Woodlands Township\",\"17\"\r\n"
         "\"DOBSON\",\"JOSEPH\",\"MATTHEW\",\"2223465307\",\"17\",\" \",\"BBM Recvd Oct  9 2024  1:00PM\",\"A\","
         "\"Montgomery County\",\"17\"\r\n"},
        {L"NOV-3RD-2026-BALLOTS-RECEIVED-10.9.26.csv",
         "Selected - Election,Precinct Name,VUID,Name,Ballot Received Date,Status\r\n"
         "2026 NOVEMBER GENERAL ELECTION,Precinct 357,1033321102,WARD  SHARON MARIE,10/9/2026 5:00,Ballot Received\r\n"},
        {L"P26_030326-ED-In-Person-Roster.csv",
         "Name,State ID,Address,Polling Place,Date,Precinct,Split,Party\r\n"
         "SANDRA  GLEDHILL,1000118421,1 MAIN ST GARLAND TX 75043,V2713R,46084.6006944444,1716,01,REP\r\n"
         "LINDA DALE TOMLINSON,1000118423,1613 BLACKHAWK LN GARLAND TX 75043,V2713R,46084.6006944444,1716,01,REP\r\n"},
        {L"G26_absentee-returns-through-october-19-2026.csv",
         "VUID,LastName,FirstName,MiddleName,NameSuffix,BirthDate,Precinct,BallotStyle,MailDate,ReceivedDate,"
         "ReturnDate\r\n"
         "2143304890,ABDI,HERVE,,,1952-07-26,55.01,54G,2026-09-22,2026-10-07,2026-10-14\r\n"
         "1076679584,AARON,WILLIAM,F,III,1963-11-29,111.02,79G,2026-10-06,-,-\r\n"},
        {L"G26_early-voting-through-october-19-2026.csv",
         "VoterName,VoterAddress,CertificateNumber,Precinct,VoteDate,VotedBallotStyle1,VoteType,VotedPhase\r\n"
         "\"AALDERINK, RAFE AARON\",\"2448 BRYCEWOOD LN, PLANO, TX 75025\",1077076274,121,2026-10-19,25G,Regular,"
         "Early Voting\r\n"},
        {L"G26_voters-through-november-3-2026.csv",
         "VoterName,VoterAddress,CertificateNumber,Precinct,VoteDate,VotedBallotStyle1,VoteType,VotedPhase\r\n"
         "\"SAMPLE, ANNA EARLY\",\"1 MAIN ST, PLANO, TX 75025\",1099000001,121,2026-10-20,25G,Regular,"
         "Early Voting\r\n"
         "\"SAMPLE, BETH DAY\",\"2 MAIN ST, PLANO, TX 75025\",1099000002,121,2026-11-03,25G,Regular,"
         "Election Day\r\n"
         "\"SAMPLE, CARA PROV\",\"3 MAIN ST, PLANO, TX 75025\",1099000003,121,2026-11-03,25G,Provisional,"
         "Election Day\r\n"},
        {L"G24_EV-BBM-10-21.csv",
         "VUID,Name,Precinct\r\n"
         "1099000004,\"SAMPLE, DORA MAIL\",1001\r\n"},
        {L"G26_VoterTurnout_261013_202610131840074642.csv",
         "VUID,Name,Precinct,Election Name,Voting Method,Ballot Date\r\n"
         "1168600721,\"AARON,CHARLES SIDNEY\",393,2026 NOVEMBER 3 JOINT GENERAL AND SPECIAL ELECTION,AV,10/13/2026\r\n"
         "1178123347,\"HURT,SHANNA LIPPIATT\",146,,,9/28/2026\r\n"},
    };
    wchar_t dir[MAX_PATH];
    wchar_t paths_buf[ARRAYSIZE(k_files)][MAX_PATH];
    const wchar_t *paths[ARRAYSIZE(k_files)];
    EeVoterTable t;
    EeRosterLoadInfo info;
    wchar_t err[256];
    int i;
    int rc = 1;

    GetTempPathW(MAX_PATH, dir);
    for (i = 0; i < (int)ARRAYSIZE(k_files); i++)
    {
        StringCchCopyW(paths_buf[i], MAX_PATH, dir);
        StringCchCatW(paths_buf[i], MAX_PATH, k_files[i].name);
        paths[i] = paths_buf[i];
        if (!cvr_write_bytes(paths_buf[i], k_files[i].text, strlen(k_files[i].text)))
        {
            wprintf(L"counties: could not write %s\n", k_files[i].name);
            goto cleanup;
        }
    }
    EeVoterTable_Init(&t);
    ZeroMemory(&info, sizeof(info));
    if (EeRoster_LoadFiles(paths, (int)ARRAYSIZE(k_files), &t, &info, NULL, NULL, NULL, err, ARRAYSIZE(err)) !=
        EeLoadStatus_Ok)
    {
        wprintf(L"counties: load failed: %s\n", err);
        goto done;
    }
    if (t.row_count != 24 || info.method_rows[EE_VM_NONE] != 0 || info.rows_non_voter != 0 ||
        info.vuids_duplicated != 0)
    {
        wprintf(L"counties: rows %u unknown %u nonvoter %u dup %u\n", t.row_count, info.method_rows[EE_VM_NONE],
                info.rows_non_voter, info.vuids_duplicated);
        goto done;
    }
    if (!rt_expect(&t, L"AABERG", L"ALICE", L"VUID", L"1053976901") ||
        !rt_expect(&t, L"AABERG", L"ALICE", L"Voting Method", L"Early Vote In-Person") ||
        !rt_expect(&t, L"AABERG", L"ALICE", L"Date Voted", L"10/27/2022") ||
        !rt_expect(&t, L"ABAD", L"FIDEL", L"Voting Method", L"Election Day In-Person") ||
        !rt_expect(&t, L"ABAD", L"FIDEL", L"Name Suffix", L"JR") ||
        !rt_expect(&t, L"ALANIZ", L"THEODORA", L"VUID", L"1185895904") ||
        !rt_expect(&t, L"ALANIZ", L"THEODORA", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"ALANIZ", L"THEODORA", L"Date Voted", L"02/11/2020") ||
        !rt_expect(&t, L"ALANIZ", L"THEODORA", L"Party", L"DEM") ||
        !rt_expect(&t, L"ABAD", L"MARILU", L"Voting Method", L"Election Day In-Person") ||
        !rt_expect(&t, L"ABAD", L"MARILU", L"Date Voted", L"") ||
        !rt_expect(&t, L"TORRES", L"LINDA", L"Voting Method", L"Early Vote In-Person") ||
        !rt_expect(&t, L"TORRES", L"LINDA", L"Date Voted", L"10/21/2024") ||
        !rt_expect(&t, L"STOCKTON", L"THADDEUS", L"Voting Method", L"Election Day In-Person") ||
        !rt_expect(&t, L"ALLEN", L"DONNA", L"Voting Method", L"Early Vote In-Person") ||
        !rt_expect(&t, L"ALLEN", L"DONNA", L"Date Voted", L"11/02/2023") ||
        !rt_expect(&t, L"AYRES", L"ADDIE", L"VUID", L"1016170716") ||
        !rt_expect(&t, L"AYRES", L"ADDIE", L"Middle Name", L"BROWN") ||
        !rt_expect(&t, L"AYRES", L"ADDIE", L"Voting Method", L"Early Vote In-Person") ||
        !rt_expect(&t, L"AYRES", L"ADDIE", L"Party", L"DEM") ||
        !rt_expect(&t, L"DOBSON", L"JOSEPH", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"DOBSON", L"JOSEPH", L"Date Voted", L"10/09/2024") ||
        !rt_expect(&t, L"DOBSON", L"JOSEPH", L"Precinct", L"17") ||
        !rt_expect(&t, L"DOBSON", L"JOSEPH", L"Election_Name", L"The Woodlands Township; Montgomery County") ||
        !rt_expect(&t, L"WARD", L"SHARON", L"Middle Name", L"MARIE") ||
        !rt_expect(&t, L"WARD", L"SHARON", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"GLEDHILL", L"SANDRA", L"VUID", L"1000118421") ||
        !rt_expect(&t, L"TOMLINSON", L"LINDA", L"Middle Name", L"DALE") ||
        !rt_expect(&t, L"AARON", L"CHARLES", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"AARON", L"CHARLES", L"Date Voted", L"10/13/2026") ||
        !rt_expect(&t, L"HURT", L"SHANNA", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"ABDI", L"HERVE", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"ABDI", L"HERVE", L"Date Voted", L"10/07/2026") ||
        !rt_expect(&t, L"AALDERINK", L"RAFE", L"VUID", L"1077076274") ||
        !rt_expect(&t, L"AALDERINK", L"RAFE", L"Voting Method", L"Early Vote In-Person") ||
        !rt_expect(&t, L"AALDERINK", L"RAFE", L"Date Voted", L"10/19/2026") ||
        !rt_expect(&t, L"SAMPLE", L"ANNA", L"Voting Method", L"Early Vote In-Person") ||
        !rt_expect(&t, L"SAMPLE", L"ANNA", L"Date Voted", L"10/20/2026") ||
        !rt_expect(&t, L"SAMPLE", L"BETH", L"Voting Method", L"Election Day In-Person") ||
        !rt_expect(&t, L"SAMPLE", L"BETH", L"Date Voted", L"11/03/2026") ||
        !rt_expect(&t, L"SAMPLE", L"CARA", L"Voting Method", L"Provisional") ||
        !rt_expect(&t, L"SAMPLE", L"DORA", L"Voting Method", L"Mail Ballot"))
    {
        goto done;
    }
    if (info.note == NULL || wcsstr(info.note, L"1 row merged") == NULL ||
        wcsstr(info.note, L"P26_2026-02-19-IN PERSON-DEM.csv") == NULL ||
        wcsstr(info.note, L"1 mail ballot listed as sent but not received yet") == NULL)
    {
        wprintf(L"counties: note: %s\n", info.note ? info.note : L"(none)");
        goto done;
    }
    rc = 0;
    wprintf(L"counties ok\n");
done:
    EeRoster_FreeInfo(&info);
    EeVoterTable_Clear(&t);
cleanup:
    for (i = 0; i < (int)ARRAYSIZE(k_files); i++)
    {
        DeleteFileW(paths_buf[i]);
    }
    if (rc != 0)
    {
        wprintf(L"counties test failed\n");
    }
    return rc;
}

/* Rosters of Texas counties 21-50 (tag: county50; needs src\pdf_reader.c). PDFs: a line
 * drawn as one TJ with the columns set apart by kerns, a check-in "Time" holding the date,
 * a title drawn in two touching pieces, a footer in two runs ("... 87.121" / "1 of 2"), a
 * second page whose title line precedes the rows (Randall, Gregg, Bowie); a page printed
 * rotated (Randall's mail roster); numbers right-aligned past left-aligned titles (Brazos);
 * an untitled row number left of the table (Potter); records wrapped onto a second line
 * with the row number on a line of its own (Wichita's absentee list). Text files: a stacked header with the
 * titles right of their data (Grayson), "MAIL" / "IN PERSON" under "VOTE METHOD" in a list
 * named "mail and in person" (Victoria), "M/D/YY" dates under "ballot returned" and a
 * "101926" file-name date (Tom Green), a weekday file name (Bastrop), "M.D.YY" and "Prct"
 * (Smith), a bare "Voter" name title with "Date Rec'd" (Bowie), Hunt's truncated
 * "voter_state_vot" title, and a spaced "2026 - 10 - 21" file-name date (Bexar). */
static int test_county50(void)
{
    static const struct
    {
        const wchar_t *name;
        const char *text;
    } k_text[] = {
        {L"October 20 2026 EV Check-in Report.csv",
         "Check-In Report Early Voting\r\n\r\n"
         ",,,,,,,,,,,,,Precinct\r\n,,,,,,,,,,Voter ID\r\n,,,,Voter Name\r\n"
         ",,,,,,,,,,,,,,,,,,,,Check-in Date,,,,,,,Phase\r\n,,,,,,,Voter Address\r\n\r\n"
         ",,\"GRAY, ANNA B\",,,\"1 MAIN ST, SHERMAN, TX\",,,1206590038,,,105,,,,,,,46315,,,,,,,,Early Voting\r\n"
         ",,\"GRAY, BEN C\",,,\"2 MAIN ST, SHERMAN, TX\",,,1205839982,,,109,,,,,,,46315,,,,,,,,Early Voting\r\n"
         ",,\"GRAY, CAL D\",,,\"3 MAIN ST, SHERMAN, TX\",,,1204735374,,,108,,,,,,,46315,,,,,,,,Early Voting\r\n"},
        {L"10-20-2026 mail and in person.csv",
         "VUID,NAME,CHECK-IN,PCT,VOTE METHOD\r\n"
         "1000265154,\"VICK,ANN\",10/7/2026,33,MAIL\r\n1000055552,\"VICK,BOB\",10/20/2026,18,IN PERSON\r\n"},
        {L"101926BallotsByMail.csv", "VUID,Last Name,First Name,ballot returned\r\n1129533079,TOMG,AMY,10/5/26\r\n"},
        {L"101926Roster.csv", "VUID,First,Last,Precinct\r\n2135074028,DAN,TOMG,358\r\n"},
        {L"Monday-October-19.csv", "Voter_ID,Voter_Name,Precinct\r\n1124783309,\"BAST, CARL\",S 1009.4\r\n"},
        {L"10.19.26 In Person Voter List.csv",
         "In Person Voter List - 10/19/2026\r\nNovember 3, 2026 General Election\r\n"
         "Voter id,Voter name,Prct\r\n1128449190,\"SMIT, DORA M\",100\r\n"},
        {L"BBM Received 10.16.2026.csv", "VUID,Voter,Date Rec'd\r\n1019481895,\"BOWI, ED\",10/16/2026\r\n"},
        {L"Vote History 10.20.26.csv",
         "election_name,voter_state_vot,voter_first_na,voter_last_n,checkin_tim\r\n"
         "2026 NOVEMBER J,1012439904,FAY,HUNT,10/19/2026 8:00\r\n"},
        {L"Early Vote Ballots - 2026 - 10 - 21 November 3, 2026 General Election.csv",
         "VUID,Last Name,First Name,Precinct\r\n1033445566,BEXA,GIL,1001\r\n"},
    };
    TBuf ev[2] = {{0}, {0}};
    TBuf rot = {0}, brz = {0}, pot = {0}, wch = {0};
    wchar_t dir[MAX_PATH];
    wchar_t pbuf[ARRAYSIZE(k_text) + 5][MAX_PATH];
    const wchar_t *paths[ARRAYSIZE(k_text) + 5];
    EeVoterTable t;
    EeRosterLoadInfo info;
    wchar_t err[256];
    int i, n = (int)ARRAYSIZE(k_text);
    BOOL ok;
    int rc = 1;

    /* Randall / Gregg: one TJ per line (6 pt per character); "MiddleNam" + "e" touch. */
    ok = tb_printf(&ev[0], "BT /F1 10 Tf 1 0 0 1 36 740 Tm [(No.)-2000(Precinct)-1000(State ID)-1000(Name)-12000(Time)]"
                           " TJ ET\n"
                           "BT /F1 10 Tf 1 0 0 1 400 740 Tm (PollingPlac) Tj ET BT /F1 10 Tf 1 0 0 1 466 740 Tm (e) Tj ET\n"
                           "BT /F1 10 Tf 1 0 0 1 36 724 Tm [(1)-2000(131)-4000(1025668955)-2000(RAND ANN BLACK)-1000"
                           "(10/19/2026 8:00)] TJ ET\n"
                           "BT /F1 10 Tf 1 0 0 1 400 724 Tm (Annex) Tj ET\n"
                           "BT /F1 10 Tf 1 0 0 1 36 30 Tm (Texas Election Code 87.121) Tj ET\n"
                           "BT /F1 10 Tf 1 0 0 1 500 30 Tm (1 of 2) Tj ET\n") &&
         tb_printf(&ev[1], "BT /F1 10 Tf 1 0 0 1 200 760 Tm (Daily Early Voting List) Tj ET\n"
                           "BT /F1 10 Tf 1 0 0 1 36 740 Tm [(2)-2000(332)-4000(1162550445)-2000(KURT CHASE RALS)-1000"
                           "(10/20/2026 9:15)] TJ ET\n");
    /* Randall's mail roster: every run reads bottom to top (rotated 90 degrees). */
    ok = ok && tb_printf(&rot, "BT /F1 10 Tf 0 1 -1 0 66 50 Tm (VUID) Tj ET BT /F1 10 Tf 0 1 -1 0 66 150 Tm (Name) Tj ET"
                               " BT /F1 10 Tf 0 1 -1 0 66 300 Tm (Ballot Received Date) Tj ET\n"
                               "BT /F1 10 Tf 0 1 -1 0 81 50 Tm (2192976532) Tj ET"
                               " BT /F1 10 Tf 0 1 -1 0 81 150 Tm (MORA, LARS) Tj ET"
                               " BT /F1 10 Tf 0 1 -1 0 81 320 Tm (9/24/2026) Tj ET\n");
    /* Brazos: "26" and the Voter ID right-aligned past their left-aligned titles. */
    ok = ok && tb_printf(&brz, "BT /F1 10 Tf 1 0 0 1 53 740 Tm (SELECTED ELECTION) Tj ET"
                               " BT /F1 10 Tf 1 0 0 1 228 740 Tm (Pct) Tj ET BT /F1 10 Tf 1 0 0 1 279 740 Tm (VUID) Tj ET"
                               " BT /F1 10 Tf 1 0 0 1 372 740 Tm (Voter Name) Tj ET\n"
                               "BT /F1 10 Tf 1 0 0 1 53 724 Tm (2026 GENERAL) Tj ET BT /F1 10 Tf 1 0 0 1 263 724 Tm (26) Tj ET"
                               " BT /F1 10 Tf 1 0 0 1 312 724 Tm (1130963684) Tj ET"
                               " BT /F1 10 Tf 1 0 0 1 380 724 Tm (BRAZ, CY) Tj ET\n");
    /* Potter: a row number left of the first title. */
    ok = ok && tb_printf(&pot, "BT /F1 10 Tf 1 0 0 1 80 740 Tm (VUID) Tj ET BT /F1 10 Tf 1 0 0 1 179 740 Tm (Name) Tj ET"
                               " BT /F1 10 Tf 1 0 0 1 433 740 Tm (Precinct) Tj ET"
                               " BT /F1 10 Tf 1 0 0 1 490 740 Tm (Ballot Status Date) Tj ET\n"
                               "BT /F1 10 Tf 1 0 0 1 62 724 Tm (1) Tj ET BT /F1 10 Tf 1 0 0 1 80 724 Tm (1165067040) Tj ET"
                               " BT /F1 10 Tf 1 0 0 1 179 724 Tm (POTT,DEB) Tj ET BT /F1 10 Tf 1 0 0 1 433 724 Tm (122) Tj ET"
                               " BT /F1 10 Tf 1 0 0 1 490 724 Tm (10/9/2026) Tj ET\n");
    /* Wichita: each record on two lines (the election and the voter's name wrap), the row
     * number on a third line left of the table. */
    ok = ok && tb_printf(&wch, "BT /F1 10 Tf 1 0 0 1 40 770 Tm (Selected - Election) Tj ET"
                               " BT /F1 10 Tf 1 0 0 1 185 770 Tm (VUID) Tj ET BT /F1 10 Tf 1 0 0 1 247 770 Tm (Name) Tj ET"
                               " BT /F1 10 Tf 1 0 0 1 392 770 Tm (Precinct) Tj ET\n");
    for (i = 0; i < 4 && ok; i++)
    {
        static const char *const k_first[4] = {"ANNA", "BETH", "CARA", "DORA"};
        static const char *const k_mid[4] = {"MARIE", "ROSE", "JEAN", "LEE"};
        int y = 740 - 29 * i;
        ok = tb_printf(&wch, "BT /F1 10 Tf 1 0 0 1 40 %d Tm (2026 NOVEMBER GENERAL) Tj ET"
                             " BT /F1 10 Tf 1 0 0 1 185 %d Tm (113539323%d) Tj ET"
                             " BT /F1 10 Tf 1 0 0 1 247 %d Tm (WICH,%s) Tj ET BT /F1 10 Tf 1 0 0 1 392 %d Tm (P 402) Tj ET\n"
                             "BT /F1 10 Tf 1 0 0 1 40 %d Tm (ELECTION) Tj ET BT /F1 10 Tf 1 0 0 1 247 %d Tm (%s) Tj ET\n"
                             "BT /F1 10 Tf 1 0 0 1 15 %d Tm (%d) Tj ET\n",
                       y, y, i, y, k_first[i], y, y - 12, y - 12, k_mid[i], y - 16, i + 1);
    }
    GetTempPathW(MAX_PATH, dir);
    for (i = 0; i < n + 5; i++)
    {
        static const wchar_t *const k_pdf[5] = {L"Early Voting Roster 10.20.26_202610210834156892.pdf",
                                                L"Mail Ballot Roster 10.20.26.pdf", L"mail-09-23-2026-accessible.pdf",
                                                L"Mail Ballot Roster_2026-10-21-09-13-23.pdf", L"Absentee-10.21.2026.pdf"};
        StringCchCopyW(pbuf[i], MAX_PATH, dir);
        StringCchCatW(pbuf[i], MAX_PATH, i < n ? k_text[i].name : k_pdf[i - n]);
        paths[i] = pbuf[i];
    }
    for (i = 0; i < n && ok; i++)
    {
        ok = cvr_write_bytes(pbuf[i], k_text[i].text, strlen(k_text[i].text));
    }
    if (!ok || !proster_write(pbuf[n], ev, 2) || !proster_write(pbuf[n + 1], &rot, 1) ||
        !proster_write(pbuf[n + 2], &brz, 1) || !proster_write(pbuf[n + 3], &pot, 1) ||
        !proster_write(pbuf[n + 4], &wch, 1))
    {
        wprintf(L"county50: could not write the files\n");
        goto cleanup;
    }
    EeVoterTable_Init(&t);
    ZeroMemory(&info, sizeof(info));
    if (EeRoster_LoadFiles(paths, n + 5, &t, &info, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"county50: load failed: %s\n", err);
        goto done;
    }
    if (t.row_count != 21 || info.method_rows[EE_VM_NONE] != 0 || info.rows_non_voter != 0 ||
        info.rows_no_date != 0 || info.unsupported_files != 0)
    {
        uint32_t r;
        wprintf(L"county50:rows %u unknown %u nonvoter %u nodate %u unsupported %u\n", t.row_count,
                info.method_rows[EE_VM_NONE], info.rows_non_voter, info.rows_no_date, info.unsupported_files);
        for (r = 0; r < t.row_count; r++)
        {
            wchar_t last[64], date[32], src[128];
            rt_cell(&t, r, L"Last Name", last, ARRAYSIZE(last));
            rt_cell(&t, r, L"Date Voted", date, ARRAYSIZE(date));
            rt_cell(&t, r, L"Source File", src, ARRAYSIZE(src));
            wprintf(L"  %s | %s | %s\n", last, date, src);
        }
        goto done;
    }
    if (!rt_expect(&t, L"BLACK", L"RAND", L"VUID", L"1025668955") ||
        !rt_expect(&t, L"BLACK", L"RAND", L"Precinct", L"131") ||
        !rt_expect(&t, L"BLACK", L"RAND", L"Date Voted", L"10/19/2026") ||
        !rt_expect(&t, L"BLACK", L"RAND", L"Voting Method", L"Early Vote In-Person") ||
        !rt_expect(&t, L"BLACK", L"RAND", L"PollingPlace", L"Annex") ||
        !rt_expect(&t, L"RALS", L"KURT", L"Date Voted", L"10/20/2026") ||
        !rt_expect(&t, L"MORA", L"LARS", L"VUID", L"2192976532") ||
        !rt_expect(&t, L"MORA", L"LARS", L"Date Voted", L"09/24/2026") ||
        !rt_expect(&t, L"MORA", L"LARS", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"BRAZ", L"CY", L"VUID", L"1130963684") ||
        !rt_expect(&t, L"BRAZ", L"CY", L"Precinct", L"26") ||
        !rt_expect(&t, L"BRAZ", L"CY", L"Date Voted", L"09/23/2026") ||
        !rt_expect(&t, L"POTT", L"DEB", L"VUID", L"1165067040") ||
        !rt_expect(&t, L"POTT", L"DEB", L"Precinct", L"122") ||
        !rt_expect(&t, L"POTT", L"DEB", L"Date Voted", L"10/09/2026") ||
        !rt_expect(&t, L"GRAY", L"ANNA", L"VUID", L"1206590038") ||
        !rt_expect(&t, L"GRAY", L"ANNA", L"Precinct", L"105") ||
        !rt_expect(&t, L"GRAY", L"ANNA", L"Date Voted", L"10/20/2026") ||
        !rt_expect(&t, L"GRAY", L"ANNA", L"Voting Method", L"Early Vote In-Person") ||
        !rt_expect(&t, L"VICK", L"ANN", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"VICK", L"ANN", L"Date Voted", L"10/07/2026") ||
        !rt_expect(&t, L"VICK", L"BOB", L"Voting Method", L"Early Vote In-Person") ||
        !rt_expect(&t, L"VICK", L"BOB", L"Date Voted", L"10/20/2026") ||
        !rt_expect(&t, L"TOMG", L"AMY", L"Date Voted", L"10/05/2026") ||
        !rt_expect(&t, L"TOMG", L"AMY", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"TOMG", L"DAN", L"Date Voted", L"10/19/2026") ||
        !rt_expect(&t, L"TOMG", L"DAN", L"Voting Method", L"Early Vote In-Person") ||
        !rt_expect(&t, L"BAST", L"CARL", L"Voting Method", L"Early Vote In-Person") ||
        !rt_expect(&t, L"SMIT", L"DORA", L"Precinct", L"100") ||
        !rt_expect(&t, L"SMIT", L"DORA", L"Date Voted", L"10/19/2026") ||
        !rt_expect(&t, L"SMIT", L"DORA", L"Voting Method", L"Early Vote In-Person") ||
        !rt_expect(&t, L"BOWI", L"ED", L"VUID", L"1019481895") ||
        !rt_expect(&t, L"BOWI", L"ED", L"Date Voted", L"10/16/2026") ||
        !rt_expect(&t, L"HUNT", L"FAY", L"VUID", L"1012439904") ||
        !rt_expect(&t, L"HUNT", L"FAY", L"Date Voted", L"10/19/2026") ||
        !rt_expect(&t, L"WICH", L"ANNA", L"VUID", L"1135393230") ||
        !rt_expect(&t, L"WICH", L"ANNA", L"Middle Name", L"MARIE") ||
        !rt_expect(&t, L"WICH", L"DORA", L"Middle Name", L"LEE") ||
        !rt_expect(&t, L"WICH", L"DORA", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"WICH", L"DORA", L"Date Voted", L"10/21/2026") ||
        !rt_expect(&t, L"BEXA", L"GIL", L"Date Voted", L"10/21/2026") ||
        !rt_expect(&t, L"BEXA", L"GIL", L"Voting Method", L"Early Vote In-Person"))
    {
        goto done;
    }
    {
        /* Bastrop: "Monday-October-19" is a recent year's October 19 that fell on a Monday. */
        wchar_t got[32];
        uint32_t r = rt_find(&t, L"BAST", L"CARL");
        rt_cell(&t, r, L"Date Voted", got, ARRAYSIZE(got));
        if (wcsncmp(got, L"10/19/", 6) != 0)
        {
            wprintf(L"county50: Bastrop date '%s'\n", got);
            goto done;
        }
    }
    rc = 0;
    wprintf(L"county50 ok\n");
done:
    EeRoster_FreeInfo(&info);
    EeVoterTable_Clear(&t);
cleanup:
    for (i = 0; i < n + 5; i++)
    {
        DeleteFileW(pbuf[i]);
    }
    free(ev[0].p);
    free(ev[1].p);
    free(rot.p);
    free(brz.p);
    free(pot.p);
    free(wch.p);
    if (rc != 0)
    {
        wprintf(L"county50 test failed\n");
    }
    return rc;
}

/* Roster layouts first seen in the October 23 files (tag: county1023; needs src\pdf_reader.c).
 * Gregg: a polling place too long for its cell, its last letter drawn as a separate run in
 * another clip region, nearer the precinct column than its own (it continues the polling
 * place; the precinct stays "20"). Wichita: each row number printed a little below the
 * wrapped second line of its record, so it shares that line (dropped, not taken for a
 * precinct). Hunt: a "Polling Pl" title (cut short in print) whose "BBM" names a mail
 * ballot. */
static int test_county1023(void)
{
    /* Hunt writes "10.24.26" from October 24 (a 2-digit year with dots) */
    static const char k_hunt[] = "Date,State ID,Name,Precinct,Polling Pl\r\n"
                                 "10/23/2026,1012778811,\"HUNB, ANNE\",S 109,BBM\r\n"
                                 "10/23/2026,1012778822,\"HUNB, BEN\",S 110,FWCC-EV\r\n"
                                 "10.24.26,1012778833,\"HUNB, CAL\",S 111,FWCC-EV\r\n";
    TBuf greg = {0}, wich = {0};
    wchar_t dir[MAX_PATH];
    wchar_t pbuf[3][MAX_PATH];
    const wchar_t *paths[3];
    static const wchar_t *const k_names[3] = {L"2026-10-23-Voter-Turnout.pdf", L"Absentee-10.23.2026.pdf",
                                              L"Vote History 10.23.2026.csv"};
    EeVoterTable t;
    EeRosterLoadInfo info;
    wchar_t err[256];
    int i;
    BOOL ok;
    int rc = 1;

    /* Gregg: "Polling Place" spans 300-378, the name runs to 474 in its clip, "R" (474-480)
     * lies nearer the "Precinct" title (490-538) than the polling place title. */
    ok = tb_printf(&greg, "BT /F1 10 Tf 1 0 0 1 40 740 Tm (No.) Tj ET BT /F1 10 Tf 1 0 0 1 80 740 Tm (Name) Tj ET"
                          " BT /F1 10 Tf 1 0 0 1 200 740 Tm (State ID) Tj ET"
                          " BT /F1 10 Tf 1 0 0 1 300 740 Tm (Polling Place) Tj ET"
                          " BT /F1 10 Tf 1 0 0 1 490 740 Tm (Precinct) Tj ET\n"
                          "BT /F1 10 Tf 1 0 0 1 46 724 Tm (1) Tj ET BT /F1 10 Tf 1 0 0 1 80 724 Tm (GREG, ZOE) Tj ET"
                          " BT /F1 10 Tf 1 0 0 1 200 724 Tm (2124164299) Tj ET\n"
                          "q 300 720 174 14 re W n BT /F1 10 Tf 1 0 0 1 300 724 Tm (BROADWAY BAPTIST CHURCH CENTE) Tj ET Q\n"
                          "q 474 720 6 14 re W n BT /F1 10 Tf 1 0 0 1 474 724 Tm (R) Tj ET Q\n"
                          "BT /F1 10 Tf 1 0 0 1 496 724 Tm (20) Tj ET\n");
    /* Wichita, October 23: the row number (11.04 pt) 2.4 pt below the wrapped "ELECTION". */
    ok = ok && tb_printf(&wich, "BT /F1 9.96 Tf 1 0 0 1 66.5 770.28 Tm (Selected - Election) Tj ET"
                                " BT /F1 9.96 Tf 1 0 0 1 214.73 770.28 Tm (VUID) Tj ET"
                                " BT /F1 9.96 Tf 1 0 0 1 276.77 770.28 Tm (Name) Tj ET"
                                " BT /F1 9.96 Tf 1 0 0 1 476.62 770.28 Tm (Precinct) Tj ET\n");
    for (i = 0; i < 4 && ok; i++)
    {
        static const char *const k_first[4] = {"AMY", "BEA", "CAT", "DEE"};
        double y = 741.24 - 29.04 * i;
        ok = tb_printf(&wich, "BT /F1 11.04 Tf 1 0 0 1 15 %.2f Tm (%d) Tj ET\n"
                              "BT /F1 9.96 Tf 1 0 0 1 66.5 %.2f Tm (2026 NOVEMBER GENERAL) Tj ET"
                              " BT /F1 9.96 Tf 1 0 0 1 66.5 %.2f Tm (ELECTION) Tj ET\n"
                              "BT /F1 9.96 Tf 1 0 0 1 214.73 %.2f Tm (338233381%d) Tj ET"
                              " BT /F1 9.96 Tf 1 0 0 1 276.77 %.2f Tm (WICK,%s) Tj ET"
                              " BT /F1 9.96 Tf 1 0 0 1 476.62 %.2f Tm (P 402) Tj ET\n",
                       y - 14.76, i + 1, y, y - 12.36, y, i, y, k_first[i], y);
    }
    GetTempPathW(MAX_PATH, dir);
    for (i = 0; i < 3; i++)
    {
        StringCchCopyW(pbuf[i], MAX_PATH, dir);
        StringCchCatW(pbuf[i], MAX_PATH, k_names[i]);
        paths[i] = pbuf[i];
    }
    EeVoterTable_Init(&t);
    ZeroMemory(&info, sizeof(info));
    if (!ok || !proster_write(pbuf[0], &greg, 1) || !proster_write(pbuf[1], &wich, 1) ||
        !cvr_write_bytes(pbuf[2], k_hunt, strlen(k_hunt)))
    {
        wprintf(L"county1023: could not write the files\n");
        goto done;
    }
    if (EeRoster_LoadFiles(paths, 3, &t, &info, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"county1023: load failed: %s\n", err);
        goto done;
    }
    if (t.row_count != 8 || info.rows_non_voter != 0)
    {
        uint32_t r;
        wprintf(L"county1023: rows %u nonvoter %u\n", t.row_count, info.rows_non_voter);
        for (r = 0; r < t.row_count; r++)
        {
            wchar_t last[64], pct[32], src[128];
            rt_cell(&t, r, L"Last Name", last, ARRAYSIZE(last));
            rt_cell(&t, r, L"Precinct", pct, ARRAYSIZE(pct));
            rt_cell(&t, r, L"Source File", src, ARRAYSIZE(src));
            wprintf(L"  %s | %s | %s\n", last, pct, src);
        }
        goto done;
    }
    if (!rt_expect(&t, L"GREG", L"ZOE", L"Precinct", L"20") ||
        !rt_expect(&t, L"GREG", L"ZOE", L"Polling Place", L"BROADWAY BAPTIST CHURCH CENTER") ||
        !rt_expect(&t, L"WICK", L"AMY", L"Precinct", L"P 402") ||
        !rt_expect(&t, L"WICK", L"DEE", L"Precinct", L"P 402") ||
        !rt_expect(&t, L"WICK", L"DEE", L"VUID", L"3382333813") ||
        !rt_expect(&t, L"HUNB", L"ANNE", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"HUNB", L"BEN", L"Voting Method", L"Early Vote In-Person") ||
        !rt_expect(&t, L"HUNB", L"CAL", L"Date Voted", L"10/24/2026") ||
        !rt_expect(&t, L"HUNB", L"CAL", L"Voting Method", L"Early Vote In-Person"))
    {
        goto done;
    }
    rc = 0;
    wprintf(L"county1023 ok\n");
done:
    EeRoster_FreeInfo(&info);
    EeVoterTable_Clear(&t);
    for (i = 0; i < 3; i++)
    {
        DeleteFileW(pbuf[i]);
    }
    free(greg.p);
    free(wich.p);
    if (rc != 0)
    {
        wprintf(L"county1023 test failed\n");
    }
    return rc;
}

/* Webb's mail list from October 28, 2026 (tag: county1028; needs src\pdf_reader.c): the
 * county's mail ballot "Certificate" number (4 to 8 digits) in place of the Voter ID, beside
 * the name parts and "ReceivedDate". Its voters load with a blank Voter ID and the number in
 * a Certificate column; a title line on the second page (no number) is not a voter. */
static int test_county1028(void)
{
    TBuf pg[2] = {{0}, {0}};
    wchar_t path[MAX_PATH];
    EeVoterTable t;
    EeRosterLoadInfo info;
    wchar_t err[256];
    const wchar_t *paths[1];
    BOOL ok;
    int rc = 1;

    ok = tb_printf(&pg[0], "BT /F1 18 Tf 1 0 0 1 180 720 Tm (November 3, 2026 Joint General Election) Tj ET\n"
                           "BT /F1 18 Tf 1 0 0 1 176 696 Tm (10-28-2026 - Mail Ballot Received) Tj ET\n"
                           "BT /F1 12 Tf 1 0 0 1 20 678 Tm (Certificate) Tj ET BT /F1 12 Tf 1 0 0 1 92 678 Tm (LastName) Tj ET"
                           " BT /F1 12 Tf 1 0 0 1 240 678 Tm (FirstName) Tj ET BT /F1 12 Tf 1 0 0 1 339 678 Tm (MiddleName) Tj ET"
                           " BT /F1 12 Tf 1 0 0 1 426 678 Tm (NameSuffix) Tj ET BT /F1 12 Tf 1 0 0 1 505 678 Tm (ReceivedDate) Tj ET\n"
                           "BT /F1 12 Tf 1 0 0 1 20 661 Tm (957653) Tj ET BT /F1 12 Tf 1 0 0 1 92 661 Tm (WEBC) Tj ET"
                           " BT /F1 12 Tf 1 0 0 1 240 661 Tm (ANA) Tj ET BT /F1 12 Tf 1 0 0 1 339 661 Tm (LUZ) Tj ET"
                           " BT /F1 12 Tf 1 0 0 1 426 661 Tm (JR) Tj ET BT /F1 12 Tf 1 0 0 1 505 661 Tm (10/28/2026) Tj ET\n"
                           "BT /F1 12 Tf 1 0 0 1 20 645 Tm (22651) Tj ET BT /F1 12 Tf 1 0 0 1 92 645 Tm (WEBC) Tj ET"
                           " BT /F1 12 Tf 1 0 0 1 240 645 Tm (BETO) Tj ET BT /F1 12 Tf 1 0 0 1 505 645 Tm (10/28/2026) Tj ET\n") &&
         tb_printf(&pg[1], "BT /F1 18 Tf 1 0 0 1 176 760 Tm (Mail Ballot Received) Tj ET\n"
                           "BT /F1 12 Tf 1 0 0 1 20 725 Tm (10002237) Tj ET BT /F1 12 Tf 1 0 0 1 92 725 Tm (WEBC) Tj ET"
                           " BT /F1 12 Tf 1 0 0 1 240 725 Tm (CRUZ) Tj ET BT /F1 12 Tf 1 0 0 1 505 725 Tm (10/28/2026) Tj ET\n");
    GetTempPathW(MAX_PATH, path);
    StringCchCatW(path, MAX_PATH, L"10-28-2026 - Mail Ballot Received (PDF).pdf");
    paths[0] = path;
    EeVoterTable_Init(&t);
    ZeroMemory(&info, sizeof(info));
    if (!ok || !proster_write(path, pg, 2))
    {
        wprintf(L"county1028: could not write the file\n");
        goto done;
    }
    if (EeRoster_LoadFiles(paths, 1, &t, &info, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"county1028: load failed: %s\n", err);
        goto done;
    }
    if (t.row_count != 3 || info.rows_non_voter != 0 || info.unsupported_files != 0)
    {
        wprintf(L"county1028: rows %u nonvoter %u unsupported %u\n", t.row_count, info.rows_non_voter,
                info.unsupported_files);
        goto done;
    }
    if (!rt_expect(&t, L"WEBC", L"ANA", L"VUID", L"") || !rt_expect(&t, L"WEBC", L"ANA", L"Certificate", L"957653") ||
        !rt_expect(&t, L"WEBC", L"ANA", L"Middle Name", L"LUZ") || !rt_expect(&t, L"WEBC", L"ANA", L"Name Suffix", L"JR") ||
        !rt_expect(&t, L"WEBC", L"ANA", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"WEBC", L"ANA", L"Date Voted", L"10/28/2026") ||
        !rt_expect(&t, L"WEBC", L"BETO", L"Certificate", L"22651") ||
        !rt_expect(&t, L"WEBC", L"CRUZ", L"Certificate", L"10002237") ||
        !rt_expect(&t, L"WEBC", L"CRUZ", L"Voting Method", L"Mail Ballot"))
    {
        goto done;
    }
    if (info.note == NULL || wcsstr(info.note, L"certificate number instead of the Voter ID") == NULL)
    {
        wprintf(L"county1028: note: %s\n", info.note ? info.note : L"(none)");
        goto done;
    }
    rc = 0;
    wprintf(L"county1028 ok\n");
done:
    EeRoster_FreeInfo(&info);
    EeVoterTable_Clear(&t);
    DeleteFileW(path);
    free(pg[0].p);
    free(pg[1].p);
    if (rc != 0)
    {
        wprintf(L"county1028 test failed\n");
    }
    return rc;
}

/* Row of @p t whose VUID is @p vuid, or UINT32_MAX. */
static uint32_t rt_find_vuid(const EeVoterTable *t, const wchar_t *vuid)
{
    uint32_t r;
    for (r = 0; r < t->row_count; r++)
    {
        wchar_t v[32];
        rt_cell(t, r, L"VUID", v, ARRAYSIZE(v));
        if (wcscmp(v, vuid) == 0)
        {
            return r;
        }
    }
    return UINT32_MAX;
}

/* PDF roster rows that were dropped because a piece of text landed in the Voter ID column
 * (tag: pdfstray; needs src\pdf_reader.c). Gregg check-ins: a name drawn in two touching
 * pieces whose second piece lies nearer the "State ID" title, and a name's last letter drawn
 * on its own past the name; Gregg mail list: a middle name's last letter drawn at the left
 * margin under the "VUID" title; Brazos: a "FED" precinct between the "Pct" and "VUID"
 * titles, nearer "VUID" than the Voter ID itself. */
static int test_pdf_strays(void)
{
    TBuf greg = {0}, bbm = {0}, braz = {0};
    wchar_t dir[MAX_PATH];
    wchar_t pbuf[3][MAX_PATH];
    const wchar_t *paths[3];
    static const wchar_t *const k_names[3] = {L"2026-10-20-Voter-Turnout-a.pdf", L"2026-10-20-2_00PM-BBM-Voters.pdf",
                                              L"mail-10-05-2026-accessible.pdf"};
    EeVoterTable t;
    EeRosterLoadInfo info;
    wchar_t err[256];
    wchar_t got[64];
    uint32_t r;
    int i;
    BOOL ok;
    int rc = 1;

    ok = tb_printf(&greg, "BT /F1 10 Tf 1 0 0 1 62.88 740 Tm (No.) Tj ET BT /F1 10 Tf 1 0 0 1 85.32 740 Tm (Name) Tj ET"
                          " BT /F1 10 Tf 1 0 0 1 275.05 740 Tm (State ID) Tj ET"
                          " BT /F1 10 Tf 1 0 0 1 347.82 740 Tm (Polling Place) Tj ET"
                          " BT /F1 10 Tf 1 0 0 1 510.83 740 Tm (Precinct) Tj ET\n"
                          /* "ESWORTHY" (193.4-241.4) touches "ROBERTA JEAN NETTL" */
                          "BT /F1 10 Tf 1 0 0 1 66 724 Tm (1) Tj ET BT /F1 10 Tf 1 0 0 1 85.4 724 Tm (ROBERTA JEAN NETTL) Tj ET"
                          " BT /F1 10 Tf 1 0 0 1 193.4 724 Tm (ESWORTHY) Tj ET"
                          " BT /F1 10 Tf 1 0 0 1 275.2 724 Tm (2179398941) Tj ET BT /F1 10 Tf 1 0 0 1 348.2 724 Tm (ANNEX) Tj ET"
                          " BT /F1 10 Tf 1 0 0 1 523 724 Tm (05) Tj ET\n"
                          /* "S" (247.4-253.4) ends "ANNABELLE ALEXANDRA AUGUSTO" */
                          "BT /F1 10 Tf 1 0 0 1 66 708 Tm (2) Tj ET"
                          " BT /F1 10 Tf 1 0 0 1 85.4 708 Tm (ANNABELLE ALEXANDRA AUGUSTO) Tj ET"
                          " BT /F1 10 Tf 1 0 0 1 247.4 708 Tm (S) Tj ET"
                          " BT /F1 10 Tf 1 0 0 1 275.2 708 Tm (2179398942) Tj ET BT /F1 10 Tf 1 0 0 1 348.2 708 Tm (ANNEX) Tj ET"
                          " BT /F1 10 Tf 1 0 0 1 523 708 Tm (16) Tj ET\n");
    ok = ok && tb_printf(&bbm, "BT /F1 10 Tf 1 0 0 1 52.92 740 Tm (VUID) Tj ET BT /F1 10 Tf 1 0 0 1 119.99 740 Tm (Last Name) Tj ET"
                               " BT /F1 10 Tf 1 0 0 1 208.55 740 Tm (First Name) Tj ET"
                               " BT /F1 10 Tf 1 0 0 1 276.08 740 Tm (Middle Name) Tj ET"
                               " BT /F1 10 Tf 1 0 0 1 391.84 740 Tm (PCT) Tj ET"
                               " BT /F1 10 Tf 1 0 0 1 489.52 740 Tm (Received Date) Tj ET\n"
                               "BT /F1 10 Tf 1 0 0 1 52.94 724 Tm (1059218361) Tj ET BT /F1 10 Tf 1 0 0 1 120.19 724 Tm (GARZ) Tj ET"
                               " BT /F1 10 Tf 1 0 0 1 209.08 724 Tm (JUAN) Tj ET"
                               " BT /F1 10 Tf 1 0 0 1 276.96 724 Tm (CHRISTOPHE) Tj ET"
                               " BT /F1 10 Tf 1 0 0 1 52.94 724 Tm (R) Tj ET"
                               " BT /F1 10 Tf 1 0 0 1 405.49 724 Tm (10) Tj ET"
                               " BT /F1 10 Tf 1 0 0 1 503.64 724 Tm (10/16/2026) Tj ET\n");
    ok = ok && tb_printf(&braz, "BT /F1 5.88 Tf 1 0 0 1 52.44 740 Tm (SELECTED ELECTION) Tj ET"
                                " BT /F1 5.88 Tf 1 0 0 1 145.08 740 Tm (Pct) Tj ET"
                                " BT /F1 5.88 Tf 1 0 0 1 171.96 740 Tm (VUID) Tj ET"
                                " BT /F1 5.88 Tf 1 0 0 1 230 740 Tm (Voter Name) Tj ET\n"
                                "BT /F1 5.88 Tf 1 0 0 1 52.44 732 Tm (2026 GENERAL) Tj ET BT /F1 5.88 Tf 1 0 0 1 163.32 732 Tm (12) Tj ET"
                                " BT /F1 5.88 Tf 1 0 0 1 188.76 732 Tm (1060305661) Tj ET"
                                " BT /F1 5.88 Tf 1 0 0 1 230 732 Tm (SOTO, ANA) Tj ET\n"
                                "BT /F1 5.88 Tf 1 0 0 1 52.44 724 Tm (2026 GENERAL) Tj ET BT /F1 5.88 Tf 1 0 0 1 159.72 724 Tm (FED) Tj ET"
                                " BT /F1 5.88 Tf 1 0 0 1 188.76 724 Tm (2215816951) Tj ET"
                                " BT /F1 5.88 Tf 1 0 0 1 230 724 Tm (LINO, BEA) Tj ET\n");
    GetTempPathW(MAX_PATH, dir);
    for (i = 0; i < 3; i++)
    {
        StringCchCopyW(pbuf[i], MAX_PATH, dir);
        StringCchCatW(pbuf[i], MAX_PATH, k_names[i]);
        paths[i] = pbuf[i];
    }
    EeVoterTable_Init(&t);
    ZeroMemory(&info, sizeof(info));
    if (!ok || !proster_write(pbuf[0], &greg, 1) || !proster_write(pbuf[1], &bbm, 1) || !proster_write(pbuf[2], &braz, 1))
    {
        wprintf(L"pdfstray: could not write the files\n");
        goto done;
    }
    if (EeRoster_LoadFiles(paths, 3, &t, &info, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"pdfstray: load failed: %s\n", err);
        goto done;
    }
    if (t.row_count != 5 || info.rows_non_voter != 0)
    {
        wprintf(L"pdfstray: rows %u nonvoter %u\n", t.row_count, info.rows_non_voter);
        goto done;
    }
    {
        static const struct
        {
            const wchar_t *vuid;
            const wchar_t *title;
            const wchar_t *want;
        } k_want[] = {
            {L"2179398941", L"Precinct", L"05"},
            {L"2179398942", L"Precinct", L"16"},
            {L"1059218361", L"Middle Name", L"CHRISTOPHER"},
            {L"1059218361", L"Voting Method", L"Mail Ballot"},
            {L"2215816951", L"Precinct", L"FED"},
            {L"1060305661", L"Precinct", L"12"},
        };
        for (i = 0; i < (int)ARRAYSIZE(k_want); i++)
        {
            r = rt_find_vuid(&t, k_want[i].vuid);
            if (r == UINT32_MAX)
            {
                wprintf(L"pdfstray: %s not loaded\n", k_want[i].vuid);
                goto done;
            }
            rt_cell(&t, r, k_want[i].title, got, ARRAYSIZE(got));
            if (wcscmp(got, k_want[i].want) != 0)
            {
                wprintf(L"pdfstray: %s %s = '%s', want '%s'\n", k_want[i].vuid, k_want[i].title, got, k_want[i].want);
                goto done;
            }
        }
    }
    /* Both Gregg names keep every letter (one of the four name cells ends with the piece). */
    for (i = 0; i < 2; i++)
    {
        static const wchar_t *const k_end[2] = {L"ESWORTHY", L"AUGUSTOS"};
        wchar_t last[64], first[64], mid[64];
        r = rt_find_vuid(&t, i == 0 ? L"2179398941" : L"2179398942");
        rt_cell(&t, r, L"Last Name", last, ARRAYSIZE(last));
        rt_cell(&t, r, L"First Name", first, ARRAYSIZE(first));
        rt_cell(&t, r, L"Middle Name", mid, ARRAYSIZE(mid));
        if (wcsstr(last, k_end[i]) == NULL && wcsstr(first, k_end[i]) == NULL && wcsstr(mid, k_end[i]) == NULL)
        {
            wprintf(L"pdfstray: name '%s' '%s' '%s' lacks %s\n", first, mid, last, k_end[i]);
            goto done;
        }
    }
    rc = 0;
    wprintf(L"pdfstray ok\n");
done:
    EeRoster_FreeInfo(&info);
    EeVoterTable_Clear(&t);
    for (i = 0; i < 3; i++)
    {
        DeleteFileW(pbuf[i]);
    }
    free(greg.p);
    free(bbm.p);
    free(braz.p);
    if (rc != 0)
    {
        wprintf(L"pdfstray test failed\n");
    }
    return rc;
}

/* One line of a PDF page drawn as a single TJ (Acrobat Distiller): the non-empty cells of
 * @p cells start at @p x (6 pt per character), the gaps between them drawn as kerns. */
static BOOL tj_line(TBuf *b, double y, const double *x, const char *const *cells, int n)
{
    double end = 0.0;
    BOOL first = TRUE;
    BOOL ok = TRUE;
    int i;
    for (i = 0; i < n && ok; i++)
    {
        if (cells[i][0] == '\0')
        {
            continue;
        }
        ok = first ? tb_printf(b, "BT /F1 10 Tf 1 0 0 1 %.2f %.2f Tm [(%s)", x[i], y, cells[i])
                   : tb_printf(b, "%.0f(%s)", -100.0 * (x[i] - end), cells[i]);
        end = x[i] + 6.0 * (double)strlen(cells[i]);
        first = FALSE;
    }
    return ok && tb_printf(b, "] TJ ET\n");
}

/* County PDF rosters posted from October 23, 2026 (tag: county1026; needs src\pdf_reader.c).
 * Henderson: a "Timestamp" column that holds the voting date ("10/23/2026", also with a
 * time), and a "Henderson County Voter Turnout" title above the "Voter_ID" header -- not a
 * "County Voter ID" title. Tom Green's October 25 mail list: no title row (Voter ID, last
 * name, first name, "10/5/26"), a 9-digit county number, and column titles printed once on
 * page 2 below some of its rows. Guadalupe's check-in report (Distiller): one TJ per line with
 * the columns set apart by kerns, the date drawn a little lower, a voter with no Voter ID, a
 * 7-digit county number and a "TOTAL" line. */
static int test_county1026(void)
{
    static const double k_hcx[4] = {113, 268, 435, 516};
    static const char *const k_hrows[3][4] = {{"1008704123", "PASSMORE, STEPHAN JAMES", "1", "10/23/2026"},
                                              {"1008793465", "NEWLAND, LORA BAKER", "1", "10/23/2026 2:41 PM"},
                                              {"1008809760", "MCDONALD, ARNOLD DERRELL", "2", "10/25/2026"}};
    static const char *const k_tg[9][4] = {
        {"1129533079", "Abbott", "Sabre", "10/5/26"},      {"1153446789", "Abernathy", "Frances", "10/22/26"},
        {"1129488445", "Aboussie", "Marilyn", "10/5/26"},  {"105006290", "Adair", "Pamela", "10/15/26"},
        {"1129821341", "Adkins", "Horace", "10/13/26"},    {"1184484978", "Aguilar", "Carmen", "10/19/26"},
        {"1129973024", "Keeney", "Betty", "10/23/26"},     {"1206887251", "Kelly", "Richard", "10/13/26"},
        {"2167363699", "Zimmerman", "Gary", "10/15/26"}};
    static const double k_tgx[4] = {57.8, 123.1, 224.1, 311.2};
    static const double k_gx[5] = {20, 200, 440, 510, 535};
    static const char *const k_ghead[5] = {"NAME", "ADDRESS", "VUID", "PCT", "DATE"};
    static const char *const k_grows[4][4] = {
        {"ABAD, FELIPE", "1017 DUMFRIES DR, SEGUIN, TX   78155", "1038240794", "106"},
        {"ABAD, OLGA", "302 KOCH, SCHERTZ, TX   78154", "2188929741", "311"},
        {"DAVIS, LAWRENCE", "136 KRUEGER WAY, SCHERTZ, TX 78108", "1041617", "306"},
        {"SHARP, KATHERINE ELIZABETH", "2403 PECHORA PIPIT, TX 78130", "", "401"}};
    static const wchar_t *const k_names[4] = {
        L"G26_Early Voting Roster October 23, 2026.pdf", L"G26_Early Voting Roster October 25, 2026.pdf",
        L"G26_102526BallotsByMail.pdf", L"G26_Early Voter Check-ins Report_10-21-2026.pdf"};
    TBuf h23 = {0}, h25 = {0}, tg[2] = {{0}, {0}}, gu = {0};
    wchar_t dir[MAX_PATH];
    wchar_t pbuf[4][MAX_PATH];
    const wchar_t *paths[4];
    EeVoterTable t;
    EeRosterLoadInfo info;
    wchar_t err[256];
    wchar_t got[64];
    uint32_t r;
    int i, c;
    BOOL ok;
    int rc = 1;

    /* Henderson (Print To PDF from Excel: cells centered under their titles) */
    ok = proster_text(&h23, 300, 770, "Henderson County Voting Roster") &&
         proster_text(&h23, 300, 750, "Friday, October 23, 2026") &&
         proster_text(&h25, 300, 770, "Henderson County Voter Turnout") &&
         proster_text(&h25, 300, 750, "Sunday, October 25, 2026");
    for (c = 0; c < 4 && ok; c++)
    {
        static const char *const k_title[4] = {"Voter_ID", "Voter_Name", "Voting Precinct", "Timestamp"};
        ok = proster_text(&h23, k_hcx[c], 720, k_title[c]) &&
             proster_text(&h25, k_hcx[c], 720, c == 3 ? "Date" : k_title[c]);
        for (i = 0; i < 3 && ok; i++)
        {
            ok = proster_text(i < 2 ? &h23 : &h25, k_hcx[c], 704 - 14 * (i % 2), k_hrows[i][c]);
        }
    }
    /* Tom Green: six rows on page 1, two on page 2 above the titles, one below them */
    for (i = 0; i < 9 && ok; i++)
    {
        double y = (i < 6) ? 768 - 14.5 * i : (i < 8) ? 768 - 14.5 * (i - 6) : 100;
        for (c = 0; c < 4 && ok; c++)
        {
            ok = tb_printf(&tg[i < 6 ? 0 : 1], "BT /F1 10 Tf 1 0 0 1 %.2f %.2f Tm (%s) Tj ET\n", k_tgx[c], y,
                           k_tg[i][c]);
        }
    }
    ok = ok && tb_printf(&tg[1], "BT /F1 10 Tf 1 0 0 1 52.8 114.4 Tm (VUID) Tj ET"
                                 " BT /F1 10 Tf 1 0 0 1 123 114.4 Tm (Last) Tj ET"
                                 " BT /F1 10 Tf 1 0 0 1 224 114.4 Tm (First) Tj ET"
                                 " BT /F1 10 Tf 1 0 0 1 294.2 114.4 Tm (date) Tj ET\n");
    /* Guadalupe */
    ok = ok && proster_text(&gu, 300, 716, "Guadalupe County Voter Roster (per TEC 87.121)") &&
         proster_text(&gu, 300, 704, "November 3, 2026 General Election") &&
         proster_text(&gu, 300, 692, "10/21/2026 through 10/21/2026") && tj_line(&gu, 680, k_gx, k_ghead, 5);
    for (i = 0; i < 4 && ok; i++)
    {
        double y = 668 - 12 * i;
        ok = tj_line(&gu, y, k_gx, k_grows[i], 4) &&
             tb_printf(&gu, "BT /F1 10 Tf 1 0 0 1 535 %.2f Tm (10/21/2026) Tj ET\n", y - 1.4);
    }
    ok = ok && tb_printf(&gu, "BT /F1 10 Tf 1 0 0 1 20 600 Tm [(TOTAL)-30000(4)] TJ ET\n");
    GetTempPathW(MAX_PATH, dir);
    for (i = 0; i < 4; i++)
    {
        StringCchCopyW(pbuf[i], MAX_PATH, dir);
        StringCchCatW(pbuf[i], MAX_PATH, k_names[i]);
        paths[i] = pbuf[i];
    }
    EeVoterTable_Init(&t);
    ZeroMemory(&info, sizeof(info));
    if (!ok || !proster_write(pbuf[0], &h23, 1) || !proster_write(pbuf[1], &h25, 1) ||
        !proster_write(pbuf[2], tg, 2) || !proster_write(pbuf[3], &gu, 1))
    {
        wprintf(L"county1026: could not write the files\n");
        goto done;
    }
    if (EeRoster_LoadFiles(paths, 4, &t, &info, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"county1026: load failed: %s\n", err);
        goto done;
    }
    if (t.row_count != 16 || info.rows_non_voter != 1 || info.rows_no_date != 0 ||
        info.method_rows[EE_VM_MAIL] != 9 || info.method_rows[EE_VM_EARLY] != 7 || info.files_read != 4)
    {
        wprintf(L"county1026: rows %u nonvoter %u nodate %u mail %u early %u files %u\n", t.row_count,
                info.rows_non_voter, info.rows_no_date, info.method_rows[EE_VM_MAIL], info.method_rows[EE_VM_EARLY],
                info.files_read);
        for (r = 0; r < t.row_count; r++)
        {
            wchar_t v[32], last[64], dv[32], src[128];
            rt_cell(&t, r, L"VUID", v, ARRAYSIZE(v));
            rt_cell(&t, r, L"Last Name", last, ARRAYSIZE(last));
            rt_cell(&t, r, L"Date Voted", dv, ARRAYSIZE(dv));
            rt_cell(&t, r, L"Source File", src, ARRAYSIZE(src));
            wprintf(L"  %s | %s | %s | %s\n", v, last, dv, src);
        }
        goto done;
    }
    {
        static const struct
        {
            const wchar_t *vuid;
            const wchar_t *title;
            const wchar_t *want;
        } k_want[] = {
            {L"1008704123", L"Date Voted", L"10/23/2026"},
            {L"1008704123", L"Voting Method", L"Early Vote In-Person"},
            {L"1008793465", L"Date Voted", L"10/23/2026"},
            {L"1008793465", L"Timestamp", L"10/23/2026 2:41 PM"},
            {L"1008809760", L"Date Voted", L"10/25/2026"},
            {L"1008809760", L"Precinct", L"2"},
            {L"1008809760", L"Middle Name", L"DERRELL"},
            {L"1008809760", L"Voting Method", L"Early Vote In-Person"},
            {L"1129533079", L"Last Name", L"Abbott"},
            {L"1129533079", L"First Name", L"Sabre"},
            {L"1129533079", L"Date Voted", L"10/05/2026"},
            {L"1129533079", L"Voting Method", L"Mail Ballot"},
            {L"105006290", L"Last Name", L"Adair"},
            {L"1206887251", L"Date Voted", L"10/13/2026"},
            {L"2167363699", L"First Name", L"Gary"},
            {L"1038240794", L"Last Name", L"ABAD"},
            {L"1038240794", L"Precinct", L"106"},
            {L"1038240794", L"ADDRESS", L"1017 DUMFRIES DR, SEGUIN, TX 78155"},
            {L"1038240794", L"Date Voted", L"10/21/2026"},
            {L"1038240794", L"Voting Method", L"Early Vote In-Person"},
            {L"1041617", L"Precinct", L"306"},
            {L"", L"Last Name", L"SHARP"},
            {L"", L"Precinct", L"401"},
            {L"", L"Date Voted", L"10/21/2026"},
        };
        for (i = 0; i < (int)ARRAYSIZE(k_want); i++)
        {
            r = rt_find_vuid(&t, k_want[i].vuid);
            if (r == UINT32_MAX)
            {
                wprintf(L"county1026: '%s' not loaded\n", k_want[i].vuid);
                goto done;
            }
            rt_cell(&t, r, k_want[i].title, got, ARRAYSIZE(got));
            if (wcscmp(got, k_want[i].want) != 0)
            {
                wprintf(L"county1026: '%s' %s = '%s', want '%s'\n", k_want[i].vuid, k_want[i].title, got,
                        k_want[i].want);
                goto done;
            }
        }
    }
    rc = 0;
    wprintf(L"county1026 ok\n");
done:
    EeRoster_FreeInfo(&info);
    EeVoterTable_Clear(&t);
    for (i = 0; i < 4; i++)
    {
        DeleteFileW(pbuf[i]);
    }
    free(h23.p);
    free(h25.p);
    free(tg[0].p);
    free(tg[1].p);
    free(gu.p);
    if (rc != 0)
    {
        wprintf(L"county1026 test failed\n");
    }
    return rc;
}

/* A roster sheet printed two pages wide with no title row (Angelina, October 29, 2026): the
 * first page holds the election heading and the Voter IDs and names, the second the precinct
 * and date of the same rows at the same heights. The rows join page to page (tag: rosterhalves;
 * needs src\pdf_reader.c). */
static int test_roster_halves(void)
{
    static const char *const k_rows[6][4] = {
        {"1001363699", "DOE, JANE ANN", "S 2.1", "10/29/2026"},  {"1001441463", "ROE, RICHARD", "S 24.2", "10/29/2026"},
        {"1001441471", "ROE, DEBRA N", "S 24.2", "10/29/2026"},  {"1002000001", "POE, EDGAR", "P 29", "10/29/2026"},
        {"1002000002", "LEE, ANN", "S 11B.3", "10/29/2026"},     {"1002000003", "RAY, BOB", "S 35.3", "10/29/2026"}};
    TBuf pg[2] = {{0}, {0}};
    wchar_t path[MAX_PATH];
    const wchar_t *paths[1];
    EeVoterTable t;
    EeRosterLoadInfo info;
    wchar_t err[256], got[64];
    uint32_t r;
    int i;
    BOOL ok;
    int rc = 1;

    ok = tb_printf(&pg[0], "BT /F1 11 Tf 1 0 0 1 40.8 738 Tm (Election_Name) Tj ET"
                           " BT /F1 11 Tf 1 0 0 1 185.9 738 Tm (Election_Date) Tj ET"
                           " BT /F1 11 Tf 1 0 0 1 412.3 738 Tm (Total_Voter_Checkins) Tj ET"
                           " BT /F1 11 Tf 1 0 0 1 40.8 722.8 Tm (General Election 2026-11-03) Tj ET"
                           " BT /F1 11 Tf 1 0 0 1 362 722.8 Tm (11/3/2026) Tj ET"
                           " BT /F1 11 Tf 1 0 0 1 505.9 722.8 Tm (17475) Tj ET\n");
    for (i = 0; i < 6 && ok; i++)
    {
        double y = 692.3 - 15.25 * i;
        ok = tb_printf(&pg[0], "BT /F1 11 Tf 1 0 0 1 125.6 %.2f Tm (%s) Tj ET BT /F1 11 Tf 1 0 0 1 185.9 %.2f Tm (%s) Tj ET\n",
                       y, k_rows[i][0], y, k_rows[i][1]) &&
             tb_printf(&pg[1], "BT /F1 11 Tf 1 0 0 1 40.8 %.2f Tm (%s) Tj ET BT /F1 11 Tf 1 0 0 1 118.7 %.2f Tm (%s) Tj ET\n",
                       y, k_rows[i][2], y, k_rows[i][3]);
    }
    GetTempPathW(MAX_PATH, path);
    StringCchCatW(path, MAX_PATH, L"G26_early_voting_history_102926.pdf");
    paths[0] = path;
    EeVoterTable_Init(&t);
    ZeroMemory(&info, sizeof(info));
    if (!ok || !proster_write(path, pg, 2))
    {
        wprintf(L"rosterhalves: could not write the file\n");
        goto done;
    }
    if (EeRoster_LoadFiles(paths, 1, &t, &info, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"rosterhalves: load failed: %s\n", err);
        goto done;
    }
    if (t.row_count != 6 || info.rows_no_date != 0 || info.method_rows[EE_VM_EARLY] != 6)
    {
        wprintf(L"rosterhalves: rows %u nodate %u early %u\n", t.row_count, info.rows_no_date,
                info.method_rows[EE_VM_EARLY]);
        goto done;
    }
    for (i = 0; i < 6; i++)
    {
        wchar_t vuid[16], want[32];
        MultiByteToWideChar(CP_UTF8, 0, k_rows[i][0], -1, vuid, ARRAYSIZE(vuid));
        MultiByteToWideChar(CP_UTF8, 0, k_rows[i][2], -1, want, ARRAYSIZE(want));
        r = rt_find_vuid(&t, vuid);
        if (r == UINT32_MAX)
        {
            wprintf(L"rosterhalves: '%s' not loaded\n", vuid);
            goto done;
        }
        rt_cell(&t, r, L"Precinct", got, ARRAYSIZE(got));
        if (wcscmp(got, want) != 0)
        {
            wprintf(L"rosterhalves: '%s' precinct '%s', want '%s'\n", vuid, got, want);
            goto done;
        }
        rt_cell(&t, r, L"Date Voted", got, ARRAYSIZE(got));
        if (wcscmp(got, L"10/29/2026") != 0)
        {
            wprintf(L"rosterhalves: '%s' date '%s'\n", vuid, got);
            goto done;
        }
    }
    r = rt_find_vuid(&t, L"1001441463");
    rt_cell(&t, r, L"Last Name", got, ARRAYSIZE(got));
    if (wcscmp(got, L"ROE") != 0)
    {
        wprintf(L"rosterhalves: last name '%s'\n", got);
        goto done;
    }
    rc = 0;
    wprintf(L"rosterhalves ok\n");
done:
    EeRoster_FreeInfo(&info);
    EeVoterTable_Clear(&t);
    DeleteFileW(path);
    free(pg[0].p);
    free(pg[1].p);
    if (rc != 0)
    {
        wprintf(L"rosterhalves test failed\n");
    }
    return rc;
}

/* Texas Secretary of State turnout rosters (tag: sosroster): a loose statewide early voting
 * CSV (COUNTY, MAIL-IN / IN-PERSON, no voting date) and Election Day ZIPs that name their
 * roster "STATEWIDE_VOTER_INFO.csv" for every party (named after the ZIP instead), a
 * polling-place file beside it (reference, not read), and the same ZIP downloaded on two
 * days (loaded once). One voter is on both parties' rosters. Election Day in-person rows get
 * the election's day from its name (primary, primary runoff, general); mail rows and a
 * special election's rows have no date. */
static int test_sos_roster(void)
{
    static const char k_ev[] =
        "\"COUNTY\",\"VOTER_NAME\",\"ID_VOTER\",\"VOTING_METHOD\",\"PRECINCT\"\n"
        "\"ANDERSON\",\"AARON, ALMA JEAN\",\"1000000001\",\"MAIL-IN\",\"13\"\n"
        "\"TRAVIS\",\"BAKER, BEN\",\"1000000002\",\"IN-PERSON\",\"131\"\n"
        "\"WOOD\",\"GARCIA, BERNARD Jr\",\"1000000003\",\"MAIL-IN\",\"3S\"\n";
    static const char k_dem[] = "\"COUNTY_NAME\",\"VOTER_NAME\",\"ID_VOTER\",\"VOTING_METHOD\",\"PRECINCT\"\n"
                                "\"HARRIS\",\"DAVIS, DORA\",\"1000000011\",\"IN-PERSON\",\"27\"\n"
                                "\"COMAL\",\"MADDEN, DAVID SCOTT\",\"1000000012\",\"MAIL-IN\",\"\"\n";
    static const char k_rep[] = "\"COUNTY_NAME\",\"VOTER_NAME\",\"ID_VOTER\",\"VOTING_METHOD\",\"PRECINCT\"\n"
                                "\"LLANO\",\"ESTES, EVA\",\"1000000021\",\"IN-PERSON\",\"109\"\n"
                                "\"COMAL\",\"MADDEN, DAVID SCOTT\",\"1000000012\",\"MAIL-IN\",\"207\"\n";
    static const char k_runoff[] = "\"COUNTY_NAME\",\"VOTER_NAME\",\"ID_VOTER\",\"VOTING_METHOD\",\"PRECINCT\"\n"
                                   "\"BELL\",\"FOSTER, FAY\",\"1000000031\",\"IN-PERSON\",\"4\"\n";
    static const char k_general[] = "\"COUNTY_NAME\",\"VOTER_NAME\",\"ID_VOTER\",\"VOTING_METHOD\",\"PRECINCT\"\n"
                                    "\"BELL\",\"GRANT, GUS\",\"1000000041\",\"IN-PERSON\",\"5\"\n";
    static const char k_special[] = "\"COUNTY_NAME\",\"VOTER_NAME\",\"ID_VOTER\",\"VOTING_METHOD\",\"PRECINCT\"\n"
                                    "\"BELL\",\"HALL, HANK\",\"1000000051\",\"IN-PERSON\",\"6\"\n";
    static const char k_poll[] = "\"COUNTY\",\"POLL PLACE ID\",\"POLL PLACE NAME\",\"VOTER COUNT\"\n"
                                 "\"ANDERSON\",\"25633\",\"1ST BAPTIST CHURCH-ELKHART\",\"18\"\n";
    static const wchar_t *const k_names[] = {
        L"STATEWIDE.2026 NOVEMBER GENERAL ELECTION.EarlyVoting.10_17_2026.csv",
        L"STATEWIDE.2026 DEMOCRATIC PRIMARY ELECTION.ElectionDay.09_05_2026.zip",
        L"STATEWIDE.2026 DEMOCRATIC PRIMARY ELECTION.ElectionDay.09_06_2026.zip",
        L"STATEWIDE.2026 REPUBLICAN PRIMARY ELECTION.ElectionDay.09_07_2026.zip",
        L"STATEWIDE.2026 REPUBLICAN PRIMARY RUNOFF ELECTION.ElectionDay.09_07_2026.zip",
        L"STATEWIDE.2024 NOVEMBER GENERAL ELECTION.ElectionDay.09_07_2026.zip",
        L"STATEWIDE.2026 SPECIAL ELECTION SENATE DISTRICT 22.ElectionDay.11_10_2026.zip",
    };
    const char *entries[2] = {"STATEWIDE_VOTER_INFO.csv", "STATEWIDE_POLLING_PLACE_INFO.csv"};
    const char *dem[2] = {k_dem, k_poll};
    const char *rep[2] = {k_rep, k_poll};
    const char *runoff[2] = {k_runoff, k_poll};
    const char *general[2] = {k_general, k_poll};
    const char *special[2] = {k_special, k_poll};
    wchar_t dir[MAX_PATH];
    wchar_t paths_buf[ARRAYSIZE(k_names)][MAX_PATH];
    const wchar_t *paths[ARRAYSIZE(k_names)];
    EeVoterTable t;
    EeRosterLoadInfo info;
    wchar_t err[256];
    int i;
    int rc = 1;
    BOOL ok;

    GetTempPathW(MAX_PATH, dir);
    for (i = 0; i < (int)ARRAYSIZE(k_names); i++)
    {
        StringCchCopyW(paths_buf[i], MAX_PATH, dir);
        StringCchCatW(paths_buf[i], MAX_PATH, k_names[i]);
        paths[i] = paths_buf[i];
    }
    ok = cvr_write_bytes(paths_buf[0], k_ev, strlen(k_ev)) && hart_write_zip(paths_buf[1], entries, dem, 2) &&
         hart_write_zip(paths_buf[2], entries, dem, 2) && hart_write_zip(paths_buf[3], entries, rep, 2) &&
         hart_write_zip(paths_buf[4], entries, runoff, 2) && hart_write_zip(paths_buf[5], entries, general, 2) &&
         hart_write_zip(paths_buf[6], entries, special, 2);
    EeVoterTable_Init(&t);
    ZeroMemory(&info, sizeof(info));
    if (!ok)
    {
        wprintf(L"sosroster: could not write the fixtures\n");
        goto done;
    }
    if (EeRoster_LoadFiles(paths, (int)ARRAYSIZE(k_names), &t, &info, NULL, NULL, NULL, err, ARRAYSIZE(err)) !=
        EeLoadStatus_Ok)
    {
        wprintf(L"sosroster: load failed: %s\n", err);
        goto done;
    }
    if (t.row_count != 10 || info.repeated_files != 1 || info.reference_files != 6 || info.vuids_duplicated != 1 ||
        info.rows_no_date != 6 || info.method_rows[EE_VM_MAIL] != 4 || info.method_rows[EE_VM_EARLY] != 1 ||
        info.method_rows[EE_VM_ELECTION_DAY] != 5)
    {
        wprintf(L"sosroster: rows %u repeated %u reference %u dup %u nodate %u mail %u ev %u ed %u\n", t.row_count,
                info.repeated_files, info.reference_files, info.vuids_duplicated, info.rows_no_date,
                info.method_rows[EE_VM_MAIL], info.method_rows[EE_VM_EARLY], info.method_rows[EE_VM_ELECTION_DAY]);
        goto done;
    }
    if (!rt_expect(&t, L"AARON", L"ALMA", L"VUID", L"1000000001") ||
        !rt_expect(&t, L"AARON", L"ALMA", L"Middle Name", L"JEAN") ||
        !rt_expect(&t, L"AARON", L"ALMA", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"AARON", L"ALMA", L"Date Voted", L"") ||
        !rt_expect(&t, L"AARON", L"ALMA", L"County", L"ANDERSON") ||
        !rt_expect(&t, L"BAKER", L"BEN", L"Voting Method", L"Early Vote In-Person") ||
        !rt_expect(&t, L"BAKER", L"BEN", L"Precinct", L"131") ||
        !rt_expect(&t, L"GARCIA", L"BERNARD", L"Name Suffix", L"Jr") ||
        !rt_expect(&t, L"GARCIA", L"BERNARD", L"Precinct", L"3S") ||
        !rt_expect(&t, L"DAVIS", L"DORA", L"Voting Method", L"Election Day In-Person") ||
        !rt_expect(&t, L"DAVIS", L"DORA", L"Party", L"DEM") ||
        !rt_expect(&t, L"DAVIS", L"DORA", L"County", L"HARRIS") ||
        !rt_expect(&t, L"DAVIS", L"DORA", L"Source File",
                   L"STATEWIDE.2026 DEMOCRATIC PRIMARY ELECTION.ElectionDay.09_06_2026.csv") ||
        !rt_expect(&t, L"DAVIS", L"DORA", L"Date Voted", L"03/03/2026") ||
        !rt_expect(&t, L"MADDEN", L"DAVID", L"Voting Method", L"Mail Ballot") ||
        !rt_expect(&t, L"MADDEN", L"DAVID", L"Date Voted", L"") ||
        !rt_expect(&t, L"ESTES", L"EVA", L"Party", L"REP") ||
        !rt_expect(&t, L"ESTES", L"EVA", L"Date Voted", L"03/03/2026") ||
        !rt_expect(&t, L"FOSTER", L"FAY", L"Date Voted", L"05/26/2026") ||
        !rt_expect(&t, L"GRANT", L"GUS", L"Date Voted", L"11/05/2024") ||
        !rt_expect(&t, L"HALL", L"HANK", L"Voting Method", L"Election Day In-Person") ||
        !rt_expect(&t, L"HALL", L"HANK", L"Date Voted", L""))
    {
        goto done;
    }
    if (info.note == NULL || wcsstr(info.note, L"1 Texas Secretary of State early voting roster read (cumulative "
                                                L"through 10/17/2026)") == NULL ||
        wcsstr(info.note, L"4 Texas Secretary of State Election Day rosters read: in-person voters get") == NULL ||
        wcsstr(info.note, L"file name as Date Voted") == NULL ||
        wcsstr(info.note, L"1 Texas Secretary of State Election Day roster read whose election is not") == NULL ||
        wcsstr(info.note, L"the same download saved twice): STATEWIDE.2026 DEMOCRATIC PRIMARY "
                          L"ELECTION.ElectionDay.09_05_2026.csv") == NULL ||
        wcsstr(info.note, L"repeats an earlier one") != NULL || wcsstr(info.note, L"the county's file") != NULL)
    {
        wprintf(L"sosroster: note: %s\n", info.note ? info.note : L"(none)");
        goto done;
    }
    rc = 0;
    wprintf(L"sosroster ok\n");
done:
    EeRoster_FreeInfo(&info);
    EeVoterTable_Clear(&t);
    for (i = 0; i < (int)ARRAYSIZE(k_names); i++)
    {
        DeleteFileW(paths_buf[i]);
    }
    if (rc != 0)
    {
        wprintf(L"sosroster test failed\n");
    }
    return rc;
}

/* Byte builder for the .xls fixtures. */
typedef struct XlsB
{
    unsigned char *p;
    size_t n;
    size_t cap;
} XlsB;

static BOOL xb_put(XlsB *b, const void *d, size_t n)
{
    if (b->n + n > b->cap)
    {
        size_t ncap = b->cap ? b->cap * 2 : 1024;
        unsigned char *np;
        while (ncap < b->n + n)
        {
            ncap *= 2;
        }
        np = (unsigned char *)realloc(b->p, ncap);
        if (np == NULL)
        {
            return FALSE;
        }
        b->p = np;
        b->cap = ncap;
    }
    memcpy(b->p + b->n, d, n);
    b->n += n;
    return TRUE;
}

static void xb_set16(unsigned char *p, unsigned v)
{
    p[0] = (unsigned char)(v & 0xFF);
    p[1] = (unsigned char)((v >> 8) & 0xFF);
}

static void xb_set32(unsigned char *p, uint32_t v)
{
    xb_set16(p, v & 0xFFFF);
    xb_set16(p + 2, (v >> 16) & 0xFFFF);
}

static BOOL xb_u8(XlsB *b, unsigned v)
{
    unsigned char t = (unsigned char)v;
    return xb_put(b, &t, 1);
}

static BOOL xb_u16(XlsB *b, unsigned v)
{
    unsigned char t[2];
    xb_set16(t, v);
    return xb_put(b, t, 2);
}

static BOOL xb_u32(XlsB *b, uint32_t v)
{
    unsigned char t[4];
    xb_set32(t, v);
    return xb_put(b, t, 4);
}

/* One BIFF record: type, length, body. */
static BOOL xb_rec(XlsB *b, unsigned id, const XlsB *body)
{
    return xb_u16(b, id) && xb_u16(b, (unsigned)body->n) && xb_put(b, body->p, body->n);
}

/* A cell record's row / column / XF prefix (a fresh body). */
static BOOL xb_cell(XlsB *body, unsigned row, unsigned col, unsigned xf)
{
    body->n = 0;
    return xb_u16(body, row) && xb_u16(body, col) && xb_u16(body, xf);
}

/* XLUnicodeString with 8-bit characters. */
static BOOL xb_str(XlsB *b, const char *s)
{
    return xb_u16(b, (unsigned)strlen(s)) && xb_u8(b, 0) && xb_put(b, s, strlen(s));
}

/* A BIFF8 workbook stream with one worksheet ("Voters") after a chart sheet, three XFs
 * (General, a built-in date, a custom "00000"), and an SST whose last string switches to
 * 2-byte characters in a CONTINUE record. Cells: LABELSST, LABEL, NUMBER, RK (integer, x100),
 * MULRK, a FORMULA with its string result in a STRING record, BOOLERR, with row 2 written out
 * of column order. Padded with zeros to @p pad_to bytes. */
static BOOL xls_build_workbook(XlsB *wb, size_t pad_to)
{
    static const unsigned char k_garcia[] = {'G', 0, 'A', 0, 'R', 0, 'C', 0, 0xCD, 0, 'A', 0, ',', 0, ' ', 0,
                                             'J', 0, 'O', 0, 'S', 0, 0xC9, 0};
    static const unsigned char k_john[] = {',', 0, ' ', 0, 'J', 0, 'O', 0, 'H', 0, 'N', 0};
    static const unsigned char k_zero12[12] = {0};
    static const unsigned char k_zero16[16] = {0};
    XlsB r = {0};
    size_t pos_at;
    double v;
    int i;
    BOOL ok;

    wb->n = 0;
    /* globals */
    ok = xb_u16(&r, 0x0600) && xb_u16(&r, 0x0005) && xb_put(&r, k_zero12, 12) && xb_rec(wb, 0x0809, &r);
    r.n = 0;
    ok = ok && xb_u16(&r, 164) && xb_str(&r, "00000") && xb_rec(wb, 0x041E, &r);
    for (i = 0; i < 3 && ok; i++)
    {
        static const unsigned k_fmt[3] = {0, 14, 164};
        r.n = 0;
        ok = xb_u16(&r, 0) && xb_u16(&r, k_fmt[i]) && xb_put(&r, k_zero16, 16) && xb_rec(wb, 0x00E0, &r);
    }
    r.n = 0;
    ok = ok && xb_u32(&r, 0) && xb_u8(&r, 0) && xb_u8(&r, 2) && xb_u8(&r, 6) && xb_u8(&r, 0) &&
         xb_put(&r, "Chart1", 6) && xb_rec(wb, 0x0085, &r);
    r.n = 0;
    ok = ok && xb_u32(&r, 0) && xb_u8(&r, 0) && xb_u8(&r, 0) && xb_u8(&r, 6) && xb_u8(&r, 0) &&
         xb_put(&r, "Voters", 6);
    pos_at = wb->n + 4; /* the BOUNDSHEET's sheet offset, patched below */
    ok = ok && xb_rec(wb, 0x0085, &r);
    r.n = 0;
    ok = ok && xb_u32(&r, 4) && xb_u32(&r, 4) && xb_str(&r, "Voter_ID") && xb_str(&r, "Voter_Name") &&
         xb_u16(&r, 12) && xb_u8(&r, 1) && xb_put(&r, k_garcia, sizeof(k_garcia)) && xb_u16(&r, 11) &&
         xb_u8(&r, 0) && xb_put(&r, "SMITH", 5) && xb_rec(wb, 0x00FC, &r);
    r.n = 0;
    ok = ok && xb_u8(&r, 1) && xb_put(&r, k_john, sizeof(k_john)) && xb_rec(wb, 0x003C, &r);
    r.n = 0;
    ok = ok && xb_rec(wb, 0x000A, &r);
    if (!ok)
    {
        free(r.p);
        return FALSE;
    }
    xb_set32(wb->p + pos_at, (uint32_t)wb->n);

    /* the worksheet */
    r.n = 0;
    ok = xb_u16(&r, 0x0600) && xb_u16(&r, 0x0010) && xb_put(&r, k_zero12, 12) && xb_rec(wb, 0x0809, &r);
    ok = ok && xb_cell(&r, 0, 0, 0) && xb_u32(&r, 0) && xb_rec(wb, 0x00FD, &r);
    ok = ok && xb_cell(&r, 0, 1, 0) && xb_u32(&r, 1) && xb_rec(wb, 0x00FD, &r);
    ok = ok && xb_cell(&r, 0, 2, 0) && xb_str(&r, "BirthDate") && xb_rec(wb, 0x0204, &r);
    ok = ok && xb_cell(&r, 0, 3, 0) && xb_str(&r, "Postal") && xb_rec(wb, 0x0204, &r);
    v = 1121480267.0;
    ok = ok && xb_cell(&r, 1, 0, 0) && xb_put(&r, &v, 8) && xb_rec(wb, 0x0203, &r);
    ok = ok && xb_cell(&r, 1, 1, 0) && xb_u32(&r, 2) && xb_rec(wb, 0x00FD, &r);
    ok = ok && xb_cell(&r, 1, 2, 1) && xb_u32(&r, (43831u << 2) | 2u) && xb_rec(wb, 0x027E, &r);
    ok = ok && xb_cell(&r, 1, 3, 2) && xb_u32(&r, (7001u << 2) | 2u) && xb_rec(wb, 0x027E, &r);
    r.n = 0;
    ok = ok && xb_u16(&r, 2) && xb_u16(&r, 2) && xb_u16(&r, 1) && xb_u32(&r, (43832u << 2) | 2u) && xb_u16(&r, 2) &&
         xb_u32(&r, (501u << 2) | 2u) && xb_u16(&r, 3) && xb_rec(wb, 0x00BD, &r);
    ok = ok && xb_cell(&r, 2, 1, 0) && xb_u32(&r, 3) && xb_rec(wb, 0x00FD, &r);
    v = 1121480268.0;
    ok = ok && xb_cell(&r, 2, 0, 0) && xb_put(&r, &v, 8) && xb_rec(wb, 0x0203, &r);
    ok = ok && xb_cell(&r, 3, 0, 0) && xb_u32(&r, 0) && xb_u16(&r, 0) && xb_u16(&r, 0xFFFF) && xb_u16(&r, 0) &&
         xb_u32(&r, 0) && xb_u16(&r, 0) && xb_rec(wb, 0x0006, &r);
    r.n = 0;
    ok = ok && xb_str(&r, "**********") && xb_rec(wb, 0x0207, &r);
    ok = ok && xb_cell(&r, 3, 1, 0) && xb_str(&r, "DOE, JANE") && xb_rec(wb, 0x0204, &r);
    ok = ok && xb_cell(&r, 3, 2, 0) && xb_u8(&r, 0x07) && xb_u8(&r, 1) && xb_rec(wb, 0x0205, &r);
    ok = ok && xb_cell(&r, 3, 3, 0) && xb_u32(&r, (123u << 2) | 3u) && xb_rec(wb, 0x027E, &r);
    r.n = 0;
    ok = ok && xb_rec(wb, 0x000A, &r);
    while (ok && wb->n < pad_to)
    {
        ok = xb_u8(wb, 0);
    }
    free(r.p);
    return ok;
}

static void xls_dir_entry(unsigned char *e, const char *name, unsigned type, uint32_t child, uint32_t start,
                          uint32_t size)
{
    size_t k;
    for (k = 0; name[k] != '\0'; k++)
    {
        xb_set16(e + 2 * k, (unsigned char)name[k]);
    }
    xb_set16(e + 64, (unsigned)((k + 1) * 2));
    e[66] = (unsigned char)type;
    e[67] = 1;
    xb_set32(e + 68, 0xFFFFFFFFu);
    xb_set32(e + 72, 0xFFFFFFFFu);
    xb_set32(e + 76, child);
    xb_set32(e + 116, start);
    xb_set32(e + 120, size);
}

/* Wrap a workbook stream in a compound file with 512-byte sectors: in the mini stream
 * (@p mini, for a stream under 4096 bytes) or in regular sectors. */
static BOOL xls_wrap_cfb(const XlsB *wb, BOOL mini, XlsB *out)
{
    static const unsigned char k_sig[8] = {0xD0, 0xCF, 0x11, 0xE0, 0xA1, 0xB1, 0x1A, 0xE1};
    const uint32_t eoc = 0xFFFFFFFEu, free_sect = 0xFFFFFFFFu;
    uint32_t fat[128];
    unsigned char sect[512];
    size_t data_len = mini ? ((wb->n + 63) / 64) * 64 : wb->n;
    uint32_t data_sect = (uint32_t)((data_len + 511) / 512);
    uint32_t i = data_sect;
    uint32_t minifat_sid = mini ? i++ : eoc;
    uint32_t dir_sid = i++;
    uint32_t fat_sid = i++;
    BOOL ok = TRUE;

    out->n = 0;
    if (i > 128)
    {
        return FALSE;
    }
    for (i = 0; i < 128; i++)
    {
        fat[i] = free_sect;
    }
    for (i = 0; i < data_sect; i++)
    {
        fat[i] = (i + 1 < data_sect) ? i + 1 : eoc;
    }
    if (mini)
    {
        fat[minifat_sid] = eoc;
    }
    fat[dir_sid] = eoc;
    fat[fat_sid] = 0xFFFFFFFDu;

    memset(sect, 0, sizeof(sect));
    memcpy(sect, k_sig, 8);
    xb_set16(sect + 0x18, 0x3E);
    xb_set16(sect + 0x1A, 3);
    xb_set16(sect + 0x1C, 0xFFFE);
    xb_set16(sect + 0x1E, 9);
    xb_set16(sect + 0x20, 6);
    xb_set32(sect + 0x2C, 1);
    xb_set32(sect + 0x30, dir_sid);
    xb_set32(sect + 0x38, 4096);
    xb_set32(sect + 0x3C, mini ? minifat_sid : eoc);
    xb_set32(sect + 0x40, mini ? 1u : 0u);
    xb_set32(sect + 0x44, eoc);
    xb_set32(sect + 0x4C, fat_sid);
    for (i = 1; i < 109; i++)
    {
        xb_set32(sect + 0x4C + 4 * i, free_sect);
    }
    ok = xb_put(out, sect, 512);
    for (i = 0; i < data_sect && ok; i++)
    {
        size_t off = (size_t)i * 512;
        size_t k = (wb->n > off) ? ((wb->n - off < 512) ? wb->n - off : 512) : 0;
        memset(sect, 0, sizeof(sect));
        memcpy(sect, wb->p + off, k);
        ok = xb_put(out, sect, 512);
    }
    if (mini && ok)
    {
        uint32_t nm = (uint32_t)(data_len / 64);
        memset(sect, 0xFF, sizeof(sect));
        for (i = 0; i < nm; i++)
        {
            xb_set32(sect + 4 * i, (i + 1 < nm) ? i + 1 : eoc);
        }
        ok = xb_put(out, sect, 512);
    }
    memset(sect, 0, sizeof(sect));
    xls_dir_entry(sect, "Root Entry", 5, 1, mini ? 0 : eoc, mini ? (uint32_t)data_len : 0);
    xls_dir_entry(sect + 128, "Workbook", 2, 0xFFFFFFFFu, 0, (uint32_t)wb->n);
    for (i = 2; i < 4; i++)
    {
        xb_set32(sect + 128 * i + 68, 0xFFFFFFFFu);
        xb_set32(sect + 128 * i + 72, 0xFFFFFFFFu);
        xb_set32(sect + 128 * i + 76, 0xFFFFFFFFu);
    }
    ok = ok && xb_put(out, sect, 512);
    for (i = 0; i < 128; i++)
    {
        xb_set32(sect + 4 * i, fat[i]);
    }
    return ok && xb_put(out, sect, 512);
}

/* Rows collected from a workbook read. */
typedef struct XlsRows
{
    char cell[8][4][32];
    uint32_t width[8];
    uint32_t n;
} XlsRows;

static BOOL xls_rows_sink(void *ctx, const char *const *cells, uint32_t ncells)
{
    XlsRows *r = (XlsRows *)ctx;
    uint32_t c;
    if (r->n >= 8)
    {
        return FALSE;
    }
    r->width[r->n] = ncells;
    for (c = 0; c < ncells && c < 4; c++)
    {
        StringCchCopyA(r->cell[r->n][c], 32, cells[c]);
    }
    r->n++;
    return TRUE;
}

/* Sheets and rows from EeXlsx_ReadAllSheetsMem. */
typedef struct XlsAll
{
    XlsRows rows;
    int sheets;
    char name[64];
} XlsAll;

static BOOL xls_all_sheet(void *ctx, int index, const char *name)
{
    XlsAll *a = (XlsAll *)ctx;
    (void)index;
    a->sheets++;
    StringCchCopyA(a->name, ARRAYSIZE(a->name), name);
    return TRUE;
}

static BOOL xls_all_row(void *ctx, const char *const *cells, uint32_t ncells)
{
    return xls_rows_sink(&((XlsAll *)ctx)->rows, cells, ncells);
}

/* Legacy Excel 97-2003 workbooks (tag: xls): a compound file with the workbook stream in
 * regular sectors and one in the mini stream, read through the .xls API and the .xlsx
 * entry points; then a voter-list load and a Jefferson County roster load of .xls files
 * (a mail list whose file name holds a date range, and a masked Voter ID). */
static int test_xls(void)
{
    static const char *const k_want[4][4] = {{"Voter_ID", "Voter_Name", "BirthDate", "Postal"},
                                             {"1121480267", "GARC\xC3\x8D" "A, JOS\xC3\x89", "2020-01-01", "07001"},
                                             {"1121480268", "SMITH, JOHN", "2020-01-02", "00501"},
                                             {"**********", "DOE, JANE", "#DIV/0!", "1.23"}};
    XlsB wb = {0}, file = {0};
    wchar_t names[4][EE_XLSX_SHEET_NAME_CCH];
    wchar_t err[256] = L"";
    wchar_t dir[MAX_PATH];
    wchar_t list_path[MAX_PATH];
    wchar_t roster_path[MAX_PATH];
    const wchar_t *paths[1];
    EeVoterTable t;
    EeRosterLoadInfo info;
    int count = 0;
    int pass;
    int rc = 1;

    EeVoterTable_Init(&t);
    ZeroMemory(&info, sizeof(info));
    GetTempPathW(MAX_PATH, dir);
    StringCchPrintfW(list_path, MAX_PATH, L"%see_xls_list.xls", dir);
    StringCchPrintfW(roster_path, MAX_PATH, L"%sJeffersonCountyMailBallotsReceived11032026-01012026to10232026.xls",
                     dir);
    for (pass = 0; pass < 2; pass++)
    {
        BOOL mini = (pass == 1);
        XlsRows rows;
        XlsAll all;
        uint32_t r, c;
        ZeroMemory(&rows, sizeof(rows));
        if (!xls_build_workbook(&wb, mini ? 0 : 5000) || !xls_wrap_cfb(&wb, mini, &file))
        {
            wprintf(L"xls: could not author the workbook\n");
            goto done;
        }
        if (!EeXls_IsCompoundFile(file.p, file.n) || EeXls_IsCompoundFile("PK\x03\x04", 4))
        {
            wprintf(L"xls: signature test\n");
            goto done;
        }
        if (EeXls_ListSheetsMem(file.p, file.n, names, 4, &count, err, ARRAYSIZE(err)) != EeLoadStatus_Ok ||
            count != 1 || wcscmp(names[0], L"Voters") != 0)
        {
            wprintf(L"xls: sheets (mini %d) count %d err %s\n", mini, count, err);
            goto done;
        }
        if (EeXlsx_ListSheetsMem(file.p, file.n, names, 4, &count, err, ARRAYSIZE(err)) != EeLoadStatus_Ok ||
            count != 1)
        {
            wprintf(L"xls: sheets through the .xlsx entry point (mini %d): %s\n", mini, err);
            goto done;
        }
        if ((mini ? EeXlsx_ReadSheetMem(file.p, file.n, 0, xls_rows_sink, &rows, NULL, NULL, NULL, err,
                                        ARRAYSIZE(err))
                  : EeXls_ReadSheetMem(file.p, file.n, 0, xls_rows_sink, &rows, NULL, NULL, NULL, err,
                                       ARRAYSIZE(err))) != EeLoadStatus_Ok ||
            rows.n != 4)
        {
            wprintf(L"xls: read (mini %d) rows %u err %s\n", mini, rows.n, err);
            goto done;
        }
        for (r = 0; r < 4; r++)
        {
            for (c = 0; c < 4; c++)
            {
                if (rows.width[r] != 4 || strcmp(rows.cell[r][c], k_want[r][c]) != 0)
                {
                    wprintf(L"xls: (mini %d) row %u col %u = '%S', want '%S'\n", mini, r, c, rows.cell[r][c],
                            k_want[r][c]);
                    goto done;
                }
            }
        }
        if (EeXls_ReadSheetMem(file.p, file.n, 1, xls_rows_sink, &rows, NULL, NULL, NULL, err, ARRAYSIZE(err)) !=
            EeLoadStatus_Error)
        {
            wprintf(L"xls: sheet 1 should not exist\n");
            goto done;
        }
        /* Every sheet in one pass (the .xlsx entry point hands a compound file over). */
        ZeroMemory(&all, sizeof(all));
        if (EeXlsx_ReadAllSheetsMem(file.p, file.n, xls_all_sheet, xls_all_row, &all, NULL, err,
                                    ARRAYSIZE(err)) != EeLoadStatus_Ok ||
            all.sheets != 1 || strcmp(all.name, "Voters") != 0 || all.rows.n != 4 ||
            strcmp(all.rows.cell[3][3], k_want[3][3]) != 0)
        {
            wprintf(L"xls: read all (mini %d) sheets %d rows %u err %s\n", mini, all.sheets, all.rows.n, err);
            goto done;
        }
    }

    /* Voter list: File > Load Voter List reads an .xls like an .xlsx. */
    if (!cvr_write_bytes(list_path, file.p, file.n) ||
        EeVoterTable_LoadFromFile(list_path, &t, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok ||
        t.row_count != 3)
    {
        wprintf(L"xls: voter list load rows %u err %s\n", t.row_count, err);
        goto done;
    }
    EeVoterTable_Clear(&t);

    /* Roster: the mail list's date is the end of its range; a masked ID is a voter without one. */
    paths[0] = roster_path;
    if (!cvr_write_bytes(roster_path, file.p, file.n) ||
        EeRoster_LoadFiles(paths, 1, &t, &info, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"xls: roster load failed: %s\n", err);
        goto done;
    }
    if (t.row_count != 3 || info.rows_non_voter != 0 || info.method_rows[EE_VM_MAIL] != 3)
    {
        wprintf(L"xls: roster rows %u nonvoter %u mail %u\n", t.row_count, info.rows_non_voter,
                info.method_rows[EE_VM_MAIL]);
        goto done;
    }
    if (!rt_expect(&t, L"GARCÍA", L"JOSÉ", L"VUID", L"1121480267") ||
        !rt_expect(&t, L"GARCÍA", L"JOSÉ", L"Date Voted", L"10/23/2026") ||
        !rt_expect(&t, L"SMITH", L"JOHN", L"BirthDate", L"2020-01-02") ||
        !rt_expect(&t, L"DOE", L"JANE", L"VUID", L"") || !rt_expect(&t, L"DOE", L"JANE", L"Voting Method", L"Mail Ballot"))
    {
        goto done;
    }
    rc = 0;
    wprintf(L"xls ok\n");

done:
    EeRoster_FreeInfo(&info);
    EeVoterTable_Clear(&t);
    DeleteFileW(list_path);
    DeleteFileW(roster_path);
    free(wb.p);
    free(file.p);
    if (rc != 0)
    {
        wprintf(L"xls test failed\n");
    }
    return rc;
}

/* Export Filter / Load Filter (tag: filterfile): EeFilter_SaveFile writes CSV and TSV with
 * quoting (a comma, a quote, a trailing space, an empty value); EeFilter_LoadFile reads them
 * back into a window whose columns are in another order, picks the saved Column Number among
 * two columns with one title, skips a rule for a missing column and (for a CVR window) a
 * relation other than is / is not, keeps a disabled rule disabled, and refuses a file that is
 * not a saved filter. */
static int test_filter_file(void)
{
    static const EeFilterColumnRef k_save_cols[] = {
        {L"VUID", 0}, {L"Precinct", 1}, {L"MAIL_CITY", 2}, {L"Precinct", 3}, {L"Name", 4}};
    /* the "other file": the same titles in another order, no Name column */
    static const EeFilterColumnRef k_load_cols[] = {
        {L"Precinct", 10}, {L"mail_city", 11}, {L"VUID", 12}, {L"Precinct", 13}};
    static const struct
    {
        uint32_t column;
        EeFilterRelation rel;
        EeFilterAction act;
        BOOL enabled;
        const wchar_t *value;
    } k_rules[] = {
        {2, EeRel_Is, EeFilt_Exclude, TRUE, L"AUSTIN "},
        {2, EeRel_Is, EeFilt_Exclude, TRUE, L""},
        {4, EeRel_Contains, EeFilt_Include, TRUE, L"SMITH, \"JR\""},
        {3, EeRel_BeginsWith, EeFilt_Include, FALSE, L"1\t2"},
        {0, EeRel_IsNot, EeFilt_Exclude, TRUE, L"1000000001"},
    };
    wchar_t dir[MAX_PATH], csv[MAX_PATH], tsv[MAX_PATH], bad[MAX_PATH];
    wchar_t err[256] = L"";
    wchar_t skipped[1024];
    EeFilterSet set, got;
    uint32_t nskip = 0;
    int i, pass;
    int rc = 1;

    EeFilter_Init(&set);
    EeFilter_Init(&got);
    GetTempPathW(MAX_PATH, dir);
    StringCchPrintfW(csv, MAX_PATH, L"%see_test.filter.csv", dir);
    StringCchPrintfW(tsv, MAX_PATH, L"%see_test.filter.tsv", dir);
    StringCchPrintfW(bad, MAX_PATH, L"%see_test_notfilter.csv", dir);
    for (i = 0; i < (int)ARRAYSIZE(k_rules); i++)
    {
        EeFilterRule r;
        ZeroMemory(&r, sizeof(r));
        r.column = k_rules[i].column;
        r.relation = k_rules[i].rel;
        r.action = k_rules[i].act;
        r.enabled = k_rules[i].enabled;
        StringCchCopyW(r.value, ARRAYSIZE(r.value), k_rules[i].value);
        EeFilter_Add(&set, &r);
    }
    for (pass = 0; pass < 2; pass++)
    {
        const wchar_t *path = pass == 0 ? csv : tsv;
        if (!EeFilter_SaveFile(path, &set, k_save_cols, ARRAYSIZE(k_save_cols), pass == 0 ? L',' : L'\t', err,
                               ARRAYSIZE(err)))
        {
            wprintf(L"filterfile: save failed: %s\n", err);
            goto done;
        }
        if (!EeFilter_LoadFile(path, k_load_cols, ARRAYSIZE(k_load_cols), EE_FILTER_REL_ALL, &got, &nskip, skipped,
                               ARRAYSIZE(skipped), err, ARRAYSIZE(err)))
        {
            wprintf(L"filterfile: load failed: %s\n", err);
            goto done;
        }
        /* the Name rule is skipped (no such column); the rest map to the other file's columns */
        if (got.count != 4 || nskip != 1 || wcsstr(skipped, L"Name") == NULL ||
            got.rules[0].column != 11 || wcscmp(got.rules[0].value, L"AUSTIN ") != 0 ||
            got.rules[0].action != EeFilt_Exclude || got.rules[0].relation != EeRel_Is ||
            got.rules[1].column != 11 || got.rules[1].value[0] != L'\0' ||
            got.rules[2].column != 13 || wcscmp(got.rules[2].value, L"1\t2") != 0 ||
            got.rules[2].relation != EeRel_BeginsWith || got.rules[2].enabled ||
            got.rules[3].column != 12 || got.rules[3].relation != EeRel_IsNot || !got.rules[3].enabled)
        {
            wprintf(L"filterfile: pass %d: %u rules, %u skipped (%s)\n", pass, got.count, nskip, skipped);
            for (i = 0; i < (int)got.count; i++)
            {
                wprintf(L"  col %u rel %d act %d en %d '%s'\n", got.rules[i].column, (int)got.rules[i].relation,
                        (int)got.rules[i].action, got.rules[i].enabled, got.rules[i].value);
            }
            goto done;
        }
    }
    /* A CVR window takes only is / is not; the Name column exists there under its title. */
    if (!EeFilter_LoadFile(csv, k_save_cols, ARRAYSIZE(k_save_cols), EE_FILTER_REL_EQUALITY, &got, &nskip, skipped,
                           ARRAYSIZE(skipped), err, ARRAYSIZE(err)) ||
        got.count != 3 || nskip != 2 || wcsstr(skipped, L"\"is not\"") == NULL ||
        wcscmp(got.rules[2].value, L"1000000001") != 0)
    {
        wprintf(L"filterfile: CVR load %u rules, %u skipped (%s) %s\n", got.count, nskip, skipped, err);
        goto done;
    }
    /* the quoted value with a comma and quotes round-trips exactly into the same columns */
    if (!EeFilter_LoadFile(csv, k_save_cols, ARRAYSIZE(k_save_cols), EE_FILTER_REL_ALL, &got, &nskip, skipped,
                           ARRAYSIZE(skipped), err, ARRAYSIZE(err)) ||
        got.count != 5 || nskip != 0 || got.rules[2].column != 4 || wcscmp(got.rules[2].value, L"SMITH, \"JR\"") != 0 ||
        got.rules[3].column != 3)
    {
        wprintf(L"filterfile: same-column load %u rules %u skipped\n", got.count, nskip);
        goto done;
    }
    /* A CVR filter saved with a name on two lines (before 1.6.5) finds the name on one. */
    {
        static const EeFilterColumnRef k_cvr_cols[] = {{L"Precinct", 0}, {L"US Rep, District 12", 1}};
        static const char *k_two = "Column,Column Number,Relation,Value,Action,Enabled\r\n"
                                   "\"US Rep,\r\nDistrict 12\",9,is,\"Dee Hall \r\nEli Moss\",Include,Yes\r\n";
        if (!cvr_write_bytes(bad, k_two, strlen(k_two)) ||
            !EeFilter_LoadFile(bad, k_cvr_cols, ARRAYSIZE(k_cvr_cols), EE_FILTER_REL_EQUALITY, &got, &nskip, skipped,
                               ARRAYSIZE(skipped), err, ARRAYSIZE(err)) ||
            got.count != 1 || nskip != 0 || got.rules[0].column != 1 ||
            wcscmp(got.rules[0].value, L"Dee Hall Eli Moss") != 0)
        {
            wprintf(L"filterfile: two-line names: %u rules %u skipped (%s) %s\n", got.count, nskip, skipped, err);
            goto done;
        }
    }
    if (!cvr_write_bytes(bad, "VUID,LAST_NAME\r\n1000000001,SMITH\r\n", 34) ||
        EeFilter_LoadFile(bad, k_save_cols, ARRAYSIZE(k_save_cols), EE_FILTER_REL_ALL, &got, &nskip, skipped,
                          ARRAYSIZE(skipped), err, ARRAYSIZE(err)) ||
        got.count != 0 || wcsstr(err, L"not a saved Election Explorer filter") == NULL)
    {
        wprintf(L"filterfile: a voter list was not refused (%s)\n", err);
        goto done;
    }
    rc = 0;
    wprintf(L"filterfile ok\n");
done:
    EeFilter_Clear(&set);
    EeFilter_Clear(&got);
    DeleteFileW(csv);
    DeleteFileW(tsv);
    DeleteFileW(bad);
    if (rc != 0)
    {
        wprintf(L"filterfile test failed\n");
    }
    return rc;
}

/* --- Election results (ee_results.c) ------------------------------------- */

/* A detail.txt line: pipe-separated cells, each padded to Clarity's 30 characters. */
static void res_txt_line(RtBuf *b, const char *cells)
{
    const char *p = cells;
    for (;;)
    {
        const char *e = strchr(p, '|');
        size_t n = e != NULL ? (size_t)(e - p) : strlen(p);
        size_t i;
        rt_cat(b, p, n);
        if (e == NULL)
        {
            break;
        }
        /* pad by characters, not bytes: count UTF-8 lead bytes */
        {
            size_t chars = 0;
            for (i = 0; i < n; i++)
            {
                if (((unsigned char)p[i] & 0xC0) != 0x80)
                {
                    chars++;
                }
            }
            for (; chars < 30; chars++)
            {
                rt_cat(b, " ", 1);
            }
        }
        p = e + 1;
    }
    rt_cats(b, "\r\n");
}

/* A worksheet in Excel 2003 XML Spreadsheet form from pipe rows (blank cells skipped
 * with ss:Index). */
static void res_sml_sheet(RtBuf *b, const char *name, const char *const *rows, int n)
{
    int r;
    rt_cats(b, "<ss:Worksheet ss:Name=\"");
    rt_cats(b, name);
    rt_cats(b, "\"><ss:Table>\r\n");
    for (r = 0; r < n; r++)
    {
        const char *p = rows[r];
        int c = 0;
        BOOL skipped = FALSE;
        rt_cats(b, "<ss:Row>");
        for (;;)
        {
            const char *e = strchr(p, '|');
            size_t len = e != NULL ? (size_t)(e - p) : strlen(p);
            if (len > 0)
            {
                char tmp[48];
                if (skipped)
                {
                    StringCchPrintfA(tmp, ARRAYSIZE(tmp), "<ss:Cell ss:Index=\"%d\">", c + 1);
                    rt_cats(b, tmp);
                }
                else
                {
                    rt_cats(b, "<ss:Cell>");
                }
                rt_cats(b, "<ss:Data ss:Type=\"String\">");
                rt_cat(b, p, len);
                rt_cats(b, "</ss:Data></ss:Cell>");
                skipped = FALSE;
            }
            else
            {
                skipped = TRUE;
            }
            c++;
            if (e == NULL)
            {
                break;
            }
            p = e + 1;
        }
        rt_cats(b, "</ss:Row>\r\n");
    }
    rt_cats(b, "</ss:Table></ss:Worksheet>\r\n");
}

/* Mayor: Alice 13/7 and Bob 7/4 in precincts 101/102 (Mail+Early); two contests both
 * named "City of X, Council" with one choice each (Carol 8, Dan 6). */
static const char *const k_res_turnout[] = {
    "Precinct|Registered Voters|Mail|Early|Ballots Cast|Voter Turnout", "101|100|5|20|25|25.00%",
    "102|80|1|11|12|15.00%", "Total:|180|6|31|37|20.56%"};
static const char *const k_res_mayor[] = {
    "City of X, Mayor ( 1)", "||Alice|||Bob Nguy\xE1\xBB\x85n",
    "Precinct|Registered Voters|Mail|Early|Total Votes|Mail|Early|Total Votes|Total",
    "101|100|3|10|13|2|5|7|20", "102|80|1|6|7|0|4|4|11", "Total:|180|4|16|20|2|9|11|31"};
static const char *const k_res_carol[] = {"City of X, Council ( 1)", "||Carol",
                                          "Precinct|Registered Voters|Mail|Early|Total Votes|Total",
                                          "101|100|1|2|3|3", "102|80|2|3|5|5", "Total:|180|3|5|8|8"};
static const char *const k_res_dan[] = {"City of X, Council ( 1)", "||Dan Smith",
                                        "Precinct|Registered Voters|Mail|Early|Total Votes|Total",
                                        "101|100|0|4|4|4", "102|80|1|1|2|2", "Total:|180|1|5|6|6"};

static const char k_res_xml[] =
    "\xEF\xBB\xBF<?xml version=\"1.0\" encoding=\"utf-8\"?>\r\n<!--Election result snapshot-->\r\n"
    "<ElectionResult><Timestamp>1/9/2026 1:00:00 PM CST</Timestamp>"
    "<ElectionName>Test &amp; Special Election</ElectionName><ElectionDate>1/1/2026</ElectionDate>"
    "<Region>Test</Region><VoterTurnout totalVoters=\"180\" ballotsCast=\"37\" voterTurnout=\"20.56\">"
    "<Precincts><Precinct name=\"101\" totalVoters=\"100\" ballotsCast=\"25\" voterTurnout=\"25.00\" />"
    "<Precinct name=\"102\" totalVoters=\"80\" ballotsCast=\"12\" voterTurnout=\"15.00\" />"
    "</Precincts></VoterTurnout>"
    "<Contest key=\"1\" text=\"City of X, Mayor\" voteFor=\"1\" isQuestion=\"false\">"
    "<VoteType name=\"regVotersCounty\" votes=\"0\"><Precinct name=\"101\" votes=\"0\" /></VoteType>"
    "<Choice key=\"1\" text=\"Alice\" party=\"NON\" totalVotes=\"20\">"
    "<VoteType name=\"Mail\" votes=\"4\"><Precinct name=\"101\" votes=\"3\" /><Precinct name=\"102\" "
    "votes=\"1\" /></VoteType><VoteType name=\"Early\" votes=\"16\"><Precinct name=\"101\" votes=\"10\" />"
    "<Precinct name=\"102\" votes=\"6\" /></VoteType></Choice>"
    "<Choice key=\"2\" text=\"Bob Nguy&#7877;n\" party=\"NON\" totalVotes=\"11\">"
    "<VoteType name=\"Mail\" votes=\"2\"><Precinct name=\"101\" votes=\"2\" /><Precinct name=\"102\" "
    "votes=\"0\" /></VoteType><VoteType name=\"Early\" votes=\"9\"><Precinct name=\"101\" votes=\"5\" />"
    "<Precinct name=\"102\" votes=\"4\" /></VoteType></Choice></Contest>"
    "<Contest key=\"2\" text=\"City of X, Council\" voteFor=\"1\" isQuestion=\"false\">"
    "<Choice key=\"1\" text=\"Carol\" party=\"NON\" totalVotes=\"8\">"
    "<VoteType name=\"Mail\" votes=\"3\"><Precinct name=\"101\" votes=\"1\" /><Precinct name=\"102\" "
    "votes=\"2\" /></VoteType><VoteType name=\"Early\" votes=\"5\"><Precinct name=\"101\" votes=\"2\" />"
    "<Precinct name=\"102\" votes=\"3\" /></VoteType></Choice></Contest>"
    "<Contest key=\"3\" text=\"City of X, Council\" voteFor=\"1\" isQuestion=\"false\">"
    "<VoteType name=\"Undervotes\" votes=\"3\"><Precinct name=\"101\" votes=\"2\" /><Precinct name=\"102\" "
    "votes=\"1\" /></VoteType><VoteType name=\"Overvotes\" votes=\"1\"><Precinct name=\"101\" votes=\"0\" />"
    "<Precinct name=\"102\" votes=\"1\" /></VoteType>"
    "<Choice key=\"1\" text=\"Dan   Smith\" party=\"NON\" totalVotes=\"6\">"
    "<VoteType name=\"Mail\" votes=\"1\"><Precinct name=\"101\" votes=\"0\" /><Precinct name=\"102\" "
    "votes=\"1\" /></VoteType><VoteType name=\"Early\" votes=\"5\"><Precinct name=\"101\" votes=\"4\" />"
    "<Precinct name=\"102\" votes=\"1\" /></VoteType></Choice></Contest></ElectionResult>\r\n";

/* summary.csv as a Windows-1252 export writes it: the "?" stands for a character it lacks. */
static const char k_res_summary[] =
    "\"line number\",\"contest name\",\"choice name\",\"party name\",\"total votes\",\"percent of votes\","
    "\"registered voters\",\"ballots cast\",\"num Precinct total\",\"num Precinct rptg\",\"over votes\","
    "\"under votes\"\r\n"
    "1,\"City of X, Mayor (Vote For 1)\",\"Alice\",\"NON\",20,64.52,180,37,2,2,\"0\",\"0\"\r\n"
    "2,\"City of X, Mayor (Vote For 1)\",\"Bob Nguy?n\",\"NON\",11,35.48,180,37,2,2,\"0\",\"0\"\r\n"
    "3,\"City of X, Council (Vote For 1)\",\"Carol\",\"NON\",8,100.00,180,37,2,2,\"0\",\"0\"\r\n"
    "4,\"City of X, Council (Vote For 1)\",\"Dan Smith\",\"NON\",6,100.00,180,37,2,2,\"0\",\"0\"\r\n";

static int res_counts_equal(const EeResults *a, const EeResults *b)
{
    uint32_t c;
    if (a->ncontests != b->ncontests || a->nchoices != b->nchoices || a->nprecincts != b->nprecincts ||
        a->nvt != b->nvt)
    {
        return 0;
    }
    for (c = 0; c < a->ncontests; c++)
    {
        const EeResultsContest *x = &a->contests[c], *y = &b->contests[c];
        size_t cells = (size_t)x->nchoices * x->npre * EE_RESULTS_NVT(a);
        uint32_t k;
        if (wcscmp(x->title, y->title) != 0 || x->vote_for != y->vote_for || x->npre != y->npre ||
            (x->counts == NULL) != (y->counts == NULL) ||
            (x->counts != NULL && memcmp(x->counts, y->counts, cells * sizeof(int32_t)) != 0))
        {
            return 0;
        }
        for (k = 0; k < x->nchoices; k++)
        {
            if (wcscmp(a->choices[x->first_choice + k].name, b->choices[y->first_choice + k].name) != 0 ||
                a->choices[x->first_choice + k].total != b->choices[y->first_choice + k].total)
            {
                return 0;
            }
        }
    }
    return 1;
}

static BOOL res_load(const wchar_t *const *paths, uint32_t n, EeResults **out, uint32_t *nout, wchar_t *err)
{
    return EeResults_LoadFiles(paths, n, out, nout, NULL, NULL, NULL, err, 512) == EeLoadStatus_Ok;
}

/* Clarity results: summary.csv, detail.txt, detail.xlsx and detail.xml of one election load
 * as one result, cross-checked with no differences; each detail file alone (also detail.xls
 * as an Excel 2003 XML Spreadsheet) gives the same counts; summary.csv alone splits two same-named
 * contests; a changed total is flagged; precinct / vote-type tabulation; the long-form
 * export reloads exactly (also filtered); other elections group apart; a ZIP is read
 * (tag: results). */
static int test_results(void)
{
    wchar_t dir[MAX_PATH];
    wchar_t p_sum[MAX_PATH], p_txt[MAX_PATH], p_xlsx[MAX_PATH], p_xls[MAX_PATH], p_xml[MAX_PATH];
    wchar_t p_bad[MAX_PATH], p_zip[MAX_PATH], p_exp[MAX_PATH], p_oth[MAX_PATH];
    wchar_t err[512] = L"";
    RtBuf txt = {0}, sml = {0};
    void *xlsx = NULL;
    size_t xlsx_size = 0;
    const char *sheet_names[5] = {"Table of Contents", "Registered Voters", "2", "3", "4"};
    char *sheets[5] = {NULL, NULL, NULL, NULL, NULL};
    static const char *const k_toc[] = {"", "", "Table of Contents", "Page|Contest", "1|Registered Voters",
                                        "2|City of X, Mayor ( 1)"};
    EeResults *all = NULL, *one = NULL, *ref = NULL;
    uint32_t nall = 0, none = 0, nref = 0;
    const wchar_t *paths[5];
    int64_t tot[8], ovr[4], und[4];
    uint8_t pmask[2], vmask[2];
    char *buf = NULL;
    size_t len = 0;
    int i;
    int rc = 1;

    GetTempPathW(MAX_PATH, dir);
    StringCchPrintfW(p_sum, MAX_PATH, L"%sT_summary.csv", dir);
    StringCchPrintfW(p_txt, MAX_PATH, L"%sT_detail.txt", dir);
    StringCchPrintfW(p_xlsx, MAX_PATH, L"%sT_detail.xlsx", dir);
    StringCchPrintfW(p_xls, MAX_PATH, L"%sT_detail.xls", dir);
    StringCchPrintfW(p_xml, MAX_PATH, L"%sT_detail.xml", dir);
    StringCchPrintfW(p_bad, MAX_PATH, L"%sT_bad_summary.csv", dir);
    StringCchPrintfW(p_zip, MAX_PATH, L"%sT_summary.zip", dir);
    StringCchPrintfW(p_exp, MAX_PATH, L"%sT_export.csv", dir);
    StringCchPrintfW(p_oth, MAX_PATH, L"%sO_summary.csv", dir);

    /* detail.txt */
    rt_cats(&txt, "\r\n\r\n");
    for (i = 0; i < (int)ARRAYSIZE(k_res_turnout); i++)
    {
        /* the TXT turnout table has no vote-type columns */
        static const char *const k_t[] = {"Precinct|Registered Voters|Ballots Cast|Voter Turnout",
                                          "101|100|25|25.00%", "102|80|12|15.00%", "Total:|180|37|20.56%"};
        res_txt_line(&txt, k_t[i]);
    }
    {
        const char *const *blocks[3] = {k_res_mayor, k_res_carol, k_res_dan};
        for (i = 0; i < 3; i++)
        {
            int r;
            rt_cats(&txt, "\r\n                                        ");
            rt_cats(&txt, blocks[i][0]);
            rt_cats(&txt, "\r\n");
            /* names line: each name at its group's first 30-character column */
            {
                RtBuf nl = {0};
                const char *p = blocks[i][1];
                int col = 0;
                for (;;)
                {
                    const char *e = strchr(p, '|');
                    size_t n = e != NULL ? (size_t)(e - p) : strlen(p);
                    while ((int)(nl.len) < col * 30)
                    {
                        rt_cat(&nl, " ", 1);
                    }
                    rt_cat(&nl, p, n);
                    col++;
                    if (e == NULL)
                    {
                        break; /* the last name may hold a multi-byte character: nothing follows */
                    }
                    p = e + 1;
                }
                rt_cat(&txt, nl.p, nl.len);
                free(nl.p);
            }
            rt_cats(&txt, "\r\n");
            for (r = 2; r < 6; r++)
            {
                char line[256];
                StringCchCopyA(line, ARRAYSIZE(line), blocks[i][r]);
                if (strncmp(line, "Total:", 6) == 0)
                {
                    /* the TXT writes "Totals:" in contest tables */
                    char tmp[256];
                    StringCchPrintfA(tmp, ARRAYSIZE(tmp), "Totals:%s", line + 6);
                    StringCchCopyA(line, ARRAYSIZE(line), tmp);
                }
                if (r == 2)
                {
                    /* the TXT header says "Total" where the workbook says "Total Votes" */
                    char tmp[256];
                    char *q;
                    StringCchCopyA(tmp, ARRAYSIZE(tmp), line);
                    while ((q = strstr(tmp, "Total Votes")) != NULL)
                    {
                        memmove(q + 5, q + 11, strlen(q + 11) + 1);
                    }
                    StringCchCopyA(line, ARRAYSIZE(line), tmp);
                }
                res_txt_line(&txt, line);
            }
        }
    }

    /* detail.xlsx */
    sheets[0] = rt_sheet_xml(k_toc, ARRAYSIZE(k_toc));
    sheets[1] = rt_sheet_xml(k_res_turnout, ARRAYSIZE(k_res_turnout));
    sheets[2] = rt_sheet_xml(k_res_mayor, ARRAYSIZE(k_res_mayor));
    sheets[3] = rt_sheet_xml(k_res_carol, ARRAYSIZE(k_res_carol));
    sheets[4] = rt_sheet_xml(k_res_dan, ARRAYSIZE(k_res_dan));

    /* detail.xls as an Excel 2003 XML Spreadsheet (Clarity before 2025). The Mayor sheet is
     * written by hand so its names row uses MergeAcross (and empty self-closed Data) the way
     * Clarity's does; the other sheets use ss:Index for skipped cells. */
    rt_cats(&sml, "\xEF\xBB\xBF<?xml version='1.0'?>\r\n<?mso-application progid='Excel.Sheet'?>\r\n"
                  "<ss:Workbook xmlns:ss=\"urn:schemas-microsoft-com:office:spreadsheet\">\r\n");
    res_sml_sheet(&sml, "Table of Contents", k_toc, ARRAYSIZE(k_toc));
    res_sml_sheet(&sml, "Registered Voters", k_res_turnout, ARRAYSIZE(k_res_turnout));
    rt_cats(&sml, "<ss:Worksheet ss:Name=\"2\"><ss:Table><ss:Row><ss:Cell ss:MergeAcross=\"4\"><ss:Data "
                  "ss:Type=\"String\">City of X, Mayor ( 1)</ss:Data></ss:Cell></ss:Row>"
                  "<ss:Row><ss:Cell><ss:Data ss:Type=\"String\" /></ss:Cell><ss:Cell><ss:Data "
                  "ss:Type=\"String\" /></ss:Cell><ss:Cell ss:MergeAcross=\"2\"><ss:Data ss:Type=\"String\">"
                  "Alice</ss:Data></ss:Cell><ss:Cell ss:MergeAcross=\"2\"><ss:Data ss:Type=\"String\">Bob "
                  "Nguy\xE1\xBB\x85n</ss:Data></ss:Cell></ss:Row>\r\n");
    {
        /* the Mayor sheet's header and data rows, taken from a generated sheet */
        RtBuf tmp = {0};
        const char *a, *e;
        res_sml_sheet(&tmp, "x", k_res_mayor + 2, 4);
        a = tmp.p != NULL ? strstr(tmp.p, "<ss:Row>") : NULL;
        e = tmp.p != NULL ? strstr(tmp.p, "</ss:Table>") : NULL;
        if (a != NULL && e != NULL)
        {
            rt_cat(&sml, a, (size_t)(e - a));
        }
        free(tmp.p);
    }
    rt_cats(&sml, "</ss:Table></ss:Worksheet>\r\n");
    res_sml_sheet(&sml, "3", k_res_carol, ARRAYSIZE(k_res_carol));
    res_sml_sheet(&sml, "4", k_res_dan, ARRAYSIZE(k_res_dan));
    rt_cats(&sml, "</ss:Workbook>\r\n");

    if (txt.p == NULL || sml.p == NULL || sheets[0] == NULL || sheets[4] == NULL ||
        !rt_xlsx(sheet_names, sheets, 5, &xlsx, &xlsx_size) ||
        !cvr_write_bytes(p_sum, k_res_summary, strlen(k_res_summary)) ||
        !cvr_write_bytes(p_txt, txt.p, txt.len) || !cvr_write_bytes(p_xlsx, xlsx, xlsx_size) ||
        !cvr_write_bytes(p_xls, sml.p, sml.len) || !cvr_write_bytes(p_xml, k_res_xml, strlen(k_res_xml)))
    {
        wprintf(L"results: could not author the fixtures\n");
        goto done;
    }

    /* Names: case, spaces and the Windows-1252 '?' (also for a surrogate pair). */
    if (!EeResults_NamesMatch(L"Bob Nguy?n", L"Bob Nguy\x1EC5n") ||
        !EeResults_NamesMatch(L" bob  NGUYEN", L"Bob Nguyen") || EeResults_NamesMatch(L"Bob", L"Bobby") ||
        !EeResults_NamesMatch(L"A?B", L"A\xD83D\xDE00" L"B") || EeResults_NamesMatch(L"AB", L"A B") ||
        !EeResults_NamesMatch(L"Jos\xE9 'Chito' Vela", L"Jos\xE9 \"Chito\" Vela") ||
        !EeResults_NamesMatch(L"\x201CLulu\x201D", L"'Lulu'") || EeResults_NamesMatch(L"Lulu'", L"Lulus"))
    {
        wprintf(L"results: name matching\n");
        goto done;
    }

    /* Four files: one result, the XML shown, no differences. (The .xls and the .xlsx are
     * both the XLS format, and a group holds one file of each format.) */
    paths[0] = p_sum;
    paths[1] = p_txt;
    paths[2] = p_xlsx;
    paths[3] = p_xml;
    if (!res_load(paths, 4, &all, &nall, err) || nall != 1)
    {
        wprintf(L"results: load all: %u groups, %s\n", nall, err);
        goto done;
    }
    if (all->nsources != 4 || all->sources[0].format != EE_RES_FMT_CLARITY_XML || !all->sources[0].primary ||
        all->nissues != 0 || all->ncontests != 3 || all->nchoices != 4 || all->nprecincts != 2 ||
        all->nvt != 2 || all->registered_total != 180 || all->ballots_total != 37 ||
        all->formats != (EE_RES_FMT_CLARITY_SUMMARY | EE_RES_FMT_CLARITY_TXT | EE_RES_FMT_CLARITY_XLS |
                         EE_RES_FMT_CLARITY_XML))
    {
        wprintf(L"results: all: sources %u issues %u contests %u choices %u pre %u vt %u reg %lld\n",
                all->nsources, all->nissues, all->ncontests, all->nchoices, all->nprecincts, all->nvt,
                (long long)all->registered_total);
        for (i = 0; i < (int)all->nissues; i++)
        {
            wprintf(L"  [%u] %s\n", all->issues[i].source, all->issues[i].text);
        }
        goto done;
    }
    if (wcscmp(all->election_name, L"Test & Special Election") != 0 ||
        wcscmp(all->choices[1].name, L"Bob Nguy\x1EC5n") != 0 || all->contests[0].vote_for != 1 ||
        all->contests[0].is_question != 0 || all->contests[0].registered != 180 ||
        all->contests[0].precincts_total != 2 || all->ballots_vt == NULL || all->ballots_vt[0] != 6 ||
        all->ballots_vt[1] != 31 || !all->contests[2].has_over_under || all->contests[2].under_total != 3 ||
        all->contests[2].over == NULL || all->contests[2].over[1] != 1 || all->contests[1].has_over_under ||
        wcscmp(all->contests[1].title, L"City of X, Council") != 0 ||
        wcscmp(all->contests[2].title, L"City of X, Council") != 0 ||
        wcscmp(all->choices[3].name, L"Dan Smith") != 0)
    {
        wprintf(L"results: all: election '%s', contest figures or adopted ballots by vote type\n",
                all->election_name ? all->election_name : L"(none)");
        goto done;
    }
    /* Mayor counts: [choice][precinct][vote type] */
    {
        static const int32_t k_mayor[8] = {3, 10, 1, 6, 2, 5, 0, 4};
        if (all->contests[0].npre != 2 || memcmp(all->contests[0].counts, k_mayor, sizeof(k_mayor)) != 0)
        {
            wprintf(L"results: Mayor counts\n");
            goto done;
        }
    }

    /* Each detail file alone gives the XML's counts. */
    for (i = 1; i < 5; i++)
    {
        paths[0] = (i == 1) ? p_txt : (i == 2) ? p_xlsx : (i == 3) ? p_xls : p_xml;
        if (!res_load(paths, 1, &one, &none, err) || none != 1 || !res_counts_equal(one, all) ||
            one->nissues != 0 || one->nprecincts != 2 || one->precincts[1].registered != 80)
        {
            wprintf(L"results: detail file %d alone: %s (issues %u)\n", i, err,
                    one != NULL ? one->nissues : 0);
            goto done;
        }
        EeResults_FreeArray(one, none);
        one = NULL;
    }

    /* summary.csv alone: no precinct detail, the two Council contests apart. */
    paths[0] = p_sum;
    if (!res_load(paths, 1, &one, &none, err) || one->ncontests != 3 || EeResults_HasPrecinctDetail(one) ||
        one->contests[1].nchoices != 1 || one->contests[2].nchoices != 1 || one->choices[3].total != 6 ||
        one->contests[0].vote_for != 1 || wcscmp(one->contests[0].title, L"City of X, Mayor") != 0)
    {
        wprintf(L"results: summary alone: contests %u %s\n", one != NULL ? one->ncontests : 0, err);
        goto done;
    }
    EeResults_FreeArray(one, none);
    one = NULL;

    /* A changed total is flagged against the shown file. */
    {
        char bad[sizeof(k_res_summary)];
        char *q;
        StringCchCopyA(bad, ARRAYSIZE(bad), k_res_summary);
        q = strstr(bad, "\"NON\",20,");
        q[7] = '1'; /* Alice 21 */
        paths[0] = p_bad;
        paths[1] = p_xml;
        if (!cvr_write_bytes(p_bad, bad, strlen(bad)) || !res_load(paths, 2, &one, &none, err) || none != 1 ||
            one->nissues != 1 || wcsstr(one->issues[0].text, L"Alice") == NULL ||
            wcsstr(one->issues[0].text, L"21") == NULL || one->issues[0].source != 1)
        {
            wprintf(L"results: mismatch not flagged (%u issues) %s\n", one != NULL ? one->nissues : 0, err);
            goto done;
        }
        EeResults_FreeArray(one, none);
        one = NULL;
    }

    /* Tabulation by precinct and vote type. */
    pmask[0] = 1;
    pmask[1] = 0;
    vmask[0] = 1;
    vmask[1] = 0;
    if (!EeResults_Tabulate(all, pmask, NULL, tot, NULL, ovr, und) || tot[0] != 13 || tot[1] != 7 ||
        tot[2] != 3 || tot[3] != 4 || und[2] != 2 || ovr[2] != 0 ||
        !EeResults_Tabulate(all, NULL, vmask, tot, NULL, NULL, NULL) || tot[0] != 4 || tot[1] != 2 ||
        !EeResults_Tabulate(all, NULL, NULL, tot, NULL, ovr, und) || tot[0] != 20 || und[2] != 3)
    {
        wprintf(L"results: tabulate %lld %lld %lld %lld\n", (long long)tot[0], (long long)tot[1],
                (long long)tot[2], (long long)tot[3]);
        goto done;
    }

    /* The long-form export reloads exactly; a precinct-filtered one keeps precinct 101 only. */
    if (!EeResults_FormatDetailUtf8(all, ',', NULL, NULL, NULL, &buf, &len) ||
        !cvr_write_bytes(p_exp, buf, len))
    {
        wprintf(L"results: export\n");
        goto done;
    }
    free(buf);
    buf = NULL;
    paths[0] = p_exp;
    if (!res_load(paths, 1, &one, &none, err) || one->sources[0].format != EE_RES_FMT_EE_EXPORT ||
        !res_counts_equal(one, all) || one->nissues != 0 || wcscmp(one->election_name, all->election_name) != 0 ||
        wcscmp(one->timestamp, all->timestamp) != 0 || one->registered_total != 180 ||
        one->contests[0].registered != 180 || one->ballots_vt == NULL || one->ballots_vt[1] != 31 ||
        !one->contests[2].has_over_under || one->contests[2].over[1] != 1 || one->contests[0].is_question != 0)
    {
        wprintf(L"results: export reload: %s (issues %u)\n", err, one != NULL ? one->nissues : 0);
        goto done;
    }
    EeResults_FreeArray(one, none);
    one = NULL;
    if (!EeResults_FormatDetailUtf8(all, '\t', pmask, NULL, NULL, &buf, &len) ||
        !cvr_write_bytes(p_exp, buf, len))
    {
        wprintf(L"results: filtered export\n");
        goto done;
    }
    free(buf);
    buf = NULL;
    if (!res_load(paths, 1, &one, &none, err) || one->nprecincts != 1 || one->choices[0].total != 13 ||
        one->choices[1].total != 7 || one->nissues != 0)
    {
        wprintf(L"results: filtered export reload: %s\n", err);
        goto done;
    }
    EeResults_FreeArray(one, none);
    one = NULL;

    /* A withheld ("protected") precinct count: noted once, not a total mismatch, kept by the
     * export; a precinct-filtered tabulation is then not exact. */
    {
        char *prot = (char *)malloc(sizeof(k_res_xml) + 16);
        const char *at = strstr(k_res_xml, "<Precinct name=\"102\" votes=\"6\" />");
        BOOL ok = prot != NULL && at != NULL;
        if (ok)
        {
            size_t head = (size_t)(at - k_res_xml);
            memcpy(prot, k_res_xml, head);
            StringCchCopyA(prot + head, sizeof(k_res_xml) + 16 - head,
                           "<Precinct name=\"102\" votes=\"protected\" />");
            StringCchCatA(prot, sizeof(k_res_xml) + 16, at + strlen("<Precinct name=\"102\" votes=\"6\" />"));
            ok = cvr_write_bytes(p_xml, prot, strlen(prot));
        }
        free(prot);
        paths[0] = p_xml;
        if (!ok || !res_load(paths, 1, &one, &none, err) || one->contests[0].nprotected != 1 ||
            one->nissues != 1 || wcsstr(one->issues[0].text, L"protected") == NULL ||
            one->choices[0].total != 20 || EeResults_Tabulate(one, pmask, NULL, tot, NULL, NULL, NULL) ||
            !EeResults_Tabulate(one, NULL, NULL, tot, NULL, NULL, NULL) || tot[0] != 20 ||
            !EeResults_FormatDetailUtf8(one, ',', NULL, NULL, NULL, &buf, &len) ||
            strstr(buf, ",protected") == NULL || !cvr_write_bytes(p_exp, buf, len))
        {
            wprintf(L"results: protected cell (%u issues) %s\n", one != NULL ? one->nissues : 0, err);
            goto done;
        }
        free(buf);
        buf = NULL;
        EeResults_FreeArray(one, none);
        one = NULL;
        paths[0] = p_exp;
        if (!res_load(paths, 1, &one, &none, err) || one->contests[0].nprotected != 1 ||
            one->contests[0].protected_cells == NULL || one->contests[0].protected_cells[3] != 1)
        {
            wprintf(L"results: protected cell after reload: %s\n", err);
            goto done;
        }
        EeResults_FreeArray(one, none);
        one = NULL;
        if (!cvr_write_bytes(p_xml, k_res_xml, strlen(k_res_xml)))
        {
            goto done;
        }
    }

    /* Another election groups apart; the summary inside a ZIP loads with its entry name. */
    {
        static const char k_oth[] =
            "\"line number\",\"contest name\",\"choice name\",\"party name\",\"total votes\"\r\n"
            "1,\"County Judge (Vote For 1)\",\"Eve\",\"REP\",50\r\n"
            "2,\"County Judge (Vote For 1)\",\"Fay\",\"DEM\",40\r\n";
        mz_zip_archive zip;
        void *zbuf = NULL;
        size_t zsize = 0;
        BOOL ok;
        mz_zip_zero_struct(&zip);
        ok = mz_zip_writer_init_heap(&zip, 0, 0) &&
             mz_zip_writer_add_mem(&zip, "summary.csv", k_res_summary, strlen(k_res_summary),
                                   MZ_DEFAULT_COMPRESSION) &&
             mz_zip_writer_finalize_heap_archive(&zip, &zbuf, &zsize);
        mz_zip_writer_end(&zip);
        ok = ok && cvr_write_bytes(p_zip, zbuf, zsize) && cvr_write_bytes(p_oth, k_oth, strlen(k_oth));
        mz_free(zbuf);
        paths[0] = p_zip;
        paths[1] = p_oth;
        paths[2] = p_xml;
        if (!ok || !res_load(paths, 3, &ref, &nref, err) || nref != 2 || ref[0].nsources != 2 ||
            ref[0].sources[1].member == NULL || wcscmp(ref[0].sources[1].member, L"summary.csv") != 0 ||
            ref[0].nissues != 0 || ref[1].ncontests != 1 || ref[1].nchoices != 2 || ref[1].nsources != 1)
        {
            wprintf(L"results: grouping: %u groups %s\n", nref, err);
            goto done;
        }
    }

    /* Not a results file: refused with its name. */
    paths[0] = p_exp;
    if (!cvr_write_bytes(p_exp, "VUID,Name\r\n1,X\r\n", 16) || res_load(paths, 1, &one, &none, err) ||
        wcsstr(err, L"T_export.csv") == NULL)
    {
        wprintf(L"results: a non-results file was not refused (%s)\n", err);
        goto done;
    }
    rc = 0;

done:
    EeResults_FreeArray(all, nall);
    EeResults_FreeArray(one, none);
    EeResults_FreeArray(ref, nref);
    for (i = 0; i < 5; i++)
    {
        free(sheets[i]);
    }
    if (xlsx != NULL)
    {
        mz_free(xlsx);
    }
    free(txt.p);
    free(sml.p);
    free(buf);
    DeleteFileW(p_sum);
    DeleteFileW(p_txt);
    DeleteFileW(p_xlsx);
    DeleteFileW(p_xls);
    DeleteFileW(p_xml);
    DeleteFileW(p_bad);
    DeleteFileW(p_zip);
    DeleteFileW(p_exp);
    DeleteFileW(p_oth);
    wprintf(L"results: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* Cumulative voting (Dallas CFBISD): detail.txt gives each candidate one column group per
 * ballot oval and a "Total Cumulative <name>" column; a label longer than 30 characters
 * pushes the rest of the header right, and a line of spaces sits between the choice names
 * and the header. An older detail.xls puts the sums in the candidate's own group, followed
 * by bare "Ballot Oval Selection N" groups. Both give each candidate the sum of its ovals
 * and agree with no notes (tag: rescum). */
static int test_results_cumulative(void)
{
    static const char *const k_hdr =
        "Precinct|Registered Voters|EV|ED|Choice Total|EV|ED|Choice Total|"
        "Total Cumulative Bob Christopherson-Smith|EV|ED|Choice Total|EV|ED|Choice Total|"
        "Total Cumulative Ann Lee|Total";
    static const char *const k_rows[] = {"101|100|3|2|5|1|1|2|7|4|0|4|2|1|3|7|14",
                                         "102|80|1|1|2|0|2|2|4|1|1|2|0|0|0|2|6",
                                         "Totals:|180|4|3|7|1|3|4|11|5|1|6|2|1|3|9|20"};
    /* names at their group's first column: Bob's ovals at 2 and 5, Ann's at 9 and 12 */
    static const struct
    {
        int col;
        const char *name;
    } k_names[] = {{2, "Bob Christopherson-Smith - Ballot Oval Selection 1"},
                   {5, "Bob Christopherson-Smith - Ballot Oval Selection 2"},
                   {9, "Ann Lee - Ballot Oval Selection 1"},
                   {12, "Ann Lee - Ballot Oval Selection 2"}};
    static const char *const k_xls[] = {
        "CFBISD Trustees (Vote for 2)",
        "||Bob Christopherson-Smith|||Ballot Oval Selection 1|||Ballot Oval Selection 2|||Ann Lee|||"
        "Ballot Oval Selection 1|||Ballot Oval Selection 2",
        "Precinct|Registered Voters|EV|ED|Total Cumulative Votes|EV|ED|Total Votes|EV|ED|Total Votes|"
        "EV|ED|Total Cumulative Votes|EV|ED|Total Votes|EV|ED|Total Votes|Total",
        "101|100|4|3|7|3|2|5|1|1|2|6|1|7|4|0|4|2|1|3|14",
        "102|80|1|3|4|1|1|2|0|2|2|1|1|2|1|1|2|0|0|0|6",
        "Total:|180|5|6|11|4|3|7|1|3|4|7|2|9|5|1|6|2|1|3|20"};
    wchar_t dir[MAX_PATH], p_txt[MAX_PATH], p_xls[MAX_PATH], err[512] = L"";
    RtBuf txt = {0}, sml = {0}, nl = {0};
    EeResults *res = NULL;
    uint32_t nres = 0;
    const wchar_t *paths[2];
    int pass, i, rc = 1;

    GetTempPathW(MAX_PATH, dir);
    StringCchPrintfW(p_txt, MAX_PATH, L"%sCUM_detail.txt", dir);
    StringCchPrintfW(p_xls, MAX_PATH, L"%sCUM_detail.xls", dir);

    rt_cats(&txt, "\r\n                                        CFBISD Trustees (Vote For 2)\r\n");
    for (i = 0; i < (int)ARRAYSIZE(k_names); i++)
    {
        while ((int)nl.len < k_names[i].col * 30)
        {
            rt_cat(&nl, " ", 1);
        }
        rt_cats(&nl, k_names[i].name);
    }
    rt_cat(&txt, nl.p, nl.len);
    rt_cats(&txt, "\r\n                              \r\n");
    res_txt_line(&txt, k_hdr);
    for (i = 0; i < (int)ARRAYSIZE(k_rows); i++)
    {
        res_txt_line(&txt, k_rows[i]);
    }
    rt_cats(&txt, "\r\n");

    rt_cats(&sml, "\xEF\xBB\xBF<?xml version='1.0'?>\r\n<?mso-application progid='Excel.Sheet'?>\r\n"
                  "<ss:Workbook xmlns:ss=\"urn:schemas-microsoft-com:office:spreadsheet\">\r\n");
    res_sml_sheet(&sml, "2", k_xls, ARRAYSIZE(k_xls));
    rt_cats(&sml, "</ss:Workbook>\r\n");

    if (txt.p == NULL || sml.p == NULL || !cvr_write_bytes(p_txt, txt.p, txt.len) ||
        !cvr_write_bytes(p_xls, sml.p, sml.len))
    {
        wprintf(L"rescum: fixtures\n");
        goto done;
    }
    /* pass 0: the TXT alone, 1: the XLS alone, 2: both */
    for (pass = 0; pass < 3; pass++)
    {
        const EeResultsContest *ct;
        const EeResults *r;
        uint32_t nvt;
        paths[0] = pass == 1 ? p_xls : p_txt;
        paths[1] = p_xls;
        if (!res_load(paths, pass == 2 ? 2 : 1, &res, &nres, err) || nres != 1)
        {
            wprintf(L"rescum: pass %d load %s\n", pass, err);
            goto done;
        }
        r = &res[0];
        ct = r->ncontests == 1 ? &r->contests[0] : NULL;
        nvt = EE_RESULTS_NVT(r);
        /* counts[choice][precinct][vt]: Bob 101 EV 3+1, Ann 101 EV 4+2, Ann 102 ED 1+0 */
        if (ct == NULL || ct->nchoices != 2 || ct->npre != 2 || ct->counts == NULL || r->nvt != 2 ||
            wcscmp(r->choices[ct->first_choice].name, L"Bob Christopherson-Smith") != 0 ||
            wcscmp(r->choices[ct->first_choice + 1].name, L"Ann Lee") != 0 ||
            r->choices[ct->first_choice].total != 11 || r->choices[ct->first_choice + 1].total != 9 ||
            ct->counts[(0 * 2 + 0) * nvt + 0] != 4 || ct->counts[(1 * 2 + 0) * nvt + 0] != 6 ||
            ct->counts[(1 * 2 + 1) * nvt + 1] != 1 || r->nissues != 0)
        {
            wprintf(L"rescum: pass %d contests=%u choices=%u issues=%u%s%s\n", pass, r->ncontests,
                    ct != NULL ? ct->nchoices : 0, r->nissues, r->nissues > 0 ? L" first: " : L"",
                    r->nissues > 0 ? r->issues[0].text : L"");
            goto done;
        }
        EeResults_FreeArray(res, nres);
        res = NULL;
        nres = 0;
    }
    rc = 0;

done:
    EeResults_FreeArray(res, nres);
    free(txt.p);
    free(sml.p);
    free(nl.p);
    DeleteFileW(p_txt);
    DeleteFileW(p_xls);
    wprintf(L"rescum: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* Helvetica advance width, as ee_results_pdf.c takes it for a font without widths. */
static double rpdf_w(const char *s, double size)
{
    static const unsigned short k_helv[95] = {
        278, 278, 355, 556, 556, 889, 667, 191, 333, 333, 389, 584, 278, 333, 278, 278, 556, 556, 556, 556,
        556, 556, 556, 556, 556, 556, 278, 278, 584, 584, 584, 556, 1015, 667, 667, 722, 722, 667, 611, 778,
        722, 278, 500, 667, 556, 833, 722, 778, 667, 778, 722, 667, 611, 722, 667, 944, 667, 667, 611, 278,
        278, 278, 469, 556, 333, 556, 556, 500, 556, 556, 278, 556, 556, 222, 222, 500, 222, 833, 556, 556,
        556, 556, 333, 500, 278, 556, 500, 722, 500, 500, 500, 334, 260, 334, 584};
    double w = 0.0;
    for (; *s != '\0'; s++)
    {
        w += (*s >= ' ' && *s <= '~') ? k_helv[*s - ' '] : 556;
    }
    return w / 1000.0 * size;
}

/* A report printed through PScript5: its characters, codes 0.. in order of first use, drawn
 * by a Type 3 font with no names to tell them (rpdf_t3_write). */
typedef struct T3Chars
{
    char ch[128];
    int n;
} T3Chars;

/* Set: rpdf_text_at shows text as PScript5 does, one glyph at a time in font T1. */
static T3Chars *g_rpdf_t3 = NULL;

/* Set: rpdf_text_at shows text as Firefox's Skia prints it, each glyph on its own at its
 * Helvetica advance and no spaces drawn (Hays G26's audit log printed again from a browser;
 * write with g_tpdf_widths so the glyphs have widths). */
static BOOL g_rpdf_glyphs = FALSE;

static int rpdf_t3_code(char ch)
{
    int i;
    for (i = 0; i < g_rpdf_t3->n; i++)
    {
        if (g_rpdf_t3->ch[i] == ch)
        {
            return i;
        }
    }
    if (g_rpdf_t3->n == (int)ARRAYSIZE(g_rpdf_t3->ch))
    {
        return 0;
    }
    g_rpdf_t3->ch[g_rpdf_t3->n] = ch;
    return g_rpdf_t3->n++;
}

/* Text at (x, y) in font F5; @p rot90 turns it to read bottom to top. */
static BOOL rpdf_text_at(TBuf *c, double x, double y, double size, const char *s, BOOL rot90)
{
    BOOL ok;
    if (g_rpdf_t3 != NULL && !rot90)
    {
        /* each glyph 1 em wide in the font, placed by its Helvetica width */
        ok = tb_printf(c, "BT /T1 1 Tf %.1f 0 0 %.1f %.2f %.2f Tm 0 Tc\n", size, size, x, y);
        for (; *s != '\0' && ok; s++)
        {
            char one[2] = {*s, '\0'};
            ok = tb_printf(c, "(\\%03o)Tj %.4f 0 TD\n", rpdf_t3_code(*s), rpdf_w(one, 1.0));
        }
        return ok && tb_printf(c, "ET\n");
    }
    if (g_rpdf_glyphs && !rot90)
    {
        ok = TRUE;
        for (; *s != '\0' && ok; s++)
        {
            char one[2] = {*s, '\0'};
            if (*s != ' ')
            {
                ok = tb_printf(c, "BT /F5 %.1f Tf %.3f %.2f Td (%s%c) Tj ET\n", size, x, y,
                               (*s == '(' || *s == ')' || *s == '\\') ? "\\" : "", *s);
            }
            x += rpdf_w(one, size);
        }
        return ok;
    }
    ok = rot90 ? tb_printf(c, "BT /F5 %.1f Tf 0 1 -1 0 %.2f %.2f Tm (", size, x, y)
               : tb_printf(c, "BT /F5 %.1f Tf %.2f %.2f Td (", size, x, y);
    for (; *s != '\0' && ok; s++)
    {
        if (*s == '(' || *s == ')' || *s == '\\')
        {
            ok = tb_add(c, "\\", 1);
        }
        ok = ok && tb_add(c, s, 1);
    }
    return ok && tb_printf(c, ") Tj ET\n");
}

static BOOL rpdf_text(TBuf *c, double x, double y, double size, const char *s)
{
    return rpdf_text_at(c, x, y, size, s, FALSE);
}

/* Right-aligned at @p right. */
static BOOL rpdf_right(TBuf *c, double right, double y, double size, const char *s)
{
    return rpdf_text_at(c, right - rpdf_w(s, size), y, size, s, FALSE);
}

/* Strings shown one after another from one point, right-aligned as one cell at @p right
 * ("104" "," "443": numbers edited in Acrobat). */
static BOOL rpdf_pieces_right(TBuf *c, double right, double y, double size, const char *const *pieces, int n)
{
    double w = 0.0;
    int i;
    BOOL ok;
    for (i = 0; i < n; i++)
    {
        w += rpdf_w(pieces[i], size);
    }
    ok = tb_printf(c, "BT /F5 %.1f Tf %.2f %.2f Td", size, right - w, y);
    for (i = 0; i < n && ok; i++)
    {
        ok = tb_printf(c, " (%s) Tj", pieces[i]);
    }
    return ok && tb_printf(c, " ET\n");
}

/* A summary page in the Electionware template some counties print without the footer
 * (Cameron, Williamson): 12 pt heading with the status beside the election, "Statistics"
 * below its headings, three-line headings ("Election" / "Day In-" / "Person"), a number
 * shown in pieces, and rows whose numbers are one string with the percentage. */
static BOOL ess3_page(TBuf *c)
{
    static const char *const k_reg[] = {"104", ",", "443"};
    BOOL ok = rpdf_text(c, 20.0, 760.9, 12.0, "Summary Results Report") &&
              rpdf_text(c, 459.0, 760.9, 12.0, "UNOFFICIAL RESULTS") &&
              rpdf_text(c, 20.0, 745.9, 12.0, "May Joint Elections of Test County, TX") &&
              rpdf_text(c, 470.0, 745.9, 12.0, "Final Unofficial") && rpdf_text(c, 20.0, 730.9, 12.0, "May 3, 2025") &&
              rpdf_text(c, 498.3, 730.9, 12.0, "Test County");
    /* statistics: TOTAL right edge 200, Election Day In-Person 240, Mail 280 */
    ok = ok && rpdf_text(c, 169.2, 712.6, 8.0, "TOTAL") && rpdf_text(c, 205.8, 718.4, 8.0, "Election") &&
         rpdf_text(c, 207.1, 712.6, 8.0, "Day In-") && rpdf_text(c, 207.3, 706.8, 8.0, "Person") &&
         rpdf_text(c, 252.7, 712.6, 8.0, "Mail") && rpdf_text(c, 20.0, 698.0, 13.0, "Statistics") &&
         rpdf_text(c, 20.0, 673.0, 8.0, "Registered Voters - Total") &&
         rpdf_pieces_right(c, 200.0, 675.0, 8.0, k_reg, 3) && rpdf_text(c, 20.0, 658.0, 8.0, "Ballots Cast - Total") &&
         rpdf_right(c, 200.0, 660.0, 8.0, "7,428") && rpdf_right(c, 240.0, 660.3, 8.0, "4,000") &&
         rpdf_right(c, 280.0, 660.3, 8.0, "3,428");
    /* a contest: TOTAL 201.4, VOTE % 241.4, Election Day In-Person 281.4, Mail 321.4 */
    ok = ok && rpdf_text(c, 20.0, 601.4, 9.0, "Proposition A Test City") &&
         rpdf_text(c, 20.0, 590.5, 7.0, "Vote For 1") && rpdf_text(c, 174.2, 580.6, 8.0, "TOTAL") &&
         rpdf_text(c, 204.4, 580.6, 8.0, "VOTE %") && rpdf_text(c, 245.8, 586.4, 8.0, "Election") &&
         rpdf_text(c, 247.1, 580.6, 8.0, "Day In-") && rpdf_text(c, 247.3, 574.8, 8.0, "Person") &&
         rpdf_text(c, 292.7, 580.6, 8.0, "Mail");
    ok = ok && rpdf_text(c, 20.0, 560.3, 8.0, "For") &&
         rpdf_text(c, 201.4 - rpdf_w("4,219", 8.0), 560.3, 8.0, "4,219 59.75% 2,380 1,839") &&
         rpdf_text(c, 20.0, 547.3, 8.0, "Against") &&
         rpdf_text(c, 201.4 - rpdf_w("2,842", 8.0), 547.3, 8.0, "2,842 40.25% 1,557 1,285") &&
         rpdf_text(c, 30.0, 534.3, 8.0, "Overvotes") && rpdf_right(c, 201.4, 534.3, 8.0, "3") &&
         rpdf_text(c, 281.4 - rpdf_w("1", 8.0), 534.3, 8.0, "1 2") && rpdf_text(c, 30.0, 521.3, 8.0, "Undervotes") &&
         rpdf_right(c, 201.4, 521.3, 8.0, "364") && rpdf_text(c, 281.4 - rpdf_w("200", 8.0), 521.3, 8.0, "200 164");
    return ok && rpdf_text(c, 21.0, 38.6, 8.0, "Test City Summary - 05/12/2025 02:01PM");
}

/* An Electionware page heading (and precinct line) and footer. */
static BOOL ess_page(TBuf *c, const char *title, const char *precinct)
{
    BOOL ok = rpdf_text(c, 20.0, 757.6, 13.0, title) && rpdf_text(c, 476.5, 757.6, 13.0, "OFFICIAL RESULTS") &&
              rpdf_text(c, 20.0, 739.9, 13.0, "Test General Election") &&
              rpdf_text(c, 20.0, 719.9, 13.0, "November 3, 2020") && rpdf_text(c, 509.0, 719.9, 13.0, "Test County");
    if (precinct != NULL)
    {
        ok = ok && rpdf_text(c, 20.0, 693.2, 13.0, precinct);
    }
    return ok && rpdf_text(c, 32.0, 40.1, 10.0, "Election Summary - 11/12/2020    1:41 PM") &&
           rpdf_text(c, 32.0, 27.8, 8.0, "Report generated with Electionware Copyright 2007-2019");
}

/* Electionware column headings at @p y: TOTAL, [VOTE %], "Election / Day", "Vote By / Mail". */
static BOOL ess_heads(TBuf *c, double y, BOOL pct)
{
    BOOL ok = rpdf_text(c, 204.3, y, 10.0, "TOTAL");
    if (pct)
    {
        ok = ok && rpdf_text(c, 262.5, y, 10.0, "VOTE %") && rpdf_text(c, 319.4, y + 5.8, 10.0, "Election") &&
             rpdf_text(c, 329.1, y - 5.9, 10.0, "Day") && rpdf_text(c, 375.1, y + 5.8, 10.0, "Vote By") &&
             rpdf_text(c, 382.8, y - 5.9, 10.0, "Mail");
    }
    else
    {
        ok = ok && rpdf_text(c, 260.4, y + 5.8, 10.0, "Election") && rpdf_text(c, 270.1, y - 5.9, 10.0, "Day") &&
             rpdf_text(c, 316.1, y + 5.8, 10.0, "Vote By") && rpdf_text(c, 323.8, y - 5.9, 10.0, "Mail");
    }
    return ok;
}

/* A contest row: label (indented with @p x), TOTAL, VOTE % (or NULL), Election Day, Vote By
 * Mail (NULL leaves a cell out; ed_vbm prints both as one string, "17 18"). */
static BOOL ess_row(TBuf *c, double y, double x, const char *label, const char *tot, const char *pct,
                    const char *ed, const char *vbm, const char *ed_vbm)
{
    BOOL ok = rpdf_text(c, x, y, 8.0, label);
    if (tot != NULL)
    {
        ok = ok && rpdf_right(c, 248.0, y, 8.0, tot);
    }
    if (pct != NULL)
    {
        ok = ok && rpdf_right(c, 308.0, y, 8.0, pct);
    }
    if (ed_vbm != NULL)
    {
        /* Electionware sometimes shows two cells as one string: the first at its own place */
        char first[16];
        const char *sp = strchr(ed_vbm, ' ');
        StringCchCopyNA(first, ARRAYSIZE(first), ed_vbm, sp != NULL ? (size_t)(sp - ed_vbm) : strlen(ed_vbm));
        ok = ok && rpdf_text(c, 363.0 - rpdf_w(first, 8.0), y, 8.0, ed_vbm);
    }
    else
    {
        if (ed != NULL)
        {
            ok = ok && rpdf_right(c, 363.0, y, 8.0, ed);
        }
        if (vbm != NULL)
        {
            ok = ok && rpdf_right(c, 418.0, y, 8.0, vbm);
        }
    }
    return ok;
}

/* A contest block from @p y down: title, Vote For, headings; rows follow. */
static BOOL ess_contest(TBuf *c, double y, const char *title)
{
    return rpdf_text(c, 22.0, y, 12.0, title) && rpdf_text(c, 22.0, y - 12.2, 10.0, "Vote For 1") &&
           ess_heads(c, y - 42.8, TRUE);
}

/* A Hart page heading ending with "Run Date". */
static BOOL hart_page_head(TBuf *c, const char *title)
{
    return rpdf_text(c, 22.0, 761.2, 10.0, title) && rpdf_text(c, 260.4, 761.2, 10.0, "Test County, Texas") &&
           rpdf_text(c, 523.2, 742.4, 8.0, "Registered Voters") &&
           rpdf_text(c, 508.6, 728.0, 8.0, "200 of 1000 = 20.00%") &&
           rpdf_text(c, 22.0, 716.5, 8.0, "March 3, 2026 Joint Primary Election") &&
           rpdf_text(c, 280.6, 687.9, 10.0, "3/3/2026") && rpdf_text(c, 20.0, 683.3, 8.0, "Run Time") &&
           rpdf_text(c, 136.9, 683.3, 8.0, "4:47 PM") && rpdf_text(c, 20.0, 668.9, 8.0, "Run Date") &&
           rpdf_text(c, 124.7, 668.9, 8.0, "03/09/2026");
}

/* A Hart cumulative contest table from @p y: title and "Choice Party Early Voting Election
 * Day Voting Total" headings. */
static BOOL hart_cum_contest(TBuf *c, double y, const char *title)
{
    return rpdf_text(c, 20.0, y, 10.0, title) && rpdf_text(c, 20.0, y - 17.6, 9.0, "Choice") &&
           rpdf_text(c, 179.9, y - 17.6, 9.0, "Party") && rpdf_text(c, 344.2, y - 17.6, 9.0, "Early Voting") &&
           rpdf_text(c, 406.9, y - 17.6, 9.0, "Election Day Voting") && rpdf_text(c, 570.3, y - 17.6, 9.0, "Total");
}

/* A Hart cumulative row: name, party, then count and percentage per heading (the count 38.8
 * left of the heading's right edge, the percentage at it). */
static BOOL hart_cum_row(TBuf *c, double y, const char *name, const char *party, const char *ev,
                         const char *ed, const char *tot)
{
    double r_ev = 344.2 + rpdf_w("Early Voting", 9.0), r_ed = 406.9 + rpdf_w("Election Day Voting", 9.0),
           r_tot = 570.3 + rpdf_w("Total", 9.0);
    BOOL ok = rpdf_text(c, name[strlen(name) - 1] == ':' ? 166.7 : 20.0, y, 8.0, name);
    if (party != NULL)
    {
        ok = ok && rpdf_text(c, 179.9, y, 8.0, party);
    }
    return ok && rpdf_right(c, r_ev - 38.8, y, 8.0, ev) && rpdf_right(c, r_ev, y, 8.0, "50.00%") &&
           rpdf_right(c, r_ed - 38.8, y, 8.0, ed) && rpdf_right(c, r_ed, y, 8.0, "50.00%") &&
           rpdf_right(c, r_tot - 38.8, y, 8.0, tot) && rpdf_right(c, r_tot, y, 8.0, "50.00%");
}

/* A Hart canvass page: title, turned headings at the given x positions, then rows (each
 * "name|v1|v2|..." with a value per heading). */
static BOOL hart_canvass_page(TBuf *c, const char *title, const char *const *heads, int nheads,
                              const char *const *rows, int nrows)
{
    BOOL ok = hart_page_head(c, "Canvass Results Report") && rpdf_text(c, 15.4, 642.4, 9.0, title) &&
              rpdf_text(c, 15.4, 498.4, 8.0, "Precinct");
    int h, r;
    for (h = 0; h < nheads && ok; h++)
    {
        ok = rpdf_text_at(c, 118.1 + 36.0 * h, 505.0, 7.0, heads[h], TRUE);
    }
    for (r = 0; r < nrows && ok; r++)
    {
        double y = 484.8 - 14.8 * r;
        char cell[64];
        const char *p = rows[r];
        int col = -1;
        for (;;)
        {
            const char *e = strchr(p, '|');
            size_t len = e != NULL ? (size_t)(e - p) : strlen(p);
            StringCchCopyNA(cell, ARRAYSIZE(cell), p, len);
            ok = ok && (col < 0 ? rpdf_text(c, 15.4, y, 7.0, cell)
                                : rpdf_right(c, 118.1 + 36.0 * col + 12.5, y, 7.0, cell));
            col++;
            if (e == NULL)
            {
                break;
            }
            p = e + 1;
        }
    }
    return ok;
}

/* A precinct page in the newer Electionware template (Bexar, Angelina, Bowie): 12 pt heading,
 * 14 pt precinct and "Statistics" (printed below its own headings), 9 pt contest title over
 * 7 pt "Vote For", 8 pt headings wrapped inside a word ("Provision" / "al"), candidate names
 * wrapped onto a second line. Values: registered, ballots (total, ED, provisional), then the
 * two candidates' total, ED and provisional. */
static BOOL ess2_page(TBuf *c, const char *precinct, const char *const *v)
{
    BOOL ok = rpdf_text(c, 20.0, 760.9, 12.0, "Summary Results Report") &&
              rpdf_text(c, 489.1, 760.9, 12.0, "OFFICIAL RESULTS") &&
              rpdf_text(c, 20.0, 745.9, 12.0, "Test General Election") &&
              rpdf_text(c, 20.0, 730.9, 12.0, "November 5, 2024") && rpdf_text(c, 521.3, 730.9, 12.0, "Test County") &&
              rpdf_text(c, 20.0, 704.0, 14.0, precinct) && rpdf_text(c, 22.0, 38.6, 8.0, "Precinct Summary - 11/19/2024") &&
              rpdf_text(c, 22.0, 24.6, 8.0, "Report generated with Electionware Copyright 2007-2020");
    /* statistics: headings first, then "Statistics" just below them */
    ok = ok && rpdf_text(c, 172.2, 689.6, 8.0, "TOTAL") && rpdf_text(c, 209.5, 689.6, 8.0, "Election") &&
         rpdf_text(c, 244.2, 689.6, 8.0, "Provision") && rpdf_text(c, 20.0, 686.0, 14.0, "Statistics") &&
         rpdf_text(c, 223.8, 680.2, 8.0, "Day") && rpdf_text(c, 262.0, 680.2, 8.0, "al") &&
         rpdf_text(c, 22.0, 667.6, 8.0, "Registered Voters - Total") && rpdf_right(c, 200.0, 667.6, 8.0, v[0]) &&
         rpdf_text(c, 22.0, 653.6, 8.0, "Ballots Cast - Total") && rpdf_right(c, 200.0, 653.6, 8.0, v[1]) &&
         rpdf_right(c, 240.0, 653.6, 8.0, v[2]) && rpdf_right(c, 280.0, 653.6, 8.0, v[3]);
    /* a contest */
    ok = ok && rpdf_text(c, 30.0, 615.7, 9.0, "President/Vice President") &&
         rpdf_text(c, 30.0, 606.5, 7.0, "Vote For 1") && rpdf_text(c, 182.2, 594.6, 8.0, "TOTAL") &&
         rpdf_text(c, 216.9, 594.6, 8.0, "VOTE %") && rpdf_text(c, 259.5, 594.6, 8.0, "Election") &&
         rpdf_text(c, 294.2, 594.6, 8.0, "Provision") && rpdf_text(c, 273.8, 585.2, 8.0, "Day") &&
         rpdf_text(c, 312.0, 585.2, 8.0, "al");
    ok = ok && rpdf_text(c, 20.0, 574.6, 8.0, "Kamala D. Harris/Tim") && rpdf_right(c, 210.0, 574.6, 8.0, v[4]) &&
         rpdf_right(c, 250.0, 574.6, 8.0, "60.00%") && rpdf_right(c, 290.0, 574.6, 8.0, v[5]) &&
         rpdf_right(c, 330.0, 574.6, 8.0, v[6]) && rpdf_text(c, 20.0, 565.2, 8.0, "Walz");
    ok = ok && rpdf_text(c, 20.0, 551.6, 8.0, "Donald J. Trump/JD") && rpdf_right(c, 210.0, 551.6, 8.0, v[7]) &&
         rpdf_right(c, 250.0, 551.6, 8.0, "40.00%") && rpdf_right(c, 290.0, 551.6, 8.0, v[8]) &&
         rpdf_right(c, 330.0, 551.6, 8.0, v[9]) && rpdf_text(c, 20.0, 542.2, 8.0, "Vance");
    return ok;
}

static const EeResultsContest *rpdf_contest(const EeResults *r, const wchar_t *title)
{
    uint32_t c;
    for (c = 0; c < r->ncontests; c++)
    {
        if (wcscmp(r->contests[c].title, title) == 0)
        {
            return &r->contests[c];
        }
    }
    return NULL;
}

/* One precinct's votes for a choice in a vote type (EE_RES_UNKNOWN when missing). */
static int64_t rpdf_cell(const EeResults *r, const EeResultsContest *ct, uint32_t k, const wchar_t *pre,
                         uint32_t vt)
{
    uint32_t p;
    for (p = 0; ct != NULL && ct->counts != NULL && p < ct->npre; p++)
    {
        if (wcscmp(r->precincts[ct->pre[p]].name, pre) == 0)
        {
            return ct->counts[((size_t)k * ct->npre + p) * EE_RESULTS_NVT(r) + vt];
        }
    }
    return EE_RES_UNKNOWN;
}

/* No cross-check difference among the issues. */
static BOOL rpdf_no_diffs(const EeResults *r)
{
    uint32_t i;
    for (i = 0; i < r->nissues; i++)
    {
        if (wcsstr(r->issues[i].text, L"votes here") != NULL || wcsstr(r->issues[i].text, L"missing") != NULL ||
            wcsstr(r->issues[i].text, L"differs") != NULL)
        {
            wprintf(L"respdf: issue %s\n", r->issues[i].text);
            return FALSE;
        }
    }
    return TRUE;
}

/* Results report PDFs: an ES&S Electionware summary report and precinct report of one
 * election load as one result with no differences (two-line headings, a party code before
 * the name, write-in rows, two numbers shown as one string, contests met in another order
 * precinct by precinct), and so do a Hart cumulative report and canvass (turned headings,
 * a primary's " - Democratic Party" title and "110 - DEM" precincts, a voting instruction
 * read as Vote For); EeResults_MatchPrecinctName files "110BS3" under precinct 110 and "112132" under 112; an
 * Electionware summary with no footer (JasperReports Creator) reads its pieced number, its
 * rows printed as one string with the percentage and its three-line headings (tag: respdf). */
static int test_results_pdf(void)
{
    wchar_t dir[MAX_PATH], p_sum[MAX_PATH], p_pre[MAX_PATH], p_hcum[MAX_PATH], p_hcan[MAX_PATH], p_new[MAX_PATH],
        p_num[MAX_PATH], p_nof[MAX_PATH], p_a85s[MAX_PATH] = L"", p_a85p[MAX_PATH] = L"";
    wchar_t err[512] = L"";
    TBuf sum = {0}, pre[3] = {{0}, {0}, {0}}, hcum = {0}, hcan[2] = {{0}, {0}}, newp[2] = {{0}, {0}}, nof = {0};
    TBuf nump[2] = {{0}, {0}};
    EeResults *res = NULL;
    uint32_t nres = 0;
    const wchar_t *paths[2];
    const EeResultsContest *ct;
    BOOL ok;
    int rc = 1;

    GetTempPathW(MAX_PATH, dir);
    StringCchPrintfW(p_sum, MAX_PATH, L"%sRPDF_cumulative.pdf", dir);
    StringCchPrintfW(p_pre, MAX_PATH, L"%sRPDF_precinct.pdf", dir);
    StringCchPrintfW(p_hcum, MAX_PATH, L"%sRPDF_hart_cumulative.pdf", dir);
    StringCchPrintfW(p_hcan, MAX_PATH, L"%sRPDF_hart_canvass.pdf", dir);
    StringCchPrintfW(p_new, MAX_PATH, L"%sRPDF_precinct_new.pdf", dir);
    StringCchPrintfW(p_num, MAX_PATH, L"%sRPDF_precinct_num.pdf", dir);
    StringCchPrintfW(p_nof, MAX_PATH, L"%sRPDF_summary_nofooter.pdf", dir);

    /* ES&S summary report */
    ok = ess_page(&sum, "Summary Results Report", NULL) && rpdf_text(&sum, 25.0, 689.1, 10.0, "STATISTICS") &&
         ess_heads(&sum, 661.1, FALSE) && rpdf_text(&sum, 21.0, 632.3, 8.0, "Registered Voters - Total") &&
         rpdf_right(&sum, 248.0, 632.3, 8.0, "1,000") && rpdf_text(&sum, 21.0, 613.3, 8.0, "Ballots Cast - Total") &&
         rpdf_right(&sum, 248.0, 613.3, 8.0, "300") && rpdf_right(&sum, 302.0, 613.3, 8.0, "100") &&
         rpdf_right(&sum, 357.0, 613.3, 8.0, "200") && rpdf_text(&sum, 21.0, 594.3, 8.0, "Voter Turnout - Total") &&
         rpdf_right(&sum, 248.0, 594.3, 8.0, "30.00%");
    ok = ok && ess_contest(&sum, 560.0, "President/Vice President") &&
         ess_row(&sum, 490.0, 20.0, "REP Alice Smith", "180", "61.02%", "60", "120", NULL) &&
         ess_row(&sum, 470.0, 20.0, "DEM Bob Jones", "110", "37.29%", "35", "75", NULL) &&
         ess_row(&sum, 450.0, 20.0, "Write-In Totals", "5", "1.69%", "2", "3", NULL) &&
         ess_row(&sum, 431.0, 30.0, "Write-In: Carl Doe", "5", "1.69%", "2", "3", NULL) &&
         ess_row(&sum, 412.0, 20.0, "Total Votes Cast", "295", "100.00%", "97", "198", NULL) &&
         ess_row(&sum, 393.0, 30.0, "Overvotes", "1", NULL, "0", "1", NULL) &&
         ess_row(&sum, 374.0, 30.0, "Undervotes", "4", NULL, "3", "1", NULL) &&
         ess_row(&sum, 355.0, 30.0, "Contest Totals", "300", NULL, "100", "200", NULL);
    ok = ok && ess_contest(&sum, 320.0, "Council District 1") &&
         ess_row(&sum, 250.0, 20.0, "Ann Lee", "70", "77.78%", "40", "30", NULL) &&
         ess_row(&sum, 230.0, 20.0, "Dan Roe", "20", "22.22%", "10", "10", NULL);
    ok = ok && ess_contest(&sum, 200.0, "Council District 2") &&
         ess_row(&sum, 130.0, 20.0, "Eve Poe", "150", "75.00%", "40", "110", NULL) &&
         ess_row(&sum, 110.0, 20.0, "Sam Ray", "50", "25.00%", "10", "40", NULL);
    /* ES&S precinct report: 101 has Council District 2, 102 has District 1 */
    ok = ok && ess_page(&pre[0], "Precinct Summary Results Report", "101") &&
         rpdf_text(&pre[0], 24.0, 670.1, 10.0, "STATISTICS") && ess_heads(&pre[0], 641.1, FALSE) &&
         rpdf_right(&pre[0], 248.0, 611.0, 8.0, "600") &&
         rpdf_text(&pre[0], 20.0, 609.0, 8.0, "Registered Voters - Total") &&
         rpdf_right(&pre[0], 302.0, 594.3, 8.0, "60") && rpdf_right(&pre[0], 357.0, 594.3, 8.0, "140") &&
         rpdf_right(&pre[0], 248.0, 592.0, 8.0, "200") && rpdf_text(&pre[0], 20.0, 590.0, 8.0, "Ballots Cast - Total");
    ok = ok && ess_contest(&pre[0], 560.0, "President/Vice President") &&
         ess_row(&pre[0], 490.0, 20.0, "REP Alice Smith", "120", "60.61%", "40", "80", NULL) &&
         ess_row(&pre[0], 470.0, 20.0, "DEM Bob Jones", "75", "37.88%", "18", "57", NULL) &&
         ess_row(&pre[0], 450.0, 20.0, "Write-In Totals", "3", "1.52%", "1", "2", NULL) &&
         ess_row(&pre[0], 431.0, 30.0, "   Write-In: Carl Doe", "3", "1.52%", "1", "2", NULL) &&
         ess_row(&pre[0], 412.0, 20.0, "Total Votes Cast", "198", "100.00%", "59", "139", NULL) &&
         ess_row(&pre[0], 393.0, 30.0, "Overvotes", "1", NULL, "0", "1", NULL) &&
         ess_row(&pre[0], 374.0, 30.0, "Undervotes", "1", NULL, "1", "0", NULL);
    ok = ok && ess_contest(&pre[0], 340.0, "Council District 2") &&
         ess_row(&pre[0], 270.0, 20.0, "Eve Poe", "150", "75.00%", "40", "110", NULL) &&
         ess_row(&pre[0], 250.0, 20.0, "Sam Ray", "50", "25.00%", "10", "40", NULL);
    ok = ok && ess_page(&pre[1], "Precinct Summary Results Report", "102") &&
         rpdf_text(&pre[1], 24.0, 670.1, 10.0, "STATISTICS") && ess_heads(&pre[1], 641.1, FALSE) &&
         rpdf_right(&pre[1], 248.0, 611.0, 8.0, "400") &&
         rpdf_text(&pre[1], 20.0, 609.0, 8.0, "Registered Voters - Total") &&
         rpdf_right(&pre[1], 302.0, 594.3, 8.0, "40") && rpdf_right(&pre[1], 357.0, 594.3, 8.0, "60") &&
         rpdf_right(&pre[1], 248.0, 592.0, 8.0, "100") && rpdf_text(&pre[1], 20.0, 590.0, 8.0, "Ballots Cast - Total");
    /* 102 runs onto a second page; its first ends with President's Undervotes row just above
     * the footer (Bexar G26: 54.27 pt from the bottom) */
    ok = ok && ess_contest(&pre[1], 240.0, "President/Vice President") &&
         ess_row(&pre[1], 170.0, 20.0, "REP Alice Smith", "60", "61.86%", "20", "40", NULL) &&
         ess_row(&pre[1], 150.0, 20.0, "DEM Bob Jones", "35", "36.08%", NULL, NULL, "17 18") &&
         ess_row(&pre[1], 130.0, 20.0, "Write-In Totals", "2", "2.06%", "1", "1", NULL) &&
         ess_row(&pre[1], 111.0, 30.0, "  Not Assigned", "2", "2.06%", "1", "1", NULL) &&
         ess_row(&pre[1], 92.0, 20.0, "Total Votes Cast", "97", "100.00%", "38", "59", NULL) &&
         ess_row(&pre[1], 73.0, 30.0, "Overvotes", "0", NULL, "0", "0", NULL) &&
         ess_row(&pre[1], 54.3, 30.0, "Undervotes", "3", NULL, "2", "1", NULL);
    ok = ok && ess_page(&pre[2], "Precinct Summary Results Report", "102") &&
         ess_contest(&pre[2], 650.0, "Council District 1") &&
         ess_row(&pre[2], 580.0, 20.0, "Ann Lee", "70", "77.78%", "40", "30", NULL) &&
         ess_row(&pre[2], 560.0, 20.0, "Dan Roe", "20", "22.22%", "10", "10", NULL);

    /* Hart cumulative report */
    ok = ok && hart_page_head(&hcum, "Cumulative Results Report") &&
         hart_cum_contest(&hcum, 642.4, "Sheriff (Dem) - Democratic Party") &&
         hart_cum_row(&hcum, 609.4, "Ann Lee", "DEM", "50", "70", "120") &&
         hart_cum_row(&hcum, 594.3, "Bob Ray", "DEM", "30", "50", "80") &&
         hart_cum_row(&hcum, 578.7, "Cast Votes:", NULL, "80", "120", "200") &&
         hart_cum_row(&hcum, 557.1, "Undervotes:", NULL, "2", "3", "5") &&
         hart_cum_row(&hcum, 542.0, "Overvotes:", NULL, "0", "1", "1") &&
         hart_cum_contest(&hcum, 510.0, "City Council - Vote for none, one, or two.") &&
         hart_cum_row(&hcum, 477.1, "Kim Fox", NULL, "40", "50", "90") &&
         hart_cum_row(&hcum, 462.0, "Lou Gray", NULL, "30", "40", "70");
    /* Hart canvass: one contest per page */
    {
        static const char *const k_h1[] = {"Ann Lee, DEM", "Bob Ray, DEM", "Cast Votes", "Undervotes", "Overvotes",
                                           "Early Voting Ballots Cast", "Total Ballots Cast", "Registered Voters"};
        static const char *const k_r1[] = {"110 - DEM|70|30|100|2|1|60|103|600", "112 - DEM|50|50|100|3|0|20|103|400",
                                           "Totals|120|80|200|5|1|80|206|1,000"};
        static const char *const k_h2[] = {"Kim Fox", "Lou Gray", "Cast Votes", "Undervotes", "Overvotes"};
        static const char *const k_r2[] = {"110 - DEM|50|40|90|0|0", "112 - DEM|40|30|70|0|0", "Totals|90|70|160|0|0"};
        ok = ok && hart_canvass_page(&hcan[0], "Sheriff (Dem) - Democratic Party", k_h1, 8, k_r1, 3) &&
             hart_canvass_page(&hcan[1], "City Council - Vote for none, one, or two.", k_h2, 5, k_r2, 3);
    }

    /* ES&S precinct report in the newer template */
    {
        static const char *const k_v1[] = {"600", "200", "150", "50", "120", "100", "20", "80", "50", "30"};
        static const char *const k_v2[] = {"400", "100", "90", "10", "30", "25", "5", "70", "65", "5"};
        ok = ok && ess2_page(&newp[0], "Precinct 1", k_v1) && ess2_page(&newp[1], "Precinct 2", k_v2);
        /* Bexar 2020: titled "Summary Results Report", the precinct named by number alone */
        ok = ok && ess2_page(&nump[0], "1001", k_v1) && ess2_page(&nump[1], "1002", k_v2);
    }

    ok = ok && ess3_page(&nof);

    g_tpdf_producer = "iText 2.1.7 by 1T3XT";
    ok = ok && tpdf_write(p_sum, &sum, 1, FALSE) && tpdf_write(p_pre, pre, 3, FALSE) &&
         tpdf_write(p_new, newp, 2, FALSE) && tpdf_write(p_num, nump, 2, FALSE);
    g_tpdf_creator = "JasperReports \\(02 CBR Sum\\)";
    ok = ok && tpdf_write(p_nof, &nof, 1, FALSE);
    g_tpdf_creator = NULL;
    g_tpdf_producer = NULL;
    ok = ok && tpdf_write(p_hcum, &hcum, 1, FALSE) && tpdf_write(p_hcan, hcan, 2, FALSE);
    if (!ok)
    {
        wprintf(L"respdf: fixtures\n");
        goto done;
    }

    /* ES&S: summary + precinct report */
    paths[0] = p_sum;
    paths[1] = p_pre;
    if (!res_load(paths, 2, &res, &nres, err) || nres != 1)
    {
        wprintf(L"respdf: ess load (%u) %s\n", nres, err);
        goto done;
    }
    ct = res[0].ncontests == 3 ? &res[0].contests[0] : NULL;
    if (ct == NULL || res[0].nsources != 2 || res[0].sources[0].format != EE_RES_FMT_ESS_PRECINCT ||
        res[0].sources[1].format != EE_RES_FMT_ESS_SUMMARY || res[0].nprecincts != 2 || res[0].nvt != 2 ||
        wcscmp(res[0].vote_types[0], L"Election Day") != 0 || wcscmp(res[0].vote_types[1], L"Vote By Mail") != 0 ||
        wcscmp(ct->title, L"President/Vice President") != 0 ||
        wcscmp(res[0].contests[1].title, L"Council District 1") != 0 ||
        wcscmp(res[0].contests[2].title, L"Council District 2") != 0 || ct->nchoices != 3 ||
        wcscmp(res[0].choices[ct->first_choice].name, L"REP Alice Smith") != 0 ||
        res[0].choices[ct->first_choice].party == NULL ||
        wcscmp(res[0].choices[ct->first_choice].party, L"REP") != 0 ||
        wcscmp(res[0].choices[ct->first_choice + 2].name, L"Write-in") != 0 ||
        res[0].choices[ct->first_choice].total != 180 || res[0].choices[ct->first_choice + 2].total != 5 ||
        rpdf_cell(&res[0], ct, 1, L"102", 0) != 17 || rpdf_cell(&res[0], ct, 1, L"102", 1) != 18 ||
        rpdf_cell(&res[0], ct, 0, L"101", 1) != 80 || ct->over_total != 1 || ct->under_total != 4 ||
        ct->ballots != 300 || res[0].registered_total != 1000 || res[0].ballots_total != 300 ||
        res[0].precincts[0].registered != 600 || res[0].prec_ballots_vt == NULL ||
        res[0].prec_ballots_vt[0] != 60 || ct->under == NULL || ct->npre != 2 ||
        ct->under[wcscmp(res[0].precincts[ct->pre[0]].name, L"102") == 0 ? 0 : 1] != 3 || !rpdf_no_diffs(&res[0]))
    {
        wprintf(L"respdf: ess result (contests %u, precincts %u, vt %u, issues %u)\n", res[0].ncontests,
                res[0].nprecincts, res[0].nvt, res[0].nissues);
        goto done;
    }
    EeResults_FreeArray(res, nres);
    res = NULL;
    nres = 0;

    /* the same pair with ASCII85 + Flate content streams (Cameron's ReportLab reports) */
    g_tpdf_a85 = TRUE;
    g_tpdf_producer = "iText 2.1.7 by 1T3XT";
    StringCchPrintfW(p_a85s, MAX_PATH, L"%sRPDF_a85_sum.pdf", dir);
    StringCchPrintfW(p_a85p, MAX_PATH, L"%sRPDF_a85_pre.pdf", dir);
    ok = tpdf_write(p_a85s, &sum, 1, FALSE) && tpdf_write(p_a85p, pre, 3, FALSE);
    g_tpdf_a85 = FALSE;
    g_tpdf_producer = NULL;
    paths[0] = p_a85s;
    paths[1] = p_a85p;
    if (!ok || !res_load(paths, 2, &res, &nres, err) || nres != 1)
    {
        wprintf(L"respdf: ascii85 load (%u) %s\n", nres, err);
        goto done;
    }
    ct = res[0].ncontests == 3 ? &res[0].contests[0] : NULL;
    if (ct == NULL || res[0].nprecincts != 2 || res[0].choices[ct->first_choice].total != 180 ||
        rpdf_cell(&res[0], ct, 1, L"102", 0) != 17 || !rpdf_no_diffs(&res[0]))
    {
        wprintf(L"respdf: ascii85 result (contests %u, precincts %u)\n", res[0].ncontests, res[0].nprecincts);
        goto done;
    }
    EeResults_FreeArray(res, nres);
    res = NULL;
    nres = 0;

    /* Hart: cumulative + canvass */
    paths[0] = p_hcum;
    paths[1] = p_hcan;
    if (!res_load(paths, 2, &res, &nres, err) || nres != 1)
    {
        wprintf(L"respdf: hart load (%u) %s\n", nres, err);
        goto done;
    }
    ct = rpdf_contest(&res[0], L"DEM Sheriff (Dem)");
    if (ct == NULL || res[0].sources[0].format != EE_RES_FMT_HART_PRECINCT ||
        res[0].sources[1].format != EE_RES_FMT_HART_SUMMARY || res[0].nprecincts != 2 || res[0].nvt != 0 ||
        wcscmp(res[0].precincts[0].name, L"110") != 0 || ct->nchoices != 2 ||
        wcscmp(res[0].choices[ct->first_choice].name, L"Ann Lee") != 0 ||
        res[0].choices[ct->first_choice].party == NULL ||
        wcscmp(res[0].choices[ct->first_choice].party, L"DEM") != 0 ||
        res[0].choices[ct->first_choice].total != 120 || rpdf_cell(&res[0], ct, 0, L"110", 0) != 70 ||
        ct->under_total != 5 || ct->over_total != 1 || rpdf_contest(&res[0], L"City Council") == NULL ||
        rpdf_contest(&res[0], L"City Council")->vote_for != 2 || res[0].registered_total != 1000 ||
        res[0].ballots_total != 200 || res[0].precincts[0].registered != 600 || !rpdf_no_diffs(&res[0]))
    {
        wprintf(L"respdf: hart result (contests %u, precincts %u, issues %u)\n", res[0].ncontests,
                res[0].nprecincts, res[0].nissues);
        goto done;
    }
    {
        const wchar_t *m1 = EeResults_MatchPrecinctName(&res[0], L"110BS3");
        const wchar_t *m2 = EeResults_MatchPrecinctName(&res[0], L"110-DEM");
        const wchar_t *m3 = EeResults_MatchPrecinctName(&res[0], L"1100");
        /* precinct + 3-digit ballot style with no separator (Tarrant's "2112132"): the
         * precincts (110, 112) are all 3 digits, so a 6-digit name counts for its first 3 */
        const wchar_t *m4 = EeResults_MatchPrecinctName(&res[0], L"112132");
        const wchar_t *m5 = EeResults_MatchPrecinctName(&res[0], L"11013");
        const wchar_t *m6 = EeResults_MatchPrecinctName(&res[0], L"999132");
        if (m1 == NULL || wcscmp(m1, L"110") != 0 || m2 == NULL || wcscmp(m2, L"110") != 0 || m3 != NULL ||
            m4 == NULL || wcscmp(m4, L"112") != 0 || m5 != NULL || m6 != NULL)
        {
            wprintf(L"respdf: precinct matching\n");
            goto done;
        }
    }
    {
        /* Tarrant L26: the results also list entity portions ("1158 - SAR", empty there)
         * beside the 4-digit precincts; they do not count toward N, and are never the match
         * (listed first here). With precincts of two lengths (1158, 110) the rule is off.
         * Tarrant G20: the CVR's limited ballot split "2112L01" is the results' "2112 - L01";
         * its federal ballots ("2112F99", "2112-F99") have no split there and count for 2112. */
        static const EeResultsTallyItem k_split[] = {
            {1, L"Mayor", L"Ann", L"1158 - SAR", 1},
            {1, L"Mayor", L"Ann", L"1158", 5},
            {1, L"Mayor", L"Ann", L"1030", 3},
            {1, L"Mayor", L"Ann", L"2112", 4},
            {1, L"Mayor", L"Ann", L"2112 - L01", 2},
        };
        static const EeResultsTallyItem k_mixed[] = {
            {1, L"Mayor", L"Ann", L"1158", 5},
            {1, L"Mayor", L"Ann", L"110", 3},
        };
        EeResults rs, rm;
        const wchar_t *s1, *s2, *s3, *s4, *s5, *s6, *s7, *s8;
        BOOL okt;
        EeResults_Init(&rs);
        EeResults_Init(&rm);
        okt = EeResults_FromTally(k_split, ARRAYSIZE(k_split), EE_RES_UNKNOWN, &rs) &&
              EeResults_FromTally(k_mixed, ARRAYSIZE(k_mixed), EE_RES_UNKNOWN, &rm);
        s1 = okt ? EeResults_MatchPrecinctName(&rs, L"1158024") : NULL;
        s2 = okt ? EeResults_MatchPrecinctName(&rs, L"1030010") : NULL;
        s3 = okt ? EeResults_MatchPrecinctName(&rs, L"115802") : NULL;
        s4 = okt ? EeResults_MatchPrecinctName(&rm, L"1158024") : NULL;
        s5 = okt ? EeResults_MatchPrecinctName(&rs, L"2112L01") : NULL;
        s6 = okt ? EeResults_MatchPrecinctName(&rs, L"2112-L01") : NULL;
        s7 = okt ? EeResults_MatchPrecinctName(&rs, L"2112F99") : NULL;
        s8 = okt ? EeResults_MatchPrecinctName(&rs, L"2112-F99") : NULL;
        okt = okt && s1 != NULL && wcscmp(s1, L"1158") == 0 && s2 != NULL && wcscmp(s2, L"1030") == 0 &&
              s3 == NULL && s4 == NULL && s5 != NULL && wcscmp(s5, L"2112 - L01") == 0 && s6 != NULL &&
              wcscmp(s6, L"2112 - L01") == 0 && s7 != NULL && wcscmp(s7, L"2112") == 0 && s8 != NULL &&
              wcscmp(s8, L"2112") == 0;
        EeResults_Clear(&rs);
        EeResults_Clear(&rm);
        if (!okt)
        {
            wprintf(L"respdf: precinct matching beside entity portions and limited splits\n");
            goto done;
        }
    }
    EeResults_FreeArray(res, nres);
    res = NULL;
    nres = 0;

    /* ES&S newer template */
    paths[0] = p_new;
    if (!res_load(paths, 1, &res, &nres, err) || nres != 1)
    {
        wprintf(L"respdf: new template load (%u) %s\n", nres, err);
        goto done;
    }
    ct = rpdf_contest(&res[0], L"President/Vice President");
    if (ct == NULL || res[0].ncontests != 1 || res[0].nprecincts != 2 || res[0].nvt != 2 ||
        wcscmp(res[0].precincts[0].name, L"Precinct 1") != 0 || wcscmp(res[0].vote_types[0], L"Election Day") != 0 ||
        wcscmp(res[0].vote_types[1], L"Provisional") != 0 || ct->nchoices != 2 ||
        wcscmp(res[0].choices[ct->first_choice].name, L"Kamala D. Harris/Tim Walz") != 0 ||
        wcscmp(res[0].choices[ct->first_choice + 1].name, L"Donald J. Trump/JD Vance") != 0 ||
        res[0].choices[ct->first_choice].total != 150 || rpdf_cell(&res[0], ct, 1, L"Precinct 2", 1) != 5 ||
        rpdf_cell(&res[0], ct, 0, L"Precinct 1", 0) != 100 || res[0].registered_total != 1000 ||
        res[0].ballots_total != 300 || res[0].prec_ballots_vt == NULL || res[0].prec_ballots_vt[1] != 50)
    {
        wprintf(L"respdf: new template result (contests %u, precincts %u, vt %u)\n", res[0].ncontests,
                res[0].nprecincts, res[0].nvt);
        goto done;
    }
    EeResults_FreeArray(res, nres);
    res = NULL;
    nres = 0;

    /* the same, with precincts named by number alone */
    paths[0] = p_num;
    if (!res_load(paths, 1, &res, &nres, err) || nres != 1)
    {
        wprintf(L"respdf: number precincts load (%u) %s\n", nres, err);
        goto done;
    }
    ct = rpdf_contest(&res[0], L"President/Vice President");
    if (ct == NULL || res[0].ncontests != 1 || res[0].sources[0].format != EE_RES_FMT_ESS_PRECINCT ||
        res[0].nprecincts != 2 || wcscmp(res[0].precincts[0].name, L"1001") != 0 ||
        wcscmp(res[0].precincts[1].name, L"1002") != 0 || res[0].choices[ct->first_choice].total != 150 ||
        rpdf_cell(&res[0], ct, 1, L"1002", 1) != 5 || res[0].registered_total != 1000)
    {
        wprintf(L"respdf: number precincts result (contests %u, precincts %u)\n", res[0].ncontests,
                res[0].nprecincts);
        goto done;
    }
    EeResults_FreeArray(res, nres);
    res = NULL;
    nres = 0;

    /* ES&S summary without the footer */
    paths[0] = p_nof;
    if (!res_load(paths, 1, &res, &nres, err) || nres != 1)
    {
        wprintf(L"respdf: no-footer load (%u) %s\n", nres, err);
        goto done;
    }
    ct = rpdf_contest(&res[0], L"Proposition A Test City");
    if (ct == NULL || res[0].ncontests != 1 || res[0].sources[0].format != EE_RES_FMT_ESS_SUMMARY ||
        res[0].nvt != 2 || wcscmp(res[0].vote_types[0], L"Election Day In-Person") != 0 ||
        wcscmp(res[0].vote_types[1], L"Mail") != 0 || res[0].election_name == NULL ||
        wcscmp(res[0].election_name, L"May Joint Elections of Test County, TX") != 0 || res[0].region == NULL ||
        wcscmp(res[0].region, L"Test County") != 0 || res[0].registered_total != 104443 ||
        res[0].ballots_total != 7428 || ct->nchoices != 2 || wcscmp(res[0].choices[ct->first_choice].name, L"For") != 0 ||
        res[0].choices[ct->first_choice].total != 4219 || res[0].choices[ct->first_choice + 1].total != 2842 ||
        ct->over_total != 3 || ct->under_total != 364 || res[0].nissues != 0)
    {
        wprintf(L"respdf: no-footer result (contests %u, vt %u, reg %lld, ballots %lld, issues %u)\n",
                res[0].ncontests, res[0].nvt, (long long)res[0].registered_total, (long long)res[0].ballots_total,
                res[0].nissues);
        goto done;
    }
    rc = 0;

done:
    g_tpdf_producer = NULL;
    g_tpdf_creator = NULL;
    g_tpdf_a85 = FALSE;
    EeResults_FreeArray(res, nres);
    if (p_a85s[0] != L'\0')
    {
        DeleteFileW(p_a85s);
        DeleteFileW(p_a85p);
    }
    free(sum.p);
    free(pre[0].p);
    free(pre[1].p);
    free(pre[2].p);
    free(hcum.p);
    free(hcan[0].p);
    free(hcan[1].p);
    free(newp[0].p);
    free(newp[1].p);
    free(nump[0].p);
    free(nump[1].p);
    free(nof.p);
    DeleteFileW(p_nof);
    DeleteFileW(p_new);
    DeleteFileW(p_num);
    DeleteFileW(p_sum);
    DeleteFileW(p_pre);
    DeleteFileW(p_hcum);
    DeleteFileW(p_hcan);
    wprintf(L"respdf: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* Find a compare row by contest (NULL = election-wide), choice, precinct (NULL = total) and
 * vote type (NULL = all). */
static const EeResultsDiff *rescmp_find(const EeResultsDiff *d, uint32_t n, const wchar_t *contest,
                                        int nth, const wchar_t *choice, const wchar_t *precinct,
                                        const wchar_t *vt)
{
    uint32_t i;
    for (i = 0; i < n; i++)
    {
        BOOL same_contest = (contest == NULL) ? d[i].contest == NULL
                                              : (d[i].contest != NULL && wcscmp(d[i].contest, contest) == 0);
        if (!same_contest || wcscmp(d[i].choice, choice) != 0 ||
            (precinct == NULL) != (d[i].precinct == NULL) ||
            (precinct != NULL && wcscmp(d[i].precinct, precinct) != 0) ||
            (vt == NULL) != (d[i].vote_type == NULL) || (vt != NULL && wcscmp(d[i].vote_type, vt) != 0))
        {
            continue;
        }
        if (nth-- == 0)
        {
            return &d[i];
        }
    }
    return NULL;
}

static uint32_t rescmp_count(const EeResultsDiff *d, uint32_t n, uint8_t status)
{
    uint32_t i, c = 0;
    for (i = 0; i < n; i++)
    {
        c += d[i].status == status;
    }
    return c;
}

/* The heading of a Hart report before Verity (McLennan 2020): title, "<County> - <election> -
 * <date>" (WinAnsi em dashes), page, run date and the voters line. */
static BOOL hl_page_head(TBuf *c, const char *title)
{
    return rpdf_text(c, 244.1, 585.0, 12.2, title) &&
           rpdf_text(c, 189.6, 570.8, 11.4, "Test County  \x97  JOINT GENERAL ELECTION  \x97  November 03, 2020") &&
           rpdf_text(c, 371.4, 557.0, 8.8, "Page 1 of 1") && rpdf_text(c, 691.3, 556.1, 8.8, "11/10/2020 04:59 PM") &&
           rpdf_text(c, 14.9, 539.0, 8.9, "Total Number of Voters : 260 of 700 = 37.14%") &&
           rpdf_text(c, 620.8, 539.0, 8.9, "Precincts Reporting 2 of 2 = 100.00%");
}

/* Its table heading and a row: a count right of each heading's start, then its percentage
 * (baselines 0.9 pt apart, as the county's wander). */
static BOOL hl_table_head(TBuf *c, double y)
{
    return rpdf_text(c, 34.0, y, 6.9, "Party") && rpdf_text(c, 143.4, y, 6.9, "Candidate") &&
           rpdf_text(c, 294.3, y, 6.9, "Absentee") && rpdf_text(c, 407.2, y, 6.9, "Early") &&
           rpdf_text(c, 510.4, y, 6.9, "Election") && rpdf_text(c, 623.4, y, 6.9, "Total");
}

static BOOL hl_row(TBuf *c, double y, double lx, const char *label, const char *ab, const char *ev, const char *ed,
                   const char *tot)
{
    return rpdf_text(c, lx, y, 7.2, label) && rpdf_right(c, 318.0, y - 0.9, 7.2, ab) &&
           rpdf_text(c, 327.5, y, 7.2, "50.00%") && rpdf_right(c, 421.5, y - 0.9, 7.2, ev) &&
           rpdf_text(c, 438.4, y, 7.2, "50.00%") && rpdf_right(c, 516.8, y - 0.9, 7.2, ed) &&
           rpdf_text(c, 536.2, y, 7.2, "50.00%") && rpdf_right(c, 628.5, y - 0.9, 7.2, tot) &&
           rpdf_text(c, 640.8, y, 7.2, "50.00%");
}

/* Hart reports before Verity: a cumulative report, a precinct report and a canvass (turned
 * headings, a wrapped name under its party, a "Totals" column) load as one election with
 * vote types and no differences; a second entity's cumulative report of the same election
 * combines with the first (tag: reshart0). */
static int test_results_hart_old(void)
{
    wchar_t dir[MAX_PATH], p_cum[MAX_PATH], p_pre[MAX_PATH], p_can[MAX_PATH], p_isd[MAX_PATH];
    wchar_t err[512] = L"";
    TBuf cum = {0}, pre = {0}, can = {0}, isd = {0};
    EeResults *res = NULL;
    uint32_t nres = 0;
    const wchar_t *paths[3];
    const EeResultsContest *ct;
    BOOL ok;
    int rc = 1;

    GetTempPathW(MAX_PATH, dir);
    StringCchPrintfW(p_cum, MAX_PATH, L"%sHL_cumulative.pdf", dir);
    StringCchPrintfW(p_pre, MAX_PATH, L"%sHL_precinct.pdf", dir);
    StringCchPrintfW(p_can, MAX_PATH, L"%sHL_canvass.pdf", dir);
    StringCchPrintfW(p_isd, MAX_PATH, L"%sHL_isd_cumulative.pdf", dir);

    /* cumulative: Ann Lee 10 / 100 / 50 = 160, Bob Ray 5 / 60 / 30 = 95 */
    ok = hl_page_head(&cum, "Test City Cumulative Report  \x97  Official ") && hl_table_head(&cum, 513.6) &&
         rpdf_text(&cum, 21.2, 494.4, 6.9, "Mayor Test City, Vote For 1") &&
         hl_row(&cum, 479.4, 74.2, "Ann Lee", "10", "100", "50", "160") &&
         hl_row(&cum, 467.9, 74.2, "Bob Ray", "5", "60", "30", "95") &&
         hl_row(&cum, 450.1, 189.9, "Cast Votes:", "15", "160", "80", "255") &&
         hl_row(&cum, 434.5, 189.1, "Over Votes:", "0", "0", "0", "0") &&
         hl_row(&cum, 422.6, 184.8, "Under Votes:", "1", "2", "2", "5");
    /* precinct report: 101 (120 ballots) and 102 (140) */
    ok = ok && hl_page_head(&pre, "Test City Precinct Report  \x97  Official ") && hl_table_head(&pre, 511.9) &&
         rpdf_text(&pre, 19.7, 484.7, 7.8, "Precinct 101  (Ballots Cast: 120)") &&
         rpdf_text(&pre, 29.5, 468.0, 6.9, "Mayor Test City, Vote For 1") &&
         hl_row(&pre, 459.6, 66.9, "Ann Lee", "6", "60", "30", "96") &&
         hl_row(&pre, 450.4, 66.9, "Bob Ray", "3", "36", "18", "57") &&
         hl_row(&pre, 437.4, 151.6, "Cast Votes:", "9", "96", "48", "153") &&
         hl_row(&pre, 424.4, 150.8, "Over Votes:", "0", "0", "0", "0") &&
         hl_row(&pre, 411.4, 146.5, "Under Votes:", "1", "1", "1", "3") &&
         rpdf_text(&pre, 19.7, 390.0, 7.8, "Precinct 102  (Ballots Cast: 140)") &&
         rpdf_text(&pre, 29.5, 373.3, 6.9, "Mayor Test City, Vote For 1") &&
         hl_row(&pre, 364.9, 66.9, "Ann Lee", "4", "40", "20", "64") &&
         hl_row(&pre, 355.7, 66.9, "Bob Ray", "2", "24", "12", "38") &&
         hl_row(&pre, 342.7, 151.6, "Cast Votes:", "6", "64", "32", "102") &&
         hl_row(&pre, 329.7, 150.8, "Over Votes:", "0", "0", "0", "0") &&
         hl_row(&pre, 316.7, 146.5, "Under Votes:", "0", "1", "1", "2");
    /* canvass: ballots by vote type, total, registered, turnout, then the turned headings */
    ok = ok && hl_page_head(&can, "Canvass Report  \x97  Total Voters  \x97  Official ") &&
         rpdf_text(&can, 285.8, 523.5, 10.5, "Mayor   Test City") && rpdf_text(&can, 53.0, 501.2, 7.8, "Precinct") &&
         rpdf_text(&can, 130.1, 501.2, 7.8, "Absentee ") && rpdf_text(&can, 188.2, 501.2, 7.8, "Early ") &&
         rpdf_text(&can, 233.4, 501.2, 7.8, "Election ") && rpdf_text(&can, 292.0, 501.2, 7.8, "Total ") &&
         rpdf_text(&can, 333.9, 501.2, 7.8, "Registered ") && rpdf_text(&can, 392.5, 501.2, 7.8, "Percent ") &&
         rpdf_text_at(&can, 442.0, 461.6, 7.8, "DEM ", TRUE) && rpdf_text_at(&can, 452.8, 445.0, 7.8, "Ann Lee", TRUE) &&
         rpdf_text_at(&can, 490.0, 450.0, 7.8, "Bob ", TRUE) && rpdf_text_at(&can, 500.8, 455.0, 7.8, "Ray", TRUE) &&
         rpdf_text_at(&can, 539.0, 447.4, 7.8, "Totals", TRUE);
    {
        static const char *const k_rows[][9] = {{"101", "9", "96", "15", "120", "300", "96", "57", "153"},
                                                {"102", "6", "64", "70", "140", "400", "64", "38", "102"},
                                                {"Totals", "15", "160", "85", "260", "700", "160", "95", "255"}};
        static const double k_right[] = {172.8, 223.8, 274.6, 325.3, 379.0, 480.8, 528.8, 576.8};
        int r, k;
        for (r = 0; r < 3 && ok; r++)
        {
            double y = 415.2 - 9.9 * r;
            ok = rpdf_text(&can, 12.9, y, 7.2, k_rows[r][0]) && rpdf_text(&can, 407.9, y, 7.2, "37.14%");
            for (k = 0; k < 8 && ok; k++)
            {
                ok = rpdf_right(&can, k_right[k], y, 7.2, k_rows[r][k + 1]);
            }
        }
    }
    /* another entity's cumulative report of the election */
    ok = ok && hl_page_head(&isd, "Test ISD Cumulative Report  \x97  Official ") && hl_table_head(&isd, 513.6) &&
         rpdf_text(&isd, 21.2, 494.4, 6.9, "Board of Trustees   Test ISD, Vote For 1") &&
         hl_row(&isd, 479.4, 74.2, "Cy Doe", "3", "40", "20", "63") &&
         hl_row(&isd, 467.9, 74.2, "Di Roe", "2", "30", "10", "42");

    g_tpdf_producer = ""; /* none, as the county's */
    ok = ok && tpdf_write(p_cum, &cum, 1, FALSE) && tpdf_write(p_pre, &pre, 1, FALSE) && tpdf_write(p_can, &can, 1, FALSE) &&
         tpdf_write(p_isd, &isd, 1, FALSE);
    g_tpdf_producer = NULL;
    if (!ok)
    {
        wprintf(L"reshart0: fixtures\n");
        goto done;
    }

    paths[0] = p_cum;
    paths[1] = p_pre;
    paths[2] = p_can;
    if (!res_load(paths, 3, &res, &nres, err) || nres != 1)
    {
        wprintf(L"reshart0: load (%u) %s\n", nres, err);
        goto done;
    }
    ct = rpdf_contest(&res[0], L"Mayor Test City");
    if (ct == NULL || res[0].nsources != 3 || res[0].sources[0].format != EE_RES_FMT_HART_PCT_REPORT ||
        res[0].nprecincts != 2 || res[0].nvt != 3 || wcscmp(res[0].vote_types[1], L"Early Voting") != 0 ||
        wcscmp(res[0].vote_types[2], L"Election Day") != 0 || ct->vote_for != 1 || ct->nchoices != 2 ||
        wcscmp(res[0].choices[ct->first_choice + 1].name, L"Bob Ray") != 0 ||
        res[0].choices[ct->first_choice].total != 160 || rpdf_cell(&res[0], ct, 0, L"101", 1) != 60 ||
        rpdf_cell(&res[0], ct, 1, L"102", 2) != 12 || ct->under_total != 5 || res[0].registered_total != 700 ||
        res[0].ballots_total != 260 || res[0].election_name == NULL ||
        wcscmp(res[0].election_name, L"JOINT GENERAL ELECTION") != 0 || res[0].region == NULL ||
        wcscmp(res[0].region, L"Test County") != 0 || !rpdf_no_diffs(&res[0]))
    {
        wprintf(L"reshart0: result (contests %u, precincts %u, vt %u, issues %u)\n", res[0].ncontests,
                res[0].nprecincts, res[0].nvt, res[0].nissues);
        goto done;
    }
    EeResults_FreeArray(res, nres);
    res = NULL;
    nres = 0;

    /* two entities' cumulative reports: one election */
    paths[0] = p_cum;
    paths[1] = p_isd;
    if (!res_load(paths, 2, &res, &nres, err) || nres != 1 || res[0].ncontests != 2 || res[0].nsources != 2 ||
        rpdf_contest(&res[0], L"Board of Trustees Test ISD") == NULL)
    {
        wprintf(L"reshart0: combined (%u results, %u contests) %s\n", nres, nres ? res[0].ncontests : 0, err);
        goto done;
    }
    rc = 0;

done:
    g_tpdf_producer = NULL;
    EeResults_FreeArray(res, nres);
    free(cum.p);
    free(pre.p);
    free(can.p);
    free(isd.p);
    DeleteFileW(p_cum);
    DeleteFileW(p_pre);
    DeleteFileW(p_can);
    DeleteFileW(p_isd);
    wprintf(L"reshart0: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* A primary runoff's Hart reports before Verity whose headings name no party (Burnet County
 * 2024): the cumulative report's Party column gives "REP", the canvass titles a contest
 * "Sheriff -", and the files are named "... Official Republican ...". The three load as one
 * election of REP contests with no differences, and the precinct report alone takes the
 * party from its file name (tag: reshart1). */
static int test_results_hart_runoff(void)
{
    static const char k_elec[] = "Test County  \x97  PRIMARY RUNOFF ELECTION  \x97  May 28, 2024";
    wchar_t dir[MAX_PATH], p_cum[MAX_PATH], p_pre[MAX_PATH], p_can[MAX_PATH];
    wchar_t err[512] = L"";
    TBuf cum = {0}, pre = {0}, can = {0};
    EeResults *res = NULL;
    uint32_t nres = 0;
    const wchar_t *paths[3];
    const EeResultsContest *ct;
    BOOL ok;
    int rc = 1;

    GetTempPathW(MAX_PATH, dir);
    StringCchPrintfW(p_cum, MAX_PATH, L"%sPR_Official Republican Cumulative (PDF).pdf", dir);
    StringCchPrintfW(p_pre, MAX_PATH, L"%sPR_Official Republican Precinct (PDF).pdf", dir);
    StringCchPrintfW(p_can, MAX_PATH, L"%sPR_Official Republican Canvas (PDF).pdf", dir);

#define HL_HEAD(c, title)                                                                                      \
    (rpdf_text(c, 244.1, 585.0, 12.2, title) && rpdf_text(c, 189.6, 570.8, 11.4, k_elec) &&                   \
     rpdf_text(c, 371.4, 557.0, 8.8, "Page 1 of 1") && rpdf_text(c, 691.3, 556.1, 8.8, "06/04/2024 10:48 AM") && \
     rpdf_text(c, 14.9, 539.0, 8.9, "Total Number of Voters : 260 of 700 = 37.14%") &&                      \
     rpdf_text(c, 620.8, 539.0, 8.9, "Precincts Reporting 2 of 2 = 100.00%"))
    /* cumulative: the Party column gives REP */
    ok = HL_HEAD(&cum, " Cumulative Report  \x97  Official ") && hl_table_head(&cum, 513.6) &&
         rpdf_text(&cum, 21.2, 494.4, 6.9, "Sheriff, Vote For 1") && rpdf_text(&cum, 28.8, 479.4, 7.2, "REP") &&
         hl_row(&cum, 479.4, 74.2, "Ann Lee", "10", "100", "50", "160") && rpdf_text(&cum, 28.8, 467.9, 7.2, "REP") &&
         hl_row(&cum, 467.9, 74.2, "Bob Ray", "5", "60", "30", "95") &&
         hl_row(&cum, 450.1, 189.9, "Cast Votes:", "15", "160", "80", "255") &&
         hl_row(&cum, 434.5, 189.1, "Over Votes:", "0", "0", "0", "0") &&
         hl_row(&cum, 422.6, 184.8, "Under Votes:", "1", "2", "2", "5");
    /* precinct report: no party anywhere */
    ok = ok && HL_HEAD(&pre, " Precinct Report  \x97  Official ") && hl_table_head(&pre, 511.9) &&
         rpdf_text(&pre, 19.7, 484.7, 7.8, "Precinct 101  (Ballots Cast: 120)") &&
         rpdf_text(&pre, 29.5, 468.0, 6.9, "Sheriff, Vote For 1") &&
         hl_row(&pre, 459.6, 66.9, "Ann Lee", "6", "60", "30", "96") &&
         hl_row(&pre, 450.4, 66.9, "Bob Ray", "3", "36", "18", "57") &&
         hl_row(&pre, 437.4, 151.6, "Cast Votes:", "9", "96", "48", "153") &&
         hl_row(&pre, 424.4, 150.8, "Over Votes:", "0", "0", "0", "0") &&
         hl_row(&pre, 411.4, 146.5, "Under Votes:", "1", "1", "1", "3") &&
         rpdf_text(&pre, 19.7, 390.0, 7.8, "Precinct 102  (Ballots Cast: 140)") &&
         rpdf_text(&pre, 29.5, 373.3, 6.9, "Sheriff, Vote For 1") &&
         hl_row(&pre, 364.9, 66.9, "Ann Lee", "4", "40", "20", "64") &&
         hl_row(&pre, 355.7, 66.9, "Bob Ray", "2", "24", "12", "38") &&
         hl_row(&pre, 342.7, 151.6, "Cast Votes:", "6", "64", "32", "102") &&
         hl_row(&pre, 329.7, 150.8, "Over Votes:", "0", "0", "0", "0") &&
         hl_row(&pre, 316.7, 146.5, "Under Votes:", "0", "1", "1", "2");
    /* canvass: "Sheriff -", the dash with no party after it */
    ok = ok && HL_HEAD(&can, " Canvass Report  \x97  Total Voters  \x97  Official ") &&
         rpdf_text(&can, 285.8, 523.5, 10.5, "Sheriff -") && rpdf_text(&can, 53.0, 501.2, 7.8, "Precinct") &&
         rpdf_text(&can, 130.1, 501.2, 7.8, "Absentee ") && rpdf_text(&can, 188.2, 501.2, 7.8, "Early ") &&
         rpdf_text(&can, 233.4, 501.2, 7.8, "Election ") && rpdf_text(&can, 292.0, 501.2, 7.8, "Total ") &&
         rpdf_text(&can, 333.9, 501.2, 7.8, "Registered ") && rpdf_text(&can, 392.5, 501.2, 7.8, "Percent ") &&
         rpdf_text_at(&can, 442.0, 461.6, 7.8, "REP ", TRUE) && rpdf_text_at(&can, 452.8, 445.0, 7.8, "Ann Lee", TRUE) &&
         rpdf_text_at(&can, 490.0, 461.6, 7.8, "REP ", TRUE) && rpdf_text_at(&can, 500.8, 445.0, 7.8, "Bob Ray", TRUE) &&
         rpdf_text_at(&can, 539.0, 447.4, 7.8, "Totals", TRUE);
#undef HL_HEAD
    {
        static const char *const k_rows[][9] = {{"101", "9", "96", "15", "120", "300", "96", "57", "153"},
                                                {"102", "6", "64", "70", "140", "400", "64", "38", "102"},
                                                {"Totals", "15", "160", "85", "260", "700", "160", "95", "255"}};
        static const double k_right[] = {172.8, 223.8, 274.6, 325.3, 379.0, 480.8, 528.8, 576.8};
        int r, k;
        for (r = 0; r < 3 && ok; r++)
        {
            double y = 415.2 - 9.9 * r;
            ok = rpdf_text(&can, 12.9, y, 7.2, k_rows[r][0]) && rpdf_text(&can, 407.9, y, 7.2, "37.14%");
            for (k = 0; k < 8 && ok; k++)
            {
                ok = rpdf_right(&can, k_right[k], y, 7.2, k_rows[r][k + 1]);
            }
        }
    }
    g_tpdf_producer = "";
    ok = ok && tpdf_write(p_cum, &cum, 1, FALSE) && tpdf_write(p_pre, &pre, 1, FALSE) && tpdf_write(p_can, &can, 1, FALSE);
    g_tpdf_producer = NULL;
    if (!ok)
    {
        wprintf(L"reshart1: fixtures\n");
        goto done;
    }

    paths[0] = p_can;
    paths[1] = p_cum;
    paths[2] = p_pre;
    if (!res_load(paths, 3, &res, &nres, err) || nres != 1)
    {
        wprintf(L"reshart1: load (%u groups) %s\n", nres, err);
        goto done;
    }
    ct = rpdf_contest(&res[0], L"REP Sheriff");
    if (ct == NULL || res[0].nsources != 3 || ct->party == NULL || wcscmp(ct->party, L"REP") != 0 ||
        res[0].choices[ct->first_choice].total != 160 || res[0].election_name == NULL ||
        wcscmp(res[0].election_name, L"PRIMARY RUNOFF ELECTION (Republican Party)") != 0 || !rpdf_no_diffs(&res[0]))
    {
        wprintf(L"reshart1: result (contests %u, sources %u, issues %u, election %s)\n", res[0].ncontests,
                res[0].nsources, res[0].nissues, res[0].election_name ? res[0].election_name : L"-");
        goto done;
    }
    EeResults_FreeArray(res, nres);
    res = NULL;
    nres = 0;

    /* the precinct report alone: the party from its file name */
    paths[0] = p_pre;
    if (!res_load(paths, 1, &res, &nres, err) || nres != 1 || rpdf_contest(&res[0], L"REP Sheriff") == NULL)
    {
        wprintf(L"reshart1: precinct report alone (%u) %s\n", nres, err);
        goto done;
    }
    rc = 0;

done:
    g_tpdf_producer = NULL;
    EeResults_FreeArray(res, nres);
    free(cum.p);
    free(pre.p);
    free(can.p);
    DeleteFileW(p_cum);
    DeleteFileW(p_pre);
    DeleteFileW(p_can);
    wprintf(L"reshart1: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* A Verity precinct report's precinct line: "<precinct>   <ballots> of <registered> registered
 * voters = n%" in 10 pt (Burnet, Coryell, McLennan, Montgomery, Brazos). */
static BOOL hart_pct_line(TBuf *c, double y, const char *name, const char *voters)
{
    return rpdf_text(c, 20.0, y, 10.0, name) && rpdf_text(c, 408.9, y, 10.0, voters);
}

/* Hart Verity precinct reports: the cumulative tables repeated under each precinct's line load
 * by precinct and vote type (contests found again on the next precinct's page); a count shown a
 * piece at a time from one point ("4" "0") is one number, and a percentage piece ("%") is not
 * part of the choice's name. 2020's layout (Tom Green) prints the precinct alone in 12 pt and
 * the table heading on two lines. With the cumulative report of the same counts it loads as one
 * election with no differences (tag: reshartpct). */
static int test_results_hart_pct(void)
{
    wchar_t dir[MAX_PATH], p_pct[MAX_PATH], p_cum[MAX_PATH], p_old[MAX_PATH];
    wchar_t err[512] = L"";
    TBuf pct[2] = {{0}, {0}}, cum = {0}, old = {0};
    EeResults *res = NULL;
    uint32_t nres = 0;
    const wchar_t *paths[2];
    const EeResultsContest *ct, *cc;
    double r_ed = 406.9 + rpdf_w("Election Day Voting", 9.0), r_ev = 344.2 + rpdf_w("Early Voting", 9.0);
    BOOL ok;
    int rc = 1;

    GetTempPathW(MAX_PATH, dir);
    StringCchPrintfW(p_pct, MAX_PATH, L"%sRPDF_hart_precinct.pdf", dir);
    StringCchPrintfW(p_cum, MAX_PATH, L"%sRPDF_hart_pct_cumulative.pdf", dir);
    StringCchPrintfW(p_old, MAX_PATH, L"%sRPDF_hart_precinct_2020.pdf", dir);

    /* precinct 110: Ann Lee 20 / 30, Bob Ray 10 / 20; Kim Fox 15 / 20, Lou Gray 10 / 15 */
    ok = hart_page_head(&pct[0], "Precinct Results Report") &&
         hart_pct_line(&pct[0], 640.2, "110", "85 of 600 registered voters = 14.17%") &&
         hart_cum_contest(&pct[0], 615.0, "Sheriff (Dem) - Democratic Party") &&
         hart_cum_row(&pct[0], 582.3, "Ann Lee", "DEM", "20", "30", "50") &&
         hart_cum_row(&pct[0], 566.4, "Bob Ray", "DEM", "10", "20", "30") &&
         hart_cum_row(&pct[0], 548.7, "Cast Votes:", NULL, "30", "50", "80") &&
         hart_cum_row(&pct[0], 527.1, "Undervotes:", NULL, "1", "1", "2") &&
         hart_cum_row(&pct[0], 512.4, "Overvotes:", NULL, "0", "0", "0") &&
         hart_cum_contest(&pct[0], 479.2, "City Council - Vote for none, one, or two.") &&
         hart_cum_row(&pct[0], 446.5, "Kim Fox", NULL, "15", "20", "35") &&
         hart_cum_row(&pct[0], 430.6, "Lou Gray", NULL, "10", "15", "25");
    /* precinct 120 on the next page: Ann Lee 30 / 40 (the 40 shown as "4" "0" from one point,
     * its percentage as "50.00" and a "%" piece), Bob Ray 20 / 30; Kim Fox 25 / 30, Lou Gray 20 / 25 */
    ok = ok && hart_page_head(&pct[1], "Precinct Results Report") &&
         hart_pct_line(&pct[1], 640.2, "120", "115 of 400 registered voters = 28.75%") &&
         hart_cum_contest(&pct[1], 615.0, "Sheriff (Dem) - Democratic Party") &&
         rpdf_text(&pct[1], 20.0, 582.3, 8.0, "Ann Lee") && rpdf_text(&pct[1], 179.9, 582.3, 8.0, "DEM") &&
         rpdf_right(&pct[1], r_ev - 38.8, 582.3, 8.0, "30") && rpdf_right(&pct[1], r_ev, 582.3, 8.0, "50.00%") &&
         rpdf_text(&pct[1], r_ed - 38.8 - rpdf_w("40", 8.0), 582.3, 8.0, "4") &&
         rpdf_text(&pct[1], r_ed - 38.8 - rpdf_w("40", 8.0), 582.3, 8.0, "0") &&
         rpdf_right(&pct[1], r_ed - 8.0, 582.3, 8.0, "50.00") && rpdf_text(&pct[1], r_ed - 2.0, 582.3, 8.0, "%") &&
         rpdf_right(&pct[1], 570.3 + rpdf_w("Total", 9.0) - 38.8, 582.3, 8.0, "70") &&
         hart_cum_row(&pct[1], 566.4, "Bob Ray", "DEM", "20", "30", "50") &&
         hart_cum_row(&pct[1], 548.7, "Cast Votes:", NULL, "50", "70", "120") &&
         hart_cum_row(&pct[1], 527.1, "Undervotes:", NULL, "1", "2", "3") &&
         hart_cum_row(&pct[1], 512.4, "Overvotes:", NULL, "0", "1", "1") &&
         hart_cum_contest(&pct[1], 479.2, "City Council - Vote for none, one, or two.") &&
         hart_cum_row(&pct[1], 446.5, "Kim Fox", NULL, "25", "30", "55") &&
         hart_cum_row(&pct[1], 430.6, "Lou Gray", NULL, "20", "25", "45");
    /* the cumulative report of the same counts */
    ok = ok && hart_page_head(&cum, "Cumulative Results Report") &&
         hart_cum_contest(&cum, 642.4, "Sheriff (Dem) - Democratic Party") &&
         hart_cum_row(&cum, 609.4, "Ann Lee", "DEM", "50", "70", "120") &&
         hart_cum_row(&cum, 594.3, "Bob Ray", "DEM", "30", "50", "80") &&
         hart_cum_row(&cum, 578.7, "Cast Votes:", NULL, "80", "120", "200") &&
         hart_cum_row(&cum, 557.1, "Undervotes:", NULL, "2", "3", "5") &&
         hart_cum_row(&cum, 542.0, "Overvotes:", NULL, "0", "1", "1") &&
         hart_cum_contest(&cum, 510.0, "City Council - Vote for none, one, or two.") &&
         hart_cum_row(&cum, 477.1, "Kim Fox", NULL, "40", "50", "90") &&
         hart_cum_row(&cum, 462.0, "Lou Gray", NULL, "30", "40", "70");
    /* 2020: "106 BS1" alone in 12 pt, an 11 pt title, the heading's first line 2 pt apart
     * ("Election Day" above "Early Voting") over "Choice Party Voting Total" */
    ok = ok && hart_page_head(&old, "Precinct Results") && rpdf_text(&old, 20.0, 649.2, 12.0, "106 BS1") &&
         rpdf_text(&old, 20.0, 618.7, 11.0, "Mayor - Vote for One") &&
         rpdf_text(&old, 381.5, 585.4, 9.0, "Election Day ") && rpdf_text(&old, 285.7, 583.4, 9.0, "Early Voting") &&
         rpdf_text(&old, 20.0, 573.5, 9.0, "Choice") && rpdf_text(&old, 120.8, 573.5, 9.0, "Party") &&
         rpdf_text(&old, 407.8, 573.5, 9.0, "Voting") && rpdf_text(&old, 487.8, 573.5, 9.0, "Total") &&
         rpdf_text(&old, 20.0, 553.7, 10.0, "ROY WEST") && rpdf_right(&old, 302.3, 553.0, 9.0, "7") &&
         rpdf_right(&old, 401.2, 553.0, 9.0, "13") && rpdf_right(&old, 499.4, 553.0, 9.0, "20");

    ok = ok && tpdf_write(p_pct, pct, 2, FALSE) && tpdf_write(p_cum, &cum, 1, FALSE) && tpdf_write(p_old, &old, 1, FALSE);
    if (!ok)
    {
        wprintf(L"reshartpct: fixtures\n");
        goto done;
    }

    paths[0] = p_pct;
    if (!res_load(paths, 1, &res, &nres, err) || nres != 1)
    {
        wprintf(L"reshartpct: load (%u) %s\n", nres, err);
        goto done;
    }
    ct = rpdf_contest(&res[0], L"DEM Sheriff (Dem)");
    cc = rpdf_contest(&res[0], L"City Council");
    if (ct == NULL || cc == NULL || res[0].ncontests != 2 || res[0].sources[0].format != EE_RES_FMT_HART_PCT_REPORT ||
        res[0].nprecincts != 2 || res[0].nvt != 2 || wcscmp(res[0].vote_types[0], L"Early Voting") != 0 ||
        wcscmp(res[0].vote_types[1], L"Election Day Voting") != 0 || ct->nchoices != 2 ||
        wcscmp(res[0].choices[ct->first_choice].name, L"Ann Lee") != 0 || res[0].choices[ct->first_choice].total != 120 ||
        rpdf_cell(&res[0], ct, 0, L"110", 0) != 20 || rpdf_cell(&res[0], ct, 0, L"120", 1) != 40 ||
        ct->under_total != 5 || ct->over_total != 1 || cc->vote_for != 2 ||
        res[0].choices[cc->first_choice + 1].total != 70 || res[0].precincts[0].registered != 600 ||
        res[0].precincts[1].ballots != 115 || res[0].ballots_total != 200 || res[0].registered_total != 1000 ||
        !rpdf_no_diffs(&res[0]))
    {
        wprintf(L"reshartpct: result (contests %u, precincts %u, vt %u, issues %u)\n", res[0].ncontests,
                res[0].nprecincts, res[0].nvt, res[0].nissues);
        goto done;
    }
    EeResults_FreeArray(res, nres);
    res = NULL;
    nres = 0;

    /* with the cumulative report: one election, no differences */
    paths[1] = p_cum;
    if (!res_load(paths, 2, &res, &nres, err) || nres != 1 || res[0].nsources != 2 || res[0].ncontests != 2 ||
        !rpdf_no_diffs(&res[0]))
    {
        wprintf(L"reshartpct: with the cumulative (%u results, %u issues) %s\n", nres, nres ? res[0].nissues : 0, err);
        goto done;
    }
    EeResults_FreeArray(res, nres);
    res = NULL;
    nres = 0;

    /* 2020's layout */
    paths[0] = p_old;
    if (!res_load(paths, 1, &res, &nres, err) || nres != 1 || res[0].nprecincts != 1 ||
        wcscmp(res[0].precincts[0].name, L"106 BS1") != 0 || res[0].nvt != 2 ||
        wcscmp(res[0].vote_types[0], L"Early Voting") != 0 || wcscmp(res[0].vote_types[1], L"Election Day Voting") != 0 ||
        (ct = rpdf_contest(&res[0], L"Mayor")) == NULL || res[0].choices[ct->first_choice].total != 20 ||
        rpdf_cell(&res[0], ct, 0, L"106 BS1", 1) != 13)
    {
        wprintf(L"reshartpct: 2020 layout (%u results, %u precincts, %u vt) %s\n", nres, nres ? res[0].nprecincts : 0,
                nres ? res[0].nvt : 0, err);
        goto done;
    }
    rc = 0;

done:
    EeResults_FreeArray(res, nres);
    free(pct[0].p);
    free(pct[1].p);
    free(cum.p);
    free(old.p);
    DeleteFileW(p_pct);
    DeleteFileW(p_cum);
    DeleteFileW(p_old);
    wprintf(L"reshartpct: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* A Hart cumulative contest title drawn in pieces on one line, as Brazos's "accessible" reports
 * draw a title wrapped in its box: the first piece at the margin, each other from where the
 * first ends. Then the table headings of hart_cum_contest. */
static BOOL hart_cum_contest_pieces(TBuf *c, double y, const char *const *pieces, int n)
{
    double x = 20.0 + rpdf_w(pieces[0], 10.0);
    BOOL ok = rpdf_text(c, 20.0, y, 10.0, pieces[0]);
    int i;
    for (i = 1; i < n && ok; i++)
    {
        ok = rpdf_text(c, x, y, 10.0, pieces[i]);
    }
    return ok && rpdf_text(c, 20.0, y - 17.6, 9.0, "Choice") && rpdf_text(c, 179.9, y - 17.6, 9.0, "Party") &&
           rpdf_text(c, 344.2, y - 17.6, 9.0, "Early Voting") &&
           rpdf_text(c, 406.9, y - 17.6, 9.0, "Election Day Voting") && rpdf_text(c, 570.3, y - 17.6, 9.0, "Total");
}

/* One precinct's page of a Brazos vote center's Hart precinct report: heading @p head1 (and
 * @p head2 wrapped below it, or NULL), the precinct line, and the land office contest with its
 * title in @p pieces. */
static BOOL hart_place_page(TBuf *c, const char *head1, const char *head2, const char *pre, const char *voters,
                            const char *const *pieces, int npieces, const char *const rows[2][3])
{
    BOOL ok = hart_page_head(c, head1) && (head2 == NULL || rpdf_text(c, 22.0, 747.9, 10.0, head2)) &&
              hart_pct_line(c, 640.2, pre, voters) && hart_cum_contest_pieces(c, 615.0, pieces, npieces) &&
              hart_cum_row(c, 582.3, "ANN LEE", "REP", rows[0][0], rows[0][1], rows[0][2]) &&
              hart_cum_row(c, 566.4, "BOB RAY", "REP", rows[1][0], rows[1][1], rows[1][2]);
    return ok;
}

/* Brazos's Hart precinct reports of each vote center (P26, G25; tag: reshartplace): a contest
 * title drawn in pieces whose words split at places that differ from file to file reads as one
 * title ("COMMISSIONER OF THE" " GENERAL LAND O" "FFICE - Republican Pa" "rty "); two places'
 * reports (headings "North Hall Precinct" / "Report" and "South Gym ED" / "Precinct Report") load
 * as one election whose counts are their sums, with no notes; a second copy of one place's report
 * is another snapshot and stays apart. */
static int test_results_hart_places(void)
{
    static const char *const k_pa[] = {"COMMISSIONER OF THE", " GENERAL LAND O", "FFICE - Republican Pa", "rty "};
    static const char *const k_pb[] = {"COMMISSIONER OF THE GEN", "ERAL LAND OFFICE - Re", "publican Party "};
    static const char *const k_a101[2][3] = {{"10", "20", "30"}, {"5", "15", "20"}};
    static const char *const k_a102[2][3] = {{"4", "6", "10"}, {"2", "3", "5"}};
    static const char *const k_b101[2][3] = {{"7", "8", "15"}, {"1", "2", "3"}};
    static const char *const k_b103[2][3] = {{"0", "5", "5"}, {"1", "1", "2"}};
    const wchar_t *k_title = L"REP COMMISSIONER OF THE GENERAL LAND OFFICE";
    wchar_t dir[MAX_PATH], p_a[MAX_PATH], p_b[MAX_PATH], p_a2[MAX_PATH];
    wchar_t err[512] = L"";
    TBuf a[2] = {{0}, {0}}, b[2] = {{0}, {0}};
    EeResults *res = NULL;
    uint32_t nres = 0;
    const wchar_t *paths[3];
    const EeResultsContest *ct;
    BOOL ok;
    int rc = 1, i;

    GetTempPathW(MAX_PATH, dir);
    StringCchPrintfW(p_a, MAX_PATH, L"%sRPDF_hart_place_north.pdf", dir);
    StringCchPrintfW(p_b, MAX_PATH, L"%sRPDF_hart_place_south.pdf", dir);
    StringCchPrintfW(p_a2, MAX_PATH, L"%sRPDF_hart_place_north_again.pdf", dir);

    /* North Hall: precincts 101 (120 ballots) and 102 (80); South Gym: 101 (150) and 103 (50) */
    ok = hart_place_page(&a[0], "North Hall Precinct", "Report", "101", "120 of 600 registered voters = 20.00%", k_pa,
                         4, k_a101) &&
         hart_place_page(&a[1], "North Hall Precinct", "Report", "102", "80 of 400 registered voters = 20.00%", k_pa, 4,
                         k_a102) &&
         hart_place_page(&b[0], "South Gym ED", "Precinct Report", "101", "150 of 600 registered voters = 25.00%", k_pb,
                         3, k_b101) &&
         hart_place_page(&b[1], "South Gym ED", "Precinct Report", "103", "50 of 400 registered voters = 12.50%", k_pb, 3,
                         k_b103);
    g_tpdf_widths = TRUE; /* the pieces touch by the font's widths */
    ok = ok && tpdf_write(p_a, a, 2, FALSE) && tpdf_write(p_a2, a, 2, FALSE) && tpdf_write(p_b, b, 2, FALSE);
    g_tpdf_widths = FALSE;
    if (!ok)
    {
        wprintf(L"reshartplace: fixtures\n");
        goto done;
    }

    /* each alone: the title whole */
    paths[0] = p_a;
    paths[1] = p_b;
    for (i = 0; i < 2; i++)
    {
        if (!res_load(&paths[i], 1, &res, &nres, err) || nres != 1 || res[0].ncontests != 1 ||
            (ct = rpdf_contest(&res[0], k_title)) == NULL || ct->nchoices != 2 || res[0].nissues != 0)
        {
            wprintf(L"reshartplace: file %d alone (%u results, %s, %u issues: %s) %s\n", i, nres,
                    nres && res[0].ncontests ? res[0].contests[0].title : L"-", nres ? res[0].nissues : 0,
                    nres && res[0].nissues ? res[0].issues[0].text : L"-", err);
            goto done;
        }
        EeResults_FreeArray(res, nres);
        res = NULL;
        nres = 0;
    }

    /* both: one election of their sums */
    if (!res_load(paths, 2, &res, &nres, err) || nres != 1 || res[0].nsources != 2 || res[0].ncontests != 1 ||
        (ct = rpdf_contest(&res[0], k_title)) == NULL || ct->nchoices != 2 || res[0].nissues != 0 ||
        res[0].choices[ct->first_choice].total != 60 || res[0].choices[ct->first_choice + 1].total != 30 ||
        rpdf_cell(&res[0], ct, 0, L"101", 1) != 28 || rpdf_cell(&res[0], ct, 1, L"102", 0) != 2 ||
        rpdf_cell(&res[0], ct, 0, L"103", 1) != 5 || res[0].ballots_total != 400 || res[0].registered_total != 1000 ||
        res[0].nprecincts != 3 || res[0].precincts[0].ballots != 270 || res[0].precincts[0].registered != 600)
    {
        wprintf(L"reshartplace: both (%u results, %u sources, %u contests, %u issues, ballots %lld) %s\n", nres,
                nres ? res[0].nsources : 0, nres ? res[0].ncontests : 0, nres ? res[0].nissues : 0,
                nres ? (long long)res[0].ballots_total : -1LL, err);
        goto done;
    }
    EeResults_FreeArray(res, nres);
    res = NULL;
    nres = 0;

    /* North Hall twice (two snapshots of one place) and South Gym: the copy is not added in */
    paths[2] = p_a2;
    if (!res_load(paths, 3, &res, &nres, err) || nres != 2 || res[0].ballots_total + res[1].ballots_total != 600)
    {
        wprintf(L"reshartplace: same place twice (%u results) %s\n", nres, err);
        goto done;
    }
    rc = 0;

done:
    g_tpdf_widths = FALSE;
    EeResults_FreeArray(res, nres);
    free(a[0].p);
    free(a[1].p);
    free(b[0].p);
    free(b[1].p);
    DeleteFileW(p_a);
    DeleteFileW(p_b);
    DeleteFileW(p_a2);
    wprintf(L"reshartplace: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* PScript5's two cells in one string: the last digit of @p a (right edge @p ra) and the
 * first of @p b (right edge @p rb) shown together, spread by a character spacing set before
 * a q ... Q that sets it to 0 inside (the Q restores it, as in Travis's L22 report). */
static BOOL rpdf_t3_spread(TBuf *c, double y, double size, double ra, const char *a, double rb, const char *b)
{
    size_t la = strlen(a), lb = strlen(b), i;
    double xa = ra - rpdf_w(a, size), xb = rb - rpdf_w(b, size);
    double xl = ra - rpdf_w(a + la - 1, size); /* a's last digit */
    char b0[2] = {b[0], '\0'};
    BOOL ok = tb_printf(c, "BT %.4f Tc ET q BT 0 Tc ET Q\nBT /T1 1 Tf %.1f 0 0 %.1f %.2f %.2f Tm\n",
                        (xb - xl) / size - 1.0, size, size, xa, y);
    for (i = 0; i + 1 < la && ok; i++)
    {
        char one[2] = {a[i], '\0'};
        ok = tb_printf(c, "(\\%03o)Tj %.4f 0 TD\n", rpdf_t3_code(a[i]), rpdf_w(one, 1.0));
    }
    ok = ok && tb_printf(c, "(\\%03o\\%03o)Tj %.4f 0 TD 0 Tc\n", rpdf_t3_code(a[la - 1]), rpdf_t3_code(b[0]),
                         (xb + rpdf_w(b0, size) - xl) / size);
    for (i = 1; i < lb && ok; i++)
    {
        char one[2] = {b[i], '\0'};
        ok = tb_printf(c, "(\\%03o)Tj %.4f 0 TD\n", rpdf_t3_code(b[i]), rpdf_w(one, 1.0));
    }
    return ok && tb_printf(c, "ET\n");
}

/* glyph outlines for the Type 3 font: GDI on Windows, tdraw elsewhere */
#ifdef _WIN32
#define T3FX(f) (((double)(f).value + (double)(f).fract / 65536.0) / 1000.0)

/* Arial at 1,000 units to the em, for GetGlyphOutlineW. */
typedef struct T3Glyphs
{
    HDC dc;
    HFONT font;
    HGDIOBJ old;
} T3Glyphs;

static BOOL rpdf_t3_glyphs_open(T3Glyphs *g)
{
    ZeroMemory(g, sizeof(*g));
    g->dc = CreateCompatibleDC(NULL);
    g->font = CreateFontW(-1000, 0, 0, 0, FW_NORMAL, FALSE, FALSE, FALSE, ANSI_CHARSET, OUT_TT_ONLY_PRECIS,
                          CLIP_DEFAULT_PRECIS, ANTIALIASED_QUALITY, DEFAULT_PITCH, L"Arial");
    if (g->dc == NULL || g->font == NULL)
    {
        return FALSE;
    }
    g->old = SelectObject(g->dc, g->font);
    return TRUE;
}

static void rpdf_t3_glyphs_close(T3Glyphs *g)
{
    if (g->old != NULL)
    {
        SelectObject(g->dc, g->old);
    }
    if (g->font != NULL)
    {
        DeleteObject(g->font);
    }
    if (g->dc != NULL)
    {
        DeleteDC(g->dc);
    }
}

/* Character @p ch's CharProc: Arial's outline (1 em = 1, y up) filled; a space draws
 * nothing. */
static BOOL rpdf_t3_proc(T3Glyphs *gl, char ch, TBuf *out)
{
    static const MAT2 k_ident = {{0, 1}, {0, 0}, {0, 0}, {0, 1}};
    HDC dc = gl->dc;
    GLYPHMETRICS gm;
    DWORD n;
    unsigned char *buf, *p;
    BOOL ok = tb_printf(out, "1 0 -10 -10 10 10 d1\n");
    if (ch == ' ')
    {
        return ok;
    }
    n = GetGlyphOutlineW(dc, (UINT)(unsigned char)ch, GGO_NATIVE | GGO_UNHINTED, &gm, 0, NULL, &k_ident);
    if (n == GDI_ERROR || n == 0 || (buf = (unsigned char *)malloc(n)) == NULL)
    {
        return FALSE;
    }
    if (GetGlyphOutlineW(dc, (UINT)(unsigned char)ch, GGO_NATIVE | GGO_UNHINTED, &gm, n, buf, &k_ident) == GDI_ERROR)
    {
        free(buf);
        return FALSE;
    }
    for (p = buf; ok && p < buf + n;)
    {
        const TTPOLYGONHEADER *h = (const TTPOLYGONHEADER *)p;
        const unsigned char *q = p + sizeof(TTPOLYGONHEADER), *end = p + h->cb;
        double cx = T3FX(h->pfxStart.x), cy = T3FX(h->pfxStart.y);
        ok = tb_printf(out, "%.4f %.4f m\n", cx, cy);
        while (ok && q < end)
        {
            const TTPOLYCURVE *pc = (const TTPOLYCURVE *)q;
            int i, np = pc->cpfx;
            for (i = 0; ok && i < np; i++)
            {
                double x = T3FX(pc->apfx[i].x), y = T3FX(pc->apfx[i].y);
                if (pc->wType == TT_PRIM_QSPLINE && i + 1 < np)
                {
                    /* a control point: the curve ends halfway to the next, or at the last point */
                    double ex = T3FX(pc->apfx[i + 1].x), ey = T3FX(pc->apfx[i + 1].y);
                    if (i + 2 < np)
                    {
                        ex = (x + ex) / 2.0;
                        ey = (y + ey) / 2.0;
                    }
                    ok = tb_printf(out, "%.4f %.4f %.4f %.4f %.4f %.4f c\n", cx + 2.0 / 3.0 * (x - cx),
                                   cy + 2.0 / 3.0 * (y - cy), ex + 2.0 / 3.0 * (x - ex), ey + 2.0 / 3.0 * (y - ey),
                                   ex, ey);
                    cx = ex;
                    cy = ey;
                    i += (i + 2 >= np); /* the last point ended this curve */
                }
                else if (pc->wType == TT_PRIM_CSPLINE && i + 2 < np)
                {
                    cx = T3FX(pc->apfx[i + 2].x);
                    cy = T3FX(pc->apfx[i + 2].y);
                    ok = tb_printf(out, "%.4f %.4f %.4f %.4f %.4f %.4f c\n", x, y, T3FX(pc->apfx[i + 1].x),
                                   T3FX(pc->apfx[i + 1].y), cx, cy);
                    i += 2;
                }
                else
                {
                    ok = tb_printf(out, "%.4f %.4f l\n", x, y);
                    cx = x;
                    cy = y;
                }
            }
            q += sizeof(WORD) * 2 + sizeof(POINTFX) * (size_t)np;
        }
        ok = ok && tb_printf(out, "h\n");
        p += h->cb;
    }
    free(buf);
    return ok && tb_printf(out, "f\n");
}
#else /* macOS: Arial's outlines from CoreText; Linux: Liberation Sans's from its font file (test/tdraw_*.c) */
typedef struct T3Glyphs
{
    int unused;
} T3Glyphs;

static BOOL rpdf_t3_glyphs_open(T3Glyphs *g)
{
    g->unused = 0;
    return TRUE;
}

static void rpdf_t3_glyphs_close(T3Glyphs *g)
{
    (void)g;
}

/* TDrawPathFn: one outline element as a path operator of the CharProc. */
static int rpdf_t3_path(void *user, int op, double x0, double y0, double x1, double y1, double x2, double y2)
{
    TBuf *out = (TBuf *)user;
    switch (op)
    {
        case 0:
            return tb_printf(out, "%.4f %.4f m\n", x0, y0);
        case 1:
            return tb_printf(out, "%.4f %.4f l\n", x0, y0);
        case 2:
            return tb_printf(out, "%.4f %.4f %.4f %.4f %.4f %.4f c\n", x0, y0, x1, y1, x2, y2);
        default:
            return tb_printf(out, "h\n");
    }
}

/* Character @p ch's CharProc: Arial's outline (1 em = 1, y up) filled; a space draws
 * nothing. */
static BOOL rpdf_t3_proc(T3Glyphs *gl, char ch, TBuf *out)
{
    BOOL ok = tb_printf(out, "1 0 -10 -10 10 10 d1\n");
    (void)gl;
    if (ch == ' ')
    {
        return ok;
    }
    return ok && TDraw_GlyphOutline(ch, rpdf_t3_path, out) && tb_printf(out, "f\n");
}
#endif

/* Write a PDF as Acrobat Distiller makes it from PScript5's output: the pages' text in font
 * T1, a Type 3 font whose glyphs (named /0 /1 ... in order of first use, a space /i255) are
 * Arial outlines, each declared 1 em wide. */
static BOOL rpdf_t3_write(const wchar_t *path, TBuf *pages, int npages, const T3Chars *t3)
{
    TBuf b = {0};
    uint64_t offs[256];
    int nobj = 5 + t3->n + 2 * npages, i;
    T3Glyphs gl;
    FILE *fp = NULL;
    uint64_t xref;
    BOOL ok = rpdf_t3_glyphs_open(&gl) && nobj < (int)ARRAYSIZE(offs);
    ok = ok && tb_printf(&b, "%%PDF-1.4\n");
#define OBJ(n) (offs[n] = b.len, ok = ok && tb_printf(&b, "%d 0 obj\n", n))
    OBJ(1);
    ok = ok && tb_printf(&b, "<< /Type /Catalog /Pages 2 0 R >>\nendobj\n");
    OBJ(2);
    ok = ok && tb_printf(&b, "<< /Type /Pages /Count %d /Kids [", npages);
    for (i = 0; i < npages; i++)
    {
        ok = ok && tb_printf(&b, " %d 0 R", 6 + t3->n + 2 * i);
    }
    ok = ok && tb_printf(&b, " ] >>\nendobj\n");
    OBJ(3);
    ok = ok && tb_printf(&b, "<< /Producer (Acrobat Distiller 23.0 \\(Windows\\)) /Creator (PScript5.dll Version "
                             "5.2.2) >>\nendobj\n");
    OBJ(4);
    ok = ok && tb_printf(&b, "<< /Type /Font /Subtype /Type3 /FontBBox [-10 -10 10 10] /FontMatrix [1 0 0 1 0 0] "
                             "/CharProcs 5 0 R /Encoding << /Type /Encoding /Differences [0");
    for (i = 0; i < t3->n; i++)
    {
        ok = ok && (t3->ch[i] == ' ' ? tb_printf(&b, " /i255") : tb_printf(&b, " /%d", i));
    }
    ok = ok && tb_printf(&b, "] >> /FirstChar 0 /LastChar %d /Widths [", t3->n - 1);
    for (i = 0; i < t3->n; i++)
    {
        ok = ok && tb_printf(&b, " 1");
    }
    ok = ok && tb_printf(&b, " ] /Resources << >> >>\nendobj\n");
    OBJ(5);
    ok = ok && tb_printf(&b, "<<");
    for (i = 0; i < t3->n; i++)
    {
        ok = ok && (t3->ch[i] == ' ' ? tb_printf(&b, " /i255 %d 0 R", 6 + i) : tb_printf(&b, " /%d %d 0 R", i, 6 + i));
    }
    ok = ok && tb_printf(&b, " >>\nendobj\n");
    for (i = 0; i < t3->n && ok; i++)
    {
        TBuf g = {0};
        ok = rpdf_t3_proc(&gl, t3->ch[i], &g);
        OBJ(6 + i);
        ok = ok && tb_printf(&b, "<< /Length %u >>\nstream\n", (unsigned)g.len) && tb_add(&b, g.p, g.len) &&
             tb_printf(&b, "\nendstream\nendobj\n");
        free(g.p);
    }
    for (i = 0; i < npages && ok; i++)
    {
        int pn = 6 + t3->n + 2 * i;
        OBJ(pn);
        ok = ok && tb_printf(&b, "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents %d 0 R "
                                 "/Resources << /Font << /T1 4 0 R >> >> >>\nendobj\n", pn + 1);
        OBJ(pn + 1);
        ok = ok && tb_printf(&b, "<< /Length %u >>\nstream\n", (unsigned)pages[i].len) &&
             tb_add(&b, pages[i].p, pages[i].len) && tb_printf(&b, "\nendstream\nendobj\n");
    }
#undef OBJ
    xref = b.len;
    ok = ok && tb_printf(&b, "xref\n0 %d\n0000000000 65535 f \n", nobj + 1);
    for (i = 1; i <= nobj && ok; i++)
    {
        ok = tb_printf(&b, "%010llu 00000 n \n", (unsigned long long)offs[i]);
    }
    ok = ok && tb_printf(&b, "trailer\n<< /Size %d /Root 1 0 R /Info 3 0 R >>\nstartxref\n%llu\n%%%%EOF\n", nobj + 1,
                         (unsigned long long)xref);
    if (ok)
    {
        ok = (_wfopen_s(&fp, path, L"wb") == 0 && fp != NULL && fwrite(b.p, 1, b.len, fp) == b.len);
        if (fp != NULL)
        {
            fclose(fp);
        }
    }
    rpdf_t3_glyphs_close(&gl);
    free(b.p);
    return ok;
}

/* A results report printed to PDF through PScript5 (tag: resglyph): its text, drawn by a
 * Type 3 font of unnamed glyph outlines (each declared 1 em wide and placed one at a time, a
 * space an empty glyph), is read through OCR; two cells shown as one string spread by a
 * character spacing that a Q restored read as two; the summary then agrees with the
 * plain-text precinct report. */
static int test_results_glyphs(void)
{
    wchar_t dir[MAX_PATH], p_sum[MAX_PATH], p_pre[MAX_PATH];
    wchar_t err[512] = L"";
    TBuf sum = {0}, pre[2] = {{0}, {0}};
    T3Chars t3;
    EeResults *res = NULL;
    uint32_t nres = 0, i;
    const wchar_t *paths[2];
    const EeResultsContest *ct;
    BOOL ok, noted = FALSE, summary = FALSE;
    int rc = 1;
    {
        /* skip when the machine has no OCR language */
        EeOcr *probe = NULL;
        if (!EeOcr_Create(&probe, err, ARRAYSIZE(err)))
        {
            wprintf(L"resglyph skipped (%s)\n", err);
            return 0;
        }
        EeOcr_Destroy(probe);
    }
#ifndef _WIN32
    if (!TDraw_Available())
    {
        wprintf(L"resglyph skipped (no TrueType font to draw its test pages)\n");
        return 0;
    }
#endif
    ZeroMemory(&t3, sizeof(t3));
    GetTempPathW(MAX_PATH, dir);
    StringCchPrintfW(p_sum, MAX_PATH, L"%sRPDF_glyph_cumulative.pdf", dir);
    StringCchPrintfW(p_pre, MAX_PATH, L"%sRPDF_glyph_precinct.pdf", dir);

    /* the summary report, printed through PScript5 */
    g_rpdf_t3 = &t3;
    ok = ess_page(&sum, "Summary Results Report", NULL) && rpdf_text(&sum, 25.0, 689.1, 10.0, "STATISTICS") &&
         ess_heads(&sum, 661.1, FALSE) && rpdf_text(&sum, 21.0, 632.3, 8.0, "Registered Voters - Total") &&
         rpdf_right(&sum, 248.0, 632.3, 8.0, "1,000") && rpdf_text(&sum, 21.0, 613.3, 8.0, "Ballots Cast - Total") &&
         rpdf_right(&sum, 248.0, 613.3, 8.0, "300") && rpdf_right(&sum, 302.0, 613.3, 8.0, "100") &&
         rpdf_right(&sum, 357.0, 613.3, 8.0, "200") && rpdf_text(&sum, 21.0, 594.3, 8.0, "Voter Turnout - Total") &&
         rpdf_right(&sum, 248.0, 594.3, 8.0, "30.00%");
    ok = ok && ess_contest(&sum, 560.0, "Council District 1") && rpdf_text(&sum, 20.0, 490.0, 8.0, "Ann Lee") &&
         rpdf_right(&sum, 248.0, 490.0, 8.0, "76") && rpdf_right(&sum, 308.0, 490.0, 8.0, "79.17%") &&
         rpdf_t3_spread(&sum, 490.0, 8.0, 363.0, "40", 418.0, "36") &&
         ess_row(&sum, 470.0, 20.0, "Dan Roe", "20", "20.83%", "10", "10", NULL);
    ok = ok && ess_contest(&sum, 420.0, "Council District 2") &&
         ess_row(&sum, 350.0, 20.0, "Eve Poe", "150", "71.77%", "40", "110", NULL) &&
         ess_row(&sum, 330.0, 20.0, "Sam Ray", "59", "28.23%", "19", "40", NULL);
    g_rpdf_t3 = NULL;
    /* the precinct report in text: 101 has Council District 2, 102 has District 1 */
    ok = ok && ess_page(&pre[0], "Precinct Summary Results Report", "101") &&
         rpdf_text(&pre[0], 24.0, 670.1, 10.0, "STATISTICS") && ess_heads(&pre[0], 641.1, FALSE) &&
         rpdf_right(&pre[0], 248.0, 611.0, 8.0, "600") &&
         rpdf_text(&pre[0], 20.0, 609.0, 8.0, "Registered Voters - Total") &&
         rpdf_right(&pre[0], 302.0, 594.3, 8.0, "60") && rpdf_right(&pre[0], 357.0, 594.3, 8.0, "140") &&
         rpdf_right(&pre[0], 248.0, 592.0, 8.0, "200") && rpdf_text(&pre[0], 20.0, 590.0, 8.0, "Ballots Cast - Total") &&
         ess_contest(&pre[0], 560.0, "Council District 2") &&
         ess_row(&pre[0], 490.0, 20.0, "Eve Poe", "150", "71.77%", "40", "110", NULL) &&
         ess_row(&pre[0], 470.0, 20.0, "Sam Ray", "59", "28.23%", "19", "40", NULL);
    ok = ok && ess_page(&pre[1], "Precinct Summary Results Report", "102") &&
         rpdf_text(&pre[1], 24.0, 670.1, 10.0, "STATISTICS") && ess_heads(&pre[1], 641.1, FALSE) &&
         rpdf_right(&pre[1], 248.0, 611.0, 8.0, "400") &&
         rpdf_text(&pre[1], 20.0, 609.0, 8.0, "Registered Voters - Total") &&
         rpdf_right(&pre[1], 302.0, 594.3, 8.0, "40") && rpdf_right(&pre[1], 357.0, 594.3, 8.0, "60") &&
         rpdf_right(&pre[1], 248.0, 592.0, 8.0, "100") && rpdf_text(&pre[1], 20.0, 590.0, 8.0, "Ballots Cast - Total") &&
         ess_contest(&pre[1], 560.0, "Council District 1") &&
         ess_row(&pre[1], 490.0, 20.0, "Ann Lee", "76", "79.17%", "40", "36", NULL) &&
         ess_row(&pre[1], 470.0, 20.0, "Dan Roe", "20", "20.83%", "10", "10", NULL);
    ok = ok && rpdf_t3_write(p_sum, &sum, 1, &t3);
    g_tpdf_producer = "iText 2.1.7 by 1T3XT";
    ok = ok && tpdf_write(p_pre, pre, 2, FALSE);
    g_tpdf_producer = NULL;
    if (!ok)
    {
        wprintf(L"resglyph: fixtures\n");
        goto done;
    }

    paths[0] = p_sum;
    paths[1] = p_pre;
    if (!res_load(paths, 2, &res, &nres, err) || nres != 1)
    {
        wprintf(L"resglyph: load (%u) %s\n", nres, err);
        goto done;
    }
    for (i = 0; i < res[0].nsources; i++)
    {
        summary = summary || res[0].sources[i].format == EE_RES_FMT_ESS_SUMMARY;
    }
    for (i = 0; i < res[0].nissues; i++)
    {
        noted = noted || wcsstr(res[0].issues[i].text, L"glyph outlines") != NULL;
    }
    ct = rpdf_contest(&res[0], L"Council District 1");
    if (!summary || !noted || res[0].nsources != 2 || res[0].ncontests != 2 || ct == NULL || ct->nchoices != 2 ||
        wcscmp(res[0].choices[ct->first_choice].name, L"Ann Lee") != 0 || res[0].choices[ct->first_choice].total != 76 ||
        rpdf_contest(&res[0], L"Council District 2") == NULL || res[0].registered_total != 1000 ||
        res[0].ballots_total != 300 || !rpdf_no_diffs(&res[0]))
    {
        wprintf(L"resglyph: summary (summary %d, note %d, %u sources, %u contests)\n", summary, noted,
                res[0].nsources, res[0].ncontests);
        goto done;
    }
    rc = 0;

done:
    g_rpdf_t3 = NULL;
    EeResults_FreeArray(res, nres);
    free(sum.p);
    free(pre[0].p);
    free(pre[1].p);
    DeleteFileW(p_sum);
    DeleteFileW(p_pre);
    wprintf(L"resglyph: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* Texas Secretary of State canvass report, signed and scanned (tag: ressos). */
/* Write @p pages as Acrobat's Paper Capture leaves a scan (Brazos's): each page image drawn
 * through a form XObject, under an invisible OCR text layer with letters doubled and numbers on
 * the wrong rows, and "Paper Capture" in the Producer. */
static BOOL tpdf_write_paper_capture(const wchar_t *path, unsigned char *const *pages, int npages, int w, int h)
{
    static const char k_Layer[] = "BT /F1 10 Tf 3 Tr 1 0 0 1 200 740 Tm (Texas Secrreettary of Sttate) Tj "
                                  "1 0 0 1 60 560 Tm (PROPOSITIOONN 11 \\(SJR 5599\\) AAGGAAIINNSSTT 142599) Tj ET ";
    static const char k_Form[] = "q 612 0 0 792 0 0 cm /Im0 Do Q ";
    TBuf b = {0};
    uint64_t offs[64];
    uint64_t xref_off;
    int i, nobj = 4 + npages * 4;
    BOOL ok = TRUE;
    FILE *fp = NULL;
    if (nobj + 1 >= (int)ARRAYSIZE(offs))
    {
        return FALSE;
    }
#define POBJ(n) (offs[n] = b.len, ok = ok && tb_printf(&b, "%d 0 obj\n", n))
    ok = tb_printf(&b, "%%PDF-1.6\n");
    POBJ(1);
    ok = ok && tb_printf(&b, "<< /Type /Catalog /Pages 2 0 R >>\nendobj\n");
    POBJ(2);
    ok = ok && tb_printf(&b, "<< /Type /Pages /Count %d /Kids [", npages);
    for (i = 0; i < npages; i++)
    {
        ok = ok && tb_printf(&b, " %d 0 R", 5 + i * 4);
    }
    ok = ok && tb_printf(&b, " ] >>\nendobj\n");
    POBJ(3);
    ok = ok && tb_printf(&b, "<< /Producer (Adobe Acrobat \\(64-bit\\) 25 Paper Capture Plug-in) >>\nendobj\n");
    POBJ(4);
    ok = ok && tb_printf(&b, "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>\nendobj\n");
    for (i = 0; i < npages && ok; i++)
    {
        static const char k_Page[] = "q /Fm0 Do Q ";
        int pn = 5 + i * 4;
        mz_ulong clen = mz_compressBound((mz_ulong)((size_t)w * h));
        unsigned char *z = (unsigned char *)malloc(clen);
        if (z == NULL || mz_compress(z, &clen, pages[i], (mz_ulong)((size_t)w * h)) != MZ_OK)
        {
            free(z);
            ok = FALSE;
            break;
        }
        POBJ(pn);
        ok = ok && tb_printf(&b, "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents %d 0 R "
                                 "/Resources << /XObject << /Fm0 %d 0 R >> /Font << /F1 4 0 R >> >> >>\nendobj\n",
                             pn + 1, pn + 2);
        POBJ(pn + 1);
        ok = ok && tb_printf(&b, "<< /Length %u >>\nstream\n%s%s\nendstream\nendobj\n",
                             (unsigned)(strlen(k_Page) + strlen(k_Layer)), k_Page, k_Layer);
        POBJ(pn + 2);
        ok = ok && tb_printf(&b, "<< /Type /XObject /Subtype /Form /BBox [0 0 612 792] /Resources << /XObject << "
                                 "/Im0 %d 0 R >> >> /Length %u >>\nstream\n%s\nendstream\nendobj\n",
                             pn + 3, (unsigned)strlen(k_Form), k_Form);
        POBJ(pn + 3);
        ok = ok && tb_printf(&b, "<< /Type /XObject /Subtype /Image /Width %d /Height %d /ColorSpace /DeviceGray "
                                 "/BitsPerComponent 8 /Filter /FlateDecode /Length %lu >>\nstream\n",
                             w, h, (unsigned long)clen);
        ok = ok && tb_add(&b, z, clen) && tb_printf(&b, "\nendstream\nendobj\n");
        free(z);
    }
    xref_off = b.len;
    ok = ok && tb_printf(&b, "xref\n0 %d\n0000000000 65535 f \n", nobj + 1);
    for (i = 1; i <= nobj && ok; i++)
    {
        ok = tb_printf(&b, "%010lu 00000 n \n", (unsigned long)offs[i]);
    }
    ok = ok && tb_printf(&b, "trailer\n<< /Size %d /Root 1 0 R /Info 3 0 R >>\nstartxref\n%lu\n%%%%EOF\n", nobj + 1,
                         (unsigned long)xref_off);
#undef POBJ
    if (ok)
    {
        ok = (_wfopen_s(&fp, path, L"wb") == 0 && fp != NULL && fwrite(b.p, 1, b.len, fp) == b.len);
        if (fp != NULL)
        {
            fclose(fp);
        }
    }
    free(b.p);
    return ok;
}

/* A choice's total in a loaded contest, or -2 when the choice is not there. */
static int64_t sos_total(const EeResults *r, const EeResultsContest *ct, const wchar_t *name, const wchar_t *party)
{
    uint32_t k;
    for (k = 0; ct != NULL && k < ct->nchoices; k++)
    {
        const EeResultsChoice *ch = &r->choices[ct->first_choice + k];
        if (wcscmp(ch->name, name) == 0)
        {
            if (party != NULL && (ch->party == NULL || wcscmp(ch->party, party) != 0))
            {
                return -2;
            }
            return ch->total;
        }
    }
    return -2;
}

/* The form's two pages: its heading, the county on a row of its own, "Ballot Measures" rows of
 * measure, FOR / AGAINST and votes continued on page 2, a contest of candidate, party and votes,
 * the certification and signature (not rows), and each page's footer. Loaded as a plain scan,
 * and as Paper Capture leaves it (the image in a form XObject under a garbled text layer, read
 * by OCR instead): county totals, the voters voted, the format and the note. */
static int test_results_sos(void)
{
    wchar_t dir[MAX_PATH], p_scan[MAX_PATH], p_layer[MAX_PATH];
    wchar_t err[512] = L"";
    unsigned char *pages[2] = {NULL, NULL};
    TPage p;
    int rc = 1, v, y;
    {
        EeOcr *probe = NULL;
        if (!EeOcr_Create(&probe, err, ARRAYSIZE(err)))
        {
            wprintf(L"ressos skipped (%s)\n", err);
            return 0;
        }
        EeOcr_Destroy(probe);
    }
#ifndef _WIN32
    if (!TDraw_Available())
    {
        wprintf(L"ressos skipped (no TrueType font to draw its test pages)\n");
        return 0;
    }
#endif
    GetTempPathW(MAX_PATH, dir);
    StringCchPrintfW(p_scan, MAX_PATH, L"%sRPDF_sos_scan.pdf", dir);
    StringCchPrintfW(p_layer, MAX_PATH, L"%sRPDF_sos_layer.pdf", dir);
    if (!tpage_begin(&p))
    {
        goto done;
    }
    tpage_text(&p, 470, 80, L"Texas Secretary of State");
    tpage_text(&p, 520, 130, L"Canvass Report");
    tpage_text(&p, 360, 180, L"2025 NOVEMBER 4TH CONSTITUTIONAL AMENDMENT");
    tpage_text(&p, 510, 225, L"November 04, 2025");
    tpage_text(&p, 50, 290, L"EXAMPLE");
    tpage_text(&p, 330, 340, L"Total # of Voters Voted:");
    tpage_text(&p, 860, 340, L"20942");
    tpage_text(&p, 330, 385, L"Provisional Votes Counted:");
    tpage_text(&p, 900, 385, L"4");
    tpage_text(&p, 1100, 410, L"Votes");
    tpage_text(&p, 50, 460, L"Ballot Measures");
    y = 530;
    tpage_text(&p, 90, y, L"PROPOSITION 1 (SJR 59)");
    tpage_text(&p, 680, y, L"FOR");
    tpage_text(&p, 1080, y, L"14887");
    y += 45;
    tpage_text(&p, 90, y, L"PROPOSITION 1 (SJR 59)");
    tpage_text(&p, 680, y, L"AGAINST");
    tpage_text(&p, 1080, y, L"5675");
    y += 45;
    tpage_text(&p, 90, y, L"PROPOSITION 2 (SJR 18)");
    tpage_text(&p, 680, y, L"FOR");
    tpage_text(&p, 1080, y, L"14259");
    tpage_text(&p, 50, 1500, L"2025-11-13");
    tpage_text(&p, 560, 1500, L"Page 1 of 2");
    pages[0] = tpage_end(&p);
    if (!tpage_begin(&p))
    {
        goto done;
    }
    tpage_text(&p, 90, 80, L"PROPOSITION 2 (SJR 18)");
    tpage_text(&p, 680, 80, L"AGAINST");
    tpage_text(&p, 1080, 80, L"6300");
    tpage_text(&p, 50, 180, L"STATE REPRESENTATIVE DISTRICT 9");
    tpage_text(&p, 100, 240, L"Trent Ashby");
    tpage_text(&p, 680, 240, L"REP");
    tpage_text(&p, 1080, 240, L"28489");
    tpage_text(&p, 100, 290, L"Jane Doe");
    tpage_text(&p, 680, 290, L"WRI");
    tpage_text(&p, 1080, 290, L"12");
    tpage_text(&p, 50, 380, L"I, __________, EXAMPLE County do hereby certify the results as shown on the official");
    tpage_text(&p, 50, 470, L"Signature");
    tpage_text(&p, 680, 470, L"Date 11 13 2025");
    tpage_text(&p, 50, 1500, L"2025-11-13");
    tpage_text(&p, 560, 1500, L"Page 2 of 2");
    pages[1] = tpage_end(&p);
    if (pages[0] == NULL || pages[1] == NULL || !tpdf_write_images(p_scan, pages, 2, 1224, 1584) ||
        !tpdf_write_paper_capture(p_layer, pages, 2, 1224, 1584))
    {
        wprintf(L"ressos: fixtures\n");
        goto done;
    }
    for (v = 0; v < 2; v++)
    {
        const wchar_t *one = v == 0 ? p_scan : p_layer;
        EeResults *res = NULL;
        uint32_t nres = 0, i;
        const EeResultsContest *p1, *p2, *rep;
        BOOL noted = FALSE, ok;
        if (!res_load(&one, 1, &res, &nres, err) || nres != 1)
        {
            wprintf(L"ressos: %s load (%u) %s\n", v == 0 ? L"scan" : L"layer", nres, err);
            EeResults_FreeArray(res, nres);
            goto done;
        }
        for (i = 0; i < res[0].nissues; i++)
        {
            noted = noted || wcsstr(res[0].issues[i].text, L"Secretary of State canvass report") != NULL;
        }
        p1 = rpdf_contest(&res[0], L"PROPOSITION 1 (SJR 59)");
        p2 = rpdf_contest(&res[0], L"PROPOSITION 2 (SJR 18)");
        rep = rpdf_contest(&res[0], L"STATE REPRESENTATIVE DISTRICT 9");
        ok = noted && res[0].nsources == 1 && res[0].sources[0].format == EE_RES_FMT_SOS_CANVASS &&
             res[0].ncontests == 3 && res[0].ballots_total == 20942 && res[0].nprecincts == 0 &&
             res[0].region != NULL && wcscmp(res[0].region, L"Example County") == 0 && res[0].election_date != NULL &&
             wcscmp(res[0].election_date, L"November 4, 2025") == 0 && res[0].election_name != NULL &&
             wcscmp(res[0].election_name, L"2025 NOVEMBER 4TH CONSTITUTIONAL AMENDMENT") == 0 &&
             p1 != NULL && p1->nchoices == 2 && sos_total(&res[0], p1, L"FOR", NULL) == 14887 &&
             sos_total(&res[0], p1, L"AGAINST", NULL) == 5675 && p2 != NULL && p2->nchoices == 2 &&
             sos_total(&res[0], p2, L"FOR", NULL) == 14259 && sos_total(&res[0], p2, L"AGAINST", NULL) == 6300 &&
             rep != NULL && rep->nchoices == 2 && sos_total(&res[0], rep, L"Trent Ashby", L"REP") == 28489 &&
             sos_total(&res[0], rep, L"Jane Doe", L"WRI") == 12;
        if (!ok)
        {
            uint32_t c, k;
            wprintf(L"ressos: %s (note %d, %u contests, ballots %lld, region %s, date %s)\n",
                    v == 0 ? L"scan" : L"layer", noted, res[0].ncontests, (long long)res[0].ballots_total,
                    res[0].region ? res[0].region : L"-", res[0].election_date ? res[0].election_date : L"-");
            for (c = 0; c < res[0].ncontests; c++)
            {
                const EeResultsContest *ct = &res[0].contests[c];
                for (k = 0; k < ct->nchoices; k++)
                {
                    const EeResultsChoice *ch = &res[0].choices[ct->first_choice + k];
                    wprintf(L"   %s | %s | %s | %lld\n", ct->title, ch->name, ch->party ? ch->party : L"",
                            (long long)ch->total);
                }
            }
            EeResults_FreeArray(res, nres);
            goto done;
        }
        EeResults_FreeArray(res, nres);
    }
    rc = 0;
done:
    free(pages[0]);
    free(pages[1]);
    DeleteFileW(p_scan);
    DeleteFileW(p_layer);
    wprintf(L"ressos: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* A Clarity combined primary (Tarrant): both parties' contests under the same titles with no
 * party prefix, the choices carrying party="DEM" / "REP", and a party proposition. */
static const char k_res_primary_xml[] =
    "\xEF\xBB\xBF<?xml version=\"1.0\" encoding=\"utf-8\"?>\r\n"
    "<ElectionResult><Timestamp>3/10/2026 1:00:00 PM CST</Timestamp>"
    "<ElectionName>Primary Elections 3/3/2026</ElectionName><ElectionDate>3/3/2026</ElectionDate>"
    "<Region>Test</Region><VoterTurnout totalVoters=\"500\" ballotsCast=\"140\" voterTurnout=\"28.00\">"
    "<Precincts><Precinct name=\"101\" totalVoters=\"500\" ballotsCast=\"140\" voterTurnout=\"28.00\" />"
    "</Precincts></VoterTurnout>"
    "<Contest key=\"1\" text=\"United States Senator\" voteFor=\"1\" isQuestion=\"false\">"
    "<Choice key=\"1\" text=\"Ann Dem\" party=\"DEM\" totalVotes=\"30\"><VoteType name=\"Early\" votes=\"30\">"
    "<Precinct name=\"101\" votes=\"30\" /></VoteType></Choice>"
    "<Choice key=\"2\" text=\"Bo Dem\" party=\"DEM\" totalVotes=\"20\"><VoteType name=\"Early\" votes=\"20\">"
    "<Precinct name=\"101\" votes=\"20\" /></VoteType></Choice></Contest>"
    "<Contest key=\"2\" text=\"United States Senator\" voteFor=\"1\" isQuestion=\"false\">"
    "<Choice key=\"3\" text=\"Cy Rep\" party=\"REP\" totalVotes=\"50\"><VoteType name=\"Early\" votes=\"50\">"
    "<Precinct name=\"101\" votes=\"50\" /></VoteType></Choice>"
    "<Choice key=\"4\" text=\"Di Rep\" party=\"REP\" totalVotes=\"40\"><VoteType name=\"Early\" votes=\"40\">"
    "<Precinct name=\"101\" votes=\"40\" /></VoteType></Choice></Contest>"
    "<Contest key=\"3\" text=\"Republican Party Proposition 1\" voteFor=\"1\" isQuestion=\"true\">"
    "<Choice key=\"5\" text=\"Yes\" party=\"REP\" totalVotes=\"70\"><VoteType name=\"Early\" votes=\"70\">"
    "<Precinct name=\"101\" votes=\"70\" /></VoteType></Choice>"
    "<Choice key=\"6\" text=\"No\" party=\"REP\" totalVotes=\"20\"><VoteType name=\"Early\" votes=\"20\">"
    "<Precinct name=\"101\" votes=\"20\" /></VoteType></Choice></Contest></ElectionResult>\r\n";

/* Compare pairs contests that name their primary party differently: a Clarity combined
 * primary's "United States Senator" (DEM choices, then REP choices) with a Hart CVR's "DEM
 * United States Senator" / "REP United States Senator" whatever their order, a party
 * proposition whose choices carry no party, and Wichita's "U.S. Senator - Republican Party"
 * and "PRESIDENT - VOTE FOR ONE OR NONE" (tag: rescmpparty). */
static int test_results_compare_party(void)
{
    static const EeResultsTallyItem k_cvr[] = {
        {1, L"REP United States Senator", L"Cy Rep", NULL, 50},
        {1, L"REP United States Senator", L"Di Rep", NULL, 40},
        {2, L"DEM United States Senator", L"Ann Dem", NULL, 30},
        {2, L"DEM United States Senator", L"Bo Dem", NULL, 19},
        {3, L"REP Republican Party Proposition 1", L"Yes", NULL, 70},
        {3, L"REP Republican Party Proposition 1", L"No", NULL, 20},
    };
    static const EeResultsTallyItem k_wres[] = {
        {1, L"U.S. Senator - Republican Party", L"Cy Rep", NULL, 50},
        {2, L"PRESIDENT/VICE PRESIDENT - VOTE FOR ONE OR NONE", L"TRUMP/VANCE", NULL, 9},
    };
    static const EeResultsTallyItem k_wcvr[] = {
        {1, L"President/Vice President", L"Trump/Vance", NULL, 9},
        {2, L"REP U.S. Senator", L"Cy Rep", NULL, 50},
    };
    wchar_t dir[MAX_PATH], p_xml[MAX_PATH];
    wchar_t err[512] = L"";
    const wchar_t *paths[1];
    EeResults *x = NULL;
    EeResults t, w, wc;
    uint32_t nx = 0, nd = 0;
    EeResultsDiff *d = NULL;
    const EeResultsDiff *r;
    int rc = 1;

    EeResults_Init(&t);
    EeResults_Init(&w);
    EeResults_Init(&wc);
    GetTempPathW(MAX_PATH, dir);
    StringCchPrintfW(p_xml, MAX_PATH, L"%sCMP_primary_detail.xml", dir);
    paths[0] = p_xml;
    if (!cvr_write_bytes(p_xml, k_res_primary_xml, strlen(k_res_primary_xml)) || !res_load(paths, 1, &x, &nx, err) ||
        nx != 1 || !EeResults_FromTally(k_cvr, ARRAYSIZE(k_cvr), EE_RES_UNKNOWN, &t))
    {
        wprintf(L"rescmpparty: fixtures (%u) %s\n", nx, err);
        goto done;
    }
    if (!EeResults_Compare(x, NULL, NULL, &t, NULL, NULL, &d, &nd) ||
        rescmp_count(d, nd, EE_DIFF_ONLY_A) != 0 || rescmp_count(d, nd, EE_DIFF_ONLY_B) != 0 ||
        rescmp_count(d, nd, EE_DIFF_DIFFERS) != 1 ||
        (r = rescmp_find(d, nd, L"United States Senator", 0, L"Bo Dem", NULL, NULL)) == NULL ||
        r->status != EE_DIFF_DIFFERS || r->a != 20 || r->b != 19 ||
        (r = rescmp_find(d, nd, L"United States Senator", 0, L"Cy Rep", NULL, NULL)) == NULL ||
        r->status != EE_DIFF_MATCH ||
        (r = rescmp_find(d, nd, L"Republican Party Proposition 1", 0, L"Yes", NULL, NULL)) == NULL ||
        r->status != EE_DIFF_MATCH)
    {
        wprintf(L"rescmpparty: primary (%u rows: %u only results, %u only CVR, %u differ)\n", nd,
                rescmp_count(d, nd, EE_DIFF_ONLY_A), rescmp_count(d, nd, EE_DIFF_ONLY_B),
                rescmp_count(d, nd, EE_DIFF_DIFFERS));
        goto done;
    }
    EeResults_FreeDiff(d, nd);
    d = NULL;

    if (!EeResults_FromTally(k_wres, ARRAYSIZE(k_wres), EE_RES_UNKNOWN, &w) ||
        !EeResults_FromTally(k_wcvr, ARRAYSIZE(k_wcvr), EE_RES_UNKNOWN, &wc) ||
        !EeResults_Compare(&w, NULL, NULL, &wc, NULL, NULL, &d, &nd) ||
        rescmp_count(d, nd, EE_DIFF_ONLY_A) != 0 || rescmp_count(d, nd, EE_DIFF_ONLY_B) != 0 ||
        rescmp_count(d, nd, EE_DIFF_DIFFERS) != 0)
    {
        wprintf(L"rescmpparty: title suffixes (%u rows: %u only results, %u only CVR)\n", nd,
                rescmp_count(d, nd, EE_DIFF_ONLY_A), rescmp_count(d, nd, EE_DIFF_ONLY_B));
        goto done;
    }
    rc = 0;

done:
    EeResults_FreeDiff(d, nd);
    EeResults_FreeArray(x, nx);
    EeResults_Clear(&t);
    EeResults_Clear(&w);
    EeResults_Clear(&wc);
    DeleteFileW(p_xml);
    wprintf(L"rescmpparty: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* Dallas L26: a summary.csv listing each candidate of one contest twice (the shares add to
 * 100), "For (A Favor)" / "Against (En Contra)" for a CVR's "For" / "Against", and "NP". */
static const char k_res_dup_summary[] =
    "\"line number\",\"contest name\",\"choice name\",\"party name\",\"total votes\",\"percent of votes\","
    "\"registered voters\",\"ballots cast\",\"num Precinct total\",\"num Precinct rptg\",\"over votes\","
    "\"under votes\"\r\n"
    "1,\"ISD Trustees, At- Large (Vote For 2)\",\"Ann\",\"NON\",30,30.00,900,60,2,2,\"0\",\"0\"\r\n"
    "2,\"ISD Trustees, At- Large (Vote For 2)\",\"Ann\",\"NON\",20,20.00,900,60,2,2,\"0\",\"0\"\r\n"
    "3,\"ISD Trustees, At- Large (Vote For 2)\",\"Bo\",\"NON\",25,25.00,900,60,2,2,\"0\",\"0\"\r\n"
    "4,\"ISD Trustees, At- Large (Vote For 2)\",\"Bo\",\"NON\",15,15.00,900,60,2,2,\"0\",\"0\"\r\n"
    "5,\"ISD Trustees, At- Large (Vote For 2)\",\"Cy\",\"NON\",10,10.00,900,60,2,2,\"0\",\"0\"\r\n"
    "6,\"Town Proposition R (Vote For 1)\",\"For (A Favor)\",\"NON\",236,97.52,900,243,2,2,\"0\",\"0\"\r\n"
    "7,\"Town Proposition R (Vote For 1)\",\"Against (En Contra)\",\"NON\",6,2.48,900,243,2,2,\"0\",\"0\"\r\n"
    "8,\"Town Proposition S (Vote For 1)\",\"For (A Favor)\",\"NON\",5,50.00,900,10,2,2,\"0\",\"0\"\r\n"
    "9,\"Town Proposition S (Vote For 1)\",\"For (Bond)\",\"NON\",5,50.00,900,10,2,2,\"0\",\"0\"\r\n"
    "10,\"Town Mayor (Vote For 1)\",\"Dee Doe\",\"NON\",7,100.00,900,8,2,2,\"0\",\"0\"\r\n";

/* detail.xml with a candidate listed twice (precincts 101 and 102), and one with it once. */
#define RES_DUP_XML_HEAD                                                                            \
    "\xEF\xBB\xBF<?xml version=\"1.0\" encoding=\"utf-8\"?>\r\n"                                    \
    "<ElectionResult><Timestamp>5/11/2026 2:00:00 PM CDT</Timestamp>"                               \
    "<ElectionName>Joint Election</ElectionName><ElectionDate>5/2/2026</ElectionDate>"              \
    "<Region>Test</Region><VoterTurnout totalVoters=\"900\" ballotsCast=\"60\" voterTurnout=\"6.67\">" \
    "<Precincts><Precinct name=\"101\" totalVoters=\"500\" ballotsCast=\"40\" voterTurnout=\"8.00\" />" \
    "<Precinct name=\"102\" totalVoters=\"400\" ballotsCast=\"20\" voterTurnout=\"5.00\" />"          \
    "</Precincts></VoterTurnout>"                                                                   \
    "<Contest key=\"1\" text=\"ISD Trustees, At- Large\" voteFor=\"2\" isQuestion=\"false\">"
#define RES_DUP_XML_CHOICE(key, name, p101, p102, tot)                                              \
    "<Choice key=\"" key "\" text=\"" name "\" party=\"NON\" totalVotes=\"" tot "\">"               \
    "<VoteType name=\"Early\" votes=\"" tot "\"><Precinct name=\"101\" votes=\"" p101 "\" />"       \
    "<Precinct name=\"102\" votes=\"" p102 "\" /></VoteType></Choice>"
static const char k_res_dup_xml[] = RES_DUP_XML_HEAD RES_DUP_XML_CHOICE("1", "Ann", "3", "1", "4")
    RES_DUP_XML_CHOICE("2", "Bo", "4", "0", "4") RES_DUP_XML_CHOICE("3", "Ann", "2", "2", "4")
        "</Contest></ElectionResult>\r\n";
static const char k_res_one_xml[] = RES_DUP_XML_HEAD RES_DUP_XML_CHOICE("1", "Ann", "5", "4", "9")
    RES_DUP_XML_CHOICE("2", "Bo", "4", "0", "4") "</Contest></ElectionResult>\r\n";

/* Compare sums a contest's same-named choices (summary.csv keeps them in one contest when the
 * shares fit under 100; precinct and vote-type rows sum too) and pairs choices left over whose
 * names differ only by a parenthesis or "NP" at the end, when the pairing is unique; contests
 * left pair when one title adds words at the end, or at the front, and their choices agree;
 * titles that fit each other alike pair by agreeing totals, then in order, and a title with
 * words inside pairs by candidates no other contest has (tag: rescmpgroup). */
static int test_results_compare_groups(void)
{
    static const EeResultsTallyItem k_cvr[] = {
        {1, L"ISD Trustees, At- Large", L"Ann", NULL, 50},
        {1, L"ISD Trustees, At- Large", L"Bo", NULL, 40},
        {1, L"ISD Trustees, At- Large", L"Cy", NULL, 10},
        {2, L"Town Proposition R", L"For", NULL, 236},
        {2, L"Town Proposition R", L"Against", NULL, 6},
        {3, L"Town Proposition S", L"For", NULL, 10},
        {4, L"Town Mayor", L"Dee Doe NP", NULL, 7},
    };
    wchar_t dir[MAX_PATH], p_sum[MAX_PATH], p_dup[MAX_PATH], p_one[MAX_PATH];
    wchar_t err[512] = L"";
    const wchar_t *paths[1];
    EeResults *s = NULL, *xd = NULL, *xo = NULL;
    EeResults t;
    uint32_t ns = 0, nxd = 0, nxo = 0, nd = 0;
    EeResultsDiff *d = NULL;
    const EeResultsDiff *r;
    int rc = 1;

    EeResults_Init(&t);
    GetTempPathW(MAX_PATH, dir);
    StringCchPrintfW(p_sum, MAX_PATH, L"%sCMPG_summary.csv", dir);
    StringCchPrintfW(p_dup, MAX_PATH, L"%sCMPG_dup_detail.xml", dir);
    StringCchPrintfW(p_one, MAX_PATH, L"%sCMPG_one_detail.xml", dir);
    if (!cvr_write_bytes(p_sum, k_res_dup_summary, strlen(k_res_dup_summary)) ||
        !cvr_write_bytes(p_dup, k_res_dup_xml, strlen(k_res_dup_xml)) ||
        !cvr_write_bytes(p_one, k_res_one_xml, strlen(k_res_one_xml)) ||
        !EeResults_FromTally(k_cvr, ARRAYSIZE(k_cvr), EE_RES_UNKNOWN, &t))
    {
        wprintf(L"rescmpgroup: fixtures\n");
        goto done;
    }
    paths[0] = p_sum;
    if (!res_load(paths, 1, &s, &ns, err) || ns != 1 || s->ncontests != 4 || s->contests[0].nchoices != 5)
    {
        wprintf(L"rescmpgroup: summary (%u contests) %s\n", s != NULL ? s->ncontests : 0, err);
        goto done;
    }
    /* Ann 30 + 20 = 50 and Bo 25 + 15 = 40 as the CVR's; "For (A Favor)" = "For", "Dee Doe" =
     * "Dee Doe NP"; Proposition S's "For" fits two choices, so none pairs. */
    if (!EeResults_Compare(s, NULL, NULL, &t, NULL, NULL, &d, &nd) || rescmp_count(d, nd, EE_DIFF_DIFFERS) != 0 ||
        rescmp_count(d, nd, EE_DIFF_ONLY_A) != 2 || rescmp_count(d, nd, EE_DIFF_ONLY_B) != 1 ||
        (r = rescmp_find(d, nd, L"ISD Trustees, At- Large", 0, L"Ann", NULL, NULL)) == NULL || r->a != 50 ||
        r->b != 50 || rescmp_find(d, nd, L"ISD Trustees, At- Large", 1, L"Ann", NULL, NULL) != NULL ||
        (r = rescmp_find(d, nd, L"Town Proposition R", 0, L"For (A Favor)", NULL, NULL)) == NULL ||
        r->status != EE_DIFF_MATCH || r->b != 236 ||
        (r = rescmp_find(d, nd, L"Town Mayor", 0, L"Dee Doe", NULL, NULL)) == NULL || r->status != EE_DIFF_MATCH ||
        (r = rescmp_find(d, nd, L"Town Proposition S", 0, L"For", NULL, NULL)) == NULL ||
        r->status != EE_DIFF_ONLY_B)
    {
        wprintf(L"rescmpgroup: summary vs CVR (%u rows: %u only results, %u only CVR, %u differ)\n", nd,
                rescmp_count(d, nd, EE_DIFF_ONLY_A), rescmp_count(d, nd, EE_DIFF_ONLY_B),
                rescmp_count(d, nd, EE_DIFF_DIFFERS));
        goto done;
    }
    EeResults_FreeDiff(d, nd);
    d = NULL;

    /* Ann twice (101: 3 + 2, 102: 1 + 2) against Ann once (101: 5, 102: 4): only 102 differs. */
    paths[0] = p_dup;
    if (!res_load(paths, 1, &xd, &nxd, err) || nxd != 1)
    {
        wprintf(L"rescmpgroup: dup xml %s\n", err);
        goto done;
    }
    paths[0] = p_one;
    if (!res_load(paths, 1, &xo, &nxo, err) || nxo != 1)
    {
        wprintf(L"rescmpgroup: one xml %s\n", err);
        goto done;
    }
    if (!EeResults_Compare(xd, NULL, NULL, xo, NULL, NULL, &d, &nd) || rescmp_count(d, nd, EE_DIFF_ONLY_A) != 0 ||
        rescmp_count(d, nd, EE_DIFF_ONLY_B) != 0 ||
        (r = rescmp_find(d, nd, L"ISD Trustees, At- Large", 0, L"Ann", NULL, NULL)) == NULL || r->a != 8 ||
        r->b != 9 || (r = rescmp_find(d, nd, L"ISD Trustees, At- Large", 0, L"Ann", L"102", NULL)) == NULL ||
        r->a != 3 || r->b != 4 ||
        (r = rescmp_find(d, nd, L"ISD Trustees, At- Large", 0, L"Ann", L"102", L"Early")) == NULL || r->a != 3 ||
        r->b != 4 || rescmp_find(d, nd, L"ISD Trustees, At- Large", 0, L"Ann", L"101", NULL) != NULL ||
        (r = rescmp_find(d, nd, L"ISD Trustees, At- Large", 0, L"Bo", NULL, NULL)) == NULL ||
        r->status != EE_DIFF_MATCH)
    {
        wprintf(L"rescmpgroup: dup vs one (%u rows: %u only, %u differ)\n", nd,
                rescmp_count(d, nd, EE_DIFF_ONLY_A) + rescmp_count(d, nd, EE_DIFF_ONLY_B),
                rescmp_count(d, nd, EE_DIFF_DIFFERS));
        goto done;
    }
    EeResults_FreeDiff(d, nd);
    d = NULL;

    /* Titles with words added at the end (Dallas G24) pair; "Place 1" / "Place 10", other
     * choices, two partners, and a title whose exact partner comes later do not. */
    {
        static const EeResultsTallyItem k_tres[] = {
            {1, L"State Senator, District 23", L"Royce West", NULL, 10},
            {2, L"Member, District 13- Unexpired", L"Tiffany Clark", NULL, 5},
            {3, L"Council Place 1", L"Cy", NULL, 4},
            {4, L"Judge", L"Dee", NULL, 1},
            {5, L"Constable", L"Fay", NULL, 2},
            {6, L"Clerk", L"Gus", NULL, 1},
            {7, L"Clerk Extra", L"Gus", NULL, 1},
        };
        static const EeResultsTallyItem k_tcvr[] = {
            {1, L"State Senator, District 23 State", L"Royce West", NULL, 10},
            {2, L"Member, District 13- Unexpired Term", L"Tiffany Clark", NULL, 5},
            {2, L"Member, District 13- Unexpired Term", L"write-in", NULL, 0},
            {3, L"Council Place 10", L"Cy", NULL, 4},
            {4, L"Judge Court 2", L"Eve", NULL, 1},
            {5, L"Constable Pct 1", L"Fay", NULL, 2},
            {6, L"Constable Pct 2", L"Fay", NULL, 2},
            {7, L"Clerk Extra", L"Gus", NULL, 1},
        };
        EeResults tr, tc;
        BOOL okc;
        EeResults_Init(&tr);
        EeResults_Init(&tc);
        okc = EeResults_FromTally(k_tres, ARRAYSIZE(k_tres), EE_RES_UNKNOWN, &tr) &&
              EeResults_FromTally(k_tcvr, ARRAYSIZE(k_tcvr), EE_RES_UNKNOWN, &tc) &&
              EeResults_Compare(&tr, NULL, NULL, &tc, NULL, NULL, &d, &nd);
        EeResults_Clear(&tr);
        EeResults_Clear(&tc);
        if (!okc || rescmp_count(d, nd, EE_DIFF_DIFFERS) != 0 || rescmp_count(d, nd, EE_DIFF_ONLY_A) != 4 ||
            rescmp_count(d, nd, EE_DIFF_ONLY_B) != 4 ||
            (r = rescmp_find(d, nd, L"State Senator, District 23", 0, L"Royce West", NULL, NULL)) == NULL ||
            r->status != EE_DIFF_MATCH ||
            (r = rescmp_find(d, nd, L"Member, District 13- Unexpired", 0, L"Tiffany Clark", NULL, NULL)) == NULL ||
            r->status != EE_DIFF_MATCH ||
            (r = rescmp_find(d, nd, L"Clerk Extra", 0, L"Gus", NULL, NULL)) == NULL || r->status != EE_DIFF_MATCH ||
            (r = rescmp_find(d, nd, L"Clerk", 0, L"Gus", NULL, NULL)) == NULL || r->status != EE_DIFF_ONLY_A ||
            (r = rescmp_find(d, nd, L"Council Place 1", 0, L"Cy", NULL, NULL)) == NULL ||
            r->status != EE_DIFF_ONLY_A)
        {
            wprintf(L"rescmpgroup: titles (%u rows: %u only results, %u only CVR, %u differ)\n", nd,
                    rescmp_count(d, nd, EE_DIFF_ONLY_A), rescmp_count(d, nd, EE_DIFF_ONLY_B),
                    rescmp_count(d, nd, EE_DIFF_DIFFERS));
            goto done;
        }
        EeResults_FreeDiff(d, nd);
        d = NULL;
    }

    /* Travis G26: two results titles that both fit the same two CVR titles pair by agreeing
     * totals ("ESD", listed the other way in the CVR), else in order ("City", whose second
     * pair differs by one vote); a title with words inside it ("Lakes MUD") pairs by its
     * candidates, found in no other contest; For / Against propositions do not. */
    {
        static const EeResultsTallyItem k_ares[] = {
            {1, L"City Proposition C - Full Purpose", L"For", NULL, 100},
            {1, L"City Proposition C - Full Purpose", L"Against", NULL, 50},
            {2, L"City Proposition C - Limited Purpose", L"For", NULL, 10},
            {2, L"City Proposition C - Limited Purpose", L"Against", NULL, 5},
            {3, L"ESD Proposition A (Existing)", L"For", NULL, 30},
            {3, L"ESD Proposition A (Existing)", L"Against", NULL, 20},
            {4, L"ESD Proposition A (To Be Annexed)", L"For", NULL, 8},
            {4, L"ESD Proposition A (To Be Annexed)", L"Against", NULL, 2},
            {5, L"Lakes MUD No. 1, Board of Directors", L"Jeff Markey", NULL, 1},
            {5, L"Lakes MUD No. 1, Board of Directors", L"Barry Marotz", NULL, 1},
            {6, L"Town Proposition Q", L"For", NULL, 3},
            {6, L"Town Proposition Q", L"Against", NULL, 1},
        };
        static const EeResultsTallyItem k_acvr[] = {
            {1, L"City Proposition C", L"For", NULL, 100},
            {1, L"City Proposition C", L"Against", NULL, 50},
            {2, L"City Proposition C", L"For", NULL, 10},
            {2, L"City Proposition C", L"Against", NULL, 6},
            {3, L"ESD Proposition A", L"For", NULL, 8},
            {3, L"ESD Proposition A", L"Against", NULL, 2},
            {4, L"ESD Proposition A", L"For", NULL, 30},
            {4, L"ESD Proposition A", L"Against", NULL, 20},
            {5, L"Lakes MUD No. 1 of Example County, Board of Directors", L"Jeff Markey", NULL, 1},
            {5, L"Lakes MUD No. 1 of Example County, Board of Directors", L"Barry Marotz", NULL, 1},
            {6, L"Town Proposition P", L"For", NULL, 3},
            {6, L"Town Proposition P", L"Against", NULL, 1},
        };
        EeResults tr, tc;
        BOOL okc;
        EeResults_Init(&tr);
        EeResults_Init(&tc);
        okc = EeResults_FromTally(k_ares, ARRAYSIZE(k_ares), EE_RES_UNKNOWN, &tr) &&
              EeResults_FromTally(k_acvr, ARRAYSIZE(k_acvr), EE_RES_UNKNOWN, &tc) &&
              EeResults_Compare(&tr, NULL, NULL, &tc, NULL, NULL, &d, &nd);
        EeResults_Clear(&tr);
        EeResults_Clear(&tc);
        if (!okc ||
            (r = rescmp_find(d, nd, L"City Proposition C - Full Purpose", 0, L"Against", NULL, NULL)) == NULL ||
            r->status != EE_DIFF_MATCH || r->b != 50 ||
            (r = rescmp_find(d, nd, L"City Proposition C - Limited Purpose", 0, L"Against", NULL, NULL)) == NULL ||
            r->status != EE_DIFF_DIFFERS || r->a != 5 || r->b != 6 ||
            (r = rescmp_find(d, nd, L"ESD Proposition A (Existing)", 0, L"For", NULL, NULL)) == NULL ||
            r->status != EE_DIFF_MATCH || r->b != 30 ||
            (r = rescmp_find(d, nd, L"ESD Proposition A (To Be Annexed)", 0, L"Against", NULL, NULL)) == NULL ||
            r->status != EE_DIFF_MATCH || r->b != 2 ||
            (r = rescmp_find(d, nd, L"Lakes MUD No. 1, Board of Directors", 0, L"Barry Marotz", NULL, NULL)) ==
                NULL ||
            r->status != EE_DIFF_MATCH ||
            (r = rescmp_find(d, nd, L"Town Proposition Q", 0, L"For", NULL, NULL)) == NULL ||
            r->status != EE_DIFF_ONLY_A ||
            (r = rescmp_find(d, nd, L"Town Proposition P", 0, L"For", NULL, NULL)) == NULL ||
            r->status != EE_DIFF_ONLY_B)
        {
            wprintf(L"rescmpgroup: alike titles (%u rows: %u only results, %u only CVR, %u differ)\n", nd,
                    rescmp_count(d, nd, EE_DIFF_ONLY_A), rescmp_count(d, nd, EE_DIFF_ONLY_B),
                    rescmp_count(d, nd, EE_DIFF_DIFFERS));
            goto done;
        }
        EeResults_FreeDiff(d, nd);
        d = NULL;
    }

    /* Titles with words added at the front, commas aside (Tarrant G24's Hart CVR: "Place 4" =
     * "City of White Settlement Place 4", "School Board, Place 6" = "Lake Worth ISD School
     * Board Place 6") pair; a title with two such partners, and "Place 1" with "Council
     * Place 10", do not. */
    {
        static const EeResultsTallyItem k_lres[] = {
            {1, L"City of White Settlement Place 4", L"Michael Evans", NULL, 10},
            {2, L"Lake Worth ISD School Board Place 6", L"Cristina N. Gallagher", NULL, 7},
            {3, L"City A Place 5", L"Kim", NULL, 3},
            {4, L"City B Place 5", L"Kim", NULL, 3},
            {5, L"Council Place 10", L"Cy", NULL, 4},
        };
        static const EeResultsTallyItem k_lcvr[] = {
            {1, L"Place 4", L"Michael Evans", NULL, 10},
            {2, L"School Board, Place 6", L"Cristina N. Gallagher", NULL, 7},
            {3, L"Place 5", L"Kim", NULL, 3},
            {4, L"Place 1", L"Cy", NULL, 4},
        };
        EeResults tr, tc;
        BOOL okc;
        EeResults_Init(&tr);
        EeResults_Init(&tc);
        okc = EeResults_FromTally(k_lres, ARRAYSIZE(k_lres), EE_RES_UNKNOWN, &tr) &&
              EeResults_FromTally(k_lcvr, ARRAYSIZE(k_lcvr), EE_RES_UNKNOWN, &tc) &&
              EeResults_Compare(&tr, NULL, NULL, &tc, NULL, NULL, &d, &nd);
        EeResults_Clear(&tr);
        EeResults_Clear(&tc);
        if (!okc || rescmp_count(d, nd, EE_DIFF_DIFFERS) != 0 || rescmp_count(d, nd, EE_DIFF_ONLY_A) != 3 ||
            rescmp_count(d, nd, EE_DIFF_ONLY_B) != 2 ||
            (r = rescmp_find(d, nd, L"City of White Settlement Place 4", 0, L"Michael Evans", NULL, NULL)) == NULL ||
            r->status != EE_DIFF_MATCH ||
            (r = rescmp_find(d, nd, L"Lake Worth ISD School Board Place 6", 0, L"Cristina N. Gallagher", NULL,
                             NULL)) == NULL ||
            r->status != EE_DIFF_MATCH ||
            (r = rescmp_find(d, nd, L"City A Place 5", 0, L"Kim", NULL, NULL)) == NULL || r->status != EE_DIFF_ONLY_A ||
            (r = rescmp_find(d, nd, L"Council Place 10", 0, L"Cy", NULL, NULL)) == NULL ||
            r->status != EE_DIFF_ONLY_A)
        {
            wprintf(L"rescmpgroup: leading words (%u rows: %u only results, %u only CVR, %u differ)\n", nd,
                    rescmp_count(d, nd, EE_DIFF_ONLY_A), rescmp_count(d, nd, EE_DIFF_ONLY_B),
                    rescmp_count(d, nd, EE_DIFF_DIFFERS));
            goto done;
        }
        EeResults_FreeDiff(d, nd);
        d = NULL;
    }

    /* Races the Hart loader told apart by contest Id under one title (Tarrant G20's five
     * "Mayor"s): "Mayor (Linda Martin …)" counts as "Mayor", and pairs with the results
     * contest whose choices agree; "(Against … #1)" counts as its bare title too. */
    {
        static const EeResultsTallyItem k_sres[] = {
            {1, L"City of Euless - Mayor", L"Linda Martin", NULL, 5},
            {1, L"City of Euless - Mayor", L"Tupou Helu Uhatafe", NULL, 3},
            {2, L"City of Richland Hills - Mayor", L"Ed Lopez", NULL, 4},
            {3, L"Town of Trophy Club - Mayor", L"Alicia L. Fleury", NULL, 2},
            {4, L"Proposition A", L"Against", NULL, 1},
        };
        static const EeResultsTallyItem k_scvr[] = {
            {1, L"Mayor (Linda Martin \x2026)", L"Linda Martin", NULL, 5},
            {1, L"Mayor (Linda Martin \x2026)", L"Tupou Helu Uhatafe", NULL, 3},
            {2, L"Mayor (Ed Lopez \x2026)", L"Ed Lopez", NULL, 4},
            {3, L"Proposition A (Against \x2026 #1)", L"Against", NULL, 1},
        };
        EeResults tr, tc;
        BOOL okc;
        EeResults_Init(&tr);
        EeResults_Init(&tc);
        okc = EeResults_FromTally(k_sres, ARRAYSIZE(k_sres), EE_RES_UNKNOWN, &tr) &&
              EeResults_FromTally(k_scvr, ARRAYSIZE(k_scvr), EE_RES_UNKNOWN, &tc) &&
              EeResults_Compare(&tr, NULL, NULL, &tc, NULL, NULL, &d, &nd);
        EeResults_Clear(&tr);
        EeResults_Clear(&tc);
        if (!okc || rescmp_count(d, nd, EE_DIFF_DIFFERS) != 0 || rescmp_count(d, nd, EE_DIFF_ONLY_A) != 1 ||
            rescmp_count(d, nd, EE_DIFF_ONLY_B) != 0 ||
            (r = rescmp_find(d, nd, L"City of Euless - Mayor", 0, L"Tupou Helu Uhatafe", NULL, NULL)) == NULL ||
            r->status != EE_DIFF_MATCH ||
            (r = rescmp_find(d, nd, L"City of Richland Hills - Mayor", 0, L"Ed Lopez", NULL, NULL)) == NULL ||
            r->status != EE_DIFF_MATCH ||
            (r = rescmp_find(d, nd, L"Proposition A", 0, L"Against", NULL, NULL)) == NULL ||
            r->status != EE_DIFF_MATCH ||
            (r = rescmp_find(d, nd, L"Town of Trophy Club - Mayor", 0, L"Alicia L. Fleury", NULL, NULL)) == NULL ||
            r->status != EE_DIFF_ONLY_A)
        {
            wprintf(L"rescmpgroup: shared titles (%u rows: %u only results, %u only CVR, %u differ)\n", nd,
                    rescmp_count(d, nd, EE_DIFF_ONLY_A), rescmp_count(d, nd, EE_DIFF_ONLY_B),
                    rescmp_count(d, nd, EE_DIFF_DIFFERS));
            goto done;
        }
        EeResults_FreeDiff(d, nd);
        d = NULL;
    }

    /* Two results contests with one title and the same choices (Tarrant G25's two ESD No. 1
     * Proposition A): each CVR race pairs with the one whose district shares the most
     * precincts with it (precinct 4002 is in both). */
    {
        static const EeResultsTallyItem k_pres[] = {
            {1, L"ESD Proposition A", L"For", L"4001", 10},
            {1, L"ESD Proposition A", L"For", L"4002", 5},
            {2, L"ESD Proposition A", L"For", L"4002", 1},
            {2, L"ESD Proposition A", L"For", L"4003", 2},
        };
        static const EeResultsTallyItem k_pcvr[] = {
            {1, L"ESD Proposition A (For \x2026 #2)", L"For", L"4002", 1},
            {1, L"ESD Proposition A (For \x2026 #2)", L"For", L"4003", 2},
            {2, L"ESD Proposition A (For \x2026 #1)", L"For", L"4001", 10},
            {2, L"ESD Proposition A (For \x2026 #1)", L"For", L"4002", 5},
        };
        EeResults tr, tc;
        BOOL okc;
        EeResults_Init(&tr);
        EeResults_Init(&tc);
        okc = EeResults_FromTally(k_pres, ARRAYSIZE(k_pres), EE_RES_UNKNOWN, &tr) &&
              EeResults_FromTally(k_pcvr, ARRAYSIZE(k_pcvr), EE_RES_UNKNOWN, &tc) &&
              EeResults_Compare(&tr, NULL, NULL, &tc, NULL, NULL, &d, &nd);
        EeResults_Clear(&tr);
        EeResults_Clear(&tc);
        if (!okc || rescmp_count(d, nd, EE_DIFF_DIFFERS) != 0 || rescmp_count(d, nd, EE_DIFF_ONLY_A) != 0 ||
            rescmp_count(d, nd, EE_DIFF_ONLY_B) != 0 || rescmp_count(d, nd, EE_DIFF_MATCH) < 2)
        {
            wprintf(L"rescmpgroup: same title by precincts (%u rows: %u only results, %u only CVR, %u differ)\n",
                    nd, rescmp_count(d, nd, EE_DIFF_ONLY_A), rescmp_count(d, nd, EE_DIFF_ONLY_B),
                    rescmp_count(d, nd, EE_DIFF_DIFFERS));
            goto done;
        }
    }
    rc = 0;

done:
    EeResults_FreeDiff(d, nd);
    EeResults_FreeArray(s, ns);
    EeResults_FreeArray(xd, nxd);
    EeResults_FreeArray(xo, nxo);
    EeResults_Clear(&t);
    DeleteFileW(p_sum);
    DeleteFileW(p_dup);
    DeleteFileW(p_one);
    wprintf(L"rescmpgroup: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* Compare: results with themselves (all match), with a summary whose total differs, and
 * with CVR-style tallies (contest "(digits)" and choice "(EC n)" ids dropped, same-named
 * contests kept apart, over/under votes, ballots; precinct rows when a precinct differs)
 * (tag: rescmp). */
static int test_results_compare(void)
{
    wchar_t dir[MAX_PATH], p_xml[MAX_PATH], p_sum[MAX_PATH];
    wchar_t err[512] = L"";
    const wchar_t *paths[1];
    EeResults *x = NULL, *s = NULL;
    uint32_t nx = 0, ns = 0, nd = 0;
    EeResultsDiff *d = NULL;
    EeResults t;
    const EeResultsDiff *r;
    char bad[sizeof(k_res_summary)];
    int rc = 1;
    static const EeResultsTallyItem k_tally[] = {
        {7, L"City of X, Mayor (45918)", L"Alice (EC1)", NULL, 20},
        {7, L"City of X, Mayor (45918)", L"Bob Nguy\x1EC5n (EC2)", NULL, 11},
        {7, L"City of X, Mayor (45918)", L"undervote", NULL, 2},
        {7, L"City of X, Mayor (45918)", L"overvote", NULL, 1},
        {8, L"City of X, Council", L"Carol (EC3)", NULL, 8},
        {9, L"City of X, Council", L"Dan   Smith (EC4)", NULL, 6},
        {9, L"City of X, Council", L"undervote", NULL, 3},
        {9, L"City of X, Council", L"overvote", NULL, 1},
    };
    /* Per precinct, with Bob's precinct 102 one vote higher than the results (4 -> 5). */
    static const EeResultsTallyItem k_ptally[] = {
        {7, L"City of X, Mayor (45918)", L"Alice (EC1)", L"101", 13},
        {7, L"City of X, Mayor (45918)", L"Bob Nguy\x1EC5n (EC2)", L"101", 7},
        {8, L"City of X, Council", L"Carol (EC3)", L"101", 3},
        {9, L"City of X, Council", L"Dan Smith (EC4)", L"101", 4},
        {7, L"City of X, Mayor (45918)", L"Alice (EC1)", L"102", 7},
        {7, L"City of X, Mayor (45918)", L"Bob Nguy\x1EC5n (EC2)", L"102", 5},
        {8, L"City of X, Council", L"Carol (EC3)", L"102", 5},
        {9, L"City of X, Council", L"Dan Smith (EC4)", L"102", 2},
    };

    EeResults_Init(&t);
    GetTempPathW(MAX_PATH, dir);
    StringCchPrintfW(p_xml, MAX_PATH, L"%sCMP_detail.xml", dir);
    StringCchPrintfW(p_sum, MAX_PATH, L"%sCMP_summary.csv", dir);
    StringCchCopyA(bad, ARRAYSIZE(bad), k_res_summary);
    strstr(bad, "\"NON\",20,")[7] = '1'; /* Alice 21 */
    if (!cvr_write_bytes(p_xml, k_res_xml, strlen(k_res_xml)) || !cvr_write_bytes(p_sum, bad, strlen(bad)))
    {
        wprintf(L"rescmp: fixtures\n");
        goto done;
    }
    paths[0] = p_xml;
    if (!res_load(paths, 1, &x, &nx, err))
    {
        wprintf(L"rescmp: load xml %s\n", err);
        goto done;
    }
    paths[0] = p_sum;
    if (!res_load(paths, 1, &s, &ns, err))
    {
        wprintf(L"rescmp: load summary %s\n", err);
        goto done;
    }

    /* 1. Results with themselves. */
    if (!EeResults_Compare(x, NULL, NULL, x, NULL, NULL, &d, &nd) || nd == 0 ||
        rescmp_count(d, nd, EE_DIFF_MATCH) != nd)
    {
        wprintf(L"rescmp: self compare %u rows, %u match\n", nd, rescmp_count(d, nd, EE_DIFF_MATCH));
        goto done;
    }
    EeResults_FreeDiff(d, nd);
    d = NULL;

    /* 2. With a summary that says Alice 21 (and has no ballots cast). */
    if (!EeResults_Compare(x, NULL, NULL, s, NULL, NULL, &d, &nd) ||
        (r = rescmp_find(d, nd, L"City of X, Mayor", 0, L"Alice", NULL, NULL)) == NULL ||
        r->status != EE_DIFF_DIFFERS || r->a != 20 || r->b != 21 ||
        rescmp_count(d, nd, EE_DIFF_DIFFERS) != 1 ||
        (r = rescmp_find(d, nd, NULL, 0, L"Ballots Cast", NULL, NULL)) == NULL ||
        r->status != EE_DIFF_NOT_REPORTED || r->a != 37)
    {
        wprintf(L"rescmp: summary compare (%u differ)\n", rescmp_count(d, nd, EE_DIFF_DIFFERS));
        goto done;
    }
    EeResults_FreeDiff(d, nd);
    d = NULL;

    /* 3. With a CVR-style tally: names match, the second "City of X, Council" is Dan's. */
    if (!EeResults_FromTally(k_tally, ARRAYSIZE(k_tally), 37, &t) || t.ncontests != 3 ||
        wcscmp(t.contests[0].title, L"City of X, Mayor") != 0 || wcscmp(t.choices[0].name, L"Alice") != 0 ||
        !t.contests[0].has_over_under || t.contests[0].under_total != 2 || t.contests[1].has_over_under)
    {
        wprintf(L"rescmp: from tally (%u contests)\n", t.ncontests);
        goto done;
    }
    if (!EeResults_Compare(x, NULL, NULL, &t, NULL, NULL, &d, &nd) ||
        rescmp_count(d, nd, EE_DIFF_DIFFERS) != 0 || rescmp_count(d, nd, EE_DIFF_ONLY_A) != 0 ||
        rescmp_count(d, nd, EE_DIFF_ONLY_B) != 0 ||
        (r = rescmp_find(d, nd, L"City of X, Council", 0, L"Carol", NULL, NULL)) == NULL ||
        r->status != EE_DIFF_MATCH ||
        (r = rescmp_find(d, nd, L"City of X, Council", 0, L"Dan Smith", NULL, NULL)) == NULL ||
        r->status != EE_DIFF_MATCH || r->b != 6 ||
        (r = rescmp_find(d, nd, L"City of X, Mayor", 0, L"Under Votes", NULL, NULL)) == NULL ||
        r->status != EE_DIFF_NOT_REPORTED || r->b != 2 ||
        (r = rescmp_find(d, nd, L"City of X, Council", 0, L"Under Votes", NULL, NULL)) == NULL ||
        r->status != EE_DIFF_MATCH || r->a != 3 ||
        (r = rescmp_find(d, nd, NULL, 0, L"Ballots Cast", NULL, NULL)) == NULL || r->status != EE_DIFF_MATCH)
    {
        wprintf(L"rescmp: tally compare: %u differ, %u only A, %u only B\n", rescmp_count(d, nd, EE_DIFF_DIFFERS),
                rescmp_count(d, nd, EE_DIFF_ONLY_A), rescmp_count(d, nd, EE_DIFF_ONLY_B));
        goto done;
    }
    EeResults_FreeDiff(d, nd);
    d = NULL;
    EeResults_Clear(&t);

    /* 4. Per precinct: Bob's total and precinct 102 differ; nothing else. */
    if (!EeResults_FromTally(k_ptally, ARRAYSIZE(k_ptally), EE_RES_UNKNOWN, &t) || !EeResults_HasPrecinctDetail(&t) ||
        !EeResults_Compare(x, NULL, NULL, &t, NULL, NULL, &d, &nd) ||
        (r = rescmp_find(d, nd, L"City of X, Mayor", 0, L"Bob Nguy\x1EC5n", NULL, NULL)) == NULL ||
        r->status != EE_DIFF_DIFFERS || r->a != 11 || r->b != 12 ||
        (r = rescmp_find(d, nd, L"City of X, Mayor", 0, L"Bob Nguy\x1EC5n", L"102", NULL)) == NULL ||
        r->status != EE_DIFF_DIFFERS || r->a != 4 || r->b != 5 ||
        rescmp_count(d, nd, EE_DIFF_DIFFERS) != 2)
    {
        wprintf(L"rescmp: precinct compare: %u differ\n", rescmp_count(d, nd, EE_DIFF_DIFFERS));
        goto done;
    }
    EeResults_FreeDiff(d, nd);
    d = NULL;

    /* 5. Only precinct 101 counted on both sides: no differences. */
    {
        uint8_t xm[2] = {1, 0};
        uint8_t tm[2] = {1, 0};
        if (!EeResults_Compare(x, xm, NULL, &t, tm, NULL, &d, &nd) || rescmp_count(d, nd, EE_DIFF_DIFFERS) != 0 ||
            (r = rescmp_find(d, nd, L"City of X, Mayor", 0, L"Alice", NULL, NULL)) == NULL || r->a != 13 ||
            r->b != 13)
        {
            wprintf(L"rescmp: masked compare: %u differ\n", rescmp_count(d, nd, EE_DIFF_DIFFERS));
            goto done;
        }
    }
    rc = 0;

done:
    EeResults_FreeDiff(d, nd);
    EeResults_Clear(&t);
    EeResults_FreeArray(x, nx);
    EeResults_FreeArray(s, ns);
    DeleteFileW(p_xml);
    DeleteFileW(p_sum);
    wprintf(L"rescmp: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* A Dominion report's heading cell at @p x and the right edge numbers line up with under it. */
static double dom_head(TBuf *c, double x, double y, const char *text)
{
    return rpdf_text(c, x, y, 8.0, text) ? x + rpdf_w(text, 8.0) : -1.0;
}

/* The choice @p name of contest @p ct, or NULL. */
static const EeResultsChoice *dom_choice(const EeResults *r, const EeResultsContest *ct, const wchar_t *name)
{
    uint32_t k;
    for (k = 0; k < ct->nchoices; k++)
    {
        if (wcscmp(r->choices[ct->first_choice + k].name, name) == 0)
        {
            return &r->choices[ct->first_choice + k];
        }
    }
    return NULL;
}

/* Dominion Democracy Suite results (tag: resdom):
 * - an Election Summary Report saved as XML: the party on the title's second line dropped,
 *   Vote For worked out from the contest's figures, a qualified write-in listed by name (the
 *   Write-in row keeps the rest: none), turnout by counting group;
 * - the same report as a PDF (a candidate's name wrapped around its numbers, the write-in
 *   table), loaded with the XML as one election with nothing to report between them;
 * - a Statement of Votes Cast PDF: the turnout pages by precinct and vote type, and a contest
 *   page of two panels with turned headings, where counts printed "****" come from the
 *   precinct's Total row into the vote type "Withheld". */
/* Appends @p s padded (or cut) to @p width characters; a UTF-8 multi-byte character is one
 * character, as in ES&S's text export (Bexar G20's lines with an "ñ" are 264 bytes). */
static void ess_txt_put(RtBuf *b, const char *s, int width)
{
    int chars = 0;
    const char *p = s;
    while (*p != '\0')
    {
        const char *q = p + 1;
        while ((*q & 0xC0) == 0x80)
        {
            q++;
        }
        if (chars == width)
        {
            break;
        }
        rt_cat(b, p, (size_t)(q - p));
        chars++;
        p = q;
    }
    while (chars++ < width)
    {
        rt_cat(b, " ", 1);
    }
}

/* One line of an ES&S results text export (263 characters): ids, total, groups 1 and 2 of
 * 14, party, district code, contest, choice, precinct, district, Vote For, proposition. */
static void ess_txt_row(RtBuf *b,
                        unsigned contest_id,
                        unsigned choice_id,
                        unsigned pre_seq,
                        int g1,
                        int g2,
                        const char *contest,
                        const char *choice,
                        const char *precinct,
                        int vote_for,
                        BOOL prop)
{
    char head[128];
    int k;
    StringCchPrintfA(head, ARRAYSIZE(head), "%04u%03u%04u%06d%06d%06d", contest_id, choice_id, pre_seq,
                     g1 + g2, g1, g2);
    rt_cats(b, head);
    for (k = 2; k < 14; k++)
    {
        rt_cats(b, "000000");
    }
    ess_txt_put(b, contest_id < 3 ? "" : "NON", 3);
    ess_txt_put(b, contest_id < 3 ? "" : "CIT0C10", 7);
    ess_txt_put(b, contest, 56);
    ess_txt_put(b, choice, 38);
    ess_txt_put(b, precinct, 30);
    ess_txt_put(b, contest_id < 3 ? "" : "City of X", 25);
    StringCchPrintfA(head, ARRAYSIZE(head), "%02d%c\r\n", vote_for, prop ? 'Y' : ' ');
    rt_cats(b, head);
}

/* ES&S's fixed-width precinct text export (Travis G26 "Precinct_Text_Groups6.txt", Bexar
 * G20 "by Precinct Text File"): read alone, its unnamed result groups, a contest name cut
 * at 56 characters, over / under votes, a precinct with no REGISTERED VOTERS line (0) and a
 * multi-byte name; with a Clarity XML of the same election, the cut name and a name without
 * the XML's " - Full Purpose" pair with the XML's, the groups match the XML's vote types by
 * their totals and nothing differs by precinct; a malformed line fails (tag: restxt). */
static int test_results_ess_text(void)
{
    static const char k_long[] =
        "Central Appraisal District, Example County, Board of Directors, Place 1";
    static const char k_xml[] =
        "\xEF\xBB\xBF<?xml version=\"1.0\" encoding=\"utf-8\"?>\r\n"
        "<ElectionResult><Timestamp>1/9/2026 1:00:00 PM CST</Timestamp>"
        "<ElectionName>Text Export Test</ElectionName><ElectionDate>1/1/2026</ElectionDate>"
        "<Region>Test</Region><VoterTurnout totalVoters=\"90\" ballotsCast=\"19\" voterTurnout=\"21.11\">"
        "<Precincts><Precinct name=\"101\" totalVoters=\"50\" ballotsCast=\"12\" voterTurnout=\"24.00\" />"
        "<Precinct name=\"102\" totalVoters=\"40\" ballotsCast=\"7\" voterTurnout=\"17.50\" />"
        "<Precinct name=\"103\" totalVoters=\"0\" ballotsCast=\"0\" voterTurnout=\"0.00\" />"
        "</Precincts></VoterTurnout>"
        "<Contest key=\"1\" text=\"Central Appraisal District, Example County, Board of Directors, "
        "Place 1\" voteFor=\"1\" isQuestion=\"false\">"
        "<Choice key=\"1\" text=\"Ann Lee\" party=\"NON\" totalVotes=\"11\">"
        "<VoteType name=\"Mail\" votes=\"3\"><Precinct name=\"101\" votes=\"2\" /><Precinct name=\"102\" "
        "votes=\"1\" /></VoteType><VoteType name=\"Early\" votes=\"8\"><Precinct name=\"101\" votes=\"5\" />"
        "<Precinct name=\"102\" votes=\"3\" /></VoteType></Choice>"
        "<Choice key=\"2\" text=\"Brian Pe\xC3\xB1" "a\" party=\"NON\" totalVotes=\"7\">"
        "<VoteType name=\"Mail\" votes=\"1\"><Precinct name=\"101\" votes=\"1\" /><Precinct name=\"102\" "
        "votes=\"0\" /></VoteType><VoteType name=\"Early\" votes=\"6\"><Precinct name=\"101\" votes=\"4\" />"
        "<Precinct name=\"102\" votes=\"2\" /></VoteType></Choice></Contest>"
        "<Contest key=\"2\" text=\"City of X Proposition A - Full Purpose\" voteFor=\"1\" "
        "isQuestion=\"true\">"
        "<Choice key=\"1\" text=\"For\" party=\"NON\" totalVotes=\"10\">"
        "<VoteType name=\"Mail\" votes=\"2\"><Precinct name=\"101\" votes=\"1\" /><Precinct name=\"102\" "
        "votes=\"1\" /></VoteType><VoteType name=\"Early\" votes=\"8\"><Precinct name=\"101\" votes=\"6\" />"
        "<Precinct name=\"102\" votes=\"2\" /></VoteType></Choice>"
        "<Choice key=\"2\" text=\"Against\" party=\"NON\" totalVotes=\"8\">"
        "<VoteType name=\"Mail\" votes=\"2\"><Precinct name=\"101\" votes=\"2\" /><Precinct name=\"102\" "
        "votes=\"0\" /></VoteType><VoteType name=\"Early\" votes=\"6\"><Precinct name=\"101\" votes=\"3\" />"
        "<Precinct name=\"102\" votes=\"3\" /></VoteType></Choice></Contest></ElectionResult>\r\n";
    /* contest 3: Ann Lee, Brian Peña, over, under; contest 4: For, Against, over, under;
     * per precinct 101 / 102: Mail, Early */
    static const int k_c3[4][2][2] = {{{2, 5}, {1, 3}}, {{1, 4}, {0, 2}}, {{0, 0}, {0, 0}}, {{0, 0}, {0, 1}}};
    static const int k_c4[4][2][2] = {{{1, 6}, {1, 2}}, {{2, 3}, {0, 3}}, {{0, 0}, {0, 0}}, {{0, 0}, {0, 1}}};
    static const char *const k_n3[4] = {"Ann Lee", "Brian Pe\xC3\xB1" "a", "OVER VOTES", "UNDER VOTES"};
    static const char *const k_n4[4] = {"For", "Against", "OVER VOTES", "UNDER VOTES"};
    static const char *const k_pre[2] = {"101", "102"};
    static const unsigned k_ids[4] = {1, 2, 901, 902};
    wchar_t dir[MAX_PATH], p_txt[MAX_PATH], p_xml[MAX_PATH], p_bad[MAX_PATH], err[512] = L"";
    wchar_t cut[64];
    RtBuf txt = {0}, bad = {0};
    EeResults *res = NULL;
    uint32_t nres = 0, i;
    const wchar_t *paths[2];
    BOOL saw_groups = FALSE, saw_cut = FALSE, saw_map = FALSE, saw_diff = FALSE;
    int k, p, rc = 1;

    GetTempPathW(MAX_PATH, dir);
    StringCchPrintfW(p_txt, MAX_PATH, L"%sE_Precinct_Text_Groups.txt", dir);
    StringCchPrintfW(p_xml, MAX_PATH, L"%sE_detail.xml", dir);
    StringCchPrintfW(p_bad, MAX_PATH, L"%sE_bad_text.txt", dir);
    for (i = 0; i < 56; i++)
    {
        cut[i] = (wchar_t)k_long[i];
    }
    cut[56] = L'\0';
    while (cut[0] != L'\0' && cut[wcslen(cut) - 1] == L' ')
    {
        cut[wcslen(cut) - 1] = L'\0';
    }

    /* registered voters (none for 103), ballots cast and blank ballots, then the contests */
    ess_txt_row(&txt, 1, 1, 1, 50, 0, "REGISTERED VOTERS - TOTAL", "REGISTERED VOTERS - TOTAL", "101", 0,
                FALSE);
    ess_txt_row(&txt, 1, 1, 2, 40, 0, "REGISTERED VOTERS - TOTAL", "REGISTERED VOTERS - TOTAL", "102", 0,
                FALSE);
    ess_txt_row(&txt, 2, 1, 1, 3, 9, "BALLOTS CAST - TOTAL", "BALLOTS CAST - TOTAL", "101", 0, FALSE);
    ess_txt_row(&txt, 2, 1, 2, 1, 6, "BALLOTS CAST - TOTAL", "BALLOTS CAST - TOTAL", "102", 0, FALSE);
    ess_txt_row(&txt, 2, 1, 3, 0, 0, "BALLOTS CAST - TOTAL", "BALLOTS CAST - TOTAL", "103", 0, FALSE);
    ess_txt_row(&txt, 2, 2, 1, 0, 0, "BALLOTS CAST - BLANK", "BALLOTS CAST - BLANK", "101", 0, FALSE);
    for (k = 0; k < 4; k++)
    {
        for (p = 0; p < 2; p++)
        {
            ess_txt_row(&txt, 3, k_ids[k], (unsigned)p + 1, k_c3[k][p][0], k_c3[k][p][1], k_long, k_n3[k],
                        k_pre[p], 1, FALSE);
        }
    }
    for (k = 0; k < 4; k++)
    {
        for (p = 0; p < 2; p++)
        {
            ess_txt_row(&txt, 4, k_ids[k], (unsigned)p + 1, k_c4[k][p][0], k_c4[k][p][1],
                        "City of X Proposition A", k_n4[k], k_pre[p], 1, TRUE);
        }
    }
    /* a malformed second line */
    ess_txt_row(&bad, 3, 1, 1, 1, 1, "Mayor", "Ann Lee", "101", 1, FALSE);
    ess_txt_row(&bad, 3, 2, 1, 1, 1, "Mayor", "Bo Diaz", "101", 1, FALSE);
    if (bad.p != NULL)
    {
        bad.p[265 + 40] = 'x'; /* in the second line's groups (lines are 263 + CR LF) */
    }
    if (txt.p == NULL || bad.p == NULL || !cvr_write_bytes(p_txt, txt.p, txt.len) ||
        !cvr_write_bytes(p_xml, k_xml, strlen(k_xml)) || !cvr_write_bytes(p_bad, bad.p, bad.len))
    {
        wprintf(L"restxt: could not author the fixtures\n");
        goto done;
    }

    /* Alone. */
    paths[0] = p_txt;
    if (!res_load(paths, 1, &res, &nres, err) || nres != 1)
    {
        wprintf(L"restxt: load alone: %s\n", err);
        goto done;
    }
    if (res->nsources != 1 || res->sources[0].format != EE_RES_FMT_ESS_TEXT || res->ncontests != 2 ||
        res->nchoices != 4 || res->nprecincts != 3 || res->nvt != 2 ||
        wcscmp(res->vote_types[0], L"Group 1") != 0 || wcscmp(res->vote_types[1], L"Group 2") != 0 ||
        res->registered_total != 90 || res->ballots_total != 19 ||
        wcscmp(res->contests[0].title, cut) != 0 || res->contests[0].vote_for != 1 ||
        res->contests[0].is_question || !res->contests[1].is_question ||
        wcscmp(res->contests[1].title, L"City of X Proposition A") != 0 ||
        !res->contests[0].has_over_under || res->contests[0].over_total != 0 ||
        res->contests[0].under_total != 1 || res->contests[1].under_total != 1 ||
        wcscmp(res->choices[1].name, L"Brian Pe\x00F1" L"a") != 0 || res->choices[1].total != 7 ||
        res->choices[0].total != 11 || res->choices[2].total != 10 || res->choices[3].total != 8)
    {
        wprintf(L"restxt: alone: %u sources, %u contests, %u choices, %u precincts, %u types, reg %lld, "
                L"ballots %lld\n",
                res->nsources, res->ncontests, res->nchoices, res->nprecincts, res->nvt,
                (long long)res->registered_total, (long long)res->ballots_total);
        goto done;
    }
    for (i = 0; i < res->nprecincts; i++)
    {
        if (wcscmp(res->precincts[i].name, L"103") == 0 && res->precincts[i].registered != 0)
        {
            wprintf(L"restxt: precinct 103 registered %lld\n", (long long)res->precincts[i].registered);
            goto done;
        }
    }
    for (i = 0; i < res->nissues; i++)
    {
        saw_groups |= wcsstr(res->issues[i].text, L"Group 1 to Group 2") != NULL;
        saw_cut |= wcsstr(res->issues[i].text, L"1 contest names fill the file's 56-character field") != NULL;
    }
    if (!saw_groups || !saw_cut)
    {
        wprintf(L"restxt: alone: notes (groups %d, cut %d)\n", saw_groups, saw_cut);
        goto done;
    }
    EeResults_FreeArray(res, nres);
    res = NULL;

    /* With the XML: one result, the XML shown; the names pair and nothing differs. */
    paths[0] = p_txt;
    paths[1] = p_xml;
    if (!res_load(paths, 2, &res, &nres, err) || nres != 1)
    {
        wprintf(L"restxt: with xml: %u results, %s\n", nres, err);
        goto done;
    }
    for (i = 0; i < res->nissues; i++)
    {
        const wchar_t *t = res->issues[i].text;
        saw_map |= wcsstr(t, L"Group 1 = Mail, Group 2 = Early") != NULL;
        if (wcsstr(t, L"missing here") != NULL || wcsstr(t, L"not in the shown file") != NULL ||
            wcsstr(t, L", precinct ") != NULL || wcsstr(t, L"differ") != NULL)
        {
            wprintf(L"restxt: with xml: %s\n", t);
            saw_diff = TRUE;
        }
    }
    if (saw_diff || !saw_map || res->nsources != 2 || res->sources[0].format != EE_RES_FMT_CLARITY_XML ||
        res->ncontests != 2 || !res->contests[0].has_over_under || res->contests[0].under_total != 1 ||
        res->contests[1].under_total != 1 ||
        wcscmp(res->contests[0].title,
               L"Central Appraisal District, Example County, Board of Directors, Place 1") != 0)
    {
        wprintf(L"restxt: with xml: map %d, %u sources, %u contests\n", saw_map, res->nsources,
                res->ncontests);
        goto done;
    }
    EeResults_FreeArray(res, nres);
    res = NULL;

    /* A malformed line. */
    paths[0] = p_bad;
    err[0] = L'\0';
    if (res_load(paths, 1, &res, &nres, err) || wcsstr(err, L"Line 2 is not a line") == NULL)
    {
        wprintf(L"restxt: malformed line: %s\n", err);
        goto done;
    }
    rc = 0;
done:
    if (res != NULL)
    {
        EeResults_FreeArray(res, nres);
    }
    free(txt.p);
    free(bad.p);
    DeleteFileW(p_txt);
    DeleteFileW(p_xml);
    DeleteFileW(p_bad);
    wprintf(L"restxt: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* The text export against results whose contests come in another order (Bexar G20 with its
 * precinct report): two places cut to one name ("..., Place No") pair with their full
 * titles by candidates, and the groups still match the vote types when one contest's counts
 * differ (Bexar's report doubles Write-In Totals in four precincts); that contest's
 * differences are reported (tag: restxtrep). */
static int test_results_ess_text_repeats(void)
{
    static const char k_cut[] = "North East Independent School District Trustee, Place No";
    static const char *const k_tail[2] = {". 3 (Unexpired Term)", ". 4"};
    static const char *const k_cand[2][2] = {{"Omar Leos", "Ione McGinty"}, {"David Beyer", "Joseph Hoelscher"}};
    static const int k_xml_order[10] = {2, 3, 4, 5, 6, 7, 8, 9, 1, 0};
    wchar_t dir[MAX_PATH], p_txt[MAX_PATH], p_xml[MAX_PATH], err[512] = L"";
    RtBuf txt = {0}, xml = {0};
    EeResults *res = NULL;
    uint32_t nres = 0, i;
    const wchar_t *paths[2];
    BOOL saw_map = FALSE, saw_lost = FALSE, saw_pre = FALSE;
    char title[10][128], cand[10][2][64], line[512];
    int c, j, rc = 1;

    GetTempPathW(MAX_PATH, dir);
    StringCchPrintfW(p_txt, MAX_PATH, L"%sE_Text_Repeats.txt", dir);
    StringCchPrintfW(p_xml, MAX_PATH, L"%sE_Text_Repeats_detail.xml", dir);
    for (c = 0; c < 10; c++)
    {
        for (j = 0; j < 2; j++)
        {
            if (c < 2)
            {
                StringCchCopyA(cand[c][j], ARRAYSIZE(cand[c][j]), k_cand[c][j]);
            }
            else
            {
                StringCchPrintfA(cand[c][j], ARRAYSIZE(cand[c][j]), "%s%d %s", j == 0 ? "Ann" : "Bo", c,
                                 j == 0 ? "Smith" : "Jones");
            }
        }
        if (c < 2)
        {
            StringCchPrintfA(title[c], ARRAYSIZE(title[c]), "%s%s", k_cut, k_tail[c]);
        }
        else
        {
            StringCchPrintfA(title[c], ARRAYSIZE(title[c]), "Council Place %d", c);
        }
    }

    /* the text export, in its order; Mail = c + j + 1, Early = 2c + j + 3 */
    ess_txt_row(&txt, 1, 1, 1, 500, 0, "REGISTERED VOTERS - TOTAL", "REGISTERED VOTERS - TOTAL", "101", 0,
                FALSE);
    ess_txt_row(&txt, 2, 1, 1, 40, 60, "BALLOTS CAST - TOTAL", "BALLOTS CAST - TOTAL", "101", 0, FALSE);
    for (c = 0; c < 10; c++)
    {
        for (j = 0; j < 2; j++)
        {
            ess_txt_row(&txt, 3u + (unsigned)c, 1u + (unsigned)j, 1, c + j + 1, 2 * c + j + 3, title[c],
                        cand[c][j], "101", 1, FALSE);
        }
    }
    /* the XML, in another order, with Council Place 9's first Early count doubled */
    rt_cats(&xml, "\xEF\xBB\xBF<?xml version=\"1.0\" encoding=\"utf-8\"?>\r\n"
                  "<ElectionResult><Timestamp>1/9/2026 1:00:00 PM CST</Timestamp>"
                  "<ElectionName>Text Repeats Test</ElectionName><ElectionDate>1/1/2026</ElectionDate>"
                  "<Region>Test</Region><VoterTurnout totalVoters=\"500\" ballotsCast=\"100\" "
                  "voterTurnout=\"20.00\"><Precincts><Precinct name=\"101\" totalVoters=\"500\" "
                  "ballotsCast=\"100\" voterTurnout=\"20.00\" /></Precincts></VoterTurnout>");
    for (i = 0; i < 10; i++)
    {
        c = k_xml_order[i];
        StringCchPrintfA(line, ARRAYSIZE(line), "<Contest key=\"%u\" text=\"%s\" voteFor=\"1\" isQuestion=\"false\">",
                         i + 1, title[c]);
        rt_cats(&xml, line);
        for (j = 0; j < 2; j++)
        {
            int m = c + j + 1, e = (2 * c + j + 3) * (c == 9 && j == 0 ? 2 : 1);
            StringCchPrintfA(line, ARRAYSIZE(line),
                             "<Choice key=\"%d\" text=\"%s\" party=\"NON\" totalVotes=\"%d\">"
                             "<VoteType name=\"Mail\" votes=\"%d\"><Precinct name=\"101\" votes=\"%d\" /></VoteType>"
                             "<VoteType name=\"Early\" votes=\"%d\"><Precinct name=\"101\" votes=\"%d\" /></VoteType>"
                             "</Choice>",
                             j + 1, cand[c][j], m + e, m, m, e, e);
            rt_cats(&xml, line);
        }
        rt_cats(&xml, "</Contest>");
    }
    rt_cats(&xml, "</ElectionResult>\r\n");
    if (txt.p == NULL || xml.p == NULL || !cvr_write_bytes(p_txt, txt.p, txt.len) ||
        !cvr_write_bytes(p_xml, xml.p, xml.len))
    {
        wprintf(L"restxtrep: could not author the fixtures\n");
        goto done;
    }

    paths[0] = p_txt;
    paths[1] = p_xml;
    if (!res_load(paths, 2, &res, &nres, err) || nres != 1)
    {
        wprintf(L"restxtrep: %u results, %s\n", nres, err);
        goto done;
    }
    for (i = 0; i < res->nissues; i++)
    {
        const wchar_t *t = res->issues[i].text;
        saw_map |= wcsstr(t, L"Group 1 = Mail, Group 2 = Early") != NULL;
        if (wcsstr(t, L"missing here") != NULL || wcsstr(t, L"not in the shown file") != NULL)
        {
            wprintf(L"restxtrep: %s\n", t);
            saw_lost = TRUE;
        }
        if (wcsstr(t, L", precinct 101, ") != NULL)
        {
            if (wcsstr(t, L"Council Place 9") == NULL || wcsstr(t, L"Ann9 Smith") == NULL)
            {
                wprintf(L"restxtrep: %s\n", t);
                saw_lost = TRUE;
            }
            saw_pre = TRUE;
        }
    }
    if (!saw_map || saw_lost || !saw_pre || res->ncontests != 10 || res->nsources != 2 ||
        res->sources[0].format != EE_RES_FMT_CLARITY_XML)
    {
        wprintf(L"restxtrep: map %d, lost %d, precinct difference %d, %u contests\n", saw_map, saw_lost, saw_pre,
                res->ncontests);
        for (i = 0; i < res->nissues; i++)
        {
            wprintf(L"  %s\n", res->issues[i].text);
        }
        goto done;
    }
    rc = 0;
done:
    if (res != NULL)
    {
        EeResults_FreeArray(res, nres);
    }
    free(txt.p);
    free(xml.p);
    DeleteFileW(p_txt);
    DeleteFileW(p_xml);
    wprintf(L"restxtrep: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

static int test_results_dominion(void)
{
    static const char k_xml[] =
        "\xEF\xBB\xBF<?xml version=\"1.0\" encoding=\"utf-8\"?>"
        "<Report Name=\"ElectionSummaryReportRPT\" xmlns=\"ElectionSummaryReportRPT\">"
        "<Title><Report Name=\"Title\" Textbox3=\"Primary Election\" Textbox2=\"Test\" "
        "Textbox9=\"2026-06-02T00:00:00\" Textbox8=\"City of Test&#xA;June 2, 2026 Consolidated Primary "
        "Election&#xA;Final Summary Report\" /></Title>"
        "<RegistrationAndTurnout><Report Name=\"RegistrationAndTurnout\"><Tablix10><electorGroupId2_Collection>"
        "<electorGroupId2 electorGroupId2=\"Total\" ballots2=\"40\" ballots3=\"10\" Textbox32=\"20\"><Details1_Collection>"
        "<Details1 countingGroup1=\"Election Day\" ballots1=\"8\" Textbox171=\"2\" />"
        "<Details1 countingGroup1=\"Vote by Mail\" ballots1=\"32\" Textbox171=\"8\" />"
        "</Details1_Collection></electorGroupId2></electorGroupId2_Collection></Tablix10></Report>"
        "</RegistrationAndTurnout><contestList><ContestIdGroup_Collection>"
        "<ContestIdGroup contestId=\"DEM CCC DISTRICT 17  &#xD;&#xA;DEM \"><ContestStatistics>"
        "<Report Name=\"ContestStatisticsRPT\"><Tablix1><Textbox7><Textbox9 ballots2=\"10 / 20 \" /></Textbox7>"
        "<Textbox33><Textbox9 undervotes3=\"3\" /></Textbox33><Textbox37><Textbox9 overvotes2=\"1\" />"
        "</Textbox37></Tablix1></Report></ContestStatistics><CandidateResults>"
        "<Report Name=\"CandidateResultsRPT\"><Tablix1><chGroup_Collection>"
        "<chGroup><candidateNameTextBox4 candidateNameTextBox4=\"ANN LEE \"><Textbox13 vot8=\"9\" />"
        "</candidateNameTextBox4></chGroup>"
        "<chGroup><candidateNameTextBox4 candidateNameTextBox4=\"BO DIAZ \"><Textbox13 vot8=\"6\" />"
        "</candidateNameTextBox4></chGroup>"
        "<chGroup><candidateNameTextBox4 candidateNameTextBox4=\"Write-in \"><Textbox13 vot8=\"1\" />"
        "</candidateNameTextBox4></chGroup>"
        "</chGroup_Collection><Textbox5><Textbox13 votes3=\"16\" /></Textbox5></Tablix1><Tablix2>"
        "<writeinGroup2_Collection><writeinGroup2 name=\"CY ROE \"><Textbox3><Textbox1 votes2=\"1\" />"
        "</Textbox3></writeinGroup2></writeinGroup2_Collection></Tablix2></Report></CandidateResults>"
        "</ContestIdGroup></ContestIdGroup_Collection></contestList></Report>";
    wchar_t dir[MAX_PATH], p_xml[MAX_PATH], p_sum[MAX_PATH], p_sovc[MAX_PATH], err[512] = L"";
    TBuf sum = {0}, sovc[2] = {{0}, {0}};
    EeResults *res = NULL;
    uint32_t nres = 0, i;
    const wchar_t *paths[2];
    const EeResultsContest *ct;
    const EeResultsChoice *ann, *bo, *cy;
    FILE *f = NULL;
    BOOL ok;
    int rc = 1;

    GetTempPathW(MAX_PATH, dir);
    StringCchPrintfW(p_xml, MAX_PATH, L"%sRDOM_summary.xml", dir);
    StringCchPrintfW(p_sum, MAX_PATH, L"%sRDOM_summary.pdf", dir);
    StringCchPrintfW(p_sovc, MAX_PATH, L"%sRDOM_sovc.pdf", dir);
    ok = _wfopen_s(&f, p_xml, L"wb") == 0 && f != NULL && fwrite(k_xml, 1, sizeof(k_xml) - 1, f) == sizeof(k_xml) - 1;
    if (f != NULL)
    {
        fclose(f);
    }

    /* the summary report as a PDF */
    {
        double vc, rg, tot;
        ok = ok && rpdf_text(&sum, 20.0, 763.3, 8.0, "Page: 1 of 1") &&
             rpdf_text(&sum, 514.5, 763.3, 8.0, "6/5/2026 1:00:00 PM") &&
             rpdf_text(&sum, 200.0, 736.6, 14.0, "City of Test") &&
             rpdf_text(&sum, 150.0, 720.6, 14.0, "June 2, 2026 Consolidated Primary Election") &&
             rpdf_text(&sum, 235.2, 704.7, 14.0, "Final Summary Report") &&
             dom_head(&sum, 20.0, 682.1, "Elector Group") > 0 && dom_head(&sum, 117.5, 682.1, "Counting Group") > 0;
        vc = dom_head(&sum, 210.5, 682.1, "Voters Cast");
        rg = dom_head(&sum, 278.2, 682.1, "Registered Voters");
        ok = ok && vc > 0 && rg > 0 && rpdf_text(&sum, 20.0, 667.4, 8.0, "Total") &&
             rpdf_text(&sum, 117.5, 665.1, 8.0, "Election Day") && rpdf_right(&sum, vc, 665.1, 8.0, "2") &&
             rpdf_text(&sum, 117.5, 650.5, 8.0, "Vote by Mail") && rpdf_right(&sum, vc, 650.5, 8.0, "8") &&
             rpdf_text(&sum, 117.5, 635.8, 8.0, "Total") && rpdf_right(&sum, vc, 635.8, 8.0, "10") &&
             rpdf_right(&sum, rg, 635.8, 8.0, "20") &&
             rpdf_text(&sum, 20.0, 598.5, 8.0, "Precincts Reported: 1 of 1 (100.00%)") &&
             rpdf_text(&sum, 20.0, 559.9, 14.0, "DEM CCC DISTRICT 17") && rpdf_text(&sum, 20.0, 544.0, 14.0, "DEM") &&
             rpdf_text(&sum, 20.0, 527.0, 8.0, "Precincts Reported: 1 of 1 (100.00%)");
        tot = dom_head(&sum, 252.6, 510.0, "Total");
        ok = ok && tot > 0 && rpdf_text(&sum, 20.0, 495.6, 8.0, "Undervotes") && rpdf_right(&sum, tot, 495.6, 8.0, "3") &&
             rpdf_text(&sum, 20.0, 481.0, 8.0, "Overvotes") && rpdf_right(&sum, tot, 481.0, 8.0, "1") &&
             rpdf_text(&sum, 20.0, 460.0, 8.0, "Candidate") && rpdf_text(&sum, 252.6, 460.0, 8.0, "Total") &&
             rpdf_text(&sum, 20.0, 445.0, 8.0, "ANN LEE") && rpdf_right(&sum, tot, 445.0, 8.0, "9") &&
             rpdf_text(&sum, 296.4, 445.0, 8.0, "56.25%") &&
             /* a name wrapped around its numbers */
             rpdf_text(&sum, 20.0, 425.3, 8.0, "BO") && rpdf_right(&sum, tot, 420.0, 8.0, "6") &&
             rpdf_text(&sum, 296.4, 420.0, 8.0, "37.50%") && rpdf_text(&sum, 20.0, 414.6, 8.0, "DIAZ") &&
             rpdf_text(&sum, 20.0, 400.0, 8.0, "Write-in") && rpdf_right(&sum, tot, 400.0, 8.0, "1") &&
             rpdf_text(&sum, 20.0, 385.0, 8.0, "Total Votes") && rpdf_right(&sum, tot, 385.0, 8.0, "16") &&
             /* the write-in table */
             rpdf_text(&sum, 252.6, 365.0, 8.0, "Total") && rpdf_text(&sum, 20.0, 350.3, 8.0, "CY") &&
             rpdf_text(&sum, 145.1, 350.3, 8.0, "WRITE-IN") && rpdf_right(&sum, tot, 345.0, 8.0, "1") &&
             rpdf_text(&sum, 20.0, 339.6, 8.0, "ROE");
    }

    /* a Statement of Votes Cast: the turnout page, then a contest's page */
    {
        double rg, cc, vc;
        TBuf *c = &sovc[0];
        ok = ok && rpdf_text(c, 20.0, 584.0, 8.0, "Page: 1 of 2") &&
             rpdf_text(c, 692.2, 584.0, 8.0, "3/13/2026 3:57:10 PM") &&
             rpdf_text(c, 310.2, 561.1, 18.0, "Statement of Votes Cast") &&
             rpdf_text(c, 368.2, 537.0, 14.0, "General Election") && rpdf_text(c, 396.9, 516.1, 14.0, "Test County") &&
             rpdf_text(c, 371.0, 495.1, 14.0, "March 10, 2026");
        rg = dom_head(c, 140.4, 432.7, "Registered");
        ok = ok && rg > 0 && rpdf_text(c, 58.0, 427.4, 8.0, "Precinct");
        cc = dom_head(c, 194.8, 427.4, "Cards Cast");
        vc = dom_head(c, 248.3, 427.4, "Voters Cast");
        ok = ok && cc > 0 && vc > 0 && rpdf_text(c, 301.0, 427.4, 8.0, "% Turnout") &&
             rpdf_text(c, 155.2, 422.1, 8.0, "Voters") && rpdf_text(c, 20.0, 371.5, 8.0, "P1") &&
             rpdf_right(c, 124.0, 356.8, 8.0, "Election Day") && rpdf_right(c, rg, 356.8, 8.0, "100") &&
             rpdf_right(c, cc, 356.8, 8.0, "6") && rpdf_right(c, vc, 356.8, 8.0, "6") &&
             rpdf_right(c, 124.0, 342.2, 8.0, "Vote by Mail") && rpdf_right(c, rg, 342.2, 8.0, "100") &&
             rpdf_right(c, cc, 342.2, 8.0, "4") && rpdf_right(c, vc, 342.2, 8.0, "4") &&
             rpdf_right(c, 124.0, 327.5, 8.0, "Total") && rpdf_right(c, rg, 327.5, 8.0, "100") &&
             rpdf_right(c, cc, 327.5, 8.0, "10") && rpdf_right(c, vc, 327.5, 8.0, "10") &&
             rpdf_text(c, 20.0, 312.8, 8.0, "P2") && rpdf_right(c, 124.0, 298.2, 8.0, "Election Day") &&
             rpdf_right(c, rg, 298.2, 8.0, "50") && rpdf_right(c, cc, 298.2, 8.0, "3") &&
             rpdf_right(c, vc, 298.2, 8.0, "3") && rpdf_right(c, 124.0, 283.5, 8.0, "Vote by Mail") &&
             rpdf_right(c, rg, 283.5, 8.0, "50") && rpdf_right(c, cc, 283.5, 8.0, "2") &&
             rpdf_right(c, vc, 283.5, 8.0, "2") && rpdf_right(c, 124.0, 268.9, 8.0, "Total") &&
             rpdf_right(c, rg, 268.9, 8.0, "50") && rpdf_right(c, cc, 268.9, 8.0, "5") &&
             rpdf_right(c, vc, 268.9, 8.0, "5") && rpdf_text(c, 20.0, 254.2, 8.0, "County - Total") &&
             rpdf_right(c, rg, 254.2, 8.0, "150") && rpdf_right(c, cc, 254.2, 8.0, "15") &&
             rpdf_right(c, vc, 254.2, 8.0, "15");
    }
    {
        /* rows: P1 (Election Day: ANN withheld; Vote by Mail: BO withheld), P2 */
        static const struct
        {
            const char *label;
            double y;
            const char *times, *ann, *ann_pct, *bo, *bo_pct;
        } k_rows[] = {{"P1", 435.5, NULL, NULL, NULL, NULL, NULL},
                      {"Election Day", 420.8, "6", "****", "****", "4", "66.67%"},
                      {"Vote by Mail", 406.2, "4", "3", "75.00%", "****", "****"},
                      {"Total", 391.5, "10", "5", "50.00%", "5", "50.00%"},
                      {"P2", 376.8, NULL, NULL, NULL, NULL, NULL},
                      {"Election Day", 362.2, "3", "2", "66.67%", "1", "33.33%"},
                      {"Vote by Mail", 347.5, "2", "1", "50.00%", "1", "50.00%"},
                      {"Total", 332.9, "5", "3", "60.00%", "2", "40.00%"}};
        TBuf *c = &sovc[1];
        ok = ok && rpdf_text(c, 20.0, 584.0, 8.0, "Page: 2 of 2") &&
             rpdf_text(c, 692.2, 584.0, 8.0, "3/13/2026 3:57:10 PM") && rpdf_text(c, 20.0, 554.3, 14.0, "Mayor") &&
             rpdf_text(c, 80.0, 554.3, 14.0, "(Vote for  1)") &&
             rpdf_text(c, 431.8, 554.3, 8.0, "**** - Insufficient Turnout to Protect Voter Privacy") &&
             rpdf_text(c, 20.0, 479.4, 8.0, "Precinct") && rpdf_text(c, 399.2, 479.4, 8.0, "Precinct") &&
             rpdf_text_at(c, 176.0, 430.0, 8.0, "Times Cast", TRUE) &&
             rpdf_text_at(c, 224.6, 430.0, 8.0, "Registered", TRUE) && rpdf_text_at(c, 235.2, 430.0, 8.0, "Voters", TRUE) &&
             rpdf_text_at(c, 548.2, 430.0, 8.0, "ANN LEE", TRUE) && rpdf_text_at(c, 632.9, 430.0, 8.0, "BO DIAZ", TRUE);
        for (i = 0; i < ARRAYSIZE(k_rows) && ok; i++)
        {
            double y = k_rows[i].y;
            if (k_rows[i].times == NULL)
            {
                ok = rpdf_text(c, 20.0, y, 8.0, k_rows[i].label) && rpdf_text(c, 399.2, y, 8.0, k_rows[i].label);
                continue;
            }
            ok = rpdf_right(c, 124.0, y, 8.0, k_rows[i].label) && rpdf_right(c, 177.9, y, 8.0, k_rows[i].times) &&
                 rpdf_right(c, 237.2, y, 8.0, i < 4 ? "100" : "50") && rpdf_right(c, 503.1, y, 8.0, k_rows[i].label) &&
                 rpdf_right(c, 557.2, y, 8.0, k_rows[i].ann) && rpdf_right(c, 593.1, y, 8.0, k_rows[i].ann_pct) &&
                 rpdf_right(c, 647.2, y, 8.0, k_rows[i].bo) && rpdf_right(c, 683.1, y, 8.0, k_rows[i].bo_pct);
        }
    }
    g_tpdf_title = "ElectionSummaryReportRPT";
    ok = ok && tpdf_write(p_sum, &sum, 1, FALSE);
    g_tpdf_title = "StatementOfVotesCastRPT";
    ok = ok && tpdf_write(p_sovc, sovc, 2, FALSE);
    g_tpdf_title = NULL;
    if (!ok)
    {
        wprintf(L"resdom: fixtures\n");
        goto done;
    }

    /* the summary: XML and PDF, one election */
    paths[0] = p_xml;
    paths[1] = p_sum;
    if (!res_load(paths, 2, &res, &nres, err) || nres != 1 || res[0].nsources != 2 ||
        res[0].sources[0].format != EE_RES_FMT_DOM_SUMMARY_XML || res[0].sources[1].format != EE_RES_FMT_DOM_SUMMARY_PDF)
    {
        wprintf(L"resdom: summary load (%s, %u)\n", err, nres);
        goto done;
    }
    for (i = 0; i < res[0].nissues; i++)
    {
        /* the window counts notes about the other file as differences: there must be none */
        if (res[0].issues[i].source != 0 ||
            (wcsstr(res[0].issues[i].text, L"listed by name") == NULL && wcsstr(res[0].issues[i].text, L"second line") == NULL))
        {
            wprintf(L"resdom: summary issue %s\n", res[0].issues[i].text);
            goto done;
        }
    }
    ct = &res[0].contests[0];
    ann = dom_choice(&res[0], ct, L"ANN LEE");
    bo = dom_choice(&res[0], ct, L"BO DIAZ");
    cy = dom_choice(&res[0], ct, L"CY ROE");
    if (res[0].ncontests != 1 || wcscmp(ct->title, L"DEM CCC DISTRICT 17") != 0 || ct->vote_for != 2 ||
        ct->nchoices != 3 || ann == NULL || ann->total != 9 || bo == NULL || bo->total != 6 || cy == NULL ||
        cy->total != 1 || cy->party == NULL || wcscmp(cy->party, L"WRITE-IN") != 0 || ct->over_total != 1 ||
        ct->under_total != 3 || res[0].ballots_total != 10 || res[0].registered_total != 20 || res[0].nvt != 2 ||
        res[0].ballots_vt == NULL || res[0].ballots_vt[0] != 2 || res[0].ballots_vt[1] != 8 ||
        wcscmp(res[0].election_date, L"6/2/2026") != 0)
    {
        wprintf(L"resdom: summary contents (%u contests, vote for %u, %u choices)\n", res[0].ncontests, ct->vote_for,
                ct->nchoices);
        goto done;
    }
    EeResults_FreeArray(res, nres);
    res = NULL;
    nres = 0;

    /* the Statement of Votes Cast */
    paths[0] = p_sovc;
    if (!res_load(paths, 1, &res, &nres, err) || nres != 1 || res[0].sources[0].format != EE_RES_FMT_DOM_SOVC)
    {
        wprintf(L"resdom: sovc load (%s)\n", err);
        goto done;
    }
    {
        int64_t tot[2], vt[2 * 3];
        uint8_t vmask[3] = {0, 0, 1};
        ct = &res[0].contests[0];
        if (res[0].nprecincts != 2 || res[0].nvt != 3 || wcscmp(res[0].vote_types[2], L"Withheld") != 0 ||
            res[0].precincts[0].registered != 100 || res[0].precincts[0].ballots != 10 || res[0].ballots_total != 15 ||
            res[0].registered_total != 150 || wcscmp(ct->title, L"Mayor") != 0 || ct->vote_for != 1 ||
            ct->nchoices != 2 || ct->nprotected != 0 || wcscmp(res[0].region, L"Test County") != 0 ||
            !EeResults_Tabulate(&res[0], NULL, NULL, tot, vt, NULL, NULL) || tot[0] != 8 || tot[1] != 7 ||
            vt[0 * 3 + 0] != 2 || vt[0 * 3 + 1] != 4 || vt[0 * 3 + 2] != 2 || vt[1 * 3 + 0] != 5 || vt[1 * 3 + 1] != 1 ||
            vt[1 * 3 + 2] != 1 || !EeResults_Tabulate(&res[0], NULL, vmask, tot, NULL, NULL, NULL) || tot[0] != 2 ||
            tot[1] != 1)
        {
            wprintf(L"resdom: sovc contents (%u precincts, %u vote types, %u choices)\n", res[0].nprecincts, res[0].nvt,
                    ct->nchoices);
            goto done;
        }
    }
    rc = 0;
done:
    EeResults_FreeArray(res, nres);
    free(sum.p);
    free(sovc[0].p);
    free(sovc[1].p);
    DeleteFileW(p_xml);
    DeleteFileW(p_sum);
    DeleteFileW(p_sovc);
    wprintf(L"resdom: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* A displayed-view export (the results window's Totals view and By Precinct view, as its
 * Export writes them) loads back: the two same-named Council contests are told apart, Over /
 * Under Votes rows attach to their contest, and comparing with the XML finds no difference
 * (precinct by precinct and vote type by vote type for the By Precinct file) (tag: resview). */
static int test_results_view(void)
{
    static const char k_totals[] =
        "\xEF\xBB\xBF"
        "Contest,Vote For,Choice,Party,Mail,Early,Total Votes,Percent\r\n"
        "\"City of X, Mayor\",1,Alice,NON,4,16,20,64.52%\r\n"
        "\"City of X, Mayor\",1,Bob Nguy\xE1\xBB\x85n,NON,2,9,11,35.48%\r\n"
        "\"City of X, Council\",1,Carol,NON,3,5,8,100.00%\r\n"
        "\"City of X, Council\",1,Dan Smith,NON,1,5,6,100.00%\r\n"
        "\"City of X, Council\",1,Over Votes,,,,1,\r\n"
        "\"City of X, Council\",1,Under Votes,,,,3,\r\n";
    static const char k_precinct[] =
        "\xEF\xBB\xBF"
        "Contest\tVote For\tChoice\tParty\tPrecinct\tMail\tEarly\tTotal Votes\tPercent\r\n"
        "City of X, Mayor\t1\tAlice\tNON\t101\t3\t10\t13\t65.00%\r\n"
        "City of X, Mayor\t1\tBob Nguy\xE1\xBB\x85n\tNON\t101\t2\t5\t7\t35.00%\r\n"
        "City of X, Mayor\t1\tAlice\tNON\t102\t1\t6\t7\t63.64%\r\n"
        "City of X, Mayor\t1\tBob Nguy\xE1\xBB\x85n\tNON\t102\t0\t4\t4\t36.36%\r\n"
        "City of X, Council\t1\tCarol\tNON\t101\t1\t2\t3\t100.00%\r\n"
        "City of X, Council\t1\tCarol\tNON\t102\t2\t3\t5\t100.00%\r\n"
        "City of X, Council\t1\tDan Smith\tNON\t101\t0\t4\t4\t100.00%\r\n"
        "City of X, Council\t1\tOver Votes\t\t101\t\t\t0\t\r\n"
        "City of X, Council\t1\tUnder Votes\t\t101\t\t\t2\t\r\n"
        "City of X, Council\t1\tDan Smith\tNON\t102\t1\t1\t2\t100.00%\r\n"
        "City of X, Council\t1\tOver Votes\t\t102\t\t\t1\t\r\n"
        "City of X, Council\t1\tUnder Votes\t\t102\t\t\t1\t\r\n";
    wchar_t dir[MAX_PATH], p_xml[MAX_PATH], p_tot[MAX_PATH], p_pre[MAX_PATH];
    wchar_t err[512] = L"";
    const wchar_t *paths[1];
    EeResults *x = NULL, *v = NULL;
    uint32_t nx = 0, nv = 0, nd = 0;
    EeResultsDiff *d = NULL;
    int pass;
    int rc = 1;

    GetTempPathW(MAX_PATH, dir);
    StringCchPrintfW(p_xml, MAX_PATH, L"%sVIEW_detail.xml", dir);
    StringCchPrintfW(p_tot, MAX_PATH, L"%sVIEW-Results.csv", dir);
    StringCchPrintfW(p_pre, MAX_PATH, L"%sVIEW-Results_By_Precinct.tsv", dir);
    paths[0] = p_xml;
    if (!cvr_write_bytes(p_xml, k_res_xml, strlen(k_res_xml)) ||
        !cvr_write_bytes(p_tot, k_totals, strlen(k_totals)) ||
        !cvr_write_bytes(p_pre, k_precinct, strlen(k_precinct)) || !res_load(paths, 1, &x, &nx, err))
    {
        wprintf(L"resview: fixtures %s\n", err);
        goto done;
    }
    for (pass = 0; pass < 2; pass++)
    {
        paths[0] = pass == 0 ? p_tot : p_pre;
        if (!res_load(paths, 1, &v, &nv, err) || v->sources[0].format != EE_RES_FMT_EE_VIEW ||
            v->ncontests != 3 || v->contests[2].nchoices != 1 ||
            wcscmp(v->choices[3].name, L"Dan Smith") != 0 || !v->contests[2].has_over_under ||
            v->contests[2].under_total != 3 || v->contests[1].has_over_under ||
            v->contests[0].vote_for != 1 || EeResults_HasPrecinctDetail(v) != (pass == 1) ||
            (pass == 1 && (v->nvt != 2 || v->nprecincts != 2)))
        {
            wprintf(L"resview: pass %d load: %s contests %u\n", pass, err, v != NULL ? v->ncontests : 0);
            goto done;
        }
        if (!EeResults_Compare(x, NULL, NULL, v, NULL, NULL, &d, &nd) ||
            rescmp_count(d, nd, EE_DIFF_DIFFERS) != 0 || rescmp_count(d, nd, EE_DIFF_ONLY_A) != 0 ||
            rescmp_count(d, nd, EE_DIFF_ONLY_B) != 0)
        {
            uint32_t i;
            wprintf(L"resview: pass %d compare: %u differ, %u only A, %u only B\n", pass,
                    rescmp_count(d, nd, EE_DIFF_DIFFERS), rescmp_count(d, nd, EE_DIFF_ONLY_A),
                    rescmp_count(d, nd, EE_DIFF_ONLY_B));
            for (i = 0; i < nd; i++)
            {
                if (d[i].status != EE_DIFF_MATCH && d[i].status != EE_DIFF_NOT_REPORTED)
                {
                    wprintf(L"  %s / %s / %s: %lld vs %lld\n", d[i].contest ? d[i].contest : L"-", d[i].choice,
                            d[i].precinct ? d[i].precinct : L"-", (long long)d[i].a, (long long)d[i].b);
                }
            }
            goto done;
        }
        EeResults_FreeDiff(d, nd);
        d = NULL;
        EeResults_FreeArray(v, nv);
        v = NULL;
    }
    rc = 0;

done:
    EeResults_FreeDiff(d, nd);
    EeResults_FreeArray(x, nx);
    EeResults_FreeArray(v, nv);
    DeleteFileW(p_xml);
    DeleteFileW(p_tot);
    DeleteFileW(p_pre);
    wprintf(L"resview: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* ---- ES&S Electionware audit event reports (ee_audit.c) ---- */

/* Text on an Electionware audit page: JasperReports prints the landscape table turned, so
 * a run's x runs down the page (@p row) and its y across (@p col). */
static BOOL aud_text(TBuf *c, double row, double col, const char *s)
{
    return rpdf_text_at(c, row, col, 10.0, s, TRUE);
}

/* The page header and column headings, and the footer. */
static BOOL aud_page(TBuf *c, const char *title, int page, int pages)
{
    char foot[64], of[16];
    StringCchPrintfA(foot, ARRAYSIZE(foot), "Page %d of", page);
    StringCchPrintfA(of, ARRAYSIZE(of), " %d", pages);
    return rpdf_text_at(c, 80.6, 42.0, 18.0, title, TRUE) && aud_text(c, 82.5, 536.2, "06/03/2026 11:53AM") &&
           aud_text(c, 52.5, 686.3, "Travis County") && aud_text(c, 67.9, 646.9, "PR26 Canvass CC 3rd") &&
           aud_text(c, 82.6, 687.4, "May 26, 2026") && aud_text(c, 100.1, 43.0, "Event") &&
           aud_text(c, 100.1, 95.0, "Description") && aud_text(c, 100.1, 439.0, "Timestamp") &&
           aud_text(c, 100.1, 574.0, "User Id") && aud_text(c, 100.1, 651.0, "Module") &&
           aud_text(c, 551.0, 650.1, foot) && aud_text(c, 551.0, 43.0, "Election Audit Events Report - 06/03/2026 11:53AM") &&
           aud_text(c, 551.0, 704.0, of);
}

/* One table row: level, the description's first line, timestamp, user and module. */
static BOOL aud_row(TBuf *c, double row, const char *level, const char *desc, const char *ts, const char *user,
                    const char *module)
{
    return aud_text(c, row, 51.0, level) && aud_text(c, row + 0.3, 95.0, desc) && aud_text(c, row, 439.0, ts) &&
           aud_text(c, row, 574.0, user) && aud_text(c, row, 651.0, module);
}

static int aud_check(const EeAuditCopy *c, uint32_t i, const char *level, const char *desc, const char *ts,
                     const char *user, const char *module, uint32_t page)
{
    char t[40];
    const EeAuditEvent *e;
    if (i >= c->nevents)
    {
        wprintf(L"audit: event %u missing\n", i);
        return 1;
    }
    e = &c->events[i];
    EeAudit_FormatTime(e->ts, t, sizeof(t));
    if (strcmp(EeAudit_Str(c, e->level), level) != 0 || strcmp(EeAudit_Desc(c, e), desc) != 0 || strcmp(t, ts) != 0 ||
        strcmp(EeAudit_Str(c, e->user), user) != 0 || strcmp(EeAudit_Str(c, e->module), module) != 0 || e->page != page)
    {
        printf("audit: event %u: [%s] [%s] [%s] [%s] [%s] p%u\n", i, EeAudit_Str(c, e->level), EeAudit_Desc(c, e), t,
               EeAudit_Str(c, e->user), EeAudit_Str(c, e->module), e->page);
        return 1;
    }
    return 0;
}

static int test_audit(void)
{
    wchar_t dir[MAX_PATH], p_el[MAX_PATH], p_ad[MAX_PATH], p_no[MAX_PATH];
    wchar_t err[512] = L"";
    TBuf el[3] = {{0}, {0}, {0}}, ad = {0}, no = {0};
    EeAuditCopy c;
    char t[40];
    BOOL ok;
    int rc = 1, bad = 0;

    EeAudit_InitCopy(&c);
    GetTempPathW(MAX_PATH, dir);
    StringCchPrintfW(p_el, MAX_PATH, L"%sAUD_election.pdf", dir);
    StringCchPrintfW(p_ad, MAX_PATH, L"%sAUD_admin.pdf", dir);
    StringCchPrintfW(p_no, MAX_PATH, L"%sAUD_other.pdf", dir);

    /* page 1: a wrapped description, Warning and Verbose rows, two rows in one second, a
     * word broken at its hyphen, a wrapped module, and a last row whose description and
     * module run onto page 2 */
    ok = aud_page(&el[0], "Election Audit Events Report", 1, 3) &&
         aud_row(&el[0], 115.1, "Info", "Committing new Batch A0005-EV Vote Center - 33 ID 2,669 Number of",
                 "05/26/2026 08:33:39PM", "dgrant", "Reporting") &&
         aud_text(&el[0], 126.9, 95.0, "Ballots 13") &&
         aud_row(&el[0], 137.1, "Warning", "There are pending changes. Do you want to save?", "05/26/2026 08:33:38PM",
                 "PlumbleyN", "Reporting") &&
         aud_row(&el[0], 156.1, "Verbose", "You have unsaved changes. Please save or discard your changes, then re-",
                 "05/26/2026 08:33:38PM", "PlumbleyN", "Paper Ballot") &&
         aud_text(&el[0], 167.6, 95.0, "try this action.") && aud_text(&el[0], 168.1, 651.0, "Application") &&
         aud_row(&el[0], 519.0, "Info", "Committing new Batch A0013-EV Vote Center - 33 ID 2,668 Number of",
                 "12/31/2025 12:05:00AM", "dgrant", "Paper Ballot");
    /* page 2: the continuation above the first row, an Error row, and a long description
     * whose rest fills page 3, which has no row of its own */
    ok = ok && aud_page(&el[1], "Election Audit Events Report", 2, 3) && aud_text(&el[1], 115.4, 95.0, "Ballots 116") &&
         aud_text(&el[1], 115.4, 651.0, "Application") &&
         aud_row(&el[1], 134.1, "Error", "An error occurred while loading Ballot Sheet ID 374539",
                 "12/30/2025 12:30:00PM", "CCS1", "Reporting") &&
         aud_row(&el[1], 519.0, "Info", "Ballot Review filter applied: Contests - [A]", "12/30/2025 12:29:00PM", "CCS1",
                 "Reporting");
    ok = ok && aud_page(&el[2], "Election Audit Events Report", 3, 3) && aud_text(&el[2], 115.4, 95.0, "[B]") &&
         aud_text(&el[2], 126.9, 95.0, "[C]");
    ok = ok && aud_page(&ad, "Admin Audit Events Report", 1, 1) &&
         aud_row(&ad, 115.1, "Info", "Election Opened: PR26 Canvass CC 3rd Tab Test", "06/03/2026 11:40:21AM",
                 "PlumbleyN", "Home");
    ok = ok && rpdf_text(&no, 50.0, 700.0, 12.0, "Summary Results Report");
    g_tpdf_producer = "iText 2.1.7 by 1T3XT";
    g_tpdf_creator = "JasperReports \\(AuditEventsReport\\)";
    ok = ok && tpdf_write(p_el, el, 3, FALSE) && tpdf_write(p_ad, &ad, 1, FALSE);
    g_tpdf_creator = NULL;
    ok = ok && tpdf_write(p_no, &no, 1, FALSE);
    if (!ok)
    {
        wprintf(L"audit: fixtures\n");
        goto done;
    }

    if (!EeAudit_IsAuditPdf(p_el) || EeAudit_IsAuditPdf(p_no))
    {
        wprintf(L"audit: detection\n");
        goto done;
    }
    if (EeAudit_LoadCopy(p_el, &c, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"audit: load: %s\n", err);
        goto done;
    }
    EeAudit_FormatTime(c.printed, t, sizeof(t));
    if (c.kind != EE_AUDIT_ELECTION || c.nevents != 6 || c.pages != 3 || c.election_date != 20260526 ||
        c.customer == NULL || strcmp(c.customer, "Travis County") != 0 || c.election == NULL ||
        strcmp(c.election, "PR26 Canvass CC 3rd") != 0 || strcmp(t, "06/03/2026 11:53:00AM") != 0)
    {
        printf("audit: header: kind %d, %u events, %u pages, %d, [%s] [%s] printed %s\n", c.kind, c.nevents, c.pages,
               c.election_date, c.customer ? c.customer : "", c.election ? c.election : "", t);
        goto done;
    }
    bad |= aud_check(&c, 0, "Info", "Committing new Batch A0005-EV Vote Center - 33 ID 2,669 Number of Ballots 13",
                     "05/26/2026 08:33:39PM", "dgrant", "Reporting", 1);
    bad |= aud_check(&c, 1, "Warning", "There are pending changes. Do you want to save?", "05/26/2026 08:33:38PM",
                     "PlumbleyN", "Reporting", 1);
    bad |= aud_check(&c, 2, "Verbose",
                     "You have unsaved changes. Please save or discard your changes, then re-try this action.",
                     "05/26/2026 08:33:38PM", "PlumbleyN", "Paper Ballot Application", 1);
    bad |= aud_check(&c, 3, "Info", "Committing new Batch A0013-EV Vote Center - 33 ID 2,668 Number of Ballots 116",
                     "12/31/2025 12:05:00AM", "dgrant", "Paper Ballot Application", 1);
    bad |= aud_check(&c, 4, "Error", "An error occurred while loading Ballot Sheet ID 374539", "12/30/2025 12:30:00PM",
                     "CCS1", "Reporting", 2);
    bad |= aud_check(&c, 5, "Info", "Ballot Review filter applied: Contests - [A] [B] [C]", "12/30/2025 12:29:00PM",
                     "CCS1", "Reporting", 2);
    if (bad || c.events[3].ts != EeAudit_MakeTime(2025, 12, 31, 0, 5, 0) ||
        c.events[0].ts - c.events[1].ts != 1)
    {
        goto done;
    }
    EeAudit_FreeCopy(&c);

    if (EeAudit_LoadCopy(p_ad, &c, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok ||
        c.kind != EE_AUDIT_ADMIN || c.nevents != 1 ||
        aud_check(&c, 0, "Info", "Election Opened: PR26 Canvass CC 3rd Tab Test", "06/03/2026 11:40:21AM", "PlumbleyN",
                  "Home", 1) != 0)
    {
        wprintf(L"audit: admin report: %s\n", err);
        goto done;
    }
    EeAudit_FreeCopy(&c);
    err[0] = L'\0';
    if (EeAudit_LoadCopy(p_no, &c, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Error ||
        wcsstr(err, L"AUD_other.pdf") == NULL)
    {
        wprintf(L"audit: a results report was not refused: %s\n", err);
        goto done;
    }
    rc = 0;

done:
    g_tpdf_producer = NULL;
    g_tpdf_creator = NULL;
    EeAudit_FreeCopy(&c);
    free(el[0].p);
    free(el[1].p);
    free(el[2].p);
    free(ad.p);
    free(no.p);
    DeleteFileW(p_el);
    DeleteFileW(p_ad);
    DeleteFileW(p_no);
    wprintf(L"audit: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* A copy of a log built in memory: @p n rows of {seconds after 08:00, level, description},
 * newest first, as printed. */
typedef struct AudRow
{
    int secs;
    const char *level;
    const char *desc;
} AudRow;

static BOOL aud_copy(EeAuditCopy *c, int kind, const char *customer, int date, int printed_hour, const AudRow *rows,
                     int n)
{
    int i;
    EeAudit_InitCopy(c);
    c->kind = kind;
    c->customer = _strdup(customer);
    c->election = _strdup("November 5, 2024 Joint");
    c->election_date = date;
    c->printed = EeAudit_MakeTime(2024, 11, 13, printed_hour, 0, 0);
    for (i = 0; i < n; i++)
    {
        if (!EeAudit_AddEvent(c, EeAudit_MakeTime(2024, 11, 5, 8, 0, 0) + rows[i].secs, rows[i].level, rows[i].desc,
                              "LeverE", "Reporting", 1))
        {
            return FALSE;
        }
    }
    return c->customer != NULL && c->election != NULL;
}

static int test_audit_merge(void)
{
    /* e1 .. e6 oldest to newest; e2 twice in one second (both kept) */
    static const AudRow k_a[] = {{30, "Info", "e3 Starting Acquire Server."},
                                 {20, "Info", "e2 Election Opened: G24"},
                                 {20, "Info", "e2 Election Opened: G24"},
                                 {10, "Info", "e1 Home module activated."}};
    /* printed with a start date: no e1; e4's text wrapped elsewhere */
    static const AudRow k_b[] = {{50, "Info", "e5 Results successfully cleared"},
                                 {40, "Warning", "e4 There are pending  changes. Do you want to save?"},
                                 {30, "Info", "e3 Starting Acquire Server."},
                                 {20, "Info", "e2 Election Opened: G24"},
                                 {20, "Info", "e2 Election Opened: G24"}};
    /* the last copy lacks e4 inside its span */
    static const AudRow k_c[] = {{60, "Info", "e6 Election Closed: G24"},
                                 {50, "Info", "e5 Results successfully cleared"},
                                 {30, "Info", "e3 Starting Acquire Server."},
                                 {20, "Info", "e2 Election Opened: G24"},
                                 {20, "Info", "e2 Election Opened: G24"},
                                 {10, "Info", "e1 Home module activated."}};
    static const AudRow k_admin[] = {{5, "Info", "LeverE logged in."}};
    static const char *const k_order[] = {"e6", "e5", "e4", "e3", "e2", "e2", "e1"};
    EeAuditCopy copies[5];
    EeAuditElection *els = NULL;
    uint32_t nels = 0, i;
    const EeAuditLog *log;
    int rc = 1;

    memset(copies, 0, sizeof(copies));
    /* given out of print order; the admin copy says "Travis" for "Travis County" */
    if (!aud_copy(&copies[0], EE_AUDIT_ELECTION, "Travis County", 20241105, 20, k_c, ARRAYSIZE(k_c)) ||
        !aud_copy(&copies[1], EE_AUDIT_ELECTION, "Travis County", 20241105, 9, k_a, ARRAYSIZE(k_a)) ||
        !aud_copy(&copies[2], EE_AUDIT_ELECTION, "Travis County", 20241105, 12, k_b, ARRAYSIZE(k_b)) ||
        !aud_copy(&copies[3], EE_AUDIT_ADMIN, "Travis", 20241105, 9, k_admin, ARRAYSIZE(k_admin)) ||
        !aud_copy(&copies[4], EE_AUDIT_ELECTION, "Travis County", 20241214, 9, k_a, ARRAYSIZE(k_a)) ||
        !EeAudit_GroupCopies(copies, 5, &els, &nels))
    {
        wprintf(L"auditmerge: setup\n");
        goto done;
    }
    if (nels != 2 || els[0].election_date != 20241105 || els[1].election_date != 20241214 ||
        EeAudit_Log(&els[0], EE_AUDIT_ADMIN)->ncopies != 1 || EeAudit_Log(&els[0], EE_AUDIT_ELECTION)->ncopies != 3)
    {
        wprintf(L"auditmerge: grouping (%u elections)\n", nels);
        goto done;
    }
    log = EeAudit_Log(&els[0], EE_AUDIT_ELECTION);
    if (log->nevents != ARRAYSIZE(k_order) || log->copies[0].printed > log->copies[1].printed ||
        log->copies[1].printed > log->copies[2].printed)
    {
        wprintf(L"auditmerge: %u merged events\n", log->nevents);
        goto done;
    }
    for (i = 0; i < log->nevents; i++)
    {
        const EeAuditCopy *c;
        const EeAuditEvent *e = EeAudit_MergedEvent(log, i, &c);
        if (strncmp(EeAudit_Desc(c, e), k_order[i], 2) != 0)
        {
            printf("auditmerge: event %u is [%s]\n", i, EeAudit_Desc(c, e));
            goto done;
        }
    }
    /* copies in print order: A (9h), B (12h), C (20h). e4 is in B only; e1 in A and C */
    if (log->events[2].copies != 2 || log->events[6].copies != 5 || log->events[4].copies != 7 ||
        log->events[5].copies != 7)
    {
        wprintf(L"auditmerge: copy masks\n");
        goto done;
    }
    if (log->checks[1].new_events != 2 || log->checks[1].lacks_outside != 1 || log->checks[1].lacks_missing != 0 ||
        log->checks[2].new_events != 1 || log->checks[2].lacks_outside != 0 || log->checks[2].lacks_missing != 1 ||
        log->checks[0].new_events != 4)
    {
        wprintf(L"auditmerge: checks B new %u outside %u missing %u, C new %u outside %u missing %u\n",
                log->checks[1].new_events, log->checks[1].lacks_outside, log->checks[1].lacks_missing,
                log->checks[2].new_events, log->checks[2].lacks_outside, log->checks[2].lacks_missing);
        goto done;
    }
    rc = 0;

done:
    EeAudit_FreeElections(els, nels);
    wprintf(L"auditmerge: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* A row printed across a page break with a line of its text lost (Travis G26's 11/10 Election
 * log, pages 696-697) is the same event as its whole printing in another copy (tag: auditpart). */
static int test_audit_partial(void)
{
    static const AudRow k_a[] = {
        {30, "Info", "Ballot Review window Activated"},
        {20, "Info", "Ballot Review filter applied: Ballot Types[ALL] Precincts[ALL] Polls[ALL] Ballot Styles[ALL]"},
        {10, "Info", "Ballot Review activated."}};
    /* "Precincts[ALL] Polls" lost where the row breaks from page 1 to 2 */
    static const AudRow k_b[] = {{30, "Info", "Ballot Review window Activated"},
                                 {20, "Info", "Ballot Review filter applied: Ballot Types[ALL] [ALL] Ballot Styles[ALL]"},
                                 {10, "Info", "Ballot Review activated."}};
    EeAuditCopy copies[2];
    EeAuditElection *els = NULL;
    uint32_t nels = 0;
    const EeAuditLog *log;
    const EeAuditCopy *c;
    int rc = 1;

    if (!aud_copy(&copies[0], EE_AUDIT_ELECTION, "Travis", 20241105, 9, k_a, 3) ||
        !aud_copy(&copies[1], EE_AUDIT_ELECTION, "Travis", 20241105, 12, k_b, 3))
    {
        wprintf(L"auditpart: setup\n");
        goto done;
    }
    copies[1].events[2].page = 2; /* the row after the cut one starts the next page */
    copies[1].pages = 2;
    if (!EeAudit_GroupCopies(copies, 2, &els, &nels) || nels != 1)
    {
        wprintf(L"auditpart: group\n");
        goto done;
    }
    log = EeAudit_Log(&els[0], EE_AUDIT_ELECTION);
    if (log->nevents != 3 || log->checks[1].lacks_missing != 0 || log->checks[1].incomplete != 1 ||
        log->checks[1].new_events != 0 || log->events[1].copies != 3 || log->events[1].partial != 2 ||
        strstr(EeAudit_Desc(&log->copies[log->events[1].copy],
                            EeAudit_MergedEvent(log, 1, &c)), "Precincts[ALL] Polls[ALL]") == NULL)
    {
        wprintf(L"auditpart: %u events, missing %u, incomplete %u, new %u\n", log->nevents,
                log->checks[1].lacks_missing, log->checks[1].incomplete, log->checks[1].new_events);
        goto done;
    }
    rc = 0;

done:
    EeAudit_FreeElections(els, nels);
    wprintf(L"auditpart: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* A Hart Verity Build log ("Component: Build 2.5.0" in Verity 2.5): its own log, and official
 * ballots printed after Election Day are noted (tag: auditbuild). */
static int test_audit_build(void)
{
#define D 86400
    /* oldest first here; Election Day is November 5, 2024 */
    static const AudRow k_rows[] = {
        {-30 * D, "Ballot(s) generated",
         "1-BS1, N/A, English/Spanish, 8.5x14, quantity: 3, Official, human readable: True, ballot numbering: True, "
         "starting ballot #: 1, include ballot stub: False"},
        {7 * D, "Ballot(s) generated",
         "Fed 21, N/A, English/Spanish, 8.5x14, quantity: 22, Official, human readable: True, ballot numbering: True, "
         "starting ballot #: 7974, include ballot stub: False"},
        {7 * D + 60, "Ballot(s) generated",
         "1-BS1, N/A, English/Spanish, 8.5x14, quantity: 2, Sample, human readable: True, ballot numbering: False, "
         "include ballot stub: False"}};
#undef D
    AudRow rows[ARRAYSIZE(k_rows)];
    EeAuditCopy copy;
    EeAuditElection *els = NULL;
    uint32_t nels = 0, i;
    EeAuditNotes notes;
    int rc = 1;

    memset(&notes, 0, sizeof(notes));
    for (i = 0; i < ARRAYSIZE(k_rows); i++)
    {
        rows[i] = k_rows[ARRAYSIZE(k_rows) - 1 - i];
    }
    if (!aud_copy(&copy, EE_AUDIT_HART_BUILD, "Hays", 20241105, 9, rows, ARRAYSIZE(rows)) ||
        !EeAudit_GroupCopies(&copy, 1, &els, &nels) || nels != 1 || !EeAudit_IsHart(&els[0]) ||
        EeAudit_Log(&els[0], EE_AUDIT_HART_BUILD)->nevents != 3 ||
        wcscmp(EeAudit_LogName(EE_AUDIT_HART_BUILD), L"VerityBuild") != 0 ||
        EeAudit_LogKindOf("VerityBuild") != EE_AUDIT_HART_BUILD || !EeAudit_Notable(&els[0], &notes))
    {
        wprintf(L"auditbuild: setup\n");
        goto done;
    }
    if (notes.per_category[EE_AUDIT_N_BALLOTS_AFTER] != 1)
    {
        wprintf(L"auditbuild: %u notes of ballots after Election Day\n", notes.per_category[EE_AUDIT_N_BALLOTS_AFTER]);
        goto done;
    }
    for (i = 0; i < notes.count; i++)
    {
        if (notes.notes[i].category == EE_AUDIT_N_BALLOTS_AFTER &&
            (notes.notes[i].value != 22 || notes.notes[i].log != EE_AUDIT_HART_BUILD - 1))
        {
            wprintf(L"auditbuild: value %lld, log %d\n", (long long)notes.notes[i].value, notes.notes[i].log);
            goto done;
        }
    }
    rc = 0;

done:
    EeAudit_FreeNotes(&notes);
    EeAudit_FreeElections(els, nels);
    wprintf(L"auditbuild: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

static int test_audit_accounting(void)
{
    /* oldest first here; reversed into report order below */
    static const AudRow k_rows[] = {
        {0, "Info", "Committing new Batch F0001-Logic EV - 1 ID 1 Number of Ballots 10"},
        {1, "Warning", "All Electionware election results will be cleared. You may want to backup the election before proceeding. Do you want to continue?"},
        {2, "Warning", "User Response: Yes"},
        {3, "Info", "Results successfully cleared"},
        {10, "Info", "Committing new Batch A0001-EV Vote Center - 5 ID 2 Number of Ballots 100"},
        {11, "Info", "Committing new Batch A0002-EV Mail - 5 ID 3 Number of Ballots 40"},
        {12, "Info", "Committing new Batch ED Vote Center - 5 ID 4 Number of Ballots 1,200"},
        {13, "Info", "Committing new Batch A0003-EV Provisional - 1 ID 5 Number of Ballots 3"},
        {20, "Warning", "Electionware election results for Central Count Media-5 will be cleared. You may want to backup the election before proceeding. Do you want to continue?"},
        {21, "Warning", "User Response: Yes"},
        {22, "Info", "Results successfully cleared"},
        {30, "Info", "Committing new Batch A0004-EV Vote Center - 7 ID 6 Number of Ballots 101"},
        /* a mail batch deleted at the scanner after it was loaded, then scanned again as a new batch;
         * and a deletion of a batch never loaded */
        {31, "Info", "Committing new Batch F0021-Vote By Mail - 6 ID 8 Number of Ballots 117"},
        {32, "Info", "Starting Load of Results E:"},
        {33, "Info", "2 batch(es) found. Processing Central Count device type."},
        {34, "Info", "Reloading media with images, Poll ID 2,844 Media ID 6 Machine SN 9522090625."},
        {35, "Info", "Committing Machine Deleted Batch F0021-Vote By Mail - 6 ID 9 Number of Ballots 0"},
        {36, "Info", "Committing Machine Deleted Batch E0030-Vote By Mail - 4 ID 10 Number of Ballots 0"},
        {37, "Info", "Committing new Batch F0032-Vote By Mail - 6 ID 11 Number of Ballots 117"},
        {40, "Warning", "All Electionware election results will be cleared. You may want to backup the election before proceeding. Do you want to continue?"},
        {41, "Warning", "User Response: No"},
        {50, "Warning", "This batch was previously loaded.  Results and Ballot Images have not changed."},
        {51, "Error", "An error occurred while loading Ballot Sheet ID 374539"},
        {52, "Error", "An error occurred while loading Ballot Sheet ID 374539"},
        {53, "Error", "An error occurred while loading Ballot Sheet ID 5"},
        {60, "Info", "Committing new Batch ED Vote Center - 5 ID 4 Number of Ballots 1,250"},
        {70, "Warning", "All Electionware election results will be cleared. You may want to backup the election before proceeding. Do you want to continue?"},
        {71, "Warning", "User Response: Yes"},
        {72, "Info", "Results successfully cleared"},
        {80, "Info", "Committing new Batch F0001-Logic EV - 1 ID 7 Number of Ballots 10"}};
    static const struct
    {
        const char *place;
        int vt;
        BOOL test;
    } k_places[] = {{"Travis County Early Vote Center", EE_AUDIT_VT_EARLY, FALSE},
                    {"Travis County Vote Center", EE_AUDIT_VT_ELECTION_DAY, FALSE},
                    {"Vote By Mail", EE_AUDIT_VT_MAIL, FALSE},
                    {"EV_PfISD Rock Gym", EE_AUDIT_VT_EARLY, FALSE},
                    {"ED_Hendrickson High School", EE_AUDIT_VT_ELECTION_DAY, FALSE},
                    {"ED Provisional", EE_AUDIT_VT_PROVISIONAL, FALSE},
                    {"Mail Central Count", EE_AUDIT_VT_MAIL, FALSE},
                    {"Our Redeemer Lutheran Church", EE_AUDIT_VT_OTHER, FALSE},
                    {"Logic By Mail", EE_AUDIT_VT_MAIL, TRUE},
                    {"LA-EV Vote Center", EE_AUDIT_VT_EARLY, TRUE},
                    {"Logic/Acurracy-EV", EE_AUDIT_VT_EARLY, TRUE}};
    AudRow rows[ARRAYSIZE(k_rows)];
    EeAuditCopy copy;
    EeAuditElection *els = NULL;
    uint32_t nels = 0, i;
    EeAuditAccounting a;
    const EeAuditSession *s;
    int rc = 1;

    memset(&a, 0, sizeof(a));
    for (i = 0; i < ARRAYSIZE(k_places); i++)
    {
        if (EeAudit_VoteTypeOf(k_places[i].place) != k_places[i].vt ||
            EeAudit_IsTestDeck(k_places[i].place) != k_places[i].test)
        {
            printf("auditacct: %s is vote type %d, test %d\n", k_places[i].place, EeAudit_VoteTypeOf(k_places[i].place),
                   EeAudit_IsTestDeck(k_places[i].place));
            goto done;
        }
    }
    for (i = 0; i < ARRAYSIZE(k_rows); i++)
    {
        rows[i] = k_rows[ARRAYSIZE(k_rows) - 1 - i];
    }
    if (!aud_copy(&copy, EE_AUDIT_ELECTION, "Dallas", 20241105, 9, rows, ARRAYSIZE(rows)) ||
        !EeAudit_GroupCopies(&copy, 1, &els, &nels) || nels != 1 ||
        !EeAudit_Accounting(EeAudit_Log(&els[0], EE_AUDIT_ELECTION), &a))
    {
        wprintf(L"auditacct: setup\n");
        goto done;
    }
    if (a.nsessions != 3 || a.election_session != 1 || !a.sessions[0].test || !a.sessions[2].test ||
        a.sessions[1].test || a.nbatches != 10 || a.nclears != 1 || a.previously_loaded != 1 || a.sheet_errors != 3 ||
        a.sheet_error_ids != 2)
    {
        wprintf(L"auditacct: %u sessions (election %d), %u batches, %u clears, %u reloads, %u sheet errors (%u ids)\n",
                a.nsessions, a.election_session, a.nbatches, a.nclears, a.previously_loaded, a.sheet_errors,
                a.sheet_error_ids);
        goto done;
    }
    s = &a.sessions[1];
    /* the central count clear of media 5 removes the EV Vote Center batch loaded next, not
     * EV Mail's media 5 nor the poll place tabulator's; batch 4 loaded again replaces itself */
    if (s->ballots != 1511 || s->counted != 5 || s->ballots_vt[EE_AUDIT_VT_EARLY] != 101 ||
        s->ballots_vt[EE_AUDIT_VT_ELECTION_DAY] != 1250 || s->ballots_vt[EE_AUDIT_VT_MAIL] != 157 ||
        s->ballots_vt[EE_AUDIT_VT_PROVISIONAL] != 3)
    {
        wprintf(L"auditacct: election session %lld ballots, %u counted\n", (long long)s->ballots, s->counted);
        goto done;
    }
    if (a.batches[1].status != EE_AUDIT_BATCH_CLEARED || a.batches[1].clear != 0 ||
        a.batches[3].status != EE_AUDIT_BATCH_REPLACED ||
        a.batches[2].status != EE_AUDIT_BATCH_COUNTED || !a.batches[1].central || a.batches[3].central ||
        a.batches[1].media != 5 || strcmp(a.batches[1].place, "EV Vote Center") != 0 || a.batches[3].ballots != 1200 ||
        a.clears[0].device != 1 || a.clears[0].media != 5 || a.clears[0].place == NULL ||
        strcmp(a.clears[0].place, "EV Vote Center") != 0 || a.clears[0].removed != 1 || a.clears[0].places != 2 ||
        a.clears[0].all_ballots != 140)
    {
        wprintf(L"auditacct: batches / media clear\n");
        goto done;
    }
    /* the deleted batch no longer counts; its rescan (a new batch) does */
    if (a.machine_deleted != 2 || a.machine_deleted_hits != 1 || a.batches[6].status != EE_AUDIT_BATCH_DELETED ||
        a.batches[6].ballots != 117 || a.batches[7].status != EE_AUDIT_BATCH_COUNTED)
    {
        wprintf(L"auditacct: machine deleted %u (%u hits), batch 6 status %d\n", a.machine_deleted,
                a.machine_deleted_hits, a.batches[6].status);
        goto done;
    }
    {
        const EeAuditCopy *dc;
        const EeAuditEvent *de =
            EeAudit_MergedEvent(EeAudit_Log(&els[0], EE_AUDIT_ELECTION), a.deletions[a.batches[6].deleted].event, &dc);
        if (strncmp(EeAudit_Desc(dc, de), "Committing Machine Deleted Batch F0021", 38) != 0)
        {
            printf("auditacct: deleted by [%s]\n", EeAudit_Desc(dc, de));
            goto done;
        }
    }
    /* the scanner and load the deletion came in, the new batch in that load, the rescan */
    if (a.deletions[0].batch != 6 || a.deletions[0].machine == NULL ||
        strcmp(a.deletions[0].machine, "9522090625") != 0 || a.deletions[0].media != 6 ||
        a.deletions[0].poll_id != 2844 || a.deletions[0].load_found != 2 || a.deletions[0].load_new != 1 ||
        a.deletions[0].load_new_ballots != 117 || a.deletions[0].rescan != 7 || a.deletions[1].batch != -1 ||
        a.deletions[1].machine != NULL || a.deletions[1].rescan != -1 || strcmp(a.deletions[1].name, "E0030-Vote By Mail - 4") != 0)
    {
        printf("auditacct: deletion context: batch %d sn %s media %d poll %lld found %u new %u (%lld) rescan %d; "
               "second batch %d rescan %d\n",
               a.deletions[0].batch, a.deletions[0].machine ? a.deletions[0].machine : "-", a.deletions[0].media,
               (long long)a.deletions[0].poll_id, a.deletions[0].load_found, a.deletions[0].load_new,
               (long long)a.deletions[0].load_new_ballots, a.deletions[0].rescan, a.deletions[1].batch,
               a.deletions[1].rescan);
        goto done;
    }
    rc = 0;

done:
    EeAudit_FreeAccounting(&a);
    EeAudit_FreeElections(els, nels);
    wprintf(L"auditacct: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* A report printed oldest first (Bexar G26) is kept newest first like the others, and the row
 * that runs onto the next page is still found as its page's last (tag: auditold). */
static int test_audit_oldest(void)
{
    wchar_t dir[MAX_PATH], p_el[MAX_PATH];
    wchar_t err[512] = L"";
    TBuf el[2] = {{0}, {0}};
    EeAuditCopy c;
    BOOL ok;
    int rc = 1, bad = 0;

    EeAudit_InitCopy(&c);
    GetTempPathW(MAX_PATH, dir);
    StringCchPrintfW(p_el, MAX_PATH, L"%sAUD_oldest.pdf", dir);
    ok = aud_page(&el[0], "Election Audit Events Report", 1, 2) &&
         aud_row(&el[0], 115.1, "Info", "Election Opened: PR26 Canvass CC 3rd", "05/26/2026 08:00:00AM", "dgrant",
                 "Home") &&
         aud_row(&el[0], 519.0, "Info", "Committing new Batch A0005-EV Vote Center - 33 ID 2,669 Number of",
                 "05/26/2026 08:00:05AM", "dgrant", "Reporting");
    ok = ok && aud_page(&el[1], "Election Audit Events Report", 2, 2) && aud_text(&el[1], 115.4, 95.0, "Ballots 13") &&
         aud_row(&el[1], 134.1, "Info", "Results successfully cleared", "05/26/2026 08:00:10AM", "dgrant", "Reporting");
    g_tpdf_producer = "iText 2.1.7 by 1T3XT";
    g_tpdf_creator = "JasperReports \\(AuditEventsReport\\)";
    ok = ok && tpdf_write(p_el, el, 2, FALSE);
    g_tpdf_producer = NULL;
    g_tpdf_creator = NULL;
    if (!ok || EeAudit_LoadCopy(p_el, &c, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok || c.nevents != 3)
    {
        wprintf(L"auditold: load (%u events) %s\n", c.nevents, err);
        goto done;
    }
    bad |= aud_check(&c, 0, "Info", "Results successfully cleared", "05/26/2026 08:00:10AM", "dgrant", "Reporting", 2);
    bad |= aud_check(&c, 1, "Info", "Committing new Batch A0005-EV Vote Center - 33 ID 2,669 Number of Ballots 13",
                     "05/26/2026 08:00:05AM", "dgrant", "Reporting", 1);
    bad |= aud_check(&c, 2, "Info", "Election Opened: PR26 Canvass CC 3rd", "05/26/2026 08:00:00AM", "dgrant", "Home",
                     1);
    if (bad || !EeAudit_LastOnPage(&c, 1) || EeAudit_LastOnPage(&c, 0) || EeAudit_LastOnPage(&c, 2))
    {
        wprintf(L"auditold: order or last-on-page\n");
        goto done;
    }
    rc = 0;

done:
    EeAudit_FreeCopy(&c);
    free(el[0].p);
    free(el[1].p);
    DeleteFileW(p_el);
    wprintf(L"auditold: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* L&A test decks loaded under real poll-place names (Bexar G26): a session loaded before the
 * first ballots go out (Election Day - 45 days) is a test deck, and so is a later session that
 * loads the same batches; one that differs in a count is not (tag: auditdeck). */
static int test_audit_decks(void)
{
#define D 86400
    static const AudRow k_rows[] = {
        {-50 * D, "Info", "Committing new Batch EV Vote Center - 3 ID 1 Number of Ballots 20"},
        {-50 * D + 1, "Info", "Committing new Batch ED Vote Center - 7 ID 2 Number of Ballots 15"},
        {-50 * D + 60, "Info", "Election Summary was printed successfully."},
        {-50 * D + 70, "Warning", "All Electionware election results will be cleared. Do you want to continue?"},
        {-50 * D + 71, "Warning", "User Response: Yes"},
        {-50 * D + 72, "Info", "Results successfully cleared"},
        /* the deck again, in another order */
        {-20 * D, "Info", "Committing new Batch ED Vote Center - 7 ID 3 Number of Ballots 15"},
        {-20 * D + 1, "Info", "Committing new Batch EV Vote Center - 3 ID 4 Number of Ballots 20"},
        {-20 * D + 60, "Info", "Election Summary was printed successfully."},
        {-20 * D + 70, "Warning", "All Electionware election results will be cleared. Do you want to continue?"},
        {-20 * D + 71, "Warning", "User Response: Yes"},
        {-20 * D + 72, "Info", "Results successfully cleared"},
        /* the count: one batch's ballots differ */
        {-2 * D, "Info", "Committing new Batch EV Vote Center - 3 ID 5 Number of Ballots 20"},
        {-2 * D + 1, "Info", "Committing new Batch ED Vote Center - 7 ID 6 Number of Ballots 16"},
        {3600, "Info", "Election Summary was printed successfully."}};
#undef D
    AudRow rows[ARRAYSIZE(k_rows)];
    EeAuditCopy copy;
    EeAuditElection *els = NULL;
    uint32_t nels = 0, i;
    EeAuditAccounting a;
    EeAuditNotes notes;
    int rc = 1;

    memset(&a, 0, sizeof(a));
    memset(&notes, 0, sizeof(notes));
    for (i = 0; i < ARRAYSIZE(k_rows); i++)
    {
        rows[i] = k_rows[ARRAYSIZE(k_rows) - 1 - i];
    }
    if (!aud_copy(&copy, EE_AUDIT_ELECTION, "Bexar", 20241105, 9, rows, ARRAYSIZE(rows)) ||
        !EeAudit_GroupCopies(&copy, 1, &els, &nels) || nels != 1 ||
        !EeAudit_Accounting(EeAudit_Log(&els[0], EE_AUDIT_ELECTION), &a) || !EeAudit_Notable(&els[0], &notes))
    {
        wprintf(L"auditdeck: setup\n");
        goto done;
    }
    if (a.nsessions != 3 || !a.sessions[0].test || !a.sessions[1].test || a.sessions[2].test ||
        a.election_session != 2 || a.sessions[2].ballots != 36)
    {
        wprintf(L"auditdeck: %u sessions, test %d %d %d, election %d\n", a.nsessions,
                a.nsessions > 0 && a.sessions[0].test, a.nsessions > 1 && a.sessions[1].test,
                a.nsessions > 2 && a.sessions[2].test, a.election_session);
        goto done;
    }
    if (notes.per_category[EE_AUDIT_N_RESULTS_EARLY] != 0 || notes.per_category[EE_AUDIT_N_RESULTS_TEST] != 2 ||
        notes.per_category[EE_AUDIT_N_LOADED_EARLY] != 0)
    {
        wprintf(L"auditdeck: notes: results early %u, testing %u, loaded early %u\n",
                notes.per_category[EE_AUDIT_N_RESULTS_EARLY], notes.per_category[EE_AUDIT_N_RESULTS_TEST],
                notes.per_category[EE_AUDIT_N_LOADED_EARLY]);
        goto done;
    }
    rc = 0;

done:
    EeAudit_FreeNotes(&notes);
    EeAudit_FreeAccounting(&a);
    EeAudit_FreeElections(els, nels);
    wprintf(L"auditdeck: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* Notable events and the L&A timeline (tag: auditnote): Election Day is November 5, 2024
 * (times are seconds from 08:00 that day). */
static int test_audit_notable(void)
{
#define D 86400
    /* oldest first here; reversed into report order below */
    static const AudRow k_el[] = {
        /* the database's earlier life as a copy of another election: not checked */
        {-60 * D, "Info", "Election Opened: March 3, 2024 Joint Primary Election"},
        {-60 * D + 10, "Info", "Committing new Batch A0009-EV Mail - 9 ID 9 Number of Ballots 5"},
        {-60 * D + 20, "Info", "Election Summary was printed successfully."},
        {-50 * D, "Warning", "All Electionware election results will be cleared. Do you want to continue?"},
        {-50 * D + 1, "Warning", "User Response: Yes"},
        {-50 * D + 2, "Info", "Results successfully cleared"},
        /* the same database while it was set up: checked */
        {-45 * D, "Info", "Election Opened: G24 Setup Election"},
        {-45 * D + 5, "Info", "Election Summary was printed successfully."},
        {-41 * D, "Info", "Election Opened: November 5, 2024 Joint General and Special Elections"},
        {-40 * D, "Info", "Committing new Batch F0001-Logic EV - 1 ID 1 Number of Ballots 10"},
        {-40 * D + 60, "Info", "Election Summary was printed successfully."},
        {-40 * D + 70, "Warning", "All Electionware election results will be cleared. Do you want to continue?"},
        {-40 * D + 71, "Warning", "User Response: Yes"},
        {-40 * D + 72, "Info", "Results successfully cleared"},
        /* a manual-entry batch of 0 ballots: a zero report, not results */
        {-20 * D, "Info", "Committing new Batch MRE-2844-477 ID 8 Number of Ballots 0"},
        {-20 * D + 10, "Info", "Election Summary was printed successfully."},
        {-10 * D, "Info", "Committing new Batch A0001-EV Mail - 1 ID 2 Number of Ballots 50"},
        {-2 * D, "Info", "Committing new Batch A0002-EV Vote Center - 3 ID 3 Number of Ballots 0"},
        {-1 * D, "Info", "City of Austin Canvass was saved successfully."},
        {0, "Info", "Election Summary was printed successfully."},
        {100, "Error", "Internal processing error."},
        {200, "Error", "Results validation error. Verify poll closed correctly. You may need to recollect these ballots."},
        {400, "Info", "Starting Acquire Server."},
        {250, "Info", "Stopping Acquire Server."},
        {3600, "Info", "Committing new Batch ED Vote Center - 7 ID 4 Number of Ballots 100"},
        {14400, "Info", "Committing new Batch ED Vote Center - 8 ID 5 Number of Ballots 20"},
        {14500, "Info", "Committing Machine Deleted Batch ED Vote Center - 8 ID 6 Number of Ballots 0"}};
    static const AudRow k_admin[] = {
        /* another election's test copy (no backup of this election before it): left out */
        {-6 * D, "Info", "Election Opened: L24 EV CC Tab Test"},
        {-6 * D + 60, "Info", "Election Closed: L24 EV CC Tab Test"},
        {-5 * D - 600, "Info", "Election backup file created: C:\\Electionware\\November 5, 2024 Joint General\\G24.ezip"},
        {-5 * D, "Info", "Restored election G24 EV CC 3rd Tab Test from machine WORKSTATION-11"},
        {-5 * D + 10, "Info", "Election Opened: G24 EV CC 3rd Tab Test"},
        {-5 * D + 300, "Info", "Election Closed: G24 EV CC 3rd Tab Test"},
        {-4 * D, "Info", "Invalid code. Unable to decrypt restore package. Please provide a valid code."},
        {-3 * D, "Info", "Election Deleted: Old Test Election"},
        {-3 * D + 5, "Info", "Created user with ID 12. Username: jdoe, Name: jdoe[J Doe]."},
        {10, "Info", "Election backup file created: C:\\Electionware\\November 5, 2024 Joint General\\G24_2.ezip"},
        {20, "Info", "Restored election G24 ED Tab Test from machine WORKSTATION-11"},
        {30, "Info", "Election Opened: G24 ED Tab Test"},
        {90, "Info", "Election Closed: G24 ED Tab Test"},
        {5000, "Info", "Election Closed: November 5, 2024 Joint General and Special Elections"}};
    static const uint32_t k_expect[EE_AUDIT_N_COUNT] = {1, 1, 0, 1, 1, 1, 1, 0, 0, 0, 0, 1, 0, 1, 0, 1, 2, 0, 3, 0, 2, 1};
#undef D
    AudRow el_rows[ARRAYSIZE(k_el)], admin_rows[ARRAYSIZE(k_admin)];
    EeAuditCopy copies[2];
    EeAuditElection *els = NULL;
    uint32_t nels = 0, i;
    EeAuditAccounting a;
    EeAuditNotes notes;
    EeAuditTimeline tl;
    int rc = 1;

    memset(&a, 0, sizeof(a));
    memset(&notes, 0, sizeof(notes));
    memset(&tl, 0, sizeof(tl));
    for (i = 0; i < ARRAYSIZE(k_el); i++)
    {
        el_rows[i] = k_el[ARRAYSIZE(k_el) - 1 - i];
    }
    for (i = 0; i < ARRAYSIZE(k_admin); i++)
    {
        admin_rows[i] = k_admin[ARRAYSIZE(k_admin) - 1 - i];
    }
    if (!aud_copy(&copies[0], EE_AUDIT_ELECTION, "Dallas", 20241105, 9, el_rows, ARRAYSIZE(el_rows)) ||
        !aud_copy(&copies[1], EE_AUDIT_ADMIN, "Dallas", 20241105, 9, admin_rows, ARRAYSIZE(admin_rows)) ||
        !EeAudit_GroupCopies(copies, 2, &els, &nels) || nels != 1 ||
        !EeAudit_Accounting(EeAudit_Log(&els[0], EE_AUDIT_ELECTION), &a) || !EeAudit_Notable(&els[0], &notes) ||
        !EeAudit_Timeline(&els[0], &a, &tl))
    {
        wprintf(L"auditnote: setup\n");
        goto done;
    }
    for (i = 0; i < EE_AUDIT_N_COUNT; i++)
    {
        if (notes.per_category[i] != k_expect[i])
        {
            wprintf(L"auditnote: %s: %u, not %u\n", EeAudit_NoteName((int)i), notes.per_category[i], k_expect[i]);
            goto done;
        }
    }
    for (i = 0; i < notes.count; i++)
    {
        const EeAuditNote *n = &notes.notes[i];
        if ((n->category == EE_AUDIT_N_RESULTS_EARLY && (n->batches != 3 || n->value != 50)) ||
            (n->category == EE_AUDIT_N_RESULTS_TEST && n->batches > 1) ||
            (n->category == EE_AUDIT_N_CLOCK && n->value != 150) ||
            (n->category == EE_AUDIT_N_LOADED_EARLY && n->value != 50) ||
            (n->category == EE_AUDIT_N_MACHINE_DELETED && n->value != 20))
        {
            wprintf(L"auditnote: %s: %u batches, value %lld\n", EeAudit_NoteName(n->category), n->batches,
                    (long long)n->value);
            goto done;
        }
    }
    if (EeAudit_NoteSeverity(EE_AUDIT_N_RESULTS_EARLY) != EE_AUDIT_SEV_RED ||
        EeAudit_NoteSeverity(EE_AUDIT_N_RESULTS_TEST) != EE_AUDIT_SEV_INFO || !EeAudit_IsTestCopyName("PR26 ED CC 3rd Tab Test") ||
        EeAudit_IsTestCopyName("May 26, 2026 Joint Primary Runoff Election"))
    {
        wprintf(L"auditnote: severities / test copy names\n");
        goto done;
    }
    /* tests: the Election log's test session, the restored-and-opened EV copy, the ED copy */
    if (tl.ntests != 3 || tl.tests[0].kind != EE_AUDIT_TEST_SESSION || tl.tests[0].batches != 1 ||
        tl.tests[1].kind != EE_AUDIT_TEST_RESTORED || strcmp(tl.tests[1].name, "G24 EV CC 3rd Tab Test") != 0 ||
        tl.tests[1].end - tl.tests[1].start != 300 || tl.tests[2].kind != EE_AUDIT_TEST_RESTORED ||
        tl.tests[2].end - tl.tests[2].start != 70 || tl.other_copies != 1 || tl.other_copy == NULL ||
        strcmp(tl.other_copy, "L24 EV CC Tab Test") != 0 || tl.other_loads != 1)
    {
        wprintf(L"auditnote: %u tests, %u other copies, %u other loads\n", tl.ntests, tl.other_copies,
                tl.other_loads);
        goto done;
    }
    if (notes.other_events != 6 || notes.other_election == NULL ||
        strcmp(notes.other_election, "March 3, 2024 Joint Primary Election") != 0)
    {
        wprintf(L"auditnote: %u events of another election\n", notes.other_events);
        goto done;
    }
    /* periods: the mail load, the EV load, the two Election Day loads with a 3-hour pause */
    if (tl.nperiods != 3 || tl.periods[0].test_before != 0 || tl.periods[0].test_after != 1 ||
        tl.periods[1].test_before != 1 || tl.periods[1].test_after != 2 || tl.periods[2].test_before != 2 ||
        tl.periods[2].test_after != -1 || tl.periods[2].batches != 2 || tl.periods[2].ballots != 120 ||
        tl.periods[0].batches != 2 || tl.periods[0].npauses != 1 || tl.periods[2].npauses != 1 || tl.npauses != 2 ||
        tl.pauses[0].closed || !tl.pauses[tl.periods[2].first_pause].closed ||
        tl.pauses[tl.periods[2].first_pause].to - tl.pauses[tl.periods[2].first_pause].from != 10800)
    {
        wprintf(L"auditnote: %u periods\n", tl.nperiods);
        goto done;
    }
    rc = 0;

done:
    EeAudit_FreeTimeline(&tl);
    EeAudit_FreeNotes(&notes);
    EeAudit_FreeAccounting(&a);
    EeAudit_FreeElections(els, nels);
    wprintf(L"auditnote: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* Write @p len bytes to @p path with a UTF-8 BOM. */
static BOOL aud_write_file(const wchar_t *path, const char *data, size_t len)
{
    FILE *f = NULL;
    BOOL ok;
    if (_wfopen_s(&f, path, L"wb") != 0 || f == NULL)
    {
        return FALSE;
    }
    ok = fwrite("\xEF\xBB\xBF", 1, 3, f) == 3 && fwrite(data, 1, len, f) == len;
    fclose(f);
    return ok;
}

/* TRUE when two elections' logs hold the same merged events, copies and checks. */
static BOOL aud_same_logs(const EeAuditElection *a, const EeAuditElection *b)
{
    int li;
    for (li = 0; li < 2; li++)
    {
        const EeAuditLog *x = &a->logs[li], *y = &b->logs[li];
        uint32_t i;
        if (x->ncopies != y->ncopies || x->nevents != y->nevents ||
            (x->ncopies > 0 && memcmp(x->checks, y->checks, x->ncopies * sizeof(EeAuditCopyCheck)) != 0))
        {
            return FALSE;
        }
        for (i = 0; i < x->ncopies; i++)
        {
            if (x->copies[i].printed != y->copies[i].printed || x->copies[i].election_date != y->copies[i].election_date ||
                strcmp(x->copies[i].customer, y->copies[i].customer) != 0 ||
                strcmp(x->copies[i].election, y->copies[i].election) != 0 ||
                wcscmp(wcsrchr(x->copies[i].path, L'\\') + 1, y->copies[i].path) != 0) /* the file name is kept */
            {
                return FALSE;
            }
        }
        for (i = 0; i < x->nevents; i++)
        {
            const EeAuditCopy *cx, *cy;
            const EeAuditEvent *ex = EeAudit_MergedEvent(x, i, &cx), *ey = EeAudit_MergedEvent(y, i, &cy);
            if (ex->ts != ey->ts || ex->page != ey->page || x->events[i].copies != y->events[i].copies ||
                x->events[i].copy != y->events[i].copy || strcmp(EeAudit_Desc(cx, ex), EeAudit_Desc(cy, ey)) != 0 ||
                strcmp(EeAudit_Str(cx, ex->level), EeAudit_Str(cy, ey->level)) != 0)
            {
                return FALSE;
            }
        }
    }
    return TRUE;
}

/* The reloadable Events export (tag: auditexp): merged and one-copy exports load back the
 * same; quoting; the copies list; a displayed-view export is refused. */
static int test_audit_export(void)
{
    static const AudRow k_a[] = {{30, "Info", "Saved \"Canvass, Final\" to C:\\Reports."},
                                 {20, "Info", "e2 Election Opened: G24"},
                                 {20, "Info", "e2 Election Opened: G24"},
                                 {10, "Info", "e1 Home module activated."}};
    static const AudRow k_b[] = {{50, "Info", "e5 Results successfully cleared"},
                                 {40, "Warning", "e4 There are pending  changes.\nDo you want to save?"},
                                 {30, "Info", "Saved \"Canvass, Final\" to C:\\Reports."},
                                 {20, "Info", "e2 Election Opened: G24"},
                                 {20, "Info", "e2 Election Opened: G24"}};
    static const AudRow k_c[] = {{60, "Info", "e6 Election Closed: G24"},
                                 {50, "Info", "e5 Results successfully cleared"},
                                 {30, "Info", "Saved \"Canvass, Final\" to C:\\Reports."},
                                 {20, "Info", "e2 Election Opened: G24"},
                                 {20, "Info", "e2 Election Opened: G24"},
                                 {10, "Info", "e1 Home module activated."}};
    static const AudRow k_admin[] = {{5, "Info", "LeverE logged in."}};
    static const char k_view[] = "Timestamp,Log,Event,Module,User Id,Description,Copies\r\n"
                                 "11/05/2024 08:00:05AM,Admin,Info,Reporting,LeverE,LeverE logged in.,1 of 1\r\n";
    EeAuditCopy copies[4];
    EeAuditElection *els = NULL, *back = NULL;
    uint32_t nels = 0, nback = 0, i, n = 0;
    EeAuditExportRow rows[16];
    char *buf = NULL;
    size_t len = 0;
    wchar_t dir[MAX_PATH], path[MAX_PATH], err[512];
    const wchar_t *paths[1];
    int li, rc = 1;

    memset(copies, 0, sizeof(copies));
    GetTempPathW(ARRAYSIZE(dir), dir);
    StringCchPrintfW(path, ARRAYSIZE(path), L"%sEeAuditExp_%lu.csv", dir, GetCurrentProcessId());
    paths[0] = path;
    if (!aud_copy(&copies[0], EE_AUDIT_ELECTION, "Travis County", 20241105, 20, k_c, ARRAYSIZE(k_c)) ||
        !aud_copy(&copies[1], EE_AUDIT_ELECTION, "Travis County", 20241105, 9, k_a, ARRAYSIZE(k_a)) ||
        !aud_copy(&copies[2], EE_AUDIT_ELECTION, "Travis County", 20241105, 12, k_b, ARRAYSIZE(k_b)) ||
        !aud_copy(&copies[3], EE_AUDIT_ADMIN, "Travis County", 20241105, 9, k_admin, ARRAYSIZE(k_admin)))
    {
        wprintf(L"auditexp: setup\n");
        goto done;
    }
    copies[0].path = _wcsdup(L"C:\\logs\\G24_Election Final.pdf");
    copies[1].path = _wcsdup(L"C:\\logs\\G24_Election 1.pdf");
    copies[2].path = _wcsdup(L"C:\\logs\\G24_Election 2.pdf");
    copies[3].path = _wcsdup(L"C:\\logs\\G24_Admin.pdf");
    if (!EeAudit_GroupCopies(copies, 4, &els, &nels) || nels != 1)
    {
        wprintf(L"auditexp: grouping\n");
        goto done;
    }
    for (li = 0; li < 2; li++)
    {
        for (i = 0; i < els[0].logs[li].nevents && n < ARRAYSIZE(rows); i++)
        {
            rows[n].log = (uint32_t)li;
            rows[n].index = i;
            n++;
        }
    }
    /* merged: both logs */
    if (!EeAudit_FormatExportUtf8(&els[0], 0, -1, rows, n, ',', &buf, &len) || !aud_write_file(path, buf, len))
    {
        wprintf(L"auditexp: export\n");
        goto done;
    }
    if (strstr(buf, "\"Saved \"\"Canvass, Final\"\" to C:\\Reports.\",1-3 of 3,G24_Election 1.pdf,1") == NULL ||
        strstr(buf, "Copy,11/13/2024 09:00:00AM,Election,,,,November 5, 2024 Joint") != NULL ||
        strstr(buf, "Copy,11/13/2024 09:00:00AM,Election,,,,\"November 5, 2024 Joint\",1 of 3,G24_Election 1.pdf,0,"
                    "Travis County,11/05/2024") == NULL ||
        strstr(buf, "\"e4 There are pending  changes.\nDo you want to save?\",2 of 3,") == NULL ||
        strstr(buf, ",\"1,3 of 3\",") == NULL || strstr(buf, ",2-3 of 3,") == NULL)
    {
        printf("auditexp: export text\n%s\n", buf);
        goto done;
    }
    if (EeAudit_LoadFiles(paths, 1, &back, &nback, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok ||
        nback != 1 || !aud_same_logs(&els[0], &back[0]))
    {
        wprintf(L"auditexp: merged round trip (%s)\n", err);
        goto done;
    }
    EeAudit_FreeElections(back, nback);
    back = NULL;
    free(buf);
    buf = NULL;
    /* one copy as printed, as TSV */
    for (i = 0; i < els[0].logs[0].copies[1].nevents; i++)
    {
        rows[i].log = 0;
        rows[i].index = i;
    }
    StringCchPrintfW(path, ARRAYSIZE(path), L"%sEeAuditExp_%lu.tsv", dir, GetCurrentProcessId());
    if (!EeAudit_FormatExportUtf8(&els[0], 0, 1, rows, els[0].logs[0].copies[1].nevents, '\t', &buf, &len) ||
        !aud_write_file(path, buf, len) ||
        EeAudit_LoadFiles(paths, 1, &back, &nback, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok ||
        nback != 1 || back[0].logs[0].ncopies != 1 || back[0].logs[1].ncopies != 0 ||
        back[0].logs[0].nevents != els[0].logs[0].copies[1].nevents ||
        strcmp(EeAudit_Desc(&back[0].logs[0].copies[0], &back[0].logs[0].copies[0].events[0]),
               EeAudit_Desc(&els[0].logs[0].copies[1], &els[0].logs[0].copies[1].events[0])) != 0)
    {
        wprintf(L"auditexp: one-copy round trip (%s)\n", err);
        goto done;
    }
    DeleteFileW(path);
    /* a displayed-view export is refused, saying so */
    StringCchPrintfW(path, ARRAYSIZE(path), L"%sEeAuditExp_%lu.csv", dir, GetCurrentProcessId());
    err[0] = L'\0';
    if (!aud_write_file(path, k_view, sizeof(k_view) - 1) ||
        EeAudit_LoadFiles(paths, 1, &back, &nback, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Error ||
        wcsstr(err, L"displayed-view") == NULL)
    {
        wprintf(L"auditexp: displayed view not refused (%s)\n", err);
        goto done;
    }
    rc = 0;
done:
    DeleteFileW(path);
    free(buf);
    if (back != NULL)
    {
        EeAudit_FreeElections(back, nback);
    }
    EeAudit_FreeElections(els, nels);
    wprintf(L"auditexp: %s\n", rc == 0 ? L"OK" : L"FAILED");
    return rc;
}

/* --- Hart Verity audit log reports ----------------------------------------- */

/* A Verity "Audit Log Report" page's header and table heading (Reporting Services layout). */
static BOOL hva_page(TBuf *c, const char *component, int page, int pages)
{
    char pg[32], joined[64];
    StringCchPrintfA(pg, sizeof(pg), "Page %d of %d", page, pages);
    StringCchPrintfA(joined, sizeof(joined), "Component: %s", component);
    if (g_rpdf_glyphs && !rpdf_text(c, 20.0, 500.1, 10.0, joined))
    {
        return FALSE; /* printed from a browser, the label and its value touch: one run */
    }
    return rpdf_text(c, 423.4, 581.2, 10.0, "Test County, Texas") && rpdf_text(c, 22.9, 578.0, 10.0, "Audit Log Report") &&
           rpdf_text(c, 407.7, 563.2, 10.0, "March 2026 Primary | 17075") &&
           rpdf_text(c, 22.8, 548.4, 8.0, "Run Time") && rpdf_text(c, 137.9, 548.4, 8.0, "3:03 PM") &&
           rpdf_text(c, 452.4, 545.2, 10.0, "3/3/2026") && rpdf_text(c, 22.8, 534.0, 8.0, "Run Date") &&
           rpdf_text(c, 125.6, 534.0, 8.0, "03/12/2026") && rpdf_text(c, 452.0, 530.9, 8.0, pg) &&
           (g_rpdf_glyphs ||
            (rpdf_text(c, 20.0, 500.1, 10.0, "Component:") && rpdf_text(c, 85.4, 500.1, 10.0, component))) &&
           rpdf_text(c, 286.4, 500.1, 10.0, "Election ID:") && rpdf_text(c, 347.6, 500.1, 10.0, "17075") &&
           rpdf_text(c, 25.2, 478.1, 8.5, "Row") && rpdf_text(c, 59.4, 478.1, 8.5, "Log Date & Time") &&
           rpdf_text(c, 146.4, 478.1, 8.5, "Device ID") && rpdf_text(c, 217.1, 478.1, 8.5, "User") &&
           rpdf_text(c, 317.6, 478.1, 8.5, "Event") && rpdf_text(c, 566.3, 478.1, 8.5, "Event Data");
}

/* A row at @p y: its time wraps after the zone's "-" ("06:00" on the next line, 10.7 lower);
 * @p data2 is the Event Data's second line (or NULL). With @p second FALSE only the first
 * line is drawn (the rest runs onto the next page). */
static BOOL hva_row(TBuf *c, double y, int row, const char *time, const char *event, const char *data,
                    const char *data2, BOOL second)
{
    char no[16];
    StringCchPrintfA(no, sizeof(no), "%d", row);
    return rpdf_text(c, 20.0, y, 8.0, no) && rpdf_text(c, 49.4, y, 8.0, time) &&
           rpdf_text(c, 141.0, y, 8.0, "D2400348001") && rpdf_text(c, 198.2, y, 8.0, "mevans") &&
           rpdf_text(c, 259.1, y, 8.0, event) && rpdf_text(c, 405.1, y, 8.0, data) &&
           (!second || (rpdf_text(c, 49.4, y - 10.7, 8.0, "06:00") &&
                        (data2 == NULL || rpdf_text(c, 405.1, y - 10.7, 8.0, data2))));
}

/* The newest-first event @p i of @p c: its level and description. */
static BOOL hva_is(const EeAuditCopy *c, uint32_t i, const char *level, const char *desc)
{
    if (i >= c->nevents || strcmp(EeAudit_Str(c, c->events[i].level), level) != 0 ||
        strcmp(EeAudit_Desc(c, &c->events[i]), desc) != 0)
    {
        printf("hartaud: event %u: [%s] [%s]\n", i, i < c->nevents ? EeAudit_Str(c, c->events[i].level) : "",
               i < c->nevents ? EeAudit_Desc(c, &c->events[i]) : "");
        return FALSE;
    }
    return TRUE;
}

/* VerityCount, 3 pages: a test task, an official task with a vDrive read early and a
 * results report exported early, a vDrive read again, a row whose Event Data runs onto
 * page 2's top, a row printed again in full above page 3's table heading, a vDrive saved
 * an hour before its Time read. */
static BOOL hva_count_pages(TBuf cnt[3])
{
    BOOL ok;
    ok = hva_page(&cnt[0], "VerityCount 2.7.5", 1, 3) &&
         hva_row(&cnt[0], 461.3, 1, "2026-02-20T10:00:00-", "Task opened", "Task: 'Pre-LAT'", NULL, TRUE) &&
         hva_row(&cnt[0], 436.0, 2, "2026-02-20T10:01:00-", "vDrive read",
                 "vDrive read with values: Polling Place- 'Deck', Ballot count = 50, Log entries = 0, Time read-",
                 "2/20/2026 10:01:00 AM, State- Read, Election ID- 1, vDrive ID- T1, State reason- '',", TRUE) &&
         hva_row(&cnt[0], 410.7, 3, "2026-02-20T10:02:00-", "Print", "'Cumulative Results Report' printed to 'OKI'",
                 NULL, TRUE) &&
         hva_row(&cnt[0], 385.4, 4, "2026-02-26T19:00:00-", "Task opened", "Task: 'Election 3.3.26'", NULL, TRUE) &&
         hva_row(&cnt[0], 360.1, 5, "2026-02-26T19:01:00-", "vDrive read",
                 "vDrive read with values: Polling Place- 'Annex - EV', Ballot count = 100, Log entries = 0, Time read-",
                 "2/26/2026 7:01:00 PM, State- Read, Election ID- 1, vDrive ID- E1 X, State reason- '',", TRUE) &&
         hva_row(&cnt[0], 334.7, 6, "2026-02-26T19:02:00-", "Export report",
                 "'Cumulative Results Report' was exported to: 'D:\\Results.pdf'", NULL, TRUE) &&
         hva_row(&cnt[0], 309.4, 7, "2026-03-03T20:00:00-", "vDrive read",
                 "vDrive read with values: Polling Place- 'Annex - EV', Ballot count = 100, Log entries = 0, Time read-",
                 "3/3/2026 8:00:00 PM, State- Read, Election ID- 1, vDrive ID- E1X, State reason- '',", TRUE) &&
         hva_row(&cnt[0], 22.0, 8, "2026-03-03T20:05:00-", "vDrive read",
                 "vDrive read with values: Polling Place- '', Ballot count = 524, Log entries = 0, Time read-", NULL,
                 FALSE);
    ok = ok && hva_page(&cnt[1], "VerityCount 2.7.5", 2, 3) && rpdf_text(&cnt[1], 49.4, 461.3, 8.0, "06:00") &&
         rpdf_text(&cnt[1], 405.1, 461.3, 8.0, "3/3/2026 8:05:00 PM, State- Read, Election ID- 1, vDrive ID- C1,") &&
         hva_row(&cnt[1], 436.0, 9, "2026-03-03T20:06:00-", "vDrive rejected",
                 "Reason is 'vDrive is not from this election'", NULL, TRUE) &&
         hva_row(&cnt[1], 22.0, 10, "2026-03-03T20:10:00-", "Manual vote record created",
                 "Precinct- 101, Party- , Adjustment type- Add, Voting Type- Absentee Voting, Number of ballots-",
                 "5, Reason- 'per judge'", TRUE);
    ok = ok && hva_page(&cnt[2], "VerityCount 2.7.5", 3, 3) &&
         rpdf_text(&cnt[2], 20.0, 485.6, 8.0, "10") && rpdf_text(&cnt[2], 49.4, 485.6, 8.0, "2026-03-03T20:10:00-") &&
         rpdf_text(&cnt[2], 141.0, 485.6, 8.0, "D2400348001") && rpdf_text(&cnt[2], 198.2, 485.6, 8.0, "mevans") &&
         rpdf_text(&cnt[2], 259.1, 485.6, 8.0, "Manual vote record created") &&
         rpdf_text(&cnt[2], 405.1, 485.6, 8.0,
                   "Precinct- 101, Party- , Adjustment type- Add, Voting Type- Absentee Voting, Number of ballots-") &&
         rpdf_text(&cnt[2], 49.4, 475.0, 8.0, "06:00") && rpdf_text(&cnt[2], 405.1, 475.0, 8.0, "5, Reason- 'per judge'") &&
         hva_row(&cnt[2], 460.4, 11, "2026-03-10T09:00:00-", "vDrive saved",
                 "vDrive saved with values: Polling Place- '', Ballot count = 7, Log entries count = 0, Time read-",
                 "3/10/2026 10:00:00 AM, State- Read, Election Id- 1, vDrive ID- C2", TRUE) &&
         hva_row(&cnt[2], 435.0, 12, "2026-03-10T10:00:00-", "Error occurred", "Invalid signature for root folder!", NULL,
                 TRUE);
    return ok;
}

static int test_audit_hart(void)
{
    static const uint32_t k_expect[EE_AUDIT_N_COUNT] = {1, 1, 2, 0, 0, 0, 1, 0, 1, 0, 0, 0, 0, 1, 1, 0, 0, 0, 1, 0, 0, 0};
    wchar_t dir[MAX_PATH], p_count[MAX_PATH], p_central[MAX_PATH], p_zip[MAX_PATH], p_exp[MAX_PATH];
    wchar_t p_glyph[MAX_PATH];
    wchar_t err[512] = L"";
    const wchar_t *paths[2];
    TBuf cnt[3] = {{0}, {0}, {0}}, cen = {0}, gl[3] = {{0}, {0}, {0}};
    EeAuditCopy c, g, *more = NULL;
    EeAuditElection *els = NULL, *back = NULL;
    uint32_t nels = 0, nback = 0, nmore = 0, i, k;
    EeAuditAccounting a, a2;
    EeAuditNotes n;
    EeAuditTimeline tl;
    char t[40], *buf = NULL;
    size_t len = 0;
    BOOL ok;
    int rc = 1;

    EeAudit_InitCopy(&c);
    EeAudit_InitCopy(&g);
    memset(&a, 0, sizeof(a));
    memset(&a2, 0, sizeof(a2));
    memset(&n, 0, sizeof(n));
    memset(&tl, 0, sizeof(tl));
    GetTempPathW(MAX_PATH, dir);
    StringCchPrintfW(p_count, MAX_PATH, L"%sHVA_count.pdf", dir);
    StringCchPrintfW(p_central, MAX_PATH, L"%sHVA_central.pdf", dir);
    StringCchPrintfW(p_zip, MAX_PATH, L"%sHVA_count.zip", dir);
    StringCchPrintfW(p_exp, MAX_PATH, L"%sHVA_export.csv", dir);
    StringCchPrintfW(p_glyph, MAX_PATH, L"%sHVA_glyphs.pdf", dir);

    /* test task words */
    if (!EeAudit_IsTestTask("PreLAT") || !EeAudit_IsTestTask("PLAT") || !EeAudit_IsTestTask("LAT2a") ||
        !EeAudit_IsTestTask("Pre-LAT") || !EeAudit_IsTestTask("L&A Main Test 10 Apr 2024") ||
        !EeAudit_IsTestTask("Training V-drive Report") || EeAudit_IsTestTask("Election 3.3.26") ||
        EeAudit_IsTestTask("Platform") || EeAudit_IsTestTask("Translation") || EeAudit_IsTestTask("Latino Outreach"))
    {
        wprintf(L"hartaud: test task words\n");
        goto done;
    }
    EeAudit_SetTestTaskWords(L"Drill, Mock");
    ok = EeAudit_IsTestTask("Drill 1") && EeAudit_IsTestTask("MOCK election") && !EeAudit_IsTestTask("LAT1");
    EeAudit_SetTestTaskWords(NULL);
    if (!ok || !EeAudit_IsTestTask("LAT1"))
    {
        wprintf(L"hartaud: set test task words\n");
        goto done;
    }

    ok = hva_count_pages(cnt);
    /* VerityCentral: a vDrive written with 536 ballots (read as 524), and one never read */
    ok = ok && hva_page(&cen, "VerityCentral 2.7.7", 1, 1) &&
         hva_row(&cen, 461.3, 1, "2026-03-03T19:30:00-", "Batch saved",
                 "Batch 1, Ballots scanned: 536, Sheets scanned: 1072, Sheets rejected: 0", NULL, TRUE) &&
         hva_row(&cen, 436.0, 2, "2026-03-03T19:35:00-", "CVRs written to vDrive",
                 "Batch(es): [1]; Total ballots: 536; Workstation: D2400349101", NULL, TRUE) &&
         hva_row(&cen, 410.7, 3, "2026-03-03T19:36:00-", "vDrive closed", "vDrive Device Data ID: C1", NULL, TRUE) &&
         hva_row(&cen, 385.4, 4, "2026-03-09T16:00:00-", "CVRs written to vDrive",
                 "Batch(es): [2]; Total ballots: 7; Workstation: D2400349101", NULL, TRUE);
    g_tpdf_producer = "Microsoft Reporting Services PDF Rendering Extension 2019.11.0.0";
    ok = ok && tpdf_write(p_count, cnt, 3, FALSE) && tpdf_write(p_central, &cen, 1, FALSE);
    g_tpdf_producer = NULL;
    if (!ok)
    {
        wprintf(L"hartaud: fixtures\n");
        goto done;
    }

    /* the report */
    if (!EeAudit_IsAuditPdf(p_count) ||
        EeAudit_LoadCopy(p_count, &c, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok)
    {
        wprintf(L"hartaud: load: %s\n", err);
        goto done;
    }
    EeAudit_FormatTime(c.printed, t, sizeof(t));
    if (c.kind != EE_AUDIT_HART_COUNT || c.nevents != 12 || c.pages != 3 || c.missing_rows != 0 ||
        c.election_date != 20260303 || c.customer == NULL || strcmp(c.customer, "Test County") != 0 ||
        c.election == NULL || strcmp(c.election, "March 2026 Primary") != 0 || c.component == NULL ||
        strcmp(c.component, "VerityCount 2.7.5") != 0 || strcmp(t, "03/12/2026 03:03:00PM") != 0)
    {
        printf("hartaud: header: kind %d, %u events, %u pages, missing %u, %d, [%s] [%s] [%s] printed %s\n", c.kind,
               c.nevents, c.pages, c.missing_rows, c.election_date, c.customer ? c.customer : "",
               c.election ? c.election : "", c.component ? c.component : "", t);
        goto done;
    }
    /* newest first: row 12 is event 0, row 1 event 11 */
    if (!hva_is(&c, 0, "Error occurred", "Invalid signature for root folder!") ||
        !hva_is(&c, 2, "Manual vote record created",
                "Precinct- 101, Party- , Adjustment type- Add, Voting Type- Absentee Voting, Number of ballots- 5, "
                "Reason- 'per judge'") ||
        !hva_is(&c, 4, "vDrive read",
                "vDrive read with values: Polling Place- '', Ballot count = 524, Log entries = 0, Time read- 3/3/2026 "
                "8:05:00 PM, State- Read, Election ID- 1, vDrive ID- C1,") ||
        !hva_is(&c, 11, "Task opened", "Task: 'Pre-LAT'") || c.events[2].page != 2 || c.events[4].page != 1 ||
        c.events[4].ts != EeAudit_MakeTime(2026, 3, 3, 20, 5, 0) ||
        strcmp(EeAudit_Str(&c, c.events[0].module), "D2400348001") != 0 ||
        strcmp(EeAudit_Str(&c, c.events[0].user), "mevans") != 0)
    {
        wprintf(L"hartaud: rows\n");
        goto done;
    }

    /* the same report printed again from a browser (Hays G26 through Firefox): each glyph its own
     * run, no spaces drawn, "Component: VerityCount 2.7.5" one run; it reads as the same events */
    g_rpdf_glyphs = TRUE;
    g_tpdf_widths = TRUE;
    g_tpdf_title = "Audit Log Report 20260303 Primary.pdf";
    g_tpdf_producer = "Skia/PDF m149";
    ok = hva_count_pages(gl) && tpdf_write(p_glyph, gl, 3, FALSE);
    g_rpdf_glyphs = FALSE;
    g_tpdf_widths = FALSE;
    g_tpdf_title = NULL;
    g_tpdf_producer = NULL;
    if (!ok || !EeAudit_IsAuditPdf(p_glyph) ||
        EeAudit_LoadCopy(p_glyph, &g, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok ||
        g.kind != EE_AUDIT_HART_COUNT || g.nevents != c.nevents || g.missing_rows != 0 || g.printed != c.printed ||
        g.election_date != c.election_date || g.component == NULL || strcmp(g.component, c.component) != 0 ||
        g.customer == NULL || strcmp(g.customer, c.customer) != 0 || g.election == NULL ||
        strcmp(g.election, c.election) != 0)
    {
        printf("hartaud: glyph runs: %d, kind %d, %u events, component [%s]\n", ok, g.kind, g.nevents,
               g.component ? g.component : "");
        goto done;
    }
    for (i = 0; i < c.nevents; i++)
    {
        const EeAuditEvent *x = &c.events[i], *y = &g.events[i];
        if (x->ts != y->ts || x->page != y->page || strcmp(EeAudit_Desc(&c, x), EeAudit_Desc(&g, y)) != 0 ||
            strcmp(EeAudit_Str(&c, x->level), EeAudit_Str(&g, y->level)) != 0 ||
            strcmp(EeAudit_Str(&c, x->user), EeAudit_Str(&g, y->user)) != 0 ||
            strcmp(EeAudit_Str(&c, x->module), EeAudit_Str(&g, y->module)) != 0)
        {
            printf("hartaud: glyph runs: event %u [%s] [%s]\n", i, EeAudit_Str(&g, y->level), EeAudit_Desc(&g, y));
            goto done;
        }
    }
    EeAudit_FreeCopy(&g);
    EeAudit_FreeCopy(&c);

    /* the zipped report (with an XML signature beside it), and the Central log: one election */
    {
        mz_zip_archive z;
        char zpath[MAX_PATH * 3];
        void *data = NULL;
        size_t size = 0;
        FILE *fp = NULL;
        memset(&z, 0, sizeof(z));
        WideCharToMultiByte(CP_UTF8, 0, p_zip, -1, zpath, (int)sizeof(zpath), NULL, NULL);
        DeleteFileW(p_zip);
        if (_wfopen_s(&fp, p_count, L"rb") == 0 && fp != NULL)
        {
            fseek(fp, 0, SEEK_END);
            size = (size_t)ftell(fp);
            fseek(fp, 0, SEEK_SET);
            data = malloc(size);
            ok = data != NULL && fread(data, 1, size, fp) == size;
            fclose(fp);
        }
        else
        {
            ok = FALSE;
        }
        ok = ok && mz_zip_writer_init_file(&z, zpath, 0) &&
             mz_zip_writer_add_mem(&z, "Audit Log Report.xml", "<Signature/>", 12, MZ_DEFAULT_COMPRESSION) &&
             mz_zip_writer_add_mem(&z, "Audit Log Report.pdf", data, size, MZ_DEFAULT_COMPRESSION) &&
             mz_zip_writer_finalize_archive(&z);
        mz_zip_writer_end(&z);
        free(data);
        if (!ok)
        {
            wprintf(L"hartaud: zip fixture\n");
            goto done;
        }
    }
    paths[0] = p_zip;
    paths[1] = p_central;
    if (EeAudit_LoadFiles(paths, 2, &els, &nels, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok ||
        nels != 1 || !EeAudit_IsHart(&els[0]) || els[0].logs[EE_AUDIT_HART_COUNT - 1].ncopies != 1 ||
        els[0].logs[EE_AUDIT_HART_CENTRAL - 1].ncopies != 1 || els[0].logs[0].ncopies != 0 ||
        wcsstr(els[0].logs[EE_AUDIT_HART_COUNT - 1].copies[0].path, L"HVA_count.zip\\Audit Log Report.pdf") == NULL)
    {
        wprintf(L"hartaud: load files: %s (%u elections)\n", err, nels);
        goto done;
    }

    /* accounting: the test task's read, the official task's three reads (one replaced) */
    if (!EeAudit_ElectionAccounting(&els[0], &a) || !a.hart || a.log != EE_AUDIT_HART_COUNT - 1 || a.nsessions != 2 ||
        a.nbatches != 4 || a.election_session != 1 || !a.sessions[0].test || a.sessions[1].test ||
        strcmp(a.sessions[1].name, "Election 3.3.26") != 0 || a.sessions[1].counted != 2 ||
        a.sessions[1].ballots != 624 || a.sessions[0].ballots != 50 || a.rejected != 1 ||
        a.batches[1].status != EE_AUDIT_BATCH_REPLACED || a.batches[2].status != EE_AUDIT_BATCH_COUNTED ||
        a.batches[1].vote_type != EE_AUDIT_VT_EARLY || strcmp(a.batches[3].device, "C1") != 0)
    {
        printf("hartaud: accounting: %u sessions, %u batches, election %d, rejected %u\n", a.nsessions, a.nbatches,
               a.election_session, a.rejected);
        goto done;
    }
    if (a.ntransfers != 2 || a.transfers[0].status != EE_AUDIT_XFER_DIFFERS || a.transfers[0].ballots != 536 ||
        a.transfers[0].read_ballots != 524 || a.transfers[0].read_batch != 3 ||
        a.transfers[1].status != EE_AUDIT_XFER_UNREAD || a.transfers[1].device != NULL)
    {
        wprintf(L"hartaud: transfers\n");
        goto done;
    }

    /* notable events */
    if (!EeAudit_Notable(&els[0], &n))
    {
        wprintf(L"hartaud: notable\n");
        goto done;
    }
    for (k = 0; k < EE_AUDIT_N_COUNT; k++)
    {
        if (n.per_category[k] != k_expect[k])
        {
            wprintf(L"hartaud: category %u (%s): %u, expected %u\n", k, EeAudit_NoteName((int)k), n.per_category[k],
                    k_expect[k]);
            goto done;
        }
    }
    for (i = 0; i < n.count; i++)
    {
        const EeAuditNote *x = &n.notes[i];
        if ((x->category == EE_AUDIT_N_RESULTS_EARLY && (x->value != 100 || x->batches != 1)) ||
            (x->category == EE_AUDIT_N_LOADED_EARLY && x->value != 100) ||
            (x->category == EE_AUDIT_N_CLOCK && x->value != -3600) ||
            (x->category == EE_AUDIT_N_MANUAL_VOTES && x->value != 5) ||
            (x->category == EE_AUDIT_N_TRANSFER && (x->log != EE_AUDIT_HART_CENTRAL - 1 || (x->value != -12 && x->value != 0))) ||
            (x->category == EE_AUDIT_N_RESULTS_TEST && x->batches != 1))
        {
            wprintf(L"hartaud: note %s: value %lld, batches %u, log %d\n", EeAudit_NoteName(x->category),
                    (long long)x->value, x->batches, x->log);
            goto done;
        }
    }

    /* timeline: the test task's read, then one counting period */
    if (!EeAudit_Timeline(&els[0], &a, &tl) || tl.ntests != 1 || tl.tests[0].log != EE_AUDIT_HART_COUNT - 1 ||
        tl.tests[0].ballots != 50 || tl.nperiods != 1 || tl.periods[0].test_before != 0 || tl.periods[0].batches != 3)
    {
        wprintf(L"hartaud: timeline: %u tests, %u periods\n", tl.ntests, tl.nperiods);
        goto done;
    }

    /* the reloadable export keeps the component logs, their components and the accounting */
    {
        EeAuditExportRow rows[32];
        uint32_t nr = 0;
        int li;
        FILE *fp = NULL;
        for (li = 0; li < EE_AUDIT_NLOGS; li++)
        {
            for (i = 0; i < els[0].logs[li].nevents && nr < ARRAYSIZE(rows); i++)
            {
                rows[nr].log = (uint32_t)li;
                rows[nr].index = i;
                nr++;
            }
        }
        if (!EeAudit_FormatExportUtf8(&els[0], 0, -1, rows, nr, ',', &buf, &len) || strstr(buf, ",VerityCentral,") == NULL ||
            _wfopen_s(&fp, p_exp, L"wb") != 0 || fp == NULL)
        {
            wprintf(L"hartaud: export\n");
            goto done;
        }
        fwrite(buf, 1, len, fp);
        fclose(fp);
    }
    if (EeAudit_LoadExport(p_exp, &more, &nmore, NULL, NULL, NULL, err, ARRAYSIZE(err)) != EeLoadStatus_Ok ||
        nmore != 2 || !EeAudit_GroupCopies(more, nmore, &back, &nback) || nback != 1 ||
        back[0].logs[EE_AUDIT_HART_COUNT - 1].ncopies != 1 ||
        back[0].logs[EE_AUDIT_HART_COUNT - 1].copies[0].component == NULL ||
        strcmp(back[0].logs[EE_AUDIT_HART_COUNT - 1].copies[0].component, "VerityCount 2.7.5") != 0 ||
        !EeAudit_ElectionAccounting(&back[0], &a2) || a2.election_session != 1 || a2.sessions[1].ballots != 624 ||
        a2.ntransfers != 2 || a2.transfers[0].status != EE_AUDIT_XFER_DIFFERS)
    {
        wprintf(L"hartaud: reload: %s\n", err);
        goto done;
    }
    rc = 0;

done:
    g_tpdf_producer = NULL;
    EeAudit_SetTestTaskWords(NULL);
    EeAudit_FreeCopy(&c);
    EeAudit_FreeCopy(&g);
    free(more);
    free(buf);
    EeAudit_FreeAccounting(&a);
    EeAudit_FreeAccounting(&a2);
    EeAudit_FreeNotes(&n);
    EeAudit_FreeTimeline(&tl);
    EeAudit_FreeElections(els, nels);
    EeAudit_FreeElections(back, nback);
    for (k = 0; k < 3; k++)
    {
        free(cnt[k].p);
        free(gl[k].p);
    }
    free(cen.p);
    g_rpdf_glyphs = FALSE;
    g_tpdf_widths = FALSE;
    g_tpdf_title = NULL;
    DeleteFileW(p_count);
    DeleteFileW(p_glyph);
    DeleteFileW(p_central);
    DeleteFileW(p_zip);
    DeleteFileW(p_exp);
    if (rc == 0)
    {
        wprintf(L"hartaud: OK (Verity rows across pages, glyph runs, zip, tasks, Central to Count, notes, timeline, export)\n");
    }
    return rc;
}

int wmain(void)
{
    int failed = 0;

    failed |= load_sample(L"test\\sample_voters.csv", L"csv");
    failed |= load_sample(L"test\\sample_voters.txt", L"txt");
    failed |= load_wide_history();
    failed |= test_copy_format();
    failed |= test_voter_export();
    failed |= test_zip4_omits_zeros();
    failed |= test_res_addr_fields();
    failed |= test_res_addr_no_duplicate_city_state_zip();
    failed |= test_district_codes_not_appended();
    failed |= test_infer_residence_state();
    failed |= test_el_paso_layout();
    failed |= test_fpca_layout();
    failed |= test_voter_roster();
    failed |= test_roster_revisions();
    failed |= test_tarrant_roster();
    failed |= test_harris_roster();
    failed |= test_dallas_roster();
    failed |= test_pdf_roster();
    failed |= test_pdf_pieces();
    failed |= test_limited_pdf();
    failed |= test_county_rosters();
    failed |= test_county50();
    failed |= test_county1023();
    failed |= test_pdf_strays();
    failed |= test_county1026();
    failed |= test_roster_halves();
    failed |= test_county1028();
    failed |= test_sos_roster();
    failed |= test_roster_totals();
    failed |= test_roster_compare();
    failed |= test_dup_voters_voting();
    failed |= test_res_addr_zip_dash_and_unit();
    failed |= test_house_number_dot_zero();
    failed |= test_lot_unit_ignored();
    failed |= test_filter_logic();
    failed |= test_filter_file();
    failed |= test_empty_numeric_header();
    failed |= test_date_sort();
    failed |= test_duplicate_voter_ids();
    failed |= test_duplicate_voters();
    failed |= test_mark_duplicates();
    failed |= test_value_counts();
    failed |= test_precinct_normalize();
    failed |= test_partial_birthdate();
    failed |= test_name_last_first_no_address();
    failed |= test_compare();
    failed |= test_compare_formatting();
    failed |= test_compare_missing_state();
    failed |= test_compare_zip4();
    failed |= test_compare_diffs();
    failed |= test_preamble_skip();
    failed |= test_id_voter_header();
    failed |= test_settings_roundtrip();
    failed |= test_xlsx_roundtrip();
    failed |= test_xlsx_styles();
    failed |= test_xlsx_prefixed();
    failed |= test_xls();
    failed |= test_cvr();
    failed |= test_cvr_multiselect();
    failed |= test_cvr_tabulate();
    failed |= test_cvr_merge_writeins();
    failed |= test_cvr_multicard();
    failed |= test_cvr_filter_values();
    failed |= test_cvr_delimited();
    failed |= test_cvr_unquoted_header();
    failed |= test_cvr_short_header();
    failed |= test_cvr_colcounts();
    failed |= test_cvr_export();
    failed |= test_cvr_roundtrip();
    failed |= test_hart_cvr();
    failed |= test_hart_pdf();
    failed |= test_hvs_pdf();
    failed |= test_hart_ocr();
    failed |= test_cvr_whitespace();
    failed |= test_xlsx_writein();
    failed |= test_dominion_cvr();
    failed |= test_rcv();
    failed |= test_results();
    failed |= test_results_cumulative();
    failed |= test_results_pdf();
    failed |= test_results_dominion();
    failed |= test_results_ess_text();
    failed |= test_results_ess_text_repeats();
    failed |= test_results_hart_old();
    failed |= test_results_hart_runoff();
    failed |= test_results_hart_pct();
    failed |= test_results_hart_places();
    failed |= test_results_glyphs();
    failed |= test_results_sos();
    failed |= test_results_compare();
    failed |= test_results_compare_party();
    failed |= test_results_compare_groups();
    failed |= test_results_view();
    failed |= test_audit();
    failed |= test_audit_merge();
    failed |= test_audit_partial();
    failed |= test_audit_build();
    failed |= test_audit_accounting();
    failed |= test_audit_oldest();
    failed |= test_audit_decks();
    failed |= test_audit_notable();
    failed |= test_audit_export();
    failed |= test_audit_hart();
    return failed == 0 ? 0 : 1;
}
