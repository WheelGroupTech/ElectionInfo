/**
 * @file ocr_unread.c
 * @brief The ink an OCR engine's reading of a page left unread (ocr_unread.h).
 *
 * The page's dark pixels are joined into marks (8-connected runs of each row, with union-find);
 * a mark the height of a word that no word read covers is a spot, and spots side by side on a
 * row are joined into one.
 */

#include "ocr_unread.h"

#include <stdlib.h>
#include <string.h>

#define EE_UNREAD_MAX_SPOTS 200 /* more: the reading missed most of the page (turned, or no text) */
#define EE_UNREAD_MAX_MARKS 4000

typedef struct UrRun
{
    int x0, x1, y; /* [x0, x1) of row y */
    int parent;
} UrRun;

static int ur_root(UrRun *r, int i)
{
    while (r[i].parent != i)
    {
        r[i].parent = r[r[i].parent].parent;
        i = r[i].parent;
    }
    return i;
}

static int ur_int_cmp(const void *a, const void *b)
{
    int x = *(const int *)a, y = *(const int *)b;
    return x < y ? -1 : x > y;
}

/* The box touches (or comes within 2 pixels of) a word read. */
static int ur_covered(const EeOcrBox *b, const EeOcrBox *words, int nwords)
{
    int i;
    for (i = 0; i < nwords; i++)
    {
        const EeOcrBox *k = &words[i];
        if (b->x0 < k->x1 + 2 && k->x0 - 2 < b->x1 && b->y0 < k->y1 + 2 && k->y0 - 2 < b->y1)
        {
            return 1;
        }
    }
    return 0;
}

int EeOcr_UnreadSpots(const uint8_t *g,
                      int w,
                      int h,
                      int stride,
                      const EeOcrBox *words,
                      int nwords,
                      EeOcrBox **out,
                      int *hmed)
{
    UrRun *runs = NULL;
    EeOcrBox *box = NULL, *spot = NULL;
    int nruns = 0, cap = 0, prev0 = 0, prev1 = 0, x, y, i, j, med, nspot = 0, merged;
    int *hs;
    *out = NULL;
    *hmed = 0;
    if (g == NULL || w <= 0 || h <= 0 || nwords < 5)
    {
        return 0;
    }
    /* the median height of a word read */
    hs = (int *)malloc(sizeof(int) * (size_t)nwords);
    if (hs == NULL)
    {
        return -1;
    }
    for (i = 0; i < nwords; i++)
    {
        hs[i] = words[i].y1 - words[i].y0;
    }
    qsort(hs, (size_t)nwords, sizeof(int), ur_int_cmp);
    med = hs[nwords / 2];
    free(hs);
    *hmed = med;
    if (med < 6)
    {
        return 0;
    }
    /* the dark runs of each row, joined to the runs they touch in the row above */
    for (y = 0; y < h; y++)
    {
        const uint8_t *row = g + (size_t)y * (size_t)stride;
        int row0 = nruns, p = prev0;
        x = 0;
        while (x < w)
        {
            int s;
            if (row[x] >= 128)
            {
                x++;
                continue;
            }
            s = x;
            while (x < w && row[x] < 128)
            {
                x++;
            }
            if (nruns == cap)
            {
                int ncap = cap > 0 ? cap * 2 : 4096;
                UrRun *nr = (UrRun *)realloc(runs, sizeof(UrRun) * (size_t)ncap);
                if (nr == NULL)
                {
                    free(runs);
                    return -1;
                }
                runs = nr;
                cap = ncap;
            }
            runs[nruns].x0 = s;
            runs[nruns].x1 = x;
            runs[nruns].y = y;
            runs[nruns].parent = nruns;
            /* (8-connected: a run above touching this one, diagonally too) */
            while (p < prev1 && runs[p].x1 < s)
            {
                p++;
            }
            for (j = p; j < prev1 && runs[j].x0 <= x; j++)
            {
                int a = ur_root(runs, j), b = ur_root(runs, nruns);
                if (a != b)
                {
                    runs[b].parent = a;
                }
            }
            nruns++;
        }
        prev0 = row0;
        prev1 = nruns;
    }
    if (nruns == 0)
    {
        free(runs);
        return 0;
    }
    /* each mark's box (kept at its root run) */
    box = (EeOcrBox *)malloc(sizeof(EeOcrBox) * (size_t)nruns);
    if (box == NULL)
    {
        free(runs);
        return -1;
    }
    for (i = 0; i < nruns; i++)
    {
        box[i].x0 = w;
        box[i].y0 = h;
        box[i].x1 = box[i].y1 = -1;
    }
    for (i = 0; i < nruns; i++)
    {
        EeOcrBox *b = &box[ur_root(runs, i)];
        b->x0 = runs[i].x0 < b->x0 ? runs[i].x0 : b->x0;
        b->x1 = runs[i].x1 > b->x1 ? runs[i].x1 : b->x1;
        b->y0 = runs[i].y < b->y0 ? runs[i].y : b->y0;
        b->y1 = runs[i].y + 1 > b->y1 ? runs[i].y + 1 : b->y1;
    }
    /* the marks the height of a word, not much wider, a word's height or more from the edges (a
     * scan's edge reads as "i": Cameron's L21 Rio Hondo summary), that no word covers */
    spot = (EeOcrBox *)malloc(sizeof(EeOcrBox) * EE_UNREAD_MAX_MARKS);
    for (i = 0; spot != NULL && i < nruns && nspot < EE_UNREAD_MAX_MARKS; i++)
    {
        const EeOcrBox *b = &box[i];
        int bw = b->x1 - b->x0, bh = b->y1 - b->y0;
        if (runs[i].parent != i || bh * 2 < med || bh * 5 > med * 8 || bw * 2 > med * 5 ||
            b->x0 < med || b->y0 < med || b->x1 > w - med || b->y1 > h - med ||
            ur_covered(b, words, nwords))
        {
            continue;
        }
        spot[nspot++] = *b;
    }
    free(box);
    free(runs);
    if (spot == NULL)
    {
        return -1;
    }
    /* the marks of one word or number: rows overlapping by half a word's height, a gap under
     * most of a letter's height */
    do
    {
        merged = 0;
        for (i = 0; i < nspot; i++)
        {
            for (j = i + 1; j < nspot; j++)
            {
                EeOcrBox *a = &spot[i], *b = &spot[j];
                int ov = (a->y1 < b->y1 ? a->y1 : b->y1) - (a->y0 > b->y0 ? a->y0 : b->y0);
                int gap = a->x0 > b->x1 ? a->x0 - b->x1 : (b->x0 > a->x1 ? b->x0 - a->x1 : 0);
                if (ov * 2 >= med && gap * 5 < med * 4)
                {
                    a->x0 = a->x0 < b->x0 ? a->x0 : b->x0;
                    a->y0 = a->y0 < b->y0 ? a->y0 : b->y0;
                    a->x1 = a->x1 > b->x1 ? a->x1 : b->x1;
                    a->y1 = a->y1 > b->y1 ? a->y1 : b->y1;
                    *b = spot[--nspot];
                    j--;
                    merged = 1;
                }
            }
        }
    } while (merged);
    if (nspot == 0 || nspot > EE_UNREAD_MAX_SPOTS)
    {
        free(spot);
        return 0;
    }
    *out = spot;
    return nspot;
}
