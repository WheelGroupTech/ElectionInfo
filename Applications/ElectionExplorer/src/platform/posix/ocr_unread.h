/**
 * @file ocr_unread.h
 * @brief The ink an OCR engine's reading of a page left unread, for a second reading: the
 *        Tesseract and Apple Vision engines leave out a count standing alone in its column
 *        (a "1" or "4" of a results report's last column) that Windows OCR reads.
 *
 * Standard C types only, for the engine files (see ocr_engine.h).
 */
#pragma once

#include <stdint.h>

#ifdef __cplusplus
extern "C"
{
#endif

    /** A box in pixels of the page, origin top-left, [x0, x1) x [y0, y1). */
    typedef struct EeOcrBox
    {
        int x0, y0, x1, y1;
    } EeOcrBox;

    /**
     * The spots of letter-sized ink outside every word the page's reading found.
     *
     * @p g is the page, 8-bit gray (dark under 128), @p w x @p h, @p stride bytes a row.
     * @p words are the boxes of the words the engine gave (a word it left out as leader dots is
     * too low to make a spot).
     * A spot is a group of dark marks as high as the page's usual word (half to 1.6 times its
     * median height), not much wider, side by side on a row: a word or a number. Dots, rules and
     * marks within a word's height of the page's edge are not.
     *
     * More than 200 spots means the reading missed most of the page (a page turned the wrong way
     * while a reader tries its turns, or a picture): then there are none, as reading them again
     * would take long and help nothing.
     *
     * @param out   Receives the spots (free() them), NULL when there are none.
     * @param hmed  Receives the median word height (0 with fewer than 5 words: no spots).
     * @return The number of spots, or -1 when out of memory.
     */
    int EeOcr_UnreadSpots(const uint8_t *g,
                          int w,
                          int h,
                          int stride,
                          const EeOcrBox *words,
                          int nwords,
                          EeOcrBox **out,
                          int *hmed);

#ifdef __cplusplus
}
#endif
