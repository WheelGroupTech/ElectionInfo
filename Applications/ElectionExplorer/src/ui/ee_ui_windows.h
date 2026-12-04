/**
 * @file ee_ui_windows.h
 * @brief The Window menu and the Windows... dialog of the macOS and Linux windows, as Windows'
 *        (main.c, "Window list": EeWin_*, WinList_*): every window the user can switch to (the
 *        data windows, their reports and comparisons), numbered most recently used first, the
 *        commands that act on them (Minimize All, Close All <Type> Windows, Close All But This;
 *        Cascade and the tiles on the Mac), and the dialog that lists them with their files. The
 *        hosts list their windows (EeUiWinInfo) in most-recently-used order; this file gives the
 *        menu's texts and state, which windows a command closes, Windows' question before
 *        closing several, where Cascade and the tiles put each window, and the dialog's rows
 *        (Find, sorting, cells) and saved layout.
 */
#ifndef EE_UI_WINDOWS_H
#define EE_UI_WINDOWS_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C"
{
#endif

    /** The kinds of window listed (Windows' EE_WIN_*): the data windows first. */
    enum
    {
        EE_UI_WIN_VOTER_LIST = 0,
        EE_UI_WIN_VOTER_ROSTER,
        EE_UI_WIN_CVR,
        EE_UI_WIN_RESULTS,
        EE_UI_WIN_AUDIT,
        EE_UI_WIN_REPORT,     /* a report of a data window */
        EE_UI_WIN_COMPARISON, /* a Compare, Show Differences or results Compare window */
        EE_UI_WIN_KINDS
    };

    /** Numbered windows in the Window menu (Windows' EE_WIN_MENU_MAX); the rest are in
     * Windows.... */
    enum
    {
        EE_UI_WIN_MENU_MAX = 10
    };

    /** One listed window, as its host describes it. */
    typedef struct EeUiWinInfo
    {
        void *handle;    /* the host's window */
        int kind;        /* EE_UI_WIN_* */
        char title[768]; /* the title, its own file's full path shortened to the file's name */
        char path[1024]; /* its first (or only) file, "" when it has none (UTF-8) */
        int64_t records; /* the records it holds, -1 when it has none to report */
        int have_file;   /* @p path names a file that could be read (EeUiWin_ReadFile) */
        int64_t size;    /* that file's size in bytes (have_file only) */
        int64_t mtime;   /* its last change, seconds since 1970 (have_file only) */
    } EeUiWinInfo;

    /** "Voter List", "Voter Roster", "Cast Vote Record", "Election Results", "Audit Logs",
     * "Report", "Comparison" (Windows' EeWin_KindName), or "". */
    const char *EeUiWin_KindName(int kind);

    /** 1 for the kinds that hold a loaded election file (Windows' EeWin_IsDataKind). */
    int EeUiWin_IsDataKind(int kind);

    /** Fill @p w: @p title with @p path, when the title holds it whole, shortened to the file's
     * name (Windows' EeWin_ShortTitle; ignoring case). Its file is not read (the menu needs no
     * file facts): EeUiWin_ReadFile does that for the dialog. */
    void EeUiWin_Set(EeUiWinInfo *w,
                     void *handle,
                     int kind,
                     const char *title,
                     const char *path,
                     int64_t records);

    /* ---------------------------------------------------------------------- */
    /* The Window menu (Windows' EeWin_BuildWindowPopup)                       */
    /* ---------------------------------------------------------------------- */

    /** "Windows…": the menu's first item, which opens the dialog. */
    const char *EeUiWin_ListText(void);

    /** Numbered item @p number (from 1) for @p title: "1: <title>" ... "10: <title>"; with
     * @p underline (GTK) Windows' mnemonic as GTK writes it ("_1: ", "1_0: ") and each "_" of the
     * title doubled. */
    void EeUiWin_ItemText(uint32_t number, const char *title, int underline, char *out, size_t cap);

    /** "(no other windows)" when none is listed. */
    const char *EeUiWin_NoneText(void);

    /** "(3 more — choose Windows…)" past EE_UI_WIN_MENU_MAX. */
    void EeUiWin_MoreText(uint32_t more, char *out, size_t cap);

    /** "Cascade", "Tile Horizontally", "Tile Vertically" (the Mac's), "Minimize All", "Close All
     * But This". */
    const char *EeUiWin_CascadeText(void);
    const char *EeUiWin_TileHText(void);
    const char *EeUiWin_TileVText(void);
    const char *EeUiWin_MinimizeAllText(void);
    const char *EeUiWin_CloseOthersText(void);

    /** "Close All Voter List Windows" (kind < 0: "Close All of This Type Windows"). */
    void EeUiWin_CloseTypeText(int kind, char *out, size_t cap);

    /** The menu of window @p self among the @p n windows @p wins (most recently used first). */
    typedef struct EeUiWinMenu
    {
        int self_kind;     /* @p self's kind, or -1 when it is not listed */
        uint32_t numbered; /* the numbered items: min(n, EE_UI_WIN_MENU_MAX) */
        uint32_t more;     /* the windows past them (the "(N more ...)" note), or 0 */
        int self_item;     /* the numbered item that is @p self (checked), or -1 */
        int close_type_on; /* Close All <Type> Windows enabled */
        int others_on;     /* Close All But This enabled (more than one window) */
        int arrange_on;    /* Cascade, the tiles and Minimize All enabled (any window) */
    } EeUiWinMenu;
    void EeUiWin_Menu(const EeUiWinInfo *wins, uint32_t n, const void *self, EeUiWinMenu *out);

    /* ---------------------------------------------------------------------- */
    /* Closing (Windows' EeWin_CloseAllOfKind, EeWin_CloseAllBut, EeWin_CloseSet) */
    /* ---------------------------------------------------------------------- */

    /** The windows Close All <Type> Windows closes (those of @p kind, @p self's among them),
     * as indexes into @p wins; returns their number. */
    uint32_t EeUiWin_KindSet(const EeUiWinInfo *wins, uint32_t n, int kind, uint32_t *out);

    /** The windows Close All But This closes (all but @p keep). */
    uint32_t EeUiWin_OthersSet(const EeUiWinInfo *wins,
                               uint32_t n,
                               const void *keep,
                               uint32_t *out);

    /** Windows' question before closing @p n windows (asked when there is more than one):
     * "Close 3 Election Explorer windows?" and, in @p detail, "Their loaded files are not
     * changed; reopening a window loads its file again." */
    void EeUiWin_CloseQuestion(uint32_t n, char *out, size_t cap, const char **detail);

    /* ---------------------------------------------------------------------- */
    /* Cascade and the tiles (the Mac; Windows' CascadeWindows / TileWindows)  */
    /* ---------------------------------------------------------------------- */

    enum
    {
        EE_UI_WIN_CASCADE = 0,
        EE_UI_WIN_TILE_H, /* one above another (Windows' MDITILE_HORIZONTAL) */
        EE_UI_WIN_TILE_V  /* side by side (MDITILE_VERTICAL) */
    };

    /** A window's place, from the work area's top left corner (y down). */
    typedef struct EeUiWinRect
    {
        double x, y, w, h;
    } EeUiWinRect;

    /** Where @p how puts @p n windows (most recently used first) in a work area @p w x @p h:
     * Cascade sizes each to three quarters of the area and steps them down and right by
     * @p step, the frontmost last (on top); the tiles split the area into a grid, up to three
     * windows in one row (Tile Vertically) or one column (Tile Horizontally), more in rows and
     * columns of about the square root of @p n. */
    void EeUiWin_Arrange(int how, uint32_t n, double w, double h, double step, EeUiWinRect *out);

    /* ---------------------------------------------------------------------- */
    /* The Windows... dialog (Windows' WinList_*)                              */
    /* ---------------------------------------------------------------------- */

    /** The columns (Windows' WL_COL_*). */
    enum
    {
        EE_UI_WINLIST_NAME = 0,
        EE_UI_WINLIST_PATH,
        EE_UI_WINLIST_TYPE,
        EE_UI_WINLIST_SIZE,
        EE_UI_WINLIST_RECORDS,
        EE_UI_WINLIST_MODIFIED,
        EE_UI_WINLIST_COLUMNS /* (settings.h's EE_WINLIST_NCOLS: 6) */
    };

    /** "Name", "Path", "Type", "Size", "Records", "Modified"; Windows' widths at 96 dpi (230,
     * 230, 110, 80, 80, 125); Size and Records right-aligned. */
    const char *EeUiWin_ColumnTitle(int col);
    int EeUiWin_ColumnWidth(int col);
    int EeUiWin_ColumnRight(int col);

    /** The widest text a column shows, which the platform's font must fit ("Election Results",
     * "2026-12-31 23:59"; Windows' widths fit them in its font), or NULL. */
    const char *EeUiWin_ColumnFit(int col);

    /** The dialog's texts: "Windows" (its title), "Find:", "Activate", "Close window(s)", "OK",
     * "Copy Path"; its size at first (880 x 460) and smallest (560 x 260). */
    const char *EeUiWin_DialogTitle(void);
    const char *EeUiWin_FindText(void);
    const char *EeUiWin_ActivateText(void);
    const char *EeUiWin_CloseText(void);
    const char *EeUiWin_OkText(void);
    const char *EeUiWin_CopyPathText(void);
    void EeUiWin_DialogSize(int *w, int *h, int *min_w, int *min_h);

    /** @p w's file: its size and last change (Windows' GetFileAttributesExW in EeWin_Describe). */
    void EeUiWin_ReadFile(EeUiWinInfo *w);

    /** The folder holding @p path, without a trailing slash ("/" kept for the root); "" when
     * @p path has no folder (Windows' EeWin_DirOf). */
    void EeUiWin_DirOf(const char *path, char *out, size_t cap);

    /** "512 bytes", "843 KB", "12.4 MB", "1.25 GB" (Windows' EeWin_FormatSize); "2026-11-18 14:05"
     * in local time (EeWin_FormatTime). */
    void EeUiWin_FormatSize(int64_t bytes, char *out, size_t cap);
    void EeUiWin_FormatTime(int64_t t, char *out, size_t cap);

    /** The dialog's rows: the windows (most recently used first), those Find leaves, sorted. */
    typedef struct EeUiWinList EeUiWinList;
    EeUiWinList *EeUiWinList_New(void);
    void EeUiWinList_Free(EeUiWinList *l);

    /** The windows open now (copied; their files read first by the host: EeUiWin_ReadFile); Find
     * and the sort are kept. */
    void EeUiWinList_SetWindows(EeUiWinList *l, const EeUiWinInfo *wins, uint32_t n);

    /** 1 when @p handles (the windows open now, most recently used first) are the ones listed, in
     * that order: the dialog's once-a-second check, which reads no file (Windows'
     * EeWin_CollectHandles). */
    int EeUiWinList_Same(const EeUiWinList *l, void *const *handles, uint32_t n);

    /** Find: the rows whose name, folder or type holds @p text, ignoring case ("": all). */
    void EeUiWinList_SetFind(EeUiWinList *l, const char *text);

    /** A heading clicked: sorted by it, then the other way (Windows' LVN_COLUMNCLICK); the sort
     * column, or -1 in most-recently-used order. */
    void EeUiWinList_ClickHeading(EeUiWinList *l, int col);
    int EeUiWinList_SortColumn(const EeUiWinList *l, int *ascending);

    /** The rows shown, and every window listed. */
    uint32_t EeUiWinList_Rows(const EeUiWinList *l);
    uint32_t EeUiWinList_Count(const EeUiWinList *l);

    /** A shown row's cell (Windows' WinList_CellText), window, kind and file. */
    void EeUiWinList_Cell(const EeUiWinList *l, uint32_t row, int col, char *out, size_t cap);
    void *EeUiWinList_Handle(const EeUiWinList *l, uint32_t row);
    int EeUiWinList_Kind(const EeUiWinList *l, uint32_t row);
    const char *EeUiWinList_Path(const EeUiWinList *l, uint32_t row);

    /** The dialog's saved place, size and column widths (Windows' WindowListX... values; 0: not
     * saved). Save keeps the other settings. */
    typedef struct EeUiWinLayout
    {
        int x, y, w, h;
        int cols[EE_UI_WINLIST_COLUMNS];
    } EeUiWinLayout;
    void EeUiWin_LoadLayout(EeUiWinLayout *out);
    int EeUiWin_SaveLayout(const EeUiWinLayout *in);

    /** `--selftest-windows`: print the kinds, a short title, the menu's texts and state for a
     * made-up list, the close sets, the question, the arrangements, and the dialog's rows (Find,
     * sorts, cells, file facts) and layout. Returns 0. */
    int EeUiWin_SelfTest(void);

#ifdef __cplusplus
}
#endif

#endif /* EE_UI_WINDOWS_H */
