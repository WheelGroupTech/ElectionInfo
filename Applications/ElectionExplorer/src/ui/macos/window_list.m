/**
 * @file window_list.m
 * @brief The Mac's Windows... dialog and the listed windows, as Windows' (main.c, "Window list":
 *        EeWin_Collect, EeWin_CloseSet, WinList_*): the windows the Window menu and the dialog
 *        list (front to back, then the minimized ones), closing several (Windows' question
 *        first), and the dialog: Find, the list (Name, Path, Type, Size, Records, Modified,
 *        sorted by a heading click), Activate, Close window(s), OK, the right-click menu, its
 *        size, place and column widths kept for the next run. One at a time, closed with the
 *        window it was opened from. The rows come from ee_ui_windows.h. Compiled with ARC.
 */

#import "app_mac.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "ee_ui_windows.h"

#define WIN_MAX 256 /* (Windows' EE_WIN_MAX) */

static NSString *ns_utf8(const char *s)
{
    return [NSString stringWithUTF8String:s != NULL ? s : ""] ?: @"";
}

uint32_t ee_mac_collect_windows(EeUiWinInfo *out, NSMutableArray<NSWindow *> *handles)
{
    NSMutableArray<NSWindow *> *order = [NSMutableArray arrayWithArray:NSApp.orderedWindows];
    uint32_t n = 0;
    for (NSWindow *w in NSApp.windows)
    {
        if (w.miniaturized && ![order containsObject:w])
        {
            [order addObject:w]; /* (minimized windows sink to the end, as on Windows) */
        }
    }
    for (NSWindow *w in order)
    {
        id d = w.delegate;
        int kind;
        if (n >= WIN_MAX || !(w.visible || w.miniaturized) || ![d respondsToSelector:@selector(eeWinKind)])
        {
            continue;
        }
        kind = [d eeWinKind];
        if (kind < 0)
        {
            continue;
        }
        [handles addObject:w];
        EeUiWin_Set(&out[n], (__bridge void *)w, kind, w.title.UTF8String ?: "", [d eeWinPath].UTF8String ?: "",
                    [d eeWinRecords]);
        n++;
    }
    return n;
}

void ee_mac_close_windows(NSArray<NSWindow *> *wins, NSWindow *over)
{
    void (^close)(void) = ^{
      for (NSWindow *w in wins)
      {
          if ([NSApp.windows containsObject:w])
          {
              [w performClose:nil];
          }
      }
    };
    char text[200];
    const char *detail = NULL;
    NSAlert *a;
    if (wins.count == 0)
    {
        return;
    }
    if (wins.count == 1)
    {
        close();
        return;
    }
    EeUiWin_CloseQuestion((uint32_t)wins.count, text, sizeof(text), &detail);
    a = [[NSAlert alloc] init];
    a.messageText = ns_utf8(text);
    a.informativeText = ns_utf8(detail);
    [a addButtonWithTitle:@"Yes"]; /* (Windows' Yes and No; Yes first) */
    [a addButtonWithTitle:@"No"].keyEquivalent = @"\033";
    if (over != nil && over.attachedSheet == nil)
    {
        [a beginSheetModalForWindow:over
                  completionHandler:^(NSModalResponse r) {
                    if (r == NSAlertFirstButtonReturn)
                    {
                        dispatch_async(dispatch_get_main_queue(), close);
                    }
                  }];
    }
    else if ([a runModal] == NSAlertFirstButtonReturn)
    {
        close();
    }
}

/* ---- the dialog (Windows' WinListWndProc) ---- */

@interface EeWindowList () <NSTableViewDataSource, NSTableViewDelegate, NSWindowDelegate, NSMenuDelegate,
                            NSTextFieldDelegate>
@property(weak) NSWindow *opener;  /* the window Windows... was chosen in */
@property(strong) NSTextField *find;
@property(strong) NSTableView *table;
@property(strong) NSButton *activateButton;
@property(strong) NSButton *closeButton;
@property(strong) NSTimer *timer;
@property(assign) EeUiWinList *list;
@property(assign) EeUiWinLayout layout;
@property(strong) NSMutableArray<NSWindow *> *rowWindows; /* (keeps the listed windows' objects) */
@end

static EeWindowList *g_list; /* the open dialog, or nil */

@implementation EeWindowList

+ (EeWindowList *)current
{
    return g_list;
}

- (void)dealloc
{
    EeUiWinList_Free(_list);
}

/* the windows read again, the selection kept on the same windows (Windows' WinList_Refresh) */
- (void)refresh
{
    EeUiWinInfo *wins = (EeUiWinInfo *)calloc(WIN_MAX, sizeof(EeUiWinInfo));
    NSMutableArray<NSWindow *> *handles = [NSMutableArray array];
    NSMutableSet *keep = [NSMutableSet set];
    NSMutableIndexSet *again = [NSMutableIndexSet indexSet];
    uint32_t n = wins != NULL ? ee_mac_collect_windows(wins, handles) : 0, i;
    [self.table.selectedRowIndexes enumerateIndexesUsingBlock:^(NSUInteger r, BOOL *stop) {
      void *h = EeUiWinList_Handle(self.list, (uint32_t)r);
      if (h != NULL)
      {
          [keep addObject:[NSValue valueWithPointer:h]];
      }
    }];
    for (i = 0; i < n; i++)
    {
        EeUiWin_ReadFile(&wins[i]);
    }
    self.rowWindows = handles;
    EeUiWinList_SetWindows(self.list, wins, n);
    [self.table reloadData];
    for (i = 0; i < EeUiWinList_Rows(self.list); i++)
    {
        if ([keep containsObject:[NSValue valueWithPointer:EeUiWinList_Handle(self.list, i)]])
        {
            [again addIndex:i];
        }
    }
    [self.table selectRowIndexes:again byExtendingSelection:NO];
    [self showSortArrow];
    [self updateButtons];
    free(wins);
}

/* once a second: read again only when a window opened or closed (no file read otherwise) */
- (void)tick:(NSTimer *)t
{
    EeUiWinInfo *wins = (EeUiWinInfo *)calloc(WIN_MAX, sizeof(EeUiWinInfo));
    void **handles = (void **)calloc(WIN_MAX, sizeof(void *));
    NSMutableArray<NSWindow *> *objs = [NSMutableArray array];
    uint32_t n = wins != NULL && handles != NULL ? ee_mac_collect_windows(wins, objs) : 0, i;
    for (i = 0; i < n; i++)
    {
        handles[i] = wins[i].handle;
    }
    if (!EeUiWinList_Same(self.list, handles, n))
    {
        [self refresh];
    }
    free(handles);
    free(wins);
}

- (void)updateButtons
{
    NSUInteger n = self.table.numberOfSelectedRows;
    self.activateButton.enabled = n == 1;
    self.closeButton.enabled = n >= 1;
}

- (void)showSortArrow
{
    int asc = 1, col = EeUiWinList_SortColumn(self.list, &asc);
    for (NSTableColumn *c in self.table.tableColumns)
    {
        [self.table setIndicatorImage:nil inTableColumn:c];
    }
    if (col >= 0 && col < (int)self.table.tableColumns.count)
    {
        NSString *arrow = asc ? @"NSAscendingSortIndicator" : @"NSDescendingSortIndicator";
        [self.table setIndicatorImage:[NSImage imageNamed:arrow] inTableColumn:self.table.tableColumns[(NSUInteger)col]];
    }
}

- (NSArray<NSWindow *> *)selectedWindows
{
    NSMutableArray<NSWindow *> *out = [NSMutableArray array];
    [self.table.selectedRowIndexes enumerateIndexesUsingBlock:^(NSUInteger r, BOOL *stop) {
      NSWindow *w = (__bridge NSWindow *)EeUiWinList_Handle(self.list, (uint32_t)r);
      if (w != nil)
      {
          [out addObject:w];
      }
    }];
    return out;
}

/* ---- the table ---- */

- (NSInteger)numberOfRowsInTableView:(NSTableView *)tableView
{
    return (NSInteger)EeUiWinList_Rows(self.list);
}

- (id)tableView:(NSTableView *)tableView objectValueForTableColumn:(NSTableColumn *)column row:(NSInteger)row
{
    char text[1600];
    EeUiWinList_Cell(self.list, (uint32_t)row, column.identifier.intValue, text, sizeof(text));
    return ns_utf8(text);
}

- (BOOL)tableView:(NSTableView *)tableView shouldEditTableColumn:(NSTableColumn *)column row:(NSInteger)row
{
    return NO;
}

- (void)tableView:(NSTableView *)tableView didClickTableColumn:(NSTableColumn *)column
{
    NSArray<NSWindow *> *keep = [self selectedWindows];
    NSMutableIndexSet *again = [NSMutableIndexSet indexSet];
    uint32_t i;
    EeUiWinList_ClickHeading(self.list, column.identifier.intValue);
    [self.table reloadData];
    for (i = 0; i < EeUiWinList_Rows(self.list); i++)
    {
        if ([keep containsObject:(__bridge NSWindow *)EeUiWinList_Handle(self.list, i)])
        {
            [again addIndex:i];
        }
    }
    [self.table selectRowIndexes:again byExtendingSelection:NO];
    [self showSortArrow];
}

- (void)tableViewSelectionDidChange:(NSNotification *)note
{
    [self updateButtons];
}

- (void)controlTextDidChange:(NSNotification *)note
{
    EeUiWinList_SetFind(self.list, self.find.stringValue.UTF8String);
    [self.table reloadData];
    [self updateButtons];
}

/* ---- the actions (Windows' WinList_ActivateSelected, WinList_CloseSelected) ---- */

- (void)activateSelected:(id)sender
{
    NSArray<NSWindow *> *sel = [self selectedWindows];
    NSWindow *target;
    if (sel.count != 1)
    {
        return;
    }
    target = sel[0];
    [self.window close]; /* (the dialog first, as Windows destroys it) */
    if ([NSApp.windows containsObject:target])
    {
        if (target.miniaturized)
        {
            [target deminiaturize:nil];
        }
        [target makeKeyAndOrderFront:nil];
    }
}

/* close @p wins; the window the dialog was opened from last, and the dialog with it */
- (void)closeWindows:(NSArray<NSWindow *> *)wins
{
    NSMutableArray<NSWindow *> *order = [NSMutableArray array];
    NSWindow *opener = self.opener;
    BOOL has_opener = NO;
    for (NSWindow *w in wins)
    {
        if (w == opener)
        {
            has_opener = YES;
        }
        else
        {
            [order addObject:w];
        }
    }
    if (has_opener)
    {
        [order addObject:opener]; /* (its close closes the dialog: windowWillClose:) */
    }
    ee_mac_close_windows(order, self.window);
}

- (void)closeSelected:(id)sender
{
    NSArray<NSWindow *> *sel = [self selectedWindows];
    if (sel.count > 0)
    {
        [self closeWindows:sel];
    }
}

- (void)ok:(id)sender
{
    [self.window close];
}

/* Return: the one selected window, else just close (Windows' IDOK) */
- (void)enter:(id)sender
{
    if (self.table.numberOfSelectedRows == 1)
    {
        [self activateSelected:sender];
    }
    else
    {
        [self.window close];
    }
}

/* ---- the right-click menu (Windows' WinList_OnContextMenu) ---- */

- (void)menuNeedsUpdate:(NSMenu *)menu
{
    NSInteger row = self.table.clickedRow;
    NSMenuItem *item;
    char text[160];
    int kind = row >= 0 ? EeUiWinList_Kind(self.list, (uint32_t)row) : -1;
    NSUInteger sel;
    [menu removeAllItems];
    if (row >= 0 && ![self.table isRowSelected:row])
    {
        [self.table selectRowIndexes:[NSIndexSet indexSetWithIndex:(NSUInteger)row] byExtendingSelection:NO];
    }
    sel = (NSUInteger)self.table.numberOfSelectedRows;
    item = [menu addItemWithTitle:ns_utf8(EeUiWin_ActivateText()) action:@selector(activateSelected:)
                    keyEquivalent:@""];
    item.target = self;
    item.enabled = sel == 1;
    item = [menu addItemWithTitle:ns_utf8(EeUiWin_CloseText()) action:@selector(closeSelected:) keyEquivalent:@""];
    item.target = self;
    item.enabled = sel >= 1;
    [menu addItem:[NSMenuItem separatorItem]];
    EeUiWin_CloseTypeText(kind, text, sizeof(text));
    item = [menu addItemWithTitle:ns_utf8(text) action:@selector(closeAllOfType:) keyEquivalent:@""];
    item.target = self;
    item.tag = row;
    item.enabled = kind >= 0;
    item = [menu addItemWithTitle:ns_utf8(EeUiWin_CloseOthersText()) action:@selector(closeAllButThis:)
                    keyEquivalent:@""];
    item.target = self;
    item.tag = row;
    item.enabled = row >= 0 && EeUiWinList_Count(self.list) > 1;
    [menu addItem:[NSMenuItem separatorItem]];
    item = [menu addItemWithTitle:ns_utf8(EeUiWin_CopyPathText()) action:@selector(copyPath:) keyEquivalent:@""];
    item.target = self;
    item.tag = row;
    item.enabled = row >= 0 && EeUiWinList_Path(self.list, (uint32_t)row)[0] != '\0';
}

- (void)closeSet:(BOOL)ofType row:(NSInteger)row
{
    EeUiWinInfo *wins = (EeUiWinInfo *)calloc(WIN_MAX, sizeof(EeUiWinInfo));
    uint32_t *set = (uint32_t *)calloc(WIN_MAX, sizeof(uint32_t));
    NSMutableArray<NSWindow *> *handles = [NSMutableArray array], *chosen = [NSMutableArray array];
    uint32_t n = wins != NULL && set != NULL ? ee_mac_collect_windows(wins, handles) : 0, k, i;
    if (row < 0)
    {
        free(wins);
        free(set);
        return;
    }
    k = ofType ? EeUiWin_KindSet(wins, n, EeUiWinList_Kind(self.list, (uint32_t)row), set)
               : EeUiWin_OthersSet(wins, n, EeUiWinList_Handle(self.list, (uint32_t)row), set);
    for (i = 0; i < k; i++)
    {
        [chosen addObject:handles[set[i]]];
    }
    [self closeWindows:chosen];
    free(wins);
    free(set);
}

- (void)closeAllOfType:(NSMenuItem *)item
{
    [self closeSet:YES row:item.tag];
}

- (void)closeAllButThis:(NSMenuItem *)item
{
    [self closeSet:NO row:item.tag];
}

- (void)copyPath:(NSMenuItem *)item
{
    const char *path = item.tag >= 0 ? EeUiWinList_Path(self.list, (uint32_t)item.tag) : "";
    if (path[0] != '\0')
    {
        [NSPasteboard.generalPasteboard clearContents];
        [NSPasteboard.generalPasteboard setString:ns_utf8(path) forType:NSPasteboardTypeString];
    }
}

/* ---- the window ---- */

- (void)windowDidBecomeKey:(NSNotification *)note
{
    [self refresh]; /* (Windows' WM_ACTIVATE) */
}

/* its place, size and column widths kept for the next run (Windows' WinList_SaveLayout) */
- (void)windowWillClose:(NSNotification *)note
{
    EeUiWinLayout lay = self.layout;
    NSRect f = self.window.frame;
    NSUInteger c;
    [self.timer invalidate];
    [NSNotificationCenter.defaultCenter removeObserver:self];
    if (!self.window.miniaturized && !self.window.zoomed)
    {
        lay.x = (int)NSMinX(f);
        lay.y = (int)NSMinY(f);
        lay.w = (int)NSWidth(f);
        lay.h = (int)NSHeight(f);
        for (c = 0; c < self.table.tableColumns.count && c < EE_UI_WINLIST_COLUMNS; c++)
        {
            lay.cols[c] = (int)self.table.tableColumns[c].width;
        }
        EeUiWin_SaveLayout(&lay);
    }
    if (g_list == self)
    {
        dispatch_async(dispatch_get_main_queue(), ^{
          /* (kept until its window has finished closing) */
          if (g_list == self)
          {
              g_list = nil;
          }
        });
    }
}

/* the window it was opened from closed: it goes with it (Windows' owned window) */
- (void)openerWillClose:(NSNotification *)note
{
    [self.window close];
}

+ (EeWindowList *)showOver:(NSWindow *)opener
{
    EeWindowList *d;
    NSView *content;
    NSTextField *label;
    NSScrollView *scroll;
    NSButton *ok, *esc;
    EeUiWinLayout lay;
    NSRect frame;
    NSFont *font = [NSFont systemFontOfSize:NSFont.systemFontSize];
    CGFloat total = 0;
    int c, w, h, min_w, min_h;
    BOOL placed = NO;
    if (g_list != nil)
    {
        [g_list refresh];
        [g_list.window makeKeyAndOrderFront:nil];
        return g_list;
    }
    d = [[EeWindowList alloc] init];
    d.opener = opener;
    d.list = EeUiWinList_New();
    EeUiWin_LoadLayout(&lay);
    d.layout = lay;
    EeUiWin_DialogSize(&w, &h, &min_w, &min_h);
    d.table = [[NSTableView alloc] initWithFrame:NSZeroRect];
    d.table.dataSource = d;
    d.table.delegate = d;
    d.table.allowsMultipleSelection = YES;
    d.table.allowsColumnReordering = NO;
    d.table.usesAlternatingRowBackgroundColors = YES;
    d.table.columnAutoresizingStyle = NSTableViewNoColumnAutoresizing;
    d.table.gridStyleMask = NSTableViewSolidVerticalGridLineMask | NSTableViewSolidHorizontalGridLineMask;
    if (@available(macOS 11.0, *))
    {
        d.table.style = NSTableViewStylePlain;
    }
    d.table.target = d;
    d.table.doubleAction = @selector(activateSelected:);
    d.table.menu = [[NSMenu alloc] initWithTitle:@""];
    d.table.menu.delegate = d;
    d.table.menu.autoenablesItems = NO;
    for (c = 0; c < EE_UI_WINLIST_COLUMNS; c++)
    {
        NSTableColumn *col = [[NSTableColumn alloc] initWithIdentifier:[NSString stringWithFormat:@"%d", c]];
        NSTextFieldCell *cell = [[NSTextFieldCell alloc] initTextCell:@""];
        CGFloat need = [ns_utf8(EeUiWin_ColumnTitle(c)) sizeWithAttributes:@{NSFontAttributeName : col.headerCell.font}]
                           .width +
                       24;
        if (EeUiWin_ColumnFit(c) != NULL)
        {
            NSString *fit = ns_utf8(EeUiWin_ColumnFit(c));
            need = MAX(need, [fit sizeWithAttributes:@{NSFontAttributeName : font}].width + 12);
        }
        col.title = ns_utf8(EeUiWin_ColumnTitle(c));
        cell.font = font;
        cell.lineBreakMode = NSLineBreakByTruncatingTail;
        cell.alignment = EeUiWin_ColumnRight(c) ? NSTextAlignmentRight : NSTextAlignmentLeft;
        col.dataCell = cell;
        col.minWidth = 30;
        col.resizingMask = NSTableColumnUserResizingMask;
        /* (as saved, else Windows' width, wider when the heading or the widest text needs it) */
        col.width = lay.cols[c] > 0 ? lay.cols[c] : MAX(need, EeUiWin_ColumnWidth(c));
        total += col.width + d.table.intercellSpacing.width; /* (the table adds its spacing to each column) */
        [d.table addTableColumn:col];
    }
    frame = NSMakeRect(0, 0, lay.w > 0 ? lay.w : MAX(w, total + 40), lay.h > 0 ? lay.h : h); /* (+ margins, scroller) */
    d.window = [[NSWindow alloc] initWithContentRect:frame
                                           styleMask:NSWindowStyleMaskTitled | NSWindowStyleMaskClosable |
                                                     NSWindowStyleMaskResizable
                                             backing:NSBackingStoreBuffered
                                               defer:NO];
    d.window.title = ns_utf8(EeUiWin_DialogTitle());
    d.window.releasedWhenClosed = NO;
    d.window.tabbingMode = NSWindowTabbingModeDisallowed;
    d.window.delegate = d;
    d.window.contentMinSize = NSMakeSize(min_w, min_h);
    if (lay.w > 0 && lay.h > 0)
    {
        /* (the saved frame, while a screen still shows it) */
        NSRect saved = NSMakeRect(lay.x, lay.y, lay.w, lay.h);
        for (NSScreen *s in NSScreen.screens)
        {
            if (NSIntersectsRect(s.visibleFrame, saved))
            {
                [d.window setFrame:saved display:NO];
                placed = YES;
                break;
            }
        }
    }
    if (!placed && opener != nil)
    {
        NSRect pf = opener.frame, df = d.window.frame;
        [d.window setFrameOrigin:NSMakePoint(NSMidX(pf) - NSWidth(df) / 2, NSMidY(pf) - NSHeight(df) / 2)];
    }
    else if (!placed)
    {
        [d.window center];
    }
    content = d.window.contentView;
    label = [NSTextField labelWithString:ns_utf8(EeUiWin_FindText())];
    d.find = [NSTextField textFieldWithString:@""];
    d.find.delegate = d;
    scroll = [[NSScrollView alloc] initWithFrame:NSZeroRect];
    scroll.documentView = d.table;
    scroll.hasVerticalScroller = YES;
    scroll.hasHorizontalScroller = YES;
    scroll.borderType = NSBezelBorder;
    d.activateButton = [NSButton buttonWithTitle:ns_utf8(EeUiWin_ActivateText()) target:d
                                          action:@selector(activateSelected:)];
    d.closeButton = [NSButton buttonWithTitle:ns_utf8(EeUiWin_CloseText()) target:d action:@selector(closeSelected:)];
    ok = [NSButton buttonWithTitle:ns_utf8(EeUiWin_OkText()) target:d action:@selector(enter:)];
    ok.keyEquivalent = @"\r"; /* (Return: Windows' IDOK; Esc closes) */
    esc = [NSButton buttonWithTitle:@"" target:d action:@selector(ok:)];
    esc.keyEquivalent = @"\033";
    esc.bordered = NO;
    for (NSView *v in @[ label, d.find, scroll, d.activateButton, d.closeButton, ok ])
    {
        v.translatesAutoresizingMaskIntoConstraints = NO;
        [content addSubview:v];
    }
    esc.frame = NSZeroRect;
    [content addSubview:esc];
    [NSLayoutConstraint activateConstraints:@[
        [label.leadingAnchor constraintEqualToAnchor:content.leadingAnchor constant:10],
        [label.centerYAnchor constraintEqualToAnchor:d.find.centerYAnchor],
        [d.find.topAnchor constraintEqualToAnchor:content.topAnchor constant:10],
        [d.find.leadingAnchor constraintEqualToAnchor:label.trailingAnchor constant:8],
        [d.find.trailingAnchor constraintEqualToAnchor:content.trailingAnchor constant:-10],
        [scroll.topAnchor constraintEqualToAnchor:d.find.bottomAnchor constant:8],
        [scroll.leadingAnchor constraintEqualToAnchor:content.leadingAnchor constant:10],
        [scroll.trailingAnchor constraintEqualToAnchor:content.trailingAnchor constant:-10],
        [scroll.bottomAnchor constraintEqualToAnchor:ok.topAnchor constant:-8],
        [d.activateButton.leadingAnchor constraintEqualToAnchor:content.leadingAnchor constant:10],
        [d.activateButton.bottomAnchor constraintEqualToAnchor:content.bottomAnchor constant:-10],
        [d.activateButton.widthAnchor constraintGreaterThanOrEqualToConstant:96],
        [d.closeButton.leadingAnchor constraintEqualToAnchor:d.activateButton.trailingAnchor constant:8],
        [d.closeButton.bottomAnchor constraintEqualToAnchor:content.bottomAnchor constant:-10],
        [ok.trailingAnchor constraintEqualToAnchor:content.trailingAnchor constant:-10],
        [ok.bottomAnchor constraintEqualToAnchor:content.bottomAnchor constant:-10],
        [ok.widthAnchor constraintGreaterThanOrEqualToConstant:96],
    ]];
    if (opener != nil)
    {
        [NSNotificationCenter.defaultCenter addObserver:d
                                               selector:@selector(openerWillClose:)
                                                   name:NSWindowWillCloseNotification
                                                 object:opener];
    }
    g_list = d;
    [d refresh];
    d.timer = [NSTimer scheduledTimerWithTimeInterval:1.0 target:d selector:@selector(tick:) userInfo:nil repeats:YES];
    [d.window makeKeyAndOrderFront:nil];
    [d.window makeFirstResponder:d.table];
    return d;
}

- (void)printRows
{
    uint32_t r;
    int c;
    printf("window list: %u of %u rows\n", EeUiWinList_Rows(self.list), EeUiWinList_Count(self.list));
    for (r = 0; r < EeUiWinList_Rows(self.list); r++)
    {
        printf(" ");
        for (c = 0; c < EE_UI_WINLIST_COLUMNS; c++)
        {
            char text[1600];
            EeUiWinList_Cell(self.list, r, c, text, sizeof(text));
            printf(" %s |", text);
        }
        printf("\n");
    }
    fflush(stdout);
}

@end
