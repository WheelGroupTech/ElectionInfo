/**
 * @file cvr_window.m
 * @brief The CVR window in AppKit, as Windows' (main.c, "Cast Vote Record viewer window" and
 *        "CVR loading"): File > Open Cast Vote Records... loads one vendor's files (ES&S, Hart,
 *        Dominion) behind a progress sheet with the ballot records read and Cancel, and opens a
 *        window of its own: every column of the files, a heading click to sort (again to
 *        reverse), Copy (Cmd-C, or the right-click menu), Close, Filter... (Cmd-L; the shared
 *        Filter sheet, Windows' CVR rules) and Reset Filter, and Windows' status line. The
 *        loader's note (a scanned Hart PDF's OCR) follows in a message. The rows come from the
 *        engine through ee_ui_cvr.h (plain C). Compiled with ARC.
 */

#import "app_mac.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "ee_ui_cvr.h"

static NSString *ns_utf8(const char *s)
{
    return [NSString stringWithUTF8String:s != NULL ? s : ""] ?: @"";
}

@implementation EeCvrSnapshot
@end

@interface EeCvrWindow () <NSTableViewDataSource, NSTableViewDelegate, NSWindowDelegate, NSMenuDelegate,
                           NSMenuItemValidation, EeFilterHost>
@property(strong) NSTableView *table;
@property(strong) EeFilterSheet *filterSheet; /* the Filter sheet while it is open */
@property(strong) NSTextField *status;
@property(assign) EeUiCvr *cvr;
@property(strong) EeCvrSnapshot *snap; /* --snapshot (nil: none) */
@end

static NSMutableArray<EeCvrWindow *> *g_cvrs; /* every open CVR window */

@implementation EeCvrWindow

/* every column of the files at Windows' widths (a key column wider when its heading needs it; a
 * contest's long heading is cut short, as on Windows) */
- (void)buildColumns
{
    NSFont *font = [NSFont monospacedDigitSystemFontOfSize:NSFont.smallSystemFontSize weight:NSFontWeightRegular];
    uint32_t c, nc = EeUiCvr_Columns(self.cvr);
    for (c = 0; c < nc; c++)
    {
        NSTableColumn *col = [[NSTableColumn alloc] initWithIdentifier:[NSString stringWithFormat:@"%u", c]];
        NSTextFieldCell *cell = [[NSTextFieldCell alloc] initTextCell:@""];
        NSString *title = ns_utf8(EeUiCvr_ColumnTitle(self.cvr, c));
        CGFloat width = EeUiCvr_ColumnWidth(self.cvr, c);
        if (c < EeUiCvr_KeyColumns(self.cvr))
        {
            CGFloat need = [title sizeWithAttributes:@{NSFontAttributeName : col.headerCell.font}].width + 24;
            width = MAX(need, width);
        }
        col.title = title;
        col.headerToolTip = title; /* (a contest's whole name) */
        cell.font = font;
        cell.lineBreakMode = NSLineBreakByTruncatingTail;
        col.dataCell = cell;
        col.minWidth = 30;
        col.resizingMask = NSTableColumnUserResizingMask;
        col.width = width;
        [self.table addTableColumn:col];
    }
    self.table.rowHeight = font.boundingRectForFont.size.height + 3;
    [self.table reloadData];
    self.status.stringValue = ns_utf8(EeUiCvr_StatusText(self.cvr));
}

- (instancetype)initWithCvr:(EeUiCvr *)cvr snapshot:(EeCvrSnapshot *)snap
{
    NSScrollView *scroll;
    NSView *content;
    self = [super init];
    if (self == nil)
    {
        EeUiCvr_Free(cvr);
        return nil;
    }
    self.cvr = cvr;
    self.snap = snap;
    self.table = [[NSTableView alloc] initWithFrame:NSZeroRect];
    self.table.dataSource = self;
    self.table.delegate = self;
    self.table.allowsColumnReordering = NO;
    self.table.allowsColumnSelection = NO;
    self.table.allowsMultipleSelection = YES;
    self.table.usesAlternatingRowBackgroundColors = YES;
    self.table.columnAutoresizingStyle = NSTableViewNoColumnAutoresizing;
    self.table.gridStyleMask = NSTableViewSolidVerticalGridLineMask | NSTableViewSolidHorizontalGridLineMask;
    if (@available(macOS 11.0, *))
    {
        self.table.style = NSTableViewStylePlain;
    }
    self.table.menu = [[NSMenu alloc] initWithTitle:@""];
    self.table.menu.delegate = self;

    self.window = [[NSWindow alloc]
        initWithContentRect:NSMakeRect(0, 0, 900, 560) /* (Windows' size) */
                  styleMask:NSWindowStyleMaskTitled | NSWindowStyleMaskClosable | NSWindowStyleMaskMiniaturizable |
                            NSWindowStyleMaskResizable
                    backing:NSBackingStoreBuffered
                      defer:NO];
    self.window.title = ns_utf8(EeUiCvr_WindowTitle(cvr));
    self.window.delegate = self;
    self.window.releasedWhenClosed = NO;
    self.window.tabbingMode = NSWindowTabbingModeDisallowed;
    [self.window center];
    if (g_cvrs.count > 0)
    {
        NSRect last = g_cvrs.lastObject.window.frame;
        [self.window setFrameTopLeftPoint:NSMakePoint(NSMinX(last) + 24, NSMaxY(last) - 24)];
    }
    content = self.window.contentView;
    scroll = [[NSScrollView alloc] initWithFrame:NSZeroRect];
    scroll.documentView = self.table;
    scroll.hasVerticalScroller = YES;
    scroll.hasHorizontalScroller = YES;
    scroll.translatesAutoresizingMaskIntoConstraints = NO;
    self.status = [NSTextField labelWithString:@""];
    self.status.lineBreakMode = NSLineBreakByTruncatingTail;
    self.status.translatesAutoresizingMaskIntoConstraints = NO;
    [self.status setContentCompressionResistancePriority:NSLayoutPriorityDefaultLow
                                          forOrientation:NSLayoutConstraintOrientationHorizontal];
    [content addSubview:scroll];
    [content addSubview:self.status];
    [NSLayoutConstraint activateConstraints:@[
        [scroll.topAnchor constraintEqualToAnchor:content.topAnchor],
        [scroll.leadingAnchor constraintEqualToAnchor:content.leadingAnchor],
        [scroll.trailingAnchor constraintEqualToAnchor:content.trailingAnchor],
        [scroll.bottomAnchor constraintEqualToAnchor:self.status.topAnchor constant:-6],
        [self.status.leadingAnchor constraintEqualToAnchor:content.leadingAnchor constant:10],
        [self.status.trailingAnchor constraintLessThanOrEqualToAnchor:content.trailingAnchor constant:-10],
        [self.status.bottomAnchor constraintEqualToAnchor:content.bottomAnchor constant:-6],
    ]];
    [self buildColumns];
    if (g_cvrs == nil)
    {
        g_cvrs = [NSMutableArray array];
    }
    [g_cvrs addObject:self];
    [self.window makeKeyAndOrderFront:nil];
    [self.window makeFirstResponder:self.table];
    if (EeUiCvr_LoadNote(cvr) != NULL)
    {
        /* (e.g. the OCR summary of a scanned Hart PDF: what was repaired, what needs review) */
        if (snap != nil)
        {
            fprintf(stderr, "cvr note: %s\n", EeUiCvr_LoadNote(cvr));
        }
        else
        {
            NSAlert *a = [[NSAlert alloc] init];
            a.messageText = @"Cast Vote Records Loaded";
            a.informativeText = ns_utf8(EeUiCvr_LoadNote(cvr));
            [a beginSheetModalForWindow:self.window completionHandler:nil];
        }
    }
    if (snap != nil)
    {
        dispatch_after(dispatch_time(DISPATCH_TIME_NOW, 400 * NSEC_PER_MSEC), dispatch_get_main_queue(), ^{
          [self snapshotActions];
        });
    }
    return self;
}

- (void)dealloc
{
    EeUiCvr_Free(_cvr);
}

- (void)windowWillClose:(NSNotification *)note
{
    dispatch_async(dispatch_get_main_queue(), ^{
      /* (kept until its window has finished closing) */
      [g_cvrs removeObject:self];
    });
}

/* ---- the table: cells on demand, sorting by a heading ---- */

- (NSInteger)numberOfRowsInTableView:(NSTableView *)tableView
{
    return EeUiCvr_Rows(self.cvr);
}

- (id)tableView:(NSTableView *)tableView objectValueForTableColumn:(NSTableColumn *)column row:(NSInteger)row
{
    char cell[1024];
    return ns_utf8(
        EeUiCvr_Cell(self.cvr, (uint32_t)row, (uint32_t)column.identifier.integerValue, cell, sizeof(cell)));
}

- (BOOL)tableView:(NSTableView *)tableView shouldEditTableColumn:(NSTableColumn *)column row:(NSInteger)row
{
    return NO;
}

/* the heading's arrow where the rows are sorted (none in the files' order) */
- (void)showSortArrow
{
    int asc = 1, sorted = EeUiCvr_SortColumn(self.cvr, &asc);
    self.table.highlightedTableColumn = nil;
    for (NSTableColumn *col in self.table.tableColumns)
    {
        BOOL is = col.identifier.integerValue == sorted;
        [self.table
            setIndicatorImage:(is ? [NSImage imageNamed:asc ? @"NSAscendingSortIndicator" : @"NSDescendingSortIndicator"]
                                  : nil)
                inTableColumn:col];
        if (is)
        {
            self.table.highlightedTableColumn = col;
        }
    }
}

/* a heading click, as on Windows: the same column again turns the order around; a new one
 * sorts A to Z (sorted here, on the main thread) */
- (void)clickColumn:(uint32_t)column
{
    EeUiCvr_ClickHeading(self.cvr, column);
    [self showSortArrow];
    [self.table deselectAll:nil];
    [self.table reloadData];
    self.status.stringValue = ns_utf8(EeUiCvr_StatusText(self.cvr));
}

- (void)tableView:(NSTableView *)tableView didClickTableColumn:(NSTableColumn *)column
{
    [self clickColumn:(uint32_t)column.identifier.integerValue];
}

/* ---- commands ---- */

- (IBAction)copy:(id)sender
{
    NSMutableData *rows = [NSMutableData data];
    char *text;
    [self.table.selectedRowIndexes enumerateIndexesUsingBlock:^(NSUInteger i, BOOL *stop) {
      uint32_t r = (uint32_t)i;
      [rows appendBytes:&r length:sizeof(r)];
    }];
    if (rows.length == 0)
    {
        return;
    }
    text = EeUiCvr_CopyText(self.cvr, (const uint32_t *)rows.bytes, (uint32_t)(rows.length / sizeof(uint32_t)));
    if (text != NULL)
    {
        [NSPasteboard.generalPasteboard clearContents];
        [NSPasteboard.generalPasteboard setString:ns_utf8(text) forType:NSPasteboardTypeString];
        free(text);
    }
}

/* the right-click menu, as on Windows: Copy (the row clicked selected first; Export Selected...
 * comes with the export) */
- (void)menuNeedsUpdate:(NSMenu *)menu
{
    NSInteger row = self.table.clickedRow;
    [menu removeAllItems];
    if (row < 0)
    {
        return;
    }
    if (![self.table.selectedRowIndexes containsIndex:(NSUInteger)row])
    {
        [self.table selectRowIndexes:[NSIndexSet indexSetWithIndex:(NSUInteger)row] byExtendingSelection:NO];
    }
    [menu addItemWithTitle:@"Copy" action:@selector(copy:) keyEquivalent:@""].target = self;
}

- (BOOL)validateMenuItem:(NSMenuItem *)item
{
    if (item.action == @selector(copy:))
    {
        return self.table.numberOfSelectedRows > 0;
    }
    if (item.action == @selector(showFilter:) || item.action == @selector(resetFilter:))
    {
        return self.window.attachedSheet == nil; /* (Reset Filter never grayed, as on Windows) */
    }
    return YES;
}

/* ---- Filter (Windows' CVR Filter window: the shared Filter sheet) ---- */

/* the rules applied (OK, Apply, Reset Filter): the rows shown, in the sort order */
- (void)setRules:(const EeUiRule *)rules count:(NSUInteger)n
{
    if (!EeUiCvr_SetRules(self.cvr, rules, (uint32_t)n))
    {
        NSAlert *a = [[NSAlert alloc] init];
        a.messageText = @"Out of memory.";
        [a beginSheetModalForWindow:self.window completionHandler:nil];
    }
    [self.table deselectAll:nil];
    [self.table reloadData];
    self.status.stringValue = ns_utf8(EeUiCvr_StatusText(self.cvr));
}

/* Filter > Filter... (Cmd-L, as Ctrl+L on Windows): "Election Explorer CVR Filter" */
- (IBAction)showFilter:(id)sender
{
    uint32_t i, n = EeUiCvr_RuleCount(self.cvr);
    NSMutableData *rules = [NSMutableData dataWithLength:n * sizeof(EeUiRule)];
    if (self.filterSheet != nil || self.window.attachedSheet != nil || EeUiCvr_AllRows(self.cvr) == 0 ||
        EeUiCvr_Columns(self.cvr) == 0)
    {
        return;
    }
    for (i = 0; i < n; i++)
    {
        EeUiCvr_GetRule(self.cvr, i, (EeUiRule *)rules.mutableBytes + i);
    }
    self.filterSheet = [[EeFilterSheet alloc] initWithHost:self rules:(const EeUiRule *)rules.bytes count:n];
    [self.window beginSheet:self.filterSheet.sheet completionHandler:nil];
}

/* Filter > Reset Filter: every rule removed */
- (IBAction)resetFilter:(id)sender
{
    [self setRules:NULL count:0];
}

- (NSString *)filterTitle
{
    return @"Election Explorer CVR Filter";
}

- (NSString *)filterPrompt
{
    return @"Display ballot records matching these conditions:";
}

- (uint32_t)filterColumnCount
{
    return EeUiCvr_Columns(self.cvr);
}

- (const char *)filterColumnTitle:(uint32_t)column
{
    return EeUiCvr_ColumnTitle(self.cvr, column);
}

- (unsigned)filterRelations:(uint32_t)column
{
    return (1u << EE_UI_REL_IS) | (1u << EE_UI_REL_IS_NOT); /* (Windows' CVR filter) */
}

/* the column's values to choose from, or nil to type one (a column of whole numbers) */
- (NSArray<NSString *> *)filterValues:(uint32_t)column
{
    uint32_t i, n = 0;
    char **vals = EeUiCvr_FilterValues(self.cvr, column, &n);
    NSMutableArray<NSString *> *out;
    if (vals == NULL)
    {
        return nil;
    }
    out = [NSMutableArray arrayWithCapacity:n];
    for (i = 0; i < n; i++)
    {
        [out addObject:ns_utf8(vals[i])];
    }
    EeUiCvr_FreeValues(vals, n);
    return out;
}

- (BOOL)filterRule:(const EeUiRule *)rule isValid:(char *)why cap:(size_t)cap
{
    return EeUiCvr_RuleIsValid(rule, why, cap) != 0;
}

- (void)applyFilterRules:(const EeUiRule *)rules count:(NSUInteger)n
{
    [self setRules:rules count:n];
}

- (void)filterFileName:(char *)out cap:(size_t)cap
{
    EeUiCvr_FilterFileName(self.cvr, out, cap);
}

- (int)saveFilterTo:(const char *)path
              rules:(const EeUiRule *)rules
              count:(uint32_t)n
              delim:(char)delim
              error:(char *)err
                cap:(size_t)cap
{
    return EeUiCvr_SaveFilter(self.cvr, path, rules, n, delim, err, cap);
}

- (int)loadFilterFrom:(const char *)path
                rules:(EeUiRule **)rules
                count:(uint32_t *)n
              message:(char *)msg
                  cap:(size_t)msgcap
               detail:(char *)detail
                  cap:(size_t)detailcap
{
    return EeUiCvr_LoadFilter(self.cvr, path, rules, n, msg, msgcap, detail, detailcap);
}

- (void)filterSheetClosed
{
    self.filterSheet = nil;
}

/* ---- --snapshot ---- */

- (void)snapshotActions
{
    EeCvrSnapshot *s = self.snap;
    if (s.sort >= 0 && (uint32_t)s.sort < EeUiCvr_Columns(self.cvr))
    {
        int asc = 1, k;
        for (k = 0; k < 2; k++)
        {
            /* (a heading click; a second when the first sorted the other way) */
            [self clickColumn:(uint32_t)s.sort];
            if (EeUiCvr_SortColumn(self.cvr, &asc) == s.sort && (asc != 0) == s.ascending)
            {
                break;
            }
        }
    }
    if (s.rules.count > 0)
    {
        /* --include / --exclude <column>=<value>: rules "is", as the Filter sheet's OK applies
         * them */
        NSMutableData *rules = [NSMutableData data];
        for (NSString *q in s.rules)
        {
            NSRange eq = [q rangeOfString:@"="];
            EeUiRule r;
            if (eq.location == NSNotFound)
            {
                continue;
            }
            memset(&r, 0, sizeof(r));
            r.column = (uint32_t)[q substringWithRange:NSMakeRange(1, eq.location - 1)].intValue;
            r.relation = EE_UI_REL_IS;
            r.exclude = [q hasPrefix:@"-"];
            r.enabled = 1;
            strncpy(r.value, [q substringFromIndex:eq.location + 1].UTF8String ?: "", sizeof(r.value) - 1);
            [rules appendBytes:&r length:sizeof(r)];
        }
        [self setRules:(const EeUiRule *)rules.bytes count:rules.length / sizeof(EeUiRule)];
    }
    if (s.filterWindow || s.loadFilter != nil || s.exportFilter != nil)
    {
        [self showFilter:nil];
        if (s.loadFilter != nil)
        {
            [self.filterSheet loadFilterFrom:s.loadFilter];
        }
        if (s.exportFilter != nil)
        {
            [self.filterSheet exportFilterTo:s.exportFilter type:0];
        }
    }
    dispatch_after(dispatch_time(DISPATCH_TIME_NOW, 500 * NSEC_PER_MSEC), dispatch_get_main_queue(), ^{
      NSWindow *target = self.filterSheet != nil ? self.filterSheet.sheet : self.window;
      NSView *v = target.contentView.superview ?: target.contentView;
      NSBitmapImageRep *rep = [v bitmapImageRepForCachingDisplayInRect:v.bounds];
      [v cacheDisplayInRect:v.bounds toBitmapImageRep:rep];
      [[rep representationUsingType:NSBitmapImageFileTypePNG properties:@{}] writeToFile:s.png atomically:YES];
      if (self.filterSheet != nil)
      {
          [self.filterSheet close]; /* (terminate: does nothing while a sheet is open) */
      }
      if (self.window.attachedSheet != nil)
      {
          [self.window endSheet:self.window.attachedSheet];
      }
      [NSApp terminate:nil];
    });
}

/* ---- loading (a background queue behind Windows' progress window, as a sheet) ---- */

typedef struct CvrLoadCx
{
    volatile int32_t cancel;
    volatile int percent; /* last shown */
    volatile int mode;
    volatile unsigned count;
    void *bar;   /* (__bridge) NSProgressIndicator */
    void *alert; /* (__bridge) NSAlert: its informative text is the records read */
} CvrLoadCx;

static int on_progress(void *user, unsigned percent, int mode, unsigned n, unsigned total)
{
    CvrLoadCx *cx = (CvrLoadCx *)user;
    /* (on the main thread when the bar or the words change; the count at most each 1,000) */
    if ((int)percent != cx->percent || mode != cx->mode || n / 1000 != cx->count / 1000 ||
        mode == EE_UI_CVR_OCR)
    {
        NSProgressIndicator *bar = (__bridge NSProgressIndicator *)cx->bar;
        NSAlert *a = (__bridge NSAlert *)cx->alert;
        char text[96];
        NSString *words;
        cx->percent = (int)percent;
        cx->mode = mode;
        cx->count = n;
        EeUiCvr_ProgressText(mode, n, total, text, sizeof(text));
        words = ns_utf8(text);
        dispatch_async(dispatch_get_main_queue(), ^{
          bar.doubleValue = percent;
          a.informativeText = words;
        });
    }
    return cx->cancel == 0;
}

+ (void)openPaths:(NSArray<NSString *> *)paths over:(NSWindow *)parent snapshot:(EeCvrSnapshot *)snap
{
    NSAlert *a;
    NSProgressIndicator *bar;
    CvrLoadCx *cx;
    NSMutableArray<NSString *> *copies = [NSMutableArray arrayWithArray:paths];
    CFAbsoluteTime started = CFAbsoluteTimeGetCurrent();
    if (paths.count == 0 || (cx = (CvrLoadCx *)calloc(1, sizeof(CvrLoadCx))) == NULL)
    {
        return;
    }
    /* Windows' "Loading Cast Vote Records": the words, the records read, a bar and Cancel */
    a = [[NSAlert alloc] init];
    a.messageText = @"Loading Cast Vote Records…";
    a.informativeText = @"0 ballot records";
    bar = [[NSProgressIndicator alloc] initWithFrame:NSMakeRect(0, 0, 300, 20)];
    bar.indeterminate = NO;
    bar.minValue = 0;
    bar.maxValue = 100;
    bar.style = NSProgressIndicatorStyleBar;
    a.accessoryView = bar;
    [a addButtonWithTitle:@"Cancel"];
    cx->percent = -1;
    cx->mode = EE_UI_CVR_LOADING;
    cx->bar = (__bridge void *)bar;
    cx->alert = (__bridge void *)a;
    if (parent != nil && parent.visible)
    {
        [a beginSheetModalForWindow:parent
                  completionHandler:^(NSModalResponse r) {
                    if (r == NSAlertFirstButtonReturn)
                    {
                        cx->cancel = 1; /* (Cancel: the load stops; nothing opens) */
                    }
                  }];
    }
    dispatch_async(dispatch_get_global_queue(QOS_CLASS_USER_INITIATED, 0), ^{
      const char **utf8 = (const char **)calloc(copies.count, sizeof(char *));
      EeUiCvr *out = NULL;
      uint32_t i;
      char err[600];
      int st = EE_UI_CVR_ERROR;
      NSString *errText;
      if (utf8 != NULL)
      {
          for (i = 0; i < copies.count; i++)
          {
              utf8[i] = copies[i].fileSystemRepresentation;
          }
          st = EeUiCvr_Load(utf8, (uint32_t)copies.count, on_progress, cx, &cx->cancel, &out, err, sizeof(err));
          free(utf8);
      }
      else
      {
          snprintf(err, sizeof(err), "Out of memory.");
      }
      errText = ns_utf8(err); /* (a block cannot use the array) */
      fprintf(stderr, "cvr: %u files, %u ballot records in %.2f s\n", (unsigned)copies.count, EeUiCvr_Rows(out),
              CFAbsoluteTimeGetCurrent() - started);
      dispatch_async(dispatch_get_main_queue(), ^{
        if (parent != nil && parent.attachedSheet == a.window)
        {
            [parent endSheet:a.window returnCode:NSModalResponseStop];
        }
        free(cx);
        if (st == EE_UI_CVR_OK)
        {
            (void)[[EeCvrWindow alloc] initWithCvr:out snapshot:snap];
        }
        else
        {
            if (st == EE_UI_CVR_ERROR)
            {
                fprintf(stderr, "cvr: %s\n", errText.UTF8String);
            }
            if (snap != nil)
            {
                [NSApp terminate:nil];
            }
            else if (st == EE_UI_CVR_ERROR)
            {
                NSAlert *e = [[NSAlert alloc] init];
                e.messageText = errText;
                if (parent != nil && parent.visible)
                {
                    [e beginSheetModalForWindow:parent completionHandler:nil];
                }
                else
                {
                    [e runModal];
                }
            }
        }
      });
    });
}

+ (void)chooseOver:(NSWindow *)parent
{
    NSOpenPanel *panel = [NSOpenPanel openPanel];
    void (^chosen)(NSModalResponse) = ^(NSModalResponse r) {
      NSMutableArray<NSString *> *paths = [NSMutableArray array];
      if (r != NSModalResponseOK)
      {
          return;
      }
      for (NSURL *u in panel.URLs)
      {
          [paths addObject:u.path];
      }
      /* (after the panel's sheet has gone: the progress sheet takes its place) */
      dispatch_async(dispatch_get_main_queue(), ^{
        [EeCvrWindow openPaths:paths over:parent snapshot:nil];
      });
    };
    panel.allowsMultipleSelection = YES;
    panel.message = @"Choose Cast Vote Records: ES&S (XLSX, CSV, TSV, TXT), Hart (ZIP, PDF) or Dominion (ZIP).";
    if (parent != nil && parent.visible && parent.attachedSheet == nil)
    {
        [panel beginSheetModalForWindow:parent completionHandler:chosen];
    }
    else
    {
        chosen([panel runModal]);
    }
}

@end
