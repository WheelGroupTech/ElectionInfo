/**
 * @file cvr_window.m
 * @brief The CVR window in AppKit, as Windows' (main.c, "Cast Vote Record viewer window" and
 *        "CVR loading"): File > Open Cast Vote Records... loads one vendor's files (ES&S, Hart,
 *        Dominion) behind a progress sheet with the ballot records read and Cancel, and opens a
 *        window of its own: every column of the files, a heading click to sort (again to
 *        reverse), Copy (Cmd-C, or the right-click menu), Close, File > Export Cast Vote
 *        Records... and the right-click Export Selected... (CSV or TSV), Filter... (Cmd-L; the shared
 *        Filter sheet, Windows' CVR rules) and Reset Filter, Reports (Tabulate All / Filtered
 *        CVR Votes, Tabulate (Filtered) Ranked-Choice Contests, the Batch, Precinct, Ballot Style, Polling Place, Device Serial and Voting
 *        Type reports with Include / Exclude; each with Export Selected... / Export All...),
 *        Compare > Compare with <a results window> (results_window.m's Compare window, the
 *        filter's ballots or all of them), Settings (Windows' CVR Report Options), and
 *        Windows' status line. The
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

/* --export's field separator: tabs for a .tsv, else commas */
static char snapshot_delim(NSString *path)
{
    return [path.pathExtension caseInsensitiveCompare:@"tsv"] == NSOrderedSame ? '\t' : ',';
}

@implementation EeCvrSnapshot
@end

@class EeCvrOptionsSheet;

@interface EeCvrWindow () <NSTableViewDataSource, NSTableViewDelegate, NSWindowDelegate, NSMenuDelegate,
                           NSMenuItemValidation, EeFilterHost>
@property(strong) NSTableView *table;
@property(strong) EeFilterSheet *filterSheet; /* the Filter sheet while it is open */
@property(strong) EeCvrReportWindow *tab;      /* the tabulation window while it is open */
@property(strong) EeCvrReportWindow *rcv;      /* the ranked-choice rounds' window */
@property(strong) NSMutableArray *values;      /* the value reports' windows (NSNull: none) */
@property(strong) EeCvrOptionsSheet *optionsSheet; /* the Settings sheet while it is open */
@property(assign) BOOL optsSet; /* --merge-writeins / --party-first: opts, not the saved ones */
@property(assign) EeUiCvrOptions opts;
- (void)reportClosed:(EeCvrReportWindow *)report;
- (void)filterReport:(const EeUiCvrReport *)rep rows:(const uint32_t *)rows count:(uint32_t)n exclude:(BOOL)exclude;
- (void)setOptions:(EeUiCvrOptions)o save:(BOOL)save;
@property(strong) NSTextField *status;
@property(assign) EeUiCvr *cvr;
@property(strong) EeCvrSnapshot *snap; /* --snapshot (nil: none) */
@end

static NSMutableArray<EeCvrWindow *> *g_cvrs; /* every open CVR window */

/* -------------------------------------------------------------------------- */
/* Reports (Windows' Tabulate All / Filtered CVR Votes and value reports: a   */
/* window each, closed with the CVR window)                                   */
/* -------------------------------------------------------------------------- */

@interface EeCvrReportWindow () <NSTableViewDataSource, NSTableViewDelegate, NSWindowDelegate, NSMenuDelegate,
                                 NSMenuItemValidation>
@property(weak) EeCvrWindow *owner;
@property(assign) EeUiCvrReport *rep;
@property(strong) NSTableView *table;
@property(strong) NSTextField *status;
@end

@implementation EeCvrReportWindow

/* the Window menu's facts (Windows' EeWin_Describe) */
- (int)eeWinKind
{
    return EE_UI_WIN_REPORT;
}

- (NSString *)eeWinPath
{
    return self.owner != nil ? ns_utf8(EeUiCvr_Path(self.owner.cvr)) : nil;
}

- (long long)eeWinRecords
{
    return self.rep != NULL ? (long long)EeUiCvrReport_Rows(self.rep) : -1;
}

/* a report's window, taking @p rep over (Windows' size, below and right of the CVR window's
 * corner, not kept above it) */
- (instancetype)initWithOwner:(EeCvrWindow *)owner report:(EeUiCvrReport *)rep
{
    NSScrollView *scroll;
    NSView *content;
    NSRect frame;
    self = [super init];
    if (self == nil)
    {
        EeUiCvrReport_Free(rep);
        return nil;
    }
    self.owner = owner;
    self.rep = rep;
    self.table = [[NSTableView alloc] initWithFrame:NSZeroRect];
    self.table.dataSource = self;
    self.table.delegate = self;
    self.table.allowsColumnReordering = NO;
    self.table.allowsColumnSelection = NO;
    self.table.allowsMultipleSelection = YES;
    self.table.usesAlternatingRowBackgroundColors = YES;
    /* (Windows' columns fit the window: the first takes what is left; the rounds scroll sideways) */
    self.table.columnAutoresizingStyle = EeUiCvrReport_Kind(rep) == EE_UI_CVRREP_RCV
                                             ? NSTableViewNoColumnAutoresizing
                                             : NSTableViewFirstColumnOnlyAutoresizingStyle;
    self.table.gridStyleMask = NSTableViewSolidVerticalGridLineMask | NSTableViewSolidHorizontalGridLineMask;
    if (@available(macOS 11.0, *))
    {
        self.table.style = NSTableViewStylePlain;
    }
    self.table.menu = [[NSMenu alloc] initWithTitle:@""];
    self.table.menu.delegate = self;
    self.window = [[NSWindow alloc]
        initWithContentRect:NSMakeRect(0, 0, EeUiCvrReport_WindowWidth(rep), 600) /* (Windows' size) */
                  styleMask:NSWindowStyleMaskTitled | NSWindowStyleMaskClosable | NSWindowStyleMaskMiniaturizable |
                            NSWindowStyleMaskResizable
                    backing:NSBackingStoreBuffered
                      defer:NO];
    self.window.delegate = self;
    self.window.releasedWhenClosed = NO;
    self.window.tabbingMode = NSWindowTabbingModeDisallowed;
    frame = owner.window.frame;
    [self.window setFrameTopLeftPoint:NSMakePoint(NSMinX(frame) + 48, NSMaxY(frame) - 48)];
    content = self.window.contentView;
    scroll = [[NSScrollView alloc] initWithFrame:NSZeroRect];
    scroll.documentView = self.table;
    scroll.hasVerticalScroller = YES;
    scroll.hasHorizontalScroller = EeUiCvrReport_Kind(rep) == EE_UI_CVRREP_RCV;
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
    [self rebuild];
    [self.window makeKeyAndOrderFront:nil];
    [self.window makeFirstResponder:self.table];
    return self;
}

- (void)dealloc
{
    EeUiCvrReport_Free(_rep);
}

- (void)close
{
    [self.window close]; /* (windowWillClose: tells the owner) */
}

- (void)windowWillClose:(NSNotification *)note
{
    EeCvrWindow *owner = self.owner;
    dispatch_async(dispatch_get_main_queue(), ^{
      /* (kept until its window has finished closing) */
      [owner reportClosed:self];
    });
}

/* @p rep in place of the report shown (a tabulation made again) */
- (void)replaceReport:(EeUiCvrReport *)rep
{
    EeUiCvrReport_Free(self.rep);
    self.rep = rep;
    [self rebuild];
}

/* the report's columns at Windows' widths (wider when a heading needs it), its rows, arrow,
 * title and status line */
- (void)rebuild
{
    NSFont *font = [NSFont monospacedDigitSystemFontOfSize:NSFont.smallSystemFontSize weight:NSFontWeightRegular];
    int c, nc = EeUiCvrReport_Columns(self.rep);
    while (self.table.tableColumns.count > 0)
    {
        [self.table removeTableColumn:self.table.tableColumns.lastObject];
    }
    for (c = 0; c < nc; c++)
    {
        NSTableColumn *col = [[NSTableColumn alloc] initWithIdentifier:[NSString stringWithFormat:@"%d", c]];
        NSTextFieldCell *cell = [[NSTextFieldCell alloc] initTextCell:@""];
        NSString *title = ns_utf8(EeUiCvrReport_ColumnTitle(self.rep, c));
        CGFloat need = [title sizeWithAttributes:@{NSFontAttributeName : col.headerCell.font}].width + 24;
        col.title = title;
        cell.font = font;
        cell.lineBreakMode = NSLineBreakByTruncatingTail;
        cell.alignment = EeUiCvrReport_ColumnNumeric(self.rep, c) ? NSTextAlignmentRight : NSTextAlignmentLeft;
        col.dataCell = cell;
        col.minWidth = 30;
        col.resizingMask = c == 0 ? (NSTableColumnAutoresizingMask | NSTableColumnUserResizingMask)
                                  : NSTableColumnUserResizingMask;
        if (EeUiCvrReport_ColumnFit(self.rep, c) != NULL)
        {
            /* (the widest text the column shows, in the table's font) */
            NSString *fit = ns_utf8(EeUiCvrReport_ColumnFit(self.rep, c));
            need = MAX(need, [fit sizeWithAttributes:@{NSFontAttributeName : font}].width + 12);
        }
        col.width = MAX(need, EeUiCvrReport_ColumnWidth(self.rep, c));
        [self.table addTableColumn:col];
    }
    self.table.rowHeight = font.boundingRectForFont.size.height + 3;
    self.window.title = ns_utf8(EeUiCvrReport_Title(self.rep));
    [self.table deselectAll:nil];
    [self showSortArrow];
    [self.table reloadData];
    self.status.stringValue = ns_utf8(EeUiCvrReport_StatusText(self.rep));
}

- (void)showSortArrow
{
    int asc = 1, sorted = EeUiCvrReport_SortColumn(self.rep, &asc);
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

- (NSInteger)numberOfRowsInTableView:(NSTableView *)tableView
{
    return EeUiCvrReport_Rows(self.rep);
}

- (id)tableView:(NSTableView *)tableView objectValueForTableColumn:(NSTableColumn *)column row:(NSInteger)row
{
    char cell[1024];
    return ns_utf8(
        EeUiCvrReport_Cell(self.rep, (uint32_t)row, (int)column.identifier.integerValue, cell, sizeof(cell)));
}

- (BOOL)tableView:(NSTableView *)tableView shouldEditTableColumn:(NSTableColumn *)column row:(NSInteger)row
{
    return NO;
}

/* a value report's heading click, as on Windows: again turns it around, a new column A to Z (a
 * tabulation keeps the contests' order) */
- (void)clickColumn:(int)column
{
    if (!EeUiCvrReport_Sortable(self.rep))
    {
        return;
    }
    EeUiCvrReport_ClickHeading(self.rep, column);
    [self showSortArrow];
    [self.table deselectAll:nil];
    [self.table reloadData];
}

- (void)tableView:(NSTableView *)tableView didClickTableColumn:(NSTableColumn *)column
{
    [self clickColumn:(int)column.identifier.integerValue];
}

- (NSMutableData *)selectedRows
{
    NSMutableData *rows = [NSMutableData data];
    [self.table.selectedRowIndexes enumerateIndexesUsingBlock:^(NSUInteger i, BOOL *stop) {
      uint32_t r = (uint32_t)i;
      [rows appendBytes:&r length:sizeof(r)];
    }];
    return rows;
}

/* Copy (Cmd-C or the right-click menu): the selected rows, every column, tab-separated */
- (IBAction)copy:(id)sender
{
    NSMutableData *rows = [self selectedRows];
    char *text;
    if (rows.length == 0)
    {
        return;
    }
    text = EeUiCvrReport_CopyText(self.rep, (const uint32_t *)rows.bytes, (uint32_t)(rows.length / sizeof(uint32_t)));
    if (text != NULL)
    {
        [NSPasteboard.generalPasteboard clearContents];
        [NSPasteboard.generalPasteboard setString:ns_utf8(text) forType:NSPasteboardTypeString];
        free(text);
    }
}

/* Include / Exclude: "<column> is <value>" for each selected row, in the CVR window's filter */
- (void)filterSelected:(BOOL)exclude
{
    NSMutableData *rows = [self selectedRows];
    if (self.owner == nil || rows.length == 0)
    {
        return;
    }
    [self.owner filterReport:self.rep
                        rows:(const uint32_t *)rows.bytes
                       count:(uint32_t)(rows.length / sizeof(uint32_t))
                     exclude:exclude];
}

- (void)includeSelected:(id)sender
{
    [self filterSelected:NO];
}

- (void)excludeSelected:(id)sender
{
    [self filterSelected:YES];
}

- (void)alert:(NSString *)message
{
    NSAlert *a = [[NSAlert alloc] init];
    a.messageText = message;
    [a beginSheetModalForWindow:self.window completionHandler:nil];
}

/* Export Selected... (@p rows) or Export All... (nil) to @p path (Windows' App_ExportCvrTabReport,
 * App_ExportCvrValueReport, App_ExportCvrRcvReport) */
- (BOOL)exportTo:(NSString *)path rows:(NSData *)rows delim:(char)delim
{
    char err[256];
    long wrote = EeUiCvrReport_Export(self.rep, path.fileSystemRepresentation,
                                      rows != nil ? (const uint32_t *)rows.bytes : NULL,
                                      (uint32_t)(rows.length / sizeof(uint32_t)), delim, err, sizeof(err));
    if (wrote < 0)
    {
        fprintf(stderr, "report export: %s\n", err);
        [self alert:ns_utf8(err)];
        return NO;
    }
    fprintf(stderr, "exported %ld report rows\n", wrote);
    return YES;
}

/* a save sheet with the file type (UTF-8 CSV or TSV) and Windows' suggested name */
- (void)exportRows:(BOOL)selection
{
    NSSavePanel *panel;
    NSView *extra;
    NSPopUpButton *type;
    NSMutableData *rows = nil;
    char name[512];
    if (EeUiCvrReport_Rows(self.rep) == 0 || self.window.attachedSheet != nil)
    {
        return;
    }
    if (selection)
    {
        rows = [self selectedRows];
        if (rows.length == 0)
        {
            return;
        }
    }
    panel = [NSSavePanel savePanel];
    panel.title = @"Export";
    EeUiCvrReport_ExportName(self.rep, selection, name, sizeof(name));
    panel.nameFieldStringValue = ns_utf8(name);
    extra = [[NSView alloc] initWithFrame:NSMakeRect(0, 0, 420, 36)];
    type = export_type_popup(extra, self);
    panel.accessoryView = extra;
    [panel beginSheetModalForWindow:self.window
                  completionHandler:^(NSModalResponse r) {
                    NSString *path = panel.URL.path;
                    char delim;
                    if (r != NSModalResponseOK || path == nil)
                    {
                        return;
                    }
                    delim = export_delim(&path, type.indexOfSelectedItem);
                    dispatch_async(dispatch_get_main_queue(), ^{
                      /* (after the panel has gone, so a message can take its place) */
                      [self exportTo:path rows:rows delim:delim];
                    });
                  }];
}

- (void)exportTypeChanged:(NSPopUpButton *)type
{
    export_type_changed(type);
}

- (IBAction)exportSelected:(id)sender
{
    [self exportRows:YES];
}

- (IBAction)exportAll:(id)sender
{
    [self exportRows:NO];
}

/* the right-click menu, as on Windows: Copy; a value report's Include / Exclude "<value>";
 * Export Selected..., Export All... (the row clicked selected first) */
- (void)menuNeedsUpdate:(NSMenu *)menu
{
    NSInteger row = self.table.clickedRow;
    char text[256];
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
    if (EeUiCvrReport_Sortable(self.rep))
    {
        [menu addItem:[NSMenuItem separatorItem]];
        EeUiCvrReport_MenuText(self.rep, (uint32_t)row, 0, text, sizeof(text));
        [menu addItemWithTitle:ns_utf8(text) action:@selector(includeSelected:) keyEquivalent:@""].target = self;
        EeUiCvrReport_MenuText(self.rep, (uint32_t)row, 1, text, sizeof(text));
        [menu addItemWithTitle:ns_utf8(text) action:@selector(excludeSelected:) keyEquivalent:@""].target = self;
    }
    [menu addItem:[NSMenuItem separatorItem]];
    [menu addItemWithTitle:@"Export Selected…" action:@selector(exportSelected:) keyEquivalent:@""].target = self;
    [menu addItemWithTitle:@"Export All…" action:@selector(exportAll:) keyEquivalent:@""].target = self;
}

- (BOOL)validateMenuItem:(NSMenuItem *)item
{
    if (item.action == @selector(copy:) || item.action == @selector(includeSelected:) ||
        item.action == @selector(excludeSelected:))
    {
        return self.table.numberOfSelectedRows > 0 && (item.action == @selector(copy:) || self.owner != nil);
    }
    if (item.action == @selector(exportSelected:))
    {
        return self.table.numberOfSelectedRows > 0;
    }
    return YES;
}

@end

/* Edit > Options... (the Settings item, Cmd-,): Windows' "CVR Report Options" */
@interface EeCvrOptionsSheet : NSObject
@property(weak) EeCvrWindow *owner;
@property(strong) NSWindow *sheet;
@property(strong) NSButton *merge;
@property(strong) NSButton *rep;
@property(strong) NSButton *dem;
@end

@implementation EeCvrOptionsSheet

- (instancetype)initWithOwner:(EeCvrWindow *)owner options:(EeUiCvrOptions)o
{
    NSView *v;
    NSTextField *party;
    NSButton *ok, *cancel;
    self = [super init];
    if (self == nil)
    {
        return nil;
    }
    self.owner = owner;
    self.sheet = [[NSWindow alloc] initWithContentRect:NSMakeRect(0, 0, 340, 150)
                                             styleMask:NSWindowStyleMaskTitled
                                               backing:NSBackingStoreBuffered
                                                 defer:NO];
    self.sheet.title = @"CVR Report Options";
    v = self.sheet.contentView;
    self.merge = [NSButton checkboxWithTitle:@"Merge image and text write-ins" target:nil action:nil];
    self.merge.state = o.merge_writeins ? NSControlStateValueOn : NSControlStateValueOff;
    party = [NSTextField labelWithString:@"Party to display first for tabulation:"];
    /* (radio buttons with one action are one group) */
    self.rep = [NSButton radioButtonWithTitle:@"Republican" target:self action:@selector(partyChosen:)];
    self.dem = [NSButton radioButtonWithTitle:@"Democratic" target:self action:@selector(partyChosen:)];
    (o.party_first == EE_UI_PARTY_DEM ? self.dem : self.rep).state = NSControlStateValueOn;
    ok = [NSButton buttonWithTitle:@"OK" target:self action:@selector(ok:)];
    ok.keyEquivalent = @"\r";
    cancel = [NSButton buttonWithTitle:@"Cancel" target:self action:@selector(cancel:)];
    cancel.keyEquivalent = @"\033";
    for (NSView *sub in @[ self.merge, party, self.rep, self.dem, ok, cancel ])
    {
        sub.translatesAutoresizingMaskIntoConstraints = NO;
        [v addSubview:sub];
    }
    [NSLayoutConstraint activateConstraints:@[
        [self.merge.topAnchor constraintEqualToAnchor:v.topAnchor constant:18],
        [self.merge.leadingAnchor constraintEqualToAnchor:v.leadingAnchor constant:18],
        [party.topAnchor constraintEqualToAnchor:self.merge.bottomAnchor constant:14],
        [party.leadingAnchor constraintEqualToAnchor:self.merge.leadingAnchor],
        [self.rep.topAnchor constraintEqualToAnchor:party.bottomAnchor constant:8],
        [self.rep.leadingAnchor constraintEqualToAnchor:self.merge.leadingAnchor constant:10],
        [self.dem.centerYAnchor constraintEqualToAnchor:self.rep.centerYAnchor],
        [self.dem.leadingAnchor constraintEqualToAnchor:self.rep.trailingAnchor constant:24],
        [cancel.topAnchor constraintEqualToAnchor:self.rep.bottomAnchor constant:20],
        [cancel.bottomAnchor constraintEqualToAnchor:v.bottomAnchor constant:-16],
        [cancel.trailingAnchor constraintEqualToAnchor:v.trailingAnchor constant:-16],
        [ok.centerYAnchor constraintEqualToAnchor:cancel.centerYAnchor],
        [ok.trailingAnchor constraintEqualToAnchor:cancel.leadingAnchor constant:-8],
        [ok.widthAnchor constraintEqualToAnchor:cancel.widthAnchor],
    ]];
    return self;
}

- (void)partyChosen:(id)sender
{
}

- (void)close
{
    [self.owner.window endSheet:self.sheet];
    self.owner.optionsSheet = nil;
}

- (void)ok:(id)sender
{
    EeUiCvrOptions o;
    EeCvrWindow *owner = self.owner;
    o.merge_writeins = self.merge.state == NSControlStateValueOn;
    o.party_first = self.dem.state == NSControlStateValueOn ? EE_UI_PARTY_DEM : EE_UI_PARTY_REP;
    [self close];
    [owner setOptions:o save:YES];
}

- (void)cancel:(id)sender
{
    [self close];
}

@end


@implementation EeCvrWindow

/* the Window menu's facts (Windows' EeWin_Describe) */
- (int)eeWinKind
{
    return EE_UI_WIN_CVR;
}

- (NSString *)eeWinPath
{
    return ns_utf8(EeUiCvr_Path(self.cvr));
}

- (long long)eeWinRecords
{
    return (long long)EeUiCvr_AllRows(self.cvr);
}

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
    self.values = [NSMutableArray array];
    for (int k = 0; k < EE_UI_CVRREP_COUNT; k++)
    {
        [self.values addObject:NSNull.null];
    }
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
    /* (its reports close with it, as on Windows) */
    [self.tab close];
    [self.rcv close];
    for (id report in [self.values copy])
    {
        if (report != (id)NSNull.null)
        {
            [(EeCvrReportWindow *)report close];
        }
    }
    dispatch_async(dispatch_get_main_queue(), ^{
      /* (kept until its window has finished closing) */
      [g_cvrs removeObject:self];
    });
}

/* ---- Compare (results_window.m's: the menu, the question and the Compare window) ---- */

+ (NSArray<EeCvrWindow *> *)openWindows
{
    NSMutableArray<EeCvrWindow *> *open = [NSMutableArray array];
    for (EeCvrWindow *w in g_cvrs)
    {
        if (w.window.visible || w.window.miniaturized)
        {
            [open addObject:w];
        }
    }
    return open;
}

+ (EeCvrWindow *)frontWindow
{
    id d = NSApp.mainWindow.delegate;
    if ([d isKindOfClass:[EeCvrWindow class]])
    {
        return d;
    }
    return [d isKindOfClass:[EeCvrReportWindow class]] ? ((EeCvrReportWindow *)d).owner : nil;
}

- (struct EeUiCvr *)records
{
    return self.cvr;
}

- (int)mergeWriteins
{
    return [self currentOptions].merge_writeins; /* (as its tabulations merge them) */
}

+ (EeCvrWindow *)openNow:(NSString *)path
{
    const char *paths[1];
    EeUiCvr *cvr = NULL;
    char err[600];
    paths[0] = path.fileSystemRepresentation;
    if (EeUiCvr_Load(paths, 1, NULL, NULL, NULL, &cvr, err, sizeof(err)) != EE_UI_CVR_OK)
    {
        fprintf(stderr, "cvr: %s\n", err);
        return nil;
    }
    return [[EeCvrWindow alloc] initWithCvr:cvr snapshot:nil];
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

/* ---- Export (Windows' File > Export Cast Vote Records... and the right-click Export
 * Selected...: the rows shown, in the order shown, as CSV or TSV) ---- */

/* the rows shown (or @p rows, display rows) to @p path */
- (BOOL)exportTo:(NSString *)path rows:(NSData *)rows delim:(char)delim
{
    char err[256];
    CFAbsoluteTime started = CFAbsoluteTimeGetCurrent();
    long wrote = EeUiCvr_Export(self.cvr, path.fileSystemRepresentation,
                                rows != nil ? (const uint32_t *)rows.bytes : NULL,
                                (uint32_t)(rows.length / sizeof(uint32_t)), delim, err, sizeof(err));
    if (wrote < 0)
    {
        fprintf(stderr, "cvr export: %s\n", err);
        [self alert:ns_utf8(err)];
        return NO;
    }
    fprintf(stderr, "exported %ld records in %.2f s\n", wrote, CFAbsoluteTimeGetCurrent() - started);
    return YES;
}

/* a save sheet with the file type (UTF-8 CSV or TSV) and Windows' suggested name; nothing when
 * no row is shown or selected, as on Windows */
- (void)exportRows:(BOOL)selection
{
    NSSavePanel *panel;
    NSView *extra;
    NSPopUpButton *type;
    NSMutableData *rows = nil;
    char name[512];
    if (EeUiCvr_Rows(self.cvr) == 0 || EeUiCvr_Columns(self.cvr) == 0 || self.window.attachedSheet != nil)
    {
        return;
    }
    if (selection)
    {
        rows = [NSMutableData data];
        [self.table.selectedRowIndexes enumerateIndexesUsingBlock:^(NSUInteger i, BOOL *stop) {
          uint32_t r = (uint32_t)i;
          [rows appendBytes:&r length:sizeof(r)];
        }];
        if (rows.length == 0)
        {
            return;
        }
    }
    panel = [NSSavePanel savePanel];
    panel.title = @"Export";
    EeUiCvr_ExportName(self.cvr, selection, name, sizeof(name));
    panel.nameFieldStringValue = ns_utf8(name);
    extra = [[NSView alloc] initWithFrame:NSMakeRect(0, 0, 420, 36)];
    type = export_type_popup(extra, self);
    panel.accessoryView = extra;
    [panel beginSheetModalForWindow:self.window
                  completionHandler:^(NSModalResponse r) {
                    NSString *path = panel.URL.path;
                    char delim;
                    if (r != NSModalResponseOK || path == nil)
                    {
                        return;
                    }
                    delim = export_delim(&path, type.indexOfSelectedItem);
                    dispatch_async(dispatch_get_main_queue(), ^{
                      /* (after the panel has gone, so a message can take its place) */
                      [self exportTo:path rows:rows delim:delim];
                    });
                  }];
}

- (void)exportTypeChanged:(NSPopUpButton *)type
{
    export_type_changed(type);
}

- (IBAction)exportCvr:(id)sender
{
    [self exportRows:NO];
}

- (IBAction)exportSelected:(id)sender
{
    [self exportRows:YES];
}

/* the right-click menu, as on Windows: Copy, Export Selected... (the row clicked selected
 * first) */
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
    [menu addItem:[NSMenuItem separatorItem]];
    [menu addItemWithTitle:@"Export Selected…" action:@selector(exportSelected:) keyEquivalent:@""].target = self;
}

- (BOOL)validateMenuItem:(NSMenuItem *)item
{
    if (item.action == @selector(copy:) || item.action == @selector(exportSelected:))
    {
        return self.table.numberOfSelectedRows > 0;
    }
    if (item.action == @selector(exportCvr:))
    {
        return self.window.attachedSheet == nil; /* (not grayed without rows, as on Windows) */
    }
    if (item.action == @selector(showFilter:) || item.action == @selector(resetFilter:) ||
        item.action == @selector(showOptions:))
    {
        return self.window.attachedSheet == nil; /* (Reset Filter never grayed, as on Windows) */
    }
    if (item.action == @selector(tabulateFiltered:))
    {
        return EeUiCvr_IsFiltered(self.cvr); /* (as on Windows: while a filter narrows the view) */
    }
    if (item.action == @selector(tabulateRcv:) || item.action == @selector(tabulateRcvFiltered:))
    {
        /* (as on Windows: a ranked-choice contest, and for the filtered one a filter) */
        return EeUiCvr_RcvContests(self.cvr) > 0 &&
               (item.action == @selector(tabulateRcv:) || EeUiCvr_IsFiltered(self.cvr));
    }
    if (item.action == @selector(showCvrReport:))
    {
        return EeUiCvr_ReportAvailable(self.cvr, [item.representedObject intValue]);
    }
    return YES;
}

/* ---- Reports (Windows' Reports menu; Edit > Options..., the Settings item) ---- */

/* the options for a tabulation: as saved (Windows' g_settings), or --merge-writeins and
 * --party-first's */
- (EeUiCvrOptions)currentOptions
{
    EeUiCvrOptions o;
    if (self.optsSet)
    {
        return self.opts;
    }
    EeUiCvrOptions_Load(&o);
    return o;
}

/* the Settings sheet's OK (and --merge-writeins, --party-first): saved, and an open tabulation
 * made again, when changed (Windows' App_ShowCvrOptions) */
- (void)setOptions:(EeUiCvrOptions)o save:(BOOL)save
{
    EeUiCvrOptions was = [self currentOptions];
    if ((was.merge_writeins != 0) == (o.merge_writeins != 0) && was.party_first == o.party_first)
    {
        return;
    }
    if (save)
    {
        if (!EeUiCvrOptions_Save(&o))
        {
            fprintf(stderr, "could not save the options\n");
        }
        self.optsSet = NO;
    }
    else
    {
        self.opts = o;
        self.optsSet = YES;
    }
    if (self.tab != nil)
    {
        [self refreshTabulation:EeUiCvrReport_IsFiltered(self.tab.rep)];
    }
}

- (IBAction)showOptions:(id)sender
{
    if (self.optionsSheet != nil || self.window.attachedSheet != nil)
    {
        return;
    }
    self.optionsSheet = [[EeCvrOptionsSheet alloc] initWithOwner:self options:[self currentOptions]];
    [self.window beginSheet:self.optionsSheet.sheet completionHandler:nil];
}

- (void)alert:(NSString *)message
{
    NSAlert *a = [[NSAlert alloc] init];
    a.messageText = message;
    [a beginSheetModalForWindow:self.window completionHandler:nil];
}

/* the open tabulation made again (Settings, or the other kind asked for), as Windows'
 * App_RefreshCvrReport: the old one stays when out of memory */
- (void)refreshTabulation:(BOOL)filtered
{
    EeUiCvrOptions o = [self currentOptions];
    char err[256];
    EeUiCvrReport *rep = EeUiCvr_Tabulate(self.cvr, filtered ? 1 : 0, &o, 1, err, sizeof(err));
    if (rep != NULL)
    {
        [self.tab replaceReport:rep];
    }
}

/* Reports > Tabulate All / Filtered CVR Votes...: one tabulation window per CVR window; asked for
 * again, it is made again of that kind and brought forward */
- (void)showTabulation:(BOOL)filtered
{
    EeUiCvrOptions o;
    EeUiCvrReport *rep;
    char err[256];
    if (EeUiCvr_Columns(self.cvr) <= EeUiCvr_KeyColumns(self.cvr) || EeUiCvr_AllRows(self.cvr) == 0)
    {
        [self alert:@"There are no contest columns to tabulate."];
        return;
    }
    if (self.tab != nil)
    {
        [self refreshTabulation:filtered];
        [self.tab.window makeKeyAndOrderFront:nil];
        return;
    }
    o = [self currentOptions];
    rep = EeUiCvr_Tabulate(self.cvr, filtered ? 1 : 0, &o, 0, err, sizeof(err));
    if (rep == NULL)
    {
        [self alert:ns_utf8(err)];
        return;
    }
    self.tab = [[EeCvrReportWindow alloc] initWithOwner:self report:rep];
}

- (IBAction)tabulateAll:(id)sender
{
    [self showTabulation:NO];
}

- (IBAction)tabulateFiltered:(id)sender
{
    [self showTabulation:YES];
}

/* Reports > Tabulate (Filtered) Ranked-Choice Contests...: one window per CVR window for both;
 * asked for again, the rounds are counted again of that kind and brought forward (Windows'
 * App_ShowCvrRcvReport; when out of memory the window keeps the rounds it had) */
- (void)showRcv:(BOOL)filtered
{
    char err[256];
    EeUiCvrReport *rep = EeUiCvr_TabulateRcv(self.cvr, filtered ? 1 : 0, err, sizeof(err));
    if (rep == NULL)
    {
        [self alert:ns_utf8(err)];
        return;
    }
    if (self.rcv != nil)
    {
        [self.rcv replaceReport:rep];
        [self.rcv.window makeKeyAndOrderFront:nil];
        return;
    }
    self.rcv = [[EeCvrReportWindow alloc] initWithOwner:self report:rep];
}

- (IBAction)tabulateRcv:(id)sender
{
    [self showRcv:NO];
}

- (IBAction)tabulateRcvFiltered:(id)sender
{
    [self showRcv:YES];
}

/* Reports > Display <value> Report...: one window per report (the open one brought forward) */
- (void)showValueReport:(int)kind
{
    EeUiCvrReport *rep;
    char err[256];
    if (kind < 0 || kind >= EE_UI_CVRREP_COUNT)
    {
        return;
    }
    if (self.values[kind] != (id)NSNull.null)
    {
        [((EeCvrReportWindow *)self.values[kind]).window makeKeyAndOrderFront:nil];
        return;
    }
    rep = EeUiCvr_ValueReport(self.cvr, kind, err, sizeof(err));
    if (rep == NULL)
    {
        if (err[0] != '\0')
        {
            [self alert:ns_utf8(err)];
        }
        return;
    }
    self.values[kind] = [[EeCvrReportWindow alloc] initWithOwner:self report:rep];
}

- (IBAction)showCvrReport:(NSMenuItem *)sender
{
    [self showValueReport:[sender.representedObject intValue]];
}

- (void)reportClosed:(EeCvrReportWindow *)report
{
    NSUInteger k;
    if (self.tab == report)
    {
        self.tab = nil;
    }
    if (self.rcv == report)
    {
        self.rcv = nil;
    }
    for (k = 0; k < self.values.count; k++)
    {
        if (self.values[k] == report)
        {
            self.values[k] = NSNull.null;
        }
    }
}

/* a value report's Include / Exclude: rules in this window's filter */
- (void)filterReport:(const EeUiCvrReport *)rep rows:(const uint32_t *)rows count:(uint32_t)n exclude:(BOOL)exclude
{
    int added = EeUiCvr_ReportFilter(self.cvr, rep, rows, n, exclude ? 1 : 0);
    if (added < 0)
    {
        [self alert:@"Out of memory."];
    }
    if (added > 0)
    {
        [self.table deselectAll:nil];
        [self.table reloadData];
        self.status.stringValue = ns_utf8(EeUiCvr_StatusText(self.cvr));
    }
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
    EeCvrReportWindow *report = nil;
    __block NSWindow *compareWindow = nil;
    if (s.mergeWriteins >= 0 || s.partyFirst >= 0)
    {
        /* --merge-writeins / --party-first: as the Settings sheet's OK, unsaved */
        EeUiCvrOptions o = [self currentOptions];
        if (s.mergeWriteins >= 0)
        {
            o.merge_writeins = s.mergeWriteins;
        }
        if (s.partyFirst >= 0)
        {
            o.party_first = s.partyFirst;
        }
        [self setOptions:o save:NO];
    }
    if (s.report < 0 && s.sort >= 0 && (uint32_t)s.sort < EeUiCvr_Columns(self.cvr))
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
    if (s.report >= 8)
    {
        [self showRcv:s.report == 9];
        report = self.rcv;
    }
    else if (s.report >= 6)
    {
        [self showTabulation:s.report == 7];
        report = self.tab;
    }
    else if (s.report >= 0)
    {
        [self showValueReport:s.report];
        report = self.values[s.report] != (id)NSNull.null ? self.values[s.report] : nil;
        if (report != nil && s.sort >= 0)
        {
            int asc = 1, k;
            for (k = 0; k < 2; k++)
            {
                /* (a heading click; a second when the first sorted the other way) */
                [report clickColumn:s.sort];
                if (EeUiCvrReport_SortColumn(report.rep, &asc) == s.sort && (asc != 0) == s.ascending)
                {
                    break;
                }
            }
        }
    }
    if (s.compareWith != nil)
    {
        /* --compare results <file>: that file in a results window, then Compare with it
         * (--compare-diff, and --export does Export Compare...) */
        compareWindow = [EeResultsWindow compareSnapshotForCvr:self
                                                       results:s.compareWith
                                                      diffOnly:s.compareDiff
                                                      exportTo:s.exportTo];
    }
    else if (s.exportTo != nil)
    {
        /* --export <file>: the report's Export All..., or File > Export Cast Vote Records... (the
         * rows shown), without the sheet */
        if (report != nil)
        {
            [report exportTo:s.exportTo rows:nil delim:snapshot_delim(s.exportTo)];
        }
        else if (s.report < 0)
        {
            [self exportTo:s.exportTo rows:nil delim:snapshot_delim(s.exportTo)];
        }
    }
    if (s.optionsWindow)
    {
        [self showOptions:nil];
    }
    else if (s.filterWindow || s.loadFilter != nil || s.exportFilter != nil)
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
      NSWindow *target = compareWindow != nil      ? compareWindow
                         : self.optionsSheet != nil  ? self.optionsSheet.sheet
                         : self.filterSheet != nil ? self.filterSheet.sheet
                         : report != nil           ? report.window
                                                   : self.window;
      NSView *v = target.contentView.superview ?: target.contentView;
      NSBitmapImageRep *rep = [v bitmapImageRepForCachingDisplayInRect:v.bounds];
      [v cacheDisplayInRect:v.bounds toBitmapImageRep:rep];
      [[rep representationUsingType:NSBitmapImageFileTypePNG properties:@{}] writeToFile:s.png atomically:YES];
      if (self.filterSheet != nil)
      {
          [self.filterSheet close]; /* (terminate: does nothing while a sheet is open) */
      }
      if (self.optionsSheet != nil)
      {
          [self.optionsSheet close];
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
