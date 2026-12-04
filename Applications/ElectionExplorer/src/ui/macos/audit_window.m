/**
 * @file audit_window.m
 * @brief The Audit Log window in AppKit, as Windows' (main.c, "Audit Log window (1.6)"): File >
 *        Open Audit Logs... loads ES&S and Hart audit log PDFs (and reloadable exports) behind a
 *        progress sheet with Cancel, and each election opens a window of its own: the Events
 *        view (the logs merged, or one copy as printed: View > Log, View > Copy) and the Ballot
 *        Batches view (Hart: vDrive Reads), a heading click to sort (again to reverse), View >
 *        Reset View, Copy (Cmd-C, or the right-click menu), Go to Event from a batch (a
 *        double-click or the right-click menu), Close, Filter > Filter... (Cmd-L; the shared
 *        Filter sheet with Windows' audit rules: is / is not, contains / does not contain, on or
 *        after / before) and Reset Filter, Windows' reports (a window each), File > Export...
 *        (the displayed view or reloadable) and Export Selected..., Settings... (Windows' Edit >
 *        Options...: the zoom, Hart's test words), Compare > Check Ballot Counts with a results or
 *        CVR window (the Ballot Reconciliation; their Compare menus list the audit windows too),
 *        and Windows' status line in two parts. The menu bar's View and Compare menus are filled
 *        for it (app_main.m). The rows come from the engine through
 *        ee_ui_audit.h (plain C). Compiled with ARC.
 */

#import "app_mac.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "ee_ui_audit.h"
#include "ee_ui_cvr.h"
#include "ee_ui_results.h"

static NSString *ns_utf8(const char *s)
{
    return [NSString stringWithUTF8String:s != NULL ? s : ""] ?: @"";
}

/* --export's field separator: tabs for a .tsv, else commas (as the save sheet's type) */
static char export_delim_of(NSString *path)
{
    return [path.pathExtension caseInsensitiveCompare:@"tsv"] == NSOrderedSame ? '\t' : ',';
}

@implementation EeAuditSnapshot
@end

@class EeAuditReportWindow;
@class EeAuditOptionsSheet;

@interface EeAuditWindow () <NSTableViewDataSource, NSTableViewDelegate, NSWindowDelegate, NSMenuDelegate,
                             NSMenuItemValidation, EeFilterHost>
@property(strong) EeFilterSheet *filterSheet; /* the Filter sheet while it is open */
@property(strong) EeAuditOptionsSheet *optionsSheet; /* the Settings sheet while it is open */
@property(strong) NSMutableDictionary<NSNumber *, EeAuditReportWindow *> *reports; /* by EE_UI_AUDREP_* */
- (NSFont *)listFont;
- (int)zoomPercent;
- (EeUiAudit *)records;
- (void)showEvent:(long)at hidden:(int)hidden;
- (void)sessionChanged;
- (void)reportClosed:(EeAuditReportWindow *)report;
- (void)setZoom:(int)zoom words:(NSString *)words save:(BOOL)save;
- (EeAuditReportWindow *)checkBallotCountsWith:(id)other from:(NSWindow *)from;
@property(strong) NSTableView *table;
@property(strong) NSTextField *status;    /* Windows' status bar, part 1 */
@property(strong) NSTextField *selection; /* part 2: where the focused row comes from */
@property(assign) EeUiAudit *aud;
@property(assign) int zoom; /* the list's text size (the saved zoom; Settings change it) */
@property(strong) EeAuditSnapshot *snap; /* --snapshot (nil: none) */
@end

static NSMutableArray<EeAuditWindow *> *g_audits; /* every open Audit Log window */

/* -------------------------------------------------------------------------- */
/* Reports (Windows' Copies Check, Ballot Accounting, L&A Testing Timeline,   */
/* Notable Events, Users and Workstations: a window each, closed with the     */
/* audit window)                                                              */
/* -------------------------------------------------------------------------- */

@interface EeAuditReportWindow : NSObject <NSTableViewDataSource, NSTableViewDelegate, NSWindowDelegate,
                                           NSMenuDelegate, NSMenuItemValidation>
@property(strong) NSWindow *window;
@property(weak) EeAuditWindow *owner;
@property(assign) EeUiAuditReport *rep;
@property(strong) NSTextField *summary;      /* the lines above the table */
@property(strong) NSSegmentedControl *tabs;  /* Ballot Accounting's, Notable Events' tabs, or nil */
@property(strong) NSTableView *table;
@property(assign) NSInteger menuRow;         /* the row the right-click menu is for */
- (void)rebuild;
- (void)close;
- (void)activateRow:(NSInteger)row;
@end

@implementation EeAuditReportWindow

/* the Window menu's facts (Windows' EeWin_Describe) */
- (int)eeWinKind
{
    return EE_UI_WIN_REPORT;
}

- (NSString *)eeWinPath
{
    return self.owner != nil ? ns_utf8(EeUiAudit_Path(self.owner.aud)) : nil;
}

- (long long)eeWinRecords
{
    return self.rep != NULL ? (long long)EeUiAuditReport_Rows(self.rep) : -1;
}

/* a report's window, taking @p rep over: Windows' size, the summary above the table (Ballot
 * Accounting's or Notable Events' tabs between), below and right of the audit window's corner */
- (instancetype)initWithOwner:(EeAuditWindow *)owner report:(EeUiAuditReport *)rep
{
    NSScrollView *scroll;
    NSView *content;
    NSRect frame;
    uint32_t t, nt = EeUiAuditReport_Tabs(rep);
    NSLayoutYAxisAnchor *below;
    self = [super init];
    if (self == nil)
    {
        EeUiAuditReport_Free(rep);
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
    self.table.columnAutoresizingStyle = NSTableViewNoColumnAutoresizing; /* (Windows' widths) */
    self.table.gridStyleMask = NSTableViewSolidVerticalGridLineMask | NSTableViewSolidHorizontalGridLineMask;
    if (@available(macOS 11.0, *))
    {
        self.table.style = NSTableViewStylePlain;
    }
    self.table.target = self;
    self.table.doubleAction = @selector(doubleClicked:);
    self.table.menu = [[NSMenu alloc] initWithTitle:@""];
    self.table.menu.delegate = self;
    self.window = [[NSWindow alloc]
        initWithContentRect:NSMakeRect(0, 0, EeUiAuditReport_WindowWidth(rep), 600) /* (Windows' size) */
                  styleMask:NSWindowStyleMaskTitled | NSWindowStyleMaskClosable | NSWindowStyleMaskMiniaturizable |
                            NSWindowStyleMaskResizable
                    backing:NSBackingStoreBuffered
                      defer:NO];
    self.window.delegate = self;
    self.window.releasedWhenClosed = NO;
    self.window.tabbingMode = NSWindowTabbingModeDisallowed;
    frame = owner.window.frame;
    [self.window setFrameTopLeftPoint:NSMakePoint(NSMinX(frame) + 40, NSMaxY(frame) - 40)];
    content = self.window.contentView;
    /* (Windows' read-only box above the table) */
    self.summary = [NSTextField wrappingLabelWithString:@""];
    self.summary.selectable = YES;
    self.summary.translatesAutoresizingMaskIntoConstraints = NO;
    [self.summary setContentCompressionResistancePriority:NSLayoutPriorityRequired
                                           forOrientation:NSLayoutConstraintOrientationVertical];
    [content addSubview:self.summary];
    below = self.summary.bottomAnchor;
    if (nt > 0)
    {
        self.tabs = [[NSSegmentedControl alloc] initWithFrame:NSZeroRect];
        self.tabs.segmentCount = (NSInteger)nt;
        for (t = 0; t < nt; t++)
        {
            [self.tabs setLabel:ns_utf8(EeUiAuditReport_TabText(rep, t)) forSegment:(NSInteger)t];
        }
        self.tabs.trackingMode = NSSegmentSwitchTrackingSelectOne;
        self.tabs.target = self;
        self.tabs.action = @selector(tabChosen:);
        self.tabs.translatesAutoresizingMaskIntoConstraints = NO;
        [content addSubview:self.tabs];
        [NSLayoutConstraint activateConstraints:@[
            [self.tabs.topAnchor constraintEqualToAnchor:self.summary.bottomAnchor constant:8],
            [self.tabs.leadingAnchor constraintEqualToAnchor:content.leadingAnchor constant:8],
        ]];
        below = self.tabs.bottomAnchor;
    }
    scroll = [[NSScrollView alloc] initWithFrame:NSZeroRect];
    scroll.documentView = self.table;
    scroll.hasVerticalScroller = YES;
    scroll.hasHorizontalScroller = YES;
    scroll.translatesAutoresizingMaskIntoConstraints = NO;
    [content addSubview:scroll];
    [NSLayoutConstraint activateConstraints:@[
        [self.summary.topAnchor constraintEqualToAnchor:content.topAnchor constant:8],
        [self.summary.leadingAnchor constraintEqualToAnchor:content.leadingAnchor constant:10],
        [self.summary.trailingAnchor constraintEqualToAnchor:content.trailingAnchor constant:-10],
        [scroll.topAnchor constraintEqualToAnchor:below constant:8],
        [scroll.leadingAnchor constraintEqualToAnchor:content.leadingAnchor],
        [scroll.trailingAnchor constraintEqualToAnchor:content.trailingAnchor],
        [scroll.bottomAnchor constraintEqualToAnchor:content.bottomAnchor],
    ]];
    [self rebuild];
    [self.window makeKeyAndOrderFront:nil];
    [self.window makeFirstResponder:self.table];
    return self;
}

- (void)dealloc
{
    EeUiAuditReport_Free(_rep);
}

- (void)close
{
    [self.window close]; /* (windowWillClose: tells the owner) */
}

- (void)windowWillClose:(NSNotification *)note
{
    EeAuditWindow *owner = self.owner;
    dispatch_async(dispatch_get_main_queue(), ^{
      /* (kept until its window has finished closing) */
      [owner reportClosed:self];
    });
}

/* the report's summary, tab, columns at Windows' widths for the zoom (wider when the heading or
 * a time needs it), its rows and arrow */
- (void)rebuild
{
    EeAuditWindow *owner = self.owner;
    NSFont *font = [owner listFont];
    int zoom = [owner zoomPercent];
    uint32_t c, nc = EeUiAuditReport_Columns(self.rep);
    self.summary.stringValue = ns_utf8(EeUiAuditReport_Summary(self.rep));
    self.tabs.selectedSegment = EeUiAuditReport_Tab(self.rep);
    while (self.table.tableColumns.count > 0)
    {
        [self.table removeTableColumn:self.table.tableColumns.lastObject];
    }
    for (c = 0; c < nc; c++)
    {
        NSTableColumn *col = [[NSTableColumn alloc] initWithIdentifier:[NSString stringWithFormat:@"%u", c]];
        NSTextFieldCell *cell = [[NSTextFieldCell alloc] initTextCell:@""];
        NSString *title = ns_utf8(EeUiAuditReport_ColumnTitle(self.rep, c));
        CGFloat need = [title sizeWithAttributes:@{NSFontAttributeName : col.headerCell.font}].width + 24;
        if (EeUiAuditReport_ColumnFit(self.rep, c) != NULL)
        {
            /* (a time in the table's font; a bold row's a tenth wider) */
            NSString *fit = ns_utf8(EeUiAuditReport_ColumnFit(self.rep, c));
            need = MAX(need, [fit sizeWithAttributes:@{NSFontAttributeName : font}].width * 1.1 + 12);
        }
        col.title = title;
        cell.font = font;
        cell.lineBreakMode = NSLineBreakByTruncatingTail;
        cell.alignment = EeUiAuditReport_ColumnRight(self.rep, c) ? NSTextAlignmentRight : NSTextAlignmentLeft;
        col.dataCell = cell;
        col.minWidth = 30;
        col.resizingMask = NSTableColumnUserResizingMask;
        col.width = MAX(need, EeUiAuditReport_ColumnWidth(self.rep, c) * zoom / 100.0);
        [self.table addTableColumn:col];
    }
    self.table.rowHeight = font.boundingRectForFont.size.height + 3;
    self.window.title = ns_utf8(EeUiAuditReport_Title(self.rep));
    [self.table deselectAll:nil];
    [self showSortArrow];
    [self.table reloadData];
}

- (void)showSortArrow
{
    int asc = 1, sorted = EeUiAuditReport_SortColumn(self.rep, &asc);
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

/* a Ballot Accounting or Notable Events tab chosen */
- (void)tabChosen:(id)sender
{
    if (EeUiAuditReport_SetTab(self.rep, (int)self.tabs.selectedSegment))
    {
        [self rebuild];
    }
}

- (NSInteger)numberOfRowsInTableView:(NSTableView *)tableView
{
    return EeUiAuditReport_Rows(self.rep);
}

- (id)tableView:(NSTableView *)tableView objectValueForTableColumn:(NSTableColumn *)column row:(NSInteger)row
{
    return ns_utf8(EeUiAuditReport_Cell(self.rep, (uint32_t)row, (uint32_t)column.identifier.integerValue));
}

- (BOOL)tableView:(NSTableView *)tableView shouldEditTableColumn:(NSTableColumn *)column row:(NSInteger)row
{
    return NO;
}

/* Windows' bold (the final copy, the election session, totals, red rows), red and grey */
- (void)tableView:(NSTableView *)tableView
    willDisplayCell:(id)cell
     forTableColumn:(NSTableColumn *)column
                row:(NSInteger)row
{
    NSTextFieldCell *c = cell;
    int style = EeUiAuditReport_RowStyle(self.rep, (uint32_t)row);
    BOOL selected = [tableView isRowSelected:row];
    NSFont *font = [self.owner listFont];
    c.font = (style & (EE_UI_AUDREP_BOLD | EE_UI_AUDREP_TOTAL | EE_UI_AUDREP_RED))
                 ? [NSFont monospacedDigitSystemFontOfSize:font.pointSize weight:NSFontWeightBold]
                 : font;
    c.textColor = selected                          ? NSColor.controlTextColor
                  : (style & EE_UI_AUDREP_RED)      ? [NSColor colorWithSRGBRed:192 / 255.0 green:0 blue:0 alpha:1]
                  : (style & EE_UI_AUDREP_GREY)     ? [NSColor colorWithSRGBRed:0.5 green:0.5 blue:0.5 alpha:1]
                                                    : NSColor.controlTextColor;
}

/* a heading clicked: Windows' order (again turns it around; text A to Z, numbers most first) */
- (void)tableView:(NSTableView *)tableView didClickTableColumn:(NSTableColumn *)column
{
    EeUiAuditReport_ClickHeading(self.rep, (uint32_t)column.identifier.integerValue);
    [self showSortArrow];
    [self.table deselectAll:nil];
    [self.table reloadData];
}

/* Copy (Cmd-C or the right-click menu): the selected rows, every column, tab-separated */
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
    text = EeUiAuditReport_CopyText(self.rep, (const uint32_t *)rows.bytes, (uint32_t)(rows.length / sizeof(uint32_t)));
    if (text != NULL)
    {
        [NSPasteboard.generalPasteboard clearContents];
        [NSPasteboard.generalPasteboard setString:ns_utf8(text) forType:NSPasteboardTypeString];
        free(text);
    }
}

/* a double-click, or the right-click menu's item (Windows' AudRep_Activate): Use This Session on a
 * Sessions row, Show Its Events on a notable category, Go to Event on a row of events */
- (void)activateRow:(NSInteger)row
{
    EeAuditWindow *owner = self.owner;
    int si, category;
    long key;
    if (owner == nil || row < 0 || (uint32_t)row >= EeUiAuditReport_Rows(self.rep))
    {
        return;
    }
    si = EeUiAuditReport_RowSession(self.rep, (uint32_t)row);
    category = EeUiAuditReport_RowCategory(self.rep, (uint32_t)row);
    key = EeUiAuditReport_RowEvent(self.rep, (uint32_t)row);
    if (si >= 0)
    {
        if (EeUiAudit_SetSession([owner records], si))
        {
            [owner sessionChanged];
        }
    }
    else if (category >= 0)
    {
        if (EeUiAuditReport_ShowCategory(self.rep, category))
        {
            [self rebuild]; /* (the Events tab) */
        }
    }
    else if (key >= 0)
    {
        int hidden = 0;
        long at = EeUiAudit_GotoReportEvent([owner records], key, &hidden);
        [owner showEvent:at hidden:hidden];
    }
}

- (void)doubleClicked:(id)sender
{
    [self activateRow:self.table.clickedRow];
}

- (void)activateMenuRow:(id)sender
{
    [self activateRow:self.menuRow];
}

/* Export Selected... / Export All... (Windows' AudRep_Export): the tab shown, in the order shown, to @p path */
- (BOOL)exportTo:(NSString *)path rows:(NSData *)rows delim:(char)delim
{
    char err[256];
    long wrote = EeUiAuditReport_Export(self.rep, path.fileSystemRepresentation, rows != nil ? rows.bytes : NULL,
                                        (uint32_t)(rows.length / sizeof(uint32_t)), delim, err, sizeof(err));
    if (wrote < 0)
    {
        NSAlert *a = [[NSAlert alloc] init];
        fprintf(stderr, "report export: %s\n", err);
        a.messageText = ns_utf8(err);
        [a beginSheetModalForWindow:self.window completionHandler:nil];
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
    char name[800];
    if (self.window.attachedSheet != nil)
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
    EeUiAuditReport_ExportName(self.rep, selection, name, sizeof(name));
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

/* the right-click menu, as on Windows: Copy; Export Selected..., Export All...; Use This Session (grayed for the
 * one shown), Show Its Events or Go to Event (the row clicked selected first) */
- (void)menuNeedsUpdate:(NSMenu *)menu
{
    NSInteger row = self.table.clickedRow;
    const char *act;
    int on = 1;
    [menu removeAllItems];
    if (row < 0)
    {
        return;
    }
    if (![self.table.selectedRowIndexes containsIndex:(NSUInteger)row])
    {
        [self.table selectRowIndexes:[NSIndexSet indexSetWithIndex:(NSUInteger)row] byExtendingSelection:NO];
    }
    self.menuRow = row;
    [menu addItemWithTitle:@"Copy" action:@selector(copy:) keyEquivalent:@""].target = self;
    [menu addItem:[NSMenuItem separatorItem]];
    [menu addItemWithTitle:@"Export Selected…" action:@selector(exportSelected:) keyEquivalent:@""].target = self;
    [menu addItemWithTitle:@"Export All…" action:@selector(exportAll:) keyEquivalent:@""].target = self;
    act = EeUiAuditReport_RowAction(self.rep, (uint32_t)row, &on);
    if (act != NULL)
    {
        NSMenuItem *item;
        [menu addItem:[NSMenuItem separatorItem]];
        item = [menu addItemWithTitle:ns_utf8(act) action:on ? @selector(activateMenuRow:) : NULL keyEquivalent:@""];
        item.target = self;
        item.enabled = on != 0;
    }
}

- (BOOL)validateMenuItem:(NSMenuItem *)item
{
    if (item.action == @selector(copy:) || item.action == @selector(exportSelected:))
    {
        return self.table.numberOfSelectedRows > 0;
    }
    return YES;
}

@end

/* -------------------------------------------------------------------------- */
/* Settings (Windows' Edit > Options..., "Audit Log Options": the zoom and the */
/* words that make a Hart task a test task)                                   */
/* -------------------------------------------------------------------------- */

@interface EeAuditOptionsSheet : NSObject
@property(weak) EeAuditWindow *owner;
@property(strong) NSWindow *sheet;
@property(strong) NSTextField *zoom;
@property(strong) NSStepper *stepper;
@property(strong) NSTextField *words;
@end

@implementation EeAuditOptionsSheet

- (instancetype)initWithOwner:(EeAuditWindow *)owner
{
    NSView *v;
    NSTextField *zoomLabel, *about;
    NSButton *ok, *cancel;
    NSNumberFormatter *digits;
    EeUiAuditOptions o;
    self = [super init];
    if (self == nil)
    {
        return nil;
    }
    self.owner = owner;
    EeUiAuditOptions_Load(&o);
    self.sheet = [[NSWindow alloc] initWithContentRect:NSMakeRect(0, 0, 440, 196)
                                             styleMask:NSWindowStyleMaskTitled
                                               backing:NSBackingStoreBuffered
                                                 defer:NO];
    self.sheet.title = @"Audit Log Options";
    v = self.sheet.contentView;
    zoomLabel = [NSTextField labelWithString:@"Zoom (%):"];
    digits = [[NSNumberFormatter alloc] init];
    digits.numberStyle = NSNumberFormatterNoStyle;
    digits.minimum = @(EE_UI_ZOOM_MIN);
    digits.maximum = @(EE_UI_ZOOM_MAX);
    digits.allowsFloats = NO;
    self.zoom = [NSTextField textFieldWithString:[NSString stringWithFormat:@"%d", owner.zoom]];
    self.zoom.formatter = digits;
    self.zoom.alignment = NSTextAlignmentRight;
    self.stepper = [[NSStepper alloc] initWithFrame:NSZeroRect];
    self.stepper.minValue = EE_UI_ZOOM_MIN;
    self.stepper.maxValue = EE_UI_ZOOM_MAX;
    self.stepper.increment = 1;
    self.stepper.valueWraps = NO;
    self.stepper.integerValue = owner.zoom;
    self.stepper.target = self;
    self.stepper.action = @selector(stepped:);
    about = [NSTextField wrappingLabelWithString:@"Hart Verity logs: a task is a test task when its name holds one of "
                                                 @"these words (comma separated; empty for the built-in list):"];
    about.preferredMaxLayoutWidth = 404;
    self.words = [NSTextField textFieldWithString:ns_utf8(EeUiAuditOptions_WordsText(&o))];
    ok = [NSButton buttonWithTitle:@"OK" target:self action:@selector(ok:)];
    ok.keyEquivalent = @"\r";
    cancel = [NSButton buttonWithTitle:@"Cancel" target:self action:@selector(cancel:)];
    cancel.keyEquivalent = @"\033";
    for (NSView *sub in @[ zoomLabel, self.zoom, self.stepper, about, self.words, ok, cancel ])
    {
        sub.translatesAutoresizingMaskIntoConstraints = NO;
        [v addSubview:sub];
    }
    [NSLayoutConstraint activateConstraints:@[
        [self.zoom.topAnchor constraintEqualToAnchor:v.topAnchor constant:18],
        [zoomLabel.leadingAnchor constraintEqualToAnchor:v.leadingAnchor constant:18],
        [zoomLabel.centerYAnchor constraintEqualToAnchor:self.zoom.centerYAnchor],
        [self.zoom.leadingAnchor constraintEqualToAnchor:zoomLabel.trailingAnchor constant:8],
        [self.zoom.widthAnchor constraintEqualToConstant:52],
        [self.stepper.leadingAnchor constraintEqualToAnchor:self.zoom.trailingAnchor constant:2],
        [self.stepper.centerYAnchor constraintEqualToAnchor:self.zoom.centerYAnchor],
        [about.topAnchor constraintEqualToAnchor:self.zoom.bottomAnchor constant:14],
        [about.leadingAnchor constraintEqualToAnchor:zoomLabel.leadingAnchor],
        [about.trailingAnchor constraintEqualToAnchor:v.trailingAnchor constant:-18],
        [self.words.topAnchor constraintEqualToAnchor:about.bottomAnchor constant:8],
        [self.words.leadingAnchor constraintEqualToAnchor:zoomLabel.leadingAnchor],
        [self.words.trailingAnchor constraintEqualToAnchor:v.trailingAnchor constant:-18],
        [cancel.topAnchor constraintEqualToAnchor:self.words.bottomAnchor constant:20],
        [cancel.bottomAnchor constraintEqualToAnchor:v.bottomAnchor constant:-16],
        [cancel.trailingAnchor constraintEqualToAnchor:v.trailingAnchor constant:-16],
        [ok.centerYAnchor constraintEqualToAnchor:cancel.centerYAnchor],
        [ok.trailingAnchor constraintEqualToAnchor:cancel.leadingAnchor constant:-8],
        [ok.widthAnchor constraintEqualToAnchor:cancel.widthAnchor],
    ]];
    [self.sheet makeFirstResponder:self.zoom]; /* (Windows' focus, the zoom) */
    return self;
}

- (void)stepped:(id)sender
{
    self.zoom.integerValue = self.stepper.integerValue;
}

- (void)close
{
    [self.owner.window endSheet:self.sheet];
    self.owner.optionsSheet = nil;
}

- (void)ok:(id)sender
{
    EeAuditWindow *owner = self.owner;
    /* (Windows keeps the zoom when the box holds no number) */
    int zoom = self.zoom.stringValue.length > 0 ? (int)self.zoom.integerValue : owner.zoom;
    NSString *words = self.words.stringValue;
    [self close];
    [owner setZoom:zoom words:words save:YES];
}

- (void)cancel:(id)sender
{
    [self close];
}

@end

@implementation EeAuditWindow

/* the Window menu's facts (Windows' EeWin_Describe) */
- (int)eeWinKind
{
    return EE_UI_WIN_AUDIT;
}

- (NSString *)eeWinPath
{
    return ns_utf8(EeUiAudit_Path(self.aud));
}

- (long long)eeWinRecords
{
    return (long long)EeUiAudit_Rows(self.aud);
}

- (NSFont *)listFont
{
    /* (as the voter list's: the system font with digits of one width) */
    return [NSFont monospacedDigitSystemFontOfSize:NSFont.smallSystemFontSize * self.zoom / 100.0
                                            weight:NSFontWeightRegular];
}

/* the view's columns at Windows' widths for the zoom (wider when the heading or the text it
 * shows needs it), made again for each view; its rows, arrow and status line */
- (void)rebuildColumns
{
    NSFont *font = [self listFont];
    uint32_t c, nc = EeUiAudit_Columns(self.aud);
    while (self.table.tableColumns.count > 0)
    {
        [self.table removeTableColumn:self.table.tableColumns.lastObject];
    }
    for (c = 0; c < nc; c++)
    {
        NSTableColumn *col = [[NSTableColumn alloc] initWithIdentifier:[NSString stringWithFormat:@"%u", c]];
        NSTextFieldCell *cell = [[NSTextFieldCell alloc] initTextCell:@""];
        NSString *title = ns_utf8(EeUiAudit_ColumnTitle(self.aud, c));
        /* (the heading keeps its size at any zoom, as in the voter list) */
        CGFloat need = [title sizeWithAttributes:@{NSFontAttributeName : col.headerCell.font}].width + 24;
        if (EeUiAudit_ColumnFit(self.aud, c) != NULL)
        {
            NSString *fit = ns_utf8(EeUiAudit_ColumnFit(self.aud, c));
            /* (a bold red row's text a tenth wider) */
            need = MAX(need, [fit sizeWithAttributes:@{NSFontAttributeName : font}].width * 1.1 + 12);
        }
        col.title = title;
        cell.font = font;
        cell.lineBreakMode = NSLineBreakByTruncatingTail;
        cell.alignment = EeUiAudit_ColumnRight(self.aud, c) ? NSTextAlignmentRight : NSTextAlignmentLeft;
        col.dataCell = cell;
        col.minWidth = 30;
        col.resizingMask = NSTableColumnUserResizingMask;
        col.width = MAX(need, EeUiAudit_ColumnWidth(self.aud, c) * self.zoom / 100.0);
        [self.table addTableColumn:col];
    }
    self.table.rowHeight = font.boundingRectForFont.size.height + 3;
    [self showSortArrow];
    [self.table deselectAll:nil];
    [self.table reloadData];
    [self showStatus];
}

- (void)showStatus
{
    NSInteger row = self.table.selectedRow;
    self.status.stringValue = ns_utf8(EeUiAudit_StatusText(self.aud));
    self.selection.stringValue = ns_utf8(EeUiAudit_SelectionText(self.aud, (long)row));
}

- (instancetype)initWithAudit:(EeUiAudit *)aud snapshot:(EeAuditSnapshot *)snap
{
    NSScrollView *scroll;
    NSView *content;
    NSBox *line;
    EeUiAuditOptions opts;
    self = [super init];
    if (self == nil)
    {
        EeUiAudit_Free(aud);
        return nil;
    }
    self.aud = aud;
    self.snap = snap;
    self.reports = [NSMutableDictionary dictionary];
    EeUiAuditOptions_Load(&opts);
    self.zoom = opts.zoom_percent;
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
    self.table.target = self;
    self.table.doubleAction = @selector(doubleClicked:);
    self.table.menu = [[NSMenu alloc] initWithTitle:@""];
    self.table.menu.delegate = self;

    self.window = [[NSWindow alloc]
        initWithContentRect:NSMakeRect(0, 0, 1240, 660) /* (Windows' size) */
                  styleMask:NSWindowStyleMaskTitled | NSWindowStyleMaskClosable | NSWindowStyleMaskMiniaturizable |
                            NSWindowStyleMaskResizable
                    backing:NSBackingStoreBuffered
                      defer:NO];
    self.window.title = ns_utf8(EeUiAudit_WindowTitle(aud));
    self.window.delegate = self;
    self.window.releasedWhenClosed = NO;
    self.window.tabbingMode = NSWindowTabbingModeDisallowed;
    [self.window center];
    if (g_audits.count > 0)
    {
        NSRect last = g_audits.lastObject.window.frame;
        [self.window setFrameTopLeftPoint:NSMakePoint(NSMinX(last) + 24, NSMaxY(last) - 24)];
    }
    content = self.window.contentView;
    scroll = [[NSScrollView alloc] initWithFrame:NSZeroRect];
    scroll.documentView = self.table;
    scroll.hasVerticalScroller = YES;
    scroll.hasHorizontalScroller = YES;
    scroll.translatesAutoresizingMaskIntoConstraints = NO;
    /* the status bar in Windows' two parts: the logs, then (300 points) the focused row's copy */
    self.status = [NSTextField labelWithString:@""];
    self.status.lineBreakMode = NSLineBreakByTruncatingTail;
    self.status.translatesAutoresizingMaskIntoConstraints = NO;
    [self.status setContentCompressionResistancePriority:NSLayoutPriorityDefaultLow
                                          forOrientation:NSLayoutConstraintOrientationHorizontal];
    self.selection = [NSTextField labelWithString:@""];
    self.selection.lineBreakMode = NSLineBreakByTruncatingTail;
    self.selection.translatesAutoresizingMaskIntoConstraints = NO;
    line = [[NSBox alloc] initWithFrame:NSZeroRect];
    line.boxType = NSBoxSeparator;
    line.translatesAutoresizingMaskIntoConstraints = NO;
    [content addSubview:scroll];
    [content addSubview:self.status];
    [content addSubview:line];
    [content addSubview:self.selection];
    [NSLayoutConstraint activateConstraints:@[
        [scroll.topAnchor constraintEqualToAnchor:content.topAnchor],
        [scroll.leadingAnchor constraintEqualToAnchor:content.leadingAnchor],
        [scroll.trailingAnchor constraintEqualToAnchor:content.trailingAnchor],
        [scroll.bottomAnchor constraintEqualToAnchor:self.status.topAnchor constant:-6],
        [self.status.leadingAnchor constraintEqualToAnchor:content.leadingAnchor constant:10],
        [self.status.trailingAnchor constraintEqualToAnchor:line.leadingAnchor constant:-8],
        [self.status.bottomAnchor constraintEqualToAnchor:content.bottomAnchor constant:-6],
        [line.widthAnchor constraintEqualToConstant:1],
        [line.topAnchor constraintEqualToAnchor:self.status.topAnchor],
        [line.bottomAnchor constraintEqualToAnchor:self.status.bottomAnchor],
        [self.selection.leadingAnchor constraintEqualToAnchor:line.trailingAnchor constant:8],
        [self.selection.widthAnchor constraintEqualToConstant:300],
        [self.selection.trailingAnchor constraintEqualToAnchor:content.trailingAnchor constant:-10],
        [self.selection.centerYAnchor constraintEqualToAnchor:self.status.centerYAnchor],
    ]];
    [self rebuildColumns];
    if (g_audits == nil)
    {
        g_audits = [NSMutableArray array];
    }
    [g_audits addObject:self];
    [self.window makeKeyAndOrderFront:nil];
    [self.window makeFirstResponder:self.table];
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
    EeUiAudit_Free(_aud);
}

- (void)windowWillClose:(NSNotification *)note
{
    /* (its reports close with it, as on Windows) */
    for (EeAuditReportWindow *r in self.reports.allValues)
    {
        [r close];
    }
    dispatch_async(dispatch_get_main_queue(), ^{
      /* (kept until its window has finished closing) */
      [g_audits removeObject:self];
    });
}

+ (BOOL)isAuditDelegate:(id)d
{
    return [d isKindOfClass:[EeAuditWindow class]] || [d isKindOfClass:[EeAuditReportWindow class]];
}

+ (EeAuditWindow *)frontWindow
{
    id d = NSApp.mainWindow.delegate;
    return [d isKindOfClass:[EeAuditWindow class]] ? d : nil;
}

/* ---- the table: cells on demand, the rows' colors, sorting by a heading ---- */

- (NSInteger)numberOfRowsInTableView:(NSTableView *)tableView
{
    return EeUiAudit_Rows(self.aud);
}

- (id)tableView:(NSTableView *)tableView objectValueForTableColumn:(NSTableColumn *)column row:(NSInteger)row
{
    char cell[2048];
    return ns_utf8(
        EeUiAudit_Cell(self.aud, (uint32_t)row, (uint32_t)column.identifier.integerValue, cell, sizeof(cell)));
}

- (BOOL)tableView:(NSTableView *)tableView shouldEditTableColumn:(NSTableColumn *)column row:(NSInteger)row
{
    return NO;
}

/* Windows' custom draw: an event the final copy of its log lacks in bold red, a batch that no
 * longer counts in grey (a selected row in the selection's colors) */
- (void)tableView:(NSTableView *)tableView
    willDisplayCell:(id)cell
     forTableColumn:(NSTableColumn *)column
                row:(NSInteger)row
{
    NSTextFieldCell *c = cell;
    int style = EeUiAudit_RowStyle(self.aud, (uint32_t)row);
    BOOL selected = [tableView isRowSelected:row];
    NSFont *font = [self listFont];
    c.font = style == EE_UI_AUDIT_ROW_LACKING ? [NSFont monospacedDigitSystemFontOfSize:font.pointSize
                                                                                 weight:NSFontWeightBold]
                                              : font;
    c.textColor = selected                              ? NSColor.controlTextColor
                  : style == EE_UI_AUDIT_ROW_LACKING    ? [NSColor colorWithSRGBRed:192 / 255.0
                                                                           green:0
                                                                            blue:0
                                                                           alpha:1]
                  : style == EE_UI_AUDIT_ROW_GREY ? [NSColor colorWithSRGBRed:0.5 green:0.5 blue:0.5 alpha:1]
                                                        : NSColor.controlTextColor;
}

/* the second part of the status line follows the focused row */
- (void)tableViewSelectionDidChange:(NSNotification *)note
{
    self.selection.stringValue = ns_utf8(EeUiAudit_SelectionText(self.aud, (long)self.table.selectedRow));
}

/* the heading's arrow where the rows are sorted (none in printed order) */
- (void)showSortArrow
{
    int asc = 1, sorted = EeUiAudit_SortColumn(self.aud, &asc);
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

/* a heading click, as on Windows: the same column again turns the order around */
- (void)clickColumn:(uint32_t)column
{
    EeUiAudit_ClickHeading(self.aud, column);
    [self showSortArrow];
    [self.table deselectAll:nil];
    [self.table reloadData];
    [self showStatus];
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
    text = EeUiAudit_CopyText(self.aud, (const uint32_t *)rows.bytes, (uint32_t)(rows.length / sizeof(uint32_t)));
    if (text != NULL)
    {
        [NSPasteboard.generalPasteboard clearContents];
        [NSPasteboard.generalPasteboard setString:ns_utf8(text) forType:NSPasteboardTypeString];
        free(text);
    }
}

- (void)alert:(NSString *)message
{
    NSAlert *a = [[NSAlert alloc] init];
    a.messageText = message;
    if (self.window.attachedSheet == nil)
    {
        [a beginSheetModalForWindow:self.window completionHandler:nil];
    }
}

/* Go to Event (Windows' Aud_GotoBatchEvent): the merged Events view, the batch's commit
 * selected and shown */
- (void)gotoEventOfRow:(NSInteger)row
{
    int hidden = 0;
    long at;
    if (row < 0 || !EeUiAudit_RowIsBatch(self.aud, (uint32_t)row))
    {
        return;
    }
    at = EeUiAudit_GotoEvent(self.aud, (uint32_t)row, &hidden);
    [self showEvent:at hidden:hidden];
}

/* the Events view after a Go to Event: row @p at selected and shown, the window in front (or
 * Windows' message when the filter hides it) */
- (void)showEvent:(long)at hidden:(int)hidden
{
    [self rebuildColumns];
    if (at >= 0)
    {
        [self.table selectRowIndexes:[NSIndexSet indexSetWithIndex:(NSUInteger)at] byExtendingSelection:NO];
        [self.table scrollRowToVisible:at];
    }
    [self.window makeKeyAndOrderFront:nil];
    [self.window makeFirstResponder:self.table];
    if (at < 0 && hidden)
    {
        [self alert:@"The filter hides this event. Filter → Reset Filter shows every event."];
    }
}

- (void)doubleClicked:(id)sender
{
    if (EeUiAudit_View(self.aud) == EE_UI_AUDIT_BATCHES)
    {
        [self gotoEventOfRow:self.table.clickedRow];
    }
}

- (void)gotoEvent:(NSMenuItem *)item
{
    [self gotoEventOfRow:[item.representedObject integerValue]];
}

/* View > Events, Ballot Batches (Hart: vDrive Reads) */
- (IBAction)showAuditEvents:(id)sender
{
    if (EeUiAudit_SetView(self.aud, EE_UI_AUDIT_EVENTS))
    {
        [self rebuildColumns];
    }
}

- (IBAction)showAuditBatches:(id)sender
{
    if (EeUiAudit_SetView(self.aud, EE_UI_AUDIT_BATCHES))
    {
        [self rebuildColumns];
    }
}

/* View > Log > All, Election, Admin, VerityCount, ... (representedObject: the kind) */
- (IBAction)showAuditLog:(NSMenuItem *)sender
{
    EeUiAudit_ShowLog(self.aud, [sender.representedObject intValue]);
    [self rebuildColumns];
}

/* View > Copy > All Copies Merged (-1) or one copy as printed (representedObject) */
- (IBAction)showAuditCopy:(NSMenuItem *)sender
{
    EeUiAudit_ShowCopy(self.aud, [sender.representedObject intValue]);
    [self rebuildColumns];
}

/* View > Reset View: printed order */
- (IBAction)resetSort:(id)sender
{
    EeUiAudit_ResetView(self.aud);
    [self showSortArrow];
    [self.table deselectAll:nil];
    [self.table reloadData];
    [self showStatus];
}

/* the menu bar's View menu while this window is in front: the batches item's name, View > Log's
 * logs and View > Copy's copies (their check marks come from validateMenuItem:) */
+ (void)fillViewMenu:(NSMenu *)view
{
    EeAuditWindow *w = [EeAuditWindow frontWindow];
    NSMenuItem *batches = nil, *logs = nil, *copies = nil;
    for (NSMenuItem *item in view.itemArray)
    {
        if (item.action == @selector(showAuditBatches:))
        {
            batches = item;
        }
        else if ([item.identifier isEqualToString:@"audit-log"])
        {
            logs = item;
        }
        else if ([item.identifier isEqualToString:@"audit-copy"])
        {
            copies = item;
        }
    }
    if (w == nil)
    {
        return;
    }
    batches.title = ns_utf8(EeUiAudit_BatchesMenuText(w.aud));
    if (logs != nil)
    {
        NSMenu *m = [[NSMenu alloc] initWithTitle:@"Log"];
        int kinds[8];
        uint32_t i, n = EeUiAudit_LogItems(w.aud, kinds, 8);
        for (i = 0; i < n; i++)
        {
            NSMenuItem *item = [m addItemWithTitle:ns_utf8(EeUiAudit_LogItemText(kinds[i]))
                                            action:@selector(showAuditLog:)
                                     keyEquivalent:@""];
            item.representedObject = @(kinds[i]);
        }
        logs.submenu = m;
    }
    if (copies != nil)
    {
        NSMenu *m = [[NSMenu alloc] initWithTitle:@"Copy"];
        uint32_t i, n = EeUiAudit_CopyItems(w.aud);
        [m addItemWithTitle:@"All Copies Merged" action:@selector(showAuditCopy:) keyEquivalent:@""]
            .representedObject = @(-1);
        for (i = 0; i < n; i++)
        {
            char label[800];
            if (EeUiAudit_CopyItemNewLog(w.aud, i))
            {
                [m addItem:[NSMenuItem separatorItem]];
            }
            EeUiAudit_CopyItemText(w.aud, i, label, sizeof(label));
            [m addItemWithTitle:ns_utf8(label) action:@selector(showAuditCopy:) keyEquivalent:@""]
                .representedObject = @((int)i);
        }
        copies.submenu = m;
    }
}

/* the right-click menu, as on Windows: Copy; Export Selected...; Go to Event on a batch (the row clicked
 * selected first) */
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
    if (EeUiAudit_RowIsBatch(self.aud, (uint32_t)row))
    {
        NSMenuItem *item;
        [menu addItem:[NSMenuItem separatorItem]];
        item = [menu addItemWithTitle:@"Go to Event" action:@selector(gotoEvent:) keyEquivalent:@""];
        item.target = self;
        item.representedObject = @(row);
    }
}

/* Windows' WM_INITMENUPOPUP: the check marks and grayed items */
- (BOOL)validateMenuItem:(NSMenuItem *)item
{
    if (item.action == @selector(copy:))
    {
        return self.table.numberOfSelectedRows > 0;
    }
    if (item.action == @selector(exportSelected:))
    {
        return self.window.attachedSheet == nil && self.table.numberOfSelectedRows > 0;
    }
    if (item.action == @selector(exportAudit:))
    {
        return self.window.attachedSheet == nil;
    }
    if (item.action == @selector(showOptions:))
    {
        /* (Windows: any time) */
        return self.optionsSheet == nil && self.window.attachedSheet == nil;
    }
    if (item.action == @selector(checkFromMenu:) || item.action == @selector(checkFromOtherMenu:))
    {
        return item.representedObject != nil; /* (a Compare menu's window) */
    }
    if (item.action == @selector(showAuditEvents:))
    {
        item.state = EeUiAudit_View(self.aud) == EE_UI_AUDIT_EVENTS ? NSControlStateValueOn : NSControlStateValueOff;
        return YES;
    }
    if (item.action == @selector(showAuditBatches:))
    {
        item.state = EeUiAudit_View(self.aud) == EE_UI_AUDIT_BATCHES ? NSControlStateValueOn : NSControlStateValueOff;
        return EeUiAudit_HasBatches(self.aud);
    }
    if (item.action == @selector(showAuditLog:))
    {
        int kind = [item.representedObject intValue];
        item.state = EeUiAudit_LogItemChecked(self.aud, kind) ? NSControlStateValueOn : NSControlStateValueOff;
        return EeUiAudit_LogItemEnabled(self.aud, kind);
    }
    if (item.action == @selector(showAuditCopy:))
    {
        item.state = EeUiAudit_CopyItemChecked(self.aud, [item.representedObject intValue]) ? NSControlStateValueOn
                                                                                            : NSControlStateValueOff;
        return YES;
    }
    if (item.action == @selector(resetSort:))
    {
        return EeUiAudit_IsSorted(self.aud);
    }
    if (item.action == @selector(showFilter:))
    {
        return self.window.attachedSheet == nil;
    }
    if (item.action == @selector(selectSession:))
    {
        item.title = ns_utf8(EeUiAudit_SelectSessionText(self.aud)); /* (Hart: Select Task...) */
        return EeUiAudit_Session(self.aud) >= 0;
    }
    if (item.action == @selector(resetFilter:))
    {
        /* (grayed while there are no rules, as on Windows) */
        return self.window.attachedSheet == nil && EeUiAudit_RuleCount(self.aud) > 0;
    }
    return YES;
}

/* ---- Reports (Windows' Copies Check..., Ballot Accounting..., L&A Testing Timeline..., Notable
 * Events..., Users and Workstations...) ---- */

- (int)zoomPercent
{
    return self.zoom;
}

- (EeUiAudit *)records
{
    return self.aud;
}

/* another session shown (Use This Session): Ballot Batches and an open Ballot Accounting follow
 * (Windows' Aud_SetSession) */
- (void)sessionChanged
{
    EeAuditReportWindow *acct = self.reports[@(EE_UI_AUDREP_ACCT)];
    if (EeUiAudit_View(self.aud) == EE_UI_AUDIT_BATCHES)
    {
        [self rebuildColumns];
    }
    else
    {
        [self showStatus];
    }
    if (acct != nil)
    {
        EeUiAuditReport_Refresh(acct.rep);
        [acct rebuild];
    }
}

- (void)reportClosed:(EeAuditReportWindow *)report
{
    for (NSNumber *k in self.reports.allKeys)
    {
        if (self.reports[k] == report)
        {
            [self.reports removeObjectForKey:k];
        }
    }
}

/* Reports > <kind> (Windows' App_ShowAuditReport): its window, or the open one brought forward
 * (Ballot Accounting, Notable Events on tab @p tab; -1 keeps the tab it shows) */
- (void)showReport:(int)kind tab:(int)tab
{
    EeAuditReportWindow *r = self.reports[@(kind)];
    EeUiAuditReport *rep;
    if (r != nil)
    {
        if (tab >= 0 && EeUiAuditReport_SetTab(r.rep, tab))
        {
            [r rebuild];
        }
        [r.window makeKeyAndOrderFront:nil];
        return;
    }
    rep = EeUiAudit_Report(self.aud, kind, tab >= 0 ? tab : EE_UI_AUDTAB_SESSIONS);
    if (rep == NULL)
    {
        [self alert:@"Out of memory."];
        return;
    }
    r = [[EeAuditReportWindow alloc] initWithOwner:self report:rep];
    if (r != nil)
    {
        self.reports[@(kind)] = r;
    }
}

- (IBAction)showCopiesCheck:(id)sender
{
    [self showReport:EE_UI_AUDREP_COPIES tab:-1];
}

- (IBAction)showBallotAccounting:(id)sender
{
    [self showReport:EE_UI_AUDREP_ACCT tab:-1];
}

- (IBAction)showTimeline:(id)sender
{
    [self showReport:EE_UI_AUDREP_TIMELINE tab:-1];
}

/* (as on Windows: on its Categories tab) */
- (IBAction)showNotableEvents:(id)sender
{
    [self showReport:EE_UI_AUDREP_NOTABLE tab:EE_UI_AUDTAB_CATEGORIES];
}

- (IBAction)showUsersReport:(id)sender
{
    [self showReport:EE_UI_AUDREP_USERS tab:-1];
}

/* Reports > Select Session... (Hart: Select Task...): Ballot Accounting on its first tab */
- (IBAction)selectSession:(id)sender
{
    [self showReport:EE_UI_AUDREP_ACCT tab:EE_UI_AUDTAB_SESSIONS];
}

/* ---- Filter (Windows' "Election Explorer Audit Log Filter", the shared Filter sheet) ---- */

/* the rules applied (OK, Apply, Reset Filter): the rows shown, in the sort order */
- (void)setRules:(const EeUiRule *)rules count:(NSUInteger)n
{
    if (!EeUiAudit_SetRules(self.aud, rules, (uint32_t)n))
    {
        [self alert:@"Out of memory."];
    }
    [self.table deselectAll:nil];
    [self.table reloadData];
    [self showStatus];
}

/* Filter > Filter... (Cmd-L, as Ctrl+L on Windows) */
- (IBAction)showFilter:(id)sender
{
    uint32_t i, n = EeUiAudit_RuleCount(self.aud);
    NSMutableData *rules = [NSMutableData dataWithLength:n * sizeof(EeUiRule)];
    if (self.filterSheet != nil || self.window.attachedSheet != nil)
    {
        return;
    }
    for (i = 0; i < n; i++)
    {
        EeUiAudit_GetRule(self.aud, i, (EeUiRule *)rules.mutableBytes + i);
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
    return @"Election Explorer Audit Log Filter";
}

- (NSString *)filterPrompt
{
    return @"Show events (and ballot batches) matching these conditions:";
}

- (uint32_t)filterColumnCount
{
    return EE_UI_AUDF_COUNT;
}

- (const char *)filterColumnTitle:(uint32_t)column
{
    return EeUiAudit_FilterColumnTitle(column);
}

- (unsigned)filterRelations:(uint32_t)column
{
    return EeUiAudit_FilterRelations(column);
}

- (const char *)filterRelationText:(int)relation column:(uint32_t)column
{
    return EeUiAudit_RelationText(relation);
}

- (BOOL)filterTyped:(uint32_t)column
{
    return EeUiAudit_FilterTyped(column) != 0;
}

/* the column's values to choose from (a Timestamp's days: suggestions), or nil to type one */
- (NSArray<NSString *> *)filterValues:(uint32_t)column
{
    uint32_t i, n = 0;
    char **vals = EeUiAudit_FilterValues(self.aud, column, &n);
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
    EeUiAudit_FreeValues(vals, n);
    return out;
}

- (BOOL)filterRule:(const EeUiRule *)rule isValid:(char *)why cap:(size_t)cap
{
    return EeUiAudit_RuleIsValid(rule, why, cap) != 0;
}

- (void)applyFilterRules:(const EeUiRule *)rules count:(NSUInteger)n
{
    [self setRules:rules count:n];
}

- (void)filterFileName:(char *)out cap:(size_t)cap
{
    EeUiAudit_FilterFileName(self.aud, out, cap);
}

- (int)saveFilterTo:(const char *)path
              rules:(const EeUiRule *)rules
              count:(uint32_t)n
              delim:(char)delim
              error:(char *)err
                cap:(size_t)cap
{
    return EeUiAudit_SaveFilter(path, rules, n, delim, err, cap);
}

- (int)loadFilterFrom:(const char *)path
                rules:(EeUiRule **)rules
                count:(uint32_t *)n
              message:(char *)msg
                  cap:(size_t)msgcap
               detail:(char *)detail
                  cap:(size_t)detailcap
{
    return EeUiAudit_LoadFilter(path, rules, n, msg, msgcap, detail, detailcap);
}

- (void)filterSheetClosed
{
    self.filterSheet = nil;
}

/* ---- Export (Windows' File > Export... and Export Selected...: App_ExportAudit) ---- */

/* the export written to @p path, or Windows' message */
- (void)exportTo:(NSString *)path layout:(int)layout rows:(NSData *)rows delim:(char)delim
{
    char err[256];
    CFAbsoluteTime started = CFAbsoluteTimeGetCurrent();
    long wrote = EeUiAudit_Export(self.aud, path.fileSystemRepresentation, layout, rows != nil ? rows.bytes : NULL,
                                  (uint32_t)(rows.length / sizeof(uint32_t)), delim, err, sizeof(err));
    if (wrote < 0)
    {
        fprintf(stderr, "audit export: %s\n", err);
        [self alert:ns_utf8(err)];
        return;
    }
    fprintf(stderr, "exported %ld %s in %.2f s\n", wrote,
            rows == nil && layout == EE_UI_AUDIT_EXPORT_RELOAD ? "events (reloadable)" : "rows",
            CFAbsoluteTimeGetCurrent() - started);
}

/* File > Export... (in the Events view Windows' "Export the events as:" Displayed view or Reloadable, the last
 * choice first, above the file type; the Ballot Batches view as shown) or Export Selected... (the rows as shown):
 * a save sheet with Windows' suggested name */
- (void)exportRows:(BOOL)selection
{
    NSSavePanel *panel;
    NSView *extra;
    NSPopUpButton *type;
    NSButton *reload = nil;
    NSMutableData *rows = nil;
    char name[800];
    BOOL asks = !selection && EeUiAudit_ExportAsks(self.aud);
    int layout = asks ? EeUiAudit_ExportLayout() : EE_UI_AUDIT_EXPORT_VIEW;
    if (self.window.attachedSheet != nil)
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
    panel.title = asks ? @"Export Audit Log" : @"Export";
    EeUiAudit_ExportName(self.aud, layout, selection, name, sizeof(name));
    panel.nameFieldStringValue = ns_utf8(name);
    extra = [[NSView alloc] initWithFrame:NSMakeRect(0, 0, 520, asks ? 104 : 36)];
    if (asks)
    {
        NSTextField *prompt = [NSTextField labelWithString:@"Export the events as:"];
        NSButton *view =
            [NSButton radioButtonWithTitle:@"Displayed view: the rows and columns shown (filter, log, copy, sort)"
                                    target:self
                                    action:@selector(exportLayoutChosen:)];
        reload = [NSButton radioButtonWithTitle:@"Reloadable: every column, in printed order (loads back as audit logs)"
                                         target:self
                                         action:@selector(exportLayoutChosen:)];
        prompt.frame = NSMakeRect(20, 78, 480, 18);
        view.frame = NSMakeRect(28, 54, 480, 20);
        reload.frame = NSMakeRect(28, 32, 480, 20);
        view.tag = EE_UI_AUDIT_EXPORT_VIEW;
        reload.tag = EE_UI_AUDIT_EXPORT_RELOAD;
        (layout == EE_UI_AUDIT_EXPORT_RELOAD ? reload : view).state = NSControlStateValueOn;
        [extra addSubview:prompt];
        [extra addSubview:view];
        [extra addSubview:reload];
    }
    type = export_type_popup(extra, self);
    panel.accessoryView = extra;
    [panel beginSheetModalForWindow:self.window
                  completionHandler:^(NSModalResponse r) {
                    NSString *path = panel.URL.path;
                    int chosen = reload != nil && reload.state == NSControlStateValueOn ? EE_UI_AUDIT_EXPORT_RELOAD
                                                                                        : EE_UI_AUDIT_EXPORT_VIEW;
                    char delim;
                    if (r != NSModalResponseOK || path == nil)
                    {
                        return;
                    }
                    if (asks)
                    {
                        EeUiAudit_SetExportLayout(chosen); /* (kept for the next export, as on Windows) */
                    }
                    delim = export_delim(&path, type.indexOfSelectedItem);
                    dispatch_async(dispatch_get_main_queue(), ^{
                      /* (after the panel has gone, so a message can take its place) */
                      [self exportTo:path layout:chosen rows:rows delim:delim];
                    });
                  }];
}

/* a layout chosen: the suggested name follows it (a name the user typed stays) */
- (void)exportLayoutChosen:(NSButton *)sender
{
    NSSavePanel *panel = (NSSavePanel *)sender.window;
    char other[800], name[800];
    NSString *ext, *current;
    if (![panel isKindOfClass:[NSSavePanel class]])
    {
        return;
    }
    current = panel.nameFieldStringValue;
    ext = current.pathExtension.length > 0 ? current.pathExtension : @"csv";
    EeUiAudit_ExportName(self.aud,
                         sender.tag == EE_UI_AUDIT_EXPORT_RELOAD ? EE_UI_AUDIT_EXPORT_VIEW
                                                                 : EE_UI_AUDIT_EXPORT_RELOAD,
                         0, other, sizeof(other));
    if ([ns_utf8(other).stringByDeletingPathExtension isEqualToString:current.stringByDeletingPathExtension])
    {
        EeUiAudit_ExportName(self.aud, (int)sender.tag, 0, name, sizeof(name));
        panel.nameFieldStringValue = [ns_utf8(name).stringByDeletingPathExtension stringByAppendingPathExtension:ext];
    }
}

- (void)exportTypeChanged:(NSPopUpButton *)type
{
    export_type_changed(type);
}

- (IBAction)exportAudit:(id)sender
{
    [self exportRows:NO];
}

- (IBAction)exportSelected:(id)sender
{
    [self exportRows:YES];
}

/* ---- Settings (Windows' Edit > Options...: App_ShowAuditOptions) ---- */

- (IBAction)showOptions:(id)sender
{
    if (self.optionsSheet != nil || self.window.attachedSheet != nil)
    {
        return;
    }
    self.optionsSheet = [[EeAuditOptionsSheet alloc] initWithOwner:self];
    [self.window beginSheet:self.optionsSheet.sheet completionHandler:nil];
}

/* the Settings sheet's OK (and --zoom, --test-words): Windows' App_ShowAuditOptions. Words that changed are saved
 * and, for Hart logs, the window counts again (Aud_Recount; other windows when opened again); a new zoom is this
 * window's and its reports' (and the next windows'). @p words nil keeps them; @p save NO (the command line) keeps
 * them for this run only. */
- (void)setZoom:(int)zoom words:(NSString *)words save:(BOOL)save
{
    EeUiAuditOptions saved, o;
    BOOL wordsChanged, zoomChanged, recounted = NO;
    EeUiAuditOptions_Load(&saved);
    o = saved;
    if (words != nil)
    {
        EeUiAuditOptions_SetWords(&o, words.UTF8String);
    }
    zoom = EeUiOptions_ClampZoom(zoom);
    wordsChanged = strcmp(o.test_words, saved.test_words) != 0;
    zoomChanged = zoom != self.zoom;
    if (zoomChanged)
    {
        o.zoom_percent = zoom;
    }
    if (save && (wordsChanged || zoomChanged))
    {
        if (!EeUiAuditOptions_Save(&o))
        {
            fprintf(stderr, "could not save the options\n");
        }
    }
    else if (wordsChanged)
    {
        EeUiAuditOptions_Use(&o);
    }
    if (wordsChanged)
    {
        recounted = EeUiAudit_Recount(self.aud) != 0;
    }
    if (zoomChanged)
    {
        self.zoom = zoom;
    }
    if (!recounted && !zoomChanged)
    {
        return;
    }
    [self rebuildColumns]; /* (Windows' Aud_Rebuild: the widths follow the zoom) */
    for (EeAuditReportWindow *r in self.reports.allValues)
    {
        if (recounted)
        {
            EeUiAuditReport_Refresh(r.rep);
        }
        [r rebuild];
    }
}

/* ---- Compare (Windows' Compare > Check Ballot Counts with <window>: the Ballot Reconciliation, one per
 * audit window, made again by each check) ---- */

/* the message of a check over @p from (a sheet, unless one is open) */
static void check_alert(NSWindow *from, const char *message)
{
    NSAlert *a = [[NSAlert alloc] init];
    a.messageText = ns_utf8(message);
    if (from != nil && from.attachedSheet == nil)
    {
        [a beginSheetModalForWindow:from completionHandler:nil];
    }
}

/* Check Ballot Counts (Windows' App_RunBallotRecon): this window's EMS ballots against @p other (an
 * EeCvrWindow or EeResultsWindow) in its Ballot Reconciliation; a message over @p from, the window whose
 * menu ran it; the report's window, or nil */
- (EeAuditReportWindow *)checkBallotCountsWith:(id)other from:(NSWindow *)from
{
    EeAuditReportWindow *r = self.reports[@(EE_UI_AUDREP_RECON)];
    EeUiAuditReport *rep = r != nil ? r.rep : NULL;
    const EeUiCvr *cvr = NULL;
    const EeUiResults *res = NULL;
    NSWindow *ow;
    char err[300];
    if ([other isKindOfClass:[EeCvrWindow class]])
    {
        cvr = [(EeCvrWindow *)other records];
        ow = ((EeCvrWindow *)other).window;
    }
    else if ([other isKindOfClass:[EeResultsWindow class]])
    {
        res = [(EeResultsWindow *)other results];
        ow = ((EeResultsWindow *)other).window;
    }
    else
    {
        return nil;
    }
    if (!EeUiAudit_CheckBallotCounts(self.aud, cvr, res, ow.title.UTF8String, &rep, err, sizeof(err)))
    {
        if (err[0] != '\0')
        {
            check_alert(from ?: self.window, err);
        }
        return nil;
    }
    if (r != nil)
    {
        [r rebuild]; /* (its new figures and title) */
        [r.window makeKeyAndOrderFront:nil];
    }
    else
    {
        r = [[EeAuditReportWindow alloc] initWithOwner:self report:rep];
        if (r != nil)
        {
            self.reports[@(EE_UI_AUDREP_RECON)] = r;
        }
    }
    fprintf(stderr, "checked ballot counts: %s | %u rows\n", EeUiAuditReport_Title(rep), EeUiAuditReport_Rows(rep));
    return r;
}

/* this window's Compare menu: Check Ballot Counts with <results or CVR window> */
- (void)checkFromMenu:(NSMenuItem *)item
{
    [self checkBallotCountsWith:item.representedObject from:self.window];
}

/* a results or CVR window's Compare menu: Check Ballot Counts with <this window> */
- (void)checkFromOtherMenu:(NSMenuItem *)item
{
    id other = item.representedObject;
    [self checkBallotCountsWith:other from:[other window]];
}

+ (void)fillCompareMenu:(NSMenu *)menu
{
    EeAuditWindow *w = [EeAuditWindow frontWindow];
    char label[600];
    [menu removeAllItems];
    for (EeResultsWindow *o in [EeResultsWindow openWindows])
    {
        NSMenuItem *item;
        if (!(o.window.visible || o.window.miniaturized))
        {
            continue;
        }
        EeUiAudit_CheckMenuLabel(EeUiResults_WindowTitle([o results]), label, sizeof(label));
        item = [menu addItemWithTitle:ns_utf8(label) action:@selector(checkFromMenu:) keyEquivalent:@""];
        item.target = w;
        item.representedObject = w != nil ? o : nil;
        item.enabled = w != nil;
    }
    for (EeCvrWindow *o in [EeCvrWindow openWindows])
    {
        NSMenuItem *item;
        EeUiAudit_CheckMenuLabel(EeUiCvr_WindowTitle([o records]), label, sizeof(label));
        item = [menu addItemWithTitle:ns_utf8(label) action:@selector(checkFromMenu:) keyEquivalent:@""];
        item.target = w;
        item.representedObject = w != nil ? o : nil;
        item.enabled = w != nil;
    }
    if (menu.numberOfItems == 0)
    {
        EeUiAudit_CheckMenuLabel(NULL, label, sizeof(label));
        [menu addItemWithTitle:ns_utf8(label) action:NULL keyEquivalent:@""].enabled = NO;
    }
}

+ (void)addCheckItemsTo:(NSMenu *)menu from:(id)from
{
    char label[600];
    for (EeAuditWindow *a in g_audits)
    {
        NSMenuItem *item;
        if (!(a.window.visible || a.window.miniaturized))
        {
            continue;
        }
        EeUiAudit_CheckMenuLabel(EeUiAudit_WindowTitle(a.aud), label, sizeof(label));
        item = [menu addItemWithTitle:ns_utf8(label) action:@selector(checkFromOtherMenu:) keyEquivalent:@""];
        item.target = a;
        item.representedObject = from;
        item.enabled = from != nil;
    }
}

/* ---- --snapshot ---- */

- (void)snapshotActions
{
    EeAuditSnapshot *s = self.snap;
    if (s.zoom > 0 || s.testWords != nil)
    {
        /* --zoom / --test-words: as the Settings sheet's OK sets them, but not saved */
        [self setZoom:s.zoom > 0 ? s.zoom : self.zoom words:s.testWords save:NO];
    }
    if (s.log != nil)
    {
        int kinds[8];
        uint32_t n = EeUiAudit_LogItems(self.aud, kinds, 8), i;
        for (i = 0; i < n; i++)
        {
            if ([ns_utf8(EeUiAudit_LogItemText(kinds[i])) caseInsensitiveCompare:s.log] == NSOrderedSame)
            {
                EeUiAudit_ShowLog(self.aud, kinds[i]);
            }
        }
    }
    if (s.copy >= 0)
    {
        EeUiAudit_ShowCopy(self.aud, s.copy);
    }
    if (s.view >= 0)
    {
        EeUiAudit_SetView(self.aud, s.view);
    }
    if (s.report < 0 && s.sort >= 0 && (uint32_t)s.sort < EeUiAudit_Columns(self.aud))
    {
        int asc = 1, k;
        for (k = 0; k < 2; k++)
        {
            /* (a heading click; a second when the first sorted the other way) */
            EeUiAudit_ClickHeading(self.aud, (uint32_t)s.sort);
            if (EeUiAudit_SortColumn(self.aud, &asc) == s.sort && (asc != 0) == (s.ascending != 0))
            {
                break;
            }
        }
    }
    if (s.rules.count > 0)
    {
        /* --include / --exclude <column><op><value>: rules, as the Filter sheet's OK applies them */
        NSMutableData *rules = [NSMutableData data];
        for (NSString *q in s.rules)
        {
            EeUiRule r;
            if (EeUiAudit_ParseRule(q.UTF8String + 1, &r))
            {
                r.exclude = [q hasPrefix:@"-"];
                [rules appendBytes:&r length:sizeof(r)];
            }
            else
            {
                fprintf(stderr, "not a rule: %s\n", q.UTF8String + 1);
            }
        }
        EeUiAudit_SetRules(self.aud, (const EeUiRule *)rules.bytes, (uint32_t)(rules.length / sizeof(EeUiRule)));
    }
    [self rebuildColumns];
    if (s.gotoEvent >= 0)
    {
        [self gotoEventOfRow:s.gotoEvent];
    }
    else if (s.select >= 0 && (uint32_t)s.select < EeUiAudit_Rows(self.aud))
    {
        [self.table selectRowIndexes:[NSIndexSet indexSetWithIndex:(NSUInteger)s.select] byExtendingSelection:NO];
        [self.table scrollRowToVisible:s.select];
    }
    if (s.report >= 0 && s.report < EE_UI_AUDREP_COUNT)
    {
        /* --audit-report: Reports > that report (on --audit-tab), a heading click, a row
         * double-clicked */
        EeAuditReportWindow *r;
        [self showReport:s.report tab:s.reportTab];
        r = self.reports[@(s.report)];
        if (r != nil && s.sort >= 0 && (uint32_t)s.sort < EeUiAuditReport_Columns(r.rep))
        {
            int asc = 1, k;
            for (k = 0; k < 2; k++)
            {
                EeUiAuditReport_ClickHeading(r.rep, (uint32_t)s.sort);
                if (EeUiAuditReport_SortColumn(r.rep, &asc) == s.sort && (asc != 0) == (s.ascending != 0))
                {
                    break;
                }
            }
            [r rebuild];
        }
        if (r != nil && s.reportRow >= 0 && (uint32_t)s.reportRow < EeUiAuditReport_Rows(r.rep))
        {
            [r activateRow:s.reportRow];
        }
        if (r != nil)
        {
            fprintf(stderr, "report: %s | %u rows | tab %d\n", EeUiAuditReport_Title(r.rep),
                    EeUiAuditReport_Rows(r.rep), EeUiAuditReport_Tab(r.rep));
        }
    }
    fprintf(stderr, "audit status: %s | %s\n", self.status.stringValue.UTF8String,
            self.selection.stringValue.UTF8String);
    if (s.checkWith != nil)
    {
        /* --check-counts results|cvr <file>: that file in a window of its own (as Open Election Results... or
         * Open Cast Vote Records... opens it), then Check Ballot Counts with it; the PNG and --export are of
         * the Ballot Reconciliation */
        id other = s.checkCvr ? (id)[EeCvrWindow openNow:s.checkWith] : (id)[EeResultsWindow openNow:s.checkWith];
        if (other != nil && [self checkBallotCountsWith:other from:self.window] != nil)
        {
            s.report = EE_UI_AUDREP_RECON;
            [self.reports[@(EE_UI_AUDREP_RECON)].window makeKeyAndOrderFront:nil];
        }
    }
    if (s.exportTo != nil || s.exportReload != nil)
    {
        /* --export: File > Export... in the displayed view (with --audit-report, the report's Export All...);
         * --export-reloadable: Reloadable (without the sheet) */
        EeAuditReportWindow *r = s.report >= 0 ? self.reports[@(s.report)] : nil;
        if (s.exportTo != nil && r != nil)
        {
            [r exportTo:s.exportTo rows:nil delim:export_delim_of(s.exportTo)];
        }
        else if (s.exportTo != nil)
        {
            [self exportTo:s.exportTo layout:EE_UI_AUDIT_EXPORT_VIEW rows:nil delim:export_delim_of(s.exportTo)];
        }
        if (s.exportReload != nil)
        {
            [self exportTo:s.exportReload
                    layout:EE_UI_AUDIT_EXPORT_RELOAD
                      rows:nil
                     delim:export_delim_of(s.exportReload)];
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
      EeAuditReportWindow *report = s.report >= 0 ? self.reports[@(s.report)] : nil;
      NSWindow *target = self.optionsSheet != nil  ? self.optionsSheet.sheet
                         : self.filterSheet != nil ? self.filterSheet.sheet
                         : report != nil           ? report.window
                                                   : self.window;
      NSView *v = target.contentView.superview ?: target.contentView;
      NSBitmapImageRep *rep = [v bitmapImageRepForCachingDisplayInRect:v.bounds];
      [v cacheDisplayInRect:v.bounds toBitmapImageRep:rep];
      [[rep representationUsingType:NSBitmapImageFileTypePNG properties:@{}] writeToFile:s.png atomically:YES];
      if (self.optionsSheet != nil)
      {
          [self.optionsSheet close]; /* (terminate: does nothing while a sheet is open) */
      }
      if (self.filterSheet != nil)
      {
          [self.filterSheet close];
      }
      [NSApp terminate:nil];
    });
}

/* ---- loading (a background queue behind Windows' progress window, as a sheet) ---- */

typedef struct AuditLoadCx
{
    volatile int32_t cancel;
    volatile int percent; /* last shown */
    void *bar;            /* (__bridge) NSProgressIndicator */
} AuditLoadCx;

static int on_progress(void *user, unsigned percent)
{
    AuditLoadCx *cx = (AuditLoadCx *)user;
    if ((int)percent != cx->percent)
    {
        NSProgressIndicator *bar = (__bridge NSProgressIndicator *)cx->bar;
        cx->percent = (int)percent;
        dispatch_async(dispatch_get_main_queue(), ^{
          bar.doubleValue = percent;
        });
    }
    return cx->cancel == 0;
}

+ (void)openPaths:(NSArray<NSString *> *)paths over:(NSWindow *)parent snapshot:(EeAuditSnapshot *)snap
{
    NSAlert *a;
    NSProgressIndicator *bar;
    AuditLoadCx *cx;
    NSMutableArray<NSString *> *copies = [NSMutableArray arrayWithArray:paths];
    CFAbsoluteTime started = CFAbsoluteTimeGetCurrent();
    if (paths.count == 0 || (cx = (AuditLoadCx *)calloc(1, sizeof(AuditLoadCx))) == NULL)
    {
        return;
    }
    /* Windows' "Loading Audit Logs": the words, a bar and Cancel */
    a = [[NSAlert alloc] init];
    a.messageText = @"Loading audit logs…";
    bar = [[NSProgressIndicator alloc] initWithFrame:NSMakeRect(0, 0, 300, 20)];
    bar.indeterminate = NO;
    bar.minValue = 0;
    bar.maxValue = 100;
    bar.style = NSProgressIndicatorStyleBar;
    a.accessoryView = bar;
    [a addButtonWithTitle:@"Cancel"];
    cx->percent = -1;
    cx->bar = (__bridge void *)bar;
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
      EeUiAudit **out = NULL;
      uint32_t i, nout = 0;
      char err[600];
      int st = EE_UI_AUDIT_ERROR;
      NSString *errText;
      if (utf8 != NULL)
      {
          for (i = 0; i < copies.count; i++)
          {
              utf8[i] = copies[i].fileSystemRepresentation;
          }
          st = EeUiAudit_Load(utf8, (uint32_t)copies.count, on_progress, cx, &cx->cancel, &out, &nout, err,
                              sizeof(err));
          free(utf8);
      }
      else
      {
          snprintf(err, sizeof(err), "Out of memory.");
      }
      errText = ns_utf8(err); /* (a block cannot use the array) */
      fprintf(stderr, "audit: %u files, %u elections in %.2f s\n", (unsigned)copies.count, nout,
              CFAbsoluteTimeGetCurrent() - started);
      dispatch_async(dispatch_get_main_queue(), ^{
        if (parent != nil && parent.attachedSheet == a.window)
        {
            [parent endSheet:a.window returnCode:NSModalResponseStop];
        }
        free(cx);
        if (st == EE_UI_AUDIT_OK)
        {
            /* (each election in a window of its own; a snapshot is of the first) */
            uint32_t g;
            for (g = 0; g < nout; g++)
            {
                (void)[[EeAuditWindow alloc] initWithAudit:out[g] snapshot:g == 0 ? snap : nil];
            }
            free(out);
            if (snap != nil && nout == 0)
            {
                [NSApp terminate:nil];
            }
        }
        else
        {
            if (st == EE_UI_AUDIT_ERROR)
            {
                fprintf(stderr, "audit: %s\n", errText.UTF8String);
            }
            if (snap != nil)
            {
                [NSApp terminate:nil];
            }
            else if (st == EE_UI_AUDIT_ERROR)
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
        [EeAuditWindow openPaths:paths over:parent snapshot:nil];
      });
    };
    panel.allowsMultipleSelection = YES;
    panel.message = @"Choose audit logs: ES&S Electionware or Hart Verity audit log PDFs (or a ZIP holding one), "
                    @"or Election Explorer's reloadable exports (CSV, TSV).";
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
