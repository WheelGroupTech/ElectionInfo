/**
 * @file results_window.m
 * @brief The Election Results window in AppKit, as Windows' (main.c, "Election Results window
 *        (1.5)"): File > Open Election Results... loads the files behind a progress sheet with
 *        Cancel, and each election opens a window of its own: a row per contest and choice
 *        (Over Votes and Under Votes too when the files give them), View > Totals or By
 *        Precinct, Reset View, a heading click to sort (again to reverse; counts largest first),
 *        Copy (Cmd-C, or the right-click menu), File > Export Election Results... (Displayed view
 *        or All detail, chosen in the save sheet) and right-click Export Selected..., Filter...
 *        (Cmd-L; the shared Filter sheet, Windows' results rules) and Reset Filter, Reports >
 *        Display Turnout Report... (a window of a row per precinct counted: sorted by a heading
 *        click, with Copy, Include / Exclude Precinct and Export Selected... / All...) and Display
 *        Load Summary... (open by itself when the files disagree), Compare > Compare with
 *        <another results window> (a window of every figure compared, colored as on Windows,
 *        with View > Show Differences Only, Copy and File > Export Compare...), Settings...
 *        (Windows' Options: zoom, a column per vote type, the party shown first in a primary)
 *        and Windows' status line. The rows come from the engine through ee_ui_results.h (plain
 *        C). Compiled with ARC.
 */

#import "app_mac.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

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

static NSButton *sheet_button(NSString *title, id target, SEL action)
{
    NSButton *b = [NSButton buttonWithTitle:title target:target action:action];
    b.translatesAutoresizingMaskIntoConstraints = NO;
    return b;
}

@implementation EeResultsSnapshot
@end

@class EeResultsOptionsSheet;

@interface EeResultsWindow () <NSTableViewDataSource, NSTableViewDelegate, NSWindowDelegate, NSMenuDelegate,
                               NSMenuItemValidation, EeFilterHost>
@property(strong) NSTableView *table;
@property(strong) NSTextField *status;
@property(assign) EeUiResults *res;
@property(assign) int zoom;                          /* the list's text size (Settings) */
@property(strong) NSAlert *summaryAlert;             /* the Load Summary while it is open */
@property(strong) EeResultsOptionsSheet *optionsSheet; /* Settings while it is open */
@property(strong) EeFilterSheet *filterSheet;          /* the Filter sheet while it is open */
@property(strong) EeTurnoutWindow *turnout;            /* the Turnout Report while it is open */
@property(strong) EeResCompareWindow *snapCompare;     /* --compare results: its Compare window */
@property(strong) EeResultsSnapshot *snap;           /* --snapshot (nil: none) */
- (void)setOptions:(EeUiResultsOptions)o save:(BOOL)save;
- (NSFont *)listFont;
- (void)rebuildColumns;
@end

static NSMutableArray<EeResultsWindow *> *g_results; /* every open results window */

/* -------------------------------------------------------------------------- */
/* Settings (Windows' Election Results Options)                               */
/* -------------------------------------------------------------------------- */

@interface EeResultsOptionsSheet : NSObject
@property(weak) EeResultsWindow *owner;
@property(strong) NSWindow *sheet;
@property(strong) NSTextField *zoom;
@property(strong) NSStepper *stepper;
@property(strong) NSButton *voteTypes;
@property(strong) NSButton *rep;
@property(strong) NSButton *dem;
@end

@implementation EeResultsOptionsSheet

- (instancetype)initWithOwner:(EeResultsWindow *)owner
{
    NSView *v;
    NSTextField *zoomLabel, *percent, *party;
    NSButton *ok, *cancel;
    NSNumberFormatter *digits;
    self = [super init];
    if (self == nil)
    {
        return nil;
    }
    self.owner = owner;
    self.sheet = [[NSWindow alloc] initWithContentRect:NSMakeRect(0, 0, 400, 190)
                                             styleMask:NSWindowStyleMaskTitled
                                               backing:NSBackingStoreBuffered
                                                 defer:NO];
    self.sheet.title = @"Election Results Options";
    v = self.sheet.contentView;

    zoomLabel = [NSTextField labelWithString:@"Zoom:"];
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
    percent = [NSTextField labelWithString:@"%  (50–250)"];
    self.voteTypes = [NSButton checkboxWithTitle:@"Show a column for each vote type" target:nil action:nil];
    self.voteTypes.state = EeUiResults_ShowVoteTypes(owner.res) ? NSControlStateValueOn : NSControlStateValueOff;
    party = [NSTextField labelWithString:@"Party to display first in a primary:"];
    /* (radio buttons with one action are one group) */
    self.rep = [NSButton radioButtonWithTitle:@"Republican" target:self action:@selector(partyChosen:)];
    self.dem = [NSButton radioButtonWithTitle:@"Democratic" target:self action:@selector(partyChosen:)];
    (EeUiResults_PartyFirst(owner.res) == EE_UI_PARTY_DEM ? self.dem : self.rep).state = NSControlStateValueOn;
    ok = sheet_button(@"OK", self, @selector(ok:));
    ok.keyEquivalent = @"\r";
    cancel = sheet_button(@"Cancel", self, @selector(cancel:));
    cancel.keyEquivalent = @"\033";
    for (NSView *sub in @[ zoomLabel, self.zoom, self.stepper, percent, self.voteTypes, party, self.rep, self.dem ])
    {
        sub.translatesAutoresizingMaskIntoConstraints = NO;
        [v addSubview:sub];
    }
    [v addSubview:ok];
    [v addSubview:cancel];
    [NSLayoutConstraint activateConstraints:@[
        [self.zoom.topAnchor constraintEqualToAnchor:v.topAnchor constant:18],
        [zoomLabel.leadingAnchor constraintEqualToAnchor:v.leadingAnchor constant:18],
        [zoomLabel.centerYAnchor constraintEqualToAnchor:self.zoom.centerYAnchor],
        [self.zoom.leadingAnchor constraintEqualToAnchor:zoomLabel.trailingAnchor constant:8],
        [self.zoom.widthAnchor constraintEqualToConstant:52],
        [self.stepper.leadingAnchor constraintEqualToAnchor:self.zoom.trailingAnchor constant:2],
        [self.stepper.centerYAnchor constraintEqualToAnchor:self.zoom.centerYAnchor],
        [percent.leadingAnchor constraintEqualToAnchor:self.stepper.trailingAnchor constant:6],
        [percent.centerYAnchor constraintEqualToAnchor:self.zoom.centerYAnchor],
        [self.voteTypes.topAnchor constraintEqualToAnchor:self.zoom.bottomAnchor constant:14],
        [self.voteTypes.leadingAnchor constraintEqualToAnchor:zoomLabel.leadingAnchor],
        [party.topAnchor constraintEqualToAnchor:self.voteTypes.bottomAnchor constant:14],
        [party.leadingAnchor constraintEqualToAnchor:zoomLabel.leadingAnchor],
        [self.rep.topAnchor constraintEqualToAnchor:party.bottomAnchor constant:8],
        [self.rep.leadingAnchor constraintEqualToAnchor:zoomLabel.leadingAnchor constant:10],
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

- (void)stepped:(id)sender
{
    self.zoom.integerValue = self.stepper.integerValue;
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
    EeUiResultsOptions o;
    /* (Windows keeps the zoom when the box holds no number) */
    o.zoom_percent = self.zoom.stringValue.length > 0 ? (int)self.zoom.integerValue : self.owner.zoom;
    o.show_vote_types = self.voteTypes.state == NSControlStateValueOn;
    o.party_first = self.dem.state == NSControlStateValueOn ? EE_UI_PARTY_DEM : EE_UI_PARTY_REP;
    [self close];
    [self.owner setOptions:o save:YES];
}

- (void)cancel:(id)sender
{
    [self close];
}

@end

/* -------------------------------------------------------------------------- */
/* Turnout Report (Windows' Reports > Display Turnout Report...: a window of  */
/* its own, a row per precinct counted, made again with the results)         */
/* -------------------------------------------------------------------------- */

@interface EeTurnoutWindow () <NSTableViewDataSource, NSTableViewDelegate, NSWindowDelegate, NSMenuDelegate,
                               NSMenuItemValidation>
@property(weak) EeResultsWindow *owner;
@property(strong) NSWindow *window;
@property(strong) NSTableView *table;
@property(strong) NSTextField *status;
- (instancetype)initWithOwner:(EeResultsWindow *)owner;
- (void)rebuild;
- (void)clickColumn:(int)column;
- (BOOL)exportAllTo:(NSString *)path;
- (void)close;
@end

@implementation EeTurnoutWindow

/* the Window menu's facts (Windows' EeWin_Describe) */
- (int)eeWinKind
{
    return EE_UI_WIN_REPORT;
}

- (NSString *)eeWinPath
{
    return self.owner != nil ? ns_utf8(EeUiResults_Path(self.owner.res)) : nil;
}

- (long long)eeWinRecords
{
    return self.owner != nil ? (long long)EeUiResults_TurnoutRows(self.owner.res) : -1;
}

- (instancetype)initWithOwner:(EeResultsWindow *)owner
{
    NSScrollView *scroll;
    NSView *content;
    NSRect frame;
    self = [super init];
    if (self == nil)
    {
        return nil;
    }
    self.owner = owner;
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
        initWithContentRect:NSMakeRect(0, 0, EeUiResults_TurnoutWindowWidth(owner.res), 560) /* (Windows' size) */
                  styleMask:NSWindowStyleMaskTitled | NSWindowStyleMaskClosable | NSWindowStyleMaskMiniaturizable |
                            NSWindowStyleMaskResizable
                    backing:NSBackingStoreBuffered
                      defer:NO];
    self.window.title = ns_utf8(EeUiResults_TurnoutTitle(owner.res));
    self.window.delegate = self;
    self.window.releasedWhenClosed = NO;
    self.window.tabbingMode = NSWindowTabbingModeDisallowed;
    /* (as on Windows: below and right of the results window's corner, and not kept above it) */
    frame = owner.window.frame;
    [self.window setFrameTopLeftPoint:NSMakePoint(NSMinX(frame) + 40, NSMaxY(frame) - 40)];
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
    [self rebuild];
    [self.window makeKeyAndOrderFront:nil];
    [self.window makeFirstResponder:self.table];
    return self;
}

- (void)close
{
    [self.window close]; /* (windowWillClose: tells the owner) */
}

- (void)windowWillClose:(NSNotification *)note
{
    EeResultsWindow *owner = self.owner;
    dispatch_async(dispatch_get_main_queue(), ^{
      /* (kept until its window has finished closing) */
      if (owner.turnout == self)
      {
          owner.turnout = nil;
      }
    });
}

- (void)alert:(NSString *)message
{
    NSAlert *a = [[NSAlert alloc] init];
    a.messageText = message;
    [a beginSheetModalForWindow:self.window completionHandler:nil];
}

/* the report's columns (a vote type's come and go with the filter and Settings) at Windows'
 * widths for the zoom, its rows, arrow and status line (Windows' ResTurnout_Refresh) */
- (void)rebuild
{
    EeResultsWindow *owner = self.owner;
    NSFont *font = [owner listFont];
    int c, nc = EeUiResults_TurnoutColumns(owner.res);
    while (self.table.tableColumns.count > 0)
    {
        [self.table removeTableColumn:self.table.tableColumns.lastObject];
    }
    for (c = 0; c < nc; c++)
    {
        NSTableColumn *col = [[NSTableColumn alloc] initWithIdentifier:[NSString stringWithFormat:@"%d", c]];
        NSTextFieldCell *cell = [[NSTextFieldCell alloc] initTextCell:@""];
        NSString *title = ns_utf8(EeUiResults_TurnoutColumnTitle(owner.res, c));
        CGFloat need = [title sizeWithAttributes:@{NSFontAttributeName : col.headerCell.font}].width + 24;
        col.title = title;
        cell.font = font;
        cell.lineBreakMode = NSLineBreakByTruncatingTail;
        cell.alignment = c > 0 ? NSTextAlignmentRight : NSTextAlignmentLeft; /* (counts at the right) */
        col.dataCell = cell;
        col.minWidth = 30;
        col.resizingMask = NSTableColumnUserResizingMask;
        col.width = MAX(need, EeUiResults_TurnoutColumnWidth(owner.res, c) * owner.zoom / 100.0);
        [self.table addTableColumn:col];
    }
    self.table.rowHeight = font.boundingRectForFont.size.height + 3;
    [self.table deselectAll:nil];
    [self showSortArrow];
    [self.table reloadData];
    self.status.stringValue = ns_utf8(EeUiResults_TurnoutStatusText(owner.res));
}

- (void)showSortArrow
{
    int asc = 1, sorted = EeUiResults_TurnoutSortColumn(self.owner.res, &asc);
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
    return self.owner != nil ? EeUiResults_TurnoutRows(self.owner.res) : 0;
}

- (id)tableView:(NSTableView *)tableView objectValueForTableColumn:(NSTableColumn *)column row:(NSInteger)row
{
    char cell[512];
    return ns_utf8(
        EeUiResults_TurnoutCell(self.owner.res, (uint32_t)row, (int)column.identifier.integerValue, cell, sizeof(cell)));
}

- (BOOL)tableView:(NSTableView *)tableView shouldEditTableColumn:(NSTableColumn *)column row:(NSInteger)row
{
    return NO;
}

/* a heading click, as on Windows: again turns the order around; a new column sorts the
 * precincts A to Z and the counts largest first */
- (void)clickColumn:(int)column
{
    EeUiResults_TurnoutClickHeading(self.owner.res, column);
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
    if (rows.length == 0 || self.owner == nil)
    {
        return;
    }
    text = EeUiResults_TurnoutCopyText(self.owner.res, (const uint32_t *)rows.bytes,
                                       (uint32_t)(rows.length / sizeof(uint32_t)));
    if (text != NULL)
    {
        [NSPasteboard.generalPasteboard clearContents];
        [NSPasteboard.generalPasteboard setString:ns_utf8(text) forType:NSPasteboardTypeString];
        free(text);
    }
}

/* Include / Exclude: "Precinct is <name>" for each selected row, in the results' filter (the
 * results and this report are made again) */
- (void)filterSelected:(BOOL)exclude
{
    EeResultsWindow *owner = self.owner;
    NSMutableData *rows = [self selectedRows];
    int added;
    if (owner == nil || rows.length == 0)
    {
        return;
    }
    added = EeUiResults_TurnoutFilter(owner.res, (const uint32_t *)rows.bytes,
                                      (uint32_t)(rows.length / sizeof(uint32_t)), exclude ? 1 : 0);
    if (added < 0)
    {
        [self alert:@"Out of memory."];
    }
    if (added != 0)
    {
        [owner.table deselectAll:nil];
        [owner rebuildColumns]; /* (this report too) */
    }
}

- (void)includeSelected:(id)sender
{
    [self filterSelected:NO];
}

- (void)excludeSelected:(id)sender
{
    [self filterSelected:YES];
}

/* Export Selected... / Export All...: a save sheet with the file type (UTF-8 CSV or TSV) */
- (void)exportRows:(BOOL)selection
{
    NSSavePanel *panel;
    NSView *extra;
    NSPopUpButton *type;
    NSMutableData *rows = nil;
    char name[512];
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
    EeUiResults_TurnoutExportName(self.owner.res, selection, name, sizeof(name));
    panel.nameFieldStringValue = ns_utf8(name);
    extra = [[NSView alloc] initWithFrame:NSMakeRect(0, 0, 420, 36)];
    type = export_type_popup(extra, self);
    panel.accessoryView = extra;
    [panel beginSheetModalForWindow:self.window
                  completionHandler:^(NSModalResponse r) {
                    NSString *path = panel.URL.path;
                    char delim, err[256];
                    if (r != NSModalResponseOK || path == nil || self.owner == nil)
                    {
                        return;
                    }
                    delim = export_delim(&path, type.indexOfSelectedItem);
                    if (EeUiResults_TurnoutExport(self.owner.res, path.fileSystemRepresentation,
                                                  rows != nil ? (const uint32_t *)rows.bytes : NULL,
                                                  (uint32_t)(rows.length / sizeof(uint32_t)), delim, err,
                                                  sizeof(err)) < 0)
                    {
                        [self alert:ns_utf8(err)];
                    }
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

/* --export with --turnout: Export All..., as a CSV, without the sheet */
- (BOOL)exportAllTo:(NSString *)path
{
    char err[256];
    long wrote =
        EeUiResults_TurnoutExport(self.owner.res, path.fileSystemRepresentation, NULL, 0, ',', err, sizeof(err));
    if (wrote < 0)
    {
        fprintf(stderr, "turnout export: %s\n", err);
        return NO;
    }
    fprintf(stderr, "exported %ld turnout rows\n", wrote);
    return YES;
}

/* the right-click menu, as on Windows: Copy; Include / Exclude Precinct "<name>" (or the
 * Selected Precincts); Export Selected..., Export All... (the row clicked selected first) */
- (void)menuNeedsUpdate:(NSMenu *)menu
{
    NSInteger row = self.table.clickedRow;
    char text[256];
    uint32_t n;
    [menu removeAllItems];
    if (row < 0 || self.owner == nil)
    {
        return;
    }
    if (![self.table.selectedRowIndexes containsIndex:(NSUInteger)row])
    {
        [self.table selectRowIndexes:[NSIndexSet indexSetWithIndex:(NSUInteger)row] byExtendingSelection:NO];
    }
    n = (uint32_t)self.table.numberOfSelectedRows;
    [menu addItemWithTitle:@"Copy" action:@selector(copy:) keyEquivalent:@""].target = self;
    [menu addItem:[NSMenuItem separatorItem]];
    EeUiResults_TurnoutMenuText(self.owner.res, (uint32_t)row, n, 0, text, sizeof(text));
    [menu addItemWithTitle:ns_utf8(text) action:@selector(includeSelected:) keyEquivalent:@""].target = self;
    EeUiResults_TurnoutMenuText(self.owner.res, (uint32_t)row, n, 1, text, sizeof(text));
    [menu addItemWithTitle:ns_utf8(text) action:@selector(excludeSelected:) keyEquivalent:@""].target = self;
    [menu addItem:[NSMenuItem separatorItem]];
    [menu addItemWithTitle:@"Export Selected…" action:@selector(exportSelected:) keyEquivalent:@""].target = self;
    [menu addItemWithTitle:@"Export All…" action:@selector(exportAll:) keyEquivalent:@""].target = self;
}

- (BOOL)validateMenuItem:(NSMenuItem *)item
{
    if (self.owner == nil)
    {
        return NO;
    }
    if (item.action == @selector(copy:) || item.action == @selector(exportSelected:) ||
        item.action == @selector(includeSelected:) || item.action == @selector(excludeSelected:))
    {
        return self.table.numberOfSelectedRows > 0;
    }
    return YES;
}

@end

/* -------------------------------------------------------------------------- */
/* Compare (Windows' Compare > Compare with... and its Compare window: a      */
/* window of its own, kept when either results window closes)                 */
/* -------------------------------------------------------------------------- */

/* the rows' colors, Windows': red differs, yellow only one side has it, grey one side does not
 * report it (nil: none) */
static NSColor *rescmp_color(int status)
{
    switch (status)
    {
    case EE_UI_RESCMP_DIFFERS:
        return [NSColor colorWithSRGBRed:255 / 255.0 green:222 / 255.0 blue:222 / 255.0 alpha:1];
    case EE_UI_RESCMP_ONLY_A:
    case EE_UI_RESCMP_ONLY_B:
        return [NSColor colorWithSRGBRed:255 / 255.0 green:243 / 255.0 blue:196 / 255.0 alpha:1];
    case EE_UI_RESCMP_NOT_REPORTED:
        return [NSColor colorWithSRGBRed:236 / 255.0 green:236 / 255.0 blue:236 / 255.0 alpha:1];
    default:
        return nil;
    }
}

/* the Compare window's table: each row's color across the whole row (the cells' own backgrounds
 * leave the gaps between them white), under the grid and the selection */
@interface EeResCmpTable : NSTableView
@property(assign) EeUiResultsCompare *compare;
@end

@implementation EeResCmpTable

- (void)drawBackgroundInClipRect:(NSRect)clip
{
    NSRange rows = [self rowsInRect:clip];
    NSUInteger r;
    [super drawBackgroundInClipRect:clip];
    for (r = rows.location; self.compare != NULL && r < NSMaxRange(rows); r++)
    {
        NSColor *back = rescmp_color(EeUiResultsCompare_RowStatus(self.compare, (uint32_t)r));
        if (back != nil && ![self isRowSelected:(NSInteger)r])
        {
            [back setFill];
            NSRectFill(NSIntersectionRect([self rectOfRow:(NSInteger)r], clip));
        }
    }
}

@end

@interface EeResCompareWindow () <NSTableViewDataSource, NSTableViewDelegate, NSWindowDelegate, NSMenuDelegate,
                                  NSMenuItemValidation>
@property(strong) NSWindow *window;
@property(strong) EeResCmpTable *table;
@property(strong) NSTextField *status;
@property(assign) EeUiResultsCompare *compare;
- (instancetype)initWithCompare:(EeUiResultsCompare *)compare from:(EeResultsWindow *)from;
- (void)setDiffOnly:(BOOL)on;
- (BOOL)exportTo:(NSString *)path delim:(char)delim;
@end

static NSMutableArray<EeResCompareWindow *> *g_rescmps; /* every open Compare window */

@implementation EeResCompareWindow

/* the Window menu's facts (Windows' EeWin_Describe) */
- (int)eeWinKind
{
    return EE_UI_WIN_COMPARISON;
}

- (NSString *)eeWinPath
{
    return nil /* (Windows': none) */;
}

- (long long)eeWinRecords
{
    return (long long)EeUiResultsCompare_AllRows(self.compare);
}

/* the Compare window (Windows' App_CreateResCompareWindow), taking @p compare over: Windows'
 * columns and size, at the results list's zoom */
- (instancetype)initWithCompare:(EeUiResultsCompare *)compare from:(EeResultsWindow *)from
{
    NSScrollView *scroll;
    NSView *content;
    NSRect frame;
    NSFont *font = [from listFont];
    CGFloat width = 20;
    int c;
    self = [super init];
    if (self == nil)
    {
        EeUiResultsCompare_Free(compare);
        return nil;
    }
    self.compare = compare;
    self.table = [[EeResCmpTable alloc] initWithFrame:NSZeroRect];
    self.table.compare = compare;
    self.table.dataSource = self;
    self.table.delegate = self;
    self.table.allowsColumnReordering = NO;
    self.table.allowsColumnSelection = NO;
    self.table.allowsMultipleSelection = YES;
    self.table.usesAlternatingRowBackgroundColors = NO; /* (the colors are the statuses') */
    self.table.columnAutoresizingStyle = NSTableViewNoColumnAutoresizing;
    self.table.gridStyleMask = NSTableViewSolidVerticalGridLineMask | NSTableViewSolidHorizontalGridLineMask;
    if (@available(macOS 11.0, *))
    {
        self.table.style = NSTableViewStylePlain;
    }
    self.table.menu = [[NSMenu alloc] initWithTitle:@""];
    self.table.menu.delegate = self;
    for (c = 0; c < EE_UI_RESCMP_COLUMNS; c++)
    {
        NSTableColumn *col = [[NSTableColumn alloc] initWithIdentifier:[NSString stringWithFormat:@"%d", c]];
        NSTextFieldCell *cell = [[NSTextFieldCell alloc] initTextCell:@""];
        NSString *title = ns_utf8(EeUiResultsCompare_ColumnTitle(compare, c));
        NSTextAlignment align = EeUiResultsCompare_ColumnNumeric(c) ? NSTextAlignmentRight : NSTextAlignmentLeft;
        CGFloat need = [title sizeWithAttributes:@{NSFontAttributeName : col.headerCell.font}].width + 24;
        if (c == EE_UI_RESCMP_COLUMNS - 1)
        {
            /* (the longest status, which Windows' 160 holds in its font) */
            need = MAX(need, [@"Only in the other window" sizeWithAttributes:@{NSFontAttributeName : font}].width + 16);
        }
        col.title = title;
        col.headerCell.alignment = align;
        cell.font = font;
        cell.lineBreakMode = NSLineBreakByTruncatingTail;
        cell.alignment = align;
        col.dataCell = cell;
        col.minWidth = 30;
        col.resizingMask = NSTableColumnUserResizingMask;
        col.width = MAX(need, EeUiResultsCompare_ColumnWidth(c) * from.zoom / 100.0);
        width += col.width + self.table.intercellSpacing.width;
        [self.table addTableColumn:col];
    }
    self.table.rowHeight = font.boundingRectForFont.size.height + 3;
    self.window = [[NSWindow alloc]
        initWithContentRect:NSMakeRect(0, 0, MAX(width, 1200), 600) /* (Windows' size, or the columns') */
                  styleMask:NSWindowStyleMaskTitled | NSWindowStyleMaskClosable | NSWindowStyleMaskMiniaturizable |
                            NSWindowStyleMaskResizable
                    backing:NSBackingStoreBuffered
                      defer:NO];
    self.window.title = ns_utf8(EeUiResultsCompare_Title(compare));
    self.window.delegate = self;
    self.window.releasedWhenClosed = NO;
    self.window.tabbingMode = NSWindowTabbingModeDisallowed;
    /* (below and right of the results window's corner) */
    frame = from.window.frame;
    [self.window setFrameTopLeftPoint:NSMakePoint(NSMinX(frame) + 40, NSMaxY(frame) - 40)];
    content = self.window.contentView;
    scroll = [[NSScrollView alloc] initWithFrame:NSZeroRect];
    scroll.documentView = self.table;
    scroll.hasVerticalScroller = YES;
    scroll.hasHorizontalScroller = YES;
    scroll.translatesAutoresizingMaskIntoConstraints = NO;
    self.status = [NSTextField labelWithString:ns_utf8(EeUiResultsCompare_StatusText(compare))];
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
    if (g_rescmps == nil)
    {
        g_rescmps = [NSMutableArray array];
    }
    [g_rescmps addObject:self];
    [self.window makeKeyAndOrderFront:nil];
    [self.window makeFirstResponder:self.table];
    return self;
}

- (void)dealloc
{
    _table.compare = NULL; /* (the table may outlive this) */
    EeUiResultsCompare_Free(_compare);
}

- (void)windowWillClose:(NSNotification *)note
{
    dispatch_async(dispatch_get_main_queue(), ^{
      /* (kept until its window has finished closing) */
      [g_rescmps removeObject:self];
    });
}

- (void)alert:(NSString *)message
{
    NSAlert *a = [[NSAlert alloc] init];
    a.messageText = message;
    [a beginSheetModalForWindow:self.window completionHandler:nil];
}

- (NSInteger)numberOfRowsInTableView:(NSTableView *)tableView
{
    return EeUiResultsCompare_Rows(self.compare);
}

- (id)tableView:(NSTableView *)tableView objectValueForTableColumn:(NSTableColumn *)column row:(NSInteger)row
{
    char cell[1024];
    return ns_utf8(
        EeUiResultsCompare_Cell(self.compare, (uint32_t)row, (int)column.identifier.integerValue, cell, sizeof(cell)));
}

- (BOOL)tableView:(NSTableView *)tableView shouldEditTableColumn:(NSTableColumn *)column row:(NSInteger)row
{
    return NO;
}

/* dark text on a colored row (EeResCmpTable colors it), as in dark mode too; the usual text on a
 * selected or uncolored one */
- (void)tableView:(NSTableView *)tableView
    willDisplayCell:(id)cell
     forTableColumn:(NSTableColumn *)column
                row:(NSInteger)row
{
    NSTextFieldCell *c = cell;
    BOOL colored = rescmp_color(EeUiResultsCompare_RowStatus(self.compare, (uint32_t)row)) != nil;
    c.textColor = colored && ![tableView isRowSelected:row] ? NSColor.blackColor : NSColor.controlTextColor;
}

/* Copy (Cmd-C, Edit, or the right-click menu): the selected rows, every column */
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
    text = EeUiResultsCompare_CopyText(self.compare, (const uint32_t *)rows.bytes,
                                       (uint32_t)(rows.length / sizeof(uint32_t)));
    if (text != NULL)
    {
        [NSPasteboard.generalPasteboard clearContents];
        [NSPasteboard.generalPasteboard setString:ns_utf8(text) forType:NSPasteboardTypeString];
        free(text);
    }
}

/* View > Show Differences Only (Windows' check mark): the rows and status line again */
- (void)setDiffOnly:(BOOL)on
{
    EeUiResultsCompare_SetDiffOnly(self.compare, on ? 1 : 0);
    [self.table deselectAll:nil];
    [self.table reloadData];
    self.status.stringValue = ns_utf8(EeUiResultsCompare_StatusText(self.compare));
}

- (IBAction)toggleDiffOnly:(id)sender
{
    [self setDiffOnly:!EeUiResultsCompare_DiffOnly(self.compare)];
}

/* File > Export Compare... to @p path (the rows shown); --export does it as a CSV, without the
 * sheet */
- (BOOL)exportTo:(NSString *)path delim:(char)delim
{
    char err[256];
    long wrote = EeUiResultsCompare_Export(self.compare, path.fileSystemRepresentation, delim, err, sizeof(err));
    if (wrote < 0)
    {
        fprintf(stderr, "compare export: %s\n", err);
        [self alert:ns_utf8(err)];
        return NO;
    }
    fprintf(stderr, "exported %ld compare rows\n", wrote);
    return YES;
}

/* File > Export Compare...: a save sheet with the file type (UTF-8 CSV or TSV) */
- (IBAction)exportCompare:(id)sender
{
    NSSavePanel *panel = [NSSavePanel savePanel];
    NSView *extra = [[NSView alloc] initWithFrame:NSMakeRect(0, 0, 420, 36)];
    NSPopUpButton *type = export_type_popup(extra, self);
    char name[600];
    panel.title = @"Export";
    EeUiResultsCompare_ExportName(self.compare, name, sizeof(name));
    panel.nameFieldStringValue = ns_utf8(name);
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
                    [self exportTo:path delim:delim];
                  }];
}

- (void)exportTypeChanged:(NSPopUpButton *)type
{
    export_type_changed(type);
}

/* the right-click menu, as on Windows: Copy, Export Compare... (the row clicked selected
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
    [menu addItemWithTitle:@"Export Compare…" action:@selector(exportCompare:) keyEquivalent:@""].target = self;
}

- (BOOL)validateMenuItem:(NSMenuItem *)item
{
    if (item.action == @selector(toggleDiffOnly:))
    {
        item.state = EeUiResultsCompare_DiffOnly(self.compare) ? NSControlStateValueOn : NSControlStateValueOff;
        return YES;
    }
    if (item.action == @selector(copy:))
    {
        return self.table.numberOfSelectedRows > 0;
    }
    return YES;
}

@end

/* -------------------------------------------------------------------------- */
/* The window                                                                 */
/* -------------------------------------------------------------------------- */

@implementation EeResultsWindow

/* the Window menu's facts (Windows' EeWin_Describe) */
- (int)eeWinKind
{
    return EE_UI_WIN_RESULTS;
}

- (NSString *)eeWinPath
{
    return ns_utf8(EeUiResults_Path(self.res));
}

- (long long)eeWinRecords
{
    return (long long)EeUiResults_Rows(self.res);
}

- (NSFont *)listFont
{
    /* (as the voter list's: the system font with digits of one width) */
    return [NSFont monospacedDigitSystemFontOfSize:NSFont.smallSystemFontSize * self.zoom / 100.0
                                            weight:NSFontWeightRegular];
}

/* the view's columns, at Windows' widths for the zoom (wider when the heading needs it) */
- (void)rebuildColumns
{
    NSFont *font = [self listFont];
    int c, nc = EeUiResults_Columns(self.res);
    while (self.table.tableColumns.count > 0)
    {
        [self.table removeTableColumn:self.table.tableColumns.lastObject];
    }
    for (c = 0; c < nc; c++)
    {
        NSTableColumn *col = [[NSTableColumn alloc] initWithIdentifier:[NSString stringWithFormat:@"%d", c]];
        NSTextFieldCell *cell = [[NSTextFieldCell alloc] initTextCell:@""];
        NSString *title = ns_utf8(EeUiResults_ColumnTitle(self.res, c));
        /* (the heading keeps its size at any zoom, as in the voter list) */
        CGFloat need = [title sizeWithAttributes:@{NSFontAttributeName : col.headerCell.font}].width + 24;
        col.title = title;
        cell.font = font;
        cell.lineBreakMode = NSLineBreakByTruncatingTail;
        cell.alignment = EeUiResults_ColumnNumeric(self.res, c) ? NSTextAlignmentRight : NSTextAlignmentLeft;
        col.dataCell = cell;
        col.minWidth = 30;
        col.resizingMask = NSTableColumnUserResizingMask;
        col.width = MAX(need, EeUiResults_ColumnWidth(self.res, c) * self.zoom / 100.0);
        [self.table addTableColumn:col];
    }
    self.table.rowHeight = font.boundingRectForFont.size.height + 3;
    [self showSortArrow];
    [self.table reloadData];
    self.status.stringValue = ns_utf8(EeUiResults_StatusText(self.res));
    [self.turnout rebuild]; /* (as Windows' Res_Rebuild refreshes the open turnout report) */
}

/* the heading's arrow where the rows are sorted (none in the loaded order) */
- (void)showSortArrow
{
    int asc = 1, sorted = EeUiResults_SortColumn(self.res, &asc);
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

/* View > Totals / By Precinct, and Settings: the rows and columns again (Res_Rebuild) */
- (void)setViewByPrecinct:(BOOL)byPrecinct voteTypes:(int)voteTypes partyFirst:(int)partyFirst
{
    if (!EeUiResults_SetView(self.res, byPrecinct, voteTypes, partyFirst))
    {
        NSAlert *a = [[NSAlert alloc] init];
        a.messageText = @"Out of memory.";
        [a beginSheetModalForWindow:self.window completionHandler:nil];
    }
    [self.table deselectAll:nil];
    [self rebuildColumns];
}

/* Settings' OK (and --zoom, --vote-types, --party-first): the view again when the vote types,
 * the party or the zoom changed (Windows' App_ShowResultsOptions) */
- (void)setOptions:(EeUiResultsOptions)o save:(BOOL)save
{
    int zoom = EeUiOptions_ClampZoom(o.zoom_percent);
    BOOL again = zoom != self.zoom || (o.show_vote_types != 0) != (EeUiResults_ShowVoteTypes(self.res) != 0) ||
                 o.party_first != EeUiResults_PartyFirst(self.res);
    self.zoom = zoom;
    if (save)
    {
        o.zoom_percent = zoom;
        if (!EeUiResultsOptions_Save(&o))
        {
            fprintf(stderr, "could not save the options\n");
        }
    }
    if (again)
    {
        [self setViewByPrecinct:EeUiResults_ByPrecinct(self.res) voteTypes:o.show_vote_types partyFirst:o.party_first];
    }
}

- (instancetype)initWithResults:(EeUiResults *)res snapshot:(EeResultsSnapshot *)snap
{
    NSScrollView *scroll;
    NSView *content;
    EeUiResultsOptions o;
    self = [super init];
    if (self == nil)
    {
        EeUiResults_Free(res);
        return nil;
    }
    self.res = res;
    self.snap = snap;
    EeUiResultsOptions_Load(&o); /* (as saved last run) */
    self.zoom = EeUiOptions_ClampZoom(o.zoom_percent);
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
        initWithContentRect:NSMakeRect(0, 0, 1000, 600) /* (Windows' size) */
                  styleMask:NSWindowStyleMaskTitled | NSWindowStyleMaskClosable | NSWindowStyleMaskMiniaturizable |
                            NSWindowStyleMaskResizable
                    backing:NSBackingStoreBuffered
                      defer:NO];
    self.window.title = ns_utf8(EeUiResults_WindowTitle(res));
    self.window.delegate = self;
    self.window.releasedWhenClosed = NO;
    self.window.tabbingMode = NSWindowTabbingModeDisallowed;
    [self.window center];
    if (g_results.count > 0)
    {
        NSRect last = g_results.lastObject.window.frame;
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
    /* the saved options' view (Totals) */
    [self setViewByPrecinct:NO voteTypes:o.show_vote_types partyFirst:o.party_first];
    if (g_results == nil)
    {
        g_results = [NSMutableArray array];
    }
    [g_results addObject:self];
    [self.window makeKeyAndOrderFront:nil];
    [self.window makeFirstResponder:self.table];
    if (EeUiResults_HasDifferences(res))
    {
        [self showLoadSummary:nil]; /* (as on Windows: when the files disagree) */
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
    EeUiResults_Free(_res);
}

- (void)windowWillClose:(NSNotification *)note
{
    [self.turnout close]; /* (as on Windows) */
    dispatch_async(dispatch_get_main_queue(), ^{
      /* (kept until its window has finished closing) */
      [g_results removeObject:self];
    });
}

/* ---- the table: cells on demand, sorting by a heading ---- */

- (NSInteger)numberOfRowsInTableView:(NSTableView *)tableView
{
    return EeUiResults_Rows(self.res);
}

- (id)tableView:(NSTableView *)tableView objectValueForTableColumn:(NSTableColumn *)column row:(NSInteger)row
{
    char cell[1024];
    return ns_utf8(EeUiResults_Cell(self.res, (uint32_t)row, (int)column.identifier.integerValue, cell, sizeof(cell)));
}

- (BOOL)tableView:(NSTableView *)tableView shouldEditTableColumn:(NSTableColumn *)column row:(NSInteger)row
{
    return NO;
}

/* a heading click, as on Windows: the same column again turns the order around; a new one
 * sorts text A to Z and counts largest first (sorted here, on the main thread) */
- (void)clickColumn:(int)column
{
    EeUiResults_ClickHeading(self.res, column);
    [self showSortArrow];
    [self.table deselectAll:nil];
    [self.table reloadData];
}

- (void)tableView:(NSTableView *)tableView didClickTableColumn:(NSTableColumn *)column
{
    [self clickColumn:(int)column.identifier.integerValue];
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
    text = EeUiResults_CopyText(self.res, (const uint32_t *)rows.bytes, (uint32_t)(rows.length / sizeof(uint32_t)));
    if (text != NULL)
    {
        [NSPasteboard.generalPasteboard clearContents];
        [NSPasteboard.generalPasteboard setString:ns_utf8(text) forType:NSPasteboardTypeString];
        free(text);
    }
}

/* ---- Export (Windows' File > Export Election Results... and Export Selected...) ---- */

- (void)alert:(NSString *)message
{
    NSAlert *a = [[NSAlert alloc] init];
    a.messageText = message;
    [a beginSheetModalForWindow:self.window completionHandler:nil];
}

- (BOOL)exportTo:(NSString *)path layout:(int)layout rows:(NSData *)rows delim:(char)delim
{
    char err[256];
    long wrote = EeUiResults_Export(self.res, path.fileSystemRepresentation, layout,
                                    rows != nil ? (const uint32_t *)rows.bytes : NULL,
                                    (uint32_t)(rows.length / sizeof(uint32_t)), delim, err, sizeof(err));
    if (wrote < 0)
    {
        fprintf(stderr, "results export: %s\n", err);
        [self alert:ns_utf8(err)];
        return NO;
    }
    fprintf(stderr, "exported %ld %s\n", wrote,
            layout == EE_UI_RESULTS_EXPORT_DETAIL && rows == nil ? "detail records" : "rows");
    return YES;
}

/* Export Election Results... (Windows' "Export the election results as:" Displayed view or All
 * detail, the last choice first, above the file type) or Export Selected... (the displayed
 * view): a save sheet with Windows' suggested name */
- (void)exportRows:(BOOL)selection
{
    NSSavePanel *panel;
    NSView *extra;
    NSPopUpButton *type;
    NSButton *detail = nil;
    NSMutableData *rows = nil;
    char name[512];
    int layout = selection ? EE_UI_RESULTS_EXPORT_VIEW : EeUiResults_ExportLayout();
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
    panel.title = selection ? @"Export" : @"Export Election Results";
    EeUiResults_ExportName(self.res, layout, selection, name, sizeof(name));
    panel.nameFieldStringValue = ns_utf8(name);
    extra = [[NSView alloc] initWithFrame:NSMakeRect(0, 0, 500, selection ? 36 : 104)];
    if (!selection)
    {
        NSTextField *prompt = [NSTextField labelWithString:@"Export the election results as:"];
        NSButton *view =
            [NSButton radioButtonWithTitle:@"Displayed view: the rows and columns shown (filter, view, sort)"
                                    target:self
                                    action:@selector(exportLayoutChosen:)];
        detail = [NSButton radioButtonWithTitle:@"All detail (reloadable): every precinct and vote type"
                                         target:self
                                         action:@selector(exportLayoutChosen:)];
        prompt.frame = NSMakeRect(20, 78, 460, 18);
        view.frame = NSMakeRect(28, 54, 460, 20);
        detail.frame = NSMakeRect(28, 32, 460, 20);
        view.tag = EE_UI_RESULTS_EXPORT_VIEW;
        detail.tag = EE_UI_RESULTS_EXPORT_DETAIL;
        (layout == EE_UI_RESULTS_EXPORT_DETAIL ? detail : view).state = NSControlStateValueOn;
        [extra addSubview:prompt];
        [extra addSubview:view];
        [extra addSubview:detail];
    }
    type = export_type_popup(extra, self);
    panel.accessoryView = extra;
    [panel beginSheetModalForWindow:self.window
                  completionHandler:^(NSModalResponse r) {
                    NSString *path = panel.URL.path;
                    int chosen = detail != nil && detail.state == NSControlStateValueOn ? EE_UI_RESULTS_EXPORT_DETAIL
                                                                                        : EE_UI_RESULTS_EXPORT_VIEW;
                    char delim;
                    if (r != NSModalResponseOK || path == nil)
                    {
                        return;
                    }
                    if (!selection)
                    {
                        EeUiResults_SetExportLayout(chosen); /* (kept for the next export, as on Windows) */
                    }
                    delim = export_delim(&path, type.indexOfSelectedItem);
                    [self exportTo:path layout:chosen rows:rows delim:delim];
                  }];
}

/* a layout chosen: the suggested name follows it (a name the user typed stays) */
- (void)exportLayoutChosen:(NSButton *)sender
{
    NSSavePanel *panel = (NSSavePanel *)sender.window;
    char other[512], name[512];
    NSString *ext, *current;
    if (![panel isKindOfClass:[NSSavePanel class]])
    {
        return;
    }
    current = panel.nameFieldStringValue;
    ext = current.pathExtension.length > 0 ? current.pathExtension : @"csv";
    EeUiResults_ExportName(self.res,
                           sender.tag == EE_UI_RESULTS_EXPORT_DETAIL ? EE_UI_RESULTS_EXPORT_VIEW
                                                                     : EE_UI_RESULTS_EXPORT_DETAIL,
                           0, other, sizeof(other));
    if ([ns_utf8(other).stringByDeletingPathExtension isEqualToString:current.stringByDeletingPathExtension])
    {
        EeUiResults_ExportName(self.res, (int)sender.tag, 0, name, sizeof(name));
        panel.nameFieldStringValue = [ns_utf8(name).stringByDeletingPathExtension stringByAppendingPathExtension:ext];
    }
}

- (void)exportTypeChanged:(NSPopUpButton *)type
{
    export_type_changed(type);
}

- (IBAction)exportResults:(id)sender
{
    if (self.window.attachedSheet == nil)
    {
        [self exportRows:NO];
    }
}

- (IBAction)exportSelected:(id)sender
{
    if (self.window.attachedSheet == nil)
    {
        [self exportRows:YES];
    }
}

/* View > Totals and By Precinct (check marks, as on Windows) */
- (IBAction)showTotals:(id)sender
{
    if (EeUiResults_ByPrecinct(self.res))
    {
        [self setViewByPrecinct:NO
                      voteTypes:EeUiResults_ShowVoteTypes(self.res)
                     partyFirst:EeUiResults_PartyFirst(self.res)];
    }
}

- (IBAction)showByPrecinct:(id)sender
{
    if (!EeUiResults_ByPrecinct(self.res) && EeUiResults_HasPrecinctDetail(self.res))
    {
        [self setViewByPrecinct:YES
                      voteTypes:EeUiResults_ShowVoteTypes(self.res)
                     partyFirst:EeUiResults_PartyFirst(self.res)];
    }
}

/* View > Reset View: back to the order the rows had when loaded */
- (IBAction)resetSort:(id)sender
{
    if (EeUiResults_SortColumn(self.res, NULL) >= 0)
    {
        EeUiResults_Sort(self.res, -1, 1);
        [self showSortArrow];
        [self.table deselectAll:nil];
        [self.table reloadData];
    }
}

/* Reports > Display Load Summary...: the files, the one shown, every note and difference */
- (IBAction)showLoadSummary:(id)sender
{
    NSAlert *a;
    NSScrollView *scroll;
    NSTextView *view;
    if (self.window.attachedSheet != nil)
    {
        return;
    }
    a = [[NSAlert alloc] init];
    a.messageText = @"Election Results Load Summary";
    scroll = [[NSScrollView alloc] initWithFrame:NSMakeRect(0, 0, 560, 240)];
    scroll.hasVerticalScroller = YES;
    scroll.borderType = NSBezelBorder;
    view = [[NSTextView alloc] initWithFrame:NSMakeRect(0, 0, scroll.contentSize.width, scroll.contentSize.height)];
    view.editable = NO;
    view.font = [NSFont systemFontOfSize:NSFont.systemFontSize];
    view.textContainerInset = NSMakeSize(4, 4);
    view.verticallyResizable = YES;
    view.horizontallyResizable = NO;
    view.autoresizingMask = NSViewWidthSizable;
    view.textContainer.widthTracksTextView = YES;
    view.string = ns_utf8(EeUiResults_LoadSummary(self.res));
    scroll.documentView = view;
    a.accessoryView = scroll;
    [a addButtonWithTitle:@"OK"];
    self.summaryAlert = a;
    [a beginSheetModalForWindow:self.window
              completionHandler:^(NSModalResponse r) {
                self.summaryAlert = nil;
              }];
}

/* Reports > Display Turnout Report...: a window of its own (the open one brought forward) */
- (IBAction)showTurnout:(id)sender
{
    char err[256];
    if (self.turnout != nil)
    {
        [self.turnout.window makeKeyAndOrderFront:nil];
        return;
    }
    if (!EeUiResults_OpenTurnout(self.res, err, sizeof(err)))
    {
        NSAlert *a = [[NSAlert alloc] init];
        a.messageText = ns_utf8(err); /* ("These results have no precinct turnout.") */
        [a beginSheetModalForWindow:self.window completionHandler:nil];
        return;
    }
    self.turnout = [[EeTurnoutWindow alloc] initWithOwner:self];
}

/* ---- Filter (Windows' results Filter window: the shared Filter sheet) ---- */

/* the rules applied (OK, Apply, Reset Filter): what is counted and shown, made again */
- (void)setRules:(const EeUiRule *)rules count:(NSUInteger)n
{
    if (!EeUiResults_SetRules(self.res, rules, (uint32_t)n))
    {
        NSAlert *a = [[NSAlert alloc] init];
        a.messageText = @"Out of memory.";
        [a beginSheetModalForWindow:self.window completionHandler:nil];
    }
    [self.table deselectAll:nil];
    [self rebuildColumns]; /* (a vote type rule takes its column away) */
}

/* Filter > Filter... (Cmd-L, as Ctrl+L on Windows): "Election Explorer Results Filter" */
- (IBAction)showFilter:(id)sender
{
    uint32_t i, n = EeUiResults_RuleCount(self.res);
    NSMutableData *rules = [NSMutableData dataWithLength:n * sizeof(EeUiRule)];
    if (self.filterSheet != nil || self.window.attachedSheet != nil)
    {
        return;
    }
    for (i = 0; i < n; i++)
    {
        EeUiResults_GetRule(self.res, i, (EeUiRule *)rules.mutableBytes + i);
    }
    self.filterSheet = [[EeFilterSheet alloc] initWithHost:self rules:(const EeUiRule *)rules.bytes count:n];
    [self.window beginSheet:self.filterSheet.sheet completionHandler:nil];
}

/* Filter > Reset Filter: every rule removed */
- (IBAction)resetFilter:(id)sender
{
    if (EeUiResults_RuleCount(self.res) > 0)
    {
        [self setRules:NULL count:0];
    }
}

- (NSString *)filterTitle
{
    return @"Election Explorer Results Filter";
}

- (NSString *)filterPrompt
{
    return @"Count and display results matching these conditions:";
}

- (uint32_t)filterColumnCount
{
    return EE_UI_RF_COUNT;
}

- (const char *)filterColumnTitle:(uint32_t)column
{
    return EeUiResults_FilterTitle(self.res, column);
}

- (unsigned)filterRelations:(uint32_t)column
{
    return (1u << EE_UI_REL_IS) | (1u << EE_UI_REL_IS_NOT); /* (Windows' results filter) */
}

- (NSArray<NSString *> *)filterValues:(uint32_t)column
{
    uint32_t n = 0, i;
    char **vals = EeUiResults_FilterValues(self.res, column, &n);
    NSMutableArray<NSString *> *out = [NSMutableArray arrayWithCapacity:n];
    for (i = 0; i < n; i++)
    {
        [out addObject:ns_utf8(vals[i])];
    }
    EeUiResults_FreeValues(vals, n);
    return out;
}

- (BOOL)filterRule:(const EeUiRule *)rule isValid:(char *)why cap:(size_t)cap
{
    return EeUiResults_RuleIsValid(rule, why, cap) != 0;
}

- (void)applyFilterRules:(const EeUiRule *)rules count:(NSUInteger)n
{
    [self setRules:rules count:n];
}

- (void)filterFileName:(char *)out cap:(size_t)cap
{
    EeUiResults_FilterFileName(self.res, out, cap);
}

- (int)saveFilterTo:(const char *)path
              rules:(const EeUiRule *)rules
              count:(uint32_t)n
              delim:(char)delim
              error:(char *)err
                cap:(size_t)cap
{
    return EeUiResults_SaveFilter(self.res, path, rules, n, delim, err, cap);
}

- (int)loadFilterFrom:(const char *)path
                rules:(EeUiRule **)rules
                count:(uint32_t *)n
              message:(char *)msg
                  cap:(size_t)msgcap
               detail:(char *)detail
                  cap:(size_t)detailcap
{
    return EeUiResults_LoadFilter(self.res, path, rules, n, msg, msgcap, detail, detailcap);
}

- (void)filterSheetClosed
{
    self.filterSheet = nil;
}

/* Settings... (Windows' Edit > Options...) */
- (IBAction)showOptions:(id)sender
{
    if (self.optionsSheet != nil || self.window.attachedSheet != nil)
    {
        return;
    }
    self.optionsSheet = [[EeResultsOptionsSheet alloc] initWithOwner:self];
    [self.window beginSheet:self.optionsSheet.sheet completionHandler:nil];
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
    if (item.action == @selector(copy:))
    {
        return self.table.numberOfSelectedRows > 0;
    }
    if (item.action == @selector(exportSelected:))
    {
        return self.table.numberOfSelectedRows > 0 && self.window.attachedSheet == nil;
    }
    if (item.action == @selector(exportResults:))
    {
        return self.window.attachedSheet == nil;
    }
    if (item.action == @selector(showTotals:))
    {
        item.state = EeUiResults_ByPrecinct(self.res) ? NSControlStateValueOff : NSControlStateValueOn;
    }
    if (item.action == @selector(showByPrecinct:))
    {
        item.state = EeUiResults_ByPrecinct(self.res) ? NSControlStateValueOn : NSControlStateValueOff;
        return EeUiResults_HasPrecinctDetail(self.res); /* (grayed without precinct detail) */
    }
    if (item.action == @selector(resetSort:))
    {
        return EeUiResults_SortColumn(self.res, NULL) >= 0;
    }
    if (item.action == @selector(showLoadSummary:))
    {
        item.hidden = NO;
        return self.window.attachedSheet == nil;
    }
    if (item.action == @selector(showTurnout:))
    {
        return EeUiResults_HasTurnout(self.res); /* (grayed without precincts, as on Windows) */
    }
    if (item.action == @selector(showOptions:) || item.action == @selector(showFilter:))
    {
        return self.window.attachedSheet == nil;
    }
    if (item.action == @selector(resetFilter:))
    {
        return self.window.attachedSheet == nil && EeUiResults_RuleCount(self.res) > 0;
    }
    return YES;
}

/* ---- Compare ---- */

/* Compare > Compare with <window> (Windows' App_RunResultsCompare): this window's results with
 * the other's, each window's filter on its side; the Compare window, or nil */
- (EeResCompareWindow *)compareWith:(EeResultsWindow *)other
{
    char err[256];
    EeUiResultsCompare *c;
    CFAbsoluteTime started = CFAbsoluteTimeGetCurrent();
    if (other == nil || other == self)
    {
        return nil;
    }
    c = EeUiResults_Compare(self.res, other.res, err, sizeof(err));
    if (c == NULL)
    {
        [self alert:ns_utf8(err)];
        return nil;
    }
    fprintf(stderr, "compared: %u rows in %.3f s\n", EeUiResultsCompare_Rows(c), CFAbsoluteTimeGetCurrent() - started);
    return [[EeResCompareWindow alloc] initWithCompare:c from:self];
}

- (void)compareFromMenu:(NSMenuItem *)item
{
    [self compareWith:item.representedObject];
}

+ (NSArray<EeResultsWindow *> *)openWindows
{
    return g_results != nil ? [g_results copy] : @[];
}

- (struct EeUiResults *)results
{
    return self.res;
}

+ (EeResultsWindow *)openNow:(NSString *)path
{
    const char *paths[1];
    EeUiResults **out = NULL;
    uint32_t nout = 0, k;
    char err[600];
    EeResultsWindow *w;
    paths[0] = path.fileSystemRepresentation;
    if (EeUiResults_Load(paths, 1, NULL, NULL, NULL, &out, &nout, err, sizeof(err)) != EE_UI_RESULTS_OK || nout == 0)
    {
        fprintf(stderr, "results: %s\n", err);
        free(out);
        return nil;
    }
    for (k = 1; k < nout; k++)
    {
        EeUiResults_Free(out[k]);
    }
    w = [[EeResultsWindow alloc] initWithResults:out[0] snapshot:nil];
    free(out);
    return w;
}

/* the Compare menu while a results window (or its Turnout Report) is in front: Compare with
 * each other results window and each CVR window, then Check Ballot Counts with each audit window
 * (Windows' Res_FillCompareMenu), or the grayed note */
+ (void)fillCompareMenu:(NSMenu *)menu
{
    id d = NSApp.mainWindow.delegate;
    EeResultsWindow *w = [d isKindOfClass:[EeResultsWindow class]]   ? d
                         : [d isKindOfClass:[EeTurnoutWindow class]] ? ((EeTurnoutWindow *)d).owner
                                                                     : nil;
    char label[600];
    [menu removeAllItems];
    for (EeResultsWindow *o in g_results)
    {
        NSMenuItem *item;
        if (o == w || !(o.window.visible || o.window.miniaturized))
        {
            continue;
        }
        EeUiResults_CompareMenuLabel(o.res, label, sizeof(label));
        item = [menu addItemWithTitle:ns_utf8(label) action:@selector(compareFromMenu:) keyEquivalent:@""];
        item.target = w;
        item.representedObject = o;
        item.enabled = w != nil;
    }
    for (EeCvrWindow *o in [EeCvrWindow openWindows])
    {
        NSMenuItem *item;
        EeUiResults_CompareMenuLabelCvr([o records], label, sizeof(label));
        item = [menu addItemWithTitle:ns_utf8(label) action:@selector(compareCvrFromMenu:) keyEquivalent:@""];
        item.target = w;
        item.representedObject = o;
        item.enabled = w != nil;
    }
    [EeAuditWindow addCheckItemsTo:menu from:w]; /* (Check Ballot Counts with each audit window) */
    if (menu.numberOfItems == 0)
    {
        EeUiResults_CompareMenuLabel(NULL, label, sizeof(label));
        [menu addItemWithTitle:ns_utf8(label) action:NULL keyEquivalent:@""].enabled = NO;
    }
}

+ (void)fillCompareMenu:(NSMenu *)menu forCvr:(EeCvrWindow *)cvrWindow
{
    char label[600];
    [menu removeAllItems];
    for (EeResultsWindow *o in g_results)
    {
        NSMenuItem *item;
        if (!(o.window.visible || o.window.miniaturized))
        {
            continue;
        }
        EeUiResults_CompareMenuLabel(o.res, label, sizeof(label));
        item = [menu addItemWithTitle:ns_utf8(label) action:@selector(compareFromCvrMenu:) keyEquivalent:@""];
        item.target = o;
        item.representedObject = cvrWindow;
        item.enabled = cvrWindow != nil;
    }
    [EeAuditWindow addCheckItemsTo:menu from:cvrWindow];
    if (menu.numberOfItems == 0)
    {
        EeUiResults_CompareMenuLabelCvr(NULL, label, sizeof(label));
        [menu addItemWithTitle:ns_utf8(label) action:NULL keyEquivalent:@""].enabled = NO;
    }
}

/* this window and a CVR window compared (Windows' App_RunResultsCompare with a CVR side): the
 * CVR's records or the filter's, with its write-in option; a message over the window whose menu
 * ran it; the Compare window, or nil */
- (EeResCompareWindow *)compareWithCvr:(EeCvrWindow *)cw filtered:(BOOL)filtered cvrFirst:(BOOL)first
{
    char err[256];
    CFAbsoluteTime started = CFAbsoluteTimeGetCurrent();
    EeUiResultsCompare *c = EeUiResults_CompareCvr(self.res, [cw records], filtered ? 1 : 0, [cw mergeWriteins],
                                                   first ? 1 : 0, err, sizeof(err));
    if (c == NULL)
    {
        if (first)
        {
            [cw alert:ns_utf8(err)];
        }
        else
        {
            [self alert:ns_utf8(err)];
        }
        return nil;
    }
    fprintf(stderr, "compared: %u rows in %.3f s\n", EeUiResultsCompare_Rows(c), CFAbsoluteTimeGetCurrent() - started);
    return [[EeResCompareWindow alloc] initWithCompare:c from:self];
}

/* Windows' question while the CVR window is filtered (Yes: the filtered ballots, No: all ballots,
 * Cancel), as a sheet on the window whose menu ran it; then the compare */
- (void)askCompareWithCvr:(EeCvrWindow *)cw cvrFirst:(BOOL)first
{
    char q[600];
    NSString *text, *message, *detail = @"";
    NSRange gap;
    NSAlert *a;
    NSWindow *over = first ? cw.window : self.window;
    if (cw == nil || [cw records] == NULL)
    {
        return;
    }
    EeUiResults_CompareCvrQuestion([cw records], q, sizeof(q));
    if (q[0] == '\0')
    {
        [self compareWithCvr:cw filtered:NO cvrFirst:first];
        return;
    }
    if (over.attachedSheet != nil)
    {
        return;
    }
    text = ns_utf8(q);
    gap = [text rangeOfString:@"\n\n"]; /* (the first paragraph the message, the rest its detail) */
    message = gap.location != NSNotFound ? [text substringToIndex:gap.location] : text;
    if (gap.location != NSNotFound)
    {
        detail = [text substringFromIndex:gap.location + 2];
    }
    a = [[NSAlert alloc] init];
    a.messageText = message;
    a.informativeText = detail;
    [a addButtonWithTitle:@"Yes"]; /* (the default, as on Windows) */
    [a addButtonWithTitle:@"No"];
    [a addButtonWithTitle:@"Cancel"].keyEquivalent = @"\033";
    [a beginSheetModalForWindow:over
              completionHandler:^(NSModalResponse r) {
                if (r == NSAlertFirstButtonReturn || r == NSAlertSecondButtonReturn)
                {
                    dispatch_async(dispatch_get_main_queue(), ^{
                      /* (after the sheet has gone, so a message can take its place) */
                      [self compareWithCvr:cw filtered:r == NSAlertFirstButtonReturn cvrFirst:first];
                    });
                }
              }];
}

/* a results window's Compare > Compare with <CVR window> */
- (void)compareCvrFromMenu:(NSMenuItem *)item
{
    [self askCompareWithCvr:item.representedObject cvrFirst:NO];
}

/* a CVR window's Compare > Compare with <this window> */
- (void)compareFromCvrMenu:(NSMenuItem *)item
{
    [self askCompareWithCvr:item.representedObject cvrFirst:YES];
}

+ (NSWindow *)compareSnapshotForCvr:(EeCvrWindow *)cvrWindow
                            results:(NSString *)path
                           diffOnly:(BOOL)diff
                           exportTo:(NSString *)exportTo
{
    const char *paths[1];
    EeUiResults **out = NULL;
    uint32_t nout = 0, k;
    char err[600];
    EeResultsWindow *rw;
    EeResCompareWindow *cmp;
    paths[0] = path.fileSystemRepresentation;
    if (EeUiResults_Load(paths, 1, NULL, NULL, NULL, &out, &nout, err, sizeof(err)) != EE_UI_RESULTS_OK || nout == 0)
    {
        fprintf(stderr, "compare: %s\n", err);
        free(out);
        return nil;
    }
    for (k = 1; k < nout; k++)
    {
        EeUiResults_Free(out[k]);
    }
    rw = [[EeResultsWindow alloc] initWithResults:out[0] snapshot:nil];
    free(out);
    cmp = [rw compareWithCvr:cvrWindow filtered:EeUiCvr_IsFiltered([cvrWindow records]) cvrFirst:YES];
    if (cmp == nil)
    {
        return nil;
    }
    if (diff)
    {
        [cmp setDiffOnly:YES];
    }
    if (exportTo != nil)
    {
        [cmp exportTo:exportTo delim:export_delim_of(exportTo)];
    }
    return cmp.window;
}

/* ---- --snapshot ---- */

- (void)snapshotActions
{
    EeResultsSnapshot *s = self.snap;
    if (self.summaryAlert != nil && !s.loadSummary)
    {
        [self.window endSheet:self.summaryAlert.window]; /* (opened by itself: the PNG is of the window) */
    }
    if (s.byPrecinct)
    {
        [self showByPrecinct:nil];
    }
    if (s.zoom > 0 || s.voteTypes >= 0 || s.partyFirst >= 0)
    {
        EeUiResultsOptions o;
        o.zoom_percent = s.zoom > 0 ? s.zoom : self.zoom;
        o.show_vote_types = s.voteTypes >= 0 ? s.voteTypes : EeUiResults_ShowVoteTypes(self.res);
        o.party_first = s.partyFirst >= 0 ? s.partyFirst : EeUiResults_PartyFirst(self.res);
        [self setOptions:o save:NO]; /* (as OK does, without saving) */
    }
    if (s.sort >= 0 && s.sort < EeUiResults_Columns(self.res) && !s.turnout)
    {
        int asc = 1, k;
        for (k = 0; k < 2; k++)
        {
            /* (a heading click; a second when the first sorted the other way) */
            [self clickColumn:s.sort];
            if (EeUiResults_SortColumn(self.res, &asc) == s.sort && (asc != 0) == s.ascending)
            {
                break;
            }
        }
    }
    if (s.rules.count > 0)
    {
        /* --include / --exclude <column>=<value>: rules "is", as the Filter sheet's OK applies
         * them (the column: 0 Precinct, 1 Contest, 2 Choice, 3 Party, 4 Vote Type) */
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
    if (s.turnout)
    {
        /* --turnout: Reports > Display Turnout Report..., then --sort clicks its heading and
         * --export does its Export All... */
        [self showTurnout:nil];
        if (self.turnout != nil && s.sort >= 0 && s.sort < EeUiResults_TurnoutColumns(self.res))
        {
            int asc = 1, k;
            for (k = 0; k < 2; k++)
            {
                [self.turnout clickColumn:s.sort];
                if (EeUiResults_TurnoutSortColumn(self.res, &asc) == s.sort && (asc != 0) == s.ascending)
                {
                    break;
                }
            }
        }
        if (self.turnout != nil && s.exportTo != nil)
        {
            [self.turnout exportAllTo:s.exportTo];
        }
    }
    if (s.compareWith != nil && s.compareCvr)
    {
        /* --compare cvr <file>: that file in a CVR window of its own (as Open Cast Vote Records...
         * opens it), then Compare with it; --compare-diff and --export as below */
        EeCvrWindow *cw = [EeCvrWindow openNow:s.compareWith];
        self.snapCompare = cw != nil ? [self compareWithCvr:cw filtered:NO cvrFirst:NO] : nil;
        if (self.snapCompare != nil && s.compareDiff)
        {
            [self.snapCompare setDiffOnly:YES];
        }
        if (self.snapCompare != nil && s.exportTo != nil)
        {
            [self.snapCompare exportTo:s.exportTo delim:export_delim_of(s.exportTo)];
        }
    }
    else if (s.compareWith != nil)
    {
        /* --compare results <file>: that file in a window of its own (as Open Election
         * Results... opens it), then Compare with it; --compare-diff clicks Show Differences
         * Only and --export does Export Compare... (no sheet); the PNG is of the Compare window */
        const char *paths[1];
        EeUiResults **out = NULL;
        uint32_t nout = 0, k;
        char err[600];
        paths[0] = s.compareWith.fileSystemRepresentation;
        if (EeUiResults_Load(paths, 1, NULL, NULL, NULL, &out, &nout, err, sizeof(err)) == EE_UI_RESULTS_OK &&
            nout > 0)
        {
            EeResultsWindow *other = [[EeResultsWindow alloc] initWithResults:out[0] snapshot:nil];
            for (k = 1; k < nout; k++)
            {
                EeUiResults_Free(out[k]);
            }
            self.snapCompare = [self compareWith:other];
            if (self.snapCompare != nil && s.compareDiff)
            {
                [self.snapCompare setDiffOnly:YES];
            }
            if (self.snapCompare != nil && s.exportTo != nil)
            {
                [self.snapCompare exportTo:s.exportTo delim:export_delim_of(s.exportTo)];
            }
        }
        else
        {
            fprintf(stderr, "compare: %s\n", err);
        }
        free(out);
    }
    if (!s.turnout && s.compareWith == nil && s.exportTo != nil)
    {
        /* --export: Export Election Results..., the displayed view (no sheet) */
        [self exportTo:s.exportTo layout:EE_UI_RESULTS_EXPORT_VIEW rows:nil delim:export_delim_of(s.exportTo)];
    }
    if (s.exportDetail != nil)
    {
        /* --export-detail: Export Election Results..., All detail (no sheet) */
        [self exportTo:s.exportDetail layout:EE_UI_RESULTS_EXPORT_DETAIL rows:nil delim:export_delim_of(s.exportDetail)];
    }
    if (s.loadSummary && self.summaryAlert == nil)
    {
        [self showLoadSummary:nil];
    }
    else if (s.optionsWindow)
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
      NSWindow *target = self.snapCompare != nil                      ? self.snapCompare.window
                         : s.loadSummary && self.summaryAlert != nil    ? self.summaryAlert.window
                         : s.optionsWindow && self.optionsSheet != nil ? self.optionsSheet.sheet
                         : self.filterSheet != nil                     ? self.filterSheet.sheet
                         : self.turnout != nil                         ? self.turnout.window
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
      if (self.window.attachedSheet != nil)
      {
          [self.window endSheet:self.window.attachedSheet];
      }
      [NSApp terminate:nil];
    });
}

/* ---- loading (a background queue behind Windows' progress window, as a sheet) ---- */

typedef struct ResLoadCx
{
    volatile int32_t cancel;
    volatile int percent; /* last percent shown */
    void *bar;            /* (__bridge) NSProgressIndicator */
} ResLoadCx;

static int on_progress(void *user, unsigned percent, unsigned rows)
{
    ResLoadCx *cx = (ResLoadCx *)user;
    (void)rows;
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

+ (void)openPaths:(NSArray<NSString *> *)paths over:(NSWindow *)parent snapshot:(EeResultsSnapshot *)snap
{
    NSAlert *a;
    NSProgressIndicator *bar;
    ResLoadCx *cx;
    NSMutableArray<NSString *> *copies = [NSMutableArray arrayWithArray:paths];
    CFAbsoluteTime started = CFAbsoluteTimeGetCurrent();
    if (paths.count == 0 || (cx = (ResLoadCx *)calloc(1, sizeof(ResLoadCx))) == NULL)
    {
        return;
    }
    /* Windows' "Loading Election Results": the words, a bar and Cancel */
    a = [[NSAlert alloc] init];
    a.messageText = @"Loading Election Results";
    a.informativeText = @"Loading election results…";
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
      EeUiResults **out = NULL;
      uint32_t nout = 0, i;
      char err[600];
      int st = EE_UI_RESULTS_ERROR;
      NSString *errText;
      if (utf8 != NULL)
      {
          for (i = 0; i < copies.count; i++)
          {
              utf8[i] = copies[i].fileSystemRepresentation;
          }
          st = EeUiResults_Load(utf8, (uint32_t)copies.count, on_progress, cx, &cx->cancel, &out, &nout, err,
                                sizeof(err));
          free(utf8);
      }
      else
      {
          snprintf(err, sizeof(err), "Out of memory.");
      }
      errText = ns_utf8(err); /* (a block cannot use the array) */
      fprintf(stderr, "results: %u files, %u elections in %.2f s\n", (unsigned)copies.count, nout,
              CFAbsoluteTimeGetCurrent() - started);
      dispatch_async(dispatch_get_main_queue(), ^{
        uint32_t k;
        if (parent != nil && parent.attachedSheet == a.window)
        {
            [parent endSheet:a.window returnCode:NSModalResponseStop];
        }
        free(cx);
        if (st == EE_UI_RESULTS_OK)
        {
            for (k = 0; k < nout; k++)
            {
                /* (the first window makes the --snapshot) */
                (void)[[EeResultsWindow alloc] initWithResults:out[k] snapshot:k == 0 ? snap : nil];
            }
            free(out);
            if (nout == 0 && snap != nil)
            {
                [NSApp terminate:nil];
            }
        }
        else if (st == EE_UI_RESULTS_ERROR)
        {
            fprintf(stderr, "results: %s\n", errText.UTF8String);
            if (snap != nil)
            {
                [NSApp terminate:nil];
            }
            else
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
        [EeResultsWindow openPaths:paths over:parent snapshot:nil];
      });
    };
    panel.allowsMultipleSelection = YES;
    panel.message = @"Choose election results files (ZIP, CSV, TSV, TXT, XML, XLS, XLSX or PDF).";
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
