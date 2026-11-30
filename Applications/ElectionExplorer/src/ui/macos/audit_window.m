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
 *        after / before) and Reset Filter, and Windows' status line in two parts. The menu bar's
 *        View menu is filled for it (app_main.m). The rows come from the engine through
 *        ee_ui_audit.h (plain C). Compiled with ARC.
 */

#import "app_mac.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "ee_ui_audit.h"

static NSString *ns_utf8(const char *s)
{
    return [NSString stringWithUTF8String:s != NULL ? s : ""] ?: @"";
}

@implementation EeAuditSnapshot
@end

@interface EeAuditWindow () <NSTableViewDataSource, NSTableViewDelegate, NSWindowDelegate, NSMenuDelegate,
                             NSMenuItemValidation, EeFilterHost>
@property(strong) EeFilterSheet *filterSheet; /* the Filter sheet while it is open */
@property(strong) NSTableView *table;
@property(strong) NSTextField *status;    /* Windows' status bar, part 1 */
@property(strong) NSTextField *selection; /* part 2: where the focused row comes from */
@property(assign) EeUiAudit *aud;
@property(assign) int zoom; /* the list's text size (the saved zoom, as on Windows) */
@property(strong) EeAuditSnapshot *snap; /* --snapshot (nil: none) */
@end

static NSMutableArray<EeAuditWindow *> *g_audits; /* every open Audit Log window */

@implementation EeAuditWindow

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
    EeUiOptions opts;
    self = [super init];
    if (self == nil)
    {
        EeUiAudit_Free(aud);
        return nil;
    }
    self.aud = aud;
    self.snap = snap;
    EeUiOptions_Load(&opts);
    self.zoom = EeUiOptions_ClampZoom(opts.zoom_percent);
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
    dispatch_async(dispatch_get_main_queue(), ^{
      /* (kept until its window has finished closing) */
      [g_audits removeObject:self];
    });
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

/* the right-click menu, as on Windows: Copy, and Go to Event on a batch (the row clicked selected
 * first; Windows' Export Selected... comes with the Export) */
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
    if (item.action == @selector(resetFilter:))
    {
        /* (grayed while there are no rules, as on Windows) */
        return self.window.attachedSheet == nil && EeUiAudit_RuleCount(self.aud) > 0;
    }
    return YES;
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

/* ---- --snapshot ---- */

- (void)snapshotActions
{
    EeAuditSnapshot *s = self.snap;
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
    if (s.sort >= 0 && (uint32_t)s.sort < EeUiAudit_Columns(self.aud))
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
    fprintf(stderr, "audit status: %s | %s\n", self.status.stringValue.UTF8String,
            self.selection.stringValue.UTF8String);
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
