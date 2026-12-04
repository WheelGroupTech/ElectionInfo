/**
 * @file app_mac.h
 * @brief What the AppKit windows share: the voter list and roster windows (app_main.m), the
 *        Election Results window (results_window.m), the CVR window (cvr_window.m) and the Audit
 *        Log window (audit_window.m).
 */
#import <Cocoa/Cocoa.h>

#include "ee_ui_voters.h"  /* EeUiRule */
#include "ee_ui_windows.h" /* EE_UI_WIN_* */

@class EeCvrWindow;
struct EeUiCvr;

/* The Filter sheet's host (app_main.m): the window it filters. Windows' Filter window for a
 * voter list or roster, and its rule window for results (is / is not, a value chosen from the
 * column's). */
@protocol EeFilterHost <NSObject>
@property(strong) NSWindow *window;
- (NSString *)filterTitle;
- (NSString *)filterPrompt; /* "Display entries matching these conditions:" */
- (uint32_t)filterColumnCount;
- (const char *)filterColumnTitle:(uint32_t)column; /* NULL: not offered */
- (unsigned)filterRelations:(uint32_t)column;       /* 1u << EE_UI_REL_* */
- (NSArray<NSString *> *)filterValues:(uint32_t)column; /* nil: a typed value */
- (BOOL)filterRule:(const EeUiRule *)rule isValid:(char *)why cap:(size_t)cap;
- (void)applyFilterRules:(const EeUiRule *)rules count:(NSUInteger)n; /* OK, Apply */
- (void)filterFileName:(char *)out cap:(size_t)cap;                   /* Export Filter's name */
- (int)saveFilterTo:(const char *)path
              rules:(const EeUiRule *)rules
              count:(uint32_t)n
              delim:(char)delim
              error:(char *)err
                cap:(size_t)cap;
- (int)loadFilterFrom:(const char *)path
                rules:(EeUiRule **)rules
                count:(uint32_t *)n
              message:(char *)msg
                  cap:(size_t)msgcap
               detail:(char *)detail
                  cap:(size_t)detailcap;
- (void)filterSheetClosed; /* the sheet has gone */
@optional
/* for the Audit Log window, as on Windows: a relation's words for a column ("on or after"; NULL
 * for the Filter sheet's), and a column whose value is typed, its values only suggestions (a
 * combo box) */
- (const char *)filterRelationText:(int)relation column:(uint32_t)column;
- (BOOL)filterTyped:(uint32_t)column;
@end

/* The Filter sheet (app_main.m): "<column> <relation> <value> then Include/Exclude" rules, each
 * on or off; Reset, Add, Remove; Export Filter... and Load Filter...; OK, Cancel, Apply */
@interface EeFilterSheet : NSObject
@property(strong) NSWindow *sheet;
- (instancetype)initWithHost:(id<EeFilterHost>)host rules:(const EeUiRule *)rules count:(NSUInteger)n;
- (void)loadFilterFrom:(NSString *)path;                       /* --load-filter */
- (void)exportFilterTo:(NSString *)chosen type:(NSInteger)type; /* --export-filter */
- (void)close;
@end

/* Exports (app_main.m): the field separator, as on Windows (a typed .csv or .tsv wins, else
 * the chosen type, 0 CSV or 1 TSV, whose extension is then added to *path); the save sheet's
 * file type below it (UTF-8 CSV or TSV), calling exportTypeChanged: on @p target, which passes
 * it to export_type_changed (the name's extension follows the type) */
char export_delim(NSString **path, NSInteger type);
NSPopUpButton *export_type_popup(NSView *extra, id target);
void export_type_changed(NSPopUpButton *type);

/* the kinds of window, for the menu bar they share: an item's or a menu's tag says which kinds
 * show it (0: every kind; or the kinds' bits) */
enum
{
    EE_MENU_ALL = 0,
    EE_MENU_VOTERS = 1,  /* voter list and roster windows */
    EE_MENU_RESULTS = 2, /* Election Results windows */
    EE_MENU_RESCMP = 4,  /* a results Compare window (Windows' File, Edit and View) */
    EE_MENU_CVR = 8,     /* a CVR window */
    EE_MENU_AUDIT = 16,  /* an Audit Log window */
};

/* --snapshot of an Election Results window */
@interface EeResultsSnapshot : NSObject
@property(copy) NSString *png;
@property(assign) BOOL byPrecinct;    /* --by-precinct: View > By Precinct */
@property(assign) int sort;           /* --sort <column>[:desc]: heading clicks (-1: none) */
@property(assign) BOOL ascending;
@property(assign) BOOL loadSummary;   /* --load-summary: the PNG is of the Load Summary */
@property(assign) BOOL optionsWindow; /* --options-window: the PNG is of the Settings sheet */
@property(assign) int zoom;           /* --zoom <percent>: 0 for none */
@property(assign) int voteTypes;      /* --vote-types 0|1: -1 for none */
@property(assign) int partyFirst;     /* --party-first rep|dem: -1 for none */
@property(assign) BOOL filterWindow;  /* --filter-window: the PNG is of the Filter sheet */
@property(strong) NSArray<NSString *> *rules; /* --include / --exclude: "+<column>=<value>", "-..." */
@property(copy) NSString *loadFilter;   /* --load-filter <file>: Load Filter... in the sheet */
@property(copy) NSString *exportFilter; /* --export-filter <file>: then Export Filter... */
@property(assign) BOOL turnout;         /* --turnout: the PNG is of the Turnout Report (--sort
                                         * clicks its heading instead) */
@property(copy) NSString *exportTo;     /* --export <file>: Export Election Results..., the
                                         * displayed view (with --turnout: the report's Export
                                         * All...) */
@property(copy) NSString *exportDetail; /* --export-detail <file>: Export Election Results...,
                                         * All detail */
@property(copy) NSString *compareWith;  /* --compare results <file>: Compare with that file's
                                         * window; the PNG is of the Compare window (--export:
                                         * Export Compare...) */
@property(assign) BOOL compareDiff;     /* --compare-diff: then View > Show Differences Only */
@property(assign) BOOL compareCvr;      /* --compare cvr <file>: compareWith is Cast Vote Records,
                                         * opened in a CVR window, then Compare with it */
@end

/* a results window's Turnout Report (results_window.m): the menu bar shows the results menus
 * while it is in front */
@interface EeTurnoutWindow : NSObject
@end

/* a results Compare window (results_window.m): the menu bar shows its File, Edit and View while
 * it is in front */
@interface EeResCompareWindow : NSObject
@end

/* Windows' Election Results window (results_window.m) */
@interface EeResultsWindow : NSObject
@property(strong) NSWindow *window;

/* File > Open Election Results...: the open panel over @p parent (or on its own), then the files
 * load behind a progress sheet and each election opens a window */
+ (void)chooseOver:(NSWindow *)parent;

/* open these files as election results, as the panel would; @p snap (or nil) for --snapshot */
+ (void)openPaths:(NSArray<NSString *> *)paths over:(NSWindow *)parent snapshot:(EeResultsSnapshot *)snap;

/* the Compare menu while a results window (or its Turnout Report) is in front: Compare with each
 * other results window and each CVR window */
+ (void)fillCompareMenu:(NSMenu *)menu;

/* the Compare menu while a CVR window (or one of its reports) is in front: Compare with each
 * results window (Windows' question first while the CVR is filtered) */
+ (void)fillCompareMenu:(NSMenu *)menu forCvr:(EeCvrWindow *)cvrWindow;

/* the open results windows, and a window's results (for an audit window's Check Ballot Counts) */
+ (NSArray<EeResultsWindow *> *)openWindows;
- (struct EeUiResults *)results;

/* --check-counts results <file> with --audit: the file loaded as election results (blocking) in a
 * results window of its own; the window, or nil */
+ (EeResultsWindow *)openNow:(NSString *)path;

/* --compare results <file> with --cvr: that file in a results window of its own, then the CVR
 * window's Compare with it (the filter's ballots while a rule is on), Show Differences Only with
 * @p diff, Export Compare... to @p exportTo (or nil); the Compare window, or nil */
+ (NSWindow *)compareSnapshotForCvr:(EeCvrWindow *)cvrWindow
                            results:(NSString *)path
                           diffOnly:(BOOL)diff
                           exportTo:(NSString *)exportTo;
@end

/* --snapshot of a CVR window */
@interface EeCvrSnapshot : NSObject
@property(copy) NSString *png;
@property(assign) int sort; /* --sort <column>[:desc]: heading clicks (-1: none) */
@property(assign) BOOL ascending;
@property(strong) NSArray<NSString *> *rules; /* --include / --exclude: "+<column>=<value>", "-..." */
@property(assign) BOOL filterWindow;          /* --filter-window: the PNG is of the Filter sheet */
@property(copy) NSString *loadFilter;         /* --load-filter <file>: Load Filter... in the sheet */
@property(copy) NSString *exportFilter;       /* --export-filter <file>: then Export Filter... */
@property(assign) int report;                 /* --cvr-report <name>: -1 none, EE_UI_CVRREP_*, 6 the
                                               * tabulation, 7 filtered, 8 the ranked-choice rounds, 9
                                               * filtered; --sort clicks its heading */
@property(assign) BOOL optionsWindow;         /* --options-window: the PNG is of the Settings sheet */
@property(assign) int mergeWriteins;          /* --merge-writeins 0|1: as the sheet's OK, unsaved; -1 */
@property(assign) int partyFirst;             /* --party-first rep|dem: the same; -1 for none */
@property(copy) NSString *exportTo;           /* --export <file>: File > Export Cast Vote Records...
                                               * (with --cvr-report the report's Export All...;
                                               * with --compare Export Compare...), without the
                                               * sheet */
@property(copy) NSString *compareWith;        /* --compare results <file>: that file in a results
                                               * window, then Compare with it; the PNG is of the
                                               * Compare window */
@property(assign) BOOL compareDiff;           /* --compare-diff: then View > Show Differences Only */
@end

/* Windows' CVR window (cvr_window.m) */
@interface EeCvrWindow : NSObject
@property(strong) NSWindow *window;

/* File > Open Cast Vote Records...: the open panel over @p parent (or on its own), then the
 * files load behind a progress sheet and open in a window of their own */
+ (void)chooseOver:(NSWindow *)parent;

/* open these files as Cast Vote Records, as the panel would; @p snap (or nil) for --snapshot */
+ (void)openPaths:(NSArray<NSString *> *)paths over:(NSWindow *)parent snapshot:(EeCvrSnapshot *)snap;

/* Reports (the menu bar's items) and Edit > Options... (the Settings item) */
- (IBAction)tabulateAll:(id)sender;
- (IBAction)tabulateFiltered:(id)sender;
- (IBAction)tabulateRcv:(id)sender;
- (IBAction)tabulateRcvFiltered:(id)sender;
- (IBAction)showCvrReport:(NSMenuItem *)sender; /* (representedObject: EE_UI_CVRREP_*) */
- (IBAction)showOptions:(id)sender;

/* File > Export Cast Vote Records... */
- (IBAction)exportCvr:(id)sender;

/* Compare (results_window.m's): the open CVR windows, the one in front (or the CVR window of the
 * report in front), its records, its write-in option (as its tabulations merge them), a message
 * over it; --compare cvr <file> with --results: the file loaded as Cast Vote Records (blocking) in
 * a window of its own, or nil */
+ (NSArray<EeCvrWindow *> *)openWindows;
+ (EeCvrWindow *)frontWindow;
- (struct EeUiCvr *)records;
- (int)mergeWriteins;
- (void)alert:(NSString *)message;
+ (EeCvrWindow *)openNow:(NSString *)path;
@end

/* a CVR window's tabulation or value report (cvr_window.m): its kind of window for the menu bar */
@interface EeCvrReportWindow : NSObject
@property(strong) NSWindow *window;
@end

/* --snapshot of an Audit Log window (of the first election's) */
@interface EeAuditSnapshot : NSObject
@property(copy) NSString *png;
@property(copy) NSString *log;   /* --audit-log <name>: View > Log > that log ("All", "Election", ...) */
@property(assign) int copy;      /* --audit-copy <n>: View > Copy > the n-th copy listed (from 0); -1 */
@property(assign) int view;      /* --audit-view events|batches: View > Events or Ballot Batches; -1 */
@property(assign) int sort;      /* --sort <column>[:desc]: heading clicks (-1: none) */
@property(assign) BOOL ascending;
@property(assign) int select;    /* --select <row>: that row selected (the status line's second part); -1 */
@property(assign) int gotoEvent; /* --goto-event <row>: Go to Event from that batch row; -1 */
@property(strong) NSArray<NSString *> *rules; /* --include / --exclude: "+<column><op><value>", "-..."
                                               * (op "=", "!=", "~", "!~", ">=", "<") */
@property(assign) BOOL filterWindow;          /* --filter-window: the PNG is of the Filter sheet */
@property(copy) NSString *loadFilter;         /* --load-filter <file>: Load Filter... in the sheet */
@property(copy) NSString *exportFilter;       /* --export-filter <file>: then Export Filter... */
@property(assign) int report;    /* --audit-report copies|accounting|timeline|notable|users: EE_UI_AUDREP_*,
                                  * the PNG is of its window and --sort clicks its heading; -1 */
@property(assign) int reportTab; /* --audit-tab <n>: Ballot Accounting's, Notable Events' tab; -1 */
@property(assign) int reportRow; /* --report-row <row>: that report row double-clicked; -1 */
@property(assign) int zoom;           /* --zoom <percent>: as Settings' OK sets it, unsaved; 0 none */
@property(copy) NSString *testWords;  /* --test-words <words>: Hart's test words, unsaved; nil */
@property(assign) BOOL optionsWindow; /* --options-window: the PNG is of the Settings sheet */
@property(copy) NSString *exportTo;   /* --export <file>: File > Export..., the displayed view (with
                                       * --audit-report, the report's Export All...) */
@property(copy) NSString *exportReload; /* --export-reloadable <file>: File > Export..., Reloadable */
@property(copy) NSString *checkWith;    /* --check-counts results|cvr <file>: that file in a window of its own,
                                         * then Compare > Check Ballot Counts with it; the PNG is of the
                                         * Ballot Reconciliation and --export is its Export All... */
@property(assign) BOOL checkCvr;        /* (the file is Cast Vote Records) */
@end

/* What a listed window holds (the Window menu, Windows' EeWin_Describe): the methods of each listed
 * window's delegate (the voter, CVR, results and audit windows, their reports and comparisons) */
@protocol EeWindowFacts
- (int)eeWinKind;          /* EE_UI_WIN_* */
- (NSString *)eeWinPath;   /* its first file (a report's, its window's), or nil */
- (long long)eeWinRecords; /* the records it holds, -1 when it has none to report */
@end

/* the windows the Window menu and the Windows... dialog list, most recently used first (front to
 * back, then the minimized ones), at most 256, with their NSWindows in @p handles (window_list.m) */
uint32_t ee_mac_collect_windows(EeUiWinInfo *out, NSMutableArray<NSWindow *> *handles);

/* close @p wins (as their close buttons do), asking first over @p over when there are several */
void ee_mac_close_windows(NSArray<NSWindow *> *wins, NSWindow *over);

/* Window > Windows... (window_list.m, Windows' WinList_*): one at a time, closed with its opener */
@interface EeWindowList : NSObject
@property(strong) NSWindow *window;
+ (EeWindowList *)showOver:(NSWindow *)opener; /* (the open one brought forward) */
+ (EeWindowList *)current;                     /* the open dialog, or nil */
- (void)printRows;                             /* (--window-list) */
@end

/* a Help topic's window, Windows' "Help — <topic>" (help_window.m) */
@interface EeHelpWindow : NSObject
@property(strong) NSWindow *window;

/* Help > <topic>: the topic of @p kind (EE_UI_HELP_*) in a window of its own over @p parent */
+ (EeHelpWindow *)showKind:(int)kind topic:(uint32_t)topic over:(NSWindow *)parent;

/* the Help menu: the topics of @p kind, each sending @p action to @p target (its tag the topic, its
 * representedObject the kind) */
+ (void)fillHelpMenu:(NSMenu *)menu kind:(int)kind target:(id)target action:(SEL)action;
@end

/* Windows' Audit Log window (audit_window.m) */
@interface EeAuditWindow : NSObject
@property(strong) NSWindow *window;

/* YES for an Audit Log window's or its reports' window delegate (the Help menu's topics) */
+ (BOOL)isAuditDelegate:(id)d;

/* File > Open Audit Logs...: the open panel over @p parent (or on its own), then the files load
 * behind a progress sheet and each election opens a window of its own */
+ (void)chooseOver:(NSWindow *)parent;

/* open these files as audit logs, as the panel would; @p snap (or nil) for --snapshot */
+ (void)openPaths:(NSArray<NSString *> *)paths over:(NSWindow *)parent snapshot:(EeAuditSnapshot *)snap;

/* the menu bar's View menu while an Audit Log window is in front: the batches item's name, the
 * Log and Copy submenus (the items with identifiers "audit-log" and "audit-copy") */
+ (void)fillViewMenu:(NSMenu *)view;

/* the Compare menu while an Audit Log window is in front: Check Ballot Counts with each results
 * and CVR window (Windows' order: as they opened), or the grayed note */
+ (void)fillCompareMenu:(NSMenu *)menu;

/* Check Ballot Counts with each Audit Log window, added to the Compare menu of @p from (a results
 * or CVR window; nil grays them), as Windows' Res_FillCompareMenu lists them */
+ (void)addCheckItemsTo:(NSMenu *)menu from:(id)from;

/* View (the menu bar's items) */
- (IBAction)showAuditEvents:(id)sender;
- (IBAction)showAuditBatches:(id)sender;
- (IBAction)showAuditLog:(NSMenuItem *)sender;  /* (representedObject: the log kind, 0 All) */
- (IBAction)showAuditCopy:(NSMenuItem *)sender; /* (representedObject: the copy, -1 merged) */
- (IBAction)resetSort:(id)sender;

/* File > Export... (the menu bar's) */
- (IBAction)exportAudit:(id)sender;

/* Filter (the menu bar's) */
- (IBAction)showFilter:(id)sender;
- (IBAction)resetFilter:(id)sender;

/* Reports (the menu bar's) */
- (IBAction)showCopiesCheck:(id)sender;
- (IBAction)showBallotAccounting:(id)sender;
- (IBAction)showTimeline:(id)sender;
- (IBAction)showNotableEvents:(id)sender;
- (IBAction)showUsersReport:(id)sender;
- (IBAction)selectSession:(id)sender; /* (its title: Select Session... or Select Task...) */
@end
