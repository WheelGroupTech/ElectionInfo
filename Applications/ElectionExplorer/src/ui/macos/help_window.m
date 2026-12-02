/**
 * @file help_window.m
 * @brief The Mac's Help topics, as Windows' (main.c: App_ShowHelpTopicOn): a topic's window,
 *        "Help — <topic>" (the text, read only, and OK), over the window whose Help menu opened
 *        it. The menu bar's Help menu lists the topics of the window in front (app_main.m); the
 *        topics and their text come from ee_ui_help.h. Compiled with ARC.
 */

#import "app_mac.h"

#include "ee_ui_help.h"

static NSMutableArray<EeHelpWindow *> *g_helps; /* every open Help window (kept until closed) */

@interface EeHelpWindow () <NSWindowDelegate>
@end

@implementation EeHelpWindow

+ (EeHelpWindow *)showKind:(int)kind topic:(uint32_t)topic over:(NSWindow *)parent
{
    EeHelpWindow *h = [[EeHelpWindow alloc] init];
    NSScrollView *scroll = [NSTextView scrollableTextView];
    NSTextView *text = (NSTextView *)scroll.documentView;
    NSButton *ok = [NSButton buttonWithTitle:@"OK" target:h action:@selector(ok:)];
    NSButton *esc = [NSButton buttonWithTitle:@"" target:h action:@selector(ok:)];
    NSView *content;
    NSRect pf;
    h.window = [[NSWindow alloc]
        initWithContentRect:NSMakeRect(0, 0, 470, 360) /* (Windows' size) */
                  styleMask:NSWindowStyleMaskTitled | NSWindowStyleMaskClosable | NSWindowStyleMaskResizable
                    backing:NSBackingStoreBuffered
                      defer:NO];
    h.window.title = [NSString stringWithUTF8String:EeUiHelp_Title(kind, topic)] ?: @"Help";
    h.window.releasedWhenClosed = NO;
    h.window.tabbingMode = NSWindowTabbingModeDisallowed;
    h.window.delegate = h;
    content = h.window.contentView;
    text.string = [NSString stringWithUTF8String:EeUiHelp_Text(kind, topic)] ?: @"";
    text.editable = NO; /* (read only, as Windows' box; the text can still be selected and copied) */
    text.font = [NSFont systemFontOfSize:NSFont.systemFontSize];
    text.textContainerInset = NSMakeSize(4, 4);
    scroll.borderType = NSBezelBorder;
    scroll.translatesAutoresizingMaskIntoConstraints = NO;
    ok.keyEquivalent = @"\r"; /* (Return is OK and Esc closes, as Windows' dialog) */
    ok.translatesAutoresizingMaskIntoConstraints = NO;
    esc.keyEquivalent = @"\033";
    esc.bordered = NO; /* (no size and no border: there for its key only) */
    esc.frame = NSZeroRect;
    [content addSubview:scroll];
    [content addSubview:ok];
    [content addSubview:esc];
    [NSLayoutConstraint activateConstraints:@[
        [scroll.topAnchor constraintEqualToAnchor:content.topAnchor constant:12],
        [scroll.leadingAnchor constraintEqualToAnchor:content.leadingAnchor constant:12],
        [scroll.trailingAnchor constraintEqualToAnchor:content.trailingAnchor constant:-12],
        [scroll.bottomAnchor constraintEqualToAnchor:ok.topAnchor constant:-10],
        [ok.trailingAnchor constraintEqualToAnchor:content.trailingAnchor constant:-12],
        [ok.bottomAnchor constraintEqualToAnchor:content.bottomAnchor constant:-12],
        [ok.widthAnchor constraintGreaterThanOrEqualToConstant:90],
    ]];
    if (parent != nil)
    {
        /* (centered over the window whose menu opened it, as Windows' App_CenterModalClient) */
        pf = parent.frame;
        [h.window setFrameOrigin:NSMakePoint(NSMidX(pf) - NSWidth(h.window.frame) / 2,
                                             NSMidY(pf) - NSHeight(h.window.frame) / 2)];
    }
    else
    {
        [h.window center];
    }
    if (g_helps == nil)
    {
        g_helps = [NSMutableArray array];
    }
    [g_helps addObject:h];
    [h.window makeKeyAndOrderFront:nil];
    [h.window makeFirstResponder:ok];
    [text scrollRangeToVisible:NSMakeRange(0, 0)]; /* (the text starts at its top) */
    return h;
}

- (void)ok:(id)sender
{
    [self.window close];
}

- (void)windowWillClose:(NSNotification *)note
{
    EeHelpWindow *me = self;
    dispatch_async(dispatch_get_main_queue(), ^{
      /* (kept until its window has finished closing) */
      [g_helps removeObject:me];
    });
}

+ (void)fillHelpMenu:(NSMenu *)menu kind:(int)kind target:(id)target action:(SEL)action
{
    uint32_t t;
    [menu removeAllItems];
    for (t = 0; t < EeUiHelp_Topics(kind); t++)
    {
        NSMenuItem *item = [menu addItemWithTitle:[NSString stringWithUTF8String:EeUiHelp_MenuText(kind, t)]
                                           action:action
                                    keyEquivalent:@""];
        item.target = target;
        item.tag = (NSInteger)t;
        item.representedObject = @(kind);
    }
}

@end
