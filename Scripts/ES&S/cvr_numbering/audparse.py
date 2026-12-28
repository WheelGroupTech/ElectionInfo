"""Parse an ES&S Electionware Election Audit Events Report PDF into a TSV of events.

Output columns: seq, timestamp (ISO), level, user, module, description.
Events are put in chronological order (reports printed newest-first are reversed).
"""
import sys, re, fitz, datetime, os

TS = re.compile(r'^(\d\d/\d\d/\d{4}) (\d\d:\d\d:\d\d)(AM|PM)$')
LEVELS = ('Info', 'Verbose', 'Warning', 'Error', 'Fatal')
HEADER_END = 'Module'


def page_lines(page):
    lines = [l.rstrip() for l in page.get_text().split('\n')]
    # drop header: up to first 'Module' line
    try:
        i = lines.index(HEADER_END)
        lines = lines[i + 1:]
    except ValueError:
        pass
    # drop footer: from 'Page n of' onward
    for j, l in enumerate(lines):
        if re.match(r'^Page [\d,]+ of', l):
            lines = lines[:j]
            break
    return [l for l in lines if l.strip() != '']


def parse(path):
    doc = fitz.open(path)
    events = []
    buf = []  # description lines pending
    state = 0  # 0=desc, 1=expect user, 2=expect module
    cur = None
    for page in doc:
        for l in page_lines(page):
            if state == 0:
                m = TS.match(l.strip())
                if m:
                    d, t, ap = m.groups()
                    dt = datetime.datetime.strptime(f'{d} {t}{ap}', '%m/%d/%Y %I:%M:%S%p')
                    text = ' '.join(x.strip() for x in buf)
                    lvl = ''
                    for L in LEVELS:
                        if text.startswith(L):
                            lvl = L
                            text = text[len(L):].strip()
                            break
                    cur = [dt, lvl, '', '', text]
                    buf = []
                    state = 1
                else:
                    buf.append(l)
            elif state == 1:
                cur[2] = l.strip()
                state = 2
            else:
                cur[3] = l.strip()
                events.append(cur)
                state = 0
    # orientation
    if events and events[0][0] > events[-1][0]:
        events.reverse()
    return events


def main():
    src, out = sys.argv[1], sys.argv[2]
    ev = parse(src)
    with open(out, 'w', encoding='utf-8') as f:
        for i, (dt, lvl, user, mod, text) in enumerate(ev):
            text = text.replace('\t', ' ')
            f.write(f'{i}\t{dt.isoformat()}\t{lvl}\t{user}\t{mod}\t{text}\n')
    print(os.path.basename(src), len(ev), ev[0][0] if ev else None, ev[-1][0] if ev else None)


if __name__ == '__main__':
    main()
