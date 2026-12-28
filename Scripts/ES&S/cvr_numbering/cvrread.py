"""Extract (Cast Vote Record number, Batch) from ES&S CVR exports, in file order.

usage: cvrread.py out.tsv file1 [file2 ...]
xlsx files are streamed (regex over sheet XML); csv files via csv module.
"""
import sys, zipfile, re, csv, html

csv.field_size_limit(1 << 30)
ROW = re.compile(rb'<row[^>]*>(.*?)</row>', re.S)
CELL = re.compile(rb'<c r="([A-Z]+)\d+"([^>]*?)(?:/>|>(.*?)</c>)', re.S)
V = re.compile(rb'<v>(.*?)</v>', re.S)
T = re.compile(rb'<t[^>]*>(.*?)</t>', re.S)


def shared_strings(z):
    if 'xl/sharedStrings.xml' not in z.namelist():
        return []
    data = z.read('xl/sharedStrings.xml')
    out = []
    for m in re.finditer(rb'<si>(.*?)</si>', data, re.S):
        out.append(html.unescape(b''.join(T.findall(m.group(1))).decode('utf-8', 'replace')))
    return out


def xlsx_rows(path, want=('A', 'B')):
    z = zipfile.ZipFile(path)
    ss = shared_strings(z)
    sheet = sorted(n for n in z.namelist() if n.startswith('xl/worksheets/sheet'))[0]
    f = z.open(sheet)
    buf = b''
    while True:
        chunk = f.read(1 << 22)
        if not chunk:
            break
        buf += chunk
        last = buf.rfind(b'</row>')
        if last < 0:
            continue
        part, buf = buf[:last + 6], buf[last + 6:]
        for rm in ROW.finditer(part):
            vals = {}
            for cm in CELL.finditer(rm.group(1)):
                col = cm.group(1).decode()
                if col not in want:
                    continue
                attrs, inner = cm.group(2), cm.group(3) or b''
                v = V.search(inner)
                if v:
                    s = v.group(1).decode()
                    if b't="s"' in attrs:
                        s = ss[int(s)]
                else:
                    t = T.findall(inner)
                    s = html.unescape(b''.join(t).decode('utf-8', 'replace'))
                vals[col] = s
            yield [vals.get(c, '') for c in want]


def csv_rows(path):
    with open(path, encoding='utf-8-sig', errors='replace', newline='') as f:
        for r in csv.reader(f):
            yield r[:2]


def main():
    out = sys.argv[1]
    n = 0
    with open(out, 'w', encoding='utf-8') as o:
        for p in sys.argv[2:]:
            rows = xlsx_rows(p) if p.lower().endswith('.xlsx') else csv_rows(p)
            hdr = next(rows)
            has_batch = len(hdr) > 1 and hdr[1].strip() == 'Batch'
            for r in rows:
                if not r or not r[0].strip():
                    continue
                num = int(float(r[0]))
                b = r[1] if has_batch and len(r) > 1 else ''
                o.write(f'{num}\t{b}\n')
                n += 1
    print(out, n)


if __name__ == '__main__':
    main()
