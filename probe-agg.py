import sys, collections, statistics
path = sys.argv[1]
mode = sys.argv[2] if len(sys.argv) > 2 else "summary"
tries = collections.OrderedDict()
for line in open(path, encoding="utf-8", errors="replace"):
    p = line.rstrip("\n").split("\t")
    if len(p) < 3:
        continue
    tries.setdefault(p[0], []).append(p[1:])

def spans(rows):
    out = []
    for r in rows:
        if r[0] == "SPAN":
            out.append((r[1], int(r[2]), int(r[3]), int(r[4])))
    return out

for t, rows in tries.items():
    sp = spans(rows)
    notes = [r[1] for r in rows if r[0] == "NOTE"]
    cpu = [r[1] for r in rows if r[0] == "CPU"]
    whole = [s for s in sp if s[0].endswith("WHOLE FACT PASS")]
    attr = [s for s in sp if s[0].startswith("ATTR:")]
    parts = []
    for s in sorted(whole, key=lambda s: s[1]):
        parts.append("%s %d-%d (%d)" % (s[0].replace(":WHOLE FACT PASS", ""), s[1], s[2], s[3]))
    pr = [s for s in sp if s[0].endswith(":CollectPlanRegressionFactsAsync")]
    prs = ["%s %d-%d (%d)" % (s[0].split(":")[0], s[1], s[2], s[3]) for s in sorted(pr, key=lambda s: s[1])]
    a = ["%s %d-%d (%d)" % (s[0][:40], s[1], s[2], s[3]) for s in sorted(attr, key=lambda s: s[1])]
    print("KEEP: %s | %s | whole: %s" % (t, cpu[0] if cpu else "", "; ".join(parts)))
    print("KEEP:   attr: %s" % "; ".join(a))
    print("KEEP:   planreg: %s" % "; ".join(prs))
    if mode == "full":
        for n in notes:
            print("KEEP:   note: " + n[:900])
        for s in sorted(sp, key=lambda s: -s[3])[:14]:
            print("KEEP:   top %s %d-%d (%d)" % s)
    else:
        for n in notes:
            if n.startswith("analyze_server"):
                print("KEEP:   " + n[:400])
