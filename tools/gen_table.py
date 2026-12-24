#!/usr/bin/env python3
"""Generate src/table.blood from the Redis 8.12.2 command-info/config dumps.

Usage: python3 tools/gen_table.py [path/to/redis8] 
Defaults to $REDIS8 or ~/.local/opt/pulse-tools/redis-8.12.2.
"""
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def bstr(s):
    if s is None:
        s = ""
    out = ['"']
    for ch in s:
        o = ord(ch)
        if ch == "\\":
            out.append("\\\\")
        elif ch == '"':
            out.append('\\"')
        elif ch == "\n":
            out.append("\\n")
        elif ch == "\r":
            out.append("\\r")
        elif ch == "\t":
            out.append("\\t")
        elif 32 <= o <= 126:
            out.append(ch)
        else:
            out.append("\\x00")
    out.append('"')
    return "".join(out)


def fnv1a(name):
    h = 14695981039346656037
    for b in name.encode():
        if 65 <= b <= 90:
            b += 32
        h ^= b
        h = (h * 1099511628211) & 0xFFFFFFFFFFFFFFFF
    return h


def topo_order(lists):
    edges = {v: set() for lst in lists for v in lst}
    for lst in lists:
        for a, b in zip(lst, lst[1:]):
            edges[a].add(b)
    indeg = {v: 0 for v in edges}
    for a in edges:
        for b in edges[a]:
            indeg[b] += 1
    q = sorted(v for v in edges if indeg[v] == 0)
    order = []
    while q:
        q.sort()
        a = q.pop(0)
        order.append(a)
        for b in sorted(edges[a]):
            indeg[b] -= 1
            if indeg[b] == 0:
                q.append(b)
    return order


def main():
    redis8 = sys.argv[1] if len(sys.argv) > 1 else os.environ.get(
        "REDIS8", os.path.expanduser("~/.local/opt/pulse-tools/redis-8.12.2")
    )
    info = json.load(open(os.path.join(redis8, "command-info.json")))
    docs = json.load(open(os.path.join(redis8, "command-docs.json")))
    config = json.load(open(os.path.join(redis8, "config.json")))

    # Flatten: top-level commands first, then all subcommands.
    top = list(info)
    subs = []
    for e in top:
        for s in e[9]:
            subs.append((e[0], s))
    entries = top + [s for _, s in subs]
    # Map flattened index to parent index, and group subcommands by parent.
    parent_of = [-1] * len(top)
    first_sub = [0] * len(top)
    sub_count = [0] * len(top)
    idx_of_name = {}
    for i, e in enumerate(top):
        idx_of_name[e[0]] = i
    pos = len(top)
    for pi, e in enumerate(top):
        first_sub[pi] = pos
        sub_count[pi] = len(e[9])
        for s in e[9]:
            idx_of_name[s[0]] = pos
            parent_of.append(pi)
            pos += 1

    # Canonical flag / acl / keyspec flag order.
    flag_lists = [e[2] for e in entries]
    flags = topo_order(flag_lists)
    flag_bit = {f: i for i, f in enumerate(flags)}
    acl_lists = [e[6] for e in entries]
    acls = topo_order(acl_lists)
    acl_bit = {a: i for i, a in enumerate(acls)}
    ks_lists = [ks["flags"] for e in entries for ks in e[8]]
    ks_flags = topo_order(ks_lists)
    ks_bit = {f: i for i, f in enumerate(ks_flags)}

    def mask(vals, table):
        m = 0
        for v in vals:
            m |= 1 << table[v]
        return m

    # Tips flattened.
    tips = []
    tip_first = []
    tip_count = []
    for e in entries:
        tip_first.append(len(tips))
        tip_count.append(len(e[7]))
        tips.extend(e[7])

    # Key specs flattened.
    specs = []
    spec_first = []
    spec_count = []
    for e in entries:
        spec_first.append(len(specs))
        spec_count.append(len(e[8]))
        for ks in e[8]:
            bs = ks.get("begin_search", {})
            fk = ks.get("find_keys", {})
            bt = bs.get("type", "unknown")
            bkind = {"index": 0, "keyword": 1, "unknown": 2}.get(bt, 2)
            bspec = bs.get("spec", {})
            ft = fk.get("type", "unknown")
            fkind = {"range": 0, "keynum": 1, "unknown": 2}.get(ft, 2)
            fspec = fk.get("spec", {})
            specs.append(
                {
                    "flags": mask(ks.get("flags", []), ks_bit),
                    "bkind": bkind,
                    "bidx": bspec.get("index", 0),
                    "keyword": bspec.get("keyword", ""),
                    "startfrom": bspec.get("startfrom", 0),
                    "fkind": fkind,
                    "lastkey": fspec.get("lastkey", 0),
                    "keystep": fspec.get("keystep", 0),
                    "limit": fspec.get("limit", 0),
                    "keynumidx": fspec.get("keynumidx", 0),
                    "firstkey": fspec.get("firstkey", 0),
                    "notes": ks.get("notes", ""),
                }
            )

    # Docs flattened. Docs JSON has subcommands nested under top-level docs.
    docs_by_name = {}

    def add_docs(name, d):
        docs_by_name[name] = d
        for sn, sd in d.get("subcommands", {}).items():
            add_docs(sn, sd)

    for name, d in docs.items():
        add_docs(name, d)

    # Arg doc nodes flattened, recursive.
    argdocs = []
    arg_first = []
    arg_count = []

    def add_arg(a):
        idx = len(argdocs)
        argdocs.append(None)
        kids_first = len(argdocs)
        kids = []
        for sub in a.get("arguments", []):
            kids.append(add_arg(sub))
        # append children after parent? We already appended parent slot; children indices > idx.
        # Store first child as index right after all? Simpler: build subtree contiguously:
        # undo: create node after children.
        return idx, kids

    # Build contiguous subtrees using a placeholder list, then reorder.
    def build_args(args):
        start = len(argdocs)
        # Reserve slots: we need parent first then children contiguous.
        # Recursively flatten with pre-order.
        out_start = len(argdocs)
        argdocs.append(None)
        kids_start = len(argdocs)
        kids = []
        for a in args:
            kids.append(build_args([a])[0] if False else None)
        # simpler below
        return out_start

    # Rewrite cleanly: pre-order flatten.
    argdocs = []
    arg_first = []
    arg_count = []

    def flatten_arg(a):
        # reserve index, then flatten children
        idx = len(argdocs)
        argdocs.append(None)
        first = len(argdocs)
        for sub in a.get("arguments", []):
            flatten_arg(sub)
        cnt = len(argdocs) - first
        argflags = a.get("flags", [])
        argdocs[idx] = {
            "name": a.get("name", ""),
            "type": a.get("type", ""),
            "display_text": a.get("display_text", ""),
            "token": a.get("token", ""),
            "key_spec_index": a.get("key_spec_index", -1),
            "since": a.get("since", ""),
            "summary": a.get("summary", ""),
            "flags": argflags,
            "first": first,
            "count": cnt,
        }
        return idx

    history = []
    hist_first = []
    hist_count = []
    doc_first = []
    doc_count = []
    doc_flags_all = []

    for e in entries:
        d = docs_by_name.get(e[0], {})
        doc_first.append(len(argdocs))
        args = d.get("arguments", [])
        for a in args:
            flatten_arg(a)
        doc_count.append(len(argdocs) - doc_first[-1])
        hist_first.append(len(history))
        h = d.get("history", [])
        for item in h:
            history.append((item[0], item[1]))
        hist_count.append(len(h))
        df = d.get("doc_flags", [])
        # store doc flags as bits in CmdInfo? just flatten into string list with first/count
        # reuse tips-like separate flatten
        doc_flags_all.append(df)

    dflags = []
    dfirst = []
    dcount = []
    for e in entries:
        d = docs_by_name.get(e[0], {})
        dfirst.append(len(dflags))
        dfs = d.get("doc_flags", [])
        dcount.append(len(dfs))
        dflags.extend(dfs)

    # Lookup table, FNV-1a open addressing, size 2048.
    LOOKUP_N = 2048
    assert LOOKUP_N > len(entries) * 2
    slots = [0] * LOOKUP_N
    for idx, e in enumerate(entries):
        h = fnv1a(e[0])
        s = h & (LOOKUP_N - 1)
        while slots[s] != 0:
            assert fnv1a(entries[slots[s] - 1][0]) != h, f"hash collision {e[0]}"
            s = (s + 1) & (LOOKUP_N - 1)
        slots[s] = idx + 1

    out = []
    w = out.append
    w("/// Generated by tools/gen_table.py from the Redis 8.12.2 command table.")
    w("/// Do not edit by hand.")
    w("namespace pulse.table")
    w("")
    w(f"pub const TOP_COUNT: u64 = {len(top)}")
    w(f"pub const TOTAL_COUNT: u64 = {len(entries)}")
    w(f"pub const LOOKUP_N: u64 = {LOOKUP_N}")
    w("")
    w("/// Command flags. A flag's bit index matches the reference's output order.")
    for i, f in enumerate(flags):
        w(f"pub const FLAG_{f.upper()}: u32 = {1 << i}")
    w("")
    w("/// ACL category flags.")
    for i, a in enumerate(acls):
        name = a.lstrip("@").upper()
        w(f"pub const ACL_{name}: u32 = {1 << i}")
    w("")
    w("/// Key spec flags.")
    for i, f in enumerate(ks_flags):
        w(f"pub const KS_{f.upper()}: u32 = {1 << i}")
    w("")
    w(f"pub const FLAG_NAMES: [str; {len(flags)}] = [" + ", ".join(bstr(f) for f in flags) + "]")
    w(f"pub const ACL_NAMES: [str; {len(acls)}] = [" + ", ".join(bstr(a) for a in acls) + "]")
    w(f"pub const KS_FLAG_NAMES: [str; {len(ks_flags)}] = [" + ", ".join(bstr(f) for f in ks_flags) + "]")
    w("")
    w("pub struct KeySpec {")
    w("    pub flags: u32")
    w("    pub bkind: u8")
    w("    pub bidx: i32")
    w("    pub keyword: str")
    w("    pub startfrom: i32")
    w("    pub fkind: u8")
    w("    pub lastkey: i32")
    w("    pub keystep: i32")
    w("    pub limit: i32")
    w("    pub keynumidx: i32")
    w("    pub firstkey: i32")
    w("    pub notes: str")
    w("}")
    w("")
    w("pub struct ArgDoc {")
    w("    pub name: str")
    w("    pub type_name: str")
    w("    pub display_text: str")
    w("    pub token: str")
    w("    pub key_spec_index: i32")
    w("    pub since: str")
    w("    pub summary: str")
    w("    pub flags: u32")
    w("    pub first_child: u32")
    w("    pub child_count: u32")
    w("}")
    w("")
    w("pub const ARG_OPTIONAL: u32 = 1")
    w("pub const ARG_MULTIPLE: u32 = 2")
    w("pub const ARG_MULTIPLE_TOKEN: u32 = 4")
    w("pub const ARG_FLAG_NAMES: [str; 3] = [\"optional\", \"multiple\", \"multiple_token\"]")
    w("")
    w("pub struct HistoryEntry {")
    w("    pub since: str")
    w("    pub change: str")
    w("}")
    w("")
    w("pub struct CmdInfo {")
    w("    pub name: str")
    w("    pub arity: i32")
    w("    pub first_key: i32")
    w("    pub last_key: i32")
    w("    pub step: i32")
    w("    pub flags: u32")
    w("    pub acl: u32")
    w("    pub id: u32")
    w("    pub parent: i32")
    w("    pub sub_first: u32")
    w("    pub sub_count: u32")
    w("    pub spec_first: u32")
    w("    pub spec_count: u32")
    w("    pub tip_first: u32")
    w("    pub tip_count: u32")
    w("    pub summary: str")
    w("    pub since: str")
    w("    pub group: str")
    w("    pub complexity: str")
    w("    pub deprecated_since: str")
    w("    pub replaced_by: str")
    w("    pub module: str")
    w("    pub arg_first: u32")
    w("    pub arg_count: u32")
    w("    pub hist_first: u32")
    w("    pub hist_count: u32")
    w("    pub df_first: u32")
    w("    pub df_count: u32")
    w("}")
    w("")
    w(f"pub const TIPS: [str; {len(tips)}] = [")
    for t in tips:
        w(f"    {bstr(t)},")
    w("]")
    w("")
    w(f"pub const KEY_SPECS: [KeySpec; {len(specs)}] = [")
    for s in specs:
        w(
            "    KeySpec { flags: %d, bkind: %d, bidx: %d, keyword: %s, startfrom: %d, fkind: %d, lastkey: %d, keystep: %d, limit: %d, keynumidx: %d, firstkey: %d, notes: %s },"
            % (
                s["flags"], s["bkind"], s["bidx"], bstr(s["keyword"]), s["startfrom"],
                s["fkind"], s["lastkey"], s["keystep"], s["limit"], s["keynumidx"],
                s["firstkey"], bstr(s["notes"]),
            )
        )
    w("]")
    w("")
    w(f"pub const ARG_DOCS: [ArgDoc; {len(argdocs)}] = [")
    for a in argdocs:
        af = 0
        for i, f in enumerate(["optional", "multiple", "multiple_token"]):
            if f in a["flags"]:
                af |= 1 << i
        w(
            "    ArgDoc { name: %s, type_name: %s, display_text: %s, token: %s, key_spec_index: %d, since: %s, summary: %s, flags: %d, first_child: %d, child_count: %d },"
            % (
                bstr(a["name"]), bstr(a["type"]), bstr(a["display_text"]), bstr(a["token"]),
                a["key_spec_index"], bstr(a["since"]), bstr(a["summary"]), af,
                a["first"], a["count"],
            )
        )
    w("]")
    w("")
    w(f"pub const HISTORY: [HistoryEntry; {len(history)}] = [")
    for since, change in history:
        w(f"    HistoryEntry {{ since: {bstr(since)}, change: {bstr(change)} }},")
    w("]")
    w("")
    w(f"pub const DOC_FLAGS: [str; {len(dflags)}] = [" + ", ".join(bstr(x) for x in dflags) + "]")
    w("")
    w(f"pub const COMMANDS: [CmdInfo; {len(entries)}] = [")
    for idx, e in enumerate(entries):
        d = docs_by_name.get(e[0], {})
        parent = parent_of[idx]
        if idx < len(top):
            sf = first_sub[idx]
            sc = sub_count[idx]
        else:
            sf = 0
            sc = 0
        w(
            "    CmdInfo { name: %s, arity: %d, first_key: %d, last_key: %d, step: %d, flags: %d, acl: %d, id: %d, parent: %d, sub_first: %d, sub_count: %d, spec_first: %d, spec_count: %d, tip_first: %d, tip_count: %d, summary: %s, since: %s, group: %s, complexity: %s, deprecated_since: %s, replaced_by: %s, module: %s, arg_first: %d, arg_count: %d, hist_first: %d, hist_count: %d, df_first: %d, df_count: %d },"
            % (
                bstr(e[0]), e[1], e[3], e[4], e[5], mask(e[2], flag_bit), mask(e[6], acl_bit),
                idx, parent, sf, sc, spec_first[idx], spec_count[idx], tip_first[idx], tip_count[idx],
                bstr(d.get("summary", "")), bstr(d.get("since", "")), bstr(d.get("group", "")),
                bstr(d.get("complexity", "")), bstr(d.get("deprecated_since", "")),
                bstr(d.get("replaced_by", "")), bstr(d.get("module", "")),
                doc_first[idx], doc_count[idx], hist_first[idx], hist_count[idx],
                dfirst[idx], dcount[idx],
            )
        )
    w("]")
    w("")
    w(f"pub const LOOKUP: [u32; {LOOKUP_N}] = [")
    for i in range(0, LOOKUP_N, 16):
        w("    " + ", ".join(str(x) for x in slots[i:i + 16]) + ",")
    w("]")
    w("")
    # Simplest lookup that avoids overflow attribute duplication: mark helper.
    w("@overflow(wrap)")
    w("fn hash_bytes(h0: u64, d: [u8]) -> u64 {")
    w("    let h = h0")
    w("    let i: u64 = 0")
    w("    while i < d.len() {")
    w("        let c = d[i]")
    w("        let lc: u64 = if c >= 65u8 && c <= 90u8 { (c + 32u8).to_u64() } else { c.to_u64() }")
    w("        h = (h ^ lc) * 1099511628211u64")
    w("        i += 1")
    w("    }")
    w("    h")
    w("}")
    w("")
    w("fn fnv_name(name: [u8]) -> u64 { hash_bytes(14695981039346656037u64, name) }")
    w("")
    w("/// Case-insensitive command name comparison against a table name.")
    w("pub fn name_eq(table_name: str, name: [u8]) -> bool {")
    w("    if table_name.len() != name.len() { return false }")
    w("    let i: u64 = 0")
    w("    while i < name.len() {")
    w("        let a = table_name.byte(i)")
    w("        let b = name[i]")
    w("        let al: u8 = if a >= 65u8 && a <= 90u8 { a + 32u8 } else { a }")
    w("        let bl: u8 = if b >= 65u8 && b <= 90u8 { b + 32u8 } else { b }")
    w("        if al != bl { return false }")
    w("        i += 1")
    w("    }")
    w("    true")
    w("}")
    w("")
    w("/// O(1) case-insensitive command lookup: index into COMMANDS, or None.")
    w("pub fn lookup(name: [u8]) -> Option<u64> {")
    w("    if name.len() == 0 { return .None }")
    w("    let h = fnv_name(name)")
    w("    let mask = LOOKUP_N - 1")
    w("    let s = h & mask")
    w("    let probes: u64 = 0")
    w("    while probes < LOOKUP_N {")
    w("        let w = LOOKUP[(s + probes) & mask]")
    w("        if w == 0 { return .None }")
    w("        let idx = (w - 1).to_u64()")
    w("        if name_eq(COMMANDS[idx].name, name) { return .Some(idx) }")
    w("        probes += 1")
    w("    }")
    w("    .None")
    w("}")
    w("")
    w("fn hash_str(h0: u64, s: str) -> u64 {")
    w("    let h = h0")
    w("    let i: u64 = 0")
    w("    while i < s.len {")
    w("        let c = s.byte(i)")
    w("        let lc: u64 = if c >= 65u8 && c <= 90u8 { (c + 32u8).to_u64() } else { c.to_u64() }")
    w("        h = (h ^ lc) * 1099511628211u64")
    w("        i += 1")
    w("    }")
    w("    h")
    w("}")
    w("")
    w("fn sub_eq(candidate: str, parent: str, sub: [u8]) -> bool {")
    w("    let pl = parent.len")
    w("    if candidate.len != pl + 1u64 + sub.len() { return false }")
    w("    let i: u64 = 0")
    w("    while i < pl {")
    w("        let a = candidate.byte(i)")
    w("        let b = parent.byte(i)")
    w("        let al: u8 = if a >= 65u8 && a <= 90u8 { a + 32u8 } else { a }")
    w("        let bl: u8 = if b >= 65u8 && b <= 90u8 { b + 32u8 } else { b }")
    w("        if al != bl { return false }")
    w("        i += 1")
    w("    }")
    w("    if candidate.byte(pl) != 124u8 { return false }")
    w("    let j: u64 = 0")
    w("    while j < sub.len() {")
    w("        let a = candidate.byte(pl + 1u64 + j)")
    w("        let b = sub[j]")
    w("        let al: u8 = if a >= 65u8 && a <= 90u8 { a + 32u8 } else { a }")
    w("        let bl: u8 = if b >= 65u8 && b <= 90u8 { b + 32u8 } else { b }")
    w("        if al != bl { return false }")
    w("        j += 1")
    w("    }")
    w("    true")
    w("}")
    w("")
    w("/// Looks up `parent|sub` without allocating.")
    w("pub fn lookup_sub(parent: u64, sub: [u8]) -> Option<u64> {")
    w("    let pn = COMMANDS[parent].name")
    w("    let h = hash_bytes(hash_str(14695981039346656037u64, pn), b\"|\")")
    w("    let h2 = hash_bytes(h, sub)")
    w("    let mask = LOOKUP_N - 1")
    w("    let s = h2 & mask")
    w("    let probes: u64 = 0")
    w("    while probes < LOOKUP_N {")
    w("        let w = LOOKUP[(s + probes) & mask]")
    w("        if w == 0 { return .None }")
    w("        let idx = (w - 1).to_u64()")
    w("        if sub_eq(COMMANDS[idx].name, pn, sub) { return .Some(idx) }")
    w("        probes += 1")
    w("    }")
    w("    .None")
    w("}")
    w("")
    w("/// True when COMMANDS[idx].name matches the given literal (ASCII case-insensitive).")
    w("pub fn is(idx: u64, lit: str) -> bool {")
    w("    let n = COMMANDS[idx].name")
    w("    if n.len != lit.len { return false }")
    w("    let i: u64 = 0")
    w("    while i < lit.len {")
    w("        let a = n.byte(i)")
    w("        let b = lit.byte(i)")
    w("        let al: u8 = if a >= 65u8 && a <= 90u8 { a + 32u8 } else { a }")
    w("        let bl: u8 = if b >= 65u8 && b <= 90u8 { b + 32u8 } else { b }")
    w("        if al != bl { return false }")
    w("        i += 1")
    w("    }")
    w("    true")
    w("}")
    w("")
    w("pub struct ConfigDefault {")
    w("    pub name: str")
    w("    pub value: str")
    w("}")
    w("")
    w(f"pub const CONFIG_DEFAULTS: [ConfigDefault; {len(config)}] = [")
    for k in sorted(config.keys()):
        w(f"    ConfigDefault {{ name: {bstr(k)}, value: {bstr(str(config[k]))} }},")
    w("]")
    w("")
    path = os.path.join(ROOT, "src", "table.blood")
    open(path, "w").write("\n".join(out) + "\n")
    print(f"wrote {path}: {len(entries)} commands, {len(specs)} key specs, {len(argdocs)} args")


if __name__ == "__main__":
    main()
