"""Command-docs driven case generation.

Reads $REDIS8/command-docs.json (dumped from Redis 8.12.2) and generates
differential cases for every top-level command and every subcommand.  The
reference server decides the expected reply, so the generator only needs to
construct sensible invocations: required arguments, every documented option
and alternative, wrong arity, wrong type, empty/binary values, and integer /
double limits.
"""

from __future__ import annotations

import json
import os
import time

from harness import (
    Case, Step, cmd, unordered, near, shape, member_of, make_case,
)

GROUP_FAMILY = {
    "string": "strings",
    "generic": "keys",
    "list": "lists",
    "hash": "hashes",
    "set": "sets",
    "sorted-set": "zsets",
    "geo": "geo",
    "stream": "streams",
    "bitmap": "bitmaps",
    "hyperloglog": "hyperloglog",
    "array": "array",
    "pubsub": "pubsub",
    "transactions": "transactions",
    "scripting": "scripting",
    "connection": "client",
    "module": "module",
    "cluster": "cluster",
    "server": "server",
}

BLOCKING_COMMANDS = {
    "blmove", "blmovem", "blmpop", "blpop", "brpop", "brpoplpush",
    "bzmove", "bzmpop", "bzpopmax", "bzpopmin",
}
REPLICATION_COMMANDS = {
    "replicaof", "slaveof", "replconf", "psync", "sync", "role",
    "wait", "waitaof", "failover",
}
PERSISTENCE_COMMANDS = {
    "save", "bgsave", "bgrewriteaof", "lastsave", "backup",
}
CONNECTION_MODE_COMMANDS = {
    "subscribe", "psubscribe", "ssubscribe", "monitor", "multi", "quit",
}
SKIP_AUTO_ALL = {"shutdown", "lolwut"}
REPLICATION_PREFIXES = ("replicaof", "slaveof", "replconf", "psync", "sync",
                        "role", "wait", "waitaof", "failover")


def find_redis8():
    r = os.environ.get("REDIS8")
    if r and os.path.isdir(r):
        return r
    default = os.path.expanduser("~/.local/opt/pulse-tools/redis-8.12.2")
    if os.path.isdir(default):
        return default
    raise RuntimeError("REDIS8 is not set; source ~/.local/opt/pulse-tools/env21.sh")


def family_for(name, doc):
    if name == "acl" or name.startswith("acl|"):
        return "acl"
    if name == "config" or name.startswith("config|"):
        return "config"
    if name == "command" or name.startswith("command|"):
        return "command"
    if name in BLOCKING_COMMANDS:
        return "blocking"
    if name == "backup" or name.startswith("backup|") or name in PERSISTENCE_COMMANDS:
        return "persistence"
    if name in REPLICATION_COMMANDS:
        return "replication"
    group = doc.get("group", "")
    return GROUP_FAMILY.get(group, group or "server")


def load_docs():
    r = find_redis8()
    with open(os.path.join(r, "command-docs.json"), "r", encoding="utf-8") as f:
        docs = json.load(f)
    return docs


def flatten_docs(docs=None):
    """Return ordered dict name -> (doc, tokens, family) for all 468 names.

    Every top-level key in command-docs.json is included (containers included)
    and every nested subcommand is included as parent|sub.
    """
    if docs is None:
        docs = load_docs()
    out = {}
    for top, d in docs.items():
        name = top.lower()
        tokens = [top.upper()]
        out[name] = (d, tokens, family_for(name, d))
        for sub, sd in sorted(d.get("subcommands", {}).items()):
            sname = sub.lower()
            stokens = [top.upper(), sub.split("|", 1)[1].upper()]
            out[sname] = (sd, stokens, family_for(sname, sd))
    return out


# Commands whose valid replies are time/server/allocator dependent or
# unordered.  Only their basic valid invocations use a named comparator;
# other invocations (errors, limits, options) get exact byte comparison.
DYNAMIC_BASIC = {
    "time": shape("server time changes between the two servers"),
    "lastsave": shape("last save timestamp is server state"),
    "info": shape("INFO counters and process data change during the run"),
    "client|id": shape("client id is assigned by the server"),
    "client|info": shape("client info contains connection address/id/time"),
    "client|list": shape("client list contains connection address/id/time"),
    "client|trackinginfo": shape("tracking info contains server/client ids"),
    "acl|genpass": shape("ACL GENPASS returns a random password"),
    "acl|log": shape("ACL log entries contain wall-clock times and ids"),
    "memory|stats": shape("allocator memory counters vary between processes"),
    "memory|doctor": shape("memory doctor text depends on process memory"),
    "memory|malloc-stats": shape("allocator statistics differ between processes"),
    "memory|usage": shape("memory usage estimate depends on the allocator"),
    "latency|latest": shape("latency samples depend on wall-clock events"),
    "latency|history": shape("latency history samples depend on wall-clock events"),
    "latency|doctor": shape("latency analysis text depends on observed events"),
    "latency|graph": shape("latency graph text depends on observed events"),
    "latency|histogram": shape("latency histogram depends on observed events"),
    "slowlog|get": shape("slow log timing and ids are server-specific"),
    "slowlog|len": shape("slow log entries depend on timing of prior commands"),
    "backup|status": shape("backup status reports paths and state of this server"),
    "backup|list": shape("backup list reports this server's backup files"),
    "hotkeys|get": shape("hotkey statistics are timing and sampling dependent"),
    "hello": shape("HELLO reply contains the server-assigned client id"),
    "command": unordered("COMMAND returns the full command table without a promised order"),
    "command|info": unordered("COMMAND INFO returns entries in unspecified order"),
    "command|list": unordered("COMMAND LIST returns names in unspecified order"),
    "command|docs": unordered("COMMAND DOCS returns entries in unspecified order", pairs=True),
    "latency|histogram": shape("latency histogram depends on observed events",
                               ignore_lengths=True),
}

# Commands whose valid basic invocation is unsafe or stateful in a generic
# generator; these are covered by hand-written cases in their family files.
SKIP_AUTO_VALID = {
    "shutdown", "replicaof", "slaveof", "failover", "migrate",
    "psync", "sync", "debug", "hotkeys|start", "hotkeys|stop",
    "backup|start", "backup|seal", "backup|abort", "backup|cleanup",
    "acl|setuser", "module|load", "module|loadex", "module|unload",
    "function|load", "function|delete", "function|flush",
    "function|restore", "script|load", "script|flush",
}

# Commands for which auto-generated option/limits cases are skipped because
# their replies are dynamic or their valid options need semantic values.
NO_AUTO_OPTIONS = set(DYNAMIC_BASIC) | {
    "hello", "set", "getex", "expire", "pexpire", "expireat", "pexpireat",
    "bitfield", "bitfield_ro", "xadd", "xread", "xreadgroup", "xrange",
    "xrevrange", "xclaim", "xautoclaim", "xpending", "xgroup|create",
    "xgroup|setid", "xinfo|stream", "xinfo|groups", "xinfo|consumers",
    "xinfo|group", "zadd", "zrange", "zrangebyscore", "zrangebylex",
    "zrevrangebyscore", "zrevrangebylex", "zrangestore", "sort", "sort_ro",
    "hsetex", "hgetex", "hexpire", "hpexpire", "hexpireat", "hpexpireat",
    "hpersist", "httl", "hpttl", "hexpiretime", "hpexpiretime",
    "himport", "hgetdel", "hgetdel", "setex", "psetex", "msetex",
    "geosearch", "geosearchstore", "georadius", "georadiusbymember",
    "georadius_ro", "georadiusbymember_ro", "geoadd", "geodist", "geopos",
    "geohash", "lmpop", "zmpop", "sintercard", "zintercard", "zunion",
    "zinter", "zdiff", "zunionstore", "zinterstore", "zdiffstore",
    "lcs", "digest", "delex", "increx", "set", "setnx", "getset",
    "client|kill", "client|pause", "client|tracking", "client|reply",
    "cluster|set-config-epoch",
    "eval", "evalsha", "eval_ro", "evalsha_ro", "fcall", "fcall_ro",
    "acl|setuser", "acl|deluser", "acl|getuser", "acl|dryrun",
    "module|load", "module|loadex", "module|unload",
    "function|load", "function|restore", "function|delete", "script|load",
    "sort", "bitcount", "bitpos", "bitop", "bitfield", "bitfield_ro",
    "bitrangeintarray", "setbit", "getbit",
    "vadd", "vsim", "vrange", "vrandmember", "vsetattr", "vgetattr",
}

# Commands with a key argument where the string/list/hash wrong-type setup is
# still useful even though some options are hand-covered.
NO_AUTO_TYPES = set(DYNAMIC_BASIC) | {
    "shutdown", "replicaof", "slaveof", "failover", "migrate", "psync",
    "sync", "monitor", "subscribe", "psubscribe", "ssubscribe",
    "multi", "exec", "discard", "watch", "unwatch", "select",
}

NO_AUTO_LIMITS = set(DYNAMIC_BASIC) | {
    "shutdown", "replicaof", "slaveof", "failover", "migrate", "psync",
    "sync", "monitor", "subscribe", "psubscribe", "ssubscribe",
    "acl|setuser", "acl|deluser", "acl|genpass",
} | BLOCKING_COMMANDS


def _arg_name(node):
    return (node.get("name") or node.get("display_text") or "").lower()


class RenderContext:
    def __init__(self, tag, include=None, alt_choice=None, all_optional=False,
                 multi=False, conflicts=None, duplicate_path=None,
                 reverse_optional=False, lower_tokens=False,
                 value_mode="normal", command_tokens=()):
        self.tag = tag
        self.include = set(include or ())
        self.alt_choice = dict(alt_choice or {})
        self.all_optional = all_optional
        self.multi = multi
        self.conflicts = set(conflicts or ())
        self.duplicate_path = duplicate_path
        self.reverse_optional = reverse_optional
        self.lower_tokens = lower_tokens
        self.value_mode = value_mode
        self.command_tokens = tuple(command_tokens)
        self.key_counter = 0
        self.val_counter = 0
        self.rep_counter = 0

    def next_key(self):
        self.key_counter += 1
        return f"k{self.tag}_{self.key_counter}".encode()

    def next_val(self):
        self.val_counter += 1
        return self.val_counter


def _string_value(cmd, name, arg, ctx):
    # Special identifiers and semantic arguments.
    if name == "encoding":
        return b"u8"
    if name in ("start", "stop", "end", "min", "max"):
        if cmd in ("zrange", "zrevrange", "zrangestore"):
            return b"0" if name in ("start", "min") else b"-1"
        if cmd == "zrangebyscore":
            return b"-inf" if name in ("min", "start") else b"+inf"
        if cmd == "zrevrangebyscore":
            return b"+inf" if name in ("max", "start") else b"-inf"
        if cmd == "zrangebylex":
            return b"-" if name == "min" else b"+"
        if cmd == "zrevrangebylex":
            return b"+" if name == "max" else b"-"
        if cmd == "zlexcount":
            return b"-" if name == "min" else b"+"
        if cmd in ("xrange", "xrevrange"):
            if cmd == "xrange":
                return b"-" if name == "start" else b"+"
            return b"+" if name == "start" else b"-"
    if name == "id":
        if cmd == "xadd":
            return b"1-1"
        if cmd in ("xread", "xreadgroup"):
            return b"0-0"
        if cmd in ("xgroup|create", "xgroup|setid"):
            return b"$"
        if cmd in ("xclaim",):
            return b"0-0"
    if name == "start" and cmd == "xautoclaim":
        return b"0-0"
    if name in ("min-idle-time", "idle", "time") and cmd in (
            "xclaim", "xautoclaim"):
        return b"0"
    if name == "script":
        if cmd in ("eval", "eval_ro"):
            return b"return 1"
        return b"v"
    if name == "function-code":
        return b"v"
    if name in ("field", "fields"):
        return b"f"
    if name in ("value", "values"):
        return b"v"
    if name in ("member", "members"):
        return b"m"
    if name in ("element",):
        return b"e"
    if name == "group":
        return b"g"
    if name == "consumer":
        return b"c"
    if name == "channel":
        return b"ch"
    if name == "message":
        return b"msg"
    if name == "pattern":
        return b"*"
    if name == "username":
        return b"u"
    if name == "password":
        return b"p"
    if name in ("parameter",):
        return b"v"
    if name == "section":
        return b"server"
    if name == "cursor":
        return b"0"
    return b"v"


def _make_value(cmd, node, ctx, path):
    typ = node.get("type")
    name = _arg_name(node)
    if typ in ("key", "string", "pattern"):
        if ctx.value_mode == "empty":
            return b""
        if ctx.value_mode == "binary":
            return b"\x00\xff\r\n"
    if typ == "key":
        return ctx.next_key()
    if typ == "pattern":
        return b"*"
    if typ == "unix-time":
        return str(int(time.time()) + 10000).encode()
    if typ == "integer":
        if name == "cursor":
            return b"0"
        if name in ("numkeys", "numfields"):
            return b"2" if ctx.multi else b"1"
        if name == "offset":
            return b"0"
        if name in ("timeout", "milliseconds", "block"):
            return b"10"
        if name == "protover":
            return b"3"
        if name == "bits":
            return b"128"
        if name in ("samples", "sample"):
            return b"1"
        return b"1"
    if typ == "double":
        if name in ("longitude", "latitude"):
            return b"0"
        if name in ("radius", "width", "height"):
            return b"1"
        if name == "score":
            return b"1"
        if name == "timeout":
            return b"0.01"
        if name == "epsilon":
            return b"1"
        return b"1.5"
    if typ == "pure-token":
        return (node.get("token") or name).encode()
    return _string_value(cmd, name, node, ctx)


def _token(ctx, value):
    if ctx.lower_tokens:
        return value.lower()
    return value


def _render_single(cmd, node, path, ctx):
    """Render one argument node; return list of (value, is_token, kind, name)."""
    out = []
    typ = node.get("type")
    flags = node.get("flags", [])
    optional = "optional" in flags
    multiple = "multiple" in flags
    token = node.get("token")
    name = _arg_name(node)

    if optional and not (ctx.all_optional or path in ctx.include):
        return []

    reps = 2 if (multiple and ctx.multi) else 1

    def one_rep():
        items = []
        if token:
            items.append((_token(ctx, token.encode()), True, "token", name))
        if typ == "oneof":
            alts = node.get("arguments", [])
            if path in ctx.conflicts:
                for idx in (0, 1):
                    if idx < len(alts):
                        items.extend(_render_node(cmd, alts[idx],
                                                  path + (idx,), ctx))
            else:
                idx = ctx.alt_choice.get(path, 0)
                if idx >= len(alts):
                    idx = 0
                if alts:
                    items.extend(_render_node(cmd, alts[idx],
                                              path + (idx,), ctx))
        elif typ == "block":
            for ci, child in enumerate(node.get("arguments", [])):
                items.extend(_render_node(cmd, child, path + (ci,), ctx))
        elif typ == "pure-token":
            if not token:
                items.append((_token(ctx, (node.get("token") or name).encode()),
                              True, "token", name))
        else:
            val = _make_value(cmd, node, ctx, path)
            if typ == "pure-token":
                items.append((_token(ctx, val), True, "token", name))
            else:
                items.append((val, False, typ, name))
        return items

    for _ in range(reps):
        out.extend(one_rep())
    return out


def _render_node(cmd, node, path, ctx):
    return _render_single(cmd, node, path, ctx)


def _render_top_args(cmd, args, ctx):
    chunks = []
    for i, node in enumerate(args):
        optional = "optional" in node.get("flags", [])
        if optional and not (ctx.all_optional or (i,) in ctx.include):
            continue
        items = _render_node(cmd, node, (i,), ctx)
        if ctx.duplicate_path == (i,):
            items = items + list(items)
        chunks.append((i, optional, items))
    if ctx.reverse_optional:
        opt_positions = [k for k, (_, opt, _) in enumerate(chunks) if opt]
        if len(opt_positions) >= 2:
            opt_chunks = [chunks[k] for k in reversed(opt_positions)]
            for pos, ch in zip(opt_positions, opt_chunks):
                chunks[pos] = ch
    items = []
    for _, _, its in chunks:
        items.extend(its)
    return items


DEFAULT_ALT = {
    ("xadd", (5,)): 1,  # use an explicit ID instead of auto-id '*'
}


def _apply_default_alts(cmd, ctx):
    for (c, path), idx in DEFAULT_ALT.items():
        if c == cmd and path not in ctx.alt_choice:
            ctx.alt_choice[path] = idx


def render_invocation(cmd, doc, ctx):
    args = doc.get("arguments", []) or []
    _apply_default_alts(cmd, ctx)
    items = _render_top_args(cmd, args, ctx)
    toks = [(_token(ctx, t.encode()) if ctx.lower_tokens else t.encode(),
             True, "command", "") for t in ctx.command_tokens]
    return toks + items


def _strip_wrapped(items):
    return items


def _to_args(items):
    return tuple(it[0] for it in items)


def _collect_meta(doc):
    optional_paths = {}
    choices = []
    multiple = False

    def walk(node, path, opt_anc, choice_req):
        nonlocal multiple
        flags = node.get("flags", [])
        optional = "optional" in flags
        if "multiple" in flags:
            multiple = True
        if optional:
            optional_paths[path] = {
                "ancestors": tuple(opt_anc),
                "choices": dict(choice_req),
            }
        new_opt = opt_anc + ((path,) if optional else ())
        typ = node.get("type")
        if typ == "oneof":
            alts = node.get("arguments", [])
            if len(alts) > 1:
                choices.append({
                    "path": path,
                    "count": len(alts),
                    "optional": optional,
                    "ancestors": tuple(opt_anc),
                    "choices": dict(choice_req),
                })
            for idx, alt in enumerate(alts):
                cr = dict(choice_req)
                if idx > 0:
                    cr[path] = idx
                walk(alt, path + (idx,), new_opt, cr)
        elif typ == "block":
            for ci, ch in enumerate(node.get("arguments", [])):
                walk(ch, path + (ci,), new_opt, choice_req)

    for ci, node in enumerate(doc.get("arguments", []) or []):
        walk(node, (ci,), (), {})
    return optional_paths, choices, multiple


def _has_kind(items, kind):
    return any(it[2] == kind for it in items)


def _replace_items(items, kind, value):
    return [
        (value, it[1], it[2], it[3]) if (it[2] == kind and not it[1]) else it
        for it in items
    ]


def _replace_first_kind(items, kind, value):
    done = False
    out = []
    for it in items:
        if not done and it[2] == kind and not it[1]:
            out.append((value, it[1], it[2], it[3]))
            done = True
        else:
            out.append(it)
    return out


def _replace_all_keys(items, keys):
    ki = 0
    out = []
    for it in items:
        if it[2] == "key" and not it[1]:
            val = keys[ki % len(keys)]
            ki += 1
            out.append((val, it[1], it[2], it[3]))
        else:
            out.append(it)
    return out


def _choice_include(meta, base_include=None, base_choices=None,
                    extra_path=None):
    include = set(base_include or ())
    choices = dict(base_choices or {})
    if extra_path is not None:
        if extra_path in meta["optional_paths"]:
            info = meta["optional_paths"][extra_path]
            include.add(extra_path)
            include.update(info["ancestors"])
            choices.update(info["choices"])
        else:
            # choice path: find optional ancestor info if itself optional
            include.add(extra_path)
            for p, info in meta["optional_paths"].items():
                if p == extra_path:
                    include.update(info["ancestors"])
                    choices.update(info["choices"])
    return include, choices


def build_auto_cases():
    """Return (cases_by_family, all_command_names, family_commands)."""
    docs = load_docs()
    flat = flatten_docs(docs)
    by_family = {}
    family_commands = {}
    all_names = sorted(flat.keys())

    for name in all_names:
        doc, tokens, fam = flat[name]
        family_commands.setdefault(fam, []).append(name)
        if name in SKIP_AUTO_ALL:
            continue
        if name in SKIP_AUTO_VALID:
            # Still generate exact error/arity checks that do not run the
            # state-changing action.
            cases = _auto_error_cases(name, doc, tokens, fam)
            for c in cases:
                by_family.setdefault(fam, []).append(c)
            continue
        cases = _auto_cases_for_command(name, doc, tokens, fam)
        for c in cases:
            by_family.setdefault(fam, []).append(c)
    return by_family, all_names, family_commands


def _auto_cases_for_command(name, doc, tokens, fam):
    optional_paths, choices, has_multiple = _collect_meta(doc)
    cmd_tokens = tuple(tokens)
    cases = []

    def mk(step_items_or_steps, cid, comparator=None, cleanup=()):
        steps = []
        if step_items_or_steps and isinstance(step_items_or_steps[0], Step):
            steps = list(step_items_or_steps)
        else:
            steps = list(step_items_or_steps)
        return make_case(fam, f"{name}/{cid}", name, steps,
                         cleanup=cleanup)

    # Basic invocations, each on fresh keys.
    basic_specs = [("min", {"lower_tokens": False})]

    def render(tag, **kw):
        ctx = RenderContext(tag, command_tokens=cmd_tokens, **kw)
        _apply_default_alts(name, ctx)
        toks = [(_token(ctx, t.encode()) if ctx.lower_tokens else t.encode(),
                 True, "command", "") for t in ctx.command_tokens]
        return toks + _render_top_args(name, doc.get("arguments", []) or [], ctx)

    # Determine if the command takes any values/tokens at all.
    min_items = render(f"{name}m")
    min_args = _to_args(min_items)
    has_values = any(it[2] in ("key", "string", "pattern") and not it[1]
                     for it in min_items)
    any_schema_args = bool(doc.get("arguments"))
    has_tokens_or_args = any_schema_args and len(min_args) > len(cmd_tokens)

    is_mode_cmd = name in CONNECTION_MODE_COMMANDS
    dynamic_cmp = DYNAMIC_BASIC.get(name)

    def valid_step(tag, items, comparator=None, **kw):
        return cmd(*_to_args(items), cmp=comparator or dynamic_cmp, **kw)

    # 1) basic case
    basic_steps = []
    cleanup = []
    min_cmp = DYNAMIC_BASIC.get(name)
    basic_steps.append(cmd(*_to_args(render(f"{name}b0")), cmp=min_cmp))
    if has_tokens_or_args:
        low_items = render(f"{name}l", lower_tokens=True)
        basic_steps.append(cmd(*_to_args(low_items), cmp=min_cmp))
    if has_values:
        empty_items = render(f"{name}e", value_mode="empty")
        basic_steps.append(cmd(*_to_args(empty_items), cmp=min_cmp))
        bin_items = render(f"{name}x", value_mode="binary")
        basic_steps.append(cmd(*_to_args(bin_items), cmp=min_cmp))
    if has_multiple:
        multi_items = render(f"{name}q", multi=True)
        basic_steps.append(cmd(*_to_args(multi_items), cmp=min_cmp))

    if is_mode_cmd:
        # Every valid invocation gets its own connection/case so pubsub or
        # transaction mode cannot leak into the next step.
        seq = [("basic", [cmd(*_to_args(render(f"{name}b0")), cmp=min_cmp)])]
        if has_tokens_or_args:
            seq.append(("lowercase",
                        [cmd(*_to_args(render(f"{name}l", lower_tokens=True)),
                             cmp=min_cmp)]))
        if has_values:
            seq.append(("empty",
                        [cmd(*_to_args(render(f"{name}e", value_mode="empty")),
                             cmp=min_cmp)]))
            seq.append(("binary",
                        [cmd(*_to_args(render(f"{name}x", value_mode="binary")),
                             cmp=min_cmp)]))
        if has_multiple:
            seq.append(("multi",
                        [cmd(*_to_args(render(f"{name}q", multi=True)),
                             cmp=min_cmp)]))
        for cid, steps in seq:
            cases.append(mk(steps, cid))
        # error case is also split into single steps so a surprising valid
        # parse cannot leave the connection in a special mode.
        for st in _auto_error_steps(name, doc, tokens):
            cases.append(mk([st], f"error-{len(cases)}"))
        return cases

    cases.append(mk(basic_steps, "basic"))

    # 2) options/alternatives/conflict/order/case case
    if name not in NO_AUTO_OPTIONS:
        opt_steps = []
        step_no = 0
        # each optional node included on its own
        for path in sorted(optional_paths.keys(), key=repr):
            info = optional_paths[path]
            inc = set(info["ancestors"]) | {path}
            ch = dict(info["choices"])
            items = render(f"{name}o{step_no}", include=inc, alt_choice=ch)
            opt_steps.append(cmd(*_to_args(items), cmp=min_cmp))
            step_no += 1
        # each alternative of each oneof
        for ch_info in choices:
            path = ch_info["path"]
            for idx in range(1, ch_info["count"]):
                inc = set(ch_info["ancestors"])
                if ch_info["optional"]:
                    inc.add(path)
                ch = dict(ch_info["choices"])
                ch[path] = idx
                items = render(f"{name}a{step_no}", include=inc,
                               alt_choice=ch)
                opt_steps.append(cmd(*_to_args(items), cmp=min_cmp))
                step_no += 1
        # all optional options together
        if optional_paths:
            items = render(f"{name}all{step_no}", all_optional=True)
            opt_steps.append(cmd(*_to_args(items), cmp=min_cmp))
            step_no += 1
            # reversed order of top-level optional groups
            top_opt = [i for i, n in enumerate(doc.get("arguments", []) or [])
                       if "optional" in n.get("flags", [])]
            if len(top_opt) >= 2:
                items = render(f"{name}rev{step_no}", all_optional=True,
                               reverse_optional=True)
                opt_steps.append(cmd(*_to_args(items), cmp=min_cmp))
                step_no += 1
            # lowercase option tokens
            items = render(f"{name}lc{step_no}", all_optional=True,
                           lower_tokens=True)
            opt_steps.append(cmd(*_to_args(items), cmp=min_cmp))
            step_no += 1
            # duplicate first top-level optional node
            first_opt = None
            for i, n in enumerate(doc.get("arguments", []) or []):
                if "optional" in n.get("flags", []):
                    first_opt = (i,)
                    break
            if first_opt is not None:
                items = render(f"{name}dup{step_no}", include={first_opt},
                               duplicate_path=first_opt)
                opt_steps.append(cmd(*_to_args(items), cmp=min_cmp))
                step_no += 1
        # conflicting alternatives of each oneof (first two)
        for ch_info in choices:
            path = ch_info["path"]
            inc = set(ch_info["ancestors"])
            if ch_info["optional"]:
                inc.add(path)
            ch = dict(ch_info["choices"])
            items = render(f"{name}cf{step_no}", include=inc,
                           alt_choice=ch, conflicts={path})
            opt_steps.append(cmd(*_to_args(items), cmp=min_cmp))
            step_no += 1
        # multiple mode with options included
        if has_multiple and optional_paths:
            items = render(f"{name}mopt{step_no}", all_optional=True,
                           multi=True)
            opt_steps.append(cmd(*_to_args(items), cmp=min_cmp))
            step_no += 1
        if opt_steps:
            # If all options are valid dynamic, still use shape.  If a bad
            # combination errors, shape only compares error type; to keep
            # error text exact we split error-ish variants (dup/conflict)
            # into their own exact-comparison case below.
            safe_opt = []
            exact_opt = []
            for idx, st in enumerate(opt_steps):
                label = f"{name}o"
                if dynamic_cmp is not None or name == "command":
                    # dynamic commands already skip options, command has none
                    safe_opt.append(st)
                else:
                    safe_opt.append(st)
            cases.append(mk(safe_opt, "options"))
        # duplicate/conflict exact error case separately (for all commands)
        err_opt = []
        if first_opt_available(doc):
            first_opt = _first_opt(doc)
            items = render(f"{name}dup", include={first_opt},
                           duplicate_path=first_opt)
            err_opt.append(cmd(*_to_args(items)))
            for ch_info in choices:
                path = ch_info["path"]
                inc = set(ch_info["ancestors"])
                if ch_info["optional"]:
                    inc.add(path)
                ch = dict(ch_info["choices"])
                items = render(f"{name}cf", include=inc, alt_choice=ch,
                               conflicts={path})
                err_opt.append(cmd(*_to_args(items)))
        elif choices:
            for ch_info in choices:
                path = ch_info["path"]
                inc = set(ch_info["ancestors"])
                if ch_info["optional"]:
                    inc.add(path)
                ch = dict(ch_info["choices"])
                items = render(f"{name}cf", include=inc, alt_choice=ch,
                               conflicts={path})
                err_opt.append(cmd(*_to_args(items)))
        if err_opt and name not in NO_AUTO_OPTIONS:
            cases.append(mk(err_opt, "conflicts-duplicates"))

    # 3) errors: wrong arity, extra option, bad numeric
    err_steps = _auto_error_steps(name, doc, tokens)
    if err_steps:
        cases.append(mk(err_steps, "errors"))

    # 4) wrong types
    if name not in NO_AUTO_TYPES:
        key_items = render(f"{name}t0")
        if _has_kind(key_items, "key"):
            type_steps = []
            setups = [
                ("s", ("SET", "{k}", "hello")),
                ("l", ("LPUSH", "{k}", "a")),
                ("h", ("HSET", "{k}", "f", "v")),
            ]
            for ti, (short, setup) in enumerate(setups):
                keyname = f"wt{short}_{name.replace('|', '_')}_{ti}"
                setup_args = tuple(
                    keyname if x == "{k}" else x for x in setup)
                type_steps.append(cmd(*setup_args))
                items = _replace_all_keys(
                    render(f"{name}ty{ti}"), [keyname.encode()])
                type_steps.append(cmd(*_to_args(items), cmp=min_cmp))
            cases.append(mk(type_steps, "wrongtype"))

    # 5) limits for first integer and first double
    if name not in NO_AUTO_LIMITS:
        limit_steps = []
        base_items = render(f"{name}lim0")
        int_items = [it for it in base_items if it[2] == "integer"]
        dbl_items = [it for it in base_items if it[2] == "double"]
        if int_items:
            int_name = int_items[0][3]
            alloc_risk = int_name in {
                "count", "bits", "numfields", "size", "maxsize", "maxcount",
                "limit", "sample", "samples", "numkeys",
            }
            vals = ["0", "-1", "abc"]
            if not alloc_risk:
                vals += [
                    "-9223372036854775808",
                    "9223372036854775807",
                    "9223372036854775808",
                    "-9223372036854775809",
                ]
            for vi, v in enumerate(vals):
                items = _replace_first_kind(render(f"{name}li{vi}"),
                                            "integer", v.encode())
                limit_steps.append(cmd(*_to_args(items)))
        if dbl_items:
            for vi, v in enumerate(["nan", "inf", "-inf", "-0", "0", "abc"]):
                items = _replace_first_kind(render(f"{name}ld{vi}"),
                                            "double", v.encode())
                limit_steps.append(cmd(*_to_args(items)))
        if limit_steps:
            cases.append(mk(limit_steps, "limits"))

    return cases


def _first_opt(doc):
    for i, n in enumerate(doc.get("arguments", []) or []):
        if "optional" in n.get("flags", []):
            return (i,)
    return None


def first_opt_available(doc):
    return _first_opt(doc) is not None


def _auto_error_steps(name, doc, tokens):
    args = doc.get("arguments", []) or []
    base = [t.encode() for t in tokens]
    steps = []

    cmd_items = [(t.encode(), True, "command", "") for t in tokens]

    def render(tag, **kw):
        ctx = RenderContext(tag, command_tokens=tuple(tokens), **kw)
        _apply_default_alts(name, ctx)
        return tuple(it[0] for it in cmd_items + _render_top_args(name, args, ctx))

    full = render(f"{name}err0")
    if len(full) > len(base):
        # missing all required args
        steps.append(cmd(*base))
        # missing the last required argument
        if len(full) - 1 >= len(base):
            steps.append(cmd(*full[:-1]))
        # extra unexpected token
        steps.append(cmd(*(tuple(full) + (b"BOGUS",))))
    else:
        # no-argument command: one and several extra arguments
        steps.append(cmd(*(tuple(base) + (b"EXTRA",))))
        steps.append(cmd(*(tuple(base) + (b"a", b"b", b"c"))))
    # bad integer / bad double
    ctx1 = RenderContext(f"{name}err1", command_tokens=tuple(tokens))
    _apply_default_alts(name, ctx1)
    items = cmd_items + _render_top_args(name, args, ctx1)
    if _has_kind(items, "integer"):
        ctx2 = RenderContext(f"{name}err2", command_tokens=tuple(tokens))
        _apply_default_alts(name, ctx2)
        bad = _replace_first_kind(
            cmd_items + _render_top_args(name, args, ctx2),
            "integer", b"abc")
        steps.append(cmd(*_to_args(bad)))
    if _has_kind(items, "double"):
        ctx3 = RenderContext(f"{name}err3", command_tokens=tuple(tokens))
        _apply_default_alts(name, ctx3)
        bad = _replace_first_kind(
            cmd_items + _render_top_args(name, args, ctx3),
            "double", b"nan")
        steps.append(cmd(*_to_args(bad)))
    return steps


def _auto_error_cases(name, doc, tokens, fam):
    # For unsafe valid commands only emit invocations known to fail parsing
    # before doing anything: base-only arity, extra args, bad option token.
    args = doc.get("arguments", []) or []
    base = [t.encode() for t in tokens]
    steps = []
    if args:
        steps.append(cmd(*base))
        steps.append(cmd(*(tuple(base) + (b"BOGUS",))))
    else:
        steps.append(cmd(*(tuple(base) + (b"BOGUS",))))
    # For most safe-skipped commands, a conflict or invalid numeric is safe.
    if name in ("hotkeys|start",):
        steps = [cmd(b"HOTKEYS", b"START", b"BOGUS")]
    cases = []
    for idx, st in enumerate(steps):
        cases.append(make_case(fam, f"{name}/error-{idx}", name, [st]))
    return cases
