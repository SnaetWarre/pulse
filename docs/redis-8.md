# Redis 8 compatibility: design contract

Goal: a client can't tell Pulse from Redis 8.12.2, and Pulse is faster. Every worker reads this file and `NOTES.md` first. Change a shared interface only here and everywhere it is used, in one commit.

## Rules

- **Never open, search for or copy Redis source code or its test suite.** That includes Valkey, KeyDB and Lua's C source. Use redis.io documentation, `COMMAND DOCS`, public papers and format descriptions, and the behaviour of the running reference server.
- The reference server decides. If the docs and `$REDIS8/redis-server` disagree, match the server, including error texts, reply types in RESP2 and RESP3, and argument-check order.
- Never weaken or skip a test. Report what does not work.
- Don't guess Blood syntax. Use `blood guide`, `blood show`, `blood map` and real code in the Blood repository.
- Client input must never trap: no unchecked `+ - *`, narrowing conversion or index on a value a client controls. Bound memory and recursion.
- Speed is a feature. No allocation per request on hot paths (`GET SET INCR LPUSH RPUSH LPOP RPOP HSET SADD ZADD MSET LRANGE XADD`), no copy that a view can replace, no linear scan where the structure can avoid it.
- One owner per file. Tests live beside the module as `<module>_tests.blood`.

## Layers

1. Pure modules: data structures and codecs. No I/O, no clock, no knowledge of commands or replies.
2. `db.blood`: the keyspace. It owns entries, expiry, and the hooks for watched keys, blocked clients, keyspace events and the change log.
3. `cmd_<family>.blood`: one file per command family. It parses arguments, calls the keyspace and writes replies.
4. `server.blood` and `uring.blood`: sockets. They know nothing about commands except that one can block, close or push.

## Pure modules

`Dict` in `dict.blood` (hashes, sets, the member index of sorted sets, and later the keyspace):

- An `entries` array and an open-addressing `slots` table, like `db.blood` today. The key and the value share one `blob`. Keyed SipHash.
- Remove swaps the last entry into the hole. Scan walks indexes **downwards**: cursor 0 starts at the end, and the returned cursor is the next index to visit plus one, 0 when done. An entry that moves was already visited or will be, so SCAN's guarantee holds with no extra state.
- Random pick is an array index. Optional expiry per entry, with a count so that dicts without any pay nothing.
- Compact form for small dicts: no slot table up to 16 entries, compare hashes linearly.

`ZSet` in `zset.blood`: order by (score, member bytes), with rank, range by rank, score and lex, from both ends, all O(log n). Prefer a B+ tree with counts over a skip list, for the cache. Scores are doubles: `-0.0` equals `0.0`, no NaN.

`Stream` in `stream.blood`: entries by 128-bit ID, consumer groups, pending lists, trimming.

`lua/`: a Lua 5.1 interpreter with a step budget and a memory limit, and a host-function hook for `redis.call`.

`glob`, `num`, `sha1`, `crc`, `hll`, `lzf`: one file each.

## Command table

`table.blood` lists every command of the reference: name, arity, flags, key positions, ACL categories, and a numeric id. `COMMAND`, `COMMAND INFO`, `COMMAND GETKEYS`, ACL checks, cluster key checks and arity errors all read it. Hot commands keep the direct `u64` name match.

## Command context

A handler gets the server state, the client session, the arguments as views, and the reply buffer. Through the context it can:

- reply with functions that choose RESP2 or RESP3 from the session (`null`, `map`, `set`, `double`, `bool`, `push`, `verbatim`, `big_number`);
- record a change. The default is the command as received. A handler with a random or time-based result records the deterministic form instead. The append-only file and replicas get the same bytes;
- say that a key changed, which marks watching clients, wakes blocked ones and emits the keyspace event;
- block the client on keys until a deadline, with a retry when one of them changes.

The same handler runs for a socket, `EXEC`, a script, replay and a replica link. It must not care which.

## How to add a command

Every Redis 8.12.2 command and subcommand is already in `src/table.blood`, generated from the
reference dumps by `tools/gen_table.py` (run `python3 tools/gen_table.py` after changing the dumps).
Dispatch validates the command name, arity, subcommand, auth/loading flags and MULTI queueing from
that table before it calls a family handler. You only write the handler and register it once in its
family file; an unimplemented table command already replies
`-ERR Pulse does not support '<name>' yet`.

1. Pick the family file that owns the command (`cmd_string.blood`, `cmd_keys.blood`,
   `cmd_list.blood`, `cmd_hash.blood`, `cmd_conn.blood`, `cmd_server.blood`). Add one arm to its
   `dispatch` function. That arm is the command's single registration.

2. Write the handler with the family convention. It receives the server context `ctx`, the client
   session `ses`, the parsed request `p` over `buf`, the wall-clock milliseconds `now`, and the
   reply buffer `out`. Use `p.argc()` and `p.arg(buf, i)` for argument views and reply through
   `pulse.resp` with `ses.resp` so RESP2 and RESP3 both work. Never allocate a copy of an
   argument unless you are storing it.

```blood
// src/cmd_string.blood: register in dispatch
if pulse.cmd.name_is(name, "STRLEN") {
    return .Some(strlen(mut ctx, mut ses, p, buf, now, mut out));
}

// The handler: STRLEN key
fn strlen(mut ctx: pulse.ctx.Ctx, mut ses: pulse.ctx.Session, p: pulse.resp.Parser, buf: [u8], now: i64, mut out: std.bytes.Bytes) -> pulse.cmd.Action {
    if ctx.replay { ctx.fail_replay(); return .Continue }
    if p.argc() != 2u64 {
        pulse.cmd.reply_arity(mut out, "strlen")
        return .Continue
    }
    let k = p.arg(buf, 1)
    let v = try { ctx.db.get(k, now)? } catch {
        pulse.db.WrongType { .. } => {
            pulse.cmd.reply_wrongtype(mut out)
            return .Continue
        }
    }
    if v is .Some(d) {
        pulse.resp.integer(mut out, d.len().to_i64())
    } else {
        pulse.resp.integer(mut out, 0)
    }
    .Continue
}
```

Write commands additionally call the change hooks; the default log form is the command as
received, so `ctx.changed(key)` both records the change and marks watchers/blocked clients:

```blood
ctx.db.set(k, v, 0)
ctx.changed(k)                       // default propagation is the request as received
// For a time- or randomness-dependent result, override the logged form instead:
ctx.changed(k)
ctx.prop_start()
ctx.prop_array(3)
ctx.prop_bulk("PEXPIREAT")
ctx.prop_bulk(k)
ctx.prop_i64(expire_at_ms)
```

`ctx.db` is the active keyspace (the dispatch layer selects the session's database). Commands that
must not block inside `EXEC` check `ses.in_exec`; blocking commands store `keys` as owned
`Vec<Vec<u8>>`, set `ses.block_timeout_kind` (0 for a null array, 1 for a null bulk) and call
`ctx.block(mut ses, move keys, deadline_ms)` (0 means no deadline). Dispatch captures the request
for retry and the server retries the same handler when `changed` wakes the key. Avoid blocking work
on the hot path: the hot commands (`GET SET INCR DECR LPUSH RPUSH LPOP RPOP`) also have a direct
`u64` arm in `src/cmd.blood`'s `exec_ctx` which calls the same family handler; add an arm there
only when that command must be that fast, and keep the family `dispatch` arm so `EXEC`, blocking
retries, and `CLIENT REPLY` still reach it.

Reply helpers in `src/resp.blood`: protocol-independent `array`, `bulk`, `integer`, `simple`,
`error`; RESP3-aware `null`, `null_bulk_resp`, `null_array_resp`, `map(out, resp, pairs)`,
`set(out, resp, n)`, `bool(out, resp, v)`, `double(out, resp, text)`, `push(out, resp, n)`,
`verbatim(out, resp, b"txt", text)`, `big_number(out, resp, digits)`. `bulk_str` and `simple_str`
encode an owned `str` without allocating a temporary `Vec<u8>`.

3. Add unit tests beside the module in `<module>_tests.blood` (same namespace). A handler that
   writes must also be accepted by `replay` if the command can appear in the AOF: check `ctx.replay`
   and validate the journaled form before changing anything, marking `ctx.fail_replay()` when the
   form is not accepted. Then run `blood check && blood lint && blood test`.
