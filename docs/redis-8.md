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
