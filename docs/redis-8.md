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
- say that a key changed, which marks watching clients, tells those that track it, wakes blocked ones and emits the keyspace event;
- block the client on keys until a deadline, with a retry when one of them changes.

The same handler runs for a socket, `EXEC`, a script, replay and a replica link. It must not care which.

## How to add a command

`src/table.blood` holds every Redis 8.12.2 command and subcommand. `tools/gen_table.py` generates it from the reference's own dumps. `cmd.blood` has already checked the name, argument count, subcommand, login, loading state and MULTI before it calls `dispatch` in `cmd_<family>.blood`. That function matches on the command's number:

```blood
pub fn dispatch(mut ctx: pulse.ctx.Ctx, mut ses: pulse.ctx.Session, p: pulse.resp.Parser, buf: [u8], now: i64, mut out: std.bytes.Bytes, id: u64) -> Option<pulse.cmd.Action> fails { pulse.db.WrongType } {
    .Some(match id {
        pulse.table.C_STRLEN => strlen(mut ctx, mut ses, p, buf, now, mut out)?,
        _ => return .None,
    })
}

fn strlen(mut ctx: pulse.ctx.Ctx, mut ses: pulse.ctx.Session, p: pulse.resp.Parser, buf: [u8], now: i64, mut out: std.bytes.Bytes) -> pulse.cmd.Action fails { pulse.db.WrongType } {
    let n: u64 = if ctx.db.get(p.arg(buf, 1), now)? is .Some(v) { v.len() } else { 0 }
    pulse.resp.integer(mut out, n.to_i64())
    .Continue
}
```

- A subcommand has its own number: `C_OBJECT_ENCODING`, `C_CLIENT_NO_EVICT`. Returning `.None` replies that Pulse doesn't support the command yet.
- Don't check the argument count again when the table's arity already covers it. Don't look at the command's name.
- `WrongType` propagates with `?`. Dispatch drops whatever the handler wrote to `out` and replies `WRONGTYPE`. For any other error, `return pulse.cmd.fail_with(mut out, "ERR ...")` or one of the `reply_*` functions, before changing anything.
- `p.arg(buf, i)` is a view. Copy it only to store it.

### Values

A key's value lives in the pool of its type: `ctx.db.lists`, `hashes`, `zsets`, `streams`. A set is a hash with empty values, so it is in `hashes` and shares the code for expiry per field. A new type adds a pool and an arm in `release` and `new_value` in `db.blood`.

- `ctx.db.look(k, .Set, now)?` finds a value and returns `Option<Found>`. Its `id` is the position in the pool: `ctx.db.hashes.at[f.id].map`.
- `pulse.cmd_hash.look_live(mut ctx, k, .Set, now)?` does the same for a hash or a set, and first removes the fields that expired. Commands use this one.
- `ctx.db.make(k, .Set, now)?` also creates an empty value when there is no such key.
- `ctx.db.replace(k, .Set)` drops what was there, for `STORE` commands.
- `ctx.db.drop_found(f)` removes a key whose value became empty. An empty list, hash, set or sorted set never stays.
- A `Found` is good until the keyspace changes. Creating or removing any other key can move entries, so look again after that; `id` stays right.

### Changes

After a change, in this order:

```blood
ctx.changed(k)                                   // logs the request, wakes blocked clients, marks watchers
ctx.event(pulse.ctx.EV_SET, "sadd", k)           // keyspace event
if emptied { ctx.event(pulse.ctx.EV_GENERIC, "del", k) }
```

`ctx.touched()` instead of `ctx.changed(k)` only logs the request. It is for changes that Redis does not count for `WATCH`, such as what a consumer group has read.

The log gets the request as received. When the result depends on time, chance or the state of the key, log the outcome instead: `ctx.prop_start()`, `ctx.prop_array(3)`, `ctx.prop_bulk(...)`, `ctx.prop_i64(...)`. Several requests in a row are fine.

Loading the log calls the same handler with `now` at 0 and `ctx.replay` true, and stops at an error reply. So a logged request never fails, never holds a relative time, and needs no other special case.

### Blocking

Try the command first. With nothing to return, and outside `ses.in_exec`, call `pulse.cmd.wait_for`, which reads the timeout and registers the client, and return without a reply. `kind` is the type of value the command waits for, or `.None` to try again after any change. The server runs the same request again when `ctx.changed` names one of the keys and it holds a value of that type. The first deadline stays. A wait that runs out gets a null array.

Messages, expired-key events and waiting clients are served between two commands: `ctx.db.news` tells the server loop that there is something to do, and it returns to the client whose command caused it afterwards. This keeps the order that Redis has.

### Replies

`pulse.resp` has `array`, `bulk`, `integer`, `simple` and `error`, and functions that follow `ses.resp`: `null`, `null_bulk_resp`, `null_array_resp`, `map`, `set`, `bool`, `double`, `push`, `verbatim`, `big_number`.

### Done means

1. `blood check && blood lint && blood test && blood test --release`, and `tests/integration.py` with both `--network io_uring` and `--network epoll`.
2. Every case of the family passes in `python3 tests/compat/run.py --pulse BIN --score --family F`, and a run with `--fuzz`.
3. Unit tests beside the module in `cmd_<family>_tests.blood`. Plant a bug in each branch and see a test fail.
4. The hot commands of the family are measured against the reference server, and the numbers are in the report.

## What differs from Redis

Measured against Redis 8.12.2 for the string, bitmap, list, hash, set, sorted set, stream, geo, HyperLogLog, key, pub/sub, `CLIENT`, `SLOWLOG`, `LATENCY`, `MONITOR`, `HOTKEYS`, `MEMORY`, `INFO`, `CLUSTER`, `COMMAND`, `CONFIG` and `ACL` commands.

- `MIGRATE` is missing.
- Pulse can't be a replica or have one. `REPLICAOF` and `SLAVEOF` take `NO ONE` only, `PSYNC`, `SYNC` and `REPLCONF` are missing, and `ROLE` always says `master` with offset 0. `WAIT` and `WAITAOF` work as on a Redis server without replicas. `WAITAOF 1 0 0` syncs the append-only file before it replies.
- There is no cluster mode. `CLUSTER`, `ASKING`, `READONLY` and `READWRITE` give the error that Redis gives when it is off.
- `LASTSAVE` gives the time the server started, because Pulse can't save snapshots yet.
- When `CLIENT TRACKING` remembers more than `tracking-table-max-keys` keys, Pulse forgets some at the start of a turn of its event loop, and Redis before the next command. A client with `NOLOOP` always hears of that in Pulse. In Redis it doesn't when its own command came next.
- A hash field that expired but is still there is removed by any hash command in Pulse, and tracking clients hear of the key then. In Redis some commands leave it, and clients hear of it when the server cleans up.
- After `FLUSHALL` or `FLUSHDB`, Redis can reply one turn of its event loop later. Messages of `CLIENT TRACKING` in `BCAST` mode, which come at the end of a turn, can then come before the reply instead of after it. Commands of other clients can also run between the flush and what the same client sent after it.
- The place in line of a blocked client counts from the first change to its key. In Redis a change that leaves another type of value there doesn't count.
- `CLIENT PAUSE WRITE` doesn't stop the timeouts of clients that already wait. In Redis such a timeout can come later than asked.
- `CLIENT LIST` gives the sizes of Pulse's own buffers. The fields that describe memory Pulse doesn't have (`argv-mem`, `multi-mem`, `oll`, `omem`) are 0, and `avg-pipeline-len-sum` counts commands that ran.
- A pause ends on time in Pulse, and up to 0.1 seconds late in Redis. A key or hash field that expires during a pause is still counted by `DBSIZE` and `HLEN` in Redis, and no longer in Pulse once a command touched it. Its event comes after the pause in both.
- A client that sent `CLIENT REPLY OFF` or `SKIP` and then `QUIT` is disconnected. Redis keeps that connection open.
- `CLIENT LIST` doesn't show the short-lived flags `u` and `c`.
- Small commands that a client sends in a row are timed together when they are the same, and each counts as the average. So `INFO latencystats`, `LATENCY HISTOGRAM`, `slowlog-log-slower-than` and `latency-monitor-threshold` don't see which one of them was slow. The number of calls is exact. Pulse times every command by itself while `slowlog-log-slower-than` is from 0 to 999 microseconds.
- `SLOWLOG GET` always gives 0 as the CPU time. `LATENCY` knows the events `command` and `fast-command` only.
- `SLOWLOG` hides the password of a `HELLO` that failed because of its version. Redis shows it.
- `SLOWLOG` hides the arguments of a malformed `AUTH`, `HELLO` or `CONFIG SET requirepass` as well.
- A command that waits counts in `total_commands_processed` when it begins to wait. In Redis it counts when its wait ends.
- When `CLIENT UNBLOCK` ends a wait, `SLOWLOG` lists it before the command that waited, and Redis after it.
- Pulse listens on one IPv4 address, 127.0.0.1 unless told otherwise, and `CONFIG SET` can't change `port` or `bind` while it runs. It takes at most 16,384 databases.
- At startup Pulse refuses the settings `appendonly yes`, `cluster-enabled yes`, `daemonize yes`, `syslog-enabled yes`, `replicaof`, `aclfile`, `unixsocket`, `tls-port`, `loadmodule` and `rename-command`. It prints the names of other settings that have no effect yet. `save` is empty by default. `CONFIG REWRITE` is missing.
- `DEBUG` has `CHANGE-REPL-ID`, `DICT-RESIZING`, `ERROR`, `LOG`, `OBJECT`, `PAUSE-CRON`, `POPULATE`, `PROTOCOL`, `QUICKLIST-PACKED-THRESHOLD`, `REPLYBUFFER`, `SET-ACTIVE-EXPIRE` and `SLEEP`. The rest shows or changes internals that Pulse doesn't have.
- Users come from `ACL SETUSER` and from `user` lines in the configuration file. An `aclfile` isn't supported, so `ACL SAVE` and `ACL LOAD` give the error that Redis gives without one, and changes are lost at a restart.
- With `protected-mode`, clients from other machines get a shorter `DENIED` message.
- `CONFIG GET dir` keeps symbolic links as they were given.
- `--port 0` picks a free port. Redis refuses to start.
- Redis checks a few values more at startup: `array-slice-size`, `proc-title-template` and `locale-collate`.
- A client with `MONITOR` that falls more than 32 MiB behind is disconnected, as a subscriber is. Redis has no limit for it by default.
- `MODULE LIST` names `vectorset`, as Redis does, but Pulse can't load modules.
- `LOLWUT` draws its own picture.
- `INFO` has the fields of Redis. Those about things that Pulse doesn't have are 0, and the CPU time is up to 0.1 seconds old. `avg_ttl` is the average at that moment of up to 1,000 places in the table of keys, where Redis has a value that follows slowly. `keysizes` and `streams` are empty.
- Pulse keeps its own total of the memory that keys, their tables and client buffers take, from the sizes of what it asks the C library for. `used_memory`, `MEMORY USAGE` and `maxmemory` go by that. It leaves out subscriptions, watched and tracked keys, `SLOWLOG` and the append-only buffer. `MEMORY USAGE` takes `SAMPLES` but doesn't need it. `maxmemory-clients` has no effect.
- To evict, Pulse looks at 32 times `maxmemory-samples` keys and gives up the best tenth of them, at most 16, before it looks again. Under an `lfu` policy, of keys that are used equally little the one not used for longest goes first. When only a few of very many keys may go, such as 10 with an expiry among a million under a `volatile` policy, one command looks at no more than 20,000 keys for them. Until they are found, Pulse accepts commands that Redis might refuse.
- `MEMORY PURGE` does nothing, and `MEMORY DOCTOR` knows three problems: a peak in the past, a high RSS and big client buffers. Its advice is worded differently.
- `HOTKEYS` counts a command inside `MULTI` with its own size. Redis counts it with the size of `EXEC` and of all replies so far. `HOTKEYS START` with a wrong list of metrics can get another error. Pulse remembers up to 8,192 keys and 8 MiB of names, no name over 1 MiB, and then forgets those that took least.
- `AUTH` with a wrong password and a user name always gets a reply. Redis 8.12.2 sends none when the client sent more commands in the same write, and doesn't count the call.
- `PUBSUB CHANNELS` lists the channels in another order, which Redis leaves open. So do `UNSUBSCRIBE` and its relatives without arguments.
- `DUMP` gives the same value, but not always the same bytes. Compression can pick other matches, and large hashes, sets and streams can be cut or ordered differently. Redis can `RESTORE` what Pulse dumps, and the other way round, including streams from older Redis versions. What `XADD` with `IDMPAUTO` remembers of a message is the exception: the two servers make different IDs from the same fields, so after such a move a repeated message is added once more. IDs given with `IDMP` stay valid.
- `RESTORE` refuses more damaged payloads than Redis, such as one with bytes left over, or a stream whose IDs fall. Redis 8.12.2 can crash on some of those.
- `RESTORE` refuses a value that compression made so large that it would take more than about 1 GiB, plus 64 bytes for each byte of the payload. An item of a list, hash, set or sorted set counts as its bytes and 128 more. Redis has no such limit.
- The events `new` and `overwritten` (flags `n` and `o`) are not sent yet, for any command.
- `XREADGROUP` with `CLAIM` leaves an entry alone whose delivery time is in the future, for example after the clock went back. Redis claims it and gives a negative idle time.
- `RESTORE` of a small hash, set or sorted set takes 3 to 6 times as long as in Redis, about 9 to 24 microseconds for 100 items. Redis stores the packed bytes as they are, and Pulse builds its own tables.
- `SCAN`, `HSCAN`, `SSCAN` and `ZSCAN` return other cursor values. Their guarantee is the same: an element that stays during the whole scan is returned.
- Set commands may return members in another order, which Redis leaves open. `SMEMBERS` on a small set of integers sorts them, as Redis does.
- `SUNIONCARD` with `APPROX` counts exactly, where Redis estimates.
- An expired hash field or set member that nobody has removed yet still counts in Redis for a moment, for instance in the replies of `HLEN`, `SCARD`, `HDEL` and `SREM`. Pulse removes it before the command runs, and sends the `hexpired` or `sexpired` event then. `ZUNION` and its relatives refuse a set with expiring members, and in that moment only Redis still does.
- `OBJECT ENCODING` goes by what a value is now. In Redis its history counts too, so the two can differ after:
  - `APPEND`, `SETRANGE`, `SETBIT`, `BITFIELD` or `BITOP`, where Redis says `raw` for a short string;
  - `SDIFFSTORE`, or `SADD` with many repeated members in one command;
  - `HSETEX` with a time in the past and a long value, or `HIMPORT SET`, for which Redis has encodings of its own;
  - a new score in a sorted set that is larger than limits lowered since. A score of -0 can then stay -0 where Redis makes it 0.
- `GEOSEARCH` and the `GEORADIUS` family find places that Redis misses: near the poles, on the other side of the 180th meridian, and at exactly longitude 180 or latitude 85.05112878.
- Without `ASC`, `DESC` or `COUNT`, geo searches return places in the order of their geohash. Redis leaves the order open. Places at the same distance can also swap, and `COUNT` with `ANY` can pick other places.
- The last digit of a distance stored with `STOREDIST` differs in about 1 of 700 cases. A place whose distance is exactly the radius can then be in or out of the reply.
- The distance between two places within about 100 m of opposite sides of the globe can differ by up to 0.1 m.
- After a restart, a HyperLogLog value can be packed where it had run lengths, or the other way round, if `hll-sparse-max-bytes` was changed with `CONFIG SET`. Its count is the same.
- `OBJECT ENCODING` says `embstr` or `int` for a short string that `APPEND`, `SETRANGE`, `SETBIT`, `BITFIELD` or `BITOP` wrote. Redis says `raw`.
- `OBJECT ENCODING` says `raw` for a short HyperLogLog value whoever wrote it. Redis says `embstr` when `SET` did.
- `PFMERGE` can split runs of equal registers in other places than Redis. The count is the same.
- `PFADD` can leave other bytes in a HyperLogLog value that was damaged by hand, for instance with `SETRANGE`.
- `PFDEBUG SIMD` only replies. `PFCOUNT` of several large values takes about 1.5 times as long as in Redis, and `PFMERGE` of them about twice as long.
- `XINFO STREAM` can report another number of `radix-tree-nodes` after whole blocks of a stream were removed, and of `radix-tree-keys` after `XSETID` went back below a deleted entry.
- Stream IDs that are no plain numbers are refused, such as `1- -5` or one with a zero byte. Redis reads what it can of them.
- `entries-read` of a consumer group stops at 2^63 - 1. In Redis it wraps to a negative number.
- With `BYLEX` on members that have different scores, the result may differ. Redis documents it as unspecified.
- The largest negative count of `HRANDFIELD`, `SRANDMEMBER` and `ZRANDMEMBER` is -10,000,000. Pulse refuses more, because it builds the whole reply in memory.
- `CONFIG SET` accepts only UTF-8 text, also for `requirepass`. It checks a few values less strictly than Redis, such as `cluster-announce-ip` and `repl-backlog-size`, takes one word only for `cluster-slot-stats-enabled` and `oom-score-adj-values`, and never changes `dir` and `dbfilename`.
- `maxclients` stays as it was set when the system allows fewer open files. Redis lowers it at startup, and refuses such a number in `CONFIG SET`.
- `LCS` takes about a bit for each pair of bytes, where Redis takes four bytes, so it can answer where Redis is out of memory.
- A request whose arguments don't end in `\r\n` is an error, and the connection closes. Redis skips two bytes there without a look at them.
- `FLUSHDB` and `FLUSHALL` in a transaction drop the event `expired` of a key that ran out earlier in it.
- `subexpiry` in `INFO keyspace` counts the hashes with an expiring field at that moment. Redis still counts one after `HPERSIST`.
- `iids-duplicates` in `XINFO STREAM` starts at 0 again after a restart.
- `SET` with `GET` and a digest of the wrong length replies with the error only. Redis sends the old value and then the error, which is one reply too many.
