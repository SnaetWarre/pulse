<div align="center">

<img src="assets/icon.svg" alt="Pulse" width="120">

# Pulse

**Pulse: if it stops, you're dead.**

[Get started](#get-started) · [Commands](#commands) · [Benchmarks](#benchmarks) · [Limitations](#known-limitations) · [Notes on Blood](NOTES.md)

</div>

> [!WARNING]
> **Pulse is young, and Blood, the language it is written in, is early pre-alpha.**
> It passes its own tests, but nobody has run it in production. **Do not keep data in it that you can't lose.**

Pulse is a small in-memory data store that speaks the Redis protocol. It is written in [Blood](https://blood-lang.org), a new systems language from Anomaly.

- **Works with Redis clients.** Pulse speaks RESP2 and RESP3, so `redis-cli`, `redis-benchmark` and ordinary client libraries can connect to it.
- **Behaves like Redis 8.12.2.** It has [218 of its data commands](#commands), for strings, bitmaps, lists, hashes, sets, sorted sets, streams, places, HyperLogLog and keys. We send the same bytes to both servers and compare the replies.
- **One thread, no locks.** One loop serves every client, through `io_uring` where Linux allows it and epoll where it does not. Each command runs to completion before the next one starts.
- **Survives a restart if you ask.** `--aof <path>` writes every change to an append-only file and replays it on startup.
- **Bounded input.** A request can't be larger than 64 MiB or carry more than 1,048,576 arguments. A malformed request gets an error and that connection closes.
- **Any bytes.** Keys and values can hold any byte, including zero bytes and newlines.

## Get started

You need Linux on x86-64 (Intel Haswell, AMD Zen or newer), Clang 16 or newer, and Blood 0.0.21:

```sh
curl -fsSLO https://github.com/anomalyco/blood/raw/HEAD/tools/install/install.sh &&
  sh install.sh --version 0.0.21
export PATH="$HOME/.blood/bin:$PATH"
```

Build Pulse from a checkout with one command:

```sh
blood pkg fetch && blood build pulse.main -o pulse
```

Start it, then talk to it from another terminal:

```sh
./pulse
```

```sh
redis-cli SET greeting "still alive" EX 60
redis-cli GET greeting
redis-cli TTL greeting
```

Press Ctrl+C to stop it. With `--aof` on, Pulse writes everything to disk before it exits.

## Options

| Flag | Default | What it does |
|---|---|---|
| `--host <address>` | `127.0.0.1` | IPv4 address to listen on, or `localhost` |
| `--port <port>` | `6379` | Port to listen on, or `0` to pick a free one |
| `--aof <path>` | off | Record changes in this file and replay it on startup |
| `--epoll` | off | Use epoll even if `io_uring` works |

At startup Pulse prints whether it uses `io_uring` or epoll. Older kernels lack parts of `io_uring` that it needs, and some containers block it.

> [!CAUTION]
> Pulse has no password and no TLS. Anyone who can reach the port can read and delete everything, so keep it on `127.0.0.1` or a network you trust.

## Commands

Pulse aims to match Redis 8.12.2. These groups are complete, with every option, except where the table says so. New commands of Redis 8, such as `INCREX`, `HIMPORT`, `LMOVEM`, `SADDEX` and `ZMOVE`, are included.

| Group | Commands | Same reply as Redis |
|---|---:|---:|
| Strings | 26 | 230 of 230 cases |
| Bitmaps | 8 | 90 of 90 |
| Lists, with the blocking ones | 24 | 164 of 164 |
| Hashes, with expiry per field | 29 | 272 of 272 |
| Sets, with expiry per member | 29 | 262 of 262 |
| Sorted sets | 38 | 352 of 352 |
| Streams, with consumer groups | 20 | 256 of 256 |
| Geo | 10 | 126 of 126 |
| HyperLogLog | 5 | 40 of 40 |
| Keys and expiry, without `DUMP`, `RESTORE` and `MIGRATE` | 29 | 262 of 282 |

A case is one request or a short series, in RESP2 and RESP3. The 20 that differ need `DUMP`, `RESTORE` or `MIGRATE`, which Pulse doesn't have yet. We also sent random commands to both servers, and compared the replies and then the data after a restart from the log. [`docs/redis-8.md`](docs/redis-8.md#what-differs-from-redis) lists the differences we know of.

These work, but we have not compared them with Redis in the same depth yet:

- Connections: `CLIENT` (part), `ECHO`, `HELLO`, `PING`, `QUIT`, `RESET`
- Transactions: `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`
- Pub/sub: `SUBSCRIBE`, `PSUBSCRIBE`, `UNSUBSCRIBE`, `PUNSUBSCRIBE`, `PUBLISH`, and keyspace events
- Server: `COMMAND`, `CONFIG`, `DBSIZE`, `INFO`, `TIME`, `SHUTDOWN`

Pulse answers any other Redis command with `ERR Pulse does not support '<name>' yet`.

A key that has expired is removed when a command touches it. A periodic sweep removes the ones nobody asks for.

## Persistence

With `--aof`, Pulse appends each batch of changes to the file before it sends the replies, and calls `fsync` about once a second. A crash of Pulse alone should lose nothing it has confirmed. A power cut can lose about the last second. If the last request in the file was cut short, Pulse drops it and says so on startup. If the file is damaged earlier than that, Pulse refuses to start. A damaged length that points past the end of the file looks like a cut-short request, so everything after it is dropped. Expiry times are stored as absolute times, so a key keeps its deadline across a restart.

## Benchmarks

Pulse against Redis 7.0.15 with `redis-benchmark`, each limited to one CPU core of the same machine. The client gets three other cores, so that it is not the limit. Pulse uses `io_uring`.

**With 16 commands per round trip, Pulse is faster on every command**, by 1.78 to 3.11 times:

| Command | Log | Pulse req/s | Redis req/s | Pulse / Redis | Pulse p99 | Redis p99 |
|---|---|---:|---:|---:|---:|---:|
| `SET` | off | 1,142k | 470k | 2.43 | 1.18 ms | 3.00 ms |
| `GET` | off | 1,332k | 532k | 2.50 | 1.07 ms | 2.49 ms |
| `INCR` | off | 1,142k | 571k | 2.00 | 1.18 ms | 2.27 ms |
| `LPUSH` | off | 1,332k | 666k | 2.00 | 1.03 ms | 2.20 ms |
| `RPUSH` | off | 1,332k | 727k | 1.83 | 0.98 ms | 1.96 ms |
| `LPOP` | off | 1,599k | 615k | 2.60 | 0.95 ms | 2.21 ms |
| `RPOP` | off | 1,599k | 666k | 2.40 | 0.86 ms | 2.23 ms |
| `HSET` | off | 888k | 499k | 1.78 | 1.58 ms | 2.73 ms |
| `SET` | on | 888k | 285k | 3.11 | 1.34 ms | 9.23 ms |
| `GET` | on | 1,142k | 499k | 2.29 | 1.12 ms | 2.62 ms |
| `INCR` | on | 999k | 421k | 2.38 | 1.36 ms | 3.70 ms |
| `LPUSH` | on | 999k | 380k | 2.63 | 1.24 ms | 5.70 ms |
| `RPUSH` | on | 999k | 420k | 2.38 | 1.32 ms | 5.23 ms |
| `LPOP` | on | 1,332k | 444k | 3.00 | 0.95 ms | 5.03 ms |
| `RPOP` | on | 1,332k | 470k | 2.84 | 0.94 ms | 4.82 ms |
| `HSET` | on | 726k | 285k | 2.55 | 1.81 ms | 9.40 ms |

**With one command per round trip, Pulse is faster on every command too**, by 1.31 to 1.67 times. Pulse has the lower 99th percentile latency in all 32 rows.

<details>
<summary>Results with one command per round trip</summary>

| Command | Log | Pulse req/s | Redis req/s | Pulse / Redis | Pulse p99 | Redis p99 |
|---|---|---:|---:|---:|---:|---:|
| `SET` | off | 123k | 89k | 1.38 | 0.73 ms | 0.97 ms |
| `GET` | off | 133k | 94k | 1.42 | 0.71 ms | 0.87 ms |
| `INCR` | off | 123k | 94k | 1.31 | 0.73 ms | 0.88 ms |
| `LPUSH` | off | 133k | 94k | 1.42 | 0.67 ms | 0.86 ms |
| `RPUSH` | off | 133k | 100k | 1.33 | 0.68 ms | 0.83 ms |
| `LPOP` | off | 133k | 94k | 1.42 | 0.71 ms | 0.85 ms |
| `RPOP` | off | 133k | 100k | 1.33 | 0.70 ms | 0.82 ms |
| `HSET` | off | 123k | 89k | 1.38 | 0.74 ms | 0.97 ms |
| `SET` | on | 123k | 80k | 1.54 | 0.76 ms | 1.06 ms |
| `GET` | on | 133k | 94k | 1.42 | 0.72 ms | 0.90 ms |
| `INCR` | on | 133k | 89k | 1.50 | 0.71 ms | 0.91 ms |
| `LPUSH` | on | 133k | 89k | 1.50 | 0.71 ms | 0.95 ms |
| `RPUSH` | on | 133k | 89k | 1.50 | 0.73 ms | 0.97 ms |
| `LPOP` | on | 133k | 94k | 1.42 | 0.68 ms | 0.93 ms |
| `RPOP` | on | 133k | 80k | 1.67 | 0.71 ms | 1.18 ms |
| `HSET` | on | 114k | 80k | 1.43 | 0.86 ms | 1.03 ms |

</details>

These are medians of 3 runs on a virtual machine with an Intel Xeon Gold 6152 at 2.10 GHz and Linux 6.8, with 50 clients, 64-byte values and 100,000 possible keys. "Log on" means `--aof` for Pulse and `appendfsync everysec` for Redis. The machine also ran a few idle background services. With several threads, `redis-benchmark` measures time in steps of 0.25 s and the runs took about 1 to 5 s, so treat small differences between rows as noise. Run it yourself with `tests/bench.sh`.

## Known limitations

- Arrays, vector sets, Lua, `DUMP` and `RESTORE`, `ACL`, replication, clustering and TLS are not supported yet.
- `CONFIG SET` accepts every Redis setting, but most of them do nothing yet.
- The append-only file is never rewritten, so it only grows.
- The key table never shrinks. After most keys are deleted, it keeps its memory until `FLUSHDB` or a restart.
- There is no memory limit or eviction. Pulse keeps accepting keys until the machine runs out of memory.
- If writing the append-only file fails, for example because the disk is full, Pulse stops.
- Pulse serves up to 10,000 clients at once, and fewer if your open file limit (`ulimit -n`) is lower.
- A client that sends commands without reading the replies can queue at least 32 MiB of commands. After that, Pulse stops reading from it until it catches up.
- The commands queued by `MULTI` have no size limit.
- The append-only file does not mark where a transaction starts and ends. If a crash cuts off the end of the file inside one, the restart brings back the first part of that transaction.
- A subscriber that falls more than 32 MiB behind is disconnected.
- `LRANGE` and `HGETALL` build the whole reply in memory before sending it.
- Everything runs on one thread. A slow command, or a slow `fsync`, delays every client.
- When the number of keys outgrows the key table, Pulse rebuilds it in one go. At about 1.5 million keys that stopped every client for about 0.13 seconds in our test. Redis spreads this work out.
- Inline requests, the kind you type into `nc`, can't contain quotes.
- Pulse reads only its own append-only files, not Redis's.
- A client that sends more commands after `QUIT` or after a malformed request can lose the last replies, because the connection closes with input unread. Redis 7.0.15 did the same in our test.

## Development

```sh
blood check && blood lint && blood test
python3 tests/integration.py --pulse ./pulse --network io_uring
python3 tests/integration.py --pulse ./pulse --network epoll
```

The integration tests need Python 3, and `redis-server` and `redis-cli` 8.12.2. They send the same commands to Pulse and to real Redis and compare the replies byte by byte. They also cover split and malformed requests, 100 concurrent clients, restarts with `--aof`, and shutdown. Run `python3 tests/integration.py --reference` to check the shared tests against real Redis alone. [`tests/compat`](tests/compat/README.md) holds the larger comparison behind the table under [Commands](#commands).

The unit tests include a model check of the connection code, in [`src/server_model_tests.blood`](src/server_model_tests.blood), written with Blood's [`verify`](https://github.com/anomalyco/blood/tree/v0.0.21/pkg/verify) package. It runs the server's own connection code on simulated sockets, and tries every order in which one client can send, read, half-close and reset while the kernel's buffers fill and drain. It does this with two sets of buffer sizes, about 140,000 states in total. In every state:

- replies are correct, in order, and never sent before their change is logged
- the server never loops without progress, and never closes on a client that is still owed replies
- if the client keeps reading, it gets every reply it is owed, and a finished connection is closed

This is a proof for small cases only: one client that sends four inline `INCR` commands, with or without a `QUIT` or a malformed line after them, and buffers of a few bytes. The client sends 4 bytes at a time and reads up to 3. It does not cover the socket handling for `io_uring` in [`src/uring.blood`](src/uring.blood), only the code that both paths share and the epoll handling. The event loop writes the log before it sends replies, and the check assumes that order. It does not cover several clients at once, the RESP arrays that client libraries send, the `--aof` file itself, or the real kernel, including the `QUIT` case under [Known limitations](#known-limitations). The other tests cover arrays, many clients and the file by example.

| Path | Contents |
|---|---|
| [`src/resp.blood`](src/resp.blood) | RESP parser and reply encoders |
| [`src/db.blood`](src/db.blood) | Keyspace, data types and expiry |
| [`src/cmd.blood`](src/cmd.blood), `src/cmd_*.blood` | Command checks and dispatch, and one file per command group |
| [`src/table.blood`](src/table.blood) | Every Redis 8.12.2 command, generated by `tools/gen_table.py` |
| [`src/aof.blood`](src/aof.blood) | Append-only file |
| [`src/server.blood`](src/server.blood) | Clients and the epoll loop |
| [`src/uring.blood`](src/uring.blood) | The `io_uring` loop |
| [`tests/`](tests/) | Integration tests, the comparison with Redis 8 and the benchmark script |
| [`docs/redis-8.md`](docs/redis-8.md) | Design for Redis 8 compatibility, and what differs |
| [`NOTES.md`](NOTES.md) | What we learned about Blood: patterns that compile, limits and workarounds |

Pulse follows the public Redis documentation. It contains no Redis source code, and it is not affiliated with Redis. The names, limits and descriptions in the command table come from what a running Redis 8.12.2 answers to `COMMAND DOCS`, `COMMAND INFO` and `CONFIG GET`.
