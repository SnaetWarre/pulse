<div align="center">

<img src="assets/icon.svg" alt="Pulse" width="120">

# Pulse

**Pulse: if it stops, you're dead.**

[Get started](#get-started) · [Commands](#commands) · [Benchmarks](#benchmarks) · [Limitations](#known-limitations) · [Notes on Blood](NOTES.md)

</div>

> [!WARNING]
> **Pulse is v0.1, written in a language that is itself early pre-alpha.**
> It passes its own tests, but nobody has run it in production. **Do not keep data in it that you can't lose.**

Pulse is a small in-memory data store that speaks the Redis protocol. It is written in [Blood](https://blood-lang.org), a new systems language from Anomaly.

- **Works with Redis clients.** Pulse speaks RESP2, so `redis-cli`, `redis-benchmark` and ordinary client libraries can connect to it. It supports [23 commands](#commands).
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

| Group | Commands |
|---|---|
| Connection | `PING` `ECHO` `QUIT` |
| Strings | `GET` `SET` (with `EX`, `PX`, `NX`, `XX`) `INCR` `DECR` |
| Keys | `DEL` `EXISTS` `EXPIRE` `TTL` `PERSIST` `DBSIZE` `FLUSHDB` |
| Lists | `LPUSH` `RPUSH` `LPOP` `RPOP` `LRANGE` |
| Hashes | `HSET` `HGET` `HDEL` `HGETALL` |

A key that has expired is removed when a command touches it. A periodic sweep removes the ones nobody asks for.

## Persistence

With `--aof`, Pulse appends each batch of changes to the file before it sends the replies, and calls `fsync` about once a second. A crash of Pulse alone should lose nothing it has confirmed. A power cut can lose about the last second. If the last request in the file was cut short, Pulse drops it and says so on startup. If the file is damaged earlier than that, Pulse refuses to start. A damaged length that points past the end of the file looks like a cut-short request, so everything after it is dropped. Expiry times are stored as absolute times, so a key keeps its deadline across a restart.

## Benchmarks

Pulse against Redis 7.0.15 with `redis-benchmark`, both limited to one CPU core of the same machine.

**With 16 commands per round trip, Pulse is faster on every command**, by 1.13 to 2.37 times:

| Command | Log | Pulse req/s | Redis req/s | Pulse / Redis | Pulse p99 | Redis p99 |
|---|---|---:|---:|---:|---:|---:|
| `SET` | off | 763k | 442k | 1.72 | 1.12 ms | 3.01 ms |
| `GET` | off | 752k | 513k | 1.47 | 1.09 ms | 2.18 ms |
| `INCR` | off | 759k | 585k | 1.30 | 1.12 ms | 2.15 ms |
| `LPUSH` | off | 713k | 629k | 1.13 | 1.01 ms | 1.87 ms |
| `RPUSH` | off | 821k | 708k | 1.16 | 0.94 ms | 1.70 ms |
| `LPOP` | off | 831k | 640k | 1.30 | 0.78 ms | 1.90 ms |
| `RPOP` | off | 779k | 640k | 1.22 | 0.93 ms | 1.91 ms |
| `HSET` | off | 702k | 454k | 1.55 | 1.47 ms | 2.55 ms |
| `SET` | on | 697k | 294k | 2.37 | 1.25 ms | 6.78 ms |
| `GET` | on | 703k | 535k | 1.31 | 1.00 ms | 2.04 ms |
| `INCR` | on | 787k | 438k | 1.80 | 1.11 ms | 2.87 ms |
| `LPUSH` | on | 778k | 409k | 1.90 | 1.16 ms | 5.08 ms |
| `RPUSH` | on | 786k | 420k | 1.87 | 1.10 ms | 5.17 ms |
| `LPOP` | on | 746k | 440k | 1.70 | 0.99 ms | 2.78 ms |
| `RPOP` | on | 756k | 471k | 1.61 | 1.11 ms | 2.56 ms |
| `HSET` | on | 651k | 301k | 2.16 | 1.46 ms | 6.43 ms |

**With one command per round trip, it is a tie.** Redis is slightly ahead in 10 of the 16 rows and one is even. Nearly all the time goes to the kernel's network code and to `redis-benchmark` itself, which uses one thread. Pulse has the lower 99th percentile latency in every row.

<details>
<summary>Results with one command per round trip</summary>

| Command | Log | Pulse req/s | Redis req/s | Pulse / Redis | Pulse p99 | Redis p99 |
|---|---|---:|---:|---:|---:|---:|
| `SET` | off | 56k | 55k | 1.01 | 0.75 ms | 1.05 ms |
| `GET` | off | 57k | 58k | 0.99 | 0.71 ms | 1.01 ms |
| `INCR` | off | 56k | 57k | 0.99 | 0.76 ms | 0.91 ms |
| `LPUSH` | off | 57k | 55k | 1.04 | 0.75 ms | 0.79 ms |
| `RPUSH` | off | 55k | 55k | 1.00 | 0.77 ms | 0.94 ms |
| `LPOP` | off | 52k | 54k | 0.96 | 0.77 ms | 0.85 ms |
| `RPOP` | off | 54k | 56k | 0.96 | 0.78 ms | 1.02 ms |
| `HSET` | off | 56k | 55k | 1.01 | 0.84 ms | 1.12 ms |
| `SET` | on | 54k | 51k | 1.06 | 0.99 ms | 1.20 ms |
| `GET` | on | 53k | 55k | 0.97 | 0.77 ms | 0.84 ms |
| `INCR` | on | 52k | 55k | 0.93 | 0.80 ms | 0.97 ms |
| `LPUSH` | on | 57k | 55k | 1.04 | 0.86 ms | 1.03 ms |
| `RPUSH` | on | 55k | 57k | 0.98 | 0.77 ms | 0.87 ms |
| `LPOP` | on | 54k | 57k | 0.95 | 0.75 ms | 0.90 ms |
| `RPOP` | on | 53k | 55k | 0.96 | 0.85 ms | 0.92 ms |
| `HSET` | on | 55k | 57k | 0.97 | 1.03 ms | 1.22 ms |

</details>

These are medians of 3 runs on a virtual machine with an Intel Xeon Gold 6152 at 2.10 GHz and Linux 6.8, with 50 clients, 64-byte values and 100,000 possible keys. "Log on" means `--aof` for Pulse and `appendfsync everysec` for Redis. The machine also ran a few idle background services. Run it yourself with `N=1000000 RUNS=3 tests/bench.sh`.

## Known limitations

- Clustering, replication, Lua, pub/sub, authentication, TLS and RESP3 are not supported.
- `SET` doesn't accept `KEEPTTL`, `GET`, `EXAT` or `PXAT`.
- The append-only file is never rewritten, so it only grows.
- The key table never shrinks. After most keys are deleted, it keeps its memory until `FLUSHDB` or a restart.
- There is no memory limit or eviction. Pulse keeps accepting keys until the machine runs out of memory.
- If writing the append-only file fails, for example because the disk is full, Pulse stops.
- Pulse serves up to 10,000 clients at once, and fewer if your open file limit (`ulimit -n`) is lower.
- A client that sends commands without reading the replies can queue at least 32 MiB of commands. After that, Pulse stops reading from it until it catches up.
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

The integration tests need Python 3, `redis-server` and `redis-cli`. They send the same commands to Pulse and to real Redis and compare the replies byte by byte. They also cover split and malformed requests, 100 concurrent clients, restarts with `--aof`, and shutdown. Run `python3 tests/integration.py --reference` to check the shared tests against real Redis alone.

The unit tests include a model check of the connection code, in [`src/server_model_tests.blood`](src/server_model_tests.blood), written with Blood's [`verify`](https://github.com/anomalyco/blood/tree/v0.0.21/pkg/verify) package. It runs the server's own connection code on simulated sockets, and tries every order in which one client can send, read, half-close and reset while the kernel's buffers fill and drain. It does this with two sets of buffer sizes, about 140,000 states in total. In every state:

- replies are correct, in order, and never sent before their change is logged
- the server never loops without progress, and never closes on a client that is still owed replies
- if the client keeps reading, it gets every reply it is owed, and a finished connection is closed

This is a proof for small cases only: one client that sends four inline `INCR` commands, with or without a `QUIT` or a malformed line after them, and buffers of a few bytes. The client sends 4 bytes at a time and reads up to 3. It does not cover the socket handling for `io_uring` in [`src/uring.blood`](src/uring.blood), only the code that both paths share and the epoll handling. The event loop writes the log before it sends replies, and the check assumes that order. It does not cover several clients at once, the RESP arrays that client libraries send, the `--aof` file itself, or the real kernel, including the `QUIT` case under [Known limitations](#known-limitations). The other tests cover arrays, many clients and the file by example.

| Path | Contents |
|---|---|
| [`src/resp.blood`](src/resp.blood) | RESP2 parser and reply encoders |
| [`src/db.blood`](src/db.blood) | Keyspace, data types and expiry |
| [`src/cmd.blood`](src/cmd.blood) | Commands |
| [`src/aof.blood`](src/aof.blood) | Append-only file |
| [`src/server.blood`](src/server.blood) | Clients and the epoll loop |
| [`src/uring.blood`](src/uring.blood) | The `io_uring` loop |
| [`tests/`](tests/) | Integration tests and the benchmark script |
| [`NOTES.md`](NOTES.md) | What we learned about Blood: patterns that compile, limits and workarounds |

Pulse follows the public Redis documentation. It contains no Redis source code, and it is not affiliated with Redis.
