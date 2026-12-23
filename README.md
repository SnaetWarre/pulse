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
- **One thread, no locks.** A single epoll loop serves every client. Each command runs to completion before the next one starts.
- **Survives a restart if you ask.** `--aof <path>` writes every change to an append-only file and replays it on startup.
- **Bounded input.** A request can't be larger than 64 MiB or carry more than 1,048,576 arguments. A malformed request gets an error and that connection closes.
- **Any bytes.** Keys and values can hold any byte, including zero bytes and newlines.

## Get started

You need Linux on x86-64 (Intel Haswell, AMD Zen or newer), Clang 16 or newer, and Blood 0.0.20:

```sh
curl -fsSLO https://github.com/anomalyco/blood/raw/HEAD/tools/install/install.sh &&
  sh install.sh --version 0.0.20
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

Not measured yet. This section will hold `redis-benchmark` results for Pulse and for real Redis on the same machine with the same settings, whichever one wins.

## Known limitations

- Clustering, replication, Lua, pub/sub, authentication, TLS and RESP3 are not supported.
- `SET` doesn't accept `KEEPTTL`, `GET`, `EXAT` or `PXAT`.
- The append-only file is never rewritten, so it only grows.
- There is no memory limit or eviction. Pulse keeps accepting keys until the machine runs out of memory.
- If writing the append-only file fails, for example because the disk is full, Pulse stops.
- Pulse serves up to 10,000 clients at once, and fewer if your open file limit (`ulimit -n`) is lower.
- A client that sends commands without reading the replies can queue at least 32 MiB of commands. After that, Pulse stops reading from it until it catches up.
- `LRANGE` and `HGETALL` build the whole reply in memory before sending it.
- Everything runs on one thread. A slow command, or a slow `fsync`, delays every client.
- Inline requests, the kind you type into `nc`, can't contain quotes.
- Pulse reads only its own append-only files, not Redis's.
- A client that sends more commands after `QUIT` or after a malformed request can lose the last replies, because the connection closes with input unread. Redis 7.0.15 did the same in our test.

## Development

```sh
blood check && blood lint && blood test
python3 tests/integration.py --pulse ./pulse
```

The integration tests need Python 3, `redis-server` and `redis-cli`. They send the same commands to Pulse and to real Redis and compare the replies byte by byte. They also cover split and malformed requests, 100 concurrent clients, restarts with `--aof`, and shutdown. Run `python3 tests/integration.py --reference` to check the shared tests against real Redis alone.

The unit tests include a model check of the connection code, in [`src/server_model_tests.blood`](src/server_model_tests.blood), written with Blood's [`verify`](https://github.com/anomalyco/blood/tree/v0.0.20/pkg/verify) package. It runs the server's own connection code on simulated sockets, and tries every order in which one client can send, read, half-close and reset while the kernel's buffers fill and drain. It does this with two sets of buffer sizes, about 140,000 states in total. In every state:

- replies are correct, in order, and never sent before their change is logged
- the server never loops without progress, and never closes on a client that is still owed replies
- if the client keeps reading, it gets every reply it is owed, and a finished connection is closed

This is a proof for small cases only: one client that sends four inline `INCR` commands, with or without a `QUIT` or a malformed line after them, and buffers of a few bytes. The client sends 4 bytes at a time and reads up to 3. The event loop writes the log before it sends replies, and the check assumes that order. It does not cover several clients at once, the RESP arrays that client libraries send, the `--aof` file itself, or the real kernel, including the `QUIT` case under [Known limitations](#known-limitations). The other tests cover arrays, many clients and the file by example.

| Path | Contents |
|---|---|
| [`src/resp.blood`](src/resp.blood) | RESP2 parser and reply encoders |
| [`src/db.blood`](src/db.blood) | Keyspace, data types and expiry |
| [`src/cmd.blood`](src/cmd.blood) | Commands |
| [`src/aof.blood`](src/aof.blood) | Append-only file |
| [`src/server.blood`](src/server.blood) | Event loop and clients |
| [`tests/`](tests/) | Integration tests and the benchmark script |
| [`NOTES.md`](NOTES.md) | What we learned about Blood: patterns that compile, limits and workarounds |

Pulse follows the public Redis documentation. It contains no Redis source code, and it is not affiliated with Redis.
