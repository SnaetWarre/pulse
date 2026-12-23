<div align="center">

<img src="assets/icon.svg" alt="Pulse" width="120">

# Pulse

**Pulse: if it stops, you're dead.**

[Get started](#get-started) · [Commands](#commands) · [Benchmarks](#benchmarks) · [Limitations](#known-limitations) · [Notes on Blood](NOTES.md)

</div>

> [!WARNING]
> **Pulse v0.1 is still being built, on a language that is itself early pre-alpha.**
> This page describes the v0.1 design. The parser and the storage engine are in; the server, commands and append-only file are not merged yet. **Do not keep data in it that you can't lose.**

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
  sh install.sh
export PATH="$HOME/.blood/bin:$PATH"
```

Build Pulse from a checkout with one command:

```sh
blood build pulse.main -o pulse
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

Press Ctrl+C to stop it.

## Options

| Flag | Default | What it does |
|---|---|---|
| `--host <address>` | `127.0.0.1` | Address to listen on |
| `--port <port>` | `6379` | Port to listen on |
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

With `--aof`, Pulse appends each batch of changes to the file before it sends the replies, and calls `fsync` about once a second. A crash of Pulse alone should lose nothing it has confirmed. A power cut can lose about the last second. Expiry times are stored as absolute times, so a key keeps its deadline across a restart.

## Benchmarks

Not measured yet. This section will hold `redis-benchmark` results for Pulse and for real Redis on the same machine with the same settings, whichever one wins.

## Known limitations

- Clustering, replication, Lua, pub/sub, authentication, TLS and RESP3 are not supported.
- `SET` doesn't accept `KEEPTTL`, `GET`, `EXAT` or `PXAT`.
- The append-only file is never rewritten, so it only grows.
- There is no memory limit or eviction. Pulse keeps accepting keys until the machine runs out of memory.
- Everything runs on one thread. A slow command, or a slow `fsync`, delays every client.
- Inline requests, the kind you type into `nc`, can't contain quotes.
- Pulse reads only its own append-only files, not Redis's.

## Development

```sh
blood check && blood lint && blood test
```

| Path | Contents |
|---|---|
| [`src/resp.blood`](src/resp.blood) | RESP2 parser and reply encoders |
| [`src/db.blood`](src/db.blood) | Keyspace, data types and expiry |
| [`src/cmd.blood`](src/cmd.blood) | Commands |
| [`src/aof.blood`](src/aof.blood) | Append-only file |
| [`src/server.blood`](src/server.blood) | Event loop and clients |
| [`NOTES.md`](NOTES.md) | What we learned about Blood: patterns that compile, limits and workarounds |

Pulse follows the public Redis documentation. It contains no Redis source code, and it is not affiliated with Redis.
