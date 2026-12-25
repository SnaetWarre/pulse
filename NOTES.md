# Notes on Blood

What we learned building Pulse. Read this before writing code here. Don't guess syntax from Rust, Zig or Go: look it up.

## Toolchain

- Blood 0.0.21 (`blood --version` prints `#ecd70744`), pinned by `toolchain` in `package.blood`.
- Blood needs Clang 16+ (`$BLOOD_CC` or `clang` on `PATH`) and an x86-64-v3 CPU. We used Clang 18.1.3 on Ubuntu 24.04.
- Look things up offline: `blood guide list`, `blood guide std`, `blood show std.sys.Net` (definition and docs), `blood map --sig 'std.VecDeque*'` (signatures by name).
- Run one `blood` command at a time per checkout. A second one cancels the first (`superseded`), so use separate clones to run them in parallel.
- Keep one checkout and its `.blood` folder, and build with `--lto thin`, also for a quick try. After an edit that takes 2 s, against 7 s in a fresh copy. `--release` without LTO takes 4 s and 17 s, uses three times the CPU time in a fresh copy, and is not the build we ship.
- Don't start unit tests next to other heavy work. The model checks take up to 14 s each in a debug build, and Blood ends a test after 30 s. A debug run, a release run and a build at the same time, on a machine that was already busy, made two of them time out.
- After an edit: `blood test`. Before a commit: `blood check && blood lint && blood test && blood build pulse.main --lto thin -o pulse`.

## Networking and concurrency work

A single-threaded echo server on `std.sys.Net` and `std.sys.Poll` (epoll) served 100 concurrent clients 200 random binary messages each with no wrong bytes, and stopped cleanly on SIGINT through `std.sys.Signals`. The release binary was 364 KB. Pulse is also one thread, so the keyspace needs no locks. It now prefers `io_uring` and keeps epoll for when that is missing.

## Patterns that compile

- There are no imports. Name things in full (`pulse.db.Db`). Only `@prelude` items are bare (`Vec`, `Option`, `Map`). `SecureMap`, `VecDeque`, `size_of` need their full names: `std.SecureMap`, `std.VecDeque`, `std.mem.size_of`.
- `let` is mutable. Parameters borrow unless marked `mut` or `move`, and the call repeats the marker: `f(mut x, move y)`. A method receiver needs no marker.
- `let .Some(i) = f() else { return }`, `if f() is .Some(v) { .. }`, `f() ?? 0`.
- Catch a struct error with `std.sys.IoError { kind, .. } => kind is .WouldBlock`.
- Copy a slice into an owner: `k.to_vec()`, but not on a hot path (see Performance). Compare slices: `a.eq(b)`. `[u8]` fills from `b"a\x00\xff"`.
- To fill a `Vec<u8>` struct field from a byte literal, bind it first: `let t: Vec<u8> = b"xy"`.
- Untrusted keys go in `std.SecureMap` (keyed SipHash). Plain `Map` has no seed. The keyspace has its own table in `src/db.blood`, for speed. It must keep hashing with `db.key`. Look up by slice without allocating: `m.index_of_slice_opt(k)`, then `m.values_view()[i]` or `let vs = m.values_view_mut()` and `vs[i].field.push(..)`.
- `SecureMap` keeps insertion order until a `remove`, which moves the last entry into the hole.
- Take a non-`Copy` value out of a slot: `let c = std.mem.take(mut slots[i])`, then `let .Some(k) = move c else { .. }`.
- Raw descriptors are sealed (`fd.raw` is refused). Register with `std.sys.Poll.register_fd(mut poll, fd.borrow(), ..)`. To keep sockets in a table, store `std.os.into_raw(move fd)` (`i32`) and wrap it for one call: `let f = std.os.from_raw(raw)` .. `let _ = std.os.into_raw(move f)`.
- Wall-clock milliseconds: `std.sys.Clock.wall().ns / 1_000_000` (`i64`).
- A function that returns a value can't end in `while true { .. return .. }` (`type_mismatch`). Use `loop { .. }`.
- Return a view into a parameter with `from`: `fn get(db: Db) -> Option<[u8]> from { db }`.
- Turn a checked-arithmetic failure into your own error: `try { a.checked_add(b)? } catch { std.Overflow { .. } => fail WouldOverflow {} }`.
- `SecureMap.remove(key)` borrows an owned key, so to remove by index clone `keys_view()[i]` first.
- `b"".to_vec()` is refused (`type_mismatch`, no element type). Write `let v: Vec<u8> = []`.
- Put `@derive(Copy)` on small private enums and structs, or lint reports `unmarked_copy`.
- A test helper that uses `assert` needs `needs { std.test.Asserts }`. `test "name" (seed: u64)` runs 8 seeds by default.
- `try { f()? } catch { .. }` needs the `?` inside, or the compiler reports `unhandled_failure`. For a default, `a.checked_sub(b) ?? 0` is enough.
- `for x in xs` borrows each element. To move one into an array literal, `.clone()` it.
- `Bytes.consume(n)` moves the whole tail unless it empties the buffer. Don't call it once per request: finish every request in the buffer, then consume once.
- `Bytes` can't shrink. Replace it with `Bytes.new()` to give the memory back.
- Close an fd on failure but keep it on success: `errdefer std.sys.Fs.close_quiet(move fd)`. A linear value in a test needs `defer Aof.close(move a)`.
- Tests on real files: `provide { std.sys.SystemFs, std.sys.SystemEnv } { .. }` with `std.r#test.TempDir`.
- A linear local, `Option<linear T>` included, can't be reassigned with `=`. Use `std.mem.replace(mut x, new)` and consume what it returns. Write its `defer close(move x)` right after creating it, before any `?`.
- A `catch` arm that returns an `Option` needs the type spelled out: `let x: Option<T> = try { .. } catch { .. => .None }`.
- Tests sit in a sibling `foo_tests.blood` with the same `namespace`: `test "title" { assert x == y }`.

- C functions go in an `extern service` (`Sys` in `src/process.blood`). Only `main` can `provide` it, and every function on the way declares `needs { pulse.process.Sys }`. List the symbols under `ffi` in `package.blood`. A C string is a `std.ffi.CStr`, written `c"text"`.
- A closure can't be kept in a variable. Write it as the argument of the call.

## Model checking with `verify`

- Add it with `blood pkg add verify --test`. It is a test-only dependency, pinned in `package.lock`, and is not in the `pulse` binary. Even so, `blood build` and `blood check` refuse to run in a fresh clone until `blood pkg fetch` has run once. A warm package cache hides this.
- Model the world and run the real code. `src/server_model_tests.blood` rebuilds a `Conn` from a small `Copy` state, calls `handle_client` and `send_replies` under fake `Net` and `Poll` layers, and reads the state back. A separate model of the server could drift from it.
- A layer with state keeps it in a `Shared<Mutex<..>>` field with a `defer` to release it. See `FakeKernel`.
- Limits are in `Limits`, not constants, so the model can use tiny ones. Keep the state small: offsets into a fixed stream, not bytes.
- Add an action that does nothing (`Idle`). Without it a stuck connection looks like the end of a run, not a hang.
- **A model that passes proves nothing until it has failed.** Plant bugs and check that each is caught. With `run: 8` the model never paused twice on one connection, so it missed a planted bug that dropped commands after a half-close. `run: 7` catches it, but then no turn runs two commands, so a second test uses larger sizes.
- kqueue can report a read and a write for one socket in a single batch, where epoll merges them. The model found that Pulse could then send replies before logging them. `handle_client` now leaves a client alone until the next batch once it has replies queued.
- `blood lint` also prints advice about the `verify` package's own source. Ignore findings that name `.blood/pkgs` or `verify.`.

## Performance

- **Measure CPU time, not only instructions.** Cutting 40% of the instructions saved about 10% of the time with 100,000 keys. The rest was waiting for memory.
- `[u8].to_vec()` copies byte by byte. Use `Vec.with_capacity(n)` and `push_bytes`.
- Blood has no prefetch call. `Db.warm` gets the same effect: short loops of reads that don't depend on each other, so the CPU can wait for 16 keys at once. End with `black_box()`, or the compiler may drop the reads.
- Keep `Limits` and offsets in local `u64`s that are compared with the buffer length first. The compiler then drops most bounds checks. `@overflow(wrap)` made the parser slower, because it hid those facts.
- **A call costs more than it looks.** A command handler takes nine arguments, so some go through the stack. Marking the dispatchers of strings, lists and hashes `@inline(always)`, and keeping one inlined copy of them, cut `LPOP` from 1,152 to 911 instructions. Every other caller goes through a plain function.
- Do work once per read, not once per command. `exec_next` keeps one `plain` flag instead of testing six states of the client.
- Count instructions with callgrind and `--dump-line=yes` to see which line costs what. Between two runs of the same binary CPU time varies by up to 5% here, instructions by less than 1%.
- `.clone()` works on every type without a linear part, nested ones included. `@derive(Clone)` is refused.
- A `match` pattern can be a `const` only if it is a literal, so `table.blood` writes out its numbers.
- Build with `--lto thin`. Without it the compiler works on parts of the program, and `@inline(always)` functions that call each other share a small budget in each part. New code can push `Bytes.push_u16_le` or `pop_item` out of a hot command that way: it cost `LPOP` 70 of 1,030 instructions. `--lto full` saves 1 to 3% more instructions, and took five times as long when we compared them. `--pgo generate` did not link here.
- `std.sys.Uring.open` returns `.None` on Linux 6.8 with Blood 0.0.20. Blood 0.0.21 fixes it.

## io_uring

- Close a socket only after its receive and its send have both completed. `RingConn` tracks this, and `finished` is the only test for closing.
- `push_send` takes the buffer. Pulse runs no commands for that client until it comes back, so there is never a second unsent buffer to keep in order.
- `push_timeout` also completes when a later operation does. Pulse keeps timers to 100 ms, so an outdated one does no harm and needs no cancelling.
- Receive buffers are shared: 128 of 16 KiB. When they run out, a receive ends with `ENOBUFS`. Pulse gives every buffer back and only then starts receives again, at the end of the turn.
- Sends are queued only after the log is written, as in the epoll loop.

## Compiler limits and workarounds

- **No in-place change of an enum payload.** `match v { .Str(s) => s.push_byte(x) }` is refused with `cannot_mutate_immutable_borrow: pattern binding in match holds a copy of the scrutinee`. Workaround: `pulse.db.Entry` is a struct with a `kind`, a `blob` for the key and a string value, and an `id` into the pool of its type for anything else.

  ```blood
  enum V { Str(Vec<u8>) }
  fn push(mut v: V, x: u8) { match v { .Str(s) => s.push_byte(x) } } // refused
  ```
- **`+`, `-` and `*` trap on overflow in release builds**, and a trap ends the process. Use `checked_add` or test the range first on anything a client controls. `v[i]` out of bounds traps too.
- **Narrowing conversions wrap silently.** `(-4).to_u64()` is 18446744073709551612.
