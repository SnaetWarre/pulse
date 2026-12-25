#!/usr/bin/env python3
"""Differential tests for Pulse's pure codecs against a real Redis 8.12 server.

Builds the small line driver in tools/codecs.blood in a throw-away package, starts
private redis-server instances, generates thousands of randomized inputs per
module, and compares the tool's answers with the reference server's behaviour.
"""

import argparse
import os
import random
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MODULES = ["dict", "wide", "pack", "num", "glob", "crc", "sha1", "hll", "geo", "bits", "lzf", "stream", "stream_dump", "rdb"]
REDIS_VERSION_BYTES = b"\x11\x00"  # RDB v17


# ---------------------------------------------------------------------------
# helpers


def find_program(name, env_names=()):
    for var in env_names:
        p = os.environ.get(var)
        if p:
            cand = Path(p)
            if cand.is_dir():
                cand = cand / name
            if cand.exists():
                return str(cand)
    w = shutil.which(name)
    if w:
        return w
    raise SystemExit(f"codec_diff: cannot find {name} (set PATH or {', '.join(env_names)})")


def hx(b):
    return b.hex()


def free_port():
    # Cluster mode needs port + 10000 for its bus.
    while True:
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        if port <= 55535:
            return port



class RedisError(Exception):
    def __init__(self, msg):
        self.msg = msg
        super().__init__(msg)


class Redis:
    def __init__(self, port, timeout=10.0):
        self.s = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        self.s.settimeout(timeout)
        self.f = self.s.makefile("rb")

    def close(self):
        try:
            self.f.close()
        finally:
            self.s.close()

    def cmd(self, *args):
        out = bytearray(b"*%d\r\n" % len(args))
        for a in args:
            if isinstance(a, str):
                a = a.encode()
            elif isinstance(a, int):
                a = str(a).encode()
            elif isinstance(a, float):
                a = repr(a).encode()
            out += b"$%d\r\n%s\r\n" % (len(a), a)
        self.s.sendall(out)
        return self.read()

    def read(self):
        line = self.f.readline()
        if not line:
            raise EOFError("redis connection closed")
        t = line[:1]
        if t == b"+":
            return line[1:-2].decode("utf-8", "replace")
        if t == b"-":
            raise RedisError(line[1:-2].decode("utf-8", "replace"))
        if t == b":":
            return int(line[1:-2])
        if t == b"$":
            n = int(line[1:-2])
            if n < 0:
                return None
            d = self.f.read(n + 2)
            return d[:-2]
        if t == b"*":
            n = int(line[1:-2])
            if n < 0:
                return None
            return [self.read() for _ in range(n)]
        if t == b"%":
            n = int(line[1:-2])
            return {self.read(): self.read() for _ in range(n)}
        if t == b"~":
            n = int(line[1:-2])
            return {self.read() for _ in range(n)}
        if t == b",":
            return float(line[1:-2])
        if t == b"#":
            return line[1:-2] == b"t"
        if t == b"_":
            return None
        if t in (b"!", b"="):
            n = int(line[1:-2])
            return self.f.read(n + 2)[:-2]
        raise ValueError(f"unexpected RESP reply: {line[:40]!r}")


class ServerManager:
    def __init__(self, redis_server, tmpdir):
        self.redis_server = redis_server
        self.tmpdir = Path(tmpdir)
        self.procs = []
        self.counter = 0

    def start(self, cluster=False, dbfile=None, directory=None):
        self.counter += 1
        port = free_port()
        if directory is None:
            directory = self.tmpdir / f"redis-{self.counter}-{port}"
        else:
            directory = Path(directory)
        directory.mkdir(parents=True, exist_ok=True)
        log = directory / "redis.log"
        args = [
            self.redis_server,
            "--bind", "127.0.0.1",
            "--port", str(port),
            "--dir", str(directory),
            "--save", "",
            "--appendonly", "no",
            "--loglevel", "warning",
            "--logfile", str(log),
        ]
        if dbfile is not None:
            args += ["--dbfilename", dbfile]
        if cluster:
            args += [
                "--cluster-enabled", "yes",
                "--cluster-config-file", "nodes.conf",
                "--cluster-bus-port-protected-mode", "no",
            ]
        proc = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.procs.append(proc)
        deadline = time.time() + 8.0
        last_err = None
        while time.time() < deadline:
            if proc.poll() is not None:
                text = ""
                try:
                    text = log.read_text(errors="replace")[-2000:]
                except OSError:
                    pass
                raise RuntimeError(f"redis-server exited with {proc.returncode}\n{text}")
            try:
                c = Redis(port, timeout=0.5)
                c.cmd("PING")
                c.close()
                return port, directory, proc
            except Exception as e:
                last_err = e
                time.sleep(0.03)
        proc.terminate()
        raise RuntimeError(f"redis-server did not become ready: {last_err}")

    def stop(self, proc):
        if proc is None:
            return
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        if proc in self.procs:
            self.procs.remove(proc)

    def close(self):
        for p in list(self.procs):
            self.stop(p)


class Results:
    def __init__(self):
        self.rows = []

    def record(self, module, suite, cases, mism):
        self.rows.append((module, suite, cases, mism))
        print(f"[{module}] {suite}: {cases} cases, {mism} mismatches", flush=True)

    def summary(self):
        print("\n=== differential summary ===")
        totals = {}
        for module, suite, cases, mism in self.rows:
            print(f"{module:6s} {suite:34s} {cases:7d} cases {mism:5d} mismatches")
            c, m = totals.get(module, (0, 0))
            totals[module] = (c + cases, m + mism)
        print("\nby module:")
        grand_c = grand_m = 0
        for module in sorted(totals):
            c, m = totals[module]
            grand_c += c
            grand_m += m
            print(f"  {module:6s} {c:7d} cases {m:5d} mismatches")
        print(f"  TOTAL  {grand_c:7d} cases {grand_m:5d} mismatches")
        return grand_m


class Tool:
    def __init__(self, path):
        self.path = path

    def run(self, lines, batch=400):
        outs = []
        for i in range(0, len(lines), batch):
            chunk = lines[i:i + batch]
            data = ("".join(line + "\n" for line in chunk)).encode()
            p = subprocess.run([self.path], input=data, capture_output=True)
            if p.returncode != 0:
                raise RuntimeError(
                    f"codec tool failed rc={p.returncode}: {p.stderr.decode(errors='replace')[:600]}"
                )
            got = p.stdout.decode("utf-8", "replace").splitlines()
            if len(got) != len(chunk):
                raise RuntimeError(
                    f"codec tool output count {len(got)} != input count {len(chunk)}"
                )
            outs.extend(got)
        return outs


def build_tool(blood, tmpdir):
    pkg = Path(tmpdir) / "toolpkg"
    src = pkg / "src"
    src.mkdir(parents=True, exist_ok=True)
    for mod in MODULES:
        shutil.copy2(ROOT / "src" / f"{mod}.blood", src / f"{mod}.blood")
    shutil.copy2(ROOT / "tools" / "codecs.blood", src / "codecs.blood")
    (pkg / "package.blood").write_text(
        'Package { name: "pulse_tools", version: "0.1.0", src: "src", '
        'entry: "pulse.tools.main", toolchain: "0.0.21" }\n'
    )
    p = subprocess.run(
        [blood, "build", "pulse.tools.main", "-o", "codec", "--release"],
        cwd=pkg, capture_output=True, text=True,
    )
    if p.returncode != 0:
        raise RuntimeError(f"building tools/codecs.blood failed:\n{p.stdout}\n{p.stderr}")
    return str(pkg / "codec")


# ---------------------------------------------------------------------------
# CRC64 in Python (for constructing and checking RDB/DUMP artifacts)

_CRC64_POLY = 0x95AC9329AC4BC9B5
_CRC64_TAB = []
for _i in range(256):
    _c = _i
    for _ in range(8):
        _c = (_c >> 1) ^ _CRC64_POLY if (_c & 1) else (_c >> 1)
    _CRC64_TAB.append(_c)


def crc64(data):
    c = 0
    for b in data:
        c = _CRC64_TAB[(c ^ b) & 0xFF] ^ (c >> 8)
    return c


def add_dump_footer(body):
    b = body + REDIS_VERSION_BYTES
    return b + crc64(b).to_bytes(8, "little")


def rdb_len_enc(n):
    if n < 64:
        return bytes([n])
    if n < 16384:
        return bytes([0x40 | (n >> 8), n & 0xFF])
    if n <= 0xFFFFFFFF:
        return b"\x80" + struct.pack(">I", n)
    return b"\x81" + struct.pack(">Q", n)


def rdb_len_dec(data, pos):
    b = data[pos]
    pos += 1
    t = b >> 6
    if t == 0:
        return b & 0x3F, pos
    if t == 1:
        return ((b & 0x3F) << 8) | data[pos], pos + 1
    if b == 0x80:
        return int.from_bytes(data[pos:pos + 4], "big"), pos + 4
    if b == 0x81:
        return int.from_bytes(data[pos:pos + 8], "big"), pos + 8
    raise ValueError("not a plain RDB length")


def rdb_rawstr(b):
    return rdb_len_enc(len(b)) + b


def wrap_dump_prefix(body, version=0x0011):
    b = body + struct.pack("<H", version)
    return b + crc64(b).to_bytes(8, "little")


def wrap_rdb_file(body, header=b"REDIS0017"):
    b = header + body + b"\xff"
    return b + crc64(b).to_bytes(8, "little")


# ---------------------------------------------------------------------------
# num


def diff_num(tool, r, results):
    r.cmd("FLUSHDB")
    rng = random.Random(777)
    # integer parsing
    cands = [
        b"0", b"-0", b"+1", b"01", b"00", b"1", b"-1",
        b"9223372036854775807", b"9223372036854775808",
        b"-9223372036854775808", b"-9223372036854775809",
        b" 1", b"1 ", b"", b"123abc",
    ]
    for _ in range(1500):
        kind = rng.randrange(4)
        if kind == 0:
            cands.append(str(rng.randint(-10**25, 10**25)).encode())
        elif kind == 1:
            cands.append(("0" * rng.randint(1, 3) + str(rng.randint(0, 99999))).encode())
        elif kind == 2:
            cands.append((("-" if rng.random() < .3 else "") + "".join(
                rng.choice("0123456789+- a") for _ in range(rng.randint(0, 25)))).encode())
        else:
            cands.append(str(rng.choice([-1, 1]) * rng.randint(2**63 - 1000, 2**63 + 1000)).encode())
    lines, refs = [], []
    key = "dn:int"
    for v in cands:
        r.cmd("DEL", key)
        r.cmd("SET", key, v)
        try:
            res = r.cmd("INCRBY", key, "0")
            refs.append("ok " + str(res))
        except RedisError:
            refs.append("err")
        lines.append("num\tparse_i64\t" + hx(v))
    out = tool.run(lines)
    mism = 0
    examples = []
    for v, want, got in zip(cands, refs, out):
        if got != want:
            mism += 1
            if len(examples) < 8:
                examples.append(f"int {v!r}: want {want!r} got {got!r}")
    for e in examples:
        print("  num mismatch:", e)
    results.record("num", "parse_i64", len(cands), mism)

    # double parsing
    dcands = [
        b"1", b"1.5", b"1e2", b".5", b"5.", b"+1", b" 1", b"1 ",
        b"inf", b"INFINITY", b"-InFiNiTy", b"nan", b"-nan",
        b"0x1p2", b"0x10", b"0x.8p1", b"0x1p", b"1_0", b"",
        b"1e400", b"1e-400", b"1e-324", b"1e-342", b"1.0e-342",
        b"2e308", b"1e309", b"10e308", b"1.7976931348623159e308",
        b"0x1p-1074", b"0x1p-1075", b"0x1.fffffffffffffp1023",
        b"0x1.fffffffffffff8p1023", b"0e99999", b"0e999",
        b"1.e2", b".e2", b"1e", b"1e+", b"1\x002",
    ]
    for _ in range(2000):
        kind = rng.randrange(5)
        if kind == 0:
            dcands.append(repr(rng.uniform(-1e12, 1e12)).encode())
        elif kind == 1:
            dcands.append(repr(struct.unpack("<d", struct.pack("<Q", rng.getrandbits(64)))[0]).encode())
        elif kind == 2:
            dcands.append((("-" * rng.randint(0, 1)) + "".join(
                rng.choice("0123456789.eE+-") for _ in range(rng.randint(0, 18)))).encode())
        elif kind == 3:
            m = "".join(rng.choice("0123456789abcdef") for _ in range(rng.randint(1, 16)))
            frac = "." + "".join(rng.choice("0123456789abcdef") for _ in range(rng.randint(0, 10))) if rng.random() < .5 else ""
            exp = "p" + rng.choice(["", "+", "-"]) + str(rng.randint(0, 1100))
            dcands.append(("0x" + m + frac + exp).encode())
        else:
            dcands.append((str(rng.randint(0, 999999)) + "e" + str(rng.randint(-500, 500))).encode())
    lines, refs = [], []
    for v in dcands:
        r.cmd("DEL", key)
        try:
            res = r.cmd("ZADD", key, v, "m")
            if isinstance(res, int) and res > 0:
                sc = r.cmd("ZSCORE", key, "m")
                refs.append(("ok", float(sc), sc))
            else:
                refs.append(("err", None, None))
        except RedisError:
            refs.append(("err", None, None))
        lines.append("num\tparse_double\t" + hx(v))
    out = tool.run(lines)
    mism = 0
    examples = []
    for v, ref, got in zip(dcands, refs, out):
        if ref[0] == "err":
            if got != "err":
                mism += 1
                if len(examples) < 8:
                    examples.append(f"double {v!r}: want err got {got[:40]!r}")
        else:
            if got.startswith("ok "):
                bits = int(got[3:], 16)
                f = struct.unpack("<d", struct.pack("<Q", bits))[0]
                rf = ref[1]
                same = (f != f and rf != rf) or (f == 0 and rf == 0 and f == rf) or f == rf
                if not same:
                    mism += 1
                    if len(examples) < 8:
                        examples.append(f"double {v!r}: ref {rf!r} got {f!r}")
            else:
                mism += 1
                if len(examples) < 8:
                    examples.append(f"double {v!r}: want ok got {got[:40]!r}")
    for e in examples:
        print("  num mismatch:", e)
    results.record("num", "parse_double", len(dcands), mism)

    # double formatting (shortest round-trip form from ZSCORE)
    fcands = []
    for _ in range(2000):
        b = rng.getrandbits(64)
        x = struct.unpack("<d", struct.pack("<Q", b))[0]
        if x != x:
            continue
        fcands.append((b, x))
    for s in ["0", "-0", "1", "1e18", "1e19", "5e18", "1e23", "1.234e22",
              "0.0001234", "1e-7", "0.0001", "2.2250738585072014e-308",
              "5e-324", "1.7976931348623157e308"]:
        x = float(s)
        b = struct.unpack("<Q", struct.pack("<d", x))[0]
        fcands.append((b, x))
    lines, refs = [], []
    # A small sorted set would drop the sign of a zero.
    r.cmd("CONFIG", "SET", "zset-max-listpack-entries", "0")
    for b, x in fcands:
        r.cmd("DEL", key)
        try:
            res = r.cmd("ZADD", key, repr(x), "m")
            if isinstance(res, int) and res > 0:
                refs.append(r.cmd("ZSCORE", key, "m"))
            else:
                refs.append(None)
        except RedisError:
            refs.append(None)
        lines.append("num\tformat_double\t" + struct.pack("<Q", b).hex())
    out = tool.run(lines)
    mism = 0
    examples = []
    for (b, x), ref, got in zip(fcands, refs, out):
        if ref is None:
            continue
        if not got.startswith("ok "):
            mism += 1
            continue
        gb = bytes.fromhex(got[3:])
        if gb != ref:
            mism += 1
            if len(examples) < 8:
                examples.append(f"fmt {x!r}: ref {ref!r} got {gb!r}")
    for e in examples:
        print("  num mismatch:", e)
    r.cmd("CONFIG", "SET", "zset-max-listpack-entries", "128")
    results.record("num", "format_double", len(fcands), mism)

    # INCRBYFLOAT-style binary80 formatting
    def rand_num():
        k = rng.randrange(4)
        if k == 0:
            return str(rng.randint(-10**22, 10**22))
        if k == 1:
            return repr(rng.uniform(-1e10, 1e10))
        if k == 2:
            return str(rng.randint(-999999, 999999)) + "e" + str(rng.randint(-20, 20))
        return ("-" if rng.random() < .3 else "") + str(rng.randint(0, 999999)) + "." + "".join(
            rng.choice("0123456789") for _ in range(rng.randint(0, 20)))

    icases = [
        ("0", "0.1"), ("0.1", "0.2"), ("0", "0.000000000000000005"),
        ("0", "0.000000000000000015"), ("1e20", "1"), ("1e19", "1"),
        ("1e308", "1e308"), ("0", "1e4932"), ("1e4932", "1e4932"),
        ("0", "-0"), ("-0", "-0"), ("0", "inf"), ("0", "nan"),
        ("inf", "1"), ("nan", "1"), ("0x1p2", "1"), ("0", "0x1p-16382"),
        ("1e-4950", "0"), ("0", "1e-4950"), ("0", "1e-4932"),
        ("123456789012345678901234567890", "0"), ("0", "123456789012345678901234567890"),
    ]
    for _ in range(1200):
        a = rand_num()
        b = rand_num()
        if rng.random() < 0.1:
            a = rng.choice(["0", "-0", "1", "inf", "nan", "1e4932", "1e-4950", "0x1p2"])
        if rng.random() < 0.1:
            b = rng.choice(["0", "-0", "1", "inf", "nan", "1e4932", "1e-4950", "0x1p2"])
        icases.append((a, b))
    lines, refs = [], []
    for a, b in icases:
        r.cmd("DEL", key)
        r.cmd("SET", key, a)
        try:
            res = r.cmd("INCRBYFLOAT", key, b)
            refs.append(("ok", res))
        except RedisError as e:
            msg = e.msg
            if "not a valid float" in msg:
                refs.append(("bad", None))
            elif "increment would produce" in msg:
                refs.append(("notfinite", None))
            else:
                refs.append(("other", msg))
        lines.append("num\tincr_float\t" + hx(a.encode()) + "\t" + hx(b.encode()))
    out = tool.run(lines)
    mism = 0
    examples = []
    for (a, b), ref, got in zip(icases, refs, out):
        if ref[0] == "ok":
            want = "ok " + hx(ref[1])
        elif ref[0] == "bad":
            want = "bad"
        elif ref[0] == "notfinite":
            want = "notfinite"
        else:
            want = "OTHER:" + str(ref[1])
        if got != want:
            mism += 1
            if len(examples) < 8:
                examples.append(f"incr {a!r}+{b!r}: ref {ref[0]} got {got[:40]!r}")
    for e in examples:
        print("  num mismatch:", e)
    results.record("num", "incr_float", len(icases), mism)


# ---------------------------------------------------------------------------
# glob


def diff_glob(tool, r, results):
    r.cmd("FLUSHDB")
    rng = random.Random(99)
    cases = []
    pats = [
        "", "*", "?", "a", "[a]", "[a-c]", "[^a]", "[a-]", "[a-", "[",
        "[]a", "[^]", "[\\]]", "[a-\\c]", "\\", "\\*", "a\\", "a*b",
        "a**b", "[a-c-e]", "[-a]", "[a-c", "[\\a", "[z-a]", "[^]a",
        "[\\a-\\c]", "[a-\\]]", "a[bc]?d*", "[a-b]*c",
    ]
    txts = ["", "a", "b", "abc", "[", "]", "\\", "-", "ab", "ac", "d", "[a-", "x", "A", "5", "aa", "abcabc"]
    for p in pats:
        for t in txts:
            cases.append((p.encode(), t.encode()))
    alphabet_p = "abcABC012*?[]-\\^"
    alphabet_t = "abcABC012[]-\\^"
    for _ in range(3000):
        p = "".join(rng.choice(alphabet_p) for _ in range(rng.randint(0, 10)))
        t = "".join(rng.choice(alphabet_t) for _ in range(rng.randint(0, 8)))
        cases.append((p.encode(), t.encode()))
    for _ in range(500):
        p = bytes(rng.choice([42, 63, 91, 93, 45, 94, 92, 0, 65, 97, 255, rng.randrange(256)])
                  for _ in range(rng.randint(0, 8)))
        t = bytes(rng.randrange(256) for _ in range(rng.randint(0, 6)))
        cases.append((p, t))
    refs = []
    for p, t in cases:
        key = b"G" + t
        r.cmd("SET", key, b"v")
        res = r.cmd("KEYS", b"G" + p)
        refs.append(1 if key in res else 0)
    lines = ["glob\tmatches\t" + hx(p) + "\t" + hx(t) + "\t0" for p, t in cases]
    out = tool.run(lines)
    mism = 0
    examples = []
    for (p, t), ref, got in zip(cases, refs, out):
        val = 1 if got == "ok 1" else 0
        if val != ref:
            mism += 1
            if len(examples) < 8:
                examples.append(f"pat={p!r} txt={t!r} ref={ref} got={val}")
    for e in examples:
        print("  glob mismatch:", e)
    results.record("glob", "matches", len(cases), mism)


# ---------------------------------------------------------------------------
# crc / sha1


def diff_crc(tool, servers, r, results):
    rng = random.Random(4242)
    # SHA-1 through SCRIPT LOAD (valid Lua return-string scripts).
    scripts = [b"", b"return 1", b'return "abc"']
    for _ in range(1001):
        body = "".join(rng.choice("0123456789abcdef") for _ in range(rng.randint(0, 400)))
        scripts.append(('return "' + body + '"').encode())
    lines = ["sha1\thex\t" + hx(d) for d in scripts]
    out = tool.run(lines)
    mism = 0
    examples = []
    for d, got in zip(scripts, out):
        want_digest = r.cmd("SCRIPT", "LOAD", d)
        want = "ok " + (want_digest.decode() if isinstance(want_digest, bytes) else str(want_digest))
        if got != want:
            mism += 1
            if len(examples) < 6:
                examples.append(f"sha1 len={len(d)} want={want} got={got}")
    for e in examples:
        print("  sha1 mismatch:", e)
    results.record("crc", "sha1 (SCRIPT LOAD)", len(scripts), mism)

    # CRC64 via DUMP footers.
    r.cmd("FLUSHDB")
    vals = []
    for _ in range(1000):
        n = rng.choice([0, 1, 2, 7, 8, 9, 15, 16, 17, 31, 32, 33, 100, 300, 1000])
        vals.append(bytes(rng.randrange(256) for _ in range(n)))
    lines, refs = [], []
    for i, v in enumerate(vals):
        k = f"ck{i}"
        r.cmd("SET", k, v)
        d = r.cmd("DUMP", k)
        refs.append(int.from_bytes(d[-8:], "little"))
        lines.append("crc\tcrc64\t" + d[:-8].hex())
    out = tool.run(lines)
    mism = 0
    examples = []
    for v, ref, got in zip(vals, refs, out):
        g = int(got[3:], 16)
        if g != ref:
            mism += 1
            if len(examples) < 6:
                examples.append(f"len={len(v)} ref={ref:016x} got={g:016x}")
    for e in examples:
        print("  crc64 mismatch:", e)
    results.record("crc", "crc64 (DUMP footer)", len(vals), mism)

    # Cluster hash slots.
    port, _d, proc = servers.start(cluster=True)
    cr = Redis(port)
    try:
        keys = [
            b"foo", b"bar", b"{bar}", b"{}x", b"a{b}c{d}e", b"{a}",
            b"{{a}}", b"x{y", b"{user1000}.following", b"{user1000}.followers",
            b"{}", b"{", b"}", b"a{}b", b"a{b", b"{}{}", b"{a}{b}",
        ]
        for _ in range(1000):
            kind = rng.randrange(4)
            if kind == 0:
                keys.append(bytes(rng.randrange(1, 256) for _ in range(rng.randint(0, 20))))
            elif kind == 1:
                inner = bytes(rng.randrange(33, 127) for _ in range(rng.randint(0, 8)))
                tail = bytes(rng.randrange(33, 127) for _ in range(rng.randint(0, 4)))
                keys.append(b"pre{" + inner + b"}post" + tail)
            elif kind == 2:
                keys.append("".join(rng.choice("{}abc") for _ in range(rng.randint(0, 12))).encode())
            else:
                keys.append(bytes(rng.choice([123, 125, 97, 98, 0, 255]) for _ in range(rng.randint(0, 10))))
        lines, refs = [], []
        for k in keys:
            refs.append(cr.cmd("CLUSTER", "KEYSLOT", k))
            lines.append("crc\tslot\t" + k.hex())
        out = tool.run(lines)
        mism = 0
        examples = []
        for k, ref, got in zip(keys, refs, out):
            g = int(got[3:])
            if g != ref:
                mism += 1
                if len(examples) < 8:
                    examples.append(f"{k!r}: ref={ref} got={g}")
        for e in examples:
            print("  keyslot mismatch:", e)
        results.record("crc", "key_slot (CLUSTER KEYSLOT)", len(keys), mism)
    finally:
        cr.close()
        servers.stop(proc)


# ---------------------------------------------------------------------------
# hll


def diff_hll(tool, r, results):
    r.cmd("FLUSHDB")
    rng = random.Random(2026)
    keys = ["k0", "k1", "k2", "k3"]
    lines = []
    exp_by_line = {}

    def add_line(line):
        lines.append(line)
        return len(lines) - 1

    def get_ref(k):
        return r.cmd("GET", k)

    def add_get_all():
        for k in keys:
            i = add_line("hll\tget\t" + k.encode().hex())
            exp_by_line[i] = ("get", k, get_ref(k))

    ops = 0
    while ops < 800:
        typ = rng.randrange(10)
        if typ < 6:
            k = rng.choice(keys)
            ne = rng.randint(1, 5)
            elems = []
            for _ in range(ne):
                if elems and rng.random() < 0.2:
                    elems.append(rng.choice(elems))
                else:
                    elems.append(("e%d" % rng.randint(0, 200)).encode())
            r.cmd("PFADD", k, *elems)
            for e in elems:
                add_line("hll\tadd\t" + k.encode().hex() + "\t" + e.hex())
        elif typ < 8:
            k = rng.choice(keys)
            try:
                res = r.cmd("PFCOUNT", k)
                i = add_line("hll\tcount\t" + k.encode().hex())
                exp_by_line[i] = ("count", k, int(res))
            except RedisError:
                pass
        elif typ == 8:
            dst = rng.choice(keys)
            srcs = rng.sample(keys, rng.randint(1, 2))
            r.cmd("PFMERGE", dst, *srcs)
            for s in srcs:
                add_line("hll\tmerge\t" + dst.encode().hex() + "\t" + s.encode().hex())
        else:
            k = rng.choice(keys)
            r.cmd("DEL", k)
            add_line("hll\tdel\t" + k.encode().hex())
        ops += 1
        if ops % 20 == 0:
            add_get_all()
    add_get_all()
    out = tool.run(lines, batch=len(lines))
    mism = 0
    examples = []
    for i, (kind, k, want) in exp_by_line.items():
        got = out[i] if i < len(out) else "MISSING"
        if kind == "get":
            if want is None:
                if got != "none":
                    mism += 1
                    if len(examples) < 8:
                        examples.append(f"get {k}: want none got {got[:40]!r}")
            else:
                w = "ok " + want.hex()
                if got != w:
                    mism += 1
                    if len(examples) < 8:
                        examples.append(f"get {k}: len want {len(want)} got {got[:20]!r}")
        else:
            if got != "ok " + str(want):
                mism += 1
                if len(examples) < 8:
                    examples.append(f"count {k}: want {want} got {got!r}")
    for e in examples:
        print("  hll mismatch:", e)
    results.record("hll", "PFADD/PFCOUNT/PFMERGE ops", len(lines), mism)

    # Cross-implementation bytes: dense, sparse, merge.
    extra_cases = 0
    extra_mism = 0

    def check(cond, msg):
        nonlocal extra_cases, extra_mism
        extra_cases += 1
        if not cond:
            extra_mism += 1
            if extra_mism <= 8:
                print("  hll mismatch:", msg)

    r.cmd("DEL", "refdense")
    for i in range(0, 4000, 200):
        r.cmd("PFADD", "refdense", *[("d%d" % (i + j)).encode() for j in range(200)])
    ref_count = r.cmd("PFCOUNT", "refdense")
    refd = r.cmd("GET", "refdense")
    elems = [("d%d" % (4000 + j)).encode() for j in range(100)]
    lines2 = [
        "hll\tset\t" + b"x".hex() + "\t" + refd.hex(),
        "hll\tcount_raw\t" + b"x".hex(),
    ]
    lines2 += ["hll\tadd\t" + b"x".hex() + "\t" + e.hex() for e in elems]
    lines2 += ["hll\tget\t" + b"x".hex()]
    o = tool.run(lines2, batch=2000)
    check(o[1] == "ok " + str(ref_count), f"dense count_raw ref={ref_count} got={o[1]}")
    r.cmd("PFADD", "refdense", *elems)
    refd2 = r.cmd("GET", "refdense")
    refcount2 = r.cmd("PFCOUNT", "refdense")
    ourbytes = bytes.fromhex(o[-1][3:])
    check(ourbytes == refd2, "dense add bytes differ")
    r.cmd("SET", "ourscopy", ourbytes)
    check(r.cmd("PFCOUNT", "ourscopy") == refcount2, "reference rejects/counts our dense bytes differently")

    sparse_elems = [("s%d" % i).encode() for i in range(100)]
    lines2 = ["hll\tadd\t" + b"z".hex() + "\t" + e.hex() for e in sparse_elems]
    lines2.append("hll\tget\t" + b"z".hex())
    o = tool.run(lines2, batch=2000)
    oursp = bytes.fromhex(o[-1][3:])
    r.cmd("DEL", "refsp")
    r.cmd("PFADD", "refsp", *sparse_elems)
    refsp = r.cmd("GET", "refsp")
    check(oursp == refsp, "sparse bytes differ")
    r.cmd("SET", "spcopy", oursp)
    check(r.cmd("PFCOUNT", "spcopy") == r.cmd("PFCOUNT", "refsp"), "reference counts our sparse bytes differently")
    o = tool.run(["hll\tset\t" + b"s".hex() + "\t" + refsp.hex(),
                  "hll\tcount_raw\t" + b"s".hex()])
    check(o[1] == "ok " + str(r.cmd("PFCOUNT", "refsp")), f"our count of ref sparse: {o[1]}")

    r.cmd("DEL", "m1", "m2", "mref")
    for i in range(0, 1100, 100):
        r.cmd("PFADD", "m1", *[("A%d" % (i + j)).encode() for j in range(100)])
        r.cmd("PFADD", "m2", *[("B%d" % (i + j)).encode() for j in range(100)])
    r.cmd("PFMERGE", "mref", "m1", "m2")
    refm = r.cmd("GET", "mref")
    o = tool.run([
        "hll\tset\t" + b"a".hex() + "\t" + r.cmd("GET", "m1").hex(),
        "hll\tset\t" + b"b".hex() + "\t" + r.cmd("GET", "m2").hex(),
        "hll\tmerge\t" + b"a".hex() + "\t" + b"b".hex(),
        "hll\tget\t" + b"a".hex(),
    ])
    ourm = bytes.fromhex(o[-1][3:])
    check(ourm == refm, "merge bytes differ")
    r.cmd("SET", "mcopy", ourm)
    check(r.cmd("PFCOUNT", "mcopy") == r.cmd("PFCOUNT", "mref"), "merge count differs")
    results.record("hll", "bytes: dense/sparse/merge", extra_cases, extra_mism)


# ---------------------------------------------------------------------------
# geo


def diff_geo(tool, r, results):
    r.cmd("FLUSHDB")
    # Same deterministic sequence as the original development diff scripts.
    random.seed(2027)
    LAT_MIN = -85.05112878
    LAT_MAX = 85.05112878

    def fb(x):
        return struct.pack("<d", x)

    pts = [(0, 0), (180, 0), (-180, 0), (0, LAT_MAX), (0, LAT_MIN),
           (180, LAT_MAX), (-180, LAT_MIN), (179.999999, 0), (13.361389, 38.115556)]
    for _ in range(1500):
        lon = random.uniform(-180, 180)
        lat = random.uniform(LAT_MIN, LAT_MAX)
        pts.append((lon, lat))
    lines, refs = [], []
    for lon, lat in pts:
        r.cmd("DEL", "g")
        try:
            res = r.cmd("GEOADD", "g", repr(lon), repr(lat), "m")
            if isinstance(res, int):
                sc = float(r.cmd("ZSCORE", "g", "m"))
            else:
                continue
        except RedisError:
            continue
        refs.append((lon, lat, sc))
        lines.append("geo\tencode\t" + (fb(float(repr(lon))) + fb(float(repr(lat)))).hex())
    out = tool.run(lines)
    mism = 0
    examples = []
    for (lon, lat, sc), got in zip(refs, out):
        if not got.startswith("ok "):
            mism += 1
            continue
        g = int(got[3:], 16)
        if float(g) != sc:
            mism += 1
            if len(examples) < 8:
                examples.append(f"({lon},{lat}) ref={sc} got={g}")
    for e in examples:
        print("  geo mismatch:", e)
    results.record("geo", "encode (GEOADD score)", len(refs), mism)

    scores = [0, 1, 2, 0x892CC84F8C752, 2**52 - 1, 2**52, 2**53 - 1, 2**53, 0x30000000000000]
    for _ in range(1500):
        scores.append(random.getrandbits(52) if random.random() < .7 else
                      random.getrandbits(54) if random.random() < .8 else
                      random.choice([-1, -5, 0.9, 1.9, -0.5, -1e20, 1e20]))
    lines, refs = [], []
    for sc in scores:
        r.cmd("DEL", "g")
        try:
            res = r.cmd("ZADD", "g", repr(sc), "m")
            if not (isinstance(res, int) and res > 0):
                continue
            pos = r.cmd("GEOPOS", "g", "m")[0]
        except RedisError:
            continue
        refs.append((sc, pos))
        lines.append("geo\tdecode_score\t" + fb(float(repr(sc))).hex())
    out = tool.run(lines)
    mism = 0
    examples = []
    for (sc, pos), got in zip(refs, out):
        if not got.startswith("ok "):
            mism += 1
            continue
        parts = got[3:].split(" ")
        glon = bytes.fromhex(parts[0])
        glat = bytes.fromhex(parts[1])
        if glon != pos[0] or glat != pos[1]:
            mism += 1
            if len(examples) < 8:
                examples.append(f"score {sc!r}: ref={pos} got={(glon, glat)}")
    for e in examples:
        print("  geo mismatch:", e)
    results.record("geo", "decode_score (GEOPOS)", len(refs), mism)

    lines, refs = [], []
    for lon, lat in pts[:800]:
        r.cmd("DEL", "g")
        try:
            res = r.cmd("GEOADD", "g", repr(lon), repr(lat), "m")
            if not isinstance(res, int):
                continue
            sc = float(r.cmd("ZSCORE", "g", "m"))
            ghres = r.cmd("GEOHASH", "g", "m")
            if not isinstance(ghres, list) or not ghres:
                continue
            gh = ghres[0]
        except RedisError:
            continue
        refs.append((lon, lat, gh))
        lines.append("geo\tgeohash\t" + fb(sc).hex())
    out = tool.run(lines)
    mism = 0
    examples = []
    for (lon, lat, gh), got in zip(refs, out):
        if got != "ok " + gh.decode():
            mism += 1
            if len(examples) < 8:
                examples.append(f"({lon},{lat}) ref={gh!r} got={got!r}")
    for e in examples:
        print("  geo mismatch:", e)
    results.record("geo", "geohash (GEOHASH)", len(refs), mism)

    lines, refs = [], []
    units = ["m", "km", "mi", "ft"]
    for _ in range(800):
        r.cmd("DEL", "g")
        lon1 = random.uniform(-180, 180)
        lat1 = random.uniform(LAT_MIN, LAT_MAX)
        lon2 = lon1 + random.uniform(-20, 20)
        lat2 = lat1 + random.uniform(-10, 10)
        lon2 = max(-180, min(180, lon2))
        lat2 = max(LAT_MIN, min(LAT_MAX, lat2))
        r.cmd("GEOADD", "g", repr(lon1), repr(lat1), "a", repr(lon2), repr(lat2), "b")
        pos = r.cmd("GEOPOS", "g", "a", "b")
        if not isinstance(pos, list) or pos[0] is None:
            continue
        p1 = (float(pos[0][0]), float(pos[0][1]))
        p2 = (float(pos[1][0]), float(pos[1][1]))
        unit = random.choice(units)
        ref = r.cmd("GEODIST", "g", "a", "b", unit)
        if ref is None:
            continue
        refs.append((p1, p2, unit, ref))
        data = fb(p1[0]) + fb(p1[1]) + fb(p2[0]) + fb(p2[1])
        lines.append("geo\tdist\t" + data.hex() + "\t" + unit)
    out = tool.run(lines)
    mism = 0
    examples = []
    for (p1, p2, unit, ref), got in zip(refs, out):
        if got != "ok " + ref.decode():
            mism += 1
            if len(examples) < 8:
                examples.append(f"{p1}->{p2} {unit}: ref={ref!r} got={got!r}")
    for e in examples:
        print("  geo mismatch:", e)
    results.record("geo", "distance (GEODIST)", len(refs), mism)

    random.seed(555)
    lines, refs = [], []
    for trial in range(600):
        r.cmd("DEL", "g")
        kindc = random.randrange(6)
        if kindc == 0:
            clon = random.uniform(-170, 170); clat = random.uniform(-70, 70)
        elif kindc == 1:
            clon = random.uniform(170, 179); clat = random.uniform(-60, 60)
        elif kindc == 2:
            clon = random.uniform(-179, -170); clat = random.uniform(-60, 60)
        elif kindc == 3:
            clon = random.uniform(-170, 170); clat = random.uniform(60, 78)
        elif kindc == 4:
            clon = random.uniform(-170, 170); clat = random.choice([0, 60, -60])
        else:
            clon = random.choice([-170, -170, 0]); clat = random.uniform(-75, 75)
        mode = random.randrange(3)
        if mode == 0:
            scale = random.uniform(0.01, 2.0)
        elif mode == 1:
            scale = random.uniform(1, 20)
        else:
            scale = random.uniform(20, 180)
        pts2 = []
        npts = random.randint(1, 30)
        for i in range(npts):
            if random.random() < 0.7:
                dlon = random.uniform(-scale, scale); dlat = random.uniform(-scale, scale)
            else:
                dlon = random.uniform(-180, 180); dlat = random.uniform(-170, 170)
            lon = clon + dlon
            if lon > 180.0:
                lon -= 360.0
            if lon < -180.0:
                lon += 360.0
            if lon == 180.0:
                lon = -180.0
            lat = clat + dlat
            if lat > 84.0:
                lat = 84.0
            if lat < -84.0:
                lat = -84.0
            pts2.append((lon, lat))
        for i, (lon, lat) in enumerate(pts2):
            r.cmd("GEOADD", "g", repr(lon), repr(lat), "p%d" % i)
        vals = r.cmd("ZRANGE", "g", "0", "-1", "WITHSCORES")
        scores = {}
        for i in range(0, len(vals), 2):
            member = vals[i].decode()
            sc = float(vals[i + 1])
            scores[int(member[1:])] = sc
        unit = random.choice(units)
        f = {"m": 1.0, "km": 1000.0, "mi": 1609.34, "ft": 0.3048}[unit]
        shape = random.choice(["r", "b"])
        if shape == "r":
            rad_m = scale * 111195.0 * random.uniform(0.2, 1.5)
            rad = rad_m / f
            args = ["GEOSEARCH", "g", "FROMLONLAT", repr(clon), repr(clat), "BYRADIUS", repr(rad), unit]
            params = fb(clon) + fb(clat) + fb(rad)
            code = "r"
        else:
            w_m = scale * 111195.0 * random.uniform(0.2, 1.5)
            h_m = scale * 111195.0 * random.uniform(0.2, 1.5)
            w = w_m / f
            h = h_m / f
            args = ["GEOSEARCH", "g", "FROMLONLAT", repr(clon), repr(clat), "BYBOX", repr(w), repr(h), unit]
            params = fb(clon) + fb(clat) + fb(w) + fb(h)
            code = "b"
        try:
            res = r.cmd(*args)
            refset = set(int(x[1:]) for x in res if x.startswith(b"p"))
        except RedisError:
            continue
        refs.append((trial, refset, shape, clon, clat, scale, unit))
        scs = [struct.pack("<d", scores[i]).hex() for i in sorted(scores)]
        lines.append("geo\tsearch\t" + code + params.hex() + "\t" + unit + "\t" + ",".join(scs))
    out = tool.run(lines)
    mism = 0
    examples = []
    for (trial, refset, shape, clon, clat, scale, unit), got in zip(refs, out):
        if not got.startswith("ok"):
            mism += 1
            if len(examples) < 8:
                examples.append(f"trial {trial}: tool {got[:40]!r}")
            continue
        parts = got[2:].strip().split(" ")
        gotset = set(int(x) for x in parts if x != "")
        if gotset != refset:
            mism += 1
            if len(examples) < 8:
                examples.append(f"trial {trial} {shape} ref={len(refset)} got={len(gotset)}")
    for e in examples:
        print("  geo mismatch:", e)
    results.record("geo", "search (GEOSEARCH)", len(refs), mism)


# ---------------------------------------------------------------------------
# bits


def diff_bits(tool, r, results):
    r.cmd("FLUSHDB")
    random.seed(2028)
    rng = random

    # popcount
    cases = [bytes(rng.randrange(256) for _ in range(rng.randint(0, 64))) for _ in range(500)]
    out = tool.run(["bits\tpopcount\t" + d.hex() for d in cases])
    mism = 0
    examples = []
    for d, got in zip(cases, out):
        want = "ok " + str(sum(bin(b).count("1") for b in d))
        if got != want:
            mism += 1
            if len(examples) < 6:
                examples.append(f"len={len(d)} want={want} got={got}")
    for e in examples:
        print("  bits mismatch:", e)
    results.record("bits", "popcount", len(cases), mism)

    # BITCOUNT ranges
    lines, refs = [], []
    for _ in range(1500):
        d = bytes(rng.randrange(256) for _ in range(rng.randint(0, 12)))
        bm = rng.choice([0, 1])
        st = rng.randint(-20, 25)
        en = rng.randint(-20, 25)
        r.cmd("DEL", "k")
        r.cmd("SET", "k", d)
        ref = r.cmd("BITCOUNT", "k", str(st), str(en), "BIT" if bm else "BYTE")
        refs.append((d, st, en, bm, ref))
        lines.append("bits\tbitcount\t" + d.hex() + "\t" + f"{st},{en},{bm}")
    out = tool.run(lines)
    mism = 0
    examples = []
    for (d, st, en, bm, ref), got in zip(refs, out):
        if got != "ok " + str(ref):
            mism += 1
            if len(examples) < 8:
                examples.append(f"{d.hex()} {st},{en},{bm} ref={ref} got={got}")
    for e in examples:
        print("  bits mismatch:", e)
    results.record("bits", "BITCOUNT", len(refs), mism)

    # BITPOS arities
    lines, refs = [], []
    for _ in range(1500):
        d = bytes(rng.randrange(256) for _ in range(rng.randint(0, 12)))
        bit = rng.choice([0, 1])
        bm = rng.choice([0, 1])
        kind = rng.randrange(4)
        if kind == 0:
            st = 0; en = -1; eg = 0; bmarg = 0; unit_arg = None
        elif kind == 1:
            st = rng.randint(-15, 20); en = -1; eg = 0; bmarg = 0; unit_arg = None
        elif kind == 2:
            st = rng.randint(-15, 20); en = rng.randint(-15, 20); eg = 1; bmarg = 0; unit_arg = None
        else:
            st = rng.randint(-15, 20); en = rng.randint(-15, 20); eg = 1; bmarg = bm
            unit_arg = "BIT" if bm else "BYTE"
        refargs = ["BITPOS", "k", str(bit)]
        if kind >= 1:
            refargs.append(str(st))
        if kind >= 2:
            refargs.append(str(en))
        if kind >= 3:
            refargs.append(unit_arg)
        r.cmd("DEL", "k")
        r.cmd("SET", "k", d)
        try:
            res = r.cmd(*refargs)
        except RedisError as e:
            res = "ERR:" + e.msg
        refs.append((d, bit, st, en, eg, bmarg, res, " ".join(refargs)))
        lines.append("bits\tbitpos\t" + d.hex() + "\t" + f"{bit},{st},{en},{eg},{bmarg}")
    out = tool.run(lines)
    mism = 0
    examples = []
    for (d, bit, st, en, eg, bmarg, res, cmd), got in zip(refs, out):
        if got != "ok " + str(res):
            mism += 1
            if len(examples) < 8:
                examples.append(f"{cmd} {d.hex()} ref={res} got={got}")
    for e in examples:
        print("  bits mismatch:", e)
    results.record("bits", "BITPOS", len(refs), mism)

    # BITOP including new Redis 8 operations
    ops = ["and", "or", "xor", "not", "diff", "diff1", "andor", "one"]
    lines, refs = [], []
    for _ in range(1000):
        op = rng.choice(ops)
        n = 1 if op == "not" else (rng.randint(2, 4) if op in ("diff", "diff1", "andor") else rng.randint(1, 4))
        srcs = []
        for j in range(n):
            ln = rng.choice([0, 0, 1, 2, 7, 8, 9, 15, 16, 17, 31])
            srcs.append(bytes(rng.randrange(256) for _ in range(ln)))
        keys = []
        for j, d in enumerate(srcs):
            k = "s%d" % j
            keys.append(k)
            r.cmd("DEL", k)
            if d != b"" or rng.random() < 0.5:
                r.cmd("SET", k, d)
        r.cmd("DEL", "dest")
        try:
            r.cmd("BITOP", op.upper(), "dest", *keys)
            refd = r.cmd("GET", "dest")
        except RedisError as e:
            refd = None
        refs.append((op, srcs, refd))
        tok = lambda d: d.hex() if d else "-"
        lines.append("bits\tbitop\t" + op + "\t" + ",".join(tok(d) for d in srcs))
    out = tool.run(lines)
    mism = 0
    examples = []
    for (op, srcs, ref), got in zip(refs, out):
        want = "ok " + (ref.hex() if ref is not None else "")
        if got != want:
            mism += 1
            if len(examples) < 8:
                examples.append(f"{op} {[d.hex() for d in srcs]} ref={ref.hex() if ref is not None else None} got={got[:60]}")
    for e in examples:
        print("  bits mismatch:", e)
    results.record("bits", "BITOP", len(refs), mism)

    # BITFIELD GET/SET/INCRBY and overflow policies
    lines, refs = [], []
    for _ in range(2500):
        signed = rng.choice([0, 1])
        width = rng.randint(1, 64 if signed else 63)
        off = rng.choice([0, 1, 3, 4, 7, 8, 15, 16, 31, 32, 40, 63, 64, 100, 127, 128, 200]) if rng.random() < .8 else rng.randint(0, 300)
        data = bytes(rng.randrange(256) for _ in range(rng.randint(0, 10)))
        kind = rng.choice(["get", "set", "incr"])
        if kind == "get":
            r.cmd("DEL", "k")
            r.cmd("SET", "k", data)
            try:
                res = r.cmd("BITFIELD", "k", "GET", ("i" if signed else "u") + str(width), str(off))[0]
            except RedisError as e:
                res = "ERR:" + e.msg
            refs.append(("get", data, signed, width, off, None, None, res, None))
            lines.append(f"bits\tbf_get\t{data.hex()}\t{off},{width},{signed}")
        else:
            ov = rng.choice(["WRAP", "SAT", "FAIL"])
            val = rng.choice([rng.randint(-2**63, 2**63 - 1), rng.randint(-300, 300),
                              rng.choice([-1, 0, 1, 2**63 - 1, -2**63])])
            r.cmd("DEL", "k")
            r.cmd("SET", "k", data)
            try:
                res = r.cmd("BITFIELD", "k", "OVERFLOW", ov,
                            "SET" if kind == "set" else "INCRBY",
                            ("i" if signed else "u") + str(width), str(off), str(val))[0]
                newd = r.cmd("GET", "k")
            except RedisError as e:
                res = "ERR:" + e.msg
                newd = b""
            refs.append((kind, data, signed, width, off, val, ov, res, newd if newd is not None else b""))
            lines.append(f"bits\tbf_{kind}\t{data.hex()}\t{off},{width},{signed},{val},{ov.lower()}")
    out = tool.run(lines)
    mism = 0
    examples = []
    for ref, got in zip(refs, out):
        kind, data, sgn, w, off, val, ov, res, newd = ref
        if newd is None:
            want = "ok " + (("nil" if res is None else str(res)) + (" " + newd.hex() if newd is not None else ""))
            if got != want:
                mism += 1
                if len(examples) < 8:
                    examples.append(f"{kind} data={data.hex()} i={sgn} w={w} off={off} val={val} ov={ov} ref={res} got={got[:60]}")
        elif kind == "get":
            want = "ok " + str(res)
            if got != want:
                mism += 1
                if len(examples) < 8:
                    examples.append(f"get data={data.hex()} i={sgn} w={w} off={off} ref={res} got={got[:60]}")
        else:
            if isinstance(res, str) and res.startswith("ERR:"):
                want = "err"
                g = got.split(" ", 1)[0]
                if g != "err":
                    mism += 1
                    if len(examples) < 8:
                        examples.append(f"{kind} ref={res} got={got[:60]}")
                continue
            want = "ok " + ("nil" if res is None else str(res)) + " " + newd.hex()
            if got != want:
                mism += 1
                if len(examples) < 8:
                    examples.append(f"{kind} data={data.hex()} i={sgn} w={w} off={off} val={val} ov={ov} ref={res},{newd.hex()} got={got[:70]}")
    for e in examples:
        print("  bits mismatch:", e)
    results.record("bits", "BITFIELD", len(refs), mism)


# ---------------------------------------------------------------------------
# lzf


def lzf_string_dump(comp, ulen):
    body = b"\x00\xc3" + rdb_len_enc(len(comp)) + rdb_len_enc(ulen) + comp
    return add_dump_footer(body)


def parse_lzf_string_dump(d):
    if len(d) < 11 or d[0] != 0:
        return None
    b = d[1]
    if (b >> 6) != 3 or (b & 0x3F) != 3:
        return None
    try:
        clen, pos = rdb_len_dec(d, 2)
        ulen, pos = rdb_len_dec(d, pos)
    except (ValueError, IndexError):
        return None
    if pos + clen + 10 != len(d):
        return None
    return d[pos:pos + clen], ulen


def lzf_compressible_bytes(rng):
    n = rng.randint(40, 400)
    kind = rng.randrange(3)
    if kind == 0:
        pat = bytes([rng.randrange(256)])
    elif kind == 1:
        pat = bytes(rng.randrange(256) for _ in range(rng.randint(1, 8)))
    else:
        pat = bytes(rng.choice(b"abcdefghij0123456789") for _ in range(rng.randint(2, 12)))
    data = (pat * ((n + len(pat) - 1) // len(pat)))[:n]
    if rng.random() < 0.25:
        prefix = bytes(rng.randrange(256) for _ in range(rng.randint(1, 8)))
        data = (prefix + data)[:n]
    return data


def diff_lzf(tool, r, results):
    r.cmd("FLUSHDB")
    rng = random.Random(31337)
    key = "lzfk"

    # 1. Our compressor -> reference LZF decompressor (through RESTORE).
    inputs = []
    for i in range(700):
        if i % 3 == 0:
            n = rng.randint(0, 120)
            inputs.append(bytes(rng.randrange(256) for _ in range(n)))
        else:
            inputs.append(lzf_compressible_bytes(rng))
    comps = tool.run(["lzf\tcompress\t" + d.hex() for d in inputs], batch=300)
    mism = 0
    examples = []
    for d, line in zip(inputs, comps):
        if not line.startswith("ok "):
            mism += 1
            if len(examples) < 8:
                examples.append(f"compress failed len={len(d)}: {line[:40]!r}")
            continue
        comp = bytes.fromhex(line[3:])
        payload = lzf_string_dump(comp, len(d))
        try:
            r.cmd("RESTORE", key, "0", payload, "REPLACE")
            got = r.cmd("GET", key)
            ok = got == d
        except RedisError as e:
            ok = False
            got = e.msg
        if not ok:
            mism += 1
            if len(examples) < 8:
                examples.append(f"RESTORE failed len={len(d)} comp={len(comp)}: {got if isinstance(got, str) else len(got)}")
    for e in examples:
        print("  lzf mismatch:", e)
    results.record("lzf", "compress -> reference RESTORE", len(inputs), mism)

    # 2. Reference LZF compressor (via DUMP) -> our decompressor.
    ref_cases = []
    attempts = 0
    while len(ref_cases) < 700 and attempts < 2000:
        attempts += 1
        data = lzf_compressible_bytes(rng)
        r.cmd("SET", key, data)
        dmp = r.cmd("DUMP", key)
        parsed = parse_lzf_string_dump(dmp)
        if parsed is None:
            continue
        comp, ulen = parsed
        if ulen != len(data):
            continue
        ref_cases.append((data, comp, ulen))
    lines = ["lzf\tdecompress\t" + comp.hex() + "\t" + str(ulen)
             for _data, comp, ulen in ref_cases]
    out = tool.run(lines, batch=300)
    mism = 0
    examples = []
    for (data, comp, ulen), got in zip(ref_cases, out):
        want = "ok " + data.hex()
        if got != want:
            mism += 1
            if len(examples) < 8:
                examples.append(f"ulen={ulen} clen={len(comp)} want_len={len(data)} got={got[:50]!r}")
    for e in examples:
        print("  lzf mismatch:", e)
    results.record("lzf", "reference DUMP LZF -> decompress", len(ref_cases), mism)

    # 3. Malformed compressed streams: same accept/reject and output as RESTORE.
    mal_cases = []
    for i in range(600):
        if i % 5 == 0:
            raw = bytes(rng.randrange(256) for _ in range(rng.randint(0, 20)))
        elif i % 5 == 1:
            raw = rng.choice([b"", b"\x00", b"\x00A", b"\x20", b"\x20\x00", b"\xe0\xff\x00",
                              b"\x01ab", b"\x00A\x20\x00", b"\x07abcdefg"])
        else:
            raw = bytes(rng.randrange(256) for _ in range(rng.randint(0, 40)))
        ulen = rng.choice([1, 1, 2, 3, 5, 10, 20, 50, 100, 200, rng.randint(1, 200)])
        mal_cases.append((raw, ulen))
    lines = ["lzf\tdecompress\t" + raw.hex() + "\t" + str(ulen) for raw, ulen in mal_cases]
    out = tool.run(lines, batch=300)
    mism = 0
    examples = []
    for (raw, ulen), got in zip(mal_cases, out):
        payload = lzf_string_dump(raw, ulen)
        try:
            r.cmd("RESTORE", key, "0", payload, "REPLACE")
            accepted = True
            ref_out = r.cmd("GET", key)
        except RedisError:
            accepted = False
            ref_out = None
        # The pure LZF helper returns however many bytes it produced; the RDB
        # loader requires that count to equal ulen exactly.
        tool_raw_ok = got.startswith("ok ")
        tool_out = bytes.fromhex(got[3:]) if tool_raw_ok else None
        tool_ok = tool_raw_ok and len(tool_out) == ulen
        if accepted != tool_ok:
            mism += 1
            if len(examples) < 8:
                examples.append(f"raw={raw.hex()} ulen={ulen}: ref_accept={accepted} tool={got[:30]!r}")
        elif accepted and tool_ok and ref_out != tool_out:
            mism += 1
            if len(examples) < 8:
                examples.append(f"raw={raw.hex()} ulen={ulen}: ref_out={ref_out!r} tool={got[:50]!r}")
    for e in examples:
        print("  lzf mismatch:", e)
    results.record("lzf", "malformed LZF vs RESTORE", len(mal_cases), mism)


# ---------------------------------------------------------------------------
# rdb value helpers


def rand_ascii(rng, nmin=1, nmax=12):
    chars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_.:"
    return "".join(rng.choice(chars) for _ in range(rng.randint(nmin, nmax))).encode()


def rand_val(rng):
    k = rng.randrange(4)
    if k == 0:
        return str(rng.randint(-10**6, 10**6)).encode()
    if k == 1:
        return rand_ascii(rng, 0, 16)
    if k == 2:
        return bytes(rng.randrange(256) for _ in range(rng.randint(0, 20)))
    return b"the quick brown fox " * rng.randint(1, 3)


def create_value(r, rng, key, kind, idx=0, allow_large=True):
    r.cmd("DEL", key)
    if kind == "string":
        if idx % 50 == 0 and allow_large:
            pat = rng.choice([b"a", b"abcde", b"hello world ", bytes(rng.randrange(256) for _ in range(rng.randint(1, 8)))])
            val = (pat * ((5000 + len(pat) - 1) // len(pat)))[:5000]
        elif rng.random() < 0.2:
            val = rng.choice([b"0", b"1", b"-1", b"127", b"-128", b"32767", b"-32768",
                              b"123456", b"-123456", b"2147483647", b"-2147483648", b"2147483648"])
        else:
            ln = rng.choice([0, 1, 2, 5, 20, 50, 100, 300])
            val = bytes(rng.randrange(256) for _ in range(ln))
        r.cmd("SET", key, val)
        return {"kind": "string"}

    if kind == "list":
        n = rng.randint(140, 200) if (allow_large and idx % 75 == 0) else rng.randint(1, 15)
        elems = [rand_val(rng) for _ in range(n)]
        r.cmd("RPUSH", key, *elems)
        return {"kind": "list"}

    if kind == "set":
        n = 150 if (allow_large and idx % 100 == 0) else rng.randint(1, 12)
        if rng.random() < 0.4:
            vals = rng.sample(range(-100000, 100000), n)
            elems = [str(v).encode() for v in vals]
        else:
            s = set()
            while len(s) < n:
                s.add(rand_ascii(rng, 1, 12))
            elems = list(s)
        r.cmd("SADD", key, *elems)
        return {"kind": "set"}

    if kind == "hash":
        n = rng.randint(1, 12)
        fields = [f"f{i}".encode() for i in range(n)]
        pairs = []
        for i in range(n):
            val = rand_val(rng)
            if allow_large and idx % 40 == 0 and i == 0:
                val = b"x" * 120
            pairs += [fields[i], val]
        r.cmd("HSET", key, *pairs)
        exp_fields = []
        if rng.random() < 0.5:
            k = rng.randint(1, min(n, 3))
            exp_fields = rng.sample(fields, k)
            ms = rng.randint(60000, 600000)
            r.cmd("HPEXPIRE", key, str(ms), "FIELDS", str(len(exp_fields)), *exp_fields)
        return {"kind": "hash", "fields": fields}

    if kind == "zset":
        n = 150 if (allow_large and idx % 80 == 0) else rng.randint(1, 12)
        members = [f"m{i}".encode() for i in range(n)]
        pairs = []
        for m in members:
            choice = rng.randrange(5)
            if choice == 0:
                sc = str(rng.randint(-100000, 100000))
            elif choice == 1:
                sc = repr(rng.uniform(-1e6, 1e6))
            elif choice == 2:
                sc = rng.choice(["0", "-0", "1.5", "-2.25", "1e20", "1e-20"])
            elif choice == 3:
                sc = str(rng.randint(-5, 5))
            else:
                sc = repr(rng.uniform(-1, 1))
            pairs += [sc, m]
        r.cmd("ZADD", key, *pairs)
        return {"kind": "zset"}

    if kind == "stream":
        n = rng.randint(105, 130) if (allow_large and idx % 50 == 0) else rng.randint(0, 8)
        if n == 0:
            if rng.random() < 0.5:
                r.cmd("XGROUP", "CREATE", key, "g", "0", "MKSTREAM")
            else:
                # create then delete all entries: an empty stream without groups
                r.cmd("XADD", key, "1-1", "f", "v")
                r.cmd("XDEL", key, "1-1")
            return {"kind": "stream"}
        idmp = rng.random() < 0.2
        ids = []
        for j in range(n):
            nf = rng.randint(1, 3)
            fv = []
            for q in range(nf):
                fv += [f"f{q}".encode(), rand_val(rng)]
            if idmp and not (allow_large and idx % 50 == 0):
                pid = f"p{rng.randrange(3)}".encode()
                iid = f"i{rng.randrange(4)}".encode()
                r.cmd("XADD", key, "IDMP", pid, iid, "*", *fv)
            else:
                sid = f"{1000 + j}-{rng.randrange(0, 5)}".encode()
                ids.append(sid)
                r.cmd("XADD", key, sid, *fv)
        if ids and rng.random() < 0.3:
            dels = rng.sample(ids, rng.randint(1, min(len(ids), 2)))
            r.cmd("XDEL", key, *dels)
        if not idmp:
            if rng.random() < 0.5:
                start = rng.choice(["0", "$"])
                r.cmd("XGROUP", "CREATE", key, "g", start)
                if rng.random() < 0.8:
                    try:
                        r.cmd("XREADGROUP", "GROUP", "g", rng.choice(["c0", "c1"]),
                              "COUNT", str(rng.randint(1, 3)), "STREAMS", key, ">")
                    except RedisError:
                        pass
                    if rng.random() < 0.4:
                        try:
                            r.cmd("XREADGROUP", "GROUP", "g", "c1", "COUNT",
                                  str(rng.randint(1, 2)), "STREAMS", key, ">")
                        except RedisError:
                            pass
        return {"kind": "stream"}
    raise ValueError(kind)


def _hash_pairs(flat):
    return sorted(zip(flat[0::2], flat[1::2]))


def _hash_expiries(conn, key, fields):
    out = []
    for f in sorted(fields):
        res = conn.cmd("HPEXPIRETIME", key, "FIELDS", "1", f)
        out.append((f, res[0] if isinstance(res, list) and res else res))
    return out


def compare_keys(c1, k1, c2, k2, info):
    kind = info["kind"]
    try:
        t1 = c1.cmd("TYPE", k1)
        t2 = c2.cmd("TYPE", k2)
        if isinstance(t1, bytes):
            t1 = t1.decode()
        if isinstance(t2, bytes):
            t2 = t2.decode()
        if t1 != t2:
            return False, f"type {t1} != {t2}"
        if kind == "string":
            a = c1.cmd("GET", k1)
            b = c2.cmd("GET", k2)
            return a == b, f"string len {None if a is None else len(a)} vs {None if b is None else len(b)}"
        if kind == "list":
            a = c1.cmd("LRANGE", k1, "0", "-1")
            b = c2.cmd("LRANGE", k2, "0", "-1")
            if a != b:
                return False, f"list len {len(a)} vs {len(b)}"
            return True, ""
        if kind == "set":
            a = sorted(c1.cmd("SMEMBERS", k1))
            b = sorted(c2.cmd("SMEMBERS", k2))
            if a != b:
                return False, f"set len {len(a)} vs {len(b)}"
            return True, ""
        if kind == "hash":
            a = _hash_pairs(c1.cmd("HGETALL", k1))
            b = _hash_pairs(c2.cmd("HGETALL", k2))
            if a != b:
                return False, f"hash pairs {len(a)} vs {len(b)}"
            ea = _hash_expiries(c1, k1, info["fields"])
            eb = _hash_expiries(c2, k2, info["fields"])
            if ea != eb:
                return False, "hash field expiry differs"
            return True, ""
        if kind == "zset":
            a = c1.cmd("ZRANGE", k1, "0", "-1", "WITHSCORES")
            b = c2.cmd("ZRANGE", k2, "0", "-1", "WITHSCORES")
            if a != b:
                return False, f"zset entries {len(a)} vs {len(b)}"
            return True, ""
        if kind == "stream":
            a = c1.cmd("XRANGE", k1, "-", "+")
            b = c2.cmd("XRANGE", k2, "-", "+")
            if a != b:
                return False, "stream XRANGE differs"
            a = c1.cmd("XINFO", "STREAM", k1, "FULL")
            b = c2.cmd("XINFO", "STREAM", k2, "FULL")
            if a != b:
                return False, "stream XINFO FULL differs"
            return True, ""
    except RedisError as e:
        return False, "redis error: " + e.msg
    return False, "unknown kind"


def wrap_dump_body(body):
    return wrap_dump_prefix(body)


def zl_entry(prevlen, val):
    if isinstance(val, int):
        if 0 <= val <= 12:
            enc = bytes([0xF1 + val])
        elif -128 <= val <= 127:
            enc = bytes([0xFE]) + struct.pack("<b", val)
        elif -32768 <= val <= 32767:
            enc = bytes([0xC0]) + struct.pack("<h", val)
        elif -(2**23) <= val < 2**23:
            enc = bytes([0xF0]) + int(val & 0xFFFFFF).to_bytes(3, "little")
        elif -(2**31) <= val < 2**31:
            enc = bytes([0xD0]) + struct.pack("<i", val)
        else:
            enc = bytes([0xE0]) + struct.pack("<q", val)
    else:
        b = bytes(val)
        n = len(b)
        if n <= 63:
            enc = bytes([n]) + b
        elif n <= 16383:
            enc = bytes([0x40 | (n >> 8), n & 0xFF]) + b
        else:
            enc = bytes([0x80]) + struct.pack(">I", n) + b
    if prevlen < 254:
        pl = bytes([prevlen])
    else:
        pl = b"\xfe" + struct.pack("<I", prevlen)
    return pl + enc


def make_ziplist(items):
    entries = []
    prevlen = 0
    for it in items:
        e = zl_entry(prevlen, it)
        entries.append(e)
        prevlen = len(e)
    total = 10 + sum(len(x) for x in entries) + 1
    zltail = 10 + sum(len(x) for x in entries[:-1]) if entries else 10
    zllen = len(items) if len(items) < 65535 else 65535
    return struct.pack("<IIH", total, zltail, zllen) + b"".join(entries) + b"\xff"


def build_zipmap(pairs):
    out = bytearray([len(pairs) if len(pairs) < 254 else 254])
    for k, v in pairs:
        n = len(k)
        if n < 254:
            out.append(n)
        else:
            out.append(254)
            out += struct.pack("<I", n)
        out += k
        n = len(v)
        if n < 254:
            out.append(n)
        else:
            out.append(254)
            out += struct.pack("<I", n)
        out.append(0)
        out += v
    out.append(255)
    return bytes(out)


def make_intset(enc, vals):
    body = struct.pack("<II", enc, len(vals))
    fmt = {2: "<h", 4: "<i", 8: "<q"}[enc]
    for v in vals:
        body += struct.pack(fmt, v)
    return body


def legacy_payload(rng, typ, idx):
    if typ == 1:
        items = [rand_val(rng) for _ in range(rng.randint(1, 5))]
        body = b"\x01" + rdb_len_enc(len(items)) + b"".join(rdb_rawstr(x) for x in items)
        kind = "list"
    elif typ == 2:
        items = list({rand_ascii(rng, 1, 8) for _ in range(rng.randint(1, 6))})
        body = b"\x02" + rdb_len_enc(len(items)) + b"".join(rdb_rawstr(x) for x in items)
        kind = "set"
    elif typ == 3:
        n = rng.randint(1, 5)
        body = bytearray(b"\x03" + rdb_len_enc(n))
        pairs = []
        for i in range(n):
            member = f"m{i}".encode()
            score = rng.choice([b"1.5", b"-2", b"0", b"1e2", b"3.25", b"-0.5"])
            pairs.append((member, score))
        pairs.sort(key=lambda p: (float(p[1]), p[0]))
        for member, score in pairs:
            body += rdb_rawstr(member)
            body += rdb_rawstr(score)
        body = bytes(body)
        kind = "zset"
    elif typ == 4:
        n = rng.randint(1, 6)
        pairs = [(f"f{i}".encode(), rand_val(rng)) for i in range(n)]
        body = b"\x04" + rdb_len_enc(n) + b"".join(rdb_rawstr(k) + rdb_rawstr(v) for k, v in pairs)
        kind = "hash"
    elif typ == 9:
        n = rng.randint(1, 6)
        pairs = [(rand_ascii(rng, 1, 6), rand_val(rng)) for _ in range(n)]
        pairs = list({k: v for k, v in pairs}.items())
        body = b"\x09" + rdb_rawstr(build_zipmap(pairs))
        kind = "hash"
    elif typ == 10:
        items = []
        for _ in range(rng.randint(1, 7)):
            if rng.random() < 0.5:
                items.append(rng.choice([0, 1, 12, 123, -1, -128, 300, -5000, 70000, -100000, 2**40]))
            else:
                items.append(rand_val(rng))
        if idx % 30 == 0:
            items.append(b"z" * 5000)
        body = b"\x0a" + rdb_rawstr(make_ziplist(items))
        kind = "list"
    elif typ == 11:
        enc = rng.choice([2, 4, 8])
        lo, hi = {2: (-32768, 32767), 4: (-2**31, 2**31 - 1), 8: (-2**63, 2**63 - 1)}[enc]
        vals = sorted(rng.sample(range(max(lo, -1000000), min(hi, 1000000) + 1), rng.randint(1, 8)))
        body = b"\x0b" + rdb_rawstr(make_intset(enc, vals))
        kind = "set"
    elif typ == 12:
        n = rng.randint(1, 5)
        pairs = []
        for i in range(n):
            member = f"m{i}".encode()
            score = rng.choice([b"1.5", b"-2", b"0", b"1e2", b"3.25", b"-0.5"])
            pairs.append((member, score))
        pairs.sort(key=lambda p: (float(p[1]), p[0]))
        items = []
        for member, score in pairs:
            items.append(member)
            items.append(score)
        body = b"\x0c" + rdb_rawstr(make_ziplist(items))
        kind = "zset"
    elif typ == 13:
        n = rng.randint(1, 6)
        items = []
        for i in range(n):
            items.append(f"f{i}".encode())
            items.append(rng.choice([rand_val(rng), rng.randint(-1000, 1000)]))
        body = b"\x0d" + rdb_rawstr(make_ziplist(items))
        kind = "hash"
    elif typ == 14:
        nodes = []
        for _ in range(rng.randint(1, 3)):
            its = [rand_val(rng) for _ in range(rng.randint(1, 4))]
            nodes.append(make_ziplist(its))
        body = b"\x0e" + rdb_len_enc(len(nodes)) + b"".join(rdb_rawstr(x) for x in nodes)
        kind = "list"
    else:
        raise ValueError(typ)
    return add_dump_footer(body), kind


def compare_legacy(c, k1, k2, kind):
    try:
        if kind == "list":
            return c.cmd("LRANGE", k1, "0", "-1") == c.cmd("LRANGE", k2, "0", "-1")
        if kind == "set":
            return sorted(c.cmd("SMEMBERS", k1)) == sorted(c.cmd("SMEMBERS", k2))
        if kind == "hash":
            return _hash_pairs(c.cmd("HGETALL", k1)) == _hash_pairs(c.cmd("HGETALL", k2))
        if kind == "zset":
            return c.cmd("ZRANGE", k1, "0", "-1", "WITHSCORES") == c.cmd("ZRANGE", k2, "0", "-1", "WITHSCORES")
    except RedisError:
        return False
    return False


def diff_rdb_values(tool, r, results):
    r.cmd("FLUSHALL")
    rng = random.Random(8080)
    kinds = ["string", "list", "set", "hash", "zset", "stream"]
    counts = {"string": 300, "list": 250, "set": 250, "hash": 300, "zset": 250, "stream": 150}
    entries = []
    idx = 0
    for kind in kinds:
        for j in range(counts[kind]):
            key = f"rv_{kind}_{j}"
            info = create_value(r, rng, key, kind, idx=idx)
            info["key"] = key
            entries.append(info)
            idx += 1
    lines = []
    dups = []
    for e in entries:
        d = r.cmd("DUMP", e["key"])
        dups.append(d)
        lines.append("rdb\troundtrip_dump\t" + d.hex())
    outs = tool.run(lines, batch=200)
    mism = 0
    examples = []
    for i, (e, d, out) in enumerate(zip(entries, dups, outs)):
        newkey = "rn_" + e["key"]
        if not out.startswith("ok "):
            mism += 1
            if len(examples) < 8:
                examples.append(f"{e['kind']} {e['key']} len={len(d)}: tool {out[:30]!r}")
            continue
        nd = bytes.fromhex(out[3:])
        r.cmd("DEL", newkey)
        try:
            r.cmd("RESTORE", newkey, "0", nd)
        except RedisError as ex:
            mism += 1
            if len(examples) < 8:
                examples.append(f"{e['kind']} {e['key']} RESTORE err: {ex.msg}")
            continue
        ok, detail = compare_keys(r, e["key"], r, newkey, e)
        if not ok:
            mism += 1
            if len(examples) < 8:
                examples.append(f"{e['kind']} {e['key']}: {detail}")
        r.cmd("DEL", newkey)
        r.cmd("DEL", e["key"])
    for ex in examples:
        print("  rdb mismatch:", ex)
    results.record("rdb", "random DUMP roundtrip", len(entries), mism)

    # Clearly malformed payloads that the reference RESTORE rejects. We avoid
    # mutating stream payloads because the reference server itself can crash
    # when reading certain malformed stream listpacks.
    base = []
    for i in range(24):
        k = f"mb{i}"
        r.cmd("DEL", k)
        kind = kinds[i % len(kinds)]
        if kind == "stream":
            r.cmd("XADD", k, "1-1", "f", "v")
        elif kind == "list":
            r.cmd("RPUSH", k, rand_val(rng), rand_val(rng))
        elif kind == "set":
            r.cmd("SADD", k, rand_ascii(rng, 1, 6), rand_ascii(rng, 1, 6))
        elif kind == "hash":
            r.cmd("HSET", k, "a", rand_val(rng), "b", rand_val(rng))
        elif kind == "zset":
            r.cmd("ZADD", k, "1.5", "a", "-2", "b")
        else:
            r.cmd("SET", k, bytes(rng.randrange(256) for _ in range(rng.randint(0, 50))))
        base.append(r.cmd("DUMP", k))
        r.cmd("DEL", k)
    base = [d for d in base if d[0] != 27]
    payloads = []
    # bad checksum: corrupt any byte without fixing the footer
    for _ in range(250):
        d = bytearray(rng.choice(base))
        i = rng.randrange(len(d))
        d[i] ^= 1 << rng.randrange(8)
        payloads.append(bytes(d))
    # bad RDB version with a valid checksum
    for _ in range(100):
        d = rng.choice(base)
        ver = rng.choice([18, 19, 20, 100, 65535])
        payloads.append(wrap_dump_prefix(d[:-10], version=ver))
    # unknown RDB object types
    for _ in range(150):
        typ = rng.randint(28, 63)
        body = bytes([typ]) + bytes(rng.randrange(256) for _ in range(rng.randint(0, 30)))
        payloads.append(wrap_dump_prefix(body))
    # impossible lengths: body ends before the declared string/count
    overs = [
        b"\x00\x80\x00\x00\x10\x00",
        b"\x00\x81\xff\xff\xff\xff\xff\xff\xff\xff",
        b"\x01\x43\xe8",
        b"\x02\x43\xe8",
        b"\x04\x43\xe8",
        b"\x05\x43\xe8",
        b"\x10\x80\x00\x00\x10\x00",
        b"\x11\x80\x00\x00\x10\x00",
        b"\x12\x43\xe8",
        b"\x14\x80\x00\x00\x10\x00",
    ]
    for _ in range(100):
        body = rng.choice(overs)
        if len(body) > 2 and body[1] == 0x43 and rng.random() < 0.5:
            n = rng.choice([50, 200, 500])
            body = bytes([body[0], 0x40 | (n >> 8), n & 0xFF])
        payloads.append(wrap_dump_prefix(body))
    # truncations of valid payloads
    for _ in range(100):
        d = rng.choice(base)
        payloads.append(d[:rng.randrange(0, len(d) - 9)])
    outs = tool.run(["rdb\troundtrip_dump\t" + p.hex() for p in payloads], batch=200)
    mism = 0
    examples = []
    mal = "mal"
    for idx, (p, out) in enumerate(zip(payloads, outs)):
        try:
            r.cmd("RESTORE", mal, "0", p, "REPLACE")
            ref_ok = True
        except RedisError:
            ref_ok = False
        tool_ok = out.startswith("ok ")
        if ref_ok or tool_ok:
            mism += 1
            if len(examples) < 8:
                examples.append(f"case {idx} payload={p.hex()} ref_ok={ref_ok} tool={out[:40]!r}")
    for ex in examples:
        print("  rdb mismatch:", ex)
    results.record("rdb", "malformed DUMP rejection", len(payloads), mism)


def diff_rdb_legacy(tool, r, results):
    r.cmd("FLUSHALL")
    rng = random.Random(9090)
    types = [1, 2, 3, 4, 9, 10, 11, 12, 13, 14]
    cases = []
    for i in range(120):
        typ = types[i % len(types)]
        payload, kind = legacy_payload(rng, typ, i)
        cases.append((typ, payload, kind))
    outs = tool.run(["rdb\troundtrip_dump\t" + p.hex() for _tp, p, _k in cases], batch=100)
    mism = 0
    examples = []
    for i, ((typ, payload, kind), out) in enumerate(zip(cases, outs)):
        try:
            r.cmd("RESTORE", "l1", "0", payload, "REPLACE")
        except RedisError as ex:
            mism += 1
            if len(examples) < 8:
                examples.append(f"type {typ} original rejected: {ex.msg}")
            continue
        if not out.startswith("ok "):
            mism += 1
            if len(examples) < 8:
                examples.append(f"type {typ} tool {out[:30]!r}")
            continue
        nd = bytes.fromhex(out[3:])
        try:
            r.cmd("RESTORE", "l2", "0", nd, "REPLACE")
        except RedisError as ex:
            mism += 1
            if len(examples) < 8:
                examples.append(f"type {typ} re-encoded rejected: {ex.msg}")
            continue
        if not compare_legacy(r, "l1", "l2", kind):
            mism += 1
            if len(examples) < 8:
                examples.append(f"type {typ} readback differs")
    for ex in examples:
        print("  rdb mismatch:", ex)
    results.record("rdb", "legacy encodings", len(cases), mism)


def diff_rdb_file(tool, servers, main_r, main_dir, results):
    rng = random.Random(7070)
    kinds = ["string", "list", "set", "hash", "zset", "stream"]
    for rnd in range(2):
        main_r.cmd("FLUSHALL")
        main_r.cmd("SELECT", "0")
        dbs = [0, 2, 7] if rnd == 0 else [1, 5, 9]
        entries = []
        for i in range(300):
            db = rng.choice(dbs)
            main_r.cmd("SELECT", str(db))
            key = f"rf{rnd}_{i}"
            kind = kinds[i % len(kinds)]
            info = create_value(main_r, rng, key, kind, idx=i, allow_large=False)
            exp = None
            if rng.random() < 0.35:
                exp = int(time.time() * 1000) + rng.randint(600000, 3600000)
                main_r.cmd("PEXPIREAT", key, str(exp))
            entries.append({"db": db, "key": key, "info": info, "expire": exp})
        main_r.cmd("SELECT", "0")
        main_r.cmd("SAVE")
        data = (Path(main_dir) / "dump.rdb").read_bytes()
        out = tool.run(["rdb\troundtrip_rdb\t" + data.hex()])
        mism = 0
        examples = []
        if not out[0].startswith("ok "):
            mism = len(entries)
            examples.append(f"tool rejected rdb: {out[0][:60]}")
        else:
            newdata = bytes.fromhex(out[0][3:])
            loaddir = Path(servers.tmpdir) / f"rdb-load-{rnd}"
            if loaddir.exists():
                shutil.rmtree(loaddir)
            loaddir.mkdir(parents=True)
            (loaddir / "dump.rdb").write_bytes(newdata)
            port, _d, proc = servers.start(dbfile="dump.rdb", directory=loaddir)
            lr = Redis(port)
            try:
                for e in entries:
                    try:
                        main_r.cmd("SELECT", str(e["db"]))
                        lr.cmd("SELECT", str(e["db"]))
                        ok, detail = compare_keys(main_r, e["key"], lr, e["key"], e["info"])
                        if not ok:
                            mism += 1
                            if len(examples) < 8:
                                examples.append(f"{e['key']}: {detail}")
                            continue
                        ep1 = main_r.cmd("PEXPIRETIME", e["key"])
                        ep2 = lr.cmd("PEXPIRETIME", e["key"])
                        if ep1 != ep2:
                            mism += 1
                            if len(examples) < 8:
                                examples.append(f"{e['key']}: expire {ep1} != {ep2}")
                    except RedisError as ex:
                        mism += 1
                        if len(examples) < 8:
                            examples.append(f"{e['key']}: redis error {ex.msg}")
            finally:
                lr.close()
                servers.stop(proc)
                shutil.rmtree(loaddir, ignore_errors=True)
                main_r.cmd("SELECT", "0")
        for ex in examples:
            print("  rdb mismatch:", ex)
        results.record("rdb", f"rdb file roundtrip {rnd}", len(entries), mism)


# ---------------------------------------------------------------------------
# main


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--redis-server", default=None,
                    help="redis-server binary (default: REDIS_SERVER/REDIS8/PATH)")
    ap.add_argument("--blood", default=None, help="blood compiler (default: BLOOD/PATH)")
    ap.add_argument("--tool", default=None, help="prebuilt codecs tool (skips the blood build)")
    ap.add_argument("--seed", type=int, default=0, help="reserved; suites use fixed seeds")
    ap.add_argument("--only", default=None, help="comma list: num,glob,crc,hll,geo,bits,lzf,rdb_values,rdb_legacy,rdb_file")
    args = ap.parse_args()
    _ = args.seed

    redis_server = args.redis_server or find_program("redis-server", ("REDIS_SERVER", "REDIS8"))
    blood = args.blood or find_program("blood", ("BLOOD",))
    tmpdir = tempfile.mkdtemp(prefix="pulse-codec-diff.")
    servers = ServerManager(redis_server, tmpdir)
    results = Results()
    rc = 1
    try:
        if args.tool:
            tool_path = args.tool
        else:
            tool_path = build_tool(blood, tmpdir)
        tool = Tool(tool_path)
        port, main_dir, main_proc = servers.start()
        r = Redis(port)
        only = set(args.only.split(",")) if args.only else None
        def want(name):
            return only is None or name in only or (name.startswith("rdb_") and "rdb" in only)
        try:
            if want("num"):
                diff_num(tool, r, results)
            if want("glob"):
                diff_glob(tool, r, results)
            if want("crc"):
                diff_crc(tool, servers, r, results)
            if want("hll"):
                diff_hll(tool, r, results)
            if want("geo"):
                diff_geo(tool, r, results)
            if want("bits"):
                diff_bits(tool, r, results)
            if want("lzf"):
                diff_lzf(tool, r, results)
            if want("rdb_values"):
                diff_rdb_values(tool, r, results)
            if want("rdb_legacy"):
                diff_rdb_legacy(tool, r, results)
            if want("rdb_file"):
                diff_rdb_file(tool, servers, r, main_dir, results)
        finally:
            try:
                r.close()
            except Exception:
                pass
            servers.stop(main_proc)
        mism = results.summary()
        rc = 1 if mism else 0
    finally:
        servers.close()
        shutil.rmtree(tmpdir, ignore_errors=True)
    if rc:
        print("FAIL: differential mismatches found", file=sys.stderr)
    return rc


if __name__ == "__main__":
    sys.exit(main())
