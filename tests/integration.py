#!/usr/bin/env python3
"""Pulse integration tests.

Run against the real redis-server to prove the suite:
    python3 tests/integration.py --reference
Run against a Pulse binary:
    python3 tests/integration.py --pulse ./pulse
"""

import fcntl
import argparse
import concurrent.futures
import math
import multiprocessing.connection
import os
import random
import re
import resource
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time

REDIS_SERVER = None
REDIS_CLI = None
PULSE_BIN = None
# "io_uring" or "epoll": what Pulse must use. None lets it choose.
NETWORK = None
EXCLUDED_PORTS = set(range(6379, 6391))
# Which of how many tests at once this is. Each picks other ports. Linux gives out odd ones, so halve them first.
PORT_SHARE = (0, 1)
MAX_REQUEST = 64 * 1024 * 1024
MAX_ARGS = 1024 * 1024
RSS_MARGIN = 24 * 1024 * 1024


# ---------------------------------------------------------------------------
# Test registry and checks


class Test:
    def __init__(self, name, fn, checks, pulse_only, timeout, alone):
        self.name = name
        self.fn = fn
        self.checks = tuple(checks)
        self.pulse_only = pulse_only
        self.timeout = timeout
        self.alone = alone


TESTS = []


def test(name, checks, pulse_only=False, timeout=60, alone=False):
    """`alone` is for a test that fails when something takes too long: no other test runs next to it."""
    def deco(fn):
        TESTS.append(Test(name, fn, checks, pulse_only, timeout, alone))
        return fn
    return deco


class Ctx:
    def __init__(self, tmpdir, required_checks):
        self.tmpdir = tmpdir
        self.required = set(required_checks)
        self.marked = set()
        self.servers = []

    def check(self, name, cond, detail=""):
        if name not in self.required:
            raise AssertionError(f"undeclared check {name!r}")
        self.marked.add(name)
        if not cond:
            raise AssertionError(f"{name}: {detail}" if detail else name)

    def missing_checks(self):
        return sorted(self.required - self.marked)

    def start_redis(self, extra_args=None):
        port = free_port()
        d = os.path.join(self.tmpdir, f"redis-{port}")
        os.makedirs(d, exist_ok=True)
        srv = ServerProc("redis", port, d, extra_args=extra_args)
        self.servers.append(srv)
        srv.start()
        return srv

    def start_pulse(self, aof=None, port=None, extra_args=None):
        if PULSE_BIN is None:
            raise AssertionError("pulse binary is not configured")
        if port is None:
            port = free_port()
        d = os.path.join(self.tmpdir, f"pulse-{port}-{len(self.servers)}")
        os.makedirs(d, exist_ok=True)
        srv = ServerProc("pulse", port, d, aof=aof, extra_args=extra_args)
        self.servers.append(srv)
        srv.start()
        return srv

    def start_target(self, extra_args=None):
        if PULSE_BIN is not None:
            return self.start_pulse(extra_args=extra_args)
        return self.start_redis(extra_args)

    def conn(self, srv, timeout=5.0):
        return Conn(srv.host, srv.port, timeout=timeout)


# ---------------------------------------------------------------------------
# Process and socket helpers


_PROCESS_LOCK = threading.Lock()
ACTIVE_SERVERS = []


def register_server(srv):
    with _PROCESS_LOCK:
        ACTIVE_SERVERS.append(srv)


def unregister_server(srv):
    with _PROCESS_LOCK:
        if srv in ACTIVE_SERVERS:
            ACTIVE_SERVERS.remove(srv)


def free_port():
    for _ in range(200):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        finally:
            s.close()
        if port not in EXCLUDED_PORTS and port // 2 % PORT_SHARE[1] == PORT_SHARE[0]:
            return port
    raise RuntimeError("could not find a free port")


def make_listener():
    for _ in range(200):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        except OSError:
            s.close()
            raise
        if port not in EXCLUDED_PORTS and port // 2 % PORT_SHARE[1] == PORT_SHARE[0]:
            s.settimeout(1.0)
            s.listen(8)
            return s, port
        s.close()
    raise RuntimeError("could not find a free port")


def raw_ping(host, port, timeout=0.3):
    s = None
    try:
        s = socket.create_connection((host, port), timeout=timeout)
        s.settimeout(timeout)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        s.sendall(b"*1\r\n$4\r\nPING\r\n")
        data = s.recv(64)
        return data.startswith(b"+PONG")
    except OSError:
        return False
    finally:
        if s is not None:
            try:
                s.close()
            except OSError:
                pass


class ServerProc:
    def __init__(self, kind, port, tmpdir, aof=None, extra_args=None):
        self.kind = kind
        self.host = "127.0.0.1"
        self.port = port
        self.tmpdir = tmpdir
        self.aof = aof
        self.extra_args = list(extra_args or [])
        self.outpath = os.path.join(tmpdir, "server.out")
        self.errpath = os.path.join(tmpdir, "server.err")
        self.outfh = None
        self.errfh = None
        self.proc = None
        self.ready_line = None
        self.ready_port = None
        self.rc = None
        self._finished = False

    def cmd(self):
        if self.kind == "redis":
            return [
                REDIS_SERVER,
                "--bind", "127.0.0.1",
                "--port", str(self.port),
                "--save", "",
                "--appendonly", "no",
                "--dir", self.tmpdir,
                "--loglevel", "warning",
            ] + self.extra_args
        args = [
            PULSE_BIN,
            "--host", self.host,
            "--port", str(self.port),
        ]
        if self.aof is not None:
            args += ["--aof", self.aof]
        if NETWORK == "epoll":
            args.append("--epoll")
        args += self.extra_args
        return args

    def _read_text(self, path):
        try:
            with open(path, "rb") as f:
                return f.read().decode("utf-8", "replace")
        except OSError:
            return ""

    def log_text(self):
        return self._read_text(self.outpath) + self._read_text(self.errpath)

    def stdout_text(self):
        return self._read_text(self.outpath)

    def stderr_text(self):
        return self._read_text(self.errpath)

    def start(self):
        self.outfh = open(self.outpath, "wb")
        self.errfh = open(self.errpath, "wb")
        self.proc = subprocess.Popen(
            self.cmd(),
            stdout=self.outfh,
            stderr=self.errfh,
            stdin=subprocess.DEVNULL,
            cwd=self.tmpdir,
            close_fds=True,
        )
        register_server(self)
        deadline = time.monotonic() + 10.0
        try:
            if self.kind == "redis":
                while time.monotonic() < deadline:
                    if self.proc.poll() is not None:
                        raise RuntimeError(
                            f"redis-server exited {self.proc.returncode}: {self.log_text()[-2000:]}"
                        )
                    if raw_ping(self.host, self.port):
                        return
                    time.sleep(0.02)
                raise RuntimeError(f"redis-server did not become ready: {self.log_text()[-2000:]}")
            else:
                pattern = re.compile(r"pulse: ready on 127\.0\.0\.1:(\d+)")
                while time.monotonic() < deadline:
                    if self.proc.poll() is not None:
                        raise RuntimeError(
                            f"pulse exited {self.proc.returncode}: {self.log_text()[-2000:]}"
                        )
                    m = pattern.search(self.stderr_text())
                    if m:
                        if NETWORK and f"pulse: using {NETWORK}\n" not in self.stderr_text():
                            raise RuntimeError(f"pulse is not using {NETWORK}: {self.stderr_text()}")
                        self.ready_line = m.group(0)
                        self.ready_port = int(m.group(1))
                        if self.port == 0:
                            self.port = self.ready_port
                        if self.ready_port != self.port:
                            raise RuntimeError(
                                f"pulse ready line port {self.ready_port} does not match {self.port}"
                            )
                        return
                    time.sleep(0.02)
                raise RuntimeError(f"pulse did not become ready: {self.log_text()[-2000:]}")
        except BaseException:
            self.kill_now()
            raise

    def _finish(self):
        if self._finished:
            return
        self._finished = True
        unregister_server(self)
        for fh in (self.outfh, self.errfh):
            if fh is not None:
                try:
                    fh.close()
                except OSError:
                    pass
        self.outfh = None
        self.errfh = None

    def stop(self, timeout=3.0):
        if self.proc is not None and self.proc.poll() is None:
            try:
                self.proc.terminate()
            except ProcessLookupError:
                pass
            try:
                self.proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                try:
                    self.proc.kill()
                except ProcessLookupError:
                    pass
                try:
                    self.proc.wait(timeout=2.0)
                except subprocess.TimeoutExpired:
                    pass
        if self.proc is not None:
            self.rc = self.proc.poll()
        self._finish()

    def kill_now(self):
        if self.proc is not None and self.proc.poll() is None:
            try:
                self.proc.kill()
            except ProcessLookupError:
                pass
            try:
                self.proc.wait(timeout=2.0)
            except subprocess.TimeoutExpired:
                pass
        if self.proc is not None:
            self.rc = self.proc.poll()
        self._finish()

    def signal_and_wait(self, sig, timeout):
        if self.proc is None or self.proc.poll() is not None:
            raise AssertionError("server is not running")
        t0 = time.monotonic()
        os.kill(self.proc.pid, sig)
        try:
            rc = self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.kill_now()
            raise AssertionError(f"server did not exit within {timeout}s after {sig.name}")
        elapsed = time.monotonic() - t0
        self.rc = rc
        self._finish()
        return rc, elapsed


def cleanup_servers():
    with _PROCESS_LOCK:
        servers = list(ACTIVE_SERVERS)
    for srv in servers:
        try:
            srv.kill_now()
        except Exception:
            pass


class ConnClosed(Exception):
    pass


class Conn:
    def __init__(self, host, port, timeout=5.0, sock=None):
        if sock is None:
            self.sock = socket.create_connection((host, port), timeout=timeout)
        else:
            self.sock = sock
        self.sock.settimeout(timeout)
        try:
            self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        self.buf = bytearray()
        self.eof = False
        self.closed = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    def close(self):
        if not self.closed:
            self.closed = True
            try:
                self.sock.close()
            except OSError:
                pass

    def settimeout(self, timeout):
        self.sock.settimeout(timeout)

    def send(self, data):
        self.sock.sendall(data)

    def _recv(self):
        try:
            chunk = self.sock.recv(65536)
        except socket.timeout:
            raise TimeoutError("timed out reading from server")
        except ConnectionResetError:
            self.eof = True
            return False
        if not chunk:
            self.eof = True
            return False
        self.buf.extend(chunk)
        return True

    def read_exact(self, n):
        while len(self.buf) < n:
            if not self._recv():
                raise ConnClosed("connection closed before reply was complete")
        data = bytes(self.buf[:n])
        del self.buf[:n]
        return data

    def _read_line(self, raw):
        while True:
            idx = self.buf.find(b"\r\n")
            if idx != -1:
                line = bytes(self.buf[:idx])
                del self.buf[:idx + 2]
                raw.extend(line + b"\r\n")
                return line
            if not self._recv():
                raise ConnClosed("connection closed inside reply line")

    def read_reply_raw(self):
        raw = bytearray()
        try:
            first = self.read_exact(1)
        except ConnClosed:
            raise ConnClosed("connection closed before reply")
        raw.extend(first)
        if first in (b"+", b"-", b":"):
            line = self._read_line(raw)
            return bytes(raw), (first, line)
        if first == b"$":
            line = self._read_line(raw)
            try:
                n = int(line)
            except ValueError:
                raise AssertionError(f"bad bulk length in reply: {line!r}")
            if n == -1:
                return bytes(raw), (b"$", None)
            if n < -1:
                raise AssertionError(f"bad bulk length in reply: {n}")
            data = self.read_exact(n + 2)
            raw.extend(data)
            if data[-2:] != b"\r\n":
                raise AssertionError("bad bulk terminator in reply")
            return bytes(raw), (b"$", data[:-2])
        if first == b"*":
            line = self._read_line(raw)
            try:
                n = int(line)
            except ValueError:
                raise AssertionError(f"bad array length in reply: {line!r}")
            if n == -1:
                return bytes(raw), (b"*", None)
            if n < 0:
                raise AssertionError(f"bad array length in reply: {n}")
            items = []
            for _ in range(n):
                subraw, subval = self.read_reply_raw()
                raw.extend(subraw)
                items.append(subval)
            return bytes(raw), (b"*", items)
        if first in (b">", b"~", b"%"):
            items = []
            for _ in range(int(self._read_line(raw)) * (2 if first == b"%" else 1)):
                subraw, subval = self.read_reply_raw()
                raw.extend(subraw)
                items.append(subval)
            return bytes(raw), (first, items)
        if first == b"_":
            self._read_line(raw)
            return bytes(raw), (first, None)
        raise AssertionError(f"unexpected reply type byte {first!r}")

    def command(self, *args):
        self.send(resp(*args))
        return self.read_reply_raw()

    def expect_closed(self, timeout=2.0):
        if self.buf:
            return False
        old = self.sock.gettimeout()
        self.sock.settimeout(timeout)
        try:
            data = self.sock.recv(1)
        except socket.timeout:
            return False
        except (ConnectionResetError, OSError):
            return True
        finally:
            try:
                self.sock.settimeout(old)
            except OSError:
                pass
        return data == b""


def resp(*args):
    parts = [b"*%d\r\n" % len(args)]
    for a in args:
        if isinstance(a, str):
            a = a.encode()
        elif isinstance(a, int):
            a = str(a).encode()
        elif not isinstance(a, (bytes, bytearray)):
            a = str(a).encode()
        a = bytes(a)
        parts.append(b"$%d\r\n" % len(a))
        parts.append(a)
        parts.append(b"\r\n")
    return b"".join(parts)


def reply_bulk(data):
    return b"$%d\r\n" % len(data) + data + b"\r\n"


def reply_int(n):
    return b":%d\r\n" % n


def parse_int_reply(raw):
    m = re.fullmatch(rb":(-?\d+)\r\n", raw)
    if not m:
        raise AssertionError(f"not an integer reply: {raw!r}")
    return int(m.group(1))


def hash_set(val):
    kind, items = val
    if kind != b"*" or items is None:
        raise AssertionError("reply is not an array")
    if len(items) % 2 != 0:
        raise AssertionError("hash reply has odd number of items")
    out = set()
    for i in range(0, len(items), 2):
        kk, kv = items[i]
        vk, vv = items[i + 1]
        if kk != b"$" or vk != b"$" or kv is None or vv is None:
            raise AssertionError("hash reply contains non-bulk item")
        out.add((kv, vv))
    return out


def arg_name(args):
    a = args[0]
    if isinstance(a, str):
        a = a.encode()
    elif isinstance(a, int):
        a = str(a).encode()
    return bytes(a)


class Differ:
    def __init__(self, target, reference):
        self.target = target
        self.reference = reference
        self.a = Conn(target.host, target.port, timeout=8.0)
        self.b = Conn(reference.host, reference.port, timeout=8.0)

    def close(self):
        self.a.close()
        self.b.close()

    def reconnect(self):
        self.a.close()
        self.b.close()
        self.a = Conn(self.target.host, self.target.port, timeout=8.0)
        self.b = Conn(self.reference.host, self.reference.port, timeout=8.0)

    def compare_raw(self, req, label, hgetall=False):
        self.a.send(req)
        self.b.send(req)
        ra, va = self.a.read_reply_raw()
        rb, vb = self.b.read_reply_raw()
        same = False
        if hgetall and ra.startswith(b"*") and rb.startswith(b"*"):
            try:
                same = hash_set(va) == hash_set(vb)
            except AssertionError:
                same = False
        else:
            same = ra == rb
        if not same:
            raise AssertionError(
                f"differential mismatch for {label}: req={req[:240]!r} "
                f"target={ra[:400]!r} reference={rb[:400]!r}"
            )

    def compare_args(self, args, label=None):
        req = resp(*args)
        name = label or repr(args)
        if len(name) > 240:
            name = name[:240]
        hgetall = arg_name(args).lower() == b"hgetall"
        self.compare_raw(req, name, hgetall=hgetall)


def run_items(ctx, differ, items):
    for check_name, args, mark in items:
        differ.compare_args(args)
        if mark:
            ctx.check(check_name, True)


def expect_raw(conn, args, expected, what=""):
    raw, _ = conn.command(*args)
    if raw != expected:
        raise AssertionError(f"{what or args!r}: expected {expected!r}, got {raw!r}")
    return raw


def ping_ok(host, port, timeout=3.0):
    try:
        with Conn(host, port, timeout=timeout) as c:
            raw, _ = c.command("PING")
            return raw == b"+PONG\r\n"
    except Exception:
        return False


def read_rss_bytes(pid):
    with open(f"/proc/{pid}/status", "r", encoding="ascii") as f:
        for line in f:
            if line.startswith("VmRSS:"):
                parts = line.split()
                return int(parts[1]) * 1024
    raise AssertionError(f"no VmRSS for pid {pid}")


# ---------------------------------------------------------------------------
# Differential tests


@test(
    "differential_commands",
    checks=(
        "success", "missing", "wrongtype", "arity", "bad_option", "integers",
        "lrange", "case", "unknown", "binary", "empty", "hgetall",
        "set_options", "expire_options", "quit",
    ),
    timeout=90,
)
def differential_commands(ctx):
    target = ctx.start_target()
    ref = ctx.start_redis()
    differ = Differ(target, ref)
    try:
        items = []

        def add(check, *args):
            items.append((check, args, True))

        def setup(*args):
            items.append(("", args, False))

        # Success and basic state-changing commands.
        add("success", "FLUSHDB")
        add("success", "PING")
        add("success", "PING", "hello")
        add("success", "ECHO", "hello")
        add("success", "ECHO", "")
        add("success", "SET", "sk", "sv")
        add("success", "GET", "sk")
        add("success", "INCR", "inc")
        add("success", "INCR", "inc")
        add("success", "DECR", "inc")
        add("success", "DECR", "dec")
        add("success", "EXISTS", "sk", "inc", "dec")
        add("success", "EXISTS", "sk", "sk")
        add("success", "DEL", "dec")
        add("success", "DEL", "missingkey")
        add("success", "SET", "setex", "v", "EX", "100000")
        add("success", "GET", "setex")
        add("success", "EXPIRE", "setex", "1000000")
        add("success", "TTL", "setex")
        add("success", "PERSIST", "setex")
        add("success", "TTL", "setex")
        add("success", "DBSIZE")
        add("success", "LPUSH", "l1", "a", "b", "c")
        add("success", "RPUSH", "l1", "d", "e")
        add("success", "LPOP", "l1")
        add("success", "RPOP", "l1")
        add("success", "LPOP", "l1", "2")
        add("success", "RPOP", "l1", "2")
        add("success", "LRANGE", "l1", "0", "-1")
        add("success", "LPOP", "l1", "0")
        add("success", "RPOP", "l1", "0")
        add("success", "HSET", "h1", "f1", "v1", "f2", "v2")
        add("success", "HGET", "h1", "f1")
        add("success", "HSET", "h1", "f1", "new")
        add("success", "HDEL", "h1", "f2")
        add("success", "HSET", "h1", "f3", "v3")
        add("success", "FLUSHDB", "ASYNC")
        add("success", "SET", "a", "1")
        add("success", "FLUSHDB", "SYNC")

        # Missing keys.
        add("missing", "GET", "nokey")
        add("missing", "EXISTS", "nokey")
        add("missing", "TTL", "nokey")
        add("missing", "PERSIST", "nokey")
        add("missing", "DEL", "nokey")
        add("missing", "EXPIRE", "nokey", "10")
        add("missing", "LPOP", "nolist")
        add("missing", "RPOP", "nolist")
        add("missing", "LPOP", "nolist", "2")
        add("missing", "RPOP", "nolist", "2")
        add("missing", "LPOP", "nolist", "0")
        add("missing", "RPOP", "nolist", "0")
        add("missing", "LRANGE", "nolist", "0", "-1")
        add("missing", "HGET", "nohash", "f")
        add("missing", "HDEL", "nohash", "f")
        add("missing", "HGETALL", "nohash")
        add("missing", "DECR", "missingdec")

        # Wrong type.
        add("wrongtype", "FLUSHDB")
        setup("SET", "wt_str", "x")
        setup("LPUSH", "wt_list", "a")
        setup("HSET", "wt_hash", "f", "v")
        add("wrongtype", "LPUSH", "wt_str", "a")
        add("wrongtype", "RPUSH", "wt_str", "a")
        add("wrongtype", "LPOP", "wt_str")
        add("wrongtype", "RPOP", "wt_str")
        add("wrongtype", "LPOP", "wt_str", "1")
        add("wrongtype", "LRANGE", "wt_str", "0", "-1")
        add("wrongtype", "HSET", "wt_str", "f", "v")
        add("wrongtype", "HGET", "wt_str", "f")
        add("wrongtype", "HDEL", "wt_str", "f")
        add("wrongtype", "HGETALL", "wt_str")
        add("wrongtype", "GET", "wt_list")
        add("wrongtype", "INCR", "wt_list")
        add("wrongtype", "INCR", "wt_hash")
        add("wrongtype", "DECR", "wt_list")
        add("wrongtype", "HSET", "wt_list", "f", "v")
        add("wrongtype", "HGET", "wt_list", "f")
        add("wrongtype", "HDEL", "wt_list", "f")
        add("wrongtype", "HGETALL", "wt_list")
        add("wrongtype", "LPUSH", "wt_hash", "x")
        add("wrongtype", "RPUSH", "wt_hash", "x")
        add("wrongtype", "LPOP", "wt_hash")
        add("wrongtype", "RPOP", "wt_hash")
        add("wrongtype", "LRANGE", "wt_hash", "0", "-1")
        add("wrongtype", "INCR", "wt_str")
        add("wrongtype", "DECR", "wt_str")

        # Wrong arity.
        add("arity", "GET")
        add("arity", "GET", "a", "b")
        add("arity", "SET")
        add("arity", "SET", "a")
        add("arity", "SET", "a", "b", "c", "d", "e")
        add("arity", "ECHO")
        add("arity", "ECHO", "a", "b")
        add("arity", "PING", "a", "b")
        add("arity", "INCR")
        add("arity", "INCR", "a", "b")
        add("arity", "DECR")
        add("arity", "DECR", "a", "b")
        add("arity", "DEL")
        add("arity", "EXISTS")
        add("arity", "EXPIRE")
        add("arity", "EXPIRE", "a")
        add("arity", "TTL")
        add("arity", "TTL", "a", "b")
        add("arity", "PERSIST")
        add("arity", "PERSIST", "a", "b")
        add("arity", "DBSIZE", "a")
        add("arity", "LPUSH")
        add("arity", "LPUSH", "k")
        add("arity", "RPUSH")
        add("arity", "RPUSH", "k")
        add("arity", "LPOP")
        add("arity", "LPOP", "k", "1", "2")
        add("arity", "RPOP")
        add("arity", "RPOP", "k", "1", "2")
        add("arity", "LRANGE")
        add("arity", "LRANGE", "k", "0")
        add("arity", "LRANGE", "k", "0", "-1", "extra")
        add("arity", "HSET")
        add("arity", "HSET", "k")
        add("arity", "HSET", "k", "f")
        add("arity", "HSET", "k", "f", "v", "extra")
        add("arity", "HGET")
        add("arity", "HGET", "k")
        add("arity", "HGET", "k", "f", "extra")
        add("arity", "HDEL")
        add("arity", "HDEL", "k")
        add("arity", "HGETALL")
        add("arity", "HGETALL", "k", "extra")

        # Bad options.
        add("bad_option", "FLUSHDB")
        add("bad_option", "SET", "k", "v", "BOGUS")
        add("bad_option", "SET", "k", "v", "EX")
        add("bad_option", "SET", "k", "v", "EX", "abc")
        add("bad_option", "SET", "k", "v", "EX", "0")
        add("bad_option", "SET", "k", "v", "EX", "-1")
        add("bad_option", "SET", "k", "v", "EX", "9999999999999999999")
        add("bad_option", "SET", "k", "v", "EX", "9223372036854775807")
        add("bad_option", "SET", "k", "v", "PX", "0")
        add("bad_option", "SET", "k", "v", "PX", "-1")
        add("bad_option", "SET", "k", "v", "PX", "abc")
        add("bad_option", "SET", "k", "v", "PX", "9999999999999999999")
        add("bad_option", "SET", "k", "v", "PX", "9223372036854775807")
        add("bad_option", "SET", "k", "v", "NX", "XX")
        add("bad_option", "SET", "k", "v", "XX", "NX")
        add("bad_option", "SET", "k", "v", "EX", "10", "PX", "20")
        add("bad_option", "SET", "k", "v", "EX", "10", "NX", "XX")
        add("bad_option", "SET", "k", "v", "EX", "10", "BOGUS")
        setup("SET", "k", "v")
        add("bad_option", "EXPIRE", "k", "10", "BOGUS")
        add("bad_option", "EXPIRE", "k", "10", "NX", "XX")
        add("bad_option", "EXPIRE", "k", "10", "GT", "LT")
        add("bad_option", "EXPIRE", "k", "10", "NX", "GT")
        add("bad_option", "EXPIRE", "k", "10", "NX", "LT")
        add("bad_option", "EXPIRE", "k", "abc")
        add("bad_option", "SET", "k", "v")
        for secs in ("-9223372036854775808", "-9223372036854776", "9223372036854775807", "-9223372036854775"):
            add("bad_option", "EXPIRE", "k", secs)
            add("bad_option", "EXISTS", "k")
        add("bad_option", "EXPIRE", "k", "9999999999999999999")
        add("bad_option", "EXPIRE", "k", "9223372036854775807")
        add("bad_option", "EXPIRE", "k", "10", "1", "2")
        add("bad_option", "FLUSHDB", "BOGUS")
        add("bad_option", "FLUSHDB", "ASYNC", "extra")

        # SET options that succeed, and TTL round trips.
        add("set_options", "FLUSHDB")
        add("set_options", "SET", "o1", "v", "EX", "100000")
        add("set_options", "TTL", "o1")
        add("set_options", "SET", "o2", "v", "PX", "100000000")
        add("set_options", "TTL", "o2")
        add("set_options", "SET", "o3", "v", "NX")
        add("set_options", "SET", "o3", "v2", "NX")
        add("set_options", "GET", "o3")
        add("set_options", "SET", "o3", "v3", "XX")
        add("set_options", "SET", "o4", "v", "XX")
        add("set_options", "SET", "o5", "v", "EX", "100000", "NX")
        add("set_options", "SET", "o5", "v2", "EX", "100000", "NX")
        add("set_options", "SET", "o5", "v3", "PX", "100000000", "XX")
        add("set_options", "TTL", "o5")
        add("set_options", "SET", "o5", "v4")
        add("set_options", "TTL", "o5")
        add("set_options", "SET", "o6", "v", "PX", "100000000", "NX")
        add("set_options", "TTL", "o6")

        # EXPIRE options.
        add("expire_options", "FLUSHDB")
        add("expire_options", "SET", "e1", "v")
        add("expire_options", "EXPIRE", "e1", "100000")
        add("expire_options", "TTL", "e1")
        add("expire_options", "EXPIRE", "e1", "200000", "NX")
        add("expire_options", "TTL", "e1")
        add("expire_options", "SET", "e2", "v")
        add("expire_options", "EXPIRE", "e2", "100000", "NX")
        add("expire_options", "TTL", "e2")
        add("expire_options", "EXPIRE", "e2", "200000", "XX")
        add("expire_options", "TTL", "e2")
        add("expire_options", "SET", "e3", "v")
        add("expire_options", "EXPIRE", "e3", "100000", "XX")
        add("expire_options", "EXPIRE", "e1", "200000", "GT")
        add("expire_options", "TTL", "e1")
        add("expire_options", "EXPIRE", "e1", "100000", "GT")
        add("expire_options", "TTL", "e1")
        add("expire_options", "EXPIRE", "e1", "100000", "LT")
        add("expire_options", "TTL", "e1")
        add("expire_options", "EXPIRE", "e1", "200000", "LT")
        add("expire_options", "TTL", "e1")
        add("expire_options", "SET", "e4", "v")
        add("expire_options", "EXPIRE", "e4", "100000", "GT")
        add("expire_options", "TTL", "e4")
        add("expire_options", "EXPIRE", "e4", "100000", "LT")
        add("expire_options", "TTL", "e4")
        add("expire_options", "SET", "e5", "v")
        add("expire_options", "EXPIRE", "e5", "100000", "XX", "GT")
        add("expire_options", "EXPIRE", "e1", "200000", "XX", "GT")
        add("expire_options", "TTL", "e1")
        add("expire_options", "EXPIRE", "e1", "90000", "XX", "LT")
        add("expire_options", "TTL", "e1")
        add("expire_options", "SET", "e6", "v")
        add("expire_options", "EXPIRE", "e6", "0")
        add("expire_options", "EXISTS", "e6")
        add("expire_options", "SET", "e7", "v")
        add("expire_options", "EXPIRE", "e7", "-5")
        add("expire_options", "EXISTS", "e7")
        add("expire_options", "SET", "e8", "v", "EX", "100000")
        add("expire_options", "PERSIST", "e8")
        add("expire_options", "TTL", "e8")
        add("expire_options", "PERSIST", "e8")
        add("expire_options", "EXPIRE", "missing", "100")

        # Integers, including extremes and overflow.
        add("integers", "FLUSHDB")
        add("integers", "INCR", "i0")
        add("integers", "INCR", "i0")
        add("integers", "DECR", "i0")
        add("integers", "DECR", "i0")
        add("integers", "DECR", "i0")
        add("integers", "SET", "imax", "9223372036854775807")
        add("integers", "INCR", "imax")
        add("integers", "DECR", "imax")
        add("integers", "GET", "imax")
        add("integers", "SET", "imin", "-9223372036854775808")
        add("integers", "DECR", "imin")
        add("integers", "INCR", "imin")
        add("integers", "GET", "imin")
        for idx, bad in enumerate([
            "abc", "1.0", "+1", " 1", "1 ", "01", "-0", "", "-",
            "9223372036854775808", "-9223372036854775809",
            "999999999999999999999999999999", "00", "+0", "1\n", "\x001",
        ]):
            key = f"bad{idx}"
            setup("SET", key, bad)
            add("integers", "INCR", key)
            add("integers", "DECR", key)
            add("integers", "GET", key)
        add("integers", "INCR", "freshinc")
        add("integers", "DECR", "freshdec")
        add("integers", "SET", "istr", "notint")
        add("integers", "INCR", "istr")
        add("integers", "DECR", "istr")
        add("integers", "GET", "istr")

        # LRANGE indexes and LPOP/RPOP counts.
        add("lrange", "FLUSHDB")
        setup("RPUSH", "lr", "a", "b", "c", "d", "e")
        add("lrange", "LRANGE", "lr", "0", "-1")
        add("lrange", "LRANGE", "lr", "0", "0")
        add("lrange", "LRANGE", "lr", "-1", "-1")
        add("lrange", "LRANGE", "lr", "-2", "-1")
        add("lrange", "LRANGE", "lr", "-100", "100")
        add("lrange", "LRANGE", "lr", "1", "3")
        add("lrange", "LRANGE", "lr", "3", "1")
        add("lrange", "LRANGE", "lr", "-1", "-2")
        add("lrange", "LRANGE", "lr", "5", "10")
        add("lrange", "LRANGE", "lr", "-9223372036854775808", "9223372036854775807")
        add("lrange", "LRANGE", "lr", "-9223372036854775808", "-1")
        add("lrange", "LRANGE", "lr", "0", "9223372036854775807")
        add("lrange", "LRANGE", "lr", "9223372036854775807", "9223372036854775807")
        add("lrange", "LRANGE", "lr", "x", "1")
        add("lrange", "LRANGE", "lr", "0", "y")
        add("lrange", "LRANGE", "lr", "01", "1")
        add("lrange", "LRANGE", "lr", "-0", "1")
        add("lrange", "LPOP", "lr", "-1")
        add("lrange", "LPOP", "lr", "-9223372036854775808")
        add("lrange", "LPOP", "lr", "0")
        add("lrange", "RPOP", "lr", "-1")
        add("lrange", "LRANGE", "lr", "0", "-1")
        setup("RPUSH", "lrc", "a", "b")
        add("lrange", "LPOP", "lrc", "9223372036854775807")
        add("lrange", "EXISTS", "lrc")
        setup("RPUSH", "lrc2", "a", "b")
        add("lrange", "RPOP", "lrc2", "100")

        # Mixed-case command and option names.
        add("case", "FLUSHDB")
        add("case", "PiNg")
        add("case", "EcHo", "Hi")
        add("case", "SeT", "CaseKey", "CaseVal", "Ex", "100000")
        add("case", "GeT", "casekey")
        add("case", "ExIsTs", "CASEKEY")
        add("case", "TtL", "casekey")
        add("case", "PeRsIsTe", "casekey")
        add("case", "LpUsH", "CaseList", "A", "B")
        add("case", "RpUsH", "caselist", "C")
        add("case", "LrAnGe", "CASELIST", "0", "-1")
        add("case", "LpOp", "CaseList")
        add("case", "HsEt", "CaseHash", "F", "V")
        add("case", "HgEt", "casehash", "f")
        add("case", "HgEtAlL", "casehash")
        add("case", "HdEl", "CASEHASH", "f")
        add("case", "ExPiRe", "casekey", "100000")
        add("case", "TtL", "casekey")
        add("case", "InCr", "CaseInt")
        add("case", "DeCr", "caseint")
        add("case", "DeL", "CASELIST")
        add("case", "FlUsHdB")

        # Unknown commands, including long names, long arguments and CR/LF.
        add("unknown", "FLUSHDB")
        add("unknown", "FOO")
        add("unknown", "FOO", "a", "b")
        add("unknown", "nonexistent", "a", "b", "c")
        add("unknown", "", "")
        add("unknown", "x" * 127)
        add("unknown", "x" * 128)
        add("unknown", "x" * 129)
        add("unknown", "x" * 300)
        add("unknown", "x" * 300, "y" * 300)
        add("unknown", "foo", *(["a" * 50] * 12))
        add("unknown", "FOO", "a\r\nb", "c\nd")
        add("unknown", "bad\r\nname", "arg\r\n")
        add("unknown", "FOO", "\x00\xff\x01")
        add("unknown", "SETX", "k", "v")
        add("unknown", "GETX")
        add("unknown", "DELX", "a")

        # Binary data and empty keys/values.
        add("binary", "FLUSHDB")
        allbytes = bytes(range(256))
        bkey = b"\x00\xff\r\nkey"
        bval = b"\xff\x00\r\n\xfe value \x7f"
        add("binary", "SET", bkey, bval)
        add("binary", "GET", bkey)
        add("binary", "EXISTS", bkey)
        add("binary", "ECHO", bval)
        add("binary", "PING", allbytes)
        add("binary", "SET", "allbytes", allbytes)
        add("binary", "GET", "allbytes")
        add("binary", "LPUSH", "binlist", b"a\x00b", b"\r\n", b"\xff")
        add("binary", "LRANGE", "binlist", "0", "-1")
        add("binary", "RPUSH", "binlist", b"")
        add("binary", "LPOP", "binlist")
        add("binary", "RPOP", "binlist")
        add("binary", "HSET", "binhash", b"f\x00\xff", b"v\r\n\x00")
        add("binary", "HGET", "binhash", b"f\x00\xff")
        add("binary", "HGETALL", "binhash")
        add("binary", "HDEL", "binhash", b"f\x00\xff")
        add("binary", "EXISTS", "binhash")
        add("binary", "DEL", bkey)

        add("empty", "FLUSHDB")
        add("empty", "SET", "", "")
        add("empty", "GET", "")
        add("empty", "EXISTS", "", "")
        add("empty", "TTL", "")
        add("empty", "PERSIST", "")
        add("empty", "DEL", "")
        add("empty", "FLUSHDB")
        add("empty", "LPUSH", "", "")
        add("empty", "LRANGE", "", "0", "-1")
        add("empty", "LPOP", "")
        add("empty", "FLUSHDB")
        add("empty", "HSET", "", "", "")
        add("empty", "HGET", "", "")
        add("empty", "HGETALL", "")
        add("empty", "HDEL", "", "")
        add("empty", "HGETALL", "")
        add("empty", "FLUSHDB")

        # HGETALL as sets of pairs.
        add("hgetall", "HSET", "gh", "b", "2", "a", "1", "c", "3")
        add("hgetall", "HGETALL", "gh")
        add("hgetall", "HDEL", "gh", "a")
        add("hgetall", "HGETALL", "gh")
        add("hgetall", "HSET", "gh", "b", "22")
        add("hgetall", "HGETALL", "gh")
        add("hgetall", "HGETALL", "no_such_hash")

        run_items(ctx, differ, items)

        # QUIT replies and closes both connections.
        qa = Conn(target.host, target.port, timeout=5.0)
        qb = Conn(ref.host, ref.port, timeout=5.0)
        try:
            req = resp("QUIT")
            qa.send(req)
            qb.send(req)
            ra, _ = qa.read_reply_raw()
            rb, _ = qb.read_reply_raw()
            if ra != rb:
                raise AssertionError(f"QUIT reply differs: {ra!r} vs {rb!r}")
            if not qa.expect_closed(2.0) or not qb.expect_closed(2.0):
                raise AssertionError("QUIT did not close both connections")
        finally:
            qa.close()
            qb.close()
        ctx.check("quit", True)
    finally:
        differ.close()


def random_value(rng):
    kind = rng.randrange(12)
    if kind < 4:
        choice = rng.choice([
            b"0", b"1", b"-1", b"2", b"100", b"-100",
            b"9223372036854775807", b"-9223372036854775808",
            str(rng.randint(-1000, 1000)).encode(),
        ])
        return choice
    if kind < 6:
        return b""
    if kind == 6:
        alphabet = b"abcXYZ0123"
        return bytes(rng.choice(alphabet) for _ in range(rng.randrange(0, 12)))
    alphabet = b"ab\x00\r\n\xff 12"
    return bytes(rng.choice(alphabet) for _ in range(rng.randrange(0, 16)))


def build_random_commands(seed=20261223, count=20000):
    rng = random.Random(seed)
    keys = [f"k{i}".encode() for i in range(6)]
    field_set = [b"f0", b"f1", b"f2", b"f3", b"f4", b"", b"\x00\xff"]
    maybe_expiring = set()
    commands = []
    cmds = [
        "PING", "ECHO", "SET", "GET", "INCR", "DECR", "DEL", "EXISTS",
        "EXPIRE", "TTL", "PERSIST", "DBSIZE", "FLUSHDB", "LPUSH", "RPUSH",
        "LPOP", "RPOP", "LRANGE", "HSET", "HGET", "HDEL", "HGETALL",
    ]
    weights = [30, 30, 90, 70, 60, 60, 50, 50, 60, 50, 40, 12, 4,
               60, 60, 50, 50, 60, 60, 50, 50, 50]
    seen = set()
    while len(commands) < count:
        cmd = rng.choices(cmds, weights=weights, k=1)[0]
        seen.add(cmd.encode())
        key = rng.choice(keys)
        if cmd == "PING":
            if rng.randrange(5) == 0:
                commands.append([b"PING", random_value(rng)])
            else:
                commands.append([b"PING"])
        elif cmd == "ECHO":
            commands.append([b"ECHO", random_value(rng)])
        elif cmd == "SET":
            k = rng.choice(keys)
            val = random_value(rng)
            mode = rng.randrange(100)
            if mode < 55:
                commands.append([b"SET", k, val])
                maybe_expiring.discard(k)
            elif mode < 70:
                commands.append([b"SET", k, val, b"EX", b"1000000"])
                maybe_expiring.add(k)
            elif mode < 80:
                commands.append([b"SET", k, val, b"PX", b"1000000000"])
                maybe_expiring.add(k)
            elif mode < 85:
                commands.append([b"SET", k, val, b"NX"])
            elif mode < 90:
                commands.append([b"SET", k, val, b"XX"])
                maybe_expiring.discard(k)
            elif mode < 94:
                commands.append([b"SET", k, val, b"EX", b"1000000", b"NX"])
                maybe_expiring.add(k)
            elif mode < 98:
                commands.append([b"SET", k, val, b"PX", b"1000000000", b"XX"])
                maybe_expiring.add(k)
            else:
                commands.append([b"SET", k, val, b"NX", b"EX", b"1000000"])
                maybe_expiring.add(k)
        elif cmd in ("GET", "INCR", "DECR"):
            commands.append([cmd.encode(), key])
        elif cmd == "DEL":
            ks = [rng.choice(keys) for _ in range(rng.randint(1, 3))]
            commands.append([b"DEL"] + ks)
            for k in ks:
                maybe_expiring.discard(k)
        elif cmd == "EXISTS":
            ks = [rng.choice(keys) for _ in range(rng.randint(1, 3))]
            commands.append([b"EXISTS"] + ks)
        elif cmd == "EXPIRE":
            secs = rng.choice([b"-100", b"-1", b"0", b"100000", b"1000000"])
            arg = [b"EXPIRE", key, secs]
            opt = rng.randrange(3)
            if opt == 1:
                arg.append(b"NX")
            elif opt == 2:
                arg.append(b"XX")
            commands.append(arg)
            if secs in (b"-100", b"-1", b"0"):
                maybe_expiring.discard(key)
            else:
                maybe_expiring.add(key)
        elif cmd == "TTL":
            candidates = [k for k in keys if k not in maybe_expiring]
            if not candidates:
                k = rng.choice(keys)
                commands.append([b"PERSIST", k])
                maybe_expiring.discard(k)
                candidates = [k]
            commands.append([b"TTL", rng.choice(candidates)])
        elif cmd == "PERSIST":
            commands.append([b"PERSIST", key])
            maybe_expiring.discard(key)
        elif cmd == "DBSIZE":
            commands.append([b"DBSIZE"])
        elif cmd == "FLUSHDB":
            if rng.randrange(3) == 0:
                commands.append([b"FLUSHDB", rng.choice([b"ASYNC", b"SYNC"])])
            else:
                commands.append([b"FLUSHDB"])
            maybe_expiring.clear()
        elif cmd in ("LPUSH", "RPUSH"):
            vals = [random_value(rng) for _ in range(rng.randint(1, 3))]
            commands.append([cmd.encode(), key] + vals)
        elif cmd in ("LPOP", "RPOP"):
            if rng.randrange(10) < 7:
                commands.append([cmd.encode(), key])
            else:
                cnt = rng.choice([b"0", b"1", b"2", b"10", b"100", b"-1"])
                commands.append([cmd.encode(), key, cnt])
        elif cmd == "LRANGE":
            a = rng.choice([b"-1000", b"-3", b"-1", b"0", b"1", b"3", b"100000",
                            b"-9223372036854775808"])
            b = rng.choice([b"-1000", b"-1", b"0", b"1", b"5", b"100000",
                            b"9223372036854775807"])
            commands.append([b"LRANGE", key, a, b])
        elif cmd == "HSET":
            args = [b"HSET", key]
            for _ in range(rng.randint(1, 3)):
                args.append(rng.choice(field_set))
                args.append(random_value(rng))
            commands.append(args)
        elif cmd == "HGET":
            commands.append([b"HGET", key, rng.choice(field_set)])
        elif cmd == "HDEL":
            args = [b"HDEL", key]
            for _ in range(rng.randint(1, 2)):
                args.append(rng.choice(field_set))
            commands.append(args)
        elif cmd == "HGETALL":
            commands.append([b"HGETALL", key])
    return commands, seen


@test(
    "differential_random",
    checks=("random_20000", "command_coverage", "hgetall_set"),
    timeout=240,
)
def differential_random(ctx):
    target = ctx.start_target()
    ref = ctx.start_redis()
    commands, seen = build_random_commands()
    expected_cmds = {
        b"PING", b"ECHO", b"SET", b"GET", b"INCR", b"DECR", b"DEL",
        b"EXISTS", b"EXPIRE", b"TTL", b"PERSIST", b"DBSIZE", b"FLUSHDB",
        b"LPUSH", b"RPUSH", b"LPOP", b"RPOP", b"LRANGE", b"HSET", b"HGET",
        b"HDEL", b"HGETALL",
    }
    differ = Differ(target, ref)
    try:
        differ.compare_args([b"FLUSHDB"])
        hgetall_count = 0
        for i, args in enumerate(commands):
            differ.compare_args(args, label=f"random #{i} {args!r}"[:240])
            if arg_name(args).lower() == b"hgetall":
                hgetall_count += 1
        ctx.check("random_20000", len(commands) >= 20000, f"ran {len(commands)}")
        missing = expected_cmds - seen
        ctx.check("command_coverage", not missing, f"missing {sorted(missing)}")
        ctx.check("hgetall_set", hgetall_count > 0, f"hgetall count {hgetall_count}")
    finally:
        differ.close()


# ---------------------------------------------------------------------------
# redis-cli tests


@test(
    "redis_cli_session",
    checks=("exit_code", "session_output"),
    timeout=30,
)
def redis_cli_session(ctx):
    srv = ctx.start_target()
    script = (
        "PING\n"
        "SET k v\n"
        "GET k\n"
        "ECHO hi\n"
        "INCR n\n"
        "INCR n\n"
        "LPUSH l a b\n"
        "LRANGE l 0 -1\n"
        "HSET h f1 v1 f2 v2\n"
        "HGETALL h\n"
        "HSET h f1 v2\n"
        "HGET h f1\n"
        "HDEL h f2\n"
        "EXPIRE k 100\n"
        "TTL k\n"
        "PERSIST k\n"
        "TTL k\n"
        "DBSIZE\n"
    )
    try:
        p = subprocess.run(
            [REDIS_CLI, "-h", srv.host, "-p", str(srv.port)],
            input=script.encode(),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=15,
        )
    except subprocess.TimeoutExpired:
        raise AssertionError("redis-cli session timed out")
    out = p.stdout.decode("utf-8", "replace").replace("\r\n", "\n")
    expected = (
        "PONG\nOK\nv\nhi\n1\n2\n2\nb\na\n"
        "2\nf1\nv1\nf2\nv2\n0\nv2\n1\n1\n100\n1\n-1\n4\n"
    )
    ctx.check("exit_code", p.returncode == 0, f"rc={p.returncode} stderr={p.stderr!r}")
    ctx.check("session_output", out == expected, f"got {out!r}")


@test(
    "redis_cli_pipe",
    checks=("pipe_summary", "pipe_data"),
    timeout=40,
)
def redis_cli_pipe(ctx):
    srv = ctx.start_target()
    count = 200
    payload = b"".join(
        resp(b"SET", f"pipe_{i}".encode(), f"value_{i}".encode())
        for i in range(count)
    )
    try:
        p = subprocess.run(
            [REDIS_CLI, "-h", srv.host, "-p", str(srv.port), "--pipe"],
            input=payload,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=20,
        )
    except subprocess.TimeoutExpired:
        raise AssertionError("redis-cli --pipe timed out")
    out = p.stdout.decode("utf-8", "replace")
    summary = f"errors: 0, replies: {count}"
    ctx.check(
        "pipe_summary",
        p.returncode == 0 and summary in out,
        f"rc={p.returncode} out={out!r} err={p.stderr!r}",
    )
    with ctx.conn(srv) as c:
        raw, _ = c.command("DBSIZE")
        raw2, _ = c.command("GET", "pipe_123")
        raw3, _ = c.command("GET", "pipe_0")
        ok = raw == reply_int(count) and raw2 == reply_bulk(b"value_123") and raw3 == reply_bulk(b"value_0")
    ctx.check("pipe_data", ok, f"dbsize={raw!r} get123={raw2!r} get0={raw3!r}")


# ---------------------------------------------------------------------------
# Protocol tests


@test(
    "protocol_split_every_byte",
    checks=("all_splits", "stored"),
    timeout=40,
)
def protocol_split_every_byte(ctx):
    srv = ctx.start_target()
    req = resp("SET", "split-key", "split-value-123")
    with ctx.conn(srv) as c:
        for i in range(len(req) + 1):
            c.send(req[:i])
            if 0 < i < len(req):
                time.sleep(0.002)
            c.send(req[i:])
            raw, _ = c.read_reply_raw()
            if raw != b"+OK\r\n":
                raise AssertionError(f"split at {i}: reply {raw!r}")
        raw, _ = c.command("GET", "split-key")
        if raw != reply_bulk(b"split-value-123"):
            raise AssertionError(f"stored value wrong: {raw!r}")
    ctx.check("all_splits", True)
    ctx.check("stored", True)


@test(
    "protocol_byte_by_byte",
    checks=("reply_bytes",),
    timeout=40,
)
def protocol_byte_by_byte(ctx):
    srv = ctx.start_target()
    val = b"\x00\r\n\xff"
    payload = (
        resp("SET", "bb", val)
        + resp("GET", "bb")
        + resp("ECHO", "hi")
        + resp("INCR", "bbn")
    )
    expected = (
        b"+OK\r\n"
        + reply_bulk(val)
        + reply_bulk(b"hi")
        + reply_int(1)
    )
    with ctx.conn(srv) as c:
        for b in payload:
            c.send(bytes([b]))
            time.sleep(0.0005)
        data = bytearray()
        c.settimeout(10)
        while len(data) < len(expected):
            chunk = c.sock.recv(4096)
            if not chunk:
                break
            data.extend(chunk)
        got = bytes(data)
    ctx.check("reply_bytes", got == expected, f"expected {expected!r}, got {got[:200]!r}")


@test(
    "protocol_10000_one_write",
    checks=("replies",),
    timeout=40,
)
def protocol_10000_one_write(ctx):
    srv = ctx.start_target()
    n = 10000
    req = resp("INCR", "counter") * n
    expected = b"".join(reply_int(i) for i in range(1, n + 1))
    s = socket.create_connection((srv.host, srv.port), timeout=10)
    s.settimeout(15)
    try:
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        s.sendall(req)
        data = bytearray()
        while len(data) < len(expected):
            chunk = s.recv(65536)
            if not chunk:
                break
            data.extend(chunk)
    finally:
        s.close()
    got = bytes(data)
    ctx.check(
        "replies",
        got == expected,
        f"got {len(got)} bytes of expected {len(expected)}; head={got[:120]!r} tail={got[-120:]!r}",
    )


# Each command changes, or depends on, a state that the server checks before it runs the next one.
STATE_SCRIPT = [line.split() for line in """
SET k 1 / MULTI / INCR k / GET k / EXEC / GET k / MULTI / SET k 5 / DISCARD / GET k
CLIENT REPLY SKIP / GET k / GET k / CLIENT REPLY OFF / GET k / SET k 7 / CLIENT REPLY ON / GET k
SUBSCRIBE a b / GET k / PSUBSCRIBE a* / UNSUBSCRIBE a / GET k / UNSUBSCRIBE b / PUNSUBSCRIBE a* / GET k
WATCH k / SET k 8 / MULTI / GET k / EXEC / GET k / WATCH k / MULTI / GET k / EXEC
CONFIG SET requirepass pw / GET k / PING / AUTH pw / GET k / CONFIG SET requirepass "" / GET k
SELECT 3 / GET k / SET k x / SELECT 0 / GET k / SUBSCRIBE c / RESET / GET k
MULTI / GET / GET k / EXEC / GET k
""".replace("\n", " / ").split(" / ") if line.strip()]


@test("protocol_state_in_pipeline", checks=("same",))
def protocol_state_in_pipeline(ctx):
    data = b"".join(resp(*("" if w == '""' else w for w in cmd)) for cmd in STATE_SCRIPT) + resp("QUIT")
    replies = []
    for srv in (ctx.start_target(), ctx.start_redis()):
        with socket.create_connection((srv.host, srv.port), timeout=10) as s:
            s.sendall(data)
            got = b""
            while chunk := s.recv(65536):
                got += chunk
        replies.append(got)
    ours, theirs = replies
    at = next((i for i, (a, b) in enumerate(zip(ours, theirs)) if a != b), min(len(ours), len(theirs)))
    ctx.check("same", ours == theirs, f"at byte {at}: pulse {ours[at - 60:at + 60]!r} redis {theirs[at - 60:at + 60]!r}")


def run_client_script(srv, lines, wait):
    """Runs one script of clients.txt. Returns what each client was sent after each step."""
    clients = {}
    numbers = {}
    out = []

    def open_client(name):
        if name in clients:
            return
        clients[name] = socket.create_connection((srv.host, srv.port), timeout=5)
        if any("@id" + name in line for line in lines):
            clients[name].sendall(resp("CLIENT", "ID"))
            numbers["@id" + name] = clients[name].recv(100)[1:].strip().decode()

    def words(text):
        for w in re.findall(r"@id\w", text):
            open_client(w[3:])
        return ["" if w == '""' else numbers.get(w, w) for w in text.split()]

    def received():
        got = {}
        for name, sock in sorted(clients.items()):
            data = b""
            sock.setblocking(False)
            try:
                while chunk := sock.recv(1 << 20):
                    data += chunk
                else:
                    data += b"<closed>"
            except BlockingIOError:
                pass
            if data:
                # Client numbers differ, and so do idle times by some milliseconds.
                data = re.sub(rb"(\r\nid\r\n):\d+", rb"\1:N", data)
                for number in numbers.values() if re.search(rb"redirect|redir-broken", data) or "GETREDIR" in line else ():
                    data = data.replace(b":%s\r\n" % number.encode(), b":N\r\n")
                got[name] = re.sub(rb":[3-9]\d\d\r\n:1\r\n$", rb":IDLE\r\n:1\r\n", data)
        return got

    with Conn(srv.host, srv.port) as c:
        for args in (("CONFIG", "SET", "requirepass", ""), ("FLUSHALL",), ("CONFIG", "SET", "notify-keyspace-events", ""),
                     ("ACL", "DELUSER", "u", "v")):
            c.command(*args)
    for line in lines:
        if line.startswith("="):
            wait = int(line[1:]) / 1000
            continue
        first, _, rest = line.partition(" ")
        if first == "sleep":
            time.sleep(int(rest) / 1000)
        elif first == "close":
            clients.pop(rest).close()
            time.sleep(wait)
        else:
            name = first.rstrip("<")
            open_client(name)
            parts = rest.split(";") if first.endswith("<") else [rest]
            clients[name].setblocking(True)
            clients[name].sendall(b"".join(resp(*words(part)) for part in parts))
            time.sleep(wait)
        out.append((line, received()))
    for sock in clients.values():
        sock.close()
    return out


@test("several_clients", checks=("same",), timeout=180)
def several_clients(ctx):
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "clients.txt")) as f:
        blocks = [[l for l in b.splitlines() if l and not l.startswith("#")] for b in f.read().split("\n\n")]
    # Most of the time goes to waiting, so four pairs of servers each run a quarter of the scripts.
    pairs = [(ctx.start_target(), ctx.start_redis()) for _ in range(4)]

    def run(pair, scripts):
        def both(lines, wait):
            with concurrent.futures.ThreadPoolExecutor(2) as pool:
                return list(pool.map(lambda srv: run_client_script(srv, lines, wait), pair))

        for lines in scripts:
            ours, theirs = both(lines, 0.03)
            # A busy machine can delay a reply past its step, so a difference has to show again.
            if ours != theirs:
                ours, theirs = both(lines, 0.15)
            for a, b in zip(ours, theirs):
                ctx.check("same", a == b, f"script {lines[0]!r}: pulse {a!r} redis {b!r}")

    scripts = list(filter(None, blocks))
    with concurrent.futures.ThreadPoolExecutor(len(pairs)) as pool:
        list(pool.map(run, pairs, (scripts[i::len(pairs)] for i in range(len(pairs)))))


def client_fields(conn, *args):
    """The lines of CLIENT LIST as dictionaries."""
    _, (_, body) = conn.command("CLIENT", *(args or ("LIST",)))
    return [dict(f.split("=", 1) for f in line.split(" ")) for line in body.decode().splitlines() if line]


def wait_until(cond, timeout=5.0):
    end = time.time() + timeout
    while not cond():
        if time.time() > end:
            raise AssertionError("waited too long")
        time.sleep(0.01)


def plain(value):
    """A reply without its types, and with None for an entry's id, time and address in SLOWLOG GET."""
    kind, body = value
    if kind == b"*" and body is not None:
        body = [plain(v) for v in body]
        return [None, None, None, body[3], None, *body[5:7]] if len(body) == 8 and isinstance(body[0], str) and isinstance(body[3], list) else body
    return body.decode() if isinstance(body, bytes) else body


@test("command_stats", checks=("slowlog", "secrets", "counts", "errors", "percentiles", "histogram", "together", "blocked", "doctor", "large", "reset", "refused"), timeout=60)
def command_stats(ctx):
    """SLOWLOG, LATENCY HISTOGRAM and what INFO says of commands, compared with Redis but for the times."""
    servers = [ctx.start_target(), ctx.start_redis()]
    conns = [ctx.conn(srv) for srv in servers]
    others = [ctx.conn(srv) for srv in servers]

    def both(check, *args, sort=False):
        ours, theirs = (plain(c.command(*args)[1]) for c in conns)
        if args[0] == "INFO":
            ours, theirs = (re.sub(r"=[\d.]+(?=,p|\r)", "=N", re.sub(r"(usec|per_call|_sum|_max)=[\d.]+", r"\1=N", v)).split("\r\n") for v in (ours, theirs))
        if sort:
            ours, theirs = sorted(ours), sorted(theirs)
        ctx.check(check, ours == theirs, f"{args}: pulse {ours} redis {theirs}")
        return ours

    def run(*commands):
        """Sends them in one write."""
        for c in conns:
            c.send(b"".join(resp(*cmd.split(" ")) for cmd in commands))
            for _ in commands:
                c.read_reply_raw()

    try:
        run("CONFIG SET slowlog-log-slower-than 0", "CONFIG RESETSTAT", "SLOWLOG RESET")
        run("SET a 1", "LPUSH a 1", "GET", "NOPE", "MULTI", "INCR a", "GET a", "EXEC", "OBJECT ENCODING a", "CLIENT SETNAME me")
        both("slowlog", "SLOWLOG", "GET", "-1")
        both("slowlog", "SLOWLOG", "GET", "2")
        both("slowlog", "SLOWLOG", "GET", "-2")
        both("counts", "INFO", "commandstats", sort=True)
        both("errors", "INFO", "errorstats")
        both("percentiles", "INFO", "latencystats", sort=True)
        run("CONFIG SET slowlog-entry-max-argc 4 slowlog-entry-max-string-len 5", "SET long-key long-value EX 100", "MGET a b c d e")
        both("slowlog", "SLOWLOG", "GET", "2")
        run("CONFIG SET slowlog-max-len 3", "PING", "PING")
        both("slowlog", "SLOWLOG", "LEN")
        run("CONFIG SET slowlog-max-len 128 slowlog-entry-max-argc 32 slowlog-entry-max-string-len 128", "SLOWLOG RESET")
        run("CONFIG SET masterauth one maxmemory 0", "HELLO 2 AUTH default two SETNAME me", "CONFIG SET requirepass three", "AUTH three",
            "AUTH default three", "CONFIG SET requirepass %s" % "x", "AUTH x")
        log = both("secrets", "SLOWLOG", "GET")
        ctx.check("secrets", not {"one", "two", "three", "x"} & {word for entry in log for word in entry[3]}, f"{log}")
        for c in conns:
            c.command("CONFIG", "SET", "requirepass", "")

        # A wait counts once, when it ends.
        run("CONFIG RESETSTAT", "SLOWLOG RESET", "DEL q")
        for c, other in zip(conns, others):
            other.send(resp("BLPOP", "q", "0"))
            wait_until(lambda: b"blocked_clients:1" in c.command("INFO", "clients")[1][1])
            c.command("RPUSH", "q", "1")
            other.read_reply_raw()
            other.command("BLPOP", "q", "0.01")
        for c in conns:
            info = c.command("INFO", "commandstats")[1][1].decode()
            ctx.check("blocked", "cmdstat_blpop:calls=2," in info, info)
            log = [e[3] for e in plain(c.command("SLOWLOG", "GET")[1]) if e[3][0] == "BLPOP"]
            ctx.check("blocked", log == [["BLPOP", "q", "0.01"], ["BLPOP", "q", "0"]], f"{log}")

        # Without a low threshold, equal commands in a row are timed together. The counts are exact all the same.
        run("CONFIG SET slowlog-log-slower-than 10000", "SET a 1", "CONFIG RESETSTAT")
        run(*["SET a 1"] * 100, *["GET a"] * 50, "LPUSH a 1", *["GET a"] * 50, "SET a", *["SET a 1", "GET a"] * 20)
        info = both("together", "INFO", "commandstats", sort=True)
        ctx.check("together", {line.split(",")[0] for line in info if "cmdstat_get" in line or "cmdstat_set" in line}
                  == {"cmdstat_get:calls=120", "cmdstat_set:calls=120"}, f"{info}")
        both("together", "INFO", "errorstats")
        for c in conns:
            _, (_, both_commands) = c.command("LATENCY", "HISTOGRAM", "get", "nope", "config|resetstat")
            _, get = both_commands[1]
            steps = [v for _, v in get[3][1]]
            ctx.check("histogram", both_commands[0][1] == b"get" and get[1][1] == b"120" and steps[-1] == b"120"
                      and {int(us) for us in steps[::2]} <= {((1032 << i) - 1) // 1000 for i in range(20)}, f"{both_commands}")

        # Which words are secret depends on what stands before them.
        run("CONFIG SET slowlog-log-slower-than 0", "SLOWLOG RESET", "HELLO 2 SETNAME auth AUTH default one", "HELLO 2 SETNAME AUTH2 AUTH default two",
            "HELLO 2 AUTH default one AUTH default two", "MIGRATE 127.0.0.1 1 AUTH 0 10 AUTH one AUTH2 u two KEYS a AUTH")
        both("secrets", "SLOWLOG", "GET", "4")

        # `$` stays as the client wrote it, however the wait ends.
        run("DEL s1 s2", "XREAD BLOCK 10 STREAMS s1 s2 $ $", "XREAD BLOCK 10 STREAMS s1 s2 0 $")
        both("blocked", "SLOWLOG", "GET", "2")
        for c, other in zip(conns, others):
            other.send(resp("XREAD", "BLOCK", "0", "STREAMS", "s1", "s2", "$", "$"))
            wait_until(lambda: b"blocked_clients:1" in c.command("INFO", "clients")[1][1])
            c.command("XADD", "s2", "1-1", "f", "v")
            other.read_reply_raw()
            other.command("XREAD", "STREAMS", "s1", "s2", "0", "0")
            log = [e[3] for e in plain(c.command("SLOWLOG", "GET", "3")[1]) if e[3][0] == "XREAD"]
            ctx.check("blocked", log == [["XREAD", "STREAMS", "s1", "s2", "0", "0"], ["XREAD", "BLOCK", "0", "STREAMS", "s1", "s2", "$", "$"]], f"{log}")

        # A CONFIG RESETSTAT forgets what came before it in the same write.
        run(*["GET s"] * 100, "CONFIG RESETSTAT", "PING")
        for c in conns:
            info = c.command("INFO", "stats")[1][1]
            ctx.check("reset", b"total_commands_processed:2\r" in info, f"{info}")

        # Errors that no command gives, and one that the client doesn't get.
        run("CONFIG RESETSTAT")
        for c, srv, other in zip(conns, servers, others):
            for bad in (b"*1\r\nabc\r\n", b'SET a "b\r\n'):
                with ctx.conn(srv) as broken:
                    broken.send(bad)
                    broken.read_reply_raw()
            number = other.command("CLIENT", "ID")[0][1:].strip().decode()
            other.send(resp("CLIENT", "REPLY", "OFF") + resp("BLPOP", "none", "0"))
            wait_until(lambda: b"blocked_clients:1" in c.command("INFO", "clients")[1][1])
            c.command("CLIENT", "UNBLOCK", number, "ERROR")
            other.send(resp("CLIENT", "REPLY", "ON"))
            ctx.check("refused", other.read_reply_raw()[0] == b"+OK\r\n", "the client got what CLIENT REPLY OFF hides")
        both("refused", "INFO", "errorstats")

        both("percentiles", "CONFIG", "SET", "latency-tracking-info-percentiles", "33.333333333333333 1e-300 50.10 0.0000004 99.9999999")
        both("percentiles", "CONFIG", "GET", "latency-tracking-info-percentiles")
        both("percentiles", "INFO", "latencystats", sort=True)
        for bad in ("maxmemory 1 maxmemory 2", "maxmemory bad maxmemory 1", "maxmemory 1 nosuch 2 maxmemory 2"):
            both("refused", "CONFIG", "SET", *bad.split(" "))

        # A large command behind a small one of the same kind has its own time.
        many = " ".join(f"m{i}" for i in range(200_000))
        run("CONFIG SET latency-monitor-threshold 1 slowlog-log-slower-than 1000", "SLOWLOG RESET")
        for c in conns:
            c.send(resp("BLPOP", "none", "0.1") + resp("SADD", "big", "a") + resp("SADD", "big", *many.split(" ")))
            for _ in range(3):
                c.read_reply_raw()
            log = [e[6] for e in plain(c.command("SLOWLOG", "GET")[1]) if e[3][0] == "SADD"]
            events = [e[0] for e in plain(c.command("LATENCY", "LATEST")[1])]
            ctx.check("large", log == ["200002"] and "fast-command" in events, f"{log} {events}")

        # What the doctor says depends on the events, and no threshold is too high for it.
        for c in conns:
            c.command("LATENCY", "RESET", "command", "module-acquire-GIL")
        for limits in ("40 slowlog-log-slower-than -1", "40 slowlog-log-slower-than 100000", "9223372036854775807 slowlog-log-slower-than 1000"):
            run("CONFIG SET latency-monitor-threshold " + limits)
            ours, theirs = (c.command("LATENCY", "DOCTOR")[1][1].partition(b"advices")[2] for c in conns)
            ctx.check("doctor", ours == theirs and len(ours) > 100, f"{limits}: pulse {ours} redis {theirs}")
    finally:
        for c in conns + others:
            c.close()


def shown(conn, n):
    """The next `n` lines of MONITOR, without the time and the port of the client."""
    return [re.sub(rb"^\+\d+\.\d{6} \[(\S+) (127\.0\.0\.1:\d+|lua)\]", rb"\1", conn.read_reply_raw()[0]).strip().decode() for _ in range(n)]


@test("monitor", checks=("lines", "blocked", "own", "limits", "end"), timeout=60)
def monitor(ctx):
    """What MONITOR sends, compared with Redis."""
    servers = [ctx.start_target(), ctx.start_redis()]
    monitors = [ctx.conn(srv) for srv in servers]
    conns = [ctx.conn(srv) for srv in servers]
    others = [ctx.conn(srv) for srv in servers]

    def both(check, n, *commands, who=conns):
        """Runs the commands in one write and compares the `n` lines they make."""
        got = []
        for c, m in zip(who, monitors):
            c.send(b"".join(resp(*cmd) for cmd in commands))
            for _ in commands:
                c.read_reply_raw()
            # The last one shows that there was nothing more.
            c.command("ECHO", "last")
            got.append(shown(m, n + 1))
        ctx.check(check, got[0] == got[1] and got[0][-1].endswith('"ECHO" "last"'), f"{commands}: {got}")

    try:
        for m in monitors:
            ctx.check("lines", m.command("MONITOR")[0] == b"+OK\r\n", "MONITOR")
        both("lines", 3, ["SET", "k", b"a \"b\" \\ \r\n\t\a\b\x00\x7f\xff"], ["get", "k"], ["SELECT", "3"])
        both("lines", 2, ["NOPE"], ["GET"], ["CONFIG", "SET", "maxmemory", "0"], ["SLOWLOG", "LEN"], ["GET", "k"], ["HELLO", "2", "AUTH", "default", "pw"])
        both("lines", 4, ["MULTI"], ["SET", "a", "1"], ["GET", "a"], ["EXEC"])
        both("lines", 3, ["MULTI"], ["GET", "a"], ["DISCARD"], ["SELECT", "0"])
        # A command that waits is shown when it begins to wait, and not again.
        for m, c, other in zip(monitors, conns, others):
            other.send(resp("BLPOP", "q", "0"))
            ctx.check("blocked", shown(m, 1) == ['0 "BLPOP" "q" "0"'], "a wait")
            c.command("RPUSH", "q", "1")
            other.read_reply_raw()
            c.command("PING")
            ctx.check("blocked", shown(m, 2) == ['0 "RPUSH" "q" "1"', '0 "PING"'], "after the wait")
        for m in monitors:
            m.send(resp("PING"))
            ctx.check("own", m.read_reply_raw()[0] == b"+PONG\r\n" and shown(m, 1) == ['0 "PING"'], "the reply comes first")
            for command in (["GET", "k"], ["PUBLISH", "c", "1"], ["FLUSHALL"]):
                ctx.check("limits", m.command(*command)[0] == b"-ERR Replica can't interact with the keyspace\r\n", f"{command}")
        for c in conns:
            info = c.command("CLIENT", "LIST")[1][1]
            ctx.check("limits", info.count(b" flags=O ") == 1, f"{info}")
        for m in monitors:
            ctx.check("end", m.command("RESET")[0] == b"+RESET\r\n", "RESET")
            m.command("SET", "x", "1")
            ctx.check("end", m.command("GET", "x")[1][1] == b"1", "no lines after RESET")
    finally:
        for c in monitors + conns + others:
            c.close()


@test("hotkeys", checks=("start", "bytes", "time", "end"), timeout=30)
def hotkeys(ctx):
    """HOTKEYS, compared with Redis but for the times."""
    conns = [ctx.conn(ctx.start_target()), ctx.conn(ctx.start_redis())]

    def both(check, *args):
        ours, theirs = (c.command(*args)[0] for c in conns)
        ctx.check(check, ours == theirs, f"{args}: pulse {ours} redis {theirs}")

    def report(c):
        flat = plain(c.command("HOTKEYS", "GET")[1])[0]
        return dict(zip(flat[::2], flat[1::2]))

    try:
        for args in ("GET", "STOP", "HELP", "START", "START METRICS 3 CPU", "START METRICS 2 CPU CPU", "START METRICS 1 X", "START METRICS 1 CPU COUNT 65",
                     "START METRICS 1 CPU SAMPLE 0", "START METRICS 1 CPU DURATION -1", "START METRICS 1 CPU SLOTS 1 5", "START METRICS 1 CPU X",
                     "START METRICS 2 net CPU COUNT 3", "START", "RESET"):
            both("start", "HOTKEYS", *args.split(" "))
        for c in conns:
            with Conn(*c.sock.getpeername()) as waiting:
                waiting.send(resp("BLPOP", "waited", "0"))
                wait_until(lambda: b"blocked_clients:1" in c.command("INFO", "clients")[1][1])
                c.command("RPUSH", "waited", "1")
                waiting.read_reply_raw()
            for command in ("SET a 1", "GET a", "MSET a 1 b 22 c 333", "MGET a a b", "LPUSH l 1 2 3", "LPUSH a 1", "GET", "PING", "DEL c nokey", "SET big " + "x" * 200):
                c.command(*command.split(" "))
        ours, theirs = (report(c) for c in conns)
        same = ("tracking-active", "sample-ratio", "selected-slots", "net-bytes-all-commands-all-slots", "total-net-bytes", "by-net-bytes")
        ctx.check("bytes", list(ours) == list(theirs) and all(ours[k] == theirs[k] for k in same) and ours["by-net-bytes"][0] == "big", f"pulse {ours} redis {theirs}")
        both("end", "HOTKEYS", "STOP")
        for c in conns:
            c.command("SET", "after", "1")
            got = report(c)
            ctx.check("end", got["tracking-active"] == "0" and "after" not in got["by-net-bytes"], f"{got}")
        both("end", "HOTKEYS", "RESET")
        both("end", "HOTKEYS", "GET")
        for c in conns:
            c.command("HOTKEYS", "START", "METRICS", "1", "CPU", "DURATION", "1")
            c.command("SADD", "slow", *range(20_000))
            c.command("GET", "a")
            got = report(c)
            ctx.check("time", got["by-cpu-time-us"][0] == "slow" and int(got["by-cpu-time-us"][1]) <= int(got["all-commands-all-slots-us"]), f"{got}")
            wait_until(lambda: b"hotkeys-tracking-active:0" in c.command("INFO", "hotkeys")[1][1])
    finally:
        for c in conns:
            c.close()


@test("files_of_commands", checks=("steps",) + tuple(f"step {i}" for i in range(19)), timeout=60)
def files_of_commands(ctx):
    """ACL SAVE, ACL LOAD and CONFIG REWRITE, compared with Redis."""
    def run(binary, home):
        os.mkdir(home)
        acl, conf = os.path.join(home, "u.acl"), os.path.join(home, "r.conf")
        port, got = free_port(), []

        def write(path, text):
            with open(path, "w") as f:
                f.write(text)

        def load(text):
            write(acl, text)
            got.append(admin.command("ACL", "LOAD"))

        def whoami(c):
            try:
                return c.command("ACL", "WHOAMI")
            except (OSError, ConnClosed):
                return "gone"

        write(acl, "user default on nopass ~* &* +@all\n\nuser bob on >pw ~a* +@connection +acl\nuser al on >pw +@all &*\n")
        write(conf, f"# mine\nport {port}\nbind 127.0.0.1\naclfile u.acl\ntimeout 5\ntimeout 6\nsave 1 2\n")
        proc = subprocess.Popen([binary, "r.conf"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=home)
        try:
            wait_until(lambda: raw_answers("127.0.0.1", port))
            admin, bob, al, plain_one = (Conn("127.0.0.1", port) for _ in range(4))
            bob.command("AUTH", "bob", "pw")
            al.command("AUTH", "al", "pw")
            al.command("SUBSCRIBE", "x")
            got.append(admin.command("ACL", "SAVE"))
            got.append(open(acl).read())
            load("user default on nopass ~* &* +@all\nuser bob on >new +@connection +acl\nuser al on >pw +@all &x\n")
            got.append([whoami(bob), al.command("PING")[0]])
            load("user default on nopass ~* &* +@all\nuser bob on\nuser bob off\nfoo\n")
            load("user x on\nuser y (~a +get)\n")
            got.append([whoami(bob), whoami(plain_one), whoami(admin), admin.command("ACL", "LIST")])
            admin.command("ACL", "SETUSER", "z", "on", ">p")
            for args in (("MULTI",), ("ACL", "SAVE"), ("CONFIG", "SET", "maxmemory", "3mb", "requirepass", "a b", "timeout", "9"), ("CONFIG", "REWRITE"), ("PING",), ("EXEC",)):
                got.append(admin.command(*args))
            got.append(open(acl).read())
            lines = open(conf).read().replace(str(port), "PORT").replace(home, "HOME").split("\n")
            got.append(lines[:7])
            # Redis also writes down some defaults.
            got.append(sorted(line for line in lines[7:] if line and line.split()[0] not in ("save", "latency-tracking-info-percentiles")))
            os.remove(acl)
            got.append(admin.command("ACL", "LOAD"))
            os.chmod(home, 0o500)
            got.append([admin.command("ACL", "SAVE"), admin.command("CONFIG", "REWRITE"), admin.command("PING")])
            got.append(sorted(os.listdir(home)))
        finally:
            os.chmod(home, 0o700)
            proc.kill()
            proc.wait()
        return got

    ours = run(PULSE_BIN or REDIS_SERVER, os.path.join(ctx.tmpdir, "ours"))
    theirs = run(REDIS_SERVER, os.path.join(ctx.tmpdir, "theirs"))
    for i, (a, b) in enumerate(zip(ours, theirs)):
        ctx.check(f"step {i}", a == b or os.geteuid() == 0 and i > 16, f"{a!r} instead of {b!r}")
    ctx.check("steps", len(ours) == len(theirs))


@test("quoted_inline", checks=("replies",))
def quoted_inline(ctx):
    """Requests without a RESP header can have quotes."""
    srv = ctx.start_target()
    s = socket.create_connection((srv.host, srv.port))
    s.settimeout(5)
    s.sendall(b"SET 'a key' \"x\\x41\\n\"\r\nGET \"a key\"\nDEL 'a key'\nECHO \"a\"b\r\nPING\r\n")
    got = b""
    while chunk := s.recv(4096):
        got += chunk
    ctx.check("replies", got == b"+OK\r\n$3\r\nxA\n\r\n:1\r\n-ERR Protocol error: unbalanced quotes in request\r\n", repr(got))
@test("keyspace_looks", checks=("counts", "events", "idle"), timeout=60)
def keyspace_looks(ctx):
    """keyspace_hits and keyspace_misses, the event keymiss, and which commands count as a use of a key, compared with Redis."""
    servers = [ctx.start_target(), ctx.start_redis()]
    conns, listeners = ([ctx.conn(srv) for srv in servers] for _ in range(2))

    def setup(c):
        c.command("FLUSHALL")
        for line in ("SET s foobar", "RPUSH l a b", "HSET h f v", "SADD t a b", "ZADD z 1 a 2 b", "XADD x 1-1 f v", "PFADD p a", "SET s2 abc"):
            c.command(*line.split(" "))

    def counts(c):
        body = c.command("INFO", "stats")[1][1]
        return [int(re.search(rb"keyspace_%s:(\d+)" % n, body)[1]) for n in (b"hits", b"misses")]

    lines = """GET s|GET no|GET l|MGET s no l|STRLEN s|STRLEN no|GETBIT s 0|EXISTS s no|TYPE s|TYPE no|GETEX s|GETEX no|GETDEL s|BITCOUNT s|DIGEST s|TTL s|TTL no
SET s x GET|SET no x GET|SET s x|SET s x NX|GETSET s x|APPEND s x|INCR n|LRANGE l 0 -1|LLEN l|LLEN no|LPUSH l x|LPOP no|HGET h f|HGET h no|HGET no f|HGETALL h|HSET h f w
SISMEMBER t a|SINTER t no|SUNION t no|SDIFFSTORE d t no|SMOVE t d a|ZSCORE z a|ZSCORE no a|ZRANGE z 0 -1|ZUNIONSTORE d 2 z no|XRANGE x - +|XLEN no|XREAD STREAMS x no 0 0
PFCOUNT p no|PFMERGE d p no|BITOP AND d s no|COPY s d|COPY no d|SORT l ALPHA STORE d|DUMP s|DUMP no|OBJECT ENCODING s|OBJECT ENCODING no|OBJECT IDLETIME no|PERSIST s|EXPIRE s 100
EXPIRE no 100|DEL s no|UNLINK no|TOUCH s no|RENAME s d|LCS s s2|LCS s no|SUBSTR s 0 1|RANDOMKEY""".replace("\n", "|").split("|")
    for line in lines:
        got = []
        for c in conns:
            setup(c)
            c.command("CONFIG", "RESETSTAT")
            c.command(*line.split(" "))
            got.append(counts(c))
        ctx.check("counts", got[0] == got[1], f"{line}: pulse {got[0]} redis {got[1]}")

    for c, l in zip(conns, listeners):
        setup(c)
        c.command("CONFIG", "SET", "notify-keyspace-events", "KE$m")
        l.command("PSUBSCRIBE", "__key*")
    for line in ("GET no", "GET s", "MGET no s no2", "HGET no f", "TTL no", "SET no x", "EXISTS no", "TYPE no3", "OBJECT ENCODING no3", "GETDEL no3", "DEL no3", "EXPIRE no3 1", "SUNION no3 t", "INCREX f BYFLOAT 1.5", "INCREX n", "SELECT 1", "GET s"):
        for c in conns:
            c.command(*line.split(" "))
    got = []
    for c, l in zip(conns, listeners):
        c.command("PUBLISH", "__key_end", "x")
        seen = []
        while not seen or b"__key_end" not in seen[-1]:
            seen.append(bytes(l.read_reply_raw()[0]))
        got.append(seen)
    ctx.check("events", got[0] == got[1] and len(got[0]) > 10, f"pulse {got[0]} redis {got[1]}")

    for line in ("PERSIST i", "EXPIRE i 100", "PEXPIREAT i 99999999999999", "BLESS SET i NO-EVICT", "BLESS CLEAR i NO-EVICT", "COPY i i2", "COPY other i", "RENAMENX i other", "RENAMENX other i",
                 "RENAME i i", "SETNX i 1", "SET i 1 NX", "MSETNX i 1 b 2", "GET i", "TTL i", "TYPE i", "EXISTS i", "OBJECT ENCODING i", "DUMP i", "LPUSH i x", "HGET i f", "MGET i", "STRLEN i", "TOUCH i"):
        got = []
        for c in conns:
            c.command("FLUSHALL")
            c.command("SET", "src", "v")
            c.command("SET", "other", "v")
            c.command("RESTORE", "i", "50000" if line.startswith("PERSIST") else "0", c.command("DUMP", "src")[1][1], "IDLETIME", "1000")
            c.command(*line.split(" "))
            idle = plain(c.command("OBJECT", "IDLETIME", "i")[1])
            got.append(idle > 900 if isinstance(idle, int) else idle)
        ctx.check("idle", got[0] == got[1], f"{line}: is old: pulse {got[0]} redis {got[1]}")
    for c in conns + listeners:
        c.close()


@test("events_of_keys", checks=("same",), timeout=60)
def events_of_keys(ctx):
    """The keyspace events of many commands, with those for new and replaced keys and for fields, compared with Redis."""
    lines = """SET q 1|SET q 2|DEL q|SET q 1 GET|SET q 3 KEEPTTL|LPUSH q2 1|SET q2 x|COPY q2 q3|COPY q q3 REPLACE|RENAME q3 q2|RENAME q2 q9|SADD s1 a|SUNIONSTORE q9 s1|SUNIONSTORE q9 s1
SUNIONSTORE q9 none|SUNIONSTORE q9 none|FLUSHALL|SET a 1|LPUSH b 1|COPY a b REPLACE|LPUSH c 1|RENAME c a|SADD d 1|SORT d STORE a|SORT d STORE d|SORT none STORE d
ZADD z 1 a|ZUNIONSTORE z 1 z|ZUNIONSTORE a 1 z|ZRANGESTORE a z 0 -1|ZRANGESTORE d z 5 9|MSET a 1 zz 2 b 3|MSETNX a 1 n1 2|MSETNX n1 1 n2 2|GETSET a 5|GETSET z 5
SETEX a 100 5|PSETEX b1 100000 5|SETNX a 1|SETNX sn 1|INCR a|APPEND a 5|APPEND a2 1|INCRBYFLOAT a 1|INCRBYFLOAT f 1|SETRANGE a 0 b|SETRANGE sr 1 a|SETBIT a 1 1
SETBIT sb 1 1|FLUSHALL|HSET h a 1|HSET h b 1|HSETNX h2 a 1|HINCRBY h3 a 1|HINCRBYFLOAT h4 a 1|HSETEX h5 EX 100 FIELDS 1 a b|HDEL h a b|HGETDEL h2 FIELDS 1 a
HEXPIRE h3 100 FIELDS 1 a|HGETEX h3 PERSIST FIELDS 1 a|HEXPIRE h3 0 FIELDS 1 a|FLUSHALL|SADD s 1 2 3|SMOVE s t 1|SMOVE s t 2|SMOVE t s 1|SPOP t 9|SREM s 1 3|SADD i 1
SINTERSTORE i i|SDIFFSTORE i i i|SET x 1|SADD i 1|SINTERSTORE x i|SMOVE i x 1|FLUSHALL|RPUSH l 1 2 3|LPUSHX no 1|LMOVE l m LEFT LEFT|RPOPLPUSH l l|LPOP m|LTRIM l 5 6
RPUSH l 1|BLMOVE l k LEFT LEFT 1|LINSERT k BEFORE 1 0|LSET k 0 5|LREM k 0 5|LMPOP 1 k LEFT|FLUSHALL|ZADD z 1 a 2 b|ZINCRBY z2 1 a|ZADD z3 INCR 1 a|ZADD z4 XX 1 a
GEOADD g 1 1 a|GEOSEARCHSTORE g g FROMMEMBER a BYRADIUS 1 m|GEOSEARCHSTORE g2 g FROMMEMBER a BYRADIUS 1 m|GEORADIUS g 1 1 10 km STORE g3|ZINTERSTORE z 1 z
ZINTERSTORE nn 1 none|ZPOPMIN z 9|ZREM z2 a|ZREMRANGEBYRANK g 0 -1|FLUSHALL|XADD x 1-1 a 1|XADD x NOMKSTREAM 2-1 a 1|XADD y NOMKSTREAM 2-1 a 1
XGROUP CREATE xg g $ MKSTREAM|XGROUP CREATE x g 0|XREADGROUP GROUP g c STREAMS x >|XACK x g 1-1|XDEL x 1-1|XTRIM x MAXLEN 0|XGROUP DESTROY x g|XSETID x 5-5|FLUSHALL
PFADD p 1|PFADD p 1|PFADD p 2|PFMERGE q p|PFMERGE q p|BITOP NOT b p|BITOP NOT b p|BITOP OR b none|BITFIELD f SET u8 0 1|BITFIELD f GET u8 0|BITFIELD f2 GET u8 0
BITFIELD f INCRBY u8 0 1|FLUSHALL|SET a 1|MOVE a 2|SET a 1|MOVE a 2|SELECT 2|SET b 1|COPY b a DB 0 REPLACE|COPY b zz DB 0|SELECT 0|RENAMENX a a5|EXPIRE a5 100|PERSIST a5
EXPIRE a5 -1|GETDEL a5|SET a 1|GETEX a EX 100|GETEX a PERSIST|GETDEL a|SET a 5|SET a 1|SET b 2|DEL a|SET a 2|LPUSH c 1|FLUSHDB|SELECT 1|UNLINK a b|SELECT 0
FLUSHALL|SET k 1|SET k v IFEQ 1|DELEX k IFEQ v|INCREX n BYINT 5 EX 100|MSETEX 2 e1 1 e2 2 EX 10|MSETEX 2 e1 1 e2 2 EX 10|BLESS SET e1 NO-EVICT|SADD ss a|FLUSHALL|SET n 5
INCREX n BYINT 5|INCREX n BYFLOAT 1.5|INCREX n BYINT 5 EX 5|INCR n|SET e 1|INCRBYFLOAT e 1|GETSET e 3|SETRANGE e 0 1|PFADD p a|SET p x|LPUSH l 1|SET l 1|SETEX l 5 1
SET l 2 KEEPTTL|SET l 2 EX 5 GET|FLUSHALL|HSET h a 1 b 2|HEXPIRE h 100 FIELDS 2 a a|HPERSIST h FIELDS 2 a a|HGETDEL h FIELDS 2 a a|HEXPIRE h 0 FIELDS 2 b b|HSET h a 1 b 2
HDEL h a a b|HIMPORT PREPARE fs z y x|HIMPORT SET h fs 1 2 3|HIMPORT SET h fs 1 2 3|SET hh 1|HGETEX h PXAT 1 FIELDS 1 z|FLUSHALL|SADDEX s EX 100 MEMBERS 2 a b
SADDEX s EX 200 MEMBERS 2 a c|SADDEX s PXAT 9999999999999 MEMBERS 2 a b|SADDEX s PXAT 9999999999999 MEMBERS 3 a b x|SADDEX s KEEPTTL MEMBERS 2 b e|SADDEX s PXAT 1 MEMBERS 3 a c zz|SADDEX s KEEPTTL MEMBERS 1 q|SMOVE s t b|SADD s b|SADD t b|SMOVE s t b|SADD s z|SMOVE s t z
SEXPIRE t 0 MEMBERS 1 z|SREM t b|SADD t 1 2 3|SEXPIRE t 100 MEMBERS 2 1 2|SMOVE t u 1|SMOVE t u 2|SMOVE t u 3|FLUSHALL|RPUSH a 2 1|RPUSH b 1|SORT a STORE b|RPUSH a 5
LMOVE a b LEFT RIGHT|SET x 1|GEOADD g 1 1 a|GEORADIUS g 1 1 10 km STORE x|GEORADIUS g 9 1 10 km STORE x|XADD st 1-1 a 1|SET st 1|COPY st x REPLACE|RENAME st st|RENAME x st
COPY st y|RENAME y y2|SET d2 1|SET d2 2 PXAT 1|SET d3 1 PXAT 1|SET d2 1|EXPIRE d2 0|SETNX d2 5|MSET d2 1 d2 2 d9 1 d9 2|MSETEX 2 d2 1 d2 2 KEEPTTL|SET q 1|SET q 2 NX
SET q 2 XX|SET q2 1 XX|DELEX q|SETBIT bb 1 0|BITFIELD bf SET u8 0 0|HSETEX hx FNX FIELDS 1 a 1|HSETEX hx FNX FIELDS 1 a 1|SET r 1|XGROUP CREATE xs g 0 MKSTREAM
XGROUP CREATECONSUMER xs g c|ZADD z1 1 a|ZUNIONSTORE z2 1 z1|ZDIFFSTORE z2 1 z1|ZINCRBY z3 1 a|ZADD z1 GT CH 5 a|ZADD z9 NX 1 a|ZRANGESTORE zz z1 0 -1|SDIFFSTORE zz none
FLUSHALL|HSET h a 1 b 2 a 3|HSET h a 3|HMSET h a 1 c 2|HSETNX h a 1|HDEL h a zz c a|HSET h x 1 y 2 z 3 w 4 v 5|HEXPIRE h 100 FIELDS 3 x nope y
HEXPIRE h 100 NX FIELDS 2 x z|HPERSIST h FIELDS 3 x w nope|HGETEX h EX 50 FIELDS 2 x nope|HGETEX h PERSIST FIELDS 2 x w|HGETEX h FIELDS 1 x|HGETDEL h FIELDS 2 x nope
HSETEX h EX 10 FIELDS 2 y 1 n 2|HSETEX h KEEPTTL FIELDS 1 y 1|HSETEX h PXAT 1 FIELDS 2 y 1 n 2|HEXPIREAT h 1 FIELDS 2 z w|HSET h a 1 b 2 c 3|HSET k~nl f 1
HSET k~nl g~nh 1 i 2|HINCRBY h c 1|HINCRBYFLOAT h c 1|HGETALL h|DEL h|SADD s a b a|SADD s a c|SREM s a z|SEXPIRE s 100 MEMBERS 1 b|SPERSIST s MEMBERS 1 b|SADD t 1
SMOVE t s 1|SPOP s 1|SPOP s 9|ZADD z 1 a|RPUSH l 1|HSET h a 1|HSET h b 1|FLUSHALL""".replace("\n", "|").split("|")
    got = []
    for srv in (ctx.start_target(), ctx.start_redis()):
        with ctx.conn(srv) as c, ctx.conn(srv) as l:
            expect_raw(c, ("CONFIG", "SET", "notify-keyspace-events", "KEAnocmSTIV"), b"+OK\r\n")
            l.command("PSUBSCRIBE", "__*")
            # A key and a field that expired but are still there. No sweep comes in between often enough to matter.
            for line in lines + ["SET late 1 PX 1", "SET late 2", "HSET dying f 1 g 2", "HPEXPIRE dying 1 FIELDS 1 f", "HLEN dying"]:
                raw, _ = c.command(*[w.replace("~n", "\n") for w in line.split(" ")])
                if " PX 1" in line or "HPEXPIRE dying" in line:
                    time.sleep(0.02)
                c.command("PUBLISH", "__end", "x")
                seen = []
                while not seen or b"__end" not in seen[-1]:
                    seen.append(bytes(l.read_reply_raw()[0]))
                got.append((line, raw, seen[:-1]))
    half = len(got) // 2
    for mine, theirs in zip(got[:half], got[half:]):
        ctx.check("same", mine == theirs, f"pulse {mine} redis {theirs}")
    ctx.check("same", sum(len(seen) for _, _, seen in got[:half]) > 500, "too few events")


@test("blocking_timeouts", checks=("same",), timeout=60)
def blocking_timeouts(ctx):
    """Which timeouts the blocking commands take, refuse, or end after a moment, compared with Redis."""
    servers = [ctx.start_target(), ctx.start_redis()]
    values = """9000000001 1e10 9e15 9.22e15 9.23e15 1e19 inf -inf 1e400 1e4000 1e5000 1e-400 1e-5000 0x1 0x1p-7 0x 0x0 -0x1p-10 0 -0 -0.0001 -0.001 -0.0011 -0.00100000000000000001
        -0.001000000000000000000001 -0.002 -1 -1e19 1a 1e nan 0.00001 .02 9223372036854775""".split()
    commands = [("BLPOP", "no", v) for v in values + ["", " 1", "1 ", "1\0"]]
    commands += [c for v in ("1e10", "0x1p-7", "-0.0001", "1e19", "x") for c in (("BRPOP", "no", v), ("BLMOVE", "a", "b", "LEFT", "RIGHT", v), ("BRPOPLPUSH", "a", "b", v), ("BLMPOP", v, "1", "a", "LEFT"),
                                                                              ("BZPOPMIN", "a", v), ("BZPOPMAX", "a", v), ("BZMPOP", v, "1", "a", "MIN"))]

    def ask(srv):
        socks = []
        for command in commands:
            s = socket.create_connection((srv.host, srv.port), timeout=5.0)
            s.sendall(resp(*command))
            socks.append(s)
        time.sleep(0.5)
        got = []
        for s in socks:
            s.setblocking(False)
            try:
                got.append(s.recv(1000))
            except BlockingIOError:
                got.append("waits")
            s.close()
        return got

    for command, ours, theirs in zip(commands, *map(ask, servers)):
        ctx.check("same", ours == theirs, f"{command}: pulse {ours!r} redis {theirs!r}")


@test("lcs_memory", checks=("bounded", "refused", "alive", "close"), pulse_only=True, timeout=60)
def lcs_memory(ctx):
    """LCS takes little for a short string and a long one, and refuses what can't be allocated."""
    srv = ctx.start_target()
    c = ctx.conn(srv, timeout=30.0)
    c.command("SET", "one", "x")
    c.command("SET", "big", bytes(random.Random(1).randbytes(20_000_000)))
    before = read_rss_bytes(srv.proc.pid)
    peak = lambda: int(re.search(r"VmHWM:\s+(\d+)", open(f"/proc/{srv.proc.pid}/status").read())[1]) * 1024
    r = c.command("LCS", "one", "big", "LEN")[0]
    # Up to one bit a byte for each row, and there are three. The string is copied too.
    ctx.check("bounded", r == b":1\r\n" and peak() - before < 100_000_000, f"{r!r}, from {before} to {peak()}")
    c.close()

    srv = ctx.start_target()
    resource.prlimit(srv.proc.pid, resource.RLIMIT_AS, (40_000_000_000, 40_000_000_000))
    c = ctx.conn(srv, timeout=30.0)
    c.command("CONFIG", "SET", "proto-max-bulk-len", str(2**63 - 1))
    c.command("SET", "a", "x" * 3_000_000)
    c.command("SET", "b", "y" * 3_000_000)
    r = c.command("LCS", "a", "b")[0]
    ctx.check("refused", r == b"-ERR Insufficient memory, failed allocating transient memory for LCS\r\n", repr(r)[:200])
    ctx.check("alive", c.command("PING")[0] == b"+PONG\r\n")
    c.close()

    # Around the limit it answers or refuses, but it goes on. All 256 bytes are in both strings.
    srv = ctx.start_target()
    c = ctx.conn(srv, timeout=30.0)
    size = lambda: int(re.search(r"VmSize:\s+(\d+)", open(f"/proc/{srv.proc.pid}/status").read())[1]) * 1024
    n, table, start = 8_000_000, 258 * 1_000_000, size()
    c.command("CONFIG", "SET", "proto-max-bulk-len", str(2**40))
    c.command("SET", "a", bytes(range(256)))
    c.command("SET", "b", random.Random(1).randbytes(n))
    got = []
    for factor in (0.5, 1.0, 1.05, 1.1, 1.2, 1.4, 2.0):
        resource.prlimit(srv.proc.pid, resource.RLIMIT_AS, (int(start + 2 * n + factor * table), resource.RLIM_INFINITY))
        time.sleep(0.3)
        got.append(c.command("LCS", "a", "b", "LEN")[0])
    ctx.check("close", got[0].startswith(b"-ERR Insufficient") and got[-1] == b":256\r\n" and c.command("PING")[0] == b"+PONG\r\n", repr(got))
    c.close()


@test("startup_settings", checks=("file", "errors", "names", "debug", "users"), timeout=60)
def startup_settings(ctx):
    """A configuration file and options, compared with Redis."""
    path = os.path.join(ctx.tmpdir, "redis.conf")

    def write(name, text):
        with open(os.path.join(ctx.tmpdir, name), "w") as f:
            f.write(text)
        return os.path.join(ctx.tmpdir, name)

    more = write("more.conf", "save 7 8\nsave 9 10\nslowlog-max-len 5\nmaxmemory 7mb")
    write("redis.conf", f"# a comment\n\nMAXMEMORY 5mb\nrequirepass 'a \\' b'\ninclude {more}\nsave 1 2\nsave 3 4\nsave 5 6\nhash-max-ziplist-entries 7\n"
          'proc-title-template "\\x41\\n\\"q"\nclient-output-buffer-limit replica 1k 2 3\n')
    program = [PULSE_BIN] if PULSE_BIN else [REDIS_SERVER]
    got = []
    for binary in (program[0], REDIS_SERVER):
        port = free_port()
        proc = subprocess.Popen([binary, path, "--port", str(port), "--bind", "127.0.0.1", "--slowlog-max-len", "9", "--notify-keyspace-events", "KEA", "--dir", "./", "--hz", "0", "--replicaof", "no", "one"],
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=ctx.tmpdir)
        try:
            wait_until(lambda: raw_answers("127.0.0.1", port))
            c = Conn("127.0.0.1", port)
            c.command("AUTH", "a ' b")
            flat = plain(c.command("CONFIG", "GET", "*")[1])
            values = dict(zip(flat[::2], flat[1::2]))
            values.pop("port")
            values["file"] = re.search(rb"config_file:(.*)\r", c.command("INFO", "server")[1][1])[1].decode()
            got.append(values)
            c.close()
        finally:
            proc.kill()
            proc.wait()
    # Whether Redis has these depends on how it was built.
    for name in ("repl-compression", "repl-compression-max-latency"):
        for values in got:
            values.pop(name, None)
    ctx.check("file", got[0] == got[1] and got[0]["slowlog-max-len"] == "9" and got[0]["maxmemory"] == "7340032" and got[0]["save"] == "5 6",
              f"{set(got[0].items()) ^ set(got[1].items())}")

    for text in ("save 1 2\nsave 3 4", "save 1 2\nsave ''\nsave 3 4", f"save 1 2\ninclude {more}", f"include {more}"):
        r = []
        for binary in (program[0], REDIS_SERVER):
            port = free_port()
            proc = subprocess.Popen([binary, write("save.conf", text), "--port", str(port)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=ctx.tmpdir)
            try:
                wait_until(lambda: raw_answers("127.0.0.1", port))
                c = Conn("127.0.0.1", port)
                r.append(plain(c.command("CONFIG", "GET", "save")[1]))
                c.close()
            finally:
                proc.kill()
                proc.wait()
        ctx.check("file", r[0] == r[1], f"{text}: {r}")

    # Users, before and after the setting that says which channels a new one may use.
    users = write("users.conf", "user a on >p ~a* +get (+set ~b)\nacl-pubsub-default allchannels\nuser b on nopass allkeys +@all -@admin\nuser default on >q +@all ~* &*\n")
    r = []
    for binary in (program[0], REDIS_SERVER):
        port = free_port()
        proc = subprocess.Popen([binary, users, "--port", str(port)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=ctx.tmpdir)
        try:
            wait_until(lambda: raw_answers("127.0.0.1", port))
            c = Conn("127.0.0.1", port)
            r.append([c.command(*args.split(" "))[0] for args in ("PING", "AUTH q", "ACL LIST", "CONFIG GET requirepass", "AUTH a p", "GET a", "GET b", "SET b 1", "PING", "AUTH b x", "ACL WHOAMI", "FLUSHALL")])
            c.close()
        finally:
            proc.kill()
            proc.wait()
    ctx.check("users", r[0] == r[1], f"{r}")

    def refusal(*command):
        p = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, cwd=ctx.tmpdir, timeout=10)
        found = re.search(rb"at line \d+\n>>> .*\n.*|Can't open .*|can't open .*", p.stdout)
        return p.returncode, found and found[0]

    for args in (["--port", "x"], ["--port", "65536"], ["--port"], ["--databases", "0"], ["--maxmemory", "1x"], ["--appendfsync", "never"], ["--save", "1"], ["--requirepass"],
                 ["--maxmemory", "1", "2"], [write("bad1", "port 0\nmaxmemory 'a'b\n")], [write("bad2", "port 0 # comment\n")], [write("bad3", "port 0\ninclude /nope\n")],
                 [write("bad6", "port 0\nuser a on\nuser a off\n")], [write("bad7", "port 0\nuser\n")]):
        ours, theirs = refusal(program[0], *args), refusal(REDIS_SERVER, *args)
        ctx.check("errors", ours == theirs and ours[0] == 1 and ours[1], f"{args}: {ours} {theirs}")

    # Redis words these two differently, one of them in its log.
    for text, why in (("user a +nope", b"Unknown command or category name in ACL"), ("user a (+get", b"Unmatched parenthesis in selector definition")):
        p = subprocess.run([program[0], write("bad4", f"port 0\n{text}\n")], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, timeout=10)
        ctx.check("users", p.returncode == 1 and (why in p.stdout or not PULSE_BIN), f"{text}: {p.returncode} {p.stdout}")

    # Two names for one setting, and what only the start can set.
    conns = [ctx.conn(ctx.start_target(["--enable-debug-command", "yes"])), ctx.conn(ctx.start_redis(["--enable-debug-command", "yes"]))]
    try:
        for args in ("CONFIG SET hash-max-ziplist-entries 9", "CONFIG GET hash-max-listpack-entries", "CONFIG SET slave-read-only yes replica-read-only yes",
                     "CONFIG SET enable-debug-command no", "CONFIG SET client-output-buffer-limit normal", "CONFIG SET notify-keyspace-events xKEg", "CONFIG GET notify-keyspace-events"):
            ours, theirs = (c.command(*args.split(" "))[0] for c in conns)
            ctx.check("names", ours == theirs, f"{args}: {ours} {theirs}")
        for args in ("DEBUG", "DEBUG X", "DEBUG SLEEP 0.001", "DEBUG ERROR hi", "DEBUG POPULATE 3 p 10", "GET p:2", "DEBUG PROTOCOL map", "DEBUG QUICKLIST-PACKED-THRESHOLD 4gb", "DEBUG REPLYBUFFER PEAK-RESET-TIME 1", "WATCH w:0", "DEBUG POPULATE 1 w", "MULTI", "EXEC", "CONFIG SET hz 1000", "CONFIG GET hz", "DEBUG SET-ACTIVE-EXPIRE 0"):
            ours, theirs = (c.command(*args.split(" "))[0] for c in conns)
            ctx.check("debug", ours == theirs, f"{args}: {ours} {theirs}")
    finally:
        for c in conns:
            c.close()


@test("memory", checks=("limit", "evicted", "replies", "stats", "aof"), timeout=60)
def memory(ctx):
    """maxmemory, eviction and MEMORY, compared with Redis but for the numbers."""
    aof = os.path.join(ctx.tmpdir, "memory.aof")
    servers = [ctx.start_target(["--aof", aof] if PULSE_BIN else []), ctx.start_redis()]
    conns = [ctx.conn(srv) for srv in servers]
    others = [ctx.conn(srv) for srv in servers]
    lines = [ctx.conn(srv) for srv in servers]

    def both(check, *args, who=conns):
        ours, theirs = (c.command(*args)[0] for c in who)
        ctx.check(check, ours == theirs, f"{args}: pulse {ours} redis {theirs}")
        return ours

    def info(c, field):
        return int(re.search(rb"\n" + field.encode() + rb":(\d+)", c.command("INFO", "everything")[1][1])[1])

    try:
        # At the limit without a policy, what needs memory is refused and the rest works.
        both("limit", "SET", "k", "v")
        both("limit", "MULTI")
        both("limit", "SET", "x", "1")
        both("limit", "CONFIG", "SET", "maxmemory", "1", who=others)
        for command in ("EXEC", "SET a 1", "GET k", "APPEND k v", "LPUSH l 1", "DEL nokey", "EXPIRE k 100", "PERSIST k", "MULTI", "SET a 1", "EXEC", "MULTI", "GET k", "DEL a", "EXEC",
                        "CONFIG SET maxmemory-policy volatile-lru", "SET a 1", "DBSIZE", "PUBLISH c x"):
            both("limit", *command.split(" "))
        # With one, keys go before the next command runs: events, transactions and the log know.
        both("evicted", "CONFIG", "SET", "maxmemory", "0")
        both("evicted", "SET", "stays", "1")
        both("evicted", "BLESS", "SET", "stays", "NO-EVICT")
        both("evicted", "WATCH", "k")
        both("evicted", "MULTI")
        both("evicted", "PING")
        both("evicted", "CONFIG", "SET", "notify-keyspace-events", "KEA", "maxmemory-policy", "allkeys-lru", who=others)
        both("evicted", "SUBSCRIBE", "__keyevent@0__:evicted", who=lines)
        both("evicted", "CONFIG", "SET", "maxmemory", "1", who=others)
        both("evicted", "DBSIZE", who=others)
        both("evicted", "EXEC")
        ours, theirs = (c.read_reply_raw()[0] for c in lines)
        ctx.check("evicted", ours == theirs and ours.endswith(b"$1\r\nk\r\n"), f"{ours} {theirs}")
        for field in ("evicted_keys", "blessed_keys"):
            ctx.check("evicted", info(conns[0], field) == info(conns[1], field) == 1, field)
        both("evicted", "SET", "a", "1")
        both("evicted", "CONFIG", "SET", "maxmemory", "0")
        # A client that tracks the key it reads hears that it went before it gets the reply.
        for mode in ("", "BCAST", "NOLOOP"):
            both("evicted", "SET", "t", "1")
            for c in others:
                c.command("HELLO", "3")
                c.command("CLIENT", "TRACKING", "ON", *mode.split())
            both("evicted", "GET", "t", who=others)
            both("evicted", "CONFIG", "SET", "maxmemory", "1")
            for c in others:
                c.send(resp("GET", "t"))
            for _ in range(2):
                ours, theirs = (c.read_reply_raw()[0] for c in others)
                ctx.check("evicted", ours == theirs, f"tracking {mode}: {ours} {theirs}")
            both("evicted", "CLIENT", "TRACKING", "OFF", who=others)
            both("evicted", "CONFIG", "SET", "maxmemory", "")
        # The same for CLIENT REPLY, which has a way of its own, and for one that hears for two others.
        both("evicted", "SET", "t", "1")
        both("evicted", "CLIENT", "TRACKING", "ON", who=others)
        both("evicted", "GET", "t", who=others)
        both("evicted", "CONFIG", "SET", "maxmemory", "1")
        for c in others:
            c.send(resp("CLIENT", "REPLY", "ON"))
        for _ in range(2):
            ours, theirs = (c.read_reply_raw()[0] for c in others)
            ctx.check("evicted", ours == theirs, f"CLIENT REPLY: {ours} {theirs}")
        both("evicted", "PING")
        both("evicted", "CONFIG", "SET", "maxmemory", "0")
        both("evicted", "SET", "t", "1")
        for srv, c in zip(servers, others):
            to = c.command("CLIENT", "ID")[1][1].decode()
            readers = [ctx.conn(srv) for _ in range(2)]
            for r in readers:
                r.command("CLIENT", "TRACKING", "ON", "REDIRECT", str(to))
                r.command("GET", "t")
            lines += readers
        both("evicted", "CONFIG", "SET", "maxmemory", "1")
        for c in others:
            c.send(resp("PING"))
        for _ in range(3):
            ours, theirs = (c.read_reply_raw()[0] for c in others)
            ctx.check("evicted", ours == theirs, f"REDIRECT: {ours} {theirs}")
        both("evicted", "CONFIG", "SET", "maxmemory", "0")
        # Nothing goes during a pause.
        both("evicted", "SET", "p", "1")
        both("evicted", "CLIENT", "PAUSE", "60000", "WRITE")
        both("evicted", "CONFIG", "SET", "maxmemory", "1")
        both("evicted", "GET", "p")
        both("evicted", "CONFIG", "SET", "maxmemory", "0")
        both("evicted", "CLIENT", "UNPAUSE")
        for command in ("MEMORY", "MEMORY X", "MEMORY HELP", "MEMORY PURGE", "MEMORY USAGE", "MEMORY USAGE nokey", "MEMORY USAGE stays SAMPLES", "MEMORY USAGE stays SAMPLES -1",
                        "MEMORY USAGE stays SAMPLES x", "MEMORY USAGE stays X 1", "MEMORY USAGE stays SAMPLES 0 X", "MEMORY STATS x", "MEMORY DOCTOR"):
            both("replies", *command.split(" "))
        names = []
        for c in conns:
            c.command("SELECT", "3")
            c.command("SET", "b", "1")
            names.append(plain(c.command("MEMORY", "STATS")[1])[::2])
        ctx.check("stats", names[0] == names[1] and "db.3" in names[0], f"{names}")
        # Many keys at a small limit: it holds, and nothing is refused.
        for c in conns:
            c.command("FLUSHALL")
            limit = info(c, "used_memory") + 3_000_000
            c.command("CONFIG", "SET", "maxmemory", str(limit))
            for start in range(0, 20_000, 500):
                c.send(b"".join(resp("SET", f"key:{i}", "x" * 500) for i in range(start, start + 500)))
                ctx.check("limit", all(c.read_reply_raw()[0] == b"+OK\r\n" for _ in range(500)), "SET")
            # The buffers of this connection count too, and shrink later.
            size, used = c.command("DBSIZE")[1], info(c, "used_memory") - info(c, "mem_not_counted_for_evict")
            ctx.check("limit", used < limit + 200_000 and info(c, "evicted_keys") > 10_000, f"used {used} of {limit}, keys {size}")
        # With less room keys go without any command, and about the right number of them.
        for c in conns:
            size = int(c.command("DBSIZE")[1][1])
            c.command("CONFIG", "SET", "maxmemory", str(info(c, "used_memory_startup") + 2_000_000))
        time.sleep(1.5)
        for c in conns:
            left = int(c.command("DBSIZE")[1][1])
            ctx.check("limit", size / 4 < left < size, f"{left} keys left of {size}")
            ctx.check("limit", c.command("SET", "one", "more")[0] == b"+OK\r\n", "SET after that")
        if PULSE_BIN:
            conns[0].command("CONFIG", "SET", "maxmemory", "0")
            keys = sorted(conns[0].command("KEYS", "*")[0].split(b"\r\n"))
            servers[0].stop()
            again = ctx.conn(ctx.start_target(["--aof", aof]))
            # Loading allocates more than the keys take, as the log has those that went.
            after = info(again, "used_memory")
            ctx.check("aof", after < used + 500_000, f"used {after} after a restart, {used} before")
            again.command("SELECT", "3")
            ctx.check("aof", sorted(again.command("KEYS", "*")[0].split(b"\r\n")) == keys, "the same keys after a restart")
            again.close()
    finally:
        for c in conns + others + lines:
            c.close()


def own_address():
    """An address of this machine that is not the loopback one, or None."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as u:
        try:
            u.connect(("192.0.2.1", 9))  # Sends nothing.
            address = u.getsockname()[0]
        except OSError:
            return None
    return None if address.startswith("127.") else address


@test("protected_mode", checks=("option_wins", "denied", "allowed", "counted"), timeout=30)
def protected_mode(ctx):
    """Without a password only clients of this machine get in, compared with Redis."""
    address = own_address()
    conf = os.path.join(ctx.tmpdir, "bind.conf")
    with open(conf, "w") as f:
        f.write("bind 0.0.0.0\n")
    ours = PULSE_BIN or REDIS_SERVER
    for binary in (ours, REDIS_SERVER):
        host = "--host" if binary == PULSE_BIN else "--bind"
        for extra in ([], [host, "127.0.0.1"]):
            port = free_port()
            proc = subprocess.Popen([binary, conf, "--port", str(port), "--maxclients", "2", "--dir", ctx.tmpdir] + extra,
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=ctx.tmpdir)
            c = None
            try:
                wait_until(lambda: raw_answers("127.0.0.1", port))
                c = Conn("127.0.0.1", port)
                if extra:
                    ctx.check("option_wins", not (address and raw_answers(address, port)), "listens on 127.0.0.1 only")
                    continue
                if address:
                    with Conn(address, port) as far:
                        ctx.check("denied", far.read_reply_raw()[0].startswith(b"-DENIED Redis is running in protected mode"), "no password")
                    # One that hung up before it was accepted has no address any more. What it sent must not run.
                    proc.send_signal(signal.SIGSTOP)
                    for i in range(5):
                        gone = socket.create_connection((address, port))
                        gone.sendall(resp("SET", f"sneaked:{i}", "1"))
                        gone.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                        gone.close()
                    proc.send_signal(signal.SIGCONT)
                    time.sleep(0.2)
                    ctx.check("denied", c.command("DBSIZE")[0] == b":0\r\n", "nothing written")
                    c.command("CONFIG", "RESETSTAT")
                    c.command("CONFIG", "SET", "protected-mode", "no")
                    with Conn(address, port) as far:
                        ctx.check("allowed", far.command("PING")[0] == b"+PONG\r\n", "protected-mode no")
                    c.command("CONFIG", "SET", "protected-mode", "yes", "requirepass", "x")
                    with Conn(address, port) as far:
                        ctx.check("allowed", far.command("PING")[0].startswith(b"-NOAUTH"), "a password")
                    c.command("CONFIG", "SET", "requirepass", "")
                refused = lambda: int(re.search(rb"rejected_connections:(\d+)", c.command("INFO", "stats")[1][1])[1])
                wait_until(lambda: c.command("INFO", "clients")[1][1].count(b"connected_clients:1\r") == 1)
                before = refused()
                ctx.check("counted", before == 0, f"{before}")
                with Conn("127.0.0.1", port) as second, Conn("127.0.0.1", port) as third:
                    ctx.check("counted", third.read_reply_raw()[0] == b"-ERR max number of clients reached\r\n" and refused() == before + 1, "maxclients")
                c.command("CONFIG", "RESETSTAT")
                ctx.check("counted", refused() == 0, "RESETSTAT")
            finally:
                if c:
                    c.close()
                proc.kill()
                proc.wait()


def raw_answers(host, port):
    """Whether a server listens there, also one that wants a password."""
    try:
        with socket.create_connection((host, port), timeout=0.3) as s:
            s.settimeout(0.3)
            s.sendall(resp("PING"))
            return len(s.recv(64)) > 0
    except OSError:
        return False


@test("info_fields", checks=("sections", "fields", "values"), timeout=30)
def info_fields(ctx):
    """INFO has the fields of Redis, in its order."""
    conns = [ctx.conn(ctx.start_target()), ctx.conn(ctx.start_redis())]
    try:
        for args in ("INFO", "INFO all", "INFO everything", "INFO server nope CPU", "INFO nope"):
            ours, theirs = ([line for line in c.command(*args.split(" "))[1][1].split(b"\r\n") if line[:1] == b"#"] for c in conns)
            ctx.check("sections", ours == theirs, f"{args}: {ours} {theirs}")
        for section in ("server", "clients", "persistence", "threads", "stats", "replication", "cpu", "modules", "cluster", "keyspace"):
            ours, theirs = ([line.split(b":")[0] for line in c.command("INFO", section)[1][1].split(b"\r\n")] for c in conns)
            ctx.check("fields", ours == theirs, f"{section}: {set(ours) ^ set(theirs)}")
        for c in conns:
            for _ in range(50):
                c.command("PING")
            fields = dict(line.split(b":", 1) for line in c.command("INFO", "everything")[1][1].split(b"\r\n") if b":" in line)
            ctx.check("values", int(fields[b"total_net_input_bytes"]) >= 700 and int(fields[b"total_reads_processed"]) >= 50
                      and int(fields[b"process_id"]) > 1 and len(fields[b"run_id"]) == 40 and float(fields[b"used_cpu_user"]) >= 0, f"{fields}")
    finally:
        for c in conns:
            c.close()


def client_id(conn):
    raw, _ = conn.command("CLIENT", "ID")
    return int(raw[1:])


@test("client_no_touch", checks=("idle",), timeout=20)
def client_no_touch(ctx):
    """Commands of a client with NO-TOUCH don't count as a use of a key, but for TOUCH."""
    with ctx.conn(ctx.start_target()) as c:
        def idle():
            return int(c.command("OBJECT", "IDLETIME", "k")[0][1:])

        def in_exec(*args):
            c.command("MULTI")
            c.command(*args)
            c.command("EXEC")

        c.command("SET", "k", "1")
        time.sleep(2.1)
        c.command("CLIENT", "NO-TOUCH", "ON")
        c.command("GET", "k")
        in_exec("GET", "k")
        got = [idle()]
        in_exec("TOUCH", "k")
        got.append(idle())
        time.sleep(2.1)
        got.append(idle())
        c.command("TOUCH", "k")
        got.append(idle())
        c.command("CLIENT", "NO-TOUCH", "OFF")
        # Redis counts in whole seconds.
        ctx.check("idle", got[0] >= 1 and got[1] <= 1 and got[2] >= 1 and got[3] <= 1 and got[1] < got[0] and got[3] < got[2], f"{got}")


def tracking_stats(conn):
    """How many keys, readers of keys and prefixes CLIENT TRACKING remembers."""
    info = conn.command("INFO", "stats")[1][1].decode()
    return [int(re.search(rf"tracking_total_{name}:(\d+)", info)[1]) for name in ("keys", "items", "prefixes")]


@test("client_tracking", checks=("stats", "limit", "flags", "together"), timeout=30)
def client_tracking(ctx):
    """What clients.txt can't show of CLIENT TRACKING: what it remembers, and who hears of a hot key."""
    srv = ctx.start_target()
    with ctx.conn(srv) as a, ctx.conn(srv) as b, ctx.conn(srv) as c:
        for x in (a, b):
            x.command("HELLO", "3")
            x.command("CLIENT", "TRACKING", "ON")
        for k in ("k1", "k2", "k3"):
            a.command("GET", k)
        b.command("MGET", "k1", "k4", "k1")
        a.command("GET", "k1")
        ctx.check("stats", tracking_stats(c) == [4, 5, 0], f"{tracking_stats(c)}")
        b.command("CLIENT", "TRACKING", "OFF")
        b.command("CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "x", "PREFIX", "yy")
        ctx.check("stats", tracking_stats(c) == [4, 5, 2], f"{tracking_stats(c)}")
        b.command("CLIENT", "TRACKING", "OFF")
        c.command("SET", "k1", "1")
        ctx.check("stats", tracking_stats(c) == [3, 3, 0], f"{tracking_stats(c)}")
        want = b">2\r\n$10\r\ninvalidate\r\n*1\r\n$2\r\n"
        ctx.check("stats", a.read_exact(len(want) + 4) == want + b"k1\r\n")
        # k4 has no reader left, so whether that or k2 and k3 go, one message at least comes.
        c.command("CONFIG", "SET", "tracking-table-max-keys", "1")
        c.command("PING")
        ctx.check("limit", tracking_stats(c)[0] == 1, f"{tracking_stats(c)}")
        got = a.read_exact(len(want) + 4)
        ctx.check("limit", got[:-4] == want and got[-4:] in (b"k2\r\n", b"k3\r\n"), f"{got}")
        c.command("CONFIG", "SET", "tracking-table-max-keys", "1000000")
        number = client_id(b)
        b.command("CLIENT", "TRACKING", "ON", "BCAST", "REDIRECT", client_id(c))
        b.command("CLIENT", "NO-TOUCH", "ON")
        b.command("SUBSCRIBE", "x")
        entry = client_fields(c, "LIST", "ID", number)[0]
        ctx.check("flags", (entry["flags"], entry["redir"]) == ("PtBT", str(client_id(c))), f"{entry}")
        c.command("FLUSHALL")
    # Many readers of one key hear of it once each, whatever order they came and went in.
    conns = [ctx.conn(srv) for _ in range(120)]
    try:
        for i, x in enumerate(conns):
            x.command("HELLO", "3")
            x.command("CLIENT", "TRACKING", "ON")
        order = conns * 2
        random.Random(5).shuffle(order)
        for x in order:
            x.command("GET", "hot")
        for x in conns[::3]:
            x.close()
        rest = [x for i, x in enumerate(conns) if i % 3]
        with ctx.conn(srv) as c:
            c.command("SET", "hot", "1")
            c.command("SET", "hot", "2")
            ctx.check("together", tracking_stats(c)[:2] == [0, 0], f"{tracking_stats(c)}")
        want = b">2\r\n$10\r\ninvalidate\r\n*1\r\n$3\r\nhot\r\n+PONG\r\n"
        for x in rest:
            x.send(resp("PING"))
            got = x.read_exact(len(want))
            ctx.check("together", got == want, f"{got}")
    finally:
        for x in conns:
            x.close()


@test("client_registry", checks=("fields", "order", "unblock", "postponed", "killed", "empty"))
def client_registry(ctx):
    srv = ctx.start_target()
    with ctx.conn(srv) as a, ctx.conn(srv) as b, ctx.conn(srv) as c:
        b.command("CLIENT", "SETNAME", "bee")
        b.command("CLIENT", "SETINFO", "LIB-NAME", "lib")
        b.command("SELECT", "3")
        b.command("WATCH", "k", "l")
        b.command("MULTI")
        b.command("GET", "k")
        ids = [client_id(a), client_id(c)]
        entry = next(e for e in client_fields(a) if e["name"] == "bee")
        want = {"addr": "%s:%d" % b.sock.getsockname(), "laddr": "%s:%d" % b.sock.getpeername(), "db": "3", "multi": "1",
                "watch": "2", "flags": "x", "cmd": "get", "lib-name": "lib", "resp": "2", "tot-cmds": "5", "age": "0"}
        got = {k: entry[k] for k in want}
        ctx.check("fields", got == want, f"{got} instead of {want}")
        a.command("SELECT", "3")
        a.command("SET", "k", "1")
        flags = client_fields(a, "LIST", "ID", entry["id"])[0]
        ctx.check("fields", (flags["flags"], flags["watch"]) == ("xd", "0"), f"after a watched key changed: {flags}")
        order = [e["id"] for e in client_fields(a, "LIST", "ID", ids[1], ids[0], 999999, ids[1])]
        ctx.check("order", order == [str(ids[1]), str(ids[0]), str(ids[1])], f"{order}")
        for how, reply in (("TIMEOUT", b"*-1\r\n"), ("ERROR", b"-UNBLOCKED client unblocked via CLIENT UNBLOCK\r\n")):
            c.send(resp("BLPOP", "none", "0") + resp("ECHO", "next"))
            wait_until(lambda: client_fields(a, "LIST", "ID", ids[1])[0]["flags"] == "b")
            replies = [a.command("CLIENT", "UNBLOCK", ids[1], how)[0] for _ in range(2)]
            ctx.check("unblock", replies == [b":1\r\n", b":0\r\n"], f"{replies}")
            ctx.check("unblock", c.read_exact(len(reply) + 10) == reply + b"$4\r\nnext\r\n", how)
        # That works after a pause held it back, and without a reply when it asked for none.
        a.command("CLIENT", "PAUSE", "60000", "WRITE")
        c.send(resp("DEL", "none"))
        wait_until(lambda: client_fields(a, "LIST", "ID", ids[1])[0]["flags"] == "b")
        a.command("CLIENT", "UNPAUSE")
        ctx.check("unblock", c.read_exact(4) == b":0\r\n")
        c.send(resp("BLPOP", "none", "0") + resp("CLIENT", "REPLY", "SKIP") + resp("BLPOP", "none", "0") + resp("ECHO", "next"))
        for reply in (b"*-1\r\n", b"$4\r\nnext\r\n"):
            wait_until(lambda: client_fields(a, "LIST", "ID", ids[1])[0]["flags"] == "b")
            got = a.command("CLIENT", "UNBLOCK", ids[1])[0]
            ctx.check("unblock", got == b":1\r\n", f"{got} before {reply}")
            ctx.check("unblock", c.read_exact(len(reply)) == reply, f"{reply}")
        # One whose key came during a pause only waits for the end of that.
        a.command("SELECT", "0")
        c.send(resp("BLPOP", "q", "0"))
        wait_until(lambda: client_fields(a, "LIST", "ID", ids[1])[0]["flags"] == "b")
        a.send(resp("MULTI") + resp("RPUSH", "q", "1") + resp("CLIENT", "PAUSE", "60000", "WRITE") + resp("EXEC"))
        a.read_exact(len(b"+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n:1\r\n+OK\r\n"))
        ctx.check("unblock", a.command("CLIENT", "UNBLOCK", ids[1])[0] == b":0\r\n", "its key was there")
        a.command("CLIENT", "UNPAUSE")
        ctx.check("unblock", c.read_exact(18) == b"*2\r\n$1\r\nq\r\n$1\r\n1\r\n", "the value after the pause")
        # A client whose command a pause holds back is not blocked, and the command dies with it.
        a.command("CLIENT", "PAUSE", "60000", "WRITE")
        c.send(resp("SET", "late", "1"))
        wait_until(lambda: client_fields(a, "LIST", "ID", ids[1])[0]["flags"] == "b")
        ctx.check("postponed", a.command("CLIENT", "UNBLOCK", ids[1])[0] == b":0\r\n")
        ctx.check("killed", a.command("CLIENT", "KILL", "ADDR", "%s:%d" % c.sock.getsockname())[0] == b":1\r\n")
        a.command("CLIENT", "UNPAUSE")
        ctx.check("killed", a.command("EXISTS", "late")[0] == b":0\r\n")
        try:
            c.read_exact(1)
            ctx.check("killed", False, "the connection is still open")
        except ConnClosed:
            pass
    # Clients that come, go, wait and kill each other at random leave nothing behind.
    end = time.time() + 4

    def visitor(seed):
        rng = random.Random(seed)
        while time.time() < end:
            with socket.create_connection((srv.host, srv.port), timeout=5) as s:
                s.settimeout(0.01)
                for _ in range(rng.randrange(12)):
                    name = rng.choice("abc")
                    args = rng.choice((
                        ("CLIENT", "KILL", "ID", rng.randrange(1, 3000)), ("CLIENT", "KILL", "TYPE", "pubsub"),
                        ("CLIENT", "UNBLOCK", rng.randrange(1, 3000)), ("CLIENT", "PAUSE", 3, rng.choice(("ALL", "WRITE"))),
                        ("CLIENT", "LIST"), ("SUBSCRIBE", name), ("PSUBSCRIBE", name + "*"), ("SSUBSCRIBE", name),
                        ("UNSUBSCRIBE",), ("SUNSUBSCRIBE", name), ("PUBLISH", name, "x"), ("SPUBLISH", name, "x"),
                        ("BLPOP", name, "0"), ("LPUSH", name, "x"), ("DEL", name), ("WATCH", name), ("MULTI",), ("EXEC",),
                        ("RESET",), ("CLIENT", "REPLY", "SKIP"), ("HELLO", rng.choice("23")), ("GET", name), ("FLUSHALL",),
                        ("CLIENT", "TRACKING", "ON"), ("CLIENT", "TRACKING", "ON", "REDIRECT", rng.randrange(1, 3000)),
                        ("CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", name), ("CLIENT", "TRACKING", "OFF")))
                    try:
                        s.sendall(resp(*args))
                        s.recv(1 << 20)
                    except socket.timeout:
                        pass
                    except OSError:
                        break

    threads = [threading.Thread(target=visitor, args=(i,)) for i in range(24)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    with ctx.conn(srv) as a:
        a.command("CLIENT", "UNPAUSE")
        a.command("CLIENT", "KILL", "TYPE", "normal")
        wait_until(lambda: len(client_fields(a)) == 1)
        info = a.command("INFO", "clients")[1][1].decode()
        left = [int(re.search(name + r":(\d+)", info)[1]) for name in ("connected_clients", "blocked_clients", "pubsub_clients", "watching_clients", "tracking_clients")]
        left.append(tracking_stats(a)[2])
        topics = [a.command("PUBSUB", *q)[0] for q in (("CHANNELS",), ("SHARDCHANNELS",), ("NUMPAT",))]
        ctx.check("empty", left == [1, 0, 0, 0, 0, 0] and topics == [b"*0\r\n", b"*0\r\n", b":0\r\n"], f"{left} {topics}")


@test("waiting_counts", checks=("wait", "watch", "changed", "flushed", "expired", "order", "left"), timeout=30)
def waiting_counts(ctx):
    """What INFO says of clients that watch keys and wait for them, and that they are served in turn."""
    srv = ctx.start_target()

    def counts(c):
        info = c.command("INFO", "clients")[1][1].decode()
        return [int(re.search(rf"\b{name}:(\d+)", info)[1]) for name in (
            "blocked_clients", "total_blocking_keys", "total_blocking_keys_on_nokey", "clients_in_timeout_table",
            "watching_clients", "total_watched_keys")]

    def expect(check, c, want):
        wait_until(lambda: counts(c) == want)
        ctx.check(check, counts(c) == want, f"{counts(c)}, not {want}")

    with ctx.conn(srv) as a, ctx.conn(srv) as b, ctx.conn(srv) as c, ctx.conn(srv) as d:
        a.command("XGROUP", "CREATE", "s", "g", "$", "MKSTREAM")
        for conn, args in ((b, ("BLPOP", "q", "r", "0")), (c, ("BZPOPMIN", "q", "5000")),
                           (d, ("XREADGROUP", "GROUP", "g", "c", "BLOCK", "0", "STREAMS", "s", ">"))):
            conn.send(resp(*args))
        expect("wait", a, [3, 3, 1, 1, 0, 0])
        a.command("CLIENT", "KILL", "TYPE", "normal", "SKIPME", "yes")
        expect("wait", a, [0, 0, 0, 0, 0, 0])

    with ctx.conn(srv) as a, ctx.conn(srv) as b, ctx.conn(srv) as c:
        b.command("WATCH", "x", "y", "x")
        c.command("WATCH", "x")
        c.command("SELECT", "1")
        c.command("WATCH", "x")
        expect("watch", a, [0, 0, 0, 0, 2, 3])
        # The first change ends all watches of a client. EXEC fails all the same.
        a.command("SET", "y", "1")
        expect("changed", a, [0, 0, 0, 0, 1, 2])
        b.command("MULTI")
        ctx.check("changed", b.command("EXEC")[0] == b"*-1\r\n", "EXEC ran")
        a.command("SET", "x", "1")
        expect("changed", a, [0, 0, 0, 0, 0, 0])
        # Watches of a database that is flushed stay, but what they stand for is lost.
        b.command("WATCH", "x", "z")
        a.command("FLUSHALL")
        expect("flushed", a, [0, 0, 0, 0, 1, 2])
        b.command("MULTI")
        ctx.check("flushed", b.command("EXEC")[0] == b"*-1\r\n", "EXEC ran")
        a.command("SET", "x", "1", "PX", "50")
        b.command("WATCH", "x", "z")
        expect("expired", a, [0, 0, 0, 0, 0, 0])
        b.command("MULTI")
        ctx.check("expired", b.command("EXEC")[0] == b"*-1\r\n", "EXEC ran")

    with ctx.conn(srv) as a:
        waiters = [ctx.conn(srv) for _ in range(200)]
        try:
            for i, w in enumerate(waiters):
                w.send(resp("BLPOP", f"own{i}", "same", "0"))
                wait_until(lambda: counts(a)[0] == i + 1)
            # Every fourth gets its own key, and the others stand in line for the same one.
            for i in range(0, 200, 4):
                a.command("RPUSH", f"own{i}", "own")
            a.command("RPUSH", "same", *range(150))
            line = iter(range(150))
            for i, w in enumerate(waiters):
                key, value = (f"own{i}", "own") if i % 4 == 0 else ("same", str(next(line)))
                want = f"*2\r\n${len(key)}\r\n{key}\r\n${len(value)}\r\n{value}\r\n".encode()
                got = w.read_exact(len(want))
                ctx.check("order", got == want, f"client {i}: {got!r}")
        finally:
            for w in waiters:
                w.close()
        expect("left", a, [0, 0, 0, 0, 0, 0])

    # Two may claim the same entry at the same time. The one that has waited longest gets it.
    with ctx.conn(srv) as a:
        for _ in range(8):
            early = ctx.conn(srv)
            early.command("PING")
            with ctx.conn(srv) as first:
                first.command("PING")
                early.close()
                wait_until(lambda: len(client_fields(a)) == 2)
                with ctx.conn(srv) as second:
                    second.command("PING")
                    a.command("DEL", "claim")
                    a.command("XADD", "claim", "1-1", "f", "v")
                    a.command("XGROUP", "CREATE", "claim", "g", "0")
                    a.command("XREADGROUP", "GROUP", "g", "z", "STREAMS", "claim", ">")
                    for name, conn in (("first", first), ("second", second)):
                        conn.send(resp("XREADGROUP", "GROUP", "g", name, "BLOCK", "0", "CLAIM", "150", "STREAMS", "claim", ">"))
                    holder = lambda: [x for x in ("z", "first", "second") if a.command("XPENDING", "claim", "g", "-", "+", "1", x)[0] != b"*0\r\n"]
                    wait_until(lambda: holder() != ["z"])
                    ctx.check("order", holder() == ["first"], f"{holder()}")
            wait_until(lambda: len(client_fields(a)) == 1)


@test("tracker_behind", checks=("whole", "after"), timeout=60)
def tracker_behind(ctx):
    """A client that reads a large reply slowly keeps its connection when a key it tracks changes."""
    srv = ctx.start_target()
    size = 40 << 20
    for mode in ((), ("BCAST",)):
        with ctx.conn(srv) as a, ctx.conn(srv, timeout=20) as slow:
            a.command("SET", "large", b"x" * size)
            slow.command("HELLO", "3")
            slow.command("CLIENT", "TRACKING", "ON", *mode)
            slow.command("GET", "k")
            slow.send(resp("GET", "large"))
            time.sleep(0.3)
            a.command("SET", "k", "1")
            head = b"$%d\r\n" % size
            got = slow.read_exact(len(head) + size + 2)
            ctx.check("whole", got == head + b"x" * size + b"\r\n", f"{mode} {got[:40]!r}")
            want = b">2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n"
            got = slow.read_exact(len(want))
            ctx.check("after", got == want, f"{mode} {got!r}")


@test("subscriber_behind", checks=("in_order", "dropped", "alive"), pulse_only=True, timeout=60)
def subscriber_behind(ctx):
    srv = ctx.start_pulse()
    size = 100_000
    with ctx.conn(srv) as pub, ctx.conn(srv, timeout=20) as sub:
        sub.command("SUBSCRIBE", "c")
        # More than the socket buffers hold, sent while the subscriber reads nothing.
        for i in range(200):
            pub.command("PUBLISH", "c", b"%06d" % i + b"x" * size)
        for i in range(200):
            want = b"*3\r\n$7\r\nmessage\r\n$1\r\nc\r\n$%d\r\n%06d" % (size + 6, i) + b"x" * size + b"\r\n"
            got = sub.read_exact(len(want))
            ctx.check("in_order", got == want, f"message {i}: {got[:60]!r}")
        # One that never catches up is dropped at 32 MB.
        gone = False
        for i in range(600):
            raw, _ = pub.command("PUBLISH", "c", b"x" * size)
            if raw == b":0\r\n":
                gone = True
                break
        ctx.check("dropped", gone, "still subscribed with 60 MB waiting")
        ctx.check("alive", ping_ok(srv.host, srv.port))


@test("blocked_client_input", checks=("closed", "alive"), pulse_only=True, timeout=60)
def blocked_client_input(ctx):
    srv = ctx.start_pulse()
    with socket.create_connection((srv.host, srv.port), timeout=5) as s:
        s.sendall(resp("BLPOP", "nothing", "0"))
        sent = 0
        chunk = resp("SET", "k", b"x" * 1_000_000)
        try:
            while sent < 400_000_000:
                s.sendall(chunk)
                sent += len(chunk)
            closed = False
        except OSError:
            closed = not isinstance(sys.exc_info()[1], socket.timeout)
        ctx.check("closed", closed, f"sent {sent} bytes")
    ctx.check("alive", ping_ok(srv.host, srv.port))


@test("blocked_claim", checks=("claimed", "nacked"), pulse_only=True, timeout=60)
def blocked_claim(ctx):
    srv = ctx.start_pulse()
    with ctx.conn(srv) as a, ctx.conn(srv) as b:
        for key, idle in (("s", "300"), ("t", "60000")):
            b.command("XADD", key, "1", "f", "v")
            b.command("XGROUP", "CREATE", key, "g", "$")
            a.send(resp("XREADGROUP", "GROUP", "g", "a", "BLOCK", "5000", "CLAIM", idle, "STREAMS", key, ">"))
            time.sleep(0.1)
            # The entry becomes pending while the reader waits, so there was no time to wake it at.
            b.command("XCLAIM", key, "g", "b", "0", "1", "FORCE", "JUSTID")
            if key == "t":
                b.command("XNACK", key, "g", "FAIL", "IDS", "1", "1")
            raw, _ = a.read_reply_raw()
            ctx.check("claimed" if key == "s" else "nacked", b"$3\r\n1-0\r\n" in raw, repr(raw))


@test("replies_off", checks=("done",), pulse_only=True, timeout=60)
def replies_off(ctx):
    srv = ctx.start_pulse()
    n = 20
    with ctx.conn(srv, timeout=20) as c:
        # Far more than one turn of a client, without a reply to wait for.
        c.send(resp("CLIENT", "REPLY", "OFF") + resp("RPUSH", "k", b"x" * 300_000) * n + resp("CLIENT", "REPLY", "ON") + resp("LLEN", "k"))
        raw, _ = c.read_reply_raw()
        assert raw == b"+OK\r\n", raw
        raw, _ = c.read_reply_raw()
        ctx.check("done", raw == b":%d\r\n" % n, repr(raw))


@test("unread_replies_with_events", checks=("memory", "replies"), pulse_only=True, timeout=60)
def unread_replies_with_events(ctx):
    srv = ctx.start_pulse()
    value = b"x" * 1_000_000
    n = 500
    with ctx.conn(srv) as sub, ctx.conn(srv, timeout=20) as c:
        expect_raw(c, ("CONFIG", "SET", "notify-keyspace-events", "Eg"), b"+OK\r\n")
        sub.command("SUBSCRIBE", "__keyevent@0__:expire")
        expect_raw(c, ("SET", "k", value), b"+OK\r\n")
        # Each one publishes an event. The replies nobody reads yet may not pile up.
        c.send(resp("GETEX", "k", "EX", "100") * n)
        time.sleep(1.0)
        used = read_rss_bytes(srv.proc.pid)
        ctx.check("memory", used < 150_000_000, f"{used} bytes in use")
        want = reply_bulk(value)
        ctx.check("replies", all(c.read_reply_raw()[0] == want for _ in range(n)))


@test("aof_wait_for_disk", checks=("reply", "timeout", "synced"), pulse_only=True, timeout=60)
def aof_wait_for_disk(ctx):
    srv = ctx.start_pulse(aof=os.path.join(ctx.tmpdir, "wait.aof"))
    done = b"*2\r\n:1\r\n:0\r\n"
    with ctx.conn(srv) as c:
        c.command("SET", "k", "v")
        replies = [c.command(*args)[0] for _ in range(20) for args in (("SET", "k", "v"), ("WAITAOF", "1", "0", "0"))]
        ctx.check("reply", replies == [b"+OK\r\n", done] * 20, repr(replies))
        c.send(resp("MULTI") + resp("SET", "k", "w") + resp("WAITAOF", "1", "1", "0") + resp("EXEC"))
        raw = [c.read_reply_raw()[0] for _ in range(4)][3]
        ctx.check("reply", raw == b"*2\r\n+OK\r\n" + done, repr(raw))
        start = time.time()
        raw = c.command("WAITAOF", "1", "1", "200")[0]
        ctx.check("timeout", raw == done and time.time() - start >= 0.19, f"{raw!r} after {time.time() - start}")
    # Syncing /dev/null fails, and Pulse stops then. So a reply here was sent before the sync.
    # A server locks its file, so runs of this test on the same machine take turns.
    with open(os.path.join(tempfile.gettempdir(), "pulse-dev-null.lock"), "a") as turn:
        fcntl.flock(turn, fcntl.LOCK_EX)
        for what in ("direct", "timeout", "exec"):
            srv = ctx.start_pulse(aof="/dev/null")
            with ctx.conn(srv) as c:
                requests = {"direct": resp("WAITAOF", "1", "0", "0"), "timeout": resp("WAITAOF", "1", "1", "20"),
                            "exec": resp("MULTI") + resp("WAITAOF", "1", "0", "0") + resp("EXEC")}[what]
                c.send(resp("SET", "k", "v") + requests)
                got = b""
                try:
                    while chunk := c.sock.recv(1000):
                        got += chunk
                except ConnectionError:
                    pass
                ctx.check("synced", b":1\r\n" not in got, f"{what}: {got!r}")
            srv.proc.wait(timeout=10)


@test("aof_databases_and_fields", checks=("database", "fields", "expiry"), pulse_only=True, timeout=60)
def aof_databases_and_fields(ctx):
    path = os.path.join(ctx.tmpdir, "dbs.aof")
    flags = ["--databases", "40"]
    srv = ctx.start_pulse(aof=path, extra_args=flags)
    names = [f"f{i}" for i in range(5000)]
    with ctx.conn(srv) as c:
        expect_raw(c, ("SELECT", "39"), b"+OK\r\n")
        expect_raw(c, ("SET", "k", "v"), b"+OK\r\n")
        expect_raw(c, ("HSET", "h", "stays", "1", *(x for n in names for x in (n, "v"))), b":5001\r\n")
        c.command("HPEXPIRE", "h", "50", "FIELDS", "5000", *names)
        time.sleep(0.3)
        expect_raw(c, ("HLEN", "h"), b":1\r\n")
        payload = c.command("DUMP", "k")[1][1]
        for args in (("until", "4102444800000", payload, "ABSTTL"), ("for", "5000000", payload)):
            expect_raw(c, ("RESTORE", *args), b"+OK\r\n")
    srv.signal_and_wait(signal.SIGINT, 3.0)
    srv = ctx.start_pulse(aof=path, extra_args=flags)
    with ctx.conn(srv) as c:
        expect_raw(c, ("SELECT", "39"), b"+OK\r\n")
        raw, _ = c.command("GET", "k")
        ctx.check("database", raw == b"$1\r\nv\r\n", repr(raw))
        ctx.check("expiry", c.command("PEXPIRETIME", "until")[0] == b":4102444800000\r\n")
        # Another server can read the log too, so it says that the times are absolute.
        with open(path, "rb") as f:
            log = f.read()
        ctx.check("expiry", log.count(b"RESTORE") == log.count(b"ABSTTL") == 2)
        raw, _ = c.command("HGETALL", "h")
        ctx.check("fields", raw == b"*2\r\n$5\r\nstays\r\n$1\r\n1\r\n", repr(raw[:200]))


@test("time_is_wall_clock", checks=("close",))
def time_is_wall_clock(ctx):
    srv = ctx.start_target()
    with ctx.conn(srv) as c:
        _, (_, items) = c.command("TIME")
    secs = int(items[0][1] if isinstance(items[0], tuple) else items[0])
    ctx.check("close", abs(secs - time.time()) < 5, f"TIME says {secs}")


@test(
    "protocol_2000_get_64k",
    checks=("all_2000",),
    timeout=180,
)
def protocol_2000_get_64k(ctx):
    srv = ctx.start_target()
    value = b"\x00\xff\r\n" * (65536 // 4)
    assert len(value) == 65536
    with ctx.conn(srv, timeout=20) as setup:
        raw, _ = setup.command("SET", "big64k", value)
        if raw != b"+OK\r\n":
            raise AssertionError(f"SET failed: {raw!r}")
    reqs = resp("GET", "big64k") * 2000
    expected_reply = reply_bulk(value)
    with ctx.conn(srv, timeout=30) as c:
        c.send(reqs)
        for i in range(2000):
            raw, _ = c.read_reply_raw()
            if raw != expected_reply:
                raise AssertionError(
                    f"reply {i} wrong: len={len(raw)} head={raw[:80]!r}"
                )
    ctx.check("all_2000", True)


@test(
    "protocol_large_values",
    checks=("value_1m", "value_20m"),
    timeout=90,
)
def protocol_large_values(ctx):
    srv = ctx.start_target()
    v1 = bytes(range(256)) * 4096
    v20 = (bytes(range(256)) * 81920)
    assert len(v1) == 1024 * 1024
    assert len(v20) == 20 * 1024 * 1024
    with ctx.conn(srv, timeout=30) as c:
        raw, _ = c.command("SET", "large1m", v1)
        if raw != b"+OK\r\n":
            raise AssertionError(f"SET 1MiB failed: {raw!r}")
        raw, val = c.command("GET", "large1m")
        if val != (b"$", v1):
            raise AssertionError(f"GET 1MiB mismatch: lens={len(raw)} parsed={len(val[1]) if val[1] else None}")
        ctx.check("value_1m", True)

        raw, _ = c.command("SET", "large20m", v20)
        if raw != b"+OK\r\n":
            raise AssertionError(f"SET 20MiB failed: {raw!r}")
        raw, val = c.command("GET", "large20m")
        if val != (b"$", v20):
            raise AssertionError(f"GET 20MiB mismatch: lens={len(raw)} parsed={len(val[1]) if val[1] else None}")
        ctx.check("value_20m", True)


@test(
    "protocol_inline_ping",
    checks=("inline_ping", "inline_lf", "inline_arg"),
    timeout=30,
)
def protocol_inline_ping(ctx):
    srv = ctx.start_target()
    with ctx.conn(srv) as c:
        c.send(b"PING\r\n")
        raw, _ = c.read_reply_raw()
        ctx.check("inline_ping", raw == b"+PONG\r\n", f"got {raw!r}")
        c.send(b"ping\n")
        raw, _ = c.read_reply_raw()
        ctx.check("inline_lf", raw == b"+PONG\r\n", f"got {raw!r}")
        c.send(b"PING hello\r\n")
        raw, _ = c.read_reply_raw()
        ctx.check("inline_arg", raw == reply_bulk(b"hello"), f"got {raw!r}")


@test(
    "protocol_interleaved_clients",
    checks=("interleaved",),
    timeout=30,
)
def protocol_interleaved_clients(ctx):
    srv = ctx.start_target()
    with ctx.conn(srv) as a, ctx.conn(srv) as b:
        req_a = resp("SET", "ia", "first")
        split = len(req_a) // 2
        a.send(req_a[:split])
        raw, _ = b.command("SET", "ib", "second")
        if raw != b"+OK\r\n":
            raise AssertionError(f"B SET failed: {raw!r}")
        b.send(resp("GET", "ib") + resp("GET", "missing-ib"))
        a.send(req_a[split:])
        raw, _ = a.read_reply_raw()
        if raw != b"+OK\r\n":
            raise AssertionError(f"A SET reply: {raw!r}")
        raw_b1, _ = b.read_reply_raw()
        raw_b2, _ = b.read_reply_raw()
        if raw_b1 != reply_bulk(b"second") or raw_b2 != b"$-1\r\n":
            raise AssertionError(f"B pipeline replies: {raw_b1!r} {raw_b2!r}")
        raw, _ = a.command("GET", "ia")
        if raw != reply_bulk(b"first"):
            raise AssertionError(f"A GET: {raw!r}")

        pipe_a = resp("SET", "ia2", "x") + resp("GET", "ia2")
        pipe_b = resp("SET", "ib2", "y") + resp("GET", "ib2")
        a.send(pipe_a[:1])
        b.send(pipe_b[:5])
        a.send(pipe_a[1:9])
        b.send(pipe_b[5:])
        a.send(pipe_a[9:])
        ra1, _ = a.read_reply_raw()
        ra2, _ = a.read_reply_raw()
        rb1, _ = b.read_reply_raw()
        rb2, _ = b.read_reply_raw()
        if (ra1, ra2) != (b"+OK\r\n", reply_bulk(b"x")):
            raise AssertionError(f"A pipe replies: {ra1!r} {ra2!r}")
        if (rb1, rb2) != (b"+OK\r\n", reply_bulk(b"y")):
            raise AssertionError(f"B pipe replies: {rb1!r} {rb2!r}")
    ctx.check("interleaved", True)


# ---------------------------------------------------------------------------
# Malformed input tests


def malformed_status(sock, sock_timeout=2.0):
    sock.settimeout(sock_timeout)
    buf = b""
    try:
        while True:
            chunk = sock.recv(4096)
            if not chunk:
                return "closed", buf
            buf += chunk
            if buf.startswith(b"-") and b"\r\n" in buf:
                return "error", buf
            if b"\r\n" in buf and not buf.startswith(b"-"):
                return "unexpected", buf
            if len(buf) > 65536:
                return "unexpected", buf
    except (socket.timeout, TimeoutError):
        return "timeout", buf
    except (ConnectionResetError, OSError):
        return "closed", buf


def malformed_case(host, port, payload, timeout=2.0, shutdown_write=False):
    s = socket.create_connection((host, port), timeout=timeout)
    try:
        try:
            s.sendall(payload)
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        if shutdown_write:
            try:
                s.shutdown(socket.SHUT_WR)
            except OSError:
                pass
        return malformed_status(s, timeout)
    finally:
        s.close()


@test(
    "malformed_bad_lengths",
    checks=(
        "nonint_multibulk", "nonint_multibulk_suffix", "nonint_bulk",
        "negative_bulk", "empty_multibulk", "empty_bulk_line", "ping_after",
    ),
    timeout=40,
)
def malformed_bad_lengths(ctx):
    srv = ctx.start_target()
    cases = [
        ("nonint_multibulk", b"*abc\r\n", False),
        ("nonint_multibulk_suffix", b"*1x\r\n", False),
        ("nonint_bulk", b"*1\r\n$abc\r\n", False),
        ("negative_bulk", b"*1\r\n$-1\r\n", False),
        ("empty_multibulk", b"*\r\n", False),
        ("empty_bulk_line", b"*1\r\n$\r\n", False),
    ]
    for name, payload, shut in cases:
        status, data = malformed_case(srv.host, srv.port, payload, shutdown_write=shut)
        ctx.check(name, status in ("error", "closed"), f"status={status} data={data[:160]!r}")
        if not ping_ok(srv.host, srv.port):
            raise AssertionError(f"PING failed after {name}")
    ctx.check("ping_after", ping_ok(srv.host, srv.port), "PING failed after malformed cases")


@test(
    "malformed_huge_multibulk",
    checks=("overflow_digits", "over_int32", "over_pulse_limit", "ping_after"),
    timeout=40,
)
def malformed_huge_multibulk(ctx):
    srv = ctx.start_target()
    cases = [
        ("overflow_digits", b"*999999999999999999999999999999\r\n", False),
        ("over_int32", b"*2147483648\r\n", False),
        ("over_pulse_limit", b"*1048577\r\n", True),
    ]
    for name, payload, shut in cases:
        status, data = malformed_case(srv.host, srv.port, payload, shutdown_write=shut)
        ctx.check(name, status in ("error", "closed"), f"status={status} data={data[:160]!r}")
        if not ping_ok(srv.host, srv.port):
            raise AssertionError(f"PING failed after {name}")
    ctx.check("ping_after", ping_ok(srv.host, srv.port), "PING failed after huge multibulk")


@test(
    "malformed_wrong_type_byte",
    checks=("plus", "colon", "hash", "nonprintable", "second_arg", "ping_after"),
    timeout=40,
)
def malformed_wrong_type_byte(ctx):
    srv = ctx.start_target()
    cases = [
        ("plus", b"*1\r\n+x\r\n"),
        ("colon", b"*1\r\n:1\r\n"),
        ("hash", b"*1\r\n#x\r\n"),
        ("nonprintable", b"*1\r\n\xff\r\n"),
        ("second_arg", b"*2\r\n$4\r\nPING\r\n$x\r\n"),
    ]
    for name, payload in cases:
        status, data = malformed_case(srv.host, srv.port, payload)
        ctx.check(name, status in ("error", "closed"), f"status={status} data={data[:160]!r}")
        if not ping_ok(srv.host, srv.port):
            raise AssertionError(f"PING failed after {name}")
    ctx.check("ping_after", ping_ok(srv.host, srv.port), "PING failed after wrong type bytes")


@test(
    "malformed_missing_crlf",
    checks=("header_lenline", "header_lfonly", "truncated_after_bulk", "ping_after"),
    timeout=40,
)
def malformed_missing_crlf(ctx):
    srv = ctx.start_target()
    cases = [
        ("header_lenline", b"*1\r\n$4\nPING\r\n", False),
        ("header_lfonly", b"*1\n$4\r\nPING\r\n", False),
        ("truncated_after_bulk", b"*1\r\n$4\r\nPING", True),
    ]
    for name, payload, shut in cases:
        status, data = malformed_case(srv.host, srv.port, payload, shutdown_write=shut)
        ctx.check(name, status in ("error", "closed"), f"status={status} data={data[:160]!r}")
        if not ping_ok(srv.host, srv.port):
            raise AssertionError(f"PING failed after {name}")
    ctx.check("ping_after", ping_ok(srv.host, srv.port), "PING failed after missing CRLF")


@test(
    "malformed_oversized_bulk",
    checks=("over_redis_max", "overflow_bulk_len", "over_pulse_limit", "ping_after"),
    timeout=40,
)
def malformed_oversized_bulk(ctx):
    srv = ctx.start_target()
    cases = [
        ("over_redis_max", b"*1\r\n$536870913\r\n", False),
        ("overflow_bulk_len", b"*1\r\n$99999999999999999999\r\n", False),
        ("over_pulse_limit", b"*1\r\n$67108865\r\n", True),
    ]
    for name, payload, shut in cases:
        status, data = malformed_case(srv.host, srv.port, payload, shutdown_write=shut)
        ctx.check(name, status in ("error", "closed"), f"status={status} data={data[:160]!r}")
        if not ping_ok(srv.host, srv.port):
            raise AssertionError(f"PING failed after {name}")
    ctx.check("ping_after", ping_ok(srv.host, srv.port), "PING failed after oversized bulk")


@test(
    "malformed_70k_line",
    checks=("inline_70k", "multibulk_70k", "ping_after"),
    timeout=40,
)
def malformed_70k_line(ctx):
    srv = ctx.start_target()
    cases = [
        ("inline_70k", b"PING " + b"A" * 70000),
        ("multibulk_70k", b"*" + b"1" * 70000),
    ]
    for name, payload in cases:
        status, data = malformed_case(srv.host, srv.port, payload, timeout=3.0)
        ctx.check(name, status in ("error", "closed"), f"status={status} data={data[:160]!r}")
        if not ping_ok(srv.host, srv.port):
            raise AssertionError(f"PING failed after {name}")
    ctx.check("ping_after", ping_ok(srv.host, srv.port), "PING failed after 70k line")


@test(
    "malformed_garbage_200_connections",
    checks=("all_200", "ping_after"),
    timeout=60,
)
def malformed_garbage_200_connections(ctx):
    srv = ctx.start_target()
    rng = random.Random(0x5EED)
    socks = []
    try:
        for i in range(200):
            n = rng.randint(1, 180)
            payload = bytes(rng.randrange(256) for _ in range(n))
            try:
                s = socket.create_connection((srv.host, srv.port), timeout=3.0)
            except OSError as e:
                raise AssertionError(f"connect {i} failed: {e}")
            s.settimeout(3.0)
            socks.append((s, payload))
        for i, (s, payload) in enumerate(socks):
            try:
                s.sendall(payload)
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            try:
                s.shutdown(socket.SHUT_WR)
            except OSError:
                pass
        bad = []
        for i, (s, _) in enumerate(socks):
            status, data = malformed_status(s, 3.0)
            if status not in ("error", "closed"):
                bad.append((i, status, data[:80]))
                if len(bad) >= 3:
                    break
        ctx.check("all_200", not bad, f"bad connections: {bad}")
    finally:
        for s, _ in socks:
            try:
                s.close()
            except OSError:
                pass
    ctx.check("ping_after", ping_ok(srv.host, srv.port), "PING failed after garbage connections")


@test(
    "malformed_disconnect_mid_request",
    checks=(
        "partial_set_value", "partial_bulk_data", "partial_arg",
        "partial_header", "partial_trailer", "partial_inline", "ping_after",
    ),
    timeout=40,
)
def malformed_disconnect_mid_request(ctx):
    srv = ctx.start_target()
    cases = [
        ("partial_set_value", b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$5\r\nab"),
        ("partial_bulk_data", b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$5\r\n"),
        ("partial_arg", b"*3\r\n$3\r\nSE"),
        ("partial_header", b"*"),
        ("partial_trailer", b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$5\r\nabcde"),
        ("partial_inline", b"SET foo bar"),
    ]
    for name, payload in cases:
        s = socket.create_connection((srv.host, srv.port), timeout=3.0)
        try:
            try:
                s.sendall(payload)
            except OSError:
                pass
        finally:
            s.close()
        if not ping_ok(srv.host, srv.port):
            raise AssertionError(f"PING failed after {name}")
        ctx.check(name, True)
    ctx.check("ping_after", True)


@test(
    "malformed_huge_bulk_rss",
    checks=("rss_bounded", "ping_after"),
    timeout=60,
)
def malformed_huge_bulk_rss(ctx):
    srv = ctx.start_target()
    pid = srv.proc.pid
    baseline = read_rss_bytes(pid)
    max_rss = baseline
    s = socket.create_connection((srv.host, srv.port), timeout=5.0)
    s.settimeout(2.0)
    try:
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        try:
            s.sendall(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$100000000\r\n")
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        chunk = b"x" * 65536
        for i in range(128):
            try:
                s.sendall(chunk)
            except (BrokenPipeError, ConnectionResetError, OSError):
                break
            if i % 8 == 7:
                try:
                    rss = read_rss_bytes(pid)
                except OSError:
                    break
                max_rss = max(max_rss, rss)
                time.sleep(0.002)
        try:
            max_rss = max(max_rss, read_rss_bytes(pid))
        except OSError:
            pass
    finally:
        s.close()
    limit = MAX_REQUEST + RSS_MARGIN
    ctx.check(
        "rss_bounded",
        max_rss <= limit,
        f"max RSS {max_rss} > limit {limit} (baseline {baseline})",
    )
    ctx.check("ping_after", ping_ok(srv.host, srv.port), "PING failed after huge bulk dribble")


@test("guest_can_not_fill_memory", checks=("limits", "rss_bounded", "after_login"), timeout=60)
def guest_can_not_fill_memory(ctx):
    """With a password set, a client that hasn't logged in can't make the server keep much."""
    srv = ctx.start_target()
    with ctx.conn(srv) as c:
        expect_raw(c, ("CONFIG", "SET", "requirepass", "pw"), b"+OK\r\n")
    login = b"*2\r\n$4\r\nAUTH\r\n$2\r\npw\r\n"
    long = b"*2\r\n$3\r\nGET\r\n$16385\r\n" + b"x" * 16385 + b"\r\n"
    for payload, want in (
        (b"*11\r\n", b"-ERR Protocol error: unauthenticated multibulk length\r\n"),
        (long, b"-ERR Protocol error: unauthenticated bulk length\r\n"),
        (login + b"*1\r\n$5\r\nRESET\r\n" + long, b"+OK\r\n+RESET\r\n-ERR Protocol error: unauthenticated bulk length\r\n"),
    ):
        with socket.create_connection((srv.host, srv.port), timeout=5.0) as s:
            s.sendall(payload)
            got = b""
            try:
                while chunk := s.recv(4096):
                    got += chunk
            except ConnectionResetError:
                pass
        ctx.check("limits", got == want, f"{payload[:40]!r}: {got!r}")
    with socket.create_connection((srv.host, srv.port), timeout=5.0) as s:
        s.sendall(login + long)
        got = b""
        while len(got) < 10:
            got += s.recv(100)
        ctx.check("after_login", got == b"+OK\r\n$-1\r\n", f"got {got!r}")

    before = read_rss_bytes(srv.proc.pid)
    socks = []
    try:
        # One announces a long argument, the other sends short commands and reads no reply.
        for payload in (b"*2\r\n$3\r\nGET\r\n$60000000\r\n" + b"x" * 50_000_000, b"*1\r\n$4\r\nQUIP\r\n" * 3_000_000):
            s = socket.create_connection((srv.host, srv.port), timeout=1.0)
            socks.append(s)
            try:
                s.sendall(payload)
            except OSError:
                pass
        grown = read_rss_bytes(srv.proc.pid) - before
        ctx.check("rss_bounded", grown < 10_000_000, f"grew by {grown} bytes")
    finally:
        for s in socks:
            s.close()


@test("malformed_http_post", checks=("closed", "body_not_run"))
def malformed_http_post(ctx):
    """A web page can POST to localhost. The body must not run as commands."""
    srv = ctx.start_target()
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "k", "v"), b"+OK\r\n")
    for head in (b"POST / HTTP/1.1\r\nHost: x\r\n\r\n", b"PUT / HTTP/1.1\r\nHost: x\r\n\r\n"):
        with socket.create_connection((srv.host, srv.port), timeout=5.0) as s:
            s.sendall(head + b"FLUSHDB\r\n")
            got = b""
            try:
                while chunk := s.recv(4096):
                    got += chunk
            except ConnectionResetError:
                pass
            except socket.timeout:
                raise AssertionError("connection stayed open")
            ctx.check("closed", b"+OK" not in got, f"got {got!r}")
    with ctx.conn(srv) as c:
        raw, _ = c.command("GET", "k")
        ctx.check("body_not_run", raw == reply_bulk(b"v"), f"got {raw!r}")


@test("protocol_pipeline_before_reading", checks=("sent", "replies"))
def protocol_pipeline_before_reading(ctx):
    """Many clients write the whole pipeline before they read any reply."""
    srv = ctx.start_target()
    n = 1_000_000
    value = b"m" * 100
    want = reply_bulk(value)
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "m", value), b"+OK\r\n")
    with socket.create_connection((srv.host, srv.port), timeout=10.0) as s:
        try:
            s.sendall(resp("GET", "m") * n)
        except socket.timeout:
            raise AssertionError("the server stopped reading")
        ctx.check("sent", True)
        left = n * len(want)
        tail = b""
        while left:
            chunk = s.recv(min(left, 1 << 20))
            if not chunk:
                break
            got = tail + chunk
            whole = len(got) // len(want)
            if got[:whole * len(want)] != want * whole:
                raise AssertionError("wrong reply")
            tail = got[whole * len(want):]
            left -= len(chunk)
        ctx.check("replies", left == 0, f"{left} bytes missing")


@test("memory_slow_reader", checks=("enough_replies", "rss_bounded"), pulse_only=True)
def memory_slow_reader(ctx):
    """Replies already sent must not pile up behind a backlog that never drains."""
    srv = ctx.start_target()
    value = b"x" * 10_000
    size = len(reply_bulk(value))
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "k", value), b"+OK\r\n")
    base = read_rss_bytes(srv.proc.pid)
    with socket.socket() as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 65536)
        s.settimeout(10.0)
        s.connect((srv.host, srv.port))
        get = resp("GET", "k")
        s.sendall(get * 300)
        got = asked = 0
        end = time.monotonic() + 4
        while time.monotonic() < end:
            chunk = s.recv(size)
            if not chunk:
                raise AssertionError("the server closed the connection")
            got += len(chunk)
            due = got // size - asked
            if due > 0:
                s.sendall(get * due)
                asked += due
        grown = read_rss_bytes(srv.proc.pid) - base
    ctx.check("enough_replies", asked > 10_000, f"only {asked}")
    ctx.check("rss_bounded", grown < 16 << 20, f"grew {grown} bytes after {asked} replies")


@test("protocol_half_close", checks=("replies", "all_ran"), pulse_only=True)
def protocol_half_close(ctx):
    """A client may stop sending and still read. Every reply must arrive."""
    srv = ctx.start_target()
    value = b"x" * 10_000
    want = reply_bulk(value)
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "k", value), b"+OK\r\n")
    # 250 replies leave under 1 MiB unsent. 880 make the server pause the client.
    for gets in (200, 250, 880):
        with socket.socket() as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
            s.settimeout(10.0)
            s.connect((srv.host, srv.port))
            for _ in range(gets):
                s.sendall(resp("GET", "k"))
            s.sendall(resp("INCR", f"n{gets}"))
            time.sleep(0.1)
            s.shutdown(socket.SHUT_WR)
            got = bytearray()
            while chunk := s.recv(1 << 16):
                got += chunk
        ctx.check("replies", bytes(got) == want * gets + b":1\r\n", f"{gets} GETs: got {len(got)} bytes")
        with ctx.conn(srv) as c:
            raw, _ = c.command("GET", f"n{gets}")
        ctx.check("all_ran", raw == reply_bulk(b"1"), f"got {raw!r}")


@test("protocol_read_ahead", checks=("load", "replies"))
def protocol_read_ahead(ctx):
    """Above 4096 keys, Pulse looks ahead in a pipeline. Requests it can't look into must still work."""
    srv = ctx.start_target()
    n = 6000
    with ctx.conn(srv) as c:
        c.send(b"".join(resp("SET", f"k{i}", f"v{i}") for i in range(n)))
        raw = c.read_exact(5 * n)
        ctx.check("load", raw == b"+OK\r\n" * n)
        reqs, want = [], []
        for i in range(0, 3000, 5):
            many = [f"f{i}-{j}" for j in range(12)]
            reqs += [
                resp("GET", f"k{i}"), resp("GET", f"none{i}"), f"GET k{i + 1}\r\n".encode(), b"*0\r\n",
                resp("PING"), resp("ECHO", "e" * 5000), resp("RPUSH", f"list{i}", *many), resp("DEL", f"k{i + 2}"),
                resp("GET", f"k{i + 2}"), resp("SET", f"k{i + 3}", "new"), resp("GET", f"k{i + 3}"), resp("GET", ""),
            ]
            want += [
                reply_bulk(f"v{i}".encode()), b"$-1\r\n", reply_bulk(f"v{i + 1}".encode()),
                b"+PONG\r\n", reply_bulk(b"e" * 5000), b":12\r\n", b":1\r\n",
                b"$-1\r\n", b"+OK\r\n", reply_bulk(b"new"), b"$-1\r\n",
            ]
        data, expect = b"".join(reqs), b"".join(want)
        sender = threading.Thread(target=lambda: [c.send(data[i:i + 7001]) for i in range(0, len(data), 7001)])
        sender.start()
        got = c.read_exact(len(expect))
        sender.join()
        ctx.check("replies", got == expect)


@test("memory_partial_request_after_pipeline", checks=("rss_bounded",), pulse_only=True)
def memory_partial_request_after_pipeline(ctx):
    """The start of an unfinished request must not keep a large input buffer alive."""
    srv = ctx.start_target()
    n = 1_000_000
    value = b"m" * 100
    size = len(reply_bulk(value))
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "m", value), b"+OK\r\n")
    payload = resp("GET", "m") * n + b"*1\r\n"
    socks = []
    base = read_rss_bytes(srv.proc.pid)
    try:
        for _ in range(4):
            s = socket.socket()
            socks.append(s)
            # A small window makes the replies back up, so the server buffers the pipeline.
            s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 65536)
            s.settimeout(10.0)
            s.connect((srv.host, srv.port))
            s.sendall(payload)
            left = size * n
            while left:
                chunk = s.recv(min(left, 1 << 20))
                if not chunk:
                    raise AssertionError("the server closed the connection")
                left -= len(chunk)
        with ctx.conn(srv) as c:
            c.command("PING")
        grown = read_rss_bytes(srv.proc.pid) - base
    finally:
        for s in socks:
            s.close()
    ctx.check("rss_bounded", grown < 32 << 20, f"grew {grown} bytes")


@test("memory_many_arguments", checks=("rss_bounded",), pulse_only=True)
def memory_many_arguments(ctx):
    """An idle client must not keep the memory of a request with many arguments."""
    srv = ctx.start_target()
    base = read_rss_bytes(srv.proc.pid)
    payload = b"*1048576\r\n" + b"$0\r\n\r\n" * 1048576
    socks = []
    try:
        for _ in range(12):
            s = socket.create_connection((srv.host, srv.port), timeout=10.0)
            socks.append(s)
            s.sendall(payload)
            s.recv(1024)
        grown = read_rss_bytes(srv.proc.pid) - base
    finally:
        for s in socks:
            s.close()
    ctx.check("rss_bounded", grown < 48 << 20, f"grew {grown} bytes")


# ---------------------------------------------------------------------------
# Expiry tests


@test(
    "expiry_on_access",
    checks=("list_expire", "hash_expire"),
    timeout=20,
)
def expiry_on_access(ctx):
    srv = ctx.start_target()
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "ex1", "v", "EX", "1"), b"+OK\r\n")
        expect_raw(c, ("SET", "px1", "v", "PX", "150"), b"+OK\r\n")
        expect_raw(c, ("SET", "exp1", "v"), b"+OK\r\n")
        expect_raw(c, ("EXPIRE", "exp1", "1"), b":1\r\n")
        expect_raw(c, ("LPUSH", "el1", "x"), b":1\r\n")
        expect_raw(c, ("EXPIRE", "el1", "1"), b":1\r\n")
        expect_raw(c, ("HSET", "eh1", "f", "v"), b":1\r\n")
        expect_raw(c, ("EXPIRE", "eh1", "1"), b":1\r\n")
        expect_raw(c, ("GET", "ex1"), reply_bulk(b"v"))
        expect_raw(c, ("GET", "exp1"), reply_bulk(b"v"))
        expect_raw(c, ("GET", "px1"), reply_bulk(b"v"))

        time.sleep(0.3)
        expect_raw(c, ("GET", "px1"), b"$-1\r\n")
        expect_raw(c, ("EXISTS", "px1"), b":0\r\n")
        expect_raw(c, ("TTL", "px1"), b":-2\r\n")

        time.sleep(1.2)
        expect_raw(c, ("GET", "ex1"), b"$-1\r\n")
        expect_raw(c, ("EXISTS", "ex1"), b":0\r\n")
        expect_raw(c, ("TTL", "ex1"), b":-2\r\n")
        expect_raw(c, ("GET", "exp1"), b"$-1\r\n")
        expect_raw(c, ("EXISTS", "exp1"), b":0\r\n")
        expect_raw(c, ("TTL", "exp1"), b":-2\r\n")

        raw = expect_raw(c, ("LPUSH", "el1", "y"), b":1\r\n")
        raw2 = expect_raw(c, ("LRANGE", "el1", "0", "-1"), b"*1\r\n$1\r\ny\r\n")
        ctx.check("list_expire", raw == b":1\r\n" and raw2 == b"*1\r\n$1\r\ny\r\n")
        raw = expect_raw(c, ("HSET", "eh1", "f2", "v2"), b":1\r\n")
        raw2 = expect_raw(c, ("HGET", "eh1", "f"), b"$-1\r\n")
        _, val = c.command("HGETALL", "eh1")
        ctx.check(
            "hash_expire",
            raw == b":1\r\n" and raw2 == b"$-1\r\n" and hash_set(val) == {(b"f2", b"v2")},
            f"hgetall={val!r}",
        )


@test(
    "expiry_sweep",
    checks=("dbsize_zero", "within_deadline"),
    timeout=20,
    alone=True,
)
def expiry_sweep(ctx):
    srv = ctx.start_target()
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "sv1", "v", "PX", "100"), b"+OK\r\n")
        expect_raw(c, ("SET", "sv2", "v", "PX", "150"), b"+OK\r\n")
        expect_raw(c, ("SET", "sv3", "v", "PX", "250"), b"+OK\r\n")
        expect_raw(c, ("LPUSH", "sl1", "a"), b":1\r\n")
        expect_raw(c, ("EXPIRE", "sl1", "1"), b":1\r\n")
        expect_raw(c, ("HSET", "sh1", "f", "v"), b":1\r\n")
        expect_raw(c, ("EXPIRE", "sh1", "1"), b":1\r\n")
        expect_raw(c, ("DBSIZE",), reply_int(5))
        deadline = 5.0
        t0 = time.monotonic()
        last = reply_int(5)
        while time.monotonic() - t0 < deadline:
            raw, _ = c.command("DBSIZE")
            last = raw
            if raw == b":0\r\n":
                break
            time.sleep(0.05)
        elapsed = time.monotonic() - t0
        ctx.check("dbsize_zero", last == b":0\r\n", f"last DBSIZE {last!r} after {elapsed:.2f}s")
        ctx.check("within_deadline", elapsed < deadline, f"took {elapsed:.2f}s")


@test(
    "expiry_cancel",
    checks=(),
    timeout=20,
)
def expiry_cancel(ctx):
    srv = ctx.start_target()
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "cp", "v", "EX", "1"), b"+OK\r\n")
        expect_raw(c, ("SET", "cs", "v", "PX", "150"), b"+OK\r\n")
        expect_raw(c, ("SET", "cx", "v", "PX", "150"), b"+OK\r\n")
        expect_raw(c, ("PERSIST", "cp"), b":1\r\n")
        expect_raw(c, ("TTL", "cp"), b":-1\r\n")
        expect_raw(c, ("SET", "cs", "v2"), b"+OK\r\n")
        expect_raw(c, ("TTL", "cs"), b":-1\r\n")
        expect_raw(c, ("SET", "cx", "v3", "XX"), b"+OK\r\n")
        expect_raw(c, ("TTL", "cx"), b":-1\r\n")
        time.sleep(1.2)
        expect_raw(c, ("GET", "cp"), reply_bulk(b"v"))
        expect_raw(c, ("GET", "cs"), reply_bulk(b"v2"))
        expect_raw(c, ("GET", "cx"), reply_bulk(b"v3"))


# ---------------------------------------------------------------------------
# Concurrency test


@test(
    "concurrency_100_clients",
    checks=("all_finished", "all_replies", "incr_sequences", "final_counters", "dbsize"),
    timeout=150,
)
def concurrency_100_clients(ctx):
    srv = ctx.start_target()
    clients = 100
    rounds = 50
    errors = [None] * clients
    incr_results = [[[] for _ in range(clients)] for _ in range(4)]
    barrier = threading.Barrier(clients)

    def worker(i):
        try:
            c = Conn(srv.host, srv.port, timeout=30.0)
            cmds = []
            expected = []
            own_str = f"own_str_{i}".encode()
            own_list = f"own_list_{i}".encode()
            own_hash = f"own_hash_{i}".encode()
            for r in range(rounds):
                sval = f"v{i}_{r}".encode()
                cmds.append(("SET", own_str, sval))
                expected.append(("raw", b"+OK\r\n"))
                cmds.append(("GET", own_str))
                expected.append(("raw", reply_bulk(sval)))
                cmds.append(("LPUSH", own_list, f"item_{r}".encode()))
                expected.append(("raw", reply_int(r + 1)))
                cmds.append(("HSET", own_hash, f"f{r}".encode(), f"hv{i}_{r}".encode()))
                expected.append(("raw", reply_int(1)))
                ctr = r % 4
                cmds.append(("INCR", f"shared_{ctr}".encode()))
                expected.append(("incr", ctr))
            payload = b"".join(resp(*args) for args in cmds)
            try:
                barrier.wait(timeout=20)
            except threading.BrokenBarrierError:
                raise AssertionError("barrier broken before start")
            c.send(payload)
            for kind, val in expected:
                raw, parsed = c.read_reply_raw()
                if kind == "raw":
                    if raw != val:
                        raise AssertionError(f"client {i}: expected {val!r}, got {raw!r}")
                else:
                    pkind, pval = parsed
                    if pkind != b":" or pval is None:
                        raise AssertionError(f"client {i}: bad INCR reply {raw!r}")
                    try:
                        n = int(pval)
                    except ValueError:
                        raise AssertionError(f"client {i}: INCR reply not int {raw!r}")
                    incr_results[val][i].append(n)
            c.close()
        except BaseException as e:
            errors[i] = repr(e)
            barrier.abort()

    threads = []
    for i in range(clients):
        t = threading.Thread(target=worker, args=(i,), name=f"client-{i}", daemon=True)
        threads.append(t)
        t.start()
    for t in threads:
        t.join(timeout=45)
    alive = [t.name for t in threads if t.is_alive()]
    ctx.check("all_finished", not alive, f"unfinished threads: {alive[:10]}")
    first_err = next((e for e in errors if e is not None), None)
    ctx.check("all_replies", first_err is None, f"first error: {first_err}")

    per_counter_totals = [0] * 4
    seq_ok = True
    seq_detail = ""
    for ctr in range(4):
        values = []
        for i in range(clients):
            values.extend(incr_results[ctr][i])
        values.sort()
        total = len(values)
        per_counter_totals[ctr] = total
        expected_values = list(range(1, total + 1))
        if values != expected_values:
            seq_ok = False
            seq_detail = f"counter {ctr}: got {len(values)} values, sorted head={values[:5]} tail={values[-5:]}"
            break
    ctx.check("incr_sequences", seq_ok, seq_detail)

    with ctx.conn(srv) as c:
        finals = {}
        for ctr in range(4):
            raw, _ = c.command("GET", f"shared_{ctr}")
            finals[ctr] = raw
        dbsize_raw, _ = c.command("DBSIZE")
    counters_ok = all(
        finals[ctr] == reply_bulk(str(per_counter_totals[ctr]).encode())
        for ctr in range(4)
    )
    ctx.check(
        "final_counters",
        counters_ok,
        f"finals={finals!r} totals={per_counter_totals!r}",
    )
    ctx.check("dbsize", dbsize_raw == reply_int(clients * 3 + 4), f"got {dbsize_raw!r}")


# ---------------------------------------------------------------------------
# AOF tests (Pulse only)


def split_resp_requests(data):
    spans = []
    pos = 0
    n = len(data)
    while pos < n:
        if data[pos:pos + 1] != b"*":
            raise AssertionError(f"non-multibulk AOF byte at {pos}: {data[pos:pos+20]!r}")
        start = pos
        nl = data.find(b"\r\n", pos)
        if nl == -1:
            raise AssertionError("truncated multibulk header")
        try:
            argc = int(data[pos + 1:nl])
        except ValueError:
            raise AssertionError(f"bad multibulk header at {pos}")
        pos = nl + 2
        for _ in range(argc):
            if data[pos:pos + 1] != b"$":
                raise AssertionError(f"expected bulk at {pos}: {data[pos:pos+20]!r}")
            nl = data.find(b"\r\n", pos)
            if nl == -1:
                raise AssertionError("truncated bulk header")
            try:
                blen = int(data[pos + 1:nl])
            except ValueError:
                raise AssertionError(f"bad bulk header at {pos}")
            pos = nl + 2 + blen + 2
            if pos > n:
                raise AssertionError("truncated bulk body")
        spans.append((start, pos))
    return spans


def pulse_expect_exit(ctx, args, timeout=5.0):
    try:
        p = subprocess.run(
            [PULSE_BIN] + args,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            stdin=subprocess.DEVNULL,
            cwd=ctx.tmpdir,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired:
        raise AssertionError(f"pulse {' '.join(args)} did not exit within {timeout}s")
    return p.returncode, p.stdout, p.stderr


def _c_ttl(conn, key):
    raw, _ = conn.command("TTL", key)
    return parse_int_reply(raw)


@test(
    "aof_sigint_restart",
    checks=("sigint_exit", "expiry", "hashes"),
    pulse_only=True,
    timeout=40,
)
def aof_sigint_restart(ctx):
    path = os.path.join(ctx.tmpdir, "sigint.aof")
    srv = ctx.start_pulse(aof=path)
    bval = b"\xff\x00\r\nbinary"
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "s", "hello"), b"+OK\r\n")
        expect_raw(c, ("SET", "bin", bval), b"+OK\r\n")
        expect_raw(c, ("SET", "exp", "v", "PX", "600000"), b"+OK\r\n")
        expect_raw(c, ("RPUSH", "list", "a", "b", "c"), b":3\r\n")
        expect_raw(c, ("LPUSH", "elist", "x"), b":1\r\n")
        expect_raw(c, ("EXPIRE", "elist", "100000"), b":1\r\n")
        expect_raw(c, ("HSET", "hash", "f1", "v1", "f2", "v2"), b":2\r\n")
        expect_raw(c, ("HSET", "hash", "f3", "v3"), b":1\r\n")
        expect_raw(c, ("HSET", "ehash", "f", "v"), b":1\r\n")
        expect_raw(c, ("EXPIRE", "ehash", "100000"), b":1\r\n")
        expect_raw(c, ("SET", "gone", "v"), b"+OK\r\n")
        expect_raw(c, ("DEL", "gone"), b":1\r\n")
        expect_raw(c, ("SET", "overwrite", "old"), b"+OK\r\n")
        expect_raw(c, ("SET", "overwrite", "new"), b"+OK\r\n")
    rc, elapsed = srv.signal_and_wait(signal.SIGINT, 3.0)
    ctx.check("sigint_exit", rc == 0, f"rc={rc} elapsed={elapsed:.2f}")

    srv2 = ctx.start_pulse(aof=path)
    with ctx.conn(srv2) as c:
        expect_raw(c, ("GET", "s"), reply_bulk(b"hello"))
        expect_raw(c, ("GET", "bin"), reply_bulk(bval))
        expect_raw(c, ("GET", "overwrite"), reply_bulk(b"new"))
        expect_raw(c, ("EXISTS", "gone"), b":0\r\n")
        end = _c_ttl(c, "exp")
        elist_ttl = _c_ttl(c, "elist")
        ehash_ttl = _c_ttl(c, "ehash")
        s_ttl = _c_ttl(c, "s")
        ctx.check(
            "expiry",
            (580 <= end <= 600) and (95000 <= elist_ttl <= 100000)
            and (95000 <= ehash_ttl <= 100000) and s_ttl == -1,
            f"exp={end} elist={elist_ttl} ehash={ehash_ttl} s={s_ttl}",
        )
        expect_raw(c, ("LRANGE", "list", "0", "-1"), b"*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n")
        expect_raw(c, ("LRANGE", "elist", "0", "-1"), b"*1\r\n$1\r\nx\r\n")
        _, hv = c.command("HGETALL", "hash")
        _, ehv = c.command("HGETALL", "ehash")
        ctx.check(
            "hashes",
            hash_set(hv) == {(b"f1", b"v1"), (b"f2", b"v2"), (b"f3", b"v3")}
            and hash_set(ehv) == {(b"f", b"v")},
            f"hash={hv!r} ehash={ehv!r}",
        )
        expect_raw(c, ("DBSIZE",), b":8\r\n")


@test(
    "aof_sigkill_restart",
    checks=("killed", "hash", "expiry"),
    pulse_only=True,
    timeout=40,
)
def aof_sigkill_restart(ctx):
    path = os.path.join(ctx.tmpdir, "sigkill.aof")
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "s1", "v1"), b"+OK\r\n")
        expect_raw(c, ("SET", "s2", "v2", "PX", "600000"), b"+OK\r\n")
        expect_raw(c, ("INCR", "counter"), b":1\r\n")
        expect_raw(c, ("INCR", "counter"), b":2\r\n")
        expect_raw(c, ("LPUSH", "list", "a"), b":1\r\n")
        expect_raw(c, ("RPUSH", "list", "b"), b":2\r\n")
        expect_raw(c, ("HSET", "hash", "f", "v"), b":1\r\n")
        expect_raw(c, ("SET", "delme", "v"), b"+OK\r\n")
        expect_raw(c, ("DEL", "delme"), b":1\r\n")
        expect_raw(c, ("LPUSH", "elist", "x"), b":1\r\n")
        expect_raw(c, ("EXPIRE", "elist", "100000"), b":1\r\n")
    rc, _ = srv.signal_and_wait(signal.SIGKILL, 3.0)
    ctx.check("killed", rc == -signal.SIGKILL, f"rc={rc}")

    srv2 = ctx.start_pulse(aof=path)
    with ctx.conn(srv2) as c:
        expect_raw(c, ("GET", "s1"), reply_bulk(b"v1"))
        expect_raw(c, ("GET", "s2"), reply_bulk(b"v2"))
        expect_raw(c, ("EXISTS", "delme"), b":0\r\n")
        expect_raw(c, ("GET", "counter"), reply_bulk(b"2"))
        expect_raw(c, ("LRANGE", "list", "0", "-1"), b"*2\r\n$1\r\na\r\n$1\r\nb\r\n")
        _, hv = c.command("HGETALL", "hash")
        ctx.check("hash", hash_set(hv) == {(b"f", b"v")}, f"got {hv!r}")
        t2 = _c_ttl(c, "s2")
        te = _c_ttl(c, "elist")
        ctx.check("expiry", 580 <= t2 <= 600 and 95000 <= te <= 100000, f"s2={t2} elist={te}")


@test(
    "aof_expire_while_down",
    checks=("dbsize_one",),
    pulse_only=True,
    timeout=40,
    alone=True,
)
def aof_expire_while_down(ctx):
    path = os.path.join(ctx.tmpdir, "expire-down.aof")
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "alive", "v"), b"+OK\r\n")
        expect_raw(c, ("SET", "soon", "v", "PX", "300"), b"+OK\r\n")
        expect_raw(c, ("SET", "soon2", "v", "EX", "1"), b"+OK\r\n")
        expect_raw(c, ("LPUSH", "elist", "x"), b":1\r\n")
        expect_raw(c, ("EXPIRE", "elist", "1"), b":1\r\n")
        expect_raw(c, ("HSET", "ehash", "f", "v"), b":1\r\n")
        expect_raw(c, ("EXPIRE", "ehash", "1"), b":1\r\n")
    srv.stop(timeout=3)
    time.sleep(1.4)
    srv2 = ctx.start_pulse(aof=path)
    with ctx.conn(srv2) as c:
        expect_raw(c, ("GET", "soon"), b"$-1\r\n")
        expect_raw(c, ("GET", "soon2"), b"$-1\r\n")
        expect_raw(c, ("LRANGE", "elist", "0", "-1"), b"*0\r\n")
        expect_raw(c, ("HGETALL", "ehash"), b"*0\r\n")
        expect_raw(c, ("GET", "alive"), reply_bulk(b"v"))
        deadline = 4.0
        t0 = time.monotonic()
        last = b""
        while time.monotonic() - t0 < deadline:
            last, _ = c.command("DBSIZE")
            if last == b":1\r\n":
                break
            time.sleep(0.05)
        ctx.check("dbsize_one", last == b":1\r\n", f"last={last!r}")


@test(
    "aof_cut_short_tail",
    checks=("file_truncated",),
    pulse_only=True,
    timeout=40,
)
def aof_cut_short_tail(ctx):
    path = os.path.join(ctx.tmpdir, "cut.aof")
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "a", "1"), b"+OK\r\n")
        expect_raw(c, ("SET", "b", "2"), b"+OK\r\n")
        expect_raw(c, ("LPUSH", "l", "x"), b":1\r\n")
    rc, _ = srv.signal_and_wait(signal.SIGINT, 3.0)
    if rc != 0:
        raise AssertionError(f"initial SIGINT rc={rc}")
    with open(path, "rb") as f:
        orig = f.read()
    spans = split_resp_requests(orig)
    if len(spans) < 3:
        raise AssertionError(f"expected 3 AOF requests, got {len(spans)} in {orig!r}")
    last_start = spans[-1][0]
    cut_at = last_start + max(1, (spans[-1][1] - last_start) // 2)
    with open(path, "r+b") as f:
        f.truncate(cut_at)
    expected_prefix = orig[:last_start]

    srv2 = ctx.start_pulse(aof=path)
    with ctx.conn(srv2) as c:
        expect_raw(c, ("GET", "a"), reply_bulk(b"1"))
        expect_raw(c, ("GET", "b"), reply_bulk(b"2"))
        expect_raw(c, ("LRANGE", "l", "0", "-1"), b"*0\r\n")
        expect_raw(c, ("LPOP", "l"), b"$-1\r\n")
    with open(path, "rb") as f:
        now = f.read()
    ctx.check(
        "file_truncated",
        now == expected_prefix,
        f"file is {len(now)} bytes, expected {len(expected_prefix)}",
    )
    with ctx.conn(srv2) as c:
        expect_raw(c, ("SET", "c", "3"), b"+OK\r\n")
    rc, _ = srv2.signal_and_wait(signal.SIGINT, 3.0)
    if rc != 0:
        raise AssertionError(f"second SIGINT rc={rc}")
    srv3 = ctx.start_pulse(aof=path)
    with ctx.conn(srv3) as c:
        expect_raw(c, ("GET", "a"), reply_bulk(b"1"))
        expect_raw(c, ("GET", "b"), reply_bulk(b"2"))
        expect_raw(c, ("GET", "c"), reply_bulk(b"3"))


@test(
    "aof_corrupt_middle",
    checks=("nonzero_exit", "message", "file_unchanged"),
    pulse_only=True,
    timeout=30,
)
def aof_corrupt_middle(ctx):
    path = os.path.join(ctx.tmpdir, "corrupt.aof")
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "a", "1"), b"+OK\r\n")
        expect_raw(c, ("SET", "b", "2"), b"+OK\r\n")
        expect_raw(c, ("SET", "c", "3"), b"+OK\r\n")
    srv.stop(timeout=3)
    with open(path, "rb") as f:
        orig = f.read()
    spans = split_resp_requests(orig)
    if len(spans) < 3:
        raise AssertionError(f"expected 3 AOF requests, got {len(spans)}")
    corrupted = bytearray(orig)
    corrupt_at = spans[1][0] + 1
    corrupted[corrupt_at] = ord("x")
    corrupted = bytes(corrupted)
    with open(path, "wb") as f:
        f.write(corrupted)
    rc, out, err = pulse_expect_exit(
        ctx,
        ["--host", "127.0.0.1", "--port", str(free_port()), "--aof", path],
        timeout=5.0,
    )
    ctx.check("nonzero_exit", rc != 0, f"rc={rc} stderr={err!r}")
    ctx.check("message", bool(err.strip()), f"stderr empty, stdout={out!r}")
    with open(path, "rb") as f:
        after = f.read()
    ctx.check("file_unchanged", after == corrupted, f"{len(after)} bytes vs {len(corrupted)}")


@test("aof_unreadable_directory", checks=("starts",), pulse_only=True)
def aof_unreadable_directory(ctx):
    """Appending needs no permission to list the directory."""
    d = os.path.join(ctx.tmpdir, "noread")
    os.mkdir(d)
    os.chmod(d, 0o300)
    try:
        srv = ctx.start_pulse(aof=os.path.join(d, "a.aof"))
        ctx.check("starts", ping_ok(srv.host, srv.port))
    finally:
        os.chmod(d, 0o700)


@test(
    "aof_second_server_fails",
    checks=("second_fails", "first_alive"),
    pulse_only=True,
    timeout=40,
)
def aof_second_server_fails(ctx):
    path = os.path.join(ctx.tmpdir, "locked.aof")
    first = ctx.start_pulse(aof=path)
    with ctx.conn(first) as c:
        expect_raw(c, ("SET", "k", "v"), b"+OK\r\n")
    rc, out, err = pulse_expect_exit(
        ctx,
        ["--host", "127.0.0.1", "--port", str(free_port()), "--aof", path],
        timeout=5.0,
    )
    ctx.check("second_fails", rc != 0, f"rc={rc} stderr={err!r}")
    ctx.check("first_alive", ping_ok(first.host, first.port), "first server stopped answering")
    rc1, _ = first.signal_and_wait(signal.SIGINT, 3.0)
    if rc1 != 0:
        raise AssertionError(f"first SIGINT rc={rc1}")
    again = ctx.start_pulse(aof=path)
    with ctx.conn(again) as c:
        expect_raw(c, ("GET", "k"), reply_bulk(b"v"))


# ---------------------------------------------------------------------------
# Lifecycle tests (Pulse only)


@test(
    "lifecycle_sigint",
    checks=("exit_zero", "within_two_seconds", "clients_closed"),
    pulse_only=True,
    timeout=20,
    alone=True,
)
def lifecycle_sigint(ctx):
    srv = ctx.start_pulse()
    conns = [ctx.conn(srv) for _ in range(2)]
    try:
        conns[0].command("PING")
        conns[1].send(b"*1\r\n$4\r\nPI")
        rc, elapsed = srv.signal_and_wait(signal.SIGINT, 2.0)
        ctx.check("exit_zero", rc == 0, f"rc={rc}")
        ctx.check("within_two_seconds", elapsed <= 2.0, f"elapsed={elapsed:.3f}s")
        ctx.check(
            "clients_closed",
            conns[0].expect_closed(1.0) and conns[1].expect_closed(1.0),
            "clients were not closed",
        )
    finally:
        for c in conns:
            c.close()


@test(
    "lifecycle_sigterm",
    checks=("exit_zero", "within_two_seconds", "clients_closed"),
    pulse_only=True,
    timeout=20,
    alone=True,
)
def lifecycle_sigterm(ctx):
    srv = ctx.start_pulse()
    conns = [ctx.conn(srv) for _ in range(2)]
    try:
        conns[0].command("PING")
        conns[1].send(b"*1\r\n$4\r\nPI")
        rc, elapsed = srv.signal_and_wait(signal.SIGTERM, 2.0)
        ctx.check("exit_zero", rc == 0, f"rc={rc}")
        ctx.check("within_two_seconds", elapsed <= 2.0, f"elapsed={elapsed:.3f}s")
        ctx.check(
            "clients_closed",
            conns[0].expect_closed(1.0) and conns[1].expect_closed(1.0),
            "clients were not closed",
        )
    finally:
        for c in conns:
            c.close()


@test(
    "lifecycle_port_in_use",
    checks=("exit_code", "message"),
    pulse_only=True,
    timeout=20,
)
def lifecycle_port_in_use(ctx):
    listener, port = make_listener()
    try:
        rc, out, err = pulse_expect_exit(
            ctx,
            ["--host", "127.0.0.1", "--port", str(port)],
            timeout=5.0,
        )
    finally:
        listener.close()
    ctx.check("exit_code", rc == 1, f"rc={rc} stderr={err!r}")
    text = err.decode("utf-8", "replace")
    ctx.check(
        "message",
        bool(text.strip()) and "pulse:" in text and "listen" in text and str(port) in text,
        f"stderr={text!r}",
    )


@test(
    "lifecycle_bad_flags",
    checks=(
        "unknown_flag", "missing_flag_value", "bad_port_text",
        "port_too_high", "port_negative", "missing_host_value",
        "missing_port_value", "extra_positional", "stderr_message",
    ),
    pulse_only=True,
    timeout=40,
)
def lifecycle_bad_flags(ctx):
    cases = [
        ("unknown_flag", ["--host", "127.0.0.1", "--port", "0", "--bogus"]),
        ("missing_flag_value", ["--host", "127.0.0.1", "--port", "0", "--aof"]),
        ("bad_port_text", ["--port", "0", "--host", "127.0.0.1", "--port", "abc"]),
        ("port_too_high", ["--port", "0", "--host", "127.0.0.1", "--port", "65536"]),
        ("port_negative", ["--port", "0", "--host", "127.0.0.1", "--port", "-1"]),
        ("missing_host_value", ["--host", "127.0.0.1", "--port", "0", "--host"]),
        ("missing_port_value", ["--host", "127.0.0.1", "--port", "0", "--port"]),
        ("extra_positional", ["--host", "127.0.0.1", "--port", "0", "extra"]),
    ]
    all_messages = True
    for name, args in cases:
        rc, out, err = pulse_expect_exit(ctx, args, timeout=3.0)
        ctx.check(name, rc == 1, f"args={args} rc={rc} stderr={err!r}")
        if not err.strip():
            all_messages = False
    ctx.check("stderr_message", all_messages, "some bad flag case had empty stderr")


@test(
    "lifecycle_port_zero",
    checks=("ready_line", "real_port", "ping_works"),
    pulse_only=True,
    timeout=20,
)
def lifecycle_port_zero(ctx):
    srv = ctx.start_pulse(port=0)
    err_log = srv.stderr_text()
    out_log = srv.stdout_text()
    m = re.search(r"(?m)^(pulse: ready on 127\.0\.0\.1:(\d+))\r?$", err_log)
    ctx.check(
        "ready_line",
        m is not None and srv.ready_line == m.group(1),
        f"stderr={err_log[-500:]!r} stdout={out_log[-200:]!r}",
    )
    port = int(m.group(2)) if m else 0
    ctx.check(
        "real_port",
        0 < port <= 65535 and port == srv.port and port != 0,
        f"port={port} srv.port={srv.port}",
    )
    ctx.check("ping_works", ping_ok(srv.host, srv.port), "PING on port 0 server failed")


@test(
    "lifecycle_idle_cpu",
    checks=("cpu_under_limit", "alive"),
    pulse_only=True,
    timeout=20,
    alone=True,
)
def lifecycle_idle_cpu(ctx):
    srv = ctx.start_pulse()
    socks = []
    try:
        for _ in range(50):
            s = socket.create_connection((srv.host, srv.port), timeout=3.0)
            s.settimeout(10.0)
            socks.append(s)
        time.sleep(0.3)

        def cpu_seconds(pid):
            with open(f"/proc/{pid}/stat", "r", encoding="ascii") as f:
                data = f.read()
            rp = data.rfind(")")
            fields = data[rp + 2:].split()
            utime = int(fields[11])
            stime = int(fields[12])
            ticks = os.sysconf("SC_CLK_TCK")
            return (utime + stime) / ticks

        c0 = cpu_seconds(srv.proc.pid)
        time.sleep(2.0)
        c1 = cpu_seconds(srv.proc.pid)
        delta = c1 - c0
        ctx.check("cpu_under_limit", delta < 0.1, f"CPU delta {delta:.3f}s over 2s")
        alive = srv.proc.poll() is None and ping_ok(srv.host, srv.port)
        ctx.check("alive", alive, "server died or stopped answering during idle test")
    finally:
        for s in socks:
            try:
                s.close()
            except OSError:
                pass


# ---------------------------------------------------------------------------
# Runner


def run_one(test_obj):
    tmpdir = tempfile.mkdtemp(prefix="pulse-it-")
    ctx = Ctx(tmpdir, test_obj.checks)
    result = {"error": None, "done": False}

    def target():
        try:
            test_obj.fn(ctx)
            missing = ctx.missing_checks()
            if missing:
                raise AssertionError(f"checks did not run: {missing}")
        except BaseException as e:
            result["error"] = f"{type(e).__name__}: {e}"
        finally:
            result["done"] = True

    worker = threading.Thread(target=target, name=f"test-{test_obj.name}", daemon=True)
    worker.start()
    worker.join(timeout=test_obj.timeout)
    if worker.is_alive():
        err = f"timed out after {test_obj.timeout}s"
        cleanup_servers()
        cleanup_tmp(tmpdir, ctx)
        return False, err
    if result["error"] is not None:
        err = result["error"]
        stray = [
            t.name for t in threading.enumerate()
            if t is not threading.main_thread() and t is not worker and t.is_alive()
        ]
        cleanup_servers()
        cleanup_tmp(tmpdir, ctx)
        if stray:
            err += f"; unfinished threads {stray}"
        return False, err
    stray = [
        t.name for t in threading.enumerate()
        if t is not threading.main_thread() and t is not worker and t.is_alive()
    ]
    cleanup_servers()
    cleanup_tmp(tmpdir, ctx)
    if stray:
        return False, f"unfinished threads: {stray}"
    return True, ""


def run_tests(tests, jobs):
    """Yields the result of each test, in order. Up to `jobs` run at once.

    Each has a process of its own, because run_one stops every server and looks at every thread in its process.
    """
    global PORT_SHARE
    fork = multiprocessing.get_context("fork")
    running, results, started = {}, {}, 0

    def child(test, pipe):
        os.setpgid(0, 0)
        signal.signal(signal.SIGTERM, signal.SIG_DFL)
        pipe.send(run_one(test))

    try:
        for i in range(len(tests)):
            while i not in results:
                while started < len(tests) and len(running) < (1 if tests[started].alone else jobs):
                    PORT_SHARE = (min(set(range(jobs)) - {share for _, _, share in running.values()}), jobs)
                    ours, theirs = fork.Pipe(duplex=False)
                    process = fork.Process(target=child, args=(tests[started], theirs))
                    process.start()
                    theirs.close()
                    running[ours] = (started, process, PORT_SHARE[0])
                    started += 1
                for pipe in multiprocessing.connection.wait(running):
                    number, process, _ = running[pipe]
                    try:
                        results[number] = pipe.recv()
                    except EOFError:
                        results[number] = (False, "the process of the test ended early")
                    process.join()
                    pipe.close()
                    del running[pipe]
            yield results.pop(i)
    finally:
        for _, process, _ in running.values():
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                process.kill()
            process.join()


def cleanup_tmp(tmpdir, ctx):
    for srv in list(ctx.servers):
        try:
            srv.stop(timeout=1.0)
        except Exception:
            pass
    try:
        shutil.rmtree(tmpdir, ignore_errors=True)
    except Exception:
        pass


def check_tools(pulse_path):
    global REDIS_SERVER, REDIS_CLI, PULSE_BIN
    missing = []
    REDIS_SERVER = shutil.which("redis-server")
    if not REDIS_SERVER:
        missing.append("redis-server")
    REDIS_CLI = shutil.which("redis-cli")
    if not REDIS_CLI:
        missing.append("redis-cli")
    if missing:
        print(
            "integration.py: missing on PATH: " + ", ".join(missing) +
            " (install the redis-server and redis-tools packages, or brew install redis)",
            file=sys.stderr,
        )
        sys.exit(2)
    if pulse_path is not None:
        p = os.path.abspath(pulse_path)
        if not (os.path.isfile(p) and os.access(p, os.X_OK)):
            print(f"integration.py: pulse binary not found or not executable: {pulse_path}", file=sys.stderr)
            sys.exit(2)
        PULSE_BIN = p



@test(
    "set_smove_expired_destination",
    checks=("moves", "fillers", "alive"),
    timeout=30,
)
def set_smove_expired_destination(ctx):
    srv = ctx.start_target()
    moves_ok = True
    fillers_ok = True
    with ctx.conn(srv) as c:
        for order in (0, 1):
            for fillers in (0, 1, 2):
                expect_raw(c, ("FLUSHDB",), b"+OK\r\n")
                if order == 0:
                    expect_raw(c, ("SADDEX", "dst", "PX", "40", "MEMBERS", "1", "e"), b":1\r\n")
                    for j in range(fillers):
                        expect_raw(c, ("SET", f"f{j}", "v"), b"+OK\r\n")
                    expect_raw(c, ("SADD", "src", "only"), b":1\r\n")
                else:
                    expect_raw(c, ("SADD", "src", "only"), b":1\r\n")
                    for j in range(fillers):
                        expect_raw(c, ("SET", f"f{j}", "v"), b"+OK\r\n")
                    expect_raw(c, ("SADDEX", "dst", "PX", "40", "MEMBERS", "1", "e"), b":1\r\n")
                time.sleep(0.08)
                raw, _ = c.command("SMOVE", "src", "dst", "only")
                if raw != b":1\r\n":
                    moves_ok = False
                _, sm = c.command("SMEMBERS", "dst")
                if sm != (b"*", [(b"$", b"only")]):
                    fillers_ok = False
                expect_raw(c, ("EXISTS", "src"), b":0\r\n")
                for j in range(fillers):
                    raw, _ = c.command("GET", f"f{j}")
                    if raw != reply_bulk(b"v"):
                        fillers_ok = False
                expect_raw(c, ("DBSIZE",), reply_int(fillers + 1))
    ctx.check("moves", moves_ok, "SMOVE into an expired destination did not move")
    ctx.check("fillers", fillers_ok, "keys around the expired destination changed")
    ctx.check("alive", srv.proc.poll() is None and ping_ok(srv.host, srv.port), "server died")


@test(
    "set_member_expiry_aof_replay",
    checks=("read_purge", "readd", "diffstore", "unionstore", "multi_db"),
    pulse_only=True,
    timeout=40,
)
def set_member_expiry_aof_replay(ctx):
    path = os.path.join(ctx.tmpdir, "set-members.aof")
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        c.command("SADDEX", "k", "PX", "60", "MEMBERS", "1", "m")
        c.command("SADD", "k", "stay")
        c.command("SADDEX", "r", "PX", "60", "MEMBERS", "1", "e")
        c.command("SADD", "da", "x", "y")
        c.command("SADD", "db", "z")
        c.command("SADDEX", "db", "PX", "60", "MEMBERS", "1", "x")
        c.command("SADDEX", "ua", "PX", "60", "MEMBERS", "1", "q")
        c.command("SADD", "ua", "w")
        c.command("SADD", "ub", "q")
        c.command("SELECT", "1")
        c.command("SADDEX", "m1", "PX", "60", "MEMBERS", "1", "old")
        c.command("SADD", "m1", "stay")
        c.command("SELECT", "0")
        time.sleep(0.14)
        c.command("SISMEMBER", "k", "m")
        c.command("SADD", "k", "m")
        c.command("SISMEMBER", "r", "e")
        c.command("SDIFFSTORE", "dd", "da", "db")
        c.command("SUNIONSTORE", "ud", "ua", "ub")
        c.command("SELECT", "1")
        c.command("MULTI")
        c.command("SISMEMBER", "m1", "old")
        c.command("SADD", "m1", "new")
        c.command("EXEC")
        time.sleep(0.05)
    srv.signal_and_wait(signal.SIGINT, 3.0)
    srv2 = ctx.start_pulse(aof=path)
    with ctx.conn(srv2) as c:
        def smembers(key):
            raw, parsed = c.command("SMEMBERS", key)
            if parsed[0] != b"*" or parsed[1] is None:
                raise AssertionError(f"SMEMBERS {key} reply {raw!r}")
            return sorted(x[1] for x in parsed[1])

        ctx.check("read_purge", smembers("r") == [], f"r={smembers('r')!r}")
        ctx.check("readd", smembers("k") == [b"m", b"stay"], f"k={smembers('k')!r}")
        ctx.check("diffstore", smembers("dd") == [b"x", b"y"], f"dd={smembers('dd')!r}")
        raw, _ = c.command("STTL", "ud", "MEMBERS", "1", "q")
        ctx.check("unionstore", smembers("ud") == [b"q", b"w"] and raw == b"*1\r\n:-1\r\n", f"ud={smembers('ud')!r} sttl={raw!r}")
        expect_raw(c, ("SELECT", "1"), b"+OK\r\n")
        ctx.check("multi_db", smembers("m1") == [b"new", b"stay"], f"m1={smembers('m1')!r}")


@test(
    "set_union_many_keys",
    checks=("union", "card", "store", "expiry", "many keys"),
    timeout=30,
    alone=True,
)
def set_union_many_keys(ctx):
    srv = ctx.start_target()
    with ctx.conn(srv) as c:
        expected = set()
        for i in range(8):
            members = [f"m{(i + j) % 20}" for j in range(5)]
            expect_raw(c, ("SADD", f"u{i}", *members), b":5\r\n")
            if i not in (3, 7):
                expected.update(m.encode() for m in members)
        c.command("DEL", "u3", "u7")
        expect_raw(c, ("SADDEX", "e0", "EX", "100", "MEMBERS", "1", "m"), b":1\r\n")
        expect_raw(c, ("SADDEX", "e1", "EX", "200", "MEMBERS", "1", "m"), b":1\r\n")
        expected.add(b"m")
        keys = [f"u{i}" for i in range(10)] + ["e0", "e1"]
        _, got = c.command("SUNION", *keys)
        got_set = set(x[1] for x in got[1])
        ctx.check("union", got[0] == b"*" and got_set == expected, f"got={sorted(got_set)!r} want={sorted(expected)!r}")
        raw, _ = c.command("SUNIONCARD", str(len(keys)), *keys)
        raw3, _ = c.command("SUNIONCARD", str(len(keys)), *keys, "LIMIT", "3")
        ctx.check("card", raw == reply_int(len(expected)) and raw3 == b":3\r\n", f"card={raw!r} limit3={raw3!r}")
        raw, _ = c.command("SUNIONSTORE", "out", *keys)
        _, sm = c.command("SMEMBERS", "out")
        sttl, _ = c.command("STTL", "out", "MEMBERS", "1", "m")
        ctx.check("store", raw == reply_int(len(expected)) and set(x[1] for x in sm[1]) == expected, f"store={raw!r} sm={sm!r}")
        m = re.fullmatch(rb"\*1\r\n:(\d+)\r\n", sttl)
        ctx.check("expiry", m is not None and 199 <= int(m.group(1)) <= 200, f"sttl={sttl!r}")
        # One member with an expiry doesn't make the work members times keys.
        for i in range(1000):
            c.command("SADD", f"w{i}", *(f"w{i}:{j}" for j in range(100)))
        c.command("SADDEX", "w0", "EX", "100", "MEMBERS", "1", "timed")
        began = time.monotonic()
        raw, _ = c.command("SUNIONSTORE", "out", *(f"w{i}" for i in range(1000)))
        took = time.monotonic() - began
        ctx.check("many keys", raw == b":100001\r\n" and took < 1.5, f"got={raw!r} took={took:.2f}")


@test(
    "sort_repeated_long_weight",
    checks=("reply", "memory"),
    timeout=30,
)
def sort_repeated_long_weight(ctx):
    srv = ctx.start_pulse()

    def peak_kb():
        with open(f"/proc/{srv.proc.pid}/status", "r", encoding="ascii") as f:
            return next(int(line.split()[1]) for line in f if line.startswith("VmHWM"))

    with ctx.conn(srv) as c:
        c.command("SET", "w_1", "x" * 1_000_000)
        c.command("SET", "w_2", "x" * 999_999 + "a")
        c.command("RPUSH", "l", *["1", "2"] * 200)
        before = peak_kb()
        _, got = c.command("SORT", "l", "BY", "w_*", "ALPHA")
        ctx.check("reply", [x[1] for x in got[1]] == [b"2"] * 200 + [b"1"] * 200, f"got={got!r}"[:300])
        grown = peak_kb() - before
        ctx.check("memory", grown < 60_000, f"the peak grew by {grown} kB")


@test(
    "set_expiry_cost_growth",
    checks=("sismember", "sadd", "scard"),
    pulse_only=True,
    timeout=60,
)
def set_expiry_cost_growth(ctx):
    srv = ctx.start_pulse()
    pid = srv.proc.pid

    def cpu_ns():
        with open(f"/proc/{pid}/schedstat", "r", encoding="ascii") as f:
            return int(f.read().split()[0])

    def batch_cost(c, args):
        payload = resp(*args) * 1000
        best = None
        for _ in range(3):
            before = cpu_ns()
            c.send(payload)
            for _ in range(1000):
                c.read_reply_raw()
            delta = cpu_ns() - before
            if best is None or delta < best:
                best = delta
        if best < 1:
            best = 1
        return best

    def measure(size):
        key = f"e{size}"
        with ctx.conn(srv) as c:
            for start in range(0, size, 1000):
                args = ["SADD", key] + [f"{key}:{j}" for j in range(start, start + 1000)]
                c.command(*args)
            args = ["SADDEX", key, "EX", "10000", "MEMBERS", "1000"]
            args += [f"{key}:{j}" for j in range(1000)]
            c.command(*args)
            # Warm up this connection and the key.
            c.command("SISMEMBER", key, f"{key}:5")
            return {
                "sismember": batch_cost(c, ["SISMEMBER", key, f"{key}:5"]),
                "sadd": batch_cost(c, ["SADD", key, f"{key}:5"]),
                "scard": batch_cost(c, ["SCARD", key]),
            }

    small = measure(10000)
    large = measure(100000)
    for op in ("sismember", "sadd", "scard"):
        ratio = large[op] / small[op]
        ctx.check(op, ratio < 3.0, f"{op} grew {ratio:.2f}x ({small[op]}ns -> {large[op]}ns)")


@test(
    "geo_search_finds_every_place",
    checks=("radius", "box", "order", "store"),
    pulse_only=True,
    timeout=60,
)
def geo_search_finds_every_place(ctx):
    """Compares searches with the distance to every place, also around the poles and over 180 degrees."""
    earth = 6372797.560856
    rng = random.Random(8)

    def dist(a, b):
        u = math.sin((math.radians(b[1]) - math.radians(a[1])) / 2)
        v = math.sin((math.radians(b[0]) - math.radians(a[0])) / 2)
        return 2 * earth * math.asin(math.sqrt(u * u + math.cos(math.radians(a[1])) * math.cos(math.radians(b[1])) * v * v))

    def in_box(c, p, width, height):
        if earth * abs(math.radians(p[1]) - math.radians(c[1])) > height / 2:
            return False
        return dist((c[0], p[1]), p) <= width / 2

    srv = ctx.start_pulse()
    with ctx.conn(srv) as c:
        spots = [(rng.uniform(-180, 180), rng.uniform(-85, 85)) for _ in range(1500)]
        spots += [((rng.uniform(178, 182) + 180) % 360 - 180, rng.uniform(-20, 20)) for _ in range(500)]
        spots += [(rng.uniform(-180, 180), rng.uniform(80, 85)) for _ in range(500)]
        args = ["GEOADD", "g"]
        for i, (lon, lat) in enumerate(spots):
            args += [repr(lon), repr(lat), f"p{i}"]
        c.command(*args)
        names = [f"p{i}".encode() for i in range(len(spots))]
        _, got = c.command("GEOPOS", "g", *names)
        at = {n: (float(p[1][0][1]), float(p[1][1][1])) for n, p in zip(names, got[1])}
        bad = {"radius": [], "box": [], "order": [], "store": []}
        for i in range(300):
            lon, lat = rng.choice(spots) if i % 2 else (rng.uniform(-180, 180), rng.uniform(-85, 85))
            center = (lon, lat)
            size = 10 ** rng.uniform(3.5, 7.2)
            where = ("FROMLONLAT", repr(lon), repr(lat))
            want = {n for n, p in at.items() if dist(center, p) <= size}
            _, got = c.command("GEOSEARCH", "g", *where, "BYRADIUS", repr(size), "m", "ASC")
            found = [x[1] for x in got[1]]
            if set(found) != want or len(found) != len(want):
                bad["radius"].append((center, size, len(found), len(want)))
            far = [dist(center, at[n]) for n in found]
            if any(b < a - 1e-3 for a, b in zip(far, far[1:])):
                bad["order"].append((center, size))
            _, got = c.command("GEOSEARCH", "g", *where, "BYRADIUS", repr(size), "m", "ASC", "COUNT", "7")
            if [dist(center, at[x[1]]) for x in got[1]] != far[:7]:
                bad["order"].append((center, size, "count"))
            raw, _ = c.command("GEOSEARCHSTORE", "out", "g", *where, "BYRADIUS", repr(size), "m")
            if raw != reply_int(len(want)) or c.command("ZCARD", "out")[0] != raw:
                bad["store"].append((center, size, raw))
            high = min(size, 1.5e7)
            want = {n for n, p in at.items() if in_box(center, p, size, high)}
            _, got = c.command("GEOSEARCH", "g", *where, "BYBOX", repr(size), repr(high), "m")
            if {x[1] for x in got[1]} != want:
                bad["box"].append((center, size, high, len(got[1]), len(want)))
        for name, wrong in bad.items():
            ctx.check(name, not wrong, f"{len(wrong)} of 300 searches: {wrong[:3]!r}")


@test(
    "geo_edges",
    checks=("on_the_edge", "opposite_side", "any_far_cells"),
    timeout=20,
)
def geo_edges(ctx):
    """Expected replies are those of Redis 8.12.2."""
    srv = ctx.start_target()
    with ctx.conn(srv) as c:
        c.command("GEOADD", "q", "-3.3703110399192564", "-54.728284083250905", "a", "-3.349735933258266", "-7.281122150092472", "b")
        _, got = c.command("GEORADIUSBYMEMBER", "q", "a", "5277372.537782358", "m")
        ctx.check("on_the_edge", [x[1] for x in got[1]] == [b"a", b"b"], f"got {got!r}")
        # Due south, and far away.
        for lon, lat, to_lon, to_lat, radius in (
            ("79.82759134822481", "3.4637116173230993", "79.82759134822481", "-74.70956215385436", "8694923.793125596"),
            ("3.66", "79.79", "62.46", "-50.91", "1.5005288780241814e+7"),
        ):
            c.command("DEL", "k")
            c.command("GEOADD", "k", lon, lat, "a", to_lon, to_lat, "b")
            _, got = c.command("GEORADIUSBYMEMBER", "k", "a", radius, "m", "ASC")
            ctx.check("on_the_edge", [x[1] for x in got[1]] == [b"a", b"b"], f"{radius}: got {got!r}")
        c.command("DEL", "k")
        c.command("GEOADD", "k", "133.20841566161772", "3.8629153719042506", "a", "133.32943638367072", "3.335162186134375", "b")
        _, got = c.command("GEOSEARCH", "k", "FROMMEMBER", "a", "BYBOX", "50000000", "117400.31454690702", "m", "ASC")
        ctx.check("on_the_edge", [x[1] for x in got[1]] == [b"a", b"b"], f"height: got {got!r}")
        c.command("GEOADD", "n", "57.6762136", "41.7394320", "a", "-122.3237916", "-41.7394294", "b")
        _, got = c.command("GEODIST", "n", "a", "b")
        ctx.check("opposite_side", got[1] == b"20020733.4628", f"got {got!r}")
        c.command("DEL", "k")
        c.command("GEOADD", "k", "76.00966812957226", "48.84122272029475", "o", "-103.9903182", "-48.8412336", "x", "-103.9903409", "-48.8412145", "y")
        _, got = c.command("GEORADIUSBYMEMBER", "k", "o", "30000000", "m", "ASC")
        ctx.check("opposite_side", [x[1] for x in got[1]] == [b"o", b"y", b"x"], f"got {got!r}")
        # Every place is far from the center, in cells on all sides of it.
        spots = [(lon, lat) for lon in (4.0, 6.0) for lat in (50.0, 52.0)]
        for i, (lon, lat) in enumerate(spots):
            c.command("GEOADD", "z", str(lon), str(lat), f"p{i}")
        bad = []
        for lon, lat in [(5.0, 51.0)] + spots:
            for count in range(1, 5):
                _, got = c.command("GEOSEARCH", "z", "FROMLONLAT", str(lon), str(lat), "BYRADIUS", "400", "km", "COUNT", str(count), "ANY")
                if len({x[1] for x in got[1]}) != count:
                    bad.append((lon, lat, count, got))
        ctx.check("any_far_cells", not bad, f"{bad[:3]!r}")


@test(
    "hyperloglog_odd_values",
    checks=("large_value", "cut_value", "infinite_count"),
    timeout=30,
    alone=True,
)
def hyperloglog_odd_values(ctx):
    head = b"HYLL\x01" + bytes(10) + b"\x80"
    srv = ctx.start_target()
    with ctx.conn(srv) as c:
        # Runs far past the last register. An add must not copy all of them for every element.
        c.command("SET", "large", head + bytes(10_000_000))
        began = time.monotonic()
        c.command("PFADD", "large", *(f"e{i}" for i in range(1000)))
        took = time.monotonic() - began
        ctx.check("large_value", took < 1.0, f"1000 adds took {took:.2f}s")
        # The last run misses its second byte.
        for i in range(200):
            c.command("SET", "cut", head + b"q\xa6\x84M")
            c.command("PFADD", "cut", f"e{i}", f"f{i}", f"g{i}")
        raw, _ = c.command("PING")
        ctx.check("cut_value", raw == b"+PONG\r\n", f"got {raw!r}")
        c.command("SET", "full", b"HYLL\x00" + bytes(10) + b"\x80" + b"\xff" * 12288)
        raw, _ = c.command("PFCOUNT", "full")
        ctx.check("infinite_count", raw == b":-9223372036854775808\r\n", f"got {raw!r}")


@test(
    "aof_hyperloglog_restart",
    checks=("counts", "same_bytes"),
    pulse_only=True,
    timeout=40,
)
def aof_hyperloglog_restart(ctx):
    path = os.path.join(ctx.tmpdir, "hll.aof")
    srv = ctx.start_pulse(aof=path)
    keys = ("small", "large", "both", "copy")
    with ctx.conn(srv) as c:
        for i in range(0, 20000, 500):
            c.command("PFADD", "large", *(f"e{j}" for j in range(i, i + 500)))
        c.command("PFADD", "small", *(f"s{j}" for j in range(100)))
        c.command("PFMERGE", "both", "small", "large")
        c.command("PFMERGE", "copy", "small")
        counts = [int(c.command("PFCOUNT", k)[1][1]) for k in keys]
        close = [abs(n - want) <= want * 0.03 for n, want in zip(counts, (100, 20000, 20100, 100))]
        union = int(c.command("PFCOUNT", "small", "large")[1][1])
        ctx.check("counts", all(close) and union == counts[2], f"counts={counts} union={union}")
        before = [c.command("GET", k)[0] for k in keys]
    srv.signal_and_wait(signal.SIGKILL, 3.0)
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        after = [c.command("GET", k)[0] for k in keys]
        ctx.check("same_bytes", after == before, f"differs: {[k for k, a, b in zip(keys, after, before) if a != b]}")


@test(
    "dump_restore_all_types",
    checks=("restored", "expiry", "bad_payload_keeps_key", "restart"),
    pulse_only=True,
    timeout=40,
)
def dump_restore_all_types(ctx):
    path = os.path.join(ctx.tmpdir, "restore.aof")
    srv = ctx.start_pulse(aof=path)
    far = "4102444800000"
    look = {
        "str": ("GET",), "num": ("GET",), "list": ("LRANGE", "0", "-1"), "long": ("LRANGE", "0", "-1"),
        "ints": ("SMEMBERS",), "set": ("SMEMBERS",), "timed": ("SPEXPIRETIME", "MEMBERS", "2", "m", "p"),
        "hash": ("HGETALL",), "big": ("HGETALL",), "hx": ("HPEXPIRETIME", "FIELDS", "2", "f", "g"),
        "z": ("ZRANGE", "0", "-1", "WITHSCORES"), "zbig": ("ZRANGE", "0", "-1", "WITHSCORES"),
        "x": ("XRANGE", "-", "+"),
    }

    def state(c, prefix):
        out = {}
        for k, (cmd, *rest) in look.items():
            v = c.command(cmd, prefix + k, *rest)[0]
            out[k] = (v, c.command("OBJECT", "ENCODING", prefix + k)[0])
        out["groups"] = c.command("XINFO", "GROUPS", prefix + "x")[0]
        # How long the consumer had the entry changes between two calls.
        out["pending"] = re.sub(rb"(\r\nc\r\n):\d+", rb"\1:n", c.command("XPENDING", prefix + "x", "g", "-", "+", "10")[0])
        return out

    with ctx.conn(srv) as c:
        c.command("SET", "str", "ab" * 500)
        c.command("SET", "num", "-70000")
        c.command("RPUSH", "list", "a", "-1", "4095", "-4097", "40000", "9000000", "3000000000", "-9223372036854775808", "")
        c.command("RPUSH", "long", "z" * 9000, *(f"item{i}" for i in range(3000)))
        c.command("SADD", "ints", "3", "70000", "-1")
        c.command("SADD", "set", "a", "b", "1")
        c.command("SADDEX", "timed", "PXAT", far, "MEMBERS", "1", "m")
        c.command("SADD", "timed", "p")
        c.command("HSET", "hash", "f", "v", "n", "12")
        c.command("HSET", "big", "f", "v" * 100, "g", "1")
        c.command("HSET", "hx", "f", "v", "g", "w")
        c.command("HPEXPIREAT", "hx", far, "FIELDS", "1", "f")
        c.command("ZADD", "z", "1", "a", "2.5", "b", "inf", "c", "-0", "d")
        c.command("ZADD", "zbig", *(x for i in range(200) for x in (str(i / 3), f"m{i}")))
        for i in ("1-1", "1-2", "5-0"):
            c.command("XADD", "x", i, "f", i, "g", "7")
        c.command("XADD", "x", "6-0", "other", "v")
        c.command("XGROUP", "CREATE", "x", "g", "0")
        c.command("XREADGROUP", "GROUP", "g", "c", "COUNT", "2", "STREAMS", "x", ">")
        c.command("XNACK", "x", "g", "FAIL", "IDS", "1", "1-2")
        c.command("XDEL", "x", "5-0")
        for k in look:
            payload = c.command("DUMP", k)[1][1]
            expect_raw(c, ("RESTORE", "r:" + k, "0", payload), b"+OK\r\n")
        want = state(c, "")
        got = state(c, "r:")
        ctx.check("restored", got == want, f"differ: {[(k, want[k], got[k]) for k in want if want[k] != got[k]]!r}"[:600])
        payload = c.command("DUMP", "str")[1][1]
        expect_raw(c, ("RESTORE", "r:str", "100000", payload, "REPLACE"), b"+OK\r\n")
        ttl = _c_ttl(c, "r:str")
        ctx.check("expiry", 95 <= ttl <= 100, f"ttl={ttl}")
        # The checksum is right, but the set has the same member twice.
        twice = b"\x02\x02\x01a\x01a\x11\x00"
        twice += crc64_jones(twice).to_bytes(8, "little")
        raw = c.command("RESTORE", "r:list", "0", twice, "REPLACE")[0]
        kept = c.command("LLEN", "r:list")[0]
        ctx.check("bad_payload_keeps_key", raw == b"-ERR Bad data format\r\n" and kept == b":9\r\n", f"{raw!r} {kept!r}")
        before = state(c, "r:")
    srv.signal_and_wait(signal.SIGKILL, 3.0)
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        after = state(c, "r:")
        ctx.check("restart", after == before and 90 <= _c_ttl(c, "r:str") <= 100, f"differ: {[k for k in after if after[k] != before[k]]}")


@test(
    "dump_restore_hostile",
    checks=("nothing", "added", "length", "only_deleted", "read", "duration", "version_16_only", "version_17_only", "counters", "deleted", "huge_list", "name_kept_once", "name_compared_once", "one_block", "memory", "same_node_id", "trim", "ziplist", "idle", "still_there"),
    pulse_only=True,
    timeout=40,
    alone=True,
)
def dump_restore_hostile(ctx):
    top = 2**64 - 1

    def size(v):
        return bytes([v]) if v < 64 else b"\x81" + struct.pack(">Q", v)

    def pack(items):
        """A listpack of small numbers and short strings."""
        out = []
        for x in items:
            if isinstance(x, bytes):
                one = bytes([0x80 | len(x)]) + x
            elif 0 <= x < 128:
                one = bytes([x])
            else:
                one = b"\xf4" + struct.pack("<q", x)
            out.append(one + bytes([len(one)]))
        out = b"".join(out)
        return struct.pack("<IH", len(out) + 7, min(len(items), 65535)) + out + b"\xff"

    def stream(entries, length, last, added, groups=b"\x00", duration=100, counters=(0, 0)):
        """Entries are (sequence, deleted) and all belong to millisecond 1."""
        dead = sum(d for _, d in entries)
        items = [len(entries) - dead, dead, 1, b"f", 0]
        for seq, gone in entries:
            items += [2 | gone, 0, seq - entries[0][0], b"v", 4]
        node = pack(items)
        body = b"\x1b\x01\x10" + struct.pack(">QQ", 1, entries[0][0]) + size(len(node)) + node
        body += size(length) + size(1) + size(last) + size(1) + size(1) + b"\x00\x00" + size(added) + groups
        return body + size(duration) + size(100) + b"\x00" + size(counters[0]) + size(counters[1])

    def seal(body):
        body += b"\x11\x00"
        return body + crc64_jones(body).to_bytes(8, "little")

    refused = {
        "nothing": b"",
        "added": stream([(1, 0), (2, 0)], 2, 2, 1),
        "length": stream([(1, 0)], 2, 1, 5),
        "only_deleted": stream([(1, 1)], 0, 1, 1),
        "read": stream([(1, 0)], 1, 1, 1, groups=b"\x01\x01g\x01\x01\x02\x00\x00\x00"),
        "duration": stream([(1, 0)], 1, 1, 1, duration=2**63 - 1),
    }
    srv = ctx.start_pulse()
    with ctx.conn(srv) as c:
        for name, body in refused.items():
            raw = c.command("RESTORE", "k", "0", seal(body))[0]
            ctx.check(name, raw == b"-ERR Bad data format\r\n", repr(raw))
        # Versions 16 and 17 with nothing else, whose first byte reads as the type of a hash or sorted set.
        for version in (16, 17):
            raw = c.command("RESTORE", "k", "0", bytes([version]) + bytes(9))[0]
            ctx.check(f"version_{version}_only", raw == b"-ERR Bad data format\r\n", repr(raw))
        # Counters at their end go round.
        expect_raw(c, ("RESTORE", "c", "0", seal(stream([(1, 0)], 1, 1, 1, counters=(top, top)))), b"+OK\r\n")
        first = c.command("XADD", "c", "IDMP", "p", "i", "*", "f", "v")[0]
        again = c.command("XADD", "c", "IDMP", "p", "i", "*", "f", "v")[0]
        info = c.command("XINFO", "STREAM", "c")[0]
        ok = first == again and b"$10\r\niids-added\r\n:0\r\n$15\r\niids-duplicates\r\n:0\r\n" in info
        ctx.check("counters", ok, repr((first, again, info)))
        # One live entry and many deleted ones took time that grew with the square of their number.
        many = [(1, 0)] + [(i, 1) for i in range(2, 100_002)]
        dump = stream(many, 1, 100_001, 100_001) + b"\x11\x00" + bytes(8)
        start = time.monotonic()
        expect_raw(c, ("RESTORE", "d", "0", dump), b"+OK\r\n")
        took = time.monotonic() - start
        ctx.check("deleted", took < 1.5, f"took {took:.2f} s")
        # 450 kB that would become a list of 20 million items.
        run = 150_000
        total = 8 + 264 * run + 1
        packed = b"\x07" + struct.pack("<IH", total, 65535) + b"\x00\x01" + b"\xe0\xff\x01" * run + b"\x00\xff"
        body = b"\x12\x01\x02\xc3" + size(len(packed)) + size(total) + packed
        raw = c.command("RESTORE", "l", "0", body + b"\x11\x00" + bytes(8))[0]
        ctx.check("huge_list", raw == b"-ERR Bad data format\r\n", repr(raw))
        # 1,000 entries with one name of 1 MB, which compresses to 4 kB. The name was copied for each
        # entry when the first entry has names of its own, and for each block when deleted entries
        # with higher IDs start new ones. When the first entry spells the name out, each one compared it.
        long = 1_000_000

        def named(first, rest, count, dead):
            name_head, name_tail = b"\xf0" + struct.pack("<I", long), bytes([0x3D, 0x84, 0xC5])
            start = pack([count, dead, 1])[6:-1] + name_head
            parts = [start, None, name_tail + pack([0])[6:-1]]
            if first == "same":
                parts += [pack([0, 0, 0, 1])[6:-1] + name_head, None, name_tail + pack([5, 6])[6:-1]]
            else:
                parts[-1] += pack(first)[6:-1]
            parts[-1] += pack(rest)[6:-1] + b"\xff"
            total = 6 + sum(long if x is None else len(x) for x in parts)
            parts[0] = struct.pack("<IH", total, 65535) + parts[0]
            lzf = b""
            for x in parts:
                if x is None:
                    left = long - 1
                    lzf += b"\x00n" + b"\xe0\xff\x00" * (left // 264)
                    left %= 264
                    while left:
                        lzf += bytes([min(left, 32) - 1]) + b"n" * min(left, 32)
                        left -= min(left, 32)
                else:
                    lzf += b"".join(bytes([len(x[i : i + 32]) - 1]) + x[i : i + 32] for i in range(0, len(x), 32))
            body = b"\x1b\x01\x10" + struct.pack(">QQ", 1, 0) + b"\xc3" + size(len(lzf)) + size(total) + lzf
            return body + size(count) + size(1) + size(99_999) + bytes(4) + size(count + dead) + b"\x00" + size(100) + size(100) + bytes(3) + b"\x11\x00" + bytes(8)

        same = [x for i in range(1, 1001) for x in (2, 0, i, 5, 4)]
        apart = [x for i in range(1, 1001) for x in (2, 0, i, 5, 4, 3, 0, i + 5000, 5, 4)]
        own = [0, 0, 0, 33] + [x for i in range(33) for x in (b"k%d" % i, 5)] + [70]
        # Forget the peak that the list above left.
        with open(f"/proc/{srv.proc.pid}/clear_refs", "w") as f:
            f.write("5")
        for check, payload in (
            ("name_kept_once", named(own, same, 1001, 0)),
            ("name_compared_once", named("same", same, 1001, 0)),
            ("one_block", named([], apart, 1000, 1000)),
        ):
            start = time.monotonic()
            raw = c.command("RESTORE", check, "0", payload)[0]
            took = time.monotonic() - start
            last = c.command("XREVRANGE", check, "+", "-", "COUNT", "1")[0]
            ok = raw == b"+OK\r\n" and b"$6\r\n1-1000\r\n" in last and b"n" * long in last and took < 0.5
            ctx.check(check, ok, f"{raw!r} {len(last)} took {took:.2f} s")
        with open(f"/proc/{srv.proc.pid}/status") as f:
            peak = next(int(x.split()[1]) for x in f if x.startswith("VmHWM"))
        ctx.check("memory", peak < 200_000, f"peak {peak} kB")
        # Two nodes with the first ID 5-0 made XINFO STREAM end the server.
        nodes = b""
        for ms in (1, 2):
            node = pack([1, 0, 1, b"f", 0, 2, ms, 0, b"v", 4])
            nodes += b"\x10" + struct.pack(">QQ", 5, 0) + size(len(node)) + node
        twins = b"\x1b\x02" + nodes + bytes([2, 7, 0, 6, 0, 0, 0, 2, 0]) + size(100) + size(100) + bytes(3)
        raw = c.command("RESTORE", "twins", "0", seal(twins))[0]
        ctx.check("same_node_id", raw == b"-ERR Bad data format\r\n", repr(raw))
        # Each entry that XTRIM removes looked at all those removed before it.
        whole = stream([(i, 0) for i in range(1, 200_001)], 200_000, 200_000, 200_000)
        expect_raw(c, ("RESTORE", "whole", "0", whole + b"\x11\x00" + bytes(8)), b"+OK\r\n")
        start = time.monotonic()
        raw = c.command("XTRIM", "whole", "MAXLEN", "101000")[0]
        took = time.monotonic() - start
        first = c.command("XRANGE", "whole", "-", "+", "COUNT", "1")[0]
        ctx.check("trim", raw == b":99000\r\n" and b"1-99001\r\n" in first and took < 0.7, f"{raw!r} {first!r} took {took:.2f} s")
        # The header of a ziplist says where the last item is and how many there are, and each item
        # how long the one before it was.
        good = struct.pack("<IIH", 17, 13, 2) + b"\x00\x01a\x03\x01b\xff"
        good = struct.pack("<I", len(good)) + good[4:]
        replies = []
        for at, value in ((None, 0), (4, 10), (8, 3), (13, 2)):
            z = bytearray(good)
            if at is not None:
                z[at] = value
            replies.append(c.command("RESTORE", "zl", "0", seal(b"\x0a" + size(len(z)) + bytes(z)), "REPLACE")[0])
        ctx.check("ziplist", replies == [b"+OK\r\n"] + [b"-ERR Bad data format\r\n"] * 3, repr(replies))
        # The clock for idle times has 24 bits.
        expect_raw(c, ("RESTORE", "zl", "0", seal(b"\x00\x01a"), "REPLACE", "IDLETIME", "20000000"), b"+OK\r\n")
        idle = c.command("OBJECT", "IDLETIME", "zl")[0]
        ctx.check("idle", idle in (b":3222784\r\n", b":3222785\r\n"), repr(idle))
        ctx.check("still_there", c.command("PING")[0] == b"+PONG\r\n", "no reply")


def crc64_jones(data):
    crc = 0
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = crc >> 1 ^ (0x95AC9329AC4BC9B5 if crc & 1 else 0)
    return crc


def main():
    ap = argparse.ArgumentParser(description="Pulse integration tests")
    group = ap.add_mutually_exclusive_group(required=True)
    group.add_argument("--reference", action="store_true", help="run portable tests against redis-server")
    group.add_argument("--pulse", metavar="BINARY", help="run against this Pulse binary")
    ap.add_argument("--network", choices=("io_uring", "epoll"), help="fail unless Pulse uses this")
    ap.add_argument("--only", metavar="TEXT", help="run only tests whose name contains this")
    ap.add_argument("--shard", metavar="I/N", default="1/1", help="run only part I of N, counted from 1")
    ap.add_argument("--jobs", type=int, default=min(8, len(os.sched_getaffinity(0))), help="how many tests run at once (default: %(default)s)")
    ns = ap.parse_args()
    shard, shards = map(int, ns.shard.split("/"))
    if not 1 <= shard <= shards:
        ap.error("--shard needs 1 <= I <= N")
    if ns.jobs < 1:
        ap.error("--jobs must be at least 1")

    global NETWORK
    NETWORK = ns.network
    check_tools(None if ns.reference else ns.pulse)
    # Sanity check the test registry.
    names = [t.name for t in TESTS]
    if len(names) != len(set(names)):
        print("integration.py: duplicate test names", file=sys.stderr)
        sys.exit(2)

    if ns.only and not any(ns.only in n for n in names):
        print(f"integration.py: no test name contains {ns.only!r}", file=sys.stderr)
        sys.exit(2)

    passed = failed = skipped = 0
    tests = sorted((t for t in TESTS[shard - 1::shards] if not ns.only or ns.only in t.name), key=lambda t: t.alone)
    results = run_tests([t for t in tests if PULSE_BIN or not t.pulse_only], ns.jobs)
    # A plain kill has to end the servers too.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    try:
        for t in tests:
            if t.pulse_only and PULSE_BIN is None:
                print(f"SKIP {t.name} (pulse only)")
                skipped += 1
                continue
            ok, msg = next(results)
            if ok:
                print(f"PASS {t.name}")
                passed += 1
            else:
                one_line = " ".join(str(msg).splitlines())
                if len(one_line) > 1000:
                    one_line = one_line[:1000] + "..."
                print(f"FAIL {t.name}: {one_line}")
                failed += 1
    finally:
        results.close()
    print(f"{passed + failed + skipped} tests: {passed} passed, {failed} failed, {skipped} skipped")
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
