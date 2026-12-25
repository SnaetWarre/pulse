"""Differential test harness for Pulse vs Redis 8.12.2.

Only the Python standard library is used.  The reference server decides every
expected reply: a case sends the same bytes to both servers and compares the
raw reply bytes (or applies an explicitly named comparator with a reason).
"""

from __future__ import annotations

import atexit
import errno
import os
import random
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass, field

_PROCESS_LOCK = threading.Lock()
ACTIVE_SERVERS = set()


# ---------------------------------------------------------------------------
# Protocol encoding and parsing


def _to_bytes(a):
    if isinstance(a, bytes):
        return a
    if isinstance(a, bytearray):
        return bytes(a)
    if isinstance(a, str):
        return a.encode("utf-8")
    if isinstance(a, int):
        return str(a).encode()
    if isinstance(a, float):
        return repr(a).encode()
    return str(a).encode()


def resp(*args):
    """Encode a command as a RESP array of bulk strings (same for RESP2/3)."""
    parts = [b"*%d\r\n" % len(args)]
    for a in args:
        a = _to_bytes(a)
        parts.append(b"$%d\r\n" % len(a))
        parts.append(a)
        parts.append(b"\r\n")
    return b"".join(parts)


def raw_bulk(data):
    data = _to_bytes(data)
    return b"$%d\r\n" % len(data) + data + b"\r\n"


def raw_simple(text):
    return b"+" + _to_bytes(text) + b"\r\n"


def raw_error(text):
    return b"-" + _to_bytes(text) + b"\r\n"


def raw_int(n):
    return b":%d\r\n" % n


class ProtocolError(Exception):
    pass


class ConnClosed(Exception):
    pass


class ReadTimeout(Exception):
    pass


def parse_resp(raw):
    """Parse a complete raw RESP reply into (tag_byte, value) nodes."""
    i = 0
    n = len(raw)

    def line():
        nonlocal i
        j = raw.find(b"\r\n", i)
        if j < 0:
            raise ProtocolError("unterminated line in reply")
        v = raw[i:j]
        i = j + 2
        return v

    def item():
        nonlocal i
        if i >= n:
            raise ProtocolError("truncated reply")
        tag = raw[i:i + 1]
        i += 1
        if tag in (b"+", b"-", b"(", b"#", b",", b"_"):
            if tag == b"_":
                # RESP3 null is _\r\n; allow either _\r\n or just _
                if raw[i:i + 2] == b"\r\n":
                    i += 2
                return (tag, None)
            return (tag, line())
        if tag == b":":
            v = line()
            try:
                return (tag, int(v))
            except ValueError:
                return (tag, v)
        if tag in (b"$", b"!", b"="):
            ln = line()
            try:
                ln = int(ln)
            except ValueError:
                raise ProtocolError("bad bulk length")
            if ln == -1:
                return (tag, None)
            if ln < 0 or i + ln + 2 > n:
                raise ProtocolError("bad bulk reply")
            data = raw[i:i + ln]
            i += ln + 2
            return (tag, data)
        if tag in (b"*", b"~", b">"):
            ln = line()
            try:
                ln = int(ln)
            except ValueError:
                raise ProtocolError("bad aggregate length")
            if ln == -1:
                return (tag, None)
            if ln < 0:
                raise ProtocolError("bad aggregate length")
            return (tag, [item() for _ in range(ln)])
        if tag == b"%":
            ln = line()
            ln = int(ln)
            if ln < 0:
                raise ProtocolError("bad map length")
            return (tag, [(item(), item()) for _ in range(ln)])
        if tag == b"|":
            ln = line()
            ln = int(ln)
            for _ in range(ln):
                item()
                item()
            return item()
        raise ProtocolError(f"unexpected reply tag {tag!r}")

    # A RESP3 attribute may precede the actual reply in one raw frame.
    while i < n and raw[i:i + 1] == b"|":
        item()
    return item()


class Client:
    """Buffered RESP socket client preserving the raw reply bytes."""

    def __init__(self, host, port, timeout=2.0):
        self.host = host
        self.port = port
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.settimeout(timeout)
        try:
            self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        self.buf = bytearray()
        self.closed = False

    def close(self):
        if not self.closed:
            self.closed = True
            try:
                self.sock.close()
            except OSError:
                pass

    def _fill(self):
        try:
            chunk = self.sock.recv(65536)
        except socket.timeout:
            raise ReadTimeout("timed out reading reply")
        except (ConnectionResetError, OSError):
            raise ConnClosed("connection reset")
        if not chunk:
            raise ConnClosed("connection closed")
        self.buf.extend(chunk)

    def _read_line(self):
        while True:
            idx = self.buf.find(b"\r\n")
            if idx != -1:
                line = bytes(self.buf[:idx])
                del self.buf[:idx + 2]
                return line
            self._fill()

    def _read_exact(self, n):
        while len(self.buf) < n:
            self._fill()
        data = bytes(self.buf[:n])
        del self.buf[:n]
        return data

    def send_raw(self, data):
        try:
            self.sock.sendall(data)
        except socket.timeout:
            raise ReadTimeout("timed out sending request")
        except (BrokenPipeError, ConnectionResetError, OSError):
            raise ConnClosed("connection closed while sending")

    def read_reply(self, timeout=1.5):
        old = self.sock.gettimeout()
        try:
            self.sock.settimeout(timeout)
        except OSError:
            raise ConnClosed("socket closed")
        try:
            return self._read_reply_locked()
        finally:
            try:
                self.sock.settimeout(old)
            except OSError:
                pass

    def _read_reply_locked(self):
        raw = bytearray()

        def item():
            first = self._read_exact(1)
            raw.extend(first)
            if first in (b"+", b"-", b":"):
                line = self._read_line()
                raw.extend(line + b"\r\n")
                return
            if first == b"_":
                line = self._read_line()
                if line != b"":
                    raise ProtocolError("bad RESP3 null")
                raw.extend(b"\r\n")
                return
            if first in (b"#", b",", b"(", b"!"):
                line = self._read_line()
                raw.extend(line + b"\r\n")
                if first == b"!":
                    raise ProtocolError("blob error not supported")
                return
            if first in (b"$", b"="):
                line = self._read_line()
                raw.extend(line + b"\r\n")
                try:
                    ln = int(line)
                except ValueError:
                    raise ProtocolError(f"bad bulk length {line!r}")
                if ln == -1:
                    return
                if ln < -1:
                    raise ProtocolError(f"bad bulk length {ln}")
                data = self._read_exact(ln + 2)
                raw.extend(data)
                if data[-2:] != b"\r\n":
                    raise ProtocolError("bad bulk terminator")
                return
            if first in (b"*", b"~", b">"):
                line = self._read_line()
                raw.extend(line + b"\r\n")
                try:
                    ln = int(line)
                except ValueError:
                    raise ProtocolError(f"bad aggregate length {line!r}")
                if ln == -1:
                    return
                if ln < 0:
                    raise ProtocolError(f"bad aggregate length {ln}")
                for _ in range(ln):
                    item()
                return
            if first == b"%":
                line = self._read_line()
                raw.extend(line + b"\r\n")
                try:
                    ln = int(line)
                except ValueError:
                    raise ProtocolError(f"bad map length {line!r}")
                if ln < 0:
                    raise ProtocolError(f"bad map length {ln}")
                for _ in range(ln):
                    item()
                    item()
                return
            if first == b"|":
                line = self._read_line()
                raw.extend(line + b"\r\n")
                ln = int(line)
                for _ in range(ln):
                    item()
                    item()
                item()
                return
            raise ProtocolError(f"unexpected reply first byte {first!r}")

        item()
        return bytes(raw)


class Resp3HandshakeError(Exception):
    def __init__(self, raw, side):
        self.raw = raw
        super().__init__(
            f"{side} RESP3 HELLO 3 handshake failed: {raw[:300]!r}"
        )


def open_client(host, port, resp_ver=2, timeout=2.0, side="target"):
    c = Client(host, port, timeout=timeout)
    if resp_ver == 3:
        try:
            c.send_raw(resp("HELLO", "3"))
            raw = c.read_reply(timeout=timeout)
            if raw.startswith(b"-"):
                c.close()
                raise Resp3HandshakeError(raw, side)
            if not raw.startswith(b"%"):
                c.close()
                raise Resp3HandshakeError(raw, side)
        except Resp3HandshakeError:
            raise
        except Exception as e:
            c.close()
            raise Resp3HandshakeError(repr(e).encode(), side)
    return c


_PORTS_USED = set()
_PORTS_LOCK = threading.Lock()


def free_port():
    # Linux gives ports from 32768 up to outgoing connections, so one of those can be taken
    # again before the server binds it. Two workers never get the same port either.
    with _PORTS_LOCK:
        for _ in range(500):
            port = random.randrange(10000, 32768)
            if port in _PORTS_USED:
                continue
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                try:
                    s.bind(("127.0.0.1", port))
                except OSError:
                    continue
            _PORTS_USED.add(port)
            return port
    raise RuntimeError("could not find a free port")


# ---------------------------------------------------------------------------
# Named comparators.  Every use carries a short reason.


def _need_reason(name, reason):
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError(f"comparator {name!r} requires a non-empty reason")


def unordered(reason, pairs=False, recursive=False):
    _need_reason("unordered", reason)
    return {"name": "unordered", "reason": reason, "pairs": bool(pairs),
            "recursive": bool(recursive)}


def near(ms, reason):
    _need_reason("near", reason)
    if ms < 0:
        raise ValueError("near tolerance must be >= 0")
    return {"name": "near", "reason": reason, "ms": ms}


def shape(reason, ignore_lengths=False):
    _need_reason("shape", reason)
    return {"name": "shape", "reason": reason,
            "ignore_lengths": bool(ignore_lengths)}


def member_of(allowed, reason):
    _need_reason("member_of", reason)
    allowed = tuple(_to_bytes(a) for a in allowed)
    return {"name": "member_of", "reason": reason, "allowed": allowed}


def picks(allowed, reason, repeats=False):
    """Random picks: the reference's structure and count, and only items from `allowed`, a list of
    values or of tuples such as (field, value). Without `repeats` no item comes twice."""
    _need_reason("picks", reason)
    rows = [a if isinstance(a, tuple) else (a,) for a in allowed]
    return {"name": "picks", "reason": reason, "repeats": repeats,
            "allowed": {tuple(_to_bytes(v) for v in row) for row in rows}}


def _leaves(node):
    tag, val = node
    if isinstance(val, list):
        shapes, values = [], []
        for x in val:
            s, v = _leaves(x)
            shapes.append(s)
            values += v
        return (tag, tuple(shapes)), values
    return (tag, val is None), [] if val is None else [_to_bytes(val)]


def _picks_ok(node, spec):
    values = _leaves(node)[1]
    width = len(next(iter(spec["allowed"])))
    rows = [tuple(values[i:i + width]) for i in range(0, len(values), width)]
    return all(r in spec["allowed"] for r in rows) and (
        spec["repeats"] or len(set(rows)) == len(rows))


def _canon(node, top=True):
    """Text form that ignores the order of the outermost aggregate only."""
    tag, val = node
    if tag == b"%" and val is not None:
        items = [_canon(k, False) + b"=>" + _canon(v, False) for k, v in val]
    elif tag in (b"*", b"~", b">") and val is not None:
        items = [_canon(x, False) for x in val]
    else:
        return tag + b":" + repr(val).encode()
    return tag + b"[" + b"|".join(sorted(items) if top else items) + b"]"


def _canon_pairs(node, recursive):
    tag, val = node
    inner = _canon_recursive if recursive else (lambda x: _canon(x, False))
    if tag == b"%" and val is not None:
        return b"%" + b"|".join(sorted(inner(k) + b"=>" + inner(v) for k, v in val))
    if tag in (b"*",) and val is not None:
        # Flat [field, value, field, value...] array as in RESP2 HGETALL.
        if len(val) % 2 != 0:
            return None
        pairs = []
        for i in range(0, len(val), 2):
            pairs.append(inner(val[i]) + b"=>" + inner(val[i + 1]))
        pairs.sort()
        return b"pair-array[" + b"|".join(pairs) + b"]"
    return None


def _canon_recursive(node):
    tag, val = node
    if tag == b"%" and val is not None:
        pairs = sorted(_canon_recursive(k) + b"=>" + _canon_recursive(v)
                       for k, v in val)
        return b"%" + b"|".join(pairs)
    if tag in (b"*", b"~", b">") and val is not None:
        items = sorted(_canon_recursive(x) for x in val)
        return tag + b"[" + b"|".join(items) + b"]"
    return _canon(node)


_NAMES = re.compile(rb"(?m)^# .*|[A-Za-z_][\w.\-]*(?=[=:])")
_BINARY = re.compile(rb"[^\t\r\n -~]")
_HEX = re.compile(rb"[0-9a-f]+")
_RUN_ID = re.compile(rb"[0-9a-f]{40}")
# One line per command or error, in no order: only their field names count.
_STAT = re.compile(rb"(?m)^(cmdstat|errorstat|latency_percentiles_usec)_[^:]*:")
_WORD = re.compile(rb"[A-Za-z][A-Za-z_.\- ]*")


def _text_shape_equal(a, b):
    """Same field names in the same order, and the same words where the text is only words."""
    if a is None or b is None or not a or not b:
        return a == b
    if _BINARY.search(a) or _BINARY.search(b):
        return len(a) == len(b)
    if len(a) == len(b) and _HEX.fullmatch(a) and _HEX.fullmatch(b):
        return True
    if _WORD.fullmatch(a) or _WORD.fullmatch(b):
        return a == b
    return _names(a) == _names(b)


def _names(text):
    names = _NAMES.findall(_STAT.sub(rb"\1:", text))
    return list(dict.fromkeys(names)) if _STAT.search(text) else names


def _shape_equal(a, b):
    ta, va = a
    tb, vb = b
    if ta != tb:
        return False
    if ta in (b"-", b"+"):
        return _RUN_ID.sub(b"", va) == _RUN_ID.sub(b"", vb)
    if ta in (b"*", b"~", b">"):
        if va is None or vb is None:
            return va is None and vb is None
        if len(va) != len(vb):
            return False
        return all(_shape_equal(x, y) for x, y in zip(va, vb))
    if ta == b"%":
        if va is None or vb is None:
            return va is None and vb is None
        if len(va) != len(vb):
            return False
        ka = sorted(_canon(k) for k, _ in va)
        kb = sorted(_canon(k) for k, _ in vb)
        if ka != kb:
            return False
        mapb = {_canon(k): v for k, v in vb}
        for k, v in va:
            if not _shape_equal(v, mapb[_canon(k)]):
                return False
        return True
    if ta in (b"$", b"!", b"="):
        return _text_shape_equal(va, vb)
    return True


def _shape_sig(node, depth=0):
    """Loosely structural signature: aggregate tags only, ignore lengths."""
    tag, val = node
    if tag in (b"*", b"~", b">"):
        return tag.decode() + ("null" if val is None else "")
    if tag == b"%":
        return "%" + ("null" if val is None else "")
    if tag in (b"$", b"!", b"="):
        return tag.decode() + ("null" if val is None else "str")
    if tag == b"-":
        return "-" + repr(val)
    return tag.decode()


_TIME_FIELDS = {b"idle", b"inactive", b"seen-time", b"active-time"}
_STREAM_ID = re.compile(rb"\d+-\d+")


def _near_equal(nt, nr, ms):
    """Equal, except that times may differ by `ms`. Times are integers, but not the counters next
    to them: in a reply with names only `_TIME_FIELDS`, and in a pending entry not the last item."""
    (tt, vt), (tr, vr) = nt, nr
    if tt != tr:
        return False, f"type {tt!r} vs {tr!r}"
    if tt == b":":
        # A negative number is an answer of its own (-1: no TTL, -2: no key).
        if vt == vr or (vt >= 0 and vr >= 0 and abs(vt - vr) <= ms):
            return True, ""
        return False, f"{vt} vs {vr}"
    if tt == b"%" and vt is not None and vr is not None:
        vt = [x for pair in vt for x in pair]
        vr = [x for pair in vr for x in pair]
    if not isinstance(vt, list) or not isinstance(vr, list):
        return nt == nr, "values differ"
    if len(vt) != len(vr):
        return False, f"lengths {len(vt)} vs {len(vr)}"
    text = [x[1] if x[0] in (b"$", b"+") else None for x in vr]
    named = len(vr) > 1 and len(vr) % 2 == 0 and all(text[0::2])
    pending = bool(text and text[0] and _STREAM_ID.fullmatch(text[0]))
    for i, (x, y) in enumerate(zip(vt, vr)):
        exact = y[0] == b":" and (
            i == len(vr) - 1 if pending else named and text[i - 1] not in _TIME_FIELDS)
        ok, d = (x == y, "a counter or value differs") if exact else _near_equal(x, y, ms)
        if not ok:
            return False, d
    return True, ""


def compare_replies(target_raw, ref_raw, cmp_spec):
    """Return (ok, detail).  cmp_spec None means exact bytes."""
    if cmp_spec is None:
        if target_raw == ref_raw:
            return True, ""
        return False, first_diff(target_raw, ref_raw)
    name = cmp_spec["name"]
    if name == "member_of":
        allowed = cmp_spec["allowed"]
        if target_raw in allowed and ref_raw in allowed:
            return True, ""
        return False, (
            f"member_of failed: target={_show(target_raw)} "
            f"reference={_show(ref_raw)} allowed={[ _show(x) for x in allowed ]}"
        )
    try:
        nt = parse_resp(target_raw)
        nr = parse_resp(ref_raw)
    except Exception as e:
        return False, f"could not parse reply for {name}: {e}"
    if name == "unordered":
        if cmp_spec.get("recursive") and not cmp_spec.get("pairs"):
            ct, cr = _canon_recursive(nt), _canon_recursive(nr)
        elif cmp_spec.get("pairs"):
            pt, pr = (_canon_pairs(n, cmp_spec["recursive"]) for n in (nt, nr))
            ct = pt if pt is not None else _canon(nt)
            cr = pr if pr is not None else _canon(nr)
        else:
            ct, cr = _canon(nt), _canon(nr)
        if ct == cr:
            return True, ""
        return False, (
            f"unordered mismatch ({cmp_spec['reason']}): "
            f"target={_show(target_raw)} reference={_show(ref_raw)}"
        )
    if name == "picks":
        if nt[0] == b"-" or nr[0] == b"-":
            return nt == nr, first_diff(target_raw, ref_raw)
        if (_leaves(nt)[0] == _leaves(nr)[0] and _picks_ok(nt, cmp_spec)
                and _picks_ok(nr, cmp_spec)):
            return True, ""
        return False, (
            f"picks mismatch ({cmp_spec['reason']}): "
            f"target={_show(target_raw)} reference={_show(ref_raw)}"
        )
    if name == "near":
        ok, detail = _near_equal(nt, nr, cmp_spec["ms"])
        if ok:
            return True, ""
        return False, (
            f"near({cmp_spec['ms']}ms) mismatch ({cmp_spec['reason']}): "
            f"{detail}; target={_show(target_raw)} "
            f"reference={_show(ref_raw)}"
        )
    if name == "shape":
        if cmp_spec.get("ignore_lengths"):
            ok = _shape_sig(nt) == _shape_sig(nr)
        else:
            ok = _shape_equal(nt, nr)
        if ok:
            return True, ""
        return False, (
            f"shape mismatch ({cmp_spec['reason']}): "
            f"target={_show(target_raw)} reference={_show(ref_raw)}"
        )
    return False, f"unknown comparator {name!r}"


def _show(data, limit=400):
    if len(data) > limit:
        return repr(data[:limit]) + f"... [{len(data)} bytes]"
    return repr(data)


def first_diff(a, b):
    n = min(len(a), len(b))
    i = 0
    while i < n and a[i] == b[i]:
        i += 1
    if i == len(a) == len(b):
        return "no difference"
    start = max(0, i - 8)
    end_a = min(len(a), i + 16)
    end_b = min(len(b), i + 16)
    return (
        f"first difference at byte {i} "
        f"(target len {len(a)}, reference len {len(b)}): "
        f"target={a[start:end_a]!r} ({a[start:end_a].hex()}) "
        f"reference={b[start:end_b]!r} ({b[start:end_b].hex()})"
    )


# ---------------------------------------------------------------------------
# Case and step model


@dataclass
class Step:
    kind: str
    args: tuple = ()
    conn: str = "main"
    cmp: dict | None = None
    timeout: float | None = None
    data: object = None


_IN_SECONDS = {"TTL", "EXPIRETIME", "HTTL", "HEXPIRETIME", "STTL", "SEXPIRETIME", "OBJECT"}


def cmd(*args, conn="main", cmp=None, timeout=None):
    if cmp and cmp["name"] == "near" and str(args[0]).upper() in _IN_SECONDS:
        cmp = {**cmp, "ms": 1}
    return Step("cmd", tuple(args), conn, cmp, timeout)


def send(*args, conn="main"):
    return Step("send", tuple(args), conn)


def read(conn="main", cmp=None, timeout=None):
    return Step("read", (), conn, cmp, timeout)


def sleep_ms(ms):
    return Step("sleep", (), "main", None, None, ms)


def connect(name="aux"):
    return Step("connect", (), name)


def close(conn="main"):
    return Step("close", (), conn)


def silent(*args, conn="main"):
    return Step("silent", tuple(args), conn)


@dataclass
class Case:
    id: str
    family: str
    command: str
    steps: list = field(default_factory=list)
    cleanup: tuple = ()
    reset: bool = True
    timeout: float = 5.0
    custom: object = None
    meta: dict = field(default_factory=dict)


def make_case(family, cid, command, steps, cleanup=(), reset=True,
              timeout=5.0, custom=None, meta=None):
    full = cid if cid.startswith(family + "/") else f"{family}/{cid}"
    return Case(
        id=full,
        family=family,
        command=command.lower(),
        steps=list(steps),
        cleanup=tuple(tuple(c) for c in cleanup),
        reset=reset,
        timeout=timeout,
        custom=custom,
        meta=dict(meta or {}),
    )


# ---------------------------------------------------------------------------
# Server processes


def _raw_ping(host, port, timeout=0.25):
    s = None
    try:
        s = socket.create_connection((host, port), timeout=timeout)
        s.settimeout(timeout)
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
    def __init__(self, kind, binary, tmpdir, port=None, aof=None,
                 extra_args=None, appendonly=None, timeout=8.0):
        self.kind = kind
        self.binary = binary
        self.tmpdir = tmpdir
        self.port = port if port is not None else free_port()
        self.aof = aof
        self.extra_args = list(extra_args or [])
        self.appendonly = bool(appendonly) if appendonly is not None else False
        self.timeout = timeout
        self.host = "127.0.0.1"
        self.outpath = os.path.join(tmpdir, "server.out")
        self.errpath = os.path.join(tmpdir, "server.err")
        self.outfh = None
        self.errfh = None
        self.proc = None
        self.ready_port = None

    def argv(self):
        if self.kind == "redis":
            args = [
                self.binary,
                "--bind", "127.0.0.1",
                "--port", str(self.port),
                "--save", "",
                "--dir", self.tmpdir,
                "--loglevel", "warning",
            ]
            if self.appendonly:
                args += ["--appendonly", "yes", "--appendfsync", "always"]
            else:
                args += ["--appendonly", "no"]
            args += self.extra_args
            return args
        args = [
            self.binary,
            "--host", self.host,
            "--port", str(self.port),
        ]
        if self.aof is not None:
            args += ["--aof", self.aof]
        args += self.extra_args
        return args

    def _read(self, path):
        try:
            with open(path, "rb") as f:
                return f.read().decode("utf-8", "replace")
        except OSError:
            return ""

    def log_text(self):
        return self._read(self.outpath) + self._read(self.errpath)

    def start(self):
        os.makedirs(self.tmpdir, exist_ok=True)
        self.outfh = open(self.outpath, "wb")
        self.errfh = open(self.errpath, "wb")
        self.proc = subprocess.Popen(
            self.argv(),
            stdout=self.outfh,
            stderr=self.errfh,
            stdin=subprocess.DEVNULL,
            cwd=self.tmpdir,
            close_fds=True,
        )
        with _PROCESS_LOCK:
            ACTIVE_SERVERS.add(self)
        deadline = time.monotonic() + self.timeout
        try:
            if self.kind == "redis":
                while time.monotonic() < deadline:
                    if self.proc.poll() is not None:
                        raise RuntimeError(
                            f"redis-server exited {self.proc.returncode}: "
                            f"{self.log_text()[-1200:]}"
                        )
                    if _raw_ping(self.host, self.port):
                        return
                    time.sleep(0.01)
                raise RuntimeError(
                    f"redis-server not ready: {self.log_text()[-1200:]}"
                )
            pattern = re.compile(r"pulse: ready on 127\.0\.0\.1:(\d+)")
            while time.monotonic() < deadline:
                if self.proc.poll() is not None:
                    raise RuntimeError(
                        f"pulse exited {self.proc.returncode}: "
                        f"{self.log_text()[-1200:]}"
                    )
                m = pattern.search(self._read(self.errpath) + self._read(self.outpath))
                if m:
                    self.ready_port = int(m.group(1))
                    if self.ready_port != self.port:
                        raise RuntimeError(
                            f"pulse ready port {self.ready_port} != {self.port}"
                        )
                    return
                time.sleep(0.01)
            raise RuntimeError(f"pulse not ready: {self.log_text()[-1200:]}")
        except BaseException:
            self.kill_now()
            raise

    def alive(self):
        return self.proc is not None and self.proc.poll() is None

    def close_files(self):
        for fh in (self.outfh, self.errfh):
            if fh is not None:
                try:
                    fh.close()
                except OSError:
                    pass
        self.outfh = None
        self.errfh = None

    def _unregister(self):
        with _PROCESS_LOCK:
            ACTIVE_SERVERS.discard(self)

    def stop(self, timeout=2.0, graceful=True):
        if self.proc is not None and self.proc.poll() is None:
            try:
                if graceful:
                    self.proc.terminate()
                else:
                    self.proc.kill()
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
                    self.proc.wait(timeout=1.0)
                except subprocess.TimeoutExpired:
                    pass
        self.close_files()
        self._unregister()

    def kill_now(self):
        if self.proc is not None and self.proc.poll() is None:
            try:
                self.proc.kill()
            except ProcessLookupError:
                pass
            try:
                self.proc.wait(timeout=1.0)
            except subprocess.TimeoutExpired:
                pass
        self.close_files()
        self._unregister()


def cleanup_active_servers():
    with _PROCESS_LOCK:
        servers = list(ACTIVE_SERVERS)
    for srv in servers:
        try:
            srv.kill_now()
        except Exception:
            pass


atexit.register(cleanup_active_servers)


# ---------------------------------------------------------------------------
# Case execution


@dataclass
class Result:
    case_id: str
    family: str
    command: str
    resp: int
    status: str  # pass, fail, error
    duration: float = 0.0
    message: str = ""
    history: list = field(default_factory=list)
    target_reply: bytes | None = None
    reference_reply: bytes | None = None
    diff: str = ""
    comparator: str = ""


class CaseFailure(Exception):
    def __init__(self, message, history=None, target_reply=None,
                 reference_reply=None, diff="", comparator="",
                 fault_side=None):
        super().__init__(message)
        self.message = message
        self.history = list(history or [])
        self.target_reply = target_reply
        self.reference_reply = reference_reply
        self.diff = diff
        self.comparator = comparator
        self.fault_side = fault_side


def _display_arg(a):
    a = _to_bytes(a)
    try:
        s = a.decode("utf-8")
        if all(32 <= ord(c) < 127 for c in s):
            return s if len(s) <= 80 else s[:77] + "..."
    except UnicodeDecodeError:
        pass
    return repr(a if len(a) <= 80 else a[:77] + b"...")


def _display_cmd(args):
    return " ".join(_display_arg(a) for a in args)


class Worker:
    """One worker thread owns one target/reference server pair."""

    def __init__(self, target_cfg, ref_cfg, resp_ver=2):
        self.target_cfg = dict(target_cfg)
        self.ref_cfg = dict(ref_cfg)
        self.resp_ver = resp_ver
        self.root = tempfile.mkdtemp(prefix="pulse-compat-")
        self.target = None
        self.reference = None
        self._counter = 0
        self._dirs = []

    def _new_dir(self, label):
        d = os.path.join(self.root, f"{label}-{self._counter}")
        self._counter += 1
        os.makedirs(d, exist_ok=True)
        self._dirs.append(d)
        return d

    def _start_side(self, side):
        cfg = self.target_cfg if side == "target" else self.ref_cfg
        last = None
        for _ in range(6):
            d = self._new_dir(side)
            proc = ServerProc(
                cfg.get("kind", "redis"),
                cfg["binary"],
                d,
                aof=cfg.get("aof"),
                extra_args=cfg.get("extra_args"),
                appendonly=cfg.get("appendonly"),
            )
            try:
                proc.start()
                setattr(self, side, proc)
                return proc
            except Exception as e:
                last = e
                try:
                    proc.kill_now()
                except Exception:
                    pass
        raise RuntimeError(f"could not start {side} server: {last}")

    def ensure_servers(self):
        if self.target is None or not self.target.alive():
            self._start_side("target")
        if self.reference is None or not self.reference.alive():
            self._start_side("reference")

    def restart_side(self, side):
        proc = getattr(self, side)
        if proc is not None:
            try:
                proc.kill_now()
            except Exception:
                pass
        self._start_side(side)

    def start_extra(self, side, kind=None, binary=None, aof=None,
                    extra_args=None, appendonly=None, tmpdir=None):
        """Start a dedicated server process for a custom case (not the pair)."""
        if kind is None:
            cfg = self.target_cfg if side == "target" else self.ref_cfg
            kind = cfg.get("kind", "redis")
            binary = binary or cfg["binary"]
        d = tmpdir or self._new_dir(f"extra-{side}")
        proc = ServerProc(kind, binary, d, aof=aof, extra_args=extra_args,
                          appendonly=appendonly)
        proc.start()
        return proc

    def close(self):
        for proc in (self.target, self.reference):
            if proc is not None:
                try:
                    proc.stop()
                except Exception:
                    pass
        self.target = None
        self.reference = None
        shutil.rmtree(self.root, ignore_errors=True)

    def _connect_pair(self, name, clients, conns, side_fault_box):
        t = self.target
        r = self.reference
        try:
            tc = open_client(t.host, t.port, self.resp_ver, side="target")
        except Resp3HandshakeError as e:
            side_fault_box.append("target")
            raise
        except Exception as e:
            side_fault_box.append("target")
            raise CaseFailure(
                f"target connection failed: {e}", fault_side="target"
            )
        try:
            rc = open_client(r.host, r.port, self.resp_ver, side="reference")
        except Resp3HandshakeError as e:
            tc.close()
            side_fault_box.append("reference")
            raise
        except Exception as e:
            tc.close()
            side_fault_box.append("reference")
            raise CaseFailure(
                f"reference connection failed: {e}", fault_side="reference"
            )
        clients[name] = (tc, rc)

    def execute(self, case):
        start = time.monotonic()
        history = []
        fault = [None]
        clients = {}
        result_status = "pass"
        message = ""
        target_reply = None
        reference_reply = None
        diff = ""
        comparator_name = ""

        if case.custom is not None:
            try:
                details = case.custom(self)
                return Result(case.id, case.family, case.command,
                              self.resp_ver, "pass",
                              time.monotonic() - start, "")
            except CaseFailure as e:
                return Result(
                    case.id, case.family, case.command, self.resp_ver, "fail",
                    time.monotonic() - start, e.message, e.history,
                    e.target_reply, e.reference_reply, e.diff, e.comparator,
                )
            except Exception as e:
                return Result(
                    case.id, case.family, case.command, self.resp_ver, "error",
                    time.monotonic() - start, f"{type(e).__name__}: {e}",
                )
        try:
            self.ensure_servers()
            self._connect_pair("main", clients, None, fault)
            history.append("connect main" +
                           (" (HELLO 3)" if self.resp_ver == 3 else ""))
            tc, rc = clients["main"]
            if case.reset:
                history.append("(setup) main FLUSHDB")
                for side, c in (("target", tc), ("reference", rc)):
                    try:
                        c.send_raw(resp("FLUSHDB"))
                        c.read_reply(timeout=1.5)
                    except (ReadTimeout, ConnClosed) as e:
                        fault[0] = side
                        raise CaseFailure(
                            f"reset FLUSHDB failed on {side}: {e}",
                            history=history, fault_side=side)
            deadline = start + case.timeout
            for st in case.steps:
                if time.monotonic() > deadline:
                    raise CaseFailure(
                        f"case exceeded timeout {case.timeout}s",
                        history=history)
                if st.kind == "sleep":
                    time.sleep(float(st.data) / 1000.0)
                    history.append(f"(sleep) {st.data}ms")
                elif st.kind == "connect":
                    self._connect_pair(st.conn, clients, None, fault)
                    history.append(f"connect {st.conn}" +
                                   (" (HELLO 3)" if self.resp_ver == 3 else ""))
                elif st.kind == "close":
                    pair = clients.pop(st.conn, None)
                    if pair:
                        pair[0].close()
                        pair[1].close()
                    history.append(f"close {st.conn}")
                elif st.kind in ("cmd", "send", "read", "silent"):
                    pair = clients.get(st.conn)
                    if pair is None:
                        raise CaseFailure(
                            f"step uses unconnected connection {st.conn!r}",
                            history=history)
                    ct, cr = pair
                    if st.kind == "read":
                        history.append(f"read {st.conn}")
                        timeout = st.timeout or 1.5
                        raw_t = raw_r = None
                        err_side = None
                        try:
                            raw_t = ct.read_reply(timeout=timeout)
                        except (ReadTimeout, ConnClosed, ProtocolError, OSError) as e:
                            err_side = "target"
                            raise CaseFailure(
                                f"target read failed: {type(e).__name__}: {e}",
                                history=history, fault_side="target")
                        try:
                            raw_r = cr.read_reply(timeout=timeout)
                        except (ReadTimeout, ConnClosed, ProtocolError, OSError) as e:
                            raise CaseFailure(
                                f"reference read failed: {type(e).__name__}: {e}",
                                history=history, fault_side="reference")
                        self._compare_step(st, raw_t, raw_r, history, case)
                        continue
                    req = resp(*st.args)
                    line = f"{st.conn} {_display_cmd(st.args)}"
                    if st.kind in ("cmd", "silent"):
                        history.append(line)
                        timeout = st.timeout or 1.5
                        try:
                            ct.send_raw(req)
                        except (ReadTimeout, ConnClosed, OSError) as e:
                            fault[0] = "target"
                            raise CaseFailure(
                                f"target send failed: {type(e).__name__}: {e}",
                                history=history, fault_side="target")
                        try:
                            cr.send_raw(req)
                        except (ReadTimeout, ConnClosed, OSError) as e:
                            raise CaseFailure(
                                f"reference send failed: {type(e).__name__}: {e}",
                                history=history, fault_side="reference")
                        try:
                            raw_t = ct.read_reply(timeout=timeout)
                        except (ReadTimeout, ConnClosed, ProtocolError, OSError) as e:
                            fault[0] = "target"
                            raise CaseFailure(
                                f"target {_display_arg(st.args[0]) if st.args else ''} "
                                f"failed: {type(e).__name__}: {e}",
                                history=history, fault_side="target")
                        try:
                            raw_r = cr.read_reply(timeout=timeout)
                        except (ReadTimeout, ConnClosed, ProtocolError, OSError) as e:
                            raise CaseFailure(
                                f"reference reply failed: {type(e).__name__}: {e}",
                                history=history, fault_side="reference")
                        if st.kind == "silent":
                            continue
                        self._compare_step(st, raw_t, raw_r, history, case)
                    else:  # send
                        history.append(line + "  (no reply yet)")
                        try:
                            ct.send_raw(req)
                        except (ReadTimeout, ConnClosed, OSError) as e:
                            fault[0] = "target"
                            raise CaseFailure(
                                f"target send failed: {type(e).__name__}: {e}",
                                history=history, fault_side="target")
                        try:
                            cr.send_raw(req)
                        except (ReadTimeout, ConnClosed, OSError) as e:
                            raise CaseFailure(
                                f"reference send failed: {type(e).__name__}: {e}",
                                history=history, fault_side="reference")
                else:
                    raise CaseFailure(
                        f"unknown step kind {st.kind!r}", history=history)
            self._compare_end(clients, history)
        except Resp3HandshakeError as e:
            result_status = "fail"
            message = str(e)
            # HELLO 3 failing is a protocol incompatibility, not a crash;
            # keep the server process running for the next case.
        except CaseFailure as e:
            result_status = "fail"
            message = e.message
            history = e.history or history
            target_reply = e.target_reply
            reference_reply = e.reference_reply
            diff = e.diff
            comparator_name = e.comparator
            if e.fault_side:
                fault[0] = e.fault_side
        except Exception as e:
            result_status = "error"
            message = f"{type(e).__name__}: {e}"
        finally:
            # Always run cleanup commands for global state.
            if case.cleanup:
                for side, proc in (("target", self.target),
                                   ("reference", self.reference)):
                    if proc is None or not proc.alive():
                        continue
                    c = None
                    try:
                        c = Client(proc.host, proc.port, timeout=0.7)
                        for args in case.cleanup:
                            c.send_raw(resp(*args))
                            try:
                                c.read_reply(timeout=0.7)
                            except Exception:
                                break
                    except Exception:
                        pass
                    finally:
                        if c is not None:
                            c.close()
            for tc, rc in clients.values():
                tc.close()
                rc.close()
            # Restart only a server that crashed or timed out.
            if fault[0] in ("target", "reference"):
                try:
                    self.restart_side(fault[0])
                except Exception as e:
                    result_status = "error"
                    message += f" (restart {fault[0]} failed: {e})"
        duration = time.monotonic() - start
        return Result(
            case.id, case.family, case.command, self.resp_ver,
            result_status, duration, message, history,
            target_reply, reference_reply, diff, comparator_name,
        )

    def _compare_end(self, clients, history):
        """After the last step both servers must still run, and every connection must be in the
        same state: a PING finds extra bytes, a closed connection, and a half-read reply."""
        for name, pair in clients.items():
            seen = []
            for c in pair:
                try:
                    c.send_raw(resp("PING"))
                    seen.append(c.read_reply(timeout=0.3))
                except (ReadTimeout, ConnClosed, ProtocolError, OSError) as e:
                    seen.append(type(e).__name__.encode())
            if seen[0] != seen[1]:
                raise CaseFailure(
                    f"connection {name} is in another state after the last step",
                    history=history, target_reply=seen[0], reference_reply=seen[1],
                    diff=first_diff(seen[0], seen[1]), fault_side="target")
        if self.target.alive() != self.reference.alive():
            dead = self.reference if self.target.alive() else self.target
            raise CaseFailure(
                f"only one of the servers is still running, the other exited "
                f"{dead.proc.returncode}: {dead.log_text()[-600:]}",
                history=history, fault_side="target")

    def _compare_step(self, st, raw_t, raw_r, history, case):
        ok, detail = compare_replies(raw_t, raw_r, st.cmp)
        if ok:
            return
        post = []
        if st.cmp is None:
            post.append("comparator=exact")
        else:
            post.append(f"comparator={st.cmp['name']} ({st.cmp['reason']})")
            if st.cmp["name"] in ("member_of", "near"):
                post.append(detail)
        raise CaseFailure(
            f"differential mismatch at '{history[-1] if history else st.kind}'",
            history=history,
            target_reply=raw_t,
            reference_reply=raw_r,
            diff=detail if st.cmp is None else " ".join(post),
            comparator="" if st.cmp is None else st.cmp["name"],
        )
