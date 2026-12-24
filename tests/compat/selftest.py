"""Checks that the comparators reject wrong replies: python3 tests/compat/selftest.py"""
from harness import cmd, compare_replies, near, picks, resp, shape, unordered

S, U, N = shape("x"), unordered("x"), near(100, "x")
UP, UR = unordered("x", pairs=True), unordered("x", recursive=True)
L = lambda *a: b"*%d\r\n" % len(a) + b"".join(a)

BAD = [
    (None, b"+OK\r\n", b"+ok\r\n"),
    (S, b"-ERR unknown command\r\n", b"-ERR syntax error\r\n"),
    (S, resp("")[4:], resp("# Server\r\nredis_version:8")[4:]),
    (S, resp("# Server\r\nversion:8")[4:], resp("# Server\r\nredis_version:8")[4:]),
    (S, resp("id=1 name=")[4:], resp("id=1 addr=")[4:]),
    (S, resp("proto", "x1"), resp("server", "x1")),
    (S, b":1\r\n", b"$1\r\n1\r\n"),
    (S, L(b":1\r\n"), L(b":1\r\n", b":2\r\n")),
    (N, b":-1\r\n", b":3\r\n"),
    (N, b":1000\r\n", b":1200\r\n"),
    (U, L(resp("a", "b"), resp("c", "d")), L(resp("b", "a"), resp("c", "d"))),
    (U, resp("a", "a", "b"), resp("a", "b", "b")),
    (UP, resp("f", "1", "g", "2"), resp("f", "2", "g", "1")),
]
P = picks(["a", "b", "c"], "x")
BAD += [
    (P, resp("a", "a"), resp("a", "b")),
    (P, resp("a", "z"), resp("a", "b")),
    (P, resp("a"), resp("a", "b")),
    (picks([("f", "1"), ("g", "2")], "x", repeats=True), resp("f", "2"), resp("f", "1")),
    (S, b"+FULLRESYNC 0\r\n", b"+FULLRESYNC " + b"a" * 40 + b" 1\r\n"),
]
ROW = lambda idle, n: L(L(resp("1-1")[4:], resp("c1")[4:], b":%d\r\n" % idle, b":%d\r\n" % n))
INFO = lambda idle, n: L(L(resp("pending")[4:], b":%d\r\n" % n, resp("idle")[4:], b":%d\r\n" % idle))
BAD += [
    (N, ROW(5, 1), ROW(5, 2)),
    (N, ROW(5, 1), ROW(500, 1)),
    (N, INFO(5, 1), INFO(5, 2)),
    (cmd("TTL", "k", cmp=near(1500, "x")).cmp, b":100\r\n", b":90\r\n"),
    (P, b"-ERR a\r\n", b"-ERR b\r\n"),
]
GOOD = [
    (N, ROW(0, 1), ROW(9, 1)),
    (N, INFO(0, 1), INFO(9, 1)),
    (P, b"-ERR a\r\n", b"-ERR a\r\n"),
    (P, resp("b", "c"), resp("a", "b")),
    (S, resp("# Server\r\nport:1\r\nid:a1")[4:], resp("# Server\r\nport:2\r\nid:b2")[4:]),
    (N, b":1000\r\n", b":950\r\n"),
    (U, L(resp("a", "b"), resp("c", "d")), L(resp("c", "d"), resp("a", "b"))),
    (UR, L(resp("a", "b"), resp("c", "d")), L(resp("d", "c"), resp("a", "b"))),
    (UP, resp("f", "1", "g", "2"), resp("g", "2", "f", "1")),
]
for want, rows in ((False, BAD), (True, GOOD)):
    for i, (cmp, a, b) in enumerate(rows):
        assert compare_replies(a, b, cmp)[0] == want, f"{'GOOD' if want else 'BAD'} {i}"
print(f"ok: {len(BAD)} wrong replies rejected, {len(GOOD)} right ones accepted")
