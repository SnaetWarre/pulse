import time

from harness import (make_case, cmd, send, read, sleep_ms, connect, close,
                     silent, unordered, near, shape, member_of)

FAMILY = "strings"
FUTURE = str(int(time.time()) + 10000)
FUTURE_MS = str(int(time.time() * 1000) + 10000000)


def C(cid, command, steps, **kw):
    return make_case(FAMILY, cid, command, steps, **kw)


def build():
    cases = []

    # SET conditions, GET, and option interactions.
    cases.append(C("set/condition-get", "set", [
        cmd("SET", "k", "v"),
        cmd("GET", "k"),
        cmd("SET", "k", "v2", "NX"),
        cmd("GET", "k"),
        cmd("SET", "k", "v2", "XX"),
        cmd("GET", "k"),
        cmd("SET", "missing", "v", "XX"),
        cmd("EXISTS", "missing"),
        cmd("SET", "missing", "v", "NX"),
        cmd("GET", "missing"),
        cmd("SET", "k", "v3", "GET"),
        cmd("GET", "k"),
        cmd("SET", "new", "v", "NX", "GET"),
        cmd("SET", "new", "v2", "NX", "GET"),
        cmd("SET", "new", "v3", "XX", "GET"),
        cmd("SET", "absent", "v", "XX", "GET"),
    ]))

    cases.append(C("set/ifeq-ifne-digest", "set", [
        cmd("SET", "k", "hello"),
        cmd("SET", "k", "x", "IFEQ", "nope"),
        cmd("GET", "k"),
        cmd("SET", "k", "x", "IFEQ", "hello"),
        cmd("GET", "k"),
        cmd("SET", "k", "y", "IFNE", "x"),
        cmd("SET", "k", "y", "IFNE", "HELLO"),
        cmd("GET", "k"),
        # DIGEST of "hello" (XXH3-64 hex) from the reference.
        cmd("SET", "k2", "hello"),
        cmd("SET", "k2", "z", "IFDEQ", "9555e8555c62dcfd"),
        cmd("GET", "k2"),
        cmd("SET", "k2", "z", "IFDEQ", "0000000000000000"),
        cmd("SET", "k2", "z", "IFDNE", "9555e8555c62dcfd"),
        cmd("SET", "k2", "z", "IFDNE", "0000000000000000"),
        cmd("GET", "k2"),
        cmd("SET", "fresh", "v", "IFEQ", "anything"),
        cmd("SET", "fresh", "v", "IFNE", "anything"),
        cmd("EXISTS", "fresh"),
    ]))

    cases.append(C("set/expiry", "set", [
        cmd("SET", "ex", "v", "EX", "100"),
        cmd("TTL", "ex", cmp=near(1500, reason="TTL seconds depends on elapsed wall time")),
        cmd("PTTL", "ex", cmp=near(1500, reason="PTTL milliseconds depends on elapsed wall time")),
        cmd("SET", "ex", "v2", "KEEPTTL"),
        cmd("TTL", "ex", cmp=near(1500, reason="KEEPTTL keeps a slightly elapsed TTL")),
        cmd("SET", "px", "v", "PX", "100000"),
        cmd("TTL", "px", cmp=near(1500, reason="PX converted to TTL seconds rounds")),
        cmd("PTTL", "px", cmp=near(1500, reason="PTTL millisecond deadline elapsed")),
        cmd("SET", "exat", "v", "EXAT", FUTURE),
        cmd("TTL", "exat", cmp=near(2000, reason="absolute expiry converted to TTL")),
        cmd("SET", "pxat", "v", "PXAT", FUTURE_MS),
        cmd("TTL", "pxat", cmp=near(2000, reason="absolute millisecond expiry converted")),
        cmd("SET", "exat", "v2"),
        cmd("TTL", "exat"),
        cmd("SET", "pxat", "v2"),
        cmd("TTL", "pxat"),
        cmd("SET", "zero", "v", "EX", "0"),
        cmd("GET", "zero"),
        cmd("SET", "neg", "v", "EX", "-1"),
        cmd("SET", "negpx", "v", "PX", "-1"),
        cmd("SET", "past", "v", "EXAT", "1"),
        cmd("EXISTS", "past"),
        cmd("SET", "past", "v", "PXAT", "1"),
        cmd("EXISTS", "past"),
        cmd("SET", "bad", "v", "EX", "abc"),
        cmd("SET", "bad", "v", "PX", "abc"),
        cmd("SET", "bad", "v", "EXAT", "abc"),
        cmd("SET", "bad", "v", "EX", "9223372036854775808"),
    ]))

    cases.append(C("set/conflicts-case-order", "set", [
        cmd("SET", "k", "v", "NX", "XX"),
        cmd("SET", "k", "v", "XX", "NX"),
        cmd("SET", "k", "v", "EX", "10", "PX", "20"),
        cmd("SET", "k", "v", "EX", "10", "EX", "20"),
        cmd("SET", "k", "v", "GET", "GET"),
        cmd("SET", "k", "v", "ifeq", "x", "nx"),
        cmd("SET", "k", "v", "nx", "ex", "100"),
        cmd("SET", "k", "v", "EX", "100", "NX"),
        cmd("SET", "k", "v", "NX", "EX", "100"),
        cmd("SET", "k", "v", "GET", "EX", "100", "NX"),
        cmd("SET", "k", "v", "BOGUS"),
        cmd("SET", "k", "v", "NX", "BOGUS"),
        cmd("SET", "k", "v", "EX"),
        cmd("SET", "k"),
        cmd("SET"),
        cmd("SET", "k", "v", "EX", "10", "extra"),
    ]))

    cases.append(C("set/empty-binary", "set", [
        cmd("SET", "", ""),
        cmd("GET", ""),
        cmd("SET", b"\x00\xff\r\n", b"\x00\r\n\xff value"),
        cmd("GET", b"\x00\xff\r\n"),
        cmd("SET", "bin", bytes(range(256))),
        cmd("STRLEN", "bin"),
        cmd("GET", "bin"),
    ]))

    cases.append(C("get/missing-type", "get", [
        cmd("GET", "missing"),
        cmd("SET", "s", "v"),
        cmd("GET", "s"),
        cmd("LPUSH", "l", "a"),
        cmd("GET", "l"),
        cmd("GET"),
        cmd("GET", "a", "b"),
    ]))

    cases.append(C("getset-getdel-getex", "getset", [
        cmd("SET", "k", "v1"),
        cmd("GETSET", "k", "v2"),
        cmd("GET", "k"),
        cmd("GETSET", "new", "v"),
        cmd("GETDEL", "k"),
        cmd("EXISTS", "k"),
        cmd("GETDEL", "missing"),
        cmd("SET", "e", "v", "EX", "100"),
        cmd("GETEX", "e"),
        cmd("TTL", "e", cmp=near(1500, reason="GETEX without options keeps expiry")),
        cmd("GETEX", "e", "EX", "200"),
        cmd("TTL", "e", cmp=near(1500, reason="GETEX EX updates expiry")),
        cmd("GETEX", "e", "PERSIST"),
        cmd("TTL", "e"),
        cmd("GETEX", "e", "PX", "100000"),
        cmd("TTL", "e", cmp=near(1500, reason="GETEX PX sets expiry")),
        cmd("GETEX", "e", "EXAT", FUTURE),
        cmd("GETEX", "e", "PXAT", FUTURE_MS),
        cmd("GETEX", "e", "EX", "10", "PX", "10"),
        cmd("GETEX", "e", "PERSIST", "EX", "10"),
        cmd("GETEX", "missing", "EX", "10"),
        cmd("GETEX", "e", "BOGUS"),
        cmd("GETEX", "e", "EX", "0"),
    ]))

    cases.append(C("mset-mget-msetnx", "mset", [
        cmd("MSET", "a", "1", "b", "2", "c", "3"),
        cmd("MGET", "a", "b", "c", "missing"),
        cmd("MSET", b"\x00", b"\xff", "", ""),
        cmd("MGET", b"\x00", ""),
        cmd("MSETNX", "b", "x", "d", "4"),
        cmd("MGET", "b", "d"),
        cmd("MSETNX", "d", "x", "e", "5"),
        cmd("MGET", "d", "e"),
        cmd("MSET", "a"),
        cmd("MSET", "a", "1", "b"),
        cmd("MSETNX", "x", "1", "y"),
        cmd("MGET"),
        cmd("MSET", "k", "v"),
        cmd("MGET", "k", "k"),
    ]))

    cases.append(C("msetex", "msetex", [
        cmd("MSETEX", "1", "a", "1", "NX", "EX", "100"),
        cmd("TTL", "a", cmp=near(1500, reason="shared expiry countdown")),
        cmd("MSETEX", "2", "a", "2", "b", "3", "XX", "EX", "100"),
        cmd("MGET", "a", "b"),
        cmd("MSETEX", "1", "a", "5", "NX", "EX", "100"),
        cmd("GET", "a"),
        cmd("MSETEX", "2", "b", "4", "c", "5", "EX", "100", "NX"),
        cmd("MGET", "b", "c"),
        cmd("MSETEX", "1", "d", "1", "PX", "100000"),
        cmd("MSETEX", "1", "e", "1", "EXAT", FUTURE),
        cmd("MSETEX", "1", "f", "1", "PXAT", FUTURE_MS),
        cmd("MSETEX", "1", "g", "1", "KEEPTTL"),
        cmd("MSETEX", "0", "EX", "100"),
        cmd("MSETEX", "2", "a", "1", "EX", "100"),
        cmd("MSETEX", "1", "a", "1", "NX", "XX", "EX", "100"),
        cmd("MSETEX", "1", "a", "1", "EX", "10", "PX", "10"),
        cmd("MSETEX", "1", "a", "1", "EX", "0"),
        cmd("MSETEX", "1", "a", "1", "EX", "100", "NX"),
        cmd("GET", "a"),
    ]))

    cases.append(C("setnx-setex-psetex", "setnx", [
        cmd("SETNX", "k", "v1"),
        cmd("SETNX", "k", "v2"),
        cmd("GET", "k"),
        cmd("SETEX", "ex", "100", "v"),
        cmd("TTL", "ex", cmp=near(1500, reason="SETEX TTL seconds")),
        cmd("SETEX", "ex", "0", "v"),
        cmd("SETEX", "ex", "-1", "v"),
        cmd("SETEX", "ex", "abc", "v"),
        cmd("SETEX", "ex", "10"),
        cmd("PSETEX", "px", "100000", "v"),
        cmd("TTL", "px", cmp=near(1500, reason="PSETEX TTL seconds")),
        cmd("PSETEX", "px", "0", "v"),
        cmd("PSETEX", "px", "-1", "v"),
        cmd("PSETEX", "px", "abc", "v"),
    ]))

    cases.append(C("append-strlen-getrange-setrange", "append", [
        cmd("APPEND", "k", "hello"),
        cmd("APPEND", "k", " world"),
        cmd("GET", "k"),
        cmd("STRLEN", "k"),
        cmd("APPEND", "k", b"\x00\xff"),
        cmd("STRLEN", "k"),
        cmd("APPEND", "empty", ""),
        cmd("EXISTS", "empty"),
        cmd("GETRANGE", "k", "0", "4"),
        cmd("GETRANGE", "k", "-5", "-1"),
        cmd("GETRANGE", "k", "100", "200"),
        cmd("GETRANGE", "k", "-100", "100"),
        cmd("GETRANGE", "k", "3", "1"),
        cmd("GETRANGE", "missing", "0", "-1"),
        cmd("SUBSTR", "k", "0", "4"),
        cmd("SETRANGE", "r", "5", "x"),
        cmd("STRLEN", "r"),
        cmd("GET", "r"),
        cmd("SETRANGE", "r", "0", "abc"),
        cmd("GET", "r"),
        cmd("SETRANGE", "r", "2", ""),
        cmd("GET", "r"),
        cmd("SETRANGE", "r", "-1", "x"),
        cmd("SETRANGE", "r", "abc", "x"),
        cmd("GETRANGE", "k", "abc", "1"),
        cmd("APPEND", "k"),
    ]))

    cases.append(C("incr-decr-int64", "incr", [
        cmd("INCR", "n"),
        cmd("INCR", "n"),
        cmd("DECR", "n"),
        cmd("DECR", "zero"),
        cmd("INCRBY", "n", "10"),
        cmd("DECRBY", "n", "3"),
        cmd("SET", "max", "9223372036854775807"),
        cmd("INCR", "max"),
        cmd("INCRBY", "max", "1"),
        cmd("GET", "max"),
        cmd("SET", "min", "-9223372036854775808"),
        cmd("DECR", "min"),
        cmd("DECRBY", "min", "1"),
        cmd("GET", "min"),
        cmd("SET", "bad1", "abc"),
        cmd("INCR", "bad1"),
        cmd("SET", "bad2", "1.0"),
        cmd("INCR", "bad2"),
        cmd("SET", "bad3", "+1"),
        cmd("INCR", "bad3"),
        cmd("SET", "bad4", " 1"),
        cmd("INCR", "bad4"),
        cmd("SET", "bad5", "01"),
        cmd("INCR", "bad5"),
        cmd("SET", "bad6", "-0"),
        cmd("INCR", "bad6"),
        cmd("SET", "bad7", ""),
        cmd("INCR", "bad7"),
        cmd("INCRBY", "n", "abc"),
        cmd("INCRBY", "n", "9223372036854775808"),
        cmd("SET", "big", "18446744073709551615"),
        cmd("INCR", "big"),
        cmd("LPUSH", "l", "a"),
        cmd("INCR", "l"),
        cmd("INCR"),
        cmd("INCR", "a", "b"),
    ]))

    cases.append(C("incrbyfloat-decrby", "incrbyfloat", [
        cmd("INCRBYFLOAT", "f", "0.1"),
        cmd("INCRBYFLOAT", "f", "0.2"),
        cmd("GET", "f"),
        cmd("INCRBYFLOAT", "f", "1e2"),
        cmd("INCRBYFLOAT", "f", "-1e2"),
        cmd("SET", "neg", "-0"),
        cmd("INCRBYFLOAT", "neg", "0"),
        cmd("INCRBYFLOAT", "f", "nan"),
        cmd("INCRBYFLOAT", "f", "inf"),
        cmd("INCRBYFLOAT", "f", "-inf"),
        cmd("INCRBYFLOAT", "f", "abc"),
        cmd("SET", "bad", "abc"),
        cmd("INCRBYFLOAT", "bad", "1"),
        cmd("LPUSH", "l", "a"),
        cmd("INCRBYFLOAT", "l", "1"),
        cmd("INCRBYFLOAT", "huge", "1e308"),
        cmd("INCRBYFLOAT", "huge", "1e308"),
        cmd("INCRBYFLOAT", "x", "1e-400"),
        cmd("GET", "x"),
    ]))

    cases.append(C("digest-delex", "digest", [
        cmd("DIGEST", "missing"),
        cmd("SET", "k", "hello"),
        cmd("DIGEST", "k"),
        cmd("SET", "empty", ""),
        cmd("DIGEST", "empty"),
        cmd("LPUSH", "l", "a"),
        cmd("DIGEST", "l"),
        cmd("DIGEST"),
        cmd("DELEX", "k", "IFEQ", "hello"),
        cmd("EXISTS", "k"),
        cmd("SET", "k", "hello"),
        cmd("DELEX", "k", "IFEQ", "no"),
        cmd("DELEX", "k", "IFNE", "no"),
        cmd("EXISTS", "k"),
        cmd("SET", "k", "hello"),
        cmd("DELEX", "k", "IFDEQ", "9555e8555c62dcfd"),
        cmd("EXISTS", "k"),
        cmd("SET", "k", "hello"),
        cmd("DELEX", "k", "IFDNE", "0000000000000000"),
        cmd("EXISTS", "k"),
        cmd("DELEX", "missing", "IFEQ", "x"),
        cmd("DELEX", "k", "BOGUS"),
    ]))

    cases.append(C("increx", "increx", [
        cmd("INCREX", "n"),
        cmd("GET", "n"),
        cmd("INCREX", "n", "BYINT", "5"),
        cmd("INCREX", "n", "BYFLOAT", "1.5"),
        cmd("INCREX", "n", "BYINT", "2", "EX", "100"),
        cmd("TTL", "n", cmp=near(1500, reason="INCREX EX seconds countdown")),
        cmd("INCREX", "n", "BYINT", "2", "PX", "100000"),
        cmd("INCREX", "n", "BYINT", "2", "EXAT", FUTURE),
        cmd("INCREX", "n", "BYINT", "2", "PXAT", FUTURE_MS),
        cmd("INCREX", "n", "BYINT", "2", "PERSIST"),
        cmd("TTL", "n"),
        cmd("INCREX", "bounded", "BYINT", "5", "SATURATE", "LBOUND", "0", "UBOUND", "10"),
        cmd("INCREX", "bounded", "BYINT", "20", "SATURATE", "LBOUND", "0", "UBOUND", "10"),
        cmd("INCREX", "bounded", "BYFLOAT", "1.5", "ENX"),
        cmd("INCREX", "n", "BYFLOAT", "nan"),
        cmd("INCREX", "n", "BYINT", "9223372036854775807"),
        cmd("INCREX", "n", "BYINT", "1", "BOGUS"),
        cmd("SET", "str", "abc"),
        cmd("INCREX", "str", "BYINT", "1"),
        cmd("INCREX"),
    ]))

    cases.append(C("lcs", "lcs", [
        cmd("SET", "a", "ohmytext"),
        cmd("SET", "b", "mynewtext"),
        cmd("LCS", "a", "b"),
        cmd("LCS", "a", "b", "LEN"),
        cmd("LCS", "a", "b", "IDX"),
        cmd("LCS", "a", "b", "IDX", "MINMATCHLEN", "4"),
        cmd("LCS", "a", "b", "IDX", "WITHMATCHLEN"),
        cmd("LCS", "a", "b", "IDX", "MINMATCHLEN", "4", "WITHMATCHLEN"),
        cmd("LCS", "a", "b", "LEN", "IDX"),
        cmd("LCS", "a", "missing"),
        cmd("LCS", "missing", "b"),
        cmd("LPUSH", "l", "x"),
        cmd("LCS", "a", "l"),
        cmd("LCS", "a"),
    ]))

    cases.append(C("increx/bounds-and-order", "increx", [
        cmd("INCREX", "x", "BYFLOAT", "5", "LBOUND", "inf"),
        cmd("INCREX", "x", "BYFLOAT", "5", "UBOUND", "-inf"),
        cmd("INCREX", "x", "BYFLOAT", "1", "LBOUND", "inf", "UBOUND", "inf", "SATURATE"),
        cmd("INCREX", "x", "BYFLOAT", "1", "LBOUND", "inf", "UBOUND", "inf"),
        cmd("INCREX", "x", "BYFLOAT", "5", "LBOUND", "-inf"),
        cmd("INCREX", "x", "BYFLOAT", "5", "UBOUND", "inf"),
        cmd("INCREX", "d", "ENX", "PERSIST", "BYINT", "x"),
        cmd("INCREX", "d", "PERSIST", "ENX", "BYFLOAT", "nan"),
        cmd("INCREX", "d", "BYINT", "x", "ENX", "PERSIST"),
        cmd("SET", "a", "-1e4932"),
        cmd("INCREX", "a", "BYFLOAT", "1e4932", "LBOUND", "1e4932", "SATURATE"),
    ]))

    # A sum past the largest long double is out of bounds, whether bounds are given or not.
    steps = []
    for start, by in (("1e4932", "1.1e4932"), ("-1e4932", "-1.1e4932")):
        for bounds in ([], ["UBOUND", "5"], ["LBOUND", "5"], ["UBOUND", "inf"], ["LBOUND", "-inf"], ["LBOUND", "inf", "UBOUND", "inf"], ["EX", "100"]):
            for sat in ([], ["SATURATE"]):
                steps += [cmd("SET", "f", start), cmd("INCREX", "f", "BYFLOAT", by, *bounds, *sat), cmd("GET", "f"), cmd("TTL", "f")]
    cases.append(C("increx/past-the-largest", "increx", steps))

    cases.append(C("delex/wrong-type-first", "delex", [
        cmd("RPUSH", "l", "x"),
        cmd("DELEX", "l", "BAD", "x"),
        cmd("DELEX", "l", "IFDEQ", "zz"),
        cmd("DELEX", "l", "IFEQ", "x"),
        cmd("SET", "k", "v"),
        cmd("DELEX", "k", "BAD", "x"),
        cmd("DELEX", "k", "IFDEQ", "zz"),
        cmd("DELEX", "l"),
    ]))

    cases.append(C("incrbyfloat/longest-number", "incrbyfloat", [
        cmd("INCRBYFLOAT", "a", "1." + "1" * 5117),
        cmd("INCRBYFLOAT", "b", "1." + "1" * 5118),
        cmd("HINCRBYFLOAT", "h", "f", "1." + "1" * 5118),
        cmd("INCREX", "c", "BYFLOAT", "1." + "1" * 5118),
        cmd("SET", "s", "1." + "1" * 5118),
        cmd("INCRBYFLOAT", "s", "1"),
    ]))

    cases.append(C("lcs/limit-with-missing-key", "lcs", [
        cmd("CONFIG", "SET", "proto-max-bulk-len", "1mb"),
        cmd("SETRANGE", "a", "300000", "x"),
        cmd("SET", "e", ""),
        cmd("LCS", "a", "m"),
        cmd("LCS", "a", "m", "LEN"),
        cmd("LCS", "a", "m", "IDX"),
        cmd("LCS", "m", "a"),
        cmd("LCS", "a", "e"),
        cmd("LCS", "m", "e"),
    ], cleanup=[("CONFIG", "SET", "proto-max-bulk-len", "512mb")]))

    return cases
