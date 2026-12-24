from harness import (make_case, cmd, send, read, sleep_ms, connect, close,
                     silent, unordered, near, shape, member_of, raw_bulk)
from harness import picks

FAMILY = "hashes"


def C(cid, command, steps, **kw):
    return make_case(FAMILY, cid, command, steps, **kw)


def build():
    cases = []

    cases.append(C("hset-hget-hdel", "hset", [
        cmd("HSET", "h", "f1", "v1", "f2", "v2"),
        cmd("HGET", "h", "f1"),
        cmd("HGET", "h", "missing"),
        cmd("HSET", "h", "f1", "new"),
        cmd("HGET", "h", "f1"),
        cmd("HMSET", "h", "f3", "v3", "f4", "v4"),
        cmd("HMGET", "h", "f1", "f3", "missing"),
        cmd("HGETALL", "h", cmp=unordered("HGETALL order is unspecified", pairs=True)),
        cmd("HKEYS", "h", cmp=unordered("HKEYS order is unspecified")),
        cmd("HVALS", "h", cmp=unordered("HVALS order is unspecified")),
        cmd("HLEN", "h"),
        cmd("HEXISTS", "h", "f1"),
        cmd("HEXISTS", "h", "missing"),
        cmd("HDEL", "h", "f1", "missing"),
        cmd("HDEL", "h", "f2", "f3", "f4"),
        cmd("EXISTS", "h"),
        cmd("HGET", "missing", "f"),
        cmd("HDEL", "missing", "f"),
        cmd("HLEN", "missing"),
        cmd("HGETALL", "missing"),
        cmd("HSET", "h", "f", "v", "dangling"),
        cmd("HSET"),
        cmd("HGET", "h"),
        cmd("HMSET", "h", "a"),
        cmd("HDEL", "h"),
    ]))

    cases.append(C("hsetnx-value-ops", "hsetnx", [
        cmd("HSETNX", "h", "f", "v1"),
        cmd("HSETNX", "h", "f", "v2"),
        cmd("HGET", "h", "f"),
        cmd("HSETNX", "h", "f2", "v"),
        cmd("HSTRLEN", "h", "f"),
        cmd("HSTRLEN", "h", "missing"),
        cmd("HSTRLEN", "missing", "f"),
        cmd("HINCRBY", "h", "n", "5"),
        cmd("HINCRBY", "h", "n", "-2"),
        cmd("HINCRBY", "h", "n", "0"),
        cmd("HSET", "h", "max", "9223372036854775807"),
        cmd("HINCRBY", "h", "max", "1"),
        cmd("HSET", "h", "min", "-9223372036854775808"),
        cmd("HINCRBY", "h", "min", "-1"),
        cmd("HSET", "h", "bad", "abc"),
        cmd("HINCRBY", "h", "bad", "1"),
        cmd("HSET", "h", "bad2", "1.5"),
        cmd("HINCRBY", "h", "bad2", "1"),
        cmd("HINCRBY", "h", "n", "abc"),
        cmd("HINCRBYFLOAT", "h", "fnum", "0.1"),
        cmd("HINCRBYFLOAT", "h", "fnum", "0.2"),
        cmd("HGET", "h", "fnum"),
        cmd("HINCRBYFLOAT", "h", "fnum", "nan"),
        cmd("HINCRBYFLOAT", "h", "fnum", "inf"),
        cmd("HINCRBYFLOAT", "h", "bad", "1"),
        cmd("HINCRBYFLOAT", "h", "fnum", "abc"),
        cmd("HSET", "h", "", ""),
        cmd("HGET", "h", ""),
        cmd("HSET", "h", b"\x00\xff", b"\r\n\x00"),
        cmd("HGET", "h", b"\x00\xff"),
        cmd("HGETALL", "h", cmp=unordered("HGETALL order is unspecified", pairs=True)),
    ]))

    cases.append(C("wrong-types", "hget", [
        cmd("SET", "s", "v"),
        cmd("LPUSH", "l", "a"),
        cmd("HSET", "s", "f", "v"),
        cmd("HGET", "s", "f"),
        cmd("HGET", "l", "f"),
        cmd("HMSET", "l", "f", "v"),
        cmd("HMGET", "l", "f"),
        cmd("HDEL", "l", "f"),
        cmd("HGETALL", "l", cmp=unordered("HGETALL order is unspecified", pairs=True)),
        cmd("HEXISTS", "l", "f"),
        cmd("HLEN", "l"),
        cmd("HKEYS", "l", cmp=unordered("HKEYS order is unspecified")),
        cmd("HVALS", "l", cmp=unordered("HVALS order is unspecified")),
        cmd("HINCRBY", "s", "f", "1"),
        cmd("HINCRBYFLOAT", "s", "f", "1"),
        cmd("HSTRLEN", "s", "f"),
        cmd("HSETNX", "s", "f", "v"),
    ]))

    cases.append(C("hrandfield", "hrandfield", [
        cmd("HRANDFIELD", "missing"),
        cmd("HSET", "h", "a", "1", "b", "2", "c", "3"),
        cmd("HRANDFIELD", "h", cmp=member_of(
            [raw_bulk("a"), raw_bulk("b"), raw_bulk("c")],
            "HRANDFIELD without count returns a random field")),
        cmd("HRANDFIELD", "h", "1", cmp=member_of(
            [b"*1\r\n" + raw_bulk(x) for x in (b"a", b"b", b"c")],
            "HRANDFIELD 1 returns an array with one random field")),
        cmd("HRANDFIELD", "h", "3", cmp=unordered(
            "HRANDFIELD with count returns fields in random order", recursive=True)),
        cmd("HRANDFIELD", "h", "10", cmp=unordered(
            "HRANDFIELD with count larger than size is random order")),
        cmd("HRANDFIELD", "h", "-5", cmp=picks(
            ["a", "b", "c"],
            "HRANDFIELD with negative count returns 5 random fields with repeats", repeats=True)),
        cmd("HRANDFIELD", "h", "3", "WITHVALUES", cmp=unordered(
            "HRANDFIELD WITHVALUES order is random", pairs=True)),
        cmd("HRANDFIELD", "h", "1", "WITHVALUES", cmp=picks(
            [("a", "1"), ("b", "2"), ("c", "3")],
            "HRANDFIELD 1 WITHVALUES picks a random field/value pair")),
        cmd("HRANDFIELD", "h", "-3", "WITHVALUES", cmp=picks(
            [("a", "1"), ("b", "2"), ("c", "3")],
            "HRANDFIELD negative WITHVALUES repeats random pairs", repeats=True)),
        cmd("HRANDFIELD", "h", "0"),
        cmd("HRANDFIELD", "h", "abc"),
        cmd("HRANDFIELD", "h", "1", "BOGUS"),
        cmd("HRANDFIELD"),
        cmd("LPUSH", "l", "a"),
        cmd("HRANDFIELD", "l"),
    ]))

    cases.append(C("hscan", "hscan", [
        cmd("HSET", "h", "a", "1", "b", "2", "c", "3"),
        cmd("HSCAN", "h", "0", cmp=unordered(
            "HSCAN order and cursor chunks are unspecified", recursive=True)),
        cmd("HSCAN", "h", "0", "MATCH", "a*", cmp=unordered(
            "HSCAN order is unspecified", recursive=True)),
        cmd("HSCAN", "h", "0", "COUNT", "1000", cmp=unordered(
            "HSCAN order is unspecified", recursive=True)),
        cmd("HSCAN", "h", "0", "NOVALUES", cmp=unordered(
            "HSCAN NOVALUES order is unspecified", recursive=True)),
        cmd("HSCAN", "missing", "0", cmp=unordered(
            "HSCAN order is unspecified", recursive=True)),
        cmd("HSCAN", "h", "abc"),
        cmd("HSCAN", "h", "0", "COUNT", "0"),
        cmd("HSCAN", "h", "0", "BOGUS", "x"),
        cmd("SET", "s", "v"),
        cmd("HSCAN", "s", "0"),
        cmd("HSCAN", "h"),
    ]))

    cases.append(C("hexpire", "hexpire", [
        cmd("HSET", "h", "f1", "v1", "f2", "v2"),
        cmd("HEXPIRE", "h", "100000", "FIELDS", "2", "f1", "f2"),
        cmd("HTTL", "h", "FIELDS", "2", "f1", "f2",
            cmp=near(1500, reason="HTTL seconds tick between servers")),
        cmd("HPTTL", "h", "FIELDS", "1", "f1",
            cmp=near(1500, reason="HPTTL milliseconds elapsed")),
        cmd("HEXPIRETIME", "h", "FIELDS", "1", "f1",
            cmp=near(1500, reason="field absolute expiry uses wall clock")),
        cmd("HPEXPIRETIME", "h", "FIELDS", "1", "f1",
            cmp=near(1500, reason="field absolute ms expiry uses wall clock")),
        cmd("HPERSIST", "h", "FIELDS", "1", "f1"),
        cmd("HTTL", "h", "FIELDS", "1", "f1"),
        cmd("HEXPIRE", "h", "100000", "NX", "FIELDS", "1", "f1"),
        cmd("HEXPIRE", "h", "200000", "NX", "FIELDS", "1", "f1"),
        cmd("HEXPIRE", "h", "300000", "XX", "FIELDS", "1", "f1"),
        cmd("HEXPIRE", "h", "1000", "GT", "FIELDS", "1", "f1"),
        cmd("HEXPIRE", "h", "1000000", "GT", "FIELDS", "1", "f1"),
        cmd("HEXPIRE", "h", "1000", "LT", "FIELDS", "1", "f1"),
        cmd("HEXPIRE", "h", "100000", "NX", "XX", "FIELDS", "1", "f1"),
        cmd("HEXPIRE", "h", "100000", "BOGUS", "FIELDS", "1", "f1"),
        cmd("HEXPIRE", "h", "100000", "FIELDS", "1", "missing"),
        cmd("HEXPIRE", "h", "100000", "FIELDS", "0"),
        cmd("HEXPIRE", "h", "100000", "FIELDS", "2", "f1"),
        cmd("HEXPIRE", "missing", "100000", "FIELDS", "1", "f1"),
        cmd("HEXPIRE", "h", "0", "FIELDS", "1", "f2"),
        cmd("HEXISTS", "h", "f2"),
        cmd("HEXPIRE", "h", "100000", "FIELDS"),
        cmd("HPEXPIRE", "h", "100000000", "FIELDS", "1", "f1"),
        cmd("HEXPIREAT", "h", "4102444800", "FIELDS", "1", "f1"),
        cmd("HPEXPIREAT", "h", "4102444800000", "FIELDS", "1", "f1"),
        cmd("HTTL", "h", "FIELDS", "1", "f1",
            cmp=near(2000, reason="absolute expiry converted to TTL seconds")),
        cmd("HPERSIST", "missing", "FIELDS", "1", "f1"),
        cmd("HEXPIRE", "h", "abc", "FIELDS", "1", "f1"),
    ]))

    cases.append(C("hexpire-actual", "hexpire", [
        cmd("HSET", "h", "short", "v", "long", "v"),
        cmd("HPEXPIRE", "h", "120", "FIELDS", "1", "short"),
        cmd("HEXISTS", "h", "short"),
        sleep_ms(250),
        cmd("HGET", "h", "short"),
        cmd("HEXISTS", "h", "short"),
        cmd("HGET", "h", "long"),
        cmd("HPERSIST", "h", "FIELDS", "1", "long"),
        cmd("HTTL", "h", "FIELDS", "1", "long"),
        cmd("HGETALL", "h", cmp=unordered("HGETALL order is unspecified", pairs=True)),
    ]))

    cases.append(C("hsetex-hgetex", "hsetex", [
        cmd("HSETEX", "h", "FIELDS", "2", "f1", "v1", "f2", "v2"),
        cmd("HGETALL", "h", cmp=unordered("HGETALL order is unspecified", pairs=True)),
        cmd("HSETEX", "h", "FIELDS", "1", "f1", "new"),
        cmd("HGET", "h", "f1"),
        cmd("HSETEX", "h", "EX", "100000", "FIELDS", "1", "f1", "v3"),
        cmd("HTTL", "h", "FIELDS", "1", "f1", cmp=near(1500, reason="HSETEX EX TTL")),
        cmd("HSETEX", "h", "PX", "100000000", "FIELDS", "1", "f1", "v4"),
        cmd("HSETEX", "h", "KEEPTTL", "FIELDS", "1", "f1", "v5"),
        cmd("HTTL", "h", "FIELDS", "1", "f1", cmp=near(1500, reason="HSETEX KEEPTTL")),
        cmd("HSETEX", "h", "FNX", "FIELDS", "1", "f1", "v6", "f3", "v7"),
        cmd("HSETEX", "h", "FNX", "FIELDS", "1", "f3", "v7"),
        cmd("HSETEX", "h", "FXX", "FIELDS", "1", "f3", "v8", "fnew", "x"),
        cmd("HSETEX", "h", "FXX", "FIELDS", "1", "f3", "v8"),
        cmd("HSETEX", "h", "FNX", "EX", "100000", "FIELDS", "1", "f9", "v9"),
        cmd("HSETEX", "h", "FXX", "FIELDS", "1", "f9", "v10"),
        cmd("HSETEX", "h", "FNX", "FXX", "FIELDS", "1", "f9", "v"),
        cmd("HSETEX", "h", "EX", "10", "PX", "10", "FIELDS", "1", "f9", "v"),
        cmd("HSETEX", "h", "FIELDS", "0"),
        cmd("HSETEX", "h", "FIELDS", "2", "f1"),
        cmd("HSETEX", "wrong", "FIELDS", "1", "f", "v"),
        cmd("HSETEX", "h", "FIELDS", "1", "f10", "v10", "extra"),
        cmd("HGETEX", "h", "FIELDS", "2", "f1", "missing"),
        cmd("HGETEX", "h", "EX", "100000", "FIELDS", "1", "f1"),
        cmd("HTTL", "h", "FIELDS", "1", "f1", cmp=near(1500, reason="HGETEX EX TTL")),
        cmd("HGETEX", "h", "PERSIST", "FIELDS", "1", "f1"),
        cmd("HTTL", "h", "FIELDS", "1", "f1"),
        cmd("HGETEX", "h", "PX", "100000000", "FIELDS", "1", "f1"),
        cmd("HGETEX", "h", "EX", "10", "PX", "10", "FIELDS", "1", "f1"),
        cmd("HGETEX", "missing", "FIELDS", "1", "f1"),
        cmd("HGETEX", "h", "FIELDS", "0"),
        cmd("HGETEX", "h", "BOGUS", "FIELDS", "1", "f1"),
        cmd("HGETEX", "h"),
    ]))

    cases.append(C("hgetdel", "hgetdel", [
        cmd("HSET", "h", "f1", "v1", "f2", "v2"),
        cmd("HGETDEL", "h", "FIELDS", "2", "f1", "missing"),
        cmd("HGET", "h", "f1"),
        cmd("HGETDEL", "h", "FIELDS", "1", "f2"),
        cmd("EXISTS", "h"),
        cmd("HGETDEL", "missing", "FIELDS", "1", "f"),
        cmd("HGETDEL", "h", "FIELDS", "0"),
        cmd("HGETDEL", "h", "FIELDS", "2", "a"),
        cmd("HGETDEL", "h", "BOGUS", "1", "f"),
        cmd("HGETDEL", "h"),
        cmd("SET", "s", "v"),
        cmd("HGETDEL", "s", "FIELDS", "1", "f"),
    ]))

    cases.append(C("himport", "himport|set", [
        cmd("HIMPORT", "PREPARE", "fs", "a", "b", "c"),
        cmd("HIMPORT", "SET", "h", "fs", "1", "2", "3"),
        cmd("HGETALL", "h", cmp=unordered("HGETALL order is unspecified", pairs=True)),
        cmd("HIMPORT", "PREPARE", "fs2", "x", "y"),
        cmd("HIMPORT", "SET", "h2", "fs2", "10", "20"),
        cmd("HGETALL", "h2", cmp=unordered("HGETALL order is unspecified", pairs=True)),
        cmd("HIMPORT", "DISCARD", "fs"),
        cmd("HIMPORT", "SET", "h3", "fs", "1"),
        cmd("HIMPORT", "DISCARD", "missing"),
        cmd("HIMPORT", "DISCARDALL"),
        cmd("HIMPORT", "SET", "h4", "fs2", "1"),
        cmd("HIMPORT", "PREPARE", "bad"),
        cmd("HIMPORT", "SET", "h5", "missingfs", "1", "2"),
        cmd("HIMPORT", "SET", "h6", "fs2", "1", "2", "3"),
        cmd("HIMPORT", "BOGUS"),
        cmd("HIMPORT", "DISCARDALL", "extra"),
    ]))

    return cases
