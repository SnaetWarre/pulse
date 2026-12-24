from harness import (make_case, cmd, send, read, sleep_ms, connect, close,
                     silent, unordered, near, shape, member_of, raw_bulk)
from harness import picks

FAMILY = "sets"


def C(cid, command, steps, **kw):
    return make_case(FAMILY, cid, command, steps, **kw)


def arr1(vals):
    return [prefix + raw_bulk(v)
            for v in vals
            for prefix in (b"*1\r\n", b"~1\r\n")]


def build():
    cases = []

    cases.append(C("sadd-srem-basic", "sadd", [
        cmd("SADD", "s", "a", "b", "c"),
        cmd("SADD", "s", "a", "d"),
        cmd("SCARD", "s"),
        cmd("SISMEMBER", "s", "a"),
        cmd("SISMEMBER", "s", "missing"),
        cmd("SMISMEMBER", "s", "a", "b", "missing"),
        cmd("SMEMBERS", "s", cmp=unordered("SMEMBERS order is unspecified")),
        cmd("SREM", "s", "a", "missing"),
        cmd("SREM", "s", "b", "c", "d"),
        cmd("EXISTS", "s"),
        cmd("SADD", "s"),
        cmd("SADD", "s", ""),
        cmd("SMEMBERS", "s"),
        cmd("SADD", "bin", b"\x00\xff", b"a\r\nb"),
        cmd("SMEMBERS", "bin", cmp=unordered("SMEMBERS order is unspecified")),
        cmd("SREM", "missing", "a"),
        cmd("SCARD", "missing"),
        cmd("SISMEMBER", "missing", "a"),
        cmd("SMISMEMBER", "missing", "a", "b"),
        cmd("SMEMBERS", "missing"),
        cmd("SREM", "s"),
        cmd("SISMEMBER", "s"),
    ]))

    cases.append(C("set-ops", "sinter", [
        cmd("SADD", "s1", "a", "b", "c", "d"),
        cmd("SADD", "s2", "b", "c", "d", "e"),
        cmd("SADD", "s3", "c", "d", "f"),
        cmd("SDIFF", "s1", "s2", cmp=unordered("SDIFF order is unspecified")),
        cmd("SDIFF", "s1", "s2", "s3", cmp=unordered("SDIFF order is unspecified")),
        cmd("SDIFF", "missing", "s1"),
        cmd("SINTER", "s1", "s2", cmp=unordered("SINTER order is unspecified")),
        cmd("SINTER", "s1", "s2", "s3", cmp=unordered("SINTER order is unspecified")),
        cmd("SINTER", "s1", "missing"),
        cmd("SUNION", "s1", "s2", cmp=unordered("SUNION order is unspecified")),
        cmd("SUNION", "s1", "missing", cmp=unordered("SUNION order is unspecified")),
        cmd("SDIFFSTORE", "dst", "s1", "s2"),
        cmd("SMEMBERS", "dst", cmp=unordered("SMEMBERS order is unspecified")),
        cmd("SINTERSTORE", "dst", "s1", "s2"),
        cmd("SMEMBERS", "dst", cmp=unordered("SMEMBERS order is unspecified")),
        cmd("SUNIONSTORE", "dst", "s1", "missing"),
        cmd("SMEMBERS", "dst", cmp=unordered("SMEMBERS order is unspecified")),
        cmd("SDIFFSTORE", "dst", "s1", "s1"),
        cmd("EXISTS", "dst"),
        cmd("SINTERSTORE", "dst", "s1", "missing"),
        cmd("EXISTS", "dst"),
        cmd("SDIFF"),
        cmd("SINTER"),
        cmd("SUNION"),
        cmd("SDIFFSTORE", "dst"),
    ]))

    cases.append(C("set-card", "sintercard", [
        cmd("SADD", "s1", "a", "b", "c", "d"),
        cmd("SADD", "s2", "b", "c", "d", "e"),
        cmd("SADD", "s3", "c", "d", "f"),
        cmd("SINTERCARD", "2", "s1", "s2"),
        cmd("SINTERCARD", "3", "s1", "s2", "s3"),
        cmd("SINTERCARD", "2", "s1", "s2", "LIMIT", "2"),
        cmd("SINTERCARD", "2", "s1", "s2", "LIMIT", "0"),
        cmd("SINTERCARD", "1", "s1", "LIMIT", "1"),
        cmd("SINTERCARD", "2", "s1", "missing"),
        cmd("SDIFFCARD", "2", "s1", "s2"),
        cmd("SDIFFCARD", "2", "s1", "s2", "LIMIT", "1"),
        cmd("SDIFFCARD", "1", "s1"),
        cmd("SUNIONCARD", "2", "s1", "s2"),
        cmd("SUNIONCARD", "2", "s1", "s2", "LIMIT", "2"),
        cmd("SUNIONCARD", "2", "s1", "s2", "APPROX"),
        cmd("SINTERCARD", "0"),
        cmd("SINTERCARD", "3", "s1", "s2"),
        cmd("SINTERCARD", "2", "s1", "s2", "LIMIT", "-1"),
        cmd("SINTERCARD", "2", "s1", "s2", "BOGUS"),
        cmd("SINTERCARD", "abc", "s1"),
        cmd("SINTERCARD", "2"),
        cmd("SET", "str", "v"),
        cmd("SINTERCARD", "2", "s1", "str"),
        cmd("SDIFF", "s1", "str"),
    ]))

    cases.append(C("spop-srandmember", "spop", [
        cmd("SPOP", "missing"),
        cmd("SPOP", "missing", "2"),
        cmd("SADD", "s", "a", "b", "c"),
        cmd("SPOP", "s", cmp=member_of(
            [raw_bulk(b"a"), raw_bulk(b"b"), raw_bulk(b"c")],
            "SPOP without count returns a random member")),
        cmd("SCARD", "s"),
        cmd("SPOP", "s", "1", cmp=member_of(
            arr1([b"a", b"b", b"c"]),
            "SPOP with count 1 returns one random member as an array")),
        cmd("SPOP", "s", "10", cmp=member_of(
            arr1([b"a", b"b", b"c"]),
            "SPOP count larger than size returns the random remaining member")),
        cmd("EXISTS", "s"),
        cmd("SADD", "s2", "a", "b", "c", "d"),
        cmd("SPOP", "s2", "2", cmp=picks(
            ["a", "b", "c", "d"],
            "SPOP with count 2 returns a random 2-element array")),
        cmd("SPOP", "s2", "0"),
        cmd("SPOP", "s2", "-1"),
        cmd("SPOP", "s2", "abc"),
        cmd("SPOP", "s2", "1", "2"),
        cmd("SPOP"),
        cmd("SADD", "t", "a", "b", "c"),
        cmd("SRANDMEMBER", "t", cmp=member_of(
            [raw_bulk(b"a"), raw_bulk(b"b"), raw_bulk(b"c")],
            "SRANDMEMBER without count returns a random member")),
        cmd("SRANDMEMBER", "t", "1", cmp=member_of(
            arr1([b"a", b"b", b"c"]),
            "SRANDMEMBER count 1 returns one random member array")),
        cmd("SRANDMEMBER", "t", "3", cmp=unordered(
            "SRANDMEMBER with count returns a random-order subset")),
        cmd("SRANDMEMBER", "t", "10", cmp=unordered(
            "SRANDMEMBER count larger than size returns all in random order")),
        cmd("SRANDMEMBER", "t", "-5", cmp=picks(
            ["a", "b", "c"],
            "SRANDMEMBER negative count returns 5 random members with repeats", repeats=True)),
        cmd("SRANDMEMBER", "t", "0"),
        cmd("SRANDMEMBER", "missing"),
        cmd("SRANDMEMBER", "missing", "2"),
        cmd("SRANDMEMBER", "t", "abc"),
        cmd("SRANDMEMBER", "t", "1", "2"),
        cmd("SRANDMEMBER"),
    ]))

    cases.append(C("smove", "smove", [
        cmd("SADD", "src", "a", "b"),
        cmd("SADD", "dst", "c"),
        cmd("SMOVE", "src", "dst", "a"),
        cmd("SMEMBERS", "src", cmp=unordered("SMEMBERS order is unspecified")),
        cmd("SMEMBERS", "dst", cmp=unordered("SMEMBERS order is unspecified")),
        cmd("SMOVE", "src", "dst", "missing"),
        cmd("SMOVE", "missing", "dst", "a"),
        cmd("SMOVE", "src", "src", "b"),
        cmd("SMEMBERS", "src", cmp=unordered("SMEMBERS order is unspecified")),
        cmd("SET", "str", "v"),
        cmd("SMOVE", "src", "str", "x"),
        cmd("SMOVE", "str", "dst", "x"),
        cmd("SADD", "src2", "x"),
        cmd("SMOVE", "src2", "str", "x"),
        cmd("EXISTS", "src2"),
        cmd("SMOVE", "src", "dst"),
    ]))

    cases.append(C("sscan", "sscan", [
        cmd("SADD", "s", "a", "b", "c"),
        cmd("SSCAN", "s", "0", cmp=unordered(
            "SSCAN order and cursor chunks are unspecified", recursive=True)),
        cmd("SSCAN", "s", "0", "MATCH", "a*", cmp=unordered(
            "SSCAN order is unspecified", recursive=True)),
        cmd("SSCAN", "s", "0", "COUNT", "1000", cmp=unordered(
            "SSCAN order is unspecified", recursive=True)),
        cmd("SSCAN", "missing", "0", cmp=unordered(
            "SSCAN order is unspecified", recursive=True)),
        cmd("SSCAN", "s", "abc"),
        cmd("SSCAN", "s", "0", "COUNT", "0"),
        cmd("SSCAN", "s", "0", "BOGUS", "x"),
        cmd("SET", "str", "v"),
        cmd("SSCAN", "str", "0"),
        cmd("SSCAN", "s"),
    ]))

    cases.append(C("saddex-sexpire", "saddex", [
        cmd("SADDEX", "s", "MEMBERS", "2", "a", "b"),
        cmd("SMEMBERS", "s", cmp=unordered("SMEMBERS order is unspecified")),
        cmd("SADDEX", "s", "EX", "100000", "MEMBERS", "1", "c"),
        cmd("STTL", "s", "MEMBERS", "3", "a", "b", "c",
            cmp=near(1500, reason="STTL seconds tick")),
        cmd("SPTTL", "s", "MEMBERS", "1", "c",
            cmp=near(1500, reason="SPTTL milliseconds elapsed")),
        cmd("SEXPIRETIME", "s", "MEMBERS", "1", "a",
            cmp=near(1500, reason="member absolute expiry wall clock")),
        cmd("SPEXPIRETIME", "s", "MEMBERS", "1", "b",
            cmp=near(1500, reason="member absolute ms expiry wall clock")),
        cmd("SADDEX", "s", "MNX", "MEMBERS", "1", "a"),
        cmd("SADDEX", "s", "MNX", "MEMBERS", "1", "d"),
        cmd("SADDEX", "s", "MXX", "MEMBERS", "1", "d"),
        cmd("SADDEX", "s", "MXX", "MEMBERS", "1", "nope"),
        cmd("SADDEX", "s", "PX", "100000000", "MEMBERS", "1", "e"),
        cmd("SADDEX", "s", "KEEPTTL", "MEMBERS", "1", "e"),
        cmd("SADDEX", "s", "EXAT", "4102444800", "MEMBERS", "1", "f"),
        cmd("SADDEX", "s", "PXAT", "4102444800000", "MEMBERS", "1", "g"),
        cmd("SEXPIRE", "s", "100000", "MEMBERS", "2", "a", "b"),
        cmd("SEXPIRE", "s", "200000", "NX", "MEMBERS", "1", "a"),
        cmd("SEXPIRE", "s", "300000", "XX", "MEMBERS", "1", "a"),
        cmd("SEXPIRE", "s", "1000", "GT", "MEMBERS", "1", "a"),
        cmd("SEXPIRE", "s", "1000000", "GT", "MEMBERS", "1", "a"),
        cmd("SEXPIRE", "s", "1000", "LT", "MEMBERS", "1", "a"),
        cmd("SEXPIRE", "s", "100000", "NX", "XX", "MEMBERS", "1", "a"),
        cmd("SPEXPIRE", "s", "100000000", "MEMBERS", "1", "a"),
        cmd("SEXPIREAT", "s", "4102444800", "MEMBERS", "1", "a"),
        cmd("SPEXPIREAT", "s", "4102444800000", "MEMBERS", "1", "a"),
        cmd("SPERSIST", "s", "MEMBERS", "2", "a", "b"),
        cmd("STTL", "s", "MEMBERS", "1", "a"),
        cmd("SEXPIRE", "s", "100000", "MEMBERS", "1", "missing"),
        cmd("SEXPIRE", "s", "100000", "MEMBERS", "0"),
        cmd("SEXPIRE", "s", "100000", "MEMBERS", "2", "a"),
        cmd("SEXPIRE", "missing", "100000", "MEMBERS", "1", "a"),
        cmd("SPERSIST", "missing", "MEMBERS", "1", "a"),
        cmd("SADDEX", "s", "MNX", "MXX", "MEMBERS", "1", "x"),
        cmd("SADDEX", "s", "EX", "10", "PX", "10", "MEMBERS", "1", "x"),
        cmd("SADDEX", "s", "MEMBERS"),
        cmd("SADDEX", "s", "MEMBERS", "2", "onlyone"),
        cmd("SADDEX", "s", "BOGUS", "MEMBERS", "1", "x"),
        cmd("SEXPIRE", "s", "100000", "BOGUS", "MEMBERS", "1", "a"),
        cmd("SEXPIRE", "s", "abc", "MEMBERS", "1", "a"),
        cmd("SET", "str", "v"),
        cmd("SADDEX", "str", "MEMBERS", "1", "a"),
        cmd("SEXPIRE", "str", "100", "MEMBERS", "1", "a"),
    ]))

    cases.append(C("saddex-expire-actual", "sexpire", [
        cmd("SADD", "s", "short", "long"),
        cmd("SPEXPIRE", "s", "120", "MEMBERS", "1", "short"),
        cmd("SISMEMBER", "s", "short"),
        sleep_ms(250),
        cmd("SISMEMBER", "s", "short"),
        cmd("SMEMBERS", "s", cmp=unordered("SMEMBERS order is unspecified")),
        cmd("SPERSIST", "s", "MEMBERS", "1", "long"),
        cmd("STTL", "s", "MEMBERS", "1", "long"),
    ]))

    return cases
