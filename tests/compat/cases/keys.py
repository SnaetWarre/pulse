import base64

from harness import (make_case, cmd, send, read, sleep_ms, connect, close,
                     silent, unordered, near, shape, member_of, raw_bulk)

FAMILY = "keys"
FUTURE = "4102444800"  # 2100-01-01
DUMP_STRING = base64.b64decode("AAVoZWxsbxEA9MjI4ok/YrY=")
DUMP_LIST = base64.b64decode("EgECDQ0AAAACAIFhAoFiAv8RAP9RHR3/SvkN")
DUMP_HASH = base64.b64decode("EA0NAAAAAgCBZgKBdgL/EQC3SyrQz19KIQ==")
DUMP_SET = base64.b64decode("FAoKAAAAAQCBbQL/EQDqte/Xqee9Fg==")


def C(cid, command, steps, **kw):
    return make_case(FAMILY, cid, command, steps, **kw)


def build():
    cases = []

    cases.append(C("del-unlink-exists-touch", "del", [
        cmd("SET", "a", "1"),
        cmd("SET", "b", "2"),
        cmd("EXISTS", "a", "b", "missing", "a"),
        cmd("TOUCH", "a", "missing"),
        cmd("DEL", "a", "missing"),
        cmd("EXISTS", "a"),
        cmd("UNLINK", "b"),
        cmd("EXISTS", "b"),
        cmd("SET", "", "empty-key"),
        cmd("EXISTS", "", ""),
        cmd("TYPE", ""),
        cmd("DEL", ""),
        cmd("EXISTS", ""),
    ]))

    cases.append(C("type-wrong", "type", [
        cmd("TYPE", "missing"),
        cmd("SET", "s", "v"),
        cmd("LPUSH", "l", "a"),
        cmd("HSET", "h", "f", "v"),
        cmd("SADD", "set", "m"),
        cmd("ZADD", "z", "1", "m"),
        cmd("XADD", "st", "1-1", "f", "v"),
        cmd("TYPE", "s"),
        cmd("TYPE", "l"),
        cmd("TYPE", "h"),
        cmd("TYPE", "set"),
        cmd("TYPE", "z"),
        cmd("TYPE", "st"),
    ]))

    cases.append(C("expire-options", "expire", [
        cmd("SET", "k", "v"),
        cmd("TTL", "k"),
        cmd("PTTL", "k"),
        cmd("EXPIRETIME", "k"),
        cmd("PEXPIRETIME", "k"),
        cmd("EXPIRE", "k", "100000"),
        cmd("TTL", "k", cmp=near(1500, reason="seconds-resolution TTL can tick")),
        cmd("PTTL", "k", cmp=near(1500, reason="milliseconds elapsed between servers")),
        cmd("EXPIRETIME", "k", cmp=near(1500, reason="absolute expiry derived from wall clock")),
        cmd("PEXPIRETIME", "k", cmp=near(1500, reason="absolute ms expiry wall clock")),
        cmd("EXPIRE", "k", "200000", "NX"),
        cmd("TTL", "k", cmp=near(1500, reason="NX must keep the first TTL")),
        cmd("EXPIRE", "k", "300000", "NX"),
        cmd("EXPIRE", "k", "500000", "XX"),
        cmd("TTL", "k", cmp=near(1500, reason="XX updates existing TTL")),
        cmd("EXPIRE", "k", "100000", "GT"),
        cmd("TTL", "k", cmp=near(1500, reason="GT smaller TTL rejected")),
        cmd("EXPIRE", "k", "600000", "GT"),
        cmd("TTL", "k", cmp=near(1500, reason="GT larger TTL accepted")),
        cmd("EXPIRE", "k", "700000", "LT"),
        cmd("TTL", "k", cmp=near(1500, reason="LT larger TTL rejected")),
        cmd("EXPIRE", "k", "20000", "LT"),
        cmd("TTL", "k", cmp=near(1500, reason="LT smaller TTL accepted")),
        cmd("EXPIRE", "k", "100000", "XX", "GT"),
        cmd("EXPIRE", "k", "30000", "XX", "LT"),
        cmd("EXPIRE", "k", "100000", "NX", "GT"),
        cmd("EXPIRE", "k", "100000", "NX", "XX"),
        cmd("EXPIRE", "k", "100000", "GT", "LT"),
        cmd("EXPIRE", "k", "100000", "BOGUS"),
        cmd("EXPIRE", "k", "abc"),
        cmd("EXPIRE", "missing", "100"),
        cmd("PERSIST", "k"),
        cmd("TTL", "k"),
        cmd("PERSIST", "k"),
        cmd("PERSIST", "missing"),
        cmd("SET", "e", "v"),
        cmd("EXPIRE", "e", "100000"),
        cmd("PEXPIRE", "e", "100000000"),
        cmd("TTL", "e", cmp=near(1500, reason="PEXPIRE TTL seconds")),
        cmd("EXPIREAT", "e", FUTURE),
        cmd("TTL", "e", cmp=near(2000, reason="EXPIREAT TTL countdown")),
        cmd("PEXPIREAT", "e", "4102444800000"),
        cmd("TTL", "e", cmp=near(2000, reason="PEXPIREAT TTL countdown")),
        cmd("EXPIRE", "e", "0"),
        cmd("EXISTS", "e"),
        cmd("SET", "e", "v"),
        cmd("PEXPIRE", "e", "-1"),
        cmd("EXISTS", "e"),
        cmd("SET", "e", "v"),
        cmd("EXPIREAT", "e", "1"),
        cmd("EXISTS", "e"),
        cmd("SET", "e", "v"),
        cmd("PEXPIREAT", "e", "1"),
        cmd("EXISTS", "e"),
    ]))

    cases.append(C("expire-actual", "expire", [
        cmd("SET", "short", "v", "PX", "120"),
        cmd("EXISTS", "short"),
        sleep_ms(250),
        cmd("EXISTS", "short"),
        cmd("TTL", "short"),
        cmd("GET", "short"),
        cmd("SET", "long", "v", "PX", "100000"),
        sleep_ms(50),
        cmd("EXISTS", "long"),
        cmd("TTL", "long", cmp=near(1500, reason="TTL after a short sleep")),
    ]))

    cases.append(C("keys-patterns", "keys", [
        cmd("SET", "alpha", "1"),
        cmd("SET", "beta", "2"),
        cmd("SET", "a[1]", "3"),
        cmd("SET", "a*", "4"),
        cmd("MSET", "hello", "1", "hallo", "2", "hxllo", "3", "hllo", "4"),
        cmd("KEYS", "*", cmp=unordered("KEYS does not guarantee key order")),
        cmd("KEYS", "a*", cmp=unordered("KEYS does not guarantee key order")),
        cmd("KEYS", "a[1]"),
        cmd("KEYS", "a\\*"),
        cmd("KEYS", "h?llo", cmp=unordered("KEYS does not guarantee key order")),
        cmd("KEYS", "h[ae]llo", cmp=unordered("KEYS does not guarantee key order")),
        cmd("KEYS", "h[^e]llo", cmp=unordered("KEYS does not guarantee key order")),
        cmd("KEYS", "nomatch"),
        cmd("KEYS", ""),
    ]))

    cases.append(C("scan", "scan", [
        cmd("SET", "a", "1"),
        cmd("SET", "b", "2"),
        cmd("SET", "c", "3"),
        cmd("LPUSH", "l", "x"),
        cmd("SCAN", "0", cmp=unordered(
            "SCAN order and cursor chunks are unspecified", recursive=True)),
        cmd("SCAN", "0", "MATCH", "a*", cmp=unordered(
            "SCAN order is unspecified", recursive=True)),
        cmd("SCAN", "0", "COUNT", "1000", cmp=unordered(
            "SCAN order is unspecified", recursive=True)),
        cmd("SCAN", "0", "TYPE", "string", cmp=unordered(
            "SCAN order is unspecified", recursive=True)),
        cmd("SCAN", "0", "TYPE", "list", cmp=unordered(
            "SCAN order is unspecified", recursive=True)),
        cmd("SCAN", "0", "TYPE", "nosuchtype"),
        cmd("SCAN", "0", "COUNT", "abc"),
        cmd("SCAN", "0", "COUNT", "0"),
        cmd("SCAN", "0", "COUNT", "-1"),
        cmd("SCAN", "0", "BOGUS", "x"),
    ]))

    cases.append(C("rename-copy-move", "rename", [
        cmd("SET", "src", "v"),
        cmd("RENAME", "src", "dst"),
        cmd("GET", "dst"),
        cmd("RENAME", "missing", "x"),
        cmd("SET", "a", "1"),
        cmd("SET", "b", "2"),
        cmd("RENAMENX", "a", "b"),
        cmd("RENAMENX", "a", "c"),
        cmd("GET", "c"),
        cmd("RENAMENX", "missing", "d"),
        cmd("SET", "same", "v"),
        cmd("RENAME", "same", "same"),
        cmd("RENAMENX", "same", "same"),
        cmd("SET", "cs", "copy"),
        cmd("COPY", "cs", "cd"),
        cmd("GET", "cd"),
        cmd("COPY", "cs", "cd"),
        cmd("COPY", "cs", "cd", "REPLACE"),
        cmd("COPY", "missing", "x"),
        cmd("COPY", "cs", "cs"),
        cmd("COPY", "cs", "cs", "REPLACE"),
        cmd("COPY", "cs", "dbcopy", "DB", "1"),
        cmd("SELECT", "1"),
        cmd("GET", "dbcopy"),
        cmd("SELECT", "0"),
        cmd("COPY", "cs", "dbcopy", "DB", "1", "REPLACE"),
        cmd("SELECT", "1"),
        cmd("GET", "dbcopy"),
        cmd("SELECT", "0"),
        cmd("MOVE", "cs", "1"),
        cmd("EXISTS", "cs"),
        cmd("SELECT", "1"),
        cmd("GET", "cs"),
        cmd("SELECT", "0"),
        cmd("MOVE", "missing", "1"),
        cmd("MOVE", "cs", "1"),
        cmd("MOVE", "cs", "abc"),
        cmd("COPY", "cs", "x", "BOGUS", "1"),
        cmd("RENAME", "a"),
        cmd("RENAMENX", "a"),
        cmd("COPY", "a"),
    ], cleanup=(("SELECT", "1"), ("FLUSHDB",))))

    cases.append(C("object", "object", [
        cmd("OBJECT", "ENCODING", "missing"),
        cmd("SET", "s", "hello"),
        cmd("SET", "n", "12345"),
        cmd("LPUSH", "l", "a", "b"),
        cmd("HSET", "h", "f", "v"),
        cmd("SADD", "set", "m"),
        cmd("ZADD", "z", "1", "m"),
        cmd("OBJECT", "ENCODING", "s"),
        cmd("OBJECT", "ENCODING", "n"),
        cmd("OBJECT", "ENCODING", "l"),
        cmd("OBJECT", "ENCODING", "h"),
        cmd("OBJECT", "ENCODING", "set"),
        cmd("OBJECT", "ENCODING", "z"),
        cmd("OBJECT", "REFCOUNT", "s"),
        cmd("OBJECT", "REFCOUNT", "n"),
        cmd("OBJECT", "IDLETIME", "s", cmp=near(2000, reason="idle time depends on elapsed wall clock")),
        cmd("OBJECT", "FREQ", "s"),
        cmd("OBJECT", "BOGUS", "s"),
    ]))

    cases.append(C("dump-restore", "dump", [
        cmd("DUMP", "missing"),
        cmd("SET", "s", "hello"),
        cmd("DUMP", "s"),
        cmd("RESTORE", "r", "0", DUMP_STRING),
        cmd("GET", "r"),
        cmd("RESTORE", "r", "0", DUMP_STRING),
        cmd("RESTORE", "r", "0", DUMP_STRING, "REPLACE"),
        cmd("GET", "r"),
        cmd("RESTORE", "rl", "0", DUMP_LIST),
        cmd("LRANGE", "rl", "0", "-1"),
        cmd("RESTORE", "rh", "0", DUMP_HASH),
        cmd("HGETALL", "rh", cmp=unordered("HGETALL order is unspecified", pairs=True)),
        cmd("RESTORE", "rs", "0", DUMP_SET),
        cmd("SMEMBERS", "rs", cmp=unordered("SMEMBERS order is unspecified")),
        cmd("RESTORE", "ttl", "100000", DUMP_STRING),
        cmd("TTL", "ttl", cmp=near(1500, reason="RESTORE relative TTL countdown")),
        cmd("RESTORE", "abs", "4102444800000", DUMP_STRING, "ABSTTL"),
        cmd("TTL", "abs", cmp=near(2000, reason="RESTORE ABSTTL countdown")),
        cmd("RESTORE", "idle", "0", DUMP_STRING, "REPLACE", "IDLETIME", "10"),
        cmd("RESTORE", "freq", "0", DUMP_STRING, "REPLACE", "FREQ", "5"),
        cmd("RESTORE", "bad", "0", b"not a dump"),
        cmd("RESTORE", "badttl", "-1", DUMP_STRING),
        cmd("RESTORE", "badttl", "abc", DUMP_STRING),
        cmd("RESTORE", "badopt", "0", DUMP_STRING, "BOGUS"),
        cmd("RESTORE", "noargs"),
    ]))

    cases.append(C("sort", "sort", [
        cmd("RPUSH", "l", "3", "1", "2"),
        cmd("SORT", "l"),
        cmd("SORT", "l", "DESC"),
        cmd("SORT", "l", "ASC"),
        cmd("SORT", "l", "LIMIT", "1", "1"),
        cmd("SORT", "l", "LIMIT", "0", "2", "DESC"),
        cmd("SORT", "l", "ALPHA"),
        cmd("SORT", "missing"),
        cmd("SET", "s1", "a"),
        cmd("SET", "s2", "b"),
        cmd("RPUSH", "words", "b", "a", "c"),
        cmd("SORT", "words", "ALPHA"),
        cmd("SORT", "words", "ALPHA", "DESC"),
        cmd("SORT", "l", "BY", "nosort"),
        cmd("RPUSH", "weighted", "1", "2", "3"),
        cmd("SET", "w_1", "30"),
        cmd("SET", "w_2", "10"),
        cmd("SET", "w_3", "20"),
        cmd("SET", "o_1", "one"),
        cmd("SET", "o_2", "two"),
        cmd("SET", "o_3", "three"),
        cmd("SORT", "weighted", "BY", "w_*"),
        cmd("SORT", "weighted", "BY", "w_*", "GET", "o_*"),
        cmd("SORT", "weighted", "BY", "w_*", "GET", "GET", "o_*"),
        cmd("SORT", "weighted", "BY", "w_*", "GET", "#", "GET", "o_*"),
        cmd("SORT", "weighted", "BY", "w_*", "GET", "o_*", "GET", "#", "LIMIT", "0", "2"),
        cmd("SORT", "weighted", "BY", "w_*", "STORE", "dest"),
        cmd("LRANGE", "dest", "0", "-1"),
        cmd("SORT_RO", "weighted", "BY", "w_*", "GET", "o_*"),
        cmd("SORT_RO", "weighted", "STORE", "dest2"),
        cmd("HSET", "h", "f", "v"),
        cmd("SORT", "h"),
        cmd("SORT", "l", "LIMIT", "abc", "1"),
        cmd("SORT", "l", "LIMIT", "0"),
        cmd("SORT", "l", "BOGUS"),
    ]))

    cases.append(C("randomkey", "randomkey", [
        cmd("RANDOMKEY"),
        cmd("SET", "only", "v"),
        cmd("RANDOMKEY"),
        cmd("DEL", "only"),
        cmd("SET", "a", "1"),
        cmd("SET", "b", "2"),
        cmd("RANDOMKEY", cmp=member_of(
            [raw_bulk("a"), raw_bulk("b")],
            "RANDOMKEY picks any existing key")),
        cmd("RANDOMKEY", "extra"),
    ]))

    cases.append(C("bless", "bless|set", [
        cmd("SET", "k", "v"),
        cmd("BLESS", "GET", "k"),
        cmd("BLESS", "SET", "k", "NO-EVICT"),
        cmd("BLESS", "GET", "k"),
        cmd("BLESS", "SCAN", "0", "NO-EVICT", "COUNT", "10",
            cmp=unordered("BLESS SCAN order is unspecified", recursive=True)),
        cmd("BLESS", "CLEAR", "k", "NO-EVICT"),
        cmd("BLESS", "GET", "k"),
        cmd("BLESS", "SET", "missing", "NO-EVICT"),
        cmd("BLESS", "GET", "missing"),
        cmd("BLESS", "CLEAR", "missing", "NO-EVICT"),
        cmd("BLESS", "SCAN", "0", "COUNT", "10"),
    ]))

    cases.append(C("migrate-errors", "migrate", [
        cmd("MIGRATE", "127.0.0.1", "1", "missing", "0", "10"),
        cmd("MIGRATE", "127.0.0.1", "notaport", "key", "0", "10"),
        cmd("MIGRATE", "127.0.0.1", "1", "key", "abc", "10"),
        cmd("MIGRATE", "127.0.0.1", "1", "key", "0", "abc"),
        cmd("MIGRATE", "127.0.0.1", "1", "key", "0", "10", "BOGUS"),
    ]))

    cases.append(C("scan-novalues", "scan", [
        cmd("SCAN", "0", "NOVALUES"),
        cmd("SCAN", "0", "COUNT", "1", "NOVALUES"),
        cmd("SCAN", "0", "NOVALUES", "COUNT", "x"),
        cmd("BLESS", "SCAN", "0", "NO-EVICT", "COUNT", "x", "BAD"),
        cmd("BLESS", "SCAN", "0", "NO-EVICT", "COUNT", "0", "NOVALUES"),
        cmd("BLESS", "SCAN", "0", "NO-EVICT", "COUNT", "x"),
        cmd("BLESS", "SCAN", "0", "NO-EVICT", "COUNT"),
    ]))

    cases.append(C("glob-bytes-above-127", "keys", [
        cmd("SET", "b", "1"),
        cmd("KEYS", b"[a-\xff]"),
        cmd("KEYS", b"[\xc3\xa0-z]"),
        cmd("DEL", "b"),
        cmd("SET", "A", "1"),
        cmd("KEYS", b"[a-\xff]"),
        cmd("SCAN", "0", "MATCH", b"[a-\xff]", "COUNT", "1000"),
        cmd("DEL", "A"),
        cmd("SET", b"\x80", "1"),
        cmd("KEYS", b"[\x7f-\x81]"),
        cmd("KEYS", b"[\x80-\x81]"),
    ]))

    return cases
