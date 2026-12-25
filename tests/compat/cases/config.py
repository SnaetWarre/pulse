from harness import (make_case, cmd, send, read, sleep_ms, connect, close,
                     silent, unordered, near, shape, member_of)

FAMILY = "config"


def C(cid, command, steps, **kw):
    return make_case(FAMILY, cid, command, steps, **kw)


CLEAN = (
    ("CONFIG", "SET", "maxmemory", "0"),
    ("CONFIG", "SET", "timeout", "0"),
    ("CONFIG", "SET", "maxmemory-policy", "noeviction"),
    ("CONFIG", "SET", "notify-keyspace-events", ""),
)


def build():
    cases = []

    cases.append(C("config-get", "config|get", [
        cmd("CONFIG", "GET", "maxmemory"),
        cmd("CONFIG", "GET", "MAXMEMORY"),
        cmd("CONFIG", "GET", "timeout"),
        cmd("CONFIG", "GET", "maxmemory-policy"),
        cmd("CONFIG", "GET", "appendonly"),
        cmd("CONFIG", "GET", "databases"),
        cmd("CONFIG", "GET", "save"),
        cmd("CONFIG", "GET", "notify-keyspace-events"),
        cmd("CONFIG", "GET", "maxmemory", "timeout", cmp=unordered(
            "CONFIG GET key/value pair order is unspecified", pairs=True)),
        cmd("CONFIG", "GET", "max*", cmp=unordered(
            "CONFIG GET wildcard order is unspecified", pairs=True)),
        cmd("CONFIG", "GET", "*memory*", cmp=unordered(
            "CONFIG GET wildcard order is unspecified", pairs=True)),
        cmd("CONFIG", "GET", "nosuchparam"),
        cmd("CONFIG", "GET", "port", cmp=shape(
            "CONFIG GET port differs between listening server instances")),
        cmd("CONFIG", "GET", "dir", cmp=shape(
            "CONFIG GET dir differs between server temp directories")),
        cmd("CONFIG", "GET"),
        cmd("CONFIG", "GET", "a", "b", "c"),
    ]))

    cases.append(C("config-set", "config|set", [
        cmd("CONFIG", "SET", "maxmemory", "100000"),
        cmd("CONFIG", "GET", "maxmemory"),
        cmd("CONFIG", "SET", "timeout", "10"),
        cmd("CONFIG", "GET", "timeout"),
        cmd("CONFIG", "SET", "maxmemory-policy", "allkeys-lru"),
        cmd("CONFIG", "GET", "maxmemory-policy"),
        cmd("CONFIG", "SET", "maxmemory", "200000", "timeout", "20"),
        cmd("CONFIG", "GET", "maxmemory"),
        cmd("CONFIG", "GET", "timeout"),
        cmd("CONFIG", "SET", "maxmemory", "300000", "maxmemory", "400000"),
        cmd("CONFIG", "GET", "maxmemory"),
        cmd("CONFIG", "SET", "notify-keyspace-events", "KEA"),
        cmd("CONFIG", "GET", "notify-keyspace-events"),
        cmd("CONFIG", "SET", "notify-keyspace-events", ""),
        cmd("CONFIG", "SET", "nosuchparameter", "1"),
        cmd("CONFIG", "SET", "maxmemory", "notanumber"),
        cmd("CONFIG", "SET", "maxmemory", "-1"),
        cmd("CONFIG", "SET", "timeout", "abc"),
        cmd("CONFIG", "SET", "maxmemory-policy", "bogus-policy"),
        cmd("CONFIG", "SET", "maxmemory"),
        cmd("CONFIG", "SET", "maxmemory", "1", "timeout"),
        cmd("CONFIG", "SET"),
        cmd("CONFIG", "SET", "BOGUS", "1", "EXTRA"),
    ], cleanup=CLEAN))

    cases.append(C("config-misc", "config", [
        cmd("CONFIG", "RESETSTAT"),
        cmd("CONFIG", "RESETSTAT", "extra"),
        cmd("CONFIG", "REWRITE"),
        cmd("CONFIG", "HELP"),
        cmd("CONFIG", "BOGUS"),
        cmd("CONFIG"),
        cmd("CONFIG", "GET", "maxmemory"),
        cmd("CONFIG", "SET", "maxmemory", "0"),
    ], cleanup=CLEAN))

    cases.append(C("config-unit-alone-and-flag-b", "config|set", [
        cmd("CONFIG", "SET", "maxmemory", "100mb"),
        cmd("CONFIG", "SET", "maxmemory", "gb"),
        cmd("CONFIG", "GET", "maxmemory"),
        cmd("CONFIG", "SET", "maxmemory", "100mb"),
        cmd("CONFIG", "SET", "maxmemory", ""),
        cmd("CONFIG", "GET", "maxmemory"),
        cmd("CONFIG", "SET", "maxmemory", "kb1"),
        cmd("CONFIG", "SET", "maxmemory", "-gb"),
        cmd("CONFIG", "SET", "notify-keyspace-events", "abc"),
        cmd("CONFIG", "GET", "notify-keyspace-events"),
        cmd("CONFIG", "SET", "notify-keyspace-events", "mbg"),
        cmd("CONFIG", "GET", "notify-keyspace-events"),
        cmd("CONFIG", "SET", "notify-keyspace-events", "bAKE"),
        cmd("CONFIG", "GET", "notify-keyspace-events"),
    ], cleanup=CLEAN))

    return cases
