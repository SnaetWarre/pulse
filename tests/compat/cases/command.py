from harness import (make_case, cmd, send, read, sleep_ms, connect, close,
                     silent, unordered, near, shape, member_of)

FAMILY = "command"


def C(cid, command, steps, **kw):
    return make_case(FAMILY, cid, command, steps, **kw)


def build():
    cases = []

    cases.append(C("command-core", "command", [
        cmd("COMMAND", cmp=unordered(
            "COMMAND returns the full command table in unspecified order", recursive=True)),
        cmd("COMMAND", "COUNT"),
        cmd("COMMAND", "COUNT", "extra"),
        cmd("COMMAND", "INFO", "GET"),
        cmd("COMMAND", "INFO", "GET", "SET", "NOSUCHCOMMAND"),
        cmd("COMMAND", "INFO", cmp=unordered(
            "COMMAND INFO with no args returns entries in unspecified order", recursive=True)),
        cmd("COMMAND", "INFO", cmp=unordered(
            "COMMAND INFO with no args returns entries in unspecified order", recursive=True)),
        cmd("COMMAND", "INFO", "get"),
        cmd("COMMAND", "HELP"),
        cmd("COMMAND", "BOGUS"),
    ]))

    cases.append(C("command-docs", "command|docs", [
        cmd("COMMAND", "DOCS", "GET"),
        cmd("COMMAND", "DOCS", "GET", "SET"),
        cmd("COMMAND", "DOCS", "GET", "NOSUCHCOMMAND"),
        cmd("COMMAND", "DOCS", cmp=unordered(
            "COMMAND DOCS returns entries in unspecified order", pairs=True, recursive=True)),
        cmd("COMMAND", "DOCS", cmp=unordered(
            "COMMAND DOCS returns entries in unspecified order", pairs=True, recursive=True)),
        cmd("COMMAND", "DOCS", "a", "b"),
    ]))

    cases.append(C("command-list", "command|list", [
        cmd("COMMAND", "LIST", cmp=unordered(
            "COMMAND LIST order is unspecified")),
        cmd("COMMAND", "LIST", "FILTERBY", "MODULE", "nosuchmodule"),
        cmd("COMMAND", "LIST", "FILTERBY", "ACLCAT", "string", cmp=unordered(
            "COMMAND LIST ACLCAT order is unspecified")),
        cmd("COMMAND", "LIST", "FILTERBY", "ACLCAT", "nosuchcat"),
        cmd("COMMAND", "LIST", "FILTERBY", "PATTERN", "get*", cmp=unordered(
            "COMMAND LIST PATTERN order is unspecified")),
        cmd("COMMAND", "LIST", "FILTERBY", "PATTERN", "nomatch*"),
        cmd("COMMAND", "LIST", "FILTERBY", "PATTERN"),
        cmd("COMMAND", "LIST", "FILTERBY", "BOGUS", "x"),
        cmd("COMMAND", "LIST", "BOGUS"),
        cmd("COMMAND", "LIST", "FILTERBY"),
    ]))

    cases.append(C("command-getkeys", "command|getkeys", [
        cmd("COMMAND", "GETKEYS", "GET", "k"),
        cmd("COMMAND", "GETKEYS", "SET", "k", "v"),
        cmd("COMMAND", "GETKEYS", "MSET", "a", "1", "b", "2"),
        cmd("COMMAND", "GETKEYS", "DEL", "a", "b", "c"),
        cmd("COMMAND", "GETKEYS", "EVAL", "return 1", "2", "k1", "k2", "arg"),
        cmd("COMMAND", "GETKEYS", "EVAL", "return 1", "0", "arg"),
        cmd("COMMAND", "GETKEYS", "ZADD", "z", "1", "m"),
        cmd("COMMAND", "GETKEYS", "SORT", "src", "BY", "w_*", "GET", "o_*", "STORE", "dst"),
        cmd("COMMAND", "GETKEYS", "SORT", "src", "STORE", "dst"),
        cmd("COMMAND", "GETKEYS", "GET"),
        cmd("COMMAND", "GETKEYS", "NOSUCH", "k"),
        cmd("COMMAND", "GETKEYS", "PING"),
        cmd("COMMAND", "GETKEYS", "MSET", "a", "1", "b"),
        cmd("COMMAND", "GETKEYS", "EVAL", "return 1", "abc"),
        cmd("COMMAND", "GETKEYS", "GET", "k", "extra"),
        cmd("COMMAND", "GETKEYS", "GET"),
        cmd("COMMAND", "GETKEYS"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "GET", "k"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "MSET", "a", "1", "b", "2"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "DEL", "a", "b"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "EVAL", "return 1", "1", "k1", "a"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "PING"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "NOSUCH", "k"),
        cmd("COMMAND", "GETKEYSANDFLAGS"),
    ]))

    cases.append(C("command-getkeys-special", "command|getkeys", [
        cmd("COMMAND", "GETKEYSANDFLAGS", "SORT_RO", "a", "STORE", "b"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "SORT", "a", "STORE", "b", "STORE", "c"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "SORT", "a", "BY", "store", "DESC", "STORE", "x"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "SORT", "a", "LIMIT", "store", "b", "STORE", "x"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "SORT", "a", "GET", "store", "b"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "SORT", "a", "LIMIT", "0", "STORE", "x"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "SORT", "a", "STORE"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "SPUBLISH", "a", "b"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "SPUBLISH", "a"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "SSUBSCRIBE", "a", "b"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "SUNSUBSCRIBE", "a"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "CONFIG"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "OBJECT"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "CONFIG", "GET"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "OBJECT", "ENCODING"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "GEORADIUS", "a", "1", "2", "3", "m", "STORE", "b"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "GEORADIUS", "a", "1", "2", "3", "m", "STORE", "b", "STOREDIST", "c"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "GEORADIUS", "a", "1", "2", "3", "m", "STOREDIST", "c", "STORE", "b", "COUNT", "store", "x"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "GEORADIUSBYMEMBER", "a", "store", "b", "m", "STORE", "c"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "GEORADIUS_RO", "a", "1", "2", "3", "m", "STORE", "b"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "MIGRATE", "h", "1", "", "0", "10", "KEYS", "a", "b"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "MIGRATE", "h", "1", "k", "0", "10"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "MIGRATE", "h", "1", "k", "0", "10", "KEYS", "a", "b"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "MIGRATE", "h", "1", "", "0", "10", "AUTH", "KEYS", "KEYS", "a"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "MIGRATE", "h", "1", "", "0", "10", "AUTH2", "u", "KEYS", "KEYS", "a"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "MIGRATE", "h", "1", "", "0", "10", "AUTH", "KEYS"),
        cmd("COMMAND", "GETKEYSANDFLAGS", "MIGRATE", "h", "1", "", "0", "10", "KEYS"),
    ]))

    cases.append(C("command-list-category", "command|list", [
        cmd("COMMAND", "LIST", "FILTERBY", "ACLCAT", "@read"),
        cmd("COMMAND", "LIST", "FILTERBY", "ACLCAT", "nosuch"),
    ]))

    cases.append(C("command-docs-order", "command|docs", [
        cmd("COMMAND", "DOCS", "BRPOPLPUSH"),
        cmd("COMMAND", "DOCS", "ZRANGEBYSCORE"),
    ]))

    return cases
