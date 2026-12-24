from harness import (make_case, cmd, send, read, sleep_ms, connect, close,
                     silent, unordered, near, shape, member_of)

FAMILY = "transactions"


def C(cid, command, steps, **kw):
    return make_case(FAMILY, cid, command, steps, **kw)


def build():
    cases = []

    cases.append(C("multi-exec", "multi", [
        cmd("MULTI"),
        cmd("SET", "a", "1"),
        cmd("INCR", "a"),
        cmd("GET", "a"),
        cmd("EXEC"),
        cmd("GET", "a"),
        cmd("EXEC"),
        cmd("DISCARD"),
        cmd("MULTI"),
        cmd("SET", "b", "2"),
        cmd("DISCARD"),
        cmd("GET", "b"),
        cmd("MULTI"),
        cmd("MULTI"),
        cmd("PING"),
        cmd("EXEC"),
        cmd("MULTI", "extra"),
        cmd("EXEC", "extra"),
        cmd("DISCARD", "extra"),
    ]))

    cases.append(C("multi-errors", "multi", [
        cmd("MULTI"),
        cmd("SET", "a", "1"),
        cmd("NO_SUCH_COMMAND"),
        cmd("EXEC"),
        cmd("GET", "a"),
        cmd("MULTI"),
        cmd("GET"),
        cmd("SET", "b", "2"),
        cmd("EXEC"),
        cmd("GET", "b"),
        cmd("MULTI"),
        cmd("SET", "c", "3"),
        cmd("GET", "c"),
        cmd("EXEC"),
        cmd("MULTI"),
        cmd("FLUSHDB"),
        cmd("EXEC"),
        cmd("DBSIZE"),
    ]))

    cases.append(C("watch-abort", "watch", [
        cmd("SET", "k", "v"),
        cmd("WATCH", "k"),
        cmd("MULTI"),
        cmd("SET", "k", "new"),
        connect("other"),
        cmd("SET", "k", "other", conn="other"),
        cmd("EXEC"),
        cmd("GET", "k"),
        cmd("UNWATCH"),
        cmd("WATCH", "k"),
        cmd("MULTI"),
        cmd("GET", "k"),
        cmd("EXEC"),
        cmd("WATCH", "missing"),
        cmd("MULTI"),
        cmd("SET", "k", "z"),
        cmd("EXEC"),
        cmd("GET", "k"),
        cmd("WATCH", "missing"),
        cmd("UNWATCH"),
        cmd("MULTI"),
        cmd("SET", "k", "u"),
        cmd("EXEC"),
        cmd("GET", "k"),
        cmd("WATCH", "missing2"),
        cmd("MULTI"),
        cmd("SET", "missing2", "created"),
        cmd("SET", "other", "x"),
        cmd("EXEC"),
        cmd("GET", "missing2"),
        cmd("WATCH", "a", "b"),
        cmd("MULTI"),
        cmd("SET", "a", "1"),
        cmd("SET", "b", "2"),
        cmd("EXEC"),
        cmd("MULTI"),
        cmd("WATCH", "a"),
        cmd("EXEC"),
        cmd("WATCH"),
        cmd("UNWATCH", "extra"),
        close("other"),
    ]))

    cases.append(C("watch-same-connection", "watch", [
        cmd("SET", "k", "v"),
        cmd("WATCH", "k"),
        cmd("SET", "k", "same"),
        cmd("MULTI"),
        cmd("GET", "k"),
        cmd("EXEC"),
        cmd("GET", "k"),
        cmd("WATCH", "a", "b"),
        cmd("WATCH", "c"),
        cmd("MULTI"),
        cmd("PING"),
        cmd("EXEC"),
    ]))

    cases.append(C("multi-stateful", "exec", [
        cmd("SET", "s", "v"),
        cmd("MULTI"),
        cmd("SET", "s", "v2"),
        cmd("LPUSH", "l", "a", "b"),
        cmd("LRANGE", "l", "0", "-1"),
        cmd("HSET", "h", "f", "v"),
        cmd("HGETALL", "h", cmp=unordered("HGETALL order is unspecified", pairs=True)),
        cmd("EXISTS", "s"),
        cmd("DEL", "missing"),
        cmd("EXEC"),
        cmd("DBSIZE"),
        cmd("MULTI"),
        cmd("SET", "s", "v3"),
        cmd("EXEC"),
        cmd("GET", "s"),
        cmd("MULTI"),
        cmd("SET", "s", "v4"),
        cmd("DISCARD"),
    ]))

    return cases
