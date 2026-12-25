from harness import (make_case, cmd, send, read, sleep_ms, connect, close,
                     silent, unordered, near, shape, member_of)

FAMILY = "blocking"


def C(cid, command, steps, **kw):
    return make_case(FAMILY, cid, command, steps, **kw)


def build():
    cases = []

    cases.append(C("blpop-brpop", "blpop", [
        cmd("RPUSH", "l", "a", "b", "c"),
        cmd("BLPOP", "l", "0.01", timeout=1.5),
        cmd("BRPOP", "l", "0.01", timeout=1.5),
        cmd("BLPOP", "missing", "l", "0.01", timeout=1.5),
        cmd("BLPOP", "missing", "0.01", timeout=1.5),
        cmd("BRPOP", "missing", "0.01", timeout=1.5),
        cmd("BLPOP", "missing", "-1"),
        cmd("BLPOP", "missing", "abc"),
        cmd("BLPOP", "missing"),
        cmd("SET", "str", "v"),
        cmd("BLPOP", "str", "0.01", timeout=1.5),
        cmd("BRPOP", "str", "0.01", timeout=1.5),
    ]))

    cases.append(C("blpop-wait-order", "blpop", [
        connect("w1"),
        connect("w2"),
        send("BLPOP", "q", "0", conn="w1"),
        sleep_ms(30),
        send("BLPOP", "q", "0", conn="w2"),
        sleep_ms(30),
        cmd("RPUSH", "q", "first"),
        read("w1", timeout=2.0),
        sleep_ms(20),
        cmd("RPUSH", "q", "second"),
        read("w2", timeout=2.0),
        close("w1"),
        close("w2"),
    ]))

    cases.append(C("blpop-unblock-timeout-zero", "blpop", [
        connect("w"),
        send("BLPOP", "q", "0", conn="w"),
        sleep_ms(30),
        cmd("RPUSH", "q", "x"),
        read("w", timeout=2.0),
        close("w"),
        connect("w2"),
        send("BRPOP", "q1", "q2", "0", conn="w2"),
        sleep_ms(30),
        cmd("RPUSH", "q1", "a"),
        read("w2", timeout=2.0),
        close("w2"),
    ]))

    cases.append(C("blmove-brpoplpush", "blmove", [
        cmd("RPUSH", "src", "a", "b", "c"),
        cmd("BLMOVE", "src", "dst", "LEFT", "RIGHT", "0.01", timeout=1.5),
        cmd("LRANGE", "src", "0", "-1"),
        cmd("LRANGE", "dst", "0", "-1"),
        cmd("BLMOVE", "src", "dst", "RIGHT", "LEFT", "0.01", timeout=1.5),
        cmd("BLMOVE", "missing", "dst", "LEFT", "LEFT", "0.01", timeout=1.5),
        cmd("BLMOVE", "missing", "dst", "LEFT", "LEFT", "-1"),
        cmd("BLMOVE", "src", "dst", "LEFT"),
        cmd("BRPOPLPUSH", "src", "dst", "0.01", timeout=1.5),
        cmd("BRPOPLPUSH", "missing", "dst", "0.01", timeout=1.5),
        cmd("BRPOPLPUSH", "src", "dst", "-1"),
        cmd("BRPOPLPUSH", "src", "dst"),
    ]))

    cases.append(C("blocking-multi-pop", "blmpop", [
        cmd("SET", "str", "v"),
        cmd("RPUSH", "l1", "a", "b", "c"),
        cmd("ZADD", "z1", "1", "a", "2", "b", "3", "c", "4", "d", "5", "e", "6", "f"),
        cmd("BLMPOP", "0.01", "2", "missing", "l1", "LEFT", timeout=1.5),
        cmd("BLMPOP", "0.01", "2", "l1", "missing", "RIGHT", "COUNT", "5", timeout=1.5),
        cmd("BLMPOP", "0.01", "2", "missing", "missing2", "LEFT", timeout=1.5),
        cmd("BLMPOP", "0.01", "0", "LEFT", timeout=1.5),
        cmd("BLMPOP", "0.01", "2", "l1", "LEFT", timeout=1.5),
        cmd("BLMPOP", "-1", "1", "l1", "LEFT"),
        cmd("BLMPOP", "abc", "1", "l1", "LEFT"),
        cmd("BLMPOP", "0.01", timeout=1.5),
        cmd("BZPOPMIN", "z1", "0.01", timeout=1.5),
        cmd("BZPOPMAX", "z1", "0.01", timeout=1.5),
        cmd("BZPOPMIN", "missing", "0.01", timeout=1.5),
        cmd("BZPOPMAX", "missing", "0.01", timeout=1.5),
        cmd("BZPOPMIN", "missing", "-1"),
        cmd("BZPOPMIN", "missing"),
        cmd("BZMPOP", "0.01", "2", "missing", "z1", "MIN", timeout=1.5),
        cmd("BZMPOP", "0.01", "2", "missing", "missing2", "MAX", "COUNT", "2", timeout=1.5),
        cmd("BZMPOP", "-1", "1", "z1", "MIN"),
        cmd("BZMPOP", "0.01", timeout=1.5),
        cmd("BZMOVE", "z1", "z2", "MIN", "0.01", "1", timeout=1.5),
        cmd("BZMOVE", "z1", "z2", "MIN", "0.01", timeout=1.5),
        cmd("BZMOVE", "z1", "z2", "MAX", "0.01", "COUNT", "1", timeout=1.5),
        cmd("ZRANGE", "z1", "0", "-1", "WITHSCORES"),
        cmd("ZRANGE", "z2", "0", "-1", "WITHSCORES"),
        cmd("BZMOVE", "z1", "z2", "MAX", "0.01", "1", timeout=1.5),
        cmd("BZMOVE", "missing", "z2", "MIN", "0.01", "1", timeout=1.5),
        cmd("BZMOVE", "missing", "z2", "MIN", "0.01", timeout=1.5),
        cmd("BZMOVE", "z1", "z2", "MIN", "0.01", "0", timeout=1.5),
        cmd("BZMOVE", "z1", "z2", "BOGUS", "0.01", "1"),
        cmd("BZMOVE", "z1", "z2", "MIN", "-1", "1"),
        cmd("BZMOVE", "z1", "z2", "MIN", "0.01", "abc"),
        cmd("BLMPOP", "0.01", "1", "str", "LEFT", timeout=1.5),
    ]))

    cases.append(C("blmovem-bzmove", "blmovem", [
        cmd("RPUSH", "src", "a", "b", "c", "d"),
        cmd("BLMOVEM", "src", "dst", "LEFT", "RIGHT", "0.01", timeout=1.5),
        cmd("BLMOVEM", "src", "dst", "LEFT", "LEFT", "0.01", "COUNT", "2", "OBO", timeout=1.5),
        cmd("BLMOVEM", "src", "dst", "RIGHT", "LEFT", "0.01", "EXACTLY", "1", "BULK", timeout=1.5),
        cmd("LRANGE", "src", "0", "-1"),
        cmd("LRANGE", "dst", "0", "-1"),
        cmd("BLMOVEM", "missing", "dst", "LEFT", "LEFT", "0.01", timeout=1.5),
        cmd("BLMOVEM", "src", "dst", "LEFT", "LEFT", "-1"),
        cmd("BLMOVEM", "src", "dst", "LEFT", "LEFT", "0.01", "BOGUS", "1", timeout=1.5),
        cmd("BLMOVEM", "src", "dst", "LEFT", "LEFT", "0.01", timeout=1.5),
        cmd("ZADD", "z1", "1", "a", "2", "b", "3", "c"),
        cmd("ZADD", "z2", "10", "x"),
        cmd("BZMOVE", "z1", "z2", "MIN", "0.01", "2", timeout=1.5),
        cmd("ZRANGE", "z1", "0", "-1", "WITHSCORES"),
        cmd("ZRANGE", "z2", "0", "-1", "WITHSCORES"),
    ]))

    cases.append(C("blocking-unblocked-by-push", "blpop", [
        connect("w2"),
        send("BRPOPLPUSH", "src", "dst", "0", conn="w2"),
        sleep_ms(30),
        cmd("RPUSH", "src", "moved"),
        read("w2", timeout=2.0),
        cmd("LRANGE", "dst", "0", "-1"),
        close("w2"),
    ]))

    cases.append(C("blocking-stream-wait", "xread", [
        cmd("XADD", "s", "1-1", "f", "v"),
        cmd("XREAD", "BLOCK", "10", "STREAMS", "s", "$", timeout=1.5),
        cmd("XREAD", "BLOCK", "10", "STREAMS", "missing", "0", timeout=1.5),
        cmd("XGROUP", "CREATE", "s", "g", "0"),
        cmd("XREADGROUP", "GROUP", "g", "c", "BLOCK", "10", "STREAMS", "s", ">", timeout=1.5),
        connect("w"),
        send("XREAD", "BLOCK", "0", "STREAMS", "s", "$", conn="w"),
        sleep_ms(30),
        cmd("XADD", "s", "2-1", "f", "late"),
        read("w", timeout=2.0),
        close("w"),
        connect("wg"),
        send("XREADGROUP", "GROUP", "g", "c2", "BLOCK", "0", "STREAMS", "s", ">", conn="wg"),
        sleep_ms(30),
        cmd("XADD", "s", "3-1", "f", "grouped"),
        read("wg", timeout=2.0),
        close("wg"),
        cmd("XPENDING", "s", "g", "-", "+", "10",
            cmp=near(2000, reason="pending idle time depends on elapsed ms")),
    ]))

    return cases
