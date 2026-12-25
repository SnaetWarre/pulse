from harness import (make_case, cmd, send, read, sleep_ms, connect, close,
                     silent, unordered, near, shape, member_of)

FAMILY = "hyperloglog"


def C(cid, command, steps, **kw):
    return make_case(FAMILY, cid, command, steps, **kw)


def build():
    cases = []

    cases.append(C("pfadd-pfcount", "pfadd", [
        cmd("PFADD", "hll"),
        cmd("PFCOUNT", "hll"),
        cmd("PFADD", "hll", "a", "b", "c"),
        cmd("PFADD", "hll", "a", "b"),
        cmd("PFADD", "hll", "d"),
        cmd("PFCOUNT", "hll"),
        cmd("PFADD", "hll", ""),
        cmd("PFCOUNT", "hll"),
        cmd("PFCOUNT", "missing"),
        cmd("PFADD", "hll2", "a", "b", "x", "y"),
        cmd("PFCOUNT", "hll", "hll2"),
        cmd("PFCOUNT", "hll", "hll"),
        cmd("PFADD"),
        cmd("PFCOUNT"),
        cmd("SET", "str", "v"),
        cmd("PFADD", "str", "a"),
        cmd("PFCOUNT", "str"),
        cmd("LPUSH", "l", "a"),
        cmd("PFCOUNT", "l"),
    ]))

    cases.append(C("pfmerge-pfselftest-pfdebug", "pfmerge", [
        cmd("PFADD", "a", "x", "y", "z"),
        cmd("PFADD", "b", "y", "z", "w"),
        cmd("PFMERGE", "dst", "a", "b"),
        cmd("PFCOUNT", "dst"),
        cmd("PFMERGE", "dst", "missing"),
        cmd("PFCOUNT", "dst"),
        cmd("PFMERGE", "newdst", "missing"),
        cmd("PFCOUNT", "newdst"),
        cmd("PFMERGE", "dst"),
        cmd("SET", "str", "v"),
        cmd("PFMERGE", "dst2", "str"),
        cmd("PFADD", "str", "a"),
        cmd("PFSELFTEST", timeout=4),  # Redis takes 0.5 s, or more on a busy machine.
        cmd("PFSELFTEST", "extra"),
        cmd("PFDEBUG", "GETREG", "a"),
        cmd("PFDEBUG", "ENCODING", "a"),
        cmd("PFDEBUG", "DECODE", "a"),
        cmd("PFDEBUG", "BOGUS", "a"),
        cmd("PFDEBUG", "GETREG", "missing"),
        cmd("PFDEBUG", "GETREG", "str"),
        cmd("PFDEBUG"),
    ]))

    return cases
