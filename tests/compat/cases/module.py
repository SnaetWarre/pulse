from harness import (make_case, cmd, send, read, sleep_ms, connect, close,
                     silent, unordered, near, shape, member_of, raw_bulk)
from harness import picks

FAMILY = "module"


def C(cid, command, steps, **kw):
    return make_case(FAMILY, cid, command, steps, **kw)


def build():
    cases = []

    cases.append(C("vadd-basic", "vadd", [
        cmd("VCARD", "missing"),
        cmd("VDIM", "missing"),
        cmd("VINFO", "missing"),
        cmd("VEMB", "missing", "a"),
        cmd("VISMEMBER", "missing", "a"),
        cmd("VRANGE", "missing", "-", "+"),
        cmd("VRANGE", "missing", "-", "+", "COUNT", "2"),
        cmd("VLINKS", "missing", "a"),
        cmd("VGETATTR", "missing", "a"),
        cmd("VSETATTR", "missing", "a", "{}"),
        cmd("VREM", "missing", "a"),
        cmd("VADD", "v", "VALUES", "3", "1", "0", "0", "a"),
        cmd("VADD", "v", "VALUES", "3", "0", "1", "0", "b"),
        cmd("VADD", "v", "VALUES", "3", "0", "0", "1", "c"),
        cmd("VCARD", "v"),
        cmd("VDIM", "v"),
        cmd("VISMEMBER", "v", "a"),
        cmd("VISMEMBER", "v", "missing"),
        cmd("VEMB", "v", "a"),
        cmd("VEMB", "v", "a", "RAW"),
        cmd("VEMB", "v", "missing"),
        cmd("VINFO", "v", cmp=shape(
            "VINFO exposes randomized HNSW max-level metadata")),
        cmd("VADD", "v", "VALUES", "3", "1", "0", "0", "a"),
        cmd("VADD", "v", "VALUES", "3", "1", "0", "0", "a", "CAS"),
        cmd("VADD", "v", "VALUES", "3", "2", "0", "0", "a", "CAS"),
        cmd("VEMB", "v", "a"),
        cmd("VADD", "v", "VALUES", "3", "1", "1", "1", "d", "Q8"),
        cmd("VADD", "v", "VALUES", "3", "1", "1", "1", "e", "NOQUANT"),
        cmd("VADD", "v", "VALUES", "3", "1", "1", "1", "f", "BIN"),
        cmd("VADD", "v", "VALUES", "3", "1", "1", "1", "g", "EF", "64"),
        cmd("VADD", "v", "VALUES", "3", "1", "1", "1", "h", "M", "8"),
        cmd("VADD", "v", "VALUES", "3", "1", "1", "1", "i", "SETATTR", '{"x":1}'),
        cmd("VGETATTR", "v", "i"),
        cmd("VSETATTR", "v", "a", '{"kind":"first"}'),
        cmd("VGETATTR", "v", "a"),
        cmd("VSETATTR", "v", "a", ""),
        cmd("VGETATTR", "v", "a"),
        cmd("VSETATTR", "v", "a", "not json"),
        cmd("VSETATTR", "v", "missing", "{}"),
        cmd("VSETATTR", "v", "a"),
        cmd("VADD", "v", "VALUES", "2", "1", "0"),
        cmd("VADD", "v", "VALUES", "3", "1", "0"),
        cmd("VADD", "v", "VALUES", "0", "a"),
        cmd("VADD", "v", "VALUES", "abc", "a"),
        cmd("VADD", "v", "FP32", "short", "a"),
        cmd("VADD", "v", "FP32", b"\x00" * 12, "fp"),
        cmd("VEMB", "v", "fp"),
        cmd("VADD", "v", "VALUES", "3", "1", "0", "0", "a", "BOGUS"),
        cmd("VADD", "v", "VALUES", "3", "1", "0", "0", "a", "NOQUANT", "Q8"),
        cmd("VADD", "v", "VALUES", "3", "1", "0", "0", "a", "EF", "abc"),
        cmd("VADD", "v", "VALUES", "3", "1", "0", "0"),
        cmd("VADD"),
        cmd("SET", "str", "v"),
        cmd("VADD", "str", "VALUES", "3", "1", "0", "0", "a"),
        cmd("VCARD", "str"),
        cmd("VDIM", "str"),
        cmd("VINFO", "str"),
        cmd("VEMB", "str", "a"),
        cmd("VISMEMBER", "str", "a"),
    ]))

    cases.append(C("vsim-vrange-vlinks-vrem", "vsim", [
        cmd("VADD", "v", "VALUES", "3", "1", "0", "0", "a"),
        cmd("VADD", "v", "VALUES", "3", "0", "1", "0", "b"),
        cmd("VADD", "v", "VALUES", "3", "0", "0", "1", "c"),
        cmd("VSIM", "v", "ELE", "a", "COUNT", "1"),
        cmd("VSIM", "v", "ELE", "b", "COUNT", "1"),
        cmd("VSIM", "v", "ELE", "c", "COUNT", "1"),
        cmd("VSIM", "v", "VALUES", "3", "1", "0", "0", "COUNT", "1"),
        cmd("VSIM", "v", "VALUES", "3", "0", "1", "0", "COUNT", "1"),
        cmd("VSIM", "v", "ELE", "a", "COUNT", "3", cmp=unordered(
            "VSIM tie order and approximate scores are not guaranteed")),
        cmd("VSIM", "v", "ELE", "a", "WITHSCORES", "COUNT", "1"),
        cmd("VSIM", "v", "ELE", "a", "WITHATTRIBS", "COUNT", "1"),
        cmd("VSETATTR", "v", "a", '{"tag":"x"}'),
        cmd("VSIM", "v", "ELE", "a", "WITHATTRIBS", "COUNT", "1"),
        cmd("VSIM", "v", "ELE", "a", "WITHSCORES", "WITHATTRIBS", "COUNT", "1"),
        cmd("VSIM", "v", "ELE", "a", "COUNT", "1", "EPSILON", "0.5"),
        cmd("VSIM", "v", "ELE", "a", "COUNT", "1", "EF", "10"),
        cmd("VSIM", "v", "ELE", "a", "COUNT", "1", "FILTER", ".tag == \"x\""),
        cmd("VSIM", "v", "ELE", "a", "COUNT", "0"),
        cmd("VSIM", "v", "ELE", "a", "COUNT", "-1"),
        cmd("VSIM", "v", "ELE", "missing", "COUNT", "1"),
        cmd("VSIM", "missing", "ELE", "a"),
        cmd("VSIM", "missing", "VALUES", "3", "1", "0", "0"),
        cmd("VSIM", "v", "BOGUS", "a"),
        cmd("VSIM", "v", "VALUES", "3", "1", "0"),
        cmd("VSIM", "v", "ELE"),
        cmd("VSIM"),
        cmd("VLINKS", "v", "a", cmp=shape(
            "VLINKS neighbor layers depend on randomized HNSW construction",
            ignore_lengths=True)),
        cmd("VLINKS", "v", "a", "WITHSCORES", cmp=shape(
            "VLINKS neighbor layers depend on randomized HNSW construction",
            ignore_lengths=True)),
        cmd("VLINKS", "v", "missing"),
        cmd("VLINKS", "missing", "a"),
        cmd("VLINKS", "v", "a", "BOGUS"),
        cmd("VLINKS", "v"),
        cmd("VRANGE", "v", "-", "+"),
        cmd("VRANGE", "v", "-", "+", "COUNT", "2"),
        cmd("VRANGE", "v", "[a", "[c"),
        cmd("VRANGE", "v", "-", "[b"),
        cmd("VRANGE", "v", "abc", "def"),
        cmd("VRANGE", "v", "-", "+", "COUNT", "0"),
        cmd("VRANGE", "missing", "-", "+"),
        cmd("VRANGE", "v", "-"),
        cmd("VRANGE"),
        cmd("VRANDMEMBER", "missing"),
        cmd("VRANDMEMBER", "missing", "2"),
        cmd("VRANDMEMBER", "v", cmp=member_of(
            [raw_bulk(x) for x in (b"a", b"b", b"c")],
            "VRANDMEMBER without count picks a random member")),
        cmd("VRANDMEMBER", "v", "3", cmp=unordered(
            "VRANDMEMBER count returns random order")),
        cmd("VRANDMEMBER", "v", "10", cmp=unordered(
            "VRANDMEMBER count above size returns all in random order")),
        cmd("VRANDMEMBER", "v", "-3", cmp=picks(
            ["a", "b", "c"],
            "VRANDMEMBER negative count returns random members with repeats", repeats=True)),
        cmd("VRANDMEMBER", "v", "0"),
        cmd("VRANDMEMBER", "v", "abc"),
        cmd("VRANDMEMBER", "v", "1", "BOGUS"),
        cmd("VRANDMEMBER"),
        cmd("VREM", "v", "a"),
        cmd("VREM", "v", "missing"),
        cmd("VREM", "missing", "a"),
        cmd("VREM", "v"),
        cmd("VREM"),
        cmd("VINFO", "v", cmp=shape(
            "VINFO exposes randomized HNSW max-level metadata")),
        cmd("VRANDMEMBER", "v", "2", cmp=unordered(
            "VRANDMEMBER count returns random order")),
        cmd("VADD", "z", "VALUES", "3", "1", "0", "0", "a"),
        cmd("VADD", "z", "VALUES", "3", "0", "1", "0", "b"),
        cmd("VADD", "z", "VALUES", "3", "0", "0", "1", "c"),
        cmd("VSIM", "z", "ELE", "a", "WITHSCORES", "COUNT", "3", cmp=unordered(
            "VSIM tie order and approximate scores are not guaranteed")),
    ]))

    cases.append(C("module-introspection", "module|list", [
        cmd("MODULE", "LIST"),
        cmd("MODULE", "HELP"),
        cmd("MODULE", "LOAD", "/nonexistent/pulse-compat-no-such-module.so"),
        cmd("MODULE", "BOGUS"),
        cmd("MODULE"),
        cmd("MODULE", "UNLOAD", "nosuchmodule"),
        cmd("MODULE", "LOAD"),
    ]))

    return cases
