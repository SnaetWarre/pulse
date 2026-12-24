"""Seeded per-family differential fuzzing for Pulse vs Redis 8.12.2.

Each selected family runs for up to SECONDS seconds, generating mostly-valid
command sequences with occasional slight breakage over a small mixed-type key
set, comparing every reply, then comparing a full semantic dump of the data.
"""

from __future__ import annotations

import base64
import hashlib
import os
import queue
import random
import threading
import time

import harness
from harness import Worker, resp, raw_bulk, CaseFailure

KEYS = [f"k{i}" for i in range(13)]
DATA_KEYS = KEYS[:7]       # k0..k6 populated in setup, k7.. empty
FIELDS = ["f0", "f1", "f2"]
MEMBERS = ["m0", "m1", "m2"]
VALUES = ["", "v0", "v1", "1", "2", "-1", "3.5", "abc",
          b"\x00\xff", b"a\r\nb"]
INTS = ["0", "1", "-1", "2", "10", "-5", "9223372036854775807"]
SCORES = ["0", "1", "2", "-1", "1.5", "inf", "-inf", "-0"]
CHANNELS = ["ch0", "ch1", "ch2"]

SETUP = [
    ("SET", "k0", "str"),
    ("RPUSH", "k1", "a", "b", "c"),
    ("HSET", "k2", "f0", "v0", "f1", "v1"),
    ("SADD", "k3", "m0", "m1"),
    ("ZADD", "k4", "1", "m0", "2", "m1", "3", "m2"),
    ("XADD", "k5", "1-1", "f0", "v0"),
    ("ARINSERT", "k6", "a", "b", "c"),
]

CMP_HGETALL = harness.unordered("fuzz HGETALL field order is unspecified", pairs=True)
CMP_HKEYS = harness.unordered("fuzz HKEYS order is unspecified")
CMP_HVALS = harness.unordered("fuzz HVALS order is unspecified")
CMP_SMEMBERS = harness.unordered("fuzz SMEMBERS order is unspecified")
CMP_SETOP = harness.unordered("fuzz set operation order is unspecified")
CMP_KEYS = harness.unordered("fuzz KEYS order is unspecified")
CMP_ACL_LIST = harness.unordered("fuzz ACL list order is unspecified")
CMP_ACL_USERS = harness.unordered("fuzz ACL users order is unspecified")
CMP_ACL_CAT = harness.unordered("fuzz ACL category order is unspecified")
CMP_FUNCLIST = harness.unordered("fuzz FUNCTION LIST order is unspecified", recursive=True)
CMP_ARSCAN = harness.unordered("fuzz ARSCAN order is unspecified", recursive=True)
CMP_SHAPE_ACL_LOG = harness.shape("fuzz ACL log entries contain times and ids")
CMP_SHAPE_ACL_GENPASS = harness.shape("fuzz ACL GENPASS is random")
CMP_SHAPE_CLIENT_ID = harness.shape("fuzz CLIENT ID is server assigned")
CMP_SHAPE_CLIENT_INFO = harness.shape("fuzz CLIENT INFO contains dynamic fields")
CMP_SHAPE_CLIENT_LIST = harness.shape("fuzz CLIENT LIST contains dynamic fields")
CMP_SHAPE_TIME = harness.shape("fuzz TIME is wall-clock based")
CMP_SHAPE_LASTSAVE = harness.shape("fuzz LASTSAVE is wall-clock based")
CMP_SHAPE_MEM = harness.shape("fuzz memory stats vary by allocator")
CMP_SHAPE_MEMUSAGE = harness.shape("fuzz memory usage depends on allocator")
CMP_SHAPE_HOTKEYS = harness.shape("fuzz hotkeys stats contain wall-clock times")
CMP_SHAPE_VINFO = harness.shape("fuzz vector info exposes random HNSW levels")
CMP_SHAPE_VLINKS = harness.shape(
    "fuzz vector links depend on random HNSW construction", ignore_lengths=True)
CMP_SHAPE_VRAND = harness.picks(MEMBERS + ["9223372036854775808"], "fuzz VRANDMEMBER returns random members", repeats=True)
CMP_NEAR_IDLE = harness.near(1, "fuzz OBJECT IDLETIME clock may tick")
CMP_NEAR_TTL = harness.near(1, "fuzz TTL clock may tick between servers")
CMP_SHAPE_FUNCTION_STATS = harness.shape("fuzz FUNCTION STATS contains timing fields")
CMP_SHAPE_FUNCTION_DUMP = harness.shape("fuzz FUNCTION DUMP payload order varies")


def _key(rng, homes, wrong=0.15):
    if rng.random() < wrong:
        return rng.choice(KEYS)
    return rng.choice(homes)


def _bool(rng, p=0.5):
    return rng.random() < p


def _tag(rng):
    return rng.choice(VALUES)


def _sid(state):
    state["sid"] = state.get("sid", 2) + 1
    return f"{state['sid']}-1"


# ---------------------------------------------------------------------------
# Per-family generators.  Each returns (args, comparator_or_None).


def gen_strings(rng, state):
    op = rng.randrange(24)
    k = _key(rng, ["k0", "k7", "k8"])
    if op == 0:
        args = ["SET", k, _tag(rng)]
        r = rng.randrange(8)
        if r == 0:
            args += ["NX"]
        elif r == 1:
            args += ["XX"]
        elif r == 2:
            args += ["EX", "1000000"]
        elif r == 3:
            args += ["PX", "100000000"]
        elif r == 4:
            args += ["GET"]
        elif r == 5:
            args += ["NX", "EX", "1000000"]
        elif r == 6:
            args += ["IFEQ", _tag(rng)]
        return args, None
    if op == 1:
        return ["GET", k], None
    if op == 2:
        return ["INCR", k], None
    if op == 3:
        return ["DECR", k], None
    if op == 4:
        return ["INCRBY", k, rng.choice(INTS)], None
    if op == 5:
        return ["DECRBY", k, rng.choice(INTS)], None
    if op == 6:
        return ["APPEND", k, _tag(rng)], None
    if op == 7:
        return ["STRLEN", k], None
    if op == 8:
        return ["GETRANGE", k, rng.choice(INTS), rng.choice(INTS)], None
    if op == 9:
        return ["SETRANGE", k, rng.choice(["0", "1", "5", "-1", "abc"]),
                _tag(rng)], None
    if op == 10:
        return ["GETSET", k, _tag(rng)], None
    if op == 11:
        return ["GETDEL", k], None
    if op == 12:
        args = ["GETEX", k]
        r = rng.randrange(4)
        if r == 0:
            args += ["EX", "100000"]
        elif r == 1:
            args += ["PX", "100000000"]
        elif r == 2:
            args += ["PERSIST"]
        return args, None
    if op == 13:
        ks = [rng.choice(KEYS) for _ in range(rng.randint(1, 3))]
        return ["MGET"] + ks, None
    if op == 14:
        n = rng.randint(1, 3)
        args = ["MSET"]
        for _ in range(n):
            args += [rng.choice(KEYS), _tag(rng)]
        return args, None
    if op == 15:
        n = rng.randint(1, 2)
        args = ["MSETNX"]
        for _ in range(n):
            args += [rng.choice(KEYS), _tag(rng)]
        return args, None
    if op == 16:
        return ["SETNX", k, _tag(rng)], None
    if op == 17:
        return [rng.choice(["SETEX", "PSETEX"]), k,
                rng.choice(["100", "100000", "0", "-1", "abc"]), _tag(rng)], None
    if op == 18:
        return ["INCRBYFLOAT", k,
                rng.choice(["0.1", "1.5", "-2", "inf", "nan", "abc"])], None
    if op == 19:
        k2 = rng.choice(KEYS)
        args = ["LCS", k, k2]
        if _bool(rng):
            args += [rng.choice(["LEN", "IDX"])]
            if _bool(rng, 0.3):
                args += ["MINMATCHLEN", rng.choice(["1", "4"])]
        return args, None
    if op == 20:
        return ["DIGEST", k], None
    if op == 21:
        return ["DELEX", k, rng.choice(["IFEQ", "IFNE"]), _tag(rng)], None
    if op == 22:
        n = rng.randint(1, 2)
        args = ["MSETEX", str(n)]
        for _ in range(n):
            args += [rng.choice(KEYS), _tag(rng)]
        args += [rng.choice(["NX", "XX"]), rng.choice(["EX", "PX", "KEEPTTL"])]
        if args[-1] != "KEEPTTL":
            args += [rng.choice(["100000", "100000000"])]
        return args, None
    args = ["INCREX", k]
    if _bool(rng):
        args += [rng.choice(["BYINT", "BYFLOAT"]),
                 rng.choice(["1", "-1", "2", "0.5", "nan", "abc"])]
    if _bool(rng, 0.5):
        args += ["EX", rng.choice(["100000", "0"])]
    if _bool(rng, 0.2):
        args += ["SATURATE", "LBOUND", "0", "UBOUND", "100"]
    return args, None


def gen_keys(rng, state):
    op = rng.randrange(16)
    k = rng.choice(KEYS)
    if op == 0:
        return ["DEL"] + [rng.choice(KEYS) for _ in range(rng.randint(1, 3))], None
    if op == 1:
        return ["UNLINK"] + [rng.choice(KEYS) for _ in range(rng.randint(1, 2))], None
    if op == 2:
        return ["EXISTS"] + [rng.choice(KEYS) for _ in range(rng.randint(1, 3))], None
    if op == 3:
        return ["TYPE", k], None
    if op == 4:
        args = ["EXPIRE", k, rng.choice(["100000", "1000000", "0", "-1", "abc"])]
        if _bool(rng):
            args += [rng.choice(["NX", "XX"])]
        return args, None
    if op == 5:
        return [rng.choice(["TTL", "PTTL"]), k], CMP_NEAR_TTL
    if op == 6:
        return ["PERSIST", k], None
    if op == 7:
        return ["TOUCH", k, rng.choice(KEYS)], None
    if op == 8:
        return ["RENAME", rng.choice(KEYS), rng.choice(KEYS)], None
    if op == 9:
        return ["RENAMENX", rng.choice(KEYS), rng.choice(KEYS)], None
    if op == 10:
        args = ["COPY", rng.choice(KEYS), rng.choice(KEYS)]
        if _bool(rng, 0.4):
            args += ["REPLACE"]
        return args, None
    if op == 11:
        return ["KEYS", rng.choice(["*", "k*", "nomatch*", "?"])], CMP_KEYS
    if op == 12:
        args = ["SORT", rng.choice(KEYS)]
        if _bool(rng):
            args += ["ALPHA"]
        if _bool(rng, 0.4):
            args += ["DESC"]
        if _bool(rng, 0.3):
            args += ["LIMIT", "0", "2"]
        if _bool(rng, 0.3):
            args += ["STORE", rng.choice(["k7", "k8"])]
        return args, None
    if op == 13:
        return ["SORT_RO", rng.choice(KEYS), "ALPHA"], None
    if op == 14:
        args = ["OBJECT", rng.choice(["ENCODING", "REFCOUNT", "IDLETIME", "FREQ"]), k]
        if args[1] == "IDLETIME":
            return args, CMP_NEAR_IDLE
        return args, None
    if op == 15:
        args = ["DUMP", k]
        return args, None
    # EXPIREAT/INCR? keep within commands
    return ["EXPIREAT", k, "4102444800"], None


def gen_lists(rng, state):
    op = rng.randrange(15)
    k = _key(rng, ["k1", "k7", "k8"])
    k2 = rng.choice(KEYS)
    if op == 0:
        return ["LPUSH", k] + [_tag(rng) for _ in range(rng.randint(1, 2))], None
    if op == 1:
        return ["RPUSH", k] + [_tag(rng) for _ in range(rng.randint(1, 2))], None
    if op == 2:
        return [rng.choice(["LPUSHX", "RPUSHX"]), k, _tag(rng)], None
    if op == 3:
        args = [rng.choice(["LPOP", "RPOP"]), k]
        if _bool(rng, 0.4):
            args += [rng.choice(["0", "1", "2", "10", "-1", "abc"])]
        return args, None
    if op == 4:
        return ["LRANGE", k, rng.choice(["-100", "-1", "0", "1"]),
                rng.choice(["-1", "0", "2", "100"])], None
    if op == 5:
        return ["LLEN", k], None
    if op == 6:
        return ["LINDEX", k, rng.choice(INTS)], None
    if op == 7:
        return ["LSET", k, rng.choice(INTS), _tag(rng)], None
    if op == 8:
        return ["LINSERT", k, rng.choice(["BEFORE", "AFTER"]), _tag(rng), _tag(rng)], None
    if op == 9:
        return ["LREM", k, rng.choice(["0", "1", "-1", "2"]), _tag(rng)], None
    if op == 10:
        return ["LTRIM", k, rng.choice(["-2", "0", "1", "5"]),
                rng.choice(["-1", "0", "2"])], None
    if op == 11:
        return ["LMOVE", k, k2, rng.choice(["LEFT", "RIGHT"]),
                rng.choice(["LEFT", "RIGHT"])], None
    if op == 12:
        args = ["LMOVEM", k, k2, rng.choice(["LEFT", "RIGHT"]),
                rng.choice(["LEFT", "RIGHT"])]
        if _bool(rng):
            args += [rng.choice(["COUNT", "EXACTLY"]), str(rng.randint(0, 3)),
                     rng.choice(["OBO", "BULK"])]
        return args, None
    if op == 13:
        nk = rng.randint(1, 2)
        args = ["LMPOP", str(nk)]
        for _ in range(nk):
            args.append(rng.choice(KEYS))
        args += [rng.choice(["LEFT", "RIGHT"])]
        if _bool(rng, 0.4):
            args += ["COUNT", str(rng.randint(0, 3))]
        return args, None
    args = ["LPOS", k, _tag(rng)]
    if _bool(rng):
        args += ["RANK", rng.choice(["1", "2", "-1", "0"])]
    if _bool(rng):
        args += ["COUNT", rng.choice(["0", "1", "2"])]
    return args, None


def gen_hashes(rng, state):
    op = rng.randrange(16)
    k = _key(rng, ["k2", "k7", "k8"])
    f = rng.choice(FIELDS)
    if op == 0:
        args = ["HSET", k]
        for _ in range(rng.randint(1, 2)):
            args += [rng.choice(FIELDS), _tag(rng)]
        return args, None
    if op == 1:
        return ["HGET", k, f], None
    if op == 2:
        return ["HDEL", k] + [rng.choice(FIELDS) for _ in range(rng.randint(1, 2))], None
    if op == 3:
        return ["HGETALL", k], CMP_HGETALL
    if op == 4:
        return ["HEXISTS", k, f], None
    if op == 5:
        return ["HLEN", k], None
    if op == 6:
        return ["HKEYS", k], CMP_HKEYS
    if op == 7:
        return ["HVALS", k], CMP_HVALS
    if op == 8:
        return ["HMGET", k] + [rng.choice(FIELDS) for _ in range(rng.randint(1, 2))], None
    if op == 9:
        args = ["HMSET", k]
        for _ in range(rng.randint(1, 2)):
            args += [rng.choice(FIELDS), _tag(rng)]
        return args, None
    if op == 10:
        return ["HSETNX", k, f, _tag(rng)], None
    if op == 11:
        return ["HINCRBY", k, f, rng.choice(INTS)], None
    if op == 12:
        return ["HINCRBYFLOAT", k, f,
                rng.choice(["0.1", "1.5", "-2", "nan", "abc"])], None
    if op == 13:
        args = ["HSETEX", k]
        if _bool(rng, 0.4):
            args += [rng.choice(["FNX", "FXX"])]
        if _bool(rng, 0.4):
            args += [rng.choice(["EX", "PX"]), rng.choice(["100000", "100000000"])]
        args += ["FIELDS", "1", f, _tag(rng)]
        return args, None
    if op == 14:
        args = ["HGETEX", k]
        if _bool(rng, 0.4):
            args += [rng.choice(["EX", "PERSIST"])]
            if args[-1] == "EX":
                args += ["100000"]
        args += ["FIELDS", "1", f]
        return args, None
    r = rng.randrange(3)
    if r == 0:
        return ["HGETDEL", k, "FIELDS", "1", f], None
    if r == 1:
        return ["HEXPIRE", k, "100000", "FIELDS", "1", f], None
    return ["HPERSIST", k, "FIELDS", "1", f], None


def gen_sets(rng, state):
    op = rng.randrange(13)
    k = _key(rng, ["k3", "k7", "k8"])
    k2 = rng.choice(KEYS)
    if op == 0:
        return ["SADD", k] + [rng.choice(MEMBERS) for _ in range(rng.randint(1, 2))], None
    if op == 1:
        return ["SREM", k, rng.choice(MEMBERS)], None
    if op == 2:
        return ["SISMEMBER", k, rng.choice(MEMBERS)], None
    if op == 3:
        return ["SMISMEMBER", k, rng.choice(MEMBERS), rng.choice(MEMBERS)], None
    if op == 4:
        return ["SCARD", k], None
    if op == 5:
        return ["SMEMBERS", k], CMP_SMEMBERS
    if op == 6:
        return ["SMOVE", k, k2, rng.choice(MEMBERS)], None
    if op == 7:
        return [rng.choice(["SDIFF", "SINTER", "SUNION"]),
                k, rng.choice(KEYS)], CMP_SETOP
    if op == 8:
        return [rng.choice(["SDIFFSTORE", "SINTERSTORE", "SUNIONSTORE"]),
                rng.choice(["k7", "k8"]), k, k2], None
    if op == 9:
        args = [rng.choice(["SINTERCARD", "SDIFFCARD", "SUNIONCARD"]), "2", k, k2]
        if _bool(rng):
            args += ["LIMIT", rng.choice(["0", "1", "2"])]
        return args, None
    if op == 10:
        args = ["SADDEX", k]
        if _bool(rng, 0.4):
            args += [rng.choice(["MNX", "MXX"])]
        if _bool(rng, 0.4):
            args += ["EX", "100000"]
        args += ["MEMBERS", "1", rng.choice(MEMBERS)]
        return args, None
    if op == 11:
        args = ["SEXPIRE", k, rng.choice(["100000", "1000000", "0", "-1"])]
        if _bool(rng, 0.3):
            args += [rng.choice(["NX", "XX"])]
        args += ["MEMBERS", "1", rng.choice(MEMBERS)]
        return args, None
    return ["SPERSIST", k, "MEMBERS", "1", rng.choice(MEMBERS)], None


def gen_zsets(rng, state):
    op = rng.randrange(17)
    k = _key(rng, ["k4", "k7", "k8"])
    k2 = rng.choice(KEYS)
    m = rng.choice(MEMBERS)
    if op == 0:
        args = ["ZADD", k]
        for _ in range(rng.randint(1, 2)):
            if _bool(rng, 0.25):
                args += [rng.choice(["NX", "XX", "GT", "LT", "CH"])]
            args += [rng.choice(SCORES), rng.choice(MEMBERS)]
        return args, None
    if op == 1:
        return ["ZSCORE", k, m], None
    if op == 2:
        return ["ZMSCORE", k, m, rng.choice(MEMBERS)], None
    if op == 3:
        return ["ZCARD", k], None
    if op == 4:
        return ["ZCOUNT", k, rng.choice(["-inf", "0", "(1", "2"]),
                rng.choice(["+inf", "2", "3"])], None
    if op == 5:
        return ["ZLEXCOUNT", k, rng.choice(["-", "[m0", "(m1"]),
                rng.choice(["+", "[m2"])], None
    if op == 6:
        args = ["ZRANGE", k, rng.choice(["-inf", "-2", "0", "1", "[m0"]),
                rng.choice(["+inf", "-1", "2", "[m2"])]
        if _bool(rng, 0.3):
            args += [rng.choice(["BYSCORE", "BYLEX"])]
        if _bool(rng, 0.2):
            args += ["REV"]
        if _bool(rng, 0.2):
            args += ["WITHSCORES"]
        if _bool(rng, 0.2):
            args += ["LIMIT", "0", "2"]
        return args, None
    if op == 7:
        return ["ZREVRANGE", k, "0", "-1"] + (["WITHSCORES"] if _bool(rng) else []), None
    if op == 8:
        return ["ZRANGEBYSCORE", k, "-inf", "+inf"] + (
            ["LIMIT", "0", "2"] if _bool(rng, 0.3) else []), None
    if op == 9:
        return ["ZREVRANGEBYSCORE", k, "+inf", "-inf"], None
    if op == 10:
        return ["ZRANGEBYLEX", k, "-", "+"], None
    if op == 11:
        return ["ZRANGESTORE", rng.choice(["k7", "k8"]), k, "0", "-1"], None
    if op == 12:
        return ["ZRANK", k, m] + (["WITHSCORE"] if _bool(rng, 0.3) else []), None
    if op == 13:
        return ["ZREVRANK", k, m], None
    if op == 14:
        return ["ZINCRBY", k, rng.choice(SCORES), m], None
    if op == 15:
        return ["ZREM", k, m, rng.choice(MEMBERS)], None
    if op == 16:
        r = rng.randrange(4)
        if r == 0:
            return ["ZREMRANGEBYRANK", k, "0", "1"], None
        if r == 1:
            return ["ZREMRANGEBYSCORE", k, "-inf", "1"], None
        if r == 2:
            args = [rng.choice(["ZPOPMIN", "ZPOPMAX"]), k]
            if _bool(rng, 0.4):
                args += [rng.choice(["0", "1", "2"])]
            return args, None
        return ["ZMOVE", rng.choice(KEYS), rng.choice(KEYS),
                rng.choice(["MIN", "MAX"]), str(rng.randint(0, 2))], None


def gen_geo(rng, state):
    op = rng.randrange(8)
    k = _key(rng, ["k9", "k7", "k8"], wrong=0.08)
    coords = [("13.361389", "38.115556"), ("15.087269", "37.502669"),
              ("0", "0")]
    lon, lat = rng.choice(coords)
    if op == 0:
        args = ["GEOADD", k, lon, lat, rng.choice(MEMBERS)]
        if _bool(rng, 0.3):
            args += [rng.choice(["NX", "XX", "CH"])]
        return args, None
    if op == 1:
        return ["GEODIST", k, rng.choice(MEMBERS), rng.choice(MEMBERS),
                rng.choice(["m", "km", "mi", "ft", "bogus"])], None
    if op == 2:
        return ["GEOHASH", k, rng.choice(MEMBERS), rng.choice(MEMBERS)], None
    if op == 3:
        return ["GEOPOS", k, rng.choice(MEMBERS)], None
    if op == 4:
        args = ["GEOSEARCH", k, rng.choice(["FROMMEMBER", "FROMLONLAT"])]
        if args[-1] == "FROMMEMBER":
            args += [rng.choice(MEMBERS)]
        else:
            args += [lon, lat]
        if _bool(rng):
            args += ["BYRADIUS", rng.choice(["1", "200", "500"]),
                     rng.choice(["km", "m", "mi"])]
        else:
            args += ["BYBOX", "400", "400", rng.choice(["km", "m"])]
        if _bool(rng, 0.3):
            args += ["ASC"]
        if _bool(rng, 0.3):
            args += ["COUNT", rng.choice(["0", "1", "2"])]
        if _bool(rng, 0.3):
            args += ["WITHDIST"]
        return args, None
    if op == 5:
        return ["GEORADIUS", k, lon, lat, rng.choice(["1", "200"]),
                rng.choice(["km", "m"])] + (
            ["WITHDIST"] if _bool(rng, 0.3) else []), None
    if op == 6:
        return ["GEORADIUSBYMEMBER", k, rng.choice(MEMBERS),
                rng.choice(["1", "200"]), rng.choice(["km", "m"])], None
    return ["GEOSEARCHSTORE", rng.choice(["k7", "k8"]), k,
            "FROMLONLAT", lon, lat, "BYRADIUS", "200", "km"], None


def gen_streams(rng, state):
    op = rng.randrange(17)
    k = _key(rng, ["k5", "k7", "k8"])
    g = rng.choice(["g0", "g1"])
    c = rng.choice(["c0", "c1"])
    ids = ["0-1", "1-1", "2-1", "3-1", "4-1", "5-1", "6-1", "9-1"]
    if op == 0:
        args = ["XADD", k]
        if _bool(rng, 0.15):
            args += ["NOMKSTREAM"]
        if _bool(rng, 0.2):
            args += ["MAXLEN", rng.choice(["2", "~ 2"]).split()]
        args += [_sid(state), rng.choice(FIELDS), _tag(rng)]
        return args, None
    if op == 1:
        return ["XLEN", k], None
    if op == 2:
        return ["XRANGE", k, rng.choice(["-", "1", "2"]),
                rng.choice(["+", "4"])] + (["COUNT", "2"] if _bool(rng, 0.3) else []), None
    if op == 3:
        return ["XREVRANGE", k, rng.choice(["+", "5"]),
                rng.choice(["-", "1"])], None
    if op == 4:
        return ["XDEL", k, rng.choice(ids)], None
    if op == 5:
        return ["XTRIM", k, rng.choice(["MAXLEN", "MINID"]),
                rng.choice(["0", "1", "~ 2", "2"])], None
    if op == 6:
        return ["XGROUP", "CREATE", k, g, rng.choice(["0", "$"]),
                "MKSTREAM"], None
    if op == 7:
        if rng.random() < 0.5:
            return ["XGROUP", "SETID", k, g, rng.choice(ids)], None
        return ["XGROUP", "DESTROY", k, g], None
    if op == 8:
        return ["XGROUP", rng.choice(["CREATECONSUMER", "DELCONSUMER"]), k, g, c], None
    if op == 9:
        return ["XREAD", "COUNT", "2", "STREAMS", k, rng.choice(["0", "$"])], None
    if op == 10:
        return ["XREADGROUP", "GROUP", g, c, "COUNT", "2", "STREAMS", k,
                rng.choice([">", "0"])], None
    if op == 11:
        return ["XACK", k, g, rng.choice(ids)], None
    if op == 12:
        args = ["XCLAIM", k, g, c, "0", rng.choice(ids)]
        if _bool(rng, 0.3):
            args += ["JUSTID"]
        if _bool(rng, 0.2):
            args += ["FORCE"]
        return args, None
    if op == 13:
        return ["XAUTOCLAIM", k, g, c, "0", "0-0",
                "COUNT", "2"], None
    if op == 14:
        return ["XPENDING", k, g], None
    if op == 15:
        return ["XACKDEL", k, g, "IDS", "1", rng.choice(ids)], None
    return ["XDELEX", k, "IDS", "1", rng.choice(ids)], None


def gen_bitmaps(rng, state):
    op = rng.randrange(8)
    k = _key(rng, ["k10", "k7", "k8"], wrong=0.08)
    if op == 0:
        return ["SETBIT", k, str(rng.randint(0, 80)), str(rng.randint(0, 1))], None
    if op == 1:
        return ["GETBIT", k, str(rng.randint(0, 80))], None
    if op == 2:
        args = ["BITCOUNT", k]
        if _bool(rng, 0.6):
            args += [str(rng.randint(0, 5)), str(rng.randint(-1, 8))]
            if _bool(rng, 0.3):
                args += [rng.choice(["BYTE", "BIT"])]
        return args, None
    if op == 3:
        args = ["BITPOS", k, str(rng.randint(0, 1))]
        if _bool(rng, 0.5):
            args += [str(rng.randint(0, 5))]
        if _bool(rng, 0.3):
            args += [str(rng.randint(0, 8)), rng.choice(["BYTE", "BIT"])]
        return args, None
    if op == 4:
        return ["BITOP", rng.choice(["AND", "OR", "XOR", "NOT", "DIFF", "ONE"]),
                rng.choice(["k10", "k11"]), k, rng.choice(KEYS)], None
    if op == 5:
        args = ["BITFIELD", k]
        for _ in range(rng.randint(1, 2)):
            o = rng.randrange(4)
            if o == 0:
                args += ["GET", rng.choice(["u8", "i8", "u16"]), "0"]
            elif o == 1:
                args += ["SET", rng.choice(["u8", "i8"]), "0", rng.choice(INTS)]
            elif o == 2:
                args += ["OVERFLOW", rng.choice(["WRAP", "SAT", "FAIL"]),
                         "INCRBY", "u8", "0", rng.choice(["1", "-1", "255"])]
            else:
                args += ["INCRBY", "i16", "0", "2"]
        return args, None
    if op == 6:
        return ["BITFIELD_RO", k, "GET", rng.choice(["u8", "i8"]), "0"], None
    args = ["BITRANGEINTARRAY", k, str(rng.randint(-1, 2)),
            str(rng.randint(0, 64))]
    if _bool(rng, 0.3):
        args += [rng.choice(["BYTE", "BIT"])]
    if _bool(rng, 0.3):
        args += ["LIMIT", "2"]
    return args, None


def gen_hyperloglog(rng, state):
    op = rng.randrange(5)
    k = _key(rng, ["k11", "k7", "k8"], wrong=0.08)
    if op == 0:
        return ["PFADD", k] + [rng.choice(MEMBERS) for _ in range(rng.randint(1, 2))], None
    if op == 1:
        return ["PFCOUNT", k] + ([rng.choice(KEYS)] if _bool(rng, 0.3) else []), None
    if op == 2:
        return ["PFMERGE", rng.choice(["k7", "k8"]), k, rng.choice(KEYS)], None
    if op == 3 and _bool(rng, 0.15):
        return ["PFDEBUG", "GETREG", k], None
    if op == 4 and _bool(rng, 0.15):
        return ["PFSELFTEST"], None
    return ["PFADD", k, rng.choice(MEMBERS)], None


def gen_array(rng, state):
    op = rng.randrange(14)
    k = _key(rng, ["k6", "k7", "k8"], wrong=0.08)
    idx = str(rng.randint(-1, 6))
    vals = [_tag(rng) for _ in range(rng.randint(1, 2))]
    if op == 0:
        return ["ARINSERT", k] + vals, None
    if op == 1:
        return ["ARLEN", k], None
    if op == 2:
        return ["ARCOUNT", k], None
    if op == 3:
        return ["ARGET", k, idx], None
    if op == 4:
        return ["ARGETRANGE", k, rng.choice(["-1", "0", "1"]),
                rng.choice(["-1", "0", "3"])], None
    if op == 5:
        return ["ARSET", k, str(rng.randint(0, 4))] + vals, None
    if op == 6:
        return ["ARMSET", k, str(rng.randint(0, 4)), _tag(rng),
                str(rng.randint(0, 4)), _tag(rng)], None
    if op in (7, 8):
        return ["ARDEL", k, idx], None
    if op == 9:
        return ["ARSCAN", k, str(rng.randint(0, 3)), str(rng.randint(1, 8))], CMP_ARSCAN
    if op == 10:
        return ["ARSEEK", k, str(rng.randint(0, 5))], None
    if op == 11:
        return ["ARLASTITEMS", k, str(rng.randint(0, 4))] + (
            ["REV"] if _bool(rng, 0.3) else []), None
    if op == 12:
        return ["ARRING", k, str(rng.randint(1, 5))] + vals, None
    if op == 13:
        r = rng.randrange(4)
        if r == 0:
            return ["ARINFO", k] + (["FULL"] if _bool(rng) else []), None
        if r == 1:
            return ["AROP", k, "0", "10",
                    rng.choice(["SUM", "MIN", "MAX", "USED", "AND", "OR", "XOR"])], None
        if r == 2:
            return ["ARGREP", k, "0", "10", rng.choice(["MATCH", "GLOB", "EXACT"]),
                    _tag(rng)], None
        return ["ARNEXT", k], None


def gen_pubsub(rng, state):
    op = rng.randrange(7)
    if op in (0, 1):
        return [rng.choice(["PUBLISH", "SPUBLISH"]),
                rng.choice(CHANNELS), _tag(rng)], None
    if op == 2:
        return ["PUBSUB", "CHANNELS", rng.choice(["*", "ch*", "nomatch"])], \
            harness.unordered("fuzz PUBSUB CHANNELS order is unspecified")
    if op == 3:
        return ["PUBSUB", "NUMSUB"] + rng.sample(CHANNELS, 2), None
    if op == 4:
        return ["PUBSUB", "NUMPAT"], None
    if op == 5:
        return ["PUBSUB", "SHARDCHANNELS", rng.choice(["*", "ch*"])], None
    return ["PUBSUB", "SHARDNUMSUB"] + rng.sample(CHANNELS, 2), None


def gen_transactions(rng, state):
    op = rng.randrange(10)
    if op == 0:
        return ["MULTI"], None
    if op == 1:
        return ["EXEC"], None
    if op == 2:
        return ["DISCARD"], None
    if op == 3:
        return ["WATCH", rng.choice(KEYS)], None
    if op == 4:
        return ["UNWATCH"], None
    if op == 5:
        return ["SET", rng.choice(KEYS), _tag(rng)], None
    if op == 6:
        return ["GET", rng.choice(KEYS)], None
    if op == 7:
        return ["INCR", rng.choice(KEYS)], None
    if op == 8:
        return ["DEL", rng.choice(KEYS)], None
    return ["PING"], None


def _timeout_sec(rng):
    return rng.choice(["0.01", "0.02", "0.03"])


def gen_blocking(rng, state):
    op = rng.randrange(11)
    k = _key(rng, ["k1", "k7", "k8"], wrong=0.08)
    k2 = rng.choice(KEYS)
    if op in (0, 1):
        cmdname = rng.choice(["BLPOP", "BRPOP"])
        keys = [rng.choice(["k1", "k7", "k8"])]
        if _bool(rng, 0.3):
            keys.append(rng.choice(KEYS))
        return [cmdname] + keys + [_timeout_sec(rng)], None
    if op == 2:
        return ["BLMOVE", k, k2, rng.choice(["LEFT", "RIGHT"]),
                rng.choice(["LEFT", "RIGHT"]), _timeout_sec(rng)], None
    if op == 3:
        args = ["BLMOVEM", k, k2, rng.choice(["LEFT", "RIGHT"]),
                rng.choice(["LEFT", "RIGHT"]), _timeout_sec(rng)]
        if _bool(rng):
            args += [rng.choice(["COUNT", "EXACTLY"]), str(rng.randint(0, 2)),
                     rng.choice(["OBO", "BULK"])]
        return args, None
    if op == 4:
        return ["BLMPOP", _timeout_sec(rng), "2", rng.choice(KEYS),
                rng.choice(KEYS), rng.choice(["LEFT", "RIGHT"])], None
    if op == 5:
        return ["BRPOPLPUSH", k, k2, _timeout_sec(rng)], None
    if op in (6, 7):
        return [rng.choice(["BZPOPMIN", "BZPOPMAX"]),
                rng.choice(["k4", "k7", "k8"]), _timeout_sec(rng)], None
    if op == 8:
        return ["BZMPOP", _timeout_sec(rng), "2", rng.choice(KEYS),
                rng.choice(KEYS), rng.choice(["MIN", "MAX"])], None
    if op == 9:
        return ["BZMOVE", rng.choice(["k4", "k7", "k8"]), rng.choice(KEYS),
                rng.choice(["MIN", "MAX"]), _timeout_sec(rng),
                str(rng.randint(0, 2))], None
    return ["BLPOP", "k1", _timeout_sec(rng)], None


SCRIPTS = [
    "return 1",
    "return 'hi'",
    "return {1, 2, 3}",
    "return redis.call('GET', KEYS[1])",
    "return redis.call('SET', KEYS[1], ARGV[1])",
    "return redis.status_reply('OK')",
    "return {err='ERR fuzz'}",
    "return redis.pcall('NOPE')",
    "local t={} for i=1,3 do t[i]=i end return t",
    "redis.setresp(3); return {map={a='1'}}",
    "this is not lua",
]
SCRIPT_SHAS = [hashlib.sha1(s.encode()).hexdigest() for s in SCRIPTS]
FUNC_LIB = ("#!lua name=fuzzlib\n"
            "redis.register_function('fuzzone', function(keys, args) return 1 end)\n"
            "redis.register_function('fuzzget', function(keys, args) "
            "return redis.call('GET', keys[1]) end)\n")


def gen_scripting(rng, state):
    op = rng.randrange(12)
    if op in (0, 1):
        script = rng.choice(SCRIPTS)
        nk = rng.choice([0, 1])
        args = [rng.choice(["EVAL", "EVAL_RO"]), script, str(nk)]
        if nk:
            args += [rng.choice(["k0", "k7"])]
        if _bool(rng, 0.4):
            args += [_tag(rng)]
        return args, None
    if op == 2:
        sha = rng.choice(SCRIPT_SHAS)
        return [rng.choice(["EVALSHA", "EVALSHA_RO"]), sha,
                "1", rng.choice(["k0", "k7"])], None
    if op == 3:
        return ["SCRIPT", "LOAD", rng.choice(SCRIPTS)], None
    if op == 4:
        return ["SCRIPT", "EXISTS"] + rng.sample(SCRIPT_SHAS, 2), None
    if op == 5:
        return ["SCRIPT", "FLUSH"], None
    if op == 6:
        return ["FUNCTION", "FLUSH"], None
    if op == 7:
        return ["FUNCTION", "LOAD", FUNC_LIB], None
    if op == 8:
        return ["FCALL", rng.choice(["fuzzone", "fuzzget"]), "1",
                rng.choice(["k0", "k7"])], None
    if op == 9:
        return ["FCALL_RO", rng.choice(["fuzzone", "fuzzget"]), "1",
                rng.choice(["k0", "k7"])], None
    if op == 10:
        return ["FUNCTION", "DELETE", "fuzzlib"], None
    return ["FUNCTION", "LIST"], CMP_FUNCLIST


def gen_acl(rng, state):
    op = rng.randrange(12)
    if op == 0:
        return ["ACL", "WHOAMI"], None
    if op == 1:
        return ["ACL", "LIST"], CMP_ACL_LIST
    if op == 2:
        return ["ACL", "USERS"], CMP_ACL_USERS
    if op == 3:
        return ["ACL", "GETUSER", rng.choice(["default", "fuzzuser", "missing"])], None
    if op == 4:
        return ["ACL", "CAT"] + ([rng.choice(["string", "read", "nope"])] if _bool(rng) else []), CMP_ACL_CAT
    if op == 5:
        return ["ACL", "SETUSER", "fuzzuser", rng.choice(["on", "off", "reset", "nopass"]),
                ">pw", "~k*", "+get", "+set"], None
    if op == 6:
        return ["ACL", "DELUSER", "fuzzuser"], None
    if op == 7:
        return ["ACL", "DRYRUN", rng.choice(["default", "fuzzuser"]),
                rng.choice(["GET", "SET"]), "k0"] + (["v"] if _bool(rng, 0.3) else []), None
    if op == 8:
        return ["ACL", "GENPASS"] + ([str(rng.choice([16, 32, 128, 0, -1]))] if _bool(rng) else []), CMP_SHAPE_ACL_GENPASS
    if op == 9:
        return ["ACL", "LOG", rng.choice(["0", "1", "RESET", "-1"])], CMP_SHAPE_ACL_LOG
    if op == 10:
        return ["AUTH", "onlypass"], None
    return ["ACL", "HELP"], None


def gen_client(rng, state):
    op = rng.randrange(13)
    if op == 0:
        return ["PING"] + ([_tag(rng)] if _bool(rng, 0.4) else []), None
    if op == 1:
        return ["ECHO", _tag(rng)], None
    if op == 2:
        return ["CLIENT", "ID"], CMP_SHAPE_CLIENT_ID
    if op == 3:
        return ["CLIENT", "SETNAME", rng.choice(["n0", "n1", ""])], None
    if op == 4:
        return ["CLIENT", "GETNAME"], None
    if op == 5:
        return ["CLIENT", "SETINFO", rng.choice(["LIB-NAME", "LIB-VER", "BOGUS"]),
                "x"], None
    if op == 6:
        return ["CLIENT", "INFO"], CMP_SHAPE_CLIENT_INFO
    if op == 7:
        return ["CLIENT", "LIST"], CMP_SHAPE_CLIENT_LIST
    if op == 8:
        return ["CLIENT", rng.choice(["NO-EVICT", "NO-TOUCH"]),
                rng.choice(["ON", "OFF", "BOGUS"])], None
    if op == 9:
        return ["CLIENT", "GETREDIR"], None
    if op == 10:
        return ["CLIENT", "UNBLOCK", "999999"], None
    if op == 11:
        return ["RESET"], None
    return ["CLIENT", "HELP"], None


def gen_config(rng, state):
    op = rng.randrange(8)
    if op == 0:
        return ["CONFIG", "GET", rng.choice([
            "maxmemory", "timeout", "maxmemory-policy", "appendonly",
            "databases", "save", "notify-keyspace-events", "nosuchparam"])], None
    if op == 1:
        return ["CONFIG", "GET", "max*"], harness.unordered(
            "fuzz CONFIG GET wildcard order is unspecified", pairs=True)
    if op == 2:
        param = rng.choice(["maxmemory", "timeout", "maxmemory-policy",
                            "notify-keyspace-events", "nosuchparam"])
        val = rng.choice(["0", "1000000000", "noeviction", "allkeys-lru",
                          "KEA", "", "bogus", "-1"])
        return ["CONFIG", "SET", param, val], None
    if op == 3:
        return ["CONFIG", "SET", "maxmemory", "0", "timeout", "100000"], None
    if op == 4:
        return ["CONFIG", "RESETSTAT"], None
    if op == 5:
        return ["CONFIG", "REWRITE"], None
    if op == 6:
        return ["CONFIG", "HELP"], None
    return ["CONFIG", "GET", "maxmemory", "timeout"], harness.unordered(
        "fuzz CONFIG GET pair order is unspecified", pairs=True)


def gen_command(rng, state):
    op = rng.randrange(9)
    if op == 0:
        return ["COMMAND", "COUNT"], None
    if op == 1:
        return ["COMMAND", "INFO"] + rng.sample(["GET", "SET", "HSET", "NOSUCH"],
                                                 rng.randint(1, 2)), None
    if op == 2:
        return ["COMMAND", "LIST", "FILTERBY", "ACLCAT", "string"], \
            harness.unordered("fuzz COMMAND LIST order is unspecified")
    if op == 3:
        return ["COMMAND", "LIST", "FILTERBY", "PATTERN", "get*"], \
            harness.unordered("fuzz COMMAND LIST order is unspecified")
    if op == 4:
        return ["COMMAND", "GETKEYS", "GET", rng.choice(KEYS)], None
    if op == 5:
        return ["COMMAND", "GETKEYS", "MSET", rng.choice(KEYS), "v",
                rng.choice(KEYS), "v"], None
    if op == 6:
        return ["COMMAND", "GETKEYSANDFLAGS", "DEL",
                rng.choice(KEYS), rng.choice(KEYS)], None
    if op == 7:
        return ["COMMAND", "DOCS", rng.choice(["GET", "SET", "NOSUCH"])], None
    return ["COMMAND", "HELP"], None


def gen_server(rng, state):
    op = rng.randrange(12)
    if op == 0:
        return ["DBSIZE"], None
    if op == 1 and _bool(rng, 0.2):
        return ["FLUSHDB"], None
    if op == 2:
        return ["SWAPDB", "0", rng.choice(["0", "1"])], None
    if op == 3:
        return ["TIME"], CMP_SHAPE_TIME
    if op == 4:
        return ["LASTSAVE"], CMP_SHAPE_LASTSAVE
    if op == 5:
        return ["MEMORY", "USAGE", rng.choice(KEYS)], CMP_SHAPE_MEMUSAGE
    if op == 6:
        return ["MEMORY", "STATS"], CMP_SHAPE_MEM
    if op == 7:
        return ["MEMORY", "PURGE"], None
    if op == 8:
        return ["MEMORY", "DOCTOR"], CMP_SHAPE_MEM
    if op == 9:
        return ["DEBUG", rng.choice(["HELP", "OBJECT", "SLEEP", "BOGUS"])], None
    if op == 10:
        return ["HOTKEYS", rng.choice(["GET", "STOP", "RESET"])], CMP_SHAPE_HOTKEYS
    return ["INFO", "nosuch"], None


_AOF_STRING = base64.b64decode("AAVoZWxsbxEA9MjI4ok/YrY=")
_AOF_LIST = base64.b64decode("EgECDQ0AAAACAIFhAoFiAv8RAP9RHR3/SvkN")


def gen_persistence(rng, state):
    op = rng.randrange(8)
    k = rng.choice(KEYS)
    if op == 0:
        return ["SAVE"], None
    if op == 1:
        return ["LASTSAVE"], CMP_SHAPE_LASTSAVE
    if op == 2:
        return ["DUMP", k], None
    if op == 3:
        return ["RESTORE", k, "0", _AOF_STRING, "REPLACE"], None
    if op == 4:
        return ["RESTORE", k, "0", _AOF_LIST, "REPLACE"], None
    if op == 5:
        return ["BACKUP", "STATUS"], harness.shape(
            "fuzz BACKUP STATUS contains server paths and timing")
    if op == 6:
        return ["BACKUP", "LIST"], harness.shape(
            "fuzz BACKUP LIST reports this server's files")
    return ["BACKUP", "CLEANUP"], None


def gen_replication(rng, state):
    op = rng.randrange(8)
    if op == 0:
        return ["ROLE"], None
    if op == 1:
        return ["WAIT", "0", "0"], None
    if op == 2:
        return ["WAIT", rng.choice(["0", "1", "2"]), "10"], None
    if op == 3:
        return ["WAITAOF", "0", "0", "0"], None
    if op == 4:
        return ["WAITAOF", rng.choice(["0", "1"]), rng.choice(["0", "1"]), "10"], None
    if op == 5:
        return [rng.choice(["REPLICAOF", "SLAVEOF"]), "NO", "ONE"], None
    if op == 6:
        return ["REPLCONF", "listening-port", str(rng.randint(1, 65535))], None
    return ["FAILOVER", "BOGUS"], None


def gen_cluster(rng, state):
    sub = rng.choice([
        ("CLUSTER", "INFO"), ("CLUSTER", "MYID"), ("CLUSTER", "NODES"),
        ("CLUSTER", "SLOTS"), ("CLUSTER", "SHARDS"), ("CLUSTER", "LINKS"),
        ("CLUSTER", "KEYSLOT", "foo"), ("CLUSTER", "COUNTKEYSINSLOT", "0"),
        ("CLUSTER", "GETKEYSINSLOT", "0", "10"), ("CLUSTER", "HELP"),
        ("CLUSTER", "BOGUS"), ("CLUSTER",),
        ("ASKING",), ("READONLY",), ("READWRITE",),
        ("CLUSTER", "ADDSLOTS", "0"), ("CLUSTER", "FLUSHSLOTS"),
        ("CLUSTER", "RESET"), ("CLUSTER", "SAVECONFIG"),
    ])
    return list(sub), None


def gen_module(rng, state):
    op = rng.randrange(11)
    k = _key(rng, ["k12", "k7", "k8"], wrong=0.08)
    dim = rng.choice(["2", "3"])
    vals = [rng.choice(["0", "1", "2", "-1"]) for _ in range(int(dim))]
    elem = rng.choice(MEMBERS)
    if op == 0:
        args = ["VADD", k]
        if _bool(rng, 0.15):
            args += ["REDUCE", "2"]
        args += ["VALUES", dim] + vals + [elem]
        if _bool(rng, 0.2):
            args += ["CAS"]
        if _bool(rng, 0.2):
            args += [rng.choice(["NOQUANT", "BIN", "Q8"])]
        if _bool(rng, 0.1):
            args += ["SETATTR", '{"tag":"x"}']
        return args, None
    if op == 1:
        return ["VCARD", k], None
    if op == 2:
        return ["VDIM", k], None
    if op == 3:
        return ["VEMB", k, rng.choice(MEMBERS)], None
    if op == 4:
        return ["VISMEMBER", k, rng.choice(MEMBERS)], None
    if op == 5:
        return ["VREM", k, rng.choice(MEMBERS)], None
    if op == 6:
        return ["VSETATTR", k, rng.choice(MEMBERS),
                rng.choice(['{}', '{"a":1}', 'not json', ""])], None
    if op == 7:
        return ["VGETATTR", k, rng.choice(MEMBERS)], None
    if op == 8:
        return ["VRANGE", k, rng.choice(["-", "[m0"]),
                rng.choice(["+", "[m2"])], None
    if op == 9:
        return ["VRANDMEMBER", k] + ([rng.choice(["1", "2"])] if _bool(rng) else []), CMP_SHAPE_VRAND
    if op == 10:
        r = rng.randrange(3)
        if r == 0:
            return ["VINFO", k], CMP_SHAPE_VINFO
        if r == 1:
            return ["VLINKS", k, rng.choice(MEMBERS)], CMP_SHAPE_VLINKS
        return ["VSIM", k, "ELE", rng.choice(MEMBERS), "COUNT", "2"], \
            harness.shape(
                "fuzz VSIM approximate search varies with random HNSW ties",
                ignore_lengths=True)
    return ["VCARD", k], None


GENERATORS = {
    "strings": gen_strings, "keys": gen_keys, "lists": gen_lists,
    "hashes": gen_hashes, "sets": gen_sets, "zsets": gen_zsets,
    "geo": gen_geo, "streams": gen_streams, "bitmaps": gen_bitmaps,
    "hyperloglog": gen_hyperloglog, "array": gen_array, "pubsub": gen_pubsub,
    "transactions": gen_transactions, "blocking": gen_blocking,
    "scripting": gen_scripting, "acl": gen_acl, "client": gen_client,
    "config": gen_config, "command": gen_command, "server": gen_server,
    "persistence": gen_persistence, "replication": gen_replication,
    "cluster": gen_cluster, "module": gen_module,
}


# ---------------------------------------------------------------------------
# Fuzz driver


def _derive_seed(seed, family):
    h = hashlib.sha256(f"{seed}:{family}".encode()).digest()
    return int.from_bytes(h[:8], "big")


def _mutate(args, rng):
    if rng.random() >= 0.10:
        return args
    args = list(args)
    choice = rng.randrange(4)
    if choice == 0 and args:
        first = args[0]
        args[0] = first.lower() if isinstance(first, str) else first.lower()
    elif choice == 1 and len(args) > 1:
        args[-1] = "abc" if isinstance(args[-1], str) else b"abc"
    elif choice == 2:
        args.append("BOGUS")
    elif choice == 3 and len(args) > 2:
        idx = rng.randrange(1, len(args))
        args[idx] = ("9223372036854775808" if isinstance(args[idx], str)
                     else b"9223372036854775808")
    return tuple(args)


class _Clients:
    def __init__(self, worker, resp_ver):
        self.resp_ver = resp_ver
        self.t = worker.target
        self.r = worker.reference
        self.ct = harness.open_client(self.t.host, self.t.port, resp_ver, side="target")
        self.cr = harness.open_client(self.r.host, self.r.port, resp_ver, side="reference")

    def close(self):
        self.ct.close()
        self.cr.close()

    def send_both(self, args, timeout=1.5):
        req = harness.resp(*args)
        self.ct.send_raw(req)
        self.cr.send_raw(req)
        return self.ct.read_reply(timeout=timeout), self.cr.read_reply(timeout=timeout)

    def silent_both(self, args):
        req = harness.resp(*args)
        self.ct.send_raw(req)
        self.cr.send_raw(req)
        try:
            self.ct.read_reply(timeout=1.0)
        except Exception:
            pass
        try:
            self.cr.read_reply(timeout=1.0)
        except Exception:
            pass


def _parse_keys(raw):
    node = harness.parse_resp(raw)
    tag, val = node
    if val is None:
        return []
    if tag == b"%":
        return [k[1] for k, _ in val if k[0] == b"$" and k[1] is not None]
    items = val if tag in (b"*", b"~") else []
    out = []
    for it in items:
        if it[0] == b"$" and it[1] is not None:
            out.append(it[1])
    return out


def _parse_bulk_array(raw):
    node = harness.parse_resp(raw)
    if node[0] in (b"*", b"~") and node[1] is not None:
        return [it[1] for it in node[1] if it[0] == b"$" and it[1] is not None]
    return []


def _snapshot(worker, resp_ver, history):
    """Compare a full semantic dump on fresh connections."""
    cs = _Clients(worker, resp_ver)
    try:
        rt, rr = cs.send_both(("KEYS", "*"))
        ok, detail = harness.compare_replies(
            rt, rr, harness.unordered("fuzz snapshot KEYS order is unspecified"))
        if not ok:
            raise CaseFailure(
                "dump mismatch at KEYS *", history=history,
                target_reply=rt, reference_reply=rr, diff=detail,
                comparator="unordered")
        keys_t = sorted(_parse_keys(rt))
        keys_r = sorted(_parse_keys(rr))
        if keys_t != keys_r:
            raise CaseFailure(
                "dump key set mismatch", history=history,
                target_reply=rt, reference_reply=rr,
                diff=f"target keys {keys_t!r} reference keys {keys_r!r}")
        rt, rr = cs.send_both(("DBSIZE",))
        if rt != rr:
            raise CaseFailure(
                "dump mismatch at DBSIZE", history=history,
                target_reply=rt, reference_reply=rr,
                diff=harness.first_diff(rt, rr))
        for key in keys_t:
            history.append(f"dump {harness._display_arg(key)}")
            args = ("TYPE", key)
            rt, rr = cs.send_both(args)
            if rt != rr:
                raise CaseFailure(
                    f"dump mismatch at TYPE {key!r}", history=history,
                    target_reply=rt, reference_reply=rr,
                    diff=harness.first_diff(rt, rr))
            typ = harness.parse_resp(rt)[1]
            typ = typ.decode("ascii", "replace") if isinstance(typ, bytes) else str(typ)
            checks = []
            if typ == "string":
                checks.append((("GET", key), None))
            elif typ == "list":
                checks.append((("LRANGE", key, "0", "-1"), None))
            elif typ == "hash":
                checks.append((("HGETALL", key), CMP_HGETALL))
            elif typ == "set":
                checks.append((("SMEMBERS", key), CMP_SMEMBERS))
            elif typ == "zset":
                checks.append((("ZRANGE", key, "0", "-1", "WITHSCORES"), None))
            elif typ == "stream":
                checks.append((("XRANGE", key, "-", "+"), None))
                checks.append((("XINFO", "STREAM", key, "FULL"),
                               harness.near(3000,
                                            "fuzz stream dump includes idle/seen times")))
            elif typ == "array":
                checks.append((("ARLEN", key), None))
                checks.append((("ARCOUNT", key), None))
                checks.append((("ARNEXT", key), None))
                checks.append((("ARSCAN", key, "0", "9223372036854775807"), CMP_ARSCAN))
            elif typ == "vectorset":
                checks.append((("VCARD", key), None))
                checks.append((("VDIM", key), None))
                checks.append((("VRANGE", key, "-", "+"), None))
                checks.append((("VINFO", key), CMP_SHAPE_VINFO))
            else:
                checks.append((("DUMP", key), None))
            for args, cmp_spec in checks:
                rt, rr = cs.send_both(args)
                ok, detail = harness.compare_replies(rt, rr, cmp_spec)
                if not ok:
                    raise CaseFailure(
                        f"dump mismatch at {args!r}", history=history,
                        target_reply=rt, reference_reply=rr, diff=detail,
                        comparator="" if cmp_spec is None else cmp_spec["name"])
            # DUMP is deterministic for these encodings; skip unordered
            # collections and random HNSW vector sets.
            if typ in ("string", "list", "array"):
                args = ("DUMP", key)
                rt, rr = cs.send_both(args)
                if rt != rr:
                    raise CaseFailure(
                        f"dump mismatch at DUMP {key!r}", history=history,
                        target_reply=rt, reference_reply=rr,
                        diff=harness.first_diff(rt, rr))
            # Full dump includes vector values/attributes.
            if typ == "vectorset":
                rt, rr = cs.send_both(("VRANGE", key, "-", "+"))
                elems = _parse_bulk_array(rt)
                for elem in sorted(elems):
                    for sub in (("VEMB", key, elem), ("VGETATTR", key, elem)):
                        rt, rr = cs.send_both(sub)
                        if rt != rr:
                            raise CaseFailure(
                                f"dump mismatch at {sub!r}", history=history,
                                target_reply=rt, reference_reply=rr,
                                diff=harness.first_diff(rt, rr))
            # Expiry is part of the data.
            rt, rr = cs.send_both(("PTTL", key))
            ok, detail = harness.compare_replies(
                rt, rr, harness.near(
                    2000, "fuzz snapshot PTTL clock may tick between servers"))
            if not ok:
                raise CaseFailure(
                    f"dump mismatch at PTTL {key!r}", history=history,
                    target_reply=rt, reference_reply=rr, diff=detail,
                    comparator="near")
    finally:
        cs.close()


def _run_family(worker, family, resp_ver, seconds, seed):
    rng = random.Random(_derive_seed(seed, family))
    gen = GENERATORS[family]
    history = []
    state = {"sid": 2}
    count = 0
    worker.ensure_servers()
    cs = None
    try:
        cs = _Clients(worker, resp_ver)
        cs.silent_both(("FLUSHDB",))
        history.append("(setup) FLUSHDB")
        for args in SETUP:
            history.append("(setup) " + " ".join(harness._display_arg(a) for a in args))
            cs.silent_both(args)
        setup_len = len(history)
        deadline = time.monotonic() + float(seconds)
        while time.monotonic() < deadline:
            args, cmp_spec = gen(rng, state)
            args = _mutate(args, rng)
            count += 1
            line = f"#{count} " + " ".join(harness._display_arg(a) for a in args)
            history.append(line)
            if len(history) > setup_len + 70:
                del history[setup_len:len(history) - 70]
            timeout = 1.5
            try:
                rt, rr = cs.send_both(args, timeout=timeout)
            except Exception as e:
                raise CaseFailure(
                    f"connection failure at '{line}': {type(e).__name__}: {e}",
                    history=history)
            ok, detail = harness.compare_replies(rt, rr, cmp_spec)
            if not ok:
                raise CaseFailure(
                    f"differential mismatch at '{line}'", history=history,
                    target_reply=rt, reference_reply=rr, diff=detail,
                    comparator="" if cmp_spec is None else cmp_spec["name"])
        cs.close()
        cs = None
        _snapshot(worker, resp_ver, history)
        return {
            "family": family, "resp": resp_ver, "status": "pass",
            "commands": count, "dump_ok": True, "message": "",
            "history": [], "target_reply": None, "reference_reply": None,
            "diff": "", "comparator": "", "seed": seed,
        }
    except CaseFailure as e:
        return {
            "family": family, "resp": resp_ver, "status": "fail",
            "commands": count, "dump_ok": False, "message": e.message,
            "history": e.history, "target_reply": e.target_reply,
            "reference_reply": e.reference_reply, "diff": e.diff,
            "comparator": e.comparator, "seed": seed,
        }
    except Exception as e:
        return {
            "family": family, "resp": resp_ver, "status": "error",
            "commands": count, "dump_ok": False,
            "message": f"{type(e).__name__}: {e}",
            "history": history, "target_reply": None, "reference_reply": None,
            "diff": "", "comparator": "", "seed": seed,
        }
    finally:
        if cs is not None:
            cs.close()


def run_fuzz(args, cases, all_names, family_commands,
             target_cfg, ref_cfg, families):
    import json
    import schema
    known = sorted(GENERATORS.keys())
    if families:
        unknown = families - set(known)
        if unknown:
            raise SystemExit("unknown family for fuzz: " + ", ".join(sorted(unknown)))
        fams = [f for f in known if f in families]
    else:
        fams = known
    resp_modes = [2, 3] if args.resp == "both" else [int(args.resp)]
    t0 = time.monotonic()
    all_results = []

    for rv in resp_modes:
        results = []
        lock = threading.Lock()
        q = queue.Queue()
        for fam in fams:
            q.put(fam)

        def worker_thread():
            while True:
                try:
                    fam = q.get_nowait()
                except queue.Empty:
                    break
                w = Worker(target_cfg, ref_cfg, rv)
                try:
                    res = _run_family(w, fam, rv, args.fuzz, args.seed)
                except Exception as e:
                    res = {
                        "family": fam, "resp": rv, "status": "error",
                        "commands": 0, "dump_ok": False,
                        "message": f"{type(e).__name__}: {e}",
                        "history": [], "target_reply": None,
                        "reference_reply": None, "diff": "", "comparator": "",
                        "seed": args.seed,
                    }
                finally:
                    try:
                        w.close()
                    except Exception:
                        pass
                with lock:
                    results.append(res)

        nthreads = max(1, min(args.jobs, len(fams)))
        threads = [threading.Thread(target=worker_thread, daemon=True)
                   for _ in range(nthreads)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        results.sort(key=lambda r: r["family"])
        all_results.extend(results)
        passed = sum(1 for r in results if r["status"] == "pass")
        print(f"FUZZ RESP{rv} seed={args.seed}: {passed}/{len(results)} "
              f"families passed")
        for r in results:
            if r["status"] == "pass":
                print(f"  PASS {r['family']:<14} seed={r['seed']} "
                      f"commands={r['commands']} dump=ok")
            else:
                print(f"  FAIL {r['family']:<14} resp{r['resp']} "
                      f"seed={r['seed']} commands={r['commands']}: {r['message']}")
                for line in r["history"]:
                    print(f"      {line}")
                if r["target_reply"] is not None:
                    print(f"      target reply:    {harness._show(r['target_reply'], 400)}")
                if r["reference_reply"] is not None:
                    print(f"      reference reply: {harness._show(r['reference_reply'], 400)}")
                if r["target_reply"] is not None and r["reference_reply"] is not None:
                    print(f"      first difference: "
                          f"{harness.first_diff(r['target_reply'], r['reference_reply'])}")
                if r["diff"]:
                    print(f"      comparator detail: {r['diff']}")
                if r["comparator"]:
                    print(f"      comparator: {r['comparator']}")

    elapsed = time.monotonic() - t0
    total_cmds = sum(r["commands"] for r in all_results)
    failed = [r for r in all_results if r["status"] != "pass"]
    print(f"\nFUZZ TOTAL: {len(all_results) - len(failed)}/{len(all_results)} "
          f"family-runs passed, {total_cmds} commands compared, "
          f"elapsed {elapsed:.2f}s")
    if args.score:
        out = {
            "mode": "fuzz", "seed": args.seed, "seconds": args.fuzz,
            "resp": args.resp,
            "results": all_results,
            "total": {
                "passed": len(all_results) - len(failed),
                "failed": len(failed),
                "commands": total_cmds,
            },
            "elapsed_seconds": round(elapsed, 3),
        }
        json_path = args.json or os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "score.json")
        with open(json_path, "w", encoding="utf-8") as f:
            json.dump(out, f, indent=2, sort_keys=True)
            f.write("\n")
        print(f"fuzz score written to {json_path}")
    return 0 if not failed else 1
