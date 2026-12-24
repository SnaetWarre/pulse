from harness import (make_case, cmd, send, read, sleep_ms, connect, close,
                     silent, unordered, near, shape, member_of)

FAMILY = "cluster"


def C(cid, command, steps, **kw):
    return make_case(FAMILY, cid, command, steps, **kw)


def build():
    cases = []

    cases.append(C("cluster-replies", "cluster|info", [
        cmd("CLUSTER", "INFO"),
        cmd("CLUSTER", "MYID"),
        cmd("CLUSTER", "MYSHARDID"),
        cmd("CLUSTER", "NODES"),
        cmd("CLUSTER", "SLOTS"),
        cmd("CLUSTER", "SHARDS"),
        cmd("CLUSTER", "LINKS"),
        cmd("CLUSTER", "KEYSLOT", "foo"),
        cmd("CLUSTER", "KEYSLOT", ""),
        cmd("CLUSTER", "KEYSLOT"),
        cmd("CLUSTER", "COUNTKEYSINSLOT", "0"),
        cmd("CLUSTER", "GETKEYSINSLOT", "0", "10"),
        cmd("CLUSTER", "GETKEYSINSLOT", "0"),
        cmd("CLUSTER", "ADDSLOTS", "0"),
        cmd("CLUSTER", "ADDSLOTS", "0", "1", "2"),
        cmd("CLUSTER", "ADDSLOTS"),
        cmd("CLUSTER", "ADDSLOTSRANGE", "0", "10"),
        cmd("CLUSTER", "DELSLOTS", "0"),
        cmd("CLUSTER", "DELSLOTSRANGE", "0", "10"),
        cmd("CLUSTER", "SETSLOT", "0", "STABLE"),
        cmd("CLUSTER", "SETSLOT", "0", "IMPORTING", "x" * 40),
        cmd("CLUSTER", "SETSLOT", "0", "NODE", "x" * 40),
        cmd("CLUSTER", "SETSLOT", "0", "BOGUS"),
        cmd("CLUSTER", "BUMPEPOCH"),
        cmd("CLUSTER", "FLUSHSLOTS"),
        cmd("CLUSTER", "FORGET", "x" * 40),
        cmd("CLUSTER", "MEET", "127.0.0.1", "7000"),
        cmd("CLUSTER", "REPLICATE", "x" * 40),
        cmd("CLUSTER", "REPLICAS", "x" * 40),
        cmd("CLUSTER", "SLAVES", "x" * 40),
        cmd("CLUSTER", "RESET"),
        cmd("CLUSTER", "RESET", "HARD"),
        cmd("CLUSTER", "RESET", "SOFT"),
        cmd("CLUSTER", "SAVECONFIG"),
        cmd("CLUSTER", "SET-CONFIG-EPOCH", "1"),
        cmd("CLUSTER", "COUNT-FAILURE-REPORTS", "x" * 40),
        cmd("CLUSTER", "SLOT-STATS", "ALL"),
        cmd("CLUSTER", "MIGRATION", "BARRIER"),
        cmd("CLUSTER", "SYNCSLOTS", "0", "0"),
        cmd("CLUSTER", "FAILOVER"),
        cmd("CLUSTER", "FAILOVER", "FORCE"),
        cmd("CLUSTER", "FAILOVER", "TAKEOVER"),
        cmd("CLUSTER", "HELP"),
        cmd("CLUSTER", "BOGUS"),
        cmd("CLUSTER"),
        cmd("CLUSTER", "INFO", "extra"),
    ]))

    cases.append(C("cluster-routing-commands", "asking", [
        cmd("ASKING"),
        cmd("ASKING", "extra"),
        cmd("READONLY"),
        cmd("READONLY", "extra"),
        cmd("READWRITE"),
        cmd("READWRITE", "extra"),
        cmd("SELECT", "0"),
    ]))

    return cases
