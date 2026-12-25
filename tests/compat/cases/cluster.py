from harness import (make_case, cmd, send, read, sleep_ms, connect, close,
                     silent, unordered, near, shape, member_of)

FAMILY = "cluster"


def C(cid, command, steps, **kw):
    return make_case(FAMILY, cid, command, steps, **kw)


def build():
    cases = []

    cases.append(C("cluster-replies", "cluster|info", [
        cmd("CLUSTER", "KEYSLOT", "foo"),
        cmd("CLUSTER", "GETKEYSINSLOT", "0", "10"),
        cmd("CLUSTER", "GETKEYSINSLOT", "0"),
        cmd("CLUSTER", "ADDSLOTS", "0", "1", "2"),
        cmd("CLUSTER", "ADDSLOTSRANGE", "0", "10"),
        cmd("CLUSTER", "DELSLOTSRANGE", "0", "10"),
        cmd("CLUSTER", "SETSLOT", "0", "STABLE"),
        cmd("CLUSTER", "SETSLOT", "0", "IMPORTING", "x" * 40),
        cmd("CLUSTER", "SETSLOT", "0", "NODE", "x" * 40),
        cmd("CLUSTER", "SETSLOT", "0", "BOGUS"),
        cmd("CLUSTER", "FORGET", "x" * 40),
        cmd("CLUSTER", "MEET", "127.0.0.1", "7000"),
        cmd("CLUSTER", "REPLICATE", "x" * 40),
        cmd("CLUSTER", "REPLICAS", "x" * 40),
        cmd("CLUSTER", "SLAVES", "x" * 40),
        cmd("CLUSTER", "COUNT-FAILURE-REPORTS", "x" * 40),
        cmd("CLUSTER", "SLOT-STATS", "ALL"),
        cmd("CLUSTER", "MIGRATION", "BARRIER"),
        cmd("CLUSTER", "SYNCSLOTS", "0", "0"),
        cmd("CLUSTER", "BOGUS"),
        cmd("CLUSTER", "INFO", "extra"),
    ]))

    cases.append(C("cluster-routing-commands", "asking", [
        cmd("ASKING", "extra"),
        cmd("READONLY", "extra"),
        cmd("READWRITE", "extra"),
        cmd("SELECT", "0"),
    ]))

    return cases
