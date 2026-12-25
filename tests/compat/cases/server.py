from harness import (make_case, cmd, send, read, sleep_ms, connect, close,
                     silent, unordered, near, shape, member_of)

FAMILY = "server"


def C(cid, command, steps, **kw):
    return make_case(FAMILY, cid, command, steps, **kw)


def build():
    cases = []

    cases.append(C("dbsize-flush", "flushdb", [
        cmd("DBSIZE"),
        cmd("SET", "a", "1"),
        cmd("SET", "b", "2"),
        cmd("LPUSH", "l", "x"),
        cmd("DBSIZE"),
        cmd("FLUSHDB"),
        cmd("DBSIZE"),
        cmd("SET", "c", "3"),
        cmd("FLUSHDB", "SYNC"),
        cmd("DBSIZE"),
        cmd("SET", "d", "4"),
        cmd("FLUSHDB", "ASYNC"),
        cmd("DBSIZE"),
        cmd("FLUSHDB", "BOGUS"),
        cmd("FLUSHDB", "SYNC", "extra"),
        cmd("FLUSHDB", "async"),
        cmd("SET", "e", "5"),
        cmd("FLUSHALL"),
        cmd("DBSIZE"),
        cmd("FLUSHALL", "SYNC"),
        cmd("FLUSHALL", "ASYNC"),
        cmd("FLUSHALL", "BOGUS"),
        cmd("FLUSHALL", "SYNC", "extra"),
        cmd("DBSIZE", "extra"),
        cmd("SET", "f", "v"),
        cmd("SELECT", "1"),
        cmd("SET", "g", "v"),
        cmd("SELECT", "0"),
        cmd("FLUSHALL", "ASYNC"),
        cmd("DBSIZE"),
        cmd("SELECT", "1"),
        cmd("DBSIZE"),
        cmd("SELECT", "0"),
    ], cleanup=(("FLUSHALL",),)))

    cases.append(C("swapdb", "swapdb", [
        cmd("SET", "k", "db0"),
        cmd("SELECT", "1"),
        cmd("SET", "k", "db1"),
        cmd("SELECT", "0"),
        cmd("SWAPDB", "0", "1"),
        cmd("GET", "k"),
        cmd("SELECT", "1"),
        cmd("GET", "k"),
        cmd("SWAPDB", "0", "1"),
        cmd("SELECT", "0"),
        cmd("GET", "k"),
        cmd("SWAPDB", "0", "0"),
        cmd("SWAPDB", "16", "0"),
        cmd("SWAPDB", "-1", "0"),
        cmd("SWAPDB", "abc", "0"),
        cmd("SWAPDB", "0"),
        cmd("SWAPDB"),
    ], cleanup=(("FLUSHALL",),)))

    cases.append(C("info-keysizes", "info", [
        cmd("SET", "k", "abcd"), cmd("RPUSH", "l", "a"),
        cmd("INFO", "keysizes"),
    ]))
    cases.append(C("info", "info", [
        # Else it counts what other cases ran on this server, also commands that only one side has,
        # and which commands were slow because the machine was busy.
        cmd("CONFIG", "SET", "slowlog-log-slower-than", "-1"),
        cmd("FLUSHALL"),
        cmd("CONFIG", "RESETSTAT"),
        cmd("INFO", cmp=shape("INFO contains process counters and timings")),
        cmd("INFO", "server", cmp=shape("INFO contains process counters and paths")),
        cmd("INFO", "clients", cmp=shape("INFO contains live connection stats")),
        cmd("INFO", "memory", cmp=shape("INFO contains allocator memory stats")),
        cmd("INFO", "stats", cmp=shape("INFO contains runtime counters")),
        cmd("INFO", "replication", cmp=shape("INFO contains replication status")),
        cmd("INFO", "cpu", cmp=shape("INFO contains CPU timings")),
        cmd("INFO", "commandstats", cmp=shape("INFO contains command call stats")),
        cmd("INFO", "cluster", cmp=shape("INFO contains cluster state")),
        cmd("INFO", "keyspace", cmp=shape("INFO contains keyspace stats")),
        cmd("INFO", "nosuchsection"),
        cmd("INFO", "server", "clients", cmp=shape("INFO contains dynamic stats")),
        cmd("INFO", "SERVER", cmp=shape("INFO section names are case-insensitive")),
        cmd("INFO", "all", cmp=shape("INFO contains dynamic stats")),
        cmd("INFO", "default", cmp=shape("INFO contains dynamic stats")),
        cmd("INFO", "a", "b", "c", cmp=shape("INFO unknown sections yield empty output")),
        cmd("INFO", cmp=shape("INFO contains process counters and timings")),
    ], cleanup=(("CONFIG", "SET", "slowlog-log-slower-than", "10000"),)))

    cases.append(C("memory", "memory|usage", [
        cmd("MEMORY", "USAGE", "missing"),
        cmd("SET", "k", "hello"),
        cmd("MEMORY", "USAGE", "k", cmp=shape("MEMORY USAGE depends on allocator overhead")),
        cmd("MEMORY", "USAGE", "k", "SAMPLES", "0", cmp=shape("MEMORY USAGE depends on allocator overhead")),
        cmd("MEMORY", "USAGE", "k", "SAMPLES", "5", cmp=shape("MEMORY USAGE depends on allocator overhead")),
        cmd("MEMORY", "USAGE", "k", "BOGUS", "1"),
        cmd("MEMORY", "USAGE"),
        cmd("MEMORY", "STATS", cmp=shape("MEMORY STATS reports allocator counters")),
        cmd("MEMORY", "DOCTOR", cmp=shape("MEMORY DOCTOR text depends on process memory")),
        cmd("MEMORY", "PURGE"),
        cmd("MEMORY", "HELP"),
        cmd("MEMORY", "BOGUS"),
        cmd("MEMORY"),
        cmd("LPUSH", "l", "a"),
        cmd("MEMORY", "USAGE", "l", cmp=shape("MEMORY USAGE depends on allocator overhead")),
    ]))

    cases.append(C("latency", "latency|histogram", [
        cmd("LATENCY", "LATEST", cmp=shape("latency samples are timing dependent")),
        cmd("LATENCY", "HISTORY", "command", cmp=shape("latency history entries are timing dependent")),
        cmd("LATENCY", "HISTORY", "missingevent"),
        cmd("LATENCY", "HISTORY"),
        cmd("LATENCY", "RESET"),
        cmd("LATENCY", "RESET", "command", "other"),
        cmd("LATENCY", "DOCTOR", cmp=shape("latency doctor text depends on events")),
        cmd("LATENCY", "GRAPH", "command", cmp=shape("latency graph depends on events")),
        cmd("LATENCY", "GRAPH"),
        cmd("LATENCY", "HISTOGRAM", cmp=shape(
            "latency histogram entries depend on which commands ran",
            ignore_lengths=True)),
        cmd("LATENCY", "HISTOGRAM", "string", cmp=shape(
            "latency histogram entries depend on which commands ran",
            ignore_lengths=True)),
        cmd("LATENCY", "HELP"),
        cmd("LATENCY", "BOGUS"),
        cmd("LATENCY"),
    ]))

    cases.append(C("slowlog", "slowlog|get", [
        cmd("SLOWLOG", "RESET"),
        cmd("SLOWLOG", "LEN", cmp=shape("slow log may contain timing-dependent entries")),
        cmd("SLOWLOG", "GET", cmp=shape("slow log entries contain time and ids")),
        cmd("SLOWLOG", "GET", "1", cmp=shape("slow log entries contain time and ids")),
        cmd("SLOWLOG", "GET", "0", cmp=shape("slow log entries contain time and ids")),
        cmd("SLOWLOG", "GET", "-1"),
        cmd("SLOWLOG", "GET", "abc"),
        cmd("SLOWLOG", "GET", "1", "extra"),
        cmd("SLOWLOG", "HELP"),
        cmd("SLOWLOG", "BOGUS"),
        cmd("SLOWLOG"),
        cmd("SET", "k", "v"),
        cmd("SLOWLOG", "GET", cmp=shape("slow log entries contain time and ids")),
    ]))

    cases.append(C("debug", "debug", [
        cmd("DEBUG"),
        cmd("DEBUG", "HELP"),
        cmd("DEBUG", "OBJECT", "k"),
        cmd("DEBUG", "RELOAD"),
        cmd("DEBUG", "SLEEP", "0"),
        cmd("DEBUG", "SLEEP", "abc"),
        cmd("DEBUG", "JMAP"),
        cmd("DEBUG", "SET-ACTIVE-EXPIRE", "1"),
        cmd("DEBUG", "BOGUS"),
    ]))

    cases.append(C("lolwut", "lolwut", [
        cmd("LOLWUT", cmp=shape("LOLWUT poem is randomly generated")),
        cmd("LOLWUT", "VERSION", "5", cmp=shape("LOLWUT poem is randomly generated")),
        cmd("LOLWUT", "VERSION", cmp=shape("LOLWUT poem is randomly generated")),
        cmd("LOLWUT", "BOGUS", cmp=shape("LOLWUT poem is randomly generated")),
        cmd("LOLWUT", "VERSION", "abc"),
    ]))

    cases.append(C("shutdown-errors", "shutdown", [
        cmd("SHUTDOWN", "BOGUS"),
        cmd("SHUTDOWN", "NOSAVE", "SAVE"),
        cmd("SHUTDOWN", "SAVE", "NOSAVE"),
        cmd("SHUTDOWN", "NOW", "FORCE", "ABORT"),
        cmd("SHUTDOWN", "SAVE", "NOW", "FORCE", "ABORT", "extra"),
    ]))

    cases.append(C("hotkeys", "hotkeys|start", [
        cmd("HOTKEYS", "GET", cmp=shape("hotkey stats depend on time and sampling")),
        cmd("HOTKEYS", "STOP", cmp=shape("hotkey stop reply depends on tracking state")),
        cmd("HOTKEYS", "RESET", cmp=shape("hotkey reset depends on tracking state")),
        cmd("HOTKEYS", "START", "METRICS", "1", "CPU"),
        cmd("HOTKEYS", "GET", cmp=shape("hotkey stats contain wall-clock times")),
        cmd("HOTKEYS", "START", "METRICS", "1", "CPU"),
        cmd("HOTKEYS", "STOP"),
        cmd("HOTKEYS", "GET", cmp=shape("hotkey stats contain wall-clock times")),
        cmd("HOTKEYS", "RESET"),
        cmd("HOTKEYS", "START", "METRICS", "1"),
        cmd("HOTKEYS", "START", "METRICS", "0", "CPU"),
        cmd("HOTKEYS", "START", "METRICS", "1", "BOGUS"),
        cmd("HOTKEYS", "START", "BOGUS"),
        cmd("HOTKEYS", "START", "METRICS", "1", "CPU", "COUNT", "2", "DURATION", "1", "SAMPLE", "2"),
        cmd("HOTKEYS", "STOP"),
        cmd("HOTKEYS", "RESET"),
        cmd("HOTKEYS", "HELP"),
        cmd("HOTKEYS", "BOGUS"),
        cmd("HOTKEYS"),
    ], cleanup=(("HOTKEYS", "STOP"), ("HOTKEYS", "RESET"))))

    return cases
