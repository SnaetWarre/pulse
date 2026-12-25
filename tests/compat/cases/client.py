from harness import (make_case, cmd, send, read, sleep_ms, connect, close,
                     silent, unordered, near, shape, member_of)

FAMILY = "client"


def C(cid, command, steps, **kw):
    return make_case(FAMILY, cid, command, steps, **kw)


def build():
    cases = []

    cases.append(C("ping-echo", "ping", [
        cmd("PING"),
        cmd("PING", "hello"),
        cmd("PING", ""),
        cmd("PING", b"\x00\xff"),
        cmd("ECHO", "hello"),
        cmd("ECHO", ""),
        cmd("ECHO", b"\x00\xff\r\n"),
        cmd("PING", "a", "b"),
        cmd("ECHO"),
        cmd("ECHO", "a", "b"),
        cmd("PING", "a", "b", "c"),
    ]))

    cases.append(C("hello", "hello", [
        cmd("HELLO", cmp=shape("HELLO reply includes server-assigned client id")),
        cmd("HELLO", "2", cmp=shape("HELLO 2 reply includes server-assigned client id")),
        cmd("HELLO", "3", cmp=shape("HELLO 3 reply includes server-assigned client id")),
        cmd("HELLO", "3", "SETNAME", "hname", cmp=shape(
            "HELLO with SETNAME reply still includes dynamic server fields")),
        cmd("CLIENT", "GETNAME"),
        cmd("HELLO", "2", cmp=shape("HELLO 2 reply includes server-assigned client id")),
        cmd("PING"),
        cmd("HELLO", "1"),
        cmd("HELLO", "4"),
        cmd("HELLO", "abc"),
        cmd("HELLO", "3", "BOGUS", "x"),
        cmd("HELLO", "3", "AUTH", "default", "wrong", cmp=shape("client id")),
        cmd("HELLO", cmp=shape("client id")),
    ]))

    cases.append(C("client-identity", "client|setname", [
        cmd("CLIENT", "GETNAME"),
        cmd("CLIENT", "ID", cmp=shape("CLIENT ID is server-assigned")),
        cmd("CLIENT", "SETNAME", "myname"),
        cmd("CLIENT", "GETNAME"),
        cmd("CLIENT", "SETNAME", ""),
        cmd("CLIENT", "GETNAME"),
        cmd("CLIENT", "SETNAME", "with space"),
        cmd("CLIENT", "SETNAME", "with\nnewline"),
        cmd("CLIENT", "SETNAME", b"\x00\xff"),
        cmd("CLIENT", "SETNAME"),
        cmd("CLIENT", "SETINFO", "LIB-NAME", "mylib"),
        cmd("CLIENT", "SETINFO", "LIB-VER", "1.2.3"),
        cmd("CLIENT", "SETINFO", "BOGUS", "x"),
        cmd("CLIENT", "SETINFO", "LIB-NAME"),
        cmd("CLIENT", "INFO", cmp=shape(
            "CLIENT INFO contains dynamic id, address, age and name")),
        cmd("CLIENT", "LIST", cmp=shape(
            "CLIENT LIST contains dynamic id, address and age fields")),
        cmd("CLIENT", "LIST", "TYPE", "normal", cmp=shape(
            "CLIENT LIST contains dynamic id, address and age fields")),
        cmd("CLIENT", "LIST", "ID", "1", cmp=shape(
            "CLIENT LIST result depends on live client ids")),
        cmd("CLIENT", "LIST", "TYPE", "bogus"),
        cmd("CLIENT", "LIST", "BOGUS", "x"),
        cmd("CLIENT", "GETNAME", "extra"),
        cmd("CLIENT", "ID", "extra"),
        cmd("CLIENT", "INFO", "extra"),
    ]))

    cases.append(C("client-options", "client|no-evict", [
        cmd("CLIENT", "NO-EVICT", "ON"),
        cmd("CLIENT", "NO-EVICT", "OFF"),
        cmd("CLIENT", "NO-EVICT", "BOGUS"),
        cmd("CLIENT", "NO-EVICT"),
        cmd("CLIENT", "NO-TOUCH", "ON"),
        cmd("CLIENT", "NO-TOUCH", "OFF"),
        cmd("CLIENT", "NO-TOUCH", "BOGUS"),
        cmd("CLIENT", "NO-TOUCH"),
        cmd("CLIENT", "REPLY", "ON"),
        send("CLIENT", "REPLY", "SKIP"),
        send("PING"),
        cmd("ECHO", "after-skip"),
        send("CLIENT", "REPLY", "OFF"),
        send("PING"),
        send("ECHO", "suppressed"),
        send("CLIENT", "REPLY", "ON"),
        read(),
        cmd("ECHO", "after-off"),
        cmd("CLIENT", "REPLY", "BOGUS"),
        cmd("CLIENT", "REPLY"),
        cmd("CLIENT", "PAUSE", "10"),
        sleep_ms(30),
        cmd("PING"),
        cmd("CLIENT", "PAUSE", "10", "WRITE"),
        sleep_ms(30),
        cmd("CLIENT", "PAUSE", "10", "ALL"),
        sleep_ms(30),
        cmd("CLIENT", "PAUSE", "10", "BOGUS"),
        cmd("CLIENT", "PAUSE", "abc"),
        cmd("CLIENT", "PAUSE"),
        cmd("CLIENT", "UNPAUSE"),
        cmd("CLIENT", "UNPAUSE", "extra"),
    ]))

    cases.append(C("client-tracking", "client|tracking", [
        cmd("CLIENT", "TRACKING", "OFF"),
        cmd("CLIENT", "TRACKING", "ON"),
        cmd("CLIENT", "TRACKINGINFO", cmp=shape(
            "CLIENT TRACKINGINFO contains dynamic server/redirection fields")),
        cmd("CLIENT", "GETREDIR"),
        cmd("CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "a", "PREFIX", "b"),
        cmd("CLIENT", "TRACKINGINFO", cmp=shape(
            "CLIENT TRACKINGINFO contains dynamic server/redirection fields")),
        cmd("CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "a", "PREFIX", "a"),
        cmd("CLIENT", "TRACKING", "ON", "BCAST", "OPTIN"),
        cmd("CLIENT", "TRACKING", "OFF"),
        cmd("CLIENT", "CACHING", "YES"),
        cmd("CLIENT", "TRACKING", "ON", "OPTIN"),
        cmd("CLIENT", "CACHING", "YES"),
        cmd("CLIENT", "CACHING", "NO"),
        cmd("CLIENT", "TRACKING", "ON", "OPTOUT"),
        cmd("CLIENT", "TRACKING", "ON", "NOLOOP"),
        cmd("CLIENT", "TRACKING", "BOGUS"),
        cmd("CLIENT", "TRACKING", "ON", "PREFIX"),
        cmd("CLIENT", "TRACKING", "OFF", "ON"),
        cmd("CLIENT", "TRACKING"),
    ]))

    cases.append(C("client-kill-unblock", "client|kill", [
        cmd("CLIENT", "KILL", "ID", "999999"),
        cmd("CLIENT", "KILL", "TYPE", "master"),
        cmd("CLIENT", "KILL", "TYPE", "replica"),
        cmd("CLIENT", "KILL", "TYPE", "pubsub"),
        cmd("CLIENT", "KILL", "USER", "nosuchuser"),
        cmd("CLIENT", "KILL", "LADDR", "127.0.0.1:1"),
        cmd("CLIENT", "KILL", "MAXAGE", "100000"),
        cmd("CLIENT", "KILL", "not-an-addr"),
        cmd("CLIENT", "KILL", "ID", "abc"),
        cmd("CLIENT", "KILL", "BOGUS", "x"),
        cmd("CLIENT", "KILL"),
        cmd("CLIENT", "UNBLOCK", "999999"),
        cmd("CLIENT", "UNBLOCK", "999999", "TIMEOUT"),
        cmd("CLIENT", "UNBLOCK", "999999", "ERROR"),
        cmd("CLIENT", "UNBLOCK", "999999", "BOGUS"),
        cmd("CLIENT", "UNBLOCK", "abc"),
        cmd("CLIENT", "UNBLOCK"),
        cmd("CLIENT", "HELP"),
        cmd("CLIENT", "BOGUS"),
        cmd("CLIENT"),
    ]))

    cases.append(C("select-reset", "select", [
        cmd("SET", "k", "db0"),
        cmd("SELECT", "1"),
        cmd("GET", "k"),
        cmd("SET", "k", "db1"),
        cmd("GET", "k"),
        cmd("SELECT", "0"),
        cmd("GET", "k"),
        cmd("SELECT", "15"),
        cmd("SELECT", "16"),
        cmd("SELECT", "-1"),
        cmd("SELECT", "abc"),
        cmd("SELECT"),
        cmd("SELECT", "0"),
        cmd("CLIENT", "SETNAME", "before-reset"),
        cmd("SELECT", "1"),
        cmd("RESET"),
        cmd("CLIENT", "GETNAME"),
        cmd("SELECT", "0"),
        cmd("GET", "k"),
        cmd("RESET", "extra"),
        cmd("RESET"),
    ], cleanup=(("SELECT", "1"), ("FLUSHDB",))))

    cases.append(C("reset-himport-fieldsets", "reset", [
        cmd("HIMPORT", "PREPARE", "f", "a", "b"),
        cmd("RESET"),
        cmd("HIMPORT", "SET", "h", "f", "1", "2"),
        cmd("HIMPORT", "DISCARDALL"),
        cmd("EXISTS", "h"),
    ]))

    cases.append(C("subcommand-as-one-word", "client", [
        cmd("CLIENT|ID", "id"),
        cmd("SET", "k", "v"),
        cmd("CONFIG|GET", "get", "maxmemory"),
        cmd("CONFIG|SET", "set", "maxmemory", "0"),
        cmd("OBJECT|ENCODING", "encoding", "k"),
        cmd("COMMAND", "GETKEYS", "OBJECT|ENCODING", "encoding", "k"),
        cmd("COMMAND", "INFO", "config|set", "config|nosuch", "get|x", "|get"),
        cmd("COMMAND", "DOCS", "config|set"),
        cmd("MULTI"),
        cmd("CLIENT|ID", "id"),
        cmd("EXEC"),
    ]))

    return cases
