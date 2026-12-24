from harness import (make_case, cmd, send, read, sleep_ms, connect, close,
                     silent, unordered, near, shape, member_of)

FAMILY = "pubsub"


def C(cid, command, steps, **kw):
    return make_case(FAMILY, cid, command, steps, **kw)


def build():
    cases = []

    cases.append(C("subscribe-publish", "subscribe", [
        cmd("PUBLISH", "ch1", "nobody"),
        connect("sub"),
        cmd("SUBSCRIBE", "ch1", conn="sub"),
        cmd("PUBLISH", "ch1", "hello"),
        read("sub"),
        cmd("PUBLISH", "ch1", "again"),
        read("sub"),
        cmd("SUBSCRIBE", "ch2", conn="sub"),
        cmd("PUBLISH", "ch2", b"\x00\xff"),
        read("sub"),
        cmd("PUBLISH", "ch3", "none"),
        cmd("UNSUBSCRIBE", "ch1", conn="sub"),
        cmd("PUBLISH", "ch1", "gone"),
        cmd("PUBLISH", "ch2", "still"),
        read("sub"),
        cmd("UNSUBSCRIBE", conn="sub"),
        cmd("PUBLISH", "ch2", "nowgone"),
        close("sub"),
    ]))

    cases.append(C("subscribe-multi", "subscribe", [
        connect("sub"),
        send("SUBSCRIBE", "a", "b", "c", conn="sub"),
        read("sub"),
        read("sub"),
        read("sub"),
        cmd("PUBLISH", "b", "hello"),
        read("sub"),
        cmd("UNSUBSCRIBE", "b", conn="sub"),
        cmd("PUBLISH", "a", "x"),
        read("sub"),
        cmd("PUBLISH", "a", "y"),
        read("sub"),
        close("sub"),
    ]))

    cases.append(C("psubscribe", "psubscribe", [
        connect("sub"),
        cmd("PSUBSCRIBE", "news.*", conn="sub"),
        cmd("PUBLISH", "news.tech", "ai"),
        read("sub"),
        cmd("PUBLISH", "sports.today", "goal"),
        cmd("PUBLISH", "news.sports", "score"),
        read("sub"),
        cmd("PSUBSCRIBE", "other.*", conn="sub"),
        cmd("PUBSUB", "NUMPAT"),
        cmd("PUBSUB", "CHANNELS"),
        cmd("PUBLISH", "other.one", "1"),
        read("sub"),
        cmd("PUNSUBSCRIBE", "news.*", conn="sub"),
        cmd("PUBLISH", "news.tech", "gone"),
        cmd("PUNSUBSCRIBE", conn="sub"),
        close("sub"),
    ]))

    cases.append(C("sharded-pubsub", "ssubscribe", [
        cmd("SPUBLISH", "shard", "nobody"),
        connect("sub"),
        cmd("SSUBSCRIBE", "shard", conn="sub"),
        cmd("SPUBLISH", "shard", "msg1"),
        read("sub"),
        cmd("PUBLISH", "shard", "normal"),
        cmd("SPUBLISH", "other", "none"),
        cmd("PUBSUB", "SHARDCHANNELS"),
        cmd("PUBSUB", "SHARDNUMSUB", "shard", "other"),
        cmd("SUNSUBSCRIBE", "shard", conn="sub"),
        cmd("SPUBLISH", "shard", "gone"),
        close("sub"),
        cmd("PUBSUB", "SHARDNUMSUB"),
        cmd("PUBSUB", "SHARDCHANNELS", "sh*"),
    ]))

    cases.append(C("pubsub-introspection", "pubsub|channels", [
        connect("sub"),
        cmd("PUBSUB", "CHANNELS"),
        cmd("SUBSCRIBE", "alpha", conn="sub"),
        cmd("SUBSCRIBE", "beta", conn="sub"),
        cmd("PUBSUB", "CHANNELS",
            cmp=unordered("PUBSUB CHANNELS order is unspecified")),
        cmd("PUBSUB", "CHANNELS", "a*"),
        cmd("PUBSUB", "CHANNELS", "nomatch"),
        cmd("PUBSUB", "NUMSUB", "alpha", "beta", "missing"),
        cmd("PUBSUB", "NUMSUB"),
        cmd("PUBSUB", "NUMPAT"),
        connect("psub"),
        cmd("PSUBSCRIBE", "ch.*", conn="psub"),
        cmd("PUBSUB", "NUMPAT"),
        cmd("PUBSUB", "HELP"),
        cmd("PUBSUB", "BOGUS"),
        cmd("PUBSUB"),
        close("sub"),
        close("psub"),
    ]))

    cases.append(C("keyspace-events", "subscribe", [
        cmd("CONFIG", "SET", "notify-keyspace-events", "KEA"),
        connect("ks"),
        connect("ke"),
        cmd("SUBSCRIBE", "__keyspace@0__:ev", conn="ks"),
        cmd("SUBSCRIBE", "__keyevent@0__:set", conn="ke"),
        cmd("SET", "ev", "v"),
        read("ks"),
        read("ke"),
        close("ks"),
        close("ke"),
        connect("ked"),
        cmd("SUBSCRIBE", "__keyevent@0__:del", conn="ked"),
        cmd("DEL", "ev"),
        read("ked"),
        close("ked"),
        cmd("SET", "ev2", "v"),
        connect("kexp"),
        cmd("SUBSCRIBE", "__keyevent@0__:expire", conn="kexp"),
        cmd("EXPIRE", "ev2", "100000"),
        read("kexp", cmp=shape(
            "expire keyspace event payload can vary in event class wording")),
        close("kexp"),
        cmd("CONFIG", "SET", "notify-keyspace-events", "K$"),
        connect("ks2"),
        cmd("SUBSCRIBE", "__keyspace@0__:ev3", conn="ks2"),
        cmd("SET", "ev3", "v"),
        read("ks2"),
        close("ks2"),
        cmd("CONFIG", "SET", "notify-keyspace-events", ""),
    ], cleanup=(("CONFIG", "SET", "notify-keyspace-events", ""),)))

    cases.append(C("pubsub-errors", "publish", [
        cmd("PUBLISH"),
        cmd("PUBLISH", "ch"),
        cmd("PUBLISH", "ch", "msg", "extra"),
        cmd("SPUBLISH"),
        cmd("SPUBLISH", "ch"),
        cmd("SUBSCRIBE"),
        cmd("PSUBSCRIBE"),
        cmd("SSUBSCRIBE"),
        cmd("UNSUBSCRIBE", "ch"),
        connect("s"),
        cmd("SUBSCRIBE", "ch", conn="s"),
        cmd("PING", conn="s"),
        cmd("SUBSCRIBE", "ch2", conn="s"),
        cmd("PUBSUB", "NUMSUB", "ch"),
        close("s"),
    ]))

    return cases
