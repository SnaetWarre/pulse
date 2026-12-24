from harness import (make_case, cmd, send, read, sleep_ms, connect, close,
                     silent, unordered, near, shape, member_of)

FAMILY = "acl"


def C(cid, command, steps, **kw):
    return make_case(FAMILY, cid, command, steps, **kw)


def build():
    cases = []

    cases.append(C("whoami-list-getuser", "acl|whoami", [
        cmd("ACL", "WHOAMI"),
        cmd("ACL", "LIST"),
        cmd("ACL", "USERS", cmp=unordered("ACL USERS order is unspecified")),
        cmd("ACL", "GETUSER", "default"),
        cmd("ACL", "GETUSER", "missing"),
        cmd("ACL", "CAT", cmp=unordered("ACL CAT order is unspecified")),
        cmd("ACL", "CAT", "string", cmp=unordered("ACL CAT order is unspecified")),
        cmd("ACL", "CAT", "read", cmp=unordered("ACL CAT order is unspecified")),
        cmd("ACL", "CAT", "nosuchcategory"),
        cmd("ACL", "HELP"),
        cmd("ACL", "BOGUS"),
        cmd("ACL"),
        cmd("ACL", "WHOAMI", "extra"),
        cmd("ACL", "GETUSER"),
    ]))

    cases.append(C("setuser-rules-auth", "acl|setuser", [
        cmd("ACL", "SETUSER", "aclu", "on", ">pass", "~allowed:*", "+get", "+set", "+ping"),
        cmd("ACL", "GETUSER", "aclu"),
        cmd("ACL", "USERS", cmp=unordered("ACL USERS order is unspecified")),
        cmd("ACL", "DRYRUN", "aclu", "GET", "allowed:1"),
        cmd("ACL", "DRYRUN", "aclu", "SET", "allowed:1", "v"),
        cmd("ACL", "DRYRUN", "aclu", "GET", "forbidden"),
        cmd("ACL", "DRYRUN", "aclu", "DEL", "allowed:1"),
        cmd("AUTH", "aclu", "wrong"),
        cmd("AUTH", "aclu", "pass"),
        cmd("ACL", "WHOAMI"),
        cmd("SET", "allowed:1", "v"),
        cmd("GET", "allowed:1"),
        cmd("GET", "forbidden"),
        cmd("SET", "forbidden", "v"),
        cmd("PING"),
        cmd("ACL", "LIST", cmp=unordered("ACL LIST order is unspecified")),
        cmd("ACL", "SETUSER", "aclu", "off"),
        cmd("AUTH", "aclu", "pass"),
        cmd("ACL", "SETUSER", "aclu", "reset"),
        cmd("ACL", "GETUSER", "aclu"),
        cmd("ACL", "SETUSER", "aclu", "on", "nopass", "~*", "+@all"),
        cmd("AUTH", "aclu", "anything"),
        cmd("ACL", "WHOAMI"),
        cmd("ACL", "DELUSER", "aclu"),
        cmd("ACL", "DELUSER", "aclu"),
        cmd("ACL", "USERS", cmp=unordered("ACL USERS order is unspecified")),
    ], cleanup=(("ACL", "DELUSER", "aclu"),)))

    cases.append(C("setuser-errors", "acl|setuser", [
        cmd("ACL", "SETUSER"),
        cmd("ACL", "SETUSER", "badu", "bogusrule"),
        cmd("ACL", "SETUSER", "badu", "+nosuchcommand"),
        cmd("ACL", "SETUSER", "badu", "&ch:*", "+@all", "~*"),
        cmd("ACL", "GETUSER", "badu"),
        cmd("ACL", "DELUSER", "badu"),
        cmd("ACL", "DELUSER", "default"),
        cmd("ACL", "SETUSER", "x", "on", "off"),
        cmd("ACL", "SETUSER", "x", "~key:*", "~other:*"),
        cmd("ACL", "DELUSER", "x"),
        cmd("ACL", "DRYRUN", "missing", "GET", "k"),
        cmd("ACL", "DRYRUN", "default", "GET"),
        cmd("ACL", "DRYRUN", "default", "NOSUCH", "k"),
        cmd("ACL", "DRYRUN", "default"),
    ], cleanup=(("ACL", "DELUSER", "badu", "x"),)))

    cases.append(C("genpass-log", "acl|genpass", [
        cmd("ACL", "GENPASS", cmp=shape("ACL GENPASS returns a random password")),
        cmd("ACL", "GENPASS", "32", cmp=shape("ACL GENPASS bits returns a random password")),
        cmd("ACL", "GENPASS", "1", cmp=shape("ACL GENPASS small bits returns random hex")),
        cmd("ACL", "GENPASS", "0"),
        cmd("ACL", "GENPASS", "-1"),
        cmd("ACL", "GENPASS", "abc"),
        cmd("ACL", "GENPASS", "999999"),
        cmd("ACL", "LOG", "RESET"),
        cmd("ACL", "LOG", cmp=shape("ACL LOG entries contain time and ids")),
        cmd("ACL", "LOG", "1", cmp=shape("ACL LOG entries contain time and ids")),
        cmd("ACL", "LOG", "0", cmp=shape("ACL LOG entries contain time and ids")),
        cmd("ACL", "LOG", "-1"),
        cmd("ACL", "LOG", "abc"),
        cmd("ACL", "LOG", "BOGUS"),
        cmd("ACL", "SAVE"),
        cmd("ACL", "LOAD"),
    ]))

    cases.append(C("auth-errors", "auth", [
        cmd("AUTH", "onlypass"),
        cmd("AUTH", "default", "password"),
        cmd("AUTH"),
        cmd("AUTH", "a", "b", "c"),
        cmd("ACL", "WHOAMI"),
        cmd("RESET"),
        cmd("ACL", "WHOAMI"),
    ]))

    return cases
