import hashlib

from harness import (make_case, cmd, send, read, sleep_ms, connect, close,
                     silent, unordered, near, shape, member_of)

FAMILY = "scripting"
SHA42 = hashlib.sha1(b"return 42").hexdigest()
SHAHELLO = hashlib.sha1(b"return 'hello'").hexdigest()

FUNC_LIB = """#!lua name=mylib
redis.register_function('myfunc', function(keys, args) return 'hello' end)
redis.register_function{function_name='myget', callback=function(keys, args) return redis.call('GET', keys[1]) end, flags={'no-writes'}}
redis.register_function('mywrite', function(keys, args) redis.call('SET', keys[1], args[1]); return redis.call('GET', keys[1]) end)
"""

FUNC_LIB2 = """#!lua name=otherlib
redis.register_function('otherfunc', function(keys, args) return 7 end)
"""


def C(cid, command, steps, **kw):
    return make_case(FAMILY, cid, command, steps, **kw)


def build():
    cases = []
    cleanup_sf = (("SCRIPT", "FLUSH"), ("FUNCTION", "FLUSH"))

    cases.append(C("eval-basic", "eval", [
        cmd("EVAL", "return 1", "0"),
        cmd("EVAL", "return nil", "0"),
        cmd("EVAL", "return true", "0"),
        cmd("EVAL", "return false", "0"),
        cmd("EVAL", "return 'hello'", "0"),
        cmd("EVAL", "return 1.5", "0"),
        cmd("EVAL", "return {1, 2, 3}", "0"),
        cmd("EVAL", "return {ok='OK'}", "0"),
        cmd("EVAL", "return {err='ERR custom'}", "0"),
        cmd("EVAL", "return redis.status_reply('PONG')", "0"),
        cmd("EVAL", "return redis.error_reply('ERR custom error')", "0"),
        cmd("EVAL", "return {KEYS[1], KEYS[2], ARGV[1], ARGV[2]}", "2", "k1", "k2", "a1", "a2"),
        cmd("EVAL", "return redis.call('SET', KEYS[1], ARGV[1])", "1", "k", "v"),
        cmd("EVAL", "return redis.call('GET', KEYS[1])", "1", "k"),
        cmd("EVAL", "local x = redis.call('INCR', KEYS[1]); return x", "1", "n"),
        cmd("EVAL", "return redis.call('NOPE')", "0"),
        cmd("EVAL", "return redis.pcall('GET', 'a', 'b', 'c')", "0"),
        cmd("EVAL", "local t = {}; for i=1,5 do t[i] = i*2 end; return t", "0"),
        cmd("EVAL", "return 9223372036854775807", "0"),
        cmd("EVAL", "return -9223372036854775808", "0"),
        cmd("EVAL", "return 1e100", "0"),
        cmd("EVAL", "return 'a' .. 'b'", "0"),
        cmd("EVAL", "return nil, 2", "0"),
        cmd("EVAL", "return redis.call('HSET', KEYS[1], 'f', 'v')", "1", "h"),
        cmd("EVAL", "return redis.call('HGETALL', KEYS[1])", "1", "h"),
        cmd("EVAL", "redis.setresp(3); return redis.call('HGETALL', KEYS[1])", "1", "h"),
        cmd("EVAL", "redis.setresp(3); return {map={a='1', b='2'}}", "0"),
        cmd("EVAL", "redis.setresp(2); return {map={a='1'}}", "0"),
        cmd("EVAL", "return", "0"),
        cmd("EVAL", "this is not lua", "0"),
        cmd("EVAL", "return 1", "-1"),
        cmd("EVAL", "return 1", "abc"),
        cmd("EVAL", "return 1", "2", "onlyone"),
        cmd("EVAL", "return 1"),
        cmd("EVAL", "return os.execute('true')", "0"),
        cmd("EVAL", "return type(_G)", "0"),
    ], cleanup=cleanup_sf))

    cases.append(C("eval-ro", "eval_ro", [
        cmd("EVAL_RO", "return 1", "0"),
        cmd("EVAL_RO", "return redis.call('GET', KEYS[1])", "1", "k"),
        cmd("SET", "k", "v"),
        cmd("EVAL_RO", "return redis.call('GET', KEYS[1])", "1", "k"),
        cmd("EVAL_RO", "return redis.call('SET', KEYS[1], 'x')", "1", "k"),
        cmd("EVAL_RO", "return redis.call('DEL', KEYS[1])", "1", "k"),
        cmd("EVAL_RO", "return redis.call('INCR', 'n')", "0"),
        cmd("EVAL_RO", "return redis.call('PING')", "0"),
        cmd("EVAL_RO", "return redis.call('KEYS', '*')", "0"),
        cmd("EVAL_RO", "return 1", "-1"),
        cmd("EVAL_RO", "return 1"),
    ], cleanup=cleanup_sf))

    cases.append(C("script-cache-evalsha", "script", [
        cmd("SCRIPT", "FLUSH"),
        cmd("SCRIPT", "LOAD", "return 42"),
        cmd("SCRIPT", "LOAD", "return 'hello'"),
        cmd("SCRIPT", "LOAD", "this is not lua"),
        cmd("SCRIPT", "EXISTS", SHA42, SHAHELLO, "0" * 40),
        cmd("EVALSHA", SHA42, "0"),
        cmd("EVALSHA", SHAHELLO, "0"),
        cmd("EVALSHA", "0" * 40, "0"),
        cmd("EVALSHA_RO", SHA42, "0"),
        cmd("EVAL", "return server", "0"),
        cmd("SCRIPT", "FLUSH", "SYNC"),
        cmd("SCRIPT", "EXISTS", SHA42),
        cmd("SCRIPT", "LOAD", "return 42"),
        cmd("EVALSHA", SHA42, "0"),
        cmd("SCRIPT", "FLUSH", "ASYNC"),
        cmd("SCRIPT", "EXISTS", SHA42),
        cmd("SCRIPT", "FLUSH", "BOGUS"),
        cmd("SCRIPT", "DEBUG", "NO"),
        cmd("SCRIPT", "DEBUG", "YES"),
        cmd("SCRIPT", "DEBUG", "SYNC"),
        cmd("SCRIPT", "DEBUG", "BOGUS"),
        cmd("SCRIPT", "KILL"),
        cmd("SCRIPT", "HELP"),
        cmd("SCRIPT", "BOGUS"),
        cmd("SCRIPT"),
        cmd("EVALSHA", SHA42, "0"),
    ], cleanup=cleanup_sf))

    cases.append(C("function-load-call", "function|load", [
        cmd("FUNCTION", "FLUSH"),
        cmd("FUNCTION", "LOAD", FUNC_LIB),
        cmd("FUNCTION", "LOAD", FUNC_LIB),
        cmd("FUNCTION", "LOAD", "REPLACE", FUNC_LIB),
        cmd("FUNCTION", "LOAD", FUNC_LIB2),
        cmd("FUNCTION", "LIST", cmp=unordered(
            "FUNCTION LIST library and function order is unspecified",
            recursive=True)),
        cmd("FUNCTION", "LIST", "WITHCODE", cmp=unordered(
            "FUNCTION LIST library and function order is unspecified",
            recursive=True)),
        cmd("FUNCTION", "LIST", "LIBRARYNAME", "mylib", cmp=unordered(
            "FUNCTION LIST function order is unspecified", recursive=True)),
        cmd("FUNCTION", "LIST", "LIBRARYNAME", "nomatch"),
        cmd("FCALL", "myfunc", "0"),
        cmd("FCALL", "myfunc", "0", "arg"),
        cmd("FCALL", "otherfunc", "0"),
        cmd("SET", "k", "value"),
        cmd("FCALL", "myget", "1", "k"),
        cmd("FCALL_RO", "myget", "1", "k"),
        cmd("FCALL_RO", "myfunc", "0"),
        cmd("FCALL_RO", "mywrite", "1", "k"),
        cmd("FCALL", "mywrite", "1", "k", "new"),
        cmd("GET", "k"),
        cmd("FCALL", "missing", "0"),
        cmd("FCALL", "myfunc", "-1"),
        cmd("FCALL", "myfunc", "2", "k"),
        cmd("FCALL", "myfunc"),
        cmd("FUNCTION", "STATS"),
        cmd("FUNCTION", "DUMP", cmp=shape(
            "FUNCTION DUMP serializes libraries in an implementation-defined order")),
        cmd("FUNCTION", "KILL"),
        cmd("FUNCTION", "DELETE", "otherlib"),
        cmd("FUNCTION", "DELETE", "otherlib"),
        cmd("FUNCTION", "LIST", cmp=unordered(
            "FUNCTION LIST library and function order is unspecified",
            recursive=True)),
        cmd("FUNCTION", "FLUSH", "SYNC"),
        cmd("FUNCTION", "LIST", cmp=unordered(
            "FUNCTION LIST library and function order is unspecified",
            recursive=True)),
        cmd("FUNCTION", "FLUSH", "ASYNC"),
        cmd("FUNCTION", "FLUSH", "BOGUS"),
        cmd("FUNCTION", "HELP"),
        cmd("FUNCTION", "BOGUS"),
        cmd("FUNCTION"),
        cmd("FUNCTION", "LOAD", "not lua"),
        cmd("FUNCTION", "LOAD", "#!lua name=bad\n"),
        cmd("FUNCTION", "RESTORE", "not a payload"),
        cmd("FUNCTION", "RESTORE", "not a payload", "FLUSH"),
    ], cleanup=cleanup_sf))

    cases.append(C("function-dump-restore", "function|restore", [
        cmd("FUNCTION", "FLUSH"),
        cmd("FUNCTION", "LOAD", FUNC_LIB),
        cmd("FUNCTION", "DUMP", cmp=shape(
            "FUNCTION DUMP serializes libraries in an implementation-defined order/payload")),
        cmd("FUNCTION", "RESTORE", "not a payload"),
    ], cleanup=cleanup_sf))

    return cases
