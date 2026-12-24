from harness import (make_case, cmd, send, read, sleep_ms, connect, close,
                     silent, unordered, near, shape, member_of)

FAMILY = "geo"


def C(cid, command, steps, **kw):
    return make_case(FAMILY, cid, command, steps, **kw)


def build():
    cases = []

    cases.append(C("geoadd", "geoadd", [
        cmd("GEOADD", "Sicily", "13.361389", "38.115556", "Palermo"),
        cmd("GEOADD", "Sicily", "15.087269", "37.502669", "Catania"),
        cmd("GEOADD", "Sicily", "13.583333", "37.316667", "Agrigento"),
        cmd("GEOADD", "Sicily", "NX", "13.361389", "38.115556", "Palermo"),
        cmd("GEOADD", "Sicily", "XX", "13.5", "38.0", "Palermo"),
        cmd("GEOPOS", "Sicily", "Palermo"),
        cmd("GEOADD", "Sicily", "XX", "13.5", "38.0", "Missing"),
        cmd("GEOADD", "Sicily", "CH", "13.5", "38.0", "Palermo"),
        cmd("GEOPOS", "Sicily", "Palermo"),
        cmd("GEOADD", "Sicily", "NX", "XX", "1", "1", "x"),
        cmd("GEOADD", "Sicily", "180.1", "0", "badlon"),
        cmd("GEOADD", "Sicily", "-180.1", "0", "badlon"),
        cmd("GEOADD", "Sicily", "0", "85.051129", "oklat"),
        cmd("GEOADD", "Sicily", "0", "-85.051129", "oklat2"),
        cmd("GEOADD", "Sicily", "0", "90", "badlat"),
        cmd("GEOADD", "Sicily", "nan", "0", "nanlon"),
        cmd("GEOADD", "Sicily", "0", "nan", "nanlat"),
        cmd("GEOADD", "Sicily", "abc", "0", "x"),
        cmd("GEOADD", "Sicily", "1", "2"),
        cmd("GEOADD"),
        cmd("SET", "str", "v"),
        cmd("GEOADD", "str", "1", "1", "m"),
        cmd("ZCARD", "Sicily"),
    ]))

    geo_setup = [
        cmd("GEOADD", "Sicily", "13.361389", "38.115556", "Palermo",
            "15.087269", "37.502669", "Catania"),
    ]

    cases.append(C("geodist-geohash-geopos", "geodist", geo_setup + [
        cmd("GEODIST", "Sicily", "Palermo", "Catania"),
        cmd("GEODIST", "Sicily", "Palermo", "Catania", "m"),
        cmd("GEODIST", "Sicily", "Palermo", "Catania", "km"),
        cmd("GEODIST", "Sicily", "Palermo", "Catania", "mi"),
        cmd("GEODIST", "Sicily", "Palermo", "Catania", "ft"),
        cmd("GEODIST", "Sicily", "Palermo", "Catania", "KM"),
        cmd("GEODIST", "Sicily", "Palermo", "Missing"),
        cmd("GEODIST", "Sicily", "Missing", "Palermo"),
        cmd("GEODIST", "missing", "a", "b"),
        cmd("GEODIST", "Sicily", "Palermo", "Catania", "bogus"),
        cmd("GEODIST", "Sicily", "Palermo"),
        cmd("GEOHASH", "Sicily", "Palermo", "Catania", "Missing"),
        cmd("GEOHASH", "missing", "a"),
        cmd("GEOHASH"),
        cmd("GEOPOS", "Sicily", "Palermo", "Catania", "Missing"),
        cmd("GEOPOS", "missing", "a"),
        cmd("GEOPOS"),
        cmd("GEOPOS", "Sicily"),
        cmd("SET", "str", "v"),
        cmd("GEODIST", "str", "a", "b"),
        cmd("GEOHASH", "str", "a"),
        cmd("GEOPOS", "str", "a"),
    ]))

    cases.append(C("georadius", "georadius", geo_setup + [
        cmd("GEORADIUS", "Sicily", "15", "37", "200", "km"),
        cmd("GEORADIUS", "Sicily", "15", "37", "200", "km", "WITHDIST"),
        cmd("GEORADIUS", "Sicily", "15", "37", "200", "km", "WITHCOORD"),
        cmd("GEORADIUS", "Sicily", "15", "37", "200", "km", "WITHHASH"),
        cmd("GEORADIUS", "Sicily", "15", "37", "200", "km", "WITHDIST", "WITHCOORD", "WITHHASH"),
        cmd("GEORADIUS", "Sicily", "15", "37", "200", "km", "COUNT", "1"),
        cmd("GEORADIUS", "Sicily", "15", "37", "200", "km", "COUNT", "1", "ANY"),
        cmd("GEORADIUS", "Sicily", "15", "37", "200", "km", "ASC", "COUNT", "2"),
        cmd("GEORADIUS", "Sicily", "15", "37", "200", "km", "DESC", "COUNT", "2"),
        cmd("GEORADIUS", "Sicily", "15", "37", "1", "km"),
        cmd("GEORADIUS", "Sicily", "15", "37", "200", "bogus"),
        cmd("GEORADIUS", "missing", "15", "37", "200", "km"),
        cmd("GEORADIUS", "Sicily", "abc", "37", "200", "km"),
        cmd("GEORADIUS", "Sicily", "15", "37", "200", "km", "COUNT", "0"),
        cmd("GEORADIUS", "Sicily", "15", "37", "200", "km", "BOGUS"),
        cmd("GEORADIUS", "Sicily", "15", "37", "200", "km", "STORE", "dst"),
        cmd("ZRANGE", "dst", "0", "-1", "WITHSCORES"),
        cmd("GEORADIUS", "Sicily", "15", "37", "200", "km", "STOREDIST", "dst2"),
        cmd("ZRANGE", "dst2", "0", "-1", "WITHSCORES"),
        cmd("GEORADIUS_RO", "Sicily", "15", "37", "200", "km"),
        cmd("GEORADIUS_RO", "Sicily", "15", "37", "200", "km", "WITHDIST"),
        cmd("GEORADIUS_RO", "Sicily", "15", "37", "200", "km", "STORE", "dst3"),
        cmd("EXISTS", "dst3"),
        cmd("GEORADIUS_RO", "miss", "15", "37", "200", "km"),
        cmd("GEORADIUS"),
    ]))

    cases.append(C("georadiusbymember", "georadiusbymember", geo_setup + [
        cmd("GEORADIUSBYMEMBER", "Sicily", "Palermo", "200", "km"),
        cmd("GEORADIUSBYMEMBER", "Sicily", "Palermo", "200", "km", "WITHDIST"),
        cmd("GEORADIUSBYMEMBER", "Sicily", "Palermo", "200", "km", "WITHCOORD"),
        cmd("GEORADIUSBYMEMBER", "Sicily", "Palermo", "200", "km", "WITHHASH"),
        cmd("GEORADIUSBYMEMBER", "Sicily", "Palermo", "200", "km", "COUNT", "1"),
        cmd("GEORADIUSBYMEMBER", "Sicily", "Palermo", "200", "km", "ASC", "COUNT", "2"),
        cmd("GEORADIUSBYMEMBER", "Sicily", "Palermo", "200", "km", "DESC"),
        cmd("GEORADIUSBYMEMBER", "Sicily", "Missing", "200", "km"),
        cmd("GEORADIUSBYMEMBER", "missing", "Palermo", "200", "km"),
        cmd("GEORADIUSBYMEMBER", "Sicily", "Palermo", "200", "km", "STORE", "dst"),
        cmd("ZRANGE", "dst", "0", "-1", "WITHSCORES"),
        cmd("GEORADIUSBYMEMBER_RO", "Sicily", "Palermo", "200", "km"),
        cmd("GEORADIUSBYMEMBER_RO", "Sicily", "Palermo", "200", "km", "WITHDIST"),
        cmd("GEORADIUSBYMEMBER_RO", "Sicily", "Palermo", "200", "km", "STORE", "dst4"),
        cmd("EXISTS", "dst4"),
        cmd("GEORADIUSBYMEMBER"),
    ]))

    cases.append(C("geosearch", "geosearch", geo_setup + [
        cmd("GEOSEARCH", "Sicily", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "ASC"),
        cmd("GEOSEARCH", "Sicily", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "DESC"),
        cmd("GEOSEARCH", "Sicily", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "WITHDIST", "WITHCOORD", "WITHHASH"),
        cmd("GEOSEARCH", "Sicily", "FROMLONLAT", "15", "37", "BYBOX", "400", "400", "km", "ASC"),
        cmd("GEOSEARCH", "Sicily", "FROMMEMBER", "Palermo", "BYRADIUS", "200", "km"),
        cmd("GEOSEARCH", "Sicily", "FROMMEMBER", "Palermo", "BYBOX", "400", "400", "km"),
        cmd("GEOSEARCH", "Sicily", "FROMMEMBER", "Palermo", "BYRADIUS", "200", "km", "COUNT", "1"),
        cmd("GEOSEARCH", "Sicily", "FROMMEMBER", "Palermo", "BYRADIUS", "200", "km", "COUNT", "1", "ANY"),
        cmd("GEOSEARCH", "Sicily", "FROMMEMBER", "Missing", "BYRADIUS", "200", "km"),
        cmd("GEOSEARCH", "missing", "FROMMEMBER", "Palermo", "BYRADIUS", "200", "km"),
        cmd("GEOSEARCH", "Sicily", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "STORE", "x"),
        cmd("GEOSEARCH", "Sicily", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "BOGUS"),
        cmd("GEOSEARCH", "Sicily", "FROMLONLAT", "15", "37", "BYRADIUS", "200"),
        cmd("GEOSEARCH", "Sicily", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "COUNT", "0"),
        cmd("GEOSEARCH", "Sicily", "BYRADIUS", "200", "km"),
        cmd("GEOSEARCH", "Sicily", "FROMLONLAT", "15", "37", "BYRADIUS", "abc", "km"),
        cmd("GEOSEARCH"),
    ]))

    cases.append(C("geosearchstore", "geosearchstore", geo_setup + [
        cmd("GEOSEARCHSTORE", "dst", "Sicily", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "ASC"),
        cmd("ZRANGE", "dst", "0", "-1", "WITHSCORES"),
        cmd("GEOSEARCHSTORE", "dst", "Sicily", "FROMMEMBER", "Palermo", "BYBOX", "400", "400", "km"),
        cmd("ZRANGE", "dst", "0", "-1", "WITHSCORES"),
        cmd("GEOSEARCHSTORE", "dst", "Sicily", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "STOREDIST"),
        cmd("ZRANGE", "dst", "0", "-1", "WITHSCORES"),
        cmd("GEOSEARCHSTORE", "dst", "Sicily", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "COUNT", "1", "ANY"),
        cmd("GEOSEARCHSTORE", "dst2", "missing", "FROMMEMBER", "x", "BYRADIUS", "1", "km"),
        cmd("EXISTS", "dst2"),
        cmd("GEOSEARCHSTORE", "dst", "Sicily", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "BOGUS"),
        cmd("GEOSEARCHSTORE", "dst", "Sicily"),
        cmd("GEOSEARCHSTORE"),
    ]))

    return cases
