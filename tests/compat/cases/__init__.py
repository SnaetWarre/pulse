import importlib

FAMILY_MODULES = ['strings', 'keys', 'lists', 'hashes', 'sets', 'zsets', 'geo', 'streams', 'bitmaps', 'hyperloglog', 'array', 'pubsub', 'transactions', 'blocking', 'scripting', 'acl', 'client', 'config', 'command', 'server', 'persistence', 'replication', 'cluster', 'module']

def load_hand_cases():
    out = []
    for name in FAMILY_MODULES:
        mod = importlib.import_module("cases." + name)
        out.extend(mod.build())
    return out
