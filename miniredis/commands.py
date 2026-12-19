"""Every command: its handler, arity and flags.

Arity follows Redis: a positive number is the exact argument count (including the command
name), a negative number is the minimum. Handlers return a Python value that resp.encode()
turns into the reply, or raise resp.Error.

Writes are appended to the AOF exactly as received, unless the handler sets ctx.propagate to
something else: relative expiries (EXPIRE 10) are logged as absolute deadlines (PEXPIREAT ...)
so replaying the log later can't extend a key's life, and random results (SPOP) are logged as
what actually happened (SREM).
"""
import fnmatch
import math
from collections import deque

from .resp import NIL_ARRAY, OK, PONG, Error, SimpleString, format_float
from .skiplist import SortedSet
from .store import type_name

WRONGTYPE = "WRONGTYPE Operation against a key holding the wrong kind of value"
COMMANDS = {}


class Ctx:
    def __init__(self, server, client):
        self.server, self.client = server, client
        self.store = server.store
        self.propagate = None


class Block:
    """Returned by BLPOP/BRPOP when there's nothing to pop yet: the server parks the client."""

    def __init__(self, keys, timeout, left):
        self.keys, self.timeout, self.left = keys, timeout, left


def command(name, arity, *flags):
    def register(fn):
        COMMANDS[name] = (fn, arity, set(flags))
        return fn
    return register


# ---- helpers ---------------------------------------------------------------------------------
def to_int(b):
    try:
        v = int(b)
    except ValueError:
        raise Error("ERR value is not an integer or out of range")
    if not -(2 ** 63) <= v < 2 ** 63:
        raise Error("ERR value is not an integer or out of range")
    return v


def to_float(b):
    try:
        v = float(b)
    except ValueError:
        raise Error("ERR value is not a valid float")
    if math.isnan(v):
        raise Error("ERR value is not a valid float")
    return v


def typed(ctx, key, kind, create=False):
    v = ctx.store.get(key)
    if v is None:
        if not create:
            return None
        v = {"list": deque, "hash": dict, "set": set, "zset": SortedSet}[kind]()
        ctx.store.set(key, v, keep_ttl=True)
        return v
    if type_name(v) != kind:
        raise Error(WRONGTYPE)
    return v


def string_of(ctx, key):
    v = ctx.store.get(key)
    if v is not None and not isinstance(v, bytes):
        raise Error(WRONGTYPE)
    return v


def drop_if_empty(ctx, key, v):
    if not v:
        ctx.store.delete(key)


def glob(pattern: bytes, name: bytes) -> bool:
    p = pattern.decode("latin-1").replace("[^", "[!")
    return fnmatch.fnmatchcase(name.decode("latin-1"), p)


def changed(ctx, key):
    ctx.store.changed(key)


# ---- connection & server -----------------------------------------------------------------------
@command("PING", -1, "pubsub", "fast")
def ping(ctx, a):
    return PONG if len(a) == 1 else a[1]


@command("ECHO", 2, "fast")
def echo(ctx, a):
    return a[1]


@command("SELECT", 2, "fast")
def select(ctx, a):
    if to_int(a[1]) != 0:
        raise Error("ERR DB index is out of range (MiniRedis has one database)")
    return OK


@command("HELLO", -1, "fast")
def hello(ctx, a):
    if len(a) > 1 and a[1] not in (b"2",):
        raise Error("NOPROTO unsupported protocol version")
    return [b"server", b"miniredis", b"version", b"7.0.0", b"proto", 2, b"id", ctx.client.id, b"mode", b"standalone",
            b"role", b"master", b"modules", []]


@command("CLIENT", -2, "fast")
def client(ctx, a):
    sub = a[1].upper()
    if sub == b"SETNAME" and len(a) == 3:
        ctx.client.name = a[2]
        return OK
    if sub == b"GETNAME":
        return ctx.client.name
    if sub == b"ID":
        return ctx.client.id
    if sub == b"LIST":
        return "".join(f"id={c.id} addr={c.addr} name={(c.name or b'').decode()}\n" for c in ctx.server.clients).encode()
    if sub in (b"SETINFO", b"NO-EVICT", b"NO-TOUCH", b"REPLY"):
        return OK
    raise Error(f"ERR unknown subcommand '{a[1].decode()}'")


@command("COMMAND", -1, "fast")
def command_cmd(ctx, a):
    if len(a) > 1 and a[1].upper() == b"COUNT":
        return len(COMMANDS)
    return []


@command("CONFIG", -2)
def config(ctx, a):
    sub = a[1].upper()
    if sub == b"GET" and len(a) >= 3:
        out = []
        for pat in a[2:]:
            for k, v in ctx.server.config().items():
                if glob(pat, k.encode()):
                    out += [k.encode(), str(v).encode()]
        return out
    if sub in (b"SET", b"RESETSTAT", b"REWRITE"):
        return OK
    raise Error(f"ERR unknown subcommand '{a[1].decode()}'")


@command("INFO", -1)
def info(ctx, a):
    return ctx.server.info().encode()


@command("DBSIZE", 1, "fast")
def dbsize(ctx, a):
    return len(ctx.store.keys())


@command("FLUSHDB", -1, "write")
def flushdb(ctx, a):
    ctx.store.flush()
    return OK


COMMANDS["FLUSHALL"] = COMMANDS["FLUSHDB"]


@command("TIME", 1, "fast")
def time_cmd(ctx, a):
    import time
    t = time.time()
    return [str(int(t)).encode(), str(int((t % 1) * 1e6)).encode()]


@command("SAVE", 1)
def save(ctx, a):
    ctx.server.save_snapshot()
    return OK


@command("BGSAVE", -1)
def bgsave(ctx, a):
    ctx.server.save_snapshot(background=True)
    return SimpleString("Background saving started")


@command("BGREWRITEAOF", 1)
def bgrewriteaof(ctx, a):
    if not ctx.server.aof:
        raise Error("ERR AOF is not enabled (start with --aof)")
    ctx.server.aof.rewrite(ctx.store)
    return SimpleString("Background append only file rewriting started")


@command("LASTSAVE", 1, "fast")
def lastsave(ctx, a):
    return int(ctx.server.last_save)


# ---- keys ------------------------------------------------------------------------------------
@command("DEL", -2, "write")
def delete(ctx, a):
    n = sum(ctx.store.delete(k) for k in a[1:])
    if not n:
        ctx.propagate = []
    return n


COMMANDS["UNLINK"] = COMMANDS["DEL"]


@command("EXISTS", -2, "fast")
def exists(ctx, a):
    return sum(ctx.store.exists(k) for k in a[1:])


@command("TYPE", 2, "fast")
def type_cmd(ctx, a):
    v = ctx.store.get(a[1], count_stats=False)
    return SimpleString(type_name(v) if v is not None else "none")


@command("KEYS", 2)
def keys(ctx, a):
    return [k for k in ctx.store.keys() if glob(a[1], k)]


@command("SCAN", -2)
def scan(ctx, a):
    cursor, count, pattern = to_int(a[1]), 10, None
    i = 2
    while i < len(a):
        opt = a[i].upper()
        if opt == b"COUNT" and i + 1 < len(a):
            count = max(1, to_int(a[i + 1]))
        elif opt == b"MATCH" and i + 1 < len(a):
            pattern = a[i + 1]
        else:
            raise Error("ERR syntax error")
        i += 2
    ks = sorted(ctx.store.keys())
    batch = ks[cursor:cursor + count]
    nxt = cursor + count if cursor + count < len(ks) else 0
    return [str(nxt).encode(), [k for k in batch if pattern is None or glob(pattern, k)]]


@command("RANDOMKEY", 1)
def randomkey(ctx, a):
    ks = ctx.store.keys()
    return ctx.store.rng.choice(ks) if ks else None


@command("RENAME", 3, "write")
def rename(ctx, a):
    v = ctx.store.get(a[1], count_stats=False)
    if v is None:
        raise Error("ERR no such key")
    deadline = ctx.store.expires.get(a[1])
    ctx.store.delete(a[1])
    ctx.store.set(a[2], v)
    if deadline is not None:
        ctx.store.expire_at(a[2], deadline)
    return OK


def _expire(ctx, key, deadline):
    ok = ctx.store.expire_at(key, deadline)
    ctx.propagate = [[b"PEXPIREAT", key, str(deadline).encode()]] if ok else []
    return int(ok)


@command("EXPIRE", 3, "write")
def expire(ctx, a):
    return _expire(ctx, a[1], ctx.store.now() + to_int(a[2]) * 1000)


@command("PEXPIRE", 3, "write")
def pexpire(ctx, a):
    return _expire(ctx, a[1], ctx.store.now() + to_int(a[2]))


@command("EXPIREAT", 3, "write")
def expireat(ctx, a):
    return _expire(ctx, a[1], to_int(a[2]) * 1000)


@command("PEXPIREAT", 3, "write")
def pexpireat(ctx, a):
    return _expire(ctx, a[1], to_int(a[2]))


@command("TTL", 2, "fast")
def ttl(ctx, a):
    t = ctx.store.ttl_ms(a[1])
    return t if t < 0 else (t + 999) // 1000


@command("PTTL", 2, "fast")
def pttl(ctx, a):
    return ctx.store.ttl_ms(a[1])


@command("PERSIST", 2, "write")
def persist(ctx, a):
    ok = ctx.store.exists(a[1]) and ctx.store.persist(a[1])
    if not ok:
        ctx.propagate = []
    return int(ok)


# ---- strings ---------------------------------------------------------------------------------
@command("GET", 2, "fast")
def get(ctx, a):
    return string_of(ctx, a[1])


@command("SET", -3, "write")
def set_cmd(ctx, a):
    key, val = a[1], a[2]
    nx = xx = keepttl = want_get = False
    deadline = None
    i = 3
    while i < len(a):
        opt = a[i].upper()
        if opt == b"NX":
            nx = True
        elif opt == b"XX":
            xx = True
        elif opt == b"GET":
            want_get = True
        elif opt == b"KEEPTTL":
            keepttl = True
        elif opt in (b"EX", b"PX", b"EXAT", b"PXAT") and i + 1 < len(a):
            n = to_int(a[i + 1])
            if n <= 0:
                raise Error("ERR invalid expire time in 'set' command")
            now = ctx.store.now()
            deadline = {b"EX": now + n * 1000, b"PX": now + n, b"EXAT": n * 1000, b"PXAT": n}[opt]
            i += 1
        else:
            raise Error("ERR syntax error")
        i += 1
    if (nx and xx) or (keepttl and deadline is not None):
        raise Error("ERR syntax error")
    old = string_of(ctx, key) if want_get else ctx.store.get(key, count_stats=False)
    if (nx and old is not None) or (xx and old is None):
        ctx.propagate = []
        return old if want_get else None
    ctx.store.set(key, val, keep_ttl=keepttl)
    prop = [[b"SET", key, val] + ([b"KEEPTTL"] if keepttl else [])]
    if deadline is not None:
        ctx.store.expire_at(key, deadline)
        prop.append([b"PEXPIREAT", key, str(deadline).encode()])
    ctx.propagate = prop
    return old if want_get else OK


@command("SETNX", 3, "write")
def setnx(ctx, a):
    if ctx.store.exists(a[1]):
        ctx.propagate = []
        return 0
    ctx.store.set(a[1], a[2])
    return 1


@command("SETEX", 4, "write")
def setex(ctx, a):
    return set_cmd(ctx, [b"SET", a[1], a[3], b"EX", a[2]])


@command("PSETEX", 4, "write")
def psetex(ctx, a):
    return set_cmd(ctx, [b"SET", a[1], a[3], b"PX", a[2]])


@command("GETSET", 3, "write")
def getset(ctx, a):
    old = string_of(ctx, a[1])
    ctx.store.set(a[1], a[2])
    return old


@command("GETDEL", 2, "write")
def getdel(ctx, a):
    old = string_of(ctx, a[1])
    if old is None:
        ctx.propagate = []
    else:
        ctx.store.delete(a[1])
    return old


@command("MGET", -2, "fast")
def mget(ctx, a):
    out = []
    for k in a[1:]:
        v = ctx.store.get(k)
        out.append(v if isinstance(v, bytes) else None)
    return out


@command("MSET", -3, "write")
def mset(ctx, a):
    if len(a) % 2 == 0:
        raise Error("ERR wrong number of arguments for 'mset' command")
    for i in range(1, len(a), 2):
        ctx.store.set(a[i], a[i + 1])
    return OK


def _incr(ctx, key, by):
    cur = string_of(ctx, key)
    try:
        n = int(cur) if cur is not None else 0
    except ValueError:
        raise Error("ERR value is not an integer or out of range")
    n += by
    if not -(2 ** 63) <= n < 2 ** 63:
        raise Error("ERR increment or decrement would overflow")
    ctx.store.set(key, str(n).encode(), keep_ttl=True)
    return n


@command("INCR", 2, "write", "fast")
def incr(ctx, a):
    return _incr(ctx, a[1], 1)


@command("DECR", 2, "write", "fast")
def decr(ctx, a):
    return _incr(ctx, a[1], -1)


@command("INCRBY", 3, "write", "fast")
def incrby(ctx, a):
    return _incr(ctx, a[1], to_int(a[2]))


@command("DECRBY", 3, "write", "fast")
def decrby(ctx, a):
    return _incr(ctx, a[1], -to_int(a[2]))


@command("INCRBYFLOAT", 3, "write")
def incrbyfloat(ctx, a):
    cur = string_of(ctx, a[1])
    try:
        x = (float(cur) if cur is not None else 0.0) + to_float(a[2])
    except ValueError:
        raise Error("ERR value is not a valid float")
    if math.isinf(x):
        raise Error("ERR increment would produce NaN or Infinity")
    val = format_float(x)
    ctx.store.set(a[1], val, keep_ttl=True)
    ctx.propagate = [[b"SET", a[1], val, b"KEEPTTL"]]
    return val


@command("APPEND", 3, "write")
def append(ctx, a):
    cur = string_of(ctx, a[1]) or b""
    new = cur + a[2]
    ctx.store.set(a[1], new, keep_ttl=True)
    return len(new)


@command("STRLEN", 2, "fast")
def strlen(ctx, a):
    return len(string_of(ctx, a[1]) or b"")


@command("GETRANGE", 4)
def getrange(ctx, a):
    s = string_of(ctx, a[1]) or b""
    start, end = to_int(a[2]), to_int(a[3])
    n = len(s)
    if start < 0:
        start = max(n + start, 0)
    if end < 0:
        end = n + end
    return s[start:end + 1] if start <= end else b""


# ---- lists -----------------------------------------------------------------------------------
def _push(ctx, a, left, only_existing=False):
    lst = typed(ctx, a[1], "list", create=not only_existing)
    if lst is None:
        ctx.propagate = []
        return 0
    for v in a[2:]:
        if left:
            lst.appendleft(v)
        else:
            lst.append(v)
    changed(ctx, a[1])
    return len(lst)


@command("LPUSH", -3, "write", "fast")
def lpush(ctx, a):
    return _push(ctx, a, True)


@command("RPUSH", -3, "write", "fast")
def rpush(ctx, a):
    return _push(ctx, a, False)


@command("LPUSHX", -3, "write")
def lpushx(ctx, a):
    return _push(ctx, a, True, only_existing=True)


@command("RPUSHX", -3, "write")
def rpushx(ctx, a):
    return _push(ctx, a, False, only_existing=True)


def _pop(ctx, a, left):
    lst = typed(ctx, a[1], "list")
    count = to_int(a[2]) if len(a) > 2 else None
    if count is not None and count < 0:
        raise Error("ERR value is out of range, must be positive")
    if lst is None:
        ctx.propagate = []
        return NIL_ARRAY if count is not None else None
    take = 1 if count is None else min(count, len(lst))
    out = [lst.popleft() if left else lst.pop() for _ in range(take)]
    drop_if_empty(ctx, a[1], lst)
    changed(ctx, a[1])
    return out[0] if count is None else out


@command("LPOP", -2, "write", "fast")
def lpop(ctx, a):
    return _pop(ctx, a, True)


@command("RPOP", -2, "write", "fast")
def rpop(ctx, a):
    return _pop(ctx, a, False)


@command("LLEN", 2, "fast")
def llen(ctx, a):
    lst = typed(ctx, a[1], "list")
    return len(lst) if lst else 0


def _norm_range(start, stop, n):
    if start < 0:
        start = max(n + start, 0)
    if stop < 0:
        stop = n + stop
    return start, min(stop, n - 1)


@command("LRANGE", 4)
def lrange(ctx, a):
    lst = typed(ctx, a[1], "list")
    if not lst:
        return []
    start, stop = _norm_range(to_int(a[2]), to_int(a[3]), len(lst))
    if start > stop:
        return []
    from itertools import islice
    return list(islice(lst, start, stop + 1))


@command("LINDEX", 3)
def lindex(ctx, a):
    lst = typed(ctx, a[1], "list")
    i = to_int(a[2])
    if not lst or not -len(lst) <= i < len(lst):
        return None
    return lst[i]


@command("LSET", 4, "write")
def lset(ctx, a):
    lst = typed(ctx, a[1], "list")
    if lst is None:
        raise Error("ERR no such key")
    i = to_int(a[2])
    if not -len(lst) <= i < len(lst):
        raise Error("ERR index out of range")
    lst[i] = a[3]
    changed(ctx, a[1])
    return OK


@command("LTRIM", 4, "write")
def ltrim(ctx, a):
    lst = typed(ctx, a[1], "list")
    if lst is None:
        return OK
    start, stop = _norm_range(to_int(a[2]), to_int(a[3]), len(lst))
    kept = list(lst)[start:stop + 1] if start <= stop else []
    lst.clear()
    lst.extend(kept)
    drop_if_empty(ctx, a[1], lst)
    changed(ctx, a[1])
    return OK


@command("LREM", 4, "write")
def lrem(ctx, a):
    lst = typed(ctx, a[1], "list")
    count, val = to_int(a[2]), a[3]
    if lst is None:
        return 0
    items = list(lst) if count >= 0 else list(reversed(lst))
    limit, removed, kept = abs(count) or len(items), 0, []
    for x in items:
        if x == val and removed < limit:
            removed += 1
        else:
            kept.append(x)
    lst.clear()
    lst.extend(kept if count >= 0 else reversed(kept))
    drop_if_empty(ctx, a[1], lst)
    if removed:
        changed(ctx, a[1])
    return removed


def _blocking_pop(ctx, a, left):
    timeout = to_float(a[-1])
    if timeout < 0:
        raise Error("ERR timeout is negative")
    for key in a[1:-1]:
        lst = typed(ctx, key, "list")
        if lst:
            v = lst.popleft() if left else lst.pop()
            drop_if_empty(ctx, key, lst)
            changed(ctx, key)
            ctx.propagate = [[b"LPOP" if left else b"RPOP", key]]
            return [key, v]
    if ctx.client.in_multi:                            # inside MULTI, blocking means "don't wait"
        ctx.propagate = []
        return NIL_ARRAY
    ctx.propagate = []
    return Block(a[1:-1], timeout, left)


@command("BLPOP", -3, "write")
def blpop(ctx, a):
    return _blocking_pop(ctx, a, True)


@command("BRPOP", -3, "write")
def brpop(ctx, a):
    return _blocking_pop(ctx, a, False)


# ---- hashes ----------------------------------------------------------------------------------
@command("HSET", -4, "write", "fast")
def hset(ctx, a):
    if len(a) % 2:
        raise Error("ERR wrong number of arguments for 'hset' command")
    h = typed(ctx, a[1], "hash", create=True)
    added = 0
    for i in range(2, len(a), 2):
        added += a[i] not in h
        h[a[i]] = a[i + 1]
    changed(ctx, a[1])
    return added


COMMANDS["HMSET"] = (lambda ctx, a: (hset(ctx, a), OK)[1], -4, {"write"})


@command("HSETNX", 4, "write")
def hsetnx(ctx, a):
    h = typed(ctx, a[1], "hash", create=True)
    if a[2] in h:
        ctx.propagate = []
        return 0
    h[a[2]] = a[3]
    changed(ctx, a[1])
    return 1


@command("HGET", 3, "fast")
def hget(ctx, a):
    h = typed(ctx, a[1], "hash")
    return h.get(a[2]) if h else None


@command("HMGET", -3, "fast")
def hmget(ctx, a):
    h = typed(ctx, a[1], "hash") or {}
    return [h.get(f) for f in a[2:]]


@command("HDEL", -3, "write", "fast")
def hdel(ctx, a):
    h = typed(ctx, a[1], "hash")
    if not h:
        return 0
    n = sum(h.pop(f, None) is not None for f in a[2:])
    drop_if_empty(ctx, a[1], h)
    if n:
        changed(ctx, a[1])
    return n


@command("HGETALL", 2)
def hgetall(ctx, a):
    h = typed(ctx, a[1], "hash") or {}
    return [x for kv in h.items() for x in kv]


@command("HKEYS", 2)
def hkeys(ctx, a):
    return list(typed(ctx, a[1], "hash") or {})


@command("HVALS", 2)
def hvals(ctx, a):
    return list((typed(ctx, a[1], "hash") or {}).values())


@command("HLEN", 2, "fast")
def hlen(ctx, a):
    return len(typed(ctx, a[1], "hash") or {})


@command("HEXISTS", 3, "fast")
def hexists(ctx, a):
    return int(a[2] in (typed(ctx, a[1], "hash") or {}))


@command("HINCRBY", 4, "write", "fast")
def hincrby(ctx, a):
    h = typed(ctx, a[1], "hash", create=True)
    try:
        n = int(h.get(a[2], b"0")) + to_int(a[3])
    except ValueError:
        raise Error("ERR hash value is not an integer")
    h[a[2]] = str(n).encode()
    changed(ctx, a[1])
    return n


# ---- sets ------------------------------------------------------------------------------------
@command("SADD", -3, "write", "fast")
def sadd(ctx, a):
    s = typed(ctx, a[1], "set", create=True)
    before = len(s)
    s.update(a[2:])
    changed(ctx, a[1])
    return len(s) - before


@command("SREM", -3, "write", "fast")
def srem(ctx, a):
    s = typed(ctx, a[1], "set")
    if not s:
        return 0
    n = sum(1 for m in set(a[2:]) if m in s)
    s.difference_update(a[2:])
    drop_if_empty(ctx, a[1], s)
    if n:
        changed(ctx, a[1])
    return n


@command("SMEMBERS", 2)
def smembers(ctx, a):
    return sorted(typed(ctx, a[1], "set") or ())


@command("SISMEMBER", 3, "fast")
def sismember(ctx, a):
    return int(a[2] in (typed(ctx, a[1], "set") or ()))


@command("SCARD", 2, "fast")
def scard(ctx, a):
    return len(typed(ctx, a[1], "set") or ())


@command("SPOP", -2, "write")
def spop(ctx, a):
    s = typed(ctx, a[1], "set")
    count = to_int(a[2]) if len(a) > 2 else None
    if not s:
        ctx.propagate = []
        return [] if count is not None else None
    members = ctx.store.rng.sample(sorted(s), min(count or 1, len(s)))
    s.difference_update(members)
    drop_if_empty(ctx, a[1], s)
    changed(ctx, a[1])
    ctx.propagate = [[b"SREM", a[1], *members]]
    return members if count is not None else members[0]


@command("SRANDMEMBER", -2)
def srandmember(ctx, a):
    s = sorted(typed(ctx, a[1], "set") or ())
    if len(a) == 2:
        return ctx.store.rng.choice(s) if s else None
    n = to_int(a[2])
    if n >= 0:
        return ctx.store.rng.sample(s, min(n, len(s)))
    return [ctx.store.rng.choice(s) for _ in range(-n)] if s else []


def _sets(ctx, keys):
    return [typed(ctx, k, "set") or set() for k in keys]


@command("SINTER", -2)
def sinter(ctx, a):
    ss = _sets(ctx, a[1:])
    return sorted(set.intersection(*ss))


@command("SUNION", -2)
def sunion(ctx, a):
    return sorted(set().union(*_sets(ctx, a[1:])))


@command("SDIFF", -2)
def sdiff(ctx, a):
    ss = _sets(ctx, a[1:])
    return sorted(ss[0].difference(*ss[1:]))


# ---- sorted sets ---------------------------------------------------------------------------------
def _score_bound(b):
    ex = b.startswith(b"(")
    if ex:
        b = b[1:]
    if b in (b"-inf", b"-INF"):
        return float("-inf"), ex
    if b in (b"+inf", b"inf", b"+INF", b"INF"):
        return float("inf"), ex
    try:
        return float(b), ex
    except ValueError:
        raise Error("ERR min or max is not a float")


def _with_scores(pairs, withscores):
    if not withscores:
        return [m for m, _ in pairs]
    return [x for m, s in pairs for x in (m, format_float(s))]


@command("ZADD", -4, "write", "fast")
def zadd(ctx, a):
    flags, i = set(), 2
    while i < len(a) and a[i].upper() in (b"NX", b"XX", b"CH", b"GT", b"LT"):
        flags.add(a[i].upper())
        i += 1
    pairs = a[i:]
    if not pairs or len(pairs) % 2:
        raise Error("ERR syntax error")
    if b"NX" in flags and b"XX" in flags:
        raise Error("ERR XX and NX options at the same time are not compatible")
    z = typed(ctx, a[1], "zset", create=b"XX" not in flags)
    if z is None:
        ctx.propagate = []
        return 0
    added = updated = 0
    for j in range(0, len(pairs), 2):
        score, member = to_float(pairs[j]), pairs[j + 1]
        old = z.scores.get(member)
        if (old is None and b"XX" in flags) or (old is not None and b"NX" in flags):
            continue
        if old is not None and ((b"GT" in flags and score <= old) or (b"LT" in flags and score >= old)):
            continue
        if z.add(member, score):
            added += 1
        elif old != score:
            updated += 1
    drop_if_empty(ctx, a[1], z)
    changed(ctx, a[1])
    return added + updated if b"CH" in flags else added


@command("ZINCRBY", 4, "write", "fast")
def zincrby(ctx, a):
    z = typed(ctx, a[1], "zset", create=True)
    score = z.scores.get(a[3], 0.0) + to_float(a[2])
    z.add(a[3], score)
    changed(ctx, a[1])
    return format_float(score)


@command("ZREM", -3, "write", "fast")
def zrem(ctx, a):
    z = typed(ctx, a[1], "zset")
    if not z:
        return 0
    n = sum(z.remove(m) for m in a[2:])
    drop_if_empty(ctx, a[1], z)
    if n:
        changed(ctx, a[1])
    return n


@command("ZSCORE", 3, "fast")
def zscore(ctx, a):
    z = typed(ctx, a[1], "zset")
    s = z.scores.get(a[2]) if z else None
    return None if s is None else format_float(s)


@command("ZCARD", 2, "fast")
def zcard(ctx, a):
    return len(typed(ctx, a[1], "zset") or ())


@command("ZRANK", 3, "fast")
def zrank(ctx, a):
    z = typed(ctx, a[1], "zset")
    return z.rank(a[2]) if z else None


@command("ZREVRANK", 3, "fast")
def zrevrank(ctx, a):
    z = typed(ctx, a[1], "zset")
    return z.rank(a[2], reverse=True) if z else None


@command("ZRANGE", -4)
def zrange(ctx, a):
    opts = {x.upper() for x in a[4:]}
    z = typed(ctx, a[1], "zset")
    if not z:
        return []
    if b"BYSCORE" in opts:
        return zrangebyscore(ctx, [b"ZRANGEBYSCORE", a[1], a[2], a[3]] + [x for x in a[4:] if x.upper() != b"BYSCORE"])
    return _with_scores(z.range_by_rank(to_int(a[2]), to_int(a[3]), reverse=b"REV" in opts), b"WITHSCORES" in opts)


@command("ZREVRANGE", -4)
def zrevrange(ctx, a):
    z = typed(ctx, a[1], "zset")
    if not z:
        return []
    return _with_scores(z.range_by_rank(to_int(a[2]), to_int(a[3]), reverse=True), any(x.upper() == b"WITHSCORES" for x in a[4:]))


@command("ZRANGEBYSCORE", -4)
def zrangebyscore(ctx, a):
    z = typed(ctx, a[1], "zset")
    (lo, lo_ex), (hi, hi_ex) = _score_bound(a[2]), _score_bound(a[3])
    withscores, offset, count, i = False, 0, -1, 4
    while i < len(a):
        opt = a[i].upper()
        if opt == b"WITHSCORES":
            withscores = True
        elif opt == b"LIMIT" and i + 2 < len(a):
            offset, count = to_int(a[i + 1]), to_int(a[i + 2])
            i += 2
        else:
            raise Error("ERR syntax error")
        i += 1
    if not z:
        return []
    pairs = z.range_by_score(lo, hi, lo_ex, hi_ex)[offset:]
    if count >= 0:
        pairs = pairs[:count]
    return _with_scores(pairs, withscores)


@command("ZCOUNT", 4, "fast")
def zcount(ctx, a):
    z = typed(ctx, a[1], "zset")
    if not z:
        return 0
    (lo, lo_ex), (hi, hi_ex) = _score_bound(a[2]), _score_bound(a[3])
    return len(z.range_by_score(lo, hi, lo_ex, hi_ex))
