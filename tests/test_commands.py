import time

import pytest

from miniredis.resp import NIL_ARRAY, Error


def test_strings(r):
    assert r.call("SET", "a", "1") == "OK"
    assert r.call("GET", "a") == b"1"
    assert r.call("INCRBY", "a", 41) == 42
    assert r.call("APPEND", "a", "!") == 3 and r.call("GET", "a") == b"42!"
    assert r.call("SET", "a", "x", "NX") is None
    assert r.call("SET", "b", "y", "XX") is None
    assert r.call("SET", "a", "new", "GET") == b"42!"
    assert r.call("MSET", "k1", "v1", "k2", "v2") == "OK"
    assert r.call("MGET", "k1", "nope", "k2") == [b"v1", None, b"v2"]
    assert r.call("INCRBYFLOAT", "f", "1.5") == b"1.5"
    assert r.call("GETRANGE", "k1", 0, 0) == b"v"
    with pytest.raises(Error, match="not an integer"):
        r.call("INCR", "k1")


def test_expiry_is_lazy_and_active(r, server):
    r.call("SET", "short", "x", "PX", 50)
    r.call("SET", "long", "y", "EX", 100)
    assert 0 < r.call("PTTL", "short") <= 50 and 99 <= r.call("TTL", "long") <= 100
    assert r.call("TTL", "missing") == -2
    r.call("SET", "forever", "z")
    assert r.call("TTL", "forever") == -1
    for i in range(200):
        r.call("SET", f"tmp{i}", "v", "PX", 30)
    time.sleep(0.4)                       # nobody reads them: the active cycle must clean up
    assert len(server.store.data) == 2 and r.call("GET", "short") is None
    assert r.call("EXPIRE", "long", 5) == 1 and r.call("PERSIST", "long") == 1 and r.call("TTL", "long") == -1


def test_lists_hashes_sets(r):
    assert r.call("RPUSH", "l", "a", "b", "c") == 3
    assert r.call("LPUSH", "l", "z") == 4
    assert r.call("LRANGE", "l", 0, -1) == [b"z", b"a", b"b", b"c"]
    assert r.call("LPOP", "l") == b"z" and r.call("RPOP", "l", 2) == [b"c", b"b"]
    assert r.call("LINDEX", "l", -1) == b"a" and r.call("LLEN", "l") == 1
    r.call("LPOP", "l")
    assert r.call("EXISTS", "l") == 0                       # empty containers disappear
    assert r.call("HSET", "h", "name", "Asha", "age", "30") == 2
    assert r.call("HINCRBY", "h", "age", 1) == 31
    assert r.call("HGETALL", "h") == [b"name", b"Asha", b"age", b"31"]
    assert r.call("SADD", "s", "a", "b", "c", "a") == 3
    assert r.call("SINTER", "s", "s") == [b"a", b"b", b"c"] and r.call("SISMEMBER", "s", "b") == 1
    assert r.call("SPOP", "s") in (b"a", b"b", b"c") and r.call("SCARD", "s") == 2
    assert r.call("TYPE", "h") == "hash" and r.call("TYPE", "nope") == "none"
    with pytest.raises(Error, match="WRONGTYPE"):
        r.call("LPUSH", "h", "x")


def test_sorted_sets(r):
    assert r.call("ZADD", "board", 50, "asha", 70, "bilal", 60, "chen") == 3
    assert r.call("ZRANGE", "board", 0, -1, "WITHSCORES") == [b"asha", b"50", b"chen", b"60", b"bilal", b"70"]
    assert r.call("ZREVRANGE", "board", 0, 0) == [b"bilal"]
    assert r.call("ZRANK", "board", "chen") == 1 and r.call("ZREVRANK", "board", "asha") == 2
    assert r.call("ZINCRBY", "board", 25, "asha") == b"75"
    assert r.call("ZRANGEBYSCORE", "board", "(60", "+inf") == [b"bilal", b"asha"]
    assert r.call("ZCOUNT", "board", "-inf", 65) == 1
    assert r.call("ZADD", "board", "XX", "CH", 1, "chen", 5, "new") == 1


def test_errors(r):
    with pytest.raises(Error, match="unknown command"):
        r.call("FLY", "away")
    with pytest.raises(Error, match="wrong number of arguments"):
        r.call("GET")
    with pytest.raises(Error, match="syntax error"):
        r.call("SET", "a", "b", "EX")


def test_pipelining_many_commands_in_one_write(r):
    replies = r.pipeline([("INCR", "counter") for _ in range(1000)])
    assert replies == list(range(1, 1001))


def test_transactions_and_watch(server):
    a, b = server.connect(), server.connect()
    a.call("SET", "balance", 100)
    assert a.call("MULTI") == "OK"
    assert a.call("DECRBY", "balance", 30) == "QUEUED"
    assert a.call("INCR", "spent") == "QUEUED"
    assert a.call("EXEC") == [70, 1]
    a.call("WATCH", "balance")                       # optimistic locking
    b.call("SET", "balance", 0)                     # someone else changes it
    a.call("MULTI")
    a.call("DECRBY", "balance", 30)
    assert a.call("EXEC") is NIL_ARRAY              # aborted, nothing applied
    assert a.call("GET", "balance") == b"0"
    a.call("MULTI")
    assert isinstance(a.call("GET", raise_errors=False), Error)     # error while queueing
    with pytest.raises(Error, match="EXECABORT"):
        a.call("EXEC")


def test_pubsub(server):
    sub, pub = server.connect(), server.connect()
    assert sub.call("SUBSCRIBE", "news") == [b"subscribe", b"news", 1]
    sub.sock.sendall(b"*2\r\n$10\r\nPSUBSCRIBE\r\n$6\r\nnews.*\r\n")
    assert sub.read_message() == [b"psubscribe", b"news.*", 2]
    assert pub.call("PUBLISH", "news", "hello") == 1
    assert sub.read_message() == [b"message", b"news", b"hello"]
    assert pub.call("PUBLISH", "news.india", "namaste") == 1
    assert sub.read_message() == [b"pmessage", b"news.*", b"news.india", b"namaste"]
    with pytest.raises(Error, match="only"):
        sub.call("GET", "x")


def test_blpop_waits_for_a_push_and_times_out(server):
    waiter, pusher = server.connect(), server.connect()
    waiter.sock.sendall(b"*3\r\n$5\r\nBLPOP\r\n$4\r\njobs\r\n$1\r\n5\r\n")
    time.sleep(0.1)
    t0 = time.time()
    pusher.call("RPUSH", "jobs", "task-1")
    assert waiter.read_message() == [b"jobs", b"task-1"] and time.time() - t0 < 1
    assert pusher.call("LLEN", "jobs") == 0
    t0 = time.time()
    assert waiter.call("BLPOP", "jobs", "0.2") is NIL_ARRAY
    assert 0.15 < time.time() - t0 < 2


def test_info_and_config(r):
    r.call("SET", "a", 1)
    assert b"db0:keys=1" in r.call("INFO")
    assert r.call("CONFIG", "GET", "appendonly") == [b"appendonly", b"no"]
