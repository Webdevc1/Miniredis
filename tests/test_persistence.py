import time

from miniredis.persistence import read_commands
from conftest import running


def test_aof_survives_restart_with_absolute_expiry(tmp_path):
    aof = str(tmp_path / "appendonly.aof")
    with running(aof=aof, appendfsync="always") as srv:
        r = srv.connect()
        r.call("SET", "user", "asha")
        r.call("RPUSH", "q", "a", "b")
        r.call("ZADD", "z", 1.5, "x")
        r.call("SET", "session", "s", "EX", 100)
        r.call("INCR", "visits")
        r.call("SADD", "s", "a", "b", "c")
        r.call("SPOP", "s")                                 # random: must be logged as what happened
        members = sorted(r.call("SMEMBERS", "s"))
    logged = [c[0] for c in read_commands(aof)[0]]
    assert b"PEXPIREAT" in logged and b"SREM" in logged and b"SPOP" not in logged
    with running(aof=aof) as srv:
        r = srv.connect()
        assert r.call("GET", "user") == b"asha" and r.call("LRANGE", "q", 0, -1) == [b"a", b"b"]
        assert r.call("ZSCORE", "z", "x") == b"1.5" and r.call("GET", "visits") == b"1"
        assert 98 <= r.call("TTL", "session") <= 100
        assert sorted(r.call("SMEMBERS", "s")) == members


def test_torn_last_command_is_cut_off(tmp_path):
    aof = tmp_path / "appendonly.aof"
    with running(aof=str(aof), appendfsync="always") as srv:
        srv.connect().call("SET", "a", "1")
    with open(aof, "ab") as f:
        f.write(b"*3\r\n$3\r\nSET\r\n$1\r\nb")               # the crash happened here
    with running(aof=str(aof), appendfsync="always") as srv:
        r = srv.connect()
        assert r.call("GET", "a") == b"1" and r.call("EXISTS", "b") == 0
        r.call("SET", "c", "3")
    with running(aof=str(aof)) as srv:
        assert srv.connect().call("GET", "c") == b"3"


def test_rewrite_compacts_the_log_without_losing_writes(tmp_path):
    aof = tmp_path / "appendonly.aof"
    with running(aof=str(aof), appendfsync="always") as srv:
        r = srv.connect()
        for i in range(3000):
            r.call("INCR", "counter")
        before = aof.stat().st_size
        r.call("BGREWRITEAOF")
        for i in range(100):                               # writes during the rewrite
            r.call("RPUSH", "during", i)
        for _ in range(100):
            if not srv.aof.rewriting:
                break
            time.sleep(0.05)
        r.call("SET", "after", "yes")
        assert aof.stat().st_size < before / 10
    with running(aof=str(aof)) as srv:
        r = srv.connect()
        assert r.call("GET", "counter") == b"3000" and r.call("LLEN", "during") == 100 and r.call("GET", "after") == b"yes"


def test_snapshot(tmp_path):
    snap = str(tmp_path / "dump.resp")
    with running(snapshot=snap) as srv:
        r = srv.connect()
        r.call("HSET", "h", "a", "1")
        r.call("SAVE")
    with running(snapshot=snap) as srv:
        assert srv.connect().call("HGET", "h", "a") == b"1"


def test_lru_eviction_keeps_recently_used_keys(tmp_path):
    def hot_survivors(policy):
        with running(snapshot=str(tmp_path / "d"), maxkeys=100, eviction=policy, seed=1) as srv:
            r = srv.connect()
            for i in range(100):
                r.call("SET", f"k{i}", i)
            for i in range(20):                          # k0..k19 are hot
                r.call("GET", f"k{i}")
            for i in range(100, 150):                    # 50 new keys force 50 evictions
                r.call("SET", f"k{i}", i)
            assert r.call("DBSIZE") == 100
            return sum(r.call("EXISTS", f"k{i}") for i in range(20))
    lru, rnd = hot_survivors("allkeys-lru"), hot_survivors("allkeys-random")
    assert lru >= 18 and lru > rnd                       # sampled LRU protects hot keys; random doesn't
