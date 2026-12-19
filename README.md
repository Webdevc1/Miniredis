# MiniRedis

A Redis-compatible database server in pure Python (no dependencies). The real `redis-cli`,
`redis-benchmark` and Redis client libraries can talk to it, because it speaks Redis's wire
protocol.

```
$ python -m miniredis --aof appendonly.aof
MiniRedis ready on 127.0.0.1:6379

$ redis-cli SET greeting namaste EX 60
OK
$ redis-cli ZADD leaderboard 70 bilal 50 asha
(integer) 2
$ redis-cli ZRANGE leaderboard 0 -1 WITHSCORES
1) "asha"   2) "50"   3) "bilal"   4) "70"
```

## What it supports

| Area | Details |
| --- | --- |
| Data types | Strings, lists, hashes, sets, and sorted sets (backed by a skip list written from scratch) |
| Commands | 95 commands, including SET with EX/PX/NX/XX/GET/KEEPTTL, INCR*, LPUSH/LRANGE, HSET/HGETALL, SADD/SINTER, ZADD/ZRANGE/ZRANGEBYSCORE/ZRANK, KEYS, SCAN |
| Expiry | Per-key TTLs, removed lazily on access and by Redis's sampling algorithm in the background |
| Transactions | MULTI/EXEC/DISCARD, plus WATCH for optimistic locking |
| Pub/Sub | SUBSCRIBE, PSUBSCRIBE (glob patterns), PUBLISH |
| Blocking | BLPOP/BRPOP park a client until another client pushes to the list |
| Persistence | Append-only file in Redis's own format, with fsync policies (always/everysec/no), background AOF rewrite and repair of a torn last write; SAVE/BGSAVE snapshots |
| Memory limit | `--maxkeys` with Redis's approximated LRU eviction |
| Protocol | RESP2 with pipelining, inline commands (telnet), binary-safe values |

## Performance

On the same 2-core machine, 20 clients, using `redis-benchmark` against both servers:

| Requests per second | MiniRedis (Python) | Redis 7.0 (C) |
| --- | --- | --- |
| SET, one at a time | 27,700 | 111,000 |
| GET, one at a time | 29,500 | 109,000 |
| SET, pipelined x16 | 148,000 | 1,235,000 |
| GET, pipelined x16 | 184,000 | 1,408,000 |

- **Where the gap comes from.** MiniRedis reaches about a quarter of real Redis's speed one
  request at a time, and about an eighth with pipelining. Each Python command costs roughly
  a microsecond more interpreter time, which matters most when network round trips are taken
  out of the way.
- **Pipelining.** It gives a 5-6x speedup, because all the commands that arrive in one packet
  are run and answered with a single write.
- **Reproduce it:** run `python bench.py` (pure Python) or `redis-benchmark -p 6379 -q`.

## How it works

**One thread, one event loop (`server.py`).** Like Redis, the server handles every client on a
single asyncio event loop. A command always runs to completion before the next one starts, so
every command is atomic without a single lock. MULTI/EXEC transactions are atomic for the same
reason: the queued commands run back to back.

**The protocol (`resp.py`).** RESP is parsed incrementally. Whatever bytes arrive go into a
buffer, and every complete command is taken out. That handles a command split across packets
and many pipelined commands in one packet with the same code.

**Expiry (`store.py`).** Two mechanisms, as in Redis:
1. *Lazy.* Every read checks the key's deadline first, so an expired key is never returned.
2. *Active.* Ten times a second, 20 random keys that have a TTL are checked and the expired
   ones deleted. The check repeats while more than 25% of a sample was expired. Memory comes
   back even for keys nobody reads, without scanning the whole keyspace.

Random sampling needs O(1) random choice, so keys are also kept in a list with an index map
(swap-remove on delete).

**Eviction.** True LRU needs every read to move a key in a linked list. Redis instead samples 5
random keys and evicts the least recently used of them. Test: 100 keys, 20 of them just read
("hot"), then 50 new keys force 50 evictions. Across 5 seeds, sampled LRU kept 18-20 of the
20 hot keys; random eviction kept only 11-15.

**Sorted sets (`skiplist.py`).** A skip list is a sorted linked list with randomly built
"express lanes", giving O(log n) insert, delete and search. Each link also stores how many
nodes it skips, so ZRANK and "elements 10 to 20" are O(log n) too. It's the structure Redis
uses, chosen over balanced trees because it's simpler and range scans are natural.

**Persistence (`persistence.py`).**
- **The log.** Every write is appended to the AOF as RESP, the same format the client sent.
  Commands are logged as their effect, not as typed: `EXPIRE k 10` becomes an absolute
  `PEXPIREAT`, so replaying the log tomorrow doesn't give the key 10 fresh seconds. Random
  commands are logged as their result (`SPOP` becomes `SREM` of the member actually removed).
- **fsync policy.** `everysec` (the default) syncs once a second on a worker thread, so a slow
  disk never stalls clients, and at most about a second of writes can be lost.
- **Rewrite.** `BGREWRITEAOF` writes the current dataset as the shortest list of commands, on
  a background thread. Writes that arrive meanwhile go to both the old log and a buffer, which
  is appended before the new file atomically replaces the old one. In the tests, 3,000 INCRs
  shrink to one SET.
- **Crash repair.** A half-written last command, from a crash mid-write, is detected and cut
  off at startup.

**Blocking pops and WATCH** hang off the same hook: the keyspace reports every changed key.
- **WATCH.** A client watching that key is marked dirty, and its EXEC returns nil.
- **BLPOP.** A client blocked on that key is served the pushed value, and that pop is logged as
  an ordinary LPOP.

## Run the tests

```
pip install pytest
python -m pytest -q
```

There are 21 tests:
- the RESP parser fed a pipelined stream split at every possible byte;
- the skip list checked against a sorted Python list over 3,000 random operations;
- every data type, transactions and WATCH;
- pub/sub, and BLPOP being woken by a push and timing out;
- AOF restart with absolute expiry, torn-write repair and a rewrite with writes going on during it;
- snapshots, and LRU vs random eviction;
- the real `redis-cli` and `redis-benchmark` (skipped if they're not installed).

## Limits

- One database (`SELECT 0` only), RESP2 only. No replication, cluster mode, Lua scripting or
  streams.
- Snapshots use the RESP command format, not Redis's binary RDB format.
- `--maxkeys` limits the number of keys, not bytes of memory.
