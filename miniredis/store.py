"""The keyspace: values, expiry, eviction and change notification.

Expiry works the way Redis does it:
  * lazily: every read checks the key's deadline first, so a reader never sees an expired key;
  * actively: ten times a second, sample 20 keys that have a TTL and delete the expired ones,
    repeating while more than a quarter of the sample was expired. Memory held by keys nobody
    reads again is reclaimed without scanning everything.
Eviction (when --maxkeys is set) is Redis's *approximated* LRU: sample 5 random keys and evict
the least recently used of them. Exact LRU needs a linked list touched on every read; sampling
gets very close for a fraction of the cost.
"""
import random
import time
from collections import deque

from .skiplist import SortedSet


class RandomSet:
    """A set with O(1) add, remove and random choice (list + index map, swap-remove)."""

    def __init__(self):
        self.items, self.pos = [], {}

    def add(self, x):
        if x not in self.pos:
            self.pos[x] = len(self.items)
            self.items.append(x)

    def discard(self, x):
        i = self.pos.pop(x, None)
        if i is None:
            return
        last = self.items.pop()
        if i < len(self.items):
            self.items[i] = last
            self.pos[last] = i

    def sample(self, rng, k):
        n = len(self.items)
        return [self.items[rng.randrange(n)] for _ in range(min(k, n))] if n else []

    def __len__(self):
        return len(self.items)

    def __contains__(self, x):
        return x in self.pos


def type_name(v):
    if isinstance(v, bytes):
        return "string"
    if isinstance(v, deque):
        return "list"
    if isinstance(v, dict):
        return "hash"
    if isinstance(v, set):
        return "set"
    if isinstance(v, SortedSet):
        return "zset"
    return "none"


class Store:
    def __init__(self, maxkeys=0, eviction="noeviction", seed=None, clock=None):
        self.data = {}
        self.expires = {}                  # key -> deadline in ms since the epoch
        self.with_ttl = RandomSet()        # keys that have a deadline (for active expiry)
        self.all_keys = RandomSet()        # every key (for eviction sampling)
        self.access = {}                   # key -> logical clock of last access (LRU)
        self.tick = 0
        self.maxkeys, self.eviction = maxkeys, eviction
        self.rng = random.Random(seed)
        self.clock = clock or (lambda: time.time() * 1000)
        self.on_change = None              # callback(key): WATCH and blocking pops use it
        self.expired_count = self.evicted_count = 0
        self.hits = self.misses = 0

    def now(self):
        return int(self.clock())

    # ---- reads -------------------------------------------------------------------------------
    def get(self, key, count_stats=True):
        v = self.data.get(key)
        if v is not None and key in self.expires and self.expires[key] <= self.now():
            self._expire(key)
            v = None
        if count_stats:
            if v is None:
                self.misses += 1
            else:
                self.hits += 1
                self.tick += 1
                self.access[key] = self.tick
        return v

    def exists(self, key):
        return self.get(key, count_stats=False) is not None

    def ttl_ms(self, key):
        """-2: no such key, -1: no expiry, else milliseconds left."""
        if not self.exists(key):
            return -2
        if key not in self.expires:
            return -1
        return max(0, self.expires[key] - self.now())

    def keys(self):
        now = self.now()
        return [k for k in list(self.data) if not (k in self.expires and self.expires[k] <= now)]

    # ---- writes ------------------------------------------------------------------------------
    def set(self, key, value, keep_ttl=False):
        is_new = key not in self.data
        if is_new and self.maxkeys and len(self.data) >= self.maxkeys:
            self._make_room()
        self.data[key] = value
        self.all_keys.add(key)
        self.tick += 1
        self.access[key] = self.tick
        if not keep_ttl and key in self.expires:
            self.persist(key)
        self.changed(key)

    def delete(self, key):
        if key not in self.data:
            return False
        live = not (key in self.expires and self.expires[key] <= self.now())
        self._remove(key)
        self.changed(key)
        return live

    def expire_at(self, key, deadline_ms):
        if not self.exists(key):
            return False
        self.expires[key] = deadline_ms
        self.with_ttl.add(key)
        self.changed(key)
        if deadline_ms <= self.now():
            self._expire(key)
        return True

    def persist(self, key):
        if key in self.expires:
            del self.expires[key]
            self.with_ttl.discard(key)
            return True
        return False

    def flush(self):
        for k in list(self.data):
            self._remove(k)
            self.changed(k)

    def changed(self, key):
        if self.on_change:
            self.on_change(key)

    def _remove(self, key):
        del self.data[key]
        self.all_keys.discard(key)
        self.access.pop(key, None)
        if self.expires.pop(key, None) is not None:
            self.with_ttl.discard(key)

    def _expire(self, key):
        self._remove(key)
        self.expired_count += 1
        self.changed(key)

    # ---- background work ---------------------------------------------------------------------
    def active_expire_cycle(self, samples=20, budget_ms=25):
        start = time.perf_counter()
        while len(self.with_ttl):
            now, expired = self.now(), 0
            batch = set(self.with_ttl.sample(self.rng, samples))
            for k in batch:
                if self.expires.get(k, now + 1) <= now:
                    self._expire(k)
                    expired += 1
            if expired <= len(batch) // 4 or (time.perf_counter() - start) * 1000 > budget_ms:
                break

    def _make_room(self):
        if self.eviction == "noeviction":
            raise MemoryError("OOM command not allowed when used memory > 'maxmemory'.")
        sample = self.all_keys.sample(self.rng, 5)
        if self.eviction == "allkeys-random":
            victim = sample[0]
        else:                                                   # allkeys-lru, approximated
            victim = min(sample, key=lambda k: self.access.get(k, 0))
        self._remove(victim)
        self.evicted_count += 1
        self.changed(victim)
