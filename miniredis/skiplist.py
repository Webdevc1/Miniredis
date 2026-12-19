"""A skip list: the data structure behind Redis sorted sets.

A sorted linked list with "express lanes": each node is also linked at a random number of
higher levels (level k with probability 1/4^k), so a search skips ahead on the top lanes and
drops down, taking O(log n) expected steps. Every link also stores its span (how many nodes it
jumps over), which makes "what rank is this member?" and "give me ranks 10..20" O(log n) too.
Why not a balanced tree? Same complexity, but a skip list is much simpler to write and to
range-scan, which is the reason Redis gives.
"""
import random

MAX_LEVEL = 32
P = 0.25


class Node:
    __slots__ = ("score", "member", "forward", "span", "backward")

    def __init__(self, level, score, member):
        self.score, self.member = score, member
        self.forward = [None] * level
        self.span = [0] * level
        self.backward = None


def _less(s1, m1, s2, m2):
    return s1 < s2 or (s1 == s2 and m1 < m2)


class SkipList:
    def __init__(self, seed=None):
        self.head = Node(MAX_LEVEL, float("-inf"), b"")
        self.level = 1
        self.length = 0
        self.rng = random.Random(seed)

    def _random_level(self):
        lvl = 1
        while lvl < MAX_LEVEL and self.rng.random() < P:
            lvl += 1
        return lvl

    def insert(self, score, member):
        update, rank = [None] * MAX_LEVEL, [0] * MAX_LEVEL
        x = self.head
        for i in range(self.level - 1, -1, -1):
            rank[i] = 0 if i == self.level - 1 else rank[i + 1]
            while x.forward[i] and _less(x.forward[i].score, x.forward[i].member, score, member):
                rank[i] += x.span[i]
                x = x.forward[i]
            update[i] = x
        lvl = self._random_level()
        if lvl > self.level:
            for i in range(self.level, lvl):
                rank[i], update[i] = 0, self.head
                self.head.span[i] = self.length
            self.level = lvl
        node = Node(lvl, score, member)
        for i in range(lvl):
            node.forward[i] = update[i].forward[i]
            update[i].forward[i] = node
            node.span[i] = update[i].span[i] - (rank[0] - rank[i])
            update[i].span[i] = rank[0] - rank[i] + 1
        for i in range(lvl, self.level):
            update[i].span[i] += 1
        node.backward = None if update[0] is self.head else update[0]
        if node.forward[0]:
            node.forward[0].backward = node
        self.length += 1
        return node

    def delete(self, score, member):
        update = [None] * MAX_LEVEL
        x = self.head
        for i in range(self.level - 1, -1, -1):
            while x.forward[i] and _less(x.forward[i].score, x.forward[i].member, score, member):
                x = x.forward[i]
            update[i] = x
        x = x.forward[0]
        if not x or x.score != score or x.member != member:
            return False
        for i in range(self.level):
            if update[i].forward[i] is x:
                update[i].span[i] += x.span[i] - 1
                update[i].forward[i] = x.forward[i]
            else:
                update[i].span[i] -= 1
        if x.forward[0]:
            x.forward[0].backward = x.backward
        while self.level > 1 and self.head.forward[self.level - 1] is None:
            self.level -= 1
        self.length -= 1
        return True

    def rank(self, score, member):
        """0-based rank of (score, member), or None."""
        x, r = self.head, 0
        for i in range(self.level - 1, -1, -1):
            while x.forward[i] and not _less(score, member, x.forward[i].score, x.forward[i].member):
                r += x.span[i]
                x = x.forward[i]
            if x is not self.head and x.member == member and x.score == score:
                return r - 1
        return None

    def by_rank(self, rank):
        """The node at 0-based rank, in O(log n)."""
        if not 0 <= rank < self.length:
            return None
        x, traversed = self.head, 0
        for i in range(self.level - 1, -1, -1):
            while x.forward[i] and traversed + x.span[i] <= rank + 1:
                traversed += x.span[i]
                x = x.forward[i]
            if traversed == rank + 1:
                return x
        return None

    def first_at_least(self, score, exclusive=False):
        x = self.head
        for i in range(self.level - 1, -1, -1):
            while x.forward[i] and (x.forward[i].score < score or (exclusive and x.forward[i].score == score)):
                x = x.forward[i]
        return x.forward[0]

    def __iter__(self):
        x = self.head.forward[0]
        while x:
            yield x.score, x.member
            x = x.forward[0]

    def __len__(self):
        return self.length


class SortedSet:
    """member -> score dict plus a skip list ordered by (score, member)."""

    def __init__(self):
        self.scores = {}
        self.sl = SkipList()

    def add(self, member, score):
        """Returns True if the member is new."""
        old = self.scores.get(member)
        if old is not None:
            if old == score:
                return False
            self.sl.delete(old, member)
            self.sl.insert(score, member)
            self.scores[member] = score
            return False
        self.sl.insert(score, member)
        self.scores[member] = score
        return True

    def remove(self, member):
        score = self.scores.pop(member, None)
        if score is None:
            return False
        self.sl.delete(score, member)
        return True

    def rank(self, member, reverse=False):
        score = self.scores.get(member)
        if score is None:
            return None
        r = self.sl.rank(score, member)
        return len(self.scores) - 1 - r if reverse else r

    def range_by_rank(self, start, stop, reverse=False):
        n = len(self.scores)
        if start < 0:
            start += n
        if stop < 0:
            stop += n
        start, stop = max(start, 0), min(stop, n - 1)
        if start > stop:
            return []
        out = []
        if reverse:
            node = self.sl.by_rank(n - 1 - start)
            for _ in range(stop - start + 1):
                out.append((node.member, node.score))
                node = node.backward
        else:
            node = self.sl.by_rank(start)
            for _ in range(stop - start + 1):
                out.append((node.member, node.score))
                node = node.forward[0]
        return out

    def range_by_score(self, lo, hi, lo_ex=False, hi_ex=False):
        out = []
        node = self.sl.first_at_least(lo, lo_ex)
        while node and (node.score < hi or (not hi_ex and node.score == hi)):
            out.append((node.member, node.score))
            node = node.forward[0]
        return out

    def __len__(self):
        return len(self.scores)
