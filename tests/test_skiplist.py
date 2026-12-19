import random

from miniredis.skiplist import SortedSet


def test_sorted_set_matches_a_plain_sorted_list():
    rng = random.Random(7)
    z, model = SortedSet(), {}
    for step in range(3000):
        m = f"m{rng.randrange(300)}".encode()
        if rng.random() < 0.7:
            s = float(rng.randrange(-50, 50))
            z.add(m, s)
            model[m] = s
        else:
            assert z.remove(m) == (model.pop(m, None) is not None)
        if step % 100 == 0:
            expected = sorted(model.items(), key=lambda kv: (kv[1], kv[0]))
            assert z.range_by_rank(0, -1) == expected
            assert z.range_by_rank(0, -1, reverse=True) == expected[::-1]
            for i, (mem, sc) in enumerate(expected):
                assert z.rank(mem) == i and z.rank(mem, reverse=True) == len(expected) - 1 - i
            assert z.range_by_score(-10, 10) == [kv for kv in expected if -10 <= kv[1] <= 10]
            assert z.range_by_score(-10, 10, True, True) == [kv for kv in expected if -10 < kv[1] < 10]
            assert z.range_by_rank(5, 9) == expected[5:10]
