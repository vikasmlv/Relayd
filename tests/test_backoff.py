import random

from relayd.backoff import compute_backoff_ms


def test_within_ceiling_and_grows():
    rng = random.Random(1)
    for attempt, ceil in [(1, 1000), (2, 2000), (3, 4000), (4, 8000)]:
        vals = [compute_backoff_ms(attempt, 1000, 60000, rng) for _ in range(500)]
        assert max(vals) <= ceil
        assert max(vals) > ceil * 0.8        # actually uses the window
        assert min(vals) < ceil * 0.2


def test_cap_applies():
    rng = random.Random(2)
    assert max(compute_backoff_ms(30, 1000, 5000, rng) for _ in range(300)) <= 5000


def test_jitter_spreads_values():
    rng = random.Random(3)
    vals = {compute_backoff_ms(5, 1000, 60000, rng) for _ in range(200)}
    assert len(vals) > 150               # not all identical => no thundering herd
