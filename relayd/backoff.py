"""Exponential backoff with FULL jitter (AWS Architecture Blog style)."""
from __future__ import annotations

import random


def compute_backoff_ms(
    attempt: int,
    base_ms: int,
    cap_ms: int,
    rng: random.Random | None = None,
) -> int:
    """Delay before retry number `attempt` (1 = first retry).

    ceiling = min(cap, base * 2^(attempt-1));  delay = uniform(0, ceiling)

    Full jitter spreads retries of jobs that failed together (e.g. a
    downstream outage) over the whole window, avoiding a thundering herd.
    """
    if attempt < 1:
        attempt = 1
    ceiling = min(cap_ms, base_ms * (2 ** (attempt - 1)))
    r = rng or random
    return int(r.uniform(0, ceiling))
