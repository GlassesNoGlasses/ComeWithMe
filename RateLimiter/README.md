# 🚦 Rate Limiter
> `RateLimiter/*`

**Key design features:**
- Abstract base class `RateLimiter` owning the shared machinery — per-key entry storage, race-safe double-checked entry creation, and idle eviction — while subclasses implement just three seams (`_create_entry_item`, `_is_expired`, `_try_acquire`): swap algorithms without changing interfaces
- Four algorithms: `TokenBucket` (refill at `token_rate`, burst up to `capacity`), `GCRABucket` (leaky bucket via virtual scheduling — one timestamp of state, admission-equivalent to token bucket), `FixedWindow` (per-key allowance resetting every `window` seconds), and `SlidingWindow` (weighted request log over a rolling window)
- Lazy, clock-driven accounting with `time.monotonic()` — budgets are recomputed on access, so there are no background threads to schedule, drift, or crash
- Thread-safe under contention: a per-entry lock guards each key's accounting, a creation lock guards table mutation, and eviction is lossless (entries are removed only when indistinguishable from freshly created ones)
- Bounded memory: the entry table is capped at `max_size`, with idle entries evicted on demand and new keys denied only when the table is full of genuinely active ones
- Hardened inputs: capacities, rates, windows, and per-request costs must be positive and finite — `NaN`/`inf` are rejected at the door, and float budgets carry an epsilon so exact-capacity spends never lose to rounding
- Library-grade logging (module logger + `NullHandler`): denials stay quiet, evictions log at DEBUG, a full table warns

**Note:** limits are enforced per process. Multiple server workers each enforce their own independent limit; a shared store (e.g. Redis) is required for a global limit.

---

## Structure

```
ComeWithMe/
│
├── RateLimiter/
│   ├── rlimiter.py      # Entry dataclasses, abstract RateLimiter + four algorithm implementations
│   ├── test.py          # 53-test suite: contracts, timing, concurrency hammers, overflow/extremes
│   └── README.md
```

---

## Usage

```python
from rlimiter import TokenBucket

limiter = TokenBucket(capacity=100, token_rate=10.0, max_size=10_000)

if limiter.process_request(user_id, cost=1.0):
    ...  # serve the request
else:
    ...  # deny (HTTP 429)
```

---

## Running the Tests

```bash
cd RateLimiter
python test.py -v
```

53 tests covering the base-class contract, per-algorithm semantics and timing, barrier-stampede concurrency hammers, eviction churn, and overflow/extreme-input handling. Runs in about 6 seconds.

**Requirements:** Python 3.10+ (standard library only)
