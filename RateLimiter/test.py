''' Test suite for rlimiter.py. Covers the RateLimiter base machinery and all
    four algorithm implementations.

    Run: python3 test.py -v

    Timing-sensitive tests use small windows/rates with generous margins;
    total runtime is a few seconds.
'''

import time
import threading
import unittest
from collections import deque

from rlimiter import (RateLimiter, TokenBucket, BucketEntry, GCRABucket, GCRAEntry,
                      FixedWindow, FWindowEntry, SlidingWindow, SWindowEntry)


def make_slow(capacity=5.0, max_size=10):
    ''' One fresh-instance factory per algorithm, tuned so refill/reset is
        negligible during a test (buckets barely refill; windows never roll).
    '''
    return [
        ("TokenBucket",   lambda c=capacity, m=max_size: TokenBucket(capacity=c, max_size=m, token_rate=1e-6)),
        ("GCRABucket",    lambda c=capacity, m=max_size: GCRABucket(capacity=c, max_size=m, rate=1e-6)),
        ("FixedWindow",   lambda c=capacity, m=max_size: FixedWindow(capacity=c, max_size=m, window=1000)),
        ("SlidingWindow", lambda c=capacity, m=max_size: SlidingWindow(capacity=c, max_size=m, window=1000)),
    ]


class TestAbstractBase(unittest.TestCase):
    ''' The RateLimiter ABC itself. '''

    def test_cannot_instantiate_abc(self):
        with self.assertRaises(TypeError):
            RateLimiter(raw_keys=None, capacity=1, max_size=1, key_hash=None)

    def test_incomplete_subclass_rejected(self):
        class Incomplete(RateLimiter):
            def _try_acquire(self, entry, cost):
                return True
        with self.assertRaises(TypeError):
            Incomplete(raw_keys=None, capacity=1, max_size=1, key_hash=None)


class TestConstructionValidation(unittest.TestCase):
    ''' Constructor parameter validation, base and subclass. '''

    def test_non_positive_capacity_rejected(self):
        for name, make in make_slow():
            with self.subTest(algorithm=name):
                with self.assertRaises(ValueError):
                    type(make())(capacity=0)
                with self.assertRaises(ValueError):
                    type(make())(capacity=-1)

    def test_non_positive_max_size_rejected(self):
        with self.assertRaises(ValueError):
            TokenBucket(max_size=0)

    def test_non_positive_algorithm_params_rejected(self):
        with self.assertRaises(ValueError):
            TokenBucket(token_rate=0)
        with self.assertRaises(ValueError):
            GCRABucket(rate=0)
        with self.assertRaises(ValueError):
            FixedWindow(window=0)
        with self.assertRaises(ValueError):
            SlidingWindow(window=-1)


class TestPreRegistration(unittest.TestCase):
    ''' raw_keys handling in the base __init__. '''

    def test_preregistered_keys_create_entries(self):
        for name, make in make_slow():
            with self.subTest(algorithm=name):
                lim = type(make())(raw_keys=["a", "b"], capacity=5, max_size=10)
                self.assertEqual(len(lim), 2)
                self.assertTrue(lim.process_request("a"))

    def test_duplicate_raw_keys_deduplicated(self):
        lim = TokenBucket(raw_keys=["a", "a", "b"], max_size=2)
        self.assertEqual(len(lim), 2)

    def test_too_many_preregistered_keys_rejected(self):
        with self.assertRaises(ValueError):
            TokenBucket(raw_keys=["a", "b", "c"], max_size=2)

    def test_preregistration_counts_raw_keys(self):
        ''' Design decision: the max_size check counts unique RAW keys. A
            key_hash that collapses distinct raw keys is the caller's fault
            (a hash should not collide), so 3 raw keys at max_size=2 are
            rejected even though they would produce a single entry.
        '''
        with self.assertRaises(ValueError):
            TokenBucket(raw_keys=["u1", "u2", "u3"], max_size=2,
                        key_hash=lambda s: "same")


class TestProcessRequestContract(unittest.TestCase):
    ''' The public API contract, uniform across algorithms. '''

    def test_non_positive_cost_raises(self):
        for name, make in make_slow():
            with self.subTest(algorithm=name):
                lim = make()
                with self.assertRaises(ValueError):
                    lim.process_request("u", cost=0)
                with self.assertRaises(ValueError):
                    lim.process_request("u", cost=-1)

    def test_cost_above_capacity_always_denied(self):
        for name, make in make_slow(capacity=5):
            with self.subTest(algorithm=name):
                self.assertFalse(make().process_request("u", cost=6))

    def test_cost_equal_capacity_allowed_when_fresh(self):
        for name, make in make_slow(capacity=5):
            with self.subTest(algorithm=name):
                self.assertTrue(make().process_request("u", cost=5))

    def test_denied_request_consumes_nothing(self):
        for name, make in make_slow(capacity=5):
            with self.subTest(algorithm=name):
                lim = make()
                self.assertFalse(lim.process_request("u", cost=6))  # denied
                self.assertTrue(lim.process_request("u", cost=5))   # budget intact


class TestCapacityEnforcement(unittest.TestCase):
    ''' A burst of 2x capacity admits exactly capacity. '''

    def test_burst_admits_exactly_capacity(self):
        for name, make in make_slow(capacity=5):
            with self.subTest(algorithm=name):
                lim = make()
                allowed = sum(lim.process_request("u") for _ in range(10))
                self.assertEqual(allowed, 5)


class TestRefillAndReset(unittest.TestCase):
    ''' Time-based recovery per algorithm. '''

    def test_token_bucket_refills_at_rate(self):
        lim = TokenBucket(capacity=5, token_rate=10.0, max_size=10)
        for _ in range(5):
            lim.process_request("u")
        self.assertFalse(lim.process_request("u"))
        time.sleep(0.35)                                   # ~3.5 tokens back
        self.assertTrue(lim.process_request("u", cost=3))
        self.assertFalse(lim.process_request("u", cost=3))  # only ~0.5 left

    def test_gcra_refills_at_rate(self):
        lim = GCRABucket(capacity=5, rate=10.0, max_size=10)
        for _ in range(5):
            lim.process_request("u")
        self.assertFalse(lim.process_request("u"))
        time.sleep(0.35)
        self.assertTrue(lim.process_request("u", cost=3))
        self.assertFalse(lim.process_request("u", cost=3))

    def test_token_bucket_never_overfills(self):
        lim = TokenBucket(capacity=3, token_rate=50.0, max_size=10)
        for _ in range(3):
            lim.process_request("u")
        time.sleep(0.2)                                    # 10 tokens earned, clamps to 3
        allowed = sum(lim.process_request("u") for _ in range(5))
        self.assertEqual(allowed, 3)

    def test_fixed_window_resets_after_window(self):
        lim = FixedWindow(capacity=3, window=0.2, max_size=10)
        allowed = sum(lim.process_request("u") for _ in range(5))
        self.assertEqual(allowed, 3)
        time.sleep(0.25)
        self.assertTrue(lim.process_request("u"))

    def test_sliding_window_slides(self):
        lim = SlidingWindow(capacity=3, window=0.6, max_size=10)
        allowed = sum(lim.process_request("u") for _ in range(3))
        self.assertEqual(allowed, 3)
        time.sleep(0.2)
        self.assertFalse(lim.process_request("u"))          # originals still in window
        time.sleep(0.5)                                     # originals aged out
        self.assertTrue(lim.process_request("u"))


class TestWindowSemantics(unittest.TestCase):
    ''' Documented window behaviors: FW boundary burst, SW weighted budget. '''

    def test_fixed_window_allows_2x_across_boundary(self):
        ''' Characterization of the documented caveat, not a bug. '''
        lim = FixedWindow(capacity=3, window=0.4, max_size=10)
        first = sum(lim.process_request("u") for _ in range(3))
        time.sleep(0.45)
        second = sum(lim.process_request("u") for _ in range(3))
        self.assertEqual((first, second), (3, 3))           # 6 in under a second

    def test_sliding_window_weighted_costs(self):
        lim = SlidingWindow(capacity=3, window=1000, max_size=10)
        self.assertTrue(lim.process_request("u", cost=2))
        self.assertFalse(lim.process_request("u", cost=2))  # remaining is 1
        self.assertTrue(lim.process_request("u", cost=1))

    def test_sliding_window_restores_cost_on_trim(self):
        lim = SlidingWindow(capacity=3, window=0.3, max_size=10)
        self.assertTrue(lim.process_request("u", cost=2))
        self.assertTrue(lim.process_request("u", cost=1))
        self.assertFalse(lim.process_request("u", cost=1))
        time.sleep(0.35)                                    # both spends age out
        self.assertTrue(lim.process_request("u", cost=3))   # full budget restored


class TestEquivalence(unittest.TestCase):
    ''' GCRA is admission-equivalent to TokenBucket. '''

    def test_gcra_matches_token_bucket_on_mixed_costs(self):
        tb = TokenBucket(capacity=3, token_rate=1e-6, max_size=10)
        gb = GCRABucket(capacity=3, rate=1e-6, max_size=10)
        seq = [1, 1, 0.5, 0.4, 0.2, 1, 0.05]
        tb_res = [tb.process_request("k", cost=c) for c in seq]
        gb_res = [gb.process_request("k", cost=c) for c in seq]
        self.assertEqual(tb_res, gb_res)


class TestExpiryPredicates(unittest.TestCase):
    ''' _is_expired per algorithm, on synthetic entries (no sleeps). '''

    def test_token_bucket_expiry_at_full_refill_horizon(self):
        lim = TokenBucket(capacity=5, token_rate=10.0)      # horizon = 0.5s
        entry = BucketEntry(tokens=0, last_updated=1000.0)
        self.assertFalse(lim._is_expired(entry, 1000.4))
        self.assertTrue(lim._is_expired(entry, 1000.5))

    def test_gcra_expiry_when_debt_paid(self):
        lim = GCRABucket(capacity=5, rate=10.0)
        entry = GCRAEntry(last_updated=0.0, tat=1000.0)
        self.assertFalse(lim._is_expired(entry, 999.9))
        self.assertTrue(lim._is_expired(entry, 1000.0))

    def test_fixed_window_expiry_after_window(self):
        lim = FixedWindow(capacity=5, window=30.0)
        entry = FWindowEntry(last_updated=1000.0, remaining=0)
        self.assertFalse(lim._is_expired(entry, 1029.9))
        self.assertTrue(lim._is_expired(entry, 1030.0))

    def test_sliding_window_expiry_empty_or_aged(self):
        lim = SlidingWindow(capacity=5, window=30.0)
        empty = SWindowEntry(last_updated=0.0, timestamps=deque(), remaining=5)
        self.assertTrue(lim._is_expired(empty, 1.0))
        busy = SWindowEntry(last_updated=0.0,
                            timestamps=deque([(1000.0, 1.0)]), remaining=4)
        self.assertFalse(lim._is_expired(busy, 1029.0))
        self.assertTrue(lim._is_expired(busy, 1030.1))


class TestEvictionBehavior(unittest.TestCase):
    ''' max_size enforcement and idle eviction through the public API. '''

    def test_full_table_of_fresh_entries_denies_new_key(self):
        for name, make in make_slow(capacity=5, max_size=2):
            with self.subTest(algorithm=name):
                lim = make()
                lim.process_request("a")
                lim.process_request("b")
                self.assertFalse(lim.process_request("c"))
                self.assertEqual(len(lim), 2)

    def test_full_table_logs_warning(self):
        lim = TokenBucket(capacity=5, max_size=1, token_rate=1e-6)
        lim.process_request("a")
        with self.assertLogs("rlimiter", level="WARNING"):
            lim.process_request("b")

    def test_idle_entry_evicted_to_admit_new_key(self):
        lim = TokenBucket(capacity=1, token_rate=10.0, max_size=1)  # horizon 0.1s
        lim.process_request("a")
        time.sleep(0.15)
        with self.assertLogs("rlimiter", level="DEBUG"):
            self.assertTrue(lim.process_request("b"))
        self.assertEqual(len(lim), 1)

    def test_untouched_gcra_entry_is_immediately_evictable(self):
        ''' Characterization: a pre-registered, never-used GCRA entry has zero
            debt and is fresh-equivalent, so it may be evicted at once —
            unlike TokenBucket, whose fresh entries are protected for the
            full refill horizon.
        '''
        gb = GCRABucket(raw_keys=["a"], capacity=5, rate=1e-6, max_size=1)
        self.assertTrue(gb.process_request("b"))            # "a" evicted
        tb = TokenBucket(raw_keys=["a"], capacity=5, token_rate=1e-6, max_size=1)
        self.assertFalse(tb.process_request("b"))           # "a" protected


class TestKeyHashing(unittest.TestCase):
    ''' key_hash routing in the base class. '''

    def test_hashed_keys_share_one_budget(self):
        lim = TokenBucket(capacity=2, max_size=10, token_rate=1e-6,
                          key_hash=lambda s: s.lower())
        self.assertTrue(lim.process_request("USER"))
        self.assertTrue(lim.process_request("user"))
        self.assertFalse(lim.process_request("User"))
        self.assertEqual(len(lim), 1)

    def test_identity_hash_by_default(self):
        lim = TokenBucket(capacity=1, max_size=10, token_rate=1e-6)
        self.assertTrue(lim.process_request("a"))
        self.assertTrue(lim.process_request("b"))           # distinct budgets
        self.assertEqual(len(lim), 2)


class TestConcurrency(unittest.TestCase):
    ''' Mutual exclusion and race-safe creation under thread contention. '''

    def _hammer_one_key(self, lim, threads=8, per_thread=50):
        results = []
        def worker():
            results.append(sum(lim.process_request("shared")
                               for _ in range(per_thread)))
        ts = [threading.Thread(target=worker) for _ in range(threads)]
        for t in ts: t.start()
        for t in ts: t.join()
        return sum(results)

    def test_same_key_admits_exactly_capacity(self):
        for name, make in make_slow(capacity=100, max_size=10):
            with self.subTest(algorithm=name):
                self.assertEqual(self._hammer_one_key(make()), 100)

    def test_distinct_keys_capped_at_max_size(self):
        for name, make in make_slow(capacity=5, max_size=5):
            with self.subTest(algorithm=name):
                lim = make()
                results = []
                def worker(i):
                    results.append(lim.process_request(f"key-{i}"))
                ts = [threading.Thread(target=worker, args=(i,)) for i in range(20)]
                for t in ts: t.start()
                for t in ts: t.join()
                self.assertEqual(sum(results), 5)
                self.assertEqual(len(lim), 5)

    def test_eviction_stress_never_raises(self):
        ''' Creation, trimming, and eviction racing across threads must never
            crash (the ghost race is documented as benign, not exception-free
            by accident).
        '''
        lim = SlidingWindow(capacity=3, window=0.02, max_size=2)
        errors = []
        def worker(seed):
            try:
                for i in range(200):
                    lim.process_request(f"key-{(seed + i) % 6}")
            except Exception as e:                          # pragma: no cover
                errors.append(e)
        ts = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
        for t in ts: t.start()
        for t in ts: t.join()
        self.assertEqual(errors, [])


class TestConcurrencyHammer(unittest.TestCase):
    ''' High-contention hammers that push each limiter to its exact limits:
        simultaneous stampedes, full-table churn, mixed costs, and sustained
        load across refills and window rolls.
    '''

    THREADS = 8

    def _run_threads(self, n, target):
        ts = [threading.Thread(target=target, args=(i,)) for i in range(n)]
        for t in ts: t.start()
        for t in ts: t.join()

    def test_stampede_on_single_new_key(self):
        ''' Threads released by a barrier onto the same brand-new key:
            exactly capacity admitted, exactly one entry created.
        '''
        for name, make in make_slow(capacity=100, max_size=10):
            with self.subTest(algorithm=name):
                lim = make()
                barrier = threading.Barrier(self.THREADS)
                counts = [0] * self.THREADS
                def worker(i):
                    barrier.wait()
                    counts[i] = sum(lim.process_request("hot") for _ in range(50))
                self._run_threads(self.THREADS, worker)
                self.assertEqual(sum(counts), 100)
                self.assertEqual(len(lim), 1)

    def test_stampede_on_distinct_keys_with_small_table(self):
        ''' 24 threads, 24 distinct keys, max_size=6, simultaneous start:
            exactly max_size requests admitted and entries created.
        '''
        for name, make in make_slow(capacity=5, max_size=6):
            with self.subTest(algorithm=name):
                lim = make()
                n = 24
                barrier = threading.Barrier(n)
                results = [False] * n
                def worker(i):
                    barrier.wait()
                    results[i] = lim.process_request(f"key-{i}")
                self._run_threads(n, worker)
                self.assertEqual(sum(results), 6)
                self.assertEqual(len(lim), 6)

    def test_every_key_admits_exactly_capacity(self):
        ''' All threads hammer ALL keys interleaved: each key must admit
            exactly its own capacity — no leakage between per-key budgets.
        '''
        keys = [f"key-{i}" for i in range(5)]
        for name, make in make_slow(capacity=40, max_size=10):
            with self.subTest(algorithm=name):
                lim = make()
                per_thread = [dict.fromkeys(keys, 0) for _ in range(self.THREADS)]
                def worker(i):
                    for _ in range(15):                      # 120 attempts/key total
                        for k in keys:
                            if lim.process_request(k):
                                per_thread[i][k] += 1
                self._run_threads(self.THREADS, worker)
                for k in keys:
                    self.assertEqual(sum(d[k] for d in per_thread), 40,
                                     f"budget leak on {k}")

    def test_mixed_costs_never_over_admit(self):
        ''' Concurrent mixed-size costs against one budget: total admitted
            cost must never exceed capacity, and must fill it to within one
            largest-cost of full.
        '''
        costs = [2.0, 1.0, 0.5]
        for name, make in make_slow(capacity=60, max_size=10):
            with self.subTest(algorithm=name):
                lim = make()
                admitted = [0.0] * self.THREADS
                def worker(i):
                    for j in range(40):
                        c = costs[(i + j) % len(costs)]
                        if lim.process_request("shared", cost=c):
                            admitted[i] += c
                self._run_threads(self.THREADS, worker)
                total = sum(admitted)
                self.assertLessEqual(total, 60 + 1e-6)
                self.assertGreater(total, 60 - 2.0)

    def test_refill_under_contention_stays_rate_bounded(self):
        ''' Buckets refilling while hammered flat out: admissions must drain
            the initial burst but never exceed capacity + rate x elapsed.
        '''
        for name, ctor in [
                ("TokenBucket", lambda: TokenBucket(capacity=50, token_rate=200.0, max_size=4)),
                ("GCRABucket",  lambda: GCRABucket(capacity=50, rate=200.0, max_size=4))]:
            with self.subTest(algorithm=name):
                lim = ctor()
                admitted = [0] * self.THREADS
                start = time.monotonic()
                deadline = start + 0.4
                def worker(i):
                    while time.monotonic() < deadline:
                        if lim.process_request("hot"):
                            admitted[i] += 1
                self._run_threads(self.THREADS, worker)
                elapsed = time.monotonic() - start
                total = sum(admitted)
                self.assertGreaterEqual(total, 50)
                self.assertLessEqual(total, 50 + 200 * elapsed * 1.05 + 2)

    def test_window_rolls_under_contention_stay_bounded(self):
        ''' Windows rolling while hammered flat out: per-window budgets must
            hold — total admissions bounded by capacity x windows touched.
        '''
        for name, ctor in [
                ("FixedWindow",   lambda: FixedWindow(capacity=20, window=0.1, max_size=4)),
                ("SlidingWindow", lambda: SlidingWindow(capacity=20, window=0.1, max_size=4))]:
            with self.subTest(algorithm=name):
                lim = ctor()
                admitted = [0] * self.THREADS
                start = time.monotonic()
                deadline = start + 0.35
                def worker(i):
                    while time.monotonic() < deadline:
                        if lim.process_request("hot"):
                            admitted[i] += 1
                self._run_threads(self.THREADS, worker)
                elapsed = time.monotonic() - start
                total = sum(admitted)
                self.assertGreaterEqual(total, 21)           # rolled at least once
                self.assertLessEqual(total, 20 * (elapsed / 0.1 + 2))

    def test_table_never_exceeds_max_size_during_eviction_churn(self):
        ''' A monitor thread samples table size continuously while workers
            force constant create/evict churn: the max_size invariant must
            hold at every sampled instant, with no exceptions raised.
        '''
        configs = [
            ("TokenBucket",   lambda: TokenBucket(capacity=1, token_rate=100.0, max_size=3)),
            ("GCRABucket",    lambda: GCRABucket(capacity=1, rate=100.0, max_size=3)),
            ("FixedWindow",   lambda: FixedWindow(capacity=1, window=0.01, max_size=3)),
            ("SlidingWindow", lambda: SlidingWindow(capacity=1, window=0.01, max_size=3)),
        ]
        for name, ctor in configs:
            with self.subTest(algorithm=name):
                lim = ctor()
                errors, max_seen = [], [0]
                stop = threading.Event()
                def monitor():
                    while not stop.is_set():
                        max_seen[0] = max(max_seen[0], len(lim))
                def worker(i):
                    try:
                        for j in range(300):
                            lim.process_request(f"key-{(i * 7 + j) % 12}")
                    except Exception as e:                   # pragma: no cover
                        errors.append(e)
                mon = threading.Thread(target=monitor)
                mon.start()
                self._run_threads(6, worker)
                stop.set()
                mon.join()
                self.assertEqual(errors, [])
                self.assertLessEqual(max_seen[0], 3)


class TestFloatPrecision(unittest.TestCase):
    ''' Exact-capacity sequences of fractional costs. '''

    def test_exact_capacity_float_costs(self):
        ''' capacity=0.3 should admit exactly three cost=0.1 requests. '''
        for name, make in make_slow(capacity=0.3):
            with self.subTest(algorithm=name):
                lim = make()
                results = [lim.process_request("k", cost=0.1) for _ in range(3)]
                self.assertEqual(results, [True, True, True])


class TestOverflowAndExtremes(unittest.TestCase):
    ''' Pushes the limiters PAST their limits: saturation at scale, repeated
        exhaust/recover cycles, unbounded log growth, and pathological float
        inputs (inf/NaN) that a public API must survive.
    '''

    def test_massive_burst_admits_exactly_capacity(self):
        ''' 10,000 attempts against capacity 25: exactly 25 admitted —
            saturation at 400x overload must not drift by even one request.
        '''
        for name, make in make_slow(capacity=25):
            with self.subTest(algorithm=name):
                lim = make()
                allowed = sum(lim.process_request("u") for _ in range(10_000))
                self.assertEqual(allowed, 25)

    def test_repeated_exhaust_recover_cycles_no_drift(self):
        ''' Five full exhaust -> recover -> exhaust cycles: every cycle must
            admit exactly capacity again — no residue or drift across cycles.
        '''
        cycled = [
            ("TokenBucket",   lambda: TokenBucket(capacity=10, token_rate=1000.0, max_size=4)),
            ("GCRABucket",    lambda: GCRABucket(capacity=10, rate=1000.0, max_size=4)),
            ("FixedWindow",   lambda: FixedWindow(capacity=10, window=0.05, max_size=4)),
            ("SlidingWindow", lambda: SlidingWindow(capacity=10, window=0.05, max_size=4)),
        ]
        for name, ctor in cycled:
            with self.subTest(algorithm=name):
                lim = ctor()
                for cycle in range(5):
                    allowed = sum(lim.process_request("u") for _ in range(20))
                    self.assertEqual(allowed, 10, f"cycle {cycle}")
                    time.sleep(0.06)                    # full recovery

    def test_sliding_window_log_growth_under_tiny_costs(self):
        ''' The documented memory bound, pushed to its edge: capacity 50 at
            cost 0.01 admits exactly 5,000 requests and the log holds exactly
            that many records before denial kicks in.
        '''
        lim = SlidingWindow(capacity=50, window=1000, max_size=4)
        allowed = sum(lim.process_request("k", cost=0.01) for _ in range(6000))
        self.assertEqual(allowed, 5000)
        self.assertEqual(len(lim.entries["k"].timestamps), 5000)

    def test_infinite_cost_rejected_without_poisoning(self):
        ''' Design decision: non-finite costs are rejected with ValueError
            (before any entry is touched). A normal burst afterwards still
            admits exactly capacity.
        '''
        for name, make in make_slow(capacity=5):
            with self.subTest(algorithm=name):
                lim = make()
                with self.assertRaises(ValueError):
                    lim.process_request("u", cost=float("inf"))
                allowed = sum(lim.process_request("u") for _ in range(10))
                self.assertEqual(allowed, 5)

    def test_infinite_capacity_rejected_at_construction(self):
        ''' Design decision: capacity must be finite — "unlimited" is
            expressed by not attaching a limiter, not by capacity=inf
            (which would also grow SlidingWindow logs without bound).
        '''
        ctors = [
            ("TokenBucket",   lambda: TokenBucket(capacity=float("inf"), token_rate=1.0)),
            ("GCRABucket",    lambda: GCRABucket(capacity=float("inf"), rate=1.0)),
            ("FixedWindow",   lambda: FixedWindow(capacity=float("inf"), window=30)),
            ("SlidingWindow", lambda: SlidingWindow(capacity=float("inf"), window=30)),
        ]
        for name, ctor in ctors:
            with self.subTest(algorithm=name):
                with self.assertRaises(ValueError):
                    ctor()

    def test_nan_cost_rejected(self):
        ''' cost=NaN passes a `cost <= 0` check (all NaN comparisons are
            False), so it must be rejected explicitly like other bad costs.
        '''
        for name, make in make_slow(capacity=5):
            with self.subTest(algorithm=name):
                with self.assertRaises(ValueError):
                    make().process_request("u", cost=float("nan"))

    def test_nan_cost_cannot_bypass_limit(self):
        ''' Even if a NaN cost slips past validation, it must not corrupt the
            entry: a burst afterwards must still admit exactly capacity.
        '''
        for name, make in make_slow(capacity=5):
            with self.subTest(algorithm=name):
                lim = make()
                try:
                    lim.process_request("u", cost=float("nan"))
                except ValueError:
                    pass                                # rejection also fine
                allowed = sum(lim.process_request("u") for _ in range(10))
                self.assertEqual(allowed, 5)

    def test_nan_capacity_rejected_at_construction(self):
        ''' capacity=NaN passes a `capacity <= 0` check the same way; the
            constructor must reject it before it poisons every entry.
        '''
        ctors = [
            ("TokenBucket",   lambda: TokenBucket(capacity=float("nan"))),
            ("GCRABucket",    lambda: GCRABucket(capacity=float("nan"))),
            ("FixedWindow",   lambda: FixedWindow(capacity=float("nan"))),
            ("SlidingWindow", lambda: SlidingWindow(capacity=float("nan"))),
        ]
        for name, ctor in ctors:
            with self.subTest(algorithm=name):
                with self.assertRaises(ValueError):
                    ctor()

    def test_huge_finite_values_stay_exact(self):
        ''' A 1e12 budget spent in one 1e12-cost request: admitted once,
            then everything is denied — no overflow, no wraparound.
        '''
        for name, make in make_slow(capacity=1e12):
            with self.subTest(algorithm=name):
                lim = make()
                self.assertTrue(lim.process_request("u", cost=1e12))
                self.assertFalse(lim.process_request("u", cost=1e12))
                self.assertFalse(lim.process_request("u", cost=1))


if __name__ == "__main__":
    unittest.main(verbosity=2)
