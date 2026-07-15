''' In-process, thread-safe rate limiters.

    An abstract base (RateLimiter) handles per-key entry storage, race-safe
    entry creation, and lossless idle eviction. Algorithm implementations:
        - TokenBucket: tokens refill at token_rate; bursts up to capacity.
        - GCRABucket: leaky bucket via virtual scheduling (GCRA).
        - FixedWindow: per-key allowance that resets every window seconds.
        - SlidingWindow: weighted request log over a rolling window.

    Note: limits are enforced per process. Multiple server workers each
    enforce their own independent limit; a shared store (e.g. Redis) is
    required for a global limit.
'''

import time
import logging
import math
from collections import deque
from abc import ABC, abstractmethod
from typing import Optional, Callable
from dataclasses import dataclass, field
from threading import Lock

# Logging Support
logger = logging.getLogger(__name__)
logger.addHandler(logging.NullHandler())

# Constants
DEFAULT_CAPACITY = 1000
MAX_SIZE = 100
_EPS = 1e-9   # tolerance for accumulated float error in stored budgets

# Rate Limiter Entry
@dataclass(slots=True)
class RateLimiterEntry:
    ''' Base per-key entry: last touch timestamp and per-entry lock. '''
    last_updated: float
    lock: Lock = field(default_factory=Lock)


# Rate Limiter
class RateLimiter(ABC):
    ''' Abstract class for rate limiters. Subclasses implement
        _create_entry_item, _is_expired, and _try_acquire.

        Params:
            raw_keys (list[str]): list of raw unhashed keys to add to rate limiter.
            capacity (float): rate/token capacity.
            max_size (int): max size of rate limiter entries.
            key_hash (str) -> str: hash algorithm for requester key. Defaults to Identity.

        Fields:
            capacity (float).
            max_size (int).
            key_hash (str) -> str.
            entries (dict[str, RateLimiterEntry]): maps a hashed key to an entry object.
            creation_lock (Lock): lock to create a new entry after instantiation.
    '''

    def __init__(self, raw_keys: list[str] | None, capacity: float, max_size: int,
                key_hash: Optional[Callable[[str], str]]):
        if not math.isfinite(capacity) or capacity <= 0 or max_size <= 0:
            raise ValueError(f"Capacity and max_size must be positive.")
        elif raw_keys and len(set(raw_keys)) > max_size:
            raise ValueError(f"Pre-registered keys exceed max size {max_size}")

        self.capacity: float = capacity
        self.max_size: int = max_size
        self.key_hash: Callable[[str], str] = key_hash if key_hash else lambda x: x
        self.entries: dict[str, RateLimiterEntry] = {} # maps key : entry
        self.creation_lock: Lock = Lock()

        with self.creation_lock:
            for key in (raw_keys or []):
                self.entries[self.key_hash(key)] = self._create_entry_item()

    @abstractmethod
    def _create_entry_item(self) -> RateLimiterEntry:
        ''' Creates a new rate limiter entry item. Creation lock must be acquired before use. '''
        pass

    @abstractmethod
    def _is_expired(self, entry: RateLimiterEntry, now: float) -> bool:
        ''' Used for eviction of idle entries. Returns True if an entry has expired. '''
        pass

    @abstractmethod
    def _try_acquire(self, entry: RateLimiterEntry, cost: float) -> bool:
        ''' Attempts to acquire a request for entry entry at cost cost. '''
        pass

    def _get_entry(self, key: str) -> Optional[RateLimiterEntry]:
        ''' Getter for the entry for key key in rate limiter. '''
        return self.entries.get(key)
    
    def _evict_idle(self):
        ''' Evicts all entries expired per self._is_expired. Creation lock must be acquired before use.

            Note: Race condition possible for existing idle thread to use up to
            self.capacity capacity from a deleted entry. Worst case is x2 usage, negligible.
        '''
        now = time.monotonic()
        to_evict = [key for key, entry in self.entries.items() if self._is_expired(entry=entry, now=now)]
        
        for key in to_evict:
            del self.entries[key]
        if to_evict:
            logger.debug("evicted %d idle entries", len(to_evict))
    
    def _find_entry(self, key: str) -> Optional[RateLimiterEntry]:
        ''' Finds the corresponding entry for key key. Attempts to create a new entry for key
            if doesn't exist. Returns the entry of key key on success.
        '''
        entry = self._get_entry(key)

        # lazy load check
        if entry is not None: 
            return entry

        with self.creation_lock:
            entry = self._get_entry(key) 
            if entry is not None: # second check; concurrency 
                return entry
            if len(self.entries) >= self.max_size:
                self._evict_idle()
                if len(self.entries) >= self.max_size:
                    logger.warning("entry table full (%d); denying new key", self.max_size)
                    return None
            entry = self._create_entry_item()
            self.entries[key] = entry
            return entry
    
    def process_request(self, user_key: str, cost: float = 1.0) -> bool:
        ''' Processes whether a request from key user_key with cost cost is successful.
            Note: a single request with cost > capacity can never succeed.

            Raises:
                ValueError: if cost is not positive.
        '''
        if not math.isfinite(cost) or cost <= 0:
            raise ValueError(f"Requested cost {cost} for user key {user_key} must be positive.")
        key = self.key_hash(user_key)

        entry = self._find_entry(key)
        if entry is None:
            return False
        
        return self._try_acquire(entry=entry, cost=cost)

    def __len__(self):
        return len(self.entries)

##################### Algorithm Implementations #####################

# data type for token bucket rate limiter
@dataclass(slots=True, kw_only=True)
class BucketEntry(RateLimiterEntry):
    tokens: float

# Token Bucket + refill algorithm 
class TokenBucket(RateLimiter):
    ''' Token Bucket Rate Limiter.

        EntryType: BucketEntry.

        Params:
            [Optional] token_rate (float): Token regen rate per second. Defaults to 5/sec.

        Fields:
            token_rate (float): Token regen rate per second.
    '''

    def __init__(self, raw_keys = None, capacity = DEFAULT_CAPACITY,
                 max_size: int = MAX_SIZE, key_hash = None, token_rate: float = 5.0):
        if not math.isfinite(token_rate) or token_rate <= 0:
            raise ValueError(f"Token rate must be positive value.")
        
        super().__init__(raw_keys=raw_keys, capacity=capacity,
                         max_size=max_size, key_hash=key_hash)
        self.token_rate: float = token_rate # token rate per second

    def _create_entry_item(self) -> BucketEntry:
        return BucketEntry(tokens=self.capacity, last_updated=time.monotonic())
    
    def _is_expired(self, entry, now):
        return now - entry.last_updated >= self.capacity / self.token_rate
    
    def _try_acquire(self, entry, cost):
        with entry.lock:
            now = time.monotonic()
            elapsed = now - entry.last_updated
            entry.tokens = min(self.capacity, entry.tokens + elapsed * self.token_rate)
            entry.last_updated = now

            if entry.tokens - cost >= 0:
                entry.tokens -= cost
                return True
            return False


# data type for leaky bucket GCRA
@dataclass(slots=True, kw_only=True)
class GCRAEntry(RateLimiterEntry):
    tat: float # theoretical arrival time; expiry reads this, not last_updated

# GCRA (Leaky Bucket) Rate Limiter
class GCRABucket(RateLimiter):
    ''' Leaky bucket via virtual scheduling (GCRA).
        Admission-equivalent to TokenBucket; per-key state is one timestamp. 
    
        EntryType: GCRAEntry.

        Params:
            [Optional] rate (float): Rate of leak per second. Defaults to 5/sec.

        Fields:
            emission_interval (float): seconds per unit cost.
            burst_tolerance (float): full bucket in seconds.

        Note: burst_tolerance = capacity * emission_interval, so capacity is
        the max cost admissible from idle (classic ATM GCRA uses (capacity - 1) * T).
    '''

    def __init__(self, raw_keys = None, capacity = DEFAULT_CAPACITY,
                 max_size = MAX_SIZE, key_hash = None, rate: float = 5.0):
        if not math.isfinite(rate) or rate <= 0:
            raise ValueError(f"Rate must be positive, got {rate}.")
        super().__init__(raw_keys=raw_keys, capacity=capacity,
                         max_size=max_size, key_hash=key_hash)
        
        self.emission_interval: float = 1.0 / rate                  
        self.burst_tolerance: float = capacity * self.emission_interval

    def _create_entry_item(self) -> GCRAEntry:
        now = time.monotonic()
        return GCRAEntry(last_updated=now, tat=now)

    def _is_expired(self, entry, now):
        return entry.tat <= now

    def _try_acquire(self, entry, cost):
        increment = cost * self.emission_interval

        with entry.lock:
            now = time.monotonic()
            new_tat = max(entry.tat, now) + increment
            
            if new_tat - now <= self.burst_tolerance:
                entry.tat = new_tat
                entry.last_updated = now
                return True
            return False


# data type for fixed window rate limiter
@dataclass(slots=True, kw_only=True)
class FWindowEntry(RateLimiterEntry):
    remaining: float # remaining room of entry

class FixedWindow(RateLimiter):
    ''' Fixed Window Rate Limiter.

        EntryType: FWindowEntry.

        Params:
            [Optional] window (float): Window resets every x seconds. Defaults to 30.

        Fields:
            window (float): Window length in seconds.

        Note: allows up to 2x capacity across a window boundary (end of one
        window + start of the next).
    '''

    def __init__(self, raw_keys = None, capacity = DEFAULT_CAPACITY,
                 max_size: int = MAX_SIZE, key_hash = None, window: float = 30):
        if not math.isfinite(window) or window <= 0:
            raise ValueError(f"Window reset must be positive value.")

        super().__init__(raw_keys=raw_keys, capacity=capacity,
                         max_size=max_size, key_hash=key_hash)
        self.window: float = window 

    def _create_entry_item(self):
        return FWindowEntry(last_updated=time.monotonic(), remaining=self.capacity)

    def _is_expired(self, entry, now):
        return now - entry.last_updated >= self.window

    def _try_acquire(self, entry, cost):
        with entry.lock:
            now = time.monotonic()
            elapsed = now - entry.last_updated
            
            if elapsed >= self.window:
                entry.remaining = self.capacity
                entry.last_updated = now
            if entry.remaining >= cost - _EPS:
                entry.remaining -= cost
                return True
            return False


# data type for sliding window rate limiter
@dataclass(slots=True, kw_only=True)
class SWindowEntry(RateLimiterEntry):
    timestamps: deque[tuple[float, float]] # queue of request (timestamp, cost)
    remaining: float # remaining cost of an entry

class SlidingWindow(RateLimiter):
    ''' Sliding Window Rate Limiter.

        EntryType: SWindowEntry.

        Params:
            [Optional] window (float): Window time allowed for requests. Defaults to 30.

        Fields:
            window (float): Window time in seconds.

        Note: per-key memory grows with the request log, bounded by
        capacity / min request cost. Inherited last_updated is unused;
        expiry reads the newest log timestamp.
    '''

    def __init__(self, raw_keys = None, capacity = DEFAULT_CAPACITY,
                 max_size: int = MAX_SIZE, key_hash = None, window: float = 30):
        if not math.isfinite(window) or window <= 0:
            raise ValueError(f"Window size must be positive value.")

        super().__init__(raw_keys=raw_keys, capacity=capacity,
                         max_size=max_size, key_hash=key_hash)
        self.window: float = window 

    def _create_entry_item(self):
        return SWindowEntry(last_updated=time.monotonic(), timestamps=deque(), remaining=self.capacity)

    def _is_expired(self, entry, now):
        return len(entry.timestamps) == 0 or now - entry.timestamps[-1][0] >= self.window

    def _try_acquire(self, entry, cost):
        with entry.lock:
            now = time.monotonic()

            # remove all expired timestamps from entry
            while entry.timestamps:
                ts, c = entry.timestamps[0]
                if now - ts < self.window:
                    break
                entry.remaining += c # restore cost
                entry.timestamps.popleft()
            
            if entry.remaining - cost >= -_EPS:
                entry.timestamps.append((now, cost))
                entry.remaining -= cost
                return True
            return False
