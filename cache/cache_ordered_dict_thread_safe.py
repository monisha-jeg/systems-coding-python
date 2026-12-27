from collections import OrderedDict
from dataclasses import dataclass
import threading
import time
from typing import Any, Callable, Optional


# Sentinel used internally so caching `None` as a real value is distinct from a cache miss
MISSING = object()


class InFlightRequest:
    """
    Coordinates concurrent cache misses for the same key (single-flight pattern).
    One leader thread executes `loader_func()` while follower threads wait on `event`.
    """

    def __init__(self):
        self.event = threading.Event()  # Signaled once the leader finishes (success or error)
        self.value: Any = None  # Populated by the leader on success
        self.error: Optional[BaseException] = None  # Populated by the leader on exception

@dataclass
class CacheEntry:
    """Stores a cached value alongside its optional monotonic expiration timestamp."""

    value: Any
    expires_at: Optional[float] = None  # None = never expires


class LRUCacheOrderedDict:
    """
    Thread-safe LRU Cache with TTL, single-flight loading, background cleanup, and metrics.

    Ordering convention:
    - Front (left)  = Least Recently Used (evicted first when no entries are expired)
    - Back  (right) = Most Recently Used (updated on every valid get/put)
    """

    def __init__(
        self,
        capacity: int,
        default_ttl: Optional[float] = None,
        cleanup_interval: Optional[float] = None,
    ):
        if capacity < 1:
            raise ValueError("capacity must be >= 1")
        if default_ttl is not None and default_ttl <= 0:
            raise ValueError("default_ttl must be > 0")
        if cleanup_interval is not None and cleanup_interval <= 0:
            raise ValueError("cleanup_interval must be > 0")

        self.capacity = capacity
        self.default_ttl = default_ttl
        self.cleanup_interval = cleanup_interval
        self.cache: OrderedDict[Any, CacheEntry] = OrderedDict()

        # Mutex protecting all shared cache state, metrics, and inflight map
        self.lock = threading.Lock()

        # Tracks keys currently being loaded by get_or_load() to prevent cache stampedes
        self.inflight: dict[Any, InFlightRequest] = {}

        # Metrics counters
        self.hits = 0
        self.misses = 0
        self.evictions = 0    # Valid LRU entries evicted due to capacity
        self.expirations = 0  # Entries removed because their TTL elapsed

        # Optional background sweeper thread using Event.wait() for instant clean shutdown
        self.stop_event = threading.Event()
        self.cleanup_thread: Optional[threading.Thread] = None
        if cleanup_interval is not None:
            self.cleanup_thread = threading.Thread(
                target=self.cleanup_loop,
                name="LRUCache-Cleanup",
                daemon=True,
            )
            self.cleanup_thread.start()

    def is_expired(self, expires_at: Optional[float], now: float) -> bool:
        """Return True if an expiration timestamp is set and has passed."""
        return expires_at is not None and now >= expires_at

    def get(self, key: Any, default: Any = None) -> Any:
        """Thread-safe lookup. Returns `default` on miss or expiration; marks hit as MRU."""
        with self.lock:
            result = self.get_locked(key)
            return default if result is MISSING else result

    def get_or_load(
        self,
        key: Any,
        loader_func: Callable[[], Any],
        ttl_seconds: Optional[float] = None,
    ) -> Any:
        """
        Return cached value if present; otherwise call `loader_func()` to compute and cache it.

        Stampede protection (single-flight):
        - If multiple threads miss on the same key concurrently, only ONE leader calls
          `loader_func()` (outside the global lock so unrelated keys aren't blocked).
        - All other threads wait on the shared Event and receive the same result or error.
        """
        with self.lock:
            # Fast path: return immediately on cache hit
            cached = self.get_locked(key)
            if cached is not MISSING:
                return cached

            # Check whether another thread is already loading this exact key
            existing = self.inflight.get(key)
            if existing is not None:
                inflight = existing
                is_leader = False
            else:
                inflight = InFlightRequest()
                self.inflight[key] = inflight
                is_leader = True

        # Follower path: wait OUTSIDE self.lock until the leader finishes
        if not is_leader:
            inflight.event.wait()
            if inflight.error is not None:
                raise inflight.error
            return inflight.value

        # Leader path: execute slow loader OUTSIDE self.lock
        try:
            value = loader_func()
            inflight.value = value
            # Store the newly loaded value into the cache before waking followers
            with self.lock:
                self.put_locked(key, value, ttl_seconds=ttl_seconds)
            return value
        except BaseException as exc:
            # Record exception so waiting followers raise it instead of hanging
            inflight.error = exc
            raise
        finally:
            # ALWAYS remove from inflight map and wake followers (prevents deadlocks on error)
            with self.lock:
                self.inflight.pop(key, None)
            inflight.event.set()

    def put(
        self,
        key: Any,
        value: Any,
        ttl_seconds: Optional[float] = None,
    ) -> None:
        """Thread-safe insert/update with optional per-key TTL."""
        with self.lock:
            self.put_locked(key, value, ttl_seconds=ttl_seconds)

    def delete(self, key: Any) -> bool:
        """Thread-safe removal. Returns True only if key existed and was not expired."""
        with self.lock:
            return self.delete_locked(key)

    def get_stats(self) -> dict[str, int]:
        """Return a thread-safe snapshot of cache metrics."""
        with self.lock:
            return {
                "hits": self.hits,
                "misses": self.misses,
                "evictions": self.evictions,
                "expirations": self.expirations,
                "size": len(self.cache),
            }

    def shutdown(self) -> None:
        """Stop the background cleanup thread cleanly (safe to call even if disabled)."""
        self.stop_event.set()
        if self.cleanup_thread is not None:
            self.cleanup_thread.join()

    # --- Internal locked helpers (caller MUST hold self.lock) ---

    def get_locked(self, key: Any) -> Any:
        """Look up `key` while holding self.lock. Returns MISSING sentinel on miss."""
        entry = self.cache.get(key)
        if entry is None:
            self.misses += 1
            return MISSING

        # Lazy expiration check
        if self.is_expired(entry.expires_at, time.monotonic()):
            del self.cache[key]
            self.expirations += 1
            self.misses += 1
            return MISSING

        # Valid hit: move to MRU position in O(1)
        self.cache.move_to_end(key)
        self.hits += 1
        return entry.value

    def put_locked(
        self,
        key: Any,
        value: Any,
        ttl_seconds: Optional[float] = None,
    ) -> None:
        """Insert or update `key` while holding self.lock."""
        now = time.monotonic()
        effective_ttl = ttl_seconds if ttl_seconds is not None else self.default_ttl

        # Non-positive TTL is immediately expired
        if effective_ttl is not None and effective_ttl <= 0:
            self.delete_locked(key)
            return

        expires_at = (now + effective_ttl) if effective_ttl is not None else None

        # Updating an existing key never evicts anything
        if key in self.cache:
            self.cache[key] = CacheEntry(value=value, expires_at=expires_at)
            self.cache.move_to_end(key)
            return

        # When full, evict expired entries BEFORE evicting valid LRU entries
        if len(self.cache) >= self.capacity:
            self.evict_expired_locked(now)

        if len(self.cache) >= self.capacity:
            self.cache.popitem(last=False)
            self.evictions += 1

        self.cache[key] = CacheEntry(value=value, expires_at=expires_at)

    def delete_locked(self, key: Any) -> bool:
        """Delete `key` while holding self.lock."""
        entry = self.cache.pop(key, None)
        if entry is None:
            return False

        if self.is_expired(entry.expires_at, time.monotonic()):
            self.expirations += 1
            return False
        return True

    def evict_expired_locked(self, now: float) -> int:
        """Purge all expired entries while holding self.lock. Returns count removed."""
        expired_keys = [
            key
            for key, entry in self.cache.items()
            if self.is_expired(entry.expires_at, now)
        ]
        for key in expired_keys:
            del self.cache[key]
        self.expirations += len(expired_keys)
        return len(expired_keys)

    def cleanup_loop(self) -> None:
        """Background thread loop: wakes every cleanup_interval to purge expired entries."""
        # Event.wait(timeout) returns True immediately when shutdown() sets stop_event
        while not self.stop_event.wait(timeout=self.cleanup_interval):
            with self.lock:
                self.evict_expired_locked(time.monotonic())