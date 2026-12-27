from collections import OrderedDict
from dataclasses import dataclass
import time
from typing import Any, Optional


@dataclass
class CacheEntry:
    """Stores a cached value alongside its optional monotonic expiration timestamp."""

    value: Any
    expires_at: Optional[float] = None  # None means the entry never expires


class LRUCacheOrderedDict:
    """
    In-memory LRU Cache with TTL backed by OrderedDict.

    Ordering convention:
    - Front (left)  = Least Recently Used (evicted first when no entries are expired)
    - Back  (right) = Most Recently Used (updated on every valid get/put)
    """

    def __init__(self, capacity: int, default_ttl: Optional[float] = None):
        if capacity < 1:
            raise ValueError("capacity must be >= 1")
        if default_ttl is not None and default_ttl <= 0:
            raise ValueError("default_ttl must be > 0")

        self.capacity = capacity
        self.default_ttl = default_ttl
        self.cache: OrderedDict[Any, CacheEntry] = OrderedDict()

    def is_expired(self, expires_at: Optional[float], now: float) -> bool:
        """Return True if an expiration timestamp is set and has passed."""
        return expires_at is not None and now >= expires_at

    def get(self, key: Any, default: Any = None) -> Any:
        """Return value for `key` if present and unexpired (else `default`), marking it MRU."""
        entry = self.cache.get(key)
        if entry is None:
            return default

        # Lazy expiration: if expired, delete it and report a cache miss
        if self.is_expired(entry.expires_at, time.monotonic()):
            del self.cache[key]
            return default

        # Valid hit: mark as Most Recently Used in O(1)
        self.cache.move_to_end(key)
        return entry.value

    def put(
        self,
        key: Any,
        value: Any,
        ttl_seconds: Optional[float] = None,
    ) -> None:
        """
        Insert or update `key` with an optional TTL (falls back to default_ttl if None).
        When full, evicts expired entries first before evicting the LRU valid entry.
        """
        now = time.monotonic()
        effective_ttl = ttl_seconds if ttl_seconds is not None else self.default_ttl

        # A non-positive TTL is already expired: remove any existing entry and return
        if effective_ttl is not None and effective_ttl <= 0:
            self.cache.pop(key, None)
            return

        expires_at = (now + effective_ttl) if effective_ttl is not None else None

        # Updating an existing key never triggers eviction, even if cache is full
        if key in self.cache:
            self.cache[key] = CacheEntry(value=value, expires_at=expires_at)
            self.cache.move_to_end(key)
            return

        # New key while full: purge expired keys first so valid LRU keys aren't evicted needlessly
        if len(self.cache) >= self.capacity:
            self.evict_expired(now)

        # If still at capacity after purging expired keys, evict the LRU entry (front)
        if len(self.cache) >= self.capacity:
            self.cache.popitem(last=False)

        # Insert new entry at the back (Most Recently Used)
        self.cache[key] = CacheEntry(value=value, expires_at=expires_at)

    def delete(self, key: Any) -> bool:
        """
        Remove `key` from the cache.
        Returns True only if `key` existed AND had not already expired.
        """
        entry = self.cache.pop(key, None)
        if entry is None:
            return False

        return not self.is_expired(entry.expires_at, time.monotonic())

    def evict_expired(self, now: float) -> int:
        """Remove all expired entries currently in the cache. Returns count removed."""
        # Collect keys first because we cannot mutate OrderedDict while iterating it
        expired_keys = [
            key
            for key, entry in self.cache.items()
            if self.is_expired(entry.expires_at, now)
        ]
        for key in expired_keys:
            del self.cache[key]
        return len(expired_keys)