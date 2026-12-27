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

class Node:
    """Doubly-linked list node storing key, value, and optional expiration timestamp."""

    def __init__(
        self,
        key: Any = None,
        value: Any = None,
        expires_at: Optional[float] = None,
    ):
        self.key = key  # Needed so eviction can delete from self.cache in O(1)
        self.value = value
        self.expires_at = expires_at
        self.prev: Optional["Node"] = None
        self.next: Optional["Node"] = None


class LRUCacheLinkedList:
    """
    Thread-safe LRU Cache backed by a dict + doubly-linked list,
    with TTL, single-flight stampede protection, background cleanup, and metrics.

    Layout:
    head (dummy) <-> [LRU] <-> ... <-> [MRU] <-> tail (dummy)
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
        self.cache: dict[Any, Node] = {}

        # Dummy boundary nodes eliminate all None-pointer checks
        self.head = Node()  # head.next = Least Recently Used
        self.tail = Node()  # tail.prev = Most Recently Used
        self.head.next = self.tail
        self.tail.prev = self.head

        # Mutex protecting cache dict, linked list pointers, metrics, and inflight map
        self.lock = threading.Lock()

        # Tracks concurrent loads per key for single-flight stampede protection
        self.inflight: dict[Any, InFlightRequest] = {}

        # Metrics counters
        self.hits = 0
        self.misses = 0
        self.evictions = 0
        self.expirations = 0

        # Optional background sweeper thread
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
        Return cached value if present; otherwise load it once across concurrent callers
        without holding self.lock while `loader_func()` runs.
        """
        with self.lock:
            cached = self.get_locked(key)
            if cached is not MISSING:
                return cached

            existing = self.inflight.get(key)
            if existing is not None:
                inflight = existing
                is_leader = False
            else:
                inflight = InFlightRequest()
                self.inflight[key] = inflight
                is_leader = True

        # Follower waits outside the lock for the leader's result
        if not is_leader:
            inflight.event.wait()
            if inflight.error is not None:
                raise inflight.error
            return inflight.value

        # Leader runs loader_func() outside the lock
        try:
            value = loader_func()
            inflight.value = value
            with self.lock:
                self.put_locked(key, value, ttl_seconds=ttl_seconds)
            return value
        except BaseException as exc:
            inflight.error = exc
            raise
        finally:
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
        """Stop the background cleanup thread cleanly."""
        self.stop_event.set()
        if self.cleanup_thread is not None:
            self.cleanup_thread.join()

    # --- Internal locked helpers (caller MUST hold self.lock) ---

    def get_locked(self, key: Any) -> Any:
        """Look up `key` while holding self.lock. Returns MISSING sentinel on miss."""
        node = self.cache.get(key)
        if node is None:
            self.misses += 1
            return MISSING

        # Lazy expiration
        if self.is_expired(node.expires_at, time.monotonic()):
            self.remove_node(node)
            del self.cache[key]
            self.expirations += 1
            self.misses += 1
            return MISSING

        # Valid hit: move node to MRU end in O(1)
        self.move_to_tail(node)
        self.hits += 1
        return node.value

    def put_locked(
        self,
        key: Any,
        value: Any,
        ttl_seconds: Optional[float] = None,
    ) -> None:
        """Insert or update `key` while holding self.lock."""
        now = time.monotonic()
        effective_ttl = ttl_seconds if ttl_seconds is not None else self.default_ttl

        if effective_ttl is not None and effective_ttl <= 0:
            self.delete_locked(key)
            return

        expires_at = (now + effective_ttl) if effective_ttl is not None else None

        # Existing key: update in place and move to MRU (no eviction)
        if key in self.cache:
            node = self.cache[key]
            node.value = value
            node.expires_at = expires_at
            self.move_to_tail(node)
            return

        # Full cache: evict expired entries first before evicting valid LRU
        if len(self.cache) >= self.capacity:
            self.evict_expired_locked(now)

        if len(self.cache) >= self.capacity:
            lru_node = self.head.next
            self.remove_node(lru_node)
            del self.cache[lru_node.key]
            self.evictions += 1

        new_node = Node(key=key, value=value, expires_at=expires_at)
        self.cache[key] = new_node
        self.append_to_tail(new_node)

    def delete_locked(self, key: Any) -> bool:
        """Delete `key` while holding self.lock."""
        node = self.cache.pop(key, None)
        if node is None:
            return False

        self.remove_node(node)
        if self.is_expired(node.expires_at, time.monotonic()):
            self.expirations += 1
            return False
        return True

    def evict_expired_locked(self, now: float) -> int:
        """Walk linked list and remove all expired nodes while holding self.lock."""
        removed = 0
        curr = self.head.next

        while curr is not self.tail:
            # Save next pointer before unlinking curr
            next_node = curr.next
            if self.is_expired(curr.expires_at, now):
                self.remove_node(curr)
                del self.cache[curr.key]
                removed += 1
            curr = next_node

        self.expirations += removed
        return removed

    def cleanup_loop(self) -> None:
        """Background thread loop: wakes every cleanup_interval to purge expired nodes."""
        while not self.stop_event.wait(timeout=self.cleanup_interval):
            with self.lock:
                self.evict_expired_locked(time.monotonic())

    # --- O(1) Doubly-Linked List pointer helpers (caller MUST hold self.lock) ---

    def remove_node(self, node: Node) -> None:
        """Unlink `node` from its neighbors in O(1)."""
        prev_node = node.prev
        next_node = node.next
        prev_node.next = next_node
        next_node.prev = prev_node

    def append_to_tail(self, node: Node) -> None:
        """Insert `node` right before dummy tail (Most Recently Used)."""
        prev_tail = self.tail.prev
        prev_tail.next = node
        node.prev = prev_tail
        node.next = self.tail
        self.tail.prev = node

    def move_to_tail(self, node: Node) -> None:
        """Move an existing node to Most Recently Used in O(1)."""
        self.remove_node(node)
        self.append_to_tail(node)