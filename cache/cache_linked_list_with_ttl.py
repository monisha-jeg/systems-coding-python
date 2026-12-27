import time
from typing import Any, Optional


class Node:
    """Doubly-linked list node storing key, value, and optional expiration time."""

    def __init__(
        self,
        key: Any = None,
        value: Any = None,
        expires_at: Optional[float] = None,
    ):
        self.key = key  # Needed to delete from self.cache on LRU/expired eviction
        self.value = value
        self.expires_at = expires_at  # Monotonic timestamp, or None for no expiration
        self.prev: Optional["Node"] = None
        self.next: Optional["Node"] = None


class LRUCacheLinkedList:
    """
    In-memory LRU Cache with TTL using a dict + doubly-linked list.

    Layout:
    head (dummy) <-> [LRU] <-> ... <-> [MRU] <-> tail (dummy)
    """

    def __init__(self, capacity: int, default_ttl: Optional[float] = None):
        if capacity < 1:
            raise ValueError("capacity must be >= 1")
        if default_ttl is not None and default_ttl <= 0:
            raise ValueError("default_ttl must be > 0")

        self.capacity = capacity
        self.default_ttl = default_ttl
        self.cache: dict[Any, Node] = {}

        # Dummy sentinel nodes eliminate None-pointer edge cases
        self.head = Node()  # head.next = Least Recently Used
        self.tail = Node()  # tail.prev = Most Recently Used
        self.head.next = self.tail
        self.tail.prev = self.head

    def is_expired(self, expires_at: Optional[float], now: float) -> bool:
        """Return True if an expiration timestamp is set and has passed."""
        return expires_at is not None and now >= expires_at

    def get(self, key: Any, default: Any = None) -> Any:
        """Return value for `key` if present and unexpired (else `default`), marking it MRU."""
        node = self.cache.get(key)
        if node is None:
            return default

        # Lazy expiration: remove expired node from both structures and return miss
        if self.is_expired(node.expires_at, time.monotonic()):
            self.remove_node(node)
            del self.cache[key]
            return default

        # Valid hit: move node to Most Recently Used position in O(1)
        self.move_to_tail(node)
        return node.value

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

        # A non-positive TTL is immediately expired: delete existing entry if any
        if effective_ttl is not None and effective_ttl <= 0:
            self.delete(key)
            return

        expires_at = (now + effective_ttl) if effective_ttl is not None else None

        # Case 1: Key already exists -> update value & TTL in place and mark MRU
        if key in self.cache:
            node = self.cache[key]
            node.value = value
            node.expires_at = expires_at
            self.move_to_tail(node)
            return

        # Case 2: New key while full -> purge expired entries first
        if len(self.cache) >= self.capacity:
            self.evict_expired(now)

        # If still full, evict the Least Recently Used node (head.next)
        if len(self.cache) >= self.capacity:
            lru_node = self.head.next
            self.remove_node(lru_node)
            del self.cache[lru_node.key]

        # Insert the new node at the MRU end (right before tail)
        new_node = Node(key=key, value=value, expires_at=expires_at)
        self.cache[key] = new_node
        self.append_to_tail(new_node)

    def delete(self, key: Any) -> bool:
        """
        Remove `key` from both the hash map and linked list.
        Returns True only if `key` existed AND had not already expired.
        """
        node = self.cache.pop(key, None)
        if node is None:
            return False

        self.remove_node(node)
        return not self.is_expired(node.expires_at, time.monotonic())

    def evict_expired(self, now: float) -> int:
        """Walk the linked list and remove all expired nodes. Returns count removed."""
        removed = 0
        curr = self.head.next

        while curr is not self.tail:
            # Save next pointer BEFORE unlinking curr
            next_node = curr.next
            if self.is_expired(curr.expires_at, now):
                self.remove_node(curr)
                del self.cache[curr.key]
                removed += 1
            curr = next_node

        return removed

    # --- O(1) Doubly-Linked List pointer helpers ---

    def remove_node(self, node: Node) -> None:
        """Unlink `node` from its neighbors in O(1)."""
        prev_node = node.prev
        next_node = node.next
        prev_node.next = next_node
        next_node.prev = prev_node

    def append_to_tail(self, node: Node) -> None:
        """Insert `node` right before dummy tail (Most Recently Used position)."""
        prev_tail = self.tail.prev
        prev_tail.next = node
        node.prev = prev_tail
        node.next = self.tail
        self.tail.prev = node

    def move_to_tail(self, node: Node) -> None:
        """Move an existing node to the Most Recently Used position in O(1)."""
        self.remove_node(node)
        self.append_to_tail(node)