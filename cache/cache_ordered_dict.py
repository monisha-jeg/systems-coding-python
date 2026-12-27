from collections import OrderedDict
from typing import Any


class LRUCache:
    """
    In-memory LRU (Least Recently Used) Cache backed by OrderedDict.

    Ordering convention:
    - Front (left)  = Least Recently Used (evicted first)
    - Back  (right) = Most Recently Used (updated on every get/put)
    """

    def __init__(self, capacity: int):
        self.capacity = capacity
        # OrderedDict combines a hash map + doubly-linked list under the hood,
        # giving O(1) lookup, O(1) move_to_end(), and O(1) popitem(last=False)
        self.cache: OrderedDict[Any, Any] = OrderedDict()

    def get(self, key: Any, default: Any = None) -> Any:
        """Return the value for `key` if present (else `default`) and mark it MRU."""
        if key not in self.cache:
            return default

        # Move accessed key to the back (most recently used) in O(1)
        self.cache.move_to_end(key)
        return self.cache[key]

    def put(self, key: Any, value: Any) -> None:
        """Insert or update `key`, mark it MRU, and evict LRU if over capacity."""
        if key in self.cache:
            # Updating an existing key should NOT evict anything even when full
            self.cache[key] = value
            self.cache.move_to_end(key)
            return

        # New key: if already at capacity, evict the least recently used item (front)
        if len(self.cache) >= self.capacity:
            self.cache.popitem(last=False)

        # New entries are automatically inserted at the back (most recently used)
        self.cache[key] = value

    def delete(self, key: Any) -> bool:
        """Remove `key` from the cache. Returns True if it existed, False otherwise."""
        if key not in self.cache:
            return False

        del self.cache[key]
        return True


# --- Quick test ---
if __name__ == "__main__":
    cache = LRUCache(capacity=2)

    cache.put("a", 1)
    cache.put("b", 2)
    assert cache.get("a") == 1    # Order is now: b (LRU), a (MRU)

    cache.put("c", 3)             # Evicts "b"; order is now: a (LRU), c (MRU)
    assert cache.get("b") is None
    assert cache.get("a") == 1    # Order is now: c (LRU), a (MRU)

    cache.put("a", 10)            # Update existing key (no eviction!)
    assert cache.get("a") == 10
    assert cache.get("c") == 3

    assert cache.delete("a") is True
    assert cache.delete("a") is False
    print("All Part 1 LRU Cache tests passed!")