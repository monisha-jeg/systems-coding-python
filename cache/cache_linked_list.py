from typing import Any, Optional


class Node:
    """Doubly-linked list node storing both key and value."""

    def __init__(self, key: Any = None, value: Any = None):
        # We store `key` inside the node so when we evict the LRU node
        # from the linked list, we know which key to delete from self.cache in O(1)
        self.key = key
        self.value = value
        self.prev: Optional["Node"] = None
        self.next: Optional["Node"] = None


class LRUCache:
    """
    In-memory LRU Cache using a dict + doubly-linked list.

    Layout (matches OrderedDict ordering):
    head (dummy) <-> [LRU] <-> ... <-> [MRU] <-> tail (dummy)

    Dummy sentinel nodes at head and tail eliminate all None-pointer edge cases
    (empty list, single-node list, removing first/last node).
    """

    def __init__(self, capacity: int):
        self.capacity = capacity
        # Hash map for O(1) lookup: key -> Node in the doubly-linked list
        self.cache: dict[Any, Node] = {}

        # Dummy boundary nodes that never hold real cache entries
        self.head = Node()  # head.next is always the Least Recently Used node
        self.tail = Node()  # tail.prev is always the Most Recently Used node
        self.head.next = self.tail
        self.tail.prev = self.head

    def get(self, key: Any, default: Any = None) -> Any:
        """Return value for `key` (or `default` if missing) and mark it MRU in O(1)."""
        node = self.cache.get(key)
        if node is None:
            return default

        # Accessing a node makes it Most Recently Used (move right before tail)
        self.move_to_tail(node)
        return node.value

    def put(self, key: Any, value: Any) -> None:
        """Insert or update `key`, mark it MRU, and evict LRU if full — all in O(1)."""
        # Case 1: Key already exists -> update value in place and mark MRU (no eviction)
        if key in self.cache:
            node = self.cache[key]
            node.value = value
            self.move_to_tail(node)
            return

        # Case 2: New key and cache is full -> evict Least Recently Used node (head.next)
        if len(self.cache) >= self.capacity:
            lru_node = self.head.next
            self.remove_node(lru_node)
            del self.cache[lru_node.key]

        # Insert the new node at the MRU end (right before tail)
        new_node = Node(key=key, value=value)
        self.cache[key] = new_node
        self.append_to_tail(new_node)

    def delete(self, key: Any) -> bool:
        """Remove `key` from both the hash map and linked list in O(1)."""
        node = self.cache.pop(key, None)
        if node is None:
            return False

        self.remove_node(node)
        return True

    # --- O(1) Doubly-Linked List pointer helpers ---

    def remove_node(self, node: Node) -> None:
        """Unlink `node` from its neighbors in O(1)."""
        prev_node = node.prev
        next_node = node.next
        prev_node.next = next_node
        next_node.prev = prev_node

    def append_to_tail(self, node: Node) -> None:
        """Insert `node` right before the dummy tail (Most Recently Used position)."""
        prev_tail = self.tail.prev
        prev_tail.next = node
        node.prev = prev_tail
        node.next = self.tail
        self.tail.prev = node

    def move_to_tail(self, node: Node) -> None:
        """Move an existing node to the Most Recently Used position in O(1)."""
        self.remove_node(node)
        self.append_to_tail(node)


# --- Quick test ---
if __name__ == "__main__":
    cache = LRUCache(capacity=2)

    cache.put("a", 1)              # head <-> a <-> tail
    cache.put("b", 2)              # head <-> a <-> b <-> tail
    assert cache.get("a") == 1     # head <-> b <-> a <-> tail

    cache.put("c", 3)              # Evicts "b"; head <-> a <-> c <-> tail
    assert cache.get("b") is None
    assert cache.get("a") == 1     # head <-> c <-> a <-> tail

    cache.put("a", 10)             # Updates "a" in place (no eviction)
    assert cache.get("a") == 10
    assert cache.get("c") == 3

    assert cache.delete("a") is True
    assert cache.delete("a") is False
    print("All Doubly-Linked List LRU Cache tests passed!")