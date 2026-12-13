"""A single least-recently-used cache shared by all files on a CDN."""

import threading
from collections import OrderedDict

from framework.common import integer


class LRUCache:
    def __init__(self, capacity):
        self.capacity = integer(capacity, "cache_capacity_chunks", 1, 100000)
        self._entries = OrderedDict()
        self._lock = threading.Lock()

    def get(self, key):
        with self._lock:
            if key not in self._entries:
                return None
            self._entries.move_to_end(key)
            return self._entries[key]

    def put(self, key, data):
        with self._lock:
            self._entries[key] = data
            self._entries.move_to_end(key)
            if len(self._entries) > self.capacity:
                return self._entries.popitem(last=False)[0]
            return None

    def __len__(self):
        with self._lock:
            return len(self._entries)
