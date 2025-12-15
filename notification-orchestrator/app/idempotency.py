from collections import OrderedDict
import threading
from typing import Optional

class LRUCache:
    def __init__(self, capacity: int = 1000):
        self.capacity = capacity
        self.lock = threading.Lock()
        self._cache = OrderedDict()

    def get(self, key):
        with self.lock:
            value = self._cache.get(key)
            if value is not None:
                # move to end (most recent)
                self._cache.move_to_end(key)
            return value

    def set(self, key, value):
        with self.lock:
            if key in self._cache:
                self._cache.move_to_end(key)
            self._cache[key] = value
            if len(self._cache) > self.capacity:
                self._cache.popitem(last=False)

    def contains(self, key) -> bool:
        with self.lock:
            return key in self._cache
