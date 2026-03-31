from __future__ import annotations

import hashlib
import time
from bisect import bisect


class ConsistentHashRing:
    def __init__(self, replicas: int = 50):
        self.replicas = replicas
        self.ring: dict[int, str] = {}
        self.sorted_keys: list[int] = []

    def _hash(self, key: str) -> int:
        return int(hashlib.md5(key.encode("utf-8")).hexdigest(), 16)

    def add_node(self, node_id: str) -> None:
        for i in range(self.replicas):
            h = self._hash(f"{node_id}:{i}")
            self.ring[h] = node_id
            self.sorted_keys.append(h)
        self.sorted_keys.sort()

    def remove_node(self, node_id: str) -> None:
        remove_keys = [k for k, v in self.ring.items() if v == node_id]
        for k in remove_keys:
            del self.ring[k]
        self.sorted_keys = sorted(self.ring.keys())

    def get_node(self, key: str) -> str | None:
        if not self.sorted_keys:
            return None
        h = self._hash(key)
        idx = bisect(self.sorted_keys, h) % len(self.sorted_keys)
        return self.ring[self.sorted_keys[idx]]


class FailoverMonitor:
    def __init__(self, timeout_seconds: int = 10):
        self.timeout_seconds = timeout_seconds
        self.heartbeats: dict[str, float] = {}

    def beat(self, node_id: str) -> None:
        self.heartbeats[node_id] = time.time()

    def unhealthy_nodes(self) -> list[str]:
        now = time.time()
        return [n for n, ts in self.heartbeats.items() if now - ts > self.timeout_seconds]
