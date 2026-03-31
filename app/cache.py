from __future__ import annotations

from collections import defaultdict, OrderedDict


class InMemoryCache:
    """Redis-like cache abstraction for demo/testing."""

    def __init__(self, hot_capacity: int = 1024):
        self.online_users: set[str] = set()
        self.unread = defaultdict(int)
        self.hot_chunks: OrderedDict[str, bytes] = OrderedDict()
        self.hot_capacity = hot_capacity
        self.node_heartbeats: dict[str, float] = {}

    def set_online(self, user_id: str, online: bool) -> None:
        if online:
            self.online_users.add(user_id)
        else:
            self.online_users.discard(user_id)

    def is_online(self, user_id: str) -> bool:
        return user_id in self.online_users

    def incr_unread(self, session_id: str, recipient_id: str) -> None:
        self.unread[(session_id, recipient_id)] += 1

    def reset_unread(self, session_id: str, recipient_id: str) -> None:
        self.unread[(session_id, recipient_id)] = 0

    def get_unread(self, session_id: str, recipient_id: str) -> int:
        return self.unread[(session_id, recipient_id)]

    def cache_chunk(self, key: str, data: bytes) -> None:
        self.hot_chunks[key] = data
        self.hot_chunks.move_to_end(key)
        while len(self.hot_chunks) > self.hot_capacity:
            self.hot_chunks.popitem(last=False)

    def get_chunk(self, key: str) -> bytes | None:
        data = self.hot_chunks.get(key)
        if data is not None:
            self.hot_chunks.move_to_end(key)
        return data
