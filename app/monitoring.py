from __future__ import annotations

import time
from contextlib import contextmanager
from prometheus_client import Counter, Gauge, Histogram

msg_latency = Histogram("message_latency_ms", "Message end-to-end latency", buckets=(1, 5, 10, 20, 50, 100, 200, 500))
msg_total = Counter("messages_total", "Total processed messages", ["type", "status"])
active_connections = Gauge("active_connections", "Active long-lived connections")
queue_depth = Gauge("queue_depth", "Queued offline messages")
cache_hit_ratio = Counter("cache_hits_total", "Chunk cache hits", ["result"])


@contextmanager
def observe_latency():
    start = time.perf_counter()
    try:
        yield
    finally:
        elapsed_ms = (time.perf_counter() - start) * 1000
        msg_latency.observe(elapsed_ms)
