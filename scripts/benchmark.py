"""Simple local benchmark for message send latency.

Run:
  uvicorn app.main:app --reload
  python scripts/benchmark.py
"""

import asyncio
import statistics
import time
import uuid

import httpx


async def one(client: httpx.AsyncClient, i: int):
    start = time.perf_counter()
    payload = {
        "message_id": str(uuid.uuid4()),
        "sender_id": f"s{i%10}",
        "recipient_id": f"r{i%20}",
        "session_id": f"sess-{i%5}",
        "payload": "x" * 64,
    }
    resp = await client.post("http://127.0.0.1:8000/messages/send", json=payload, timeout=10)
    resp.raise_for_status()
    return (time.perf_counter() - start) * 1000


async def main(total: int = 3000, concurrency: int = 300):
    sem = asyncio.Semaphore(concurrency)
    async with httpx.AsyncClient() as client:
        async def wrapped(i: int):
            async with sem:
                return await one(client, i)

        results = await asyncio.gather(*(wrapped(i) for i in range(total)))
    p95 = statistics.quantiles(results, n=100)[94]
    print(f"requests={total}, concurrency={concurrency}")
    print(f"avg={statistics.mean(results):.2f}ms, p95={p95:.2f}ms, max={max(results):.2f}ms")


if __name__ == "__main__":
    asyncio.run(main())
