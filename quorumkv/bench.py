"""Write throughput and latency of a real 3-node cluster on this machine.

Every node is its own process with its own files, and every write is fsync'ed
by a majority before it's answered. Each client keeps one connection open and
sends its next write when the last one is answered.
"""

from __future__ import annotations

import asyncio
import json
import time


async def _client(addr: str, name: str, until: float, latencies: list[float]) -> None:
    host, port = addr.rsplit(":", 1)
    reader, writer = await asyncio.open_connection(host, int(port))
    seq = 0
    while time.perf_counter() < until:
        seq += 1
        t0 = time.perf_counter()
        req = {"type": "client", "op": "put", "key": f"{name}-{seq % 50}", "value": seq, "client": name, "seq": seq}
        writer.write(json.dumps(req).encode() + b"\n")
        answer = json.loads(await reader.readline())
        if not answer.get("ok"):
            raise RuntimeError(f"write failed: {answer}")
        latencies.append(time.perf_counter() - t0)
    writer.close()


async def measure(leader_addr: str, clients: int, seconds: float) -> dict:
    latencies: list[float] = []
    t0 = time.perf_counter()
    await asyncio.gather(
        *(_client(leader_addr, f"bench{clients}-{i}", t0 + seconds, latencies) for i in range(clients))
    )
    took = time.perf_counter() - t0
    latencies.sort()
    return {
        "clients": clients,
        "writes_per_s": len(latencies) / took,
        "p50_ms": latencies[len(latencies) // 2] * 1000,
        "p99_ms": latencies[int(len(latencies) * 0.99)] * 1000,
    }
