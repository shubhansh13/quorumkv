"""The real network layer: 3 servers on localhost in one event loop, a client
in another thread, and the leader stopped in the middle."""

import asyncio
import socket
import threading

from quorumkv.client import Client, status
from quorumkv.server import Server


def free_ports(n):
    socks = [socket.socket() for _ in range(n)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


def test_cluster_survives_losing_its_leader(tmp_path):
    ids = ["n1", "n2", "n3"]
    cluster = {i: ("127.0.0.1", p) for i, p in zip(ids, free_ports(3))}
    addrs = [f"127.0.0.1:{p}" for _, p in cluster.values()]
    loop = asyncio.new_event_loop()
    servers = {i: Server(i, cluster, str(tmp_path), tick_ms=5) for i in ids}
    thread = threading.Thread(target=loop.run_forever, daemon=True)
    thread.start()

    def run(coro):
        return asyncio.run_coroutine_threadsafe(coro, loop).result(10)

    try:
        for s in servers.values():
            run(s.start())
        c = Client(addrs, timeout=10)
        for n in range(20):
            c.put(f"k{n}", n)
        assert c.get("k7") == 7
        assert c.cas("lock", None, "me") and not c.cas("lock", None, "you")

        leader = next(i for i, s in servers.items() if s.replica.is_leader)
        run(servers.pop(leader).stop())
        c.put("after", "failover")  # finds the new leader by itself
        assert c.get("k19") == 19 and c.get("after") == "failover"
        assert c.delete("k0") and c.get("k0") is None
        roles = sorted(status(f"{h}:{p}")["role"] for i, (h, p) in cluster.items() if i in servers)
        assert roles == ["follower", "leader"]
    finally:
        for s in servers.values():
            run(s.stop())
        loop.call_soon_threadsafe(loop.stop)
        thread.join(5)
