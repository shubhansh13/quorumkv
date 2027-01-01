"""A real, networked node: the same ``Replica`` as in the simulator, driven by
asyncio, TCP and a clock, with its state on disk.

Protocol: one JSON object per line, over TCP. The same port takes

    {"type": "raft", "msg": {...}}        from other nodes, no answer
    {"type": "client", "op": ..., ...}    from clients, answered with one line
    {"type": "status"}                    answered with the node's status

Each node keeps one outgoing connection per peer and reconnects when it
breaks. A message that can't be sent is dropped: Raft is built for a network
that loses messages, and the leader simply sends again on the next heartbeat.

The ordering that matters for safety comes for free: ``FileStorage`` has
fsync'ed the term, vote and log before ``step`` returns, and messages are only
sent after that, so a node never promises anything it would forget in a crash.
"""

from __future__ import annotations

import asyncio
import itertools
import json
import logging
import os
from typing import Any

from .raft import Message
from .replica import Replica
from .storage import FileStorage

log = logging.getLogger("quorumkv")


def parse_cluster(spec: str) -> dict[str, tuple[str, int]]:
    """``"n1=127.0.0.1:7001,n2=..."`` -> ``{"n1": ("127.0.0.1", 7001), ...}``"""
    out = {}
    for part in spec.split(","):
        name, addr = part.strip().split("=")
        host, port = addr.rsplit(":", 1)
        out[name] = (host, int(port))
    return out


class Server:
    def __init__(
        self,
        id: str,
        cluster: dict[str, tuple[str, int]],
        data_dir: str,
        *,
        tick_ms: int = 10,
        election_ticks: int = 30,
        heartbeat_ticks: int = 5,
        request_timeout: float = 5.0,
        snapshot_every: int = 1000,
    ) -> None:
        self.id = id
        self.cluster = cluster
        self.tick_ms = tick_ms
        self.request_timeout = request_timeout
        self.storage = FileStorage(os.path.join(data_dir, id))
        self.replica = Replica(
            id,
            list(cluster),
            self.storage,
            snapshot_every=snapshot_every,
            election_ticks=election_ticks,
            heartbeat_ticks=heartbeat_ticks,
        )
        self._waiting: dict[int, asyncio.Future] = {}
        self._inbox: list[dict] = []  # requests to hand over together (group commit)
        self._rids = itertools.count(1)
        self._peers: dict[str, asyncio.StreamWriter | None] = {p: None for p in cluster if p != id}
        self._connecting: set[str] = set()
        self._tasks: set[asyncio.Task] = set()
        self._server: asyncio.AbstractServer | None = None
        self._ticker: asyncio.Task | None = None
        self._last_role = None

    # --- lifecycle ------------------------------------------------------

    async def start(self) -> None:
        host, port = self.cluster[self.id]
        self._server = await asyncio.start_server(self._handle_conn, host, port)
        self._ticker = asyncio.create_task(self._tick_loop())
        log.info("%s listening on %s:%d", self.id, host, port)

    async def stop(self) -> None:
        if self._ticker:
            self._ticker.cancel()
        tasks = [t for t in self._tasks if t is not asyncio.current_task()]
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if self._server:
            self._server.close()
        for w in self._peers.values():
            if w is not None:
                w.close()
        self.storage.close()

    async def serve_forever(self) -> None:
        await self.start()
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()

    # --- the clock ------------------------------------------------------

    async def _tick_loop(self) -> None:
        loop = asyncio.get_running_loop()
        next_at = loop.time()
        while True:
            next_at += self.tick_ms / 1000
            await asyncio.sleep(max(0.0, next_at - loop.time()))
            self.replica.tick()
            self._flush()

    # --- incoming -------------------------------------------------------

    async def _handle_conn(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._tasks.add(task)
        try:
            while line := await reader.readline():
                try:
                    req = json.loads(line)
                except json.JSONDecodeError:
                    continue
                kind = req.get("type")
                if kind == "raft":
                    self.replica.step(Message.from_json(req["msg"]))
                    self._flush()
                elif kind == "client":
                    answer = await self._client_request(req)
                    writer.write(json.dumps(answer).encode() + b"\n")
                    await writer.drain()
                elif kind == "status":
                    writer.write(json.dumps(self.status()).encode() + b"\n")
                    await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()
            if task is not None:
                self._tasks.discard(task)

    async def _client_request(self, req: dict) -> dict:
        rid = next(self._rids)
        fut = asyncio.get_running_loop().create_future()
        self._waiting[rid] = fut
        body = {k: v for k, v in req.items() if k != "type"}
        body["id"] = rid
        if not self._inbox:
            asyncio.get_running_loop().call_soon(self._drain_inbox)
        self._inbox.append(body)
        try:
            return await asyncio.wait_for(fut, self.request_timeout)
        except asyncio.TimeoutError:
            return {"ok": False, "error": "timeout", "leader": self.replica.raft.leader}
        finally:
            self._waiting.pop(rid, None)

    def _drain_inbox(self) -> None:
        batch, self._inbox = self._inbox, []
        self.replica.request_batch(batch)
        self._flush()

    # --- outgoing -------------------------------------------------------

    def _flush(self) -> None:
        r = self.replica
        for m in r.take_messages():
            self._send(m)
        for rid, answer in r.take_responses():
            fut = self._waiting.get(rid)
            if fut is not None and not fut.done():
                if not answer.get("ok") and answer.get("error") == "not_leader" and answer.get("leader"):
                    answer = dict(answer, leader_addr="%s:%d" % self.cluster[answer["leader"]])
                fut.set_result(answer)
        role = r.raft.role
        if role != self._last_role:
            log.info("%s is %s in term %d", self.id, role, r.raft.term)
            self._last_role = role

    def _send(self, m: Message) -> None:
        w = self._peers.get(m.to)
        if w is None or w.is_closing():
            self._peers[m.to] = None
            if m.to not in self._connecting:
                self._connecting.add(m.to)
                task = asyncio.create_task(self._connect(m.to))
                self._tasks.add(task)
                task.add_done_callback(self._tasks.discard)
            return  # dropped; Raft retries
        w.write(json.dumps({"type": "raft", "msg": m.to_json()}).encode() + b"\n")

    async def _connect(self, peer: str) -> None:
        try:
            host, port = self.cluster[peer]
            _, writer = await asyncio.wait_for(asyncio.open_connection(host, port), 1.0)
            self._peers[peer] = writer
        except (OSError, asyncio.TimeoutError):
            await asyncio.sleep(0.2)  # don't hammer a node that is down
        finally:
            self._connecting.discard(peer)

    def status(self) -> dict[str, Any]:
        s = self.replica.status()
        s["addr"] = "%s:%d" % self.cluster[self.id]
        return s
