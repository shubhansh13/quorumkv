"""One server: a Raft node, the key-value store it drives, and the client
requests waiting for an answer.

The simulator and the network server both wrap this class, so the code that
runs in the tests is the code that runs for real.

Requests are dicts with an ``id`` chosen by whoever delivers the request:

    {"id": ..., "op": "put", "key": "a", "value": 1, "client": "c1", "seq": 7}
    {"id": ..., "op": "get", "key": "a"}

Writes go through the log. Reads use Raft's ReadIndex, so they don't write to
the log but are still linearizable. Answers come out of ``take_responses()``
as ``(id, answer)``.
"""

from __future__ import annotations

import random
from typing import Any

from .kv import KVStore
from .raft import LEADER, Message, Raft
from .storage import MemoryStorage

WRITE_OPS = ("put", "delete", "cas")


class Replica:
    def __init__(
        self,
        id: str,
        peers: list[str],
        storage: MemoryStorage | None = None,
        *,
        snapshot_every: int = 64,
        rng: random.Random | None = None,
        **raft_options: Any,
    ) -> None:
        self.id = id
        self.storage = storage if storage is not None else MemoryStorage()
        self.raft = Raft(id, peers, self.storage, rng=rng, **raft_options)
        self.kv = KVStore()
        self.kv.restore(self.storage.snapshot.data)
        self.snapshot_every = snapshot_every
        self._writes: dict[tuple[str, int], list[Any]] = {}  # (client, seq) -> request ids
        self._reads: dict[Any, str] = {}  # request id -> key, waiting for ReadIndex
        self._ready_reads: list[tuple[int, Any]] = []  # (index to apply first, request id)
        self._responses: list[tuple[Any, dict]] = []
        # every (index, entry) this node applied, for the simulator's safety checks
        self.applied_log: list[tuple[int, Any]] = []

    # --- driving ------------------------------------------------------

    def tick(self) -> None:
        self.raft.tick()
        self._advance()

    def step(self, m: Message) -> None:
        self.raft.step(m)
        self._advance()

    def request(self, req: dict) -> None:
        self.request_batch([req])

    def request_batch(self, reqs: list[dict]) -> None:
        """Handle requests that arrived together, with one write to the log."""
        commands: list[dict] = []
        for req in reqs:
            self._request(req, commands)
        if commands:
            self.raft.propose_batch(commands)
        self._advance()

    def _request(self, req: dict, commands: list[dict]) -> None:
        rid, op = req["id"], req.get("op")
        if op in WRITE_OPS:
            client, seq = req.get("client"), req.get("seq")
            if client is None or seq is None:
                self._answer(rid, {"ok": False, "error": "writes need client and seq"})
                return
            done = self.kv.sessions.get(client)
            if done is not None and done[0] == seq:
                self._answer(rid, done[1])  # a retry of a write that already happened
                return
            waiting = self._writes.get((client, seq))
            if waiting is not None:
                waiting.append(rid)  # already in the log, just wait for it
                return
            cmd = {k: req[k] for k in ("op", "key", "value", "expect", "client", "seq") if k in req}
            if not self.is_leader:
                self._not_leader(rid)
                return
            commands.append(cmd)
            self._writes[(client, seq)] = [rid]
        elif op == "get":
            if not self.raft.read_index(rid):
                self._not_leader(rid)
                return
            self._reads[rid] = req["key"]
        else:
            self._answer(rid, {"ok": False, "error": f"unknown op {op!r}"})

    def take_messages(self) -> list[Message]:
        return self.raft.take_messages()

    def take_responses(self) -> list[tuple[Any, dict]]:
        out, self._responses = self._responses, []
        return out

    @property
    def is_leader(self) -> bool:
        return self.raft.role == LEADER

    # --- internals ----------------------------------------------------

    def _advance(self) -> None:
        r = self.raft
        if r.pending_snapshot is not None:
            # the leader sent a snapshot: it replaces our state machine
            self.kv.restore(r.pending_snapshot.data)
            self.applied_log.append((r.pending_snapshot.index, ("snapshot", r.pending_snapshot.term)))
            r.pending_snapshot = None
        for index, entry in r.take_committed():
            result = self.kv.apply(entry.data)
            self.applied_log.append((index, (entry.term, entry.data)))
            cmd = entry.data
            if cmd is not None and cmd.get("client") is not None:
                for rid in self._writes.pop((cmd["client"], cmd["seq"]), []):
                    self._answer(rid, result)
        for rs in r.take_reads():
            self._ready_reads.append((rs.index, rs.ctx))
        if self._ready_reads:
            still = []
            for index, rid in self._ready_reads:
                if r.applied >= index:
                    self._answer(rid, {"ok": True, "value": self.kv.get(self._reads.pop(rid))})
                else:
                    still.append((index, rid))
            self._ready_reads = still
        if not self.is_leader and self._writes:
            # We lost leadership with writes in flight. The new leader may
            # commit them or drop them; the client finds out by retrying with
            # the same seq (a committed one is answered from its session).
            for rids in self._writes.values():
                for rid in rids:
                    self._not_leader(rid)
            self._writes = {}
        if not self.is_leader and self._reads:
            # a read that didn't get its confirmation will never get it now
            ready = {rid for _, rid in self._ready_reads}
            for rid in [rid for rid in self._reads if rid not in ready]:
                del self._reads[rid]
                self._not_leader(rid)
        if r.applied - self.storage.snapshot.index >= self.snapshot_every:
            r.compact(r.applied, self.kv.snapshot())

    def _not_leader(self, rid: Any) -> None:
        self._answer(rid, {"ok": False, "error": "not_leader", "leader": self.raft.leader})

    def _answer(self, rid: Any, answer: dict) -> None:
        self._responses.append((rid, answer))

    def status(self) -> dict:
        s = self.raft.status()
        s["keys"] = len(self.kv.data)
        return s
