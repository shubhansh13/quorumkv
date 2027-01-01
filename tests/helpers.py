"""A tiny in-memory network for unit tests: delivers messages in order,
instantly, between nodes that aren't cut off."""

from __future__ import annotations

import random

from quorumkv.raft import LEADER, Message, Raft
from quorumkv.storage import MemoryStorage


class Net:
    def __init__(self, n: int = 3, seed: int = 0, **opts) -> None:
        self.ids = [f"n{i + 1}" for i in range(n)]
        self.storages = {i: MemoryStorage() for i in self.ids}
        self.opts = dict(election_ticks=10, heartbeat_ticks=2)
        self.opts.update(opts)
        self.seed = seed
        self.nodes: dict[str, Raft | None] = {i: self._make(i) for i in self.ids}
        self.cut: set[frozenset] = set()
        self.sent: list[Message] = []

    def _make(self, i: str) -> Raft:
        return Raft(i, self.ids, self.storages[i], rng=random.Random(f"{self.seed}-{i}"), **self.opts)

    def isolate(self, i: str) -> None:
        for j in self.ids:
            if j != i:
                self.cut.add(frozenset((i, j)))

    def heal(self) -> None:
        self.cut.clear()

    def crash(self, i: str) -> None:
        self.nodes[i] = None

    def restart(self, i: str) -> None:
        self.nodes[i] = self._make(i)

    def pump(self) -> int:
        """Deliver messages until there are none. Returns how many."""
        count = 0
        while True:
            batch = []
            for n in self.nodes.values():
                if n is not None:
                    batch.extend(n.take_messages())
            if not batch:
                return count
            for m in batch:
                self.sent.append(m)
                target = self.nodes.get(m.to)
                if target is None or frozenset((m.frm, m.to)) in self.cut:
                    continue
                count += 1
                target.step(m)

    def tick(self, times: int = 1) -> None:
        for _ in range(times):
            for n in self.nodes.values():
                if n is not None:
                    n.tick()
            self.pump()

    def elect(self, i: str) -> Raft:
        """Make ``i`` time out first, so it becomes the leader."""
        node = self.nodes[i]
        for _ in range(200):
            if node.role == LEADER:
                return node
            node.tick()
            self.pump()
        raise AssertionError(f"{i} did not become leader")

    def leaders(self) -> list[str]:
        return [i for i, n in self.nodes.items() if n is not None and n.role == LEADER]

    def wait_leader(self, ticks: int = 300) -> Raft:
        for _ in range(ticks):
            self.tick()
            live = [i for i in self.leaders()]
            if len(live) == 1:
                return self.nodes[live[0]]
        raise AssertionError(f"no single leader, have {self.leaders()}")

    def applied(self, i: str) -> list:
        n = self.nodes[i]
        return [e.data for e in n.storage.entries(1, n.commit) if e.data is not None]
