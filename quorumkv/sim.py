"""A deterministic simulation of a whole cluster and its clients.

Everything a real network and real machines do to a distributed system is
done here on purpose, from a random seed:

* messages take a random time to arrive, so they are reordered,
* messages are lost (``drop``) or delivered twice (``duplicate``),
* the network splits into groups that can't reach each other (partitions),
* nodes crash, losing everything in memory but keeping their storage, and
  restart later.

Since there is no real clock or socket, a run with the same seed repeats
exactly, so any bug the chaos finds can be replayed and debugged.

While it runs, it checks the safety properties from the Raft paper (Figure 3)
on every step:

* Election safety: at most one leader per term.
* State machine safety: no two nodes apply different entries at the same index.

and it records every client operation, with when it started and when it
finished, so ``linearizability.check_history`` can verify afterwards that the
results are consistent with one operation at a time, in real-time order.

The browser dashboard runs this same module in Pyodide.
"""

from __future__ import annotations

import heapq
import itertools
import random
from dataclasses import dataclass, field
from typing import Any

from .raft import LEADER, Message
from .replica import Replica
from .storage import MemoryStorage


class SafetyViolation(AssertionError):
    pass


@dataclass
class Op:
    """One client operation, as the linearizability checker sees it."""

    client: str
    op: str  # put, get, delete, cas
    key: str
    value: Any = None
    expect: Any = None
    start: int = 0
    end: int | None = None  # None: no answer by the end (it may or may not have happened)
    result: Any = None

    def to_json(self) -> dict:
        return dict(self.__dict__)


@dataclass
class Client:
    id: str
    seq: int = 0
    op: Op | None = None
    request: dict | None = None
    target: str | None = None
    sent_at: int = 0
    rids: set = field(default_factory=set)


class Simulation:
    def __init__(
        self,
        nodes: int = 5,
        seed: int = 0,
        *,
        latency: tuple[int, int] = (1, 4),
        drop: float = 0.0,
        duplicate: float = 0.0,
        election_ticks: int = 20,
        heartbeat_ticks: int = 4,
        snapshot_every: int = 50,
        request_timeout: int = 60,
        replica_class: type[Replica] = Replica,
    ) -> None:
        self.replica_class = replica_class  # mutants.py plugs in broken ones
        self.rng = random.Random(seed)
        self.ids = [f"n{i + 1}" for i in range(nodes)]
        self.latency = latency
        self.drop = drop
        self.duplicate = duplicate
        self.raft_options = dict(election_ticks=election_ticks, heartbeat_ticks=heartbeat_ticks)
        self.snapshot_every = snapshot_every
        self.request_timeout = request_timeout

        self.now = 0
        self.storages = {i: MemoryStorage() for i in self.ids}
        self.nodes: dict[str, Replica | None] = {}
        for i in self.ids:
            self.nodes[i] = self._boot(i)
        self.group = {i: 0 for i in self.ids}  # nodes talk only inside their group
        self._net: list[tuple[int, int, str, Any, int]] = []  # (deliver at, tiebreak, kind, payload, sent at)
        self._seq = itertools.count()
        self.in_flight: list[dict] = []  # for the dashboard

        self.clients: dict[str, Client] = {}
        self.history: list[Op] = []
        self._rids = itertools.count()
        self._rid_client: dict[int, str] = {}

        # safety bookkeeping
        self.leaders: dict[int, str] = {}  # term -> leader
        self.applied: dict[int, Any] = {}  # index -> entry, from the first node to apply it
        self.events: list[tuple[int, str]] = []
        self.stats = {"sent": 0, "dropped": 0, "delivered": 0, "elections": 0}

    # ------------------------------------------------------------------
    # nodes
    # ------------------------------------------------------------------

    def _boot(self, i: str) -> Replica:
        return self.replica_class(
            i,
            self.ids,
            self.storages[i],
            snapshot_every=self.snapshot_every,
            rng=random.Random(self.rng.random()),
            **self.raft_options,
        )

    def alive(self, i: str) -> bool:
        return self.nodes[i] is not None

    def crash(self, i: str) -> None:
        """Lose the node's memory; its storage (disk) survives."""
        if self.nodes[i] is not None:
            self.nodes[i] = None
            self._log(f"{i} crashed")

    def restart(self, i: str) -> None:
        if self.nodes[i] is None:
            self.nodes[i] = self._boot(i)
            self._log(f"{i} restarted")

    def partition(self, *groups: list[str]) -> None:
        """Split the network. Nodes not named form one more group."""
        named = set()
        for g, members in enumerate(groups, start=1):
            for i in members:
                self.group[i] = g
                named.add(i)
        for i in self.ids:
            if i not in named:
                self.group[i] = 0
        self._log("partition " + " | ".join(",".join(sorted(m)) for m in groups))

    def heal(self) -> None:
        if any(self.group.values()):
            self._log("network healed")
        self.group = {i: 0 for i in self.ids}

    def leader(self) -> str | None:
        """The leader with the highest term, if any node thinks it's leader."""
        best = None
        for i, n in self.nodes.items():
            if n is not None and n.is_leader and (best is None or n.raft.term > self.nodes[best].raft.term):
                best = i
        return best

    # ------------------------------------------------------------------
    # the network
    # ------------------------------------------------------------------

    def _can_reach(self, a: str, b: str) -> bool:
        return self.group[a] == self.group[b]

    def _send(self, m: Message) -> None:
        self.stats["sent"] += 1
        if not self._can_reach(m.frm, m.to) or self.rng.random() < self.drop:
            self.stats["dropped"] += 1
            return
        copies = 2 if self.rng.random() < self.duplicate else 1
        for _ in range(copies):
            at = self.now + self.rng.randint(*self.latency)
            heapq.heappush(self._net, (at, next(self._seq), "msg", m, self.now))

    def _deliver(self, m: Message) -> None:
        node = self.nodes.get(m.to)
        if node is None or not self._can_reach(m.frm, m.to):
            self.stats["dropped"] += 1
            return
        self.stats["delivered"] += 1
        node.step(m)

    # ------------------------------------------------------------------
    # clients
    # ------------------------------------------------------------------

    def submit(self, client_id: str, op: str, key: str, value: Any = None, expect: Any = None,
               target: str | None = None) -> bool:
        """Start an operation for a client, sent to ``target`` or to a random
        node. False if the client is still busy."""
        c = self.clients.setdefault(client_id, Client(client_id))
        if c.op is not None:
            return False
        c.seq += 1
        c.op = Op(client_id, op, key, value, expect, start=self.now)
        req = {"op": op, "key": key}
        if op in ("put", "cas"):
            req["value"] = value
        if op == "cas":
            req["expect"] = expect
        if op != "get":
            req.update(client=client_id, seq=c.seq)
        c.request = req
        c.target = target or self.rng.choice(self.ids)
        self._client_send(c)
        return True

    def _client_send(self, c: Client) -> None:
        rid = next(self._rids)
        self._rid_client[rid] = c.id
        c.rids.add(rid)
        c.sent_at = self.now
        req = dict(c.request, id=rid)
        at = self.now + self.rng.randint(*self.latency)
        heapq.heappush(self._net, (at, next(self._seq), "req", (c.target, req), self.now))

    def _client_reply(self, rid: int, answer: dict) -> None:
        cid = self._rid_client.pop(rid, None)
        if cid is None:
            return
        c = self.clients[cid]
        if rid not in c.rids or c.op is None:
            return  # an answer for an attempt at an operation that's already finished
        c.rids.discard(rid)
        if not answer.get("ok"):
            # not the leader (or lost leadership): try where it points, or anywhere
            hint = answer.get("leader")
            c.target = hint if hint and hint != c.target else self.rng.choice(self.ids)
            self._client_send(c)
            return
        op = c.op
        op.end = self.now
        op.result = answer
        self.history.append(op)
        c.op, c.request = None, None
        c.rids.clear()

    def _client_timeouts(self) -> None:
        for c in self.clients.values():
            if c.op is not None and self.now - c.sent_at >= self.request_timeout:
                c.target = self.rng.choice(self.ids)
                self._client_send(c)  # same seq: retries can't apply twice

    def finish_history(self) -> list[Op]:
        """History for the checker, including operations with no answer."""
        ops = list(self.history)
        for c in self.clients.values():
            if c.op is not None and c.op.op != "get":
                ops.append(c.op)  # unknown outcome: end stays None
        return ops

    # ------------------------------------------------------------------
    # time
    # ------------------------------------------------------------------

    def step(self) -> None:
        self.now += 1
        while self._net and self._net[0][0] <= self.now:
            _, _, kind, payload, _ = heapq.heappop(self._net)
            if kind == "msg":
                self._deliver(payload)
            elif kind == "req":
                target, req = payload
                node = self.nodes.get(target)
                if node is not None:
                    node.request(req)
                # a request to a crashed node is simply lost; the client times out
            elif kind == "resp":
                self._client_reply(*payload)
        for i in self.ids:
            n = self.nodes[i]
            if n is not None:
                n.tick()
        self._collect()
        self._client_timeouts()
        self._check()

    def _collect(self) -> None:
        for i in self.ids:
            n = self.nodes[i]
            if n is None:
                continue
            for m in n.take_messages():
                self._send(m)
            for rid, answer in n.take_responses():
                at = self.now + self.rng.randint(*self.latency)
                heapq.heappush(self._net, (at, next(self._seq), "resp", (rid, answer), self.now))

    def run(self, steps: int) -> None:
        for _ in range(steps):
            self.step()

    # ------------------------------------------------------------------
    # safety checks
    # ------------------------------------------------------------------

    def _check(self) -> None:
        for i, n in self.nodes.items():
            if n is None:
                continue
            r = n.raft
            if r.role == LEADER:
                other = self.leaders.setdefault(r.term, i)
                if other != i:
                    raise SafetyViolation(f"two leaders in term {r.term}: {other} and {i}")
            if n.applied_log:
                for index, entry in n.applied_log:
                    if entry[0] == "snapshot":
                        continue
                    seen = self.applied.setdefault(index, entry)
                    if seen != entry:
                        raise SafetyViolation(f"{i} applied {entry} at {index}, another node applied {seen}")
                n.applied_log.clear()
            elections = len(self.leaders)
            if elections != self.stats["elections"]:
                self._log(f"{self.leaders[max(self.leaders)]} is leader of term {max(self.leaders)}")
                self.stats["elections"] = elections

    def _log(self, text: str) -> None:
        self.events.append((self.now, text))
        if len(self.events) > 200:
            del self.events[:100]

    # ------------------------------------------------------------------
    # chaos
    # ------------------------------------------------------------------

    def chaos(self, p: float = 0.02) -> None:
        """Maybe do one random bad thing. Keeps a majority alive, so the
        cluster must keep making progress once things calm down."""
        if self.rng.random() >= p:
            return
        down = [i for i in self.ids if not self.alive(i)]
        action = self.rng.choice(["crash", "restart", "partition", "heal", "crash_leader"])
        majority = len(self.ids) // 2 + 1
        if action in ("crash", "crash_leader") and len(self.ids) - len(down) - 1 >= majority:
            target = self.leader() if action == "crash_leader" else None
            self.crash(target or self.rng.choice([i for i in self.ids if self.alive(i)]))
        elif action == "restart" and down:
            self.restart(self.rng.choice(down))
        elif action == "partition":
            ids = list(self.ids)
            self.rng.shuffle(ids)
            cut = self.rng.randint(1, len(ids) // 2)
            self.partition(ids[:cut])
        elif action == "heal":
            self.heal()

    # ------------------------------------------------------------------
    # for the dashboard
    # ------------------------------------------------------------------

    def snapshot_state(self, log_tail: int = 12) -> dict:
        nodes = []
        for i in self.ids:
            n = self.nodes[i]
            st = self.storages[i]
            entry = {"id": i, "alive": n is not None, "group": self.group[i]}
            if n is not None:
                entry.update(n.status())
                entry["data"] = dict(sorted(n.kv.data.items()))
                commit = n.raft.commit
            else:
                term, vote = st.hard_state()
                entry.update(role="down", term=term, vote=vote, last_index=st.last_index(),
                             snapshot_index=st.snapshot.index)
                commit = st.snapshot.index
            lo = max(st.first_index(), st.last_index() - log_tail + 1)
            entry["log"] = [
                {"index": j, "term": e.term, "cmd": _short(e.data), "committed": j <= commit}
                for j, e in zip(range(lo, st.last_index() + 1), st.entries(lo, st.last_index()))
            ]
            nodes.append(entry)
        flights = []
        for at, _, kind, payload, sent in self._net:
            if kind == "msg":
                m: Message = payload
                flights.append({"from": m.frm, "to": m.to, "kind": m.kind, "at": at, "sent": sent,
                                "n": len(m.entries), "prevote": m.prevote})
            elif kind == "req":
                flights.append({"from": "client", "to": payload[0], "kind": "request", "at": at, "sent": sent})
        return {
            "now": self.now,
            "nodes": nodes,
            "messages": flights,
            "events": self.events[-30:],
            "stats": dict(self.stats, ops=len(self.history)),
            "leader": self.leader(),
        }


def _short(cmd: Any) -> str:
    if cmd is None:
        return "no-op"
    op = cmd.get("op")
    if op == "put":
        return f"put {cmd['key']}={cmd['value']}"
    if op == "cas":
        return f"cas {cmd['key']} {cmd.get('expect')}→{cmd['value']}"
    return f"{op} {cmd.get('key')}"
