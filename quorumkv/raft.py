"""Raft consensus as a pure state machine.

This module does no I/O and reads no clock. A node is driven from outside:

* ``tick()`` moves its logical clock one step (the runtime calls it every few
  milliseconds; the simulator calls it once per simulated step),
* ``step(msg)`` hands it a message from another node,
* ``propose(data)`` and ``read_index()`` are the client-facing calls,

and the caller collects what came out: ``take_messages()`` (to send),
``take_committed()`` (entries to apply to the state machine) and
``take_reads()`` (linearizable reads that may now be served).

Because nothing here depends on time or the network, a test or the simulator
can replay any interleaving of events exactly, from a seed.

Besides the core algorithm from the Raft paper (Ongaro and Ousterhout, 2014)
it has the extensions a production system needs:

* **Pre-vote** (thesis §9.6): a node that was cut off asks "would you vote for
  me?" before raising its term, so it doesn't force a working leader to step
  down when it reconnects.
* **Check quorum**: a leader that can't hear from a majority for an election
  timeout steps down, so clients stop talking to a leader that can't commit.
* **Fast log backtracking** (paper §5.3): a rejecting follower says which term
  conflicts and where it starts, so the leader skips a whole term per round
  trip instead of one entry.
* **ReadIndex** (thesis §6.4): linearizable reads without writing to the log.
* **Pipelining and group commit** (thesis §10.2): entries are sent without
  waiting for earlier ones to be acknowledged, and commands that arrive
  together are written to disk together.
* **Snapshots** (paper §7): the log is compacted, and a follower that is too
  far behind gets the snapshot instead of the entries.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Any

from .storage import Entry, MemoryStorage, Snapshot

FOLLOWER = "follower"
PRE_CANDIDATE = "pre-candidate"
CANDIDATE = "candidate"
LEADER = "leader"

# message kinds
VOTE = "vote"  # RequestVote (and pre-vote when ``prevote`` is set)
VOTE_RESP = "vote_resp"
APPEND = "append"  # AppendEntries, also the heartbeat
APPEND_RESP = "append_resp"
SNAP = "snapshot"  # InstallSnapshot
SNAP_RESP = "snapshot_resp"

MAX_BATCH = 64  # entries per AppendEntries


@dataclass
class Message:
    kind: str
    frm: str
    to: str
    term: int
    # RequestVote
    prevote: bool = False
    last_index: int = 0
    last_term: int = 0
    granted: bool = False
    # AppendEntries
    prev_index: int = 0
    prev_term: int = 0
    entries: list[Entry] = field(default_factory=list)
    commit: int = 0
    # AppendEntries response
    success: bool = False
    match: int = 0
    conflict_index: int = 0
    conflict_term: int | None = None
    # heartbeat round, echoed back; a ReadIndex waits for a majority of a round
    round: int = 0
    # InstallSnapshot
    snapshot: Snapshot | None = None

    def to_json(self) -> dict:
        d = {k: v for k, v in self.__dict__.items() if k not in ("entries", "snapshot")}
        d["entries"] = [e.to_json() for e in self.entries]
        if self.snapshot is not None:
            s = self.snapshot
            d["snapshot"] = {"index": s.index, "term": s.term, "data": s.data}
        return d

    @staticmethod
    def from_json(d: dict) -> "Message":
        d = dict(d)
        d["entries"] = [Entry.from_json(e) for e in d.get("entries", [])]
        s = d.get("snapshot")
        d["snapshot"] = Snapshot(s["index"], s["term"], s["data"]) if s else None
        return Message(**d)


@dataclass
class ReadState:
    """A ReadIndex request that is now safe to serve.

    Serve it once the state machine has applied ``index``.
    """

    ctx: Any
    index: int


class Raft:
    def __init__(
        self,
        id: str,
        peers: list[str],
        storage: MemoryStorage | None = None,
        *,
        election_ticks: int = 10,
        heartbeat_ticks: int = 2,
        prevote: bool = True,
        check_quorum: bool = True,
        rng: random.Random | None = None,
    ) -> None:
        assert heartbeat_ticks < election_ticks
        self.id = id
        self.peers = sorted(set(peers) - {id})
        self.storage = storage if storage is not None else MemoryStorage()
        self.election_ticks = election_ticks
        self.heartbeat_ticks = heartbeat_ticks
        self.prevote = prevote
        self.check_quorum = check_quorum
        self.rng = rng or random.Random()

        self.term, self.vote = self.storage.hard_state()
        snap = self.storage.snapshot
        # The commit index isn't stored. After a restart only the snapshot is
        # known to be committed; the leader tells us the rest.
        self.commit = snap.index
        self.applied = snap.index
        self.role = FOLLOWER
        self.leader: str | None = None

        self._elapsed = 0  # ticks since we last heard from a leader (or since we campaigned)
        self._hb_elapsed = 0
        self._timeout = 0
        self._reset_timeout()

        self._votes: dict[str, bool] = {}
        self._next: dict[str, int] = {}
        self._match: dict[str, int] = {}
        self._active: set[str] = set()  # peers heard from in this election period (check quorum)
        self._round = 0  # heartbeat round, for ReadIndex
        self._acked: dict[str, int] = {}  # highest round each peer acknowledged
        self._pending_reads: list[tuple[Any, int, int]] = []  # (ctx, index, round)

        self._out: list[Message] = []
        self._reads: list[ReadState] = []
        # a snapshot received from the leader, for the state machine to load
        self.pending_snapshot: Snapshot | None = None

    # ------------------------------------------------------------------
    # public API
    # ------------------------------------------------------------------

    @property
    def quorum(self) -> int:
        return (len(self.peers) + 1) // 2 + 1

    def last_index(self) -> int:
        return self.storage.last_index()

    def last_term(self) -> int:
        t = self.storage.term(self.last_index())
        assert t is not None
        return t

    def tick(self) -> None:
        if self.role == LEADER:
            self._hb_elapsed += 1
            self._elapsed += 1
            if self._elapsed >= self.election_ticks:
                self._elapsed = 0
                if self.check_quorum and len(self._active) + 1 < self.quorum:
                    self._become_follower(self.term, None)
                    return
                self._active = set()
            if self._hb_elapsed >= self.heartbeat_ticks:
                self._hb_elapsed = 0
                self._heartbeat()
        else:
            self._elapsed += 1
            if self._elapsed >= self._timeout:
                self._campaign(pre=self.prevote)

    def propose(self, data: Any) -> int | None:
        """Append ``data`` to the log if this node is the leader.

        Returns the index the entry got, or ``None`` if this node isn't the
        leader (ask ``self.leader``). An index is not a promise: the entry can
        still be lost if this leader is replaced before it commits, which the
        caller notices because a different entry gets applied at that index.
        """
        first = self.propose_batch([data])
        return first

    def propose_batch(self, batch: list[Any]) -> int | None:
        """Append several commands with one storage write ("group commit").

        An fsync costs about the same for one entry as for fifty, so a server
        with many clients waiting writes their commands together. Returns the
        index of the first one; the rest follow it.
        """
        if self.role != LEADER:
            return None
        first = self.last_index() + 1
        self.storage.append(first, [Entry(self.term, data) for data in batch])
        self._maybe_commit()
        for p in self.peers:
            self._send_append(p)
        return first

    def read_index(self, ctx: Any) -> bool:
        """Start a linearizable read (Raft thesis §6.4, "ReadIndex").

        The leader remembers its commit index and checks, with one round of
        heartbeats, that it is still the leader. Once a majority answers, every
        write that finished before the read started is at or below that index,
        so reading the state machine after applying it is linearizable, and
        nothing is written to the log.

        Returns ``False`` if this node can't serve the read now (not the
        leader, or hasn't committed an entry of its term yet, so it doesn't
        know the real commit index). The read comes out of ``take_reads()``
        with ``ctx``.
        """
        if self.role != LEADER or self.storage.term(self.commit) != self.term:
            return False
        if not self.peers:
            self._reads.append(ReadState(ctx, self.commit))
            return True
        self._round += 1
        self._pending_reads.append((ctx, self.commit, self._round))
        self._heartbeat()
        return True

    def take_messages(self) -> list[Message]:
        out, self._out = self._out, []
        return out

    def take_committed(self) -> list[tuple[int, Entry]]:
        """Committed entries not yet applied, in order. Marks them applied."""
        if self.applied >= self.commit:
            return []
        lo = self.applied + 1
        entries = self.storage.entries(lo, self.commit)
        self.applied = self.commit
        return [(lo + i, e) for i, e in enumerate(entries)]

    def take_reads(self) -> list[ReadState]:
        out, self._reads = self._reads, []
        return out

    def compact(self, index: int, data: Any) -> None:
        """Snapshot the state machine at ``index`` (already applied) and drop
        the log up to it."""
        assert index <= self.applied
        if index > self.storage.snapshot.index:
            self.storage.compact(index, data)

    def status(self) -> dict:
        return {
            "id": self.id,
            "role": self.role,
            "term": self.term,
            "vote": self.vote,
            "leader": self.leader,
            "commit": self.commit,
            "applied": self.applied,
            "last_index": self.last_index(),
            "snapshot_index": self.storage.snapshot.index,
            "match": dict(self._match) if self.role == LEADER else {},
        }

    # ------------------------------------------------------------------
    # message handling
    # ------------------------------------------------------------------

    def step(self, m: Message) -> None:
        if m.term > self.term:
            if m.kind == VOTE:
                # Check quorum: while we hear from a leader, a node asking for
                # votes is one that got cut off. Ignore it instead of letting
                # its higher term depose a working leader.
                if self.check_quorum and self.leader is not None and self._elapsed < self.election_ticks:
                    return
                if m.prevote:
                    self._handle_vote(m)  # a pre-vote doesn't change our term
                    return
                self._become_follower(m.term, None)
            elif m.kind == VOTE_RESP and m.prevote and m.granted:
                pass  # granted pre-votes carry the term we'd campaign at
            else:
                leader = m.frm if m.kind in (APPEND, SNAP) else None
                self._become_follower(m.term, leader)
        elif m.term < self.term:
            if m.kind in (APPEND, SNAP) or (m.kind == VOTE and m.prevote):
                # Tell a deposed leader (or a pre-candidate with an old term)
                # about the new term, so it steps down or stops trying.
                kind = VOTE_RESP if m.kind == VOTE else APPEND_RESP
                self._send(m.frm, kind, prevote=m.prevote, granted=False, success=False)
            return

        if m.kind == VOTE:
            self._handle_vote(m)
        elif m.kind == VOTE_RESP:
            self._handle_vote_resp(m)
        elif m.kind == APPEND:
            self._handle_append(m)
        elif m.kind == APPEND_RESP:
            self._handle_append_resp(m)
        elif m.kind == SNAP:
            self._handle_snapshot(m)
        elif m.kind == SNAP_RESP:
            self._handle_snapshot_resp(m)

    # --- elections ----------------------------------------------------

    def _campaign(self, pre: bool) -> None:
        self._elapsed = 0
        self._reset_timeout()
        self._votes = {self.id: True}
        if pre:
            self.role = PRE_CANDIDATE
            term = self.term + 1  # the term we'd use, not ours yet
        else:
            self.role = CANDIDATE
            self.term += 1
            self.vote = self.id
            self.storage.set_hard_state(self.term, self.vote)
            term = self.term
        self.leader = None
        if self._won():
            self._campaign(False) if pre else self._become_leader()
            return
        for p in self.peers:
            self._out.append(
                Message(VOTE, self.id, p, term, prevote=pre, last_index=self.last_index(), last_term=self.last_term())
            )

    def _handle_vote(self, m: Message) -> None:
        # §5.4.1: only vote for a candidate whose log is at least as up to date
        # as ours, so a new leader always has every committed entry.
        up_to_date = (m.last_term, m.last_index) >= (self.last_term(), self.last_index())
        if m.prevote:
            can_vote = m.term > self.term or self.vote in (None, m.frm)
            granted = can_vote and up_to_date and (self.leader is None or m.term > self.term)
            self._send(m.frm, VOTE_RESP, term=m.term if granted else self.term, prevote=True, granted=granted)
            return
        can_vote = self.vote == m.frm or (self.vote is None and self.leader is None)
        granted = can_vote and up_to_date
        if granted:
            self.vote = m.frm
            self.storage.set_hard_state(self.term, self.vote)
            self._elapsed = 0  # don't start an election right after voting
        self._send(m.frm, VOTE_RESP, granted=granted)

    def _handle_vote_resp(self, m: Message) -> None:
        if (self.role, m.prevote) not in ((PRE_CANDIDATE, True), (CANDIDATE, False)):
            return  # late response to an earlier campaign
        self._votes[m.frm] = m.granted
        if self._won():
            if self.role == PRE_CANDIDATE:
                self._campaign(pre=False)
            else:
                self._become_leader()
        elif sum(1 for v in self._votes.values() if not v) >= self.quorum:
            self._become_follower(self.term, None)

    def _won(self) -> bool:
        return sum(1 for v in self._votes.values() if v) >= self.quorum

    def _become_follower(self, term: int, leader: str | None) -> None:
        if term > self.term:
            self.term = term
            self.vote = None
            self.storage.set_hard_state(self.term, self.vote)
        self.role = FOLLOWER
        self.leader = leader
        self._elapsed = 0
        self._reset_timeout()
        self._pending_reads = []  # a deposed leader can't serve them

    def _become_leader(self) -> None:
        self.role = LEADER
        self.leader = self.id
        self._elapsed = 0
        self._hb_elapsed = 0
        self._active = set()
        self._acked = {}
        last = self.last_index()
        self._next = {p: last + 1 for p in self.peers}
        self._match = {p: 0 for p in self.peers}
        # §5.4.2 / Figure 8: a leader may only count replicas for entries of
        # its own term. Appending an empty entry now lets it commit (and with
        # it every earlier entry) without waiting for the next client write.
        self.propose(None)

    def _reset_timeout(self) -> None:
        # randomized so that two followers rarely time out together (§5.2)
        self._timeout = self.rng.randrange(self.election_ticks, 2 * self.election_ticks)

    # --- replication (leader) -------------------------------------------

    def _heartbeat(self) -> None:
        for p in self.peers:
            self._send_append(p)

    def _send_append(self, p: str) -> None:
        nxt = self._next[p]
        prev = nxt - 1
        prev_term = self.storage.term(prev)
        if prev_term is None:
            # the entries the follower needs were compacted: send the snapshot
            snap = self.storage.snapshot
            self._out.append(Message(SNAP, self.id, p, self.term, snapshot=snap, round=self._round))
            return
        last = min(self.last_index(), prev + MAX_BATCH)
        entries = self.storage.entries(nxt, last) if nxt <= last else []
        self._out.append(
            Message(
                APPEND,
                self.id,
                p,
                self.term,
                prev_index=prev,
                prev_term=prev_term,
                entries=entries,
                # never tell a follower to commit past what it's been sent
                commit=min(self.commit, last),
                round=self._round,
            )
        )
        # Pipelining: assume this arrives and send what follows next time,
        # without waiting for the answer. If it was lost, the follower rejects
        # the next message (it's missing the entry before it) and we go back.
        self._next[p] = last + 1

    def _handle_append_resp(self, m: Message) -> None:
        if self.role != LEADER:
            return
        p = m.frm
        self._active.add(p)
        self._ack_round(p, m.round)
        if m.success:
            if m.match > self._match[p]:
                self._match[p] = m.match
                self._maybe_commit()
            self._next[p] = max(self._next[p], m.match + 1)
            if self._next[p] <= self.last_index():
                self._send_append(p)  # keep going until the follower has everything
            return
        # Rejected: find where our logs agree (§5.3, with the optimization
        # from the paper's end of §5.3). If we have entries of the follower's
        # conflicting term, the agreement point is after our last one of them;
        # otherwise skip the follower's whole term.
        nxt = m.conflict_index
        if m.conflict_term is not None:
            last_of_term = self._last_index_of_term(m.conflict_term)
            if last_of_term is not None:
                nxt = last_of_term + 1
        self._next[p] = max(self._match[p] + 1, min(nxt, self._next[p] - 1 if self._next[p] > 1 else 1))
        self._send_append(p)

    def _last_index_of_term(self, term: int) -> int | None:
        i = self.last_index()
        while i >= self.storage.snapshot.index:
            t = self.storage.term(i)
            if t == term:
                return i
            if t is None or t < term:
                return None
            i -= 1
        return None

    def _maybe_commit(self) -> None:
        self._match[self.id] = self.last_index()
        matches = sorted(self._match.values(), reverse=True)
        n = matches[self.quorum - 1]  # the highest index a majority has
        # Figure 8: only an entry of the current term commits by counting
        # replicas; earlier ones commit with it.
        if n > self.commit and self.storage.term(n) == self.term:
            self.commit = n
            self._release_reads()

    def _ack_round(self, p: str, r: int) -> None:
        if r > self._acked.get(p, 0):
            self._acked[p] = r
            self._release_reads()

    def _release_reads(self) -> None:
        if not self._pending_reads:
            return
        acked = sorted([self._round] + [self._acked.get(p, 0) for p in self.peers], reverse=True)
        confirmed = acked[self.quorum - 1]  # a majority answered this round
        still = []
        for ctx, index, r in self._pending_reads:
            if r <= confirmed:
                self._reads.append(ReadState(ctx, index))
            else:
                still.append((ctx, index, r))
        self._pending_reads = still

    # --- replication (follower) -----------------------------------------

    def _handle_append(self, m: Message) -> None:
        assert self.role != LEADER, "two leaders in one term"
        self._become_follower(self.term, m.frm)  # also stops a candidate
        prev, prev_term, entries = m.prev_index, m.prev_term, m.entries

        if prev < self.commit:
            # Part of this is already committed here, and committed entries
            # never change: skip that part.
            skip = min(len(entries), self.commit - prev)
            entries = entries[skip:]
            prev += skip
            prev_term = self.storage.term(prev)
            if prev < self.commit:  # the whole message was old
                self._send(m.frm, APPEND_RESP, success=True, match=self.commit, round=m.round)
                return

        my_term = self.storage.term(prev)
        if my_term != prev_term:
            if prev > self.last_index():
                ci, ct = self.last_index() + 1, None
            else:
                # send back the conflicting term and its first index, so the
                # leader can skip the whole term
                ct = my_term
                ci = prev
                while ci - 1 > self.commit and self.storage.term(ci - 1) == ct:
                    ci -= 1
            self._send(m.frm, APPEND_RESP, success=False, conflict_index=ci, conflict_term=ct, round=m.round)
            return

        # Append, but only overwrite where the terms differ: a delayed,
        # shorter AppendEntries must not cut off entries a newer one added.
        for i, e in enumerate(entries):
            idx = prev + 1 + i
            if self.storage.term(idx) != e.term:
                assert idx > self.commit, "a committed entry would be overwritten"
                self.storage.append(idx, entries[i:])
                break
        match = prev + len(entries)
        if m.commit > self.commit:
            self.commit = min(m.commit, match)
        self._send(m.frm, APPEND_RESP, success=True, match=match, round=m.round)

    def _handle_snapshot(self, m: Message) -> None:
        self._become_follower(self.term, m.frm)
        snap = m.snapshot
        assert snap is not None
        if snap.index <= self.commit:
            self._send(m.frm, SNAP_RESP, match=self.commit, round=m.round)
            return
        self.storage.install(snap)
        self.commit = self.applied = snap.index
        self.pending_snapshot = snap
        self._send(m.frm, SNAP_RESP, match=snap.index, round=m.round)

    def _handle_snapshot_resp(self, m: Message) -> None:
        if self.role != LEADER:
            return
        self._active.add(m.frm)
        self._ack_round(m.frm, m.round)
        self._match[m.frm] = max(self._match[m.frm], m.match)
        self._next[m.frm] = max(self._next[m.frm], m.match + 1)
        self._maybe_commit()
        if self._next[m.frm] <= self.last_index():
            self._send_append(m.frm)

    # ------------------------------------------------------------------

    def _send(self, to: str, kind: str, **kw: Any) -> None:
        kw.setdefault("term", self.term)
        self._out.append(Message(kind, self.id, to, **kw))


__all__ = [
    "Raft",
    "Message",
    "ReadState",
    "Entry",
    "Snapshot",
    "FOLLOWER",
    "PRE_CANDIDATE",
    "CANDIDATE",
    "LEADER",
]
