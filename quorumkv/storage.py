"""The Raft log and the state that must survive a crash.

Raft needs three things on stable storage before a node answers a message:
the current term, who it voted for in that term, and its log. If a node forgot
its vote after a crash it could vote twice in one term, and two leaders could
be elected. If it forgot log entries it had acknowledged, a committed write
could be lost.

``MemoryStorage`` keeps all of it in memory. The simulator uses it: a crash
there throws away the node object and keeps the storage object, which is
exactly what a disk would do.

``FileStorage`` writes the same thing to a directory, with an ``fsync`` before
every call returns. Each log record carries a CRC32, so a record cut short by a
crash in the middle of a write is detected and dropped on the next start
instead of being read as garbage.

Indexes start at 1. Index 0 is an empty "entry" with term 0, so the first real
entry always has a predecessor to check against. After a snapshot, entries up
to ``snapshot_index`` are gone and ``term(snapshot_index)`` is answered from the
snapshot's metadata.
"""

from __future__ import annotations

import json
import os
import struct
import zlib
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class Entry:
    """One log entry: the term of the leader that created it, and a command.

    ``data`` is ``None`` for the empty entry a new leader appends to commit
    entries from earlier terms (see ``Raft._become_leader``).
    """

    term: int
    data: Any = None

    def to_json(self) -> dict:
        return {"term": self.term, "data": self.data}

    @staticmethod
    def from_json(d: dict) -> "Entry":
        return Entry(d["term"], d.get("data"))


@dataclass(frozen=True)
class Snapshot:
    index: int = 0  # last entry the snapshot includes
    term: int = 0  # term of that entry
    data: Any = None  # the state machine's state at ``index``


class MemoryStorage:
    def __init__(self) -> None:
        self._term = 0
        self._vote: str | None = None
        self._snap = Snapshot()
        self._entries: list[Entry] = []  # entries after the snapshot

    # --- hard state ---------------------------------------------------

    def hard_state(self) -> tuple[int, str | None]:
        return self._term, self._vote

    def set_hard_state(self, term: int, vote: str | None) -> None:
        self._term, self._vote = term, vote

    # --- log ----------------------------------------------------------

    @property
    def snapshot(self) -> Snapshot:
        return self._snap

    def first_index(self) -> int:
        """Index of the first entry still in the log (after the snapshot)."""
        return self._snap.index + 1

    def last_index(self) -> int:
        return self._snap.index + len(self._entries)

    def term(self, index: int) -> int | None:
        """Term of the entry at ``index``, or ``None`` if it's not known.

        ``None`` means either past the end of the log, or compacted into the
        snapshot (other than the snapshot's own last entry).
        """
        if index == self._snap.index:
            return self._snap.term
        if index < self._snap.index or index > self.last_index():
            return None
        return self._entries[index - self._snap.index - 1].term

    def entry(self, index: int) -> Entry:
        return self._entries[index - self._snap.index - 1]

    def entries(self, lo: int, hi: int) -> list[Entry]:
        """Entries from ``lo`` to ``hi``, both included."""
        base = self._snap.index + 1
        return self._entries[lo - base : hi - base + 1]

    def append(self, index: int, entries: list[Entry]) -> None:
        """Put ``entries`` at ``index`` onwards, dropping whatever was there.

        Raft only ever overwrites entries that aren't committed, so dropping
        the tail is safe (the leader's log wins).
        """
        assert self._snap.index < index <= self.last_index() + 1, (index, self.last_index())
        del self._entries[index - self._snap.index - 1 :]
        self._entries.extend(entries)

    # --- snapshots ----------------------------------------------------

    def compact(self, index: int, data: Any) -> None:
        """Replace entries up to ``index`` (applied ones) with a snapshot."""
        assert self._snap.index < index <= self.last_index()
        term = self.term(index)
        assert term is not None
        self._entries = self._entries[index - self._snap.index :]
        self._snap = Snapshot(index, term, data)

    def install(self, snap: Snapshot) -> None:
        """Take a snapshot sent by the leader.

        If the log already has the snapshot's last entry, the entries after it
        agree with the leader too (log matching), so they are kept. Otherwise
        the whole log is replaced.
        """
        if self.term(snap.index) == snap.term and snap.index <= self.last_index():
            self._entries = self._entries[snap.index - self._snap.index :]
        else:
            self._entries = []
        self._snap = snap


class FileStorage(MemoryStorage):
    """``MemoryStorage`` that is also written to ``directory``.

    Files:
      ``state.json``    term and vote, replaced atomically (write, fsync, rename)
      ``snapshot.json`` the latest snapshot, replaced atomically
      ``log.bin``       records ``[length u32][crc32 u32][json]``, one per entry,
                        each starting with the entry's index

    Truncating the log (when a new leader overwrites uncommitted entries) or
    compacting it rewrites ``log.bin`` through a temporary file and a rename,
    so a crash leaves either the old file or the new one.
    """

    _HEADER = struct.Struct("<II")

    def __init__(self, directory: str) -> None:
        super().__init__()
        self.dir = directory
        os.makedirs(directory, exist_ok=True)
        self._load()
        self._log = open(self._path("log.bin"), "ab")

    def _path(self, name: str) -> str:
        return os.path.join(self.dir, name)

    # --- loading ------------------------------------------------------

    def _load(self) -> None:
        state = _read_json(self._path("state.json"))
        if state:
            self._term, self._vote = state["term"], state["vote"]
        snap = _read_json(self._path("snapshot.json"))
        if snap:
            self._snap = Snapshot(snap["index"], snap["term"], snap["data"])
        self._entries = []
        path = self._path("log.bin")
        if not os.path.exists(path):
            return
        with open(path, "rb") as f:
            raw = f.read()
        good = 0  # bytes that form complete, valid records
        pos = 0
        while pos + self._HEADER.size <= len(raw):
            length, crc = self._HEADER.unpack_from(raw, pos)
            body = raw[pos + self._HEADER.size : pos + self._HEADER.size + length]
            if len(body) < length or zlib.crc32(body) != crc:
                break  # torn or corrupt record: everything from here was not acknowledged
            rec = json.loads(body)
            index = rec["index"]
            if index > self._snap.index:
                # a record for an index already in memory means that entry and
                # everything after it was overwritten later
                if index <= self.last_index():
                    del self._entries[index - self._snap.index - 1 :]
                if index == self.last_index() + 1:
                    self._entries.append(Entry.from_json(rec["entry"]))
            pos += self._HEADER.size + length
            good = pos
        if good < len(raw):
            with open(path, "r+b") as f:
                f.truncate(good)
                _fsync(f)

    # --- writes -------------------------------------------------------

    def set_hard_state(self, term: int, vote: str | None) -> None:
        if (term, vote) == (self._term, self._vote):
            return
        super().set_hard_state(term, vote)
        _write_atomic(self._path("state.json"), {"term": term, "vote": vote})

    def append(self, index: int, entries: list[Entry]) -> None:
        overwrites = index <= self.last_index()
        super().append(index, entries)
        if overwrites:
            self._rewrite_log()
            return
        for i, e in enumerate(entries):
            self._log.write(self._record(index + i, e))
        self._log.flush()
        _fsync(self._log)

    def compact(self, index: int, data: Any) -> None:
        super().compact(index, data)
        self._save_snapshot()

    def install(self, snap: Snapshot) -> None:
        super().install(snap)
        self._save_snapshot()

    def _save_snapshot(self) -> None:
        s = self._snap
        _write_atomic(self._path("snapshot.json"), {"index": s.index, "term": s.term, "data": s.data})
        self._rewrite_log()

    def _record(self, index: int, e: Entry) -> bytes:
        body = json.dumps({"index": index, "entry": e.to_json()}, separators=(",", ":")).encode()
        return self._HEADER.pack(len(body), zlib.crc32(body)) + body

    def _rewrite_log(self) -> None:
        self._log.close()
        tmp = self._path("log.bin.tmp")
        with open(tmp, "wb") as f:
            for i, e in enumerate(self._entries):
                f.write(self._record(self._snap.index + 1 + i, e))
            f.flush()
            _fsync(f)
        os.replace(tmp, self._path("log.bin"))
        _fsync_dir(self.dir)
        self._log = open(self._path("log.bin"), "ab")

    def close(self) -> None:
        self._log.close()


def _read_json(path: str) -> dict | None:
    try:
        with open(path) as f:
            return json.load(f)
    except FileNotFoundError:
        return None


def _write_atomic(path: str, obj: dict) -> None:
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f)
        f.flush()
        _fsync(f)
    os.replace(tmp, path)
    _fsync_dir(os.path.dirname(path))


def _fsync(f) -> None:
    os.fsync(f.fileno())


def _fsync_dir(directory: str) -> None:
    # makes the rename itself durable; not supported on Windows
    if os.name == "nt":
        return
    fd = os.open(directory or ".", os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
