"""The key-value store that Raft replicates.

Every node applies the same committed commands in the same order, so every
node ends up with the same dictionary. That's the whole trick of state machine
replication: Raft only has to agree on the order of the log.

Commands:

    {"op": "put",    "key": k, "value": v}
    {"op": "delete", "key": k}
    {"op": "cas",    "key": k, "expect": old, "value": new}   # compare-and-swap
    {"op": "get",    "key": k}                                  # read through the log

Each command can carry ``client`` and ``seq``. A client that didn't get an
answer (the leader crashed, a message was lost) sends the same command again
with the same ``seq``. If the first attempt was committed after all, applying
the retry would do the write twice. So the store remembers, per client, the
last ``seq`` it applied and the result, and answers a repeat from that record
without applying it again (Raft thesis §6.3). This makes every command take
effect exactly once, however often it's retried.

The sessions are part of the replicated state and of the snapshot, so a new
leader still knows about retries of commands the old one applied.
"""

from __future__ import annotations

import copy
from typing import Any


class KVStore:
    def __init__(self) -> None:
        self.data: dict[str, Any] = {}
        # client id -> (last seq applied, its result)
        self.sessions: dict[str, tuple[int, Any]] = {}

    def apply(self, cmd: Any) -> Any:
        if cmd is None:  # a new leader's empty entry
            return None
        client, seq = cmd.get("client"), cmd.get("seq")
        if client is not None:
            last = self.sessions.get(client)
            if last is not None and seq <= last[0]:
                # a retry of something already applied: same answer, no effect
                return last[1] if seq == last[0] else {"ok": False, "error": "stale request"}
        result = self._run(cmd)
        if client is not None:
            self.sessions[client] = (seq, result)
        return result

    def _run(self, cmd: dict) -> Any:
        op, key = cmd["op"], cmd.get("key")
        if op == "put":
            self.data[key] = cmd["value"]
            return {"ok": True}
        if op == "delete":
            existed = key in self.data
            self.data.pop(key, None)
            return {"ok": True, "existed": existed}
        if op == "cas":
            current = self.data.get(key)
            if current == cmd.get("expect"):
                if cmd["value"] is None:
                    self.data.pop(key, None)
                else:
                    self.data[key] = cmd["value"]
                return {"ok": True, "swapped": True}
            return {"ok": True, "swapped": False, "value": current}
        if op == "get":
            return {"ok": True, "value": self.data.get(key)}
        return {"ok": False, "error": f"unknown op {op!r}"}

    def get(self, key: str) -> Any:
        return self.data.get(key)

    # --- snapshots ----------------------------------------------------

    def snapshot(self) -> dict:
        return {
            "data": copy.deepcopy(self.data),
            "sessions": {c: [s, copy.deepcopy(r)] for c, (s, r) in self.sessions.items()},
        }

    def restore(self, snap: dict | None) -> None:
        snap = snap or {}
        self.data = copy.deepcopy(snap.get("data", {}))
        self.sessions = {c: (s, copy.deepcopy(r)) for c, (s, r) in snap.get("sessions", {}).items()}
