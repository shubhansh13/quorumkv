"""Deliberately broken replicas.

A checker that always says "correct" is worthless, so these exist to be
caught. Each removes one protection the real ``Replica`` has. They're used by
the tests and by the playground's bug switch, never by the server.
"""

from __future__ import annotations

from .kv import KVStore
from .replica import Replica


class StaleReads(Replica):
    """Answers reads from its own copy, without checking it's still in charge.

    Looks fine until the network splits: the cut-off side keeps answering
    with values the other side has already replaced.
    """

    def _request(self, req: dict, commands: list[dict]) -> None:
        if req.get("op") == "get":
            self._answer(req["id"], {"ok": True, "value": self.kv.get(req["key"])})
            return
        super()._request(req, commands)


class _NoSessions(KVStore):
    def apply(self, cmd):
        return None if cmd is None else self._run(cmd)


class DoubleApply(Replica):
    """Doesn't remember which writes it already applied.

    A client that got no answer retries. If the first attempt did commit, the
    write happens twice, and can undo somebody else's write in between.
    """

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        kv = _NoSessions()
        kv.restore(self.storage.snapshot.data)
        self.kv = kv


MUTANTS = {"stale_reads": StaleReads, "double_apply": DoubleApply}
