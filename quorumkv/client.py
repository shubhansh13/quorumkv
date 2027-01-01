"""A client for a running cluster.

It finds the leader by itself (a follower answers "not_leader" and names the
leader), and retries an operation that got no answer with the same sequence
number, so a retried write can't be applied twice.
"""

from __future__ import annotations

import json
import random
import socket
import time
import uuid
from typing import Any


class ClusterError(Exception):
    pass


class Client:
    def __init__(self, addrs: list[str], *, timeout: float = 10.0, client_id: str | None = None) -> None:
        self.addrs = list(addrs)
        self.timeout = timeout
        self.client_id = client_id or uuid.uuid4().hex[:12]
        self.seq = 0
        self._leader: str | None = None

    # --- operations -----------------------------------------------------

    def put(self, key: str, value: Any) -> None:
        self._write({"op": "put", "key": key, "value": value})

    def get(self, key: str) -> Any:
        return self._call({"op": "get", "key": key})["value"]

    def delete(self, key: str) -> bool:
        return self._write({"op": "delete", "key": key})["existed"]

    def cas(self, key: str, expect: Any, value: Any) -> bool:
        """Set ``key`` to ``value`` only if it is ``expect`` now (``None`` = absent)."""
        return self._write({"op": "cas", "key": key, "expect": expect, "value": value})["swapped"]

    # --- plumbing -------------------------------------------------------

    def _write(self, req: dict) -> dict:
        self.seq += 1
        return self._call(dict(req, client=self.client_id, seq=self.seq))

    def _call(self, req: dict) -> dict:
        deadline = time.monotonic() + self.timeout
        addr = self._leader or random.choice(self.addrs)
        last_error = None
        while time.monotonic() < deadline:
            try:
                answer = request(addr, dict(req, type="client"), timeout=min(6.0, deadline - time.monotonic()))
            except OSError as e:
                last_error = e
                answer = {"ok": False, "error": str(e)}
            if answer.get("ok"):
                self._leader = addr
                return answer
            last_error = answer.get("error")
            hint = answer.get("leader_addr")
            if hint and hint != addr:
                addr = hint
            else:
                # no leader known (an election is going on): try another node shortly
                addr = random.choice([a for a in self.addrs if a != addr] or self.addrs)
                time.sleep(0.05)
        raise ClusterError(f"no answer from the cluster: {last_error}")


def request(addr: str, body: dict, timeout: float = 5.0) -> dict:
    host, port = addr.rsplit(":", 1)
    with socket.create_connection((host, int(port)), timeout=timeout) as s:
        s.sendall(json.dumps(body).encode() + b"\n")
        f = s.makefile("rb")
        line = f.readline()
        if not line:
            raise ConnectionError("connection closed")
        return json.loads(line)


def status(addr: str) -> dict:
    return request(addr, {"type": "status"}, timeout=2.0)
