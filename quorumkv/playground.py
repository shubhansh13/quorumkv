"""What the browser dashboard calls (through Pyodide). It wraps a Simulation
with background clients and returns plain JSON, so the JavaScript side stays
thin and all the logic is the tested Python."""

from __future__ import annotations

import json
import random

from .linearizability import check_history
from .sim import Simulation


class Playground:
    def __init__(self, nodes: int = 5, seed: int = 1) -> None:
        self.seed = seed
        self.sim = Simulation(nodes, seed, latency=(3, 9), election_ticks=40, heartbeat_ticks=8,
                              snapshot_every=40, request_timeout=120)
        self.rng = random.Random(f"clients-{seed}")
        self.load = True  # background clients
        self.auto_chaos = False
        self.ui_results: list[dict] = []
        self._ui_ops = 0

    def step(self, n: int = 1) -> str:
        for _ in range(n):
            if self.auto_chaos:
                self.sim.chaos(0.006)
            if self.load:
                for c in range(3):
                    if self.rng.random() < 0.02:
                        v = self.rng.randint(0, 9)
                        self.sim.submit(f"client{c + 1}", self.rng.choice(["put", "get", "cas"]),
                                        self.rng.choice("abc"), value=v, expect=self.rng.choice([None, v]))
            before = len(self.sim.history)
            self.sim.step()
            for op in self.sim.history[before:]:
                if op.client == "you":
                    self.ui_results.append(op.to_json())
        return self.state()

    def state(self) -> str:
        s = self.sim.snapshot_state()
        s["ui"] = self.ui_results[-6:]
        s["load"] = self.load
        s["auto_chaos"] = self.auto_chaos
        s["drop"] = self.sim.drop
        s["seed"] = self.seed
        return json.dumps(s)

    # --- controls -------------------------------------------------------

    def toggle_node(self, i: str) -> None:
        if self.sim.alive(i):
            self.sim.crash(i)
        else:
            self.sim.restart(i)

    def isolate_leader(self) -> None:
        lead = self.sim.leader()
        if lead:
            self.sim.partition([lead])

    def split(self) -> None:
        ids = list(self.sim.ids)
        self.rng.shuffle(ids)
        self.sim.partition(ids[: len(ids) // 2])

    def heal(self) -> None:
        self.sim.heal()

    def set_drop(self, p: float) -> None:
        self.sim.drop = max(0.0, min(0.9, p))

    def set_load(self, on: bool) -> None:
        self.load = bool(on)

    def set_chaos(self, on: bool) -> None:
        self.auto_chaos = bool(on)

    def submit(self, op: str, key: str, value: str = "", expect: str = "") -> bool:
        def parse(t: str):
            if t == "":
                return None
            try:
                return json.loads(t)
            except ValueError:
                return t

        return self.sim.submit("you", op, key, value=parse(value), expect=parse(expect))

    def check(self) -> str:
        history = self.sim.finish_history()
        r = check_history(history)
        return json.dumps({"ok": r.ok, "key": r.key, "ops": len(history)})
