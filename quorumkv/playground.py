"""What the browser dashboard calls (through Pyodide). It wraps a Simulation
with background clients and guided scenarios and returns plain JSON, so the
JavaScript side stays thin and all the logic is the tested Python."""

from __future__ import annotations

import json
import random

from .linearizability import check_history, explain
from .mutants import MUTANTS
from .replica import Replica
from .scenarios import SCENARIOS
from .sim import Op, SafetyViolation, Simulation

TIMELINE = 260  # ticks of client history the dashboard draws


class Playground:
    def __init__(self, nodes: int = 5, seed: int = 1, scenario: str | None = None, bug: str | None = None) -> None:
        spec = SCENARIOS[scenario] if scenario else {}
        seed = spec.get("seed", seed)
        bug = spec.get("bug", bug) or None
        self.seed, self.bug, self.scenario = seed, bug, scenario
        self.sim = Simulation(nodes, seed, latency=(3, 9), election_ticks=40, heartbeat_ticks=8,
                              snapshot_every=40, request_timeout=120,
                              replica_class=MUTANTS[bug] if bug else Replica)
        self.rng = random.Random(f"clients-{seed}")
        self.load = scenario is None  # background clients; off during a story
        self.auto_chaos = False
        self.caption = ""
        self.verdict: dict | None = None
        self.failed: str | None = None  # a safety violation stops the run
        self._script = spec["run"](self) if scenario else None

    # --- time -------------------------------------------------------------

    def advance(self) -> None:
        if self.failed:
            return
        if self._script is not None:
            try:
                next(self._script)
            except StopIteration:
                self._script = None
        sim = self.sim
        if self.auto_chaos:
            sim.chaos(0.006)
        if self.load:
            for c in ("ana", "ben", "cho"):
                if self.rng.random() < 0.035:
                    v = self.rng.randint(0, 9)
                    sim.submit(c, self.rng.choice(["put", "get", "get", "cas"]), self.rng.choice("xy"),
                               value=v, expect=self.rng.choice([None, (v + 1) % 10]))
        try:
            sim.step()
        except SafetyViolation as e:
            self.failed = str(e)

    def step(self, n: int = 1) -> str:
        for _ in range(n):
            self.advance()
        return self.state()

    @property
    def finished(self) -> bool:
        return self.scenario is not None and self._script is None

    def say(self, text: str) -> None:
        self.caption = text

    # --- what the page draws ------------------------------------------------

    def snapshot(self) -> dict:
        s = self.sim.snapshot_state()
        since = self.sim.now - TIMELINE
        ops = [o for o in self.sim.history[-60:] if o.end >= since]
        ops += [c.op for c in self.sim.clients.values() if c.op is not None]
        s["ops"] = [_op_json(o) for o in sorted(ops, key=lambda o: (o.start, o.client))]
        s.update(load=self.load, auto_chaos=self.auto_chaos, drop=self.sim.drop, seed=self.seed, bug=self.bug,
                 caption=self.caption, scenario=self.scenario, finished=self.finished,
                 verdict=self.verdict, failed=self.failed)
        return s

    def state(self) -> str:
        return json.dumps(self.snapshot())

    # --- controls -------------------------------------------------------------

    def toggle_node(self, i: str) -> None:
        if self.sim.alive(i):
            self.sim.crash(i)
        else:
            self.sim.restart(i)

    def isolate_leader(self) -> None:
        lead = self.sim.leader()
        if lead:
            self.sim.heal()
            self.sim.partition([lead])

    def split(self) -> None:
        ids = list(self.sim.ids)
        self.rng.shuffle(ids)
        self.sim.heal()
        self.sim.partition(ids[: len(ids) // 2])

    def heal(self) -> None:
        self.sim.heal()

    def set_drop(self, p: float) -> None:
        self.sim.drop = max(0.0, min(0.9, p))

    def set_load(self, on: bool) -> None:
        self.load = bool(on)

    def set_chaos(self, on: bool) -> None:
        self.auto_chaos = bool(on)

    def submit(self, op: str, key: str, value: str = "", expect: str = "", target: str = "") -> bool:
        def parse(t: str):
            if t == "":
                return None
            try:
                return json.loads(t)
            except ValueError:
                return t

        return self.sim.submit("you", op, key, value=parse(value), expect=parse(expect), target=target or None)

    def check(self) -> None:
        history = self.sim.finish_history()
        r = check_history(history)
        proof = [] if r.ok else [_op_json(o) for o in (explain(history) or [])][-12:]
        self.verdict = {"ok": r.ok, "key": r.key, "ops": len(history), "at": self.sim.now, "proof": proof}


def _op_json(o: Op) -> dict:
    return {"client": o.client, "start": o.start, "end": o.end, "text": describe(o)}


def describe(o: Op) -> str:
    r = o.result or {}
    waiting = o.end is None

    def v(x) -> str:
        return "nothing" if x is None else str(x)

    if o.op == "put":
        return f"{o.key} = {v(o.value)}"
    if o.op == "get":
        return f"read {o.key}" + ("" if waiting else f": {v(r.get('value'))}")
    if o.op == "delete":
        return f"delete {o.key}"
    text = f"{o.key}: {v(o.expect)} to {v(o.value)}"
    return text if waiting or r.get("swapped") else text + " (no)"
