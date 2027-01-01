"""Randomized tests of the whole system, Jepsen style.

Each seed runs a 5-node cluster with 5 clients through message loss,
duplication, reordering, partitions and crashes (including the leader's),
then heals everything and checks:

* no safety violation happened on any step (the simulator raises),
* the history of client operations is linearizable,
* the cluster recovers: there's a leader again and every client finishes.

Set ``CHAOS_SEEDS`` to run more seeds (CI runs 20, a long run 500).
"""

import os
import random

import pytest

from quorumkv.linearizability import check_history
from quorumkv.sim import Simulation

SEEDS = int(os.environ.get("CHAOS_SEEDS", "20"))


def run(seed: int, steps: int = 4000, nodes: int = 5, **net) -> Simulation:
    rng = random.Random(f"workload-{seed}")
    sim = Simulation(nodes, seed, **net)
    keys = ["x", "y", "z"]
    for t in range(steps):
        chaos_on = t < steps - 800
        if chaos_on:
            sim.chaos(0.02)
        elif t == steps - 800:
            sim.heal()
            for i in sim.ids:
                sim.restart(i)
        for c in range(5):
            if rng.random() < 0.2 and (chaos_on or t < steps - 300):
                k = rng.choice(keys)
                kind = rng.choice(["put", "get", "get", "cas", "delete"])
                v = rng.randint(0, 4)
                sim.submit(f"c{c}", kind, k, value=v, expect=rng.choice([None, v, (v + 1) % 5]))
        sim.step()
    return sim


@pytest.mark.parametrize("seed", range(SEEDS))
def test_chaos_is_linearizable_and_recovers(seed):
    sim = run(seed, drop=0.05, duplicate=0.02)
    result = check_history(sim.finish_history())
    assert result.ok, f"seed {seed}: history for key {result.key!r} is not linearizable"
    assert sim.leader() is not None, f"seed {seed}: no leader after healing"
    busy = [c.id for c in sim.clients.values() if c.op is not None]
    assert not busy, f"seed {seed}: clients never got an answer: {busy}"
    assert len(sim.history) > 200


@pytest.mark.parametrize("seed", range(max(1, SEEDS // 4)))
def test_three_nodes_with_a_lossy_network(seed):
    sim = run(1000 + seed, nodes=3, drop=0.2, duplicate=0.05, latency=(1, 8))
    assert check_history(sim.finish_history()).ok


def test_the_checker_catches_a_broken_store():
    """Make reads skip ReadIndex and answer from any node's local copy: a
    stale read should then turn up, and the checker must notice it."""
    from quorumkv import replica

    original = replica.Replica.request

    def stale_reads(self, req):
        if req.get("op") == "get":
            self._answer(req["id"], {"ok": True, "value": self.kv.get(req["key"])})
            return
        original(self, req)

    replica.Replica.request = stale_reads
    try:
        caught = 0
        for seed in range(8):
            sim = run(seed, steps=2500, drop=0.05)
            caught += not check_history(sim.finish_history()).ok
        assert caught > 0
    finally:
        replica.Replica.request = original


def test_same_seed_same_run():
    a, b = run(3, steps=1500, drop=0.1), run(3, steps=1500, drop=0.1)
    assert [o.to_json() for o in a.history] == [o.to_json() for o in b.history]
