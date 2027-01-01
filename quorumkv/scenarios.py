"""Short guided runs for the playground.

A scenario is a generator that gets the playground and yields once per tick.
Between yields it breaks things, sends operations and changes the caption, so
each story reads top to bottom. They wait for things to happen in the real
simulation instead of assuming when they do, and with a fixed seed they always
play the same way.
"""

from __future__ import annotations

from typing import Any, Callable, Iterator


def _ticks(n: int) -> Iterator[None]:
    for _ in range(n):
        yield


def _until(cond: Callable[[], Any], limit: int = 600) -> Iterator[None]:
    for _ in range(limit):
        if cond():
            return
        yield
    raise RuntimeError("the scenario got stuck")


def _op(pg, client: str, op: str, key: str, value: Any = None, target: str | None = None) -> Iterator[None]:
    """Send one operation and wait for its answer."""
    pg.sim.submit(client, op, key, value=value, target=target)
    yield from _until(lambda: pg.sim.clients[client].op is None)


def _new_leader(pg, old: str) -> Iterator[None]:
    sim = pg.sim
    term = sim.nodes[old].raft.term if sim.nodes[old] else sim.storages[old].hard_state()[0]
    yield from _until(lambda: sim.leader() not in (None, old) and sim.nodes[sim.leader()].raft.term > term)


def failover(pg) -> Iterator[None]:
    sim = pg.sim
    pg.say("Five servers start with no leader. The first one to time out asks the others for votes.")
    yield from _until(sim.leader)
    lead = sim.leader()
    pg.say(f"{lead} got a majority, so it leads. Every write goes through it, and counts once three of five have it.")
    yield from _ticks(25)
    for v in (1, 2, 3):
        yield from _op(pg, "ana", "put", "x", v, lead)
    yield from _ticks(25)
    pg.say(f"Now {lead} crashes. Nobody announces it: the others only notice that its heartbeats stopped.")
    sim.crash(lead)
    yield from _ticks(20)
    yield from _until(lambda: sim.leader() is not None)
    new = sim.leader()
    pg.say(f"{new} took over in a higher term. A server only wins if its log has every committed write, so nothing was lost.")
    yield from _ticks(40)
    yield from _op(pg, "ben", "get", "x", target=new)
    yield from _op(pg, "ana", "put", "x", 4, new)
    yield from _ticks(25)
    pg.say(f"{lead} restarts from its disk. The leader sends it the writes it missed.")
    sim.restart(lead)
    yield from _until(lambda: sim.nodes[lead].raft.commit >= sim.nodes[sim.leader()].raft.commit)
    yield from _ticks(30)
    pg.check()
    pg.say("All five logs match again, and the checker confirms that every answer was correct.")
    yield from _ticks(60)


def split_brain(pg) -> Iterator[None]:
    sim = pg.sim
    pg.say("A network split is the hard case: both halves are alive, and neither knows what the other is doing.")
    yield from _until(sim.leader)
    old = sim.leader()
    yield from _op(pg, "ana", "put", "x", "red", old)
    yield from _ticks(25)
    friend = next(i for i in sim.ids if i != old)
    sim.partition([old, friend])
    pg.say(f"The network splits. {old} still believes it leads, but it can only reach {friend}.")
    yield from _ticks(6)
    sim.submit("ana", "put", "x", value="blue", target=old)
    yield from _ticks(22)
    pg.say("Ana writes blue on the small side. It's stored on two servers, which isn't a majority, so she gets no answer.")
    yield from _until(lambda: any(
        sim.nodes[i].is_leader and sim.group[i] != sim.group[old] for i in sim.ids))
    yield from _ticks(45)
    lead = next(i for i in sim.ids if sim.nodes[i].is_leader and sim.group[i] != sim.group[old])
    pg.say(f"The other three elect {lead}. {old} notices it lost its majority and steps down, and Ana's client tries again.")
    yield from _until(lambda: sim.clients["ana"].op is None)
    yield from _op(pg, "ben", "put", "x", "green", lead)
    yield from _ticks(30)
    pg.say("The network heals. The pale entry that never reached a majority is replaced by what the majority agreed on.")
    sim.heal()
    yield from _until(lambda: all(n.raft.commit == sim.nodes[sim.leader()].raft.commit for n in sim.nodes.values()))
    yield from _op(pg, "ana", "get", "x")
    yield from _ticks(30)
    pg.check()
    pg.say("One history, no conflict. Ana's retry was applied once even though she sent it more than once.")
    yield from _ticks(60)


def stale_read(pg) -> Iterator[None]:
    yield from _stale_read(pg, broken=True)


def stale_read_fixed(pg) -> Iterator[None]:
    yield from _stale_read(pg, broken=False)


def _stale_read(pg, broken: bool) -> Iterator[None]:
    sim = pg.sim
    if broken:
        pg.say("This version has a real bug: servers answer reads from their own copy without checking they're still in charge.")
    else:
        pg.say("The same story without the bug: before answering a read, the leader confirms a majority still follows it.")
    yield from _until(sim.leader)
    old = sim.leader()
    yield from _op(pg, "ana", "put", "x", "old", old)
    yield from _ticks(35)
    sim.partition([old])
    pg.say(f"{old} is cut off from everyone, and doesn't know it yet.")
    # the other four need a full election timeout; freeze nothing, just wait
    yield from _new_leader(pg, old)
    lead = sim.leader()
    pg.say(f"{lead} takes over, and Ana replaces the value with “new”. She gets her confirmation.")
    yield from _op(pg, "ana", "put", "x", "new", lead)
    yield from _ticks(20)
    sim.submit("ben", "get", "x", target=old)
    if broken:
        pg.say(f"Then Ben asks {old}, which still has the old copy.")
        yield from _until(lambda: sim.clients["ben"].op is None)
        yield from _ticks(25)
        pg.check()
        pg.say("Ben was told “old” after “new” was confirmed. The checker finds that no order of events can explain it.")
    else:
        pg.say(f"Then Ben asks {old}. It can't reach a majority, so it refuses, and his client asks another server.")
        yield from _until(lambda: sim.clients["ben"].op is None)
        yield from _ticks(25)
        pg.check()
        pg.say("Ben gets “new”. Slower for him, but never wrong.")
    yield from _ticks(60)


SCENARIOS = {
    "failover": {"title": "A leader crashes", "run": failover, "seed": 4},
    "split_brain": {"title": "The network splits", "run": split_brain, "seed": 2},
    "stale_read": {"title": "A bug gets caught", "run": stale_read, "seed": 3, "bug": "stale_reads"},
    "stale_read_fixed": {"title": "The bug, fixed", "run": stale_read_fixed, "seed": 3},
}
