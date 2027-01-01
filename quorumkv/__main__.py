"""Command line: run a node, talk to a cluster, or watch a local demo.

    python -m quorumkv serve --id n1 --cluster n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003
    python -m quorumkv put  --cluster 127.0.0.1:7001,127.0.0.1:7002 city Bhopal
    python -m quorumkv get  --cluster 127.0.0.1:7001 city
    python -m quorumkv cas  --cluster ... counter 1 2
    python -m quorumkv status --cluster ...
    python -m quorumkv demo            # starts 3 nodes, kills the leader, shows nothing is lost
    python -m quorumkv bench           # write throughput of 3 local nodes
    python -m quorumkv simulate --seeds 50
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time

from .client import Client, ClusterError, status
from .server import Server, parse_cluster


def _value(text: str):
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return text


def _addrs(spec: str) -> list[str]:
    return [p.split("=")[-1].strip() for p in spec.split(",")]


def cmd_serve(a) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    server = Server(a.id, parse_cluster(a.cluster), a.data, tick_ms=a.tick_ms)
    try:
        asyncio.run(server.serve_forever())
    except KeyboardInterrupt:
        pass


def cmd_client(a) -> None:
    c = Client(_addrs(a.cluster))
    try:
        if a.cmd == "put":
            c.put(a.key, _value(a.value))
            print("ok")
        elif a.cmd == "get":
            print(json.dumps(c.get(a.key)))
        elif a.cmd == "delete":
            print("deleted" if c.delete(a.key) else "not found")
        elif a.cmd == "cas":
            print("swapped" if c.cas(a.key, _value(a.expect), _value(a.value)) else "not swapped")
    except ClusterError as e:
        sys.exit(str(e))


def cmd_status(a) -> None:
    for addr in _addrs(a.cluster):
        try:
            s = status(addr)
            print(f"{s['id']:>4} {addr:<16} {s['role']:<13} term {s['term']:<4} "
                  f"commit {s['commit']:<6} last {s['last_index']:<6} leader {s['leader']}")
        except OSError:
            print(f"     {addr:<16} down")


def cmd_simulate(a) -> None:
    from .linearizability import check_history
    from .sim import Simulation
    import random

    bad = 0
    for seed in range(a.seeds):
        rng = random.Random(seed)
        sim = Simulation(a.nodes, seed, drop=a.drop, duplicate=0.02)
        for t in range(a.steps):
            if t < a.steps - 800:
                sim.chaos(0.02)
            elif t == a.steps - 800:
                sim.heal()
                for i in sim.ids:
                    sim.restart(i)
            for c in range(5):
                if rng.random() < 0.2 and t < a.steps - 300:
                    v = rng.randint(0, 4)
                    sim.submit(f"c{c}", rng.choice(["put", "get", "get", "cas", "delete"]), rng.choice("xyz"),
                               value=v, expect=rng.choice([None, v]))
            sim.step()
        r = check_history(sim.finish_history())
        bad += not r.ok
        print(f"seed {seed:>4}: {len(sim.history):>4} ops, {sim.stats['elections']:>2} elections, "
              f"{sim.stats['dropped']:>5} messages lost -> {'linearizable' if r.ok else 'NOT LINEARIZABLE'}")
    print(f"\n{a.seeds - bad}/{a.seeds} runs linearizable")
    sys.exit(1 if bad else 0)


def cmd_demo(a) -> None:
    """Start 3 nodes as separate processes, write, kill the leader, read back."""
    ports = [7101, 7102, 7103]
    ids = ["n1", "n2", "n3"]
    spec = ",".join(f"{i}=127.0.0.1:{p}" for i, p in zip(ids, ports))
    addrs = [f"127.0.0.1:{p}" for p in ports]
    data = tempfile.mkdtemp(prefix="quorumkv-demo-")
    procs: dict[str, subprocess.Popen] = {}

    def start(i: str) -> None:
        procs[i] = subprocess.Popen(
            [sys.executable, "-m", "quorumkv", "serve", "--id", i, "--cluster", spec, "--data", data],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )

    def leader() -> str | None:
        for addr in addrs:
            try:
                s = status(addr)
                if s["role"] == "leader":
                    return s["id"]
            except OSError:
                pass
        return None

    def wait_leader() -> str:
        for _ in range(200):
            who = leader()
            if who:
                return who
            time.sleep(0.05)
        raise SystemExit("no leader elected")

    try:
        print(f"starting 3 nodes (data in {data})")
        for i in ids:
            start(i)
        first = wait_leader()
        print(f"elected leader: {first}")
        c = Client(addrs)
        t0 = time.perf_counter()
        for n in range(100):
            c.put(f"key{n}", n)
        dt = time.perf_counter() - t0
        print(f"100 writes committed in {dt:.2f}s ({100 / dt:.0f} writes/s, each fsync'ed on a majority)")
        c.put("city", "Bhopal")
        print(f"killing the leader {first} (kill -9)")
        procs[first].send_signal(signal.SIGKILL)
        procs[first].wait()
        t0 = time.perf_counter()
        second = wait_leader()
        print(f"new leader: {second}, elected in {time.perf_counter() - t0:.2f}s")
        print(f"read city -> {c.get('city')!r}, key42 -> {c.get('key42')!r}  (nothing lost)")
        print(f"compare-and-swap counter None->1: {c.cas('counter', None, 1)}, again: {c.cas('counter', None, 1)}")
        print(f"restarting {first}; it catches up from its disk and the new leader")
        start(first)
        time.sleep(1.0)
        for addr in addrs:
            s = status(addr)
            print(f"  {s['id']}: {s['role']:<9} term {s['term']}  commit {s['commit']}")
    finally:
        for p in procs.values():
            p.terminate()
        for p in procs.values():
            p.wait()
        shutil.rmtree(data, ignore_errors=True)


def cmd_bench(a) -> None:
    from .bench import measure

    spec = ",".join(f"n{i}=127.0.0.1:{7110 + i}" for i in (1, 2, 3))
    addrs = _addrs(spec)
    data = tempfile.mkdtemp(prefix="quorumkv-bench-")
    procs = [
        subprocess.Popen([sys.executable, "-m", "quorumkv", "serve", "--id", f"n{i}", "--cluster", spec, "--data", data],
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for i in (1, 2, 3)
    ]
    try:
        leader = None
        for _ in range(200):
            time.sleep(0.05)
            for addr in addrs:
                try:
                    if status(addr)["role"] == "leader":
                        leader = addr
                except OSError:
                    pass
            if leader:
                break
        if leader is None:
            raise SystemExit("no leader elected")
        print("clients  writes/s   p50 ms   p99 ms")
        for n in (1, 8, 32, 128):
            r = asyncio.run(measure(leader, n, a.seconds))
            print(f"{r['clients']:>7} {r['writes_per_s']:>9.0f} {r['p50_ms']:>8.1f} {r['p99_ms']:>8.1f}")
    finally:
        for p in procs:
            p.kill()
            p.wait()
        shutil.rmtree(data, ignore_errors=True)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="quorumkv", description="A replicated key-value store on Raft.")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("serve", help="run one node")
    s.add_argument("--id", required=True)
    s.add_argument("--cluster", required=True, help="n1=host:port,n2=host:port,...")
    s.add_argument("--data", default="./data")
    s.add_argument("--tick-ms", type=int, default=10)
    s.set_defaults(func=cmd_serve)

    for name, args in (("put", ["key", "value"]), ("get", ["key"]), ("delete", ["key"]),
                       ("cas", ["key", "expect", "value"])):
        c = sub.add_parser(name)
        c.add_argument("--cluster", required=True, help="host:port,host:port,...")
        for arg in args:
            c.add_argument(arg)
        c.set_defaults(func=cmd_client)

    st = sub.add_parser("status")
    st.add_argument("--cluster", required=True)
    st.set_defaults(func=cmd_status)

    d = sub.add_parser("demo", help="3 local nodes, kill the leader, check nothing is lost")
    d.set_defaults(func=cmd_demo)

    b = sub.add_parser("bench", help="write throughput of 3 local nodes")
    b.add_argument("--seconds", type=float, default=4)
    b.set_defaults(func=cmd_bench)

    sm = sub.add_parser("simulate", help="chaos simulation + linearizability check")
    sm.add_argument("--seeds", type=int, default=20)
    sm.add_argument("--nodes", type=int, default=5)
    sm.add_argument("--steps", type=int, default=4000)
    sm.add_argument("--drop", type=float, default=0.05)
    sm.set_defaults(func=cmd_simulate)

    a = p.parse_args(argv)
    a.func(a)


if __name__ == "__main__":
    main()
