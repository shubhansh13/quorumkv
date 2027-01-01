# QuorumKV

A replicated key-value store built on the Raft consensus algorithm, in plain
Python with no dependencies. Five servers keep identical copies of the data and
keep answering correctly while servers crash and the network drops, delays
and splits messages.

**[See it run](https://shubhansh13.github.io/quorumkv/)**: short guided runs show
a leader crash, a network split, and a real consistency bug being caught. Then
crash servers and split the network yourself; the page runs this Python code
through WebAssembly.

## What's in it

* **Raft**: leader election, log replication and commitment, plus pre-vote,
  check quorum, pipelining, group commit, fast log backtracking, ReadIndex reads
  and snapshots. About 9,400 durable writes a second with 128 clients
  ([how it was measured](docs/DESIGN.md#numbers)).
* **A key-value store** with `put`, `get`, `delete` and compare-and-swap, with
  client sessions so a retried write never applies twice.
* **Crash-safe storage**: fsync before every answer, atomic file replacement,
  and a CRC on every log record so a write cut off by a crash is detected.
* **A deterministic simulator** that injects message loss, duplication,
  reordering, network partitions and crashes from a seed, and checks Raft's
  safety properties on every step.
* **A linearizability checker** (Wing and Gong with Lowe's memoization, as in
  Jepsen's Knossos) that verifies every client history, and shows the few
  operations that prove a violation. Two deliberately broken versions are in the
  tests to make sure it notices.
* **A real TCP server and client**, and a browser playground in React and
  TypeScript.

How and why it all works is in [docs/DESIGN.md](docs/DESIGN.md).

## Run it

Python 3.10 or newer, nothing to install.

```bash
# three nodes on this machine: write, kill -9 the leader, read everything back
python -m quorumkv demo
```

```
elected leader: n2
100 writes committed in 0.11s (896 writes/s, each fsync'ed on a majority)
killing the leader n2 (kill -9)
new leader: n1, elected in 0.47s
read city -> 'Bhopal', key42 -> 42  (nothing lost)
compare-and-swap counter None->1: True, again: False
```

A cluster by hand, one terminal per node:

```bash
CLUSTER=n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003
python -m quorumkv serve --id n1 --cluster $CLUSTER --data ./data
python -m quorumkv serve --id n2 --cluster $CLUSTER --data ./data
python -m quorumkv serve --id n3 --cluster $CLUSTER --data ./data

python -m quorumkv put    --cluster $CLUSTER city Bhopal
python -m quorumkv get    --cluster $CLUSTER city
python -m quorumkv cas    --cluster $CLUSTER counter null 1
python -m quorumkv status --cluster $CLUSTER
```

Chaos runs with a linearizability check, and the benchmark:

```bash
python -m quorumkv bench
python -m quorumkv simulate --seeds 50
```

## Tests

```bash
pip install pytest
pytest                         # 72 tests, a few seconds
CHAOS_SEEDS=500 pytest tests/test_chaos.py
```

## The playground

```bash
cd web && npm install && npm run dev
```

`npm run build` copies the Python package into the site, so the browser runs
exactly the files the tests check.

## Layout

```
quorumkv/raft.py              Raft, as a pure state machine (no I/O, no clock)
quorumkv/storage.py           in-memory and on-disk log, term and vote
quorumkv/kv.py                the key-value state machine and client sessions
quorumkv/replica.py           one server: Raft + store + waiting requests
quorumkv/sim.py               deterministic cluster simulator with fault injection
quorumkv/linearizability.py   history checker
quorumkv/mutants.py           versions broken on purpose, for the checker to catch
quorumkv/scenarios.py         the guided runs on the web page
quorumkv/server.py, client.py the networked version
web/                          the browser playground
```

## License

MIT. Written with the help of Claude (an AI assistant).
