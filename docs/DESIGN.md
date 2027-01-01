# How QuorumKV works

This is the design document: what each part does, why it's built that way, and
what it deliberately leaves out. The code comments go deeper on each point.

## The problem

One server holding your data is a single point of failure. Copy the data to
several servers and a new problem appears: when the network loses messages,
servers crash and clocks disagree, the copies drift apart. Two clients can then
read different values for the same key, or a write that was confirmed can
vanish.

QuorumKV keeps five (or three, or any odd number of) copies identical, and
stays available as long as a majority of them is up and can talk to each
other. Its promise to clients is **linearizability**: the whole cluster
behaves like one server that runs one operation at a time.

## The idea: replicate a log, not the data

```
  client ──put x=1──▶  leader                      followers
                         │  1. append to its log      │
                         │  2. send AppendEntries ───▶│ append, fsync, ack
                         │  3. a majority has it: committed
                         │  4. apply to the key-value store, answer the client
                         │  5. next heartbeat tells followers to apply too
```

Every server runs the same deterministic state machine (`kv.py`). If they all
apply the same commands in the same order, they all end up with the same data.
So the hard part is only to agree on the order of one log, and that's what Raft
(`raft.py`) does.

## Raft in brief

* **Terms.** Time is split into numbered terms. Each term has at most one
  leader. A message from a higher term makes any node step down and adopt it.
* **Elections.** A follower that hears nothing from a leader for a random
  timeout (so two nodes rarely try together) asks for votes. A node gives one
  vote per term, and saves it to disk first, so a crash can't make it vote
  twice. It votes only for a candidate whose log is at least as up to date as
  its own. That rule is why a new leader always has every committed entry.
* **Replication.** The leader sends its entries with the index and term of the
  entry just before them. A follower accepts only if it has that entry, so if
  two logs agree on one entry, they agree on everything before it (log
  matching). When a follower refuses, the leader steps back and tries again.
* **Commit.** An entry is committed once a majority stores it. Any two
  majorities overlap in at least one server, and that server would refuse to
  vote for a candidate missing the entry. So a committed entry survives every
  future election.

## What goes beyond the paper's core

| Feature | Problem it solves | Where |
|---|---|---|
| Pre-vote | A node cut off from the rest keeps raising its term. When it comes back, its high term forces the working leader to step down for nothing. With pre-vote it first asks "would you vote for me?" without changing any term. | `Raft._campaign`, test `test_prevote_keeps_a_rejoining_node_from_disrupting_the_leader` |
| Check quorum | A leader cut off from the majority doesn't know it, and keeps accepting requests it can never commit. Now it steps down after an election timeout without hearing from a majority. | `Raft.tick` |
| Figure 8 rule | An entry from an old term can sit on a majority and still be overwritten later. A leader only counts replicas for entries of its own term, and appends an empty entry when elected so that happens right away. | `Raft._maybe_commit`, `_become_leader` |
| Fast backtracking | A follower with a long wrong tail would need one round trip per entry. It now reports the conflicting term and where it starts, so the leader skips a whole term at once. | `_handle_append`, `_handle_append_resp` |
| ReadIndex | Reading the leader's local copy is wrong if it was deposed without knowing it. Writing every read to the log is correct but slow. ReadIndex notes the commit index, confirms leadership with one heartbeat round, then reads locally. | `Raft.read_index` |
| Snapshots | The log would grow forever. The state machine is snapshotted and the log before it dropped. A follower too far behind gets the snapshot instead of entries. | `Raft.compact`, `_handle_snapshot` |
| Client sessions | A client that timed out retries, but the first attempt may have been committed, and a `cas` applied twice gives a wrong answer. Each client numbers its requests. The store remembers the last one per client and answers a repeat from memory. | `KVStore.apply` |

## Why the core does no I/O

`Raft` never touches a socket, a disk (beyond the storage object it's given)
or a clock. It gets `tick()`, `step(message)`, `propose(command)` and hands back
messages to send and entries to apply. That's the design etcd's Raft library
uses, and it pays off three times here:

1. **Tests are exact.** A unit test builds any situation message by message.
2. **The simulator** (`sim.py`) replays any mix of delays, losses, duplicates,
   partitions and crashes from a seed. A failure can be replayed exactly.
3. **The browser demo** runs the same files in Pyodide (CPython on
   WebAssembly). There's no second implementation for the demo that could
   differ from the tested one.

The network server (`server.py`) is a thin asyncio shell around the same
`Replica` class the simulator uses.

## Durability

`FileStorage` follows the rule that makes Raft safe across crashes: term, vote
and log entries reach the disk (`fsync`) before the node sends any message that
depends on them.

* `state.json` and `snapshot.json` are replaced atomically: write a temporary
  file, fsync it, rename it over the old one, fsync the directory.
* `log.bin` is append-only. Each record is `[length][crc32][json]`. On start
  the log is read until the first record that is incomplete or fails its CRC
  (a crash during a write), and it's cut there. Only that unacknowledged tail
  is lost.

## How we know it's correct

1. **Unit tests** (`tests/test_raft.py`) for each rule above, including the
   exact Figure 8 scenario.
2. **Safety checks on every simulated step**: at most one leader per term, and
   no two nodes apply different commands at the same index.
3. **A linearizability checker** (`linearizability.py`). It takes every
   client operation (start time, end time, result) and searches for one order
   that explains all results and respects real time. It uses the Wing and Gong
   algorithm with Lowe's memoization, per key, like Jepsen's Knossos and
   Porcupine. An operation that never got an answer may or may not have
   happened, and the search allows both.
4. **Chaos tests** (`tests/test_chaos.py`): 5 nodes, 5 clients, lost,
   duplicated and reordered messages, partitions, and crashes (leader
   included), for many seeds. Each run must be linearizable, then recover: a
   leader again and every client answered. 500 seeds run in under a minute.
5. **A test that the tests work**: with reads that skip ReadIndex, the
   checker must report stale reads, and it does.
6. **A real cluster test** (`tests/test_server.py`): three TCP servers, the
   leader is stopped mid-run, and the client carries on.

## Numbers

`python -m quorumkv demo` on a laptop-class machine: about 900 writes a second
from one client, each fsync'ed on two of three nodes. The leader is killed with
SIGKILL and a new one is elected in about half a second. There's no batching
or pipelining across requests, which is the first thing to add for throughput.

## Deliberately left out

* **Membership changes** (adding or removing servers while running). It needs
  joint consensus or single-server changes (thesis §4). The cluster is fixed
  at start.
* **Leadership transfer**, **leases for reads** (faster than ReadIndex, but they
  depend on bounded clock drift), **pipelined AppendEntries**.
* **Authentication and TLS** between nodes. This is a learning and
  demonstration project, not a production database.

## References

* Diego Ongaro and John Ousterhout, *In Search of an Understandable Consensus
  Algorithm*, USENIX ATC 2014.
* Diego Ongaro, *Consensus: Bridging Theory and Practice*, PhD thesis,
  Stanford, 2014 (pre-vote §9.6, ReadIndex §6.4, client sessions §6.3).
* Maurice Herlihy and Jeannette Wing, *Linearizability: A Correctness
  Condition for Concurrent Objects*, 1990.
* Gavin Lowe, *Testing for Linearizability*, 2017.
