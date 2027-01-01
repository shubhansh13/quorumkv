from quorumkv.raft import APPEND, CANDIDATE, FOLLOWER, LEADER, PRE_CANDIDATE, VOTE, Message, Raft
from quorumkv.storage import Entry, MemoryStorage

from helpers import Net


def test_single_node_elects_itself_and_commits():
    r = Raft("a", ["a"], election_ticks=5, heartbeat_ticks=1)
    for _ in range(10):
        r.tick()
    assert r.role == LEADER and r.term == 1
    idx = r.propose({"op": "put", "key": "k", "value": 1})
    assert r.commit == idx  # a majority of one
    assert [e.data for _, e in r.take_committed()] == [None, {"op": "put", "key": "k", "value": 1}]


def test_exactly_one_leader_and_replication():
    net = Net(5)
    leader = net.wait_leader()
    assert len(net.leaders()) == 1
    for v in range(10):
        leader.propose({"op": "put", "key": "k", "value": v})
    net.tick(3)  # followers learn the new commit index with the next heartbeat
    for i in net.ids:
        assert net.applied(i) == [{"op": "put", "key": "k", "value": v} for v in range(10)]


def test_new_leader_has_every_committed_entry():
    net = Net(5)
    old = net.wait_leader()
    old.propose("x")
    net.pump()
    assert old.commit == 2
    net.crash(old.id)
    new = net.wait_leader()
    assert new.id != old.id and new.term > old.term
    assert new.storage.entry(2).data == "x"  # §5.4: leader completeness


def test_leader_needs_a_majority_to_commit():
    net = Net(5)
    leader = net.elect("n1")
    for i in ("n2", "n3", "n4"):
        net.isolate(i)
    leader.propose("lonely")
    net.pump()
    assert leader.commit == 1  # only the no-op from before the split
    net.heal()
    net.tick(3)
    assert leader.commit == 2


def test_follower_drops_conflicting_uncommitted_entries():
    net = Net(3)
    # n3 has two entries from term 1 that never reached anyone else, as if it
    # was a leader of term 1 cut off right after accepting them
    for i in net.ids:
        net.storages[i].set_hard_state(1, None)
    st = net.storages["n3"]
    st.append(1, [Entry(1, "ghost1"), Entry(1, "ghost2")])
    net.nodes = {i: net._make(i) for i in net.ids}
    leader = net.elect("n1")  # n2 votes for it; n3's log is "newer" but it's one vote
    assert leader.term == 2
    leader.propose("a")
    net.tick(3)
    assert net.applied("n3") == ["a"]
    assert [e.data for e in st.entries(1, st.last_index())] == [None, "a"]


def test_fast_backtracking_skips_whole_terms():
    # n2 has 40 entries from a stale term 1; the leader's log diverges at index 2
    leader_log = MemoryStorage()
    leader_log.set_hard_state(2, None)
    leader_log.append(1, [Entry(1, "common")] + [Entry(2, f"l{i}") for i in range(40)])
    stale = MemoryStorage()
    stale.set_hard_state(1, None)
    stale.append(1, [Entry(1, "common")] + [Entry(1, f"s{i}") for i in range(40)])
    net = Net(2)
    net.storages = {"n1": leader_log, "n2": stale}
    net.nodes = {i: net._make(i) for i in net.ids}
    net.elect("n1")
    before = len(net.sent)
    net.tick(4)
    rejects = [m for m in net.sent[before:] if m.kind == "append_resp" and not m.success]
    assert len(rejects) <= 2  # one round trip to skip all of term 1, not 40
    assert [e.data for e in net.storages["n2"].entries(2, 4)] == ["l0", "l1", "l2"]


def test_figure_8_old_term_entry_is_not_committed_by_counting():
    """Raft paper, Figure 8: an entry from an earlier term that is on a
    majority may still be overwritten, so a leader must not mark it committed
    until an entry of its own term is on a majority too."""
    r = Raft("n1", ["n1", "n2", "n3"])
    r.storage.append(1, [Entry(2, "old")])
    r.term = 4
    r._become_leader()  # appends its no-op at index 2, term 4
    r.take_messages()
    r.step(Message("append_resp", "n2", "n1", 4, success=True, match=1))
    assert r.commit == 0  # "old" is on n1 and n2, but it's from term 2
    r.step(Message("append_resp", "n2", "n1", 4, success=True, match=2))
    assert r.commit == 2  # the term-4 entry commits, and "old" with it


def test_prevote_keeps_a_rejoining_node_from_disrupting_the_leader():
    net = Net(3)
    leader = net.elect("n1")
    term = leader.term
    net.isolate("n3")
    net.tick(200)  # n3 keeps timing out, but pre-vote never raises its term
    assert net.nodes["n3"].term == term
    assert net.nodes["n3"].role == PRE_CANDIDATE
    net.heal()
    net.tick(10)
    assert leader.role == LEADER and leader.term == term


def test_without_prevote_a_rejoining_node_forces_an_election():
    net = Net(3, prevote=False, check_quorum=False)
    leader = net.elect("n1")
    term = leader.term
    net.isolate("n3")
    net.tick(200)
    assert net.nodes["n3"].term > term + 3
    net.heal()
    net.tick(30)
    assert net.wait_leader().term > term  # the disruption pre-vote avoids


def test_check_quorum_isolated_leader_steps_down():
    net = Net(3)
    leader = net.elect("n1")
    net.isolate("n1")
    net.tick(25)
    assert leader.role == FOLLOWER
    other = net.wait_leader()
    assert other.id != "n1"


def test_vote_is_remembered_across_a_crash():
    st = MemoryStorage()
    r = Raft("n2", ["n1", "n2", "n3"], st)
    r.step(Message(VOTE, "n1", "n2", 1, last_index=0, last_term=0))
    assert r.take_messages()[0].granted
    r2 = Raft("n2", ["n1", "n2", "n3"], st)  # restart from the same storage
    r2.step(Message(VOTE, "n3", "n2", 1, last_index=0, last_term=0))
    assert not r2.take_messages()[0].granted  # one vote per term, even after a crash


def test_candidate_with_a_shorter_log_loses():
    st = MemoryStorage()
    st.append(1, [Entry(1, "a"), Entry(1, "b")])
    st.set_hard_state(1, None)
    r = Raft("n2", ["n1", "n2", "n3"], st)
    r.step(Message(VOTE, "n1", "n2", 2, last_index=1, last_term=1))
    assert not r.take_messages()[0].granted


def test_stale_leader_steps_down_on_higher_term():
    r = Raft("n1", ["n1", "n2", "n3"], election_ticks=5, heartbeat_ticks=1)
    r._campaign(pre=False)
    r.step(Message("vote_resp", "n2", "n1", 1, granted=True))
    assert r.role == LEADER
    r.step(Message(APPEND, "n3", "n1", 3, prev_index=0, prev_term=0))
    assert r.role == FOLLOWER and r.term == 3 and r.leader == "n3"


def test_lagging_follower_catches_up_from_a_snapshot():
    net = Net(3)
    leader = net.elect("n1")
    net.crash("n3")
    for v in range(50):
        leader.propose(v)
    net.pump()
    leader.take_committed()
    leader.compact(leader.applied, {"state": "at 51"})
    assert leader.storage.first_index() == 52
    net.restart("n3")
    net.tick(5)
    n3 = net.nodes["n3"]
    assert n3.storage.snapshot.index == 51 and n3.commit >= 51
    leader.propose("after")
    net.pump()
    net.tick(2)
    assert n3.storage.entry(n3.last_index()).data == "after" and n3.commit == leader.commit


def test_read_index_needs_a_majority_heartbeat():
    net = Net(3)
    leader = net.elect("n1")
    net.tick(2)
    assert leader.read_index("r1")
    net.pump()
    assert [rs.ctx for rs in leader.take_reads()] == ["r1"]

    # cut off, the old leader can't confirm it's still leader, so the read waits
    net.isolate("n1")
    assert leader.read_index("r2")
    net.pump()
    assert leader.take_reads() == []
    net.tick(25)  # it steps down (check quorum) and drops the read
    assert leader.role != LEADER and leader.take_reads() == []


def test_read_index_refused_before_committing_in_the_current_term():
    r = Raft("n1", ["n1", "n2", "n3"])
    r.storage.append(1, [Entry(1, "x")])
    r.term = 2
    r._become_leader()
    assert not r.read_index("r")  # its no-op isn't committed: commit index unknown


def test_elections_converge_quickly_with_random_timeouts():
    for seed in range(20):
        net = Net(5, seed=seed)
        net.wait_leader(ticks=80)
        assert len(net.leaders()) == 1


def test_role_transitions():
    r = Raft("n1", ["n1", "n2", "n3"], election_ticks=5, heartbeat_ticks=1)
    for _ in range(10):
        r.tick()
    assert r.role == PRE_CANDIDATE and r.term == 0
    r.step(Message("vote_resp", "n2", "n1", 1, prevote=True, granted=True))
    assert r.role == CANDIDATE and r.term == 1
    r.step(Message("vote_resp", "n3", "n1", 1, granted=True))
    assert r.role == LEADER
