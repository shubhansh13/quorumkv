import os

import pytest

from quorumkv.kv import KVStore
from quorumkv.raft import Raft
from quorumkv.storage import Entry, FileStorage, MemoryStorage, Snapshot


# --- key-value store ------------------------------------------------------


def test_put_get_delete_cas():
    kv = KVStore()
    assert kv.apply({"op": "put", "key": "a", "value": 1}) == {"ok": True}
    assert kv.apply({"op": "get", "key": "a"}) == {"ok": True, "value": 1}
    assert kv.apply({"op": "cas", "key": "a", "expect": 2, "value": 3}) == {"ok": True, "swapped": False, "value": 1}
    assert kv.apply({"op": "cas", "key": "a", "expect": 1, "value": 3}) == {"ok": True, "swapped": True}
    assert kv.apply({"op": "delete", "key": "a"}) == {"ok": True, "existed": True}
    assert kv.apply({"op": "delete", "key": "a"}) == {"ok": True, "existed": False}
    assert kv.apply({"op": "cas", "key": "a", "expect": None, "value": 9}) == {"ok": True, "swapped": True}
    assert kv.get("a") == 9


def test_a_retried_command_takes_effect_once():
    kv = KVStore()
    cas = {"op": "cas", "key": "n", "expect": None, "value": 1, "client": "c", "seq": 1}
    first = kv.apply(cas)
    assert first == {"ok": True, "swapped": True}
    kv.apply({"op": "put", "key": "n", "value": 5, "client": "other", "seq": 1})
    # the client never got the answer and retries: same result, no second effect
    assert kv.apply(cas) == first
    assert kv.get("n") == 5


def test_snapshot_includes_sessions():
    kv = KVStore()
    kv.apply({"op": "put", "key": "a", "value": [1, 2], "client": "c", "seq": 4})
    copy = KVStore()
    copy.restore(kv.snapshot())
    assert copy.data == {"a": [1, 2]}
    assert copy.apply({"op": "put", "key": "a", "value": "again", "client": "c", "seq": 4}) == {"ok": True}
    assert copy.get("a") == [1, 2]


# --- storage ----------------------------------------------------------------


@pytest.fixture(params=["memory", "file"])
def storage(request, tmp_path):
    return MemoryStorage() if request.param == "memory" else FileStorage(str(tmp_path / "node"))


def test_log_basics(storage):
    storage.append(1, [Entry(1, "a"), Entry(1, "b"), Entry(2, "c")])
    assert storage.last_index() == 3 and storage.term(3) == 2 and storage.term(0) == 0
    assert storage.term(4) is None
    storage.append(2, [Entry(3, "x")])  # overwrite the tail
    assert [e.data for e in storage.entries(1, storage.last_index())] == ["a", "x"]
    storage.compact(1, {"k": 1})
    assert storage.first_index() == 2 and storage.term(1) == 1 and storage.entries(2, 2)[0].data == "x"


def test_file_storage_survives_a_restart(tmp_path):
    d = str(tmp_path / "n")
    st = FileStorage(d)
    st.set_hard_state(7, "n3")
    st.append(1, [Entry(5, {"op": "put"}), Entry(6, None), Entry(7, "z")])
    st.append(3, [Entry(7, "z2"), Entry(7, "z3")])
    st.compact(1, {"data": {"a": 1}})
    st.close()

    again = FileStorage(d)
    assert again.hard_state() == (7, "n3")
    assert again.snapshot == Snapshot(1, 5, {"data": {"a": 1}})
    assert [e.data for e in again.entries(2, again.last_index())] == [None, "z2", "z3"]


def test_torn_write_at_the_end_is_dropped(tmp_path):
    d = str(tmp_path / "n")
    st = FileStorage(d)
    st.append(1, [Entry(1, "a"), Entry(1, "b")])
    st.close()
    path = os.path.join(d, "log.bin")
    size = os.path.getsize(path)
    with open(path, "r+b") as f:  # a crash in the middle of writing the last record
        f.truncate(size - 3)
    again = FileStorage(d)
    assert again.last_index() == 1 and again.entry(1).data == "a"
    assert os.path.getsize(path) < size - 3  # the broken record was cut off
    again.append(2, [Entry(1, "b2")])
    again.close()
    assert [e.data for e in FileStorage(d).entries(1, 2)] == ["a", "b2"]


def test_a_crash_at_any_byte_keeps_every_complete_record(tmp_path):
    """Cut the log file at every possible length. What loads must always be a
    clean prefix of what was written, never garbage and never a gap."""
    d = tmp_path / "n"
    st = FileStorage(str(d))
    sizes = [0]
    for i in range(1, 6):
        st.append(i, [Entry(i, {"op": "put", "key": "k", "value": "é" * i})])
        sizes.append(os.path.getsize(d / "log.bin"))
    st.close()
    raw = (d / "log.bin").read_bytes()
    for cut in range(len(raw) + 1):
        (d / "log.bin").write_bytes(raw[:cut])
        again = FileStorage(str(d))
        complete = sum(1 for s in sizes[1:] if s <= cut)
        assert again.last_index() == complete
        assert [e.term for e in again.entries(1, complete)] == list(range(1, complete + 1))
        again.close()


def test_corrupt_record_is_dropped(tmp_path):
    d = str(tmp_path / "n")
    st = FileStorage(d)
    st.append(1, [Entry(1, "a"), Entry(1, "b")])
    st.close()
    path = os.path.join(d, "log.bin")
    raw = bytearray(open(path, "rb").read())
    raw[-2] ^= 0xFF  # flip bits in the last record's body
    open(path, "wb").write(raw)
    assert FileStorage(d).last_index() == 1


def test_raft_node_restarts_from_file_storage(tmp_path):
    d = str(tmp_path / "n")
    r = Raft("n1", ["n1"], FileStorage(d), election_ticks=3, heartbeat_ticks=1)
    for _ in range(10):
        r.tick()
    r.propose("x")
    r.storage.close()
    again = Raft("n1", ["n1"], FileStorage(d), election_ticks=3, heartbeat_ticks=1)
    assert again.term == r.term and again.vote == "n1"
    assert again.storage.entry(2).data == "x"
