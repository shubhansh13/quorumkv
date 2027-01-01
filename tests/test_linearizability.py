from quorumkv.linearizability import check_history, check_single
from quorumkv.sim import Op


def op(kind, start, end, value=None, result=None, expect=None, key="k", client="c"):
    return Op(client, kind, key, value, expect, start, end, result)


def test_sequential_history():
    h = [
        op("put", 0, 1, 1, {"ok": True}),
        op("get", 2, 3, result={"ok": True, "value": 1}),
        op("cas", 4, 5, 2, {"ok": True, "swapped": True}, expect=1),
        op("get", 6, 7, result={"ok": True, "value": 2}),
    ]
    assert check_single(h)


def test_stale_read_after_a_write_is_caught():
    h = [
        op("put", 0, 1, 1, {"ok": True}),
        op("put", 2, 3, 2, {"ok": True}),
        op("get", 4, 5, result={"ok": True, "value": 1}),  # 2 was already written
    ]
    assert not check_single(h)


def test_concurrent_operations_may_be_ordered_either_way():
    h = [
        op("put", 0, 10, 1, {"ok": True}, client="a"),
        op("put", 1, 9, 2, {"ok": True}, client="b"),
        op("get", 11, 12, result={"ok": True, "value": 1}),
        op("get", 13, 14, result={"ok": True, "value": 1}),
    ]
    assert check_single(h)  # put 2 then put 1


def test_reads_must_agree_on_one_order():
    h = [
        op("put", 0, 10, 1, {"ok": True}, client="a"),
        op("put", 0, 10, 2, {"ok": True}, client="b"),
        op("get", 11, 12, result={"ok": True, "value": 1}, client="c"),
        op("get", 13, 14, result={"ok": True, "value": 2}, client="d"),  # flipped back
    ]
    assert not check_single(h)


def test_unanswered_write_may_or_may_not_have_happened():
    lost = op("put", 0, None, 5)
    seen = [lost, op("get", 3, 4, result={"ok": True, "value": 5})]
    unseen = [lost, op("get", 3, 4, result={"ok": True, "value": None})]
    assert check_single(seen) and check_single(unseen)


def test_two_cas_cannot_both_win():
    h = [
        op("put", 0, 1, 0, {"ok": True}),
        op("cas", 2, 5, 1, {"ok": True, "swapped": True}, expect=0, client="a"),
        op("cas", 2, 5, 2, {"ok": True, "swapped": True}, expect=0, client="b"),
    ]
    assert not check_single(h)


def test_keys_are_checked_separately():
    h = [
        op("put", 0, 1, 1, {"ok": True}, key="a"),
        op("get", 2, 3, result={"ok": True, "value": None}, key="b"),
        op("get", 2, 3, result={"ok": True, "value": 0}, key="a"),
    ]
    r = check_history(h)
    assert not r and r.key == "a"
