import json

import pytest

from quorumkv.linearizability import check_history, explain
from quorumkv.playground import Playground
from quorumkv.scenarios import SCENARIOS

from test_linearizability import op


def play(name):
    pg = Playground(scenario=name)
    for _ in range(5000):
        pg.advance()
        if pg.finished:
            return pg
    raise AssertionError("the scenario never ended")


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_scenarios_tell_the_truth(name):
    pg = play(name)
    assert pg.failed is None
    assert pg.verdict["ok"] is (SCENARIOS[name].get("bug") is None)
    json.loads(pg.state())


def test_split_brain_really_replaces_an_uncommitted_entry():
    pg = Playground(scenario="split_brain")
    lost, final = set(), {}
    while not pg.finished:
        pg.advance()
        for n in pg.snapshot()["nodes"]:
            lost |= {(e["index"], e["term"], e["cmd"]) for e in n["log"] if not e["committed"]}
    for n in pg.snapshot()["nodes"]:
        final.update({e["index"]: (e["term"], e["cmd"]) for e in n["log"]})
    assert any(cmd == "put x=blue" and final.get(i) != (t, cmd) for i, t, cmd in lost)


def test_stale_read_proof_is_the_three_operations_that_matter():
    proof = play("stale_read").verdict["proof"]
    assert [p["text"] for p in proof] == ["x = old", "x = new", "read x: old"]


def test_explain_keeps_every_write_and_stays_impossible():
    h = [
        op("put", 0, 1, 1, {"ok": True}),
        op("get", 2, 3, result={"ok": True, "value": 1}),  # fine, not part of the proof
        op("put", 4, 5, 2, {"ok": True}),
        op("get", 6, 7, result={"ok": True, "value": 1}),  # the stale one
        op("put", 8, 9, 3, {"ok": True}),  # after the damage
    ]
    small = explain(h)
    assert [(o.op, o.start) for o in small] == [("put", 0), ("put", 4), ("get", 6)]
    assert not check_history(small).ok
    assert explain(h[:3]) is None


def test_free_play_with_the_bug_switch_gets_caught():
    for seed in range(30):
        pg = Playground(seed=seed, bug="stale_reads")
        pg.set_chaos(True)
        for _ in range(2500):
            pg.advance()
        pg.check()
        if not pg.verdict["ok"]:
            assert pg.verdict["proof"]
            return
    raise AssertionError("never caught")
