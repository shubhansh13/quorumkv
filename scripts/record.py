"""Record every guided scenario to JSON, for the page to play before (or
without) Python loading in the browser. These are real runs of the same code.

Each frame holds only what changed since the one before, which makes the files
about ten times smaller.
"""

import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from quorumkv.playground import Playground  # noqa: E402
from quorumkv.scenarios import SCENARIOS  # noqa: E402


def diff(old: dict, new: dict) -> dict:
    return {k: v for k, v in new.items() if k not in old or old[k] != v}


def record(name: str) -> dict:
    pg = Playground(scenario=name)
    frames, prev = [], {}
    while not pg.finished:
        pg.advance()
        s = json.loads(pg.state())
        s["finished"] = False
        frame = diff(prev, {k: v for k, v in s.items() if k != "nodes"})
        before = prev.get("nodes") or [{} for _ in s["nodes"]]
        nodes = [dict(diff(a, b), **({"gone": gone} if (gone := [k for k in a if k not in b]) else {}))
                 for a, b in zip(before, s["nodes"])]
        if any(nodes):
            frame["nodes"] = nodes
        frames.append(frame)
        prev = s
    frames[-1]["finished"] = True
    return {"title": SCENARIOS[name]["title"], "frames": frames}


if __name__ == "__main__":
    out = sys.argv[1]
    os.makedirs(out, exist_ok=True)
    for name in SCENARIOS:
        path = os.path.join(out, name + ".json")
        with open(path, "w") as f:
            json.dump(record(name), f, separators=(",", ":"))
        print(f"{name}: {os.path.getsize(path) // 1024} KB")
