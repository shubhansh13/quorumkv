"""Checks that a history of client operations is linearizable.

Linearizability is the strongest consistency a key-value store can promise:
every operation seems to happen at a single instant between the moment the
client sent it and the moment it got the answer. So the system behaves like
one copy of the data, and a client that wrote a value and got "ok" will never
read an older one afterwards, from any node.

To check a history we look for such an order. The search is the algorithm by
Wing and Gong (1993) with the memoization Lowe added (2017), as used by tools
like Knossos and Porcupine:

1. Go through call and return events in time order.
2. At a call, try to put that operation next in the order: it's allowed if
   the model (a plain dict) gives the same result the client saw. If so,
   "lift" the operation out and continue from the start.
3. Reaching a return means that operation had to happen by now. If it wasn't
   placed, undo the last choice and try the next candidate (backtracking).
4. Remember every (set of placed operations, state) already tried, so the
   same dead end isn't explored twice.

If the search places every operation, the history is linearizable.

Keys are independent in a key-value store, so each key's operations are
checked separately (the "P-compositionality" of linearizability, Herlihy and
Wing), which keeps every search small.

An operation with no answer (``end is None``) may or may not have happened.
It gets an end time of infinity and any result, so the search is free to place
it anywhere after it started, including "after everything", which means "it
never took effect".
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, replace
from typing import Any, Iterable

INF = float("inf")


def step(state: Any, op: Any) -> tuple[bool, Any]:
    """Apply ``op`` to a single key's value. Returns (result matches, new value).

    ``state`` is the key's value, ``None`` if absent. An operation with no
    answer (``op.end is None``) matches any result.
    """
    known = op.end is not None
    res = op.result or {}
    kind = op.op
    if kind == "put":
        return True, op.value
    if kind == "get":
        return (not known or res.get("value") == state), state
    if kind == "delete":
        return (not known or res.get("existed") == (state is not None)), None
    if kind == "cas":
        if state == op.expect:
            return (not known or res.get("swapped") is True), op.value
        return (not known or (res.get("swapped") is False and res.get("value") == state)), state
    raise ValueError(f"unknown op {kind}")


@dataclass
class Result:
    ok: bool
    key: str | None = None  # the first key whose history isn't linearizable
    ops: int = 0

    def __bool__(self) -> bool:
        return self.ok


def check_history(ops: Iterable[Any]) -> Result:
    by_key: dict[str, list] = defaultdict(list)
    total = 0
    for op in ops:
        by_key[op.key].append(op)
        total += 1
    for key, key_ops in sorted(by_key.items()):
        if not check_single(key_ops):
            return Result(False, key, total)
    return Result(True, None, total)


class _Node:
    __slots__ = ("op", "index", "call", "match", "prev", "next")

    def __init__(self, op, index, call):
        self.op, self.index, self.call = op, index, call
        self.match = self.prev = self.next = None


def check_single(ops: list, initial: Any = None) -> bool:
    """Wing & Gong search with Lowe's cache, on one key's operations."""
    events = []
    for i, op in enumerate(ops):
        end = INF if op.end is None else op.end
        # at the same time, calls come before returns: operations that touch
        # in time count as concurrent, the weaker (safe) assumption
        events.append((op.start, 0, i))
        events.append((end, 1, i))
    events.sort()

    head = _Node(None, -1, False)
    calls: dict[int, _Node] = {}
    prev = head
    for _, is_ret, i in events:
        node = _Node(ops[i], i, not is_ret)
        if is_ret:
            calls[i].match = node
        else:
            calls[i] = node
        prev.next, node.prev = node, prev
        prev = node

    def lift(n: _Node) -> None:
        n.prev.next = n.next
        if n.next:
            n.next.prev = n.prev
        r = n.match
        r.prev.next = r.next
        if r.next:
            r.next.prev = r.prev

    def unlift(n: _Node) -> None:
        r = n.match
        r.prev.next = r
        if r.next:
            r.next.prev = r
        n.prev.next = n
        if n.next:
            n.next.prev = n

    state = initial
    linearized = 0
    cache: set[tuple[int, Any]] = set()
    stack: list[tuple[_Node, Any]] = []
    entry = head.next
    while head.next is not None:
        if entry is None:
            return False  # shouldn't happen: every call has a return after it
        if entry.call:
            ok, new = step(state, entry.op)
            bit = linearized | (1 << entry.index)
            key = (bit, _freeze(new))
            if ok and key not in cache:
                cache.add(key)
                stack.append((entry, state))
                state, linearized = new, bit
                lift(entry)
                entry = head.next
            else:
                entry = entry.next
        else:
            # this operation's deadline: something in the stack must change
            if not stack:
                return False
            entry, state = stack.pop()
            linearized &= ~(1 << entry.index)
            unlift(entry)
            entry = entry.next
    return True


def _freeze(v: Any) -> Any:
    if isinstance(v, dict):
        return tuple(sorted((k, _freeze(x)) for k, x in v.items()))
    if isinstance(v, list):
        return tuple(_freeze(x) for x in v)
    return v


def explain(ops: Iterable[Any]) -> list[Any] | None:
    """A small set of operations that already can't be explained, or ``None``
    if the history is linearizable.

    Two steps, both of which can't turn a correct history into a wrong one:

    1. Cut the history at the earliest moment it's already broken. Operations
       that hadn't been answered by then count as unanswered.
    2. Drop reads (and compare-and-swaps that changed nothing) one at a time
       as long as what's left is still impossible. Writes always stay:
       without them a correct read could look wrong.
    """
    ops = list(ops)
    bad = check_history(ops)
    if bad.ok:
        return None
    key_ops = [o for o in ops if o.key == bad.key]

    def until(t: float) -> list[Any]:
        return [
            o if o.end is not None and o.end <= t else replace(o, end=None, result=None)
            for o in key_ops
            if o.start <= t
        ]

    # once a prefix is broken every longer one is too, so search by halves
    ends = sorted({o.end for o in key_ops if o.end is not None})
    lo, hi = 0, len(ends) - 1
    while lo < hi:
        mid = (lo + hi) // 2
        if check_single(until(ends[mid])):
            lo = mid + 1
        else:
            hi = mid
    small = [o for o in until(ends[lo]) if o.end is not None or o.op != "get"]

    for o in list(small):
        reads_only = o.op == "get" or (o.op == "cas" and (o.result or {}).get("swapped") is False)
        if reads_only:
            without = [x for x in small if x is not o]
            if not check_single(without):
                small = without
    return sorted(small, key=lambda o: o.start)
