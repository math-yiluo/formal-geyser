"""Which tasks wait on which: the graph a new task subscription must keep free of cycles.

An edge A -> B says that work on task A waits on task B: a worker of A waits with a subscription
to B, or A's contract requires B before it can be claimed. The graph is read from those records whenever it is needed,
so it never drifts from them. Tasks that are done or retired wait on nothing.

Admission reads the same waits the other way round (awaited_tasks): which tasks wait on a task,
by a worker's live wait or by their contract, so that its opening for a worker goes before those
of tasks nobody waits on.
"""
from __future__ import annotations

import json
import sqlite3
from collections import defaultdict, deque
from typing import NamedTuple

EDGE_SQL = (
    # Waits: their subscriptions.
    "SELECT k.task_id AS source,json_extract(s.value,'$.task_id') AS target,k.preferred_worker AS worker "
    "FROM continuations k, json_each(k.predicate_json,'$.subscriptions') s WHERE k.state='waiting' "
    # Contracts of open tasks: a required task comes first.
    "UNION ALL SELECT t.id,json_extract(r.value,'$.task_id'),NULL FROM tasks t JOIN task_revisions v "
    "ON v.task_id=t.id AND v.revision=t.current_revision, json_each(v.contract_json,'$.requirements') r "
    "WHERE t.state NOT IN ('done','retired') AND json_extract(r.value,'$.task_id') IS NOT NULL")


def wait_edges(c: sqlite3.Connection, *, replacing: tuple[str, str] | None = None) -> dict[str, set[str]]:
    """The graph's edges. `replacing` (worker, task): that worker's waits in that task, which the
    wait being recorded replaces, are left out."""
    edges: dict[str, set[str]] = defaultdict(set)
    for source, target, worker in c.execute(EDGE_SQL).fetchall():
        if target is None or (replacing is not None and (worker, source) == replacing):
            continue
        edges[source].add(target)
    return edges


def path_between(edges: dict[str, set[str]], start: str, goal: str) -> list[str] | None:
    """A shortest path of edges from `start` to `goal`, both included; None if there is none."""
    previous: dict[str, str | None] = {start: None}
    queue = deque([start])
    while queue:
        node = queue.popleft()
        if node == goal:
            path = []
            current: str | None = node
            while current is not None:
                path.append(current)
                current = previous[current]
            return path[::-1]
        for following in sorted(edges.get(node, ())):
            if following not in previous:
                previous[following] = node
                queue.append(following)
    return None


# Every live wait of an open task, with its task's number and pin. A wait is live until its worker
# is back at work: while it waits, and once it has ended (eligible, reconsider) until the worker
# resumes and says what it does next.
LIVE_WAITS_SQL = (
    "SELECT k.task_id,t.task_number,p.pinned_at,k.predicate_json FROM continuations k "
    "JOIN tasks t ON t.id=k.task_id LEFT JOIN task_admission p ON p.task_id=k.task_id "
    "WHERE k.state IN ('waiting','eligible','reconsider') AND t.state NOT IN ('done','retired')")


# Every open task whose contract requires another open task, with its number and pin: until the
# requirement holds, nobody can work on it (_valid_inputs). A contract that requires nothing says so
# in these exact bytes (storage.canonical), and is left out before its JSON is read. CROSS JOIN
# keeps the open tasks first, so SQLite does not read every revision of every task.
REQUIRED_TASKS_SQL = (
    "SELECT t.id,t.task_number,p.pinned_at,json_extract(r.value,'$.task_id') FROM tasks t "
    "CROSS JOIN task_revisions v ON v.task_id=t.id AND v.revision=t.current_revision "
    "LEFT JOIN task_admission p ON p.task_id=t.id, json_each(v.contract_json,'$.requirements') r "
    "WHERE t.state NOT IN ('done','retired') AND instr(v.contract_json,'\"requirements\":[]')=0 "
    "AND json_extract(r.value,'$.task_id') IN (SELECT id FROM tasks WHERE state NOT IN ('done','retired'))")


class Awaited(NamedTuple):
    """The tasks that wait on a task. `by`: their ids, those that subscribe to it or require it
    first, then those waiting on these, and so on; `numbers`: their Task numbers, in that order;
    `pinned_at`: the earliest pin among them, or None when the operator pinned none of them."""
    by: tuple[str, ...]
    numbers: tuple[int, ...]
    pinned_at: int | None


def awaited_tasks(c: sqlite3.Connection) -> dict[str, Awaited]:
    """For each task a live wait subscribes to or an open task's contract requires, the tasks
    that wait on it, directly or through other waits: if A waits on B and B on C, then B and A
    wait on C.

    Read from the live waits and the open contracts whenever it is needed, so a task stops being
    awaited when the waits on it end. A wait that cannot be read names no task. A cycle of waits
    (refused when a subscription is made, wait_edges) ends where it began: no task waits on
    itself."""
    waiters: dict[str, set[str]] = defaultdict(set)
    numbers: dict[str, int | None] = {}
    pins: dict[str, int] = {}

    def waits(waiter: str, number: int | None, pinned_at: int | None, target: object) -> None:
        if isinstance(target, str) and target != waiter:
            waiters[target].add(waiter)
            numbers[waiter] = number
            if pinned_at is not None:
                pins[waiter] = pinned_at
    for waiter, number, pinned_at, predicate_json in c.execute(LIVE_WAITS_SQL).fetchall():
        try:
            subscriptions = json.loads(predicate_json).get("subscriptions")
        except (TypeError, ValueError, AttributeError):
            continue
        for subscription in subscriptions if isinstance(subscriptions, list) else ():
            waits(waiter, number, pinned_at, subscription.get("task_id") if isinstance(subscription, dict) else None)
    try:
        required = c.execute(REQUIRED_TASKS_SQL).fetchall()
    except sqlite3.Error:
        required = []  # A contract that is not JSON requires nothing that can be read.
    for waiter, number, pinned_at, target in required:
        waits(waiter, number, pinned_at, target)

    def rank(task_id: str) -> tuple[bool, int, str]:
        number = numbers[task_id]
        return (number is None, number or 0, task_id)
    result: dict[str, Awaited] = {}
    for task_id in waiters:
        seen, level = {task_id}, [task_id]
        behind: list[str] = []
        while level:
            level = sorted({waiter for node in level for waiter in waiters.get(node, ())} - seen, key=rank)
            seen.update(level)
            behind += level
        result[task_id] = Awaited(
            tuple(behind), tuple(number for number in map(numbers.get, behind) if number is not None),
            min((pins[waiter] for waiter in behind if waiter in pins), default=None))
    return result


def awaited_place(awaited: Awaited | None) -> dict:
    """What a task's `admission` says about the tasks that wait on it."""
    return {"awaited_by": list(awaited.numbers) if awaited else [], "awaited_count": len(awaited.by) if awaited else 0,
            "awaited_pinned_at": awaited.pinned_at if awaited else None}
