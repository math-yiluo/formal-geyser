"""Waits for tests of what happens around a wait, whatever it waits for.

`legacy_wait` records a wait as `task.pause` does, without the command's checks: one with no
condition, which a pause refuses, or with a predicate the test builds itself. It is for tests that
only need a worker that waits. `answer` is the operator's answer to a worker's request, which ends
a wait for it.
"""
from __future__ import annotations

from uuid import uuid4

from formal_geyser.coordination.models import Actor, Checkpoint, Command, Role


async def answer(hub, request: dict) -> None:
    """The operator answers `request` (a `message.request` result), which ends a wait for it."""
    await hub.execute(Command(name="request.resolve", key=uuid4().hex, payload={
        "request_id": request["id"], "outcome": "fulfilled", "text": "The first record.",
        "message_id": "answer-" + uuid4().hex}), Actor(role=Role.OPERATOR))


async def legacy_wait(hub, payload: dict, actor) -> dict:
    """Record a wait for `actor` as `task.pause` records one, without its checks."""
    checkpoint = payload.get("checkpoint") or {"summary": payload.get("reason", "Paused"),
                                               "next_action": "Reconsider saved work when actionable"}
    predicate = {"mode": "all", "validations": [], "external_response_id": None,
                 "completion_declaration_id": None, **(payload.get("predicate") or {})}

    def record(c):
        attempt, task = hub._active(c, actor)
        hub._cancel_recruitment(c, task["id"], "explicit_task_pause")
        c.execute("UPDATE workers SET work_intention='waiting' WHERE id=?", (attempt["worker_id"],))
        return hub._record_wait(c, attempt, task, Checkpoint.model_validate(checkpoint).model_dump(), predicate)
    return await hub.db.call(record, write=True)
