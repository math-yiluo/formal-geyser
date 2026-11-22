"""Every real change of a task's state, attempt or revision moves its state_version, once: the
basis a plan made on a read connection compares when it commits."""
from __future__ import annotations

import pytest

from tests.coordination.publication_helpers import new_hub
from tests.coordination.test_collaborative_core import publish


@pytest.fixture
async def hub(tmp_path):
    result = await new_hub(tmp_path)
    try:
        yield result
    finally:
        await result.close()


async def test_a_change_moves_the_version_whether_or_not_the_statement_names_it(hub):
    task = await publish(hub, "Versioned task")

    def version():
        return hub.db.read(lambda c: c.execute("SELECT state_version FROM tasks WHERE id=?",
                                               (task["id"],)).fetchone()[0])

    async def update(sql):
        await hub.db.call(lambda c: c.execute(sql, (task["id"],)), write=True)

    start = await version()
    # As review completion, retirement and recovery wrote it before the trigger.
    await update("UPDATE tasks SET state='waiting' WHERE id=?")
    assert await version() == start + 1
    # A statement that moves it itself moves it once.
    await update("UPDATE tasks SET state='ready',state_version=state_version+1 WHERE id=?")
    assert await version() == start + 2
    # A statement that changes nothing moves nothing.
    await update("UPDATE tasks SET state='ready',active_attempt=NULL WHERE id=?")
    assert await version() == start + 2
    # Nor does a column a plan does not rely on.
    await update("UPDATE tasks SET fencing_counter=fencing_counter+1 WHERE id=?")
    assert await version() == start + 2
    await update("UPDATE tasks SET current_revision=current_revision WHERE id=?")
    assert await version() == start + 2


async def test_retiring_a_task_moves_its_version(hub):
    task = await publish(hub, "Retired task")
    before = await hub.db.read(lambda c: c.execute("SELECT state_version FROM tasks WHERE id=?",
                                                    (task["id"],)).fetchone()[0])
    from tests.coordination.test_collaborative_core import command

    await command(hub, "task.retire", {"task_id": task["id"], "revision": 1, "reason": "No longer needed."})
    row = await hub.db.read(lambda c: c.execute("SELECT state,state_version FROM tasks WHERE id=?",
                                                 (task["id"],)).fetchone())
    assert row[0] == "retired" and row[1] > before
