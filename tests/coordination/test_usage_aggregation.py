"""Retain one epoch total, preserving exactly-once increments and regressions."""
from uuid import uuid4

from formal_geyser.coordination.models import Actor, Command, Role
from tests.coordination.test_archive_publication import archive_case as archive_case


async def test_many_cumulative_samples_keep_one_row_and_never_refund(archive_case):
    hub = archive_case.hub
    worker_id = archive_case.author["worker_id"]
    async def record(total, key=None):
        return await hub.execute(Command(name="usage.record", key=key or uuid4().hex,
            payload={"worker_id": worker_id, "sample": {"totalTokens": total}}), Actor(role=Role.RUNNER))
    for total in range(1, 31):
        await record(total)
    duplicate = uuid4().hex
    first = await record(31, duplicate)
    assert await record(31, duplicate) == first
    assert (await record(31))["charged_tokens"] == 0
    assert (await record(20))["uncertain"]
    assert (await hub.run(archive_case.run["id"]))["tokens_used"] == 31
    for table in ("usage_samples", "native_usage_samples"):
        assert await hub.db.read(lambda c: c.execute(f"SELECT count(*) FROM {table} WHERE worker_id=?", (worker_id,)).fetchone()[0]) == 1


async def test_duplicate_usage_does_not_rewrite_the_cumulative_rows(archive_case):
    hub, worker_id = archive_case.hub, archive_case.author["worker_id"]
    now = [hub.clock()]
    hub.clock = lambda: now[0]
    async def record():
        return await hub.execute(Command(name="usage.record", key="runtime:" + uuid4().hex,
            payload={"worker_id": worker_id, "sample": {"totalTokens": 10}}), Actor(role=Role.RUNNER))
    await record()
    before = await hub.db.read(lambda c: [dict(c.execute(f"SELECT * FROM {table} WHERE worker_id=?", (worker_id,)).fetchone())
                                        for table in ("usage_samples", "native_usage_samples")])
    now[0] += 1000
    assert (await record())["charged_tokens"] == 0
    after = await hub.db.read(lambda c: [dict(c.execute(f"SELECT * FROM {table} WHERE worker_id=?", (worker_id,)).fetchone())
                                       for table in ("usage_samples", "native_usage_samples")])
    assert after == before


async def test_queued_samples_recorded_in_one_job_are_recorded_as_one_by_one(archive_case):
    """A drain of an activation's queue is one writer job; each sample counts as if it came
    alone: charges add up, and a regression inside the drain still holds accounting."""
    hub = archive_case.hub
    worker_id = archive_case.author["worker_id"]

    async def record(**payload):
        return await hub.execute(Command(name="usage.record", key="runtime:" + uuid4().hex,
                                         payload={"worker_id": worker_id, **payload}), Actor(role=Role.RUNNER))

    drained = await record(samples=[{"totalTokens": 10}, {"totalTokens": 25}, {"totalTokens": 40}])
    assert drained["charged_tokens"] == 40 and drained["samples"] == 3 and not drained["uncertain"]
    assert (await hub.run(archive_case.run["id"]))["tokens_used"] == 40
    latest = await hub.db.read(lambda c: c.execute(
        "SELECT sample_json FROM native_usage_samples WHERE worker_id=?", (worker_id,)).fetchone()[0])
    assert '"totalTokens":40' in latest  # The row keeps the drain's latest sample.
    regressed = await record(samples=[{"totalTokens": 50}, {"totalTokens": 45}, {"totalTokens": 60}])
    assert regressed["uncertain"] and regressed["charged_tokens"] == 20  # 50, then 60 after the hold.
    epoch = await hub.db.read(lambda c: c.execute("SELECT usage_epoch FROM workers WHERE id=?",
                                                   (worker_id,)).fetchone()[0])
    try:
        await record(samples=[{"totalTokens": 70}], epoch=epoch + 1)
        raise AssertionError("A drain for another conversation was recorded")
    except Exception as error:
        assert getattr(error, "code", None) == "STALE_USAGE"

