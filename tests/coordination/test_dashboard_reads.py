"""The dashboard's reads never wait on the coordination thread or re-verify immutable files."""
from __future__ import annotations

import asyncio
import stat
import threading
from pathlib import Path
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from formal_geyser.coordination.api import create_app
from formal_geyser.coordination.config import initialize
from formal_geyser.coordination.hub import Hub
from formal_geyser.coordination.models import Actor, Command, ProjectConfig, Role
from tests.coordination.test_communications import WORKER, CommunicationHarness

OPERATOR = Actor(role=Role.OPERATOR)


async def command(hub, name, payload=None):
    return await hub.execute(Command(name=name, payload=payload or {}, key=uuid4().hex), OPERATOR)


@pytest.fixture
async def project(tmp_path):
    initialize(tmp_path, ProjectConfig())
    hub = Hub(tmp_path)
    task = await command(hub, "task.publish", {"contract": {"title": "Dashboard task", "objective": "Show it."}})
    await command(hub, "run.start")
    try:
        yield hub, task
    finally:
        await hub.close()


async def test_overview_reads_answer_while_the_coordination_thread_is_busy(project):
    hub, _ = project
    release = threading.Event()
    blocked = asyncio.create_task(hub.db.call(lambda c: release.wait(30)))
    await asyncio.sleep(0.05)
    try:
        reads = await asyncio.wait_for(asyncio.gather(
            hub.task_overview(), hub.task_outline(), hub.list_workers(), hub.list_runs(),
            hub.list_human_requests(), hub.integration_queue(), hub.delivery_holds(),
            hub.latest_operator_messages(), hub.repository_status()), timeout=5)
    finally:
        release.set()
        await blocked
    assert [item["contract"]["title"] for item in reads[1]["items"]] == ["Dashboard task"]
    assert reads[0]["task_count"] == 1


async def test_summaries_use_the_ledger_contract_while_opening_a_task_still_verifies_files(project):
    hub, task = project
    opened = await hub.task(task["id"])
    reference = opened["files"]
    target = Path(reference["root"]) / "objective.md"
    target.chmod(stat.S_IREAD | stat.S_IWRITE)
    target.write_bytes(b"Unexpected external edit.\n")
    outline = await hub.task_outline()
    assert outline["items"][0]["contract"] == {"title": "Dashboard task", "kind": opened["contract"]["kind"]}
    with pytest.raises(Exception):  # The authoritative task read rejects the changed file.
        await hub.task(task["id"])


async def test_request_documents_are_read_once_per_recorded_identity(tmp_path, monkeypatch):
    comm = CommunicationHarness(tmp_path)

    def seed(c):
        c.execute("INSERT INTO runs(id,state,limits_json,created_at) VALUES('run','running','{}',0)")
        c.execute("INSERT INTO tasks(id,current_revision,state,created_at) VALUES('task',1,'claimed',0)")
        c.execute("INSERT INTO workers(id,state,active_attempt,created_at) VALUES('alice','running','attempt-alice',0)")
        c.execute("INSERT INTO attempts(id,task_id,task_revision,worker_id,run_id,fencing_token,state,created_at) "
                  "VALUES('attempt-alice','task',1,'alice','run',1,'running',0)")
    await comm.db.call(seed, write=True)
    try:
        await comm.execute("message.request", {"request_key": "scope", "title": "Clarify scope",
                                                "text": "Which scope?"}, WORKER)
        reads = []
        original = comm._read_document
        monkeypatch.setattr(comm, "_read_document", lambda row: reads.append(row["id"]) or original(row))
        first = await comm.list_human_requests()
        second = await comm.list_human_requests()
        assert first == second and first[0]["title"] == "Clarify scope" and len(reads) == 1
        # Callers cannot change the cached document.
        first[0]["title"] = "Changed by a caller"
        assert (await comm.list_human_requests())[0]["title"] == "Clarify scope"
    finally:
        await comm.db.close()


def test_overview_reports_a_stopped_domain_service_as_stopped(tmp_path, monkeypatch):
    initialize(tmp_path, ProjectConfig())

    class Plugin:
        async def resource_status(self, hub):
            return None  # What the Lean plugin reads while its service is stopped.

    with TestClient(create_app(tmp_path)) as client:
        assert client.get("/v1/overview?compact=true").json()["lean_resources"] is None  # No such service.
        monkeypatch.setattr("formal_geyser.coordination.plugins.load_plugin", lambda domain: Plugin())
        assert client.get("/v1/status").json()["lean_resources"] == {"running": False}


def test_overview_answers_unchanged_polls_with_304_and_omits_profiles(tmp_path):
    initialize(tmp_path, ProjectConfig())
    with TestClient(create_app(tmp_path)) as client:
        first = client.get("/v1/overview?compact=true")
        assert first.status_code == 200 and first.headers["etag"].startswith('"')
        assert first.json()["task_count"] == 0
        assert all("profile_json" not in worker for worker in first.json()["workers"])
        again = client.get("/v1/overview?compact=true", headers={"If-None-Match": first.headers["etag"]})
        assert again.status_code == 304 and again.content == b""
        stale = client.get("/v1/overview?compact=true", headers={"If-None-Match": '"stale"'})
        steady = lambda value: {key: item for key, item in value.items() if key != "lean_resources"}  # noqa: E731
        assert stale.status_code == 200 and steady(stale.json()) == steady(first.json())


def test_the_compact_overview_leaves_retired_workers_out_and_is_shared_for_a_few_seconds(tmp_path, monkeypatch):
    initialize(tmp_path, ProjectConfig())
    with TestClient(create_app(tmp_path)) as client:
        hub = client.app.state.hub
        register = lambda: client.post(  # noqa: E731
            "/v1/commands", json={"name": "worker.register", "key": uuid4().hex, "payload": {}}).json()
        live, gone = register(), register()
        retired_task = client.post("/v1/commands", json={"name": "task.publish", "key": uuid4().hex, "payload": {
            "contract": {"title": "Reviewed long ago", "objective": "Keep it."}}}).json()
        client.portal.call(hub.db.write, lambda c: c.execute(
            "UPDATE workers SET state='retired',work_intention='retired',current_task_id=? WHERE id=?",
            (retired_task["id"], gone["id"])))
        builds = []
        original = hub.list_workers

        async def counted(**options):
            builds.append(options)
            return await original(**options)
        monkeypatch.setattr(hub, "list_workers", counted)

        compact = client.get("/v1/overview?compact=true").json()
        assert [item["id"] for item in compact["workers"]] == [live["id"]] and compact["retired_count"] == 1
        assert retired_task["id"] not in {item["id"] for item in compact["tasks"]}
        assert client.get("/v1/retired-workers").json() == {
            "count": 1, "workers": [[gone["id"], "Worker 1", "ordinary", "codex"]]}
        # In full only when asked.
        assert {item["id"] for item in client.get("/v1/overview?compact=false").json()["workers"]} == {live["id"], gone["id"]}
        assert client.get("/v1/overview").json() == compact
        # Shared until it is OVERVIEW_SECONDS old, and built again at once after an operator command.
        client.get("/v1/overview?compact=true")
        assert builds == [{"retired": False}, {"retired": True}]
        newer = register()
        assert newer["id"] in {item["id"] for item in client.get("/v1/overview?compact=true").json()["workers"]}
        assert builds[-1] == {"retired": False} and len(builds) == 3
        monkeypatch.setattr("formal_geyser.coordination.api.OVERVIEW_SECONDS", 0)
        monkeypatch.setattr("formal_geyser.coordination.api.OVERVIEW_BUILDS", 0)  # Nor for a multiple of the last build's time.
        client.get("/v1/overview?compact=true")
        assert len(builds) == 4


def test_the_operators_controls_of_the_domain_service_go_to_its_plugin_and_are_recorded(tmp_path, monkeypatch):
    from formal_geyser.lean_service.client import ControlRefused, ServiceUnavailable

    initialize(tmp_path, ProjectConfig())
    asked = []

    class Plugin:
        async def resource_status(self, hub):
            return {"running": True, "jobs": [], "counts": {}, "settings": {"integrator_first": {"value": bool(asked)}}}

        async def resource_control(self, hub, action, payload):
            asked.append((action, payload))
            if action == "settings" and payload.get("integrator_threads") == 0:
                raise ControlRefused("integrator_threads: at least 1")
            if action == "pin":
                raise KeyError(payload["job_id"])
            if action == "cancel":
                raise ServiceUnavailable("The Lean service is not running")
            return {"done": action}

    with TestClient(create_app(tmp_path)) as client:
        # A domain without such a service has nothing to control.
        assert client.post("/v1/runtime/domain-service/settings", json={"integrator_first": True}).status_code == 404
        monkeypatch.setattr("formal_geyser.coordination.plugins.load_plugin", lambda domain: Plugin())
        first = client.get("/v1/overview?compact=true")
        done = client.post("/v1/runtime/domain-service/settings", json={"integrator_first": True})
        assert done.status_code == 200 and done.json() == {"done": "settings"}
        # The page's next poll shows the change, though no job changed.
        again = client.get("/v1/overview?compact=true", headers={"If-None-Match": first.headers["etag"]})
        assert again.status_code == 200 and again.json()["lean_resources"]["settings"]["integrator_first"]["value"] is True
        refused = client.post("/v1/runtime/domain-service/settings", json={"integrator_threads": 0})
        assert refused.status_code == 422 and "at least 1" in refused.text
        assert client.post("/v1/runtime/domain-service/pin", json={"job_id": "0" * 32}).status_code == 404
        assert client.post("/v1/runtime/domain-service/cancel", json={"job_id": "0" * 32}).status_code == 503
        assert client.post("/v1/runtime/domain-service/settings", content=b"[1]").status_code == 422
        restarting = client.post("/v1/runtime/domain-service/restart", json={})
        assert restarting.status_code == 200 and restarting.json() == {"restarting": True}
        events = [event for event in client.get("/v1/events?limit=50").json() if event["kind"] == "domain_service.operator_control"]
        assert [event["payload"]["action"] for event in events][-5:] == ["settings", "settings", "pin", "cancel", "restart"]
    assert asked[0] == ("settings", {"integrator_first": True}) and asked[-1] == ("restart", {})


async def test_the_full_task_list_is_not_read_on_the_coordination_thread(project):
    """The full list reads every task with its files, so it is read off the coordination thread."""
    hub, task = project
    release = threading.Event()
    blocked = asyncio.create_task(hub.db.call(lambda c: release.wait(30)))
    await asyncio.sleep(0.05)
    try:
        tasks = await asyncio.wait_for(hub.list_tasks(), timeout=5)
    finally:
        release.set()
        await blocked
    assert [item["id"] for item in tasks] == [task["id"]] and tasks[0]["contract"]["objective"] == "Show it."


async def test_the_full_task_list_is_read_in_parts(project, monkeypatch):
    """One read of all of them would hold a read connection, and all queued on it, throughout."""
    from formal_geyser.coordination import hub as hub_module
    hub, task = project
    more = [await command(hub, "task.publish", {"contract": {"title": f"Task {number}", "objective": "List it."}})
            for number in range(4)]
    monkeypatch.setattr(hub_module, "TASKS_PER_READ", 2)
    reads, original = [], hub._native_view

    async def counted(read):
        reads.append(read)
        return await original(read)
    monkeypatch.setattr(hub, "_native_view", counted)
    tasks = await hub.list_tasks()
    assert [item["id"] for item in tasks] == [task["id"], *(item["id"] for item in more)] and len(reads) == 3


def test_an_overview_that_differs_only_in_a_runs_counters_keeps_its_tag(tmp_path, monkeypatch):
    """Every usage sample moves a run's token counters, which the page never shows: with them in
    the tag, hardly a poll during a run would be answered with 304."""
    from formal_geyser.coordination import api as api_module
    monkeypatch.setattr(api_module, "OVERVIEW_SECONDS", 0.0)
    monkeypatch.setattr(api_module, "OVERVIEW_BUILDS", 0.0)
    initialize(tmp_path, ProjectConfig())
    with TestClient(create_app(tmp_path)) as client:
        hub = client.app.state.hub
        client.post("/v1/commands", json={"name": "run.start", "key": uuid4().hex, "payload": {}})
        first = client.get("/v1/overview?compact=true")
        assert first.status_code == 200 and len(first.json()["runs"]) == 1
        client.portal.call(hub.db.write, lambda c: c.execute(
            "UPDATE runs SET tokens_used=tokens_used+500,codex_tokens_used=codex_tokens_used+500,turns_used=turns_used+1"))
        again = client.get("/v1/overview?compact=true", headers={"If-None-Match": first.headers["etag"]})
        assert again.status_code == 304
        # The body is the new one for whoever asks without the tag; what the page shows still moves the tag.
        assert client.get("/v1/overview?compact=true").json()["runs"][0]["tokens_used"] == 500
        client.portal.call(hub.db.write, lambda c: c.execute("UPDATE runs SET usage_uncertain=1"))
        changed = client.get("/v1/overview?compact=true", headers={"If-None-Match": first.headers["etag"]})
        assert changed.status_code == 200 and changed.headers["etag"] != first.headers["etag"]


def test_an_overview_that_took_long_to_build_is_shared_for_longer(tmp_path, monkeypatch):
    from formal_geyser.coordination import api as api_module
    monkeypatch.setattr(api_module, "OVERVIEW_SECONDS", 0.0)
    initialize(tmp_path, ProjectConfig())
    with TestClient(create_app(tmp_path)) as client:
        hub = client.app.state.hub
        builds = []
        original = hub.list_workers

        async def counted(**options):
            builds.append(options)
            return await original(**options)
        monkeypatch.setattr(hub, "list_workers", counted)
        # Shared for many times what the build took: the next poll does not build again,
        monkeypatch.setattr(api_module, "OVERVIEW_BUILDS", 1e9)
        client.get("/v1/overview?compact=true")
        client.get("/v1/overview?compact=true")
        assert len(builds) == 1
        # but an operator command still shows at once,
        client.post("/v1/commands", json={"name": "worker.register", "key": uuid4().hex, "payload": {}})
        assert len(client.get("/v1/overview?compact=true").json()["workers"]) == 1 and len(builds) == 2
        # and with no such factor each poll builds, as OVERVIEW_SECONDS says here.
        monkeypatch.setattr(api_module, "OVERVIEW_BUILDS", 0.0)
        client.get("/v1/overview?compact=true")
        assert len(builds) == 3
        # Never for longer than OVERVIEW_LONGEST, whatever one build took.
        monkeypatch.setattr(api_module, "OVERVIEW_BUILDS", 1e9)
        monkeypatch.setattr(api_module, "OVERVIEW_LONGEST", 0.0)
        client.get("/v1/overview?compact=true")
        assert len(builds) == 4
