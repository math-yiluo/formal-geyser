"""Integrator operations behind the unchanged TaskHub gateways."""

from __future__ import annotations

import logging
from contextlib import nullcontext

from ..errors import HubError
from ..models import Actor, Role
from ..storage import canonical, collected_thread_call
from .tools import _function

logger = logging.getLogger(__name__)


def integrator_operations():
    text = {"type": "string", "minLength": 1}
    return [
        _function(
            "taskhub_batch_status",
            "Inspect your fixed batch, exact round, per-artifact evidence, and deferred contributions.",
            {},
            [],
        ),
        _function(
            "taskhub_batch_prepare",
            "Prepare one combined workspace from the included accepted contributions. After a deferral, prepare again before validating: the same workspace is kept, the deferred contribution's files are taken out of it (checkout.rewritten), your edits to other files stay (checkout.kept_edits) and an edit of yours to a rewritten file is undone (checkout.discarded_edits). When the workspace cannot be kept, a fresh one without your edits is prepared.",
            {},
            [],
        ),
        _function(
            "taskhub_batch_resolve",
            "Explicitly stage resolved or newly added paths in the current integration workspace. Resolve conflicts before validation; do not introduce unreviewed mathematics.",
            {"paths": {"type": "array", "items": text, "minItems": 1}},
            ["paths"],
        ),
        _function(
            "taskhub_batch_validate",
            "Freeze and validate the combined tree. Public Markdown-only changes use document checks without Lean; other changes use normal domain validation, which also refuses a name two modules would declare and, before Lean, an edit of a Library module that too many modules import. Returns exact per-contribution reports.",
            {"rebuild": {"type": "array", "items": text, "maxItems": 100, "description": "Only after a round was refused for it: the paths of the edited Library modules, as that refusal listed them, whose edit you keep although everything behind them is compiled again."}},
            [],
        ),
        _function(
            "taskhub_batch_publish",
            "Submit the exact validated batch round for publication after process quiescence. The original independent reviews remain the semantic acceptance (a contribution shown as review_waived has none); you remain responsible for a semantically consistent integrated Library.",
            {"round_id": text},
            ["round_id"],
        ),
        _function(
            "taskhub_batch_defer",
            "Isolate a problematic contribution with a reason; prepare again and revalidate the remaining batch before publication. This is not mathematical rejection or withdrawal. Say when it can return by itself: retry_after_fault for a sound contribution whose batch a fault of the service or the machine stopped, retry_after for the accepted contributions it needs in the Library first.",
            {"candidate_id": text, "reason": text,
             "retry_after_fault": {"type": "boolean", "description": "The contribution is sound; a fault of the service or the machine stopped its batch. It is queued again once a batch of mathematics has been published, or after six hours."},
             "retry_after": {"type": "array", "items": text, "maxItems": 50, "description": "Candidate IDs of accepted contributions this one needs in the Library first. It is queued again once all of them are published."}},
            ["candidate_id", "reason"],
        ),
        _function(
            "taskhub_batch_retry",
            "Return an accepted deferred contribution to the next-batch queue when new evidence or an answer resolves its blocker. Explain the change; do not retry unchanged failures.",
            {"candidate_id": text, "reason": text},
            ["candidate_id", "reason"],
        ),
        _function(
            "taskhub_batch_finish_empty",
            "Finish a batch in which no contribution remains included: defer each one first, a withdrawn one too.",
            {},
            [],
        ),
    ]


def _contribution_summary(artifact: dict, report: dict) -> str:
    """One line per contribution: its kind, its review verdict (or that its review was waived) and
    the start of the rationale."""
    rationale = " ".join(str(report.get("rationale") or "").split())
    verdict = "waived" if report.get("review_phase") == "waived" else report.get("verdict", "approve")
    line = f"{artifact['kind']} {artifact['id']}: review {verdict}"
    return line + (f"; {rationale[:200]}" + ("…" if len(rationale) > 200 else "") if rationale else "")


UNRECORDED_VALIDATION = (
    " The validation of the frozen tree had ended when this was found. Nothing records it and it "
    "grants nothing, but its report is given here under `validation`: what it finds in files that "
    "the next preparation keeps still holds. Repair that before the next batch_validate, besides "
    "excluding the changed contribution and preparing again.")


async def _unrecorded_validation(runner, error, batch, reports):
    """The answer of batch_validate when a contribution of the batch was changed or withdrawn
    while its round was validated: the refusal, and with it what the validation found.

    The round cannot be recorded, so its reports are not stored; yet a build's findings in the
    files of the other contributions hold for the tree prepared next. Told of the
    withdrawals alone, the Integrator would take the build for not run and bring the same
    failing files to a later round.

    One validation of the final tree gives every contribution the same report but for its
    policy: equal reports are given once, with the number of contributions they are for. Their
    details are kept as those of a recorded round are (a `reason`, and the whole in a report
    file), so the answer stays as small as a recorded failure's."""
    distinct: dict[str, dict] = {}
    for candidate_id in sorted(reports):
        report = reports[candidate_id]
        body = {key: value for key, value in report.items() if key != "policy"}
        entry = distinct.setdefault(canonical(body), {"report": body, "contributions": 0, "policies": []})
        entry["contributions"] += 1
        if report.get("policy") not in entry["policies"]:
            entry["policies"].append(report.get("policy"))
    found = []
    for entry in distinct.values():
        compact = await collected_thread_call(runner.hub.reports.report, entry["report"])
        found.append({"contributions": entry["contributions"], "policies": entry["policies"], "report": compact})
    logger.info("Batch %s, round %s: its validation ended (%s) and is not recorded, a contribution changed "
                "or was withdrawn meanwhile", batch["id"], batch["round_id"],
                ", ".join(sorted({str(item["report"].get("verdict")) for item in found})))
    return {
        "error": {"code": error.code, "message": error.message + UNRECORDED_VALIDATION},
        "batch_id": batch["id"],
        "round_id": batch["round_id"],
        "validation_recorded": False,
        "validation": found,
    }


async def dispatch_integrator(runner, attempt, name, args, key, native_call=None):
    actor = runner._worker_actor(attempt)
    bound = Actor(
        role=Role.RUNNER,
        worker_id=actor.worker_id,
        attempt_id=actor.attempt_id,
        fencing_token=actor.fencing_token,
    )

    async def command(name, payload, *, actor=actor, suffix=""):
        return await runner._command(
            name,
            payload,
            actor=actor,
            key=key + suffix,
            native_call=native_call
            if name in {"integrator.publish", "integrator.finish_empty"}
            else None,
        )

    if name == "taskhub_batch_prepare":
        return await runner.hub.prepare_integration_batch(actor, command)
    if name == "taskhub_batch_resolve":
        return await runner.hub.resolve_integration_batch(actor, args["paths"])
    if name == "taskhub_batch_validate":
        from formal_geyser.batch_validation import validate_batch

        batch = await command("integrator.status", {}, suffix=":basis")
        frozen = await runner.hub.freeze_integration_batch(actor)
        batch = await command(
            "integrator.freeze.store",
            {"batch_id": batch["id"], "workspace_id": batch["workspace_id"], "frozen": frozen},
            actor=bound,
            suffix=":freeze",
        )
        items = await runner.hub.batch_items_for_validation(actor, batch["round_id"])
        base = None
        if items and all(item["artifact"]["kind"] == "note.wiki" for item in items):
            base = await collected_thread_call(runner.hub._repository().snapshot,
                                               batch["round"]["target_head"], runner.hub.blobs)
        bind = getattr(runner.plugin, "validation_attempt", None)
        with bind("integrator-round", batch["round_id"]) if bind else nullcontext():
            reports = await validate_batch(runner.plugin, runner.hub, items, frozen["snapshot"],
                                           base_snapshot=base, rebuild=args.get("rebuild"))
        try:
            result = await command(
                "integrator.validation",
                {"batch_id": batch["id"], "round_id": batch["round_id"], "reports": reports},
                actor=bound,
                suffix=":validation",
            )
        except HubError as error:
            if error.code != "BATCH_INPUT_CHANGED":
                raise
            return await _unrecorded_validation(runner, error, batch, reports)
        return result
    operation = {
        "taskhub_batch_status": "integrator.status",
        "taskhub_batch_publish": "integrator.publish",
        "taskhub_batch_defer": "integrator.defer",
        "taskhub_batch_retry": "integrator.retry",
        "taskhub_batch_finish_empty": "integrator.finish_empty",
    }[name]
    result = await command(operation, args)
    if name == "taskhub_batch_status":
        from ..material_files import DeferredMaterial
        from .review_entry import _author_introduction, _candidate_entry, _detail, host_entry

        # References now; the files after the loop, off the event loop.
        material = DeferredMaterial(runner.hub.workspace(attempt["worker_id"]))

        result["contributions"] = []
        for entry in await runner.hub.batch_contributions(actor):
            item, artifact = entry["item"], entry["artifact"]
            report = entry["acceptance"]["report"]
            contribution = {
                "candidate_id": item["candidate_id"], "state": item["state"],
                # Enough to plan the batch; open the files below only where a summary leaves a question.
                "summary": _contribution_summary(artifact, report),
                "candidate": _candidate_entry(artifact, material),
                "introduction": _author_introduction(material, entry["review"], artifact),
                # A waived contribution had no reviewer: what it has instead is named for what it is.
                "review_waived" if entry["acceptance"].get("waived") else "independent_review": material.json(report),
                "acceptance_conditions": host_entry(entry["host"], entry["conditions"], material),
            }
            if report.get("integration_notes"):
                # The reviewer's duplication and placement findings, shown beside the review.
                contribution["integration_notes"] = _detail(material, report["integration_notes"])
            result["contributions"].append(contribution)
        await collected_thread_call(material.flush)
    return result
