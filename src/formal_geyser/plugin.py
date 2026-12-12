from __future__ import annotations

import logging
from pathlib import Path

from formal_geyser.coordination import instance_wording
from formal_geyser.coordination.models import TaskContract, ValidationReport
from formal_geyser.coordination.review_scope import FINDING_KEY

from . import definition_changes, duplicate_names, name_index, rebuild_cost
from .build_verification import BUILD_POLICY, BuildVerifier
from .mathematical_artifacts import snapshot_module_order, source_work, validate_snapshot_sources
from .publication import (
    PEER_POLICY,
    validate_metadata,
    validate_note_publication_paths,
    validate_publication,
)
from .registry import RegistryError, read_snapshot
from .schemas import (
    METADATA_POLICIES,
    OBJECT_ADAPTER,
    STORED_RECORD,
    BuildCandidateRecord,
    LeanTaskPayload,
    MathematicalRecord,
    ProofRecord,
)
from .snapshot_policy import submission_environment, submission_limits
from .tooling import require_plain_sources
from .verification import DEVELOPMENT_POLICY, PROOF_POLICY, ProofVerifier

logger = logging.getLogger(__name__)


def _checks_names(hub) -> bool:
    """Whether the Integrator's final validation checks duplicate names (`[integrator]
    duplicate_names`, on unless the project turns it off)."""
    return bool(getattr(getattr(getattr(hub, "config", None), "integrator", None), "duplicate_names", True))


def _rebuild_limit(hub) -> int:
    """The most modules of the Library that may be behind one edit of a batch (`[integrator]
    rebuild_limit`, rebuild_cost.py); 0 where the project turns the check off."""
    limit = getattr(getattr(getattr(hub, "config", None), "integrator", None), "rebuild_limit", 1000)
    return limit if isinstance(limit, int) and limit > 0 else 0


def _library_entries(hub, commit: str) -> list[dict[str, str]]:
    """The files of the Library at `commit`, the tree a batch was prepared on."""
    from .coordination.errors import HubError

    try:
        return read_snapshot(hub.blobs, hub._repository().snapshot(commit, hub.blobs))
    except (ValueError, KeyError, HubError) as error:
        # The batch's own base: a failure to read it says nothing about the batch.
        raise OSError(f"The Library at {commit} could not be read: {error}") from error


def _storage_failure(error: OSError) -> str:
    """Why a check could not read its stored input. Validation reads a candidate only from the
    content store, never from paths the candidate names, so an operating-system error there is a
    failing disk or store, not a defect of the candidate: the check is unavailable and runs again,
    instead of sending correct work back."""
    return f"The stored input could not be read: {type(error).__name__}: {error}"


async def candidate_review_finding(hub, artifact: dict) -> dict:
    """Whether a staged candidate adds, changes or removes anything but plain theorems in the Lean
    files it contributes (definition_changes.review_finding): its publication paths, from the
    Library base its worker started from to its snapshot. A candidate without a recorded base
    is taken to touch a definition, since nothing shows that it does not."""
    repository = artifact.get("repository") or {}
    commit, paths, snapshot = repository.get("base_commit"), repository.get("paths"), artifact.get("snapshot")
    if not commit or not paths or not snapshot or not callable(getattr(hub, "_repository", None)):
        return {"version": 1, "definitions": True, "reason": "no_library_base"}

    def read(sha: str) -> str | None:
        try:
            return hub.blobs.get(sha).decode("utf-8-sig")
        except (OSError, ValueError):
            return None  # Unreadable: the comparison then finds for a reviewer.

    def judged() -> dict:
        base = {item["path"]: item["sha256"] for item in instance_wording.base_entries(hub, commit)}
        candidate = {item["path"]: item["sha256"] for item in hub.blobs.get_json(snapshot)["files"]}
        return definition_changes.review_finding(read, base, candidate, paths)
    return await source_work(judged)


def _bounded_finding(finding: dict) -> dict:
    """The finding as a validation report keeps it: a large report keeps only its small values
    in the ledger (ReportStore.compact, 512 bytes each), and a finding left out there reads as
    none, so its texts are cut to stay well below that."""
    kept = {key: finding[key] for key in ("version", "definitions", "compared", "line") if key in finding}
    for key, limit in (("path", 200), ("command", 40), ("reason", 40), ("detail", 120)):
        if isinstance(finding.get(key), str):
            kept[key] = finding[key][:limit]
    return kept


class LeanPlugin:
    # Lean runs in the project's Lean service, which keeps an official check going when TaskHub
    # stops waiting for it (a pause, a restart): asking again attaches to the same check.
    validations_survive_interruption = True

    @staticmethod
    def validation_attempt(kind, identity, generation=0, **recovery):
        from .lean_service import client
        return client.validation_attempt(kind, identity, generation, **recovery)

    def submission_wait(self, hub):
        """Inside a worker's activation a validation waits this long, then continues in the
        background and its result arrives as a notification."""
        from .lean_service import client
        return client.waiting(hub.config.lean_service.validation_wait_seconds)

    async def resource_status(self, hub) -> dict | None:
        """The Lean service's jobs and the machine, for the dashboard; None when it is not running."""
        from .lean_service import client
        return await client.current_status(Path(hub.root))

    async def resource_control(self, hub, action: str, payload: dict) -> dict:
        """The operator's controls of the Lean service, from the dashboard: `settings` (names and
        values, null to give one back to project.toml), `start`, `restart`, and for one job (`job_id`)
        `pin`, `pause`, `threads`, `requeue` and `cancel`."""
        import re

        from .lean_service import client, control
        root = Path(hub.root)
        if action in {"start", "restart"}:
            return await control.control(root, action)
        connection = client.connect(root)
        if action == "settings":
            return await connection.control("/v1/settings", payload)
        job = payload.get("job_id")
        if action not in {"pin", "pause", "threads", "requeue", "cancel"} or not (
                isinstance(job, str) and re.fullmatch(r"[0-9a-f]{32}", job)):
            raise KeyError(action)
        return await connection.control(f"/v1/jobs/{job}/{action}",
                                        {name: value for name, value in payload.items() if name != "job_id"})

    def validate_review_report(self, artifact: dict, report: dict) -> None:
        from .publication import validate_semantic_review

        if artifact["kind"] in {"lean.definition", "lean.statement", "lean.proof"}:
            validate_semantic_review(artifact["data"], report)

    name = "lean"

    def default_codex_home(self) -> str:
        return str(Path.home() / ".local" / "share" / "formal-geyser" / "codex")

    def default_claude_home(self) -> str:
        # The CLAUDE_CONFIG_DIR that holds this machine's Claude subscription sign-in.
        return str(Path.home() / ".local" / "share" / "formal-geyser" / "claude")

    def worker_tools(self) -> list[dict]:
        from .worker_tools import worker_tools
        return worker_tools()

    def worker_instructions(self) -> str:
        from .worker_tools import WORKER_INSTRUCTIONS
        return WORKER_INSTRUCTIONS

    def worker_guides(self, *, review: bool = False) -> dict[str, str]:
        directory = Path(__file__).with_name("guides")
        # A reviewer reads its own Lean note; lean-operations.md says how to run a lean_check probe.
        names = (("lean-review.md", "lean-operations.md", "lean-review-operations.md")
                 if review else ("lean.md", "lean-operations.md"))
        return {name: (directory / name).read_text(encoding="utf-8") for name in names}

    def prepare_worker_reference(self, workspace: Path) -> dict[str, str]:
        from .submission_reference import prepare_reference
        return prepare_reference(workspace)

    async def handle_worker_tool(self, hub, name: str, arguments: dict, actor, *, key: str) -> dict:
        from .worker_tools import handle_worker_tool
        return await handle_worker_tool(hub, name, arguments, actor, key=key)

    def validate_contract(self, contract: TaskContract) -> None:
        if contract.domain != self.name:
            raise ValueError("Lean plugin requires domain='lean'")
        if contract.acceptance_policy not in {PROOF_POLICY, DEVELOPMENT_POLICY, BUILD_POLICY, PEER_POLICY,
                                               *METADATA_POLICIES.values()}:
            raise ValueError("Unknown Lean acceptance policy")
        payload = LeanTaskPayload.model_validate(contract.payload)
        if contract.acceptance_policy == BUILD_POLICY:
            if not payload.environment_artifact or not payload.modules:
                raise ValueError("Build tasks require an environment and an explicit module order")
            if len(set(payload.modules)) != len(payload.modules):
                raise ValueError("Build task modules must be unique")
            if payload.environment_artifact not in contract.inputs:
                raise ValueError("The build environment must be an explicit immutable input")
        if contract.acceptance_policy in {PROOF_POLICY, DEVELOPMENT_POLICY}:
            if payload.environment_artifact is None or payload.environment_artifact not in contract.inputs:
                raise ValueError("Proof tasks require their environment as an explicit task input")

    def validate_publication(self, contract: TaskContract, kind: str, data: dict, policy: str) -> None:
        validate_publication(contract, kind, data, policy)

    async def normalize_submission(self, hub, task: dict, payload: dict, snapshot_sha: str) -> dict:
        """Normalize native files against exact task and domain bindings."""
        from .submission_records import normalize_submission_record
        if not payload["kind"].startswith("lean.") and "object_type" not in payload["data"]:
            await submission_environment(hub, task, payload)
            return payload
        # The core staging boundary compares selected paths against its recorded
        # author base. A native manifest must not supply or invent that base.
        return await normalize_submission_record(hub, task, payload, snapshot_sha)

    def validate_candidate_snapshot(self, hub, task: dict, payload: dict, snapshot_sha: str, *, limits=None,
                                    stored: bool = False) -> None:
        """Fail closed before staging, including generic publication bypass attempts."""
        record = None
        if payload.get("kind", "").startswith("lean.") or "object_type" in payload.get("data", {}):
            record = OBJECT_ADAPTER.validate_python(payload["data"], context=STORED_RECORD if stored else None)
        bundle = record.bundle if isinstance(record, MathematicalRecord) else None
        validate_snapshot_sources(hub.blobs, snapshot_sha, bundle=bundle, **(limits or {}))
        if isinstance(record, MathematicalRecord) and payload.get("kind") != f"lean.{record.object_type}":
            raise RegistryError("Artifact kind and mathematical record disagree")
        if isinstance(record, ProofRecord):
            target = LeanTaskPayload.model_validate(task["contract"]["payload"])
            if ((record.task_id, record.task_revision, record.environment_artifact)
                    != (task["id"], task["revision"], target.environment_artifact)):
                raise RegistryError("A proof candidate must keep its task revision and environment")
        declared_snapshot = getattr(record, "snapshot", None)
        if declared_snapshot is not None and declared_snapshot != snapshot_sha:
            raise RegistryError("Record snapshot differs from the authoritative snapshot")

    def validate_repository_snapshot(self, hub, snapshot_sha: str) -> None:
        """Repository initialization uses the same pairing and hole boundary."""
        validate_snapshot_sources(hub.blobs, snapshot_sha)

    def publication_paths(self, task: dict, payload: dict) -> list[str]:
        if not payload.get("kind", "").startswith("lean."):
            return []
        record = OBJECT_ADAPTER.validate_python(payload["data"])
        if isinstance(record, MathematicalRecord):
            return [record.bundle.lean_path, record.bundle.markdown_path]
        return []

    @staticmethod
    def _mathematical_publication(payload: dict) -> bool:
        kind, data = payload.get("kind", ""), payload.get("data", {})
        if kind.startswith("lean.") or "object_type" in data:
            record = OBJECT_ADAPTER.validate_python(data)
            if kind != f"lean.{record.object_type}":
                raise RegistryError("Publication kind and domain record disagree")
            return isinstance(record, MathematicalRecord)
        return False

    @staticmethod
    def _publication_base_files(hub, base_commit: str | None) -> dict[str, str]:
        repository_factory = getattr(hub, "_repository", None)
        if base_commit is None or not callable(repository_factory):
            # Without a managed repository there is no accepted source tree.
            return {}
        snapshot = repository_factory().snapshot(base_commit, hub.blobs)
        return {item["path"]: item["sha256"] for item in read_snapshot(hub.blobs, snapshot)}

    def validate_publication_paths(self, hub, task: dict, payload: dict, snapshot_sha: str,
                                   base_commit: str | None, paths: list[str]) -> None:
        """Staging supplies its recorded author base and combined selected paths."""
        if self._mathematical_publication(payload) or not paths:
            return
        candidate = {item["path"]: item["sha256"] for item in read_snapshot(hub.blobs, snapshot_sha)}
        baseline = self._publication_base_files(hub, base_commit)
        validate_note_publication_paths(paths, candidate, baseline)

    async def validate_final_tree(self, hub, items: list[dict], snapshot_sha: str, *,
                                  lane: str = "integrator", rebuild: list[str] | None = None) -> ValidationReport:
        """One source scan and Lake build of the complete final Library tree. `lane` is the Lean
        service lane of the build: the Integrator's for a batch round, and for an operator edit
        that holds the door; `official` for an edit's check, which holds nothing.

        Contributions keep no per-item identity in the Library: the integrated
        tree is valid when it contains no holes or new axioms, the lines the batch writes
        into Lean and Markdown files say nothing bound to this instance (instance_wording),
        it declares no name twice (duplicate_names: before Lean from the batch's text, after
        the build from the compiled modules) and it builds. A batch round is also refused
        before Lean when it edits a module of the Library that too many modules import
        (rebuild_cost), unless `rebuild` names that file: the Integrator's word that the edit
        stays. The checks before Lean are reported together, so that one round names
        everything the batch's text shows.
        """
        details = {"integration_snapshot": snapshot_sha, "fresh_integrated_validation": True,
                   "proof_accepted": False}
        try:
            first = items[0]
            limits = await submission_limits(hub, first["task"], first["artifact"])
            entries = await source_work(validate_snapshot_sources, hub.blobs, snapshot_sha, **limits)
            # Before any Lean job is asked for: what the batch's text shows ends the check here.
            wording = await self._batch_wording(hub, first["artifact"], entries)
            refused = []
            if wording is not None:
                details["instance_wording"] = wording
                if wording["lines"]:
                    refused.append(instance_wording.reason(wording, "batch"))
            modules = await source_work(snapshot_module_order, hub.blobs, entries)
            environment_id = None
            for item in items if modules else []:
                environment_id = await submission_environment(hub, item["task"], item["artifact"])
                if environment_id:
                    break
            if refused and not (modules and environment_id):
                return ValidationReport(verdict="rejected", policy=BUILD_POLICY, details={
                    **details, "reason": "\n\n".join(refused)})
            if not modules:
                return ValidationReport(verdict="accepted", policy=BUILD_POLICY,
                                        details={**details, "checked_modules": []})
            if not environment_id:
                return ValidationReport(verdict="unavailable", policy=BUILD_POLICY, details={
                    **details, "reason": "The final Lean tree requires an authorized environment for a Lake build"})
            names = await self._names_basis(hub, first["artifact"], environment_id) if _checks_names(hub) else None
            if names is not None:
                found = await source_work(duplicate_names.check_before_lean, hub.blobs, names["base"], entries,
                                          names["root"])
                if found["duplicates"]:
                    details["duplicate_names"] = found
                    refused.append(duplicate_names.reason(found))
                names["before_lean"] = found
            cost = await self._rebuild_cost(hub, items, entries, names, rebuild)
            if cost is not None:
                details["rebuild"] = cost
                if cost["over"]:
                    refused.append(rebuild_cost.reason(cost))
            if refused:
                return ValidationReport(verdict="rejected", policy=BUILD_POLICY, details={
                    **details, "reason": "\n\n".join(refused)})
            contract = TaskContract(
                title="Validate the final integrated Library", objective="Build every final Lean module.",
                domain="lean", acceptance_policy=BUILD_POLICY, inputs=[environment_id],
                payload={"environment_artifact": environment_id, "modules": modules})
            record = BuildCandidateRecord(
                name="Final integrated Library", environment_artifact=environment_id,
                task_id=first["task"]["id"], task_revision=first["task"]["revision"],
                snapshot=snapshot_sha, modules=modules)
            artifact = {**first["artifact"], "kind": "lean.build-candidate", "snapshot": snapshot_sha,
                        "data": record.model_dump(mode="json"), "input_refs": [environment_id]}
            # The Integrator's build goes first in the Lean service, beside work already running.
            report = await BuildVerifier(lane=lane, names=names is not None).validate(
                hub, {**first["task"], "contract": contract.model_dump(mode="json")}, artifact)
            report.details.update(details, checked_modules=modules)
            if names is not None and report.verdict == "accepted":
                return await self._judge_names(hub, report, names, entries)
            return report
        except OSError as error:
            return ValidationReport(verdict="unavailable", policy=BUILD_POLICY,
                                    details={**details, "reason": _storage_failure(error)})
        except (ValueError, KeyError, TypeError) as error:
            return ValidationReport(verdict="rejected", policy=BUILD_POLICY,
                                    details={**details, "reason": str(error)})

    async def validate_library_edit(self, hub, task: dict, artifact: dict, snapshot_sha: str,
                                    changed_paths: list[str], *, lane: str = "integrator") -> ValidationReport:
        """An operator's edit of the Library (coordination/library_edit.py): the complete tree it
        would publish. An edit that changes or deletes anything but Markdown is validated as the
        Integrator's final round validates a batch (validate_final_tree: limits, sources, wording,
        duplicate names, the Lake build of every module). A Markdown-only edit, which no module
        reads, gets the checks of that round that need no Lean: the environment's limits, the
        pairing and hole checks of every Lean file with its page, plain sources. `task` and
        `artifact` carry no task's contract: only the project's environment and the head the edit
        was applied to (`integration_base_commit`). The report's `checks` and `not_applied` name
        what was checked and what was not.

        `lane` is the Lean service lane of the build. With `integrator_first` a job of the
        Integrator's lane has the machine before all other work, and it counts among the
        Integrator's own jobs (`per_owner`): right for the publication of an edit, which holds the
        door while no batch validates and builds little after its check; wrong for the check of
        an edit of thousands of modules, which holds nothing and would keep the machine from
        every worker and a batch's round waiting for hours. A check therefore asks for
        `official`, a validation's lane, under the operator's name."""
        lean = any(not path.lower().endswith(".md") for path in changed_paths)
        before_lean = ["the environment's snapshot limits",
                       "every Lean file paired with its Markdown page; no holes, no new axioms, no toolchain names",
                       "plain sources, no compiled files"]
        if lean:
            report = await self.validate_final_tree(hub, [{"task": task, "artifact": artifact}], snapshot_sha,
                                                    lane=lane)
            checks = [*before_lean, "instance wording of the final tree against the head", "an import order without cycles"]
            if _checks_names(hub):
                checks.append("duplicate names, before Lean and after the build")
            report.details["checks"] = [*checks, f"the Lake build of every module of the final tree ({lane} lane)"]
            report.details["not_applied"] = [] if _checks_names(hub) else [
                "duplicate names ([integrator] duplicate_names is off)"]
            return report
        details = {"integration_snapshot": snapshot_sha, "fresh_integrated_validation": True, "proof_accepted": False,
                   "validation_method": "library-markdown-edit", "checks": before_lean,
                   "not_applied": ["the Lake build: the edit changes Markdown only, which no module reads"]}
        try:
            limits = await submission_limits(hub, task, artifact)
            entries = await source_work(validate_snapshot_sources, hub.blobs, snapshot_sha, **limits)
            await source_work(require_plain_sources, [item["path"] for item in entries], "Library")
        except OSError as error:
            return ValidationReport(verdict="unavailable", policy=BUILD_POLICY,
                                    details={**details, "reason": _storage_failure(error)})
        except (ValueError, KeyError, TypeError) as error:
            return ValidationReport(verdict="rejected", policy=BUILD_POLICY, details={**details, "reason": str(error)})
        return ValidationReport(verdict="accepted", policy=BUILD_POLICY, details=details)

    @staticmethod
    async def _batch_wording(hub, artifact: dict, entries: list[dict]) -> dict | None:
        """What the batch writes into Library files that is bound to this instance
        (instance_wording.judge): its final tree against the Library it was prepared on. None
        where the check is off or there is no such tree; a base that cannot be read leaves the
        round unavailable (OSError)."""
        base = artifact.get("integration_base_commit")
        if not instance_wording.enabled(hub) or not base or not callable(getattr(hub, "_repository", None)):
            return None
        return await source_work(lambda: instance_wording.judge(
            hub.blobs, instance_wording.base_entries(hub, base), entries))

    @staticmethod
    async def _rebuild_cost(hub, items: list[dict], entries: list[dict], names: dict | None,
                            accepted: list[str] | None) -> dict | None:
        """What the batch's edits of modules the Library already has compile again
        (rebuild_cost.check), against the Library the batch was prepared on. None where the check
        is off, where the round is no batch's (an operator's edit names no contributions' paths)
        or where there is no such Library tree; a base that cannot be read leaves the round
        unavailable (OSError)."""
        limit = _rebuild_limit(hub)
        if not limit or not items or not all("selected_paths" in item for item in items):
            return None
        if names is not None:
            base = names["base"]
        else:
            commit = items[0]["artifact"].get("integration_base_commit")
            repository = getattr(hub, "_repository", None)
            if not commit or not callable(repository):
                return None
            base = await source_work(_library_entries, hub, commit)
        carried: dict[str, list[str]] = {}
        for item in items:
            for path in item["selected_paths"]:
                carried.setdefault(path, []).append(item["artifact"]["id"])
        cost = await source_work(rebuild_cost.check, hub.blobs, base, entries, carried, limit, accepted or ())
        if cost["over"] or cost["accepted"]:
            def listed(found: list[dict]) -> str:
                return ", ".join(f"{entry['path']} ({entry['modules']})" for entry in found[:10]) or "none"
            logger.info("Integrator round of %s: %d modules of the Library behind its %d edited modules; over "
                        "the limit of %d: %s; kept by name: %s", items[0]["artifact"].get("snapshot"),
                        cost["rebuilt"], cost["edited"], limit, listed(cost["over"]), listed(cost["accepted"]))
        return cost

    @staticmethod
    async def _names_basis(hub, artifact: dict, environment_id: str) -> dict | None:
        """What both checks of duplicate names compare against: the Library tree the batch was
        prepared on (its `integration_base_commit`) and the environment's name index. None where
        there is no such tree, or the environment cannot be read: the build then reports why."""
        from .registry import ObjectRegistry

        base = artifact.get("integration_base_commit")
        repository = getattr(hub, "_repository", None)
        if not base or not callable(repository):
            return None
        try:
            environment, _ = await ObjectRegistry(hub).get(environment_id, "environment", approved=True)
        except (ValueError, KeyError, TypeError, OSError):
            return None

        return {"base": await source_work(_library_entries, hub, base), "commit": base,
                "root": name_index.names_root(hub.blobs.root, environment.model_dump(mode="json"))}

    @staticmethod
    async def _judge_names(hub, report: ValidationReport, names: dict, entries: list[dict]) -> ValidationReport:
        """The check of the compiled modules' names after an accepted build: a duplicate the batch
        brings rejects it, names that could not be read make it unavailable."""
        found = report.details.pop("names", None)
        before = {key: value for key, value in names.get("before_lean", {}).items() if key != "duplicates"}
        if not isinstance(found, dict) or not found.get("ok"):
            why = str((found or {}).get("reason") or "the Lean service returned no names")
            return ValidationReport(verdict="unavailable", policy=BUILD_POLICY, details={
                **report.details, "duplicate_names": {"stage": "after_build", "before_lean": before, "unavailable": why},
                "reason": duplicate_names.UNREADABLE.format(reason=why)})
        judged = await source_work(duplicate_names.judge_compiled, hub.blobs, found, names["base"], entries,
                                   names["root"])
        elsewhere = judged.pop("elsewhere", 0)
        # For the operator, not the Integrator: the duplicates no module of this batch takes part in.
        logger.info("Integrator build of %s: %d duplicate names the batch brings, %d elsewhere in the Library "
                    "(formalizectl duplicate-names lists them)", report.details.get("integration_snapshot"),
                    len(judged["duplicates"]), elsewhere)
        judged["before_lean"] = before
        judged["read"] = {key: found.get(key) for key in ("tree", "modules", "names", "dependency_modules", "index")}
        if judged["duplicates"]:
            return ValidationReport(verdict="rejected", policy=BUILD_POLICY, details={
                **report.details, "duplicate_names": judged, "reason": duplicate_names.reason(judged)})
        report.details["duplicate_names"] = judged
        return report

    async def validate_candidate(self, hub, task: dict, artifact: dict) -> ValidationReport:
        """The source scan, then the wording the candidate writes into Library files
        (instance_wording), both before any Lean job; then its policy's own checks; then, for an
        accepted candidate staged under the review scope `definitions`, whether it touches a
        definition (_with_review_finding)."""
        return await self._with_review_finding(hub, artifact, await self._candidate_report(hub, task, artifact))

    @staticmethod
    async def _with_review_finding(hub, artifact: dict, report: ValidationReport) -> ValidationReport:
        """Under the review scope `definitions` (coordination/review_scope.py) the report of an
        accepted candidate says whether its Lean files add, change or remove anything but plain
        theorems (definition_changes), under `details.review_scope`. Only `definitions` false
        waives the candidate's review, so a finding that cannot be made says true."""
        wanted = getattr(hub, "review_finding_wanted", None)
        if (report.verdict != "accepted" or report.qualifications or not callable(wanted)
                or not await wanted(artifact["id"])):
            return report
        try:
            finding = await candidate_review_finding(hub, artifact)
        except (OSError, ValueError, KeyError, TypeError) as error:
            finding = {"version": 1, "definitions": True, "reason": "unreadable", "detail": str(error)}
        report.details = {**report.details, FINDING_KEY: _bounded_finding(finding)}
        return report

    async def _candidate_report(self, hub, task: dict, artifact: dict) -> ValidationReport:
        contract = TaskContract.model_validate(task["contract"])
        self.validate_contract(contract)
        if artifact.get("snapshot"):
            try:
                limits = await submission_limits(hub, task, artifact)
                await source_work(self.validate_candidate_snapshot, hub, task, artifact, artifact["snapshot"],
                                  limits=limits, stored=True)
                wording = await instance_wording.candidate_finding(hub, artifact)
            except OSError as error:
                return ValidationReport(verdict="unavailable", policy=contract.acceptance_policy,
                                        details={"reason": _storage_failure(error), "proof_accepted": False})
            except (ValueError, KeyError, TypeError) as error:
                return ValidationReport(verdict="rejected", policy=contract.acceptance_policy,
                                        details={"reason": str(error), "proof_accepted": False})
            if wording is not None and wording["lines"]:
                return ValidationReport(verdict="rejected", policy=contract.acceptance_policy, details={
                    "instance_wording": wording, "reason": instance_wording.reason(wording, "candidate"),
                    "proof_accepted": False})
        if contract.acceptance_policy == BUILD_POLICY:
            return await BuildVerifier().validate(hub, task, artifact)
        if contract.acceptance_policy == PEER_POLICY:
            try:
                self.validate_publication(contract, artifact["kind"], artifact["data"], PEER_POLICY)
            except ValueError as error:
                return ValidationReport(verdict="rejected", policy=PEER_POLICY,
                                        details={"reason": str(error), "proof_accepted": False})
            return ValidationReport(verdict="accepted", policy=PEER_POLICY,
                                    details={"candidate_artifact": artifact["id"],
                                             "acceptance_scope": "peer-reviewed-work-product",
                                             "peer_review_required": True, "proof_accepted": False,
                                             "compilation_verified": False, "environment_authorization": False})
        if contract.acceptance_policy in METADATA_POLICIES.values():
            return await validate_metadata(hub, task, artifact)
        return await ProofVerifier().validate(hub, task, artifact)
