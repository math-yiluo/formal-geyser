from __future__ import annotations

import re
from enum import StrEnum
from typing import Any, Literal, get_args

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class Role(StrEnum):
    OPERATOR = "operator"
    WORKER = "worker"
    RUNNER = "runner"
    VALIDATOR = "validator"


class Actor(StrictModel):
    role: Role
    worker_id: str | None = None
    attempt_id: str | None = None
    fencing_token: int | None = None


class Limits(StrictModel):
    packet_bytes: int = Field(default=32768, ge=512)
    delta_bytes: int = Field(default=8192, ge=256)


# The one Codex version whose app-server protocol this runtime was audited against.
AUDITED_CODEX_VERSION = "0.177.3"


class RoleEfforts(StrictModel):
    """A reviewer's and the Integrator's effort set in a backend's section; the [reviewers] and
    [integrator] sections take precedence. Neither takes the workers' `effort`."""
    review_effort: Literal["low", "medium", "high", "xhigh", "max"] | None = None
    integrator_effort: Literal["low", "medium", "high", "xhigh", "max"] | None = None

    def effort_for(self, kind: str) -> str | None:
        """This section's effort for a role: a reviewer's or the Integrator's own, else the workers'."""
        if kind in ("review", "integrator"):
            return self.review_effort if kind == "review" else self.integrator_effort
        return getattr(self, "effort")


def profile_entries(value: list[str], label: str) -> list[str]:
    """Profile names: distinct, and usable as a directory name."""
    if len(set(value)) != len(value):
        raise ValueError(f"{label} profile names must be distinct")
    for name in value:
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,31}", name):
            raise ValueError(f"A {label} profile name is 1 to 32 letters, digits, dots, dashes or underscores")
    return value


class CodexConfig(RoleEfforts):
    home: str | None = Field(default=None, min_length=1)
    executable: str = "codex"
    version: str = AUDITED_CODEX_VERSION
    # The workers' model and effort on Codex. No default: each is chosen when the project is
    # initialized (or in Project setup), and a run starts only once every role has both.
    model: str | None = None
    effort: str | None = None
    stop_grace_seconds: float = Field(default=10.0, gt=0)
    max_frame_bytes: int = Field(default=67108864, ge=1024)
    # Accounts used one at a time, in order of preference (see codex_profiles): the first is
    # ``home`` itself, each other one ``home/profiles/<name>``. Empty: ``home`` alone, and a usage
    # limit holds Codex until the operator resumes.
    profiles: list[str] = Field(default_factory=list, max_length=32)

    @field_validator("profiles")
    @classmethod
    def profile_entries(cls, value: list[str]) -> list[str]:
        return profile_entries(value, "Codex")


Backend = Literal["codex", "claude"]
BACKENDS: tuple[str, ...] = ("codex", "claude")

# The Claude models offered for a choice, newest first: those the audited Claude Code (2.1.323)
# knows, from Claude 4.5 on. Codex lists its own (model_catalog); Claude Code has no such list
# without a signed-in session. Another model name may still be typed.
CLAUDE_MODELS: tuple[tuple[str, str], ...] = (
    ("claude-fable-5-2", "Claude Fable 5.2"), ("claude-opus-5-5", "Claude Opus 5.5"),
    ("claude-sonnet-5-5", "Claude Sonnet 5.5"), ("claude-haiku-5-5", "Claude Haiku 5.5"),
    ("claude-fable-5-1", "Claude Fable 5.1"), ("claude-opus-4-8", "Claude Opus 4.8"),
    ("claude-opus-4-7", "Claude Opus 4.7"), ("claude-opus-4-6", "Claude Opus 4.6"),
    ("claude-sonnet-4-6", "Claude Sonnet 4.6"), ("claude-opus-4-5", "Claude Opus 4.5"),
    ("claude-sonnet-4-5", "Claude Sonnet 4.5"), ("claude-haiku-4-5", "Claude Haiku 4.5"))
# The effort levels Claude Code takes (the Agent SDK's EffortLevel).
CLAUDE_EFFORTS: tuple[str, ...] = ("low", "medium", "high", "xhigh", "max")


class OpenAIModelConfig(StrictModel):
    """One OpenAI model a Claude profile on OpenAI uses: its context window (Claude Code compacts
    before it), its most output tokens, and its prices in dollars per million tokens, which price
    what the profile spends (absent: not counted)."""
    context_tokens: int | None = Field(default=None, ge=1000)
    max_output_tokens: int | None = Field(default=None, ge=1)
    input_usd: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    cached_input_usd: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    output_usd: float | None = Field(default=None, ge=0, allow_inf_nan=False)


class OpenAIGatewayConfig(StrictModel):
    """How the Claude profiles named in ``claude.openai_profiles`` run Claude Code on OpenAI
    (runtime.openai_gateway): the model every such session uses, the one for Claude Code's
    small-model calls, the Responses API's address, the reasoning effort each Claude Code effort
    level asks for, and the models' limits and prices."""
    model: str = Field(min_length=1, max_length=200)
    small_model: str | None = Field(default=None, min_length=1, max_length=200)
    base_url: str = Field(default="https://api.openai.com/v1", pattern=r"^https?://\S+$", max_length=2000)
    efforts: dict[str, str] = Field(default_factory=dict)
    models: dict[str, OpenAIModelConfig] = Field(default_factory=dict)

    @model_validator(mode="after")
    def known_models(self):
        for name in filter(None, (self.model, self.small_model)):
            if name not in self.models:
                raise ValueError(f"claude.openai.models must describe {name!r} (its context window and prices)")
        unknown = set(self.efforts) - set(CLAUDE_EFFORTS)
        if unknown:
            raise ValueError("claude.openai.efforts names Claude Code effort levels: " + ", ".join(CLAUDE_EFFORTS))
        return self


class ClaudeConfig(RoleEfforts):
    """Claude Code driven through the pinned Agent SDK, billed to a Claude subscription, or to a
    Claude Console API key on the profiles named in ``api_key_profiles``.

    ``home`` is the CLAUDE_CONFIG_DIR in which the operator signed in once with ``/login``;
    further sign-ins are ``profiles``. The runtime never reads or forwards a credential: Claude
    Code reads a Console key from its file itself, and API-key billing is refused on every other
    profile.
    """
    home: str | None = Field(default=None, min_length=1)
    # None selects the Claude Code binary bundled with the pinned SDK.
    executable: str | None = Field(default=None, min_length=1)
    sdk_version: str = "0.2.181"
    cli_version: str = "2.1.323"
    # The workers' model and effort on Claude; no default, as for Codex.
    model: str | None = None
    effort: Literal["low", "medium", "high", "xhigh", "max"] | None = None
    # Hosts sandboxed commands may reach; "*" allows every non-local host.
    allowed_domains: list[str] = Field(default_factory=lambda: ["*"])
    stop_grace_seconds: float = Field(default=10.0, gt=0)
    max_frame_bytes: int = Field(default=67108864, ge=1024)
    # Subscription sign-ins used one at a time, in order of preference (see claude_profiles): the
    # first is ``home`` itself, each other one ``home/profiles/<name>``. Empty: ``home`` alone.
    profiles: list[str] = Field(default_factory=list, max_length=32)
    # The profiles billed to a Claude Console API key instead of a subscription (see
    # claude_profiles): each one's key is the file ``home/api-keys/<name>``, which
    # `taskctl backend claude-key` writes.
    api_key_profiles: list[str] = Field(default_factory=list, max_length=32)
    # The profiles that run Claude Code on OpenAI models (``openai``), billed to an OpenAI API key:
    # each one's key is the file ``home/openai-keys/<name>``, which `taskctl backend claude-key`
    # writes. They rotate with the others, like the Console key profiles.
    openai_profiles: list[str] = Field(default_factory=list, max_length=32)
    openai: OpenAIGatewayConfig | None = None

    @field_validator("profiles")
    @classmethod
    def profile_entries(cls, value: list[str]) -> list[str]:
        return profile_entries(value, "Claude")

    @model_validator(mode="after")
    def configured_api_key_profiles(self):
        if (len(set(self.api_key_profiles)) != len(self.api_key_profiles)
                or any(name not in self.profiles for name in self.api_key_profiles)):
            raise ValueError("claude.api_key_profiles must name configured Claude profiles, each once")
        if (len(set(self.openai_profiles)) != len(self.openai_profiles)
                or any(name not in self.profiles for name in self.openai_profiles)):
            raise ValueError("claude.openai_profiles must name configured Claude profiles, each once")
        if set(self.openai_profiles) & set(self.api_key_profiles):
            raise ValueError("A Claude profile bills either a Console API key or an OpenAI key, not both")
        if self.openai_profiles and self.openai is None:
            raise ValueError("claude.openai_profiles needs [claude.openai]: the OpenAI model and its prices")
        return self

    @field_validator("allowed_domains")
    @classmethod
    def domain_entries(cls, value: list[str]) -> list[str]:
        for entry in value:
            if not entry or len(entry) > 253 or any(ch.isspace() or ch in "/\\\"'" for ch in entry):
                raise ValueError("Allowed domains must be host names, wildcard patterns, or '*'")
        return value


class RepositoryConfig(StrictModel):
    """The Library's Git repository. instance_wording: whether a candidate's validation and a
    batch's final validation refuse lines they write into Library files that name workers,
    reviewers or tasks by number, ids of records, or worker authors (instance_wording.py). On
    unless the project turns it off, for example for a false alarm while it is repaired."""
    enabled: bool = False
    branch: str = Field(default="main", min_length=1, max_length=200)
    executable: str = Field(default="git", min_length=1, max_length=4000)
    instance_wording: bool = True

    @field_validator("branch")
    @classmethod
    def branch_name(cls, value: str) -> str:
        from .git_transport import validate_branch

        return validate_branch(value)


class GitSyncConfig(StrictModel):
    enabled: bool = False
    remote: str | None = Field(default=None, min_length=1, max_length=4000)
    poll_seconds: float = Field(default=15.0, ge=1, le=3600)
    timeout_seconds: float = Field(default=60.0, ge=1, le=600)
    credential_helper: str | None = Field(default=None, pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,79}$")

    @field_validator("remote")
    @classmethod
    def remote_location(cls, value: str | None) -> str | None:
        if value is None:
            return None
        from .git_transport import normalize_remote

        return normalize_remote(value)

    @model_validator(mode="after")
    def configured_remote(self):
        if self.enabled and self.remote is None:
            raise ValueError("Enabled Git synchronization requires a configured remote")
        return self


ReplaySetting = Literal[
    "replay_dev_checks", "replay_definitions", "replay_statements", "replay_proofs", "replay_builds",
    "replay_integrations", "replay_initial", "replay_adopted", "replay_deferred", "replay_name_index",
]
REPLAY_SETTINGS = get_args(ReplaySetting)


class LeanServiceConfig(StrictModel):
    """The project's Lean service, which starts every Lean and Lake process (lean_service)."""
    # Each check takes the effective value of its setting when submitted; a check of a frozen
    # snapshot goes on following it until it starts (lean_service.service.LeanService._follow).
    replay_dev_checks: bool = False
    replay_definitions: bool = True
    replay_statements: bool = True
    replay_proofs: bool = True
    replay_builds: bool = True
    replay_integrations: bool = True
    replay_initial: bool = True
    replay_adopted: bool = False
    replay_deferred: bool = True
    replay_name_index: bool = True
    threads: int | None = Field(default=None, ge=1, le=1024)  # Thread capacity; default: logical cores.
    reserve_gib: float = Field(default=4, ge=0, allow_inf_nan=False)  # Kept free for the system and agents.
    commit_reserve_gib: float = Field(default=8, ge=0, allow_inf_nan=False)
    low_watermark_gib: float = Field(default=3, ge=0, allow_inf_nan=False)  # Below it nothing new starts.
    critical_watermark_gib: float = Field(default=1.5, ge=0, allow_inf_nan=False)  # Below it a job is suspended.
    per_owner: int = Field(default=2, ge=1, le=64)  # Running jobs per worker within a class.
    aging_minutes: float = Field(default=20, gt=0, allow_inf_nan=False)
    # Blocking validations that may run at once ahead of interactive checks.
    validation_slots: int = Field(default=4, ge=0, le=64)
    # The most threads a validation starts with. Its build restores the Library from Lake's cache
    # and compiles the few modules a candidate changes.
    validation_threads: int = Field(default=4, ge=1, le=1024)
    # The most threads a validation takes when it starts while no other job waits (absent, or no
    # more than `validation_threads`: only those). A validation that rebuilds thousands of modules
    # runs for hours on its few threads. Threads its build does not use go back to the queue after
    # two minutes.
    validation_idle_threads: int | None = Field(default=None, ge=1, le=1024)
    # A job is large when it needs or holds more than this, and one large job runs at a time (0: no
    # job is large). Absent: a fifth of the memory the service may hold (`service_memory_gib`), and
    # at least 6 GiB.
    large_memory_gib: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    # The most threads the Integrator's build of a whole batch takes.
    integrator_threads: int = Field(default=6, ge=1, le=1024)
    # The fewest threads the Integrator's build of several modules starts with: it waits until
    # that many are free (absent: a quarter of the machine's, and no more than
    # `integrator_threads`). The number it starts with is the number it keeps, so a low floor
    # starts it sooner and narrower. With `compile_permits` it has no effect: the build starts at
    # once and takes threads as they come free.
    integrator_min_threads: int | None = Field(default=None, ge=1, le=1024)
    # The Integrator has the machine while one of its jobs waits to start, or (with
    # `compile_permits`) its build has compiles waiting: no other job starts or resumes, and no
    # other build is given a new compile, so every thread and all memory that comes free goes to it.
    integrator_first: bool = False
    # Development checks still start then, while other work holds fewer threads than this.
    integrator_spare_threads: int = Field(default=0, ge=0, le=1024)
    # Every Lean process of a job asks the service before it runs (lean_service/permits.py): a
    # Lake build is started wide and each of its compiles waits for a permit, so a running build
    # is given threads as they come free and gives them back as its compiles end, and each
    # compile is admitted by what its own module held when it was last compiled. Without it a
    # build keeps the number of threads it started with, and is sized as that many processes of
    # its largest kind.
    compile_permits: bool = False
    # With `compile_permits`, the most threads one compile is given (its LEAN_NUM_THREADS) when its
    # job has that many to spare; a build with more modules ready than threads gives each one. A
    # compile holds the threads it was given until it ends, so more than it uses is wasted on it.
    compile_threads: int = Field(default=2, ge=1, le=64)
    # The most Lake builds at once, of every lane. Each holds a build slot with a full copy of the
    # Library's build.
    # The scheduler starts a check that builds in a slot only while one is free for it; a build
    # that still finds every slot held (another process's, or a check whose session failed)
    # waits, first come first served, for one to free, and its job holds no thread meanwhile.
    # 0: no limit.
    build_slots: int = Field(default=8, ge=0, le=1024)
    # Worker processes for each check's reading, syncing and hashing of the Library sources and
    # build outputs; 0 runs that work in the service's own threads, which share one interpreter.
    bookkeeping_processes: int = Field(default=8, ge=0, le=64)
    sandbox: Literal["codex", "none"] = "codex"
    warm_gib: float = Field(default=6, ge=0, allow_inf_nan=False)  # Library .olean pages kept resident.
    sessions: int = Field(default=6, ge=0, le=64)  # Resident development-check sessions; 0 turns them off.
    session_idle_minutes: float = Field(default=10, gt=0, allow_inf_nan=False)
    # A development check, or a validation, that has not ended after this long is stopped and ends
    # unavailable (0: no limit); its suspended time does not count. Lean's heartbeat limit bounds
    # each declaration's elaboration; this bounds what it cannot, such as a kernel reduction, and
    # the inspection and kernel replay that run without heartbeats.
    check_minutes: float = Field(default=30, ge=0, allow_inf_nan=False)
    validation_minutes: float = Field(default=60, ge=0, allow_inf_nan=False)
    # With `compile_permits`, the Integrator's build of a batch is ended this long after its
    # first module failed to compile (0: never): from then on no new compile starts, those that
    # run end by themselves, and the build reports the errors it met, with everything it
    # compiled kept for the next round's build. Lake compiles all that is not behind a failed
    # module and reports only when it ends, which can be hours after its first error. The
    # minutes let a build that meets several errors close together report them in one round.
    integrator_error_minutes: float = Field(default=5, ge=0, allow_inf_nan=False)
    # A development check that has waited this long to start is pinned by the service, as by the
    # operator's *Pin first*: it goes before every job that is not pinned but the Integrator's, and
    # no other job starts until it has (0: never). Once for a job: one whose pin the operator took away stays without.
    # Without the pin a large check waits while smaller jobs start in the memory that comes free.
    check_pin_minutes: float = Field(default=45, ge=0, allow_inf_nan=False)
    # A check one of whose Lean processes holds more private memory than this (resident or
    # swapped out) is stopped and ends unavailable, as one past its time (0: no limit). Without
    # it one inspection that grows can exhaust the machine's memory, and every check is then
    # stopped and queued again.
    process_memory_gib: float = Field(default=12, ge=0, allow_inf_nan=False)
    # The most memory the Lean service and every process it starts may hold together, which the
    # kernel enforces on its scope (MemoryMax): past it the kernel reclaims and then ends one of the
    # service's own processes, never TaskHub's. Absent: 60% of the machine's memory; 0: no bound.
    service_memory_gib: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    # How long a submission waits for its validation before the validation continues in the
    # background and its result arrives as a notification.
    validation_wait_seconds: float = Field(default=90, ge=0, allow_inf_nan=False)
    # Days a finished check keeps its result (for its caller and for reuse by content) and its
    # specification; after them only its telemetry stays.
    result_days: float = Field(default=2, gt=0, le=90, allow_inf_nan=False)
    # Each hour, at most this much of the idle build slots' identical outputs is compared and
    # shared on disk where the filesystem shares extents (XFS with reflink, btrfs; not ext4):
    # each slot holds a full copy of the Library's build (lake_dedupe.py). 0 turns it off.
    share_outputs_gib: float = Field(default=32, ge=0, allow_inf_nan=False)


Effort = Literal["low", "medium", "high", "xhigh", "max"]
# The efforts most models of Codex 0.177.3 advertise (each lists its own in model_catalog: the luna
# models stop at `max`, gpt-6.3-astra adds `persistent`; Codex's protocol takes any a model
# advertises). The Dispatcher and the Waker take these on Codex; on Claude
# they take Claude Code's (Effort), chosen by the operator.
CodexEffort = Literal["low", "medium", "high", "xhigh", "max", "ultra"]


class DecisionConfig(StrictModel):
    """The Dispatcher's model, which decides task assignment and recruitment, each decision in a
    new, small conversation without tools. No default; the operator's recorded choice overrides it."""
    model: str | None = Field(default=None, min_length=1, max_length=200)
    effort: CodexEffort | None = None


class RoleModelConfig(StrictModel):
    """The model and effort of a Codex role's new conversations: the reviewers', the Integrator's.
    No default; the operator's recorded choice overrides it."""
    model: str | None = Field(default=None, min_length=1, max_length=200)
    effort: str | None = Field(default=None, min_length=1, max_length=100)


class IntegratorConfig(RoleModelConfig):
    """The Integrator's model and effort (RoleModelConfig), and duplicate_names: whether the final
    validation of a batch checks that no name is declared by two modules of the Library (before
    Lean from the batch's text, after the build from the compiled modules; duplicate_names.py).
    On unless the project turns it off, for example while the Lean service cannot read names.

    rebuild_limit: the final validation of a batch ends before Lean when the batch edits a
    module the Library already has with more than this many modules of the Library behind it
    (the module and all that import it, directly or through others, which the build compiles
    again), unless the Integrator keeps that edit by name (rebuild_cost.py). 0: not checked."""
    duplicate_names: bool = True
    rebuild_limit: int = Field(default=1000, ge=0, le=10_000_000)


RotationMode = Literal["conservative", "aggressive"]
# The context size at which an aggressive worker's conversation is asked to rotate, per backend.
ROTATION_CONTEXT_TOKENS: dict[str, int] = {"codex": 100_000, "claude": 130_000}
ROTATION_CONTEXT_MIN, ROTATION_CONTEXT_MAX = 20_000, 1_000_000


class RotationConfig(StrictModel):
    """When a conversation is replaced by a new one that continues the same task. Conservative
    rotates a conversation idle for idle_minutes; aggressive also rotates one whose context
    exceeds its backend's size: codex_context_tokens or claude_context_tokens, else
    context_tokens (one size for both backends), else ROTATION_CONTEXT_TOKENS.
    The operator's recorded choices override the mode, the idle time and the sizes."""
    mode: RotationMode = "conservative"
    idle_minutes: int = Field(default=40, ge=1, le=24 * 60)
    context_tokens: int | None = Field(default=None, ge=ROTATION_CONTEXT_MIN, le=ROTATION_CONTEXT_MAX)
    codex_context_tokens: int | None = Field(default=None, ge=ROTATION_CONTEXT_MIN, le=ROTATION_CONTEXT_MAX)
    claude_context_tokens: int | None = Field(default=None, ge=ROTATION_CONTEXT_MIN, le=ROTATION_CONTEXT_MAX)

    def context_size(self, backend: str) -> tuple[int, str]:
        """The backend's size and where it comes from: project.toml (`config`) or `default`."""
        own = self.codex_context_tokens if backend == "codex" else self.claude_context_tokens
        configured = own if own is not None else self.context_tokens
        if configured is not None:
            return configured, "config"
        return ROTATION_CONTEXT_TOKENS[backend], "default"


class AssignmentConfig(StrictModel):
    """The backend and rotation mode each new agent gets, by role. A list applies by worker
    number and repeats: Worker 0 takes its first entry, Worker 1 the next. What this leaves
    open follows the operator's backend choice and the project's rotation mode; the operator
    can still change an agent's mode later. Reviewers, the Integrator, the Dispatcher and the
    Waker run on their role's backend, whatever backend workers use: Codex until the operator
    chooses (runtime.set_role_backend), so the plan names no backend for them."""
    worker_backends: list[Backend] = Field(default_factory=list, max_length=64)
    worker_rotation: list[RotationMode] = Field(default_factory=list, max_length=64)
    reviewer_rotation: RotationMode | None = None

    def backend(self, kind: str, number: int | None) -> Backend | None:
        if kind == "ordinary":
            return self.worker_backends[number % len(self.worker_backends)] if (
                self.worker_backends and number is not None) else None
        return None

    def rotation(self, kind: str, number: int | None) -> RotationMode | None:
        if kind == "review":
            return self.reviewer_rotation
        if kind != "ordinary" or not self.worker_rotation or number is None:
            return None
        return self.worker_rotation[number % len(self.worker_rotation)]


class ConcurrencyConfig(StrictModel):
    """How many sessions may run at once on each backend's account; -1 sets no limit, and 0
    starts no worker session. An ordinary worker beyond it waits for a free one. Reviewers and
    the Integrator are admitted anyway, since accepted work waits on them, and count; decision
    helpers do not count.
    While dispatch ramps up, an account's ordinary worker sessions start launch_seconds after
    its previous one, so a large project does not start all at once: until the account first
    fills, or launch_ramp_minutes after the service starts or the run starts or resumes
    (0: until it fills), whichever comes first."""
    codex: int = Field(default=-1, ge=-1, le=1024)
    claude: int = Field(default=-1, ge=-1, le=1024)
    launch_seconds: float = Field(default=0, ge=0, le=3600, allow_inf_nan=False)
    launch_ramp_minutes: float = Field(default=10, ge=0, le=24 * 60, allow_inf_nan=False)


UsageRecordingMode = Literal["live", "turn", "off"]
USAGE_RECORDING_MODES = ("live", "turn", "off")

# How many workers an ordinary task may have (team_mode.py): its first executor alone, or also
# one collaborator that a decision after the first executor's first turn may recruit.
TeamModeName = Literal["single-worker", "two-worker"]
SINGLE_WORKER: TeamModeName = "single-worker"
TWO_WORKER: TeamModeName = "two-worker"
TEAM_MODES = (SINGLE_WORKER, TWO_WORKER)

# Which staged candidates get an independent reviewer (review_scope.py): every one, only those
# that add or change a definition or a statement, or none. A candidate without a reviewer still
# needs its machine validation and the Integrator's batch.
ReviewScopeName = Literal["all", "definitions", "none"]
REVIEW_ALL: ReviewScopeName = "all"
REVIEW_DEFINITIONS: ReviewScopeName = "definitions"
REVIEW_NONE: ReviewScopeName = "none"
REVIEW_SCOPES = (REVIEW_ALL, REVIEW_DEFINITIONS, REVIEW_NONE)


# What a contract's requirements do (hub._requirements_gate). gating: a task is offered, claimed,
# staged from and completed only while each of its requirements holds. advisory: they are hints.
# Every task is offered at once, the tasks whose requirements hold before the others
# (lifecycle._admission_key); what a proof needs is checked where the mathematics needs it, when
# its candidate is built (the target statement and every import must be in the tree it builds on).
RequirementsMode = Literal["gating", "advisory"]
GATING: RequirementsMode = "gating"
ADVISORY: RequirementsMode = "advisory"


class CoordinationConfig(StrictModel):
    """TaskHub's own bookkeeping. bookkeeping_processes: worker processes that capture workspace
    snapshots, verify large native trees and do the per-file work of Library checkouts outside
    TaskHub's interpreter (formal_geyser.offload), so its threads and event loop do not wait
    for them; 0 does that work in TaskHub's threads. The number bounds bookkeeping, not agents.
    usage_recording: how much of the runtimes' token usage is recorded (usage_recording.py): each
    sample as it comes (live), a turn's samples when it ends (turn), or none (off). The
    operator's recorded choice overrides it."""
    bookkeeping_processes: int = Field(default=4, ge=0, le=64)
    usage_recording: UsageRecordingMode = "live"


class WaitConfig(StrictModel):
    """How long a wait for a person's answer (a worker's or the operator's) lasts before its worker
    reconsiders. No default; the operator's recorded choice overrides it."""
    answer_deadline_minutes: int | None = Field(default=None, ge=1, le=30 * 24 * 60)


class WakerConfig(StrictModel):
    """The model and effort of the waker (waker.py), which judges whether a subscribed task's newly
    published results meet a waiting worker's need. Chosen when the project is initialized; the
    operator's recorded choice overrides it. While neither chose one, wake decisions wait."""
    model: str | None = Field(default=None, min_length=1, max_length=200)
    effort: CodexEffort | None = None


class ProjectConfig(StrictModel):
    schema_version: Literal[1] = 1
    name: str = "FormalGeyser"
    domain: str = "general"
    limits: Limits = Field(default_factory=Limits)
    codex: CodexConfig = Field(default_factory=CodexConfig)
    claude: ClaudeConfig = Field(default_factory=ClaudeConfig)
    # The initial choice for fresh workers; the operator's recorded switch overrides it.
    # The assignment plan, where it names a backend, overrides both.
    new_worker_backend: Backend = "codex"
    # Whether an ordinary task keeps its one worker (single-worker) or may recruit one
    # collaborator after its first turn (two-worker); the operator's recorded choice overrides it.
    team_mode: TeamModeName = SINGLE_WORKER
    # Which staged candidates get an independent reviewer: all of them, only those that add or
    # change a definition or a statement, or none; the operator's recorded choice overrides it.
    review_scope: ReviewScopeName = REVIEW_ALL
    # Whether a contract's requirements gate the task or only order its admission (RequirementsMode).
    requirements: RequirementsMode = GATING
    assignment: AssignmentConfig = Field(default_factory=AssignmentConfig)
    concurrency: ConcurrencyConfig = Field(default_factory=ConcurrencyConfig)
    repository: RepositoryConfig = Field(default_factory=RepositoryConfig)
    sync: GitSyncConfig = Field(default_factory=GitSyncConfig)
    environment: dict[str, Any] = Field(default_factory=dict)
    lean_service: LeanServiceConfig = Field(default_factory=LeanServiceConfig)
    coordination: CoordinationConfig = Field(default_factory=CoordinationConfig)
    decisions: DecisionConfig = Field(default_factory=DecisionConfig)
    rotation: RotationConfig = Field(default_factory=RotationConfig)
    waits: WaitConfig = Field(default_factory=WaitConfig)
    waker: WakerConfig = Field(default_factory=WakerConfig)
    reviewers: RoleModelConfig = Field(default_factory=RoleModelConfig)
    integrator: IntegratorConfig = Field(default_factory=IntegratorConfig)

    @field_validator("integrator", mode="before")
    @classmethod
    def integrator_choices(cls, value):
        """The Integrator's model choices given as a RoleModelConfig, as the reviewers' are, keep
        the duplicate-name check at its default."""
        if isinstance(value, RoleModelConfig) and not isinstance(value, IntegratorConfig):
            return IntegratorConfig(**value.model_dump())
        return value

    @model_validator(mode="after")
    def sync_repository(self):
        if self.sync.enabled and not self.repository.enabled:
            raise ValueError("Git synchronization requires the managed repository to be enabled")
        return self

    def backend_config(self, backend: str) -> CodexConfig | ClaudeConfig:
        if backend == "codex":
            return self.codex
        if backend == "claude":
            return self.claude
        raise ValueError(f"Unknown native backend: {backend}")

    def runtime_profile(self, backend: str) -> dict[str, Any]:
        """The identity a native session is bound to: the backend's configuration, which for
        Claude also names the backend."""
        if backend == "claude":
            return {"backend": "claude", **self.claude.model_dump(mode="json")}
        return self.backend_config(backend).model_dump(mode="json")


class Requirement(StrictModel):
    """A dependency on an artifact or on a task revision. It holds once the artifact's newest version
    (or, for a task, an output of the completed task) is accepted, or once the task's completion
    answers the named revision (collaboration.completion_requirement), as it does for a task closed
    on Library declarations or on other tasks' results. The output may be of any kind: the kind is
    the provider's own (lean.definition, lean.statement, lean.proof), never chosen by the one who
    requires it: a requirement names no policy."""
    key: str = Field(min_length=1, max_length=128)
    task_id: str | None = None
    task_revision: int | None = Field(default=None, ge=1)
    artifact_id: str | None = None

    @model_validator(mode="after")
    def one_provider(self):
        if (self.task_id is None) == (self.artifact_id is None):
            raise ValueError("Specify exactly one task or artifact provider")
        if self.task_id and self.task_revision is None:
            raise ValueError("Task providers require an exact revision")
        return self


# A task objective or context that is only a file name, such as "objective.md": the stored
# task.json names its own files so, and a contract copied from one would name no target.
CONTRACT_FILE_NAME = re.compile(r"\s*[\w./-]{1,200}\.(?:md|markdown|txt|json)\s*", re.ASCII)


def file_name_fields(contract: Any) -> list[str]:
    """The objective or context fields of a contract (model or mapping) that are a file name."""
    fields = []
    for field in ("objective", "context"):
        value = contract.get(field) if isinstance(contract, dict) else getattr(contract, field, None)
        if isinstance(value, str) and CONTRACT_FILE_NAME.fullmatch(value):
            fields.append(field)
    return fields


class TaskContract(StrictModel):
    title: str = Field(min_length=1, max_length=300)
    objective: str = Field(min_length=1, max_length=20000)
    domain: str = "general"
    kind: str = "work"
    acceptance_policy: str = "general.peer@1"
    inputs: list[str] = Field(default_factory=list, max_length=200)
    requirements: list[Requirement] = Field(default_factory=list, max_length=128)
    constraints: list[str] = Field(default_factory=list, max_length=100)
    context: str = Field(default="", max_length=40000)
    priority: int = Field(default=1, ge=0, le=3)
    payload: dict[str, Any] = Field(default_factory=dict)


class Subscription(StrictModel):
    """A wait on another existing task: the waker, after each integration that publishes Lean from
    it, judges whether what the task published meets `need`, and then ends the wait."""
    task_id: str = Field(min_length=1, max_length=64)
    need: str = Field(min_length=1, max_length=2000)  # The results awaited, in words.


class Predicate(StrictModel):
    """What ends a pause. A task subscription (W1) is judged by the waker and ends the wait whatever
    `mode` says; the own-submission results (W2: validations, publications,
    completion_declaration_id) and a person's answer (W3: answers from workers, external_response_id
    from the operator) combine by `mode`. A wait for an answer also ends at the project's answer
    deadline."""
    mode: Literal["all", "any"] = "all"
    subscriptions: list[Subscription] = Field(default_factory=list, max_length=20)
    # Staged candidates whose machine validation result, whatever its verdict, is awaited.
    validations: list[str] = Field(default_factory=list, max_length=20)
    # Candidates of the waiter's own task whose outcome is awaited: published by the Integrator,
    # or rejected (in review or machine validation), deferred, withdrawn or superseded.
    publications: list[str] = Field(default_factory=list, max_length=20)
    # Questions this worker sent with talk_send (their message ids), each awaiting its answer.
    answers: list[str] = Field(default_factory=list, max_length=20)
    external_response_id: str | None = Field(default=None, min_length=1)
    completion_declaration_id: str | None = Field(default=None, min_length=1)

    def has_condition(self) -> bool:
        return bool(self.subscriptions or self.validations or self.publications or self.answers
                    or self.external_response_id or self.completion_declaration_id)

    def awaits_answer(self) -> bool:
        return bool(self.answers or self.external_response_id)


class Checkpoint(StrictModel):
    summary: str = Field(min_length=1, max_length=20000)
    next_action: str = Field(min_length=1, max_length=5000)
    input_refs: list[str] = Field(default_factory=list, max_length=200)


class ValidationReport(StrictModel):
    verdict: Literal["accepted", "rejected", "needs_operator", "unavailable"]
    policy: str
    details: dict[str, Any] = Field(default_factory=dict)
    qualifications: list[str] = Field(default_factory=list)


class Command(StrictModel):
    name: str
    key: str = Field(min_length=1, max_length=200)
    payload: dict[str, Any] = Field(default_factory=dict)
