"""Which Lean jobs run now, with how many threads, and which wait or are suspended.

A batch scheduler in the manner of HPC systems such as Slurm: strict priority classes, CPU
and memory packed together, EASY backfilling, and memory-pressure feedback. It is pure: it
reads a snapshot of the jobs and the machine and returns actions; the service carries them
out and measures what the jobs really use.

- Classes, in strict order: the Integrator's jobs, interactive development checks, then
  official validations. Official validations that block a review or a publication go
  first; the others count as blocking once they have waited long enough.
  Within a class it is first come, first served, and a job that was started over keeps
  its place at the head. Blocking validations still run a few at a time ahead of
  interactive checks (`validation_slots`), so a steady interactive load never starves the
  reviews and publications that wait for them.
- Running work is never stopped for a higher class: an Integrator job at the head of the
  queue waits for room like any job, and meanwhile only work that cannot delay it starts.
  It takes at most `integrator_threads` (`[lean_service] integrator_threads`, default 6), and
  other work shares the machine while it runs.
- Jobs share the thread capacity (the logical cores) and the memory: what is
  available now, less a reserve, less the room running jobs are still expected to grow
  by. Each job's need comes from the history of similar jobs. If the job at the head
  cannot start, later jobs may start only when they cannot delay it (EASY backfilling).
- Below the low memory watermark nothing new starts; below the critical watermark the newest job of
  the lowest class is suspended, one per decision. A suspended job keeps its memory, so once nothing
  runs and memory is still below the low watermark, the newest suspended job of the lowest class is
  stopped and queued again, one per decision, past its cooldown.
- Within a class owners take turns, each with at most a few running jobs.
- A development check that a resident session serves is charged one thread and its session's
  memory. One whose worker has a live session goes ahead of the class's other checks, which
  wait at most `warm_wait_seconds` for that; one that needs a new session starts only when the
  session pool has a place for it, and meanwhile holds nobody up.
- A development check that has waited `starving_seconds` goes before workers with a live
  session, and before a validation's place unless the validation has waited longer: of the
  two, the one that has waited longer goes first and so has the head's reservation. A job
  past its size or its expected time is no longer taken at its word: it is expected to grow
  by a quarter of what it holds, and to run half as long again as it has.
- One large job runs at a time (`large_memory`, which the service sets from the memory it may
  hold). Beside it a job takes only as many processes as keep it from being large itself; one
  that is large with a single process waits for the large job to end and meanwhile holds
  nobody up. The Integrator's jobs do not wait.
- A job that is started over is sized at what it held before: each of the processes that run
  had at what one of them held (`held_each`, `held_processes`), and each process it takes
  beyond those at the ordinary size. Stopped for want of memory, it starts over with at most
  half the threads that run had (`narrowed`), down to one.
- A validation that starts while no other job waits takes the idle threads, up to
  `validation_idle_threads`: its build then compiles that many modules at once.
- With `integrator_first` the Integrator has the machine while one of its jobs waits to start, or
  its build waits for permits: no other job starts or resumes meanwhile, so what ends goes to it.
  Development checks may still start while other work holds fewer than
  `integrator_spare_threads`.
- With compile permits (permits.py) a running job has no fixed number of threads: each of its
  Lean processes asks before it runs, and `allowances` says how many threads each job's processes
  may hold now. A job keeps what its running processes hold and always may hold one thread; its
  waiting processes are given threads in the queue's order, up to the job's own threads, before
  any queued job starts. What no queued job could take then goes to validations' builds that
  still wait, up to `validation_idle_threads` (`idle_allowances`), until those processes end.
- A job that builds in a build slot (`slot`) starts only while a slot is free for it
  (`Machine.build_slots`); until then it waits in the queue, in the queue's order, and holds
  nobody up. One that runs and still has to wait for a slot (another process holds it, or the
  check turned out to build in one) holds no thread meanwhile (`lent`) and keeps every other
  place of a running job. Once it has the slot it takes those threads again before anything
  starts or resumes (`regain`), and after `regain_seconds` whatever is free.
- A pinned job (the operator's pin, or the service's for a development check that has waited
  `[lean_service] check_pin_minutes`) goes before every job that is not pinned but the
  Integrator's, the earlier pin first. It does not wait for its owner's turn or for a large job
  to end: it starts as soon as there is a thread and the memory for it, and the build slot or
  the session it needs. Until it has started, no other job starts but the Integrator's, a thread
  and its memory are kept from the builds that run (`kept_threads`, `kept_memory`), and the service
  closes idle sessions for the memory it lacks. What runs is not stopped. The Integrator still
  goes first: its jobs start before a pinned one, and while it has the machine a pinned job
  waits as other work does.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, Mapping

GIB = 2**30
# A running job that holds more than it was sized at is expected to take this share more of what it
# holds.
OUTGROWN = 0.25
# A running job past its expected time is expected to run this share of its elapsed time more.
# Taken as ending at once, it would make the queue's head look about to start, so every smaller job
# could go ahead of it for as long as the long job ran.
OVERDUE = 0.5
Lane = Literal["integrator", "interactive", "official"]
CLASSES: dict[str, int] = {"integrator": 0, "interactive": 1, "official": 2}


@dataclass
class Job:
    id: str
    lane: Lane
    owner: str
    # A Lake build or an Integrator replay pool can use the job's parallel allocation.
    shape: Literal["build", "replay", "single"] = "single"
    threads: int = 1  # The most threads it can use.
    min_threads: int = 1
    memory: int = 2 * GIB  # Estimated peak private memory of one of its Lean processes.
    commit: int = 3 * GIB  # Estimated peak committed memory of one of its Lean processes.
    processes: int = 1  # The most Lean processes it runs at once.
    seconds: float = 60.0  # Estimated running time.
    blocking: bool = False  # An official validation that a review or a publication waits for.
    submitted_at: float = 0.0
    state: Literal["queued", "running", "suspended"] = "queued"
    started_at: float | None = None
    assigned: int = 0  # Threads it holds while running or suspended.
    observed_memory: int = 0  # Private memory it uses now.
    observed_commit: int = 0
    requeues: int = 0
    suspended_at: float | None = None
    suspended_for: str | None = None
    # A development check that a resident session serves; `warm` while its worker has a live
    # one, when it costs seconds and no new session. The service sets `warm` before each plan.
    session: bool = False
    warm: bool = False
    # The private memory each of its Lean processes held when it ran before and was started over:
    # with the service, for memory, or at its time limit. No job on its modules has ended to size
    # it, and it is not taken for small again. Kept for one process, since it may start over with
    # fewer.
    held_each: int = 0
    # How many processes that run could have at once (0: not known, and every process counts at
    # `held_each`). A process it takes beyond them counts at the ordinary size. A build's peak is
    # one or two modules that hold far more than the others, not every process at its largest.
    held_processes: int = 0
    # The most threads it starts with once it was stopped for want of memory: half of what that run
    # had, down to one (0: no such limit). Started over with as many, it would take the memory
    # again, and such jobs would stop one another in turn without one ending.
    narrowed: int = 0
    # With compile permits, which the service sets before each plan: how many of its processes
    # have waited for a permit long enough to count as held up, while it holds fewer threads than
    # it may (at its most, they wait for its own processes, and no other work could help them);
    # and what the processes it runs now are expected to hold together, private and committed,
    # each sized by its own module's history (None: not known one by one, and it is sized by its
    # threads).
    waiting: int = 0
    elastic: tuple[int, int] | None = None
    # The operator's controls (LeanService.pin, pause): when it was put first of all jobs but the
    # Integrator's, the earlier pin before the later, by the operator or by the service's rule for
    # development checks that have waited long; and whether it is kept from starting or resuming.
    pinned: float | None = None
    paused: bool = False
    # It builds in a build slot (lake_build): every check but one that a resident session serves
    # or that builds in its worker's own directory. The service sets it, and again for a check
    # that turns out to build in one. It starts only while a slot is free for it
    # (Machine.build_slots). Started without one, it would only wait for
    # it, holding threads that no other job could have.
    slot: bool = False
    # While its build waits for a build slot it holds no thread: the threads it gave back, which
    # still size it (0: it does not wait). And, once it has the slot, since when it asks for them
    # again: `plan` gives them back (`regain`). The service sets both.
    lent: int = 0
    regains: float | None = None

    def need(self, threads: int) -> tuple[int, int]:
        """Peak private and committed memory with this many threads. A job that ran before is
        sized at least at what it held then: each of the processes that run had at what one of
        them held (`held_each`), each further one at the ordinary size."""
        parallel = max(1, min(threads, self.processes))
        if not self.held_each or not self.held_processes:
            return max(self.memory, self.held_each) * parallel, max(self.commit, self.held_each) * parallel
        before = min(parallel, self.held_processes)
        held = self.held_each * before
        return (max(self.memory * parallel, held + self.memory * (parallel - before)),
                max(self.commit * parallel, held + self.commit * (parallel - before)))

    def most(self) -> int:
        """The most threads its processes may hold: its own, or fewer once it was stopped for
        want of memory with more."""
        return min(self.threads, self.narrowed) if self.narrowed else self.threads

    def size(self) -> tuple[int, int]:
        """What it is expected to hold as it runs now: its processes' own sizes where they are
        known (`elastic`), else its size with the threads it holds, or gave back while its build
        waits for a build slot."""
        return self.elastic if self.elastic is not None else self.need(self.assigned or self.lent)

    def growth(self) -> tuple[int, int]:
        """How much more it is still expected to take: up to its size, or, once it holds more
        than its size, OUTGROWN of what it holds."""
        memory, commit = self.size()
        return (memory - self.observed_memory if self.observed_memory <= memory else int(self.observed_memory * OUTGROWN),
                commit - self.observed_commit if self.observed_commit <= commit else int(self.observed_commit * OUTGROWN))

    def held(self) -> tuple[int, int]:
        """What its end gives back: what it holds and what is kept free for its growth."""
        memory, commit = self.growth()
        return self.observed_memory + memory, self.observed_commit + commit

    def ends(self, now: float) -> float:
        """When it is expected to end; past its expected time, OVERDUE of its elapsed time from now."""
        started = self.started_at if self.started_at is not None else now
        expected = started + self.seconds
        return expected if expected > now else now + (now - started) * OVERDUE


@dataclass(frozen=True)
class Machine:
    threads: int  # Thread capacity: the logical cores.
    memory: int  # Available physical memory, measured now.
    commit: int  # Available committed memory, measured now.
    reserve: int = 4 * GIB  # For the system, the agents' processes and shared .olean pages.
    commit_reserve: int = 8 * GIB
    low_watermark: int = 3 * GIB
    critical_watermark: int = 3 * GIB // 2
    # New resident sessions that may start now (SessionPool.places): by taking a free place or
    # closing an idle session whose worker has no check waiting, and `session_reserved` more by
    # closing one whose worker has. None: no limit.
    session_places: int | None = None
    session_reserved: int = 0
    # Build slots that jobs may still take: `[lean_service] build_slots` less the started jobs
    # that build in one (Job.slot), each of which holds a slot or is on its way to it. None: no
    # limit.
    build_slots: int | None = None


@dataclass(frozen=True)
class Policy:
    per_owner: int = 2  # Running jobs per owner within a class.
    aging_seconds: float = 20 * 60  # A waiting official job then counts as blocking.
    # Official validations that a review or publication waits for (or that aged) may run this
    # many at once ahead of interactive checks, so a steady interactive load never starves them.
    validation_slots: int = 4
    single_threads: int = 2  # The most threads for a job that runs one Lean process.
    # The most threads for an Integrator job: it mostly restores Lake's cached modules, so the rest
    # of the machine stays with other work.
    integrator_threads: int = 6
    # The most threads for an official validation, for the same reason (LeanServiceConfig).
    validation_threads: int = 4
    pressure_cooldown_seconds: float = 30.0  # Before a job suspended for memory resumes.
    # A development check without a live session lets those of workers with one go first for
    # this long, then takes its turn by arrival; from then on its new session may also take the
    # place of one whose worker has a check waiting.
    warm_wait_seconds: float = 300.0
    # A development check that has waited this long goes first, whatever its worker runs beside it.
    # Nothing is held back for it beyond the head's reservation. It does not go before a validation
    # that has waited longer: otherwise a backlog, which always has such a check, would give the
    # head's reservation to the first one too large to start, and validations, which run for
    # minutes, could not start behind it.
    starving_seconds: float = 600.0
    # A job is large when it needs, or holds, more than this. One runs at a time: beside it a job
    # takes only as many processes as keep it under this size, and one that is large with a single
    # process waits for it to end, holding nobody up; the Integrator's jobs do not wait. An
    # Integrator job at its smallest size (six processes) and a validation or a four-module check at
    # the default size (5.4 GiB) are not large. 0: no such rule. The service sets it from the memory
    # it may hold (machine.large_memory).
    large_memory: int = 6 * GIB
    # The most threads a validation's build takes when it starts while no other job waits (0 or less
    # than its own threads: no more than those). A validation is given few threads
    # (`validation_threads`) because most use less than one core; one that has to rebuild thousands
    # of modules then runs for hours beside idle threads. The threads a build does not use go back
    # to the queue after two minutes (the service's _release_idle_threads).
    validation_idle_threads: int = 0
    # The Integrator has the machine while one of its jobs waits to start or its build waits for
    # permits: no other job starts or resumes, and what ends goes to it.
    integrator_first: bool = False
    # Development checks still start then while other work holds fewer threads than this.
    integrator_spare_threads: int = 0
    # The most threads one compile is given under compile permits, where its job has that many to
    # spare (LeanServiceConfig.compile_threads).
    compile_threads: int = 1
    # Classes of which no job starts (the operator's switch): what runs of them goes on.
    paused_lanes: frozenset[str] = frozenset()
    # A job that has its build slot and has waited this long for the threads it gave back takes
    # them whatever is free, as a build takes back the threads it lent (the service's
    # _release_idle_threads): nothing new starts until the count is within the machine again. A
    # slot is one of a few (`build_slots`): held by a job that computes nothing, it is lost to
    # every build that waits for one.
    regain_seconds: float = 30.0


@dataclass(frozen=True)
class Demand:
    """What a running job's processes that run by permit hold and ask for now (permits.py)."""
    used: int = 0  # Threads its running processes were given.
    waiting: int = 0  # Processes that wait for a permit.
    overdue: int = 0  # Of those, the ones that have waited too long to be on their way to one.


@dataclass(frozen=True)
class Action:
    kind: Literal["start", "suspend", "resume", "requeue", "regain"]
    job_id: str
    threads: int = 0
    reason: str = ""


@dataclass
class _Free:
    threads: int
    memory: int
    commit: int

    def fits(self, threads: int, memory: int, commit: int) -> bool:
        return threads <= self.threads and memory <= self.memory and commit <= self.commit

    def take(self, threads: int, memory: int, commit: int) -> None:
        self.threads -= threads
        self.memory -= memory
        self.commit -= commit


def _starving(job: Job, now: float, policy: Policy) -> bool:
    return job.lane == "interactive" and now - job.submitted_at >= policy.starving_seconds


def _large(job: Job, threads: int, policy: Policy) -> bool:
    """Whether it needs with this many threads, or already holds, more than a large job's size."""
    return bool(policy.large_memory) and max(job.need(threads)[0], job.observed_memory) > policy.large_memory


def _placed(job: Job, slots: int | None) -> bool:
    """Whether it may start as far as build slots go: it builds in none, or one is free for it."""
    return not job.slot or slots is None or slots > 0


def _urgent(job: Job, now: float, policy: Policy) -> bool:
    return (job.lane != "official" or job.blocking or job.pinned is not None
            or now - job.submitted_at >= policy.aging_seconds)


def rank(job: Job, now: float, policy: Policy = Policy()) -> tuple:
    """Position in the queue: class, started over, blocking or aged, a live session, arrival.

    A worker sends its next development check soon after its last one answered, and its
    session then elaborates only what changed. First come, first served, that check would wait
    behind every other worker's, and the session would be closed for theirs before it ran. So
    a check with a live session goes ahead of the class's others, which wait at most
    `warm_wait_seconds` for it."""
    if job.pinned is not None and job.lane != "integrator":
        # What is pinned is first after the Integrator's jobs, in the order it was pinned; of
        # those pinned at once, the one that has waited longer.
        return ((CLASSES["integrator"], 2, job.pinned), 0, 0, 0, job.submitted_at, job.id)
    cold = job.lane == "interactive" and not job.warm and now - job.submitted_at < policy.warm_wait_seconds
    # A pinned job of the Integrator is first in its class.
    place = (CLASSES[job.lane], 0 if job.pinned is not None else 1, job.pinned or 0.0)
    return (place, 0 if job.requeues else 1, 0 if _urgent(job, now, policy) else 1,
            1 if cold else 0, job.submitted_at, job.id)


def pinned_waiting(jobs: list[Job], policy: Policy = Policy()) -> list[Job]:
    """The pinned jobs that wait to start and that other work waits for, in the order they go.
    Not one the operator paused, or of a paused class: it does not start, and nothing waits for
    it. Not the Integrator's: its jobs go first as they are."""
    return sorted((job for job in jobs if job.state == "queued" and job.pinned is not None and not job.paused
                   and job.lane != "integrator" and job.lane not in policy.paused_lanes),
                  key=lambda job: (job.pinned, job.submitted_at, job.id))


def kept_threads(jobs: list[Job], policy: Policy = Policy()) -> int:
    """The threads kept for the pinned job that goes next: the fewest it starts with. The builds
    that run are given no thread out of them (`allowances`, `idle_allowances`)."""
    waiting = pinned_waiting(jobs, policy)
    return max(1, waiting[0].min_threads) if waiting else 0


def kept_memory(jobs: list[Job], policy: Policy = Policy()) -> tuple[int, int]:
    """The memory, private and committed, kept for the pinned job that goes next: what it needs
    to start. The compiles that wait for a permit are let into what is spare beyond it."""
    waiting = pinned_waiting(jobs, policy)
    return waiting[0].need(max(1, waiting[0].min_threads)) if waiting else (0, 0)


def plan(jobs: list[Job], machine: Machine, now: float, policy: Policy = Policy()) -> list[Action]:
    """The actions to take now."""
    running = [job for job in jobs if job.state == "running"]
    # A job the operator paused neither resumes nor starts, and neither does a queued one of a
    # paused class; they hold nobody up, so they are left out of every count of what waits.
    suspended = sorted((job for job in jobs if job.state == "suspended" and not job.paused),
                       key=lambda job: rank(job, now, policy))
    queued = [job for job in jobs if job.state == "queued" and not job.paused and job.lane not in policy.paused_lanes]
    growth = [job.growth() for job in running]
    free = _Free(machine.threads - sum(job.assigned for job in running),
                 machine.memory - machine.reserve - sum(item[0] for item in growth),
                 machine.commit - machine.commit_reserve - sum(item[1] for item in growth))

    if running and machine.memory < machine.critical_watermark:
        # Give memory back first: the newest job of the lowest class stops growing and the
        # system may page it out; the shared .olean pages stay resident.
        victim = max(running, key=lambda job: (CLASSES[job.lane], job.started_at or 0.0, job.id))
        return [Action("suspend", victim.id, reason="memory_critical")]
    if machine.memory < machine.low_watermark:
        # One the operator paused holds memory as any suspended job does, and may be the one stopped.
        stoppable = [job for job in jobs if job.state == "suspended" and (
            job.suspended_at is None or now - job.suspended_at >= policy.pressure_cooldown_seconds)]
        if not running and stoppable:
            # Nothing runs to give memory back, and the suspended jobs hold theirs: the newest
            # of the lowest class stops and keeps its place at the head of its class.
            victim = max(stoppable, key=lambda job: (CLASSES[job.lane], job.started_at or 0.0, job.id))
            return [Action("requeue", victim.id, reason="memory_exhausted")]
        return []

    actions: list[Action] = []
    # A job that has its build slot takes back the threads it gave up while it waited for one,
    # before anything starts or resumes: until then the slot is held by a job that computes
    # nothing. Its memory was counted all along (Job.size).
    for job in sorted(running, key=lambda job: rank(job, now, policy)):
        if job.regains is None:
            continue
        if job.lent > free.threads and now - job.regains < policy.regain_seconds:
            return actions  # What running work gives back next is its own.
        actions.append(Action("regain", job.id, job.lent, "slot_taken"))
        free.take(job.lent, 0, 0)
    waiting: list[Job] = []  # Suspended jobs that do not resume now.
    resumed: list[Job] = []  # They run once this plan is carried out: they count for owners and places.
    held = _integrator_waits(running, policy)
    # An Integrator job that waits only for a build slot holds nobody up: no other job could
    # take the slot it waits for before it does.
    turn = held or _integrator_waits(running, policy, [job for job in queued if _placed(job, machine.build_slots)])
    for job in suspended:
        if (job.suspended_for == "memory_critical" and job.suspended_at is not None
                and now - job.suspended_at < policy.pressure_cooldown_seconds):
            waiting.append(job)
            continue
        if turn and job.lane != "integrator":
            # The Integrator has the machine, or a job of its waits to start: what other work gave
            # back is not taken again before it.
            waiting.append(job)
            continue
        memory, commit = job.growth()
        threads = 0 if job.lent else max(job.assigned, 1)  # Its build waits for a build slot: it holds none.
        if free.fits(threads, memory, commit):
            actions.append(Action("resume", job.id, threads, "capacity_recovered"))
            free.take(threads, memory, commit)
            resumed.append(job)
        else:
            waiting.append(job)
    places = None if machine.session_places is None else [machine.session_places, machine.session_reserved]
    if not waiting:
        actions.extend(_admit(queued, running + resumed, free, now, policy, busy=bool(running or actions),
                              places=places, lone=len(queued) == 1, held=held, slots=machine.build_slots))
        return actions
    # Suspended work resumes before anything new of its class or a lower one starts; a higher
    # class goes first, as it would have preempted it.
    bar = min(CLASSES[job.lane] for job in waiting)
    actions.extend(_admit([job for job in queued if CLASSES[job.lane] < bar], running + resumed, free, now, policy,
                          busy=True, places=places, held=held, slots=machine.build_slots))
    if not actions and not running:
        # Nothing runs and none of them fits: the first one past its cooldown runs alone, rather
        # than all work waiting for memory that only finished work gives back.
        alone = next((job for job in waiting if job.suspended_for != "memory_critical"
                      or job.suspended_at is None or now - job.suspended_at >= policy.pressure_cooldown_seconds),
                     None)
        if alone is not None:
            actions.append(Action("resume", alone.id, max(alone.assigned, 1), "runs_alone"))
    return actions


def _integrator_waits(running: list[Job], policy: Policy, queued: list[Job] | None = None) -> bool:
    """Whether the Integrator has the machine (`integrator_first`): a build of its waits for
    permits or, with `queued`, a job of its waits to start that its owner's running ones allow."""
    if not policy.integrator_first:
        return False
    if queued is None:
        return any(job.lane == "integrator" and job.waiting for job in running)
    owners: dict[str, int] = {}
    for job in running:
        if job.lane == "integrator":
            owners[job.owner] = owners.get(job.owner, 0) + 1
    return any(job.lane == "integrator" and owners.get(job.owner, 0) < policy.per_owner for job in queued)


def _threads(job: Job, limit: int, free: _Free) -> int:
    """The most threads, up to `limit`, whose memory fits; 0 if none. `limit` is at most the job's
    own threads, except for a validation that takes the idle ones (_admit)."""
    threads = min(limit, free.threads)
    while threads >= job.min_threads:
        if free.fits(threads, *job.need(threads)):
            return threads
        threads -= 1
    return 0


def _admit(queued: list[Job], running: list[Job], free: _Free, now: float, policy: Policy, *,
           busy: bool, places: list[int] | None = None, lone: bool = False, held: bool = False,
           slots: int | None = None) -> list[Action]:
    """The queued jobs to start. `places`: how many new sessions may start, and how many more
    by closing a session whose worker has a check waiting (Machine.session_places,
    session_reserved). `lone`: the one job in `queued` is all that waits, queued or suspended.
    `held`: the Integrator has the machine, since a build of its waits for permits. `slots`: the
    build slots that jobs may still take (Machine.build_slots)."""
    actions: list[Action] = []
    owners: dict[tuple[int, str], int] = {}
    for job in running:
        key = (CLASSES[job.lane], job.owner)
        owners[key] = owners.get(key, 0) + 1
    remaining = sorted(queued, key=lambda job: rank(job, now, policy))
    reservation: tuple[float, _Free] | None = None  # The head's start time and what is spare then.
    validations = sum(1 for job in running if job.lane == "official")
    # A large job runs, starts in this plan, or has the head's reservation: no other starts.
    large = bool(policy.large_memory) and any(max(job.size()[0], job.observed_memory) > policy.large_memory
                                              for job in running)
    # The threads other work than the Integrator's holds, with what starts in this plan.
    others = sum(job.assigned for job in running if job.lane != "integrator")
    considered: Job | None = None

    def load(job: Job) -> int:
        return owners.get((CLASSES[job.lane], job.owner), 0)

    while remaining:
        if (policy.integrator_first and considered is not None and considered.lane == "integrator"
                and not (actions and actions[-1].job_id == considered.id)):
            held = True  # An Integrator job waits to start: nothing else starts before it.
        # Owners take turns within a class: fewest running first, then queue order. A job that
        # builds in a slot waits while every build slot is taken: started now, it would wait for
        # one with its sources read and its place among the running jobs, behind whatever
        # started before it. Here it keeps the queue's order and holds nobody up: it takes no
        # reservation, no validation's place, and not the Integrator's turn.
        eligible = [job for job in remaining if load(job) < policy.per_owner and _placed(job, slots)]
        # What is pinned goes next, after the Integrator's jobs that can be considered (in the
        # queue's order they come first, then the pinned), whatever its owner runs. One that
        # cannot start now keeps everything behind it waiting.
        head = next((job for job in remaining if job.lane != "integrator"), None)
        pinned = False
        if head is not None and head.pinned is not None and not any(job.lane == "integrator" for job in eligible):
            pinned, eligible = True, [head]
        if not eligible:
            break
        official = [job for job in eligible if job.lane == "official"]
        starving = [job for job in eligible if _starving(job, now, policy)]
        integrator = any(job.lane == "integrator" for job in eligible)
        # A validation's place ahead of interactive checks, in the class's own order: restarted
        # work first.
        validation = (min(official, key=lambda job: (job.pinned is None, load(job), rank(job, now, policy)))
                      if validations < policy.validation_slots and not integrator
                      and any(job.requeues or _urgent(job, now, policy) for job in official) else None)
        # The development check that has waited longest, once it has waited long.
        starved = min(starving, key=lambda job: (job.submitted_at, job.id)) if starving and not integrator else None
        if pinned:
            job = eligible[0]
        elif starved is not None and (validation is None or starved.submitted_at < validation.submitted_at):
            job = starved
        elif validation is not None:
            job = validation  # No check has waited long, or this validation has waited longer.
        else:
            best_class = min(CLASSES[job.lane] for job in eligible)
            # A pinned job goes before its owner's turn comes round.
            job = min((job for job in eligible if CLASSES[job.lane] == best_class),
                      key=lambda job: (job.pinned is None, load(job), rank(job, now, policy)))
        remaining.remove(job)
        considered = job
        if pinned and not _placed(job, slots):
            break  # Every build slot is taken: it waits for one, and everything else for it.
        if held and job.lane != "integrator" and (job.lane != "interactive"
                                                  or others >= policy.integrator_spare_threads):
            # The Integrator has the machine: other work waits for it, but for the development
            # checks that the spare threads still let start. A pinned job waits for it too.
            if pinned:
                break
            continue
        place = None  # Which count of `places` its new session takes from.
        if places is not None and job.session and not job.warm:
            if places[0] > 0:
                place = 0
            elif places[1] > 0 and (pinned or now - job.submitted_at >= policy.warm_wait_seconds):
                place = 1
            elif pinned:
                break  # Every session is in use: it waits for one to end, and everything else for it.
            else:
                # Every session is in use or its worker's next check waits: started now, the
                # check would use a build slot instead, at several times the cost. It waits and
                # holds nobody up.
                continue
        limit = min(job.threads, policy.single_threads) if job.shape == "single" else job.threads
        if lone and job.lane == "official" and job.shape == "build" and policy.validation_idle_threads > limit:
            # Nothing else waits for the idle threads: its build takes them, as many as it has
            # modules to compile at once. What it does not use goes back within minutes.
            limit = min(policy.validation_idle_threads, max(limit, job.processes))
        if job.narrowed:
            limit = min(limit, max(job.narrowed, job.min_threads))  # Stopped for want of memory with more.
        spared = held and job.lane != "integrator"
        if spared:
            limit = min(limit, policy.integrator_spare_threads - others)
        if large and job.lane != "integrator" and not pinned:
            # One large job at a time: beside it this one takes only as many processes as keep it
            # from being large itself. Large with one process, it waits for the large job to end
            # and holds nobody up: it takes no place of the validations' and no reservation.
            while limit >= job.min_threads and _large(job, limit, policy):
                limit -= 1
            if limit < job.min_threads:
                continue
        if job.lane == "official":
            validations += 1  # Started, backfilled or the head: it takes a place either way.
        threads = _threads(job, limit, free)
        if reservation is None:
            if not threads and not busy and not actions:
                threads = max(1, min(job.min_threads, free.threads))  # A job that never fits runs alone.
            if threads:
                actions.append(Action("start", job.id, threads, "fits"))
                free.take(threads, *job.need(threads))
                slots = slots - 1 if slots is not None and job.slot else slots
                owners[(CLASSES[job.lane], job.owner)] = load(job) + 1
                others += threads if job.lane != "integrator" else 0
                large = large or _large(job, threads, policy)
                if places is not None and place is not None:
                    places[place] -= 1
                continue
            if pinned:
                break  # Nothing starts before it, so no place needs keeping for it.
            reservation = _reserve(job, running, free, now)
            # The place kept is a large job's: another large one, started now, would run in it.
            large = large or _large(job, max(job.min_threads, 1), policy)
            continue
        if not threads:
            if pinned:
                break
            continue
        memory, commit = job.need(threads)
        shadow, spare = reservation
        # A check the spare threads let start does not wait for the Integrator's place.
        if spared or now + job.seconds <= shadow or spare.fits(threads, memory, commit):
            actions.append(Action("start", job.id, threads, "backfill"))
            slots = slots - 1 if slots is not None and job.slot else slots
            large = large or _large(job, threads, policy)
            others += threads if job.lane != "integrator" else 0
            free.take(threads, memory, commit)
            if now + job.seconds > shadow:
                spare.take(threads, memory, commit)
            owners[(CLASSES[job.lane], job.owner)] = load(job) + 1
            if places is not None and place is not None:
                places[place] -= 1
        elif pinned:
            break  # It would delay the Integrator's job that waits: it waits, and everything else for it.
    return actions


def _reserve(head: Job, running: list[Job], free: _Free, now: float) -> tuple[float, _Free]:
    """When the head job can start, from the running jobs' expected ends, and what is spare then."""
    threads = max(head.min_threads, 1)
    memory, commit = head.need(threads)
    available = _Free(free.threads, free.memory, free.commit)
    ends = sorted(running, key=lambda job: job.ends(now))
    shadow = now
    for job in ends:
        if available.fits(threads, memory, commit):
            break
        shadow = job.ends(now)
        held_memory, held_commit = job.held()
        available.take(-job.assigned, -held_memory, -held_commit)
    if not available.fits(threads, memory, commit):
        # It runs alone once everything has ended; only work that ends before then may start.
        last = max((job.ends(now) for job in running), default=now)
        return last, _Free(0, 0, 0)
    return shadow, _Free(available.threads - threads, available.memory - memory, available.commit - commit)


def allowances(jobs: list[Job], demand: Mapping[str, Demand], threads: int, now: float,
               policy: Policy = Policy()) -> tuple[dict[str, int], bool, set[str]]:
    """With compile permits: the threads each running job's processes may hold now; whether the
    Integrator has the machine (`integrator_first`, and a build of its has waited for permits that
    more threads would give it); and then the development checks that still go on.

    A job keeps what its running processes hold, and always may hold one thread: a process that
    runs is never stopped for another job, and every job goes on. One whose build waits for a
    build slot runs nothing and may hold none (`lent`); the thread it asks for again once it has
    the slot is kept from the others' waiting processes, for `plan` to give it back (`regain`),
    though not from the Integrator while it has the machine. Its processes that wait are
    given threads in the queue's order, `compile_threads` each while there are that many, up to the
    job's own threads; what is then left is what `plan` starts queued jobs with. While the
    Integrator has the machine, nothing else is given a thread: its builds take all that other
    work's running processes do not hold, and get the rest as those end. The exception is
    `integrator_spare_threads`: while other work holds fewer threads than that, the Integrator's
    builds leave the difference, the development checks that run take of it in the queue's order,
    and `plan` starts further ones with what they leave. Builds that hold more than that leaves
    them may hold less than they do: nothing of theirs is stopped, and the spare threads come free
    as their compiles end.

    A build at the most threads it may hold does not have the machine, however many of its
    compiles wait: they wait for its own compiles to end. Were other work held back for them,
    nothing else would start while the threads beyond the Integrator's stood idle."""
    running = sorted((job for job in jobs if job.state == "running"), key=lambda job: rank(job, now, policy))
    none = Demand()
    used = {job.id: demand.get(job.id, none).used for job in running}
    allowed = {job.id: max(0 if job.lent else 1, used[job.id]) for job in running}
    # For the pinned job that goes next: no build is given them, unless the Integrator has the machine.
    kept = kept_threads(jobs, policy)

    def give(job: Job, free: int) -> int:
        """Give its waiting processes threads out of `free`; what is left of it."""
        asked = used[job.id] + demand.get(job.id, none).waiting * max(1, policy.compile_threads)
        take = max(0, min(min(job.most(), asked) - allowed[job.id], free))
        allowed[job.id] += take
        return free - take

    integrators = [job for job in running if job.lane == "integrator"]
    if policy.integrator_first and any(demand.get(job.id, none).overdue and used[job.id] < job.most()
                                       for job in integrators):
        others = sum(used[job.id] for job in running if job.lane != "integrator")
        spare = max(0, policy.integrator_spare_threads - others)
        limit = threads - others - spare  # What the Integrator's builds may hold together.
        for job in integrators:
            if spare:
                allowed[job.id] = max(0 if job.lent else 1, min(allowed[job.id], limit))
            limit -= allowed[job.id]
        free = max(0, limit)
        for job in integrators:
            free = give(job, free)
        spared: set[str] = set()
        for job in running:
            if job.lane != "interactive":
                continue
            first = allowed[job.id] - used[job.id]  # The one thread a job with nothing running may hold.
            if first > spare:
                continue
            spare = give(job, spare - first)
            # Within the spare threads it goes on: a process of its that ends is followed by its
            # next. Once other work holds more than them, it is not.
            if others <= policy.integrator_spare_threads:
                spared.add(job.id)
        return allowed, True, spared
    free = threads - sum(allowed.values()) - sum(job.lent for job in running if job.regains is not None) - kept
    for job in running:
        free = give(job, free)
    return allowed, False, set()


def idle_allowances(jobs: list[Job], demand: Mapping[str, Demand], allowed: Mapping[str, int], threads: int,
                    now: float, policy: Policy = Policy()) -> dict[str, int]:
    """With compile permits, once `plan` has started what it could: the threads no queued job
    took go to the validations whose builds still have processes waiting, in the queue's order,
    one for each such process and up to `validation_idle_threads` for a job. `allowed`
    (allowances) with those added. A job holds them until the processes they went to end; the
    next decision starts queued jobs first again."""
    running = sorted((job for job in jobs if job.state == "running"), key=lambda job: rank(job, now, policy))
    # One whose build waits for a build slot holds none, whatever the decision gave it before, and
    # what it asks for again once it has the slot is no idle thread.
    result = {job.id: 0 if job.lent else allowed.get(job.id, max(1, job.assigned)) for job in running}
    free = (threads - sum(result.values()) - sum(job.lent for job in running if job.regains is not None)
            - kept_threads(jobs, policy))
    none = Demand()
    for job in running:
        if free <= 0:
            break
        if job.lane != "official" or job.id not in allowed:
            continue
        most = max(job.threads, policy.validation_idle_threads)
        if job.narrowed:
            most = min(most, job.narrowed)
        asked = demand.get(job.id, none)
        take = max(0, min(min(most, asked.used + asked.waiting) - result[job.id], free))
        result[job.id] += take
        free -= take
    return result


def spare_memory(jobs: list[Job], machine: Machine) -> tuple[int, int]:
    """Memory and committed memory that nothing running is still expected to take, as `plan`
    counts it: what processes that wait for a permit may be let into. Nothing below the low
    watermark, where nothing new starts."""
    if machine.memory < machine.low_watermark:
        return 0, 0
    growth = [job.growth() for job in jobs if job.state == "running"]
    return (machine.memory - machine.reserve - sum(item[0] for item in growth),
            machine.commit - machine.commit_reserve - sum(item[1] for item in growth))
