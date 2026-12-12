"""The Lean service's scheduling policy, on synthetic jobs and machines."""
from __future__ import annotations

from formal_geyser.lean_service.scheduler import (
    GIB,
    Action,
    Demand,
    Job,
    Machine,
    Policy,
    allowances,
    idle_allowances,
    kept_memory,
    kept_threads,
    pinned_waiting,
    plan,
    rank,
    spare_memory,
)

NOW = 10_000.0


def machine(threads=16, memory=24 * GIB, commit=100 * GIB, **kwargs):
    return Machine(threads=threads, memory=memory, commit=commit, **kwargs)


def job(id, lane="official", owner="w1", **kwargs):
    kwargs.setdefault("submitted_at", NOW - 1)
    kwargs.setdefault("memory", GIB // 2)
    kwargs.setdefault("commit", GIB)
    return Job(id=id, lane=lane, owner=owner, **kwargs)


def running(id, lane="official", owner="w1", threads=1, **kwargs):
    kwargs.setdefault("started_at", NOW - 10)
    return job(id, lane, owner, state="running", assigned=threads, threads=threads, **kwargs)


def starts(actions):
    return [(action.job_id, action.threads) for action in actions if action.kind == "start"]


def test_classes_are_strict_and_blocking_validations_go_first():
    jobs = [job("plain"), job("blocking", blocking=True, submitted_at=NOW - 0.5),
            job("check", lane="interactive", submitted_at=NOW)]
    strict = Policy(per_owner=9, validation_slots=0)
    assert [action.job_id for action in plan(jobs, machine(threads=2), NOW, strict)] == ["check", "blocking"]
    order = sorted(jobs, key=lambda item: rank(item, NOW))
    assert [item.id for item in order] == ["check", "blocking", "plain"]


def test_blocking_validations_keep_a_few_places_under_a_steady_interactive_load():
    checks = [job(f"check{n}", lane="interactive", owner=f"w{n}", submitted_at=NOW - 10 + n) for n in range(8)]
    validations = [job(f"review{n}", blocking=True, owner=f"a{n}", submitted_at=NOW - 30 + n) for n in range(3)]
    plain = job("plain", owner="b")
    started = [job_id for job_id, _ in starts(plan([*checks, *validations, plain], machine(threads=6), NOW,
                                                   Policy(per_owner=9, validation_slots=2)))]
    # Two validations a review waits for, then interactive checks; the third validation and the
    # one nobody waits for yet stay queued.
    assert started[:2] == ["review0", "review1"] and started[2:] == ["check0", "check1", "check2", "check3"]
    # A validation already running uses one of the places.
    busy = [running("review0", owner="a0"), *checks, *validations[1:], plain]
    assert [job_id for job_id, _ in starts(plan(busy, machine(threads=6), NOW, Policy(per_owner=9)))][:1] == ["review1"]


def test_waiting_official_work_ages_into_blocking_and_arrival_order_holds():
    old = job("old", submitted_at=NOW - 3600)
    blocking = job("blocking", blocking=True, submitted_at=NOW - 60)
    assert [item.id for item in sorted([blocking, old], key=lambda item: rank(item, NOW))] == ["old", "blocking"]
    young = job("young", submitted_at=NOW - 60)
    assert [item.id for item in sorted([young, blocking], key=lambda item: rank(item, NOW))] == ["blocking", "young"]


def test_an_integrator_job_goes_first_but_running_work_is_never_stopped_for_it():
    batch = job("batch", lane="integrator", owner="integrator", shape="build", threads=16, min_threads=4, processes=16)
    work = [running("build", shape="build", threads=6, processes=6), running("single", lane="interactive")]
    # Nine threads are free: it starts there, and nothing running is suspended or started over.
    actions = plan([*work, batch, job("waiting", lane="interactive")], machine(), NOW)
    assert [(action.kind, action.job_id, action.threads) for action in actions] == [("start", "batch", 9)]
    # One that needs the whole machine waits for the running build to end, still stopping
    # nothing; meanwhile only work that ends before then starts.
    whole = job("whole", lane="integrator", owner="integrator", shape="build", threads=16, min_threads=16,
                processes=16)
    busy = [running("long", threads=13, seconds=600), whole, job("short", lane="interactive", seconds=30),
            job("later", lane="interactive", owner="w2", seconds=900)]
    assert starts(plan(busy, machine(), NOW)) == [("short", 1)]


def test_the_integrator_gets_as_many_threads_as_memory_permits():
    batch = job("batch", lane="integrator", owner="integrator", shape="build", threads=16, processes=16,
                memory=2 * GIB)
    [start] = plan([batch], machine(memory=14 * GIB), NOW)  # 10 GiB after the 4 GiB reserve.
    assert start.threads == 5
    [start] = plan([batch], machine(memory=3 * GIB), NOW)  # Alone it runs even when nothing fits.
    assert start.threads == 1


def test_validation_places_never_go_ahead_of_an_integrator_job():
    batch = job("batch", lane="integrator", owner="integrator", shape="build", threads=4, min_threads=2, processes=4)
    review = job("review", blocking=True, owner="a")
    # Two threads are free: the Integrator's job takes them, not the validation a review waits for.
    assert starts(plan([running("busy", lane="interactive", threads=2), batch, review], machine(threads=4), NOW)) == [
        ("batch", 2)]


def test_other_work_shares_the_machine_with_a_running_integrator_job():
    batch = running("batch", lane="integrator", owner="integrator", threads=8)
    waiting = [job(f"new{i}", owner=f"w{i}", lane="interactive") for i in range(3)]
    assert len(starts(plan([batch, *waiting], machine(), NOW))) == 3


def test_new_work_waits_while_suspended_work_cannot_resume():
    paused = job("paused", state="suspended", assigned=12, threads=12)
    busy = running("busy", lane="interactive", threads=8)
    assert plan([paused, busy, job("new")], machine(), NOW) == []


def test_a_suspended_job_that_does_not_fit_resumes_alone_once_nothing_runs():
    # 4 GiB still to grow, and 7 GiB available is 3 GiB after the reserve: it does not fit.
    paused = job("paused", state="suspended", assigned=1, memory=4 * GIB)
    [action] = plan([paused, job("new", owner="w2")], machine(memory=7 * GIB), NOW)
    assert (action.kind, action.job_id, action.reason) == ("resume", "paused", "runs_alone")
    # A higher class goes first, as it would have preempted the suspended job.
    check = job("check", lane="interactive", owner="w2")
    assert starts(plan([paused, check, job("new", owner="w3")], machine(memory=7 * GIB), NOW)) == [("check", 1)]
    check.state, check.assigned = "running", 1
    assert plan([paused, check, job("new", owner="w3")], machine(memory=7 * GIB), NOW) == []


def test_a_restarted_build_keeps_its_place_at_the_head_of_its_class():
    first = job("first", submitted_at=NOW - 100, blocking=True)
    again = job("again", submitted_at=NOW - 1, requeues=1)
    assert starts(plan([first, again], machine(threads=1), NOW)) == [("again", 1)]


def test_memory_pressure_suspends_the_newest_lowest_class_job_and_admits_nothing():
    jobs = [running("old", started_at=NOW - 100), running("new", started_at=NOW - 5),
            running("check", lane="interactive", started_at=NOW - 1), job("waiting", lane="interactive")]
    [action] = plan(jobs, machine(memory=GIB), NOW)
    assert (action.kind, action.job_id, action.reason) == ("suspend", "new", "memory_critical")
    assert plan(jobs, machine(memory=2 * GIB + GIB // 2), NOW) == []  # Below the low watermark.


def test_suspended_jobs_holding_the_memory_are_stopped_once_nothing_runs():
    def paused(id, lane="official", started=NOW - 50, since=NOW - 60):
        return job(id, lane, state="suspended", assigned=1, started_at=started, suspended_at=since,
                   suspended_for="memory_critical")
    jobs = [paused("old", started=NOW - 100), paused("new"), paused("check", "interactive", NOW - 10), job("waiting")]
    # Below the low watermark nothing that runs could give memory back: the newest of the lowest
    # class stops and is queued again, one per decision.
    [action] = plan(jobs, machine(memory=2 * GIB), NOW)
    assert (action.kind, action.job_id, action.reason) == ("requeue", "new", "memory_exhausted")
    # Not within its cooldown, nor while something still runs, nor above the low watermark.
    assert plan([paused("old", since=NOW - 5), job("waiting")], machine(memory=2 * GIB), NOW) == []
    assert plan([*jobs, running("busy")], machine(memory=2 * GIB), NOW) == []
    assert all(action.kind != "requeue" for action in plan(jobs, machine(memory=8 * GIB), NOW))


def test_a_job_suspended_for_memory_waits_for_its_cooldown():
    paused = job("paused", state="suspended", assigned=1, suspended_at=NOW - 5, suspended_for="memory_critical")
    assert plan([paused, job("new", owner="w2")], machine(), NOW) == []
    paused.suspended_at = NOW - 60
    assert [action.kind for action in plan([paused, job("new", owner="w2")], machine(), NOW)] == ["resume", "start"]


def test_owners_take_turns_within_a_class_with_a_cap_each():
    jobs = [job(f"a{i}", owner="a", lane="interactive", submitted_at=NOW - 10 + i) for i in range(4)]
    jobs.append(job("b0", owner="b", lane="interactive", submitted_at=NOW))
    assert [name for name, _ in starts(plan(jobs, machine(), NOW, Policy(per_owner=2)))] == ["a0", "b0", "a1"]
    assert [name for name, _ in starts(plan(jobs, machine(threads=2), NOW, Policy(per_owner=2)))] == ["a0", "b0"]


def test_a_job_resuming_in_the_same_plan_counts_for_its_owner_and_the_validation_places():
    paused = job("paused", owner="a", state="suspended", assigned=1)
    queued = [job(f"a{i}", owner="a", submitted_at=NOW - 10 + i) for i in range(2)]
    actions = plan([paused, *queued], machine(), NOW, Policy(per_owner=2))
    assert [(action.kind, action.job_id) for action in actions] == [("resume", "paused"), ("start", "a0")]
    # Nor do validations go ahead of interactive checks past their places with it.
    blocking = [job(f"v{i}", owner=f"v{i}", blocking=True) for i in range(2)]
    check = job("check", lane="interactive", owner="c")
    actions = plan([paused, *blocking, check], machine(threads=3), NOW, Policy(per_owner=9, validation_slots=2))
    assert [(action.kind, action.job_id) for action in actions] == [("resume", "paused"), ("start", "v0"),
                                                                   ("start", "check")]


def test_builds_get_many_threads_single_checks_few_and_memory_limits_parallel_processes():
    build = job("build", shape="build", threads=12, processes=12, memory=GIB)
    single = job("single", owner="w2", threads=8, memory=GIB)
    actions = plan([build, single], machine(memory=14 * GIB), NOW)  # 10 GiB to pack.
    assert starts(actions) == [("build", 10)]  # Memory for ten processes; the check then waits.
    assert starts(plan([single], machine(), NOW)) == [("single", 2)]


def test_running_jobs_keep_room_for_their_expected_growth():
    growing = running("growing", memory=6 * GIB, observed_memory=GIB)
    newcomer = job("newcomer", owner="w2", memory=6 * GIB)
    assert starts(plan([growing, newcomer], machine(memory=14 * GIB), NOW)) == []  # 10 GiB less 5 of growth < 6.
    growing.observed_memory = 6 * GIB
    assert starts(plan([growing, newcomer], machine(memory=14 * GIB), NOW)) == [("newcomer", 1)]


def test_committed_memory_is_packed_too():
    heavy = job("heavy", commit=40 * GIB)
    assert starts(plan([heavy], machine(commit=60 * GIB), NOW)) == [("heavy", 1)]
    assert starts(plan([running("other", owner="w2"), heavy], machine(commit=40 * GIB), NOW)) == []


def test_easy_backfill_starts_only_work_that_cannot_delay_the_head():
    # Twelve of sixteen threads are busy for another 100 s; the head needs all sixteen.
    busy = running("busy", lane="interactive", owner="w0", threads=12, seconds=110)
    head = job("head", shape="build", threads=16, min_threads=16, processes=16, submitted_at=NOW - 50)
    short = job("short", owner="w2", seconds=30, submitted_at=NOW - 40)
    long = job("long", owner="w3", seconds=500, submitted_at=NOW - 30)
    actions = plan([busy, head, short, long], machine(), NOW, Policy(per_owner=9))
    assert starts(actions) == [("short", 1)]
    # With threads to spare when the head starts, long work may use them.
    head.min_threads = head.threads = head.processes = 12
    assert starts(plan([busy, head, short, long], machine(), NOW, Policy(per_owner=9))) == [("short", 1), ("long", 1)]


def test_a_job_that_never_fits_runs_alone_and_meanwhile_only_shorter_work_starts():
    huge = job("huge", memory=40 * GIB)
    assert starts(plan([huge], machine(), NOW)) == [("huge", 1)]
    busy = running("busy", owner="w0", seconds=100)
    short, long = job("short", owner="w2", seconds=20), job("long", owner="w3", seconds=900)
    huge.submitted_at = NOW - 100
    assert starts(plan([busy, huge, short, long], machine(), NOW, Policy(per_owner=9))) == [("short", 1)]


def session_check(id, owner, **kwargs):
    return job(id, lane="interactive", owner=owner, session=True, **kwargs)


def test_a_check_with_a_live_session_goes_first_within_a_bound():
    policy = Policy(per_owner=9, warm_wait_seconds=300)
    cold = session_check("cold", "w1", submitted_at=NOW - 100)
    build = job("build", lane="interactive", owner="w2", submitted_at=NOW - 90)
    warm = session_check("warm", "w3", warm=True, submitted_at=NOW - 5)
    late = session_check("late", "w4", submitted_at=NOW - 400)  # It has waited its bound: by arrival again.
    integrator = job("integrator", lane="integrator", owner="i", submitted_at=NOW)
    restarted = session_check("restarted", "w5", requeues=1, submitted_at=NOW - 1)
    order = sorted([cold, build, warm, late, integrator, restarted], key=lambda item: rank(item, NOW, policy))
    assert [item.id for item in order] == ["integrator", "restarted", "late", "warm", "cold", "build"]
    # An official validation is not held back for having no session.
    assert rank(job("v", submitted_at=NOW - 5), NOW, policy)[3] == 0
    assert starts(plan([cold, build, warm], machine(threads=1), NOW, policy)) == [("warm", 1)]


def test_a_new_session_starts_only_where_the_pool_has_a_place():
    policy = Policy(per_owner=9, warm_wait_seconds=300)
    checks = [session_check("first", "w1", submitted_at=NOW - 50), session_check("second", "w2", submitted_at=NOW - 40),
              job("build", lane="interactive", owner="w3", submitted_at=NOW - 30),
              session_check("warm", "w4", warm=True, submitted_at=NOW - 20)]
    # No limit on sessions: everything starts.
    assert len(starts(plan(checks, machine(), NOW, policy))) == 4
    # One place: the first new session takes it; the second waits and holds nobody up.
    one = starts(plan(checks, machine(session_places=1, session_reserved=1), NOW, policy))
    assert [name for name, _ in one] == ["warm", "first", "build"]
    none = starts(plan(checks, machine(session_places=0, session_reserved=2), NOW, policy))
    assert [name for name, _ in none] == ["warm", "build"]
    # Past its bound a check may take the place of a session whose worker has one waiting, once each.
    late = [session_check("late1", "w5", submitted_at=NOW - 400), session_check("late2", "w6", submitted_at=NOW - 390)]
    taken = starts(plan(late + checks, machine(session_places=0, session_reserved=1), NOW, policy))
    assert [name for name, _ in taken] == ["late1", "warm", "build"]
    # A place is taken only by a check that starts: one that does not fit leaves it to the next.
    large = session_check("large", "w7", memory=200 * GIB, submitted_at=NOW - 60)
    slow = session_check("slow", "w1", submitted_at=NOW - 50)  # It would outlast the wait for the head's memory.
    small = session_check("small", "w8", seconds=1.0, submitted_at=NOW - 10)
    running_job = running("r", lane="interactive", owner="w9", seconds=30.0)
    backfilled = starts(plan([running_job, large, slow, small], machine(session_places=1), NOW, policy))
    assert backfilled == [("small", 1)]


def test_a_job_past_its_size_or_its_time_is_not_taken_at_its_word():
    grown = running("grown", memory=2 * GIB, commit=3 * GIB, observed_memory=8 * GIB, observed_commit=12 * GIB,
                    seconds=250.0, started_at=NOW - 1800)
    # A quarter of what it holds is kept free for it, and it is expected to run half as long again.
    assert grown.growth() == (2 * GIB, 3 * GIB) and grown.held() == (10 * GIB, 15 * GIB)
    assert grown.ends(NOW) == NOW + 900
    within = running("within", memory=2 * GIB, commit=3 * GIB, observed_memory=GIB, observed_commit=GIB,
                     seconds=60.0, started_at=NOW - 10)
    assert within.growth() == (GIB, 2 * GIB) and within.held() == (2 * GIB, 3 * GIB) and within.ends(NOW) == NOW + 50
    # What the grown job may still take is not given to a new one: 20 available - 4 reserve - 2 = 14 GiB.
    # (The memory alone: by the rule for large jobs the second would wait for the first to end.)
    policy = Policy(per_owner=9, large_memory=0)
    room = machine(memory=20 * GIB, reserve=4 * GIB, commit_reserve=0)
    fits = job("fits", lane="interactive", owner="a", memory=14 * GIB, commit=GIB)
    over = job("over", lane="interactive", owner="b", memory=15 * GIB, commit=GIB)
    assert starts(plan([grown, fits], room, NOW, policy)) == [("fits", 1)]
    assert starts(plan([grown, over], room, NOW, policy)) == []


def test_smaller_jobs_do_not_overtake_the_head_on_memory_a_long_job_still_holds():
    policy = Policy(per_owner=9, validation_slots=0)
    # A validation far past its expected time holds 9 GiB; two checks end in half a minute.
    long_job = running("long", owner="v", threads=2, memory=2 * GIB, commit=2 * GIB, observed_memory=9 * GIB,
                       observed_commit=9 * GIB, seconds=250.0, started_at=NOW - 1800)
    ending = [running(f"ending{n}", lane="interactive", owner=f"e{n}", memory=2 * GIB, commit=2 * GIB,
                      observed_memory=2 * GIB, observed_commit=2 * GIB, seconds=60.0, started_at=NOW - 30)
              for n in range(2)]
    head = job("head", lane="interactive", owner="h", memory=4 * GIB, commit=4 * GIB, submitted_at=NOW - 100)
    small = [job(f"small{n}", lane="interactive", owner=f"s{n}", memory=GIB, commit=GIB, seconds=600.0,
                 submitted_at=NOW - 50 + n) for n in range(3)]
    # Free now: 9.25 available - 4 reserve - 2.25 for the long job's growth = 3 GiB; the head needs 4.
    room = machine(memory=37 * GIB // 4, commit=100 * GIB, reserve=4 * GIB, commit_reserve=0)
    started = starts(plan([long_job, *ending, head, *small], room, NOW, policy))
    # The head starts when the first check ends (5 GiB free then, 1 to spare): one small job fits
    # beside it. Taken as ending at once, the long job's 9 GiB let all three go ahead.
    assert started == [("small0", 1)]


def test_a_check_that_has_waited_long_goes_first_with_the_heads_reservation():
    policy = Policy(per_owner=9, validation_slots=4, starving_seconds=600)
    ending = [running(f"ending{n}", lane="interactive", owner=f"e{n}", memory=2 * GIB, commit=2 * GIB,
                      observed_memory=2 * GIB, observed_commit=2 * GIB, seconds=60.0, started_at=NOW - 30)
              for n in range(2)]
    old = job("old", lane="interactive", owner="o", memory=4 * GIB, commit=4 * GIB, submitted_at=NOW - 700)
    validation = job("validation", owner="v", blocking=True, memory=GIB, commit=GIB, submitted_at=NOW - 60)
    fresh = job("fresh", lane="interactive", owner="f", memory=GIB, commit=GIB, submitted_at=NOW - 5)
    warm = job("warm", lane="interactive", owner="w", session=True, warm=True, memory=GIB, commit=GIB,
               submitted_at=NOW - 5)
    queue = [validation, fresh, warm, old]
    tight = machine(memory=7 * GIB, commit=100 * GIB, reserve=4 * GIB, commit_reserve=0)  # 3 GiB free.
    # It needs 4 GiB and has 3: it is the head, and starts when a check ends in 30 s (5 GiB free
    # then, 1 to spare). One job of 1 GiB fits beside it; the next would delay it and waits.
    assert [name for name, _ in starts(plan([*ending, *queue], tight, NOW, policy))] == ["validation"]
    # With room it starts first, before the validation's place and the worker with a live session.
    roomy = machine(memory=10 * GIB, commit=100 * GIB, reserve=4 * GIB, commit_reserve=0)
    assert [name for name, _ in starts(plan([*ending, *queue], roomy, NOW, policy))] == ["old", "validation", "warm"]
    # Before it has waited that long the validation's place still goes first. It is then the head
    # of its class by arrival, with the usual reservation: the checks after it would delay it.
    young = job("old", lane="interactive", owner="o", memory=4 * GIB, commit=4 * GIB, submitted_at=NOW - 500)
    assert [name for name, _ in starts(plan([*ending, validation, fresh, warm, young], tight, NOW, policy))] == [
        "validation"]
    # The Integrator's job still goes before it.
    integration = job("integration", lane="integrator", owner="i", memory=GIB, commit=GIB, submitted_at=NOW)
    assert [name for name, _ in starts(plan([*ending, *queue, integration], roomy, NOW, policy))][:2] == [
        "integration", "old"]
    # Its worker already runs as many as a worker may: it is not next.
    limited = Policy(per_owner=1, validation_slots=4, starving_seconds=600)
    own = running("own", lane="interactive", owner="o", memory=GIB, commit=GIB, observed_memory=GIB,
                  observed_commit=GIB, seconds=60.0, started_at=NOW - 30)
    assert [name for name, _ in starts(plan([own, *queue], tight, NOW, limited))] == ["validation", "warm", "fresh"]


def test_a_check_waiting_for_a_long_jobs_memory_stays_first_and_holds_nobody():
    policy = Policy(per_owner=9, validation_slots=4, starving_seconds=600)
    long_job = running("long", owner="v", threads=2, memory=2 * GIB, commit=2 * GIB, observed_memory=8 * GIB,
                       observed_commit=8 * GIB, seconds=250.0, started_at=NOW - 1800)
    old = job("old", lane="interactive", owner="o", memory=6 * GIB, commit=6 * GIB, submitted_at=NOW - 700)
    fresh = job("fresh", lane="interactive", owner="f", memory=GIB, commit=GIB, seconds=60.0, submitted_at=NOW - 5)
    # 2 GiB free; the old check needs 6, which only the long job's end gives, 15 minutes from now.
    room = machine(memory=8 * GIB, commit=100 * GIB, reserve=4 * GIB, commit_reserve=0)
    assert starts(plan([long_job, old, fresh], room, NOW, policy)) == [("fresh", 1)]


def test_a_validation_that_has_waited_longer_goes_before_a_check_that_has_waited_long():
    policy = Policy(per_owner=9, validation_slots=2, starving_seconds=600)
    checks = [job(f"check{n}", lane="interactive", owner=f"c{n}", memory=GIB, commit=GIB, seconds=30.0,
                  submitted_at=NOW - 700 - n) for n in range(3)]
    waited = [job(f"waited{n}", owner=f"v{n}", blocking=True, memory=GIB, commit=GIB, seconds=900.0,
                  submitted_at=NOW - 9000 + n) for n in range(3)]
    newer = job("newer", owner="n", blocking=True, memory=GIB, commit=GIB, seconds=900.0, submitted_at=NOW - 650)
    roomy = machine(threads=5, memory=30 * GIB, commit=100 * GIB, reserve=4 * GIB, commit_reserve=0)
    # The validations' two places go to the two that have waited longest; then the checks that
    # have waited long, the longest first. The other validations wait for a place.
    assert [name for name, _ in starts(plan([*checks, *waited, newer], roomy, NOW, policy))] == [
        "waited0", "waited1", "check2", "check1", "check0"]
    # A validation that has waited less than the check does not go before it.
    assert [name for name, _ in starts(plan([*checks, newer], machine(threads=2, memory=30 * GIB), NOW, policy))] == [
        "check2", "check1"]
    # A large check that cannot start yet has the head's reservation: it starts in 30 s, when a
    # check ends, with nothing to spare. Validations of 2 GiB that run for minutes would delay it,
    # though 5 GiB is free now; those that have waited longer than it start before it.
    large = job("large", lane="interactive", owner="l", memory=11 * GIB, commit=11 * GIB, seconds=1200.0,
                submitted_at=NOW - 2200)
    ending = running("ending", lane="interactive", owner="e", memory=6 * GIB, commit=6 * GIB,
                     observed_memory=6 * GIB, observed_commit=6 * GIB, seconds=60.0, started_at=NOW - 30)
    tight = machine(memory=9 * GIB, commit=100 * GIB, reserve=4 * GIB, commit_reserve=0)  # 5 GiB free.
    heavy = [job(f"heavy{n}", owner=f"v{n}", blocking=True, memory=2 * GIB, commit=2 * GIB, seconds=900.0,
                 submitted_at=NOW - 9000 + n) for n in range(2)]
    assert [name for name, _ in starts(plan([ending, large, *heavy], tight, NOW, policy))] == ["heavy0", "heavy1"]
    # Those that have waited less than the large check still wait behind its reservation.
    late = [job(f"late{n}", owner=f"v{n}", blocking=True, memory=2 * GIB, commit=2 * GIB, seconds=900.0,
                submitted_at=NOW - 2000 + n) for n in range(2)]
    assert starts(plan([ending, large, *late], tight, NOW, policy)) == []


def test_one_large_job_runs_at_a_time_and_the_one_that_waits_holds_nobody_up():
    policy = Policy(per_owner=9, validation_slots=4, starving_seconds=600)
    rebuild = job("rebuild", owner="v", blocking=True, memory=11 * GIB, commit=11 * GIB, seconds=2400.0,
                  submitted_at=NOW - 11000)
    session = job("session", lane="interactive", owner="s", session=True, memory=9 * GIB, commit=9 * GIB,
                  seconds=900.0, submitted_at=NOW - 4000)
    checks = [job(f"check{n}", lane="interactive", owner=f"c{n}", memory=GIB, commit=GIB, seconds=30.0,
                  submitted_at=NOW - 60 + n) for n in range(4)]
    room = machine(memory=30 * GIB, commit=100 * GIB, reserve=8 * GIB, commit_reserve=0)  # 22 GiB free.
    # Both would fit, and nothing else beside them. The one that has waited longer starts; the
    # other waits for it to end, and the checks start meanwhile.
    assert [name for name, _ in starts(plan([session, rebuild, *checks], room, NOW, policy))] == [
        "rebuild", "check0", "check1", "check2", "check3"]
    assert [name for name, _ in starts(plan([session, rebuild, *checks], room, NOW,
                                            Policy(per_owner=9, starving_seconds=600, large_memory=0)))][:2] == [
        "rebuild", "session"]
    # While one runs: sized large, or sized small and holding that much.
    sized = running("sized", owner="v", threads=1, memory=11 * GIB, commit=11 * GIB, observed_memory=GIB,
                    observed_commit=GIB, seconds=2400.0)
    grown = running("grown", owner="v", threads=1, memory=2 * GIB, commit=2 * GIB, observed_memory=9 * GIB,
                    observed_commit=9 * GIB, seconds=2400.0)
    for holder in (sized, grown):
        assert [name for name, _ in starts(plan([holder, session, *checks[:2]], machine(memory=40 * GIB), NOW, policy))] == [
            "check0", "check1"]
    # A check of several modules takes beside it only the processes that keep it from being large.
    wide = job("wide", lane="interactive", owner="w", shape="build", threads=4, processes=4, memory=2 * GIB,
               commit=2 * GIB, submitted_at=NOW - 30)
    assert starts(plan([sized, wide], machine(memory=40 * GIB), NOW, policy)) == [("wide", 3)]
    assert starts(plan([wide], machine(memory=40 * GIB), NOW, policy)) == [("wide", 4)]
    # The Integrator's job does not wait for it, and counts as the large job while it runs.
    integration = job("integration", lane="integrator", owner="i", shape="build", threads=6, processes=6,
                      memory=2 * GIB, commit=2 * GIB, submitted_at=NOW - 5)
    assert starts(plan([sized, integration, session], machine(memory=40 * GIB), NOW, policy)) == [("integration", 6)]
    # Once the large job has ended the one that waited goes first. Short of memory it has the
    # head's reservation, and another large job does not start in the place kept for it.
    ending = running("ending", lane="interactive", owner="e", memory=6 * GIB, commit=6 * GIB,
                     observed_memory=6 * GIB, observed_commit=6 * GIB, seconds=60.0, started_at=NOW - 30)
    other = job("other", lane="interactive", owner="o", session=True, memory=7 * GIB, commit=7 * GIB, seconds=20.0,
                submitted_at=NOW - 20)
    short = machine(memory=16 * GIB, commit=100 * GIB, reserve=8 * GIB, commit_reserve=0)  # 8 GiB free.
    assert [name for name, _ in starts(plan([ending, session, other, *checks[:2]], short, NOW, policy))] == [
        "check0", "check1"]


def test_a_job_started_over_is_sized_at_what_it_held_and_so_counts_as_large():
    policy = Policy(per_owner=9, validation_slots=4, starving_seconds=600)
    # Stopped at 10 GiB by a restart, with four processes; sized at 2.7 GiB like any validation
    # with no history.
    rebuild = job("rebuild", owner="v", blocking=True, shape="build", threads=4, processes=16, memory=27 * GIB // 20,
                  commit=33 * GIB // 20, requeues=1, held_each=5 * GIB // 2, submitted_at=NOW - 11000)
    assert rebuild.need(4) == (10 * GIB, 10 * GIB) and rebuild.need(1) == (5 * GIB // 2, 5 * GIB // 2)
    session = job("session", lane="interactive", owner="s", session=True, memory=9 * GIB, commit=9 * GIB,
                  seconds=900.0, submitted_at=NOW - 4000)
    room = machine(memory=38 * GIB, commit=100 * GIB, reserve=8 * GIB, commit_reserve=0)
    # After the restart both are queued and both would fit: one starts.
    assert starts(plan([session, rebuild], room, NOW, policy)) == [("rebuild", 4)]
    unknown = job("rebuild", owner="v", blocking=True, shape="build", threads=4, processes=16, memory=27 * GIB // 20,
                  commit=33 * GIB // 20, requeues=1, submitted_at=NOW - 11000)
    assert [name for name, _ in starts(plan([session, unknown], room, NOW, policy))] == ["rebuild", "session"]


def test_a_job_stopped_for_want_of_memory_starts_over_with_fewer_threads_and_is_sized_for_each_process():
    policy = Policy(per_owner=9, validation_slots=4, starving_seconds=600)
    room = machine(memory=38 * GIB, commit=100 * GIB, reserve=8 * GIB, commit_reserve=0)  # 30 GiB free.
    checks = [job(f"check{n}", lane="interactive", owner=f"c{n}", memory=2 * GIB, commit=2 * GIB, seconds=30.0,
                  submitted_at=NOW - 60 + n) for n in range(3)]

    def rebuild(**kwargs):
        return job("rebuild", owner="v", blocking=True, shape="build", threads=2, processes=2, memory=7 * GIB,
                   commit=8 * GIB, requeues=1, held_each=27 * GIB // 2, submitted_at=NOW - 11000, **kwargs)

    # It held 27 GiB with two processes and was stopped for it. Both would fit again, and would
    # take the memory again: it starts with one, sized at half, and checks start beside it.
    stopped = rebuild(narrowed=1)
    assert stopped.need(2) == (27 * GIB, 27 * GIB) and stopped.need(1) == (27 * GIB // 2, 27 * GIB // 2)
    assert starts(plan([stopped, *checks], room, NOW, policy))[0] == ("rebuild", 1)
    assert [name for name, _ in starts(plan([stopped, *checks], room, NOW, policy))] == [
        "rebuild", "check0", "check1", "check2"]
    # Stopped with the service, it keeps its threads where they fit and takes fewer where not.
    assert starts(plan([rebuild()], room, NOW, policy)) == [("rebuild", 2)]
    tight = machine(memory=24 * GIB, commit=100 * GIB, reserve=8 * GIB, commit_reserve=0)  # 16 GiB free.
    assert starts(plan([rebuild()], tight, NOW, policy)) == [("rebuild", 1)]
    # Never fewer than the least it runs with.
    integration = job("integration", lane="integrator", owner="i", shape="build", threads=6, min_threads=4,
                      processes=6, memory=GIB, commit=GIB, requeues=1, narrowed=3)
    assert starts(plan([integration], room, NOW, policy)) == [("integration", 4)]


def test_a_job_started_over_with_more_threads_counts_the_added_processes_at_the_ordinary_size():
    policy = Policy(per_owner=9, validation_slots=4, starving_seconds=600, large_memory=24 * GIB)
    each = 59 * GIB // 5  # 11.8 GiB.

    def rebuild(**kwargs):
        return job("rebuild", owner="v", blocking=True, shape="build", threads=4, processes=32,
                   memory=27 * GIB // 20, commit=33 * GIB // 20, requeues=1, held_each=each, **kwargs)

    # How many processes held it is not known: each counts at it.
    assert rebuild().need(4) == (4 * each, 4 * each)
    # It ran with one process: the three it takes beside it count at the ordinary size.
    known = rebuild(held_processes=1)
    assert known.need(1) == (each, each)
    assert known.need(4) == (each + 3 * (27 * GIB // 20), each + 3 * (33 * GIB // 20))
    # It ran with three: with fewer it is sized for each at what one held, with more for the rest
    # at the ordinary size.
    several = rebuild(held_processes=3)
    assert several.need(2)[0] == 2 * each and several.need(4)[0] == 3 * each + 27 * GIB // 20
    # Never at less than its ordinary size.
    small = job("small", shape="build", threads=4, processes=4, memory=2 * GIB, commit=2 * GIB, held_each=GIB,
                held_processes=1)
    assert small.need(4) == (8 * GIB, 8 * GIB)

    # Started over with four threads, it holds little. Counted at `each` for every process, it
    # leaves nothing beside the Integrator's build and the reserve, and the checks wait; known to
    # have held that with one process, it counts the added ones at the ordinary size: they start.
    def restarted(**kwargs):
        return running("rebuild", owner="v", threads=4, shape="build", processes=32, memory=27 * GIB // 20,
                       commit=33 * GIB // 20, held_each=each, observed_memory=9 * GIB // 5, observed_commit=2 * GIB,
                       seconds=3600.0, **kwargs)

    integration = running("integration", lane="integrator", owner="i", threads=9, shape="build", processes=9,
                          memory=27 * GIB // 20, commit=33 * GIB // 20, observed_memory=GIB, observed_commit=GIB,
                          seconds=3600.0)
    checks = [job(f"check{n}", lane="interactive", owner=f"c{n}", memory=4 * GIB, commit=4 * GIB, seconds=30.0,
                  submitted_at=NOW - 60 + n) for n in range(6)]
    room = machine(threads=32, memory=68 * GIB, commit=68 * GIB, reserve=12 * GIB, commit_reserve=12 * GIB)
    assert starts(plan([restarted(), integration, *checks], room, NOW, policy)) == []
    assert [name for name, _ in starts(plan([restarted(held_processes=1), integration, *checks], room, NOW, policy))] == [
        f"check{n}" for n in range(6)]


def test_how_large_a_large_job_is_follows_the_services_memory():
    # At the default size each heavy check waits for the one before it to end; at a fifth of a
    # larger service's memory they run together where their memory fits.
    heavy = [job(f"heavy{n}", lane="interactive", owner=f"h{n}", memory=(9 + 2 * n) * GIB, commit=(9 + 2 * n) * GIB,
                 seconds=900.0, submitted_at=NOW - 600 + n) for n in range(3)]
    room = machine(threads=32, memory=68 * GIB, commit=68 * GIB, reserve=12 * GIB, commit_reserve=12 * GIB)
    assert [name for name, _ in starts(plan(heavy, room, NOW, Policy(per_owner=9)))] == ["heavy0"]
    assert [name for name, _ in starts(plan(heavy, room, NOW, Policy(per_owner=9, large_memory=24 * GIB)))] == [
        "heavy0", "heavy1", "heavy2"]
    # One job over that size still runs alone among the large ones.
    huge = job("huge", lane="interactive", owner="g", memory=30 * GIB, commit=30 * GIB, seconds=900.0,
               submitted_at=NOW - 900)
    assert [name for name, _ in starts(plan([huge, *heavy], room, NOW, Policy(per_owner=9, large_memory=24 * GIB)))] == [
        "huge", "heavy0", "heavy1"]


def test_a_validation_that_starts_while_nothing_else_waits_takes_the_idle_threads():
    wide = Policy(per_owner=9, validation_threads=4, validation_idle_threads=12)

    def validation(**kwargs):
        kwargs.setdefault("processes", 32)
        return job("validation", owner="v", blocking=True, shape="build", threads=4, memory=27 * GIB // 20,
                   commit=33 * GIB // 20, **kwargs)

    idle = machine(threads=32, memory=100 * GIB, commit=100 * GIB)
    assert starts(plan([validation()], idle, NOW, wide)) == [("validation", 12)]
    assert starts(plan([validation()], idle, NOW, Policy(per_owner=9))) == [("validation", 4)]  # Unless configured.
    # As many as it has modules to compile at once, as are free, and as its memory fits.
    assert starts(plan([validation(processes=6)], idle, NOW, wide)) == [("validation", 6)]
    assert starts(plan([validation(processes=1)], idle, NOW, wide)) == [("validation", 4)]
    busy = [running(f"build{n}", lane="interactive", owner=f"b{n}", threads=13) for n in range(2)]
    assert starts(plan([*busy, validation()], idle, NOW, wide)) == [("validation", 6)]
    tight = machine(threads=32, memory=4 * GIB + 8 * (27 * GIB // 20), commit=100 * GIB)
    assert starts(plan([validation()], tight, NOW, wide)) == [("validation", 8)]
    # While another job waits, it takes its own few threads: most validations use less than one core.
    check = job("check", lane="interactive", owner="c", submitted_at=NOW - 5)
    assert ("validation", 4) in starts(plan([validation(), check], idle, NOW, wide))
    # Stopped for want of memory, it keeps to the threads it may start over with.
    assert starts(plan([validation(requeues=1, narrowed=2)], idle, NOW, wide)) == [("validation", 2)]
    # Beside a large job it takes only the processes that keep it from being large itself.
    large = running("large", owner="l", memory=11 * GIB, commit=11 * GIB, observed_memory=GIB, observed_commit=GIB)
    assert starts(plan([large, validation()], idle, NOW, wide)) == [("validation", 4)]
    # A development check's build keeps to its own threads.
    build = job("build", lane="interactive", owner="c", shape="build", threads=4, processes=32,
                memory=27 * GIB // 20, commit=33 * GIB // 20)
    assert starts(plan([build], idle, NOW, wide)) == [("build", 4)]


def test_with_integrator_first_nothing_else_starts_while_an_integrator_job_waits_to_start():
    whole = job("whole", lane="integrator", owner="integrator", shape="build", threads=16, min_threads=12,
                processes=16)
    busy = [running("long", threads=8, seconds=600), whole, job("short", lane="interactive", seconds=30),
            job("review", blocking=True, owner="a", seconds=30)]
    # Other work that ends before the running job does may start beside the waiting job, unless
    # the Integrator comes first: then what the running job gives back goes to it alone.
    assert starts(plan(busy, machine(), NOW)) == [("review", 1), ("short", 1)]
    first = Policy(integrator_first=True)
    assert starts(plan(busy, machine(), NOW, first)) == []
    # Once it fits it starts, and what it leaves is other work's again.
    idle = [running("long", threads=2, seconds=600), *busy[1:]]
    assert starts(plan(idle, machine(), NOW, first)) == [("whole", 14)]
    assert starts(plan([running("long", threads=2), job("whole", lane="integrator", owner="integrator", shape="build",
                                                         threads=8, min_threads=8, processes=8), *busy[2:]],
                       machine(), NOW, first)) == [("whole", 8), ("review", 1), ("short", 1)]
    # A job of its that its owner's running ones do not let start holds nobody up.
    two = [running(f"batch{n}", lane="integrator", owner="integrator", threads=2) for n in range(2)]
    assert starts(plan([*two, whole, job("short", lane="interactive")], machine(), NOW, first)) == [("short", 1)]


def test_development_checks_still_start_within_the_spare_threads_while_the_integrator_comes_first():
    whole = job("whole", lane="integrator", owner="integrator", shape="build", threads=16, min_threads=16,
                processes=16)
    checks = [job(f"check{n}", lane="interactive", owner=f"w{n}", submitted_at=NOW - 9 + n) for n in range(4)]
    review = job("review", blocking=True, owner="a")
    spare = Policy(per_owner=9, integrator_first=True, integrator_spare_threads=3)
    busy = [running("build", lane="interactive", owner="b", threads=1, seconds=600), whole, *checks, review]
    # Other work holds one thread: two more checks start; a validation does not.
    assert starts(plan(busy, machine(), NOW, spare)) == [("check0", 1), ("check1", 1)]
    full = [running("build", lane="interactive", owner="b", threads=3, seconds=600), whole, *checks, review]
    assert starts(plan(full, machine(), NOW, spare)) == []


def test_a_build_of_the_integrator_that_waits_for_permits_has_the_machine():
    first = Policy(per_owner=9, integrator_first=True)
    batch = running("batch", lane="integrator", owner="integrator", threads=4)
    paused = job("paused", lane="interactive", owner="p", state="suspended", assigned=1, threads=1)
    waiting = [job("check", lane="interactive"), job("review", blocking=True, owner="a")]
    # While all its compiles get their permits, other work starts and resumes beside it.
    actions = plan([batch, paused, *waiting], machine(), NOW, first)
    assert [(action.kind, action.job_id) for action in actions] == [
        ("resume", "paused"), ("start", "review"), ("start", "check")]
    # Once compiles of its have waited, nothing else starts or resumes.
    batch.waiting = 3
    assert plan([batch, paused, *waiting], machine(), NOW, first) == []
    assert len(plan([batch, paused, *waiting], machine(), NOW, Policy(per_owner=9))) == 3  # Unless configured.
    # Its own next job is not held back.
    more = job("more", lane="integrator", owner="integrator", shape="build", threads=4, processes=4)
    assert starts(plan([batch, more, *waiting], machine(), NOW, first)) == [("more", 4)]


def test_a_running_job_is_sized_by_the_processes_it_runs_when_those_are_known():
    build = running("build", lane="integrator", owner="integrator", threads=4, memory=2 * GIB, commit=2 * GIB,
                    processes=16, observed_memory=3 * GIB, observed_commit=3 * GIB)
    assert build.growth() == (5 * GIB, 5 * GIB)  # Four processes of the job's size, less what it holds.
    build.elastic = (5 * GIB, 5 * GIB)  # Its three compiles, by what their modules held before.
    assert build.size() == (5 * GIB, 5 * GIB) and build.growth() == (2 * GIB, 2 * GIB)
    room = machine(memory=12 * GIB, commit=100 * GIB)  # 8 GiB after the reserve, 6 after its growth.
    assert spare_memory([build], room) == (6 * GIB, 100 * GIB - 8 * GIB - 2 * GIB)
    check = job("check", lane="interactive", memory=5 * GIB, commit=5 * GIB)
    assert starts(plan([build, check], room, NOW)) == [("check", 1)]
    build.elastic = None
    assert starts(plan([build, check], room, NOW)) == []
    # Below the low watermark nothing new is let in.
    assert spare_memory([build], machine(memory=2 * GIB)) == (0, 0)


def test_permits_give_each_job_one_thread_what_it_holds_and_its_own_threads_in_queue_order():
    batch = running("batch", lane="integrator", owner="integrator", threads=1)
    batch.threads = 16
    check = running("check", lane="interactive", threads=1)
    check.threads = 4
    review = running("review", blocking=True, owner="a", threads=1)
    review.threads = 4
    idle = running("idle", owner="b", threads=1)
    queued = job("queued", lane="interactive", owner="q")
    jobs = [review, idle, check, batch, queued]
    two = Policy(per_owner=9, compile_threads=2)
    # Nothing asked: every running job may hold one thread, a queued one nothing.
    assert allowances(jobs, {}, 32, NOW, two) == ({"batch": 1, "check": 1, "review": 1, "idle": 1}, False, set())
    # Waiting compiles are given two threads each, up to the job's own, the Integrator's first.
    demand = {"batch": Demand(used=3, waiting=20), "check": Demand(waiting=1), "review": Demand(used=1, waiting=5)}
    assert allowances(jobs, demand, 32, NOW, two)[0] == {"batch": 16, "check": 2, "review": 4, "idle": 1}
    # Short of threads, the queue's order decides, and nobody loses what its processes hold.
    assert allowances(jobs, demand, 12, NOW, two)[0] == {"batch": 9, "check": 1, "review": 1, "idle": 1}
    assert allowances(jobs, {"batch": Demand(used=3), "review": Demand(used=6, waiting=5)}, 4, NOW, two)[0] == {
        "batch": 3, "check": 1, "review": 6, "idle": 1}
    # A job stopped for want of memory keeps to the threads it may start over with.
    batch.narrowed = 5
    assert allowances(jobs, demand, 32, NOW, two)[0]["batch"] == 5


def test_with_integrator_first_its_overdue_compiles_take_all_that_other_work_does_not_hold():
    batch = running("batch", lane="integrator", owner="integrator", threads=1)
    batch.threads = 32
    others = [running(f"review{n}", blocking=True, owner=f"a{n}", threads=1) for n in range(6)]
    for other in others:
        other.threads = 4
    demand = {"batch": Demand(used=10, waiting=22, overdue=0),
              **{other.id: Demand(used=n % 3, waiting=2) for n, other in enumerate(others)}}
    first = Policy(per_owner=9, integrator_first=True)
    # All its compiles are on their way to a permit: the others have their threads too.
    allowed, has_machine, _ = allowances([batch, *others], demand, 32, NOW, first)
    assert not has_machine and allowed["batch"] == 24 and [allowed[other.id] for other in others] == [1, 1, 2, 1, 1, 2]
    # Some have waited: it is given everything but what the others' running processes hold,
    # six threads of the 32, and they are given nothing new.
    demand["batch"] = Demand(used=10, waiting=22, overdue=4)
    allowed, has_machine, _ = allowances([batch, *others], demand, 32, NOW, first)
    assert has_machine and allowed["batch"] == 26 and [allowed[other.id] for other in others] == [1, 1, 2, 1, 1, 2]
    demand.update({other.id: Demand(used=0, waiting=2) for other in others})
    assert allowances([batch, *others], demand, 32, NOW, first)[0]["batch"] == 32
    assert not allowances([batch, *others], demand, 32, NOW, Policy(per_owner=9))[1]  # Unless configured.


def test_an_integrator_build_at_its_most_threads_does_not_have_the_machine():
    # On a machine of 32 threads with the Integrator's builds at 16 and two threads a compile,
    # eight compiles hold its threads and eight more have waited: other work still starts on the
    # idle half of the machine.
    batch = running("batch", lane="integrator", owner="integrator", threads=1)
    batch.threads = 16
    review = running("review", blocking=True, owner="a", threads=1)
    review.threads = 4
    first = Policy(per_owner=9, integrator_first=True, compile_threads=2)
    demand = {"batch": Demand(used=16, waiting=8, overdue=8), "review": Demand(used=1, waiting=3)}
    assert allowances([batch, review], demand, 32, NOW, first) == ({"batch": 16, "review": 4}, False, set())
    # One thread short of its most, it has the machine until it has that thread.
    demand["batch"] = Demand(used=15, waiting=8, overdue=8)
    assert allowances([batch, review], demand, 32, NOW, first) == ({"batch": 16, "review": 1}, True, set())
    # Stopped for want of memory with more, its most is what it may start over with.
    batch.narrowed = 8
    demand["batch"] = Demand(used=8, waiting=4, overdue=4)
    assert not allowances([batch, review], demand, 32, NOW, first)[1]


def test_with_integrator_first_the_spare_threads_stay_with_the_development_checks():
    batch = running("batch", lane="integrator", owner="integrator", threads=1)
    batch.threads = 32
    check = running("check", lane="interactive", threads=1)
    check.threads = 4
    other = running("other", lane="interactive", owner="o", threads=1, submitted_at=NOW)
    other.threads = 4
    review = running("review", blocking=True, owner="a", threads=1)
    review.threads = 4
    jobs = [batch, check, other, review]
    demand = {"batch": Demand(used=10, waiting=30, overdue=5), "check": Demand(used=1, waiting=3),
              "other": Demand(waiting=2), "review": Demand(used=1, waiting=3)}
    # Other work holds two threads of the four: the Integrator leaves two, the first check in the
    # queue takes them, and the second, which runs nothing yet, is given nothing.
    spare = Policy(per_owner=9, integrator_first=True, integrator_spare_threads=4, compile_threads=1)
    assert allowances(jobs, demand, 32, NOW, spare) == ({"batch": 28, "check": 3, "other": 1, "review": 1}, True, {"check"})
    # Builds that hold more than the spare threads leave them may hold less than they do: the
    # spare threads come free as their compiles end.
    assert allowances(jobs, {**demand, "batch": Demand(used=30, waiting=9, overdue=5)}, 32, NOW, spare)[0]["batch"] == 28
    # Without spare threads everything goes to the Integrator.
    none = Policy(per_owner=9, integrator_first=True, compile_threads=1)
    assert allowances(jobs, demand, 32, NOW, none) == ({"batch": 30, "check": 1, "other": 1, "review": 1}, True, set())
    # A check that runs within them goes on, and one with nothing running takes its first thread of them.
    demand["check"] = Demand(used=3)
    assert allowances(jobs, demand, 32, NOW, Policy(per_owner=9, integrator_first=True, integrator_spare_threads=6,
                                                    compile_threads=1)) == (
        {"batch": 26, "check": 3, "other": 2, "review": 1}, True, {"check", "other"})
    # Once other work holds more than the spare threads, no check goes on before the Integrator.
    assert allowances(jobs, demand, 32, NOW, Policy(per_owner=9, integrator_first=True, integrator_spare_threads=3,
                                                    compile_threads=1))[2] == set()


def test_threads_no_queued_job_took_go_to_the_validations_that_still_wait():
    wide = Policy(per_owner=9, validation_idle_threads=12, compile_threads=1)
    review = running("review", blocking=True, owner="a", threads=1)
    review.threads = 4
    later = running("later", owner="b", threads=1, submitted_at=NOW)
    later.threads = 4
    check = running("check", lane="interactive", threads=1)
    check.threads = 2
    demand = {"review": Demand(used=2, waiting=30), "later": Demand(waiting=30), "check": Demand(waiting=9)}
    jobs = [later, review, check]
    allowed, _, _ = allowances(jobs, demand, 32, NOW, wide)
    assert allowed == {"check": 2, "review": 4, "later": 4}
    # One for each compile that still waits, up to `validation_idle_threads`, in queue order; a
    # development check's build keeps to its own threads.
    assert idle_allowances(jobs, demand, allowed, 32, NOW, wide) == {"check": 2, "review": 12, "later": 12}
    assert idle_allowances(jobs, demand, allowed, 20, NOW, wide) == {"check": 2, "review": 12, "later": 6}
    # A job that started in this decision holds its threads first.
    started = running("started", lane="interactive", owner="s", threads=3)
    assert idle_allowances([*jobs, started], demand, allowed, 20, NOW, wide) == {
        "check": 2, "review": 11, "later": 4, "started": 3}
    assert idle_allowances(jobs, demand, allowed, 32, NOW, Policy(per_owner=9)) == allowed  # Unless configured.


def test_a_pinned_job_goes_before_every_job_that_is_not_pinned_but_the_integrators():
    batch = job("batch", lane="integrator", owner="integrator", threads=2)
    older = job("older", submitted_at=NOW - 500, blocking=True)
    newer = job("newer", submitted_at=NOW - 5)
    again = job("again", submitted_at=NOW - 4, owner="w2")
    check = job("check", lane="interactive", owner="w3", submitted_at=NOW - 900)
    jobs = [older, newer, again, check, batch]
    order = lambda: [item.id for item in sorted(jobs, key=lambda item: rank(item, NOW))]  # noqa: E731
    assert order() == ["batch", "check", "older", "newer", "again"]
    # Pinned, a validation goes before every job that is not, the development checks too, the one
    # pinned first before the one pinned later; not before the Integrator's job.
    newer.pinned, again.pinned = NOW - 2, NOW - 1
    assert order() == ["batch", "newer", "again", "check", "older"]
    assert [item.id for item in pinned_waiting(jobs)] == ["newer", "again"]
    # Of those pinned at once, the one that has waited longer.
    again.pinned = check.pinned = NOW - 2
    assert order() == ["batch", "check", "newer", "again", "older"]
    check.pinned = None
    # A pinned job of the Integrator is first in its class, and other work does not wait for it
    # more than for any job of the Integrator.
    late = job("late", lane="integrator", owner="integrator", submitted_at=NOW, pinned=NOW)
    assert [item.id for item in sorted([*jobs, late], key=lambda item: rank(item, NOW))][:3] == ["late", "batch", "newer"]
    assert [item.id for item in pinned_waiting([*jobs, late])] == ["newer", "again"]
    # It does not wait for its owner's turn: its owner already runs as many jobs as a worker may.
    busy = running("busy", owner="w1")
    started = starts(plan([busy, older, newer, job("other", owner="w9", submitted_at=NOW - 800)],
                          machine(threads=2), NOW, Policy(per_owner=1, validation_slots=9)))
    assert started == [("newer", 1)]


def test_while_a_pinned_job_cannot_start_no_other_job_starts_but_the_integrators():
    policy = Policy(per_owner=9, validation_slots=4, starving_seconds=600)
    # A pinned development check that waits for the large job that runs to end holds nobody up by
    # itself, and smaller jobs would start meanwhile in the memory that comes free.
    holder = running("holder", owner="v", memory=20 * GIB, commit=20 * GIB, observed_memory=20 * GIB,
                     observed_commit=20 * GIB, seconds=600.0)
    big = job("big", lane="interactive", owner="b", memory=30 * GIB, commit=30 * GIB, seconds=600.0,
              submitted_at=NOW - 3000)
    small = [job(f"small{n}", lane="interactive", owner=f"s{n}", memory=GIB, commit=GIB, seconds=10.0,
                 submitted_at=NOW - 60 + n) for n in range(2)]
    review = job("review", owner="r", blocking=True, memory=GIB, commit=GIB, seconds=10.0, submitted_at=NOW - 4000)
    batch = job("batch", lane="integrator", owner="integrator", memory=GIB, commit=GIB)
    queue = [holder, big, *small, review]
    short = machine(memory=30 * GIB, commit=100 * GIB, reserve=8 * GIB, commit_reserve=0)  # 22 GiB free.
    assert [name for name, _ in starts(plan(queue, short, NOW, policy))] == ["review", "small0", "small1"]
    big.pinned = NOW - 1
    assert plan(queue, short, NOW, policy) == []
    # The Integrator's job still starts, before it.
    assert starts(plan([*queue, batch], short, NOW, policy)) == [("batch", 1)]
    # With the memory for it, it starts beside the large job that runs, and the others after it
    # in what it leaves: 32 GiB free, 2 once it has started.
    room = machine(memory=40 * GIB, commit=100 * GIB, reserve=8 * GIB, commit_reserve=0)
    assert [name for name, _ in starts(plan(queue, room, NOW, policy))] == ["big", "review", "small0"]
    assert [name for name, _ in starts(plan([*queue, batch], room, NOW, policy))] == ["batch", "big", "review"]
    # Pinned jobs go in the order of their pins: the second does not start before the first has.
    small[1].pinned = NOW
    assert plan(queue, short, NOW, policy) == []
    assert [name for name, _ in starts(plan(queue, room, NOW, policy))] == ["big", "small1", "review"]
    small[1].pinned = None
    # Nothing runs and it still does not fit: it runs alone, as any job that never fits.
    assert starts(plan([big, *small], machine(memory=20 * GIB, commit=100 * GIB, reserve=8 * GIB, commit_reserve=0),
                       NOW, policy)) == [("big", 1)]
    # One the operator paused, or of a paused class, does not start, and nothing waits for it.
    big.paused = True
    assert [name for name, _ in starts(plan(queue, short, NOW, policy))] == ["review", "small0", "small1"]
    big.paused = False
    paused = Policy(per_owner=9, validation_slots=4, starving_seconds=600, paused_lanes=frozenset({"interactive"}))
    assert [name for name, _ in starts(plan(queue, short, NOW, paused))] == ["review"]
    assert pinned_waiting(queue, paused) == [] and kept_threads(queue, paused) == 0


def test_a_pinned_job_waits_only_for_what_it_needs_itself_and_for_the_integrator():
    policy = Policy(per_owner=9, warm_wait_seconds=300)
    # A build slot: every one is taken.
    review = job("review", owner="a", blocking=True, slot=True, submitted_at=NOW - 30, pinned=NOW - 1)
    check = job("check", lane="interactive", owner="c")
    assert starts(plan([review, check], machine(build_slots=0), NOW, policy)) == []
    assert starts(plan([review, check], machine(build_slots=1), NOW, policy)) == [("review", 1), ("check", 1)]
    # A new session: it takes the place of one whose worker has a check waiting without the wait
    # of the others, and where every session is in use it waits for one to end.
    cold = session_check("cold", "w1", submitted_at=NOW - 50, pinned=NOW - 1)
    build = job("build", lane="interactive", owner="w3", submitted_at=NOW - 30)
    assert starts(plan([cold, build], machine(session_places=0, session_reserved=1), NOW, policy)) == [
        ("cold", 1), ("build", 1)]
    assert starts(plan([cold, build], machine(session_places=0, session_reserved=0), NOW, policy)) == []
    # The Integrator comes first, and a job of its waits to start: a pinned job waits as other
    # work does, and starts once the Integrator's has.
    first = Policy(per_owner=9, integrator_first=True)
    whole = job("whole", lane="integrator", owner="integrator", shape="build", threads=16, min_threads=12,
                processes=16)
    short = job("short", lane="interactive", owner="s", seconds=30, pinned=NOW - 1)
    other = job("other", lane="interactive", owner="o", seconds=30)
    assert starts(plan([running("long", threads=8, seconds=600), whole, short, other], machine(), NOW, first)) == []
    narrow = job("narrow", lane="integrator", owner="integrator", shape="build", threads=8, min_threads=8,
                 processes=8)
    assert starts(plan([running("long", threads=2, seconds=600), narrow, other, short], machine(), NOW, first)) == [
        ("narrow", 8), ("short", 1), ("other", 1)]
    # While a build of the Integrator has the machine, too; within the spare threads a pinned
    # development check starts as any, and before the others.
    batch = running("batch", lane="integrator", owner="integrator", threads=4)
    batch.waiting = 3
    assert starts(plan([batch, short, other], machine(), NOW, first)) == []
    spare = Policy(per_owner=9, integrator_first=True, integrator_spare_threads=1)
    assert starts(plan([batch, other, short], machine(), NOW, spare)) == [("short", 1)]
    # Without `integrator_first` a job of the Integrator that cannot start yet keeps its place as
    # the head, and a pinned job starts beside it only if it cannot delay it.
    plain = Policy(per_owner=9)
    assert starts(plan([running("long", threads=8, seconds=600), whole, short, other], machine(), NOW, plain)) == [
        ("short", 1), ("other", 1)]
    every = job("every", lane="integrator", owner="integrator", shape="build", threads=16, min_threads=16,
                processes=16)
    slow = job("slow", lane="interactive", owner="s", seconds=3000)
    tight = [running("long", threads=15, seconds=600), every, slow, other]
    assert starts(plan(tight, machine(), NOW, plain)) == [("other", 1)]
    slow.pinned = NOW - 1
    assert starts(plan(tight, machine(), NOW, plain)) == []


def test_a_thread_and_the_memory_of_the_pinned_job_that_goes_next_are_kept_from_the_builds_that_run():
    two = Policy(per_owner=9, compile_threads=2)
    batch = running("batch", lane="integrator", owner="integrator", threads=1)
    batch.threads = 16
    review = running("review", blocking=True, owner="a", threads=1)
    review.threads = 4
    demand = {"batch": Demand(used=3, waiting=20), "review": Demand(used=1, waiting=5)}
    assert allowances([batch, review], demand, 12, NOW, two)[0] == {"batch": 11, "review": 1}
    # A pinned job waits to start: the builds are given one thread less, and so with the idle threads.
    pinned = job("pinned", lane="interactive", owner="p", memory=30 * GIB, commit=31 * GIB, pinned=NOW - 5)
    later = job("later", lane="interactive", owner="q", shape="build", threads=4, min_threads=2, processes=4,
                memory=GIB, pinned=NOW - 1)
    jobs = [batch, review, pinned, later]
    assert kept_threads(jobs) == 1 and kept_memory(jobs) == (30 * GIB, 31 * GIB)
    assert allowances(jobs, demand, 12, NOW, two)[0] == {"batch": 10, "review": 1}
    wide = Policy(per_owner=9, validation_idle_threads=12, compile_threads=1)
    allowed = {"batch": 3, "review": 4}
    assert idle_allowances([batch, review], demand, allowed, 8, NOW, wide) == {"batch": 3, "review": 5}
    assert idle_allowances(jobs, demand, allowed, 8, NOW, wide) == {"batch": 3, "review": 4}
    # Only for the one that goes next, at the fewest threads it starts with.
    pinned.state = "running"
    assert kept_threads(jobs) == 2 and kept_memory(jobs) == (2 * GIB, 2 * GIB)
    pinned.state = "queued"
    # While the Integrator has the machine nothing is kept from its builds.
    first = Policy(per_owner=9, integrator_first=True, compile_threads=1)
    batch.threads = 32
    having = {"batch": Demand(used=30, waiting=9, overdue=5), "review": Demand(used=1, waiting=3)}
    assert allowances([batch, review], having, 32, NOW, first) == ({"batch": 31, "review": 1}, True, set())
    assert allowances(jobs, having, 32, NOW, first) == ({"batch": 31, "review": 1}, True, set())


def test_what_the_operator_paused_neither_starts_nor_resumes_and_holds_nobody_up():
    paused = job("paused", submitted_at=NOW - 900, paused=True)
    frozen = running("frozen", owner="w2")
    frozen.state, frozen.paused, frozen.suspended_for, frozen.suspended_at = "suspended", True, "operator", NOW - 600
    later = job("later", owner="w3")
    assert starts(plan([paused, frozen, later], machine(), NOW, Policy())) == [("later", 1)]
    # Let go, the one resumes and the other starts.
    paused.paused = frozen.paused = False
    actions = plan([paused, frozen, later], machine(), NOW, Policy())
    assert [(action.kind, action.job_id) for action in actions] == [("resume", "frozen"), ("start", "paused"), ("start", "later")]
    # A paused Integrator job holds nothing back, though the Integrator goes first.
    batch = job("batch", lane="integrator", owner="integrator", threads=8, min_threads=8, paused=True)
    runs, first = running("runs", owner="w4", threads=2), Policy(integrator_first=True)
    assert starts(plan([batch, later, runs], machine(threads=4), NOW, first)) == [("later", 1)]
    batch.paused = False
    assert starts(plan([batch, later, runs], machine(threads=4), NOW, first)) == []
    # Short of memory with nothing running, a frozen job is the one stopped, paused or not.
    frozen.paused = True
    [action] = plan([frozen], machine(memory=2 * GIB), NOW, Policy())
    assert (action.kind, action.job_id, action.reason) == ("requeue", "frozen", "memory_exhausted")


def test_no_job_of_a_paused_class_starts_and_what_runs_of_it_goes_on():
    review = job("review", submitted_at=NOW - 100)
    check = job("check", lane="interactive", owner="w2")
    batch = job("batch", lane="integrator", owner="integrator", threads=8, min_threads=8)
    runs = running("runs", owner="w4")
    held = Policy(paused_lanes=frozenset({"official"}))
    assert starts(plan([review, check, runs], machine(), NOW, held)) == [("check", 1)]
    assert not [action for action in plan([review, runs], machine(), NOW, held)]  # What runs is not stopped.
    # A paused class holds nothing back: an Integrator job that will not start keeps nobody waiting.
    both = Policy(integrator_first=True, paused_lanes=frozenset({"integrator"}))
    assert starts(plan([batch, review, check], machine(threads=4), NOW, both)) == [("check", 1), ("review", 1)]


def waiter(id, lent=1, regains=None, **kwargs):
    """A running job whose build waits for a build slot, or (`regains`) has it and asks for the
    threads it gave back."""
    item = running(id, threads=lent, slot=True, **kwargs)
    item.assigned, item.lent, item.regains = 0, lent, regains
    return item


def test_a_job_that_builds_in_a_slot_starts_only_while_one_is_free_and_holds_nobody_up():
    reviews = [job(f"review{n}", blocking=True, owner=f"a{n}", slot=True, submitted_at=NOW - 30 + n) for n in range(3)]
    check = job("check", lane="interactive", owner="c")
    policy = Policy(per_owner=9)
    # One slot is free: the first validation of the queue takes it and the others wait, queued,
    # while the development check, which builds in none, starts.
    assert starts(plan([*reviews, check], machine(build_slots=1), NOW, policy)) == [("review0", 1), ("check", 1)]
    assert starts(plan([*reviews, check], machine(build_slots=0), NOW, policy)) == [("check", 1)]
    assert starts(plan([*reviews, check], machine(build_slots=2), NOW, policy)) == [
        ("review0", 1), ("review1", 1), ("check", 1)]
    # Without a limit on builds, as before.
    assert len(starts(plan([*reviews, check], machine(), NOW, policy))) == 4
    # The queue's order decides who has the slot that comes free, not who came first: a pinned
    # validation, one started over, one a review waits for.
    plain = job("plain", owner="p", slot=True, submitted_at=NOW - 900)
    assert starts(plan([plain, *reviews], machine(build_slots=1), NOW, policy)) == [("review0", 1)]
    reviews[2].requeues = 1
    assert starts(plan([plain, *reviews], machine(build_slots=1), NOW, policy)) == [("review2", 1)]
    plain.pinned = NOW - 1
    assert starts(plan([plain, *reviews], machine(build_slots=1), NOW, policy)) == [("plain", 1)]


def test_a_job_that_waits_for_a_build_slot_takes_no_reservation_and_no_validations_place():
    busy = running("busy", lane="interactive", owner="b", seconds=600)
    # Too large to start beside what runs, it would have the head's reservation, and the long
    # check behind it would wait for it.
    big = job("big", blocking=True, owner="a", slot=True, memory=30 * GIB, commit=30 * GIB)
    later = job("later", owner="l", seconds=900)
    assert starts(plan([busy, big, later], machine(build_slots=1), NOW)) == []
    assert starts(plan([busy, big, later], machine(build_slots=0), NOW)) == [("later", 1)]
    # With one place for validations ahead of development checks, a validation that waits for a
    # slot does not take it from the one that builds in none.
    one = Policy(per_owner=9, validation_slots=1)
    review = job("review", blocking=True, owner="r", slot=True, submitted_at=NOW - 60)
    other = job("other", blocking=True, owner="o", submitted_at=NOW - 30)
    check = job("check", lane="interactive", owner="c")
    assert starts(plan([review, other, check], machine(threads=1, build_slots=0), NOW, one)) == [("other", 1)]
    assert starts(plan([review, other, check], machine(threads=1, build_slots=1), NOW, one)) == [("review", 1)]


def test_an_integrator_job_that_waits_only_for_a_build_slot_does_not_have_the_machine():
    first = Policy(per_owner=9, integrator_first=True)
    batch = job("batch", lane="integrator", owner="integrator", shape="build", threads=8, processes=8, slot=True)
    paused = job("paused", lane="interactive", owner="p", state="suspended", assigned=1, threads=1)
    check = job("check", lane="interactive")
    review = job("review", blocking=True, owner="a", slot=True)
    builds = [running(f"build{n}", owner=f"b{n}", slot=True) for n in range(2)]
    # Every slot is taken: its job waits for one, as the validation does, and what builds in no
    # slot starts and resumes meanwhile. No other job could take that slot before it.
    actions = plan([*builds, batch, paused, check, review], machine(build_slots=0), NOW, first)
    assert [(action.kind, action.job_id) for action in actions] == [("resume", "paused"), ("start", "check")]
    # The slot that comes free is the Integrator's, and from then on it comes first as before.
    actions = plan([builds[0], batch, paused, check, review], machine(build_slots=1), NOW, first)
    assert [(action.kind, action.job_id, action.threads) for action in actions] == [("start", "batch", 8)]
    # While it cannot start for want of threads, it has the machine as it had.
    narrow = plan([builds[0], batch, check, review], machine(threads=1, build_slots=1), NOW, first)
    assert narrow == []


def test_a_job_whose_build_waits_for_a_build_slot_holds_no_thread_and_keeps_its_other_places():
    held = waiter("waiter", lent=2, blocking=True, owner="a", memory=GIB, commit=GIB, processes=2)
    checks = [job(f"check{n}", lane="interactive", owner=f"c{n}") for n in range(3)]
    # Both threads of the machine go to other work.
    assert starts(plan([held, *checks], machine(threads=2), NOW)) == [("check0", 1), ("check1", 1)]
    # It is still sized with the threads it gave back, which it will have again,
    assert held.size() == held.need(2) == (2 * GIB, 2 * GIB) != held.need(0)
    # still one of its owner's running jobs,
    same = job("same", blocking=True, owner="a")
    assert starts(plan([held, same], machine(threads=2), NOW, Policy(per_owner=1))) == []
    assert starts(plan([held, same], machine(threads=2), NOW, Policy(per_owner=2))) == [("same", 1)]
    # and still takes a validation's place ahead of the development checks.
    other = job("other", blocking=True, owner="o")
    assert starts(plan([held, other, checks[0]], machine(threads=1), NOW, Policy(validation_slots=1))) == [("check0", 1)]
    assert starts(plan([held, other, checks[0]], machine(threads=1), NOW, Policy(validation_slots=2))) == [("other", 1)]
    # Suspended while it waits, it resumes without a thread.
    held.state, held.suspended_for, held.suspended_at = "suspended", "operator", NOW - 600
    busy = running("busy", lane="interactive", owner="b", threads=2)
    [action] = plan([held, busy], machine(threads=2), NOW)
    assert (action.kind, action.job_id, action.threads) == ("resume", "waiter", 0)


def test_a_job_that_has_its_build_slot_takes_its_threads_again_before_anything_else():
    held = waiter("waiter", lent=2, regains=NOW - 1, owner="a")
    busy = running("busy", lane="interactive", owner="b", threads=3)
    check = job("check", lane="interactive", owner="c")
    paused = job("paused", lane="interactive", owner="p", state="suspended", assigned=1, threads=1)
    jobs = [held, busy, check, paused]
    # One thread is free and it asks for two: it waits, and nothing starts or resumes with the
    # thread it waits for.
    assert plan(jobs, machine(threads=4), NOW) == []
    # Two are free: it has them, and nothing is left for the others.
    busy.assigned = 2
    assert plan(jobs, machine(threads=4), NOW) == [Action("regain", "waiter", 2, "slot_taken")]
    # What it leaves is other work's, suspended work first.
    busy.assigned = 1
    assert [(action.kind, action.job_id) for action in plan(jobs, machine(threads=4), NOW)] == [
        ("regain", "waiter"), ("resume", "paused")]
    # One that only waits for its slot asks for nothing yet.
    held.regains = None
    assert [(action.kind, action.job_id) for action in plan(jobs, machine(threads=4), NOW)] == [
        ("resume", "paused"), ("start", "check")]
    # After `regain_seconds` it takes them whatever is free, and nothing starts until the count
    # is within the machine again.
    busy.assigned, held.regains = 3, NOW - 30
    assert plan(jobs, machine(threads=4), NOW) == [Action("regain", "waiter", 2, "slot_taken")]
    assert plan(jobs, machine(threads=4), NOW, Policy(regain_seconds=60)) == []
    # Below the low watermark nothing new computes, a job with its slot neither.
    busy.assigned = 1
    assert plan(jobs, machine(threads=4, memory=2 * GIB), NOW) == []
    # Of two, the first in the queue is first.
    review = waiter("review", lent=1, regains=NOW - 1, owner="r", blocking=True)
    busy.assigned = 2
    held.regains = NOW - 1
    assert plan([held, review, busy], machine(threads=4), NOW) == [Action("regain", "review", 1, "slot_taken")]


def test_with_permits_a_job_whose_build_waits_for_a_slot_may_hold_no_thread():
    one = Policy(per_owner=9, compile_threads=1)
    review = running("review", blocking=True, owner="a", threads=1)
    review.threads = 4
    held = waiter("waiter", owner="b")
    held.threads = 4
    jobs = [review, held]
    demand = {"review": Demand(used=1, waiting=5)}
    # Of the two threads the validation holds one; the other is its waiting compile's, not kept
    # for a job that runs nothing.
    assert allowances(jobs, demand, 2, NOW, one) == ({"review": 2, "waiter": 0}, False, set())
    idle = Policy(per_owner=9, compile_threads=1, validation_idle_threads=8)
    assert idle_allowances(jobs, demand, {"review": 1, "waiter": 0}, 2, NOW, idle) == {"review": 2, "waiter": 0}
    # A decision made before its build began to wait gave it one: it holds none all the same.
    assert idle_allowances(jobs, demand, {"review": 1, "waiter": 1}, 2, NOW, idle) == {"review": 2, "waiter": 0}
    # Once it has the slot, the thread it asks for again is kept from the other's compiles,
    # for `plan` to give it back.
    held.regains = NOW
    assert allowances(jobs, demand, 2, NOW, one)[0] == {"review": 1, "waiter": 0}
    assert idle_allowances(jobs, demand, {"review": 1, "waiter": 0}, 2, NOW, idle) == {"review": 1, "waiter": 0}
    held.assigned = 0
    assert plan(jobs, machine(threads=2), NOW, one) == [Action("regain", "waiter", 1, "slot_taken")]
    # With its thread again it is a running job as any other.
    held.assigned, held.lent, held.regains = 1, 0, None
    assert allowances(jobs, demand, 2, NOW, one)[0] == {"review": 1, "waiter": 1}


def test_the_integrators_builds_take_the_thread_a_job_gave_back_while_it_waits_for_a_slot():
    batch = running("batch", lane="integrator", owner="integrator", threads=1)
    batch.threads = 32
    others = [running(f"review{n}", blocking=True, owner=f"a{n}", threads=1) for n in range(6)]
    for other in others:
        other.threads = 4
    held = waiter("waiter", owner="w")
    held.threads = 4
    jobs = [batch, *others, held]
    demand = {"batch": Demand(used=10, waiting=22, overdue=0),
              **{other.id: Demand(used=n % 3, waiting=2) for n, other in enumerate(others)}}
    first = Policy(per_owner=9, integrator_first=True)
    # As without the waiting job (test_with_integrator_first_its_overdue_compiles_...): it counts
    # for nothing, where as a running job with its one thread it left the Integrator 23.
    allowed, has_machine, _ = allowances(jobs, demand, 32, NOW, first)
    assert not has_machine and allowed["batch"] == 24 and allowed["waiter"] == 0
    assert [allowed[other.id] for other in others] == [1, 1, 2, 1, 1, 2]
    demand["batch"] = Demand(used=10, waiting=22, overdue=4)
    allowed, has_machine, _ = allowances(jobs, demand, 32, NOW, first)
    assert has_machine and allowed["batch"] == 26 and allowed["waiter"] == 0
    # While it has the machine nothing is kept from it, the thread of a job that has its slot
    # neither: that job has its thread after `regain_seconds`, as every running job has one.
    held.regains = NOW - 5
    assert allowances(jobs, demand, 32, NOW, first)[0]["batch"] == 26
    spare = Policy(per_owner=9, integrator_first=True, integrator_spare_threads=8)
    assert allowances(jobs, demand, 32, NOW, spare)[0]["waiter"] == 0
