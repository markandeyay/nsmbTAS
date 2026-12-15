"""Admission as a pure function, and seeded random walks that check the invariants after every step."""
import collections
import random
import unittest

from sched_support import HOUR, MINUTE, SchedCase
from src.nsmbsched.admission import Snapshot, wait_reason
from src.nsmbsched.artifacts import seal
from src.nsmbsched.rules import Rejected, overlaps, sha256
from src.nsmbsched.scheduler import MAX_FAILURES


def spec(kind="local", provider=None, lead=None, tokens=None, scopes=()):
    return {"kind": kind, "provider": provider, "lead": lead, "scopes": list(scopes),
            "estimate": {} if tokens is None else {"tokens": tokens}}


def window(observed=1_000, spent=0, reserve=0, observed_ms=0, expires_ms=10_000, billing="included",
           unit="tokens"):
    return {"observed": observed, "spent": spent, "reserve": reserve, "observed_ms": observed_ms,
            "expires_ms": expires_ms, "billing": billing, "unit": unit}


def snapshot(**changes):
    base = dict(now_ms=1_000, host_ok=True, max_local=1, child_cap=0, delegation_owner="claude",
                open_specs=(), held_scopes=(), windows={}, holds={})
    return Snapshot(**{**base, **changes})


class PureAdmissionTests(unittest.TestCase):
    """Each row names one reason a job waits. No database, clock or process is involved."""

    def test_decision_table(self):
        cli, helper = spec("cli", "claude", tokens=400), spec("cli", "claude", lead="claude", tokens=400)
        ok = {"claude": [window()]}
        rows = [
            (None, spec(), [], snapshot()),
            (None, spec(), ["accepted"], snapshot()),
            ("dependency_unmet", spec(), ["accepted", "queued"], snapshot()),
            ("dependency_failed", spec(), ["queued", "rejected"], snapshot()),
            ("scope_conflict", spec(scopes=["a/b"]), [], snapshot(held_scopes=("a",))),
            (None, spec(scopes=["a/b"]), [], snapshot(held_scopes=("a/bc", "b"))),
            ("host_resources", spec(), [], snapshot(host_ok=False)),
            ("worker_limit", spec(), [], snapshot(open_specs=(spec(),))),
            (None, spec(), [], snapshot(open_specs=(cli,))),
            ("capacity_unknown", cli, [], snapshot()),
            (None, cli, [], snapshot(windows=ok)),
            ("host_resources", cli, [], snapshot(windows=ok, host_ok=False)),
            ("provider_busy", cli, [], snapshot(windows=ok, open_specs=(cli,))),
            (None, cli, [], snapshot(windows=ok, open_specs=(spec("cli", "codex", tokens=900),))),
            ("budget_exceeded", cli, [], snapshot(windows={"claude": [window(observed=399)]})),
            ("budget_exceeded", cli, [], snapshot(windows={"claude": [window(spent=601)]})),
            ("budget_exceeded", cli, [], snapshot(windows={"claude": [window(reserve=601)]})),
            ("budget_exceeded", cli, [], snapshot(windows={"claude": [window(), window(observed=1)]})),
            ("capacity_stale", cli, [], snapshot(windows={"claude": [window(expires_ms=1_000)]})),
            ("billing_not_included", cli, [], snapshot(windows={"claude": [window(billing="chargeable")]})),
            ("capacity_unknown", cli, [], snapshot(windows={"claude": [window(observed=None)]})),
            ("unit_mismatch", cli, [], snapshot(windows={"claude": [window(unit="percent")]})),
            ("provider_suspended:auth", cli, [], snapshot(
                windows=ok, holds={"claude": [{"reason": "auth", "until_ms": None}]})),
            ("provider_suspended:quota", cli, [], snapshot(
                windows=ok, holds={"claude": [{"reason": "quota", "until_ms": 1_001}]})),
            ("capacity_stale", cli, [], snapshot(
                windows=ok, holds={"claude": [{"reason": "quota", "until_ms": 1_000}]})),
            (None, cli, [], snapshot(windows={"claude": [window(observed_ms=1_000)]},
                                     holds={"claude": [{"reason": "quota", "until_ms": 1_000}]})),
            (None, cli, [], snapshot(windows=ok, holds={"codex": [{"reason": "auth", "until_ms": None}]})),
            ("no_child_slot", helper, [], snapshot(windows=ok)),
            (None, helper, [], snapshot(windows=ok, child_cap=1)),
            ("no_child_slot", helper, [], snapshot(windows=ok, child_cap=1, open_specs=(
                spec("cli", "codex", lead="claude", tokens=1),))),
            ("not_delegation_owner", helper, [], snapshot(windows=ok, child_cap=1, delegation_owner="codex")),
            ("budget_exceeded", helper, [], snapshot(
                windows=ok, child_cap=2, open_specs=(spec("cli", "claude", lead="claude", tokens=601),))),
        ]
        for number, (expected, job, dependencies, snap) in enumerate(rows):
            with self.subTest(row=number, expected=expected):
                self.assertEqual(wait_reason(job, dependencies, snap), expected)


SCOPES = ("a", "a/b", "a/c", "b", "b/d/e", "c")
PROVIDERS = ("claude", "codex")
# The walks must keep reaching these, or they have gone shallow and prove little.
REQUIRED_EVENTS = {
    "leased", "waiting", "completed", "reconciled", "completion_rejected", "attempt_failed", "released",
    "closure_unconfirmed", "closure_confirmed", "artifact_refused", "provider_held", "accepted", "rejected",
    "requeued", "cancelled", "stop_requested", "delegation_transferred",
}
REQUIRED_REASONS = {
    "dependency_unmet", "dependency_failed", "scope_conflict", "worker_limit", "provider_busy",
    "no_child_slot", "not_delegation_owner", "capacity_unknown", "capacity_stale", "budget_exceeded",
    "billing_not_included", "provider_suspended:quota", "provider_suspended:auth", "quota", "stale_attempt", "lease_expired", "artifact_missing",
    "artifact_invalid", "cancelled", "retries_exhausted", "repeated_deterministic_failure",
}


class RandomWalkTests(SchedCase):
    """Thousands of arbitrary interleavings. The same seed always takes the same walk."""

    MAX_LOCAL = 2
    MAX_JOBS = 45

    def setUp(self):
        super().setUp()
        self.coverage = collections.Counter()

    def walk(self, seed, steps):
        rng = random.Random(seed)
        scheduler = self.open(self.root / f"seed-{seed}", max_local=self.MAX_LOCAL)
        jobs, live, retired, seen = [], [], [], {}
        for provider in PROVIDERS:  # start with known capacity so model jobs take part from the first step
            scheduler.observe(provider, "five_hour", "tokens", 9_000, billing="included", ttl_ms=24 * HOUR)
        scheduler.set_child_cap(1)

        def some(items):
            return rng.choice(items) if items else None

        def pick(wanted):
            """Usually a job the action can apply to, sometimes any job, so refusals are walked too."""
            fitting = [j["job_id"] for j in scheduler.status()["jobs"] if wanted(j)]
            return some(fitting) if fitting and rng.random() < 0.8 else some(jobs)

        def submit():
            if len(jobs) >= self.MAX_JOBS:
                return
            name = f"r{len(jobs)}"
            scopes = rng.sample(SCOPES, rng.choice((0, 0, 1, 2)))
            depends = rng.sample(jobs, min(len(jobs), rng.choice((0, 0, 0, 0, 1))))
            if rng.random() < 0.5:
                jobs.append(scheduler.submit(name, {"n": len(jobs)}, scopes=scopes, depends_on=depends))
            else:
                jobs.append(scheduler.submit(
                    name, {"n": len(jobs)}, kind="cli", provider=rng.choice(PROVIDERS),
                    estimate={"tokens": rng.randrange(50, 600)}, scopes=scopes, depends_on=depends,
                    lead=rng.choice((None, None, "claude", "codex")), timeout_ms=rng.choice((MINUTE, HOUR))))

        def lease():
            before = scheduler.status()
            granted = scheduler.lease(f"w{rng.randrange(3)}", kinds=rng.choice((("local",), ("cli",))))
            if granted is None:
                return
            self.assertIsNone(before["stopped"], "leased while stopped")
            after = scheduler.status()
            job = next(j for j in after["jobs"] if j["job_id"] == granted.job_id)
            if job["lead"] is not None:
                self.assertEqual(job["lead"], after["delegation_owner"])
                self.assertLessEqual(after["children_open"], after["child_cap"])
            for item in after["windows"]:
                if item["provider"] == job["provider"]:
                    self.assertGreaterEqual(item["available"], 0, "leased beyond the budget")
                    self.assertEqual(item["billing"], "included")
            live.append(granted)

        def finish(action):
            granted = some(live)
            if granted is None:
                return
            if action == "heartbeat":
                scheduler.heartbeat(granted)
                return
            live.remove(granted)
            retired.append(granted)
            if action == "complete":
                luck = rng.random()
                if luck < 0.8:
                    seal(granted, {"walk": seed})
                elif luck < 0.9 and not granted.output_path.exists():
                    granted.output_path.parent.mkdir(parents=True, exist_ok=True)
                    granted.output_path.write_bytes(b"{" * rng.randrange(1, 50))
                scheduler.complete(granted, used=rng.choice((None, {"tokens": rng.randrange(40)})))
            elif action == "fail":
                kinds = ["transient", "deterministic", "deterministic"]
                if granted.provider:
                    kinds = ["transient", "deterministic", "quota", "quota", "quota", "auth", "policy",
                             "unknown_charge"]
                scheduler.fail(granted, rng.choice(kinds),
                               reset_ms=rng.choice((None, self.clock.now_ms() + rng.randrange(-HOUR, HOUR))))
            else:
                scheduler.release(granted)

        def abandon():
            """The worker vanishes: it may or may not have sealed its output first."""
            granted = some(live)
            if granted is None:
                return
            live.remove(granted)
            retired.append(granted)
            if rng.random() < 0.5:
                seal(granted, {"walk": seed})

        def replay():
            old = some(retired)
            if old is None:
                return
            job = self.job(scheduler, old.job_id)
            current = (job["attempt"], job["owner"]) == (old.attempt, old.worker)
            try:
                outcome = scheduler.complete(old)
            except Rejected:
                return
            self.assertTrue(current and outcome in ("duplicate", "committed"),
                            f"a superseded lease changed the job: {outcome}")

        def observe():
            scheduler.observe(rng.choice(PROVIDERS), rng.choice(("five_hour", "weekly")), "tokens",
                              rng.choice((None, 300, 5_000, 9_000, 9_000)), reserve=rng.choice((0, 200)),
                              billing=rng.choice(["included"] * 9 + ["chargeable"]),
                              ttl_ms=rng.choice((MINUTE, HOUR, 24 * HOUR)))

        def review():
            job_id = pick(lambda j: j["status"] == "awaiting_review")
            if job_id:
                scheduler.review(job_id, "reviewer", rng.random() < 0.75)

        def confirm():
            job_id = pick(lambda j: j["attempt_open"] and j["status"] not in ("leased", "running"))
            if job_id:
                scheduler.confirm_closed(job_id, self.job(scheduler, job_id)["attempt"])

        def requeue():
            job_id = pick(lambda j: j["status"] in ("blocked", "rejected") and not j["attempt_open"])
            if job_id:
                scheduler.requeue(job_id)

        actions = [
            (8, submit), (30, lease), (16, lambda: finish("complete")), (6, lambda: finish("fail")),
            (2, lambda: finish("release")), (5, lambda: finish("heartbeat")), (3, abandon), (5, replay),
            (6, observe), (12, review), (6, confirm), (4, requeue),
            (1, lambda: scheduler.cancel(some(jobs)) if jobs else None),
            (8, lambda: self.clock.advance(rng.choice((1_000, 30_000, MINUTE, 5 * MINUTE)))),
            (4, scheduler.recover), (1, scheduler.stop), (4, scheduler.resume),
            (2, lambda: scheduler.set_child_cap(rng.choice((0, 1, 2, 2)))),
            (1, lambda: scheduler.transfer_delegation(rng.choice(PROVIDERS))),
            (2, lambda: scheduler.resume_provider(rng.choice(PROVIDERS))),
        ]
        weights, calls = zip(*actions)
        for step in range(steps):
            try:
                rng.choices(calls, weights)[0]()
            except Rejected:
                pass  # refusals are expected; what matters is the state they leave behind
            with self.subTest(seed=seed, step=step):
                self.check(scheduler, seen)
        self.audit(scheduler)
        return scheduler

    def check(self, scheduler, seen):
        status = scheduler.status()
        jobs = status["jobs"]
        holding = [j for j in jobs if j["attempt_open"] or j["status"] == "awaiting_review"]
        for index, one in enumerate(holding):
            for other in holding[index + 1:]:
                clash = [(a, b) for a in one["scopes"] for b in other["scopes"] if overlaps(a, b)]
                self.assertEqual(clash, [], "two holders share a write scope")
        running = [j for j in jobs if j["attempt_open"]]
        self.assertLessEqual(sum(j["kind"] == "local" for j in running), self.MAX_LOCAL)
        for provider in PROVIDERS:
            top_level = [j for j in running if j["provider"] == provider and j["lead"] is None]
            self.assertLessEqual(len(top_level), 1, "two top-level jobs on one provider")
        self.assertEqual(status["children_open"], sum(j["lead"] is not None for j in running))
        for job in jobs:
            if job["status"] in ("leased", "running"):
                self.assertTrue(job["attempt_open"])
            if job["attempt_open"]:
                self.assertIn(job["status"], ("leased", "running", "blocked", "cancelled"))
            if job["status"] in ("awaiting_review", "accepted"):
                self.assertIsNotNone(job["output_sha256"])
            self.assertLessEqual(job["failures"], MAX_FAILURES)
            self.assertGreaterEqual(job["attempt"], seen.get(job["job_id"], 0), "an attempt number went back")
            seen[job["job_id"]] = job["attempt"]

    def audit(self, scheduler):
        """End of walk: the history agrees with the state, and accepted work has its evidence."""
        history = scheduler.events(limit=10**6)
        jobs = {job["job_id"]: job for job in scheduler.status()["jobs"]}
        for job in jobs.values():
            mine = [e for e in history if e["job_id"] == job["job_id"]]
            self.assertEqual(sum(e["type"] == "leased" for e in mine), job["attempt"])
            commits = [e["attempt"] for e in mine if e["type"] in ("completed", "reconciled")]
            self.assertEqual(len(commits), len(set(commits)), "an attempt committed twice")
            if job["attempt"]:
                self.assertEqual({jobs[d]["status"] for d in job["depends_on"]} - {"accepted"}, set(),
                                 "leased before its dependencies were accepted")
            if job["status"] == "accepted":
                path = scheduler.root / "outputs" / job["job_id"] / f"{job['attempt']}.json"
                self.assertEqual(sha256(path.read_bytes()), job["output_sha256"])
        for event in history:
            self.coverage[event["type"]] += 1
            for key in ("reason", "failure"):
                if key in event:
                    self.coverage[event[key]] += 1

    def test_invariants_hold_on_seeded_walks(self):
        for seed in range(16):
            self.walk(seed, 500)
        self.assertEqual(REQUIRED_EVENTS - set(self.coverage), set(), "the walks no longer reach these")
        self.assertEqual(REQUIRED_REASONS - set(self.coverage), set(), "the walks no longer reach these")
        self.assertGreater(self.coverage["accepted"], 100)

    def test_a_walk_is_reproducible(self):
        def trace(scheduler):
            return [(e["type"], e["attempt"]) for e in scheduler.events(limit=10**6)]

        first = trace(self.walk(99, 150))
        self.root = self.root / "again"
        self.clock = type(self.clock)(1_000_000)
        self.assertEqual(trace(self.walk(99, 150)), first)


if __name__ == "__main__":
    unittest.main()
