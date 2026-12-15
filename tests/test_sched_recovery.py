"""Forced interruption, stale attempts, bounded retries and failure isolation."""
import dataclasses
import unittest

from sched_support import MINUTE, SchedCase
from src.nsmbsched.artifacts import seal
from src.nsmbsched.fakes import kill_worker_at, run_fake_worker
from src.nsmbsched.rules import MAX_ARTIFACT


class ForcedInterruptionTests(SchedCase):
    """A real child process is killed, then a new Scheduler instance recovers."""

    def interrupted(self, point):
        with self.open() as first:
            job_id = first.submit("req-crash", {"n": 7})
        report = kill_worker_at(self.root, self.clock.now_ms(), point)
        self.assertEqual((report["job_id"], report["attempt"], report["point"]), (job_id, 1, point))
        self.assertNotIn(report["exit_code"], (0, 3), "child must die by the kill, not by itself")
        return self.open(), job_id

    def after_expiry(self, scheduler, job_id):
        self.clock.advance(3 * MINUTE)
        scheduler.recover()
        self.clock.advance(MINUTE)
        run_fake_worker(scheduler)
        return self.job(scheduler, job_id)

    def test_killed_before_output_is_retried_once(self):
        scheduler, job_id = self.interrupted("after_lease")
        self.assertEqual(self.state(scheduler, job_id), ("leased", None))
        self.assertIsNone(scheduler.lease("too-early"), "a live lease must not be reassigned")
        job = self.after_expiry(scheduler, job_id)
        self.assertEqual((job["status"], job["attempt"], job["failures"]), ("awaiting_review", 2, 1))
        self.assertEqual(self.results(scheduler, job_id), ["completed"])

    def test_killed_with_only_a_partial_file_is_retried_and_the_partial_is_kept(self):
        scheduler, job_id = self.interrupted("partial_only")
        job = self.after_expiry(scheduler, job_id)
        self.assertEqual((job["status"], job["attempt"]), ("awaiting_review", 2))
        leftovers = sorted(path.name for path in (self.root / "outputs" / job_id).iterdir())
        self.assertEqual(leftovers, ["1.json.dead.partial", "2.json"], "nothing is deleted on recovery")

    def test_killed_after_output_is_reconciled_without_rerun(self):
        scheduler, job_id = self.interrupted("after_artifact")
        job = self.after_expiry(scheduler, job_id)
        self.assertEqual((job["status"], job["attempt"], job["failures"]), ("awaiting_review", 1, 0))
        self.assertEqual(self.results(scheduler, job_id), ["reconciled"])

    def test_killed_inside_the_commit_leaves_no_partial_state(self):
        scheduler, job_id = self.interrupted("mid_commit")
        self.assertEqual(self.state(scheduler, job_id), ("leased", None), "an uncommitted update survived")
        self.assertEqual(self.results(scheduler, job_id), [])
        scheduler.stop()  # the dead process no longer holds the write lock
        scheduler.resume()
        job = self.after_expiry(scheduler, job_id)
        self.assertEqual((job["status"], job["attempt"]), ("awaiting_review", 1))
        self.assertEqual(self.results(scheduler, job_id), ["reconciled"])

    def test_a_witnessed_exit_is_recovered_without_waiting_for_the_lease(self):
        scheduler, job_id = self.interrupted("after_artifact")
        self.assertEqual(scheduler.confirm_closed(job_id, 1), "awaiting_review")
        self.assertEqual(self.results(scheduler, job_id), ["reconciled"])
        self.assertRejected("not_awaiting_closure", scheduler.confirm_closed, job_id, 1)

    def test_a_witnessed_exit_without_output_goes_back_to_the_queue(self):
        scheduler, job_id = self.interrupted("after_lease")
        self.assertRejected("not_awaiting_closure", scheduler.confirm_closed, job_id, 2)
        self.assertEqual(scheduler.confirm_closed(job_id, 1), "queued")
        self.clock.advance(30_000)
        self.assertEqual(run_fake_worker(scheduler)[1], "committed")
        self.assertEqual(self.job(scheduler, job_id)["attempt"], 2)


class StaleAttemptTests(SchedCase):
    def reassigned(self, scheduler):
        old = scheduler.lease("worker-a")
        self.clock.advance(3 * MINUTE)
        scheduler.recover()
        self.clock.advance(MINUTE)
        new = scheduler.lease("worker-b")
        self.assertEqual((old.attempt, new.attempt), (1, 2))
        return old, new

    def test_stale_completion_is_rejected_after_reassignment(self):
        scheduler = self.open()
        job_id = scheduler.submit("req-stale", {"n": 1})
        old, new = self.reassigned(scheduler)

        seal(old, {"from": "a"})
        for call in (scheduler.complete, scheduler.heartbeat, scheduler.release):
            self.assertRejected("stale_attempt", call, old)
        self.assertRejected("stale_attempt", scheduler.fail, old, "transient")
        self.assertEqual(self.state(scheduler, job_id), ("leased", None))

        seal(new, {"from": "b"})
        self.assertEqual(scheduler.complete(new), "committed")
        self.assertEqual(self.job(scheduler, job_id)["owner"], "worker-b")
        self.assertRejected("stale_attempt", scheduler.complete, old)
        rejected = [e for e in scheduler.events(job_id) if e["type"] == "completion_rejected"]
        self.assertEqual({(e["attempt"], e["reason"]) for e in rejected}, {(1, "stale_attempt")})

    def test_fencing_does_not_depend_on_the_clock(self):
        scheduler = self.open()
        scheduler.submit("req-clock", {})
        old, new = self.reassigned(scheduler)
        seal(old, {"from": "a"})
        self.clock.step_to(self.clock.now_ms() - 10 * MINUTE)  # back to when the old lease was live
        self.assertRejected("stale_attempt", scheduler.complete, old)
        self.assertEqual(scheduler.heartbeat(new), "ok")

    def test_a_wrong_worker_name_cannot_use_the_attempt(self):
        scheduler = self.open()
        scheduler.submit("req-a", {})
        lease = scheduler.lease("worker-a")
        seal(lease, {})
        impostor = dataclasses.replace(lease, worker="worker-b")
        self.assertRejected("stale_attempt", scheduler.complete, impostor)

    def test_expired_lease_is_rejected_even_before_any_sweep(self):
        scheduler = self.open()
        job_id = scheduler.submit("req-late", {})
        lease = scheduler.lease("worker-a")
        seal(lease, {"late": True})
        self.clock.advance(2 * MINUTE)  # exactly at expiry
        self.assertRejected("lease_expired", scheduler.complete, lease)
        self.assertEqual(self.state(scheduler, job_id), ("leased", None))

    def test_heartbeat_renews_but_never_past_the_deadline(self):
        scheduler = self.open()
        scheduler.submit("req-long", {}, timeout_ms=5 * MINUTE)
        lease = scheduler.lease("worker-a")
        for _ in range(4):
            self.clock.advance(MINUTE)
            self.assertEqual(scheduler.heartbeat(lease), "ok")
        self.clock.advance(MINUTE)
        self.assertRejected("lease_expired", scheduler.heartbeat, lease)

    def test_a_deadline_shorter_than_the_lease_ends_the_lease(self):
        scheduler = self.open()
        job_id = scheduler.submit("req-short", {}, timeout_ms=MINUTE)
        lease = scheduler.lease("worker-a")
        self.assertEqual(lease.deadline_ms, self.clock.now_ms() + MINUTE)
        seal(lease, {})
        self.clock.advance(MINUTE)
        self.assertRejected("lease_expired", scheduler.complete, lease)
        self.assertEqual(dict(scheduler.recover()), {job_id: "awaiting_review"})

    def test_a_long_sleep_expires_everything_and_recovers(self):
        scheduler = self.open(max_local=3)
        jobs = [scheduler.submit(f"req-{n}", {}) for n in range(3)]
        leases = [scheduler.lease(f"w{n}") for n in range(3)]
        seal(leases[0], {"done": True})
        self.clock.advance(9 * 60 * MINUTE)  # the laptop slept
        scheduler.recover()
        self.assertEqual([self.job(scheduler, j)["status"] for j in jobs],
                         ["awaiting_review", "queued", "queued"])


class BoundedRetryTests(SchedCase):
    def attempt(self, scheduler, failure):
        lease = scheduler.lease("worker")
        return None if lease is None else scheduler.fail(lease, failure)

    def test_transient_failures_back_off_then_block(self):
        scheduler = self.open()
        job_id = scheduler.submit("req-flaky", {})
        self.assertEqual(self.attempt(scheduler, "transient"), "queued")
        self.clock.advance(29_999)
        self.assertIsNone(scheduler.lease("worker"), "first backoff is 30 s")
        self.clock.advance(1)
        self.assertEqual(self.attempt(scheduler, "transient"), "queued")
        self.clock.advance(119_999)
        self.assertIsNone(scheduler.lease("worker"), "second backoff is 120 s")
        self.clock.advance(1)
        self.assertEqual(self.attempt(scheduler, "transient"), "blocked")
        self.clock.advance(60 * MINUTE)
        self.assertIsNone(scheduler.lease("worker"))
        job = self.job(scheduler, job_id)
        self.assertEqual((job["attempt"], job["reason"]), (3, "retries_exhausted"))

    def test_a_worker_that_always_dies_is_bounded_too(self):
        scheduler = self.open()
        job_id = scheduler.submit("req-hang", {})
        leases = 0
        for _ in range(10):
            leases += scheduler.lease("worker") is not None
            self.clock.advance(5 * MINUTE)
            scheduler.recover()
        self.assertEqual(leases, 3)
        self.assertEqual(self.state(scheduler, job_id), ("blocked", "retries_exhausted"))

    def test_repeated_deterministic_failure_blocks_early(self):
        scheduler = self.open()
        job_id = scheduler.submit("req-bug", {})
        self.assertEqual(self.attempt(scheduler, "deterministic"), "queued")
        self.clock.advance(MINUTE)
        self.assertEqual(self.attempt(scheduler, "deterministic"), "blocked")
        self.assertEqual(self.state(scheduler, job_id), ("blocked", "repeated_deterministic_failure"))

    def test_the_owner_can_requeue_a_blocked_job_with_a_fresh_budget(self):
        scheduler = self.open()
        job_id = scheduler.submit("req-bug", {})
        self.assertRejected("not_requeueable", scheduler.requeue, job_id)
        self.attempt(scheduler, "deterministic")
        self.clock.advance(MINUTE)
        self.attempt(scheduler, "deterministic")
        self.assertEqual(scheduler.requeue(job_id), "queued")
        self.assertEqual(run_fake_worker(scheduler)[1], "committed")
        job = self.job(scheduler, job_id)
        self.assertEqual((job["status"], job["attempt"], job["failures"]), ("awaiting_review", 3, 0))

    def test_completion_without_an_artifact_is_refused(self):
        scheduler = self.open()
        scheduler.submit("req-empty", {})
        self.assertRejected("artifact_missing", scheduler.complete, scheduler.lease("worker"))

    def test_unknown_failure_kinds_and_bad_usage_are_input_errors(self):
        scheduler = self.open()
        scheduler.submit("req-a", {})
        lease = scheduler.lease("worker")
        for call in (lambda: scheduler.fail(lease, "cosmic_ray"),
                     lambda: scheduler.fail(lease, "quota"),  # a local job has no provider
                     lambda: scheduler.complete(lease, used={"tokens": -1}),
                     lambda: scheduler.fail(lease, "transient", used={"tokens": 1.5})):
            with self.assertRaises(ValueError):
                call()
        self.assertEqual(scheduler.heartbeat(lease), "ok", "the refused calls changed nothing")


class ArtifactTests(SchedCase):
    def expire(self, scheduler):
        self.clock.advance(3 * MINUTE)
        return dict(scheduler.recover())

    def test_corrupt_artifact_is_refused_kept_and_the_job_retried(self):
        scheduler = self.open()
        job_id = scheduler.submit("req-corrupt", {})
        lease = scheduler.lease("worker")
        lease.output_path.parent.mkdir(parents=True)
        lease.output_path.write_bytes(b'{"schema": "1.0", "job_id"')
        self.assertRejected("artifact_invalid", scheduler.complete, lease)
        self.assertEqual(self.expire(scheduler), {job_id: "queued"})
        self.assertEqual(lease.output_path.read_bytes(), b'{"schema": "1.0", "job_id"', "evidence preserved")
        self.assertIn("artifact_refused", self.types(scheduler, job_id))

    def test_an_artifact_from_another_attempt_or_request_is_refused(self):
        scheduler = self.open(max_local=2)
        scheduler.submit("req-one", {"n": 1})
        scheduler.submit("req-two", {"n": 2})
        one, two = scheduler.lease("w1"), scheduler.lease("w2")
        seal(one, {"attempt": 1})
        first_attempt = one.output_path.read_bytes()
        two.output_path.parent.mkdir(parents=True)

        two.output_path.write_bytes(first_attempt)  # another request's sealed output
        self.assertRejected("artifact_invalid", scheduler.complete, two)

        scheduler.fail(one, "transient")
        self.clock.advance(MINUTE)
        scheduler.fail(two, "transient")
        retry = scheduler.lease("w1")
        self.assertEqual((retry.request_id, retry.attempt), ("req-one", 2))
        retry.output_path.write_bytes(first_attempt)  # the earlier attempt's output
        self.assertRejected("artifact_invalid", scheduler.complete, retry)
        retry.output_path.write_bytes(first_attempt.replace(b'"attempt":1', b'"attempt":true'))
        self.assertRejected("artifact_invalid", scheduler.complete, retry)

    def test_an_artifact_must_name_the_exact_request_it_answers(self):
        scheduler = self.open()
        scheduler.submit("req-one", {"n": 1})
        lease = scheduler.lease("worker")
        seal(lease, {"ok": True})
        sealed = lease.output_path.read_bytes()
        self.assertIn(lease.request_sha256.encode(), sealed)
        lease.output_path.write_bytes(sealed.replace(lease.request_sha256.encode(), b"0" * 64))
        self.assertRejected("artifact_invalid", scheduler.complete, lease)
        lease.output_path.write_bytes(sealed)
        self.assertEqual(scheduler.complete(lease), "committed")

    def test_hostile_artifacts_cannot_stop_other_jobs(self):
        hostile = {
            "deep": b"[" * 200_000,
            "huge": b'{"pad":"' + b"x" * MAX_ARTIFACT + b'"}',
            "list": b"[1, 2, 3]",
            "binary": bytes(range(256)),
        }
        scheduler = self.open(max_local=len(hostile) + 1)
        bad = {name: scheduler.submit(f"req-{name}", {}) for name in hostile}
        good = scheduler.submit("req-good", {})
        for name, data in hostile.items():
            lease = scheduler.lease(f"w-{name}")
            lease.output_path.parent.mkdir(parents=True)
            lease.output_path.write_bytes(data)
        outcomes = self.expire(scheduler)
        self.assertEqual({outcomes[job] for job in bad.values()}, {"queued"})
        self.assertEqual(scheduler.lease("w-good").job_id, good)

    def test_unreadable_artifact_blocks_its_job_without_wedging_the_queue(self):
        scheduler = self.open()
        broken = scheduler.submit("req-broken", {})
        healthy = scheduler.submit("req-healthy", {})
        lease = scheduler.lease("worker")
        lease.output_path.mkdir(parents=True)  # a directory where a file belongs
        self.assertRejected("artifact_unreadable", scheduler.complete, lease)
        self.clock.advance(3 * MINUTE)
        self.assertEqual(scheduler.lease("worker").job_id, healthy)
        self.assertEqual(self.state(scheduler, broken), ("blocked", "artifact_unreadable"))
        self.assertFalse(self.job(scheduler, broken)["attempt_open"])

    def test_an_unexpected_error_settling_one_job_is_contained(self):
        scheduler = self.open(max_local=3)
        first, cursed, last = (scheduler.submit(f"req-{n}", {}) for n in range(3))
        for n in range(3):
            seal(scheduler.lease(f"w{n}"), {"n": n})
        digest = scheduler._digest

        def flaky(row):
            if row["job_id"] == cursed:
                raise RuntimeError("injected")
            return digest(row)

        scheduler._digest = flaky
        outcomes = self.expire(scheduler)
        self.assertEqual(outcomes, {first: "awaiting_review", cursed: "blocked", last: "awaiting_review"})
        self.assertEqual(self.state(scheduler, cursed), ("blocked", "recovery_error"))
        scheduler._digest = digest
        self.assertEqual(scheduler.requeue(cursed), "queued")


if __name__ == "__main__":
    unittest.main()
