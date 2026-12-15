"""Offline success, idempotence, review, dependencies, write scopes, stop and job lifecycle."""
import socket
import sys
import unittest
from unittest import mock

from sched_support import MINUTE, SchedCase
from src.nsmbsched.artifacts import seal
from src.nsmbsched.fakes import fake_replay, run_fake_worker
from src.nsmbsched.rules import GIB, host_resources, sha256


def no_network(*args, **kwargs):
    raise AssertionError("network access attempted")


class OfflineAndIdempotenceTests(SchedCase):
    def test_offline_success_uses_no_socket(self):
        with mock.patch.object(socket, "socket", no_network), \
                mock.patch.object(socket, "create_connection", no_network):
            scheduler = self.open()
            job_id = scheduler.submit("req-ok", {"frames": 8})
            lease, outcome = run_fake_worker(scheduler)
        job = self.job(scheduler, job_id)
        self.assertEqual((outcome, job["status"], job["attempt"]), ("committed", "awaiting_review", 1))
        self.assertEqual(job["output_sha256"], sha256(lease.output_path.read_bytes()))

    def test_duplicate_completion_changes_nothing(self):
        scheduler = self.open()
        job_id = scheduler.submit("req-dup", {})
        lease, _ = run_fake_worker(scheduler)
        before, history = self.job(scheduler, job_id), scheduler.events()
        self.assertEqual(scheduler.complete(lease), "duplicate")
        self.assertEqual((self.job(scheduler, job_id), scheduler.events()), (before, history))

    def test_committed_output_cannot_be_replaced(self):
        scheduler = self.open()
        scheduler.submit("req-fixed", {})
        lease, _ = run_fake_worker(scheduler)
        seal(lease, fake_replay(lease.payload))  # sealing the same bytes again is harmless
        self.assertRejected("artifact_conflict", seal, lease, {"different": True})
        self.assertEqual([p.name for p in lease.output_path.parent.iterdir()], ["1.json"], "no stray files")
        lease.output_path.write_bytes(lease.output_path.read_bytes() + b" ")
        self.assertRejected("artifact_mismatch", scheduler.complete, lease)

    def test_resubmitting_a_request_is_idempotent(self):
        scheduler = self.open()
        first = scheduler.submit("req-same", {"n": 1})
        self.assertEqual(scheduler.submit("req-same", {"n": 1}), first)
        self.assertRejected("request_id_conflict", scheduler.submit, "req-same", {"n": 2})
        self.assertRejected("request_id_conflict", scheduler.submit, "req-same", {"n": 1}, scopes=["src"])
        self.assertEqual(len(scheduler.status()["jobs"]), 1)

    def test_malformed_requests_are_input_errors(self):
        scheduler = self.open()
        for arguments in (
                dict(request_id=""), dict(request_id=7), dict(payload={1, 2}), dict(kind="remote"),
                dict(timeout_ms=0), dict(timeout_ms=1.5), dict(provider="claude"), dict(lead="claude"),
                dict(kind="cli"), dict(kind="cli", provider="claude"),
                dict(kind="cli", provider="claude", estimate={"tokens": 0}),
                dict(kind="cli", provider="claude", estimate={"tokens": True}),
                dict(scopes="src"), dict(depends_on="abc"), dict(depends_on=[7])):
            with self.subTest(**arguments), self.assertRaises(ValueError):
                scheduler.submit(**{"request_id": "req", "payload": {}, **arguments})
        with self.assertRaises(ValueError):
            scheduler.lease("")
        with self.assertRaises(ValueError):
            scheduler.lease("worker", kinds="local")
        self.assertEqual(scheduler.status()["jobs"], [])


class ReviewAndDependencyTests(SchedCase):
    def test_dependency_waits_for_an_independent_accept(self):
        scheduler = self.open()
        first = scheduler.submit("req-a", {})
        second = scheduler.submit("req-b", {}, depends_on=[first])
        run_fake_worker(scheduler, "author")
        self.assertIsNone(run_fake_worker(scheduler))
        self.assertEqual(self.state(scheduler, second), ("queued", "dependency_unmet"))
        self.assertRejected("self_review", scheduler.review, first, "author", True)
        self.assertEqual(scheduler.review(first, "reviewer", True), "accepted")
        self.assertRejected("not_awaiting_review", scheduler.review, first, "reviewer", False)
        self.assertEqual(run_fake_worker(scheduler)[1], "committed")

    def test_rejected_once_then_accepted(self):
        scheduler = self.open()
        first = scheduler.submit("req-a", {})
        second = scheduler.submit("req-b", {}, depends_on=[first])
        run_fake_worker(scheduler, "author")
        self.assertEqual(scheduler.review(first, "reviewer", False), "rejected")
        self.assertIsNone(run_fake_worker(scheduler))
        self.assertEqual(self.state(scheduler, second), ("queued", "dependency_failed"))

        self.assertEqual(scheduler.requeue(first), "queued")
        lease, outcome = run_fake_worker(scheduler, "author")
        self.assertEqual((lease.attempt, outcome), (2, "committed"))
        self.assertEqual(scheduler.review(first, "reviewer", True), "accepted")
        self.assertEqual(run_fake_worker(scheduler)[0].job_id, second)
        self.assertEqual([t for t in self.types(scheduler, first) if t in ("rejected", "requeued", "accepted")],
                         ["rejected", "requeued", "accepted"])

    def test_tampered_artifact_cannot_be_accepted(self):
        scheduler = self.open()
        job_id = scheduler.submit("req-a", {})
        lease, _ = run_fake_worker(scheduler, "author")
        lease.output_path.write_bytes(
            lease.output_path.read_bytes().replace(b'"fake":true', b'"fake":1234'))
        self.assertRejected("artifact_mismatch", scheduler.review, job_id, "reviewer", True)
        self.assertEqual(self.state(scheduler, job_id), ("awaiting_review", None))

    def test_unknown_dependency_is_refused(self):
        scheduler = self.open()
        self.assertRejected("unknown_job", scheduler.submit, "req-a", {}, depends_on=["nope"])
        self.assertRejected("unknown_job", scheduler.submit, "req-a", {},
                            depends_on=(name for name in ["nope"]))  # a one-shot iterable is checked too
        self.assertEqual(scheduler.status()["jobs"], [])


class WriteScopeTests(SchedCase):
    def submit(self, scheduler, name, *scopes):
        return scheduler.submit(name, {}, scopes=scopes)

    def test_overlapping_scopes_never_run_together(self):
        scheduler = self.open(max_local=4)
        self.submit(scheduler, "parent", "src/engine")
        child = self.submit(scheduler, "child", "SRC\\Engine\\core.py")
        self.submit(scheduler, "sibling", "src/engine2")
        leased = [scheduler.lease(f"w{n}") for n in range(3)]
        self.assertEqual([x.request_id for x in leased if x], ["parent", "sibling"])
        self.assertEqual(self.state(scheduler, child), ("queued", "scope_conflict"))

    def test_scope_stays_held_until_review(self):
        scheduler = self.open()
        first = self.submit(scheduler, "first", "docs")
        self.submit(scheduler, "second", "docs/x.md")
        run_fake_worker(scheduler, "author")
        self.assertIsNone(scheduler.lease("other"))
        scheduler.review(first, "reviewer", False)
        self.assertEqual(scheduler.lease("other").request_id, "second")

    def test_a_timed_out_writer_keeps_its_scope_until_closure(self):
        scheduler = self.open(max_local=2)
        writer = self.submit(scheduler, "writer", "src/x")
        self.submit(scheduler, "next", "src/x/y.py")
        lease = scheduler.lease("w1")
        self.clock.advance(3 * MINUTE)
        self.assertIsNone(scheduler.lease("w2"), "nobody proved the first writer stopped")
        self.assertEqual(self.state(scheduler, writer), ("blocked", "closure_unconfirmed"))
        self.assertRejected("lease_expired", scheduler.complete, lease)
        self.assertEqual(scheduler.confirm_closed(writer, 1), "queued")
        self.assertEqual(scheduler.lease("w2").request_id, "next")

    def test_ambiguous_paths_are_refused(self):
        scheduler = self.open()
        for path in ("", ".", "../x", "a/../b", "/abs", "C:/x", "C:x", "a//b", "a/", "a./b", "a /b",
                     "a*", "PROGRA~1", "f.txt:stream", "caf\u00e9", 7):
            with self.subTest(path=path), self.assertRaises(ValueError):
                self.submit(scheduler, "bad", path)


class StopTests(SchedCase):
    def test_stop_persists_across_restart_and_recovery(self):
        with self.open() as first:
            job_id = first.submit("req-a", {})
            first.stop("operator")
        second = self.open()
        self.clock.advance(60 * MINUTE)
        second.recover()
        self.assertEqual(second.status()["stopped"], "operator")
        self.assertIsNone(second.lease("worker"))
        self.assertEqual(self.job(second, job_id)["attempt"], 0)
        second.resume()
        self.assertEqual(second.lease("worker").job_id, job_id)

    def test_stop_lets_finished_work_commit_but_renews_nothing(self):
        scheduler = self.open()
        job_id = scheduler.submit("req-a", {})
        lease = scheduler.lease("worker")
        scheduler.stop()
        self.clock.advance(MINUTE)
        self.assertEqual(scheduler.heartbeat(lease), "stop")
        seal(lease, fake_replay(lease.payload))
        self.assertEqual(scheduler.complete(lease), "committed")
        self.assertEqual(self.state(scheduler, job_id), ("awaiting_review", None))

    def test_stopping_is_not_a_job_failure(self):
        scheduler = self.open()
        job_id = scheduler.submit("req-a", {})
        for _ in range(5):  # more operator stops than the retry budget
            scheduler.stop()
            self.assertIsNone(run_fake_worker(scheduler))
            scheduler.resume()
            lease = scheduler.lease("worker")
            scheduler.stop()
            self.assertEqual(scheduler.heartbeat(lease), "stop")
            self.assertEqual(scheduler.release(lease), "queued")
            self.assertRejected("not_active", scheduler.release, lease)
        scheduler.resume()
        job = self.job(scheduler, job_id)
        self.assertEqual((job["status"], job["failures"], job["attempt"]), ("queued", 0, 5))
        self.assertEqual(run_fake_worker(scheduler)[1], "committed")


class LifecycleTests(SchedCase):
    def test_cancel_a_queued_job(self):
        scheduler = self.open()
        job_id = scheduler.submit("req-a", {})
        dependant = scheduler.submit("req-b", {}, depends_on=[job_id])
        self.assertEqual(scheduler.cancel(job_id, "superseded"), "cancelled")
        self.assertEqual(scheduler.cancel(job_id), "cancelled", "cancelling twice is harmless")
        self.assertIsNone(scheduler.lease("worker"))
        self.assertEqual(self.state(scheduler, job_id), ("cancelled", "superseded"))
        self.assertEqual(self.state(scheduler, dependant), ("queued", "dependency_failed"))

    def test_a_cancelled_running_job_keeps_its_slot_until_the_worker_is_gone(self):
        scheduler = self.open()
        job_id = scheduler.submit("req-a", {}, scopes=["src/a"])
        waiting = scheduler.submit("req-b", {}, scopes=["src/a/b"])
        lease = scheduler.lease("worker")
        scheduler.cancel(job_id)
        self.assertIsNone(scheduler.lease("other"))
        self.assertEqual(self.state(scheduler, waiting), ("queued", "scope_conflict"))
        self.clock.advance(60 * MINUTE)
        self.assertIsNone(scheduler.lease("other"), "time alone does not establish closure")
        for call in (scheduler.heartbeat, scheduler.complete):
            self.assertRejected("cancelled", call, lease)
        self.assertEqual(scheduler.release(lease), "cancelled")
        self.assertEqual(scheduler.lease("other").job_id, waiting)
        self.assertEqual(self.state(scheduler, job_id), ("cancelled", "operator"))

    def test_a_cancelled_job_whose_worker_died_is_closed_by_the_supervisor(self):
        scheduler = self.open()
        job_id = scheduler.submit("req-a", {})
        scheduler.submit("req-b", {})
        scheduler.lease("worker")
        scheduler.cancel(job_id)
        self.assertIsNone(scheduler.lease("other"))
        self.assertEqual(scheduler.confirm_closed(job_id, 1), "cancelled")
        self.assertEqual(scheduler.lease("other").request_id, "req-b")

    def test_a_cancelled_plain_job_frees_its_slot_when_its_lease_runs_out(self):
        scheduler = self.open()
        job_id = scheduler.submit("req-a", {})
        scheduler.submit("req-b", {})
        lease = scheduler.lease("worker")
        scheduler.cancel(job_id)
        self.clock.advance(2 * MINUTE - 1)
        self.assertIsNone(scheduler.lease("other"))
        self.clock.advance(1)
        self.assertEqual(scheduler.lease("other").request_id, "req-b")
        self.assertEqual(self.state(scheduler, job_id), ("cancelled", "operator"))
        self.assertFalse(self.job(scheduler, job_id)["attempt_open"])
        self.assertRejected("not_active", scheduler.release, lease)

    def test_withdrawing_a_candidate_frees_its_scope(self):
        scheduler = self.open()
        job_id = scheduler.submit("req-a", {}, scopes=["docs"])
        scheduler.submit("req-b", {}, scopes=["docs/x"])
        run_fake_worker(scheduler)
        scheduler.cancel(job_id)
        self.assertRejected("not_awaiting_review", scheduler.review, job_id, "reviewer", True)
        self.assertEqual(scheduler.lease("other").request_id, "req-b")

    def test_decided_jobs_cannot_be_cancelled_and_cancelled_jobs_cannot_be_requeued(self):
        scheduler = self.open()
        decided = scheduler.submit("req-a", {})
        withdrawn = scheduler.submit("req-b", {})
        run_fake_worker(scheduler, "author")
        scheduler.review(decided, "reviewer", True)
        self.assertRejected("already_decided", scheduler.cancel, decided)
        scheduler.cancel(withdrawn)
        self.assertRejected("not_requeueable", scheduler.requeue, withdrawn)
        self.assertRejected("unknown_job", scheduler.cancel, "nope")


class AdmissionTests(SchedCase):
    def test_one_local_worker_by_default(self):
        scheduler = self.open()
        scheduler.submit("req-a", {})
        second = scheduler.submit("req-b", {})
        self.assertIsNotNone(scheduler.lease("w1"))
        self.assertIsNone(scheduler.lease("w2"))
        self.assertEqual(self.state(scheduler, second), ("queued", "worker_limit"))

    def test_low_or_unknown_host_resources_block(self):
        samples = {
            "disk": (10 * GIB, 8 * GIB),  # the reserve leaves no room for 64 MiB of scratch
            "ram": (100 * GIB, 3 * GIB - 1),
            "unknown": None,
        }
        for name, sample in samples.items():
            with self.subTest(name):
                scheduler = self.open(self.root / name, resources=lambda root, s=sample: s)
                job_id = scheduler.submit(f"req-{name}", {})
                self.assertIsNone(scheduler.lease("worker"))
                self.assertEqual(self.state(scheduler, job_id), ("queued", "host_resources"))

    def test_the_host_is_sampled_once_per_lease_call(self):
        samples = []

        def counting(root):
            samples.append(root)
            return 100 * GIB, 8 * GIB

        scheduler = self.open(resources=counting)
        scheduler.submit("holder", {}, scopes=["src"])
        for n in range(50):
            scheduler.submit(f"req-{n}", {}, scopes=[f"src/{n}"])
        scheduler.lease("w1")
        del samples[:]
        self.assertIsNone(scheduler.lease("w2"))
        self.assertEqual(len(samples), 1)

    def test_wait_reasons_are_logged_once_per_change(self):
        scheduler = self.open()
        scheduler.submit("req-a", {})
        second = scheduler.submit("req-b", {})
        scheduler.lease("w1")
        for _ in range(5):
            scheduler.lease("w2")
        self.assertEqual(self.types(scheduler, second).count("waiting"), 1)

    @unittest.skipUnless(sys.platform == "win32", "Windows probe")
    def test_real_probe_reports_positive_integers(self):
        disk_free, ram_available = host_resources(self.root)
        self.assertGreater(disk_free, 0)
        self.assertGreater(ram_available, 0)


if __name__ == "__main__":
    unittest.main()
