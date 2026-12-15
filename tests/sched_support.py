"""Shared fixtures for scheduler tests. Synthetic data only."""
import tempfile
import unittest
from pathlib import Path

from src.nsmbsched.clock import FakeClock
from src.nsmbsched.fakes import fake_resources
from src.nsmbsched.rules import Rejected
from src.nsmbsched.scheduler import Scheduler

MINUTE = 60_000
HOUR = 60 * MINUTE


class SchedCase(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.clock = FakeClock(1_000_000)

    def open(self, root=None, **options):
        options.setdefault("resources", fake_resources)
        scheduler = Scheduler(root or self.root, self.clock, **options)
        self.addCleanup(scheduler.close)  # runs before the directory cleanup
        return scheduler

    def job(self, scheduler, job_id):
        return next(j for j in scheduler.status()["jobs"] if j["job_id"] == job_id)

    def state(self, scheduler, job_id):
        job = self.job(scheduler, job_id)
        return job["status"], job["reason"]

    def types(self, scheduler, job_id):
        return [event["type"] for event in scheduler.events(job_id)]

    def results(self, scheduler, job_id):
        return [kind for kind in self.types(scheduler, job_id) if kind in ("completed", "reconciled")]

    def assertRejected(self, reason, call, *args, **kwargs):
        with self.assertRaises(Rejected) as caught:
            call(*args, **kwargs)
        self.assertEqual(caught.exception.reason, reason)
