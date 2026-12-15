"""The database itself: schema versions, damage, contention between processes, and the CLI."""
import json
import sqlite3
import subprocess
import sys
import threading
import unittest
from unittest import mock

from sched_support import SchedCase
from src.nsmbsched.fakes import REPO, fake_resources, race_workers, run_fake_worker
from src.nsmbsched.rules import Rejected
from src.nsmbsched.scheduler import Scheduler
from src.nsmbsched.store import MIGRATIONS


class SchemaTests(SchedCase):
    def raw(self):
        db = sqlite3.connect(self.root / "scheduler.db", isolation_level=None)
        self.addCleanup(db.close)
        return db

    def refused(self, reason):
        with self.assertRaises(Rejected) as caught:
            Scheduler(self.root, self.clock, resources=fake_resources)
        self.assertEqual(caught.exception.reason, reason)

    def test_a_new_database_is_durable_strict_and_versioned(self):
        self.open().close()
        db = self.raw()
        self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], len(MIGRATIONS))
        self.assertEqual(db.execute("PRAGMA journal_mode").fetchone()[0], "wal")
        self.assertEqual(db.execute("PRAGMA integrity_check").fetchone()[0], "ok")
        with self.assertRaises(sqlite3.IntegrityError):  # the table itself refuses an impossible row
            db.execute("INSERT INTO jobs(job_id, request_id, spec, scoped, status, attempt_open) "
                       "VALUES('j', 'r', '{}', 0, 'accepted', 1)")
        with self.assertRaises(sqlite3.IntegrityError):
            db.execute("INSERT INTO jobs(job_id, request_id, spec, scoped, status) "
                       "VALUES('j', 'r', '{}', 0, 'leased')")

    def test_reopening_keeps_everything(self):
        with self.open() as first:
            job_id = first.submit("req-a", {"n": 1})
            first.observe("claude", "weekly", "tokens", 5, billing="included", ttl_ms=1)
            first.set_child_cap(1)
        second = self.open()
        status = second.status()
        self.assertEqual([j["job_id"] for j in status["jobs"]], [job_id])
        self.assertEqual((status["child_cap"], status["windows"][0]["observed"]), (1, 5))

    def test_a_newer_database_is_refused_untouched(self):
        self.open().close()
        db = self.raw()
        db.execute(f"PRAGMA user_version={len(MIGRATIONS) + 1}")
        self.refused("incompatible_schema")
        self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], len(MIGRATIONS) + 1)

    def test_a_foreign_database_is_refused_untouched(self):
        db = self.raw()
        db.execute("CREATE TABLE jobs(something_else TEXT)")
        self.refused("incompatible_schema")
        self.assertEqual([r[0] for r in db.execute("SELECT name FROM sqlite_master")], ["jobs"])
        self.assertEqual(db.execute("PRAGMA journal_mode").fetchone()[0], "delete", "not even its mode changed")

    def test_a_damaged_database_is_refused_and_kept_byte_for_byte(self):
        damaged = b"this is not a database" * 100
        (self.root / "scheduler.db").write_bytes(damaged)
        self.refused("database_corrupt")
        self.assertEqual((self.root / "scheduler.db").read_bytes(), damaged)

    def test_a_failed_migration_leaves_the_version_unchanged(self):
        broken = MIGRATIONS + ("CREATE TABLE extra(a INTEGER) STRICT; CREATE TABLE jobs(clash TEXT)",)
        self.open().close()
        with mock.patch("src.nsmbsched.store.MIGRATIONS", broken):
            with self.assertRaises(sqlite3.OperationalError):
                Scheduler(self.root, self.clock, resources=fake_resources)
        db = self.raw()
        self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], len(MIGRATIONS))
        self.assertIsNone(db.execute("SELECT 1 FROM sqlite_master WHERE name='extra'").fetchone())
        self.open().close()  # still usable


class ContentionTests(SchedCase):
    def test_a_held_write_lock_is_a_structured_refusal_not_a_hang(self):
        scheduler = self.open(busy_ms=100)
        scheduler.submit("req-a", {})
        other = sqlite3.connect(self.root / "scheduler.db", isolation_level=None)
        self.addCleanup(other.close)
        other.execute("BEGIN IMMEDIATE")
        for call in (scheduler.stop, scheduler.recover, lambda: scheduler.lease("worker")):
            self.assertRejected("database_busy", call)
        self.assertEqual(len(scheduler.status()["jobs"]), 1, "readers are never blocked")
        other.execute("ROLLBACK")
        scheduler.stop()
        self.assertEqual(scheduler.status()["stopped"], "operator")

    def test_a_refused_call_leaves_the_connection_usable(self):
        scheduler = self.open()
        self.assertRejected("unknown_job", scheduler.review, "nope", "reviewer", True)
        with self.assertRaises(ValueError):
            scheduler.set_child_cap(9)
        self.assertFalse(scheduler._db.in_transaction)
        scheduler.submit("req-a", {})
        self.assertEqual(run_fake_worker(scheduler)[1], "committed")

    def test_threads_racing_for_one_job_lease_it_once(self):
        self.open().submit("req-race", {})
        barrier, won, errors = threading.Barrier(8), [], []

        def contend(n):
            try:
                with Scheduler(self.root, self.clock, resources=fake_resources, max_local=8) as mine:
                    barrier.wait(timeout=30)
                    lease = mine.lease(f"w{n}")
                    if lease:
                        won.append(lease)
            except Exception as error:  # surfaced on the main thread
                errors.append(error)

        threads = [threading.Thread(target=contend, args=(n,)) for n in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)
        self.assertEqual((errors, len(won)), ([], 1))

    def test_processes_racing_for_a_queue_lease_every_job_exactly_once(self):
        scheduler = self.open()
        jobs = {scheduler.submit(f"req-{n}", {}) for n in range(40)}
        scheduler.close()
        won = race_workers(self.root, self.clock.now_ms(), 4)
        everything = [job for racer in won for job in racer]
        self.assertEqual((len(everything), set(everything)), (40, jobs))
        scheduler = self.open()
        self.assertEqual({j["attempt"] for j in scheduler.status()["jobs"]}, {1})


class ViewTests(SchedCase):
    def test_events_page_in_order(self):
        scheduler = self.open()
        job_id = scheduler.submit("req-a", {})
        scheduler.submit("req-b", {})
        run_fake_worker(scheduler)
        everything = scheduler.events()
        self.assertEqual([e["seq"] for e in everything], sorted(e["seq"] for e in everything))
        first = scheduler.events(limit=2)
        rest = scheduler.events(after=first[-1]["seq"])
        self.assertEqual(first + rest, everything)
        self.assertEqual(self.types(scheduler, job_id), ["submitted", "leased", "completed"])
        self.assertEqual(scheduler.events(job_id)[-1]["sha256"], self.job(scheduler, job_id)["output_sha256"])


class CommandLineTests(SchedCase):
    def run_cli(self, *arguments):
        done = subprocess.run([sys.executable, "-B", "-S", "-m", "src.nsmbsched", *map(str, arguments)],
                              cwd=REPO, capture_output=True, text=True, timeout=120)
        return done.returncode, done.stdout, done.stderr

    def test_help_lists_every_command(self):
        code, out, _ = self.run_cli("--help")
        self.assertEqual(code, 0)
        for command in ("demo", "status", "stop", "resume"):
            self.assertIn(command, out)

    def test_status_of_a_missing_queue_fails_without_creating_one(self):
        code, _, err = self.run_cli("status", "--root", self.root / "nowhere")
        self.assertEqual(code, 2)
        self.assertIn("no scheduler database", err)
        self.assertFalse((self.root / "nowhere").exists())

    def test_stop_status_resume_round_trip(self):
        self.open().close()
        code, out, _ = self.run_cli("stop", "--root", self.root, "--reason", "rehearsal")
        self.assertEqual((code, json.loads(out)["stopped"]), (0, "rehearsal"))
        code, out, _ = self.run_cli("status", "--root", self.root)
        self.assertEqual((code, json.loads(out)["stopped"]), (0, "rehearsal"))
        scheduler = self.open()
        scheduler.submit("req-a", {})
        self.assertIsNone(scheduler.lease("worker"), "a stop from another process binds this one")
        code, out, _ = self.run_cli("resume", "--root", self.root)
        self.assertEqual((code, json.loads(out)["stopped"]), (0, None))
        self.assertIsNotNone(scheduler.lease("worker"))

    def test_stop_before_first_start_says_that_it_created_the_queue(self):
        code, out, err = self.run_cli("stop", "--root", self.root / "fresh")
        self.assertEqual((code, json.loads(out)["stopped"]), (0, "operator"))
        self.assertIn("created one", err)

    def test_a_damaged_queue_is_reported_not_traced(self):
        (self.root / "scheduler.db").write_bytes(b"garbage" * 500)
        code, out, err = self.run_cli("status", "--root", self.root)
        self.assertEqual((code, out, err.strip()), (3, "", "refused: database_corrupt"))

    def test_the_demo_passes_all_four_scenarios(self):
        code, out, _ = self.run_cli("demo")
        report = json.loads(out)
        self.assertEqual(code, 0)
        self.assertEqual({name: scenario["pass"] for name, scenario in report.items()},
                         {"forced_interruption": True, "stale_completion": True, "budget_block": True,
                          "offline_success": True})


if __name__ == "__main__":
    unittest.main()
