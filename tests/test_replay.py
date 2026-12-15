import json
from dataclasses import replace
from pathlib import Path
import subprocess
import sys
import unittest

from src.nsmbtas.inputs import read_movie
from src.nsmbtas.profile import Profile
from src.nsmbtas.replay import Adapter, Desync, ProfileMismatch, compare


ROOT = Path(__file__).resolve().parents[1]
MOVIE = ROOT / "tests" / "fixtures" / "synthetic.txt"


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.frames = read_movie(MOVIE.read_bytes()).frames
        self.worker = Adapter(Profile())

    def test_boundaries(self):
        initial = self.worker.state
        self.assertEqual(initial.boundary, 0)
        trace = self.worker.advance(self.frames, initial.digest)
        self.assertEqual([s.boundary for s in trace], list(range(1, 9)))
        self.assertEqual([s.boundary for s in trace if s.lag], [5])
        self.assertEqual(trace[4].value, trace[3].value)
        self.assertEqual(self.worker.state, trace[-1])

    def test_first_desync(self):
        expected = self.worker.advance(self.frames, self.worker.state.digest)
        changed = list(self.frames)
        changed[3] = replace(changed[3], contact=False)
        other = Adapter(Profile())
        observed = other.advance(changed, other.state.digest)
        with self.assertRaises(Desync) as result:
            compare(expected, observed)
        self.assertEqual(result.exception.boundary, 4)
        with self.assertRaises(Desync) as result:
            compare(expected, expected[:-1])
        self.assertEqual(result.exception.boundary, 8)

    def test_restore_suffix_and_branch(self):
        expected = self.worker.advance(self.frames, self.worker.state.digest)
        for split in (0, 2, 4, 5, 7):
            with self.subTest(split=split):
                worker = Adapter(Profile())
                worker.advance(self.frames[:split], worker.state.digest)
                digest = worker.state.digest
                handle = worker.snapshot()
                worker.advance([replace(self.frames[split], x=101)], digest)
                worker.restore(handle, digest)
                self.assertEqual(worker.advance(self.frames[split:], digest), expected[split:])
                worker.restore(handle, digest)
                self.assertEqual(worker.state.boundary, split)
                worker.release(handle)
                with self.assertRaises(ValueError):
                    worker.restore(handle, digest)

    def test_reject_stale_or_foreign_restore(self):
        handle = self.worker.snapshot()
        original = self.worker.state
        with self.assertRaises(Desync):
            self.worker.restore(handle, "wrong")
        with self.assertRaises(ValueError):
            Adapter(Profile()).restore(handle, original.digest)
        with self.assertRaises(Desync):
            self.worker.advance(self.frames, "wrong")
        with self.assertRaises(ValueError):
            self.worker.advance(self.frames[::-1], original.digest)
        self.assertEqual(original, self.worker.state)

    def test_wrong_profile(self):
        other = Adapter(Profile(clock_seconds=1))
        baseline = self.worker.advance(self.frames, self.worker.state.digest)
        observed = other.advance(self.frames, other.state.digest)
        with self.assertRaises(ProfileMismatch):
            compare(baseline, observed)

    def test_three_fresh_processes(self):
        command = [sys.executable, "-B", "-S", "-m", "src.nsmbtas.replay", str(MOVIE)]
        runs = [subprocess.check_output(command, cwd=ROOT, timeout=10) for _ in range(3)]
        self.assertEqual(len(set(runs)), 1)
        result = json.loads(runs[0])
        self.assertEqual(len(result["boundaries"]), 8)
        self.assertEqual(result["profile"], Profile().digest)

    def test_lag_consumes_row_without_polling(self):
        expected = self.worker.advance(self.frames, self.worker.state.digest)
        changed = list(self.frames)
        changed[4] = replace(changed[4], held=())
        worker = Adapter(Profile())
        compare(expected, worker.advance(changed, worker.state.digest))

    def test_batch_failure_is_atomic_and_snapshots_bounded(self):
        initial = self.worker.state
        with self.assertRaises(ValueError):
            self.worker.advance([self.frames[0], self.frames[2]], initial.digest)
        self.assertEqual(self.worker.state, initial)
        handles = [self.worker.snapshot() for _ in range(16)]
        with self.assertRaises(ValueError):
            self.worker.snapshot()
        self.worker.release(handles[0])
        self.worker.snapshot()

    def test_pinned_synthetic_result(self):
        trace = self.worker.advance(self.frames, self.worker.state.digest)
        self.assertEqual(trace[-1].digest,
                         "6cca795d3a5694658ea1658e862617d8e2d6ba0a4d7896604e60305327ebb570")
        with self.assertRaises(ValueError):
            compare((), ())
