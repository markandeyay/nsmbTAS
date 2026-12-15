"""Fake worker, fake CLI and killable child processes. Nothing here calls a model or a game.

As a child process, from the repository root:
  python -B -S -m src.nsmbsched.fakes doom ROOT NOW_MS POINT   lease one job, pause at POINT, wait to be killed
  python -B -S -m src.nsmbsched.fakes race ROOT NOW_MS NAME    lease until nothing is left, print the job ids
"""
import json
import subprocess
import sys
import time
from pathlib import Path

from .artifacts import seal
from .clock import FakeClock
from .rules import GIB, canonical, sha256
from .scheduler import Scheduler

CRASH_POINTS = ("after_lease", "partial_only", "after_artifact", "mid_commit")
REPO = Path(__file__).resolve().parents[2]


def fake_resources(_root):
    """A healthy host, so tests do not depend on this laptop's free space."""
    return 100 * GIB, 8 * GIB


def fake_replay(payload):
    return {"fake": True, "digest": sha256(canonical(payload))}


def run_fake_worker(scheduler, name="fake-worker"):
    """One local job, offline. Returns (lease, outcome) or None when nothing is eligible."""
    lease = scheduler.lease(name, kinds=("local",))
    if lease is None:
        return None
    if scheduler.heartbeat(lease) == "stop":
        return lease, scheduler.release(lease)
    seal(lease, fake_replay(lease.payload))
    return lease, scheduler.complete(lease)


class FakeCLI:
    """Scripted replies per request: {"ok": result}, {"fail": kind} or {"hang": True}."""

    def __init__(self, script):
        self.script = {request: list(replies) for request, replies in script.items()}
        self.calls = []

    def run(self, lease):
        self.calls.append((lease.request_id, lease.attempt))
        return self.script[lease.request_id].pop(0)


def run_fake_cli(scheduler, cli, name="fake-cli"):
    lease = scheduler.lease(name, kinds=("cli",))
    if lease is None:
        return None
    reply = cli.run(lease)
    if "hang" in reply:
        return lease, "hang"
    if "fail" in reply:
        return lease, scheduler.fail(lease, reply["fail"], used=reply.get("used"),
                                     reset_ms=reply.get("reset_ms"))
    seal(lease, reply["ok"])
    return lease, scheduler.complete(lease, used=reply.get("used"))


def _spawn(*arguments):
    return subprocess.Popen([sys.executable, "-B", "-S", "-m", "src.nsmbsched.fakes", *map(str, arguments)],
                            cwd=REPO, stdout=subprocess.PIPE, text=True)


def kill_worker_at(root, now_ms, point):
    """Start a real worker process, wait until it reaches POINT, then kill it."""
    child = _spawn("doom", root, now_ms, point)
    try:
        line = child.stdout.readline()
        if not line:
            raise RuntimeError(f"worker exited before {point}")
        report = json.loads(line)
    finally:
        child.kill()
        child.wait(timeout=30)
        child.stdout.close()
    report["exit_code"] = child.returncode
    return report


def race_workers(root, now_ms, count):
    """COUNT real processes contend for the queue at once. Returns the job ids each one leased."""
    children = [_spawn("race", root, now_ms, f"racer-{number}") for number in range(count)]
    try:
        for child in children:
            if child.stdout.readline().strip() != "ready":
                raise RuntimeError("racer failed to start")
        (Path(root) / "go").write_bytes(b"")
        return [json.loads(child.communicate(timeout=120)[0]) for child in children]
    finally:
        for child in children:
            child.kill()
            child.wait(timeout=30)
            child.stdout.close()


def _pause(lease, point):
    print(json.dumps({"job_id": lease.job_id, "attempt": lease.attempt, "point": point}), flush=True)
    time.sleep(60)  # bounded, so an orphan cannot linger
    raise SystemExit(3)


class _DiesBeforeCommit(Scheduler):
    """Pauses inside complete(), after every write and before COMMIT, holding the write lock."""

    doomed = None

    def _event(self, type_, *args, **detail):
        super()._event(type_, *args, **detail)
        if type_ == "completed":
            _pause(self.doomed, "mid_commit")


def _doomed_worker(root, now_ms, point):
    if point not in CRASH_POINTS:
        raise SystemExit(f"unknown crash point {point}")
    with _DiesBeforeCommit(root, FakeClock(now_ms), resources=fake_resources) as scheduler:
        lease = scheduler.doomed = scheduler.lease("doomed-worker")
        if point == "after_lease":
            _pause(lease, point)
        if point == "partial_only":
            lease.output_path.parent.mkdir(parents=True, exist_ok=True)
            lease.output_path.with_name(lease.output_path.name + ".dead.partial").write_bytes(b'{"half":')
            _pause(lease, point)
        seal(lease, fake_replay(lease.payload))
        if point == "after_artifact":
            _pause(lease, point)
        scheduler.complete(lease)


def _racer(root, now_ms, name):
    won = []
    with Scheduler(root, FakeClock(now_ms), resources=fake_resources, max_local=10**6) as scheduler:
        print("ready", flush=True)
        for _ in range(3000):
            if (Path(root) / "go").exists():
                break
            time.sleep(0.01)
        else:
            raise SystemExit("no start signal")
        while (lease := scheduler.lease(name)) is not None:
            won.append(lease.job_id)
    print(json.dumps(won), flush=True)


if __name__ == "__main__":
    mode, root, now_ms, extra = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4]
    {"doom": _doomed_worker, "race": _racer}[mode](root, now_ms, extra)
