"""Operator surface. Run from the repository root.

python -B -S -m src.nsmbsched demo                      four offline scenarios in a temporary folder
python -B -S -m src.nsmbsched status --root DIR
python -B -S -m src.nsmbsched stop   --root DIR [--reason TEXT]
python -B -S -m src.nsmbsched resume --root DIR

Exit codes: 0 done, 1 a demo scenario failed, 2 usage or no queue at DIR, 3 refused.
"""
import argparse
import json
import socket
import sys
import tempfile
from pathlib import Path

from .artifacts import seal
from .clock import FakeClock
from .fakes import FakeCLI, fake_resources, kill_worker_at, run_fake_cli, run_fake_worker
from .rules import Rejected
from .scheduler import Scheduler

MINUTE = 60_000


def _open(root, clock):
    return Scheduler(root, clock, resources=fake_resources)


def _job(scheduler, job_id):
    job = next(j for j in scheduler.status()["jobs"] if j["job_id"] == job_id)
    return {key: job[key] for key in ("status", "attempt", "failures", "reason", "owner")}


def _results(scheduler, job_id):
    return [event["type"] for event in scheduler.events(job_id) if event["type"] in ("completed", "reconciled")]


def forced_interruption(root):
    """Kill a real worker process twice: before it produced output, and after."""
    observed, passed = {}, True
    for point, attempts in (("after_lease", 2), ("after_artifact", 1)):
        clock = FakeClock(1_000_000)
        with _open(root / point, clock) as scheduler:
            job_id = scheduler.submit("demo-crash", {"n": 1})
        killed = kill_worker_at(root / point, clock.now_ms(), point)
        with _open(root / point, clock) as restarted:  # a new process image of the scheduler
            after_kill = _job(restarted, job_id)
            clock.advance(3 * MINUTE)
            restarted.recover()
            clock.advance(MINUTE)
            run_fake_worker(restarted)
            after_recovery, results = _job(restarted, job_id), _results(restarted, job_id)
        observed[f"killed_{point}"] = {"killed_exit_code": killed["exit_code"], "after_kill": after_kill,
                                       "after_recovery": after_recovery, "committed_results": results}
        passed &= (after_recovery["status"], after_recovery["attempt"], len(results)) == (
            "awaiting_review", attempts, 1)
    return observed, passed


def stale_completion(root):
    clock = FakeClock(1_000_000)
    with _open(root, clock) as scheduler:
        job_id = scheduler.submit("demo-stale", {"n": 2})
        old = scheduler.lease("worker-a")
        clock.advance(3 * MINUTE)
        scheduler.recover()
        clock.advance(MINUTE)
        new = scheduler.lease("worker-b")
        seal(old, {"from": "worker-a"})
        try:
            stale = scheduler.complete(old)
        except Rejected as rejection:
            stale = f"rejected:{rejection.reason}"
        seal(new, {"from": "worker-b"})
        current = scheduler.complete(new)
        final = _job(scheduler, job_id)
    observed = {"stale_attempt_1": stale, "current_attempt_2": current, "job": final}
    return observed, stale == "rejected:stale_attempt" and current == "committed" and final["owner"] == "worker-b"


def budget_block(root):
    clock = FakeClock(1_000_000)
    with _open(root, clock) as scheduler:
        model = scheduler.submit("demo-model", {}, kind="cli", provider="claude", estimate={"tokens": 800})
        scheduler.submit("demo-local", {})
        scheduler.observe("claude", "five_hour", "tokens", 1_000, reserve=500, billing="included",
                          ttl_ms=60 * MINUTE, source="fake")
        cli = FakeCLI({"demo-model": [{"ok": {}}]})
        dispatched = run_fake_cli(scheduler, cli)
        local = run_fake_worker(scheduler)[1]
        job = _job(scheduler, model)
        window = scheduler.status()["windows"][0]
    observed = {"cli_calls": len(cli.calls), "model_job": job, "local_job_outcome": local,
                "window": {key: window[key] for key in ("observed", "spent", "committed", "reserve", "available")}}
    return observed, dispatched is None and job["reason"] == "budget_exceeded" and local == "committed"


def offline_success(root):
    def refuse(*args, **kwargs):
        raise AssertionError("network access attempted")

    real = socket.socket, socket.create_connection
    socket.socket = socket.create_connection = refuse
    try:
        with _open(root, FakeClock(1_000_000)) as scheduler:
            job_id = scheduler.submit("demo-offline", {"frames": 8})
            lease, outcome = run_fake_worker(scheduler)
            duplicate = scheduler.complete(lease)
            job = _job(scheduler, job_id)
    finally:
        socket.socket, socket.create_connection = real
    observed = {"first_completion": outcome, "repeat_completion": duplicate, "job": job, "sockets": "refused"}
    return observed, outcome == "committed" and duplicate == "duplicate"


def demo():
    results = {}
    with tempfile.TemporaryDirectory() as temp:
        for scenario in (forced_interruption, stale_completion, budget_block, offline_success):
            observed, passed = scenario(Path(temp) / scenario.__name__)
            results[scenario.__name__] = {"pass": bool(passed), **observed}
    print(json.dumps(results, indent=2))
    return 0 if all(result["pass"] for result in results.values()) else 1


def main(argv=None):
    parser = argparse.ArgumentParser(prog="python -B -S -m src.nsmbsched", description=(
        "Offline local scheduler (P2a). Synthetic work only: no network, no model calls, no live agents."))
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("demo", help="run four offline scenarios with fake workers and print what happened")
    for name, help_text in (("status", "print queue state as JSON"),
                            ("stop", "set the persistent stop flag: no lease is granted or renewed"),
                            ("resume", "clear the stop flag")):
        command = commands.add_parser(name, help=help_text)
        command.add_argument("--root", required=True, type=Path, help="folder that holds scheduler.db")
        if name == "stop":
            command.add_argument("--reason", default="operator")
    args = parser.parse_args(argv)
    if args.command == "demo":
        return demo()
    exists = (args.root / "scheduler.db").is_file()
    if not exists and args.command != "stop":
        print(f"no scheduler database under {args.root}", file=sys.stderr)
        return 2
    if not exists:  # a stop may precede the first start, but a mistyped folder must not pass silently
        print(f"note: no queue existed under {args.root}; created one, stopped", file=sys.stderr)
    try:
        with Scheduler(args.root) as scheduler:
            if args.command == "stop":
                scheduler.stop(args.reason)
            elif args.command == "resume":
                scheduler.resume()
            status = scheduler.status()
    except Rejected as refusal:
        print(f"refused: {refusal.reason}", file=sys.stderr)
        return 3
    except ValueError as error:
        print(f"invalid argument: {error}", file=sys.stderr)
        return 2
    print(json.dumps(status, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
