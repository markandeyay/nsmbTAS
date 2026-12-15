"""Negative control for the scheduler tests.

Each mutant removes or weakens one guard in a throwaway copy of the code. The scheduler
tests must fail on every one of them; a survivor is a guard that nothing tests.

From the repository root:
    python -B -S tests/sched_mutants.py            every mutant, a few minutes
    python -B -S tests/sched_mutants.py budget     only mutants whose name contains "budget"

Exit code 0 when the unmodified copy passes and every mutant is caught, otherwise 1.
"""
import shutil
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
S, A, F, R, D = (f"src/nsmbsched/{name}.py" for name in ("scheduler", "admission", "artifacts", "rules", "store"))

MUTANTS = [
    # fencing and leases
    ("stale attempt fence", S, 'if (row["attempt"], row["owner"]) != (lease.attempt, lease.worker):', "if False:"),
    ("expired lease fence", S, 'if self._now() >= row["lease_expires_ms"]:', "if False:"),
    ("lease capped by deadline", S, "lease_expires_ms=min(snap.now_ms + self.lease_ms, deadline))",
     "lease_expires_ms=snap.now_ms + self.lease_ms)"),
    ("renewal capped by deadline", S, 'expires = min(self._now() + self.lease_ms, row["deadline_ms"])',
     "expires = self._now() + self.lease_ms"),
    ("one writer transaction", D, 'self.db.execute("BEGIN IMMEDIATE")', 'self.db.execute("BEGIN")'),
    # stop
    ("stop gates leasing", S, "if self._stopped():\n                return None", "if False:\n                return None"),
    ("stop gates renewal", S, 'if self._stopped():\n                return "stop"',
     'if False:\n                return "stop"'),
    ("release is not a failure", S, 'self._end_attempt(row, used, "queued", reason="released")',
     'self._retry_or_block(row, "transient", used)'),
    # write scopes and closure
    ("scope held during review", S, "\"scoped=1 AND (attempt_open=1 OR status='awaiting_review')\"",
     '"scoped=1 AND attempt_open=1"'),
    ("closure hold on timeout", S, 'if spec["scopes"] or spec["kind"] == "cli":', "if False:"),
    ("cancel keeps holds", S, 'self._set(job_id, status="cancelled", reason=reason)',
     'self._set(job_id, status="cancelled", attempt_open=0, reason=reason)'),
    ("cancelled writer needs closure", S, 'if row["status"] == "cancelled":\n                self._set(row["job_id"], lease_expires_ms=None)',
     'if row["status"] == "cancelled":\n                return self._close(row, None)'),
    ("closure fenced by attempt", S, 'if row["attempt"] != attempt or not row["attempt_open"]:',
     'if not row["attempt_open"]:'),
    # retries
    ("retry bound", S, "if repeated or failures >= MAX_FAILURES:", "if repeated:"),
    ("repeated deterministic failure", S,
     'repeated = failure == "deterministic" and row["last_failure"] == "deterministic"', "repeated = False"),
    ("requeue guard", S, 'if row["status"] not in ("blocked", "rejected") or row["attempt_open"]:', "if False:"),
    # completion, artifacts and review
    ("idempotent repeat", S, 'return "duplicate"', "pass"),
    ("repeat rechecks artifact", S,
     'raise Rejected("artifact_mismatch")\n                    return "duplicate"', 'return "duplicate"'),
    ("completion needs an artifact", S, 'raise Rejected("artifact_missing")', "pass"),
    ("recovery adopts sealed output", S, 'if digest is None:\n            return self._retry_or_block(row, "expired"',
     'if True:\n            return self._retry_or_block(row, "expired"'),
    ("no self review", S, 'raise Rejected("self_review")', "pass"),
    ("review rechecks artifact", S, 'raise Rejected("artifact_mismatch")\n            status =', "status ="),
    ("decided jobs stay decided", S, 'raise Rejected("already_decided")', "pass"),
    ("no silent overwrite", F, "if not same:", "if False:"),
    ("artifact bound to request", F, 'and body["request_sha256"] == request_sha256', ""),
    ("artifact bound to attempt", F, 'and type(body["attempt"]) is int and body["attempt"] == attempt', ""),
    ("hostile artifact contained", F, "except (ValueError, KeyError, RecursionError):", "except (ValueError, KeyError):"),
    ("unreadable artifact contained", F, 'raise Rejected("artifact_unreadable") from None', "raise"),
    ("sweep isolates one job", S, "except Exception as error:\n                self._db.execute(\"ROLLBACK TO sweep_job\")",
     "except ZeroDivisionError as error:\n                self._db.execute(\"ROLLBACK TO sweep_job\")"),
    # submission
    ("request id conflict", S, 'raise Rejected("request_id_conflict")', "pass"),
    ("dependencies must exist", S, "for dependency in depends_on:\n                self._row(dependency)",
     "for dependency in ():\n                self._row(dependency)"),
    # database
    ("foreign or newer schema refused", D, "if foreign or version > len(MIGRATIONS):", "if False:"),
    ("damage is a structured refusal", D, "if code in (sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB):", "if False:"),
    ("contention is a structured refusal", D, "if code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):", "if False:"),
    # capacity
    ("usage is charged", S, "(used or {}).get(unit, estimate)", "(used or {}).get(unit, 0)"),
    ("past reset means unknown", S, "until = reset_ms if reset_ms is not None and reset_ms > now else None",
     "until = reset_ms"),
    ("documented reset stands", S, "AND reason='quota' AND until_ms IS NULL\"", "AND reason='quota'\""),
    ("owner override spares quota", S, "\"DELETE FROM holds WHERE provider=? AND reason!='quota'\"",
     '"DELETE FROM holds WHERE provider=?"'),
    ("delegation moves only when idle", S, 'raise Rejected("children_still_open")', "pass"),
    # admission policy
    ("dependency gate", A, 'return "dependency_unmet"', "pass"),
    ("failed dependency is named", A, 'return "dependency_failed"', "pass"),
    ("write scope conflict", A, 'return "scope_conflict"', "pass"),
    ("host resource guard", A, 'return "host_resources"', "pass"),
    ("local worker limit", A, 'return "worker_limit" if running >= snap.max_local else None', "return None"),
    ("provider suspension", A, "return f\"provider_suspended:{hold['reason']}\"", "pass"),
    ("status must postdate the reset", A, ' or window["observed_ms"] < fresh_after', ""),
    ("observations expire", A, 'snap.now_ms >= window["expires_ms"] or ', ""),
    ("one job per provider", A, 'return "provider_busy"', "pass"),
    ("delegation owner", A, 'return "not_delegation_owner"', "pass"),
    ("child slot cap", A, 'return "no_child_slot"', "pass"),
    ("no observation means unknown", A, 'if not windows:\n        return "capacity_unknown"', "if False:\n        pass"),
    ("billing must be included", A, 'return "billing_not_included"', "pass"),
    ("budget check", A, 'return "budget_exceeded"', "pass"),
    ("reserve withheld", A, ' - window["reserve"] <', " <"),
    ("spent counted", A, ' - window["spent"] - committed', " - committed"),
    ("commitments counted", A, ' - committed - window["reserve"]', ' - window["reserve"]'),
    # rules
    ("ambiguous path refusal", R, 'or part != part.rstrip(". ")', ""),
    ("scopes fold case", R, 'return "/".join(parts).lower()', 'return "/".join(parts)'),
    ("parent and child overlap", R, 'return a == b or a.startswith(b + "/") or b.startswith(a + "/")', "return a == b"),
    ("disk reserve covers scratch", R, "disk_free - SCRATCH_CEILING >= DISK_RESERVE", "disk_free >= DISK_RESERVE"),
    ("RAM floor", R, " and ram_available >= RAM_FLOOR", ""),
]


def run_copy(work, mutant=None):
    """Copy the scheduler and its tests, apply one mutant, run the suite. Returns (failed, last line)."""
    with tempfile.TemporaryDirectory(dir=work) as temp:
        copy = Path(temp)
        shutil.copytree(REPO / "src" / "nsmbsched", copy / "src" / "nsmbsched",
                        ignore=shutil.ignore_patterns("__pycache__"))
        (copy / "tests").mkdir()
        for test in (REPO / "tests").glob("*sched*.py"):
            shutil.copy(test, copy / "tests")
        if mutant:
            _, relative, old, new = mutant
            target = copy / relative
            text = target.read_text(encoding="utf-8")
            if text.count(old) != 1:
                return None, f"pattern matched {text.count(old)} times"
            target.write_text(text.replace(old, new), encoding="utf-8", newline="\n")
        run = subprocess.run(
            [sys.executable, "-B", "-S", "-m", "unittest", "discover", "-f", "-s", "tests", "-p", "test_sched_*.py"],
            cwd=copy, capture_output=True, text=True, timeout=900)
        return run.returncode != 0, (run.stderr.strip().splitlines() or ["no output"])[-1]


def main(argv):
    chosen = [m for m in MUTANTS if not argv or any(word in m[0] for word in argv)]
    with tempfile.TemporaryDirectory() as work:
        failed, tail = run_copy(work)
        print(f"{'BROKEN' if failed else 'passes':8} unmodified copy: {tail}", flush=True)
        if failed:
            return 1
        with ThreadPoolExecutor(max_workers=3) as pool:
            results = list(pool.map(lambda mutant: run_copy(work, mutant), chosen))
    survivors = []
    for mutant, (failed, tail) in zip(chosen, results):
        verdict = "caught" if failed else "INVALID" if failed is None else "SURVIVED"
        print(f"{verdict:8} {mutant[0]:36} {tail}")
        if not failed:
            survivors.append(mutant[0])
    print(f"\n{len(chosen) - len(survivors)}/{len(chosen)} caught; survivors: {survivors}")
    return 1 if survivors else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
