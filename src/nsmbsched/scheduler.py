"""Durable job queue on SQLite.

Three rules carry the design.

1. The attempt number is the fencing token. Every lease increments it, and a worker may
   only act on the current attempt. Clocks decide when the scheduler stops waiting for a
   worker, never whether a late result is believed.
2. What a running attempt holds (worker slot, provider slot, helper slot, capacity
   commitment, write scopes) is derived from its job row. Nothing is released separately,
   so nothing can leak or be released twice.
3. An attempt closes exactly once (attempt_open 1 -> 0) and its usage is charged at that
   moment and only then.

Every public method is one short transaction (see store.py). A Scheduler is not thread
safe; use one per thread or process. Any number of processes may share one database.
"""
import json
import sqlite3
import uuid
from dataclasses import dataclass
from pathlib import Path

from .admission import Snapshot, wait_reason
from .artifacts import sealed_digest
from .clock import SystemClock
from .rules import Rejected, canonical, host_allows, host_resources, normalize_scope, sha256
from .store import Store

MAX_FAILURES = 3  # the first try plus two retries
BACKOFF_MS = (30_000, 120_000)
MAX_CHILD_CAP = 2
LEADS = ("claude", "codex")
PROVIDER_BLOCKS = ("auth", "policy", "unknown_charge")  # only the owner lifts these
FAILURES = ("transient", "deterministic", "quota") + PROVIDER_BLOCKS
BILLING = ("included", "chargeable", "unknown")
ACTIVE = ("leased", "running")


@dataclass(frozen=True)
class Lease:
    job_id: str
    request_id: str
    worker: str
    attempt: int
    deadline_ms: int
    payload: object
    provider: str | None
    profile_hash: str | None
    request_sha256: str
    output_path: Path


def _text(value, name):
    if not (isinstance(value, str) and value):
        raise ValueError(f"{name} must be a non-empty string")
    return value


def _usage(used):
    used = dict(used or {})
    if any(type(value) is not int or value < 0 for value in used.values()):
        raise ValueError("usage must be non-negative integers")
    return used


class Scheduler:
    def __init__(self, root, clock=None, *, resources=host_resources, lease_ms=120_000, max_local=1,
                 busy_ms=10_000):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.clock = clock or SystemClock()
        self.resources, self.lease_ms, self.max_local = resources, lease_ms, max_local
        self._store = Store(self.root / "scheduler.db", busy_ms)
        self._db, self._tx, self._read = self._store.db, self._store.tx, self._store.read

    def close(self):
        self._store.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    # -- plumbing ------------------------------------------------------------

    def _now(self):
        return self.clock.now_ms()

    def _meta(self, key, default=None):
        row = self._db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return default if row is None else row[0]

    def _set_meta(self, key, value):
        self._db.execute("INSERT OR REPLACE INTO meta VALUES(?, ?)", (key, value))

    def _event(self, type_, job_id=None, attempt=None, **detail):
        self._db.execute("INSERT INTO events(at_ms, job_id, attempt, type, detail) VALUES(?,?,?,?,?)",
                         (self._now(), job_id, attempt, type_, canonical(detail).decode("ascii")))

    def _set(self, job_id, **columns):
        assignments = ", ".join(f"{name}=?" for name in columns)
        self._db.execute(f"UPDATE jobs SET {assignments} WHERE job_id=?", (*columns.values(), job_id))

    def _row(self, job_id):
        row = self._db.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        if row is None:
            raise Rejected("unknown_job")
        return row

    def _specs(self, where):
        rows = self._db.execute(f"SELECT spec FROM jobs WHERE {where} ORDER BY seq")
        return [json.loads(row["spec"]) for row in rows]

    def _output_path(self, job_id, attempt):
        return self.root / "outputs" / job_id / f"{attempt}.json"

    def _digest(self, row):
        """Digest of the current attempt's sealed artifact, None when absent."""
        return sealed_digest(self._output_path(row["job_id"], row["attempt"]), job_id=row["job_id"],
                             attempt=row["attempt"], request_sha256=sha256(row["spec"].encode("ascii")))

    def _stopped(self):
        return self._meta("stop") is not None

    # -- operator controls ---------------------------------------------------

    def stop(self, reason="operator"):
        """Persistent. No lease is granted or renewed until resume(), across restarts."""
        _text(reason, "reason")
        with self._tx():
            self._set_meta("stop", reason)
            self._event("stop_requested", reason=reason)

    def resume(self):
        with self._tx() as db:
            db.execute("DELETE FROM meta WHERE key='stop'")
            self._event("resumed")

    def set_child_cap(self, cap):
        if type(cap) is not int or not 0 <= cap <= MAX_CHILD_CAP:
            raise ValueError("child cap must be 0, 1 or 2")
        with self._tx():
            self._set_meta("child_cap", str(cap))
            self._event("child_cap_set", cap=cap)

    def transfer_delegation(self, lead):
        if lead not in LEADS:
            raise ValueError("unknown lead")
        with self._tx():
            if any(spec["lead"] for spec in self._specs("attempt_open=1")):
                raise Rejected("children_still_open")
            self._set_meta("delegation_owner", lead)
            self._event("delegation_transferred", lead=lead)

    def observe(self, provider, window, unit, remaining, *, billing, ttl_ms, reserve=0, source="manual"):
        """Record a capacity observation as given. remaining=None means unknown.

        An observation is a fact with a time. Usage the scheduler charges afterwards is
        kept beside it in `spent`, never folded into it.
        """
        for name, value in (("provider", provider), ("window", window), ("unit", unit), ("source", source)):
            _text(value, name)
        if billing not in BILLING:
            raise ValueError("billing must be included, chargeable or unknown")
        for value in (0 if remaining is None else remaining, reserve, ttl_ms):
            if type(value) is not int or value < 0:
                raise ValueError("capacity values must be non-negative integers")
        now = self._now()
        with self._tx() as db:
            db.execute("INSERT OR REPLACE INTO windows VALUES(?,?,?,?,?,0,?,?,?,?)",
                       (provider, window, unit, remaining, reserve, billing, source, now, now + ttl_ms))
            # A deliberate check ends an open-ended quota hold. A documented reset stands.
            db.execute("UPDATE holds SET until_ms=? WHERE provider=? AND reason='quota' AND until_ms IS NULL",
                       (now, provider))
            self._event("capacity_observed", provider=provider, window=window, unit=unit,
                        remaining=remaining, reserve=reserve, billing=billing, source=source)

    def resume_provider(self, provider):
        """Deliberate owner action after an auth, policy or billing block. Quota holds stay."""
        with self._tx() as db:
            db.execute("DELETE FROM holds WHERE provider=? AND reason!='quota'", (provider,))
            self._event("provider_resumed", provider=provider)

    # -- queue ---------------------------------------------------------------

    def submit(self, request_id, payload, *, kind="local", provider=None, estimate=None, scopes=(),
               depends_on=(), lead=None, timeout_ms=600_000, profile_hash=None):
        """Idempotent on request_id. The same request returns the same job; a different one is refused."""
        _text(request_id, "request_id")
        estimate = dict(estimate or {})
        if isinstance(scopes, str) or isinstance(depends_on, str):
            raise ValueError("scopes and depends_on must be collections, not a string")
        depends_on = sorted({_text(dependency, "dependency") for dependency in depends_on})
        if kind not in ("local", "cli"):
            raise ValueError("unknown kind")
        if kind == "cli" and not (isinstance(provider, str) and provider and estimate):
            raise ValueError("cli jobs need a provider and a capacity estimate")
        if kind == "local" and (provider or estimate or lead):
            raise ValueError("local jobs take no provider, estimate or lead")
        if lead is not None and lead not in LEADS:
            raise ValueError("unknown lead")  # a helper cannot be a lead, so it cannot delegate
        if any(type(value) is not int or value <= 0 for value in estimate.values()):
            raise ValueError("estimates must be positive integers")
        if type(timeout_ms) is not int or timeout_ms <= 0:
            raise ValueError("timeout_ms must be a positive integer")
        scopes = sorted({normalize_scope(scope) for scope in scopes})
        try:
            spec = canonical({
                "request_id": request_id, "payload": payload, "kind": kind, "provider": provider,
                "estimate": estimate, "lead": lead, "timeout_ms": timeout_ms, "scopes": scopes,
                "depends_on": depends_on, "profile_hash": profile_hash,
            }).decode("ascii")
        except TypeError as error:
            raise ValueError(f"request is not plain JSON: {error}") from None
        with self._tx() as db:
            existing = db.execute("SELECT job_id, spec FROM jobs WHERE request_id=?", (request_id,)).fetchone()
            if existing:
                if existing["spec"] != spec:
                    raise Rejected("request_id_conflict")
                return existing["job_id"]
            # Dependencies must already exist and a spec never changes, so no cycle can form.
            for dependency in depends_on:
                self._row(dependency)
            job_id = str(uuid.uuid4())
            db.execute("INSERT INTO jobs(job_id, request_id, spec, scoped, status) VALUES(?,?,?,?,'queued')",
                       (job_id, request_id, spec, int(bool(scopes))))
            self._event("submitted", job_id, kind=kind)
            return job_id

    def _snapshot(self):
        held = [scope for spec in self._specs("scoped=1 AND (attempt_open=1 OR status='awaiting_review')")
                for scope in spec["scopes"]]
        windows, holds = {}, {}
        for row in self._db.execute("SELECT * FROM windows ORDER BY provider, name"):
            windows.setdefault(row["provider"], []).append(dict(row))
        for row in self._db.execute("SELECT * FROM holds ORDER BY provider, reason"):
            holds.setdefault(row["provider"], []).append(dict(row))
        return Snapshot(
            now_ms=self._now(), host_ok=host_allows(self.resources(self.root)), max_local=self.max_local,
            child_cap=int(self._meta("child_cap", "0")),
            delegation_owner=self._meta("delegation_owner", "claude"),
            open_specs=tuple(self._specs("attempt_open=1")), held_scopes=tuple(held),
            windows=windows, holds=holds)

    def lease(self, worker, kinds=("local",)):
        """Claim the oldest eligible job. A job that must wait stays queued with its reason."""
        _text(worker, "worker")
        if isinstance(kinds, str):
            raise ValueError("kinds must be a collection, not a string")
        with self._tx() as db:
            self._sweep()
            if self._stopped():
                return None
            snap = self._snapshot()
            queued = db.execute("SELECT * FROM jobs WHERE status='queued' AND not_before_ms<=? ORDER BY seq",
                                (snap.now_ms,)).fetchall()
            for row in queued:
                spec = json.loads(row["spec"])
                if spec["kind"] not in kinds:
                    continue
                statuses = [self._row(dependency)["status"] for dependency in spec["depends_on"]]
                reason = wait_reason(spec, statuses, snap)
                if reason:
                    if reason != row["reason"]:
                        self._set(row["job_id"], reason=reason)
                        self._event("waiting", row["job_id"], reason=reason)
                    continue
                attempt, deadline = row["attempt"] + 1, snap.now_ms + spec["timeout_ms"]
                self._set(row["job_id"], status="leased", attempt_open=1, owner=worker, attempt=attempt,
                          reason=None, deadline_ms=deadline,
                          lease_expires_ms=min(snap.now_ms + self.lease_ms, deadline))
                self._event("leased", row["job_id"], attempt, worker=worker)
                return Lease(row["job_id"], spec["request_id"], worker, attempt, deadline, spec["payload"],
                             spec["provider"], spec["profile_hash"], sha256(row["spec"].encode("ascii")),
                             self._output_path(row["job_id"], attempt))
            return None

    # -- attempts ------------------------------------------------------------

    def _fenced(self, lease):
        row = self._row(lease.job_id)
        if (row["attempt"], row["owner"]) != (lease.attempt, lease.worker):
            raise Rejected("stale_attempt")
        return row

    def _current(self, lease):
        """The row of a lease that is still the live attempt, else a refusal."""
        row = self._fenced(lease)
        if row["status"] == "cancelled":
            raise Rejected("cancelled")
        if row["status"] not in ACTIVE:
            raise Rejected("lease_expired" if row["attempt_open"] else "not_active")
        if self._now() >= row["lease_expires_ms"]:
            raise Rejected("lease_expired")
        return row

    def _end_attempt(self, row, used, status, **columns):
        """Close the current attempt and move the job, in one statement. Usage is charged here only."""
        spec = json.loads(row["spec"])
        for unit, estimate in spec["estimate"].items():  # unreported usage costs the full estimate
            self._db.execute("UPDATE windows SET spent=spent+? WHERE provider=? AND unit=?",
                             ((used or {}).get(unit, estimate), spec["provider"], unit))
        self._set(row["job_id"], status=status, attempt_open=0, lease_expires_ms=None, **columns)

    def heartbeat(self, lease):
        """Renew the lease, never past the deadline. Returns "stop" without renewing when stopped."""
        with self._tx():
            row = self._current(lease)
            if self._stopped():
                return "stop"
            expires = min(self._now() + self.lease_ms, row["deadline_ms"])
            self._set(lease.job_id, status="running", lease_expires_ms=expires)
            return "ok"

    def complete(self, lease, used=None):
        """Commit the attempt's sealed artifact for review.

        Idempotent: repeating a committed completion returns "duplicate" and changes nothing.
        """
        used = _usage(used)
        try:
            with self._tx():
                row = self._row(lease.job_id)
                if (row["attempt"], row["owner"]) == (lease.attempt, lease.worker) and row["output_sha256"]:
                    if self._digest(row) != row["output_sha256"]:
                        raise Rejected("artifact_mismatch")
                    return "duplicate"
                row = self._current(lease)
                digest = self._digest(row)
                if digest is None:
                    raise Rejected("artifact_missing")
                self._end_attempt(row, used, "awaiting_review", output_sha256=digest, reason=None)
                self._event("completed", row["job_id"], row["attempt"], sha256=digest)
                return "committed"
        except Rejected as rejection:
            if rejection.reason not in ("unknown_job", "database_busy"):
                try:
                    with self._tx():
                        self._event("completion_rejected", lease.job_id, lease.attempt, reason=rejection.reason)
                except Rejected:
                    pass  # the refusal matters more than its log line
            raise

    def _retry_or_block(self, row, failure, used):
        failures = row["failures"] + 1
        repeated = failure == "deterministic" and row["last_failure"] == "deterministic"
        if repeated or failures >= MAX_FAILURES:
            status, due = "blocked", 0
            reason = "repeated_deterministic_failure" if repeated else "retries_exhausted"
        else:
            status, reason, due = "queued", "backoff", self._now() + BACKOFF_MS[failures - 1]
        self._end_attempt(row, used, status, reason=reason, failures=failures, last_failure=failure,
                          not_before_ms=due)
        self._event("attempt_failed", row["job_id"], row["attempt"], failure=failure, next=status,
                    reason=reason)
        return status

    def fail(self, lease, failure, *, used=None, reset_ms=None):
        """Report a failed attempt. Provider failures also suspend that provider, and only it."""
        if failure not in FAILURES:
            raise ValueError("unknown failure kind")
        if reset_ms is not None and type(reset_ms) is not int:
            raise ValueError("reset_ms must be an integer")
        used = _usage(used)
        with self._tx() as db:
            row = self._current(lease)
            if failure in ("transient", "deterministic"):
                return self._retry_or_block(row, failure, used)
            provider, now = json.loads(row["spec"])["provider"], self._now()
            if provider is None:
                raise ValueError("provider failures apply to cli jobs only")
            if failure == "quota":
                # A reset that is not in the future tells us nothing: wait for a deliberate check.
                until = reset_ms if reset_ms is not None and reset_ms > now else None
                status = "queued"
            else:
                until, status = None, "blocked"
            db.execute("INSERT OR REPLACE INTO holds VALUES(?,?,?,?)", (provider, failure, now, until))
            self._end_attempt(row, used, status, reason=failure, last_failure=failure)
            self._event("provider_held", row["job_id"], row["attempt"], provider=provider, reason=failure,
                        until_ms=until)
            return status

    def release(self, lease, used=None):
        """The worker has stopped without a result, for example after "stop". Not a failure."""
        used = _usage(used)
        with self._tx():
            row = self._fenced(lease)
            if not row["attempt_open"]:
                raise Rejected("not_active")
            if row["status"] in ACTIVE:
                self._end_attempt(row, used, "queued", reason="released")
                outcome = "queued"
            else:
                outcome = self._close(row, used)  # timed out or cancelled meanwhile
            self._event("released", row["job_id"], row["attempt"], next=outcome)
            return outcome

    # -- recovery ------------------------------------------------------------

    def _close(self, row, used):
        """End an open attempt whose worker is known or assumed gone."""
        if row["status"] == "cancelled":
            self._end_attempt(row, used, "cancelled")
            return "cancelled"
        try:
            digest = self._digest(row)
        except Rejected as refusal:
            if refusal.reason == "artifact_unreadable":
                self._end_attempt(row, used, "blocked", reason="artifact_unreadable")
                self._event("attempt_blocked", row["job_id"], row["attempt"], reason="artifact_unreadable")
                return "blocked"
            self._event("artifact_refused", row["job_id"], row["attempt"], reason=refusal.reason)
            digest = None  # the file stays where it is; the next attempt has its own path
        if digest is None:
            return self._retry_or_block(row, "expired", used)
        self._end_attempt(row, used, "awaiting_review", output_sha256=digest, reason=None)
        self._event("reconciled", row["job_id"], row["attempt"], sha256=digest)
        return "awaiting_review"

    def _expire(self, row):
        spec = json.loads(row["spec"])
        if spec["scopes"] or spec["kind"] == "cli":
            # A timeout proves neither that writes stopped nor that billing did. Keep every
            # hold until someone confirms the worker is gone.
            if row["status"] == "cancelled":
                self._set(row["job_id"], lease_expires_ms=None)
            else:
                self._set(row["job_id"], status="blocked", reason="closure_unconfirmed", lease_expires_ms=None)
            self._event("closure_unconfirmed", row["job_id"], row["attempt"])
            return self._row(row["job_id"])["status"]
        # A local job without write scopes can only affect its own fenced artifact.
        return self._close(row, None)

    def _sweep(self):
        """Settle every expired lease. One job's trouble never stops the others."""
        rows = self._db.execute("SELECT * FROM jobs WHERE attempt_open=1 AND lease_expires_ms<=? ORDER BY seq",
                                (self._now(),)).fetchall()
        outcomes = []
        for row in rows:
            self._db.execute("SAVEPOINT sweep_job")
            try:
                outcome = self._expire(row)
            except sqlite3.Error:
                raise
            except Exception as error:
                self._db.execute("ROLLBACK TO sweep_job")
                self._end_attempt(row, None, "blocked", reason="recovery_error")
                self._event("attempt_blocked", row["job_id"], row["attempt"], reason="recovery_error",
                            error=type(error).__name__)
                outcome = "blocked"
            self._db.execute("RELEASE sweep_job")
            outcomes.append((row["job_id"], outcome))
        return outcomes

    def recover(self):
        """Run at startup and periodically. Safe while stopped: it never dispatches."""
        with self._tx():
            return self._sweep()

    def confirm_closed(self, job_id, attempt, *, used=None):
        """The supervisor saw this attempt's worker exit, or the owner verified that it did.

        Works before the lease expires, so a crash the supervisor witnessed is recovered at once.
        """
        used = _usage(used)
        with self._tx():
            row = self._row(job_id)
            if row["attempt"] != attempt or not row["attempt_open"]:
                raise Rejected("not_awaiting_closure")
            outcome = self._close(row, used)
            self._event("closure_confirmed", job_id, attempt, next=outcome)
            return outcome

    # -- decisions -----------------------------------------------------------

    def review(self, job_id, reviewer, accept):
        _text(reviewer, "reviewer")
        with self._tx():
            row = self._row(job_id)
            if row["status"] != "awaiting_review":
                raise Rejected("not_awaiting_review")
            if reviewer == row["owner"]:
                raise Rejected("self_review")
            if self._digest(row) != row["output_sha256"]:
                raise Rejected("artifact_mismatch")
            status = "accepted" if accept else "rejected"
            self._set(job_id, status=status)
            self._event(status, job_id, row["attempt"], reviewer=reviewer, sha256=row["output_sha256"])
            return status

    def cancel(self, job_id, reason="operator"):
        """Withdraw a job. A running attempt keeps its holds until its closure is established:
        by release, by confirm_closed, or for a plain local job by its lease running out."""
        _text(reason, "reason")
        with self._tx():
            row = self._row(job_id)
            if row["status"] == "cancelled":
                return "cancelled"
            if row["status"] in ("accepted", "rejected"):
                raise Rejected("already_decided")
            self._set(job_id, status="cancelled", reason=reason)  # an open lease still runs out
            self._event("cancelled", job_id, row["attempt"], reason=reason, was=row["status"])
            return "cancelled"

    def requeue(self, job_id):
        """Owner decision to try a blocked or rejected job again with a fresh retry budget."""
        with self._tx():
            row = self._row(job_id)
            if row["status"] not in ("blocked", "rejected") or row["attempt_open"]:
                raise Rejected("not_requeueable")
            self._set(job_id, status="queued", reason=None, failures=0, last_failure=None, not_before_ms=0,
                      output_sha256=None)
            self._event("requeued", job_id, row["attempt"], was=row["status"], reason=row["reason"])
            return "queued"

    # -- views ---------------------------------------------------------------

    def status(self):
        with self._read() as db:
            jobs = []
            for row in db.execute("SELECT * FROM jobs ORDER BY seq"):
                spec = json.loads(row["spec"])
                jobs.append({
                    "job_id": row["job_id"], "request_id": row["request_id"], "kind": spec["kind"],
                    "provider": spec["provider"], "lead": spec["lead"], "scopes": spec["scopes"],
                    "depends_on": spec["depends_on"], "status": row["status"], "attempt_open": bool(row["attempt_open"]), "owner": row["owner"],
                    "attempt": row["attempt"], "failures": row["failures"], "reason": row["reason"],
                    "output_sha256": row["output_sha256"]})
            open_specs = self._specs("attempt_open=1")
            windows = []
            for row in db.execute("SELECT * FROM windows ORDER BY provider, name"):
                window = dict(row)
                window["committed"] = sum(spec["estimate"].get(row["unit"], 0) for spec in open_specs
                                          if spec["provider"] == row["provider"])
                window["available"] = None if row["observed"] is None else (
                    row["observed"] - row["spent"] - window["committed"] - row["reserve"])
                windows.append(window)
            return {
                "stopped": self._meta("stop"),
                "delegation_owner": self._meta("delegation_owner", "claude"),
                "child_cap": int(self._meta("child_cap", "0")),
                "children_open": sum(spec["lead"] is not None for spec in open_specs),
                "holds": [dict(row) for row in db.execute("SELECT * FROM holds ORDER BY provider, reason")],
                "windows": windows,
                "jobs": jobs,
            }

    def events(self, job_id=None, *, after=0, limit=1000):
        """Append-only history in order. Page with `after` set to the last seq seen."""
        rows = self._db.execute(
            "SELECT * FROM events WHERE seq>:after AND (:job IS NULL OR job_id=:job) ORDER BY seq LIMIT :limit",
            {"after": after, "job": job_id, "limit": limit}).fetchall()
        return [{"seq": row["seq"], "at_ms": row["at_ms"], "job_id": row["job_id"], "attempt": row["attempt"],
                 "type": row["type"], **json.loads(row["detail"])} for row in rows]
