"""One SQLite connection under the project's durability rules.

WAL journal, synchronous=FULL, one writer at a time, versioned migrations. A damaged,
foreign or newer database is refused before anything is written to it.
"""
import sqlite3
from contextlib import contextmanager

from .rules import Rejected

# Applied in order, one transaction each. PRAGMA user_version counts the scripts applied.
# A released script is never edited; a change is a new script appended here.
# 'validating' is reserved for the verifier stage; nothing enters it yet.
MIGRATIONS = ("""
CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT;
CREATE TABLE jobs(
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id TEXT NOT NULL UNIQUE,
  request_id TEXT NOT NULL UNIQUE,
  spec TEXT NOT NULL,
  scoped INTEGER NOT NULL CHECK(scoped IN (0, 1)),
  status TEXT NOT NULL CHECK(status IN ('queued','leased','running','awaiting_review','validating',
                                        'accepted','rejected','blocked','cancelled')),
  attempt_open INTEGER NOT NULL DEFAULT 0 CHECK(attempt_open IN (0, 1)),
  owner TEXT,
  attempt INTEGER NOT NULL DEFAULT 0 CHECK(attempt >= 0),
  failures INTEGER NOT NULL DEFAULT 0 CHECK(failures >= 0),
  last_failure TEXT,
  not_before_ms INTEGER NOT NULL DEFAULT 0,
  lease_expires_ms INTEGER,
  deadline_ms INTEGER,
  output_sha256 TEXT,
  reason TEXT,
  CHECK(status NOT IN ('leased','running')
        OR (attempt_open = 1 AND owner IS NOT NULL AND lease_expires_ms IS NOT NULL)),
  CHECK(attempt_open = 0 OR status IN ('leased','running','blocked','cancelled')),
  CHECK(status != 'awaiting_review' OR output_sha256 IS NOT NULL)
) STRICT;
CREATE INDEX jobs_by_status ON jobs(status, seq);
CREATE TABLE windows(
  provider TEXT NOT NULL, name TEXT NOT NULL, unit TEXT NOT NULL,
  observed INTEGER, reserve INTEGER NOT NULL, spent INTEGER NOT NULL DEFAULT 0,
  billing TEXT NOT NULL, source TEXT NOT NULL, observed_ms INTEGER NOT NULL, expires_ms INTEGER NOT NULL,
  PRIMARY KEY(provider, name)) STRICT;
CREATE TABLE holds(
  provider TEXT NOT NULL, reason TEXT NOT NULL, since_ms INTEGER NOT NULL, until_ms INTEGER,
  PRIMARY KEY(provider, reason)) STRICT;
CREATE TABLE events(
  seq INTEGER PRIMARY KEY AUTOINCREMENT, at_ms INTEGER NOT NULL, job_id TEXT, attempt INTEGER,
  type TEXT NOT NULL, detail TEXT NOT NULL) STRICT;
CREATE INDEX events_by_job ON events(job_id, seq)
""",)


def _refusal(error):
    code = (getattr(error, "sqlite_errorcode", None) or 0) & 0xFF
    if code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
        return Rejected("database_busy")
    if code in (sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB):
        return Rejected("database_corrupt")
    return None


class Store:
    """Not thread safe. Use one per thread or process; any number may share the file."""

    def __init__(self, path, busy_ms=10_000):
        self.db = sqlite3.connect(path, isolation_level=None, timeout=busy_ms / 1000)
        self.db.row_factory = sqlite3.Row
        try:
            self._open()
        except BaseException:
            self.db.close()
            raise

    def _open(self):
        try:
            if self.db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                raise Rejected("database_corrupt")
            self._version()  # before the first write of any kind
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute("PRAGMA synchronous=FULL")
        except sqlite3.DatabaseError as error:
            refusal = _refusal(error)
            if refusal is None:
                raise
            raise refusal from error
        with self.tx() as db:
            for number in range(self._version(), len(MIGRATIONS)):  # reread: another opener may have won
                for statement in MIGRATIONS[number].split(";"):
                    db.execute(statement)
                db.execute(f"PRAGMA user_version={number + 1}")

    def _version(self):
        version = self.db.execute("PRAGMA user_version").fetchone()[0]
        foreign = version == 0 and self.db.execute("SELECT count(*) FROM sqlite_master").fetchone()[0]
        if foreign or version > len(MIGRATIONS):
            raise Rejected("incompatible_schema")
        return version

    def close(self):
        self.db.close()

    @contextmanager
    def tx(self):
        """One writer at a time, so every check and the update it guards are atomic."""
        try:
            self.db.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as error:
            refusal = _refusal(error)
            if refusal is None:
                raise
            raise refusal from error
        try:
            yield self.db
            self.db.execute("COMMIT")
        except BaseException:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    @contextmanager
    def read(self):
        """A consistent snapshot across several queries. Never blocks a writer."""
        self.db.execute("BEGIN")
        try:
            yield self.db
        finally:
            self.db.execute("ROLLBACK")
