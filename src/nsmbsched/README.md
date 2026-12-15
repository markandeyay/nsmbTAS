# Offline local scheduler

A durable job queue for one machine: SQLite, an injectable clock, a fake worker and a fake CLI. It makes no network request, calls no model, starts no agent and installs nothing. Tested on Windows with CPython 3.14.2 and its bundled SQLite 3.50.4, standard library only. Run everything from the repository root.

```powershell
python -B -S -m unittest discover -s tests -p "test_sched_*.py"
python -B -S -m src.nsmbsched demo
python -B -S tests/sched_mutants.py
python -B -S -m src.nsmbsched --help
```

The first command runs the tests and should end in `OK`. The second kills real worker processes and prints what the queue did, as JSON, with `"pass": true` for each of four scenarios. The third is the negative control: it weakens one guard at a time in a throwaway copy and requires the tests to fail each time, so every line should read `caught`. It takes a few minutes. Observed results for a given revision belong in the private handoff, not here. `status`, `stop` and `resume` take `--root DIR`, the folder that holds `scheduler.db`. Exit codes are 0 done, 1 a demo scenario failed, 2 usage or no queue at DIR, 3 refused.

## Three rules

1. **The attempt number is the fencing token.** Every lease increments it. A worker may act only on the current attempt, and each attempt has its own artifact path. Clocks decide when the queue stops waiting for a worker. They never decide whether a late result is believed, so a wall-clock step in either direction cannot admit a stale result.
2. **Holds are derived, never booked.** A running attempt's worker slot, provider slot, helper slot, capacity commitment and write scopes are all read from its job row. There is no second ledger that could leak or release twice.
3. **An attempt closes exactly once.** `attempt_open` goes from 1 to 0 in the same statement that moves the job, and usage is charged at that moment only.

Every public method is one short `BEGIN IMMEDIATE` transaction on a WAL database with `synchronous=FULL`. Any number of processes may share the file. The table definitions carry `CHECK` constraints for the same invariants, so an impossible row is refused by SQLite itself.

## Files

| File | Holds |
|---|---|
| `rules.py` | Refusal type, canonical JSON, write-scope normalization, host guard |
| `admission.py` | Whether a job may start, as a pure function of the job and one snapshot |
| `artifacts.py` | Sealing an attempt's result and checking a sealed file |
| `store.py` | The SQLite connection: schema migrations, write and read transactions, refusal of a damaged or foreign file |
| `scheduler.py` | The job state machine |
| `fakes.py` | Fake worker, scripted fake CLI, killable child processes |
| `__main__.py` | `demo`, `status`, `stop`, `resume` |

## Lifecycle

| Call | From | To |
|---|---|---|
| `submit` | new request | queued. The same request ID returns the same job. A different request under that ID is refused |
| `lease` | queued | leased, attempt + 1. A job that must wait stays queued with its reason |
| `heartbeat` | leased, running | running, renewed up to the deadline. Returns `stop` without renewing once stopped |
| `complete` | leased, running | awaiting review, bound to the SHA-256 of the sealed artifact. A repeat returns `duplicate` |
| `fail` | leased, running | queued after 30 s then 120 s, blocked on the third failure or the second deterministic one in a row |
| `release` | open attempt | queued, not counted as a failure. The answer to `stop` |
| lease expiry | leased, running | Plain local job: adopt its sealed artifact, else retry. Job with write scopes or a provider: blocked as `closure_unconfirmed`, every hold kept |
| `confirm_closed` | open attempt | Same settlement at once, for a supervisor that saw the worker exit |
| `review` | awaiting review | accepted or rejected, by someone other than the attempt's owner, after rehashing the artifact |
| `cancel` | any undecided state | cancelled. A running attempt keeps its holds until `release` or `confirm_closed`. A plain local one also lets go when its lease runs out |
| `requeue` | blocked, rejected | queued with a fresh retry budget. An owner decision |

Wait reasons: `dependency_unmet`, `dependency_failed`, `scope_conflict`, `host_resources`, `worker_limit`, `provider_suspended:<why>`, `provider_busy`, `not_delegation_owner`, `no_child_slot`, `capacity_unknown`, `capacity_stale`, `billing_not_included`, `unit_mismatch`, `budget_exceeded`.

## Capacity and helpers

`observe` records what someone saw: provider, window, unit, remaining, reserve, billing, source and how long it stays valid. The record is never rewritten. Usage charged afterwards accumulates beside it in `spent`. A job is admitted only if, in every window of its provider, `observed - spent - commitments of open attempts - reserve` covers its estimate, the observation is unexpired, and billing is `included`. No observation means unknown, and unknown blocks.

A `quota` failure suspends that provider only. With a documented future reset the hold lasts until then, and only a status observed at or after the reset counts. Without one it lasts until a deliberate `observe`, and every window must be observed again. `auth`, `policy` and `unknown_charge` hold the provider until `resume_provider`. Local jobs continue throughout.

A job with a `lead` is a helper. Helpers across all providers share one cap, 0 by default and at most 2. Only the delegation owner may add one, and ownership moves only when no helper is open. A helper cannot name itself a lead, so it cannot delegate.

## Limits

- Synthetic only. The worker hashes its payload. The CLI is a script of canned replies. Nothing here selects a model, routes a task or launches a process on its own.
- Names are labels. `worker`, `reviewer` and `lead` are strings supplied by the caller, so the self-review and delegation checks stop mistakes, not impersonation.
- Write scopes are compared as normalized text. Links and junctions are not resolved.
- Some holds wait for a person or a supervisor on purpose. A result awaiting review keeps its write scopes until someone decides. A timed-out writer or provider job keeps everything until `confirm_closed`. `status` shows both.
- The host guard is a sample at lease time, 10 GiB free disk after 64 MiB of scratch and 3 GiB available RAM. It is not a reservation ledger.
- No priorities or aging, no per-parent child limit, no single-instance supervisor lock, no process identity on leases, no backup, and no pruning of the event log. Jobs are scanned oldest first.
- `stop` needs the database write lock for an instant. While another process holds it, `stop` is refused as `database_busy` and no lease can be granted either.
- A damaged, foreign or newer database is refused and left untouched. Repair and restore are separate work.
