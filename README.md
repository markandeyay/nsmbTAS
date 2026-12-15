# nsmbTAS

Two offline Python components for testing tool-assisted speedrun infrastructure. The scheduler manages durable jobs. The replay harness makes input timing and checkpoint behavior reproducible with an eight-frame synthetic fixture.

## Run locally

Use Python 3.14 from the repository root. Both packages use the standard library.

~~~powershell
python -B -S -m unittest discover -s tests
python -B -S -m src.nsmbtas.replay tests/fixtures/synthetic.txt
python -B -S -m src.nsmbsched demo
~~~

- [Synthetic replay](src/nsmbtas/README.md) covers input parsing, deterministic state transitions and matching a divergent frame.
- [Local scheduler](src/nsmbsched/README.md) covers SQLite leases, retries, recovery and simulated workers.

## Scope

This public snapshot is for offline testing with synthetic data. Use a fresh disposable data directory. Do not connect the scheduler to a production database or run untrusted jobs. The replay harness does not emulate a Nintendo DS. No game files, private runs, credentials or experimental search results are included.
