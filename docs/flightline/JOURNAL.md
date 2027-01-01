# Flightline engineering journal

## December 26, 2026

**Can an analyst detect a missing engine when the line count matches?** A row count alone accepts the new fleet fixture. Its manifest promises 78 cycles from 12 engines. Each listed cycle should appear once. The input also contains 78 rows.

![Fleet batch review](dashboard.png)

### What the count conceals

| Engine | Expected | Received | Eligible | Evidence |
|---|---:|---:|---:|---|
| ENG-007 | 4 | 0 | 0 | Nothing arrived. The manifest is the only evidence of the engine. |
| ENG-009 | 8 | 7 | 0 | Cycle 3 is absent. |
| ENG-003 | 5 | 10 | 0 | Five duplicated cycles offset all five missing readings. |
| ENG-012 | 8 | 8 | 0 | A sensor value in cycle 6 fails the numeric check. |

Spark held 25 rows across those histories. The eight complete engines supplied 53 eligible rows. All four planted faults led to holds, with no other engine held in this fixture. This result tests known cases. It does not estimate performance on unknown faults.

### Analyst walkthrough

1. Select a held engine. **View evidence** shows the source lines or explains why there is no line. Press / to search or Escape to dismiss a menu.
2. Select **Mark reviewed**, then **Filters** and **Unreviewed holds only**. The queue shrinks while the number held stays fixed. Undo a review from the full queue. Progress uses tab storage keyed by the incoming fingerprint. It is a personal checklist and cannot release an engine.
3. **Compare engine** keeps the same split and ID across runs. **Compare runs** shows the batch totals. The corrected reference comes from an independent fixture. The UI cannot invent readings or repair files.
4. Choose **Export**. CSV covers every filtered page. JSON includes the two saved reports, tab acknowledgments and completed checks for the selected sample. Engine evidence and individual replay results can also be saved separately.
5. In **Replay lab**, select **Run Spark replay**. Watch the live stages, then save the check. The server retains its ten latest jobs until restart.

### Three experiments

| Sample | Input rows | Engines held | Eligible before | Eligible after | Distinct after replay |
|---|---:|---:|---:|---:|---:|
| Fleet | 78 | 4 of 12 | 53 | 78 | 78 |
| Toy | 9 | 4 of 5 | 2 | 11 | 11 |
| FD001 | 33,727 | 3 of 200 | 33,283 | 33,727 | 33,727 |

Each corrected run kept one publication with the original timestamp. The [saved reports](../../src/quality_lakehouse/flightline/snapshots) include input fingerprints. The first live fleet check triggered from Edge took 34 seconds on one WSL machine. This is a single observation.

### Code and reproduction

Baseline `8aa92f8`. Python 3.12.3, Java 21, Spark 4.3.0 and Delta 4.5.0 on WSL 2. [The snapshot builder](../../src/quality_lakehouse/snapshots.py) calls the existing [pipeline](../../src/quality_lakehouse/pipeline.py) in a temporary catalog. It reads engine status and findings without raw lines, then counts rows and distinct split, engine and cycle keys in the consumer view. [The local server](../../src/quality_lakehouse/dashboard.py) serves these fixed samples and permits one isolated replay at a time. It never takes arbitrary paths, commands or SQL from the browser.

From the repository root, use the README setup and run the following commands.

```bash
uv sync --frozen
uv run --frozen python -m quality_lakehouse.snapshots
uv run --frozen python -m quality_lakehouse.snapshots --verify fleet
uv run --frozen python -m pytest -q
uv run --frozen ruff check .
uv run --frozen python -m quality_lakehouse.dashboard
```

The first snapshot command refreshes the two synthetic examples. Add `--fd001` with the original local clean and faulty files to refresh all three. Without those files the saved FD001 report remains available and its live replay is disabled. Keep the source files out of Git.

For browser regression checks, run `node qa/dashboard.cjs` with Playwright and Edge available while the server listens on port 8772. Append `--live` for the Spark replay. Tests exercise 16 viewport widths from 320 to 1,440 pixels, keyboard shortcuts, tab persistence, split filtering, downloads and retained selection. [Phone layout](phone.png) and [live run](verified.png).

**Next test.** Time how long a reviewer needs to identify all four causes from the static report and from the queue. Check whether anyone mistakes acknowledgment for release. A shared operational service would require authenticated access, durable audit events and a separate approval process. Use these simulated samples only.
