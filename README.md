# Flightline: a data quality gate for engine sensor batches

Check batches of engine sensor data, hold every engine with a problem, and let consumers see only the engines that pass.

Missing data is easy to overlook. If an engine never arrives, there is no bad row to find, and a total row count can still look right. This project compares each batch with a list of what should be in it, keeps the evidence for every decision, and publishes nothing until the numbers add up.

> **The data is simulated.** FD001 is NASA's simulated turbofan data set (downloaded by a script, not stored here), with three faults planted on purpose. The nine-row toy batch and the dashboard's fleet sample are invented. Nothing here is real maintenance or airworthiness guidance, and none of it comes from any employer.

## Flightline dashboard

Run `uv run --frozen python -m quality_lakehouse.dashboard` from the repository root and open [Flightline](http://127.0.0.1:8772/) (this link works only after you start the local server). Review the three saved samples without starting Spark. Use Java 21 and the local Spark setup below for a fresh replay.

In the fleet sample all 78 lines arrived by count, yet four engine histories failed validation. Select **ENG-007**, open **View evidence**, then **Compare runs**. Read the [walkthrough and engineering journal](docs/flightline/JOURNAL.md) for the full experiment.

![Flightline engine queue](docs/flightline/dashboard.png)

## How it fits together

```mermaid
flowchart LR
    A[data files] --> B[raw_lines<br>exactly as received]
    M[manifest.csv<br>what should arrive] --> D
    B --> C[parsed_lines<br>typed columns]
    C --> D{checks}
    D --> E[findings<br>evidence for review]
    E --> F[engine_status<br>accepted or held]
    F --> R{numbers<br>add up?}
    R -- yes --> P[runs<br>published]
    P --> V[eligible_readings<br>the consumer view]
    C --> V
    F --> V
```

Everything is a Delta table except `eligible_readings`, which is a view.

## Run it

You need Linux, or Ubuntu on WSL 2, with [uv](https://docs.astral.sh/uv/) and Java 21:

```bash
sudo apt install openjdk-21-jre-headless

uv sync
uv run python -m quality_lakehouse.pipeline batches/toy --run-id toy-1
```

The first run downloads the Delta library. You should see 9 rows, 4 held engines and 2 eligible rows. Look at any table with SQL:

```bash
uv run python -m quality_lakehouse.query "SELECT * FROM quality.findings"
uv run python -m quality_lakehouse.query "SELECT * FROM quality.eligible_readings"
```

Then the full NASA data, and the tests:

```bash
uv run python -m quality_lakehouse.fd001     # download it and plant three faults
uv run python -m quality_lakehouse.pipeline data/fd001-faulty --run-id fd001-1
uv run pytest                                # 55 tests with FD001 (35 original + 20 break-it), a few minutes
```

Without the NASA files, pytest skips the two tests that need them. To start over, delete the `lakehouse` folder.

## Results

### Nine rows, five engines

[`batches/toy`](batches/toy) is small enough to check by eye.

| Engine | What is wrong | Result |
|---|---|---|
| 1 | nothing | accepted, 2 rows |
| 2 | cycle 2 appears twice | held |
| 3 | cycle 2 is missing | held |
| 4 | a sensor reads `oops` | held |
| 5 | never arrived | held |

[Full report](results/toy/report.md)

### 33,727 rows, 200 engines

NASA's FD001 set, with one reading repeated, one removed and one corrupted. The line count is the same as in the clean files, so counting lines would not notice.

| | |
|---|---|
| Lines received | 33,727 |
| Engines held | 3 of 200 |
| Rows consumers can see | 33,283 |

The clean files pass whole: all 200 engines and 33,727 rows. [Full report](results/fd001-faulty/report.md)

### Why not just drop the bad rows?

[`experiments/compare_checks.py`](experiments/compare_checks.py) runs two simpler approaches on the same data.

| Approach | Nine rows | FD001 |
|---|---|---|
| This project | 2 published, 0 from held engines | 33,283 published, 0 from held engines |
| Drop bad rows, keep the rest | 7 published, **5 from held engines** | 33,725 published, **442 from held engines** |
| Group by engine, no manifest | **misses engine 5** | finds all 3 |

Dropping bad rows leaves engines with silent gaps in their history. Grouping by engine works on FD001 only because no engine is entirely absent. It also cannot notice cycles cut off the end.

## Decisions

- **Hold the whole engine, not the bad row.** Remaining-life models read an engine's history as a sequence, so a gap changes the meaning of the rows around it. The price is losing good rows: three faults hide 444 lines.
- **Expected engines come from a separate manifest.** The data cannot say what is missing from it.
- **`split` is part of the key.** Train engine 1 and test engine 1 are different engines with the same number.
- **The consumer view is closed by default.** A row appears only if its engine has an `accepted` decision. If a decision is missing, the row stays hidden.
- **Publishing is one row, written last.** Delta makes each table write all-or-nothing, but not a group of tables. Consumers follow the `runs` table, so if a run crashes halfway they keep seeing the previous one.
- **A rerun replaces its own rows.** The same run ID with the same files changes nothing. The same run ID with different files is refused.
- **Count lines twice.** Plain Python counts the lines separately from Spark, and a mismatch stops the run.

## Limits

- **Not yet run on Databricks.** The [notebook](databricks/quality_gate.py) is ready but untested there. The pipeline does pass on local Spark Connect, the interface Databricks serverless uses.
- The FD001 manifest was made from the clean files before the faults were planted. A real one should come from whoever sent the data.
- The checks cover structure, not plausibility. A sensor reading of 9,999 would pass.
- Consumers are kept to the view by convention. On Databricks, grant them access to the view and not to the tables behind it.
- Each data file is read in one piece to number its lines, so one file has to fit in memory.
- It is built for one run at a time.
- If the rules change, use a new run ID. The fingerprint covers the files, not the code.

## Data

FD001 is simulated turbofan data from NASA's C-MAPSS program. [NASA's catalog](https://data.nasa.gov/dataset/cmapss-jet-engine-simulated-data) lists it as public but says "License not specified", so the files are not in this repository. The download comes from a [pinned public copy](https://github.com/edwardzjl/CMAPSSData/tree/ed40e40e38f95fcfb84a8f48972a3f22a46fbb1d) and is refused if its checksum changes.

> A. Saxena, K. Goebel, D. Simon and N. Eklund, "Damage Propagation Modeling for Aircraft Engine Run-to-Failure Simulation", PHM08, Denver CO, October 2008.

The nine-row batch is invented.

## Where things are

| Path | What it does |
|---|---|
| `src/quality_lakehouse/pipeline.py` | Runs one batch from start to finish |
| `src/quality_lakehouse/checks.py` | The rules, and the accept or hold decision |
| `src/quality_lakehouse/tables.py` | The tables and the consumer view, in SQL |
| `src/quality_lakehouse/manifest.py` | Reads the list of expected engines |
| `src/quality_lakehouse/fd001.py` | Downloads the NASA data and plants the faults |
| `src/quality_lakehouse/report.py` | Writes the hold report |
| `src/quality_lakehouse/query.py` | Runs one SQL query |
| `src/quality_lakehouse/session.py` | Starts Spark locally |
| `databricks/quality_gate.py` | The same pipeline as a Databricks notebook |
| `batches/toy/` | The nine-row batch |
| `manifests/fd001.csv` | Expected engines and last cycles for FD001 |
| `results/` | Hold reports from real runs |

## Checks run for this copy (January 1, 2027, Linux cloud container)

| Check | Result |
|---|---|
| `uv run pytest` with FD001 downloaded | 55 passed (35 original, 20 break-it) |
| `node qa/dashboard.cjs` against the running dashboard | Passed (set `FLIGHTLINE_BROWSER=chromium` to use Playwright's Chromium instead of Edge) |

The break-it tests in `tests/test_break_it.py` feed the manifest reader and the row checks inputs a real sender might produce: negative or decimal engine numbers, blank lines, Windows line endings, NaN and infinity readings, cycle 0. They also pin two limits on purpose: a manifest saved by Excel as "CSV UTF-8" (with a byte order mark) is refused, and a numeric but implausible reading such as 9,999 is accepted, because the checks cover structure, not plausibility.

If Maven Central rate-limits the Delta download, point Spark at a mirror with a `spark-defaults.conf` containing `spark.jars.repositories https://maven-central.storage-download.googleapis.com/maven2` and set `SPARK_CONF_DIR` to its folder.

## License

MIT. See [LICENSE](LICENSE). Data sets downloaded by the scripts (MovieLens, NASA C-MAPSS, ARC-Easy, model files) keep their own terms and are not included.
