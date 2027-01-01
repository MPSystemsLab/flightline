"""Run one batch: load it, check it, decide on each engine, then publish.

A batch is a folder with a manifest.csv and one .txt data file for each split.

Run it with:  uv run python -m quality_lakehouse.pipeline batches/toy --run-id toy-1
"""

import argparse
import hashlib
import re
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from quality_lakehouse.checks import READING, decide, find_problems, parse
from quality_lakehouse.manifest import read_manifest
from quality_lakehouse.tables import create_tables, replace_run

SCHEMA = "quality"


class RunIdError(ValueError):
    """The run ID is malformed, or already belongs to a different batch."""


class ReconciliationError(RuntimeError):
    """The numbers do not add up, so the run was not published."""


def run_batch(spark: SparkSession, batch: Path, run_id: str, schema: str = SCHEMA) -> dict:
    """Process a batch and return its counts. Running it again changes nothing."""
    # The run ID goes into SQL text, so allow only characters that are safe there.
    if not re.fullmatch(r"[A-Za-z0-9_-]+", run_id):
        raise RunIdError("a run ID may contain only letters, digits, - and _")
    batch = Path(batch).resolve()
    engines = read_manifest(batch / "manifest.csv")
    fingerprint = fingerprint_of(batch)

    create_tables(spark, schema)
    refuse_reused_id(spark, schema, run_id, fingerprint)

    def save(data: DataFrame, table: str) -> DataFrame:
        """Write this run's rows, then return them as read back from the table."""
        name = f"{schema}.{table}"
        columns = [column for column in spark.table(name).columns if column != "run_id"]
        replace_run(data.select(F.lit(run_id).alias("run_id"), *columns), name, run_id)
        return spark.table(name).filter(F.col("run_id") == run_id).drop("run_id")

    raw = save(read_lines(spark, batch), "raw_lines")
    manifest = save(
        spark.createDataFrame(engines, "split string, engine int, last_cycle int"), "manifest"
    )
    rows = save(parse(raw), "parsed_lines")
    problems = find_problems(rows, manifest)
    findings = save(
        problems.join(raw.drop("source_file"), ["split", "line_number"], "left"), "findings"
    )
    status = save(decide(rows, manifest, findings), "engine_status")

    counts = reconcile(batch, raw, rows, status)
    publish(spark, schema, run_id, fingerprint, counts)
    return {"run_id": run_id, **counts}


def data_files(batch: Path) -> list[Path]:
    files = sorted(batch.glob("*.txt"))
    if not files:
        raise FileNotFoundError(f"no .txt data files in {batch}")
    return files


def fingerprint_of(batch: Path) -> str:
    """Hash the names and contents of the batch, so any change to it is noticed."""
    digest = hashlib.sha256()
    for path in [batch / "manifest.csv", *data_files(batch)]:
        content = hashlib.sha256(path.read_bytes()).hexdigest()
        digest.update(f"{path.name} {content}\n".encode())
    return digest.hexdigest()


def refuse_reused_id(spark: SparkSession, schema: str, run_id: str, fingerprint: str) -> None:
    earlier = spark.table(f"{schema}.runs").filter(F.col("run_id") == run_id).first()
    if earlier and earlier["input_fingerprint"] != fingerprint:
        raise RunIdError(f"{run_id} was already published from different files; use a new run ID")


def read_lines(spark: SparkSession, batch: Path) -> DataFrame:
    """Return every line of every data file with its file name and line number.

    Spark normally reads lines in parallel and does not number them. Reading each file as
    one piece keeps the order, but it means a single file has to fit in memory.
    """
    files = spark.read.text([str(path) for path in data_files(batch)], wholetext=True)
    lines = F.split("value", "\r?\n")
    # A file that ends with a newline gives one empty piece at the end. It is not a line.
    lines = F.when(F.element_at(lines, -1) == "", F.slice(lines, 1, F.size(lines) - 1)).otherwise(
        lines
    )
    return files.select(
        F.col("_metadata.file_name").alias("source_file"), F.posexplode(lines)
    ).select(
        F.regexp_replace("source_file", r"\.txt$", "").alias("split"),
        "source_file",
        (F.col("pos") + 1).alias("line_number"),
        F.col("col").alias("raw_line"),
    )


def count_lines(batch: Path) -> int:
    """Count the lines without Spark, as an independent check on `read_lines`."""
    total = 0
    for path in data_files(batch):
        content = path.read_bytes()
        total += content.count(b"\n") + (not content.endswith(b"\n") and content != b"")
    return total


def reconcile(batch: Path, raw: DataFrame, rows: DataFrame, status: DataFrame) -> dict:
    """Check that every line is accounted for, and stop the run if not."""
    accepted = status.filter("status = 'accepted'")
    eligible = rows.join(accepted, ["split", "engine"], "left_semi")
    counts = {
        "raw_rows": raw.count(),
        "invalid_rows": rows.filter("problem IS NOT NULL").count(),
        "accepted_engines": accepted.count(),
        "held_engines": status.filter("status = 'held'").count(),
        "eligible_rows": eligible.count(),
    }
    promised = accepted.agg(F.coalesce(F.sum("last_cycle"), F.lit(0))).first()[0]
    usable = eligible.filter("problem IS NULL").select(READING).distinct().count()
    checks = {
        "every line in the files was loaded": counts["raw_rows"] == count_lines(batch),
        "every loaded line was parsed": counts["raw_rows"] == rows.count(),
        "accepted engines have exactly the usable rows the manifest promised": (
            counts["eligible_rows"] == promised == usable
        ),
    }
    failed = [check for check, passed in checks.items() if not passed]
    if failed:
        raise ReconciliationError(f"not published, because this is false: {'; '.join(failed)}")
    return counts


def publish(spark: SparkSession, schema: str, run_id: str, fingerprint: str, counts: dict) -> None:
    """Make this run the one consumers see. This is the last step on purpose.

    Until this row exists, the consumer view keeps showing the previous run. A run that is
    already published keeps its original time, so repeating an old run does not bring it back.
    """
    row = spark.createDataFrame(
        [(run_id, fingerprint, *counts.values())],
        "run_id string, input_fingerprint string, "
        + ", ".join(f"{name} bigint" for name in counts),
    ).withColumn("published_at", F.current_timestamp())
    row.createOrReplaceTempView("new_run")
    spark.sql(f"""
        MERGE INTO {schema}.runs AS runs USING new_run ON runs.run_id = new_run.run_id
        WHEN NOT MATCHED THEN INSERT *
    """)


def main() -> None:
    from quality_lakehouse.report import write_report
    from quality_lakehouse.session import local_spark

    parser = argparse.ArgumentParser(description="Check a batch and publish what passes.")
    parser.add_argument("batch", type=Path)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--report", type=Path, help="also write a hold report to this folder")
    args = parser.parse_args()

    spark = local_spark()
    for name, count in run_batch(spark, args.batch, args.run_id).items():
        print(f"{name:17} {count}")
    held = spark.table(f"{SCHEMA}.engine_status").filter(
        (F.col("run_id") == args.run_id) & (F.col("status") == "held")
    )
    for engine in held.orderBy("split", "engine").collect():
        print(f"held: {engine['split']} engine {engine['engine']} ({engine['reasons']})")
    if args.report:
        write_report(spark, args.run_id, args.report, SCHEMA)
        print(f"wrote {args.report}/report.md")


if __name__ == "__main__":
    main()
