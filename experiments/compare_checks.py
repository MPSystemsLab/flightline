"""Compare this project's gate with two simpler ways to clean the same batch.

1. Drop bad rows: remove invalid lines and repeats, publish the rest.
2. Check without a manifest: group the rows by engine and hold any that look wrong.

Run a batch through the pipeline first, then compare it while it is the latest run:
    uv run python experiments/compare_checks.py toy-1
"""

import argparse

from pyspark.sql import functions as F

from quality_lakehouse.checks import ENGINE, READING
from quality_lakehouse.pipeline import SCHEMA
from quality_lakehouse.session import local_spark


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare the gate with simpler checks.")
    parser.add_argument("run_id")
    run_id = parser.parse_args().run_id
    spark = local_spark()

    def table(name: str):
        return spark.table(f"{SCHEMA}.{name}").filter(F.col("run_id") == run_id)

    published = spark.table(f"{SCHEMA}.eligible_readings")
    if published.filter(F.col("run_id") == run_id).isEmpty():
        parser.error(f"consumers do not see {run_id}; run that batch again with a new run ID")

    held = table("engine_status").filter("status = 'held'").select(ENGINE)
    # Keep every usable line, and one copy of each repeated reading.
    cleaned = table("parsed_lines").filter("problem IS NULL").dropDuplicates(READING)
    for name, result in {"this project": published, "drop bad rows": cleaned}.items():
        from_held = result.join(held, ENGINE, "left_semi").count()
        print(f"{name}: {result.count():,} rows published, {from_held:,} from held engines")

    rows = table("parsed_lines").filter("engine IS NOT NULL")
    looks_wrong = (
        rows.groupBy(ENGINE)
        .agg(
            F.count("problem").alias("invalid"),
            F.count("*").alias("rows"),
            F.countDistinct("cycle").alias("cycles"),
            F.max("cycle").alias("last"),
        )
        .filter("invalid > 0 OR rows > cycles OR cycles < last")
    )
    overlooked = held.join(looks_wrong, ENGINE, "left_anti").orderBy(ENGINE).collect()
    names = ", ".join(f"{e['split']} engine {e['engine']}" for e in overlooked) or "none"
    print(f"check without manifest: {looks_wrong.count()} of {held.count()} holds, missed: {names}")


if __name__ == "__main__":
    main()
