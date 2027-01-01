"""The quality rules. Each one takes tables and returns the problems it found.

Nothing here writes anything. A finding has the same six columns whichever rule made it:
split, engine, cycle, line_number, reason, detail.
"""

from functools import reduce

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

SETTINGS = [f"setting_{n}" for n in range(1, 4)]
SENSORS = [f"sensor_{n}" for n in range(1, 22)]
MEASUREMENTS = SETTINGS + SENSORS
# The order of the values on each line of a data file.
FIELDS = ["engine", "cycle", *MEASUREMENTS]

# `split` is part of the key because train engine 1 and test engine 1 are different engines.
ENGINE = ["split", "engine"]
READING = ["split", "engine", "cycle"]


def parse(raw: DataFrame) -> DataFrame:
    """Split each raw line into typed columns, and say what is wrong with it, if anything.

    `problem` is empty for a good line. A bad value becomes null instead of stopping the run.
    """
    values = F.split(F.trim("raw_line", F.lit(" \t")), r"\s+")
    texts = {name: F.get(values, F.lit(position)) for position, name in enumerate(FIELDS)}
    types = {name: "int" if name in ("engine", "cycle") else "double" for name in FIELDS}
    numbers = {name: texts[name].try_cast(types[name]) for name in FIELDS}

    wrong_count = F.when(
        F.size(values) != len(FIELDS),
        F.concat(F.lit(f"expected {len(FIELDS)} values, found "), F.size(values)),
    )
    bad_values = [
        F.when(
            ~_is_finite(numbers[name]),
            F.concat(F.lit(f"{name} is not a usable number: "), texts[name]),
        )
        for name in FIELDS
    ]
    # coalesce takes the first one that is not null, so each line reports one problem.
    problem = F.coalesce(wrong_count, *bad_values)

    return raw.select(
        "split",
        "source_file",
        "line_number",
        *[numbers[name].alias(name) for name in FIELDS],
        problem.alias("problem"),
    )


def _is_finite(number: Column) -> Column:
    # "NaN" and "Infinity" are valid doubles to Spark, but useless as sensor readings.
    # Spark sorts NaN above infinity, so this one comparison rules out both.
    return F.coalesce(F.abs(number) < F.lit(float("inf")), F.lit(False))


def find_problems(rows: DataFrame, manifest: DataFrame) -> DataFrame:
    """Run every rule and stack the results into one table."""
    rules = [
        unreadable_engine(rows),
        invalid_row(rows),
        duplicate_reading(rows),
        absent_engine(rows, manifest),
        missing_cycle(rows, manifest),
        unexpected_engine(rows, manifest),
        unexpected_cycle(rows, manifest),
    ]
    return reduce(DataFrame.unionByName, rules)


def unreadable_engine(rows: DataFrame) -> DataFrame:
    """A line that does not say which engine it belongs to.

    It cannot hold an engine by itself. If it was a real reading, the engine it came from
    is now one cycle short, and `missing_cycle` holds that engine.
    """
    bad = rows.filter("engine IS NULL")
    return _findings(bad, "unreadable_engine", F.col("problem"))


def invalid_row(rows: DataFrame) -> DataFrame:
    bad = rows.filter("engine IS NOT NULL AND problem IS NOT NULL")
    return _findings(bad, "invalid_row", F.col("problem"))


def duplicate_reading(rows: DataFrame) -> DataFrame:
    """One finding for each repeated reading, even if the copies are identical."""
    repeated = (
        rows.filter("engine IS NOT NULL AND cycle IS NOT NULL")
        .groupBy(READING)
        .agg(F.sort_array(F.collect_list("line_number")).alias("lines"))
        .filter(F.size("lines") > 1)
        .withColumn("line_number", F.element_at("lines", 1))
    )
    lines = F.array_join(F.col("lines").cast("array<string>"), ", ")
    return _findings(repeated, "duplicate_reading", F.concat(F.lit("on lines "), lines))


def absent_engine(rows: DataFrame, manifest: DataFrame) -> DataFrame:
    """An expected engine with no rows at all."""
    absent = _no_line(manifest.join(rows, ENGINE, "left_anti"))
    detail = F.concat(F.lit("expected "), "last_cycle", F.lit(" cycles, found none"))
    return _findings(absent.withColumn("cycle", F.lit(None).cast("int")), "absent_engine", detail)


def missing_cycle(rows: DataFrame, manifest: DataFrame) -> DataFrame:
    """A gap in an engine's history, including cycles cut off at the end."""
    expected = manifest.join(rows, ENGINE, "left_semi").withColumn(
        "cycle", F.explode(F.sequence(F.lit(1), "last_cycle"))
    )
    missing = _no_line(expected.join(rows, READING, "left_anti"))
    return _findings(missing, "missing_cycle", F.lit("expected by the manifest"))


def unexpected_engine(rows: DataFrame, manifest: DataFrame) -> DataFrame:
    extra = (
        rows.filter("engine IS NOT NULL")
        .join(manifest, ENGINE, "left_anti")
        .groupBy(ENGINE)
        .agg(F.count("*").alias("rows"), F.min("line_number").alias("line_number"))
        .withColumn("cycle", F.lit(None).cast("int"))
    )
    detail = F.concat("rows", F.lit(" rows, not in the manifest"))
    return _findings(extra, "unexpected_engine", detail)


def unexpected_cycle(rows: DataFrame, manifest: DataFrame) -> DataFrame:
    outside = rows.join(manifest, ENGINE).filter("cycle < 1 OR cycle > last_cycle")
    detail = F.concat(F.lit("the manifest ends at cycle "), "last_cycle")
    return _findings(outside, "unexpected_cycle", detail)


def _no_line(problems: DataFrame) -> DataFrame:
    # Something that is missing has no line to point at.
    return problems.withColumn("line_number", F.lit(None).cast("int"))


def _findings(problems: DataFrame, reason: str, detail: Column) -> DataFrame:
    return problems.select(
        *READING, "line_number", F.lit(reason).alias("reason"), detail.alias("detail")
    )


def decide(rows: DataFrame, manifest: DataFrame, findings: DataFrame) -> DataFrame:
    """Accept or hold each engine. One finding is enough to hold it."""
    found = rows.filter("engine IS NOT NULL").groupBy(ENGINE).agg(F.count("*").alias("raw_rows"))
    reasons = findings.groupBy(ENGINE).agg(F.sort_array(F.collect_set("reason")).alias("reasons"))
    # The full join keeps both kinds of surprise: engines expected but not found, and
    # engines found but not expected. Counting the rows alone would only see the second.
    return (
        manifest.join(found, ENGINE, "full")
        .join(reasons, ENGINE, "left")
        .select(
            *ENGINE,
            "last_cycle",
            F.coalesce("raw_rows", F.lit(0)).alias("raw_rows"),
            F.when(F.col("reasons").isNull(), "accepted").otherwise("held").alias("status"),
            F.coalesce(F.array_join("reasons", ", "), F.lit("")).alias("reasons"),
        )
    )
