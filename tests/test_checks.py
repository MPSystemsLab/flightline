"""Test the rules on their own, without writing any tables."""

import pytest
from conftest import line

from quality_lakehouse.checks import decide, find_problems, parse


def check(spark, lines, manifest):
    """Return the findings as (split, engine, cycle, line_number, reason), and each status."""
    raw = spark.createDataFrame(
        [(split, f"{split}.txt", number, text) for number, (split, text) in enumerate(lines, 1)],
        "split string, source_file string, line_number int, raw_line string",
    )
    expected = spark.createDataFrame(manifest, "split string, engine int, last_cycle int")
    rows = parse(raw)
    findings = find_problems(rows, expected)
    status = decide(rows, expected, findings)
    return (
        {tuple(row)[:5] for row in findings.collect()},
        {(row["split"], row["engine"]): row["status"] for row in status.collect()},
    )


def test_a_complete_engine_is_accepted(spark):
    lines = [("train", line(1, 2)), ("train", line(1, 1))]  # order does not matter
    assert check(spark, lines, [("train", 1, 2)]) == (set(), {("train", 1): "accepted"})


def test_every_kind_of_problem_is_found_and_held(spark):
    lines = [
        ("train", line(1, 1)),
        ("train", line(1, 1)),
        ("train", line(2, 1)),
        ("train", line(2, 3)),
        ("train", line(3, 1)),
        ("train", line(5, 1)),
        ("train", line(5, 2)),
        ("train", line(6, 1)),
        ("train", line(7, 1)),
    ]
    manifest = [("train", 1, 1), ("train", 2, 3), ("train", 3, 2), ("train", 4, 2),
                ("train", 5, 1), ("train", 7, 1)]  # fmt: skip
    findings, status = check(spark, lines, manifest)
    assert findings == {
        ("train", 1, 1, 1, "duplicate_reading"),
        ("train", 2, 2, None, "missing_cycle"),
        ("train", 3, 2, None, "missing_cycle"),  # cut off at the end, so there is no gap to see
        ("train", 4, None, None, "absent_engine"),
        ("train", 5, 2, 7, "unexpected_cycle"),
        ("train", 6, None, 8, "unexpected_engine"),
    }
    assert [engine for (_, engine), result in status.items() if result == "accepted"] == [7]


def test_the_same_engine_number_in_two_splits_is_two_engines(spark):
    lines = [("train", line(1, 1)), ("test", line(1, 1, sensor_4="oops"))]
    findings, status = check(spark, lines, [("train", 1, 1), ("test", 1, 1)])
    assert findings == {("test", 1, 1, 2, "invalid_row")}
    assert status == {("train", 1): "accepted", ("test", 1): "held"}


def test_unusable_lines(spark):
    good = line(1, 1)
    bad = {
        "a word": line(1, 1, sensor_1="oops"),
        "not a number": line(2, 1, setting_1="NaN"),
        "infinite": line(3, 1, sensor_21="Infinity"),
        "too large for a double": line(4, 1, sensor_2="1e999"),
        "a value short": line(5, 1).rsplit(" ", 1)[0],
        "a value over": line(6, 1) + " 1.5",
        "cycle is not whole": line(7, "1.5"),
    }
    lines = [("train", text) for text in bad.values()] + [("test", good)]
    manifest = [("train", engine, 1) for engine in range(1, 8)] + [("test", 1, 1)]
    findings, status = check(spark, lines, manifest)
    # An unreadable cycle also leaves a gap, so engine 7 is reported twice.
    assert findings == {
        ("train", engine, 1 if engine < 7 else None, engine, "invalid_row")
        for engine in range(1, 8)
    } | {("train", 7, 1, None, "missing_cycle")}
    assert [key for key, result in status.items() if result == "accepted"] == [("test", 1)]


@pytest.mark.parametrize("text", ["", "   ", "oops 2 1.5", "99999999999 1"])
def test_a_line_without_an_engine_holds_the_engine_it_came_from(spark, text):
    lines = [("train", line(1, 1)), ("train", text), ("train", line(2, 1))]
    findings, status = check(spark, lines, [("train", 1, 2), ("train", 2, 1)])
    assert {finding[-1] for finding in findings} == {"unreadable_engine", "missing_cycle"}
    assert status == {("train", 1): "held", ("train", 2): "accepted"}
