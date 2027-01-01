"""Test whole batches: what consumers can see, and what happens on reruns and failures."""

import shutil
from pathlib import Path

import pytest
from conftest import TOY, line, write_batch

from quality_lakehouse import fd001, pipeline
from quality_lakehouse.pipeline import ReconciliationError, RunIdError, run_batch
from quality_lakehouse.tables import TABLES

ROOT = Path(__file__).parent.parent


def visible(spark, schema) -> list[tuple]:
    """Return what a consumer sees: (run_id, split, engine, cycle)."""
    view = spark.table(f"{schema}.eligible_readings")
    return sorted(tuple(row) for row in view.select("run_id", "split", "engine", "cycle").collect())


def contents(spark, schema) -> dict:
    """Return every row of every table, to compare before and after."""
    return {name: sorted(map(str, spark.table(f"{schema}.{name}").collect())) for name in TABLES}


def test_toy_batch_holds_four_engines_and_a_rerun_changes_nothing(spark):
    counts = run_batch(spark, TOY, "toy-1", "toy")
    assert counts == {
        "run_id": "toy-1",
        "raw_rows": 9,
        "invalid_rows": 1,
        "accepted_engines": 1,
        "held_engines": 4,
        "eligible_rows": 2,
    }
    held = spark.table("toy.engine_status").filter("status = 'held'").collect()
    assert {row["engine"]: row["reasons"] for row in held} == {
        2: "duplicate_reading",
        3: "missing_cycle",
        4: "invalid_row",
        5: "absent_engine",
    }
    assert visible(spark, "toy") == [("toy-1", "toy", 1, 1), ("toy-1", "toy", 1, 2)]

    # The evidence points back to the exact line that arrived.
    bad = spark.table("toy.findings").filter("reason = 'invalid_row'").first()
    assert bad["raw_line"] == (TOY / "toy.txt").read_text().splitlines()[bad["line_number"] - 1]

    before = contents(spark, "toy")
    assert run_batch(spark, TOY, "toy-1", "toy") == counts
    assert contents(spark, "toy") == before


def test_consumers_keep_the_last_good_run_when_a_new_one_fails(spark, tmp_path, monkeypatch):
    first = write_batch(tmp_path / "1", [("train", 1, 1)], train=[line(1, 1)])
    second = write_batch(tmp_path / "2", [("train", 2, 1)], train=[line(2, 1)])
    old, new = [("run-1", "train", 1, 1)], [("run-2", "train", 2, 1)]
    run_batch(spark, first, "run-1", "failures")
    assert visible(spark, "failures") == old

    # Crash after every table is written but before the run is published.
    with monkeypatch.context() as patch:
        patch.setattr(pipeline, "publish", lambda *_: 1 / 0)
        with pytest.raises(ZeroDivisionError):
            run_batch(spark, second, "run-2", "failures")
    assert visible(spark, "failures") == old

    # Lose a line while loading. The independent count notices, and nothing is published.
    with monkeypatch.context() as patch:
        patch.setattr(pipeline, "count_lines", lambda _: 2)
        with pytest.raises(ReconciliationError, match="every line in the files"):
            run_batch(spark, second, "run-2", "failures")
    assert visible(spark, "failures") == old

    # The same run ID can finish the job. Repeating the older run does not bring it back.
    run_batch(spark, second, "run-2", "failures")
    assert visible(spark, "failures") == new
    run_batch(spark, first, "run-1", "failures")
    assert visible(spark, "failures") == new

    # A run ID cannot be reused for different data.
    with pytest.raises(RunIdError, match="different files"):
        run_batch(spark, first, "run-2", "failures")
    assert visible(spark, "failures") == new


def test_a_batch_with_nothing_usable_shows_consumers_nothing(spark, tmp_path):
    batch = write_batch(tmp_path / "batch", [("train", 1, 1), ("test", 1, 1)], train=[])
    counts = run_batch(spark, batch, "empty", "nothing")
    assert (counts["raw_rows"], counts["held_engines"], counts["eligible_rows"]) == (0, 2, 0)
    assert visible(spark, "nothing") == []


@pytest.mark.parametrize("run_id", ["", "a b", "x' OR '1'='1", "../up"])
def test_refuses_an_unsafe_run_id(spark, run_id):
    with pytest.raises(RunIdError):
        run_batch(spark, TOY, run_id, "unused")


def test_line_counts_agree_with_and_without_a_final_newline(spark, tmp_path):
    batch = write_batch(tmp_path / "batch", [("a", 1, 1)], a=["x", "y"])
    (batch / "b.txt").write_bytes(b"x\r\n\r\ny")
    lines = pipeline.read_lines(spark, batch).orderBy("split", "line_number").collect()
    assert [(row["split"], row["line_number"], row["raw_line"]) for row in lines] == [
        ("a", 1, "x"), ("a", 2, "y"), ("b", 1, "x"), ("b", 2, ""), ("b", 3, "y"),
    ]  # fmt: skip
    assert pipeline.count_lines(batch) == len(lines)


@pytest.fixture(scope="module")
def fd001_batches(tmp_path_factory):
    clean = ROOT / fd001.CLEAN
    if not (clean / "train.txt").exists():
        pytest.skip("needs the NASA files: uv run python -m quality_lakehouse.fd001")
    folder = tmp_path_factory.mktemp("fd001")
    shutil.copytree(clean, folder / "clean")
    fd001.plant_faults(folder / "clean", folder / "faulty")
    return folder


def test_fd001_with_three_faults_holds_exactly_three_engines(spark, fd001_batches):
    counts = run_batch(spark, fd001_batches / "faulty", "faulty", "fd001_faulty")
    assert counts == {
        "run_id": "faulty",
        "raw_rows": 33_727,
        "invalid_rows": 1,
        "accepted_engines": 197,
        "held_engines": 3,
        "eligible_rows": 33_283,
    }
    findings = spark.table("fd001_faulty.findings").collect()
    assert {(row["split"], row["engine"], row["cycle"], row["reason"]) for row in findings} == {
        ("test", 1, 5, "duplicate_reading"),
        ("train", 2, 2, "missing_cycle"),
        ("test", 3, 4, "invalid_row"),
    }
    view = spark.table("fd001_faulty.eligible_readings")
    assert view.count() == 33_283
    assert view.filter(
        "(split = 'test' AND engine IN (1, 3)) OR (split = 'train' AND engine = 2)"
    ).isEmpty()


def test_fd001_without_faults_is_accepted_whole(spark, fd001_batches):
    counts = run_batch(spark, fd001_batches / "clean", "clean", "fd001_clean")
    assert (counts["held_engines"], counts["eligible_rows"]) == (0, 33_727)
