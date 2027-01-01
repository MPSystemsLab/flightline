"""Shared helpers: one Spark session for all tests, and small batches to feed it."""

import csv
from pathlib import Path

import pytest

from quality_lakehouse.checks import MEASUREMENTS
from quality_lakehouse.session import local_spark

TOY = Path(__file__).parent.parent / "batches" / "toy"


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """Starting Spark takes seconds, so every test shares one session in a temporary folder."""
    session = local_spark(tmp_path_factory.mktemp("lakehouse"))
    yield session
    session.stop()


def line(engine, cycle, **changes) -> str:
    """Return a valid data line, with any measurement replaced: line(1, 1, sensor_1="oops")."""
    values = {name: "1.5" for name in MEASUREMENTS} | changes
    return " ".join([str(engine), str(cycle), *values.values()])


def write_batch(folder: Path, manifest: list[tuple], **splits: list[str]) -> Path:
    """Write a batch folder with one data file for each split."""
    folder.mkdir(parents=True, exist_ok=True)
    with (folder / "manifest.csv").open("w", newline="") as file:
        csv.writer(file).writerows([("split", "engine", "last_cycle"), *manifest])
    for split, lines in splits.items():
        (folder / f"{split}.txt").write_text("".join(text + "\n" for text in lines))
    return folder
