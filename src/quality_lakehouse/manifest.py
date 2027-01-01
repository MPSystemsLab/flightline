"""Read the manifest: the list of engines a batch is supposed to contain.

The data cannot tell you what is missing from it. An engine that never arrived has
no rows to check, so the expected engines have to come from a separate list.
"""

import csv
from pathlib import Path

COLUMNS = ["split", "engine", "last_cycle"]


class ManifestError(ValueError):
    """The manifest cannot be trusted, so nothing can be checked against it."""


def read_manifest(path: Path) -> list[tuple[str, int, int]]:
    """Return one (split, engine, last_cycle) for each expected engine."""
    with path.open(newline="") as file:
        reader = csv.reader(file)
        header = next(reader, None)
        if header != COLUMNS:
            raise ManifestError(f"{path}: the header must be {','.join(COLUMNS)}")

        engines = {}
        for row in reader:
            where = f"{path} line {reader.line_num}"
            try:
                split, engine, last_cycle = row[0], int(row[1]), int(row[2])
            except (IndexError, ValueError):
                raise ManifestError(f"{where}: expected a split and two whole numbers") from None
            if len(row) != 3 or not split or engine < 1 or last_cycle < 1:
                raise ManifestError(f"{where}: expected a split and two numbers of 1 or more")
            if (split, engine) in engines:
                raise ManifestError(f"{where}: {split} engine {engine} is listed twice")
            engines[split, engine] = last_cycle

    if not engines:
        raise ManifestError(f"{path}: no engines listed")
    return [(split, engine, last) for (split, engine), last in engines.items()]
