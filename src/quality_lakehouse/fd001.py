"""Download NASA's FD001 engine data and make a copy with three known faults.

FD001 is simulated turbofan data from NASA's C-MAPSS program. NASA's catalog does not state
a license, so the files are downloaded to data/ and never committed.

Run it with:  uv run python -m quality_lakehouse.fd001
"""

import hashlib
import shutil
import urllib.request
from pathlib import Path

# One exact commit of a public copy, so the files can never change underneath us.
SOURCE = (
    "https://raw.githubusercontent.com/edwardzjl/CMAPSSData/"
    "ed40e40e38f95fcfb84a8f48972a3f22a46fbb1d/"
)
SHA256 = {
    "train_FD001.txt": "963b5e22825b34d8b21c69e1aeb4af3e647050eb672ee8834ba4b5d91d2de0f8",
    "test_FD001.txt": "3cda7109ce17bafb5443f2ac926cfcf88154b941b8c4cf95eb55d1ddd6f52851",
}
MANIFEST = Path("manifests/fd001.csv")
CLEAN = Path("data/fd001-clean")
FAULTY = Path("data/fd001-faulty")


def download(folder: Path = CLEAN) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    for name, expected in SHA256.items():
        with urllib.request.urlopen(SOURCE + name, timeout=60) as response:
            content = response.read()
        if hashlib.sha256(content).hexdigest() != expected:
            raise ValueError(f"{name} is not the file this project was tested with")
        split = name.removesuffix("_FD001.txt")
        (folder / f"{split}.txt").write_bytes(content)
    shutil.copy(MANIFEST, folder / "manifest.csv")


def plant_faults(clean: Path = CLEAN, faulty: Path = FAULTY) -> None:
    """Repeat one reading, remove one and corrupt one. The total line count stays the same,
    so a check that only counts lines would pass this batch."""
    train = (clean / "train.txt").read_text().splitlines()
    test = (clean / "test.txt").read_text().splitlines()

    del train[find(train, engine=2, cycle=2)]

    repeated = find(test, engine=1, cycle=5)
    test.insert(repeated, test[repeated])

    corrupted = find(test, engine=3, cycle=4)
    values = test[corrupted].split()
    values[5] = "oops"  # sensor_1 comes after engine, cycle and three settings
    test[corrupted] = " ".join(values)

    faulty.mkdir(parents=True, exist_ok=True)
    (faulty / "train.txt").write_text("\n".join(train) + "\n")
    (faulty / "test.txt").write_text("\n".join(test) + "\n")
    shutil.copy(clean / "manifest.csv", faulty / "manifest.csv")


def find(lines: list[str], engine: int, cycle: int) -> int:
    """Return the position of the one line for this engine and cycle."""
    matches = [
        position
        for position, line in enumerate(lines)
        if line.split()[:2] == [str(engine), str(cycle)]
    ]
    if len(matches) != 1:
        raise ValueError(f"expected one line for engine {engine} cycle {cycle}: {len(matches)}")
    return matches[0]


if __name__ == "__main__":
    download()
    plant_faults()
    print(f"wrote {CLEAN} and {FAULTY}")
