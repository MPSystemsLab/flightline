"""Make Flightline's read-only snapshots and measure repeated publication in isolation."""

import argparse
import json
import tempfile
from pathlib import Path

from quality_lakehouse.pipeline import fingerprint_of, run_batch
from quality_lakehouse.report import FINDING_COLUMNS
from quality_lakehouse.session import local_spark

BATCHES = ("fleet", "toy", "fd001")
OUTPUT = Path(__file__).with_name("flightline") / "snapshots"
LENGTHS = (6, 8, 5, 8, 6, 7, 4, 5, 8, 7, 6, 8)


def synthetic(folder: Path, name: str, faults: bool) -> Path:
    """Prepare an independent clean reference. Never infer a missing measurement."""
    lengths = LENGTHS if name == "fleet" else (2, 2, 3, 2, 2)
    folder.mkdir(parents=True, exist_ok=True)
    manifest = ["split,engine,last_cycle"]
    lines = []
    for engine, count in enumerate(lengths, start=1):
        manifest.append(f"{name},{engine},{count}")
        if faults and engine == 7:
            continue
        block = []
        for cycle in range(1, count + 1):
            if faults and (engine, cycle) == (9, 3):
                continue
            values = [f"{sensor * 10 + 100}.{cycle}" for sensor in range(1, 22)]
            if faults and (engine, cycle) == (12, 6):
                values[0] = "oops"
            block.append(f"{engine} {cycle} 0.0 0.0 100.0 " + " ".join(values))
        lines.extend(block)
        if faults and engine == 3:
            lines.extend(block)
    (folder / "manifest.csv").write_text("\n".join(manifest) + "\n")
    (folder / f"{name}.txt").write_text("\n".join(lines) + "\n")
    return folder


def fixture(name, stage, temp):
    if name not in BATCHES or stage not in ("incoming", "corrected"):
        raise ValueError("Unknown sample")
    if name == "fd001":
        return Path("data/fd001-" + ("faulty" if stage == "incoming" else "clean"))
    if name == "toy" and stage == "incoming":
        return Path("batches/toy")
    return synthetic(temp / name / stage, name, stage == "incoming")


def capture(spark, batch, name, stage):
    schema = "audit_" + name
    run = run_batch(spark, batch, name + "-" + stage, schema)

    def table(key):
        return spark.table(f"{schema}.{key}").filter(f"run_id = '{run['run_id']}'")

    published = table("runs").first()
    status = table("engine_status").orderBy("split", "engine").collect()
    records = [
        dict(
            split=e.split,
            engine=e.engine,
            expected=e.last_cycle,
            received=e.raw_rows,
            status=e.status,
            findings=[],
        )
        for e in status
    ]
    by_key = {(r["split"], r["engine"]): r["findings"] for r in records}
    findings = (
        table("findings")
        .select(FINDING_COLUMNS)
        .orderBy("split", "engine", "cycle", "reason", "line_number")
    )
    for row in findings.collect():
        by_key[(row.split, row.engine)].append(
            dict(reason=row.reason, cycle=row.cycle, line=row.line_number, detail=row.detail)
        )
    consumer = spark.table(f"{schema}.eligible_readings")
    keys = ["split", "engine", "cycle"]
    visible = consumer.filter(consumer.run_id == run["run_id"]).count()
    unique = consumer.select(keys).distinct().count()
    if visible != run["eligible_rows"] or visible != unique or consumer.count() != visible:
        raise ValueError("Consumer view disagrees with the published count")
    return {
        **run,
        "fingerprint": published.input_fingerprint,
        "engines": records,
        "visible": visible,
        "unique": unique,
    }


def repeat(spark, batch, name, original):
    """Read the consumer view after rewriting the same run ID, including its publication time."""

    def publication():
        rows = (
            spark.table(f"audit_{name}.runs")
            .filter(f"run_id = '{name}-corrected'")
            .select("published_at")
            .collect()
        )
        if len(rows) != 1:
            raise ValueError("Expected one publication")
        return rows[0][0]

    before = publication()
    replay = capture(spark, batch, name, "corrected")
    if replay != original or publication() != before:
        raise ValueError("Replay changed the report or publication timestamp")
    return {
        "run_id": replay["run_id"],
        "first": original["visible"],
        "second": replay["visible"],
        "distinct": replay["unique"],
        "publications": 1,
        "same_timestamp": True,
    }


def generate(names, *, live=False, progress=print):
    """Run in a fresh catalog. No access to the default lakehouse or any external service."""
    with tempfile.TemporaryDirectory(prefix="flightline-") as tmp:
        root = Path(tmp)
        progress("Starting local Spark")
        spark = local_spark(root / "catalog")
        try:
            for name in names:
                batch = fixture(name, "corrected", root)
                if live:
                    saved = json.loads((OUTPUT / f"{name}.json").read_text())
                    if fingerprint_of(batch) != saved["corrected"]["fingerprint"]:
                        raise ValueError("Reference does not match this snapshot")
                else:
                    progress(f"Checking {name} input")
                    incoming = capture(spark, fixture(name, "incoming", root), name, "incoming")
                progress("Publishing corrected sample")
                reference = capture(spark, batch, name, "corrected")
                if live and reference != saved["corrected"]:
                    raise ValueError("Live results disagree with the reference")
                progress("Repeating the same run ID")
                proof = repeat(spark, batch, name, reference)
                if live:
                    return proof
                result = {
                    "name": name,
                    "incoming": incoming,
                    "corrected": reference,
                    "replay": proof,
                }
                OUTPUT.mkdir(parents=True, exist_ok=True)
                path = OUTPUT / f"{name}.json"
                path.write_text(json.dumps(result, indent=2) + "\n")
                progress(f"Saved {path.name}: {proof}")
        finally:
            spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fd001", action="store_true", help="Include local FD001 files")
    parser.add_argument("--verify", choices=BATCHES, help="Repeat a saved corrected sample")
    args = parser.parse_args()
    if args.verify:
        proof = generate([args.verify], live=True)
        print(json.dumps(proof))
    else:
        generate(BATCHES if args.fd001 else BATCHES[:2])


if __name__ == "__main__":
    main()
