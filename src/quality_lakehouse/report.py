"""Write a run's hold report: what was held, why, and on which line."""

import csv
import json
import platform
from pathlib import Path

import delta
import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# raw_line is left out. It stays in the findings table, so the report holds no NASA data.
FINDING_COLUMNS = ["split", "engine", "cycle", "line_number", "reason", "detail"]


def write_report(spark: SparkSession, run_id: str, folder: Path, schema: str) -> None:
    def table(name: str):
        return spark.table(f"{schema}.{name}").filter(F.col("run_id") == run_id)

    run = table("runs").first()
    order = ["split", "engine", "cycle", "reason", "line_number"]
    findings = table("findings").select(FINDING_COLUMNS).orderBy(order).collect()
    held = table("engine_status").filter("status = 'held'").orderBy("split", "engine").collect()

    folder.mkdir(parents=True, exist_ok=True)
    with (folder / "findings.csv").open("w", newline="") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(FINDING_COLUMNS)
        writer.writerows(findings)

    about = {
        "run_id": run_id,
        "input_fingerprint": run["input_fingerprint"],
        "python": platform.python_version(),
        "spark": pyspark.__version__,
        "delta": delta.__version__,
        "system": f"{platform.system()} {platform.machine()}",
    }
    (folder / "about.json").write_text(json.dumps(about, indent=2) + "\n")

    lines = [
        f"# Hold report: {run_id}",
        "",
        "| Count | |",
        "|---|---|",
        f"| Lines received | {run['raw_rows']:,} |",
        f"| Lines that could not be used | {run['invalid_rows']:,} |",
        f"| Engines accepted | {run['accepted_engines']:,} |",
        f"| Engines held | {run['held_engines']:,} |",
        f"| Rows consumers can see | {run['eligible_rows']:,} |",
        "",
        "## Held engines",
        "",
        "| Split | Engine | Rows received | Last cycle expected | Reasons |",
        "|---|---|---|---|---|",
    ]
    for engine in held:
        last_cycle = engine["last_cycle"] or "not in the manifest"
        lines.append(
            f"| {engine['split']} | {engine['engine']} | {engine['raw_rows']} "
            f"| {last_cycle} | {engine['reasons']} |"
        )
    lines += ["", "Every finding, with its line number, is in [findings.csv](findings.csv)."]
    (folder / "report.md").write_text("\n".join(lines) + "\n")
