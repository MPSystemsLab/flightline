"""The tables, and the one view that consumers read."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from quality_lakehouse.checks import MEASUREMENTS

TABLES = {
    # Every line exactly as it arrived, so any decision can be traced back to it.
    "raw_lines": """
        run_id STRING NOT NULL, split STRING NOT NULL, source_file STRING NOT NULL,
        line_number INT NOT NULL, raw_line STRING NOT NULL""",
    "manifest": """
        run_id STRING NOT NULL, split STRING NOT NULL, engine INT NOT NULL,
        last_cycle INT NOT NULL""",
    # The same lines split into typed columns. `problem` says why a line cannot be used.
    "parsed_lines": f"""
        run_id STRING NOT NULL, split STRING NOT NULL, engine INT, cycle INT,
        source_file STRING NOT NULL, line_number INT NOT NULL,
        {", ".join(f"{name} DOUBLE" for name in MEASUREMENTS)}, problem STRING""",
    # The review evidence: what was wrong, and where.
    "findings": """
        run_id STRING NOT NULL, split STRING NOT NULL, engine INT, cycle INT,
        line_number INT, reason STRING NOT NULL, detail STRING NOT NULL, raw_line STRING""",
    "engine_status": """
        run_id STRING NOT NULL, split STRING NOT NULL, engine INT NOT NULL, last_cycle INT,
        raw_rows BIGINT NOT NULL, status STRING NOT NULL, reasons STRING NOT NULL""",
    # A run appears here only after all of its other tables are written and reconciled.
    "runs": """
        run_id STRING NOT NULL, input_fingerprint STRING NOT NULL,
        published_at TIMESTAMP NOT NULL, raw_rows BIGINT NOT NULL, invalid_rows BIGINT NOT NULL,
        accepted_engines BIGINT NOT NULL, held_engines BIGINT NOT NULL,
        eligible_rows BIGINT NOT NULL""",
}

# A line needs a matching "accepted" row to appear. If the decision is missing for any
# reason, the line stays hidden.
ELIGIBLE_READINGS = """
    CREATE OR REPLACE VIEW {schema}.eligible_readings AS
    SELECT p.* EXCEPT (problem)
    FROM {schema}.parsed_lines p
    LEFT SEMI JOIN {schema}.engine_status s
        ON  s.run_id = p.run_id
        AND s.split = p.split
        AND s.engine = p.engine
        AND s.status = 'accepted'
    WHERE p.run_id = (SELECT max_by(run_id, published_at) FROM {schema}.runs)
"""


def create_tables(spark: SparkSession, schema: str) -> None:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    for name, columns in TABLES.items():
        spark.sql(f"CREATE TABLE IF NOT EXISTS {schema}.{name} ({columns}) USING DELTA")
    spark.sql(ELIGIBLE_READINGS.format(schema=schema))


def replace_run(data: DataFrame, table: str, run_id: str) -> None:
    """Write one run's rows, replacing any that run wrote before.

    A plain append would double the rows when a batch is run again. Delta does the delete
    and the insert as one step, so a crash leaves either the old rows or the new ones.
    """
    data.writeTo(table).overwrite(F.col("run_id") == run_id)
