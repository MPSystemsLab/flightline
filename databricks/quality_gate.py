# Databricks notebook source
# MAGIC %md
# MAGIC # Quality gate on Databricks Free Edition
# MAGIC
# MAGIC **Not yet run on Databricks.** The same code passes its tests on local Spark and Delta.
# MAGIC
# MAGIC 1. In your workspace, choose **Create > Git folder** and clone this repository.
# MAGIC 2. Open this notebook from that folder and run the cell below. It creates the schema and a
# MAGIC    volume called `batches`.
# MAGIC 3. In **Catalog**, open the volume and make a folder called `toy`. Upload the two files from
# MAGIC    `batches/toy` into it.
# MAGIC 4. Optional: run `python -m quality_lakehouse.fd001` on your own computer, then upload the
# MAGIC    three files from `data/fd001-faulty` to a folder called `fd001-faulty`. Free Edition
# MAGIC    limits internet access, so do not count on downloading them from here.
# MAGIC
# MAGIC Free Edition is for non-commercial use.

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = f"{CATALOG}.quality"
BATCHES = f"/Volumes/{CATALOG}/quality/batches"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {SCHEMA}.batches")

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from quality_lakehouse.pipeline import run_batch

# COMMAND ----------

# MAGIC %md
# MAGIC ## The nine-row case
# MAGIC One engine passes. Four are held, including one that never arrived.

# COMMAND ----------

toy = run_batch(spark, f"{BATCHES}/toy", "toy-1", SCHEMA)
assert (toy["raw_rows"], toy["held_engines"], toy["eligible_rows"]) == (9, 4, 2), toy
assert run_batch(spark, f"{BATCHES}/toy", "toy-1", SCHEMA) == toy  # a rerun changes nothing
display(spark.table(f"{SCHEMA}.findings"))

# COMMAND ----------

display(spark.table(f"{SCHEMA}.eligible_readings"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## NASA FD001 with three planted faults

# COMMAND ----------

if os.path.exists(f"{BATCHES}/fd001-faulty"):
    fd001 = run_batch(spark, f"{BATCHES}/fd001-faulty", "fd001-faulty-1", SCHEMA)
    assert (fd001["raw_rows"], fd001["held_engines"], fd001["eligible_rows"]) == (33727, 3, 33283)
    display(spark.sql(f"SELECT * FROM {SCHEMA}.engine_status WHERE status = 'held'"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## What Delta remembers
# MAGIC Every write is a numbered version, so you can see when each run changed a table.

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {SCHEMA}.parsed_lines"))
