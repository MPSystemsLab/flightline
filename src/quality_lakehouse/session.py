"""Start Spark on this computer, with Delta tables that survive between runs."""

from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

LAKEHOUSE_DIR = Path("lakehouse")


def local_spark(folder: Path = LAKEHOUSE_DIR) -> SparkSession:
    """Return a Spark session that keeps its tables in `folder`.

    Databricks provides its own session, so this is only for running locally.
    The first call downloads the Delta library, which needs internet access.
    """
    folder = folder.resolve()
    folder.mkdir(parents=True, exist_ok=True)
    catalog_url = f"jdbc:derby:;databaseName={folder}/catalog;create=true"
    builder = (
        SparkSession.builder.master("local[*]")
        .appName("quality-lakehouse")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        # Where the table files go, and the small database that remembers table names.
        .config("spark.sql.warehouse.dir", str(folder / "tables"))
        .config("spark.hadoop.javax.jdo.option.ConnectionURL", catalog_url)
        .config("spark.driver.extraJavaOptions", f"-Dderby.stream.error.file={folder}/derby.log")
        .enableHiveSupport()
        # Spark splits work into 200 pieces by default, which suits a cluster, not a laptop.
        # Delta does the same for its own bookkeeping, with 50.
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
