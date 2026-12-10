"""Spark session factory. Local mode builds a Delta-enabled session; on Databricks it reuses `spark`."""
from __future__ import annotations

import os


def get_spark(app_name: str = "fadp", local_dir: str = "data/_spark"):
    from pyspark.sql import SparkSession

    if os.environ.get("DATABRICKS_RUNTIME_VERSION"):  # pragma: no cover - Databricks only
        return SparkSession.builder.getOrCreate()
    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.appName(app_name).master(os.environ.get("FADP_MASTER", "local[2]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.warehouse.dir", os.path.join(local_dir, "warehouse"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.memory", os.environ.get("FADP_DRIVER_MEMORY", "2g"))
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()
