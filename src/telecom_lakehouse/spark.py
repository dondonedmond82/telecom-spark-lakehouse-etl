"""Create a Spark session that works locally, on a cluster or on Databricks."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession

from .config import Config


def on_databricks() -> bool:
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


def runtime_settings(cfg: Config) -> dict[str, str]:
    return {
        # Adaptive query execution: coalesces small shuffle partitions and handles skew
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.adaptive.skewJoin.enabled": "true",
        "spark.sql.shuffle.partitions": str(cfg.shuffle_partitions),
        "spark.sql.session.timeZone": cfg.timezone,
        # Overwrite only the partitions present in the data being written
        "spark.sql.sources.partitionOverwriteMode": "dynamic",
        "spark.sql.legacy.timeParserPolicy": "CORRECTED",
        # Small dimension tables (cells) are broadcast to avoid shuffles
        "spark.sql.autoBroadcastJoinThreshold": str(32 * 1024 * 1024),
    }


def get_spark(cfg: Config, app_name: str = "telecom-lakehouse", master: str | None = None) -> SparkSession:
    if on_databricks():
        # Databricks already has Delta Lake and a session
        spark = SparkSession.builder.getOrCreate()
    else:
        builder = (
            SparkSession.builder.appName(app_name)
            .master(master or os.environ.get("SPARK_MASTER", "local[*]"))
            .config("spark.ui.showConsoleProgress", "false")
            .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "2g"))
        )
        if cfg.table_format == "delta":
            from delta import configure_spark_with_delta_pip

            builder = (
                builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                .config("spark.sql.catalog.spark_catalog",
                        "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            )
            builder = configure_spark_with_delta_pip(builder)
        spark = builder.getOrCreate()
        spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))

    for key, value in runtime_settings(cfg).items():
        spark.conf.set(key, value)
    return spark
