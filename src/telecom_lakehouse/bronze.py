"""Bronze layer: land raw files as-is, with ingestion metadata."""

from __future__ import annotations

import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .config import Config
from .schemas import SOURCES
from .storage import Lakehouse

log = logging.getLogger(__name__)


def ingest_source(spark: SparkSession, lake: Lakehouse, cfg: Config, source: str,
                  batch_date: str, run_id: str) -> int:
    """Load landing/<source>/<batch_date>/ into bronze/<source>. Returns the row count.

    Re-running the same batch replaces its partition, so ingestion is idempotent.
    """
    spec = SOURCES[source]
    path = f"{cfg.landing_root}/{spec['subdir']}/{batch_date}"
    if not lake.path_exists(path):
        log.info("bronze/%s: no files for %s", source, batch_date)
        return 0

    reader = spark.read.schema(spec["schema"])
    if spec["format"] == "csv":
        reader = reader.option("header", "true").option("mode", "PERMISSIVE")
        df = reader.csv(path)
    else:
        reader = reader.option("mode", "PERMISSIVE") \
            .option("columnNameOfCorruptRecord", "_corrupt_record")
        df = reader.json(path)

    df = (
        df.withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_batch_date", F.lit(batch_date).cast("date"))
        .withColumn("_run_id", F.lit(run_id))
    )
    lake.overwrite_partitions(df, f"bronze/{source}", ["_batch_date"])
    count = lake.read(f"bronze/{source}").filter(F.col("_batch_date") == F.lit(batch_date)).count()
    log.info("bronze/%s: %d rows for %s", source, count, batch_date)
    return count


def run_bronze(spark: SparkSession, lake: Lakehouse, cfg: Config, batch_date: str,
               run_id: str) -> dict[str, int]:
    return {source: ingest_source(spark, lake, cfg, source, batch_date, run_id)
            for source in SOURCES}
