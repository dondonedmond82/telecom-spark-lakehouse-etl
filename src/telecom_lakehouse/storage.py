"""Read and write lakehouse tables in Delta Lake (default) or Parquet.

Delta Lake gives ACID transactions, MERGE (upserts), time travel and OPTIMIZE / Z-ORDER.
The Parquet mode exists for local development and tests where the Delta Lake
JARs are not available; it emulates upserts by rewriting the table. In Parquet
mode, read a table again after writing to it: a DataFrame read before the write
points to files that no longer exist.
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession

log = logging.getLogger(__name__)


class Lakehouse:
    def __init__(self, spark: SparkSession, root: str, table_format: str = "delta"):
        if table_format not in ("delta", "parquet"):
            raise ValueError("table_format must be 'delta' or 'parquet'")
        self.spark = spark
        self.root = root.rstrip("/")
        self.format = table_format

    # ---------- paths ----------
    def path(self, name: str) -> str:
        return f"{self.root}/{name}"

    def _fs(self, path: str):
        jvm = self.spark._jvm
        hpath = jvm.org.apache.hadoop.fs.Path(path)
        return hpath.getFileSystem(self.spark._jsc.hadoopConfiguration()), hpath

    def path_exists(self, path: str) -> bool:
        fs, hpath = self._fs(path)
        return bool(fs.exists(hpath))

    def exists(self, name: str) -> bool:
        path = self.path(name)
        if not self.path_exists(path):
            return False
        if self.format == "delta":
            from delta.tables import DeltaTable

            return DeltaTable.isDeltaTable(self.spark, path)
        return True

    # ---------- reads ----------
    def read(self, name: str) -> DataFrame:
        return self.spark.read.format(self.format).load(self.path(name))

    # ---------- writes ----------
    def _writer(self, df: DataFrame, mode: str, partition_by: list[str] | None):
        writer = df.write.format(self.format).mode(mode)
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        return writer

    def append(self, df: DataFrame, name: str, partition_by: list[str] | None = None) -> None:
        writer = self._writer(df, "append", partition_by)
        if self.format == "delta":
            writer = writer.option("mergeSchema", "true")
        writer.save(self.path(name))

    def overwrite(self, df: DataFrame, name: str, partition_by: list[str] | None = None) -> None:
        """Replace the whole table. Safe even if `df` was read from the same table."""
        if self.format == "delta":
            # Delta reads a consistent snapshot, so overwriting the source table is safe
            self._writer(df, "overwrite", partition_by).option("overwriteSchema", "true") \
                .save(self.path(name))
        else:
            self._swap_write(df, name, partition_by)

    def overwrite_partitions(self, df: DataFrame, name: str, partition_by: list[str]) -> None:
        """Replace only the partitions present in `df` (idempotent re-runs of a batch)."""
        if not self.exists(name):
            self._writer(df, "overwrite", partition_by).save(self.path(name))
            return
        self._writer(df, "overwrite", partition_by) \
            .option("partitionOverwriteMode", "dynamic").save(self.path(name))

    def upsert(self, df: DataFrame, name: str, keys: list[str],
               partition_by: list[str] | None = None) -> None:
        """Insert new rows and update existing ones (matched on `keys`).

        `df` must not contain two rows with the same key.
        """
        if not self.exists(name):
            self._writer(df, "overwrite", partition_by).save(self.path(name))
            return
        if self.format == "delta":
            from delta.tables import DeltaTable

            condition = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys)
            (DeltaTable.forPath(self.spark, self.path(name)).alias("t")
             .merge(df.alias("s"), condition)
             .whenMatchedUpdateAll()
             .whenNotMatchedInsertAll()
             .execute())
            return
        existing = self.read(name)
        kept = existing.join(df.select(*keys).distinct(), keys, "left_anti")
        self._swap_write(kept.unionByName(df, allowMissingColumns=True), name, partition_by)

    def _swap_write(self, df: DataFrame, name: str, partition_by: list[str] | None) -> None:
        """Write to a temporary folder, then swap it in (Parquet mode)."""
        target, tmp = self.path(name), self.path(name) + "__tmp"
        fs, tmp_path = self._fs(tmp)
        if fs.exists(tmp_path):
            fs.delete(tmp_path, True)
        self._writer(df, "overwrite", partition_by).save(tmp)
        _, target_path = self._fs(target)
        if fs.exists(target_path):
            fs.delete(target_path, True)
        fs.rename(tmp_path, target_path)

    # ---------- maintenance ----------
    def optimize(self, name: str, zorder_by: list[str] | None = None) -> bool:
        """Compact small files and cluster data (Delta Lake only)."""
        if self.format != "delta" or not self.exists(name):
            return False
        from delta.tables import DeltaTable

        table = DeltaTable.forPath(self.spark, self.path(name)).optimize()
        if zorder_by:
            table.executeZOrderBy(*zorder_by)
        else:
            table.executeCompaction()
        log.info("Optimized %s (z-order: %s)", name, zorder_by)
        return True
