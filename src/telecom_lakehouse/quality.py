"""Declarative data quality rules, quarantine and quality metrics."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

ERROR, WARN = "error", "warn"


class DataQualityError(RuntimeError):
    """Raised when too many rows of a batch fail error-level rules (circuit breaker)."""


@dataclass(frozen=True)
class Rule:
    name: str
    condition: str          # Spark SQL expression that is TRUE for a valid row
    severity: str = ERROR   # error: row goes to quarantine; warn: row is kept and counted

    def __post_init__(self):
        if self.severity not in (ERROR, WARN):
            raise ValueError(f"{self.name}: severity must be 'error' or 'warn'")


def apply_rules(df: DataFrame, rules: list[Rule]) -> DataFrame:
    """Add _dq_errors and _dq_warnings: arrays with the names of the failed rules.

    A condition that evaluates to NULL counts as a failure.
    """
    def failed(rule: Rule):
        return F.when(F.coalesce(F.expr(rule.condition), F.lit(False)), F.lit(None)) \
            .otherwise(F.lit(rule.name))

    def collect(severity: str):
        cols = [failed(r) for r in rules if r.severity == severity]
        if not cols:
            return F.array().cast("array<string>")
        return F.filter(F.array(*cols), lambda x: x.isNotNull())

    return df.withColumn("_dq_errors", collect(ERROR)).withColumn("_dq_warnings", collect(WARN))


def split_valid(flagged: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(valid rows without the dq columns, quarantined rows with them)."""
    is_valid = F.size("_dq_errors") == 0
    valid = flagged.filter(is_valid).drop("_dq_errors")
    quarantined = flagged.filter(~is_valid)
    return valid, quarantined


DQ_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType()),
    T.StructField("batch_date", T.DateType()),
    T.StructField("table_name", T.StringType()),
    T.StructField("rule", T.StringType()),
    T.StructField("severity", T.StringType()),
    T.StructField("rows_checked", T.LongType()),
    T.StructField("rows_failed", T.LongType()),
    T.StructField("pass_rate", T.DoubleType()),
])


def summarize(spark: SparkSession, flagged: DataFrame, rules: list[Rule], table: str,
              run_id: str, batch_date) -> tuple[DataFrame, dict]:
    """One row per rule with failure counts, computed in a single pass."""
    aggs = [F.count(F.lit(1)).alias("_total"),
            F.sum(F.when(F.size("_dq_errors") > 0, 1).otherwise(0)).alias("_rows_with_errors")]
    for r in rules:
        col = "_dq_errors" if r.severity == ERROR else "_dq_warnings"
        aggs.append(F.sum(F.when(F.array_contains(col, r.name), 1).otherwise(0)).alias(r.name))
    row = flagged.agg(*aggs).collect()[0].asDict()
    total = int(row["_total"] or 0)
    rows = []
    for r in rules:
        failed = int(row[r.name] or 0)
        rows.append((run_id, batch_date, table, r.name, r.severity, total, failed,
                     round(1 - failed / total, 6) if total else 1.0))
    stats = {"rows_checked": total, "rows_with_errors": int(row["_rows_with_errors"] or 0)}
    return spark.createDataFrame(rows, DQ_SCHEMA), stats


def enforce(stats: dict, table: str, max_error_rate: float) -> None:
    total = stats["rows_checked"]
    if total == 0:
        return
    rate = stats["rows_with_errors"] / total
    if rate > max_error_rate:
        raise DataQualityError(
            f"{table}: {rate:.2%} of rows failed quality rules "
            f"(limit {max_error_rate:.2%}). See the quarantine and dq_results tables."
        )
