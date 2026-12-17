"""Silver layer: typed, validated, de-duplicated and pseudonymised data.

- cells:          radio network inventory (overwritten from the latest snapshot)
- customers:      subscriber dimension with full history (SCD type 2)
- cdr_partials:   cleaned partial call records
- cdr:            one row per call after mediation (partial records correlated)
- data_sessions:  one row per mobile data session

Each source goes through declarative quality rules. Rows failing an error rule
go to quarantine/<table>; rule results go to _ops/dq_results.
"""

from __future__ import annotations

import datetime as dt
import logging

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .config import Config
from .governance import (COUNTRY_CODE, ONNET_PREFIXES, get_salt, mask, normalize_any_number,
                         normalize_msisdn, pseudonymize)
from .quality import WARN, Rule, apply_rules, enforce, split_valid, summarize
from .storage import Lakehouse

log = logging.getLogger(__name__)

# ----------------------------------------------------------------------------- rules

CELL_RULES = [
    Rule("cell_id_present", "cell_id IS NOT NULL"),
    Rule("valid_latitude", "latitude BETWEEN 2.0 AND 11.5"),
    Rule("valid_longitude", "longitude BETWEEN 14.0 AND 27.5"),
    Rule("valid_technology", "technology IN ('2G','3G','4G','5G')", WARN),
]

CUSTOMER_RULES = [
    Rule("customer_id_present", "customer_id IS NOT NULL"),
    Rule("valid_msisdn", "msisdn_norm IS NOT NULL"),
    Rule("valid_segment", "segment IN ('PREPAID','POSTPAID')"),
    Rule("valid_status", "status IN ('ACTIVE','SUSPENDED','CHURNED')", WARN),
    Rule("plausible_birth_date",
         "date_of_birth IS NULL OR date_of_birth BETWEEN DATE'1900-01-01' AND _batch_date", WARN),
]

CDR_RULES = [
    Rule("record_id_present", "record_id IS NOT NULL"),
    Rule("valid_record_type", "record_type IN ('VOICE','SMS')"),
    Rule("valid_start_time", "start_ts IS NOT NULL"),
    Rule("start_time_not_in_future", "start_ts IS NULL OR start_ts <= _ingest_ts + INTERVAL 1 HOUR"),
    Rule("valid_caller", "caller_msisdn IS NOT NULL"),
    Rule("valid_duration", "duration_sec IS NOT NULL AND duration_sec BETWEEN 0 AND 86400"),
    Rule("valid_charge", "charge_xaf IS NOT NULL AND charge_xaf >= 0"),
    Rule("voice_partial_info",
         "record_type <> 'VOICE' OR (call_ref IS NOT NULL AND partial_seq >= 1)"),
    Rule("valid_callee", "callee_number IS NOT NULL", WARN),
    Rule("cell_id_present", "cell_id IS NOT NULL", WARN),
    Rule("sms_has_no_duration", "record_type <> 'SMS' OR duration_sec = 0", WARN),
]

DATA_RULES = [
    Rule("parsable_record", "_corrupt_record IS NULL"),
    Rule("session_id_present", "session_id IS NOT NULL"),
    Rule("valid_msisdn", "msisdn_norm IS NOT NULL"),
    Rule("valid_start_time", "start_ts IS NOT NULL"),
    Rule("end_after_start", "start_ts IS NULL OR (end_ts IS NOT NULL AND end_ts >= start_ts)"),
    Rule("valid_volume", "bytes_up >= 0 AND bytes_down >= 0"),
    Rule("valid_charge", "charge_xaf IS NOT NULL AND charge_xaf >= 0"),
    Rule("valid_rat", "rat IN ('2G','3G','4G','5G')", WARN),
    Rule("cell_id_present", "cell_id IS NOT NULL", WARN),
]

TRACKED_CUSTOMER_COLUMNS = ["segment", "tariff_plan", "region", "status"]
CUSTOMER_COLUMNS = ["subscriber_key", "customer_id", "segment", "tariff_plan", "region", "status",
                    "activation_date", "birth_year", "age_band", "row_hash",
                    "valid_from", "valid_to", "is_current", "_updated_ts"]


# ----------------------------------------------------------------------------- helpers

def _bronze_batch(lake: Lakehouse, source: str, batch_date: str) -> DataFrame | None:
    name = f"bronze/{source}"
    if not lake.exists(name):
        return None
    df = lake.read(name).filter(F.col("_batch_date") == F.lit(batch_date).cast("date"))
    return None if df.isEmpty() else df


def _try_cast(col: str, type_: str):
    return F.expr(f"try_cast(`{col}` AS {type_})")


def _dedupe(df: DataFrame, key: str, *order) -> DataFrame:
    """Keep one row per key (first by `order`). Rows with a null key are kept as they are."""
    w = Window.partitionBy(key).orderBy(*order)
    keyed = (df.filter(F.col(key).isNotNull())
             .withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn"))
    return keyed.unionByName(df.filter(F.col(key).isNull()))


def destination_type(number) -> F.Column:
    onnet = F.lit(False)
    for p in ONNET_PREFIXES:
        onnet = onnet | number.startswith(COUNTRY_CODE + p)
    return (F.when(number.isNull(), "UNKNOWN")
            .when(onnet, "ONNET")
            .when(number.startswith(COUNTRY_CODE), "OFFNET_NATIONAL")
            .otherwise("INTERNATIONAL"))


def check_quality(spark: SparkSession, lake: Lakehouse, cfg: Config, df: DataFrame,
                  rules: list[Rule], table: str, run_id: str, batch_date: str,
                  quarantine_transform=None) -> tuple[DataFrame, DataFrame, dict]:
    """Apply rules, write quality metrics and quarantine, stop if too many rows fail.

    Returns (valid rows, flagged rows [persisted: unpersist when done], stats).
    """
    flagged = apply_rules(df, rules).persist()
    summary, stats = summarize(spark, flagged, rules, table, run_id,
                               dt.date.fromisoformat(batch_date))
    lake.overwrite_partitions(summary, "_ops/dq_results", ["batch_date", "table_name"])

    valid, bad = split_valid(flagged)
    if stats["rows_with_errors"]:
        bad = bad.withColumn("_quarantined_ts", F.current_timestamp())
        if quarantine_transform:
            bad = quarantine_transform(bad)
        lake.overwrite_partitions(bad, f"quarantine/{table}", ["_batch_date"])
    stats["rows_quarantined"] = stats.pop("rows_with_errors")
    log.info("%s: %d rows checked, %d quarantined", table, stats["rows_checked"],
             stats["rows_quarantined"])
    enforce({"rows_checked": stats["rows_checked"], "rows_with_errors": stats["rows_quarantined"]},
            table, cfg.max_error_rate)
    return valid, flagged, stats


# ----------------------------------------------------------------------------- cells

def silver_cells(spark, lake, cfg, batch_date, run_id) -> dict | None:
    bronze = _bronze_batch(lake, "cells", batch_date)
    if bronze is None:
        return None
    df = bronze.select(
        F.trim("cell_id").alias("cell_id"),
        F.trim("site_id").alias("site_id"),
        F.trim("region").alias("region"),
        _try_cast("latitude", "DOUBLE").alias("latitude"),
        _try_cast("longitude", "DOUBLE").alias("longitude"),
        F.upper(F.trim("technology")).alias("technology"),
        "_batch_date", "_ingest_ts",
    )
    valid, flagged, stats = check_quality(spark, lake, cfg, df, CELL_RULES, "cells",
                                          run_id, batch_date)
    out = (_dedupe(valid, "cell_id", F.col("_ingest_ts").desc())
           .select("cell_id", "site_id", "region", "latitude", "longitude", "technology")
           .withColumn("_updated_ts", F.current_timestamp()))
    lake.overwrite(out, "silver/cells")
    stats["rows_out"] = lake.read("silver/cells").count()
    flagged.unpersist()
    return stats


# ----------------------------------------------------------------------------- customers (SCD2)

def _age_band(birth_year, batch_year: int):
    age = F.lit(batch_year) - birth_year
    return (F.when(birth_year.isNull(), "UNKNOWN").when(age < 25, "15-24").when(age < 35, "25-34")
            .when(age < 50, "35-49").otherwise("50+"))


def silver_customers(spark, lake, cfg, batch_date, run_id) -> dict | None:
    bronze = _bronze_batch(lake, "customers", batch_date)
    if bronze is None:
        return None
    salt = get_salt(cfg.salt_env_var)
    bd = F.lit(batch_date).cast("date")

    # full_name is not carried forward: it is not needed for analytics (data minimisation)
    df = bronze.select(
        F.trim("customer_id").alias("customer_id"),
        F.col("msisdn").alias("msisdn_raw"),
        normalize_msisdn(F.col("msisdn")).alias("msisdn_norm"),
        F.upper(F.trim("segment")).alias("segment"),
        F.upper(F.trim("tariff_plan")).alias("tariff_plan"),
        F.trim("region").alias("region"),
        F.upper(F.trim("status")).alias("status"),
        F.to_date("activation_date", "yyyy-MM-dd").alias("activation_date"),
        F.to_date("date_of_birth", "yyyy-MM-dd").alias("date_of_birth"),
        "_batch_date", "_ingest_ts",
    )

    def protect(bad):
        return bad.withColumn("msisdn_raw", mask(F.col("msisdn_raw"))) \
            .drop("msisdn_norm", "date_of_birth")

    valid, flagged, stats = check_quality(spark, lake, cfg, df, CUSTOMER_RULES, "customers",
                                          run_id, batch_date, protect)
    valid = _dedupe(valid, "msisdn_norm", "customer_id")
    incoming = valid.select(
        pseudonymize(F.col("msisdn_norm"), salt).alias("subscriber_key"),
        "customer_id", "segment", "tariff_plan", "region", "status", "activation_date",
        F.year("date_of_birth").alias("birth_year"),
        _age_band(F.year("date_of_birth"), int(batch_date[:4])).alias("age_band"),
        F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c), F.lit("")) for c in
                                   TRACKED_CUSTOMER_COLUMNS]), 256).alias("row_hash"),
    )

    def as_new_version(frame):
        return (frame.withColumn("valid_from", bd)
                .withColumn("valid_to", F.lit(None).cast("date"))
                .withColumn("is_current", F.lit(True))
                .withColumn("_updated_ts", F.current_timestamp())
                .select(*CUSTOMER_COLUMNS))

    if not lake.exists("silver/customers"):
        result = as_new_version(incoming)
        new_count, changed_count = None, 0
    else:
        existing = lake.read("silver/customers")
        latest = existing.agg(F.max("valid_from")).first()[0]
        if latest and latest > dt.date.fromisoformat(batch_date):
            raise ValueError(f"silver/customers already has data from {latest}; "
                             "SCD2 snapshots must be loaded in date order.")
        history = existing.filter(~F.col("is_current"))
        cur = existing.filter(F.col("is_current")).alias("c")
        inc = incoming.alias("i")
        joined = cur.join(inc, F.col("c.subscriber_key") == F.col("i.subscriber_key"), "full")
        both = F.col("c.subscriber_key").isNotNull() & F.col("i.subscriber_key").isNotNull()
        changed = both & (F.col("c.row_hash") != F.col("i.row_hash"))

        # Unchanged, or absent from today's snapshot: keep the current version as it is
        kept = joined.filter(F.col("c.subscriber_key").isNotNull() & ~F.coalesce(changed, F.lit(False))) \
            .select("c.*")
        # Changed: close the current version the day before (unless it started today,
        # i.e. the same batch is being reloaded, in which case it is simply replaced)
        closed = (joined.filter(changed & (F.col("c.valid_from") < bd)).select("c.*")
                  .withColumn("valid_to", F.date_sub(bd, 1))
                  .withColumn("is_current", F.lit(False))
                  .withColumn("_updated_ts", F.current_timestamp()))
        new_versions = as_new_version(joined.filter(changed).select("i.*"))
        brand_new = as_new_version(joined.filter(F.col("c.subscriber_key").isNull()).select("i.*"))
        result = (history.select(*CUSTOMER_COLUMNS)
                  .unionByName(kept.select(*CUSTOMER_COLUMNS))
                  .unionByName(closed.select(*CUSTOMER_COLUMNS))
                  .unionByName(new_versions)
                  .unionByName(brand_new))
        changed_count = joined.filter(changed).count()
        new_count = brand_new.count()

    lake.overwrite(result, "silver/customers")
    table = lake.read("silver/customers")
    stats.update(rows_out=table.filter("is_current").count(),
                 versions_total=table.count(),
                 changed_subscribers=changed_count,
                 new_subscribers=new_count if new_count is not None else table.count())
    flagged.unpersist()
    return stats


# ----------------------------------------------------------------------------- CDR mediation

def silver_cdr(spark, lake, cfg, batch_date, run_id) -> dict | None:
    """Clean partial call records, then correlate them into one row per call.

    Long calls are split by the switch into several partial records sharing a
    call_ref. Partials can arrive in different batches, so after each batch every
    affected call is rebuilt from all of its partials seen so far.
    """
    bronze = _bronze_batch(lake, "cdr", batch_date)
    if bronze is None:
        return None
    salt = get_salt(cfg.salt_env_var)
    bd = F.lit(batch_date).cast("date")

    parsed = bronze.select(
        F.trim("record_id").alias("record_id"),
        F.upper(F.trim("record_type")).alias("record_type"),
        F.trim("call_ref").alias("call_ref"),
        _try_cast("partial_seq", "INT").alias("partial_seq"),
        F.coalesce(F.lower(F.trim("is_last_partial")).isin("1", "true", "y", "yes"),
                   F.lit(False)).alias("is_last_partial"),
        F.col("calling_number").alias("calling_number_raw"),
        F.col("called_number").alias("called_number_raw"),
        normalize_msisdn(F.col("calling_number")).alias("caller_msisdn"),
        normalize_any_number(F.col("called_number")).alias("callee_number"),
        F.col("start_time").alias("start_time_raw"),
        F.expr("try_to_timestamp(start_time, 'yyyy-MM-dd HH:mm:ss')").alias("start_ts"),
        _try_cast("duration_sec", "INT").alias("duration_sec"),
        F.trim("cell_id").alias("cell_id"),
        F.trim("switch_id").alias("switch_id"),
        _try_cast("charge_xaf", "DOUBLE").alias("charge_xaf"),
        "_batch_date", "_ingest_ts", "_source_file",
    )
    rows_in = parsed.count()
    # Switches sometimes re-send records: keep the first copy of each record_id
    parsed = _dedupe(parsed, "record_id", "_ingest_ts", "_source_file")

    def protect(bad):
        return (bad.withColumn("calling_number_raw", mask(F.col("calling_number_raw")))
                .withColumn("called_number_raw", mask(F.col("called_number_raw")))
                .drop("caller_msisdn", "callee_number"))

    valid, flagged, stats = check_quality(spark, lake, cfg, parsed, CDR_RULES, "cdr",
                                          run_id, batch_date, protect)
    stats["duplicates_removed"] = rows_in - stats["rows_checked"]

    partials = valid.select(
        "record_id", "record_type",
        F.coalesce("call_ref", "record_id").alias("call_ref"),
        F.coalesce("partial_seq", F.lit(1)).alias("partial_seq"),
        (F.col("is_last_partial") | (F.col("record_type") == "SMS")).alias("is_last_partial"),
        pseudonymize(F.col("caller_msisdn"), salt).alias("caller_key"),
        pseudonymize(F.col("callee_number"), salt).alias("callee_key"),
        destination_type(F.col("callee_number")).alias("destination_type"),
        "start_ts", F.to_date("start_ts").alias("event_date"),
        "duration_sec",
        F.coalesce("cell_id", F.lit("UNKNOWN")).alias("cell_id"),
        "switch_id", "charge_xaf",
        bd.alias("_last_batch_date"),
        F.current_timestamp().alias("_updated_ts"),
    )
    lake.upsert(partials, "silver/cdr_partials", ["record_id"], ["event_date"])

    # Mediation: rebuild every call touched by this batch from all its partials
    affected = valid.select(F.coalesce("call_ref", "record_id").alias("call_ref")).distinct()
    all_partials = lake.read("silver/cdr_partials").join(affected, "call_ref", "left_semi")
    first = lambda c: F.min_by(c, "partial_seq").alias(c)  # noqa: E731
    calls = (
        all_partials.groupBy("call_ref").agg(
            first("record_type"), first("caller_key"), first("callee_key"),
            first("destination_type"), first("cell_id"), first("switch_id"),
            F.max_by("cell_id", "partial_seq").alias("last_cell_id"),
            F.min("start_ts").alias("start_ts"),
            F.max(F.timestamp_seconds(F.unix_timestamp("start_ts") + F.col("duration_sec")))
            .alias("end_ts"),
            F.sum("duration_sec").cast("int").alias("duration_sec"),
            F.round(F.sum("charge_xaf"), 2).alias("charge_xaf"),
            F.count(F.lit(1)).cast("int").alias("partial_count"),
            F.max("partial_seq").alias("_max_seq"),
            F.max(F.col("is_last_partial").cast("int")).alias("_has_last"),
        )
        .withColumnRenamed("call_ref", "call_id")
        .withColumn("is_complete", (F.col("_has_last") == 1)
                    & (F.col("partial_count") == F.col("_max_seq")))
        .withColumn("billed_minutes",
                    F.when(F.col("record_type") == "VOICE", F.ceil(F.col("duration_sec") / 60))
                    .otherwise(0).cast("int"))
        .withColumn("event_date", F.to_date("start_ts"))
        .withColumn("_last_batch_date", bd)
        .withColumn("_updated_ts", F.current_timestamp())
        .drop("_max_seq", "_has_last")
    )
    lake.upsert(calls, "silver/cdr", ["call_id"], ["event_date"])

    batch_calls = lake.read("silver/cdr").filter(F.col("_last_batch_date") == bd)
    stats.update(
        rows_out=batch_calls.count(),
        incomplete_calls=batch_calls.filter(~F.col("is_complete")).count(),
        multi_partial_calls=batch_calls.filter(F.col("partial_count") > 1).count(),
    )
    flagged.unpersist()
    return stats


# ----------------------------------------------------------------------------- data sessions

def silver_data_sessions(spark, lake, cfg, batch_date, run_id) -> dict | None:
    bronze = _bronze_batch(lake, "data_sessions", batch_date)
    if bronze is None:
        return None
    salt = get_salt(cfg.salt_env_var)
    bd = F.lit(batch_date).cast("date")
    ts_format = "yyyy-MM-dd'T'HH:mm:ss"

    parsed = bronze.select(
        F.trim("session_id").alias("session_id"),
        F.col("msisdn").alias("msisdn_raw"),
        normalize_msisdn(F.col("msisdn")).alias("msisdn_norm"),
        F.expr(f"try_to_timestamp(start_time, \"{ts_format}\")").alias("start_ts"),
        F.expr(f"try_to_timestamp(end_time, \"{ts_format}\")").alias("end_ts"),
        _try_cast("bytes_up", "BIGINT").alias("bytes_up"),
        _try_cast("bytes_down", "BIGINT").alias("bytes_down"),
        F.trim("cell_id").alias("cell_id"),
        F.upper(F.trim("rat")).alias("rat"),
        F.lower(F.trim("apn")).alias("apn"),
        _try_cast("charge_xaf", "DOUBLE").alias("charge_xaf"),
        "_corrupt_record", "_batch_date", "_ingest_ts", "_source_file",
    )
    rows_in = parsed.count()
    parsed = _dedupe(parsed, "session_id", F.col("_ingest_ts").desc(), "_source_file")

    def protect(bad):
        return bad.withColumn("msisdn_raw", mask(F.col("msisdn_raw"))).drop("msisdn_norm") \
            .withColumn("_corrupt_record", F.substring("_corrupt_record", 1, 200))

    valid, flagged, stats = check_quality(spark, lake, cfg, parsed, DATA_RULES, "data_sessions",
                                          run_id, batch_date, protect)
    stats["duplicates_removed"] = rows_in - stats["rows_checked"]

    out = valid.select(
        "session_id",
        pseudonymize(F.col("msisdn_norm"), salt).alias("subscriber_key"),
        "start_ts", "end_ts", F.to_date("start_ts").alias("event_date"),
        (F.unix_timestamp("end_ts") - F.unix_timestamp("start_ts")).cast("int").alias("duration_sec"),
        "bytes_up", "bytes_down",
        F.round((F.col("bytes_up") + F.col("bytes_down")) / 1048576, 3).alias("data_mb"),
        F.coalesce("cell_id", F.lit("UNKNOWN")).alias("cell_id"),
        "rat", "apn", "charge_xaf",
        bd.alias("_last_batch_date"),
        F.current_timestamp().alias("_updated_ts"),
    )
    lake.upsert(out, "silver/data_sessions", ["session_id"], ["event_date"])
    stats["rows_out"] = lake.read("silver/data_sessions") \
        .filter(F.col("_last_batch_date") == bd).count()
    flagged.unpersist()
    return stats


def run_silver(spark, lake, cfg, batch_date, run_id) -> dict:
    """Dimensions first (cells, customers), then facts (calls, data sessions)."""
    results = {}
    for name, fn in [("cells", silver_cells), ("customers", silver_customers),
                     ("cdr", silver_cdr), ("data_sessions", silver_data_sessions)]:
        results[name] = fn(spark, lake, cfg, batch_date, run_id)
    return results
