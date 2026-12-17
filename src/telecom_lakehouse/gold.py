"""Gold layer: business-ready aggregates for reporting.

- subscriber_daily_usage: usage and revenue per subscriber and day, with the
  subscriber's segment, tariff and home region *as they were that day* (SCD2 join)
- cell_daily_traffic:     traffic, revenue and unique users per cell and day
- region_daily_kpis:      active subscribers, revenue, ARPU and usage per region and day

Only the event dates touched by the current batch are recomputed.
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .storage import Lakehouse

log = logging.getLogger(__name__)

def _is(record_type: str):
    return F.col("record_type") == record_type


def affected_dates(lake: Lakehouse, batch_date: str) -> list:
    bd = F.lit(batch_date).cast("date")
    dates = set()
    for name in ("silver/cdr", "silver/data_sessions"):
        if lake.exists(name):
            rows = (lake.read(name).filter(F.col("_last_batch_date") == bd)
                    .select("event_date").distinct().collect())
            dates.update(r[0] for r in rows if r[0] is not None)
    return sorted(dates)


def _empty_if_missing(lake: Lakehouse, name: str, dates: list) -> DataFrame | None:
    if not lake.exists(name):
        return None
    return lake.read(name).filter(F.col("event_date").isin(dates))


def subscriber_daily_usage(lake: Lakehouse, dates: list) -> DataFrame:
    cdr = _empty_if_missing(lake, "silver/cdr", dates)
    data = _empty_if_missing(lake, "silver/data_sessions", dates)
    keys = ["event_date", "subscriber_key"]
    frames = []
    if cdr is not None:
        frames.append(cdr.groupBy("event_date", F.col("caller_key").alias("subscriber_key")).agg(
            F.sum(F.when(_is("VOICE"), 1).otherwise(0)).alias("voice_calls"),
            F.round(F.sum(F.when(_is("VOICE"), F.col("duration_sec") / 60).otherwise(0)), 2)
            .alias("voice_minutes"),
            F.sum(F.when(_is("SMS"), 1).otherwise(0)).alias("sms_count"),
            F.sum(F.when(_is("VOICE") & (F.col("destination_type") == "ONNET"), 1).otherwise(0))
            .alias("onnet_calls"),
            F.sum(F.when(F.col("destination_type") == "INTERNATIONAL", 1).otherwise(0))
            .alias("international_events"),
            F.sum(F.when(_is("VOICE"), F.col("charge_xaf")).otherwise(0)).alias("voice_revenue_xaf"),
            F.sum(F.when(_is("SMS"), F.col("charge_xaf")).otherwise(0)).alias("sms_revenue_xaf"),
        ))
    if data is not None:
        frames.append(data.groupBy(*keys).agg(
            F.count(F.lit(1)).alias("data_sessions"),
            F.round(F.sum("data_mb"), 3).alias("data_mb"),
            F.sum("charge_xaf").alias("data_revenue_xaf"),
        ))
    if not frames:
        raise RuntimeError("No silver facts to aggregate")
    usage = frames[0]
    for f in frames[1:]:
        usage = usage.join(f, keys, "full")
    for c in ["voice_calls", "voice_minutes", "sms_count", "onnet_calls", "international_events",
              "voice_revenue_xaf", "sms_revenue_xaf", "data_sessions", "data_mb",
              "data_revenue_xaf"]:
        usage = usage.withColumn(c, F.coalesce(F.col(c), F.lit(0))) if c in usage.columns \
            else usage.withColumn(c, F.lit(0))
    usage = usage.withColumn(
        "revenue_xaf",
        F.round(F.col("voice_revenue_xaf") + F.col("sms_revenue_xaf") + F.col("data_revenue_xaf"), 2),
    )

    # Point-in-time join: the subscriber's attributes valid on the event date
    if lake.exists("silver/customers"):
        c = lake.read("silver/customers").select(
            F.col("subscriber_key").alias("_c_key"), "segment", "tariff_plan",
            F.col("region").alias("home_region"), "age_band", "valid_from",
            F.coalesce("valid_to", F.lit("9999-12-31").cast("date")).alias("_valid_to"),
        )
        usage = usage.join(
            c,
            (usage["subscriber_key"] == c["_c_key"])
            & usage["event_date"].between(c["valid_from"], c["_valid_to"]),
            "left",
        ).drop("_c_key", "valid_from", "_valid_to")
    else:
        for col in ["segment", "tariff_plan", "home_region", "age_band"]:
            usage = usage.withColumn(col, F.lit(None).cast("string"))
    return usage.na.fill("UNKNOWN", ["segment", "tariff_plan", "home_region", "age_band"])


def cell_daily_traffic(lake: Lakehouse, dates: list) -> DataFrame:
    cdr = _empty_if_missing(lake, "silver/cdr", dates)
    data = _empty_if_missing(lake, "silver/data_sessions", dates)
    events = []
    if cdr is not None:
        events.append(cdr.select(
            "event_date", "cell_id", F.col("caller_key").alias("subscriber_key"),
            F.when(_is("VOICE"), F.col("duration_sec") / 60).otherwise(0).alias("voice_minutes"),
            F.when(_is("SMS"), 1).otherwise(0).alias("sms_count"),
            F.lit(0.0).alias("data_mb"),
            F.col("charge_xaf").alias("revenue_xaf"),
        ))
    if data is not None:
        events.append(data.select(
            "event_date", "cell_id", "subscriber_key",
            F.lit(0.0).alias("voice_minutes"), F.lit(0).alias("sms_count"), "data_mb",
            F.col("charge_xaf").alias("revenue_xaf"),
        ))
    ev = events[0]
    for e in events[1:]:
        ev = ev.unionByName(e)
    traffic = ev.groupBy("event_date", "cell_id").agg(
        F.round(F.sum("voice_minutes"), 2).alias("voice_minutes"),
        F.sum("sms_count").alias("sms_count"),
        F.round(F.sum("data_mb"), 3).alias("data_mb"),
        F.round(F.sum("revenue_xaf"), 2).alias("revenue_xaf"),
        F.approx_count_distinct("subscriber_key").alias("unique_subscribers"),
    )
    if lake.exists("silver/cells"):
        cells = lake.read("silver/cells").select("cell_id", "site_id", "region", "technology")
        traffic = traffic.join(F.broadcast(cells), "cell_id", "left")
    else:
        for col in ["site_id", "region", "technology"]:
            traffic = traffic.withColumn(col, F.lit(None).cast("string"))
    return traffic.na.fill("UNKNOWN", ["site_id", "region", "technology"])


def region_daily_kpis(usage: DataFrame) -> DataFrame:
    return (
        usage.groupBy("event_date", F.col("home_region").alias("region")).agg(
            F.count(F.lit(1)).alias("active_subscribers"),
            F.round(F.sum("revenue_xaf"), 2).alias("revenue_xaf"),
            F.round(F.sum("voice_minutes"), 2).alias("voice_minutes"),
            F.sum("sms_count").alias("sms_count"),
            F.round(F.sum("data_mb"), 3).alias("data_mb"),
            F.sum(F.when(F.col("data_sessions") > 0, 1).otherwise(0)).alias("data_users"),
            F.sum("onnet_calls").alias("onnet_calls"),
            F.sum("voice_calls").alias("voice_calls"),
        )
        .withColumn("arpu_xaf", F.round(F.col("revenue_xaf") / F.col("active_subscribers"), 2))
        .withColumn("avg_data_mb_per_user",
                    F.round(F.col("data_mb") / F.greatest(F.col("data_users"), F.lit(1)), 2))
        .withColumn("onnet_call_share",
                    F.round(F.col("onnet_calls") / F.greatest(F.col("voice_calls"), F.lit(1)), 4))
    )


def run_gold(spark, lake: Lakehouse, cfg, batch_date: str, run_id: str) -> dict:
    dates = affected_dates(lake, batch_date)
    if not dates:
        log.info("gold: nothing to do for %s", batch_date)
        return {"dates": []}
    usage = subscriber_daily_usage(lake, dates).persist()
    tables = {
        "gold/subscriber_daily_usage": usage,
        "gold/cell_daily_traffic": cell_daily_traffic(lake, dates),
        "gold/region_daily_kpis": region_daily_kpis(usage),
    }
    counts = {}
    for name, df in tables.items():
        lake.overwrite_partitions(df, name, ["event_date"])
        counts[name] = lake.read(name).filter(F.col("event_date").isin(dates)).count()
    usage.unpersist()
    log.info("gold: rebuilt %s for %s", list(counts), [str(d) for d in dates])
    return {"dates": [str(d) for d in dates], "rows": counts}
