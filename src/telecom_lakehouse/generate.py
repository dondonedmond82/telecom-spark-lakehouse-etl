"""Synthetic telecom data for the landing zone (no real company or customer data).

Generated with Spark so it scales to millions of records. The data is
deterministic for a given date and seed, and deliberately includes the
problems real network exports have: re-sent duplicates, split (partial) call
records, malformed numbers and timestamps, negative values, unknown codes,
missing cell IDs and a corrupt JSON line.
"""

from __future__ import annotations

import logging

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

log = logging.getLogger(__name__)

# (region, latitude, longitude, share of subscribers / cells)
REGIONS = [
    ("Bangui", 4.36, 18.56, 0.38), ("Ombella-M'Poko", 4.70, 18.30, 0.10),
    ("Lobaye", 3.90, 17.70, 0.05), ("Mambere-Kadei", 4.20, 15.80, 0.06),
    ("Nana-Mambere", 5.90, 15.90, 0.05), ("Ouham", 6.80, 17.40, 0.06),
    ("Ouham-Pende", 6.90, 16.20, 0.06), ("Kemo", 5.60, 19.30, 0.04),
    ("Nana-Grebizi", 6.90, 19.50, 0.03), ("Ouaka", 6.00, 20.70, 0.05),
    ("Basse-Kotto", 4.90, 21.80, 0.04), ("Mbomou", 4.80, 23.30, 0.03),
    ("Haut-Mbomou", 5.60, 25.90, 0.01), ("Haute-Kotto", 7.20, 23.00, 0.01),
    ("Vakaga", 9.80, 22.40, 0.01), ("Bamingui-Bangoran", 8.20, 20.20, 0.01),
    ("Sangha-Mbaere", 3.20, 16.20, 0.01),
]
FIRST_NAMES = ["Jean", "Marie", "Pierre", "Grace", "Paul", "Esther", "Joseph", "Ruth",
               "Didier", "Clarisse", "Patrick", "Nadine", "Serge", "Pauline"]
LAST_NAMES = ["Ngaba", "Yakite", "Mbaya", "Kossi", "Ndoumba", "Zanga", "Gbaya", "Bozize",
              "Mokoko", "Sana", "Wapo", "Doko"]
PREPAID_PLANS = ["PRE_BASIC", "PRE_SMART", "PRE_DATA_PLUS"]
POSTPAID_PLANS = ["POST_BUSINESS", "POST_PREMIUM"]
RATE_PER_MIN = {"ONNET": 50, "OFFNET": 90, "INTL": 400}   # XAF
SMS_RATE, SMS_INTL_RATE, DATA_RATE_PER_MB = 25, 75, 5


class _Rand:
    """Deterministic uniform numbers in [0, 1) from a hash of (seed, date, name, columns)."""

    def __init__(self, seed: int, batch_date: str):
        self.seed, self.date = seed, batch_date

    def __call__(self, name: str, *cols: Column) -> Column:
        h = F.xxhash64(F.lit(self.seed), F.lit(self.date), F.lit(name), *cols)
        return F.pmod(h, F.lit(1_000_000)) / F.lit(1_000_000.0)

    def stable(self, name: str, *cols: Column) -> Column:
        """Same value on every date (for subscriber and cell attributes)."""
        h = F.xxhash64(F.lit(self.seed), F.lit(name), *cols)
        return F.pmod(h, F.lit(1_000_000)) / F.lit(1_000_000.0)


def _pick(u: Column, values: list, weights: list[float]) -> Column:
    total, acc = sum(weights), 0.0
    expr = None
    for v, w in zip(values, weights):
        acc += w / total
        cond = u < acc
        expr = F.when(cond, F.lit(v)) if expr is None else expr.when(cond, F.lit(v))
    return expr.otherwise(F.lit(values[-1]))


def msisdn_local(sub_id: Column) -> Column:
    """Unique synthetic 8-digit number for a subscriber id (< 1,000,000)."""
    prefix = F.when(F.pmod(sub_id, 2) == 0, F.lit("75")).otherwise(F.lit("77"))
    suffix = F.lpad((F.pmod(sub_id * 7919 + 12345, 1_000_000)).cast("string"), 6, "0")
    return F.concat(prefix, suffix)


def msisdn_raw_format(local: Column, u: Column) -> Column:
    """The same number written the different ways source systems write it."""
    spaced = F.concat_ws(" ", F.lit("236"), F.substring(local, 1, 2), F.substring(local, 3, 2),
                         F.substring(local, 5, 2), F.substring(local, 7, 2))
    return (F.when(u < 0.4, local).when(u < 0.6, F.concat(F.lit("+236"), local))
            .when(u < 0.8, F.concat(F.lit("00236"), local)).otherwise(spaced))


def _ts(epoch: Column, fmt: str) -> Column:
    return F.date_format(F.timestamp_seconds(epoch), fmt)


def gen_cells(spark: SparkSession, r: _Rand, n_cells: int) -> DataFrame:
    ids = spark.range(n_cells).withColumnRenamed("id", "cid")
    names = [x[0] for x in REGIONS]
    u = r.stable("cell_region", F.col("cid"))
    region = _pick(u, names, [x[3] for x in REGIONS])
    lat = _pick(u, [x[1] for x in REGIONS], [x[3] for x in REGIONS])
    lon = _pick(u, [x[2] for x in REGIONS], [x[3] for x in REGIONS])
    df = ids.select(
        F.concat(F.lit("CF"), F.lpad(F.col("cid").cast("string"), 5, "0")).alias("cell_id"),
        F.concat(F.lit("SITE"), F.lpad((F.col("cid") / 3).cast("int").cast("string"), 4, "0"))
        .alias("site_id"),
        region.alias("region"),
        F.round(lat + (r.stable("lat", F.col("cid")) - 0.5) * 0.8, 5).alias("latitude"),
        F.round(lon + (r.stable("lon", F.col("cid")) - 0.5) * 0.8, 5).alias("longitude"),
        _pick(r.stable("tech", F.col("cid")), ["2G", "3G", "4G"], [0.3, 0.3, 0.4]).alias("technology"),
        F.col("cid"),
    )
    # One bad inventory row (impossible latitude)
    df = df.withColumn("latitude", F.when(F.col("cid") == n_cells - 1, F.lit(99.0))
                       .otherwise(F.col("latitude"))).drop("cid")
    return df.select([F.col(c).cast("string") for c in df.columns])


def gen_customers(spark: SparkSession, r: _Rand, batch_date: str, n_subs: int) -> DataFrame:
    sid = F.col("sid")
    day_index = F.datediff(F.lit(batch_date).cast("date"), F.lit("2025-01-01").cast("date"))
    # Each subscriber changes tariff every 50 days at a different offset (~2% per day)
    version = F.floor((day_index + F.pmod(sid, 50)) / 50)
    prepaid = r.stable("segment", sid) < 0.85
    tariff = F.when(prepaid, F.element_at(F.array(*map(F.lit, PREPAID_PLANS)),
                                          (F.pmod(sid + version, len(PREPAID_PLANS)) + 1).cast("int"))) \
        .otherwise(F.element_at(F.array(*map(F.lit, POSTPAID_PLANS)),
                                (F.pmod(sid + version, len(POSTPAID_PLANS)) + 1).cast("int")))
    u_status = r.stable("status", sid)
    local = msisdn_local(sid)
    df = spark.range(n_subs).withColumnRenamed("id", "sid").select(
        F.concat(F.lit("C"), F.lpad(sid.cast("string"), 8, "0")).alias("customer_id"),
        F.when(r("bad_msisdn", sid) < 0.003, F.lit("INVALID"))
        .otherwise(msisdn_raw_format(local, r.stable("fmt", sid))).alias("msisdn"),
        F.concat_ws(" ",
                    F.element_at(F.array(*map(F.lit, FIRST_NAMES)),
                                 (F.pmod(sid, len(FIRST_NAMES)) + 1).cast("int")),
                    F.element_at(F.array(*map(F.lit, LAST_NAMES)),
                                 (F.pmod(sid * 7, len(LAST_NAMES)) + 1).cast("int"))).alias("full_name"),
        F.date_format(F.date_add(F.lit("1955-01-01").cast("date"),
                                 (r.stable("dob", sid) * 18_000).cast("int")), "yyyy-MM-dd")
        .alias("date_of_birth"),
        F.when(prepaid, "PREPAID").otherwise("POSTPAID").alias("segment"),
        tariff.alias("tariff_plan"),
        F.date_format(F.date_add(F.lit("2012-01-01").cast("date"),
                                 (r.stable("act", sid) * 4_500).cast("int")), "yyyy-MM-dd")
        .alias("activation_date"),
        _pick(r.stable("region", sid), [x[0] for x in REGIONS], [x[3] for x in REGIONS]).alias("region"),
        F.when(u_status < 0.03, "SUSPENDED").when(u_status < 0.04, "CHURNED").otherwise("ACTIVE")
        .alias("status"),
    )
    return df


def gen_cdr(spark: SparkSession, r: _Rand, batch_date: str, n_cdr: int, n_subs: int,
            n_cells: int) -> DataFrame:
    i = F.col("id")
    ymd = batch_date.replace("-", "")
    day_start = F.unix_timestamp(F.lit(batch_date), "yyyy-MM-dd")
    is_voice = r("type", i) < 0.7
    u_dest = r("dest", i)
    dest = F.when(u_dest < 0.70, "ONNET").when(u_dest < 0.95, "OFFNET").otherwise("INTL")
    caller_id = F.floor(F.pow(r("caller", i), 2) * n_subs)        # some heavy users
    callee = (F.when(dest == "ONNET", msisdn_local(F.floor(r("callee", i) * n_subs)))
              .when(dest == "OFFNET", F.concat(F.lit("72"), F.lpad(F.floor(r("callee", i) * 1e6)
                                                                    .cast("string"), 6, "0")))
              .otherwise(F.concat(F.lit("+33 6"), F.lpad(F.floor(r("callee", i) * 1e8)
                                                         .cast("string"), 8, "0"))))
    offset = F.when(r("night", i) < 0.05, F.floor(r("start", i) * 86_400)) \
        .otherwise(21_600 + F.floor(r("start", i) * 61_200))          # mostly 06:00-23:00
    duration = F.when(is_voice, (-F.log(1 - r("dur", i) * 0.999) * 120 + 5).cast("int")).otherwise(0)
    n_parts = F.when(is_voice & (r("parts", i) < 0.05),
                     F.when(r("parts3", i) < 0.3, 3).otherwise(2)).otherwise(1)

    calls = spark.range(n_cdr).select(
        "id", is_voice.alias("is_voice"), dest.alias("dest"),
        msisdn_raw_format(msisdn_local(caller_id), r("fmt", i)).alias("calling_number"),
        callee.alias("called_number"),
        (day_start + offset).alias("start_epoch"),
        duration.alias("duration"), n_parts.alias("n_parts"),
        F.concat(F.lit("CF"), F.lpad(F.floor(r("cell", i) * n_cells).cast("string"), 5, "0"))
        .alias("cell_id"),
        F.concat(F.lit("MSC-0"), (F.pmod(i, 3) + 1).cast("string")).alias("switch_id"),
    )
    seq = F.col("partial_seq")
    part = F.floor(F.col("duration") / F.col("n_parts"))
    part_dur = F.when(seq == F.col("n_parts"), F.col("duration") - part * (F.col("n_parts") - 1)) \
        .otherwise(part)
    rate = F.when(F.col("dest") == "ONNET", RATE_PER_MIN["ONNET"]) \
        .when(F.col("dest") == "OFFNET", RATE_PER_MIN["OFFNET"]).otherwise(RATE_PER_MIN["INTL"])
    rid = F.lpad(F.col("id").cast("string"), 10, "0")
    recs = calls.withColumn("partial_seq", F.explode(F.sequence(F.lit(1), F.col("n_parts")))) \
        .withColumn("part_dur", part_dur.cast("int")).select(
            F.concat(F.lit(f"R{ymd}-"), rid, F.lit("-"), seq.cast("string")).alias("record_id"),
            F.when(F.col("is_voice"), "VOICE").otherwise("SMS").alias("record_type"),
            F.when(F.col("is_voice"), F.concat(F.lit(f"CR{ymd}-"), rid)).alias("call_ref"),
            seq.cast("string").alias("partial_seq"),
            F.when(seq == F.col("n_parts"), "1").otherwise("0").alias("is_last_partial"),
            "calling_number", "called_number",
            _ts(F.col("start_epoch") + (seq - 1) * part, "yyyy-MM-dd HH:mm:ss").alias("start_time"),
            F.col("part_dur").cast("string").alias("duration_sec"),
            "cell_id", "switch_id",
            F.when(F.col("is_voice"), F.ceil(F.col("part_dur") / 60) * rate)
            .when(F.col("dest") == "INTL", SMS_INTL_RATE).otherwise(SMS_RATE)
            .cast("double").cast("string").alias("charge_xaf"),
        )

    # Inject the kinds of errors seen in real switch exports
    d = r("dirty", F.col("record_id"))
    recs = (recs
            .withColumn("calling_number", F.when(d < 0.003, F.lit("ABC-123")).otherwise(F.col("calling_number")))
            .withColumn("duration_sec", F.when((d >= 0.003) & (d < 0.006),
                                               F.concat(F.lit("-"), F.col("duration_sec")))
                        .otherwise(F.col("duration_sec")))
            .withColumn("start_time", F.when((d >= 0.006) & (d < 0.008), F.lit("2025-13-45 99:99:99"))
                        .otherwise(F.col("start_time")))
            .withColumn("record_type", F.when((d >= 0.008) & (d < 0.010), F.lit("UNKNOWN"))
                        .otherwise(F.col("record_type")))
            .withColumn("cell_id", F.when((d >= 0.010) & (d < 0.015), F.lit(None).cast("string"))
                        .otherwise(F.col("cell_id"))))
    # About 1% of records are re-sent by the switch
    dupes = recs.filter(r("dup", F.col("record_id")) < 0.01)
    return recs.unionByName(dupes)


def gen_data_sessions(spark: SparkSession, r: _Rand, batch_date: str, n_sessions: int,
                      n_subs: int, n_cells: int) -> DataFrame:
    i = F.col("id")
    ymd = batch_date.replace("-", "")
    start = F.unix_timestamp(F.lit(batch_date), "yyyy-MM-dd") + F.floor(r("start", i) * 86_000)
    duration = (-F.log(1 - r("dur", i) * 0.999) * 600 + 10).cast("long")
    down = (-F.log(1 - r("down", i) * 0.999) * 15e6).cast("long")
    up = (down * 0.15).cast("long")
    d = r("dirty", i)
    df = spark.range(n_sessions).select(
        F.concat(F.lit(f"S{ymd}-"), F.lpad(i.cast("string"), 10, "0")).alias("session_id"),
        F.when((d >= 0.005) & (d < 0.007), F.lit("N/A"))
        .otherwise(msisdn_raw_format(msisdn_local(F.floor(F.pow(r("sub", i), 1.5) * n_subs)),
                                     r("fmt", i))).alias("msisdn"),
        # 0.3% of sessions have the end before the start
        _ts(F.when(d < 0.003, start + duration).otherwise(start), "yyyy-MM-dd'T'HH:mm:ss")
        .alias("start_time"),
        _ts(F.when(d < 0.003, start).otherwise(start + duration), "yyyy-MM-dd'T'HH:mm:ss")
        .alias("end_time"),
        F.when((d >= 0.003) & (d < 0.005), -up).otherwise(up).cast("string").alias("bytes_up"),
        down.cast("string").alias("bytes_down"),
        F.concat(F.lit("CF"), F.lpad(F.floor(r("cell", i) * n_cells).cast("string"), 5, "0"))
        .alias("cell_id"),
        F.when((d >= 0.007) & (d < 0.008), F.lit("LTE-X"))
        .otherwise(_pick(r("rat", i), ["2G", "3G", "4G"], [0.15, 0.30, 0.55])).alias("rat"),
        F.lit("internet").alias("apn"),
        F.round(F.ceil((up + down) / 1048576) * DATA_RATE_PER_MB, 2).cast("string").alias("charge_xaf"),
    )
    dupes = df.filter(r("dup", F.col("session_id")) < 0.01)
    return df.unionByName(dupes)


def generate_batch(spark: SparkSession, landing_root: str, batch_date: str, *,
                   n_subscribers: int = 20_000, n_cdr: int = 200_000, n_sessions: int = 100_000,
                   n_cells: int = 300, files: int = 4, seed: int = 42) -> dict[str, int]:
    """Write one day of raw files to landing/<source>/<batch_date>/."""
    if not 1 <= n_subscribers <= 1_000_000:
        raise ValueError("n_subscribers must be between 1 and 1,000,000")
    r = _Rand(seed, batch_date)
    root = landing_root.rstrip("/")
    out = {}

    def write_csv(df: DataFrame, source: str, n_files: int):
        path = f"{root}/{source}/{batch_date}"
        df.repartition(n_files).write.mode("overwrite").option("header", "true").csv(path)
        out[source] = spark.read.option("header", "true").csv(path).count()

    write_csv(gen_cells(spark, r, n_cells), "cells", 1)
    write_csv(gen_customers(spark, r, batch_date, n_subscribers), "customers", 1)
    write_csv(gen_cdr(spark, r, batch_date, n_cdr, n_subscribers, n_cells), "cdr", files)

    path = f"{root}/data_sessions/{batch_date}"
    gen_data_sessions(spark, r, batch_date, n_sessions, n_subscribers, n_cells) \
        .repartition(files).write.mode("overwrite").json(path)
    # One corrupt line, as happens when a file is cut off during transfer
    spark.createDataFrame([('{"session_id": "S-TRUNCATED", "msisdn": "2367',)], ["value"]) \
        .coalesce(1).write.mode("append").text(path)
    out["data_sessions"] = spark.read.text(path).count()
    log.info("Generated %s for %s in %s", out, batch_date, root)
    return out
