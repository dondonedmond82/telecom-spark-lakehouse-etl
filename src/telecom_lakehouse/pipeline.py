"""Command-line entry point and orchestration of the pipeline steps.

Examples:
    python -m telecom_lakehouse.pipeline generate --date 2025-06-01
    python -m telecom_lakehouse.pipeline run --date 2025-06-01
    python -m telecom_lakehouse.pipeline run --date 2025-06-01 --steps silver,gold
    python -m telecom_lakehouse.pipeline demo --days 3 --format parquet
    python -m telecom_lakehouse.pipeline show gold/region_daily_kpis
    python -m telecom_lakehouse.pipeline sql sql/analytics.sql
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import sys
import time
import uuid

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from . import bronze, generate, gold, silver
from .config import Config, load_config
from .quality import DataQualityError
from .spark import get_spark, on_databricks
from .storage import Lakehouse

log = logging.getLogger("telecom_lakehouse")

STEPS = ["bronze", "silver", "gold", "optimize"]

RUN_LOG_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType()),
    T.StructField("batch_date", T.DateType()),
    T.StructField("step", T.StringType()),
    T.StructField("status", T.StringType()),
    T.StructField("started_at", T.TimestampType()),
    T.StructField("seconds", T.DoubleType()),
    T.StructField("details", T.StringType()),
])


def run_optimize(spark, lake: Lakehouse, cfg: Config, batch_date: str, run_id: str) -> dict:
    if not cfg.optimize or lake.format != "delta":
        return {"skipped": "OPTIMIZE needs Delta Lake and optimize.enabled: true"}
    return {name: lake.optimize(name, cols) for name, cols in cfg.zorder.items()}


STEP_FUNCTIONS = {
    "bronze": bronze.run_bronze,
    "silver": silver.run_silver,
    "gold": gold.run_gold,
    "optimize": run_optimize,
}


def run_batch(cfg: Config, batch_date: str, steps: list[str] | None = None,
              spark: SparkSession | None = None, run_id: str | None = None) -> dict:
    """Run the chosen steps for one batch date. Every step is logged to _ops/pipeline_runs."""
    dt.date.fromisoformat(batch_date)  # validate the date
    steps = steps or STEPS
    unknown = set(steps) - set(STEPS)
    if unknown:
        raise ValueError(f"Unknown steps: {sorted(unknown)}. Choose from {STEPS}.")
    run_id = run_id or f"{batch_date}-{uuid.uuid4().hex[:8]}"
    spark = spark or get_spark(cfg)
    lake = Lakehouse(spark, cfg.lakehouse_root, cfg.table_format)

    results, log_rows = {}, []
    try:
        for step in [s for s in STEPS if s in steps]:
            started, t0, status = dt.datetime.now(), time.perf_counter(), "failed"
            log.info("=== %s | %s ===", step, batch_date)
            try:
                results[step] = STEP_FUNCTIONS[step](spark, lake, cfg, batch_date, run_id)
                status = "success"
            except Exception as exc:
                results[step] = {"error": str(exc)}
                status = "failed_quality" if isinstance(exc, DataQualityError) else "failed"
                raise
            finally:
                log_rows.append((run_id, dt.date.fromisoformat(batch_date), step, status, started,
                                 round(time.perf_counter() - t0, 2),
                                 json.dumps(results.get(step), default=str)))
    finally:
        if log_rows:
            lake.append(spark.createDataFrame(log_rows, RUN_LOG_SCHEMA), "_ops/pipeline_runs")
    return {"run_id": run_id, "batch_date": batch_date, "results": results}


def show_table(spark, cfg: Config, name: str, limit: int = 20) -> None:
    lake = Lakehouse(spark, cfg.lakehouse_root, cfg.table_format)
    df = lake.read(name)
    if "event_date" in df.columns:
        df = df.orderBy(F.col("event_date").desc())
    df.show(limit, truncate=False)


TABLES = ["silver/cells", "silver/customers", "silver/cdr", "silver/cdr_partials",
          "silver/data_sessions", "gold/subscriber_daily_usage", "gold/cell_daily_traffic",
          "gold/region_daily_kpis", "_ops/dq_results", "_ops/pipeline_runs",
          "quarantine/cdr", "quarantine/data_sessions", "quarantine/customers", "quarantine/cells"]


def register_views(spark, cfg: Config) -> list[str]:
    """Expose every table as a temporary view, e.g. gold/region_daily_kpis -> gold_region_daily_kpis."""
    lake = Lakehouse(spark, cfg.lakehouse_root, cfg.table_format)
    names = []
    for t in TABLES:
        if lake.exists(t):
            view = t.replace("/", "_").lstrip("_")
            lake.read(t).createOrReplaceTempView(view)
            names.append(view)
    return names


def run_sql(spark, cfg: Config, query_or_file: str) -> None:
    """Run SQL statements (a query, or a .sql file with statements separated by ';')."""
    import pathlib

    register_views(spark, cfg)
    path = pathlib.Path(query_or_file)
    text = path.read_text(encoding="utf-8") if path.suffix == ".sql" and path.exists() \
        else query_or_file
    lines = [ln for ln in text.splitlines() if not ln.strip().startswith("--")]
    for statement in [s.strip() for s in "\n".join(lines).split(";") if s.strip()]:
        print(f"\n{statement}\n")
        spark.sql(statement).show(30, truncate=False)


def _summary(spark, cfg: Config) -> None:
    lake = Lakehouse(spark, cfg.lakehouse_root, cfg.table_format)
    print("\nRegion KPIs (top regions by revenue, latest day):")
    kpis = lake.read("gold/region_daily_kpis")
    latest = kpis.agg(F.max("event_date")).first()[0]
    kpis.filter(F.col("event_date") == latest).orderBy(F.col("revenue_xaf").desc()) \
        .select("event_date", "region", "active_subscribers", "revenue_xaf", "arpu_xaf",
                "voice_minutes", "data_mb", "avg_data_mb_per_user").show(8, truncate=False)
    print("Data quality (rules with failures):")
    lake.read("_ops/dq_results").filter("rows_failed > 0") \
        .groupBy("table_name", "rule", "severity").agg(F.sum("rows_failed").alias("rows_failed")) \
        .orderBy("table_name", F.col("rows_failed").desc()).show(30, truncate=False)
    print("Pipeline runs:")
    lake.read("_ops/pipeline_runs").orderBy("started_at") \
        .select("batch_date", "step", "status", "seconds").show(40, truncate=False)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="telecom-lakehouse", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", help="YAML config file (default: conf/pipeline.yaml)")
    parser.add_argument("--format", choices=["delta", "parquet"], help="override table format")
    parser.add_argument("--lakehouse", help="override lakehouse root")
    parser.add_argument("--landing", help="override landing root")
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)

    def add_volume(p):
        p.add_argument("--subscribers", type=int, default=20_000)
        p.add_argument("--cdr", type=int, default=200_000, help="calls/SMS per day")
        p.add_argument("--sessions", type=int, default=100_000, help="data sessions per day")
        p.add_argument("--cells", type=int, default=300)
        p.add_argument("--seed", type=int, default=42)

    g = sub.add_parser("generate", help="write one day of synthetic raw files")
    g.add_argument("--date", required=True)
    add_volume(g)

    r = sub.add_parser("run", help="run the pipeline for one batch date")
    r.add_argument("--date", required=True)
    r.add_argument("--steps", default=",".join(STEPS), help=f"comma-separated: {','.join(STEPS)}")

    d = sub.add_parser("demo", help="generate and process several days, then print a summary")
    d.add_argument("--start", default="2025-06-01")
    d.add_argument("--days", type=int, default=3)
    add_volume(d)

    s = sub.add_parser("show", help="print a table, e.g. gold/region_daily_kpis")
    s.add_argument("table")
    s.add_argument("--limit", type=int, default=20)

    q = sub.add_parser("sql", help="run a SQL query or .sql file against the tables")
    q.add_argument("query", help="SQL text or path to a .sql file")

    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = load_config(args.config, table_format=args.format, lakehouse_root=args.lakehouse,
                      landing_root=args.landing)
    spark = get_spark(cfg)

    try:
        if args.command == "generate":
            generate.generate_batch(spark, cfg.landing_root, args.date,
                                    n_subscribers=args.subscribers, n_cdr=args.cdr,
                                    n_sessions=args.sessions, n_cells=args.cells, seed=args.seed)
        elif args.command == "run":
            out = run_batch(cfg, args.date, [s.strip() for s in args.steps.split(",")], spark)
            print(json.dumps(out, indent=2, default=str))
        elif args.command == "demo":
            start = dt.date.fromisoformat(args.start)
            for k in range(args.days):
                day = (start + dt.timedelta(days=k)).isoformat()
                generate.generate_batch(spark, cfg.landing_root, day,
                                        n_subscribers=args.subscribers, n_cdr=args.cdr,
                                        n_sessions=args.sessions, n_cells=args.cells,
                                        seed=args.seed)
                run_batch(cfg, day, spark=spark)
            _summary(spark, cfg)
        elif args.command == "show":
            show_table(spark, cfg, args.table, args.limit)
        elif args.command == "sql":
            run_sql(spark, cfg, args.query)
    except DataQualityError as exc:
        log.error("Stopped by the data quality circuit breaker: %s", exc)
        return 2
    finally:
        if not on_databricks():   # never stop the shared session on Databricks
            spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
