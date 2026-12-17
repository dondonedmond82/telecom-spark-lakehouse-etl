from pyspark.sql import functions as F

from telecom_lakehouse.generate import generate_batch
from telecom_lakehouse.pipeline import run_batch

DAYS = ["2025-06-01", "2025-06-02"]


def test_pipeline_end_to_end(spark, lake, cfg):
    for day in DAYS:
        generate_batch(spark, cfg.landing_root, day, n_subscribers=500, n_cdr=4000,
                       n_sessions=2000, n_cells=40, files=2)
        out = run_batch(cfg, day, spark=spark)
        assert out["results"]["gold"]["dates"] == [day]

    usage = lake.read("gold/subscriber_daily_usage")
    cdr, data = lake.read("silver/cdr"), lake.read("silver/data_sessions")
    for day in DAYS:
        on = F.col("event_date") == day
        gold_rev = usage.filter(on).agg(F.sum("revenue_xaf")).first()[0]
        silver_rev = (cdr.filter(on).agg(F.sum("charge_xaf")).first()[0]
                      + data.filter(on).agg(F.sum("charge_xaf")).first()[0])
        assert round(gold_rev, 2) == round(silver_rev, 2)

    kpis = lake.read("gold/region_daily_kpis")
    assert kpis.filter(F.col("event_date") == DAYS[1]).agg(F.sum("active_subscribers")).first()[0] \
        == usage.filter(F.col("event_date") == DAYS[1]).count()

    # Tariff changes on day 2 create SCD2 history
    assert lake.read("silver/customers").filter("NOT is_current").count() > 0
    # Every step of both days is logged
    runs = lake.read("_ops/pipeline_runs")
    assert runs.filter("status = 'success'").count() == 8
    # Quality metrics exist for each table and day
    assert lake.read("_ops/dq_results").select("table_name", "batch_date").distinct().count() == 8


def test_rerunning_a_batch_is_idempotent(spark, lake, cfg):
    day = DAYS[0]
    generate_batch(spark, cfg.landing_root, day, n_subscribers=300, n_cdr=2000,
                   n_sessions=1000, n_cells=20, files=1)
    run_batch(cfg, day, spark=spark)
    tables = ["bronze/cdr", "silver/cdr", "silver/customers", "gold/subscriber_daily_usage",
              "gold/region_daily_kpis"]
    before = {t: lake.read(t).count() for t in tables}
    run_batch(cfg, day, spark=spark)
    assert {t: lake.read(t).count() for t in tables} == before
