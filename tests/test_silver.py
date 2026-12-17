import pytest
from pyspark.sql import functions as F

from telecom_lakehouse import bronze, silver
from tests.conftest import write_landing_csv


def cdr_row(record_id, call_ref, seq, last, start, duration, record_type="VOICE",
            caller="75123456", charge="50.0"):
    return {"record_id": record_id, "record_type": record_type, "call_ref": call_ref,
            "partial_seq": str(seq), "is_last_partial": last, "calling_number": caller,
            "called_number": "77000001", "start_time": start, "duration_sec": str(duration),
            "cell_id": f"CF{seq:05d}", "switch_id": "MSC-01", "charge_xaf": charge}


def load(spark, lake, cfg, date, fn):
    bronze.run_bronze(spark, lake, cfg, date, "test")
    return fn(spark, lake, cfg, date, "test")


def test_partials_arriving_in_two_batches_make_one_call(spark, lake, cfg):
    write_landing_csv(cfg, "cdr", "2025-06-01", [
        cdr_row("R1-1", "CR1", 1, "0", "2025-06-01 23:50:00", 600),
        cdr_row("R1-1", "CR1", 1, "0", "2025-06-01 23:50:00", 600),   # re-sent duplicate
        cdr_row("R2-1", None, 1, "1", "2025-06-01 10:00:00", 0, "SMS", charge="25.0"),
        cdr_row("R3-1", "CR3", 1, "1", "bad-date", 60),                # quarantined
    ])
    stats = load(spark, lake, cfg, "2025-06-01", silver.silver_cdr)
    assert stats["duplicates_removed"] == 1
    assert stats["rows_quarantined"] == 1
    call = lake.read("silver/cdr").filter("call_id = 'CR1'").first()
    assert call["is_complete"] is False and call["partial_count"] == 1

    write_landing_csv(cfg, "cdr", "2025-06-02", [
        cdr_row("R1-2", "CR1", 2, "1", "2025-06-02 00:00:00", 300),
    ])
    load(spark, lake, cfg, "2025-06-02", silver.silver_cdr)
    calls = lake.read("silver/cdr")
    assert calls.count() == 2                       # CR1 and the SMS
    call = calls.filter("call_id = 'CR1'").first()
    assert call["is_complete"] is True
    assert call["partial_count"] == 2
    assert call["duration_sec"] == 900
    assert call["billed_minutes"] == 15
    assert call["charge_xaf"] == 100.0
    assert str(call["event_date"]) == "2025-06-01"  # a call belongs to the day it started
    assert call["cell_id"] == "CF00001" and call["last_cell_id"] == "CF00002"
    assert call["destination_type"] == "ONNET"
    assert "caller_msisdn" not in calls.columns and len(call["caller_key"]) == 64


def test_quarantine_masks_phone_numbers(spark, lake, cfg):
    write_landing_csv(cfg, "cdr", "2025-06-01", [
        cdr_row("R1", None, 1, "1", "2025-06-01 10:00:00", 0, "UNKNOWN", caller="75123456"),
        cdr_row("R2", None, 1, "1", "2025-06-01 10:00:00", 0, "SMS"),
    ])
    load(spark, lake, cfg, "2025-06-01", silver.silver_cdr)
    q = lake.read("quarantine/cdr").first()
    assert q["calling_number_raw"] == "***56"
    assert q["_dq_errors"] == ["valid_record_type"]


def test_circuit_breaker_stops_bad_batch(spark, lake, cfg):
    cfg.max_error_rate = 0.1
    write_landing_csv(cfg, "cdr", "2025-06-01", [
        cdr_row("R1", None, 1, "1", "bad", 0, "SMS"),
        cdr_row("R2", None, 1, "1", "2025-06-01 10:00:00", 0, "SMS"),
    ])
    from telecom_lakehouse.quality import DataQualityError
    with pytest.raises(DataQualityError):
        load(spark, lake, cfg, "2025-06-01", silver.silver_cdr)
    assert lake.exists("quarantine/cdr")             # evidence is kept


def customer(cid, msisdn, tariff, segment="PREPAID"):
    return {"customer_id": cid, "msisdn": msisdn, "full_name": "Test Person",
            "date_of_birth": "1990-05-01", "segment": segment, "tariff_plan": tariff,
            "activation_date": "2020-01-01", "region": "Bangui", "status": "ACTIVE"}


def test_customers_scd2_history(spark, lake, cfg):
    write_landing_csv(cfg, "customers", "2025-06-01", [
        customer("C1", "75000001", "PRE_BASIC"), customer("C2", "75000002", "PRE_BASIC")])
    load(spark, lake, cfg, "2025-06-01", silver.silver_customers)

    write_landing_csv(cfg, "customers", "2025-06-02", [
        customer("C1", "75000001", "PRE_SMART"),                 # tariff change
        customer("C2", "+236 75 00 00 02", "PRE_BASIC"),         # same, other number format
        customer("C3", "75000003", "PRE_BASIC")])                # new subscriber
    stats = load(spark, lake, cfg, "2025-06-02", silver.silver_customers)
    assert stats["changed_subscribers"] == 1 and stats["new_subscribers"] == 1

    dim = lake.read("silver/customers")
    assert "full_name" not in dim.columns
    c1 = dim.filter(F.col("customer_id") == "C1").orderBy("valid_from").collect()
    assert [(r["tariff_plan"], r["is_current"]) for r in c1] == [("PRE_BASIC", False),
                                                                ("PRE_SMART", True)]
    assert str(c1[0]["valid_to"]) == "2025-06-01" and c1[1]["valid_to"] is None
    assert dim.filter("customer_id = 'C2'").count() == 1
    assert dim.filter("is_current").count() == 3

    # Reloading the same day does not create duplicates
    versions = dim.count()
    load(spark, lake, cfg, "2025-06-02", silver.silver_customers)
    assert lake.read("silver/customers").count() == versions

    # Loading an older snapshot afterwards is refused
    write_landing_csv(cfg, "customers", "2025-05-31", [customer("C1", "75000001", "PRE_BASIC")])
    with pytest.raises(ValueError):
        load(spark, lake, cfg, "2025-05-31", silver.silver_customers)
