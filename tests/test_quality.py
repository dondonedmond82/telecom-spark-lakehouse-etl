import datetime as dt

import pytest

from telecom_lakehouse.quality import (WARN, DataQualityError, Rule, apply_rules, enforce,
                                       split_valid, summarize)

RULES = [
    Rule("id_present", "id IS NOT NULL"),
    Rule("positive", "amount > 0"),
    Rule("small", "amount < 100", WARN),
]


@pytest.fixture
def df(spark):
    return spark.createDataFrame(
        [("a", 5), ("b", -1), (None, 500), ("d", 200)], "id string, amount int")


def test_failed_rules_are_listed(df):
    rows = {r["id"]: r for r in apply_rules(df, RULES).collect()}
    assert rows["a"]["_dq_errors"] == [] and rows["a"]["_dq_warnings"] == []
    assert rows["b"]["_dq_errors"] == ["positive"]
    assert rows[None]["_dq_errors"] == ["id_present"]
    assert rows["d"]["_dq_warnings"] == ["small"]


def test_null_condition_counts_as_failure(spark):
    df = spark.createDataFrame([("x", None)], "id string, amount int")
    assert apply_rules(df, RULES).first()["_dq_errors"] == ["positive"]


def test_split_valid_keeps_warnings(df):
    valid, bad = split_valid(apply_rules(df, RULES))
    assert sorted(r["id"] for r in valid.collect()) == ["a", "d"]
    assert bad.count() == 2
    assert "_dq_errors" not in valid.columns


def test_summary_counts(spark, df):
    summary, stats = summarize(spark, apply_rules(df, RULES), RULES, "t", "run1",
                               dt.date(2025, 6, 1))
    counts = {r["rule"]: r["rows_failed"] for r in summary.collect()}
    assert counts == {"id_present": 1, "positive": 1, "small": 2}
    assert stats == {"rows_checked": 4, "rows_with_errors": 2}


def test_circuit_breaker():
    enforce({"rows_checked": 100, "rows_with_errors": 5}, "t", 0.05)
    with pytest.raises(DataQualityError):
        enforce({"rows_checked": 100, "rows_with_errors": 6}, "t", 0.05)
