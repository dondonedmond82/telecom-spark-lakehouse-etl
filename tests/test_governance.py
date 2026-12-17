from pyspark.sql import functions as F

from telecom_lakehouse.governance import (mask, normalize_any_number, normalize_msisdn,
                                          pseudonymize)


def _apply(spark, values, fn):
    df = spark.createDataFrame([(v,) for v in values], "v string")
    return [r[0] for r in df.select(fn(F.col("v"))).collect()]


def test_msisdn_formats_are_normalised(spark):
    values = ["75123456", "+23675123456", "0023675123456", "236 75 12 34 56", "23675123456"]
    assert set(_apply(spark, values, normalize_msisdn)) == {"23675123456"}


def test_invalid_msisdn_is_null(spark):
    values = ["ABC-123", "N/A", "12345", "+33612345678", None]
    assert _apply(spark, values, normalize_msisdn) == [None] * 5


def test_any_number_keeps_international(spark):
    out = _apply(spark, ["72123456", "+33 6 12 34 56 78", "x"], normalize_any_number)
    assert out == ["23672123456", "33612345678", None]


def test_pseudonymize_is_stable_and_salted(spark):
    a = _apply(spark, ["23675123456", "23675123456"], lambda c: pseudonymize(c, "s1"))
    b = _apply(spark, ["23675123456"], lambda c: pseudonymize(c, "s2"))
    assert a[0] == a[1] and len(a[0]) == 64
    assert a[0] != b[0]
    assert _apply(spark, [None], lambda c: pseudonymize(c, "s1")) == [None]


def test_mask_keeps_last_two_digits(spark):
    assert _apply(spark, ["+236 75 12 34 56", None], mask) == ["***56", None]
