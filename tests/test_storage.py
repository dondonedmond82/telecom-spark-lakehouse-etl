def test_upsert_inserts_and_updates(spark, lake):
    lake.upsert(spark.createDataFrame([(1, "a"), (2, "b")], "k int, v string"), "t", ["k"])
    lake.upsert(spark.createDataFrame([(2, "B"), (3, "c")], "k int, v string"), "t", ["k"])
    rows = {r["k"]: r["v"] for r in lake.read("t").collect()}
    assert rows == {1: "a", 2: "B", 3: "c"}


def test_overwrite_partitions_only_replaces_given_partitions(spark, lake):
    df = spark.createDataFrame([("d1", 1), ("d2", 2)], "p string, v int")
    lake.overwrite_partitions(df, "parts", ["p"])
    lake.overwrite_partitions(spark.createDataFrame([("d2", 20)], "p string, v int"), "parts", ["p"])
    rows = {r["p"]: r["v"] for r in lake.read("parts").collect()}
    assert rows == {"d1": 1, "d2": 20}


def test_overwrite_from_same_table(spark, lake):
    lake.overwrite(spark.createDataFrame([(1,), (2,)], "k int"), "self")
    lake.overwrite(lake.read("self").filter("k = 2"), "self")
    assert [r["k"] for r in lake.read("self").collect()] == [2]
