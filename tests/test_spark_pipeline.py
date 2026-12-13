"""Spark GDELT stage: matches the BigQuery logic (via DuckDB) and the pandas spike detector.

Needs pyspark + duckdb + Java 17+ (spark_pipeline/requirements.txt); skipped otherwise.
"""
import shutil
from datetime import date

import pandas as pd
import pytest

pytest.importorskip("pyspark")
pytest.importorskip("duckdb")
if shutil.which("java") is None:
    pytest.skip("Java not installed", allow_module_level=True)

from spark_pipeline import gkg_spark as G  # noqa: E402
from spark_pipeline import reference, validate  # noqa: E402
from spark_pipeline.gkg_synth import generate  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = G.spark_session("test", **{"spark.sql.shuffle.partitions": "4", "spark.ui.enabled": "false"})
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="module")
def data(tmp_path_factory, spark):
    d = tmp_path_factory.mktemp("gkg")
    info = generate(d / "raw", date(2024, 1, 1), days=40, rows_per_day=400, crisis_days=2, seed=1)
    G.etl(spark, str(d / "raw"), str(d / "pq"))
    return d, info


def test_regexes_are_the_bigquery_ones():
    assert reference.bigquery_categories() == G.CATEGORIES


def test_theme_tokens_match_whole_words(spark):
    rows = [("WAR;", "CONFLICT"), ("AWARD;", None), ("SOFTWARE;WARNING;", None), ("TAX_WEAPONS_MISSILES;", "CONFLICT"),
            ("SANCTION;", "ECONOMIC_PRESSURE"), ("PROTESTS;", "POLITICAL_INSTABILITY"), ("", None)]
    df = spark.createDataFrame([(t,) for t, _ in rows], ["themes"])
    got = [r[0] for r in df.select(G.category_expr(F_col("themes"))).collect()]
    assert got == [c for _, c in rows]


def F_col(name):
    from pyspark.sql import functions as F
    return F.col(name)


def test_international_filter(spark):
    raw = ["\t".join(["id", "20240101000000", "1", "s", "u", "", "", "WAR;", "", loc, "", "", "", "", "",
                      "-3,1,4,5,20,0,100"] + [""] * 11)
           for loc in ["1#Russia#RS#RS#1#1#RS", "1#United States#US#US#1#1#US", "", "1#Russia#RS#RS#1#1#RS;1#USA#US#x#1#1#US"]]
    df = spark.createDataFrame([tuple(r.split("\t")) for r in raw], G.RAW_SCHEMA)
    assert G.parse(df).count() == 2                    # Russia, and Russia + US; not US-only, not empty


def test_spark_matches_bigquery_logic_and_pandas_spikes(data, spark):
    d, info = data
    sd = G.spikes(G.daily(spark.read.parquet(str(d / "pq")).select("day", "neg", "category"))).toPandas()
    ref = reference.run(f"{d / 'raw'}/*.csv")
    cmp = validate.compare(sd, ref, "duckdb")
    assert cmp["ok"], cmp
    assert cmp["days_compared"] == 40 and cmp["articles_compared"] > 5000
    assert sd["dominant_category"].nunique() > 1        # the tie-break and mix are exercised
    spikes = validate.compare_spikes(sd, ref)
    assert spikes["ok"], spikes
    assert {str(x) for x in pd.to_datetime(sd.loc[sd["is_spike"], "day"]).dt.date} <= set(info["crisis_days"])


def test_raw_parquet_one_pass_two_pass_agree(data, spark):
    d, _ = data
    a = G.daily(G.parse(G.read_raw(spark, str(d / "raw")))).toPandas()
    b = G.daily(spark.read.parquet(str(d / "pq"))).toPandas()
    c = G.daily_two_pass(spark.read.parquet(str(d / "pq"))).toPandas()
    pd.testing.assert_frame_equal(a.reset_index(drop=True), b.reset_index(drop=True))
    assert c["total_events"].tolist() == b["total_events"].tolist()
    assert c["dominant_category"].tolist() == b["dominant_category"].tolist()
    assert (c["avg_negative_tone"] - b["avg_negative_tone"]).abs().max() < 1e-9


def test_event_returns_broadcast_equals_sort_merge(spark):
    import datetime as dt
    days = [dt.date(2024, 1, 1) + dt.timedelta(k) for k in range(30) if (dt.date(2024, 1, 1) + dt.timedelta(k)).weekday() < 5]
    prices = spark.createDataFrame([(t, d, 100.0 + i * (1 if t == "LMT" else -1))
                                    for t in ["LMT", "DAL"] for i, d in enumerate(days)], ["ticker", "date", "close"])
    sectors = spark.createDataFrame([("LMT", "Defense"), ("DAL", "Airlines")], ["ticker", "sector"])
    events = spark.createDataFrame([(dt.date(2024, 1, 6),)], ["peak_day"])   # a Saturday: base = Monday 8th
    a = G.event_returns(events, prices, sectors, optimized=True).toPandas()
    b = G.event_returns(events, prices, sectors, optimized=False).toPandas()
    pd.testing.assert_frame_equal(a, b)
    lmt = a.set_index("sector").loc["Defense", "mean_return"]
    k0 = days.index(dt.date(2024, 1, 8))
    assert lmt == pytest.approx((100 + k0 + 5) / (100 + k0) - 1)
