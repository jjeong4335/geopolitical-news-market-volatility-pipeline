"""Before / after benchmark of the Spark GDELT stage, with the Spark UI's stage metrics.

Three questions, each measured as a pair of runs that produce identical results:

  1. Storage:  query raw GKG text every time  vs  date-partitioned Parquet (parsed once)
               for (a) the full period and (b) the last 7 days (what the daily job reads)
  2. Join:     event x sector returns with sort-merge joins  vs  broadcast hash joins
  3. Shuffle:  spark.sql.shuffle.partitions=200 with AQE off  vs  AQE on (coalesces partitions)

    python -m spark_pipeline.benchmark --days 60 --rows-per-day 20000
writes spark_pipeline/results/benchmark.json and benchmark.md (plus the physical plans).
"""
import argparse
import json
import platform
import shutil
import time
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F

from spark_pipeline import gkg_spark as G
from spark_pipeline.gkg_synth import generate
from spark_pipeline.metrics import job_group_metrics

RESULTS = Path(__file__).parent / "results"
SECTORS = Path(__file__).resolve().parents[1] / "dbt" / "seeds" / "sector_map.csv"


def timed(spark, group: str, action):
    spark.sparkContext.setJobGroup(group, group)
    t0 = time.perf_counter()
    result = action()
    secs = time.perf_counter() - t0
    spark.sparkContext.setJobGroup("idle", "idle")
    time.sleep(1.0)                                   # let the UI store finish recording the stages
    return result, {"seconds": round(secs, 2), **job_group_metrics(spark, group)}


def parquet_column_bytes(path: Path, columns: list[str], since: date | None = None) -> int:
    """Compressed bytes of the given columns in the partitions a query reads.

    Spark's inputBytes metric under-reports the vectorized Parquet reader (it showed
    ~0.2 MB for a 12 MB table), so the bytes a Parquet query must scan are taken from
    the files' own metadata instead.
    """
    import pyarrow.parquet as papq

    total = 0
    for f in path.rglob("*.parquet"):
        day = date.fromisoformat(f.parent.name.split("=", 1)[1])
        if since and day < since:
            continue
        md = papq.ParquetFile(f).metadata
        for g in range(md.num_row_groups):
            rg = md.row_group(g)
            total += sum(rg.column(i).total_compressed_size for i in range(rg.num_columns)
                         if rg.column(i).path_in_schema in columns)
    return total


def synthetic_prices(spark, start: date, days: int, n_tickers: int, seed: int = 0):
    """Business-day closes for n_tickers (the sector_map tickers + fillers), a random walk."""
    sectors = pd.read_csv(SECTORS)
    tickers = list(sectors["ticker"]) + [f"T{i:03d}" for i in range(max(0, n_tickers - len(sectors)))]
    tick = spark.createDataFrame([(t, i) for i, t in enumerate(tickers)], ["ticker", "tid"])
    bdays = [d for d in (start + timedelta(k) for k in range(days)) if d.weekday() < 5]
    dates = spark.createDataFrame([(d, k) for k, d in enumerate(bdays)], ["date", "k"])
    return (tick.crossJoin(dates)
            .withColumn("close", F.exp(F.sum(F.randn(seed) * 0.02).over(
                G.Window.partitionBy("ticker").orderBy("k").rowsBetween(G.Window.unboundedPreceding, 0))) * 100)
            .select("ticker", "date", "close")), spark.createDataFrame(sectors)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--work", default="/tmp/gdelt_bench")
    ap.add_argument("--days", type=int, default=60)
    ap.add_argument("--rows-per-day", type=int, default=20000)
    ap.add_argument("--price-years", type=int, default=10)
    ap.add_argument("--tickers", type=int, default=500)
    ap.add_argument("--driver-memory", default="4g")
    a = ap.parse_args()
    work = Path(a.work)
    raw, pq = work / "raw", work / "parquet"
    start = date(2024, 1, 1)
    if not raw.exists():
        gen = generate(raw, start, a.days, a.rows_per_day)
    else:
        rows = 0
        for f in raw.glob("*.csv"):
            with open(f, "rb") as fh:
                rows += sum(1 for _ in fh)
        gen = {"days": a.days, "rows": rows, "note": "reused existing raw files"}
    raw_bytes = sum(f.stat().st_size for f in raw.glob("*.csv"))

    spark = G.spark_session("gdelt-benchmark", **{"spark.driver.memory": a.driver_memory,
                                                  "spark.sql.adaptive.enabled": "true"})
    spark.sparkContext.setLogLevel("ERROR")
    out = {"data": {**gen, "raw_bytes": raw_bytes}, "env": {
        "spark": spark.version, "python": platform.python_version(), "cores": spark.sparkContext.defaultParallelism,
        "driver_memory": a.driver_memory, "machine": platform.platform()}, "runs": {}, "plans": {}}
    last = start + timedelta(days=a.days - 1)
    week = last - timedelta(days=6)

    # ---- 0. one-time ETL raw -> Parquet --------------------------------------------------
    if pq.exists():
        shutil.rmtree(pq)
    _, m = timed(spark, "etl", lambda: G.etl(spark, str(raw), str(pq)))
    m["parquet_bytes"] = sum(f.stat().st_size for f in pq.rglob("*.parquet"))
    out["runs"]["etl_raw_to_parquet"] = m

    # ---- 1. storage ---------------------------------------------------------------------
    def from_raw(lo=None, fn=G.daily):
        arts = G.parse(G.read_raw(spark, str(raw)))
        if lo:
            arts = arts.where(F.col("day") >= F.lit(lo))
        return fn(arts)

    def from_pq(lo=None):
        arts = spark.read.parquet(str(pq))
        if lo:
            arts = arts.where(F.col("day") >= F.lit(lo))
        return G.daily(arts.select("day", "neg", "category"))

    res = {}
    for name, fn in [("full_period_raw_text_two_pass", lambda: from_raw(fn=G.daily_two_pass).toPandas()),
                     ("full_period_raw_text", lambda: from_raw().toPandas()),
                     ("full_period_parquet", lambda: from_pq().toPandas()),
                     ("last_7_days_raw_text", lambda: from_raw(week).toPandas()),
                     ("last_7_days_parquet", lambda: from_pq(week).toPandas())]:
        res[name], out["runs"][name] = timed(spark, name, fn)
    for name, since in [("full_period_parquet", None), ("last_7_days_parquet", week)]:
        out["runs"][name]["spark_ui_input_bytes"] = out["runs"][name]["input_bytes"]
        out["runs"][name]["input_bytes"] = parquet_column_bytes(pq, ["neg", "category"], since)
    for a_, b_ in [("full_period_raw_text_two_pass", "full_period_raw_text"),
                   ("full_period_raw_text", "full_period_parquet"), ("last_7_days_raw_text", "last_7_days_parquet")]:
        x, y = res[a_].sort_values("day").reset_index(drop=True), res[b_].sort_values("day").reset_index(drop=True)
        assert x[["day", "total_events", "dominant_category"]].equals(y[["day", "total_events", "dominant_category"]])
        assert (x["avg_negative_tone"] - y["avg_negative_tone"]).abs().max() < 1e-9
    out["plans"]["last_7_days_parquet"] = from_pq(week)._jdf.queryExecution().executedPlan().toString()

    # ---- 2. joins -----------------------------------------------------------------------
    events = (G.spikes(from_pq()).where("is_spike").select(F.col("day").alias("peak_day")))
    n_events = events.count()
    if n_events == 0:                                  # still benchmark the join on the top-3 days
        events = from_pq().orderBy(F.desc("geo_tension_raw")).limit(3).select(F.col("day").alias("peak_day"))
    events = spark.createDataFrame(events.toPandas())
    prices, sectors = synthetic_prices(spark, start - timedelta(days=365 * (a.price_years - 1)),
                                       365 * a.price_years, a.tickers)
    prices = spark.createDataFrame(prices.toPandas()).cache()
    prices.count()
    out["data"].update(price_rows=prices.count(), events=n_events)
    spark.conf.set("spark.sql.adaptive.enabled", "false")       # isolate the join strategy from AQE rewrites
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    r1, out["runs"]["event_returns_sort_merge_join"] = timed(
        spark, "smj", lambda: G.event_returns(events, prices, sectors, optimized=False).toPandas())
    out["plans"]["event_returns_sort_merge_join"] = G.event_returns(events, prices, sectors, optimized=False) \
        ._jdf.queryExecution().executedPlan().toString()
    r2, out["runs"]["event_returns_broadcast_join"] = timed(
        spark, "bhj", lambda: G.event_returns(events, prices, sectors, optimized=True).toPandas())
    out["plans"]["event_returns_broadcast_join"] = G.event_returns(events, prices, sectors, optimized=True) \
        ._jdf.queryExecution().executedPlan().toString()
    pd.testing.assert_frame_equal(r1.reset_index(drop=True), r2.reset_index(drop=True))
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))

    # ---- 3. shuffle partitions / AQE ----------------------------------------------------
    spark.conf.set("spark.sql.shuffle.partitions", "200")
    _, out["runs"]["daily_parquet_200_partitions_aqe_off"] = timed(spark, "aqe_off", lambda: from_pq().toPandas())
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    _, out["runs"]["daily_parquet_200_partitions_aqe_on"] = timed(spark, "aqe_on", lambda: from_pq().toPandas())
    for name in ("daily_parquet_200_partitions_aqe_off", "daily_parquet_200_partitions_aqe_on"):
        out["runs"][name]["spark_ui_input_bytes"] = out["runs"][name]["input_bytes"]
        out["runs"][name]["input_bytes"] = parquet_column_bytes(pq, ["neg", "category"])

    RESULTS.mkdir(exist_ok=True)
    plans = out.pop("plans")
    (RESULTS / "benchmark.json").write_text(json.dumps(out, indent=2, default=str))
    (RESULTS / "plans.txt").write_text("\n\n".join(f"== {k} ==\n{v}" for k, v in plans.items()))
    (RESULTS / "benchmark.md").write_text(markdown(out))
    print(markdown(out))
    spark.stop()


def _mb(b):
    for unit, size in (("GB", 1e9), ("MB", 1e6), ("KB", 1e3)):
        if b >= size:
            return f"{b / size:,.1f} {unit}"
    return f"{b:,} B"


def markdown(out: dict) -> str:
    r = out["runs"]
    lines = ["# Spark GDELT benchmark", "",
             f"Data: {out['data'].get('rows') or 'existing'} GKG rows over {out['data']['days']} days, "
             f"{_mb(out['data']['raw_bytes'])} of raw text; {out['data'].get('price_rows', 0):,} price rows; "
             f"{out['data'].get('events', 0)} spike events.",
             f"Environment: Spark {out['env']['spark']}, local[{out['env']['cores']}], driver {out['env']['driver_memory']}, "
             f"{out['env']['machine']}.", "",
             "Data scanned: Spark UI input bytes for raw text; for Parquet, the compressed size of the "
             "column chunks the query reads (from the files' metadata), because the UI metric under-reports "
             "the vectorized Parquet reader.", "",
             "| run | wall time | data scanned | shuffle write | shuffle read | tasks |", "|---|---|---|---|---|---|"]
    for name, m in r.items():
        lines.append(f"| {name} | {m['seconds']:.1f} s | {_mb(m['input_bytes'])} | {_mb(m['shuffle_write_bytes'])} "
                     f"| {_mb(m['shuffle_read_bytes'])} | {m['tasks']} |")
    def ratio(a, b, key="seconds"):
        return r[a][key] / r[b][key] if r[b][key] else float("inf")
    lines += ["", "Speed-ups (same results, asserted in the benchmark):", "",
              f"- Raw text, one aggregation pass vs two: {ratio('full_period_raw_text_two_pass', 'full_period_raw_text'):.1f}x faster, "
              f"input {_mb(r['full_period_raw_text_two_pass']['input_bytes'])} -> {_mb(r['full_period_raw_text']['input_bytes'])}",
              f"- Full period, Parquet vs raw text: {ratio('full_period_raw_text', 'full_period_parquet'):.1f}x faster, "
              f"{ratio('full_period_raw_text', 'full_period_parquet', 'input_bytes'):.0f}x less data scanned",
              f"- Last 7 days, Parquet vs raw text: {ratio('last_7_days_raw_text', 'last_7_days_parquet'):.1f}x faster, "
              f"{ratio('last_7_days_raw_text', 'last_7_days_parquet', 'input_bytes'):.0f}x less data scanned (partition pruning)",
              f"- Event returns, broadcast + date pre-filter vs sort-merge joins: {ratio('event_returns_sort_merge_join', 'event_returns_broadcast_join'):.1f}x faster, "
              f"shuffle write {_mb(r['event_returns_sort_merge_join']['shuffle_write_bytes'])} -> "
              f"{_mb(r['event_returns_broadcast_join']['shuffle_write_bytes'])}",
              f"- 200 shuffle partitions, AQE on vs off: {ratio('daily_parquet_200_partitions_aqe_off', 'daily_parquet_200_partitions_aqe_on'):.1f}x faster, "
              f"tasks {r['daily_parquet_200_partitions_aqe_off']['tasks']} -> {r['daily_parquet_200_partitions_aqe_on']['tasks']}"]
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    main()
