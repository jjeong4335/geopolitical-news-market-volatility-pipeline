"""PySpark version of the GDELT stage: raw GKG 2.1 files -> date-partitioned Parquet
-> daily Geo-Tension inputs -> spike days -> event x sector returns.

It reproduces data_collection/bigquery_daily_index.sql rule for rule (same theme
regexes, same "at least one non-US location" test, same tone filter, same
dominant-category tie-break), so the two can be compared row by row
(spark_pipeline/validate.py). BigQuery remains the production path; this is the
version that runs on a Spark cluster (Dataproc) when the raw files, rather than
the BigQuery public tables, are the source.

    python -m spark_pipeline.gkg_spark etl   --raw data/gkg_raw --parquet data/gkg_parquet
    python -m spark_pipeline.gkg_spark daily --parquet data/gkg_parquet --out data/spark_daily.csv
"""
import argparse

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

# GKG 2.1 column positions (0-based) of the fields the pipeline uses
COL = {"record_id": 0, "date": 1, "source": 3, "url": 4, "themes": 7, "locations": 9, "tone": 15}
N_COLS = 27
RAW_SCHEMA = T.StructType([T.StructField(f"c{i}", T.StringType()) for i in range(N_COLS)])

# Same regexes as bigquery_daily_index.sql (RE2 there, Java regex here; identical for these patterns)
CATEGORIES = [
    ("CONFLICT", r"(^|[;_])(MILITARY|ARMEDCONFLICT|WAR|WEAPONS?|MISSILES?|INVASION|AIRSTRIKES?)([;_,]|$)"),
    ("ECONOMIC_PRESSURE", r"(^|[;_])(SANCTIONS?|EMBARGO|TARIFFS?|EXPORT_CONTROLS?)([;_,]|$)"),
    ("POLITICAL_INSTABILITY", r"(^|[;_])(COUP|PROTESTS?|RIOTS?)([;_,]|$)"),
    ("DIPLOMATIC_TENSION", r"(^|[;_])(DIPLOMATIC|DIPLOMACY|EXPULSION)([;_,]|$)"),
    ("DEESCALATION", r"(^|[;_])(CEASEFIRE)([;_,]|$)"),
    ("INTELLIGENCE_CYBER", r"(^|[;_])(ESPIONAGE|CYBERATTACK|CYBER_ATTACK)([;_,]|$)"),
    ("SPECIAL", r"(^|[;_])(NUCLEAR|BLOCKADE|ANNEXATION)([;_,]|$)"),
]


def spark_session(app: str = "gdelt-geo-tension", **conf) -> SparkSession:
    b = (SparkSession.builder.appName(app)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.showConsoleProgress", "false"))
    for k, v in conf.items():
        b = b.config(k, v)
    return b.getOrCreate()


def read_raw(spark: SparkSession, path: "str | list[str]") -> DataFrame:
    """Tab-separated, no header, no quoting (GKG fields contain quotes and commas)."""
    return spark.read.csv(path, sep="\t", schema=RAW_SCHEMA, quote="", escape="", mode="PERMISSIVE")


def category_expr(themes):
    expr = F.lit(None).cast("string")
    for name, rx in reversed(CATEGORIES):           # first matching rule wins, as in the SQL CASE
        expr = F.when(themes.rlike(rx), F.lit(name)).otherwise(expr)
    return expr


def parse(raw: DataFrame) -> DataFrame:
    """Raw GKG rows -> one row per kept article: day, neg tone, category (+ source/url for the news step)."""
    c = lambda name: F.col(f"c{COL[name]}")  # noqa: E731
    locs = F.split(F.coalesce(c("locations"), F.lit("")), ";")
    # country code = 3rd '#'-separated field; keep the article if any location is non-US.
    # F.get (not getItem) returns NULL past the end of the array, like BigQuery's SAFE_OFFSET;
    # getItem raises under ANSI mode, the Spark 4 default.
    international = F.exists(locs, lambda loc: ~F.coalesce(F.get(F.split(loc, "#"), 2), F.lit("")).isin("", "US"))
    neg = F.get(F.split(c("tone"), ","), 2)
    neg = neg.try_cast("double") if hasattr(neg, "try_cast") else neg.cast("double")   # SAFE_CAST
    df = raw.select(
        F.try_to_date(F.substring(c("date"), 1, 8), "yyyyMMdd").alias("day"),
        neg.alias("neg"),
        category_expr(F.coalesce(c("themes"), F.lit(""))).alias("category"),
        international.alias("international"),
        c("source").alias("source"), c("url").alias("url"))
    return (df.where(F.col("category").isNotNull() & F.col("international") & F.col("neg").between(0, 50)
                     & F.col("day").isNotNull())
              .drop("international"))


def etl(spark: SparkSession, raw_path: str, parquet_path: str, files_per_day: int = 1) -> None:
    """Parse once, write Parquet partitioned by day. Later steps read only the columns and
    days they need (partition pruning), instead of re-scanning the heavy raw text."""
    (parse(read_raw(spark, raw_path))
     .repartition(files_per_day * 64, "day")
     .write.mode("overwrite").partitionBy("day").parquet(parquet_path))


def daily(articles: DataFrame) -> DataFrame:
    """One row per day: total_events, avg_negative_tone, dominant_category, geo_tension_raw.

    One pass: a single groupBy(day, category) gives both the per-category counts (for
    the dominant category) and, summed per day, the totals. The first version ran two
    separate aggregations over the articles; on raw text that meant parsing the input
    twice (Spark UI: 3.7 GB read for 1.9 GB of files). See daily_two_pass below.
    """
    per_cat = articles.groupBy("day", "category").agg(F.count(F.lit(1)).alias("n"), F.sum("neg").alias("neg_sum"))
    by_day = Window.partitionBy("day")
    ranked = Window.partitionBy("day").orderBy(F.desc("n"), F.asc("category"))  # ties: alphabetical, as in the SQL
    return (per_cat
            .withColumn("total_events", F.sum("n").over(by_day))
            .withColumn("avg_negative_tone", F.sum("neg_sum").over(by_day) / F.col("total_events"))
            .withColumn("r", F.row_number().over(ranked)).where("r = 1")
            .select("day", "total_events", "avg_negative_tone", F.col("category").alias("dominant_category"))
            .withColumn("geo_tension_raw", F.col("avg_negative_tone") * F.log(F.col("total_events") + 1))
            .orderBy("day"))


def daily_two_pass(articles: DataFrame) -> DataFrame:
    """The first version, kept for the benchmark: two aggregations, joined. Same output."""
    agg = articles.groupBy("day").agg(F.count(F.lit(1)).alias("total_events"),
                                      F.avg("neg").alias("avg_negative_tone"))
    w = Window.partitionBy("day").orderBy(F.desc("n"), F.asc("category"))
    dom = (articles.groupBy("day", "category").agg(F.count(F.lit(1)).alias("n"))
           .withColumn("r", F.row_number().over(w)).where("r = 1")
           .select("day", F.col("category").alias("dominant_category")))
    return (agg.join(dom, "day")
               .withColumn("geo_tension_raw", F.col("avg_negative_tone") * F.log(F.col("total_events") + 1))
               .orderBy("day"))


def spikes(daily_df: DataFrame, z: float = 3.0) -> DataFrame:
    """raw > that year's mean + z * sample std, as in build_history.py."""
    w = Window.partitionBy(F.year("day"))
    return (daily_df.withColumn("raw_mean", F.avg("geo_tension_raw").over(w))
                    .withColumn("raw_std", F.stddev_samp("geo_tension_raw").over(w))
                    .withColumn("z_score", (F.col("geo_tension_raw") - F.col("raw_mean")) / F.col("raw_std"))
                    .withColumn("is_spike", F.col("z_score") > z))


def event_returns(events: DataFrame, prices: DataFrame, sectors: DataFrame, horizon_days: int = 5,
                  optimized: bool = True) -> DataFrame:
    """Mean Day +horizon return per event and sector.

    Base day = first trading day on/after the peak; end = `horizon_days` trading days later.

    optimized=True: the event -> (base day, end day) table has tens of rows, so it is
    collected to the driver once; prices are then filtered to just those dates
    (a pushed-down IN filter, partition pruning if prices are partitioned by date)
    and every remaining join is a broadcast hash join. The large prices table is
    never shuffled.
    optimized=False: the first version -- plain joins (sort-merge once broadcasting
    is disabled) over the full prices table on both sides.

    A middle version (broadcast hints + a broadcast left-semi join to pre-filter
    prices, all lazy) cut shuffle 400x but ran *slower*: the small event table was
    re-derived from the prices table in several branches of one plan, each time
    with a distinct + single-partition window. Collecting it once removed that.
    """
    b = F.broadcast if optimized else (lambda d: d)
    days = prices.select("date").distinct()
    ranked = days.withColumn("k", F.row_number().over(Window.orderBy("date")))
    ev = (b(events).crossJoin(ranked).where(F.col("date") >= F.col("peak_day"))
          .groupBy("peak_day").agg(F.min("k").alias("k0")))
    ev = (ev.join(b(ranked.withColumnRenamed("date", "d0").withColumnRenamed("k", "k0")), "k0")
            .join(b(ranked.withColumnRenamed("date", "d1").withColumnRenamed("k", "k1")),
                  F.col("k1") == F.col("k0") + horizon_days)
            .select("peak_day", "d0", "d1"))
    px = prices
    if optimized:
        local = ev.toPandas()                           # tens of rows
        ev = prices.sparkSession.createDataFrame(local, "peak_day date, d0 date, d1 date")
        needed = sorted(set(local["d0"]) | set(local["d1"]))
        px = prices.where(F.col("date").isin(needed))
    p0 = px.select("ticker", F.col("date").alias("d0"), F.col("close").alias("c0"))
    p1 = px.select("ticker", F.col("date").alias("d1"), F.col("close").alias("c1"))
    r = (p0.join(b(ev), "d0")
           .join(b(p1) if optimized else p1, ["ticker", "d1"])
           .withColumn("ret", F.col("c1") / F.col("c0") - 1)
           .join(b(sectors), "ticker"))
    return (r.groupBy("peak_day", "sector").agg(F.avg("ret").alias("mean_return"),
                                               F.count(F.lit(1)).alias("tickers"))
             .orderBy("peak_day", "sector"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("step", choices=["etl", "daily"])
    ap.add_argument("--raw", default="data/gkg_raw")
    ap.add_argument("--parquet", default="data/gkg_parquet")
    ap.add_argument("--out", default="data/spark_daily.csv")
    a = ap.parse_args()
    spark = spark_session()
    if a.step == "etl":
        etl(spark, a.raw, a.parquet)
    else:
        d = spikes(daily(spark.read.parquet(a.parquet))).toPandas()
        d.to_csv(a.out, index=False)
        print(f"{len(d)} days, {int(d['is_spike'].sum())} spike days -> {a.out}")


if __name__ == "__main__":
    main()
