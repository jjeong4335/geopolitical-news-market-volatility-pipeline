"""Check the Spark output against the BigQuery logic, row by row.

    python -m spark_pipeline.validate --raw data/gkg_raw --parquet data/gkg_parquet
    python -m spark_pipeline.validate --parquet data/gkg_parquet --bigquery-csv ~/dashboard_data_rebuilt/gdelt_daily.csv

Reference 1 (always): the BigQuery daily-index query re-expressed in DuckDB over the
same raw files (spark_pipeline/reference.py), with its theme rules read from the .sql file.
Reference 2 (optional): a CSV exported from BigQuery itself, for days both cover.
Then the spike days: Spark's spikes() against data_collection.build_history.build_index,
the pandas function the production pipeline uses, fed the reference daily table.

Checks: identical set of days, identical article counts, mean negative tone within 1e-9,
identical dominant category, identical spike days. Exit status 1 on any mismatch.
"""
import argparse
import json
import sys

import pandas as pd

from data_collection.build_history import build_index
from spark_pipeline import gkg_spark as G
from spark_pipeline import reference

TOL = 1e-9


def compare(spark_daily: pd.DataFrame, ref: pd.DataFrame, label: str) -> dict:
    s = spark_daily.rename(columns={"day": "date"}).copy()
    r = ref.copy()
    for d in (s, r):
        d["date"] = pd.to_datetime(d["date"]).dt.date
    m = s.merge(r, on="date", how="outer", suffixes=("_spark", "_ref"), indicator=True)
    both = m[m["_merge"] == "both"]
    out = {
        "reference": label,
        "days_spark": int(len(s)), "days_reference": int(len(r)), "days_compared": int(len(both)),
        "days_only_in_spark": int((m["_merge"] == "left_only").sum()),
        "days_only_in_reference": int((m["_merge"] == "right_only").sum()),
        "count_mismatches": int((both["total_events_spark"] != both["total_events_ref"]).sum()),
        "max_tone_abs_diff": float((both["avg_negative_tone_spark"] - both["avg_negative_tone_ref"]).abs().max()),
        "category_mismatches": int((both["dominant_category_spark"] != both["dominant_category_ref"]).sum()),
        "articles_compared": int(both["total_events_ref"].sum()),
    }
    out["ok"] = (out["count_mismatches"] == 0 and out["category_mismatches"] == 0 and out["max_tone_abs_diff"] < TOL
                 and (label != "duckdb" or out["days_only_in_spark"] == out["days_only_in_reference"] == 0))
    return out


def compare_spikes(spark_spikes: pd.DataFrame, ref: pd.DataFrame) -> dict:
    s = set(pd.to_datetime(spark_spikes.loc[spark_spikes["is_spike"], "day"]).dt.date)
    p = build_index(ref)
    r = set(p.loc[p["is_spike"], "date"].dt.date)
    return {"spike_days_spark": len(s), "spike_days_pandas": len(r), "ok": s == r,
            "only_spark": sorted(map(str, s - r)), "only_pandas": sorted(map(str, r - s))}


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", default="data/gkg_raw")
    ap.add_argument("--parquet", default="data/gkg_parquet")
    ap.add_argument("--bigquery-csv", default=None)
    a = ap.parse_args(argv)
    spark = G.spark_session("gdelt-validate")
    spark.sparkContext.setLogLevel("ERROR")
    sd = G.spikes(G.daily(spark.read.parquet(a.parquet).select("day", "neg", "category"))).toPandas()
    report = {}
    ref = reference.run(f"{a.raw}/*.csv")
    report["vs_duckdb_bigquery_logic"] = compare(sd, ref, "duckdb")
    report["spikes_vs_build_history"] = compare_spikes(sd, ref)
    if a.bigquery_csv:
        report["vs_bigquery_export"] = compare(sd, pd.read_csv(a.bigquery_csv), "bigquery")
    print(json.dumps(report, indent=2))
    spark.stop()
    if not all(v["ok"] for v in report.values()):
        sys.exit(1)
    return report


if __name__ == "__main__":
    main()
