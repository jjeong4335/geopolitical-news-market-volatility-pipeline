"""The Spark GDELT stage on real GKG 2.1 files, checked against BigQuery for the same days.

    python -m spark_pipeline.real_run --start 2026-11-01 --days 7 --project triple-baton-448818-h7

Steps (everything under --work, default ~/gdelt_real):
  1. download  the public 15-minute GKG files for [start, start + days) from data.gdeltproject.org
               (skips files already present; missing files are listed, not fatal)
  2. bigquery  run data_collection/bigquery_daily_index.sql restricted to the same days on
               gdelt-bq.gdeltv2.gkg_partitioned (dry run first; refuses above --max-gb)
  3. spark     raw text -> day-partitioned Parquet -> daily index
  4. compare   Spark vs the BigQuery result, and Spark vs the same SQL in DuckDB over the same files
  5. measure   full period and the last --recent-days days, raw text vs Parquet: wall time,
               bytes scanned, files opened (partition pruning)
Results: spark_pipeline/results/real_run.json and real_run.md
"""
import argparse
import json
import platform
import time
import urllib.error
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

from spark_pipeline import gkg_spark as G
from spark_pipeline import reference
from spark_pipeline.validate import compare

RESULTS = Path(__file__).parent / "results"
SQL = Path(__file__).resolve().parents[1] / "data_collection" / "bigquery_daily_index.sql"
BASE = "http://data.gdeltproject.org/gdeltv2"


# ---------------------------------------------------------------- 1. download
def stamps(start: date, days: int):
    t = datetime(start.year, start.month, start.day)
    for k in range(days * 96):
        yield (t + timedelta(minutes=15 * k)).strftime("%Y%m%d%H%M%S")


FEEDS = {"english": "gkg.csv", "translation": "translation.gkg.csv"}


def fetch_one(stamp: str, raw: Path, base: str, suffix: str = "gkg.csv") -> tuple[str, str]:
    out = raw / f"{stamp}.{suffix}"
    if out.exists() and out.stat().st_size > 0:
        return stamp, "exists"
    url = f"{base}/{stamp}.{suffix}.zip"
    for attempt in range(3):
        try:
            with urllib.request.urlopen(url, timeout=120) as r:
                data = r.read()
            tmp = raw / f"{stamp}.{suffix}.zip"
            tmp.write_bytes(data)
            with zipfile.ZipFile(tmp) as z:
                name = z.namelist()[0]
                with z.open(name) as src, open(str(out) + ".part", "wb") as dst:
                    dst.write(src.read())
            Path(str(out) + ".part").rename(out)
            tmp.unlink()
            return stamp, "ok"
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return stamp, "missing"
            err = str(e)
        except Exception as e:                         # noqa: BLE001 - retried, then reported
            err = str(e)
        time.sleep(2 * (attempt + 1))
    return stamp, f"failed: {err}"


def download(start: date, days: int, raw: Path, base: str = BASE, workers: int = 8,
             feeds=("english", "translation")) -> dict:
    """GDELT 2.0 publishes two GKG streams every 15 minutes: English-language sources and
    machine-translated non-English sources (65 languages). The BigQuery table holds both."""
    raw.mkdir(parents=True, exist_ok=True)
    out = {"feeds": {}}
    for feed in feeds:
        suffix = FEEDS[feed]
        with ThreadPoolExecutor(workers) as ex:
            res = list(ex.map(lambda s: fetch_one(s, raw, base, suffix), stamps(start, days)))
        status = pd.Series(dict(res))
        bad = status[~status.isin(["ok", "exists"])]
        files = [f for f in raw.glob(f"*.{suffix}") if feed == "translation" or ".translation." not in f.name]
        out["feeds"][feed] = {"files_expected": int(len(status)),
                              "files_present": int(status.isin(["ok", "exists"]).sum()),
                              "missing_or_failed": bad.to_dict(), "raw_bytes": sum(f.stat().st_size for f in files)}
    out["files_expected"] = sum(v["files_expected"] for v in out["feeds"].values())
    out["files_present"] = sum(v["files_present"] for v in out["feeds"].values())
    out["raw_bytes"] = sum(v["raw_bytes"] for v in out["feeds"].values())
    out["missing_or_failed"] = {f"{k}:{s}": v for k, f in out["feeds"].items() for s, v in f["missing_or_failed"].items()}
    return out


# ---------------------------------------------------------------- 2. bigquery
def bigquery_sql(start: date, end: date) -> str:
    """The production query, restricted to [start, end]. Partitions one day either side are
    scanned so an article stored in a neighbouring partition is still counted by its DATE."""
    q = SQL.read_text()
    a = "WHERE _PARTITIONTIME >= TIMESTAMP('2016-01-01')"
    b = "WHERE d.day >= DATE '2016-01-01'"
    assert a in q and b in q, "bigquery_daily_index.sql changed: update real_run.bigquery_sql"
    q = q.replace(a, f"WHERE _PARTITIONTIME BETWEEN TIMESTAMP('{start - timedelta(days=1)}') "
                     f"AND TIMESTAMP('{end + timedelta(days=1)}')")
    return q.replace(b, f"WHERE d.day BETWEEN DATE '{start}' AND DATE '{end}'")


def run_bigquery(project: str, start: date, end: date, max_gb: float) -> tuple[pd.DataFrame, dict]:
    from google.cloud import bigquery

    client = bigquery.Client(project=project)
    sql = bigquery_sql(start, end)
    dry = client.query(sql, job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False))
    dry_bytes = dry.total_bytes_processed
    gb = dry.total_bytes_processed / 1e9
    print(f"BigQuery dry run: {gb:.1f} GB will be processed", flush=True)
    if gb > max_gb:
        raise SystemExit(f"refusing: {gb:.1f} GB > --max-gb {max_gb}")
    t = time.perf_counter()
    job = client.query(sql, job_config=bigquery.QueryJobConfig(maximum_bytes_billed=int(max_gb * 1e9),
                                                               use_query_cache=False))
    df = job.result().to_dataframe()
    df["date"] = pd.to_datetime(df["date"]).dt.date
    return df, {"project": project, "job_id": job.job_id, "dry_run_bytes": dry_bytes,
                "bytes_processed": job.total_bytes_processed,
                "bytes_billed": job.total_bytes_billed, "seconds": round(time.perf_counter() - t, 1),
                "partitions": [str(start - timedelta(days=1)), str(end + timedelta(days=1))]}


# ---------------------------------------------------------------- 3-5. spark
def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True, help="first day, YYYY-MM-DD")
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument("--recent-days", type=int, default=2)
    ap.add_argument("--project", help="GCP project for the BigQuery comparison (skipped if omitted)")
    ap.add_argument("--max-gb", type=float, default=60.0)
    ap.add_argument("--work", default=str(Path.home() / "gdelt_real"))
    ap.add_argument("--driver-memory", default="4g")
    ap.add_argument("--base-url", default=BASE)
    ap.add_argument("--feeds", default="english,translation",
                    help="GKG streams to download: english, translation or both (BigQuery holds both)")
    ap.add_argument("--exclude-missing-in-bq", action="store_true",
                    help="also compare after dropping the files results/bq_gap.json found missing in BigQuery")
    ap.add_argument("--resume", action="store_true",
                    help="reuse the BigQuery result and Spark measurements saved by an earlier run")
    a = ap.parse_args(argv)
    start = date.fromisoformat(a.start)
    end = start + timedelta(days=a.days - 1)
    recent = end - timedelta(days=a.recent_days - 1)
    work = Path(a.work).expanduser()
    raw, pq = work / "raw", work / "parquet"
    out = {"range": [str(start), str(end)], "recent_window": [str(recent), str(end)],
           "started": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "env": {"python": platform.python_version(), "machine": platform.platform()}}

    print("1. downloading GKG files", flush=True)
    t = time.perf_counter()
    out["download"] = {**download(start, a.days, raw, a.base_url, feeds=a.feeds.split(",")),
                       "seconds": round(time.perf_counter() - t, 1)}
    print(json.dumps({k: v for k, v in out["download"].items() if k != "missing_or_failed"}), flush=True)

    ckpt = work / "checkpoint.json"
    resumed = a.resume and ckpt.exists()
    bq = None
    if resumed:
        saved = json.loads(ckpt.read_text())
        out.update({k: saved[k] for k in ("bigquery", "etl", "runs", "plans", "raw_vs_parquet_identical", "env")
                    if k in saved})
        if (work / "bigquery_daily.csv").exists() and "bigquery" in saved:
            bq = pd.read_csv(work / "bigquery_daily.csv")
            bq["date"] = pd.to_datetime(bq["date"]).dt.date
        print("resuming: BigQuery result and Spark measurements loaded from the previous run", flush=True)
    elif a.project:
        print("2. BigQuery", flush=True)
        bq, out["bigquery"] = run_bigquery(a.project, start, end, a.max_gb)
        bq.to_csv(work / "bigquery_daily.csv", index=False)

    if not resumed:
        print("3. Spark", flush=True)
        from spark_pipeline.benchmark import parquet_column_bytes, timed

        spark = G.spark_session("gdelt-real", **{"spark.driver.memory": a.driver_memory,
                                                 "spark.sql.adaptive.enabled": "true"})
        spark.sparkContext.setLogLevel("ERROR")
        out["env"]["spark"] = spark.version
        in_range = lambda df: df.where((df["day"] >= str(start)) & (df["day"] <= str(end)))  # noqa: E731
        import shutil
        if pq.exists():
            shutil.rmtree(pq)
        _, m = timed(spark, "etl", lambda: G.etl(spark, str(raw), str(pq)))
        m["parquet_bytes"] = sum(f.stat().st_size for f in pq.rglob("*.parquet"))
        out["etl"] = m

        runs, res = {}, {}
        from pyspark.sql import functions as F

        def raw_daily(lo):
            return G.daily(in_range(G.parse(G.read_raw(spark, str(raw)))).where(F.col("day") >= str(lo)))

        def pq_daily(lo):
            return G.daily(in_range(spark.read.parquet(str(pq))).where(F.col("day") >= str(lo))
                           .select("day", "neg", "category"))

        for name, fn in [("full_period_raw_text", lambda: raw_daily(start).toPandas()),
                         ("full_period_parquet", lambda: pq_daily(start).toPandas()),
                         ("recent_days_raw_text", lambda: raw_daily(recent).toPandas()),
                         ("recent_days_parquet", lambda: pq_daily(recent).toPandas())]:
            print(f"   {name}", flush=True)
            res[name], runs[name] = timed(spark, name, fn)
        for name, lo in (("full_period_parquet", start), ("recent_days_parquet", recent)):
            runs[name]["spark_ui_input_bytes"] = runs[name]["input_bytes"]
            runs[name]["input_bytes"] = parquet_column_bytes(pq, ["neg", "category"], lo)
            runs[name]["files_opened"] = sum(1 for f in pq.rglob("*.parquet")
                                             if date.fromisoformat(f.parent.name.split("=", 1)[1]) >= lo
                                             and date.fromisoformat(f.parent.name.split("=", 1)[1]) <= end)
        for name in ("full_period_raw_text", "recent_days_raw_text"):
            runs[name]["files_opened"] = len(list(raw.glob("*.gkg.csv")))
        out["runs"] = runs
        out["plans"] = {"recent_days_parquet": pq_daily(recent)._jdf.queryExecution().executedPlan().toString()[:3000]}
        spark.stop()
        sd = res["full_period_parquet"]
        out["raw_vs_parquet_identical"] = bool(
            sd[["day", "total_events", "dominant_category"]].reset_index(drop=True).equals(
                res["full_period_raw_text"][["day", "total_events", "dominant_category"]].reset_index(drop=True)))
        sd.to_csv(work / "spark_daily.csv", index=False)
        ckpt.write_text(json.dumps({k: out[k] for k in ("bigquery", "etl", "runs", "plans", "env",
                                                        "raw_vs_parquet_identical") if k in out}, default=str))

    print("4. comparing", flush=True)
    spark_daily = pd.read_csv(work / "spark_daily.csv")
    reference.slim_copies(raw, work / "slim")        # 4 needed columns, invalid UTF-8 bytes replaced
    ref = reference.run(f"{work / 'slim'}/*.gkg.csv", slim=True)
    ref = ref[(pd.to_datetime(ref["date"]).dt.date >= start) & (pd.to_datetime(ref["date"]).dt.date <= end)]
    out["vs_duckdb_same_files"] = compare(spark_daily, ref, "duckdb")
    if bq is not None:
        out["vs_bigquery"] = compare(spark_daily, bq, "bigquery")
        m = spark_daily.rename(columns={"day": "date"}).assign(date=lambda d: pd.to_datetime(d["date"]).dt.date) \
            .merge(bq, on="date", suffixes=("_spark", "_bq"))
        m["count_diff_pct"] = m["total_events_spark"] / m["total_events_bq"] - 1
        out["vs_bigquery_by_day"] = m[["date", "total_events_spark", "total_events_bq", "count_diff_pct",
                                       "avg_negative_tone_spark", "avg_negative_tone_bq",
                                       "dominant_category_spark", "dominant_category_bq"]].to_dict("records")
    if a.exclude_missing_in_bq and bq is not None:
        gap = json.loads((RESULTS / "bq_gap.json").read_text())
        names = {f"{x['stamp']}.{FEEDS[x['feed']]}" for x in gap["files"]["files_missing_in_bigquery"]}
        kept = sorted(str(f) for f in raw.glob("*.gkg.csv") if f.name not in names)
        print(f"5. Spark again without the {len(names)} files missing in BigQuery ({len(kept)} files)", flush=True)
        spark = G.spark_session("gdelt-real-matched", **{"spark.driver.memory": a.driver_memory})
        spark.sparkContext.setLogLevel("ERROR")
        arts = G.parse(G.read_raw(spark, kept))
        sub = G.daily(arts.where((arts["day"] >= str(start)) & (arts["day"] <= str(end)))).toPandas()
        spark.stop()
        out["excluded_files"] = sorted(names)
        out["vs_bigquery_matching_files"] = compare(sub, bq, "bigquery")
        mm = sub.rename(columns={"day": "date"}).assign(date=lambda d: pd.to_datetime(d["date"]).dt.date) \
            .merge(bq, on="date", suffixes=("_spark", "_bq"))
        out["vs_bigquery_matching_files_by_day"] = mm[["date", "total_events_spark", "total_events_bq",
                                                       "avg_negative_tone_spark", "avg_negative_tone_bq",
                                                       "dominant_category_spark", "dominant_category_bq"]] \
            .to_dict("records")
    out["finished"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    RESULTS.mkdir(exist_ok=True)
    (RESULTS / "real_run.json").write_text(json.dumps(out, indent=2, default=str))
    (RESULTS / "real_run.md").write_text(markdown(out))
    print(markdown(out))


def _b(n):
    for unit, size in (("GB", 1e9), ("MB", 1e6), ("KB", 1e3)):
        if n >= size:
            return f"{n / size:,.1f} {unit}"
    return f"{n:,} B"


def markdown(o: dict) -> str:
    d, r = o["download"], o["runs"]
    L = ["# Spark GDELT stage on real GKG files", "",
         f"Days {o['range'][0]} to {o['range'][1]}: {d['files_present']}/{d['files_expected']} fifteen-minute GKG files "
         "(" + ", ".join(f"{k} {v['files_present']}/{v['files_expected']}, {_b(v['raw_bytes'])}"
                         for k, v in d.get("feeds", {}).items()) + f"), {_b(d['raw_bytes'])} of raw text in all. "
         f"Spark {o['env'].get('spark')}, {o['env']['machine']}.", "",
         "## Correctness", ""]
    for key, label in (("vs_bigquery", "Spark vs BigQuery (same SQL logic, gkg_partitioned)"),
                       ("vs_duckdb_same_files", "Spark vs DuckDB (same SQL, same downloaded files)")):
        if key in o:
            c = o[key]
            L.append(f"- **{label}:** {c['days_compared']} days, {c['articles_compared']:,} articles (reference); "
                     f"count mismatches {c['count_mismatches']}, dominant-category mismatches {c['category_mismatches']}, "
                     f"max tone difference {c['max_tone_abs_diff']:.2g}.")
    if "vs_bigquery_matching_files" in o:
        c = o["vs_bigquery_matching_files"]
        L.append(f"- **Spark vs BigQuery, without the {len(o['excluded_files'])} translated files missing from "
                 f"gkg_partitioned** (see bq_gap.md): {c['days_compared']} days, {c['articles_compared']:,} articles; "
                 f"count mismatches {c['count_mismatches']}, dominant-category mismatches {c['category_mismatches']}, "
                 f"max tone difference {c['max_tone_abs_diff']:.2g}.")
    if "vs_bigquery_by_day" in o:
        L += ["", "All downloaded files vs BigQuery:", "",
              "| day | Spark articles | BigQuery articles | diff | tone Spark | tone BigQuery |", "|---|---|---|---|---|---|"]
        for x in o["vs_bigquery_by_day"]:
            L.append(f"| {x['date']} | {x['total_events_spark']:,} | {x['total_events_bq']:,} | {x['count_diff_pct']:+.2%} "
                     f"| {x['avg_negative_tone_spark']:.4f} | {x['avg_negative_tone_bq']:.4f} |")
        b = o["bigquery"]
        L.append(f"\nBigQuery job `{b['job_id']}`: dry run {_b(b.get('dry_run_bytes', 0))}, processed {_b(b['bytes_processed'] or 0)}, {b['seconds']} s.")
    if d["missing_or_failed"]:
        L.append(f"\nFiles not available from the GDELT server: {', '.join(sorted(d['missing_or_failed']))}.")
    L += ["", "## Partition pruning", "",
          "| query | wall time | data scanned | files opened |", "|---|---|---|---|"]
    for name, m in r.items():
        L.append(f"| {name} | {m['seconds']:.1f} s | {_b(m['input_bytes'])} | {m['files_opened']} |")
    L += ["", f"One-time ETL raw text -> Parquet: {o['etl']['seconds']:.1f} s, Parquet size {_b(o['etl']['parquet_bytes'])}. "
          "Raw-text bytes are Spark UI input bytes; Parquet bytes are the compressed size of the column chunks read "
          "(the UI metric under-reports the vectorized Parquet reader).",
          f"Raw text and Parquet paths give identical daily results: {o['raw_vs_parquet_identical']}."]
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    main()
