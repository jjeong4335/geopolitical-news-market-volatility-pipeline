"""Where do the raw GKG files and BigQuery's gkg_partitioned disagree? Counts every record,
before any filter, per 15-minute file and per stream (English / translated), on both sides.

    python -m spark_pipeline.diagnose_bq_gap --start 2026-11-01 --days 7 --project triple-baton-448818-h7

Raw side: one row per line of each downloaded file, keyed by the file's timestamp; record IDs
(GKGRECORDID, column 0) are also checked for duplicates within and across files.
BigQuery side: GKGRECORDID is "<file timestamp>-<n>" for English and "<file timestamp>-T<n>"
for translated records, so the same key can be rebuilt there (reads one column only).
Writes spark_pipeline/results/bq_gap.json and bq_gap.md.
"""
import argparse
import json
from collections import Counter
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

RESULTS = Path(__file__).parent / "results"


def raw_counts(raw: Path) -> tuple[pd.DataFrame, dict]:
    rows, ids, dup_within = [], Counter(), 0
    for f in sorted(raw.glob("*.gkg.csv")):
        stamp, feed = f.name[:14], ("translation" if ".translation." in f.name else "english")
        n, seen = 0, set()
        with open(f, "rb") as fh:
            for line in fh:
                rid = line.split(b"\t", 1)[0]
                n += 1
                if rid in seen:
                    dup_within += 1
                seen.add(rid)
                ids[rid] += 1
        rows.append({"stamp": stamp, "feed": feed, "raw_rows": n, "raw_distinct_ids": len(seen)})
    dup_across = sum(c - 1 for c in ids.values() if c > 1)
    return pd.DataFrame(rows), {"duplicate_ids_within_files": dup_within, "duplicate_ids_overall": dup_across,
                                "distinct_ids": len(ids)}


def bq_counts(project: str, start: date, end: date, max_gb: float) -> tuple[pd.DataFrame, dict]:
    from google.cloud import bigquery

    sql = f"""
    SELECT SUBSTR(GKGRECORDID, 1, 14) AS stamp,
           IF(STRPOS(GKGRECORDID, '-T') > 0, 'translation', 'english') AS feed,
           COUNT(*) AS bq_rows, COUNT(DISTINCT GKGRECORDID) AS bq_distinct_ids
    FROM `gdelt-bq.gdeltv2.gkg_partitioned`
    WHERE _PARTITIONTIME BETWEEN TIMESTAMP('{start - timedelta(days=1)}') AND TIMESTAMP('{end + timedelta(days=1)}')
      AND SUBSTR(GKGRECORDID, 1, 8) BETWEEN '{start:%Y%m%d}' AND '{end:%Y%m%d}'
    GROUP BY stamp, feed"""
    client = bigquery.Client(project=project)
    dry = client.query(sql, job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False))
    gb = dry.total_bytes_processed / 1e9
    print(f"BigQuery dry run: {gb:.2f} GB", flush=True)
    if gb > max_gb:
        raise SystemExit(f"refusing: {gb:.1f} GB > --max-gb {max_gb}")
    job = client.query(sql, job_config=bigquery.QueryJobConfig(use_query_cache=False,
                                                               maximum_bytes_billed=int(max_gb * 1e9)))
    return job.result().to_dataframe(), {"job_id": job.job_id, "bytes_processed": job.total_bytes_processed}


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True)
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument("--project", required=True)
    ap.add_argument("--work", default=str(Path.home() / "gdelt_real"))
    ap.add_argument("--max-gb", type=float, default=20.0)
    a = ap.parse_args(argv)
    start = date.fromisoformat(a.start)
    end = start + timedelta(days=a.days - 1)
    raw = Path(a.work).expanduser() / "raw"
    print("counting raw records ...", flush=True)
    r, rinfo = raw_counts(raw)
    print("querying BigQuery ...", flush=True)
    b, binfo = bq_counts(a.project, start, end, a.max_gb)
    m = r.merge(b, on=["stamp", "feed"], how="outer").fillna(0)
    m["day"] = m["stamp"].str[:8]
    m["diff"] = m["raw_rows"] - m["bq_rows"]
    by_day = m.groupby(["day", "feed"])[["raw_rows", "bq_rows", "diff"]].sum().reset_index()
    by_day["diff_pct"] = by_day["diff"] / by_day["bq_rows"].where(by_day["bq_rows"] > 0)
    files = {
        "files_compared": int(len(m)),
        "files_identical_counts": int((m["diff"] == 0).sum()),
        "files_missing_in_bigquery": m.loc[(m["bq_rows"] == 0) & (m["raw_rows"] > 0), ["stamp", "feed", "raw_rows"]]
                                     .to_dict("records"),
        "files_missing_in_raw": m.loc[(m["raw_rows"] == 0) & (m["bq_rows"] > 0), ["stamp", "feed", "bq_rows"]]
                                .to_dict("records"),
        "files_partial_in_bigquery": int(((m["bq_rows"] > 0) & (m["diff"] > 0)).sum()),
        "files_more_in_bigquery": int(((m["raw_rows"] > 0) & (m["diff"] < 0)).sum()),
    }
    out = {"range": [str(start), str(end)], "raw": rinfo, "bigquery": binfo, "files": files,
           "by_day": by_day.to_dict("records"),
           "largest_file_gaps": m.sort_values("diff", ascending=False).head(15)[
               ["stamp", "feed", "raw_rows", "bq_rows", "diff"]].to_dict("records")}
    RESULTS.mkdir(exist_ok=True)
    (RESULTS / "bq_gap.json").write_text(json.dumps(out, indent=2, default=str))
    L = ["# Raw GKG files vs BigQuery gkg_partitioned: record counts before any filter", "",
         f"{start} to {end}. Raw: {rinfo['distinct_ids']:,} distinct record IDs, "
         f"{rinfo['duplicate_ids_overall']:,} duplicate IDs. BigQuery job `{binfo['job_id']}`.", "",
         f"Files compared {files['files_compared']}: identical counts {files['files_identical_counts']}, "
         f"missing in BigQuery {len(files['files_missing_in_bigquery'])}, partially loaded in BigQuery "
         f"{files['files_partial_in_bigquery']}, more rows in BigQuery {files['files_more_in_bigquery']}, "
         f"missing locally {len(files['files_missing_in_raw'])}.", "",
         "| day | stream | raw rows | BigQuery rows | diff |", "|---|---|---|---|---|"]
    for x in out["by_day"]:
        L.append(f"| {x['day']} | {x['feed']} | {int(x['raw_rows']):,} | {int(x['bq_rows']):,} | "
                 f"{int(x['diff']):+,} ({x['diff_pct']:+.1%}) |")
    L += ["", "Largest per-file gaps:", "", "| file | stream | raw | BigQuery |", "|---|---|---|---|"]
    for x in out["largest_file_gaps"]:
        L.append(f"| {x['stamp']} | {x['feed']} | {int(x['raw_rows']):,} | {int(x['bq_rows']):,} |")
    (RESULTS / "bq_gap.md").write_text("\n".join(L) + "\n")
    print("\n".join(L))


if __name__ == "__main__":
    main()
