# Spark GDELT stage on real GKG files

Days 2026-11-01 to 2026-11-07: 1344/1344 fifteen-minute GKG files (english 672/672, 9.2 GB, translation 672/672, 17.1 GB), 26.3 GB of raw text in all. Spark 4.3.0, macOS-27.2.1-arm64-arm-64bit.

## Correctness

- **Spark vs BigQuery (same SQL logic, gkg_partitioned):** 7 days, 418,541 articles (reference); count mismatches 7, dominant-category mismatches 0, max tone difference 0.029.
- **Spark vs DuckDB (same SQL, same downloaded files):** 7 days, 463,874 articles (reference); count mismatches 0, dominant-category mismatches 0, max tone difference 1.1e-13.
- **Spark vs BigQuery, without the 87 translated files missing from gkg_partitioned** (see bq_gap.md): 7 days, 418,541 articles; count mismatches 0, dominant-category mismatches 0, max tone difference 1.1e-14.

All downloaded files vs BigQuery:

| day | Spark articles | BigQuery articles | diff | tone Spark | tone BigQuery |
|---|---|---|---|---|---|
| 2026-11-01 | 44,129 | 39,979 | +10.38% | 5.3136 | 5.2908 |
| 2026-11-02 | 68,856 | 62,137 | +10.81% | 4.9433 | 4.9259 |
| 2026-11-03 | 74,449 | 66,793 | +11.46% | 4.7958 | 4.7828 |
| 2026-11-04 | 78,193 | 71,428 | +9.47% | 4.6494 | 4.6297 |
| 2026-11-05 | 79,841 | 71,369 | +11.87% | 4.8371 | 4.8085 |
| 2026-11-06 | 69,685 | 62,934 | +10.73% | 4.8822 | 4.8676 |
| 2026-11-07 | 48,721 | 43,901 | +10.98% | 5.0897 | 5.0852 |

BigQuery job `ce0be723-1280-482a-8d48-6646b4589da5`: dry run 1.7 GB, processed 1.7 GB, 3.1 s.

## Partition pruning

| query | wall time | data scanned | files opened |
|---|---|---|---|
| full_period_raw_text | 53.6 s | 26.3 GB | 1344 |
| full_period_parquet | 0.9 s | 2.1 MB | 7 |
| recent_days_raw_text | 24.5 s | 26.3 GB | 1344 |
| recent_days_parquet | 0.5 s | 551.1 KB | 2 |

One-time ETL raw text -> Parquet: 53.8 s, Parquet size 33.0 MB. Raw-text bytes are Spark UI input bytes; Parquet bytes are the compressed size of the column chunks read (the UI metric under-reports the vectorized Parquet reader).
Raw text and Parquet paths give identical daily results: True.
