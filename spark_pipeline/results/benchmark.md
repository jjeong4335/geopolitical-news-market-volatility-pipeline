# Spark GDELT benchmark

Data: 1411948 GKG rows over 60 days, 1.9 GB of raw text; 1,303,000 price rows; 3 spike events.
Environment: Spark 4.3.0, local[2], driver 5g, Linux-6.18.44-fc-v1607-x86_64-with-glibc2.39.

Data scanned: Spark UI input bytes for raw text; for Parquet, the compressed size of the column chunks the query reads (from the files' metadata), because the UI metric under-reports the vectorized Parquet reader.

| run | wall time | data scanned | shuffle write | shuffle read | tasks |
|---|---|---|---|---|---|
| etl_raw_to_parquet | 17.6 s | 1.9 GB | 24.9 MB | 24.9 MB | 81 |
| full_period_raw_text_two_pass | 15.8 s | 3.7 GB | 52.1 KB | 56.7 KB | 39 |
| full_period_raw_text | 8.4 s | 1.9 GB | 65.6 KB | 85.5 KB | 21 |
| full_period_parquet | 1.5 s | 7.0 MB | 58.3 KB | 78.2 KB | 67 |
| last_7_days_raw_text | 5.2 s | 1.9 GB | 7.8 KB | 10.3 KB | 21 |
| last_7_days_parquet | 0.8 s | 984.1 KB | 7.7 KB | 10.1 KB | 67 |
| event_returns_sort_merge_join | 16.0 s | 35.4 MB | 40.9 MB | 41.1 MB | 1829 |
| event_returns_broadcast_join | 7.2 s | 35.4 MB | 103.9 KB | 140.2 KB | 632 |
| daily_parquet_200_partitions_aqe_off | 3.9 s | 7.0 MB | 78.7 KB | 119.0 KB | 723 |
| daily_parquet_200_partitions_aqe_on | 0.8 s | 7.0 MB | 58.3 KB | 78.2 KB | 67 |

Speed-ups (same results, asserted in the benchmark):

- Raw text, one aggregation pass vs two: 1.9x faster, input 3.7 GB -> 1.9 GB
- Full period, Parquet vs raw text: 5.6x faster, 267x less data scanned
- Last 7 days, Parquet vs raw text: 6.2x faster, 1903x less data scanned (partition pruning)
- Event returns, broadcast + date pre-filter vs sort-merge joins: 2.2x faster, shuffle write 40.9 MB -> 103.9 KB
- 200 shuffle partitions, AQE on vs off: 4.6x faster, tasks 723 -> 67
