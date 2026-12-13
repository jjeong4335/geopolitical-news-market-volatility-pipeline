# Raw GKG files vs BigQuery gkg_partitioned: record counts before any filter

2026-11-01 to 2026-11-07. Raw: 2,002,655 distinct record IDs, 56,467 duplicate IDs. BigQuery job `e50899fc-02d7-4b91-9604-c0a6ffd0a2ab`.

Files compared 1344: identical counts 1257, missing in BigQuery 87, partially loaded in BigQuery 0, more rows in BigQuery 0, missing locally 0.

| day | stream | raw rows | BigQuery rows | diff |
|---|---|---|---|---|
| 20261101 | english | 54,361 | 54,361 | +0 (+0.0%) |
| 20261101 | translation | 134,087 | 115,790 | +18,297 (+15.8%) |
| 20261102 | english | 102,905 | 102,905 | +0 (+0.0%) |
| 20261102 | translation | 203,900 | 174,550 | +29,350 (+16.8%) |
| 20261103 | english | 113,571 | 113,571 | +0 (+0.0%) |
| 20261103 | translation | 222,731 | 188,730 | +34,001 (+18.0%) |
| 20261104 | english | 125,779 | 125,779 | +0 (+0.0%) |
| 20261104 | translation | 224,915 | 194,877 | +30,038 (+15.4%) |
| 20261105 | english | 116,472 | 116,472 | +0 (+0.0%) |
| 20261105 | translation | 224,830 | 188,849 | +35,981 (+19.1%) |
| 20261106 | english | 112,318 | 112,318 | +0 (+0.0%) |
| 20261106 | translation | 213,980 | 183,603 | +30,377 (+16.5%) |
| 20261107 | english | 64,211 | 64,211 | +0 (+0.0%) |
| 20261107 | translation | 145,062 | 124,759 | +20,303 (+16.3%) |

Largest per-file gaps:

| file | stream | raw | BigQuery |
|---|---|---|---|
| 20261105124500 | translation | 3,706 | 0 |
| 20261103140000 | translation | 3,643 | 0 |
| 20261103154500 | translation | 3,632 | 0 |
| 20261104124500 | translation | 3,586 | 0 |
| 20261102140000 | translation | 3,549 | 0 |
| 20261105130000 | translation | 3,507 | 0 |
| 20261106131500 | translation | 3,495 | 0 |
| 20261105141500 | translation | 3,473 | 0 |
| 20261103114500 | translation | 3,472 | 0 |
| 20261106094500 | translation | 3,401 | 0 |
| 20261104114500 | translation | 3,329 | 0 |
| 20261103131500 | translation | 3,267 | 0 |
| 20261106141500 | translation | 3,242 | 0 |
| 20261102114500 | translation | 3,224 | 0 |
| 20261106084500 | translation | 3,220 | 0 |
