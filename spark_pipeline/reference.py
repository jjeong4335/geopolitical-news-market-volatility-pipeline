"""The BigQuery daily-index query, run by DuckDB on the same raw GKG files.

bigquery_daily_index.sql runs against `gdelt-bq.gdeltv2.gkg_partitioned`; here the
same rules are expressed in DuckDB SQL over the raw files, so the Spark output can
be checked row by row without BigQuery access. The theme regexes are read from the
BigQuery .sql file itself, so a change there flows into this check automatically.
"""
import re
from pathlib import Path

SQL_FILE = Path(__file__).resolve().parents[1] / "data_collection" / "bigquery_daily_index.sql"


def bigquery_categories() -> list[tuple[str, str]]:
    """[(category, regex)] in CASE order, parsed from the production BigQuery SQL."""
    text = SQL_FILE.read_text()
    found = re.findall(r"WHEN REGEXP_CONTAINS\(Themes, r'([^']+)'\) THEN '([A-Z_]+)'", text)
    if not found:
        raise ValueError(f"no category rules found in {SQL_FILE}")
    return [(cat, rx) for rx, cat in found]


def daily_sql(raw_glob: str, real_files: bool = False) -> str:
    # Real GKG files: lines can run to megabytes (the GCAM block), and a few rows carry
    # bytes that are not valid UTF-8. latin-1 decodes any byte, and only ASCII fields
    # (themes, country codes, tone) are used, so the result is unchanged.
    extra = ", encoding='latin-1', max_line_size=16000000, null_padding=true" if real_files else ""
    cases = "\n".join(f"      WHEN regexp_matches(themes, '{rx}') THEN '{cat}'" for cat, rx in bigquery_categories())
    return f"""
WITH src AS (
  SELECT column01 AS dt, column07 AS themes, column09 AS locations, column15 AS tone
  FROM read_csv('{raw_glob}', delim='\\t', header=false, quote='', escape='', all_varchar=true{extra},
                columns={{{", ".join(f"'column{i:02d}': 'VARCHAR'" for i in range(27))}}})
),
raw_rows AS (
  SELECT
    strptime(substr(dt, 1, 8), '%Y%m%d')::DATE AS day,
    TRY_CAST(string_split(tone, ',')[3] AS DOUBLE) AS neg,
    CASE
{cases}
    END AS category,
    len(list_filter(string_split(coalesce(locations, ''), ';'),
                    lambda x: coalesce(string_split(x, '#')[3], '') NOT IN ('', 'US'))) > 0 AS international
  FROM src
),
kept AS (
  SELECT day, neg, category FROM raw_rows
  WHERE category IS NOT NULL AND international AND neg BETWEEN 0 AND 50
),
daily AS (SELECT day, COUNT(*) AS total_events, AVG(neg) AS avg_negative_tone FROM kept GROUP BY day),
dominant AS (
  SELECT day, arg_max(category, n * 1000 - rk) AS dominant_category FROM (
    SELECT day, category, COUNT(*) AS n,
           -- alphabetical tie-break, as ORDER BY n DESC, category in the BigQuery query
           dense_rank() OVER (PARTITION BY day ORDER BY category) AS rk
    FROM kept GROUP BY day, category)
  GROUP BY day
)
SELECT d.day AS date, d.total_events, d.avg_negative_tone, m.dominant_category
FROM daily d JOIN dominant m USING (day)
ORDER BY date
"""


def run(raw_glob: str, real_files: bool = False):
    import duckdb

    return duckdb.sql(daily_sql(raw_glob, real_files)).df()
