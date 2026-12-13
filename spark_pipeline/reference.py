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


def daily_sql(raw_glob: str, slim: bool = False) -> str:
    # slim=True: input written by slim_copies() -- only the four columns the query uses
    if slim:
        cols = "{'column01': 'VARCHAR', 'column07': 'VARCHAR', 'column09': 'VARCHAR', 'column15': 'VARCHAR'}"
        extra = ", max_line_size=16000000"
    else:
        cols = "{" + ", ".join(f"'column{i:02d}': 'VARCHAR'" for i in range(27)) + "}"
        extra = ""
    cases = "\n".join(f"      WHEN regexp_matches(themes, '{rx}') THEN '{cat}'" for cat, rx in bigquery_categories())
    return f"""
WITH src AS (
  SELECT column01 AS dt, column07 AS themes, column09 AS locations, column15 AS tone
  FROM read_csv('{raw_glob}', delim='\\t', header=false, quote='', escape='', all_varchar=true{extra},
                columns={cols})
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


def slim_copies(raw_dir, out_dir) -> int:
    """Real GKG files: keep only DATE, Themes, Locations and V2Tone (columns 1, 7, 9, 15), decoding
    bytes that are not valid UTF-8 with a replacement character. DuckDB refuses such files outright,
    and those bytes only occur in free-text fields the query never reads. Splitting on tabs is exactly
    how both Spark and BigQuery read these unquoted files. Returns the number of rows written."""
    from pathlib import Path

    raw_dir, out_dir = Path(raw_dir), Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    n = 0
    for f in sorted(raw_dir.glob("*.gkg.csv")):
        dst = out_dir / f.name
        if dst.exists() and dst.stat().st_size > 0:
            continue
        with open(f, "rb") as src, open(str(dst) + ".part", "w", encoding="utf-8") as w:
            for line in src:
                c = line.rstrip(b"\r\n").decode("utf-8", errors="replace").split("\t")
                c += [""] * (27 - len(c))
                w.write("\t".join((c[1], c[7], c[9], c[15])) + "\n")
                n += 1
        Path(str(dst) + ".part").rename(dst)
    return n


def run(raw_glob: str, slim: bool = False):
    import duckdb

    return duckdb.sql(daily_sql(raw_glob, slim)).df()
