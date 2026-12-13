"""Generate GDELT GKG 2.1 files with the real column layout, for running the Spark
pipeline without network access to data.gdeltproject.org or BigQuery.

Each output line has the 27 tab-separated GKG 2.1 columns. The ones the
pipeline reads are realistic in format:

  col 1   DATE         yyyyMMddHHmmss
  col 3   SourceCommonName
  col 4   DocumentIdentifier (URL)
  col 7   V1Themes     semicolon-separated theme tokens (TAX_FNCACT_SOLDIER;MILITARY;...)
  col 9   V1Locations  "type#name#CC#adm1#lat#lon#featureid" entries separated by ';'
  col 15  V1.5Tone     "tone,pos,neg,polarity,activity,selfgroup,wordcount"
  col 17  V2GCAM       the large word-count block that makes real GKG files heavy

The other columns are filled with short placeholder values. The generator also
plants a few "crisis" days (several times the usual volume, more negative tone),
so spike detection has something to find, and some rows the filters must drop:
tone outside 0..50, US-only locations, and themes like AWARD that must not match WAR.

    python -m spark_pipeline.gkg_synth --out data/gkg_raw --days 60 --rows-per-day 20000
"""
import argparse
import random
from datetime import date, timedelta
from pathlib import Path

THEMES = {
    "CONFLICT": ["MILITARY", "ARMEDCONFLICT", "WAR", "TAX_WEAPONS_MISSILES", "INVASION", "AIRSTRIKE"],
    "ECONOMIC_PRESSURE": ["SANCTIONS", "EMBARGO", "TARIFFS", "EXPORT_CONTROLS"],
    "POLITICAL_INSTABILITY": ["COUP", "PROTEST", "RIOTS"],
    "DIPLOMATIC_TENSION": ["DIPLOMATIC_EXPULSION", "DIPLOMACY"],
    "DEESCALATION": ["CEASEFIRE"],
    "INTELLIGENCE_CYBER": ["ESPIONAGE", "CYBER_ATTACK"],
    "SPECIAL": ["NUCLEAR", "BLOCKADE", "ANNEXATION"],
}
NOISE_THEMES = ["TAX_FNCACT_PRESIDENT", "EDUCATION", "AWARD", "SOFTWARE", "WARNING", "ECON_STOCKMARKET",
                "TAX_ETHNICITY", "HEALTH_PANDEMIC", "SPORTS", "MEDIA_SOCIAL"]
COUNTRIES = [("Russia", "RS"), ("Ukraine", "UP"), ("Iran", "IR"), ("Israel", "IS"), ("China", "CH"),
             ("United Kingdom", "UK"), ("France", "FR"), ("India", "IN"), ("Sri Lanka", "CE"), ("Taiwan", "TW")]
SOURCES = ["reuters.com", "bbc.co.uk", "apnews.com", "aljazeera.com", "theguardian.com", "nytimes.com"]


def _loc(name, cc, rng):
    return f"1#{name}#{cc}#{cc}#{rng.uniform(-60, 60):.4f}#{rng.uniform(-150, 150):.4f}#{cc}"


def make_row(day: date, i: int, rng: random.Random, crisis: bool, gcam: str, weights: list[float]) -> str:
    cat = rng.choices(list(THEMES), weights=weights if not crisis else [12, 1, 2, 1, 1, 1, 2])[0]
    r = rng.random()
    if r < 0.25:                                    # no geopolitical theme at all (AWARD etc. must not match)
        themes = rng.sample(NOISE_THEMES, 3)
    else:
        themes = rng.sample(THEMES[cat], min(2, len(THEMES[cat]))) + rng.sample(NOISE_THEMES, 2)
    if rng.random() < 0.2:                          # US-only article: filtered out
        locs = [_loc("United States", "US", rng)]
    else:
        n = rng.randint(1, 3)
        locs = [_loc(*rng.choice(COUNTRIES), rng) for _ in range(n)]
        if rng.random() < 0.3:
            locs.append(_loc("United States", "US", rng))
    neg = rng.gauss(6.5 if crisis else 4.0, 1.5)
    if rng.random() < 0.01:
        neg = rng.choice([-1.0, 55.0])                # outside 0..50: filtered out
    neg = round(max(neg, -5), 6)
    pos = round(abs(rng.gauss(2.0, 1.0)), 6)
    tone = f"{pos - neg:.6f},{pos:.6f},{neg:.6f},{pos + neg:.6f},{rng.uniform(15, 25):.6f},0.5,{rng.randint(150, 2000)}"
    ts = f"{day:%Y%m%d}{rng.randint(0, 23):02d}{rng.choice([0, 15, 30, 45]):02d}00"
    src = rng.choice(SOURCES)
    cols = [""] * 27
    cols[0] = f"{day:%Y%m%d}000000-{i}"
    cols[1] = ts
    cols[2] = "1"
    cols[3] = src
    cols[4] = f"https://{src}/{day:%Y/%m/%d}/article-{i}"
    cols[5] = "KILL#3##1#Syria#SY#SY#35#38#SY;"
    cols[6] = cols[5]
    cols[7] = ";".join(themes) + ";"
    cols[8] = ";".join(f"{t},{rng.randint(1, 3000)}" for t in themes) + ";"
    cols[9] = ";".join(locs)
    cols[10] = cols[9]
    cols[11] = "john smith;jane doe"
    cols[13] = "united nations"
    cols[15] = tone
    cols[16] = ""
    cols[17] = gcam
    cols[25] = "srclc:eng"
    return "\t".join(cols)


def generate(out: Path, start: date, days: int, rows_per_day: int, crisis_days: int = 3, seed: int = 0,
             gcam_bytes: int = 800) -> dict:
    rng = random.Random(seed)
    out.mkdir(parents=True, exist_ok=True)
    gcam = ",".join(f"c{k}.{j}:{rng.randint(1, 99)}" for k in range(1, 400) for j in range(1, 3))[:gcam_bytes]
    crisis = set(rng.sample(range(5, days), crisis_days)) if days > 5 else set()
    total = 0
    for d in range(days):
        day = start + timedelta(days=d)
        n = rows_per_day * (4 if d in crisis else 1)
        n = int(n * rng.uniform(0.85, 1.15))
        # the category mix changes day to day, so the dominant category (and its
        # tie-break) is actually exercised, not CONFLICT every day
        weights = [rng.uniform(1, 4) for _ in THEMES]
        with open(out / f"{day:%Y%m%d}.gkg.csv", "w") as f:
            for i in range(n):
                f.write(make_row(day, i, rng, d in crisis, gcam, weights) + "\n")
        total += n
    return {"days": days, "rows": total, "crisis_days": sorted(str(start + timedelta(days=c)) for c in crisis)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data/gkg_raw")
    ap.add_argument("--start", default="2024-01-01")
    ap.add_argument("--days", type=int, default=60)
    ap.add_argument("--rows-per-day", type=int, default=20000)
    ap.add_argument("--seed", type=int, default=0)
    a = ap.parse_args()
    print(generate(Path(a.out), date.fromisoformat(a.start), a.days, a.rows_per_day, seed=a.seed))


if __name__ == "__main__":
    main()
