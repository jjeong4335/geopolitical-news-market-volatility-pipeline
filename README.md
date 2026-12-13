# Geopolitical Risk Monitor

> VIX tells you how scared the market is. This tells you *why*, and what happened last time.

A data pipeline and dashboard that turns 10 years of GDELT global news (2016–2026) into a daily **Geo-Tension Index**, **detects tension spikes and names them automatically**, measures how S&P 500 sectors moved afterwards, and lets you ask questions about the results in plain English through a **cited RAG chat** that refuses when the data has no answer.

No prediction, no hand-labelled events: every spike date, event name and number comes from the data and can be traced back to it.

**Origin.** Started as an NYU Big Data team project (Spring 2026: David Hong, Jonghyun Jeong, Tinos Vafias) on the NYU Dataproc cluster. After cluster access ended, Jonghyun rebuilt the pipeline on BigQuery + pandas, fixed several problems in the original method (see [What changed from the original](#what-changed-from-the-original)), and added the Q&A. The original Spark code is kept in [`legacy/`](legacy/).

**At a glance**

| | |
|---|---|
| **What** | Daily Geo-Tension Index from 10 years of GDELT news, automatic spike detection and naming, S&P 500 sector reactions, and a cited RAG Q&A that refuses when the data has no answer |
| **Stack** | BigQuery (GDELT public tables), Python / pandas, PySpark 4 (Parquet partitioning, broadcast joins, AQE; validated against BigQuery on a week of real GKG files), dbt + Airflow (daily batch), sentence-transformers + FAISS + BM25 (RAG), Gemini / Claude, Streamlit |
| **Results** | 45 spike days → 27 events over 3,956 days, none labelled by hand · defense stocks beat the market by +2.15% over 5 trading days after war/conflict events (p < 0.05) · RAG: retrieval hit@5 24/24, answer accuracy 24/24, refusal accuracy 5/5 on generated questions |
| **Status** | Airflow + dbt daily batch ran on BigQuery for 18 days (2026-11-17 → 12-04): 18/18 DAG runs succeeded, 540/542 dbt tests passed (2 warnings, 0 failures), 5.3 GB billed, dbt matched the pandas pipeline on 8/8 checks. Full log: [docs/run_log.md](docs/run_log.md) |


---

## Architecture

```mermaid
flowchart LR
    subgraph BQ["BigQuery (GDELT public tables, filtered server-side)"]
        A1[bigquery_daily_index.sql<br/>one row per day, 2016 → today]
        A2[event_news.sql<br/>articles, countries, themes per event]
    end
    subgraph Laptop["Laptop (pandas)"]
        B1[build_history.py<br/>index + spike detection<br/>+ group days into events]
        B2[build_events.py<br/>name events from data<br/>+ ±30-day stock returns]
        P[download_prices.py<br/>S&P 500 closes, yfinance]
    end
    subgraph RAG["Geo-Risk Q&A"]
        C1[build_corpus.py<br/>event, event×sector,<br/>comparison docs]
        C2[index.py<br/>MiniLM embeddings + FAISS]
        C3[retrieve.py → generate.py<br/>hybrid search, cited answer<br/>or refusal]
    end
    A1 --> B1 -- writes --> A2
    A2 --> B2
    P --> B2
    B2 --> C1 --> C2 --> C3
    B1 --> D[Streamlit dashboard<br/>Live · History · chat panel]
    B2 --> D
    C3 --> D
```

The BigQuery steps return small CSVs (about 4,000 daily rows, then a few thousand articles per run), so nothing large is downloaded.

---

## Pipeline

### 1. Daily Geo-Tension Index

```
raw   = avg(negative tone) × ln(article_count + 1)
index = raw scaled to 0–10 with the 1st/99th percentiles (for display)
```

- **Articles counted:** GDELT GKG articles whose **Themes** contain a geopolitical category (conflict, sanctions, unrest, diplomacy, ceasefire, espionage/cyber, nuclear/blockade; whole theme tokens, so `WAR` doesn't match `AWARD`), that mention at least one **non-US country** in **Locations**, with a valid tone.
- **Negative tone** is the 3rd value of GDELT's `V2Tone`. Multiplying by log volume captures both how negative and how much the world is talking about it; the log keeps crisis days (10–50× normal volume) from swamping everything else.

### 2. Spike detection

1. A **spike day** is a day whose **raw** score is more than **3 standard deviations above that year's mean**. Per year, because news volume changes over time. The raw score is used rather than the 0–10 index, because the index is capped at 10 and a threshold on it can land above 10 and never fire.
2. Spike days at most 3 days apart are grouped into one **event**, dated by its peak day.

On data through 2026-11-17: **45 spike days → 27 events** over 3,956 days, with events in every year from 2016 to 2026.

### 3. Naming events from the data (no LLM, no hand labels)

For each event, BigQuery counts the countries, categories and GDELT themes in its articles from peak −1 to +1 day. Raw counts don't work: the UK, Russia and military themes appear around almost every event. So each item gets a **lift** score:

```
share = fraction of this event's articles that mention the item
lift  = share / the item's average share across all events
```

The name is the 1–2 most distinctive countries (mentioned at least 1.5× their usual share, ranked by share × log(1 + lift)) plus the most over-represented category that covers at least 25% of the event's articles (otherwise "conflict"), e.g. `Sri Lanka: unrest` (2019-04-21) or `Belgium: terror attack` (2016-03-22). It is the same idea as TF-IDF, applied to GDELT's country and theme tags, so it is deterministic and explainable. The most distinctive themes (e.g. `TAX_RELIGION_CHURCH` for 2019-04-21) are stored next to the name as evidence.

### 4. Market reactions

For every event and every S&P 500 member (today's constituents via yfinance; companies that left the index are missing, so there is survivorship bias), the return from the **first trading day on/after the peak** to each day within ±30 calendar days. The dashboard and Q&A average these over 6 sector groups (`dashboard/constants.py`).

---

## Findings (data through 2026-11-17, 27 events)

From `data_collection/build_analysis.py`; correlation, not causation.

- **After war and conflict events, defense stocks beat the market.** Over the 5 trading days after the news peak, the Defense group returned +2.15% more than the average S&P 500 stock after the 12 war/conflict events, clearly more than on normal days (p < 0.05, random-date test). After the 14 terror attacks the excess was +0.42%, not distinguishable from chance; across all 27 events it was +1.19% (p < 0.05), driven by the war events. Airlines fell most after terror attacks (−1.47% excess) but not significantly, and Energy stocks barely moved (+0.08% after wars). 18 tests were run (6 sectors × 3 groups), so one false positive at p < 0.05 would not be surprising; the defense result matches the prior expectation and shows up in two groups.
- **Timing around war/conflict events: everything moves on the same day, then diverges.** Averaged over the 12 war/conflict events (day 0 = first trading day on/after the news peak): tension starts rising the day before (+0.93σ) and peaks on day 0 (+2.73σ); the VIX rises +2.77% on day −1 and +13.93% on day 0, then gives back −5.48% on day 1; Defense beats the market by +0.50% on day −1 and +0.89% on day 0 and keeps drifting up through day 5; Airlines lag the market most on day −1 (−0.92%). Fear (VIX) is the biggest and shortest reaction; the defense move is smaller but lasts. These are means of 12 events, so one large event (e.g. 2022-02-24) can weigh heavily.
- **VIX and geopolitical spikes move together a little, but not clearly beyond chance.** From the trading day before a spike's news peak to the day after, the VIX rose +1.51% on average (up in 17 of 27 events) versus +0.62% for the same 2-day window on normal days. A random-date test gives p = 0.33: with only 27 events and a VIX that often moves 5–10% in two days, a difference this size can't be told apart from noise.
- **Neither clearly moves first.** The VIX's biggest daily jump within ±5 trading days fell before the news peak in 14 events, on the first trading day in 4, and after it in 9 (median −1 day), close to what random timing would give. GDELT's peak is the day of most coverage, which can come a day after the event itself.
- **The biggest movers repeat a little.** The 20 stocks with the largest Day +5 moves overlapped 4.7% between events on average, about twice the 2% two random sets would share.
- **"Best stocks after spikes" mostly reflects the bull market.** The top Day +5 averages (CVNA +4.82%, XYZ +3.98%, WDAY +2.75%) are high-growth stocks that rose in most weeks of 2016–2026; these are raw returns, not returns relative to the S&P 500.

## Dashboard

`streamlit run dashboard/app.py`

- **Diagnosis (top of Overview):** is today's market fear geopolitical? The VIX (vs its past year) and the tension score (vs this year) side by side, read together as *Geopolitical shock*, *Market fear, not geopolitical*, *Geopolitical tension, market calm* or *Calm* (threshold +2σ), with what happened after past war/conflict spikes.
- **Live:** today's tension in σ and as a past-year percentile ("higher than X% of days"), the risk level (z-score of the latest day vs this year, same rule as spike detection), latest geopolitical headlines from GDELT's 15-minute feed, live sector ETF moves, and the historical average reaction of a sample portfolio.
- **History:** 10 years of daily tension in standard deviations from each year's average (the same number spike detection uses, so every event sits above the +3σ line), (double-click to zoom into a year, drag to move, double-click again for all 10 years), plus a table of all events; an event explorer with the index and VIX around the event, sector returns at Day +5, and the event's news.
- **Ask the data:** a round chat button in the bottom-right corner that opens a floating chat window.

---

## Geo-Risk Q&A (RAG)

Ask *"Which sector fell most 5 days after the spike on 2019-04-21?"* and get a short answer with numbered citations (event date and news source) plus the documents it used. If the data doesn't contain the answer, it says **"I don't have evidence for that in the data."** It never gives investment advice.

**RAG in one line:** first *retrieve* the few pieces of our own data that match the question, then have an LLM *write* the answer using only those pieces.

### Design

| Choice | What | Why |
|---|---|---|
| Documents | 1 per event (index, z-score, window, countries, themes, headlines, sector ranking) + 1 per event × sector (Day +1/+5/+30 returns) + 7 comparison summaries (per sector across all events, and all events by z-score) + 5 cross-event analyses (`build_analysis.py`: sector excess returns by event type, day-by-day timing of tension/VIX/defense/airlines, VIX co-movement and lead/lag, stocks that moved most, whether the biggest movers repeat) | Matches the questions people ask: "what happened on X?", "how did sector Y react?", "after which event did Y fall most?" Event and sector docs stay under the embedding model's 256-token limit. |
| Embeddings | `sentence-transformers/all-MiniLM-L6-v2`, FAISS exact cosine search | Small, free, runs on a laptop CPU; a corpus of ~200 short docs doesn't need approximate search. |
| Hybrid retrieval | Embedding rank + BM25 keyword rank, merged with Reciprocal Rank Fusion `1/(60+rank)` | Added when embeddings alone missed questions that name a date (on the earlier 31-event data, hit@5 went from 56.5% to 87.0%). RRF only uses ranks, so the two scores don't need calibrating. With date-aware retrieval now in place, BM25 adds little on the current eval (see Results); `GEO_QA_RETRIEVER=dense` turns it off. |
| Date-aware retrieval | If the question names an event date, that date's documents rank first, and the event document is always included | Each date has 7 near-identical documents; without this, six sector docs could push out the event doc that holds the index and the full sector ranking. |
| Filters | Date range and sector, available in `Retriever.search` (the chat window doesn't expose them), applied after scoring | A filter can never hide a better match. |
| LLM | Gemini (default, free tier) or Claude, chosen with `GEO_QA_PROVIDER`; key from an environment variable | Same prompt and checks with either provider. |
| Refusal | Similarity gate before the LLM (no call if nothing relevant), plus a prompt rule | The model can't make something up from irrelevant documents. |
| Citations | The model cites document IDs (`[event:2019-04-21]`); code checks each was actually retrieved and shows it as a numbered source | Short IDs are easy to copy exactly and to verify. |

Prompt (abridged; full text in `rag/generate.py`):

```text
Use ONLY the facts in the <documents>. No outside knowledge, no guessed numbers.
Cite the document id in [brackets] after every factual sentence.
If the documents don't contain the answer, reply exactly:
  "I don't have evidence for that in the data."
Never give investment advice; if asked, start with "I can't give investment advice."
```

### Evaluation

`rag/eval/make_questions.py` generates the questions **from the data**, so expected answers are computed, not typed: weakest sector at Day +5 on a date, a sector's Day +30 move, the index on a date, the most-mentioned country, questions that name only the event, and questions that compare all events (only when the answer is unique). Plus 5 questions the data can't answer (advice, prediction, Bitcoin, 2008, the Fed).

`rag/eval/run_eval.py` reports:

- **Retrieval hit rate @k:** an expected document is in the top k.
- **Answer accuracy:** the answer contains the expected sector, country, date or number.
- **Groundedness:** every cited ID was retrieved, and every number and date in the answer appears in the retrieved documents.
- **Refusal accuracy** on unanswerable questions, and **false refusals** on answerable ones.

### Results

Run on 2026-11-18 on data through 2026-11-17 (27 events): 29 generated questions (24 answerable, 5 unanswerable), k = 5, `all-MiniLM-L6-v2`, LLM `gemini-3.5-flash-lite` (free tier). Numbers are copied from `rag/eval/results.md`, not edited.

| Metric | First run on the 27 events | Final |
|---|---|---|
| Retrieval hit rate @1 | 15/24 (62.5%) | 20/24 (83.3%) |
| Retrieval hit rate @3 | 18/24 (75.0%) | 23/24 (95.8%) |
| Retrieval hit rate @5 | 18/24 (75.0%) | 24/24 (100.0%) |
| Answer accuracy (answerable) | 18/24 (75.0%) | 24/24 (100.0%) |
| Grounded answers (every number/date found in retrieved docs) | 17/17 (100.0%) | 24/24 (100.0%) |
| Answers citing a document that wasn't retrieved | 0/20 (0.0%) | 0/24 (0.0%) |
| Refusal accuracy (unanswerable) | 5/5 (100.0%) | 5/5 (100.0%) |
| False refusals (answerable) | 4/24 (16.7%) | 0/24 (0.0%) |

**What changed between the two runs, and why.** The first run's 6 misses were all retrieval misses. Five were "index on <date>" / "weakest sector on <date>" questions where the six sector documents for that date filled the top 5 and pushed out the event document; in one of them the model then answered from an incomplete set of sectors and got it wrong. The sixth needed comparing all 27 events, which top-k retrieval can't do. The fixes were date-aware retrieval (that date's documents first, event document always included) and the precomputed comparison documents. The three "most-mentioned country" questions were also rephrased to ask by date: event names are built from those countries, so asking by name gave the answer away.

**Embeddings only vs hybrid** (`run_eval --retriever dense --retrieval-only`, same 24 questions): dense-only hit@1/@3/@5 = 18/24, 24/24, 24/24; hybrid = 19/24, 23/24, 24/24 (measured before the final event-naming change; the final hybrid run is 20/24, 23/24, 24/24). Once date-aware retrieval was added, BM25 no longer makes a clear difference on this set; it is kept because it was what fixed date questions before, and it costs nothing at this corpus size.

**Read with care.** These fixes were made after looking at the failures, on the same kind of generated questions, so the final numbers are optimistic: they show the known failure modes are fixed, not how the system does on new kinds of questions. The set is small (24 answerable), and 100% on it does not mean the system is never wrong.

### Limitations

- **Small eval set** (24 answerable questions): one question moves a rate by about 4 points.
- **"Grounded" is narrow:** it checks that numbers and dates come from the retrieved documents, not that the right document was used.
- **Countries that are in almost all coverage rarely make the name.** The US appears in most international news, so even in the 2026 US–Israel war with Iran (2026-03-01) it isn't 1.5× above its usual share and the event is named "Iran & Israel". Each event therefore also lists the countries in the most articles by plain count. The 1.5× and 25% thresholds were chosen after looking at the names, not tuned on a held-out set.
- **Event names are coarse:** "country: category", not "Christchurch mosque shootings". Some categories are off (the Christchurch and Sri Lanka attacks come out as "unrest"), and two events can share a name; the date tells them apart.
- **Headlines come from article URLs**, not full text.
- **Correlation, not causation:** sector returns are averages that include all other market news in the window.
- **The LLM can still be wrong.** The UI shows the retrieved documents so every answer can be checked.
- **Not investment advice.** See [MODEL_CARD.md](MODEL_CARD.md).

---

## What changed from the original

| Original (course project) | Now |
|---|---|
| 31 spike dates and names **picked by hand** | Detected and named from the data (27 events) |
| Keywords matched against GKG column 7, which is **V2Counts, not Themes**, so every day's category was the same | Themes matched as whole tokens; "international" decided from Locations |
| Spikes detected on the **capped** 0–10 index; in 2017–2020 the threshold was above 10 (10.13, 10.25, 11.88, 10.69), so those years could have **no spikes** | Detected on the uncapped raw score |
| Consecutive spike days counted as separate events | Grouped into one event dated by its peak |
| Weekend spike: no day-0 close, so the dashboard **borrowed another spike's numbers** | Base = first trading day on/after the peak |
| Needed the 2 TB archive on a cluster | Two BigQuery queries (free tier) + pandas on a laptop |

---

## Spark version: raw GKG files at cluster scale

`spark_pipeline/` is the GDELT stage rewritten for Spark (local or Dataproc), for when the source is the raw GKG 2.1 files rather than the BigQuery public tables. It reproduces `bigquery_daily_index.sql` rule for rule and adds the optimizations below. BigQuery stays the production path.

```
raw GKG 2.1 text (27 columns, heavy GCAM block)
  -> parse once: themes -> category, non-US location test, tone filter   (gkg_spark.parse)
  -> Parquet partitioned by day, only 5 of 27 columns kept               (gkg_spark.etl)
  -> daily inputs in one aggregation pass                                 (gkg_spark.daily)
  -> yearly z-score spike days                                            (gkg_spark.spikes)
  -> event x sector returns with broadcast joins                          (gkg_spark.event_returns)
```

### On real GDELT data: 2026-11-01 to 2026-11-07

`spark_pipeline/real_run.py` downloaded all 1,344 fifteen-minute GKG files for the week (672 English, 672 machine-translated; 26.3 GB of raw text), processed them with Spark 4.3 on a MacBook (local mode), and ran the production BigQuery query on `gdelt-bq.gdeltv2.gkg_partitioned` for the same days (1.7 GB scanned). Full output: [`results/real_run.md`](spark_pipeline/results/real_run.md).

**Correctness against BigQuery.**
- The first comparison was off by about 65%: the script had downloaded only the English stream, while BigQuery holds both streams. With the translated stream added, Spark counted about 10% *more* articles than BigQuery every day.
- `spark_pipeline/diagnose_bq_gap.py` counted every record, before any filter, in each of the 1,344 files on both sides ([`results/bq_gap.md`](spark_pipeline/results/bq_gap.md)). The 672 English files match exactly. 87 of the 672 translated files (13%) are absent from `gkg_partitioned`; every other file has identical counts.
- Dropping those 87 files, Spark and BigQuery agree on all 7 days: 418,541 articles, 0 count mismatches, 0 dominant-category mismatches, maximum difference in mean negative tone 1.1e-14. On the full download, Spark also matches the same SQL run by DuckDB over the same files (463,874 articles, 0 mismatches).
- Consequence for the production index: the BigQuery-based Geo-Tension Index undercounts translated (non-English) coverage on days with missing files. Counting from the raw files avoids that.

**Partition pruning, measured on the real files:**

| query | raw GKG text | day-partitioned Parquet |
|---|---|---|
| whole week | 53.6 s, 26.3 GB read, 1,344 files | 0.9 s, 2.1 MB read, 7 files |
| last 2 days | 24.5 s, 26.3 GB read, 1,344 files | 0.5 s, 0.55 MB read, 2 files |

The one-time ETL from raw text to Parquet took 53.8 s and produced 33 MB. Raw-text and Parquet paths give identical daily results.

```bash
pip install -r spark_pipeline/requirements.txt            # pyspark 4, duckdb, google-cloud-bigquery; Java 17+
python -m spark_pipeline.real_run --start 2026-11-01 --days 7 --recent-days 2 --project <gcp-project>
python -m spark_pipeline.diagnose_bq_gap --start 2026-11-01 --days 7 --project <gcp-project>
python -m spark_pipeline.real_run ... --resume --exclude-missing-in-bq    # re-compare on the files BigQuery holds
```

### On generated data (larger before/after experiments)

**Correctness.** `spark_pipeline/validate.py` checks Spark against the BigQuery query's logic run by DuckDB over the same raw files, with the theme regexes read from the `.sql` file itself so the two cannot drift apart. It then checks spike days against `build_history.build_index`, the pandas function production uses. On 1.41 M generated GKG rows (60 days): 60/60 days and 835,964 articles matched, with 0 count and 0 category mismatches, a maximum tone difference of 5e-14, and the same 3 spike days ([`results/validation.json`](spark_pipeline/results/validation.json)). Pass `--bigquery-csv gdelt_daily.csv` to compare with a real BigQuery export for the days both cover.

**Performance** ([`results/benchmark.md`](spark_pipeline/results/benchmark.md), physical plans in [`results/plans.txt`](spark_pipeline/results/plans.txt)). 1.9 GB of raw text, 1.3 M price rows, Spark 4.3 `local[2]`. Every before/after pair is asserted to give identical results.

| Change | Before → after | Found from |
|---|---|---|
| One aggregation pass instead of two | 15.8 s → 8.4 s; raw input read 3.7 GB → 1.9 GB | Spark UI showed 2× the file size read: the daily totals and the dominant category were two separate scans of the raw text |
| Parse once into day-partitioned Parquet (full period) | 8.4 s → 1.5 s; 1.9 GB → 7.0 MB scanned | 27 text columns re-parsed on every query; only 3 are needed |
| Same, last 7 days (what the daily job reads) | 5.2 s → 0.8 s; 1.9 GB → 1.0 MB scanned | `PartitionFilters` in the plan: only 7 of 60 day folders are opened |
| Broadcast joins + collect the event table + date pre-filter | 16.0 s → 7.2 s; shuffle write 40.9 MB → 104 KB | Sort-merge joins shuffled the whole price table on both sides |
| AQE with 200 shuffle partitions | 3.9 s → 0.8 s; 723 tasks → 67 | 200 near-empty reduce tasks per shuffle on a 60-row result |

The one-time ETL costs 17.6 s. One attempt made things worse: broadcast hints plus a lazy broadcast semi-join cut the join's shuffle 400× but ran slower (23 s), because the small event table was re-derived from the price table in several branches of the same plan. Collecting that table (tens of rows) to the driver once fixed it. The data is generated in the real GKG 2.1 layout (`gkg_synth.py`) because the GDELT file server and BigQuery were not reachable from the build environment; on real files the absolute times will differ, but the scan and shuffle reductions come from the plan, not the data.

```bash
pip install -r spark_pipeline/requirements.txt          # pyspark 4, duckdb; Java 17+
python -m spark_pipeline.gkg_synth --out data/gkg_raw --days 60 --rows-per-day 20000   # or real GKG files
python -m spark_pipeline.gkg_spark etl   --raw data/gkg_raw --parquet data/gkg_parquet
python -m spark_pipeline.validate        --raw data/gkg_raw --parquet data/gkg_parquet
python -m spark_pipeline.benchmark       --days 60 --rows-per-day 20000
pytest tests/test_spark_pipeline.py
```

---

## Repository

```
data_collection/
  bigquery_daily_index.sql   step 1: daily inputs (BigQuery)
  download_prices.py         S&P 500 daily closes and VIX (yfinance)
  build_history.py           step 2: index, spike detection, events; writes event_news.sql
  bigquery_event_news.sql    template for step 3 (filled in by build_history.py)
  build_events.py            step 4: name events, news, stock reactions (then runs build_analysis)
  build_analysis.py          cross-event analyses -> analysis.json (Findings above)
  common.py                  shared helpers
dashboard/
  app.py, collect_live.py    Streamlit dashboard and live GDELT feed
  constants.py               sector groups, country codes
rag/
  build_corpus.py, index.py, retrieve.py, generate.py, ui.py, qa_app.py
  eval/                      question generator, eval script, results
dbt/                         daily batch transformations on BigQuery (see Daily batch below)
  models/staging/            stg_gdelt__daily (incremental), stg_market__prices
  models/intermediate/       int_daily_tension, int_spike_events
  models/marts/              fct_event_ticker_returns, fct_event_sector_returns
  seeds/sector_map.csv       copy of SECTOR_MAP (tests/test_sector_seed.py keeps it in sync)
  tests/                     singular tests (missing days, trading-day matching, ...)
orchestration/
  dags/gdelt_daily.py        Airflow DAG
  bq_io.py                   load/export/reconcile steps dbt can't do
  Dockerfile, docker-compose.yml
tests/                       pytest (pure helpers, seed sync, DAG structure)
spark_pipeline/              Spark 4 version of the GDELT stage: ETL to Parquet, daily index, spikes,
                             broadcast-join returns; validation vs the BigQuery logic; benchmark
legacy/                      original Spark pipeline (reference only)
MODEL_CARD.md
```

---

## How to run

```bash
pip install -r requirements.txt
```

**Data** (everything lands in `~/dashboard_data_rebuilt/`; set `GEO_DATA_DIR` to use another folder). For the BigQuery steps use a project without billing and check the "This query will process N GB" estimate before running (free tier: 1 TB/month).

1. Run `data_collection/bigquery_daily_index.sql` in the BigQuery console; save the result as `gdelt_daily.csv`.
2. `python -m data_collection.download_prices`
3. `python -m data_collection.build_history` (writes `events.csv` and `event_news.sql`)
4. Run `event_news.sql` in BigQuery; save the result as `event_news.csv`.
5. `python -m data_collection.build_events` (also writes `analysis.json`; re-run just that part with `python -m data_collection.build_analysis`)

**Q&A and dashboard**

```bash
python -m rag.build_corpus            # -> rag/data/corpus.jsonl
python -m rag.index                   # embeddings + FAISS (downloads the model the first time)
# put GEMINI_API_KEY=... (free key from aistudio.google.com) in a .env file in the repo root;
# it's git-ignored and loaded automatically (an exported variable also works)
python -m rag.eval.make_questions
python -m rag.eval.run_eval --retrieval-only   # no API calls
python -m rag.eval.run_eval                    # full eval; re-run to resume after a quota stop
streamlit run dashboard/app.py        # run from the repo root (applies the light theme)
```

Optional environment variables: `GEO_QA_PROVIDER` (`gemini`/`anthropic`), `GEO_QA_MODEL`, `GEO_QA_TOP_K` (default 5), `GEO_QA_MIN_SIM` (refusal threshold, default 0.30), `GEO_QA_RETRIEVER` (`hybrid`/`dense`).

---

## Daily batch: Airflow + dbt

The steps above are run by hand. `orchestration/dags/gdelt_daily.py` runs them every day at 03:00 UTC, with the transformations moved into dbt models on BigQuery:

```
dbt_deps → gdelt_staging → tension_index → spike_events ─┐
latest_only → download_prices → load_prices ─────────────┴→ event_returns → reconcile
  → export_for_app → event_news → name_events → rag_corpus → rag_index
```

| Layer | Model | What it is |
|---|---|---|
| staging | `stg_gdelt__daily` | Step 1's query, **incremental**: each run builds one UTC day from two GDELT partitions and replaces only that day's partition (`insert_overwrite`), so re-running or backfilling a day is idempotent |
| staging | `stg_market__prices` | yfinance closes, loaded by `bq_io load-prices` |
| intermediate | `int_daily_tension` | index, yearly z-score, spike flag (SQL port of `build_index`) |
| intermediate | `int_spike_events` | spike days grouped into events, gaps-and-islands (port of `group_events`) |
| marts | `fct_event_ticker_returns` | every stock vs the first trading day on/after each peak, ±30 days (port of `build_reactions`) |
| marts | `fct_event_sector_returns` | sector-group averages and excess over the average S&P 500 stock |

**Tests.** Every dbt task runs `dbt build`, so each model's tests run right after it and a failure stops everything downstream: 42 schema tests (unique, not_null, accepted ranges/values, relationships, unique combinations) and 5 singular tests, two of them warnings:

- `assert_base_date_is_first_trading_day`: no trading day between a peak and its base day, and every base-day return is 0 (the weekend-spike bug from the original pipeline can't come back)
- `assert_every_spike_day_in_an_event`: grouping neither loses nor double-counts spike days
- `assert_no_missing_days`: no UTC day missing in the last 60 days (older history has a few GDELT outage days that no re-run brings back)
- `assert_last_day_complete` (warn), `assert_events_have_market_data` (warn)

**Same numbers as before.** The `reconcile` task re-runs the original pandas functions (`build_index`, `group_events`, `build_reactions`) on the same inputs and fails the run if the index, z-scores, spike days, events or returns differ. Results go to `reconcile.json` in the data folder.

**Retries and backfill.** Every task retries twice with exponential backoff (price download: 3 times, 10 minutes apart). `max_active_runs=1` because dbt's incremental temp tables are per model. Runs created by a backfill or catch-up only rebuild their day (the `latest_only` gate stops them before prices and the app files); the newest run rebuilds everything downstream. `event_news` skips its BigQuery query when the set of events hasn't changed.

**Cost guards.** `maximum_bytes_billed` on every dbt query (`DBT_MAX_BYTES_BILLED`, default 50 GB) and on `bq_io` queries (`BQ_MAX_BYTES_BILLED`, default 100 GB; `event-news` prints a dry-run estimate first). A daily run reads two GDELT partitions. The first build copies the existing `gdelt_daily.csv` instead of re-scanning 10 years.

### Run it

```bash
gcloud auth application-default login
cd orchestration && cp .env.example .env      # set GCP_PROJECT
docker compose up --build -d                  # Airflow UI: http://localhost:8080

# one-off bootstrap from the CSV you already have (no 10-year GDELT scan)
docker compose exec airflow python -m orchestration.bq_io load-daily-csv
docker compose exec airflow python -m data_collection.download_prices --out-dir /opt/airflow/data
docker compose exec airflow python -m orchestration.bq_io load-prices
docker compose exec -w /opt/airflow/repo/dbt airflow bash -c \
  '$DBT_BIN deps --profiles-dir . && $DBT_BIN build --full-refresh --profiles-dir . --vars "{bootstrap_from_csv: true}"; rc=$?; mkdir -p /opt/airflow/data/run_logs/bootstrap && cp target/run_results.json /opt/airflow/data/run_logs/bootstrap/full_build.json; exit $rc'
```

Then unpause `gdelt_daily` in the UI: it catches up from 2026-11-17 one day at a time and the newest run rebuilds the app files. To refill specific days later:

```bash
docker compose exec airflow airflow backfill create --dag-id gdelt_daily --from-date 2026-11-20 --to-date 2026-11-25
```

Lineage graph: `docker compose exec -w /opt/airflow/repo/dbt airflow bash -c '$DBT_BIN docs generate --profiles-dir . && $DBT_BIN docs serve --profiles-dir . --host 0.0.0.0 --port 8081'` → http://localhost:8081.

After the runs, write the run log (Airflow task states and durations, retries, dbt tests passed/warned/failed, BigQuery bytes billed, reconciliation) to [`docs/run_log.md`](docs/run_log.md):

```bash
docker compose exec airflow python -m orchestration.run_report
```

Each dbt task keeps its `run_results.json` under `run_logs/` in the data folder, so the report covers every run, not only the last one.

The manual steps in [How to run](#how-to-run) still work; the DAG writes the same files to the same folder.

