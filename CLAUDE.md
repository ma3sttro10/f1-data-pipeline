# CLAUDE.md

Context and working notes for the **F1 Data Engineering Pipeline**. Read this first.

## What this project is

A portfolio-grade, end-to-end data engineering pipeline on Formula 1 data, from
ingestion to an analytical dashboard. Author: BENIHYA OMAR (`ma3sttro10`). The
README is written in French; code comments are French. Keep that convention.

```
FastF1 (Python) → Kafka Producer → [Kafka topics] → Spark ETL → PostgreSQL → Streamlit
                                        ↑
                              Airflow DAG (orchestration)
```

Six Docker Compose services: `zookeeper`, `kafka`, `postgres`, `airflow`,
`spark-master` + `spark-worker`, `producer`, `streamlit`.

## 🎯 Current goal: a working, deployable Streamlit dashboard — DONE (local)

Objective: **real F1 data in a working Streamlit dashboard** that also deploys to
Streamlit Community Cloud with no external infra. Implemented and verified locally.

### How it works now (the deployable path)
The dashboard no longer depends on PostgreSQL/Docker. It reads a local **Parquet
snapshot** that the app loads directly — so it runs identically on a laptop and on
Streamlit Cloud.

- **Data source: Jolpica API** (`https://api.jolpi.ca/ergast/f1`, Ergast-compatible,
  public, no auth). `scripts/build_dataset.py` fetches 2023+2024 race results and
  pit stops and writes `data/race_results.parquet` + `data/pit_stops.parquet`.
- **`streamlit/app.py`** reads those Parquet files with `@st.cache_data`, computes
  standings / pit strategy / driver comparison in pandas (replacing the old SQL
  views), and renders 4 pages. No DB, no secrets, no connection string.
- **`data/*.parquet` is committed** (un-ignored in `.gitignore`) so Streamlit Cloud
  has the snapshot. Files are tiny (~30 KB).
- **`streamlit/requirements.txt`**: `streamlit`, `pandas`, `numpy<2`, `plotly`,
  `pyarrow`. No `psycopg2`/`sqlalchemy` anymore.

### Why FastF1 was dropped as the runtime source
FastF1's `session.load()` pulls from F1's live-timing API
(`livetiming.formula1.com`), which returns **401 Unauthorized** from this
environment. FastF1 3.3.9 also relied on the now-shut-down Ergast API. Jolpica is
the reliable replacement. **Tradeoff**: Jolpica has no weather and no tyre compound,
so the weather page and tyre-strategy column were dropped; the pit-stop page now
shows real stop counts and durations instead.

### To deploy on Streamlit Cloud
1. Commit everything incl. `data/*.parquet`, push to GitHub.
2. On share.streamlit.io, point at the repo, main file = `streamlit/app.py`.
3. No secrets needed. To refresh data later: re-run `scripts/build_dataset.py`,
   commit the new Parquet, push.

The Docker/Kafka/Spark/Airflow stack still exists for the "full pipeline" local
demo, but it is NOT what gets deployed.

## Repository layout

| Path | Role |
|------|------|
| `scripts/build_dataset.py` | **Jolpica API → `data/*.parquet`** (the deployable data path) |
| `data/*.parquet` | Committed F1 snapshot the dashboard reads (2023+2024) |
| `docker-compose.yml` | Orchestrates all 6 services (full local pipeline demo only) |
| `producer/producer.py` | FastF1 → Kafka JSON, 4 topics, batch "streaming" |
| `spark/jobs/transform_race_results.py` | Kafka → transform → Postgres (race results) |
| `spark/jobs/transform_pit_stops.py` | Pit stop ETL |
| `spark/jobs/transform_weather.py` | Weather ETL (**untracked/new**) |
| `spark/jobs/transform_telemetry.py` | Telemetry ETL |
| `spark/utils/spark_session.py` | Spark session factory |
| `spark/utils/postgres.py` | `append_new_rows` idempotent JDBC writer (**untracked/new**) |
| `airflow/dags/f1_pipeline_dag.py` | Manual-trigger DAG: producer → spark ETLs |
| `postgres/init.sql` | Star schema (dims + facts) + analytical views |
| `streamlit/app.py` | 4-page dashboard (standings, pit strategy, driver compare, pipeline info) |

## Data model (star schema, Kimball)

- **Dims**: `dim_driver`, `dim_circuit` (UNIQUE year,round), `dim_team`,
  `dim_tyre` (seeded).
- **Facts**: `fact_race_result` (UNIQUE year,round,driver_id), `fact_pit_stop`
  (UNIQUE year,round,driver_id,lap_number), `fact_weather`.
- **Views** (Streamlit reads only these + facts): `vw_driver_standings`,
  `vw_team_standings`, `vw_pit_stop_strategy`.
- Data covered: **2023 (22 GP) and 2024 (23 GP)** seasons.

## Key design patterns (preserve these)

- **Idempotency**: UNIQUE constraints in Postgres + `dropDuplicates` in Spark +
  `append_new_rows` (left-anti join against existing keys) → pipeline is
  re-runnable without duplicates.
- **Dual Kafka listeners**: `kafka:29092` internal (containers), `localhost:9092`
  external (host). Spark/producer use the internal one.
- **FastF1 cache** at `/tmp/fastf1_cache` avoids re-downloading.
- **Analytical logic lives in Postgres views**; Streamlit only reads. Keep it that way.
- **Spark jobs run in batch** (`spark.read`, earliest→latest offsets), not true
  streaming — intentional for a portfolio/local setup.

## Running locally

```bash
cp .env.example .env          # POSTGRES_USER/PASSWORD/DB + Airflow keys
docker compose up --build -d
docker compose ps
```

| Interface | URL |
|-----------|-----|
| Streamlit | http://localhost:8501 |
| Airflow | http://localhost:8080 (admin/admin) |
| Spark Master UI | http://localhost:8081 |

Pipeline is triggered manually: run the Airflow DAG `f1_pipeline`, or run the
producer then `spark-submit` the transform jobs. Producer supports
`--year --round` to target a single GP, or a full reload with no args.

## Uncommitted work in progress (as of this writing)

Modified: `airflow/Dockerfile`, `airflow/dags/f1_pipeline_dag.py`,
`docker-compose.yml`, `producer/producer.py`, both Spark transform jobs,
`streamlit/app.py`. New untracked: `spark/jobs/transform_weather.py`,
`spark/utils/postgres.py`. The weather domain and the shared `append_new_rows`
writer are being wired in.

## Conventions

- French for user-facing text, comments, and docstrings.
- Match the existing idiom when editing (logging style, section-divider comments
  `# ── … ──`, type hints).
- Don't commit or push unless asked. `.env` is real secrets — never commit it;
  `.env.example` is the template.
- `.venv/` is a local Windows virtualenv — ignore it, don't edit anything under it.

## Environment

- Windows 11, PowerShell primary shell. Docker Desktop for the stack.
- Local Python venv at `.venv` (Python 3.12).
