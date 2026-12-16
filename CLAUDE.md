# CLAUDE.md

Thai PM2.5 lakehouse on Databricks: Air4Thai hourly API + Open-Meteo (CAMS model) -> Bronze -> Silver -> Gold, deployed as a Databricks Asset Bundle. README.md has the architecture, tables and data-quality findings; read it before changing table grain or joins.

## Layout

- `src/notebooks/0N_*.py`: Databricks source notebooks (cells split by `# COMMAND ----------`, SQL cells as `# MAGIC %sql`). Numbered in pipeline order; `00_setup` is one-time.
- `src/demo/99_demo_scd2.py`: manual SCD2 demo; loads 05 with `$run_stream="false"` so it never touches the real stream.
- `resources/*.yml`: one bundle resource per file (jobs, dashboard, alert). `databricks.yml`: targets `dev` (catalog `air_quality_dev`, schedules paused) and `prod` (`air_quality`).
- `tests/`: pytest on local PySpark + Delta. `notebook_loader.load_definitions()` runs only imports, UPPER_CASE constants and defs from a notebook; `sql_cells()` returns its `%sql` cells so Gold SQL is tested verbatim.

## Commands

```bash
pip install -r requirements-dev.txt     # needs Java 17 (JAVA_HOME) for Spark
pytest -q                               # ~2-3 min; first run downloads Delta jars
databricks bundle validate --strict -t dev
databricks bundle deploy -t dev         # then: databricks bundle run -t dev <job>
databricks bundle deploy -t prod        # prod only after dev runs clean
```

CI (`.github/workflows/ci.yml`) runs pytest; bundle validate/deploy runs only when the `DATABRICKS_HOST` / `DATABRICKS_TOKEN` secrets exist (not set today, so prod is deployed by hand).

## Rules that are easy to break

- Every notebook reads the `catalog` widget; never hardcode `air_quality`.
- Times are Thai local `TIMESTAMP_NTZ`. For "now in Bangkok" use `convert_timezone('Asia/Bangkok', current_timestamp())`; `from_utc_timestamp(current_timestamp(), ...)` is only right when the session TZ is UTC.
- ANSI is on (Spark 4 / serverless): parse source strings with `try_cast` / `try_to_timestamp`, never plain `cast`, or one bad value fails the batch.
- Silver `aqi_hourly`: first fetch wins (`MERGE ... WHEN MATCHED AND s.fetched_at < t.fetched_at`). Keep it order-independent.
- `dim_station` is SCD2; `valid_from` is the fetch time of the file that first showed a version. Gold joins readings on `fetched_at`, model data on `measured_at`. `prepare_stations` keeps every version in a batch (gaps-and-islands) and `upsert_dim_station` merges runs in order.
- `gold.pm25_station_daily` grain is one row per (station_id, measured_date). `exceeds_standard` compares the rounded average (37.5 µg/m³, Thai 24h standard).
- Open-Meteo watermark is per station (`plan_fetch_ranges`); `end_date` is clamped to yesterday.
- `dim_date` installs the latest `holidays` with categories public + government; group weeks by (`iso_year`, `iso_week`).
- TLS: Air4Thai omits its intermediate cert. `INTERMEDIATES` pins Let's Encrypt YR1-YR3 + Root YR by SHA-256 in both `00_setup` and `01_ingest` (a test checks they match). Never use `verify=False`.
- Code comments and notebook text are in Thai; keep that style.
- Bronze is append-only; re-running ingest adds a file and Silver dedups it.
