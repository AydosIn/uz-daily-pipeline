# uz-daily-pipeline

A daily batch pipeline that loads official UZS exchange rates from the Central Bank of Uzbekistan and weather for five Uzbek cities from Open-Meteo into a Postgres warehouse.

Work in progress, built part by part.

![The Metabase dashboard](docs/dashboard.png)

## Run it

Needs Docker and [uv](https://docs.astral.sh/uv/).

```bash
cp .env.example .env        # then change the passwords
uv sync                     # creates .venv with Python 3.12
docker compose up -d        # starts Postgres on localhost:5434
docker compose exec postgres psql -U pipeline -d warehouse -c '\dn'
```

The last command should list the `raw`, `staging` and `marts` schemas.

## Run the whole pipeline (Dagster)

```bash
docker compose up -d --build     # Postgres, Dagster, Metabase
open http://localhost:3001       # Dagster UI
open http://localhost:3002       # dashboard (log in with METABASE_ADMIN_EMAIL / _PASSWORD)
```

Every day at 10:00 Tashkent time:

1. `cbu_daily_job` loads today's CBU rates.
2. `weather_daily_job` reloads the last 7 finished days of weather, in one run.
3. The `dbt_after_raw_loads` sensor sees new raw data and runs `dbt build` (models + tests).
4. At 11:00, `data_quality_job` checks the raw tables: freshness and no missing days.

**Backfill:** in the UI open an asset (`raw/cbu_rates` or `raw/open_meteo_daily`), click
*Materialize* and pick a date range or *All partitions*. CBU is split into runs of 31 days;
weather loads any range in one run (5 API calls).

| Asset | Partitions | Runs |
| --- | --- | --- |
| `raw/cbu_rates` | daily, 2024-01-01 to today | 10:00 daily; backfills in 31-day runs; pool `cbu_api` (1 at a time) |
| `raw/open_meteo_daily` | daily, 2024-01-01 to yesterday | 10:00 daily for the last 7 days; any range in one run |
| dbt models (8) + their tests | none (incremental) | automatically after raw data changes |

## Dashboard (Metabase)

http://localhost:3002, collection *uz-daily-pipeline*. It reads live from `marts`, so it shows
new data as soon as the daily dbt run finishes. One *Period* filter (default: last 365 days)
drives every chart.

| Card | SQL |
| --- | --- |
| Hours since last load (stalest source; under 24 is healthy) | `dashboard/questions/data_freshness.sql` |
| USD and EUR in UZS | `dashboard/questions/usd_eur.sql` |
| RUB in UZS | `dashboard/questions/rub.sql` |
| Weekly average temperature by city | `dashboard/questions/temperature_by_city.sql` |

**Dashboard as code.** The `dashboard-init` service runs `dashboard/setup.py` on every
`docker compose up`: it creates the admin user, a read-only database role, the warehouse
connection, the questions and the dashboard. Change the SQL or `dashboard/spec.py`, then rerun:

```bash
uv run python -m dashboard.setup     # safe to rerun: updates by name, never duplicates
```

Changes made by clicking in Metabase are overwritten by the next run.

## Data quality and alerts

| Check | Where | Fails when | Severity |
| --- | --- | --- | --- |
| `fresh` (CBU) | `orchestration/checks.py` | today's rates are missing at 11:00 | 1 day: warn, 2+: error |
| `fresh` (weather) | `orchestration/checks.py` | yesterday's weather is missing | 1 day: warn, 2+: error |
| `rate_not_stuck` | `orchestration/checks.py` | CBU set no new rate for more than 7 days | warn |
| `no_missing_days` | dbt generic test | a day (per city for weather) has no row, raw and marts | error |
| `assert_cbu_full_response` | dbt singular test | a CBU day has fewer than 70 currencies | warn |
| value ranges | dbt (`dbt_utils`) | rate <= 0, temperature outside -40..55 °C, rain < 0, max < min | error |
| big USD/EUR/RUB move | dbt (`dbt_utils`) | more than 5 % in one day, last 7 days | warn |

**Alerts.** Two sensors send a Telegram message:

- `telegram_on_run_failure`: a run failed (an API is down, a test with severity *error* failed).
- `telegram_on_failed_checks`: a run succeeded but some checks failed. Warnings only = silent message.

Every message names the job, the partition, the failed checks and links to the run.

**Set up Telegram** (optional; without it, alerts go to the Dagster log):

1. In Telegram, message [@BotFather](https://t.me/BotFather), send `/newbot`, copy the token.
2. Send any message to your new bot, then open
   `https://api.telegram.org/bot<TOKEN>/getUpdates` and copy `"chat":{"id": ...}`.
3. Put both in `.env` (`TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`), then
   `docker compose up -d --force-recreate dagster-webserver dagster-daemon`.

## Load data by hand (without Dagster)

```bash
uv run python -m ingestion.load setup                                   # create raw tables (safe to rerun)
uv run python -m ingestion.load cbu --start 2025-01-01 --end 2025-01-07 # CBU rates, 1 request/second
uv run python -m ingestion.load weather                                 # all cities, last 7 finished days
uv run python -m ingestion.load status                                  # rows == partitions means no duplicates
uv run pytest                                                           # tests (DB tests use a separate warehouse_test database)
```

## Transform with dbt

dbt turns the raw JSON into clean tables. Run it from the `warehouse/` folder; `--env-file` passes the database settings from `.env`.

```bash
cd warehouse
uv run --env-file ../.env dbt deps     # once: installs dbt_utils
uv run --env-file ../.env dbt build    # seeds, models and tests, in dependency order
uv run --env-file ../.env dbt build --full-refresh   # rebuild incremental tables from scratch
```

| Model | Schema | Grain (one row per) |
| --- | --- | --- |
| `stg_cbu__rates` | staging (view) | requested date + currency |
| `stg_open_meteo__daily` | staging (view) | city + day |
| `dim_date` | marts | calendar day, 2024-01-01 to today |
| `dim_currency` | marts | currency |
| `dim_city` | marts | city (from `seeds/cities.csv`) |
| `fct_exchange_rate_daily` | marts (incremental) | day + currency |
| `fct_weather_daily` | marts (incremental) | day + city |

Only fetch and print, without the database:

```bash
uv run python -m ingestion.cbu --date 2025-01-14
uv run python -m ingestion.open_meteo --city nukus --start 2025-01-01 --end 2025-01-07
```

## Data rules

Full reasoning and evidence: [docs/decisions.md](docs/decisions.md).

1. One partition = one source + one date, so any day can be reloaded on its own.
2. "Today" is today in Tashkent (UTC+5), not the server's clock.
3. History starts 2024-01-01. No future CBU dates (CBU silently returns its latest rate for them). Weather only for finished days.
4. CBU is fetched for every calendar day. Weekends and holidays are never hardcoded: some Saturdays have their own rate.
5. Rates are divided by `Nominal` (IDR, IRR, VND are quoted per 10 units).
6. Every run reloads the last 7 days of weather, because Open-Meteo revises recent days.
7. Loads overwrite a partition, so reruns never create duplicates.

## Layout

| Path | What it is |
| --- | --- |
| `docker-compose.yml` | Postgres 16, the Dagster services (init, webserver, daemon), Metabase and `dashboard-init`. |
| `sql/init/` | Schemas and raw tables. Runs on a new database; `ingestion.load setup` reruns it safely. |
| `.env.example` | Settings template. Copy to `.env`. |
| `pyproject.toml` | Python project, managed with uv. |
| `ingestion/` | Fetch + validate API data. `http.py` (timeouts, retries), `schemas.py` (pydantic), `cbu.py`, `open_meteo.py`. |
| `orchestration/` | Dagster: `raw_assets.py` (partitioned raw assets), `dbt_assets.py`, `schedules.py` (jobs, schedules, automation sensor), `checks.py` (freshness), `alerts.py` (Telegram), `definitions.py`, `bootstrap.py` (init), `dagster.yaml` (instance settings). |
| `Dockerfile` | One image for the Dagster services (and `dashboard-init`). |
| `dashboard/` | Metabase as code: `spec.py` (cards, layout, filter), `questions/*.sql`, `setup.py` (creates it through the API). |
| `docs/dashboard.png` | Dashboard screenshot. |
| `ingestion/db.py` | Idempotent writes: delete + insert one partition per transaction. |
| `ingestion/load.py` | The load command: fetch, then write, one partition at a time. |
| `ingestion/settings.py` | Database settings from `.env`. |
| `ingestion/partitions.py` | Which dates may be loaded: Tashkent time zone, date range, weather reload window. |
| `docs/decisions.md` | The data rules, with evidence from the real APIs. |
| `warehouse/` | dbt project: `models/staging`, `models/marts`, `seeds/cities.csv` (the 5 cities, also read by Python), `tests/` (custom tests, incl. `generic/no_missing_days.sql`). |
| `tests/` | pytest. `fixtures/` holds real API responses, so tests run without internet. |

Weather data by [Open-Meteo.com](https://open-meteo.com/) (CC BY 4.0).
