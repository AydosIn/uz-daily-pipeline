# Data rules and decisions

The rules the pipeline follows, why, and where each one is implemented.
Evidence comes from real API calls made on 2026-12-02.

| # | Rule | Implemented in |
| --- | --- | --- |
| 1 | One partition = one source + one date | `ingestion/partitions.py` |
| 2 | "Today" means today in Tashkent | `ingestion/partitions.py` |
| 3 | Load from 2024-01-01; no future CBU dates; weather only for finished days | `ingestion/partitions.py` |
| 4 | Fetch CBU for every calendar day and trust the date it returns | `ingestion/partitions.py`, `fct_exchange_rate_daily` |
| 5 | Divide by `Nominal` to get UZS per 1 unit | `stg_cbu__rates` |
| 6 | Reload the last 7 days of weather on every run | `ingestion/partitions.py` |
| 7 | Loads overwrite a partition, so reruns are safe | `ingestion/db.py` |
| 8 | Raw data is stored exactly as received | `ingestion/db.py`, `sql/init/02_raw_tables.sql` |
| 9 | Missing weather values stay NULL, never 0 | `ingestion/schemas.py`, `stg_open_meteo__daily` |
| 10 | Max 1 CBU request per second; retry only what waiting can fix | `ingestion/http.py`, backfill (Part 6) |
| 11 | Incremental facts use a load-time watermark | `fct_exchange_rate_daily`, `fct_weather_daily` |
| 12 | dbt runs when raw data changes, not at a fixed time | `orchestration/schedules.py`, `orchestration/dbt_assets.py` |
| 13 | Concurrency pools keep API calls polite during backfills | `orchestration/raw_assets.py`, `orchestration/dagster.yaml` |
| 14 | Error stops the line, warn tells a human | dbt tests, `orchestration/checks.py`, `orchestration/alerts.py` |
| 15 | Freshness and raw tables are checked on a clock | `orchestration/schedules.py` (`data_quality_job`) |
| 16 | The dashboard reads only `marts`, as a read-only role, defined in code | `dashboard/`, `metabase_reader` role |

---

## 1. One partition = one source + one date

**Decision.** The unit of work is "CBU for 2025-01-14" or "Nukus weather for 2025-01-14".
Each one can be loaded, reloaded or backfilled on its own.

**Why.** If a run fails on one day, only that day is retried. A 2-year backfill is just
~730 small, independent jobs. Dagster (Part 6) shows each partition as green or red.

**Keys.** CBU raw: `requested_date`. Weather raw: `city_id` + `weather_date`.

## 2. "Today" means today in Tashkent

**Problem.** Servers usually run in UTC. Tashkent is UTC+5, so between 00:00 and 05:00
Tashkent time a UTC clock still shows yesterday.

**Decision.** All "today" logic uses `Asia/Tashkent` (`today_in_tashkent()`), and Open-Meteo
days are requested with `timezone=Asia/Tashkent`.

## 3. Valid date range

- **History starts 2024-01-01** (`FIRST_DATE`).
- **No future CBU dates.** CBU does not fail on them: asking for 2035-01-01 returned the
  rate dated 03.12.2026 with HTTP 200. Without this rule we would store fake future rates.
- **Weather only for finished days.** Open-Meteo returns values for today, but today is not
  over. The newest weather partition is yesterday.

## 4. Fetch CBU for every calendar day, trust the returned date

**Evidence.**

| Asked for | CBU returned rate dated | Why |
| --- | --- | --- |
| Mon 2024-12-30 to Thu 2025-01-02 | 27.12.2024 | New Year holidays: one rate held for 6 days |
| Sat 2025-01-04 | 04.01.2025 | A working Saturday: it has its own rate |
| Sun 2025-01-05 | 04.01.2025 | Weekend |
| Sun 2025-01-12 | 10.01.2025 | Weekend |
| Fri 2025-03-21 to Sun 03-23 | 20.03.2025 | Navruz + weekend |
| Mon 2025-03-31 | 28.03.2025 | Ramadan Hayit |

**Decision.** Never hardcode weekends or holidays. Fetch every calendar day. CBU's answer for
day D is the rate valid on day D, so it already does the "carry forward" for us.
Store both dates:

- `requested_date`: the day we asked for (the partition).
- `rate_date`: the date in the response (when this rate was set).
- `is_carried_forward = rate_date < requested_date` (derived in Part 5).

**Rejected.** Skipping weekends: breaks on working Saturdays and misses holidays.
Re-implementing the calendar in SQL: duplicates logic the source already owns.

**Change from the PRD.** The PRD planned to dedupe by `rate_date` and forward-fill in SQL.
That is not needed: one partition per calendar day already gives one row per day.
If a partition is missing, the "no missing days" test (Part 7) fails and a backfill fixes it.

## 5. Nominal

**Evidence.** IDR, IRR and VND have `"Nominal": "10"`: the rate is for 10 units
(`10 IDR = 7.97 UZS`, so `1 IDR = 0.797 UZS`).

**Decision.** Staging computes `rate_per_unit = rate / nominal` as `NUMERIC` (never float).
Raw keeps both original fields.

## 6. Late-arriving weather

**Evidence.** Open-Meteo's ERA5 data arrives about 5 days late
([docs](https://open-meteo.com/en/docs/historical-weather-api)). Until then it serves
preliminary values that can change.

**Decision.** Each daily run reloads the last 7 finished days (`weather_window()`), a 2-day
margin over the 5-day delay. Because loads overwrite (rule 7), this is safe.

## 7. Idempotent loads

**Decision.** Loading a partition is one transaction: delete that partition's rows, insert
the new ones, commit. A rerun gives the same rows, never duplicates. A crash mid-way rolls
back and leaves the old data.

**Rejected.** Plain `INSERT` (duplicates on rerun). "Skip if exists" (can never correct a
day, which rule 6 needs).

## 8. Raw stays raw

**Decision.** Raw tables hold the API response exactly as received (`jsonb`) plus
`requested_date`, `fetched_at` and `run_id`. All cleaning happens in dbt.

**Why.** A parsing bug is fixed by changing SQL and rebuilding, not by calling the API
again for 2 years of dates.

**Weather is split per day.** One Open-Meteo response covers a date range, but the partition
is one city + one day. So each response is cut into one row per day. The cut is lossless:
each row keeps that day's values exactly as received plus the response metadata
(coordinates, timezone, units).

**Primary keys back it up.** `raw.cbu_rates` has `PRIMARY KEY (requested_date)` and
`raw.open_meteo_daily` has `PRIMARY KEY (city_id, weather_date)`. Even if the Python code had
a bug, Postgres would refuse a duplicate.

## 9. Missing values are NULL, not 0

**Decision.** If Open-Meteo sends `null`, we store NULL. `0 mm` means "it did not rain";
NULL means "we don't know". Treating them as the same would corrupt averages.

## 10. Be polite to the APIs

- **CBU:** at most 1 request per second during backfills. Rapid calls on 2026-12-02 started
  failing and worked again when slowed down. Backfill of 2 years ≈ 730 calls ≈ 12 minutes.
- **Open-Meteo:** one call per city per range, so a full backfill is 5 calls (limit 10,000/day).
- **Retries** (Part 2): timeouts, 5xx and 429 are retried with 1/2/4 s backoff; other 4xx fail at once.

## 11. Incremental facts use a load-time watermark

**Decision.** The fact tables are dbt `incremental` models. Each build only processes rows
whose `fetched_at` is newer than the newest `fetched_at` already in the table, and replaces
them by their unique key (`delete+insert`).

**Why load time, not date.** A filter like "the last 7 days" would miss a backfill of 2024
or a reload of an old day. Filtering on when a row was loaded catches every new or reloaded
row, whatever its date.

**The day after.** `change_pct_vs_prev_day` depends on the previous day. When a day is
reloaded, the next day is reprocessed too (`prev_fetched_at` in the filter).

**Checked.** After reloading 2025-01-04, the incremental build processed 148 rows
(04 and 05 January). Its result matched a `--full-refresh` rebuild exactly (same row count and hash).

## 12. dbt runs when raw data changes, not at a fixed time

**Decision.** The raw assets run on a 10:00 schedule. dbt has no schedule: every dbt model has
an automation condition (`eager`), and a sensor launches `dbt build` once raw data has been
updated and nothing upstream is still running.

**Why.** A fixed "dbt at 10:30" breaks when a load takes longer than expected, and does
nothing after a manual reload or a backfill. Event-driven dbt handles all three.

**One change to `eager`.** It normally waits until no upstream partition is missing. With one
partition per day since 2024, a single missing old day would block dbt forever. That rule is
removed; missing days are caught by tests instead (rule 15).

**Fixed `dim_date` range.** `dim_date` has no upstream data, so it is never rebuilt
automatically. It is generated through 2030-12-31 instead of "to today", so new days always
find their date.

## 13. Concurrency pools keep API calls polite

**Decision.** `raw/cbu_rates` is in pool `cbu_api`, the weather asset in `open_meteo_api`, dbt
in `dbt`. Every pool has limit 1 (`dagster.yaml`). The CBU backfill is split into 31-day runs
(`BackfillPolicy.multi_run`); the weather backfill is one run (`single_run`), because one call
per city returns any date range.

**Why.** A backfill creates many runs and Dagster may start 4 at a time. Without the pool,
4 runs would call CBU in parallel, breaking rule 10. The `dbt` pool stops two builds from
writing the same tables at once.

## 14. Error stops the line, warn tells a human

**Decision.** A check is *error* when the data is certainly wrong: a missing day, a duplicate,
a negative rate, a temperature of 80 °C. It fails the run and sends a loud Telegram alert. A
check is *warn* when the data is unusual but can be real: USD moving 5 % in a day, a CBU
response with fewer currencies, today's rate one day late, no new rate for 7+ days. It
sends a silent alert and the pipeline keeps going.

**Why.** If warnings stop the pipeline, people turn the checks off. If errors only warn, bad
data reaches the dashboard. Thresholds come from the real data (2024-01-01 to 2026-12-03):

- Every CBU response had 74 currencies, so fewer than 70 means a broken response.
- The longest gap between two CBU rates was 6 days (New Year 2025), so 7+ days means "stuck".
- USD, EUR and RUB moved more than 2 % on 41 days but more than 5 % only 3 times (all RUB).
  Other currencies are not checked: LBP moved more than 5 % on 34 days, SYP once by 9,490 %.
- The big-move check looks at the last 7 days only, so a real move warns for a week, not forever.

## 15. Freshness and raw tables are checked on a clock

**Decision.** `data_quality_job` runs at 11:00 Tashkent, one hour after the loads. It runs every
check on the raw assets: the Python freshness checks and the dbt source tests.

**Why.** A check that runs "after the load" never runs if the load never happened, so freshness
needs its own clock. The raw tables also need it: the automatic dbt run only tests models, and
the incremental facts keep old days, so a deleted raw day passed every test. This was found
by deleting a day on purpose; the 11:00 job now catches it. dbt source tests become Dagster
checks only with `enable_source_tests_as_checks=True` (off by default).

## 16. The dashboard reads only `marts`, as a read-only role, defined in code

**Decision.** Metabase connects as `metabase_reader`, which can only `SELECT` from `marts`
(raw and staging: permission denied; writes: permission denied). Every question is SQL in
`dashboard/questions/`, and `dashboard/setup.py` creates the cards and the dashboard through
Metabase's API. Metabase keeps its own data in a separate `metabase` database.

**Why.**
- `marts` is the contract with consumers. Staging and raw may change shape; a dashboard built
  on them would break silently. The role makes the rule impossible to break by accident.
- A BI tool should never be able to change data, even if someone writes a `DELETE` in it.
- Dashboards built by clicking cannot be reviewed or rebuilt. As code, a chart change goes
  through a pull request, and a fresh `docker compose up` gives the same dashboard.
- `ALTER DEFAULT PRIVILEGES` gives the role every new `marts` table too, because dbt drops and
  recreates tables on each build.

**Chart choice.** RUB (~150 UZS) has its own chart. On USD's axis it is a flat line; on a second
axis its line crosses USD and EUR, which suggests a relationship that is not there. Rate axes
do not start at 0, which would squeeze a 10 % move into a thin strip.

## Open questions for later parts

- None open. (Long CBU gaps are now rule 14.)
