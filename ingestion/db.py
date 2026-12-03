"""Write fetched data into the raw layer.

Every write replaces one partition inside one transaction:
    BEGIN -> DELETE the partition's rows -> INSERT the new rows -> COMMIT
If anything fails before COMMIT, Postgres rolls back and the old rows stay.
Running the same write twice gives the same result (idempotent).
"""

from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

from ingestion.cbu import CbuFetch
from ingestion.open_meteo import WeatherFetch
from ingestion.settings import ROOT, DbSettings

INIT_SQL_DIR = ROOT / "sql" / "init"


@dataclass(frozen=True)
class WriteResult:
    deleted: int
    inserted: int


def connect(settings: DbSettings | None = None, dbname: str | None = None) -> psycopg.Connection:
    """Autocommit mode: nothing is held open by accident.

    Each `with conn.transaction():` block below is then one real transaction.
    """
    settings = settings or DbSettings()
    return psycopg.connect(settings.conninfo(dbname), autocommit=True)


def run_init_sql(conn: psycopg.Connection) -> list[str]:
    """Run every file in sql/init/ in order. All of them are safe to rerun."""
    files = sorted(INIT_SQL_DIR.glob("*.sql"))
    with conn.transaction():
        for path in files:
            conn.execute(path.read_text(encoding="utf-8"))
    return [path.name for path in files]


def write_cbu_partition(
    conn: psycopg.Connection, fetch: CbuFetch, run_id: str, fetched_at: datetime
) -> WriteResult:
    """Replace the CBU partition for fetch.requested_date."""
    with conn.transaction():
        deleted = conn.execute(
            "DELETE FROM raw.cbu_rates WHERE requested_date = %s",
            (fetch.requested_date,),
        ).rowcount
        conn.execute(
            """
            INSERT INTO raw.cbu_rates (requested_date, payload, fetched_at, run_id)
            VALUES (%s, %s, %s, %s)
            """,
            (fetch.requested_date, Jsonb(fetch.payload), fetched_at, run_id),
        )
    return WriteResult(deleted=deleted, inserted=1)


def split_weather_payload(payload: dict[str, Any]) -> dict[date, dict[str, Any]]:
    """Cut an Open-Meteo response (columns for a date range) into one payload per day.

    Lossless: each day keeps its own values exactly as received, plus the response
    metadata (coordinates, timezone, units). Joining the days back gives the original.
    """
    daily = payload["daily"]
    metadata = {key: value for key, value in payload.items() if key != "daily"}
    return {
        date.fromisoformat(day): {
            **metadata,
            "daily": {column: values[i] for column, values in daily.items()},
        }
        for i, day in enumerate(daily["time"])
    }


def write_weather_partition(
    conn: psycopg.Connection, fetch: WeatherFetch, run_id: str, fetched_at: datetime
) -> WriteResult:
    """Replace the weather partitions for one city over fetch.start_date..fetch.end_date."""
    per_day = split_weather_payload(fetch.payload)
    rows = [(fetch.city_id, day, Jsonb(payload), fetched_at, run_id) for day, payload in per_day.items()]

    with conn.transaction():
        deleted = conn.execute(
            """
            DELETE FROM raw.open_meteo_daily
            WHERE city_id = %s AND weather_date BETWEEN %s AND %s
            """,
            (fetch.city_id, fetch.start_date, fetch.end_date),
        ).rowcount
        with conn.cursor() as cur:
            cur.executemany(
                """
                INSERT INTO raw.open_meteo_daily (city_id, weather_date, payload, fetched_at, run_id)
                VALUES (%s, %s, %s, %s, %s)
                """,
                rows,
            )
    return WriteResult(deleted=deleted, inserted=len(rows))


def raw_status(conn: psycopg.Connection) -> list[dict[str, Any]]:
    """Row counts per raw table. `rows == partitions` means no duplicates."""
    cbu = conn.execute(
        """
        SELECT count(*), count(DISTINCT requested_date), min(requested_date), max(requested_date)
        FROM raw.cbu_rates
        """
    ).fetchone()
    weather = conn.execute(
        """
        SELECT count(*), count(DISTINCT (city_id, weather_date)), min(weather_date), max(weather_date),
               count(DISTINCT city_id)
        FROM raw.open_meteo_daily
        """
    ).fetchone()
    return [
        {"table": "raw.cbu_rates", "rows": cbu[0], "partitions": cbu[1], "first": cbu[2], "last": cbu[3]},
        {
            "table": "raw.open_meteo_daily",
            "rows": weather[0],
            "partitions": weather[1],
            "first": weather[2],
            "last": weather[3],
            "cities": weather[4],
        },
    ]
