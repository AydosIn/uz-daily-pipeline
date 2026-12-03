"""Idempotency: writing the same partition twice must never create duplicates."""

from datetime import UTC, date, datetime

import pytest

from ingestion.cbu import CbuFetch, parse_cbu_payload
from ingestion.db import run_init_sql, split_weather_payload, write_cbu_partition, write_weather_partition
from ingestion.open_meteo import WeatherFetch, parse_open_meteo_payload
from tests.conftest import load_fixture

T1 = datetime(2026, 12, 3, 10, 0, tzinfo=UTC)
T2 = datetime(2026, 12, 3, 11, 0, tzinfo=UTC)
WEATHER_FIXTURE = "open_meteo_nukus_2025-01-01_2025-01-07.json"


def cbu_fetch(day: date, fixture: str) -> CbuFetch:
    payload = load_fixture(fixture)
    return CbuFetch(requested_date=day, payload=payload, rates=parse_cbu_payload(payload, day))


def weather_fetch(start: date, end: date) -> WeatherFetch:
    """A slice of the saved Nukus response, as if the API had been asked for start..end."""
    full = load_fixture(WEATHER_FIXTURE)
    keep = [i for i, d in enumerate(full["daily"]["time"]) if start <= date.fromisoformat(d) <= end]
    full["daily"] = {col: [values[i] for i in keep] for col, values in full["daily"].items()}
    days = parse_open_meteo_payload(full, "nukus", start, end)
    return WeatherFetch(city_id="nukus", start_date=start, end_date=end, payload=full, days=days)


def count(db, table: str) -> int:
    return db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


# --- no database needed ---


def test_split_weather_payload_gives_one_payload_per_day():
    payload = load_fixture(WEATHER_FIXTURE)

    per_day = split_weather_payload(payload)

    assert len(per_day) == 7
    first = per_day[date(2025, 1, 1)]
    assert first["daily"] == {
        "time": "2025-01-01",
        "temperature_2m_max": 3.4,
        "temperature_2m_min": -1.8,
        "precipitation_sum": 0.0,
    }
    # Metadata is kept, so each row still says where and in which units.
    assert first["timezone"] == "Asia/Tashkent"
    assert first["daily_units"]["temperature_2m_max"] == "°C"


# --- database tests ---


def test_init_sql_can_run_twice(db):
    run_init_sql(db)
    run_init_sql(db)


def test_cbu_rerun_replaces_instead_of_duplicating(db):
    fetch = cbu_fetch(date(2025, 1, 14), "cbu_all_2025-01-14.json")

    first = write_cbu_partition(db, fetch, "run-1", T1)
    second = write_cbu_partition(db, fetch, "run-2", T2)

    assert (first.deleted, first.inserted) == (0, 1)
    assert (second.deleted, second.inserted) == (1, 1)
    assert count(db, "raw.cbu_rates") == 1
    run_id, fetched_at = db.execute("SELECT run_id, fetched_at FROM raw.cbu_rates").fetchone()
    assert (run_id, fetched_at) == ("run-2", T2)  # the newest load wins


def test_cbu_payload_is_stored_exactly_as_received(db):
    fetch = cbu_fetch(date(2025, 1, 14), "cbu_all_2025-01-14.json")
    write_cbu_partition(db, fetch, "run-1", T1)

    stored = db.execute("SELECT payload FROM raw.cbu_rates").fetchone()[0]

    assert stored == load_fixture("cbu_all_2025-01-14.json")


def test_cbu_days_are_separate_partitions(db):
    write_cbu_partition(db, cbu_fetch(date(2025, 1, 14), "cbu_all_2025-01-14.json"), "run-1", T1)
    write_cbu_partition(db, cbu_fetch(date(2025, 1, 12), "cbu_all_2025-01-12.json"), "run-1", T1)

    assert count(db, "raw.cbu_rates") == 2


def test_a_failed_write_keeps_the_old_data(db):
    good = cbu_fetch(date(2025, 1, 14), "cbu_all_2025-01-14.json")
    write_cbu_partition(db, good, "run-1", T1)
    # object() cannot be turned into JSON, so the INSERT fails after the DELETE ran.
    broken = CbuFetch(requested_date=good.requested_date, payload=[{"bad": object()}], rates=good.rates)

    with pytest.raises(TypeError):
        write_cbu_partition(db, broken, "run-2", T2)

    # The transaction rolled back: the DELETE was undone, the old row is still there.
    assert db.execute("SELECT run_id FROM raw.cbu_rates").fetchall() == [("run-1",)]


def test_weather_reload_overwrites_only_its_own_days(db):
    write_weather_partition(db, weather_fetch(date(2025, 1, 1), date(2025, 1, 7)), "run-1", T1)

    # The daily run reloads the last few days, overlapping what is already there.
    result = write_weather_partition(db, weather_fetch(date(2025, 1, 5), date(2025, 1, 7)), "run-2", T2)

    assert (result.deleted, result.inserted) == (3, 3)
    assert count(db, "raw.open_meteo_daily") == 7
    by_run = dict(db.execute("SELECT run_id, count(*) FROM raw.open_meteo_daily GROUP BY run_id").fetchall())
    assert by_run == {"run-1": 4, "run-2": 3}


def test_weather_cities_do_not_overwrite_each_other(db):
    nukus = weather_fetch(date(2025, 1, 1), date(2025, 1, 7))
    tashkent = WeatherFetch(
        city_id="tashkent",
        start_date=nukus.start_date,
        end_date=nukus.end_date,
        payload=nukus.payload,
        days=nukus.days,
    )

    write_weather_partition(db, nukus, "run-1", T1)
    write_weather_partition(db, tashkent, "run-1", T1)

    assert count(db, "raw.open_meteo_daily") == 14
