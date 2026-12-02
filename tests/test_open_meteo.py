from datetime import date

import httpx
import pytest
from pydantic import ValidationError

from ingestion.cities import load_cities
from ingestion.open_meteo import OpenMeteoResponseError, fetch_weather, parse_open_meteo_payload
from tests.conftest import load_fixture

START, END = date(2025, 1, 1), date(2025, 1, 7)
FIXTURE = "open_meteo_nukus_2025-01-01_2025-01-07.json"


def test_turns_columns_into_one_row_per_day():
    days = parse_open_meteo_payload(load_fixture(FIXTURE), "nukus", START, END)

    assert len(days) == 7
    assert days[0].city_id == "nukus"
    assert days[0].weather_date == START
    assert days[0].temp_max_c == 3.4
    assert days[0].temp_min_c == -1.8
    assert days[-1].weather_date == END


def test_accepts_missing_values_as_none():
    payload = load_fixture(FIXTURE)
    payload["daily"]["precipitation_sum"][2] = None

    days = parse_open_meteo_payload(payload, "nukus", START, END)

    assert days[2].precipitation_mm is None


def test_rejects_columns_of_different_lengths():
    payload = load_fixture(FIXTURE)
    payload["daily"]["temperature_2m_max"].pop()

    with pytest.raises(ValidationError, match="different lengths"):
        parse_open_meteo_payload(payload, "nukus", START, END)


def test_rejects_a_response_for_the_wrong_dates():
    with pytest.raises(OpenMeteoResponseError):
        parse_open_meteo_payload(load_fixture(FIXTURE), "nukus", START, date(2025, 1, 8))


def test_fetch_sends_city_coordinates_and_tashkent_timezone(make_client):
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.params)
        return httpx.Response(200, json=load_fixture(FIXTURE))

    result = fetch_weather(load_cities()["nukus"], START, END, make_client(handler))

    params = seen[0]
    assert params["latitude"] == "42.46"
    assert params["longitude"] == "59.61"
    assert params["start_date"] == "2025-01-01"
    assert params["end_date"] == "2025-01-07"
    assert params["timezone"] == "Asia/Tashkent"
    assert len(result.days) == 7


def test_end_before_start_fails_without_calling_the_api(make_client):
    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError("the API should not be called")

    with pytest.raises(ValueError):
        fetch_weather(load_cities()["nukus"], END, START, make_client(handler))


def test_cities_file_has_five_cities():
    assert list(load_cities()) == ["tashkent", "nukus", "samarkand", "bukhara", "fergana"]
