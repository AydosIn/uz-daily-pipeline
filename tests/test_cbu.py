from datetime import date
from decimal import Decimal

import httpx
import pytest
from pydantic import ValidationError

from ingestion.cbu import CbuResponseError, fetch_cbu_rates, parse_cbu_payload
from tests.conftest import load_fixture


def test_parses_a_real_response():
    rates = parse_cbu_payload(load_fixture("cbu_all_2025-01-14.json"), date(2025, 1, 14))
    by_code = {r.currency_code: r for r in rates}

    assert len(rates) == 74
    assert by_code["USD"].rate == Decimal("12972.08")
    assert by_code["USD"].rate_date == date(2025, 1, 14)
    assert by_code["USD"].nominal == 1


def test_some_currencies_are_quoted_per_10_units():
    rates = parse_cbu_payload(load_fixture("cbu_all_2025-01-14.json"), date(2025, 1, 14))
    per_ten = sorted(r.currency_code for r in rates if r.nominal == 10)

    assert per_ten == ["IDR", "IRR", "VND"]


def test_a_day_without_a_new_rate_returns_the_last_rate():
    """Sunday 2025-01-12: no new rate, so CBU answers with Friday's (still valid) rate."""
    rates = parse_cbu_payload(load_fixture("cbu_all_2025-01-12.json"), date(2025, 1, 12))

    assert {r.rate_date for r in rates} == {date(2025, 1, 10)}


def test_some_saturdays_have_their_own_rate():
    """Saturday 2025-01-04 was a working day. This is why we never hardcode weekends."""
    rates = parse_cbu_payload(load_fixture("cbu_all_2025-01-04.json"), date(2025, 1, 4))

    assert {r.rate_date for r in rates} == {date(2025, 1, 4)}


def test_rejects_a_rate_that_is_not_a_number():
    payload = load_fixture("cbu_all_2025-01-14.json")
    payload[0]["Rate"] = "not-a-number"

    with pytest.raises(ValidationError):
        parse_cbu_payload(payload, date(2025, 1, 14))


def test_rejects_an_empty_response():
    with pytest.raises(CbuResponseError):
        parse_cbu_payload([], date(2025, 1, 14))


def test_rejects_mixed_dates():
    payload = load_fixture("cbu_all_2025-01-14.json")
    payload[1]["Date"] = "13.01.2025"

    with pytest.raises(CbuResponseError, match="different dates"):
        parse_cbu_payload(payload, date(2025, 1, 14))


def test_rejects_rates_dated_after_the_requested_day():
    with pytest.raises(CbuResponseError, match="later date"):
        parse_cbu_payload(load_fixture("cbu_all_2025-01-14.json"), date(2025, 1, 13))


def test_fetch_calls_the_right_url_and_keeps_the_raw_payload(make_client):
    payload = load_fixture("cbu_all_2025-01-14.json")
    seen_urls = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        return httpx.Response(200, json=payload)

    result = fetch_cbu_rates(date(2025, 1, 14), make_client(handler))

    assert seen_urls == ["https://cbu.uz/en/arkhiv-kursov-valyut/json/all/2025-01-14/"]
    assert result.payload == payload
    assert len(result.rates) == 74
