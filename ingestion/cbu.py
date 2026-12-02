"""Fetch official exchange rates from the Central Bank of Uzbekistan (CBU).

Run it:  uv run python -m ingestion.cbu --date 2025-01-14
"""

import argparse
from dataclasses import dataclass
from datetime import date
from typing import Any

import httpx
from pydantic import TypeAdapter

from ingestion.http import get_json, make_client
from ingestion.partitions import check_cbu_date, today_in_tashkent
from ingestion.schemas import CbuRate

# Returns every currency for one date.
CBU_URL = "https://cbu.uz/en/arkhiv-kursov-valyut/json/all/{day}/"

_rates_adapter = TypeAdapter(list[CbuRate])


class CbuResponseError(ValueError):
    """The API answered, but the answer does not make sense."""


@dataclass(frozen=True)
class CbuFetch:
    requested_date: date
    # Exactly what the API sent. The raw layer stores this (Part 4).
    payload: list[dict[str, Any]]
    # The same data, validated and typed.
    rates: list[CbuRate]


def parse_cbu_payload(payload: Any, requested_date: date) -> list[CbuRate]:
    """Validate a CBU response. Raises if anything is off."""
    if not isinstance(payload, list) or not payload:
        raise CbuResponseError("expected a non-empty JSON list of rates")

    rates = _rates_adapter.validate_python(payload)

    rate_dates = {r.rate_date for r in rates}
    if len(rate_dates) != 1:
        raise CbuResponseError(f"rates have different dates: {sorted(rate_dates)}")
    (rate_date,) = rate_dates
    # Earlier is normal (weekends, holidays). Later would mean the API is confused.
    if rate_date > requested_date:
        raise CbuResponseError(f"asked for {requested_date}, got rates for later date {rate_date}")

    codes = [r.currency_code for r in rates]
    if len(codes) != len(set(codes)):
        raise CbuResponseError("the same currency appears twice")

    return rates


def fetch_cbu_rates(day: date, client: httpx.Client) -> CbuFetch:
    payload = get_json(client, CBU_URL.format(day=day.isoformat()))
    rates = parse_cbu_payload(payload, requested_date=day)
    return CbuFetch(requested_date=day, payload=payload, rates=rates)


def main(argv: list[str] | None = None) -> None:
    today = today_in_tashkent()
    parser = argparse.ArgumentParser(description="Fetch CBU exchange rates for one date.")
    parser.add_argument("--date", type=date.fromisoformat, default=today, help="YYYY-MM-DD, default today")
    parser.add_argument("--show", nargs="*", default=["USD", "EUR", "RUB"], help="currencies to print")
    args = parser.parse_args(argv)
    check_cbu_date(args.date, today)

    with make_client() as client:
        result = fetch_cbu_rates(args.date, client)

    rate_date = result.rates[0].rate_date
    print(f"Asked for {args.date}, CBU returned {len(result.rates)} rates valid on {rate_date}")
    if rate_date != args.date:
        print("  (no new rate that day: weekend or holiday, the last rate is still valid)")
    for r in result.rates:
        if r.currency_code in args.show:
            print(f"  {r.nominal:>3} {r.currency_code} = {r.rate:>12} UZS")


if __name__ == "__main__":
    main()
