"""A failing day must not stop or undo the other days."""

from datetime import date

import httpx

from ingestion.load import load_cbu
from tests.conftest import load_fixture

DAYS = [date(2025, 1, 12), date(2025, 1, 13), date(2025, 1, 14)]


def test_one_failed_day_does_not_block_the_others(db, make_client):
    def handler(request: httpx.Request) -> httpx.Response:
        if "2025-01-13" in str(request.url):
            return httpx.Response(404)  # not retried: a 4xx fails at once
        day = "2025-01-12" if "2025-01-12" in str(request.url) else "2025-01-14"
        return httpx.Response(200, json=load_fixture(f"cbu_all_{day}.json"))

    pauses = []
    failed = load_cbu(db, make_client(handler), DAYS, "run-1", sleep=pauses.append)

    assert failed == [date(2025, 1, 13)]
    loaded = [row[0] for row in db.execute("SELECT requested_date FROM raw.cbu_rates ORDER BY 1")]
    assert loaded == [date(2025, 1, 12), date(2025, 1, 14)]
    # A 1-second pause between calls, none before the first.
    assert pauses == [1.0, 1.0]
