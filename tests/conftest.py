"""Shared test helpers. Tests never call the real APIs: they replay saved responses."""

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
from tenacity import wait_none

from ingestion.http import get_json

FIXTURES = Path(__file__).parent / "fixtures"


def load_fixture(name: str) -> Any:
    """A real API response saved to tests/fixtures/."""
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


@pytest.fixture(autouse=True)
def no_retry_wait(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the retry logic but skip the 1s/2s/4s sleeps, so tests stay fast."""
    monkeypatch.setattr(get_json.retry, "wait", wait_none())


TEST_DB = "warehouse_test"


@pytest.fixture(scope="session")
def db_session():
    """A separate database for tests, so they never touch real data.

    Needs the Postgres container running. If it is not, database tests are skipped.
    """
    from ingestion.db import connect, run_init_sql
    from ingestion.settings import DbSettings

    try:
        settings = DbSettings()
        with connect(settings) as admin:
            exists = admin.execute("SELECT 1 FROM pg_database WHERE datname = %s", (TEST_DB,)).fetchone()
            if not exists:
                admin.execute(f'CREATE DATABASE "{TEST_DB}"')
        conn = connect(settings, dbname=TEST_DB)
    except Exception as exc:  # no .env, container down, wrong password...
        pytest.skip(f"Postgres not available: {exc}")

    run_init_sql(conn)
    yield conn
    conn.close()


@pytest.fixture
def db(db_session):
    """Empty raw tables before each test."""
    db_session.execute("TRUNCATE raw.cbu_rates, raw.open_meteo_daily")
    return db_session


@pytest.fixture
def make_client() -> Callable[[Callable[[httpx.Request], httpx.Response]], httpx.Client]:
    """Build an httpx client whose 'server' is a Python function.

    httpx.MockTransport calls the handler instead of opening a network connection.
    """

    def _make(handler: Callable[[httpx.Request], httpx.Response]) -> httpx.Client:
        return httpx.Client(transport=httpx.MockTransport(handler))

    return _make
