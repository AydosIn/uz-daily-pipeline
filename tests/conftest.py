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


@pytest.fixture
def make_client() -> Callable[[Callable[[httpx.Request], httpx.Response]], httpx.Client]:
    """Build an httpx client whose 'server' is a Python function.

    httpx.MockTransport calls the handler instead of opening a network connection.
    """

    def _make(handler: Callable[[httpx.Request], httpx.Response]) -> httpx.Client:
        return httpx.Client(transport=httpx.MockTransport(handler))

    return _make
