"""Shared HTTP behaviour: one client setup, timeouts, and retries for every API call."""

from typing import Any

import httpx
from tenacity import (
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

# Give up on a request after 10 seconds instead of hanging forever.
TIMEOUT = httpx.Timeout(10.0)

# 1 first try + 3 retries.
MAX_ATTEMPTS = 4


def make_client() -> httpx.Client:
    """One client per run. It reuses connections, so many calls to the same API are faster."""
    return httpx.Client(timeout=TIMEOUT)


def is_retryable(exc: BaseException) -> bool:
    """Retry only errors that can fix themselves by waiting.

    - Timeouts and dropped connections: the network or server was busy.
    - 5xx: the server failed. 429: we were rate limited.
    - Any other 4xx means our request is wrong, so retrying gives the same error.
    """
    if isinstance(exc, httpx.TransportError):
        return True
    if isinstance(exc, httpx.HTTPStatusError):
        status = exc.response.status_code
        return status >= 500 or status == 429
    return False


@retry(
    retry=retry_if_exception(is_retryable),
    stop=stop_after_attempt(MAX_ATTEMPTS),
    # Wait 1s, 2s, 4s between attempts (capped at 10s), so a struggling server can recover.
    wait=wait_exponential(multiplier=1, min=1, max=10),
    # After the last attempt, raise the real error, not tenacity's wrapper.
    reraise=True,
)
def get_json(client: httpx.Client, url: str, params: dict[str, Any] | None = None) -> Any:
    """GET a URL and return its JSON body. Raises on HTTP errors after retries."""
    response = client.get(url, params=params)
    response.raise_for_status()
    return response.json()
