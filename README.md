# uz-daily-pipeline

A daily batch pipeline that loads official UZS exchange rates from the Central Bank of Uzbekistan and weather for five Uzbek cities from Open-Meteo into a Postgres warehouse.

Work in progress, built part by part.

## Run it

Needs Docker and [uv](https://docs.astral.sh/uv/).

```bash
cp .env.example .env        # then change POSTGRES_PASSWORD
uv sync                     # creates .venv with Python 3.12
docker compose up -d        # starts Postgres on localhost:5434
docker compose exec postgres psql -U pipeline -d warehouse -c '\dn'
```

The last command should list the `raw`, `staging` and `marts` schemas.

## Fetch data (no database yet)

```bash
uv run python -m ingestion.cbu --date 2025-01-14                    # exchange rates for one date
uv run python -m ingestion.open_meteo --city nukus --start 2025-01-01 --end 2025-01-07
uv run pytest                                                       # offline tests, saved API responses
```

## Layout

| Path | What it is |
| --- | --- |
| `docker-compose.yml` | Services. For now only Postgres 16. |
| `sql/init/` | SQL that runs once when the database is first created. |
| `.env.example` | Settings template. Copy to `.env`. |
| `pyproject.toml` | Python project, managed with uv. |
| `ingestion/` | Fetch + validate API data. `http.py` (timeouts, retries), `schemas.py` (pydantic), `cbu.py`, `open_meteo.py`. |
| `config/cities.csv` | The 5 cities we collect weather for. |
| `tests/` | pytest. `fixtures/` holds real API responses, so tests run without internet. |

Weather data by [Open-Meteo.com](https://open-meteo.com/) (CC BY 4.0).
