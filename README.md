# uz-daily-pipeline

A daily batch pipeline that loads official UZS exchange rates from the Central Bank of Uzbekistan and weather for five Uzbek cities from Open-Meteo into a Postgres warehouse.

Work in progress, built part by part.

## Run it

Needs Docker and [uv](https://docs.astral.sh/uv/).

```bash
cp .env.example .env        # then change POSTGRES_PASSWORD
uv sync                     # creates .venv with Python 3.12
docker compose up -d        # starts Postgres on localhost:5433
docker compose exec postgres psql -U pipeline -d warehouse -c '\dn'
```

The last command should list the `raw`, `staging` and `marts` schemas.

## Layout

| Path | What it is |
| --- | --- |
| `docker-compose.yml` | Services. For now only Postgres 16. |
| `sql/init/` | SQL that runs once when the database is first created. |
| `.env.example` | Settings template. Copy to `.env`. |
| `pyproject.toml` | Python project, managed with uv. |

Weather data by [Open-Meteo.com](https://open-meteo.com/) (CC BY 4.0).
