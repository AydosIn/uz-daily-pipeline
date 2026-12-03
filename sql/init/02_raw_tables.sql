-- Raw layer: API data exactly as received, one row per partition.
-- Safe to run many times (IF NOT EXISTS). Runs automatically on a new database,
-- and `uv run python -m ingestion.load setup` runs it on an existing one.

CREATE TABLE IF NOT EXISTS raw.cbu_rates (
    -- The partition: the date we asked CBU for.
    requested_date date        NOT NULL,
    -- The full response: a JSON list of 74 currencies, untouched.
    payload        jsonb       NOT NULL,
    fetched_at     timestamptz NOT NULL,
    run_id         text        NOT NULL,
    -- One row per partition. Even if the code had a bug, the database refuses duplicates.
    PRIMARY KEY (requested_date)
);
COMMENT ON TABLE raw.cbu_rates IS 'CBU /json/all/{date}/ responses, one row per requested date.';

CREATE TABLE IF NOT EXISTS raw.open_meteo_daily (
    -- The partition: one city, one day.
    city_id        text        NOT NULL,
    weather_date   date        NOT NULL,
    -- That day's values exactly as received, plus the response metadata
    -- (coordinates, timezone, units). See docs/decisions.md rule 8.
    payload        jsonb       NOT NULL,
    fetched_at     timestamptz NOT NULL,
    run_id         text        NOT NULL,
    PRIMARY KEY (city_id, weather_date)
);
COMMENT ON TABLE raw.open_meteo_daily IS 'Open-Meteo archive responses, split into one row per city per day.';
