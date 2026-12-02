-- Runs once, when the Postgres volume is first created.
-- Three layers of the warehouse, one schema each.

CREATE SCHEMA IF NOT EXISTS raw;
COMMENT ON SCHEMA raw IS 'API responses exactly as received. Written by Python ingestion.';

CREATE SCHEMA IF NOT EXISTS staging;
COMMENT ON SCHEMA staging IS 'Typed, renamed and deduplicated data. Built by dbt.';

CREATE SCHEMA IF NOT EXISTS marts;
COMMENT ON SCHEMA marts IS 'Star schema (facts and dimensions) for analysis. Built by dbt.';
