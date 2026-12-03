"""Dagster wiring: partitions, schedules, dependencies, and one real asset run."""

from contextlib import nullcontext
from datetime import date, datetime

import dagster as dg
import httpx
import pytest

from ingestion.partitions import TASHKENT
from ingestion.settings import ROOT
from tests.conftest import load_fixture

if not (ROOT / "warehouse" / "target" / "manifest.json").exists():
    pytest.skip(
        "needs dbt's manifest: cd warehouse && uv run --env-file ../.env dbt parse",
        allow_module_level=True,
    )

from orchestration import raw_assets  # noqa: E402
from orchestration.definitions import defs  # noqa: E402
from orchestration.raw_assets import cbu_daily, raw_cbu_rates, weather_daily  # noqa: E402
from orchestration.schedules import cbu_daily_schedule, weather_daily_schedule  # noqa: E402

AT_10 = datetime(2026, 12, 3, 10, 0, tzinfo=TASHKENT)


def test_definitions_load():
    dg.Definitions.validate_loadable(defs)


def test_history_starts_2024_01_01():
    assert cbu_daily.get_first_partition_key() == "2024-01-01"
    assert weather_daily.get_first_partition_key() == "2024-01-01"


def test_cbu_partitions_include_today_weather_stops_at_yesterday():
    # Pretend "now" is 3 Dec 2026, 10:00 in Tashkent.
    with dg.partition_loading_context(effective_dt=AT_10):
        assert cbu_daily.get_last_partition_key() == "2026-12-03"
        assert weather_daily.get_last_partition_key() == "2026-12-02"


def test_cbu_schedule_asks_for_today():
    request = cbu_daily_schedule(dg.build_schedule_context(scheduled_execution_time=AT_10))

    assert request.partition_key == "2026-12-03"
    assert request.run_key == "cbu-2026-12-03"


def test_weather_schedule_asks_for_the_last_7_finished_days():
    request = weather_daily_schedule(dg.build_schedule_context(scheduled_execution_time=AT_10))

    assert request.tags["dagster/asset_partition_range_start"] == "2026-11-26"
    assert request.tags["dagster/asset_partition_range_end"] == "2026-12-02"


def test_dbt_staging_depends_on_the_raw_assets():
    graph = defs.get_repository_def().asset_graph

    assert dg.AssetKey(["raw", "cbu_rates"]) in graph.get(dg.AssetKey(["staging", "stg_cbu__rates"])).parent_keys
    assert dg.AssetKey(["raw", "open_meteo_daily"]) in graph.get(
        dg.AssetKey(["staging", "stg_open_meteo__daily"])
    ).parent_keys


def test_dbt_models_rebuild_automatically():
    graph = defs.get_repository_def().asset_graph

    assert graph.get(dg.AssetKey(["marts", "fct_exchange_rate_daily"])).automation_condition is not None


def test_cbu_asset_loads_its_partition(db, make_client, monkeypatch):
    """Run the real asset for one partition: fake API, test database."""
    payload = load_fixture("cbu_all_2025-01-14.json")
    client = make_client(lambda request: httpx.Response(200, json=payload))
    monkeypatch.setattr(raw_assets, "make_client", lambda: client)
    # nullcontext: the asset's `with connect()` must not close the shared test connection.
    monkeypatch.setattr(raw_assets, "connect", lambda: nullcontext(db))

    result = dg.materialize([raw_cbu_rates], partition_key="2025-01-14")

    assert result.success
    rows = db.execute("SELECT requested_date, run_id FROM raw.cbu_rates").fetchall()
    # Every row is tagged with the Dagster run that wrote it.
    assert rows == [(date(2025, 1, 14), result.run_id)]


def test_quality_job_checks_raw_tables_with_python_and_dbt():
    # The automatic dbt run does not test sources, so this job must (rule 15).
    job = defs.resolve_job_def("data_quality_job")
    checks = {(k.asset_key.to_user_string(), k.name) for k in job.asset_layer.asset_graph.asset_check_keys}

    assert ("raw/cbu_rates", "fresh") in checks
    assert ("raw/open_meteo_daily", "fresh") in checks
    assert any(asset == "raw/cbu_rates" and "no_missing_days" in name for asset, name in checks)
    assert any(asset == "raw/open_meteo_daily" and "no_missing_days" in name for asset, name in checks)


def test_alert_sensors_are_on():
    sensors = {s.name: s for s in defs.sensors}

    for name in ("telegram_on_run_failure", "telegram_on_failed_checks"):
        assert sensors[name].default_status == dg.DefaultSensorStatus.RUNNING
