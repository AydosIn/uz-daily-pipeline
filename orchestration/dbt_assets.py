"""The dbt project as Dagster assets.

dagster-dbt reads dbt's manifest.json and turns every model and seed into an asset,
and every dbt test into an asset check. dbt sources become dependencies on the raw
assets automatically: source('raw', 'cbu_rates') -> asset key ["raw", "cbu_rates"].
"""

from collections.abc import Mapping
from typing import Any

import dagster as dg
from dagster_dbt import (
    DagsterDbtTranslator,
    DagsterDbtTranslatorSettings,
    DbtCliResource,
    DbtProject,
    dbt_assets,
)

from ingestion.settings import ROOT

dbt_project = DbtProject(
    project_dir=ROOT / "warehouse",
    profiles_dir=ROOT / "warehouse",
)
# When running `dagster dev` locally, build manifest.json if it is missing.
# In Docker, the dagster-init service runs `dbt parse` instead.
dbt_project.prepare_if_dev()


class WarehouseTranslator(DagsterDbtTranslator):
    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str:
        """Group models by folder (staging, marts) in the Dagster UI."""
        if dbt_resource_props["resource_type"] == "model":
            return dbt_resource_props["fqn"][1]
        return "marts"

    def get_automation_condition(self, dbt_resource_props: Mapping[str, Any]) -> dg.AutomationCondition:
        """Rebuild a model when something upstream was updated.

        `eager()` = run when any dependency was updated, once nothing upstream is still
        running. We drop one of its rules, "wait until no dependency is missing": the raw
        assets have one partition per day, and an old missing day must not block today.
        """
        return dg.AutomationCondition.eager().without(~dg.AutomationCondition.any_deps_missing())


@dbt_assets(
    manifest=dbt_project.manifest_path,
    project=dbt_project,
    # Source tests (unique / not_null / no_missing_days on raw.*) become checks on the
    # raw assets. Off by default; without it, nothing tests the raw tables in Dagster.
    dagster_dbt_translator=WarehouseTranslator(
        settings=DagsterDbtTranslatorSettings(enable_source_tests_as_checks=True),
    ),
    # Pool "dbt" has limit 1: two dbt builds never write the same tables at once.
    pool="dbt",
)
def warehouse_dbt_assets(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    # `build` = run models and seeds, then their tests, in dependency order.
    # A failing test stops everything downstream of it.
    yield from dbt.cli(["build"], context=context).stream()


dbt_resource = DbtCliResource(project_dir=dbt_project)
