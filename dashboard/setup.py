"""Create (or update) the Metabase dashboard from dashboard/spec.py.

    uv run python -m dashboard.setup        # from the laptop
    (in Docker, the dashboard-init service runs it after Metabase starts)

Safe to rerun: everything is found by name and updated, never duplicated.

Steps:
1. Wait until Metabase is up.
2. First run only: create the admin user (no clicking through the setup screen).
3. Create a read-only Postgres role that can only SELECT from `marts`.
4. Connect Metabase to the warehouse as that role.
5. Create the questions (SQL from dashboard/questions/) and the dashboard.
"""

import time
import uuid

import httpx
from psycopg import sql
from pydantic_settings import BaseSettings, SettingsConfigDict

from dashboard.spec import (
    COLLECTION_NAME,
    DASHBOARD_NAME,
    PERIOD_FILTER,
    QUESTIONS,
    SOURCES_TEXT,
    TEXT_POSITION,
    Question,
)
from ingestion.db import connect
from ingestion.settings import ROOT, DbSettings

READER_ROLE = "metabase_reader"
WAREHOUSE_NAME = "Warehouse"


class MetabaseSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="METABASE_", env_file=ROOT / ".env", extra="ignore")

    url: str = "http://localhost:3002"  # where this script reaches Metabase
    port: int = 3002  # where you open it in the browser
    admin_email: str
    admin_password: str
    reader_password: str


# ---------- pure functions: build the JSON Metabase expects (tested) ----------


def build_card(question: Question, database_id: int, collection_id: int, field_ids: dict) -> dict:
    """A native SQL question. `field_ids` maps (table, column) to Metabase's field id."""
    template_tags = {}
    if question.period_field:
        template_tags["period"] = {
            "id": str(uuid.uuid5(uuid.NAMESPACE_URL, question.name)),  # stable across reruns
            "name": "period",
            "display-name": "Period",
            "type": "dimension",  # a "field filter": Metabase writes the WHERE condition
            "dimension": ["field", field_ids[question.period_field], None],
            "widget-type": "date/all-options",
        }
    return {
        "name": question.name,
        "description": question.description,
        "display": question.display,
        "collection_id": collection_id,
        "visualization_settings": question.visualization,
        "dataset_query": {
            "type": "native",
            "database": database_id,
            "native": {"query": question.sql, "template-tags": template_tags},
        },
    }


def build_dashcards(card_ids: dict[str, int]) -> list[dict]:
    """Card positions and filter wiring. New dashcards get negative ids."""
    col, row, width, height = TEXT_POSITION
    dashcards = [
        {
            "id": -1,
            "card_id": None,
            "col": col,
            "row": row,
            "size_x": width,
            "size_y": height,
            "parameter_mappings": [],
            "visualization_settings": {
                "virtual_card": {"name": None, "display": "text", "dataset_query": {}, "visualization_settings": {}},
                "text": SOURCES_TEXT,
            },
        }
    ]
    for i, question in enumerate(QUESTIONS, start=2):
        card_id = card_ids[question.name]
        col, row, width, height = question.position
        mappings = []
        if question.period_field:
            mappings.append(
                {
                    "parameter_id": PERIOD_FILTER["id"],
                    "card_id": card_id,
                    "target": ["dimension", ["template-tag", "period"]],
                }
            )
        dashcards.append(
            {
                "id": -i,
                "card_id": card_id,
                "col": col,
                "row": row,
                "size_x": width,
                "size_y": height,
                "parameter_mappings": mappings,
                "visualization_settings": {},
            }
        )
    return dashcards


# ---------- side effects ----------


class Metabase:
    def __init__(self, url: str):
        self.http = httpx.Client(base_url=url, timeout=60)

    def call(self, method: str, path: str, **kwargs):
        response = self.http.request(method, path, **kwargs)
        if response.status_code >= 400:
            raise RuntimeError(f"Metabase {method} {path}: HTTP {response.status_code} {response.text[:500]}")
        return response.json() if response.content else None

    def wait_until_up(self, timeout_s: int = 300) -> None:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            try:
                if self.http.get("/api/health").json().get("status") == "ok":
                    return
            except (httpx.HTTPError, ValueError):
                pass  # still starting (connection refused, or HTML while booting)
            time.sleep(3)
        raise TimeoutError(f"Metabase not up after {timeout_s}s")

    def log_in(self, settings: MetabaseSettings) -> None:
        props = self.call("GET", "/api/session/properties")
        if not props.get("has-user-setup"):
            self.call(
                "POST",
                "/api/setup",
                json={
                    "token": props["setup-token"],
                    "user": {
                        "email": settings.admin_email,
                        "password": settings.admin_password,
                        "first_name": "Pipeline",
                        "last_name": "Admin",
                        "site_name": "uz-daily-pipeline",
                    },
                    "prefs": {"site_name": "uz-daily-pipeline", "site_locale": "en", "allow_tracking": False},
                },
            )
            print("created the Metabase admin user")
        session = self.call(
            "POST", "/api/session", json={"username": settings.admin_email, "password": settings.admin_password}
        )
        self.http.headers["X-Metabase-Session"] = session["id"]

    def upsert(self, kind: str, existing: list[dict], body: dict) -> dict:
        """Update the item with the same name, or create it."""
        match = next((item for item in existing if item["name"] == body["name"] and not item.get("archived")), None)
        if match:
            return self.call("PUT", f"/api/{kind}/{match['id']}", json=body)
        return self.call("POST", f"/api/{kind}", json=body)


def create_reader_role(password: str) -> None:
    """A login that can only read `marts`: the dashboard cannot see raw data or change anything."""
    owner = DbSettings().user
    role = sql.Identifier(READER_ROLE)
    with connect() as conn:
        if not conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (READER_ROLE,)).fetchone():
            conn.execute(sql.SQL("CREATE ROLE {} LOGIN").format(role))
        conn.execute(sql.SQL("ALTER ROLE {} WITH LOGIN PASSWORD {}").format(role, sql.Literal(password)))
        conn.execute(sql.SQL("GRANT USAGE ON SCHEMA marts TO {}").format(role))
        conn.execute(sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA marts TO {}").format(role))
        # dbt drops and recreates tables; this makes every new marts table readable too.
        conn.execute(
            sql.SQL("ALTER DEFAULT PRIVILEGES FOR ROLE {} IN SCHEMA marts GRANT SELECT ON TABLES TO {}").format(
                sql.Identifier(owner), role
            )
        )
    print(f"role {READER_ROLE} can read schema marts")


def connect_warehouse(mb: Metabase, reader_password: str) -> int:
    db = DbSettings()
    body = {
        "name": WAREHOUSE_NAME,
        "engine": "postgres",
        "details": {
            # Metabase runs in Docker, so it reaches Postgres by service name.
            "host": "postgres",
            "port": 5432,
            "dbname": db.db,
            "user": READER_ROLE,
            "password": reader_password,
            "ssl": False,
            "schema-filters-type": "inclusion",
            "schema-filters-patterns": "marts",
        },
    }
    databases = mb.call("GET", "/api/database")["data"]
    database = mb.upsert("database", databases, body)
    mb.call("POST", f"/api/database/{database['id']}/sync_schema")
    return database["id"]


def wait_for_fields(mb: Metabase, database_id: int, timeout_s: int = 120) -> dict:
    """Metabase syncs the schema in the background. Wait until it knows our date columns."""
    needed = {q.period_field for q in QUESTIONS if q.period_field}
    deadline = time.monotonic() + timeout_s
    while True:
        metadata = mb.call("GET", f"/api/database/{database_id}/metadata")
        field_ids = {
            (table["name"], f["name"]): f["id"]
            for table in metadata["tables"]
            if table["schema"] == "marts"
            for f in table["fields"]
        }
        if needed <= field_ids.keys():
            return field_ids
        if time.monotonic() > deadline:
            raise TimeoutError(f"Metabase has not synced {needed - field_ids.keys()}")
        time.sleep(3)


def main() -> None:
    settings = MetabaseSettings()
    mb = Metabase(settings.url)
    mb.wait_until_up()
    mb.log_in(settings)

    create_reader_role(settings.reader_password)
    database_id = connect_warehouse(mb, settings.reader_password)
    field_ids = wait_for_fields(mb, database_id)
    print(f"connected Metabase to the warehouse (database {database_id})")

    collections = mb.call("GET", "/api/collection")
    collection = mb.upsert("collection", collections, {"name": COLLECTION_NAME, "parent_id": None})

    items = mb.call("GET", f"/api/collection/{collection['id']}/items")["data"]
    cards = [i for i in items if i["model"] == "card"]
    card_ids = {}
    for question in QUESTIONS:
        card = mb.upsert("card", cards, build_card(question, database_id, collection["id"], field_ids))
        card_ids[question.name] = card["id"]
        print(f"question: {question.name}")

    # The code is the source of truth: a question removed from spec.py is archived.
    for card in cards:
        if card["name"] not in card_ids:
            mb.call("PUT", f"/api/card/{card['id']}", json={"archived": True})
            print(f"archived old question: {card['name']}")

    dashboards = [i for i in items if i["model"] == "dashboard"]
    dashboard = mb.upsert("dashboard", dashboards, {"name": DASHBOARD_NAME, "collection_id": collection["id"]})
    mb.call(
        "PUT",
        f"/api/dashboard/{dashboard['id']}",
        json={
            "parameters": [PERIOD_FILTER],
            "dashcards": build_dashcards(card_ids),
            "width": "full",
            "description": "Built by dashboard/setup.py. Edit the code, not the UI: a rerun overwrites changes.",
        },
    )
    print(f"dashboard: http://localhost:{settings.port}/dashboard/{dashboard['id']}")


if __name__ == "__main__":
    main()
