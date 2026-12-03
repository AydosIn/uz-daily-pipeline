"""One-time setup before Dagster starts (the dagster-init service in docker-compose.yml).

1. Create the `dagster` and `metabase` databases, where Dagster stores runs and logs,
   and Metabase stores users, questions and dashboards. They are separate from
   `warehouse`, so tool data never mixes with our data.
2. Create the raw tables (safe to rerun).
3. Install dbt packages and build dbt's manifest.json, which Dagster reads to
   discover the dbt models.
"""

import subprocess

from ingestion.db import connect, run_init_sql
from ingestion.settings import ROOT

APP_DATABASES = ["dagster", "metabase"]
WAREHOUSE_DIR = ROOT / "warehouse"


def main() -> None:
    with connect() as conn:  # autocommit: CREATE DATABASE cannot run inside a transaction
        for name in APP_DATABASES:
            if not conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (name,)).fetchone():
                conn.execute(f'CREATE DATABASE "{name}"')
                print(f"created database {name}")
        for name in run_init_sql(conn):
            print(f"ran sql/init/{name}")

    if not (WAREHOUSE_DIR / "dbt_packages").exists():
        subprocess.run(["dbt", "deps"], cwd=WAREHOUSE_DIR, check=True)
    subprocess.run(["dbt", "parse", "--quiet"], cwd=WAREHOUSE_DIR, check=True)
    print("dbt manifest ready")


if __name__ == "__main__":
    main()
