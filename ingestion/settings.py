"""Database settings, read from environment variables or the .env file."""

from pathlib import Path

from psycopg.conninfo import make_conninfo
from pydantic_settings import BaseSettings, SettingsConfigDict

ROOT = Path(__file__).resolve().parent.parent


class DbSettings(BaseSettings):
    """POSTGRES_USER, POSTGRES_PASSWORD, ... from .env (same file Docker Compose uses).

    A real environment variable wins over .env, which is how a server or CI
    would pass settings without a file.
    """

    model_config = SettingsConfigDict(env_prefix="POSTGRES_", env_file=ROOT / ".env", extra="ignore")

    user: str
    password: str
    db: str
    host: str = "localhost"
    port: int = 5434

    def conninfo(self, dbname: str | None = None) -> str:
        """A libpq connection string. `dbname` lets tests use a separate database.

        make_conninfo quotes values, so a password with spaces or quotes still works.
        """
        return make_conninfo(
            host=self.host,
            port=self.port,
            dbname=dbname or self.db,
            user=self.user,
            password=self.password,
            connect_timeout=5,
        )
