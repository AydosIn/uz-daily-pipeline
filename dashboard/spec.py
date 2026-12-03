"""What is on the dashboard. Change this file (or a .sql file) and rerun the setup.

The SQL lives in dashboard/questions/*.sql, so it is reviewed in pull requests
like any other code, instead of living only inside Metabase.
"""

from dataclasses import dataclass, field
from pathlib import Path

QUESTIONS_DIR = Path(__file__).parent / "questions"

DASHBOARD_NAME = "Uzbekistan daily: rates and weather"
COLLECTION_NAME = "uz-daily-pipeline"
GRID_WIDTH = 24  # Metabase dashboards are 24 columns wide

# The dashboard's one filter. Every question with a `{{period}}` field filter follows it.
PERIOD_FILTER = {
    "id": "period",
    "name": "Period",
    "slug": "period",
    "type": "date/all-options",
    "sectionId": "date",
    "default": "past365days~",  # the last 365 days, including today
}

SOURCES_TEXT = (
    "**Uzbekistan daily data.** Official exchange rates from the Central Bank of Uzbekistan, "
    "daily weather for 5 cities from [Open-Meteo.com](https://open-meteo.com/) (CC BY 4.0). "
    "Loaded every day at 10:00 Tashkent time by Dagster, modelled with dbt."
)


@dataclass(frozen=True)
class Question:
    name: str
    sql_file: str
    display: str  # Metabase chart type: line, scalar, ...
    description: str
    position: tuple[int, int, int, int]  # col, row, width, height on the 24-column grid
    period_field: tuple[str, str] | None = None  # (table, column) the date filter applies to
    visualization: dict = field(default_factory=dict)

    @property
    def sql(self) -> str:
        return (QUESTIONS_DIR / self.sql_file).read_text()


QUESTIONS = [
    Question(
        name="Hours since last load",
        sql_file="data_freshness.sql",
        display="scalar",
        description="Hours since the stalest source was loaded. Under 24 is healthy.",
        position=(0, 0, 6, 3),
        visualization={"scalar.suffix": " h"},
    ),
    Question(
        name="USD and EUR in UZS",
        sql_file="usd_eur.sql",
        display="line",
        description="Official CBU rate, UZS per 1 unit.",
        position=(0, 3, 12, 8),
        period_field=("fct_exchange_rate_daily", "date_day"),
        visualization={
            "graph.dimensions": ["date_day", "currency_code"],
            "graph.metrics": ["rate_per_unit_uzs"],
            "graph.y_axis.unpin_from_zero": True,  # 0 would squeeze the lines into a strip
            "graph.x_axis.title_text": "",
            "graph.y_axis.title_text": "UZS per 1 unit",
        },
    ),
    Question(
        name="RUB in UZS",
        sql_file="rub.sql",
        display="line",
        description="Official CBU rate, UZS per 1 rouble.",
        position=(12, 3, 12, 8),
        period_field=("fct_exchange_rate_daily", "date_day"),
        visualization={
            "graph.dimensions": ["date_day"],
            "graph.metrics": ["rate_per_unit_uzs"],
            "graph.y_axis.unpin_from_zero": True,
            "graph.x_axis.title_text": "",
            "graph.y_axis.title_text": "UZS per 1 unit",
        },
    ),
    Question(
        name="Weekly average temperature by city",
        sql_file="temperature_by_city.sql",
        display="line",
        description="Average of daily (max + min) / 2, per week, in °C.",
        position=(0, 11, 24, 8),
        period_field=("fct_weather_daily", "date_day"),
        visualization={
            "graph.dimensions": ["week", "city_name"],
            "graph.metrics": ["temp_avg_c"],
            "graph.x_axis.title_text": "",
            "graph.y_axis.title_text": "°C",
        },
    ),
]

# The text card next to the freshness number.
TEXT_POSITION = (6, 0, 18, 3)
