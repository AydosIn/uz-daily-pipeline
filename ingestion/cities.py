"""The cities we collect weather for. Edit warehouse/seeds/cities.csv to add one."""

import csv
from dataclasses import dataclass
from pathlib import Path

# The same file dbt loads as a seed, so Python and SQL always agree on the city list.
CITIES_CSV = Path(__file__).resolve().parent.parent / "warehouse" / "seeds" / "cities.csv"


@dataclass(frozen=True)
class City:
    city_id: str
    name: str
    region: str
    latitude: float
    longitude: float


def load_cities(path: Path = CITIES_CSV) -> dict[str, City]:
    """Return cities keyed by city_id, in file order."""
    with path.open(newline="", encoding="utf-8") as f:
        return {
            row["city_id"]: City(
                city_id=row["city_id"],
                name=row["name"],
                region=row["region"],
                latitude=float(row["latitude"]),
                longitude=float(row["longitude"]),
            )
            for row in csv.DictReader(f)
        }
