"""The shape we expect from each API. Data that does not match is rejected before it goes anywhere."""

from datetime import date, datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class CbuRate(BaseModel):
    """One currency in a CBU response.

    The API sends everything as strings ("12971.00", "14.01.2025").
    Pydantic turns them into real types and fails loudly if it can't.
    """

    model_config = ConfigDict(frozen=True)

    currency_code: str = Field(alias="Ccy", pattern=r"^[A-Z]{3}$")
    iso_numeric: str = Field(alias="Code", pattern=r"^\d{3}$")
    name_en: str = Field(alias="CcyNm_EN", min_length=1)
    name_uz: str = Field(alias="CcyNm_UZ", min_length=1)
    # UZS per `nominal` units. Usually 1, but 10 for IDR, IRR and VND.
    nominal: int = Field(alias="Nominal", gt=0)
    # Decimal, not float: money must not pick up rounding errors.
    rate: Decimal = Field(alias="Rate", gt=0)
    diff: Decimal = Field(alias="Diff")
    # The date the rate is valid for. NOT always the date we asked for (weekends).
    rate_date: date = Field(alias="Date")

    @field_validator("rate_date", mode="before")
    @classmethod
    def parse_cbu_date(cls, value: object) -> object:
        """CBU writes dates as dd.mm.yyyy."""
        if isinstance(value, str):
            return datetime.strptime(value, "%d.%m.%Y").date()
        return value


class OpenMeteoDaily(BaseModel):
    """Open-Meteo returns columns: one list per variable, all the same length."""

    time: list[date]
    # None is allowed: Open-Meteo uses null when a value is missing.
    temperature_2m_max: list[float | None]
    temperature_2m_min: list[float | None]
    precipitation_sum: list[float | None]

    @model_validator(mode="after")
    def columns_have_same_length(self) -> "OpenMeteoDaily":
        lengths = {
            len(self.time),
            len(self.temperature_2m_max),
            len(self.temperature_2m_min),
            len(self.precipitation_sum),
        }
        if len(lengths) != 1:
            raise ValueError(f"daily columns have different lengths: {sorted(lengths)}")
        return self


class OpenMeteoResponse(BaseModel):
    latitude: float
    longitude: float
    timezone: str
    daily: OpenMeteoDaily


class WeatherDay(BaseModel):
    """One city, one day: the row shape the rest of the pipeline works with."""

    model_config = ConfigDict(frozen=True)

    city_id: str
    weather_date: date
    temp_max_c: float | None
    temp_min_c: float | None
    precipitation_mm: float | None
