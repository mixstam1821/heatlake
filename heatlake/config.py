"""All settings in one place, read from environment variables."""

import hashlib
import os
from dataclasses import dataclass, field
from datetime import date

NOAA_BUCKET = "s3://noaa-ghcn-pds"

# GHCN uses FIPS country codes, not ISO: SP is Spain, TU is Turkey, IS is Israel, AG is Algeria.
MEDITERRANEAN = "AG,AL,BK,CY,EG,FR,GR,HR,IS,IT,LE,LY,MJ,MO,MT,PO,SI,SP,SY,TS,TU"


def _env(name: str, default: str) -> str:
    # An empty variable (common in .env files and CI) means "use the default".
    return os.environ.get(name) or default


@dataclass(frozen=True)
class Settings:
    source: str = field(default_factory=lambda: _env("HEATLAKE_SOURCE", NOAA_BUCKET).rstrip("/"))
    lake: str = field(default_factory=lambda: _env("HEATLAKE_LAKE", "./lake").rstrip("/"))
    countries: tuple[str, ...] = field(
        default_factory=lambda: tuple(
            sorted(c.strip() for c in _env("HEATLAKE_COUNTRIES", MEDITERRANEAN).split(","))
        )
    )
    first_year: int = field(default_factory=lambda: int(_env("HEATLAKE_FIRST_YEAR", "1961")))
    last_year: int = field(
        default_factory=lambda: int(_env("HEATLAKE_LAST_YEAR", str(date.today().year)))
    )

    baseline: str = field(default_factory=lambda: _env("HEATLAKE_BASELINE", "1961-1990"))

    @property
    def region_id(self) -> str:
        """Short id of the country list. Changing the list starts a fresh daily table
        instead of silently mixing two regions in one."""
        return hashlib.sha1(",".join(self.countries).encode()).hexdigest()[:8]

    @property
    def is_demo(self) -> bool:
        return self.source != NOAA_BUCKET

    @property
    def bronze(self) -> str:
        return f"{self.lake}/bronze"

    @property
    def daily(self) -> str:
        return f"{self.lake}/silver/daily_{self.region_id}"

    @property
    def daily_heat(self) -> str:
        return f"{self.lake}/silver/daily_heat"

    @property
    def stations(self) -> str:
        return f"{self.lake}/silver/stations"

    def spark_args(self, job: str, source: str, years: str = "") -> dict[str, str]:
        """Arguments for heatlake.jobs. Local Spark and AWS Glue get exactly the same ones."""
        args = {
            "--job": job,
            "--source": source,
            "--daily": self.daily,
            "--countries": ",".join(self.countries),
        }
        if job == "clean":
            return args | {"--years": years}
        return args | {
            "--daily-heat": self.daily_heat,
            "--stations": self.stations,
            "--baseline": self.baseline,
        }
