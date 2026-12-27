from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from heatlake import ingest
from heatlake.config import Settings


@pytest.fixture
def settings(tmp_path):
    return Settings(
        source=str(tmp_path / "source"),
        lake=str(tmp_path / "lake"),
        countries=("GR",),
        first_year=2020,
        last_year=2024,
    )


def write_source(settings, year, file="a", columns=("ID", "DATE", "DATA_VALUE", "Q_FLAG")):
    for element in ingest.ELEMENTS:
        part = Path(settings.source, f"parquet/by_year/YEAR={year}/ELEMENT={element}")
        part.mkdir(parents=True, exist_ok=True)
        for old in part.iterdir():
            old.unlink()
        pq.write_table(pa.table({c: ["x"] for c in columns}), part / f"{file}.snappy.parquet")


def test_first_run_plans_every_year(settings):
    assert ingest.plan(settings) == [2020, 2021, 2022, 2023, 2024]


def test_later_runs_plan_gaps_and_newest_years(settings):
    for year in (2020, 2022, 2023, 2024):
        Path(settings.daily, f"year={year}").mkdir(parents=True)
    assert ingest.plan(settings) == [2021, 2023, 2024]
    assert ingest.plan(settings, full=True) == [2020, 2021, 2022, 2023, 2024]


def test_new_country_list_starts_a_new_table(settings):
    other = Settings(source=settings.source, lake=settings.lake, countries=("GR", "IT"))
    assert other.daily != settings.daily


def test_ingest_replaces_old_files(settings):
    """NOAA renames its files on every refresh. Keeping the old ones would double the data."""
    write_source(settings, 2024, file="monday")
    ingest.ingest_year(settings, 2024)
    write_source(settings, 2024, file="tuesday")
    ingest.ingest_year(settings, 2024)
    files = sorted(p.name for p in Path(settings.bronze).rglob("*.parquet"))
    assert files == ["tuesday.snappy.parquet"] * 2


def test_year_that_does_not_exist_yet_is_skipped(settings):
    assert ingest.ingest_year(settings, 2024) == 0


def test_changed_source_layout_fails_loudly(settings):
    write_source(settings, 2024, columns=("ID", "DATE"))
    with pytest.raises(ValueError, match="DATA_VALUE"):
        ingest.ingest_year(settings, 2024)
