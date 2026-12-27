from datetime import date, timedelta

import numpy as np
import pytest

from heatlake import transforms as T

RAW = "ID string, DATE string, ELEMENT string, DATA_VALUE long, Q_FLAG string"
DAILY = "station_id string, date date, tmax double, tmin double, year int"


def daily_rows(station, start, values):
    days = [start + timedelta(i) for i in range(len(values))]
    return [(station, d, v, 10.0, d.year) for d, v in zip(days, values, strict=True)]


def test_clean_converts_units_and_drops_bad_rows(spark):
    raw = spark.createDataFrame(
        [
            ("GR1", "20240701", "TMAX", 385, None),
            ("GR1", "20240701", "TMIN", 224, ""),
            ("GR1", "20240702", "TMAX", 990, None),  # impossible: 99 degrees
            ("GR1", "20240703", "TMAX", 360, "I"),  # failed NOAA's quality check
            ("GR1", "20240704", "TMAX", 200, None),  # maximum below minimum
            ("GR1", "20240704", "TMIN", 250, None),
            ("US1", "20240701", "TMAX", 300, None),  # other region
        ],
        RAW,
    )
    rows = T.clean_daily(raw, ["GR"]).collect()
    assert [tuple(r) for r in rows] == [("GR1", date(2024, 7, 1), 38.5, 22.4, 2024)]


def test_clean_accepts_iso_dates(spark):
    raw = spark.createDataFrame([("GR1", "2024-07-01", "TMAX", 385, None)], RAW)
    assert T.clean_daily(raw, ["GR"]).first()["date"] == date(2024, 7, 1)


@pytest.mark.parametrize("year", [2023, 2024])  # 2024 is a leap year
def test_season_day_ignores_leap_years(spark, year):
    rows = [
        ("GR1", date(year, 5, 1), 1.0, 1.0, year),
        ("GR1", date(year, 9, 30), 1.0, 1.0, year),
    ]
    out = T.add_season_day(spark.createDataFrame(rows, DAILY)).orderBy("date").collect()
    assert [r["season_day"] for r in out] == [0, 152]


def test_threshold_matches_numpy(spark):
    """Recompute one threshold by hand: 3 years x 15 days around 10 July."""
    rng = np.random.default_rng(1)
    rows = []
    for year in (2001, 2002, 2003):
        rows += daily_rows("GR1", date(year, 4, 1), [float(x) for x in rng.normal(30, 4, 200)])
    p90 = T.thresholds(spark.createDataFrame(rows, DAILY), (2001, 2003), min_years=3)

    window = [r[2] for r in rows if abs((r[1] - date(r[4], 7, 10)).days) <= 7]
    assert len(window) == 45
    row = p90.where(p90.season_day == (date(2001, 7, 10) - date(2001, 5, 1)).days).first()
    assert row["tmax_p90"] == pytest.approx(np.percentile(window, 90), abs=0.006)
    assert p90.count() == 153


def test_station_with_short_record_gets_no_threshold(spark):
    daily = spark.createDataFrame(daily_rows("GR1", date(2001, 4, 1), [30.0] * 200), DAILY)
    assert T.thresholds(daily, (2001, 2003), min_years=3).count() == 0


def heat(spark, rows):
    p90 = spark.createDataFrame(
        [(s, d, 35.0) for s in ("GR1", "GR2") for d in range(153)],
        "station_id string, season_day int, tmax_p90 double",
    )
    out = T.detect_heatwaves(spark.createDataFrame(rows, DAILY), p90).collect()
    return {(r["station_id"], r["date"].day): r["heatwave_id"] for r in out}


def test_heatwave_needs_three_days(spark):
    ids = heat(
        spark, daily_rows("GR1", date(2024, 7, 1), [36.0, 36.0, 30.0, 36.0, 36.0, 36.0, 30.0])
    )
    assert [ids["GR1", d] for d in range(1, 8)] == [None] * 3 + ["GR1_20240704"] * 3 + [None]


def test_missing_day_breaks_a_heatwave(spark):
    rows = daily_rows("GR1", date(2024, 7, 1), [36.0] * 5)
    del rows[2]  # 2 hot days, a gap, 2 hot days
    assert set(heat(spark, rows).values()) == {None}


def test_day_equal_to_threshold_is_not_hot(spark):
    assert set(heat(spark, daily_rows("GR1", date(2024, 7, 1), [35.0] * 5)).values()) == {None}


def test_stations_do_not_mix(spark):
    rows = daily_rows("GR1", date(2024, 7, 1), [36.0] * 3)
    rows += daily_rows("GR2", date(2024, 7, 4), [36.0] * 3)
    assert set(heat(spark, rows).values()) == {"GR1_20240701", "GR2_20240704"}


def test_parse_stations(spark):
    # The column positions are those of NOAA's readme.txt, section IV.
    line = "GR000016716  37.9000   23.7500   15.0    HELLINIKON                     GSN     16716"
    lines = spark.createDataFrame([(line,), (line.replace("GR0", "US0"),)], "value string")
    rows = T.parse_stations(lines, ["GR"]).collect()
    assert [tuple(r) for r in rows] == [("GR000016716", "GR", "HELLINIKON", 37.9, 23.75, 15.0)]
