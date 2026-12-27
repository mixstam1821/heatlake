"""The PySpark transformations. Pure functions: DataFrame in, DataFrame out, no I/O.

Definitions
-----------
Season        1 May to 30 September (153 days).
Hot day       TMAX above the station's own 90th percentile for that calendar day.
Threshold     Taken from the baseline years over a 15-day window centred on the day, which
              gives up to 30 x 15 = 450 values per percentile. This is the CTX90pct index of
              Perkins & Alexander (2013), J. Climate 26, 4500-4517.
Heatwave      3 or more hot days in a row. A missing day ends the run.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

SEASON_DAYS = 153
HALF_WINDOW = 7
MIN_RUN = 3
MIN_SEASON_DAYS = 138  # 90% of the season


def clean_daily(raw: DataFrame, countries: list[str]) -> DataFrame:
    """One row per station and day, in degrees C, with failed quality checks removed."""
    names = {c.upper(): c for c in raw.columns}
    col = lambda name: F.col(names[name])  # noqa: E731

    obs = raw.select(
        col("ID").alias("station_id"),
        # Works for both 20240701 and 2024-07-01.
        F.to_date(
            F.regexp_replace(col("DATE").cast("string"), "-", "").substr(1, 8), "yyyyMMdd"
        ).alias("date"),
        col("ELEMENT").alias("element"),
        (col("DATA_VALUE").cast("double") / 10).alias("value"),
        F.trim(F.coalesce(col("Q_FLAG"), F.lit(""))).alias("q_flag"),
    )
    return (
        obs.where(F.substring("station_id", 1, 2).isin(countries))
        .where(F.col("q_flag") == "")
        .where(F.col("value").between(-60, 60))
        .groupBy("station_id", "date")
        # Naming the pivot values saves Spark a full extra pass to discover them.
        .pivot("element", ["TMAX", "TMIN"])
        .agg(F.first("value"))
        .withColumnsRenamed({"TMAX": "tmax", "TMIN": "tmin"})
        .where(F.col("tmax").isNull() | F.col("tmin").isNull() | (F.col("tmax") >= F.col("tmin")))
        .withColumn("year", F.year("date"))
    )


def add_season_day(daily: DataFrame) -> DataFrame:
    """season_day is 0 on 1 May and 152 on 30 September. Counting from 1 May avoids leap days."""
    may_first = F.make_date(F.year("date"), F.lit(5), F.lit(1))
    return daily.withColumn("season_day", F.datediff("date", may_first))


def thresholds(daily: DataFrame, baseline: tuple[int, int], min_years: int) -> DataFrame:
    """90th percentile of TMAX for each station and calendar day, over the baseline years."""
    base = add_season_day(daily).where(
        F.col("year").between(*baseline)
        & F.col("tmax").isNotNull()
        & F.col("season_day").between(-HALF_WINDOW, SEASON_DAYS - 1 + HALF_WINDOW)
    )

    # Only stations with enough complete seasons get a threshold.
    eligible = (
        base.where(F.col("season_day").between(0, SEASON_DAYS - 1))
        .groupBy("station_id", "year")
        .count()
        .where(F.col("count") >= MIN_SEASON_DAYS)
        .groupBy("station_id")
        .count()
        .where(F.col("count") >= min_years)
        .select("station_id")
    )

    # Each observation counts towards the 15 calendar days around it. Exploding and grouping
    # needs one shuffle. A range self-join would compare every pair of days instead.
    offsets = F.sequence(F.lit(-HALF_WINDOW), F.lit(HALF_WINDOW))
    return (
        base.join(F.broadcast(eligible), "station_id")
        .withColumn(
            "season_day", F.explode(F.transform(offsets, lambda o: F.col("season_day") + o))
        )
        .where(F.col("season_day").between(0, SEASON_DAYS - 1))
        .groupBy("station_id", "season_day")
        .agg(F.round(F.expr("percentile(tmax, 0.9)"), 2).alias("tmax_p90"))
    )


def detect_heatwaves(daily: DataFrame, p90: DataFrame) -> DataFrame:
    """Flag hot days and give each heatwave an id (gaps-and-islands)."""
    season = (
        add_season_day(daily)
        .where(F.col("season_day").between(0, SEASON_DAYS - 1))
        .join(p90, ["station_id", "season_day"])
        .withColumn("is_hot", F.coalesce(F.col("tmax") > F.col("tmax_p90"), F.lit(False)))
    )

    # Within one run of consecutive hot days, date minus row number is constant.
    in_order = Window.partitionBy("station_id", "is_hot").orderBy("date")
    run = Window.partitionBy("station_id", "is_hot", "island")
    is_heatwave = F.col("is_hot") & (F.count("*").over(run) >= MIN_RUN)
    heatwave_id = F.concat_ws("_", "station_id", F.date_format(F.min("date").over(run), "yyyyMMdd"))

    return (
        season.withColumn("island", F.date_sub("date", F.row_number().over(in_order)))
        .withColumn("heatwave_id", F.when(is_heatwave, heatwave_id))
        .select(
            "station_id",
            "date",
            F.col("year").cast("int").alias("season"),
            "tmax",
            "tmin",
            "tmax_p90",
            "is_hot",
            "heatwave_id",
        )
    )


def parse_stations(lines: DataFrame, countries: list[str]) -> DataFrame:
    """Parse NOAA's fixed-width station list."""
    field = lambda start, end: F.trim(F.substring("value", start, end - start + 1))  # noqa: E731
    return lines.select(
        field(1, 11).alias("station_id"),
        field(1, 2).alias("country_code"),
        field(42, 71).alias("station_name"),
        field(13, 20).cast("double").alias("latitude"),
        field(22, 30).cast("double").alias("longitude"),
        # -999.9 is NOAA's code for a missing elevation.
        F.when(field(32, 37).cast("double") > -999, field(32, 37).cast("double")).alias(
            "elevation_m"
        ),
    ).where(F.col("country_code").isin(countries))
