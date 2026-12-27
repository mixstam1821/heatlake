"""Spark entry points. The same file runs on a laptop and as the AWS Glue job.

python -m heatlake.jobs --job clean  --years 2025,2026 --source ... --daily ...
python -m heatlake.jobs --job detect --daily ... --daily-heat ... --stations ...
"""

import argparse

from pyspark.sql import SparkSession

from heatlake import transforms as T


def clean(spark: SparkSession, a: argparse.Namespace) -> None:
    root = f"{a.source}/parquet/by_year"
    # NOAA has no folder for a year that has just started, so ask before reading.
    path = spark._jvm.org.apache.hadoop.fs.Path(root)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    parts = [
        p
        for year in a.years.split(",")
        for element in ("TMAX", "TMIN")
        if fs.exists(
            spark._jvm.org.apache.hadoop.fs.Path(p := f"{root}/YEAR={year}/ELEMENT={element}")
        )
    ]
    if not parts:
        raise SystemExit(f"No source data under {root} for {a.years}")

    raw = spark.read.option("basePath", root).parquet(*parts)
    (
        T.clean_daily(raw, a.countries.split(","))
        .repartition("year")
        .sortWithinPartitions("station_id", "date")
        # With dynamic overwrite only the years in this run are replaced, so re-runs are safe.
        .write.mode("overwrite")
        .partitionBy("year")
        .parquet(a.daily)
    )


def detect(spark: SparkSession, a: argparse.Namespace) -> None:
    daily = spark.read.parquet(a.daily)
    first, last = (int(y) for y in a.baseline.split("-"))
    p90 = T.thresholds(daily, (first, last), a.min_baseline_years)
    heat = T.detect_heatwaves(daily, p90)
    heat.repartition(8, "station_id").sortWithinPartitions("station_id", "date").write.mode(
        "overwrite"
    ).option("partitionOverwriteMode", "static").parquet(a.daily_heat)

    lines = spark.read.text(f"{a.source}/ghcnd-stations.txt")
    T.parse_stations(lines, a.countries.split(",")).coalesce(1).write.mode("overwrite").parquet(
        a.stations
    )

    kept = spark.read.parquet(a.daily_heat).select("station_id").distinct().count()
    print(f"{kept} stations have a usable {a.baseline} baseline")
    if kept == 0:
        raise SystemExit("No station has enough baseline data: check HEATLAKE_BASELINE")


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--job", choices=["clean", "detect"], required=True)
    p.add_argument("--source", required=True)
    p.add_argument("--daily", required=True)
    p.add_argument("--daily-heat")
    p.add_argument("--stations")
    p.add_argument("--countries", required=True)
    p.add_argument("--years", default="")
    p.add_argument("--baseline", default="1961-1990")
    p.add_argument("--min-baseline-years", type=int, default=24)
    # Glue adds arguments of its own, which we ignore.
    args, _ = p.parse_known_args(argv)

    spark = (
        SparkSession.builder.appName(f"heatlake-{args.job}")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    {"clean": clean, "detect": detect}[args.job](spark, args)


if __name__ == "__main__":
    main()
