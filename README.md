# heatlake

**How much have Mediterranean heatwaves changed since 1961?**

heatlake answers this from daily weather station records. Every week it takes NOAA's public
archive on AWS, finds every heatwave at every long-running station in 21 countries, and publishes
the result as a dashboard.

![Dashboard with synthetic demo data](docs/demo.png)

*The screenshot uses the synthetic data of `make demo`. Run the pipeline to get the real numbers.*

## How it works

```mermaid
flowchart LR
    noaa[("NOAA GHCN-Daily<br/>public S3 bucket")] --> clean
    subgraph airflow [Airflow, weekly]
        clean["<b>PySpark: clean</b><br/>quality flags, units"] --> detect
        detect["<b>PySpark: detect</b><br/>thresholds, heatwaves"] --> dbt
        dbt["<b>dbt</b><br/>SQL models + 17 tests"] --> page["<b>Dashboard</b><br/>static HTML"]
    end
```

The same code runs in two places:

| | Laptop or GitHub Actions | AWS |
|---|---|---|
| Storage | `./lake` | S3 |
| PySpark | local mode | Glue |
| dbt | DuckDB | Athena |
| Setup | Docker Compose | Terraform |

## Quick start

**Try it offline** on synthetic data, in about a minute. Needs Java 17 or 21 and
[uv](https://docs.astral.sh/uv/):

```bash
make setup
make demo              # then open site/index.html
```

**Run it for real** in Airflow. Needs only Docker. No AWS account or API key:

```bash
make up                # then open http://localhost:8087 and trigger "heatlake"
```

The first run downloads every year since 1961, up to about 2 GB. Later runs refresh only the two
newest years. The dashboard is written to `site/index.html`.

**Publish it** on GitHub Pages: set *Settings → Pages → Source* to *GitHub Actions*, then run the
*Publish dashboard* workflow. It also runs by itself every month.

**Run it on AWS**: see [docs/aws.md](docs/aws.md).

## Method

- **Season:** 1 May to 30 September.
- **Hot day:** the maximum temperature is above the station's own 90th percentile for that
  calendar day. The percentile comes from 1961–1990, over a 15-day window (index CTX90pct in
  Perkins & Alexander, 2013).
- **Heatwave:** 3 or more hot days in a row. A missing day ends it.
- **Station:** needs 24 complete baseline seasons, and 5 of the last 10 to appear on the map.
- **Averages:** each station is compared with its own baseline first, then averaged. Stations
  that open or close therefore do not create false trends.

**Limits.** GHCN-Daily is quality controlled but not homogenised, so a single station can also
show a relocation or a growing city. Coverage differs a lot between countries: the dashboard
shows the number of stations behind every value. Exceedance rates are slightly low inside the
baseline period compared with outside it (Zhang et al., 2005), which adds a small upward step
after 1990.

## Where to look in the code

| Topic | File |
|---|---|
| Percentiles over a moving window with one shuffle | [`transforms.py`](heatlake/transforms.py), `thresholds` |
| Gaps-and-islands with window functions | [`transforms.py`](heatlake/transforms.py), `detect_heatwaves` |
| Safe re-runs with dynamic partition overwrite | [`jobs.py`](heatlake/jobs.py), `clean` |
| Incremental planning and source checks | [`ingest.py`](heatlake/ingest.py) |
| One DAG for two targets, one mapped task per year | [`dags/heatlake.py`](dags/heatlake.py) |
| SQL models that run on both DuckDB and Athena | [`warehouse/models`](warehouse/models) |
| Tests of the science, not only of nulls | [`warehouse/tests`](warehouse/tests) |
| Glue, Athena, S3 and IAM | [`infra/main.tf`](infra/main.tf) |

## Settings

Copy `.env.example` to `.env` for Docker, or export the variables for `make run`.

| Variable | Default | |
|---|---|---|
| `HEATLAKE_COUNTRIES` | 21 Mediterranean countries | FIPS codes, not ISO: Spain is `SP` |
| `HEATLAKE_BASELINE` | `1961-1990` | period that defines "normal" |
| `HEATLAKE_FIRST_YEAR` | `1961` | |
| `HEATLAKE_SPARK_MEMORY` | `4g` | for local Spark |

A later baseline such as `1991-2020` keeps more stations, but shows less change.

## Data and references

- Menne, M.J. et al. (2012): Global Historical Climatology Network - Daily (GHCN-Daily), Version 3.
  NOAA NCEI, [doi:10.7289/V5D21VHZ](https://doi.org/10.7289/V5D21VHZ).
  Served by [AWS Open Data](https://registry.opendata.aws/noaa-ghcn/).
- Perkins, S.E. & Alexander, L.V. (2013): On the measurement of heat waves. *J. Climate*, 26, 4500–4517.
- Zhang, X. et al. (2005): Avoiding inhomogeneity in percentile-based indices of temperature
  extremes. *J. Climate*, 18, 1641–1651.
- Borders: Natural Earth.

MIT license.
