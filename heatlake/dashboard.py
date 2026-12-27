"""Turn the dbt marts into one static HTML page (no server needed)."""

import json
import os
from datetime import date
from pathlib import Path

from heatlake.config import Settings

HERE = Path(__file__).parent

QUERIES = {
    "stations": """
        select station_id, station_name, country_name, latitude, longitude,
               baseline_heatwave_days, recent_heatwave_days, change_heatwave_days,
               baseline_tropical_nights, recent_tropical_nights, recent_first, recent_last
        from mart_station_change order by station_id""",
    "timeline": """
        select area, season, stations, heatwave_days_anomaly
        from mart_country_season order by area, season""",
    "seasons": """
        select f.station_id, f.season, f.heatwave_days
        from fct_station_season f
        join mart_station_change m on m.station_id = f.station_id
        where f.is_complete order by f.station_id, f.season""",
    # The ten most severe per country, so the country filter always has something to show.
    "heatwaves": """
        select * from (
            select d.station_name, d.country_name, h.started_on, h.duration_days,
                   h.peak_tmax, h.severity,
                   row_number() over (partition by d.country_name order by h.severity desc) as n
            from fct_heatwave h join dim_station d on d.station_id = h.station_id
        ) ranked where n <= 10 order by severity desc""",
}


def query_marts(settings: Settings, target: str) -> dict[str, list[dict]]:
    if target == "aws":
        from pyathena import connect

        connection = connect(
            work_group=os.environ.get("HEATLAKE_ATHENA_WORKGROUP") or "heatlake",
            schema_name=os.environ.get("HEATLAKE_GLUE_DB") or "heatlake",
            s3_staging_dir=f"{settings.lake}/athena/",
            region_name=os.environ.get("AWS_REGION") or "us-east-1",
        )
    else:
        import duckdb

        connection = duckdb.connect(f"{settings.lake}/warehouse.duckdb", read_only=True)

    result = {}
    with connection:
        cursor = connection.cursor()
        for name, sql in QUERIES.items():
            cursor.execute(sql)
            columns = [c[0] for c in cursor.description]
            result[name] = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
    return result


def to_json(value: object) -> str:
    def default(v: object) -> str | float:
        return v.isoformat() if isinstance(v, date) else float(v)  # date or Decimal

    # "</" would end the script tag early.
    return json.dumps(value, default=default, separators=(",", ":")).replace("</", "<\\/")


def compact(marts: dict[str, list[dict]]) -> dict:
    """Round, and store each station's history as one list to keep the page small."""
    for rows in marts.values():
        for row in rows:
            for key, value in row.items():
                if isinstance(value, float):
                    row[key] = round(value, 3 if key in ("latitude", "longitude") else 1)

    seasons = marts.pop("seasons")
    first = min(r["season"] for r in seasons)
    last = max(r["season"] for r in seasons)
    history: dict[str, list[int | None]] = {}
    for r in seasons:
        years = history.setdefault(r["station_id"], [None] * (last - first + 1))
        years[r["season"] - first] = r["heatwave_days"]
    return marts | {"history": history, "first_season": first, "last_season": last}


def build(settings: Settings, target: str = "local") -> Path:
    out = Path(os.environ.get("HEATLAKE_SITE") or "site")
    data = compact(query_marts(settings, target))
    if not data["stations"]:
        raise SystemExit("mart_station_change is empty: no station has enough recent seasons")
    data["baseline"] = settings.baseline.replace("-", "\u2013")
    data["updated"] = date.today().isoformat()
    data["demo"] = settings.is_demo

    page = (HERE / "dashboard.html").read_text(encoding="utf-8")
    page = page.replace("/*DATA*/null", to_json(data))
    page = page.replace("/*BASEMAP*/null", (HERE / "basemap.json").read_text(encoding="utf-8"))
    out.mkdir(parents=True, exist_ok=True)
    (out / "index.html").write_text(page, encoding="utf-8")
    return out / "index.html"
