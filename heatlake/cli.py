"""heatlake plan | stations | ingest | clean | detect | dbt | dashboard | run

Every pipeline step is one command. Airflow, the Makefile and GitHub Actions all call these.
"""

import argparse
import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from heatlake import ingest
from heatlake.config import Settings
from heatlake.java import find_java


def run_spark(s: Settings, job: str, years: str = "") -> None:
    args = [x for pair in s.spark_args(job, s.bronze, years).items() for x in pair]
    memory = os.environ.get("HEATLAKE_SPARK_MEMORY") or "4g"
    # Local mode runs everything in the driver, whose memory must be set before Java starts.
    env = os.environ | {
        "JAVA_HOME": find_java(),
        "PYSPARK_SUBMIT_ARGS": f"--driver-memory {memory} pyspark-shell",
    }
    subprocess.run([sys.executable, "-m", "heatlake.jobs", *args], check=True, env=env)


def run_dbt(s: Settings, target: str) -> None:
    project = Path(__file__).parent.parent / "warehouse"
    first, last = s.baseline.split("-")
    variables = json.dumps({"baseline_first": int(first), "baseline_last": int(last)})
    env = os.environ | {"HEATLAKE_LAKE": s.lake if "://" in s.lake else str(Path(s.lake).resolve())}
    dbt = Path(sys.executable).parent / "dbt"
    command = [str(dbt), "build", "--target", target, "--vars", variables]
    subprocess.run(
        [*command, "--project-dir", str(project), "--profiles-dir", str(project)],
        check=True,
        env=env,
    )


def parse_years(text: str) -> list[int]:
    return [int(y) for y in text.split(",") if y]


def main() -> None:
    p = argparse.ArgumentParser(prog="heatlake", description=__doc__)
    sub = p.add_subparsers(dest="command", required=True)
    for name in ("plan", "run"):
        c = sub.add_parser(name)
        c.add_argument("--full", action="store_true", help="reprocess every year")
    for name in ("ingest", "clean"):
        sub.add_parser(name).add_argument("--years", required=True, help="e.g. 2025,2026")
    sub.add_parser("stations", help="copy the station list")
    sub.add_parser("detect")
    for name in ("dbt", "dashboard"):
        c = sub.add_parser(name)
        c.add_argument("--target", default=os.environ.get("HEATLAKE_TARGET") or "local")
    a = p.parse_args()
    s = Settings()

    def do_ingest(years: list[int]) -> None:
        with ThreadPoolExecutor(4) as pool:
            list(pool.map(lambda y: ingest.ingest_year(s, y), years))

    def do_dashboard(target: str) -> None:
        from heatlake.dashboard import build

        print(f"dashboard written to {build(s, target)}")

    match a.command:
        case "plan":
            print(json.dumps(ingest.plan(s, a.full)))
        case "stations":
            ingest.ingest_stations(s)
        case "ingest":
            do_ingest(parse_years(a.years))
        case "clean":
            run_spark(s, "clean", a.years)
        case "detect":
            run_spark(s, "detect")
        case "dbt":
            run_dbt(s, a.target)
        case "dashboard":
            do_dashboard(a.target)
        case "run":
            find_java()  # fail now, not after a long download
            years = ingest.plan(s, a.full)
            print(f"processing {len(years)} years: {years[0]} to {years[-1]}")
            ingest.ingest_stations(s)
            do_ingest(years)
            run_spark(s, "clean", ",".join(map(str, years)))
            run_spark(s, "detect")
            run_dbt(s, "local")
            do_dashboard("local")


if __name__ == "__main__":
    main()
