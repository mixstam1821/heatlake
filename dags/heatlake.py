"""Weekly refresh of the heatwave dashboard.

    HEATLAKE_TARGET=local   everything runs in this container, data stays in ./lake
    HEATLAKE_TARGET=aws     Spark runs on AWS Glue, dbt runs on Athena, data stays in S3

The tasks only call the `heatlake` command, so any step can be repeated by hand in a terminal.
"""

import json
import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

from heatlake.config import Settings

TARGET = os.environ.get("HEATLAKE_TARGET") or "local"
YEARS = "{{ ti.xcom_pull(task_ids='plan') | join(',') }}"


def ingest_command(year: int) -> str:
    return f"heatlake ingest --years {year}"


with DAG(
    dag_id="heatlake",
    description="NOAA station data -> PySpark -> dbt -> dashboard",
    schedule="17 5 * * 1",  # Mondays 05:17 UTC
    start_date=datetime(2026, 1, 1),
    catchup=False,  # `plan` finds missing years by itself, so there are no old runs to replay
    max_active_runs=1,  # two runs must never write the same table
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    params={"full": Param(False, type="boolean", description="Reprocess every year")},
    tags=["climate", TARGET],
    doc_md=__doc__,
) as dag:
    # Prints a JSON list of years. The first run gets all of them, later runs only the newest two.
    plan = BashOperator(
        task_id="plan",
        bash_command="heatlake plan {{ '--full' if params.full else '' }}",
        output_processor=json.loads,
    )

    if TARGET == "aws":
        from airflow.providers.amazon.aws.operators.glue import GlueJobOperator

        settings = Settings()

        def glue(job: str, years: str = "") -> GlueJobOperator:
            return GlueJobOperator(
                task_id=job,
                job_name=os.environ.get("HEATLAKE_GLUE_JOB") or "heatlake",
                region_name=os.environ.get("AWS_REGION") or "us-east-1",
                aws_conn_id=None,  # use the normal AWS credential chain
                # NOAA's data is already on S3, so Glue reads it there and nothing is copied.
                script_args=settings.spark_args(job, settings.source, years),
                wait_for_completion=True,
            )

        clean, detect = glue("clean", YEARS), glue("detect")
        plan >> clean
    else:
        stations = BashOperator(task_id="stations", bash_command="heatlake stations")
        # One task per year: they download in parallel, and a failed year retries alone.
        ingest = BashOperator.partial(task_id="ingest", max_active_tis_per_dag=4).expand(
            bash_command=plan.output.map(ingest_command)
        )
        clean = BashOperator(task_id="clean", bash_command=f"heatlake clean --years {YEARS}")
        detect = BashOperator(task_id="detect", bash_command="heatlake detect")
        ingest >> clean
        stations >> detect

    # `dbt build` runs each model and then its tests. A failed test stops the dashboard update.
    dbt = BashOperator(task_id="dbt", bash_command=f"heatlake dbt --target {TARGET}")
    dashboard = BashOperator(
        task_id="dashboard", bash_command=f"heatlake dashboard --target {TARGET}"
    )

    clean >> detect >> dbt >> dashboard
