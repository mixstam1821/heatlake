# Running on AWS

Same code, different engines: Spark runs on **Glue**, dbt runs on **Athena**, data lives in **S3**.
Airflow stays on your machine and starts the jobs. A managed Airflow would cost more than
everything else together for one run a week.

| Step | Local | AWS |
|---|---|---|
| Raw data | copied to `lake/bronze` | read directly from NOAA's bucket |
| Spark | in the Airflow container | Glue 5.1 job, up to 4 workers |
| dbt | DuckDB | Athena |
| Tables | Parquet files | Parquet files + Glue Data Catalog |

## Steps

1. Have AWS credentials in `~/.aws` that may manage S3, Glue, IAM and Athena.
2. Create the resources and copy the printed settings into `.env`:

   ```bash
   cd infra
   terraform init && terraform apply
   terraform output -raw env >> ../.env
   echo "AWS_DIR=$HOME/.aws" >> ../.env
   ```

3. Start Airflow and trigger the `heatlake` DAG:

   ```bash
   make up
   ```

4. Remove everything when you are done, including the data:

   ```bash
   cd infra && terraform destroy
   ```

## Cost

You pay for Glue worker time, data scanned by Athena, and a small amount of S3 storage. Nothing
runs between DAG runs. Check the [Glue](https://aws.amazon.com/glue/pricing/) and
[Athena](https://aws.amazon.com/athena/pricing/) prices for your region, and set an AWS Budget
alert before the first run. The job has a 60 minute limit and Athena a 10 GB limit per query.
