# Everything the AWS mode needs: one bucket, one Glue job, two tables, one Athena workgroup.
# Nothing here runs or costs money by itself, apart from the storage of a small bucket.

terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.4"
    }
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { project = var.name }
  }
}

variable "region" {
  description = "Keep us-east-1: NOAA's bucket is there, so Glue reads it without transfer cost."
  type        = string
  default     = "us-east-1"
}

variable "name" {
  type    = string
  default = "heatlake"
}

data "aws_caller_identity" "me" {}

locals {
  lake = "s3://${aws_s3_bucket.lake.id}"
}

# ---------- storage

resource "aws_s3_bucket" "lake" {
  bucket        = "${var.name}-${data.aws_caller_identity.me.account_id}"
  force_destroy = true # everything in it can be rebuilt from NOAA's archive
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    id     = "delete-query-results"
    status = "Enabled"
    filter {
      prefix = "athena/"
    }
    expiration {
      days = 7
    }
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

# ---------- Spark on Glue

data "archive_file" "package" {
  type        = "zip"
  output_path = "${path.module}/.terraform/heatlake.zip"
  dynamic "source" {
    for_each = fileset("${path.module}/../heatlake", "*.py")
    content {
      filename = "heatlake/${source.value}"
      content  = file("${path.module}/../heatlake/${source.value}")
    }
  }
}

resource "aws_s3_object" "package" {
  bucket = aws_s3_bucket.lake.id
  key    = "code/heatlake-${data.archive_file.package.output_md5}.zip"
  source = data.archive_file.package.output_path
}

resource "aws_s3_object" "entry" {
  bucket = aws_s3_bucket.lake.id
  key    = "code/glue_entry.py"
  source = "${path.module}/glue_entry.py"
  etag   = filemd5("${path.module}/glue_entry.py")
}

resource "aws_glue_job" "spark" {
  name              = var.name
  role_arn          = aws_iam_role.glue.arn
  glue_version      = "5.1" # Spark 3.5, Python 3.11: the same as pyproject.toml
  worker_type       = "G.1X"
  number_of_workers = 4
  timeout           = 60 # minutes, so a stuck job cannot run up a bill

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${aws_s3_bucket.lake.id}/${aws_s3_object.entry.key}"
  }

  default_arguments = {
    "--extra-py-files"      = "s3://${aws_s3_bucket.lake.id}/${aws_s3_object.package.key}"
    "--enable-auto-scaling" = "true"
    "--enable-metrics"      = "true"
    "--TempDir"             = "${local.lake}/tmp/"
  }
}

data "aws_iam_policy_document" "assume_glue" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "glue" {
  name               = "${var.name}-glue"
  assume_role_policy = data.aws_iam_policy_document.assume_glue.json
}

data "aws_iam_policy_document" "glue" {
  statement {
    sid       = "ReadNoaa"
    actions   = ["s3:GetObject", "s3:ListBucket"]
    resources = ["arn:aws:s3:::noaa-ghcn-pds", "arn:aws:s3:::noaa-ghcn-pds/*"]
  }
  statement {
    sid       = "ListLake"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.lake.arn]
  }
  statement {
    sid       = "UseLake"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.lake.arn}/*"]
  }
  statement {
    sid       = "Logs"
    actions   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["arn:aws:logs:${var.region}:${data.aws_caller_identity.me.account_id}:log-group:/aws-glue/*"]
  }
  statement {
    sid       = "Metrics"
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "glue" {
  name   = "lake-access"
  role   = aws_iam_role.glue.id
  policy = data.aws_iam_policy_document.glue.json
}

# ---------- tables for Athena

resource "aws_glue_catalog_database" "lake" {
  name = replace(var.name, "-", "_")
}

locals {
  tables = {
    daily_heat = {
      station_id  = "string"
      date        = "date"
      season      = "int"
      tmax        = "double"
      tmin        = "double"
      tmax_p90    = "double"
      is_hot      = "boolean"
      heatwave_id = "string"
    }
    stations = {
      station_id   = "string"
      country_code = "string"
      station_name = "string"
      latitude     = "double"
      longitude    = "double"
      elevation_m  = "double"
    }
  }
}

resource "aws_glue_catalog_table" "silver" {
  for_each      = local.tables
  name          = each.key
  database_name = aws_glue_catalog_database.lake.name
  table_type    = "EXTERNAL_TABLE"
  parameters    = { classification = "parquet" }

  storage_descriptor {
    location      = "${local.lake}/silver/${each.key}/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }
    dynamic "columns" { # Parquet columns are matched by name, so their order is free
      for_each = each.value
      content {
        name = columns.key
        type = columns.value
      }
    }
  }
}

resource "aws_athena_workgroup" "lake" {
  name          = var.name
  force_destroy = true
  configuration {
    # Athena bills by data scanned. A query above 10 GB is a mistake here, so stop it.
    bytes_scanned_cutoff_per_query = 10 * 1024 * 1024 * 1024
    # dbt has to choose the location of its own tables.
    enforce_workgroup_configuration = false
    result_configuration {
      output_location = "${local.lake}/athena/"
    }
  }
}

output "env" {
  description = "Paste into .env"
  value       = <<-EOT
    HEATLAKE_TARGET=aws
    HEATLAKE_LAKE=${local.lake}
    AWS_REGION=${var.region}
  EOT
}
