terraform {
  required_version = ">= 1.5.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

variable "aws_region" {
  default = "me-central-1" # UAE Region for low GCC latency
}

variable "project_name" {
  default = "aws-lakehouse-zenith"
}

# 1. Encrypted Data Lake S3 Bucket
resource "aws_s3_bucket" "datalake" {
  bucket = "${var.project_name}-datalake-prod"
}

resource "aws_s3_bucket_server_side_encryption_configuration" "datalake_sse" {
  bucket = aws_s3_bucket.datalake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "datalake_block_public" {
  bucket                  = aws_s3_bucket.datalake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# 2. Glue Data Catalog Databases (Silver & Gold)
resource "aws_glue_catalog_database" "zenith_silver" {
  name = "zenith_silver"
}

resource "aws_glue_catalog_database" "zenith_gold" {
  name = "zenith_gold"
}

# 3. Least-Privilege IAM Role for AWS Glue ETL Jobs
resource "aws_iam_role" "glue_etl_role" {
  name = "${var.project_name}-glue-etl-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "://amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "glue_service_policy" {
  role       = aws_iam_role.glue_etl_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_iam_role_policy" "glue_s3_access" {
  name = "${var.project_name}-glue-s3-policy"
  role = aws_iam_role.glue_etl_role.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:ListBucket"
      ]
      Resource = [
        aws_s3_bucket.datalake.arn,
        "${aws_s3_bucket.datalake.arn}/*"
      ]
    }]
  })
}

# 4. AWS Lake Formation Tag for PII Governance
resource "aws_lakeformation_lf_tag" "pii_tag" {
  key    = "classification"
  values = ["public", "internal", "pii"]
}
