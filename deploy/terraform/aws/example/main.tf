# The project of examples/production, once a day. Build its image and push it to a registry first, and
# replace what is in <angle brackets>.

terraform {
  required_version = ">= 1.9"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }

  # Keep the state in a bucket when more than one person or a pipeline applies it.
  # backend "s3" {}
}

provider "aws" {
  region = "eu-north-1"
}

module "pqflow" {
  # From another repository: "github.com/nandanthakur/pqflow//deploy/terraform/aws?ref=<release>"
  source = "../"

  name       = "pqflow-prod"
  image      = "<account-id>.dkr.ecr.eu-north-1.amazonaws.com/sales:<tag>"
  sources    = ["s3://<bucket>/sources"]
  output_dir = "s3://<bucket>/output"
  schedule   = "cron(0 3 * * ? *)"

  environment = {
    PQFLOW_OUTPUT_DIR = "s3://<bucket>/output"
  }
  # secrets = {
  #   ORDERS_DB_URL = "arn:aws:secretsmanager:eu-north-1:<account-id>:secret:<name>"
  # }

  subnets         = ["<subnet-id>"]
  security_groups = ["<security-group-id>"]
  # alert_topic   = "arn:aws:sns:eu-north-1:<account-id>:<topic>"
}
