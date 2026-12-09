# =============================================================================
# Infraestrutura do Data Lake da MercadoFacil — AWS Academy Learner Lab
# =============================================================================
# Nota sobre S3 no Learner Lab:
# O recurso nativo `aws_s3_bucket` do provider AWS 5.31.0 é bloqueado por uma
# SCP do Learner Lab. Como alternativa totalmente gerenciada pelo estado do
# Terraform (sem providers extras), utilizamos `terraform_data` com provisioners
# `local-exec` invocando a AWS CLI (`s3api` na criação com bloqueio público e
# criptografia SSE-S3, e `s3 rb --force` no destroy para esvaziar e remover).
# =============================================================================

resource "terraform_data" "datalake_bucket" {
  input = {
    bucket_name = var.bucket_name
    aws_region  = var.aws_region
  }

  provisioner "local-exec" {
    command = "aws s3api create-bucket --bucket ${self.input.bucket_name} --region ${self.input.aws_region}"
  }

  provisioner "local-exec" {
    command = "aws s3api put-public-access-block --bucket ${self.input.bucket_name} --region ${self.input.aws_region} --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true"
  }

  provisioner "local-exec" {
    command = "aws s3api put-bucket-encryption --bucket ${self.input.bucket_name} --region ${self.input.aws_region} --server-side-encryption-configuration file://${path.module}/sse_s3.json"
  }

  provisioner "local-exec" {
    when    = destroy
    command = "aws s3 rb s3://${self.input.bucket_name} --force --region ${self.input.aws_region}"
  }
}

resource "aws_s3_object" "glue_script" {
  bucket = var.bucket_name
  key    = "scripts/etl_mercadofacil.py"
  source = "${path.module}/../job/etl_mercadofacil.py"
  etag   = filemd5("${path.module}/../job/etl_mercadofacil.py")

  depends_on = [terraform_data.datalake_bucket]
}

resource "aws_glue_catalog_database" "mercadofacil" {
  name        = "${var.project_prefix}_gold_db"
  description = "Catálogo de tabelas analíticas (camada gold) da plataforma MercadoFacil."
}

resource "aws_glue_job" "etl_mercadofacil" {
  name              = "${var.project_prefix}-etl-medallion"
  role_arn          = var.lab_role_arn
  glue_version      = "4.0"
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_number_of_workers
  timeout           = 30

  command {
    name            = "glueetl"
    script_location = "s3://${var.bucket_name}/${aws_s3_object.glue_script.key}"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-metrics"                   = "true"
    "--TempDir"                          = "s3://${var.bucket_name}/tmp/"
    "--raw-path"                         = "s3://${var.bucket_name}/raw"
    "--silver-path"                      = "s3://${var.bucket_name}/silver"
    "--quarentena-path"                  = "s3://${var.bucket_name}/quarentena"
    "--gold-path"                        = "s3://${var.bucket_name}/gold"
  }

  depends_on = [aws_s3_object.glue_script]
}

resource "aws_glue_crawler" "gold" {
  name          = "${var.project_prefix}-gold-crawler"
  role          = var.lab_role_arn
  database_name = aws_glue_catalog_database.mercadofacil.name
  description   = "Crawler das tabelas Parquet da camada gold no Amazon S3."

  s3_target {
    path = "s3://${var.bucket_name}/gold/"
  }

  depends_on = [terraform_data.datalake_bucket]
}

