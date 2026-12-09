output "bucket_name" {
  description = "Nome do bucket S3 privado criado para o Data Lake."
  value       = var.bucket_name
}

output "glue_database_name" {
  description = "Nome do banco de dados no AWS Glue Data Catalog."
  value       = aws_glue_catalog_database.mercadofacil.name
}

output "glue_job_name" {
  description = "Nome do AWS Glue Job 4.0 (glueetl)."
  value       = aws_glue_job.etl_mercadofacil.name
}

output "glue_crawler_name" {
  description = "Nome do AWS Glue Crawler apontando para a camada gold."
  value       = aws_glue_crawler.gold.name
}

output "glue_script_s3_uri" {
  description = "URI S3 do script PySpark enviado para execução no Glue."
  value       = "s3://${var.bucket_name}/${aws_s3_object.glue_script.key}"
}

output "athena_output_location" {
  description = "Prefixo S3 destinado aos resultados das consultas do Amazon Athena."
  value       = "s3://${var.bucket_name}/athena-results/"
}

