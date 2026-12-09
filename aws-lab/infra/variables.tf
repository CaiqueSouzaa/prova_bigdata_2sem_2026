variable "aws_region" {
  description = "Região AWS obrigatória do AWS Academy Learner Lab."
  type        = string
  default     = "us-east-1"

  validation {
    condition     = var.aws_region == "us-east-1"
    error_message = "No AWS Academy Learner Lab, a região deve ser us-east-1."
  }
}

variable "lab_role_arn" {
  description = "ARN da LabRole pré-existente no AWS Academy Learner Lab (não criar IAM)."
  type        = string

  validation {
    condition     = can(regex("^arn:aws:iam::[0-9]{12}:role/.+$", var.lab_role_arn))
    error_message = "Informe um ARN IAM válido para a LabRole (ex.: arn:aws:iam::123456789012:role/LabRole)."
  }
}

variable "bucket_name" {
  description = "Nome globalmente único do bucket S3 privado do Data Lake."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$", var.bucket_name))
    error_message = "O nome do bucket deve conter apenas letras minúsculas, números e hífens (3 a 63 caracteres)."
  }
}

variable "project_prefix" {
  description = "Prefixo lógico aplicado aos recursos de catálogo, job e crawler."
  type        = string
  default     = "mercadofacil"
}

variable "glue_worker_type" {
  description = "Tipo de worker do AWS Glue 4.0 (G.1X = 1 DPU / 4 vCPU / 16 GB RAM)."
  type        = string
  default     = "G.1X"
}

variable "glue_number_of_workers" {
  description = "Quantidade de workers (DPUs) do AWS Glue Job."
  type        = number
  default     = 2

  validation {
    condition     = var.glue_number_of_workers >= 2 && var.glue_number_of_workers <= 10
    error_message = "Use entre 2 e 10 workers para equilibrar desempenho e limites do Learner Lab."
  }
}

