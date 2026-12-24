variable "aws_region" {
  description = "The AWS region to deploy the EKS cluster in"
  type        = string
  default     = "us-east-1"
}

variable "kubernetes_version" {
  description = "EKS Kubernetes version; kept in step with the kind node image used for local testing"
  type        = string
  default     = "1.36"
}
