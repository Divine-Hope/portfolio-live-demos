variable "region" {
  description = "AWS region for everything except CloudFront, which is global."
  type        = string
  default     = "eu-west-1"
}

variable "project" {
  description = "Prefix for names, and the value of the project tag."
  type        = string
  default     = "livedemos"
}

variable "budget_email" {
  description = "Where budget emails go. Set it in terraform.tfvars (gitignored)."
  type        = string
  sensitive   = true

  validation {
    condition     = can(regex("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$", var.budget_email))
    error_message = "budget_email must be an email address."
  }
}

variable "monthly_budget_usd" {
  description = "Monthly cost budget for this account, in USD (AWS Budgets bills in USD)."
  type        = number
  default     = 10
}

variable "archive_reader_account_ids" {
  description = "AWS accounts that may read the archive's wikipedia/ prefix, and nothing else. Account ids, so set in terraform.tfvars, never in git."
  type        = list(string)

  validation {
    condition     = alltrue([for id in var.archive_reader_account_ids : can(regex("^[0-9]{12}$", id))])
    error_message = "archive_reader_account_ids must be 12-digit AWS account ids."
  }
}
