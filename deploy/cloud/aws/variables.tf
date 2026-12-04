variable "region" {
  type = string
}

variable "customer" {
  type = string
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,21}$", var.customer))
    error_message = "Use a customer DNS label of up to 22 characters."
  }
}

variable "vpc_id" {
  type = string
}

variable "instance_subnet_id" {
  type = string
}

variable "edge_subnet_ids" {
  type = list(string)
  validation {
    condition     = length(distinct(var.edge_subnet_ids)) >= 2
    error_message = "Provide at least two edge subnets in different availability zones."
  }
}

variable "https_cidrs" {
  type    = list(string)
  default = ["0.0.0.0/0"]
}

variable "public_zone_id" {
  type = string
}

variable "docker_ready_ami" {
  type        = string
  description = "Linux AMI with Docker Compose v2, Python 3, OpenSSL, AWS CLI v2 and SSM Agent."
}

variable "instance_type" {
  type    = string
  default = "m7i.xlarge"
}

variable "disk_size_gib" {
  type    = number
  default = 100
}

variable "release_archive_bucket" {
  type = string
  validation {
    condition     = can(regex("^[a-z0-9.-]+$", var.release_archive_bucket))
    error_message = "Provide an S3 bucket name."
  }
}

variable "release_archive_key" {
  type = string
  validation {
    condition     = can(regex("^[a-zA-Z0-9_./-]+$", var.release_archive_key))
    error_message = "Provide an S3 artifact key with URL-safe characters."
  }
}

variable "release_archive_sha256" {
  type = string
  validation {
    condition     = can(regex("^[0-9a-f]{64}$", var.release_archive_sha256))
    error_message = "Provide the archive SHA-256 digest."
  }
}

variable "backup_retention_days" {
  type    = number
  default = 30
  validation {
    condition     = var.backup_retention_days >= 1 && floor(var.backup_retention_days) == var.backup_retention_days
    error_message = "Backup retention must be a positive number of days."
  }
}
