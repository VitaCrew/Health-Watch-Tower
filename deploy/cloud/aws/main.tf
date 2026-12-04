terraform {
  required_version = ">= 1.8.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = {
      SuperTowerCustomer = var.customer
      ManagedBy          = "OpenTofu"
    }
  }
}

data "aws_partition" "current" {}
data "aws_caller_identity" "current" {}
data "aws_route53_zone" "public" {
  zone_id = var.public_zone_id
}

locals {
  name     = "wt-${var.customer}"
  hostname = "${var.customer}.${trimsuffix(data.aws_route53_zone.public.name, ".")}"
  bucket   = "${local.name}-${data.aws_caller_identity.current.account_id}-backups"
}

resource "aws_security_group" "edge" {
  name_prefix = "${local.name}-edge-"
  vpc_id      = var.vpc_id
}

resource "aws_security_group" "instance" {
  name_prefix = "${local.name}-instance-"
  vpc_id      = var.vpc_id
}

resource "aws_vpc_security_group_ingress_rule" "edge_https" {
  for_each          = toset(var.https_cidrs)
  security_group_id = aws_security_group.edge.id
  cidr_ipv4         = each.value
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}

resource "aws_vpc_security_group_egress_rule" "edge_to_instance" {
  security_group_id            = aws_security_group.edge.id
  referenced_security_group_id = aws_security_group.instance.id
  ip_protocol                  = "tcp"
  from_port                    = 8443
  to_port                      = 8443
}

resource "aws_vpc_security_group_ingress_rule" "instance_from_edge" {
  security_group_id            = aws_security_group.instance.id
  referenced_security_group_id = aws_security_group.edge.id
  ip_protocol                  = "tcp"
  from_port                    = 8443
  to_port                      = 8443
}

resource "aws_vpc_security_group_egress_rule" "instance_https" {
  security_group_id = aws_security_group.instance.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}

resource "aws_acm_certificate" "edge" {
  domain_name       = local.hostname
  validation_method = "DNS"
  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_route53_record" "certificate" {
  zone_id = var.public_zone_id
  name    = one(aws_acm_certificate.edge.domain_validation_options).resource_record_name
  type    = one(aws_acm_certificate.edge.domain_validation_options).resource_record_type
  ttl     = 60
  records = [one(aws_acm_certificate.edge.domain_validation_options).resource_record_value]
}

resource "aws_acm_certificate_validation" "edge" {
  certificate_arn         = aws_acm_certificate.edge.arn
  validation_record_fqdns = [aws_route53_record.certificate.fqdn]
}

resource "aws_lb" "edge" {
  name_prefix                = "wt-"
  load_balancer_type         = "application"
  internal                   = false
  subnets                    = var.edge_subnet_ids
  security_groups            = [aws_security_group.edge.id]
  idle_timeout               = 660
  drop_invalid_header_fields = true
}

resource "aws_lb_target_group" "instance" {
  name_prefix = "wt-"
  protocol    = "HTTPS"
  port        = 8443
  vpc_id      = var.vpc_id
  health_check {
    protocol = "HTTPS"
    path     = "/healthz"
    matcher  = "200"
  }
}

resource "aws_lb_listener" "https" {
  load_balancer_arn = aws_lb.edge.arn
  port              = 443
  protocol          = "HTTPS"
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-2021-06"
  certificate_arn   = aws_acm_certificate_validation.edge.certificate_arn
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.instance.arn
  }
}

resource "aws_route53_record" "customer" {
  zone_id = var.public_zone_id
  name    = local.hostname
  type    = "A"
  alias {
    name                   = aws_lb.edge.dns_name
    zone_id                = aws_lb.edge.zone_id
    evaluate_target_health = true
  }
}

resource "aws_secretsmanager_secret" "settings" {
  name        = "super-tower/${var.customer}/deployment"
  description = "Approved OIDC and runtime settings. Populate the version outside OpenTofu."
}

resource "aws_kms_key" "backup" {
  description         = "Super Planet ${var.customer} backups"
  enable_key_rotation = true
}

resource "aws_s3_bucket" "backup" {
  bucket = local.bucket
}

resource "aws_s3_bucket_public_access_block" "backup" {
  bucket                  = aws_s3_bucket.backup.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "backup" {
  bucket = aws_s3_bucket.backup.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "backup" {
  bucket = aws_s3_bucket.backup.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.backup.arn
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "backup" {
  bucket     = aws_s3_bucket.backup.id
  depends_on = [aws_s3_bucket_versioning.backup]
  rule {
    id     = "checkpoint-retention"
    status = "Enabled"
    filter {
      prefix = "checkpoints/"
    }
    expiration {
      days = var.backup_retention_days
    }
    noncurrent_version_expiration {
      noncurrent_days = var.backup_retention_days
    }
    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }
}

data "aws_iam_policy_document" "instance_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "instance" {
  name_prefix        = "${local.name}-"
  assume_role_policy = data.aws_iam_policy_document.instance_trust.json
}

resource "aws_iam_role_policy_attachment" "ssm" {
  role       = aws_iam_role.instance.name
  policy_arn = "arn:${data.aws_partition.current.partition}:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

data "aws_iam_policy_document" "instance" {
  statement {
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [aws_secretsmanager_secret.settings.arn]
  }
  statement {
    actions   = ["s3:GetObject"]
    resources = ["arn:${data.aws_partition.current.partition}:s3:::${var.release_archive_bucket}/${var.release_archive_key}"]
  }
  statement {
    actions   = ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload"]
    resources = ["${aws_s3_bucket.backup.arn}/checkpoints/*", "${aws_s3_bucket.backup.arn}/privacy/*"]
  }
  statement {
    actions   = ["kms:GenerateDataKey", "kms:Decrypt"]
    resources = [aws_kms_key.backup.arn]
    condition {
      test     = "StringEquals"
      variable = "kms:ViaService"
      values   = ["s3.${var.region}.${data.aws_partition.current.dns_suffix}"]
    }
  }
}

resource "aws_iam_role_policy" "instance" {
  role   = aws_iam_role.instance.id
  policy = data.aws_iam_policy_document.instance.json
}

resource "aws_iam_instance_profile" "instance" {
  name_prefix = "${local.name}-"
  role        = aws_iam_role.instance.name
}

resource "aws_instance" "customer" {
  ami                         = var.docker_ready_ami
  instance_type               = var.instance_type
  subnet_id                   = var.instance_subnet_id
  associate_public_ip_address = false
  vpc_security_group_ids      = [aws_security_group.instance.id]
  iam_instance_profile        = aws_iam_instance_profile.instance.name
  root_block_device {
    encrypted   = true
    volume_type = "gp3"
    volume_size = var.disk_size_gib
  }
  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
  }
  user_data = templatefile("${path.module}/bootstrap.sh.tftpl", {
    customer     = var.customer
    public_url   = "https://${local.hostname}"
    archive      = "s3://${var.release_archive_bucket}/${var.release_archive_key}"
    archive_hash = var.release_archive_sha256
    secret       = aws_secretsmanager_secret.settings.arn
    region       = var.region
    vault        = "s3://${aws_s3_bucket.backup.bucket}"
    kms_key      = aws_kms_key.backup.arn
  })
  depends_on = [
    aws_iam_role_policy_attachment.ssm,
    aws_iam_role_policy.instance,
    aws_s3_bucket_server_side_encryption_configuration.backup,
  ]
}

resource "aws_lb_target_group_attachment" "customer" {
  target_group_arn = aws_lb_target_group.instance.arn
  target_id        = aws_instance.customer.id
  port             = 8443
}

output "public_url" {
  value = "https://${local.hostname}"
}

output "instance_id" {
  value = aws_instance.customer.id
}

output "settings_secret_arn" {
  value = aws_secretsmanager_secret.settings.arn
}

output "backup_vault" {
  value = "s3://${aws_s3_bucket.backup.bucket}"
}
