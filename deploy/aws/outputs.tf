output "triplox_endpoint" {
  description = "Triplox wire-protocol endpoint (reachable from admin_cidr)."
  value       = "${aws_eip.triplox.public_ip}:${var.triplox_port}"
}

output "triplox_public_ip" {
  description = "Public IP of the Triplox server."
  value       = aws_eip.triplox.public_ip
}

output "triplox_private_ip" {
  description = "Private IP of the Triplox server."
  value       = aws_instance.triplox.private_ip
}

output "loadgen_public_ip" {
  description = "Public IP of the optional load generator (null when disabled)."
  value       = try(aws_eip.loadgen[0].public_ip, null)
}

output "s3_buckets" {
  description = "Provisioned S3 buckets."
  value = {
    triplox = aws_s3_bucket.triplox.id
  }
}

output "ssm_sessions" {
  description = "Open a shell on a node via Session Manager (no SSH)."
  value = {
    triplox = "aws ssm start-session --region ${var.region} --target ${aws_instance.triplox.id}"
    loadgen = try("aws ssm start-session --region ${var.region} --target ${aws_instance.loadgen[0].id}", null)
  }
}
