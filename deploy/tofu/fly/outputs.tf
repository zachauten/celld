output "celld_app_name" {
  description = "Fly.io application name for the celld fleet."
  value       = fly_app.celld.name
}

output "celld_public_url" {
  description = "Public HTTPS URL fronted by Fly Proxy."
  value       = "https://${fly_app.celld.name}.fly.dev"
}

output "celld_public_ipv4" {
  description = "Public IPv4 address for HTTP, SIP (5060), and RTP media UDP."
  value       = fly_ip.celld_v4.address
}

output "celld_sip_uri" {
  description = "Public SIP URI for the sip-media-echo example."
  value       = "sip:echo@${fly_ip.celld_v4.address}:5060"
}

output "celld_media_port_ranges" {
  description = "Per-node RTP/RTCP UDP port ranges."
  value       = var.celld_media_6pn ? [for _ in range(var.celld_node_count) : "20000-29999"] : local.media_port_ranges
}

output "celld_machine_ids" {
  description = "Fly Machine IDs for each celld node."
  value       = fly_machine.celld[*].id
}

output "celld_private_ips" {
  description = "Fly 6PN IPv6 addresses for each celld node."
  value       = fly_machine.celld[*].private_ip
}

output "lgtm_app_name" {
  description = "Private Fly.io application name for the Grafana OTel LGTM stack."
  value       = fly_app.lgtm.name
}

output "lgtm_otlp_http_endpoint" {
  description = "Internal 6PN OTLP/HTTP endpoint used by celld."
  value       = "http://${fly_app.lgtm.name}.internal:4318"
}

output "grafana_admin_user" {
  description = "Grafana admin username."
  value       = "admin"
}

output "grafana_admin_password" {
  description = "Generated Grafana admin password."
  value       = random_password.grafana_admin.result
  sensitive   = true
}

output "grafana_proxy_command" {
  description = "Command to tunnel Grafana UI privately to http://localhost:3000."
  value       = "fly proxy 3000:3000 -a ${fly_app.lgtm.name}"
}

output "r2_bucket_name" {
  description = "Cloudflare R2 fleet bucket name."
  value       = cloudflare_r2_bucket.fleet.name
}

output "r2_endpoint" {
  description = "Cloudflare R2 S3-compatible endpoint URL."
  value       = local.r2_endpoint
}

output "r2_access_key_id" {
  description = "Auto-provisioned R2 S3 Access Key ID (scoped to the fleet bucket)."
  value       = local.r2_access_key_id
  sensitive   = true
}

output "r2_secret_access_key" {
  description = "Auto-provisioned R2 S3 Secret Access Key (scoped to the fleet bucket)."
  value       = local.r2_secret_access_key
  sensitive   = true
}

output "celld_deploy_example" {
  description = "Example command to deploy the sip-media-echo Worker project to the fleet bucket. The config needs login variables first, see examples/sip-common/README.md."
  value       = "celld deploy --config examples/sip-media-echo/wrangler.production.jsonc --bucket s3://${cloudflare_r2_bucket.fleet.name}${local.bucket_prefix} --endpoint ${local.r2_endpoint} --region auto"
}
