resource "cloudflare_r2_bucket" "fleet" {
  account_id    = var.cloudflare_account_id
  name          = var.r2_bucket_name
  location      = var.r2_location
  storage_class = "Standard"
  force_destroy = var.r2_force_destroy
}

data "cloudflare_account_api_token_permission_groups_list" "all" {
  account_id = var.cloudflare_account_id
}

locals {
  r2_item_write_permission_id = [
    for pg in data.cloudflare_account_api_token_permission_groups_list.all.result :
    pg.id if pg.name == "Workers R2 Storage Bucket Item Write"
  ][0]
}

resource "cloudflare_account_token" "r2" {
  account_id = var.cloudflare_account_id
  name       = "${var.celld_app_name}-r2"

  policies = [{
    effect = "allow"
    permission_groups = [{
      id = local.r2_item_write_permission_id
    }]
    resources = jsonencode({
      "com.cloudflare.edge.r2.bucket.${var.cloudflare_account_id}_default_${cloudflare_r2_bucket.fleet.name}" = "*"
    })
  }]
}

locals {
  r2_endpoint          = "https://${var.cloudflare_account_id}.r2.cloudflarestorage.com"
  r2_access_key_id     = cloudflare_account_token.r2.id
  r2_secret_access_key = sha256(cloudflare_account_token.r2.value)
  normalized_prefix    = trim(var.celld_bucket_prefix, "/")
  bucket_prefix        = local.normalized_prefix != "" ? "/${local.normalized_prefix}" : ""
}
