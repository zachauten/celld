terraform {
  required_version = ">= 1.8.0"

  required_providers {
    fly = {
      source  = "ampbase-io/fly"
      version = "~> 0.3.8"
    }
    cloudflare = {
      source  = "cloudflare/cloudflare"
      version = "~> 5.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }

  # Optional: store OpenTofu state in an existing Cloudflare R2 bucket.
  # backend "s3" {
  #   bucket                      = "my-tofu-state-bucket"
  #   key                         = "celld/fly/terraform.tfstate"
  #   region                      = "us-east-1"
  #   endpoints                   = { s3 = "https://<ACCOUNT_ID>.r2.cloudflarestorage.com" }
  #   skip_credentials_validation = true
  #   skip_region_validation      = true
  #   skip_requesting_account_id  = true
  #   skip_metadata_api_check     = true
  #   skip_s3_checksum            = true
  # }
}
