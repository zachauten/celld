resource "random_password" "grafana_admin" {
  length  = 24
  special = false
}

# Private Fly app on 6PN only — intentionally no fly_ip resources allocated.
resource "fly_app" "lgtm" {
  name = var.lgtm_app_name
  org  = var.fly_org_slug
}

resource "fly_volume" "lgtm_data" {
  count = var.lgtm_volume_size_gb > 0 ? 1 : 0

  app     = fly_app.lgtm.name
  name    = "lgtm_data"
  region  = var.fly_region
  size_gb = var.lgtm_volume_size_gb

  compute {
    cpu_kind  = var.lgtm_cpu_kind
    cpus      = var.lgtm_cpus
    memory_mb = var.lgtm_memory_mb
  }
}

resource "fly_machine" "lgtm" {
  app    = fly_app.lgtm.name
  name   = var.lgtm_app_name
  region = var.fly_region
  image  = var.lgtm_image

  guest {
    cpu_kind  = var.lgtm_cpu_kind
    cpus      = var.lgtm_cpus
    memory_mb = var.lgtm_memory_mb
  }

  # Bind Grafana and the bundled OTel Collector to IPv6 wildcard (::) so they
  # accept traffic over Fly's IPv6-only 6PN private network.
  container {
    name  = "lgtm"
    image = var.lgtm_image
    cmd = [
      "--otelcol-config=yaml:receivers::otlp::protocols::grpc::endpoint: \"[::]:4317\"",
      "--otelcol-config=yaml:receivers::otlp::protocols::http::endpoint: \"[::]:4318\"",
    ]
    env = {
      GF_SERVER_HTTP_ADDR        = "::"
      GF_SECURITY_ADMIN_USER     = "admin"
      GF_SECURITY_ADMIN_PASSWORD = random_password.grafana_admin.result
    }
  }

  dynamic "mount" {
    for_each = var.lgtm_volume_size_gb > 0 ? [1] : []
    content {
      volume = fly_volume.lgtm_data[0].id
      path   = "/data"
    }
  }

  check {
    name         = "otlp-http"
    type         = "tcp"
    port         = 4318
    interval     = "10s"
    timeout      = "2s"
    grace_period = "15s"
  }

  restart {
    policy = "always"
  }
}
