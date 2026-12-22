locals {
  # The SIP drain, 5s for calls to hang up, the shutdown itself and a margin.
  celld_stop_timeout_s = var.celld_sip_drain_max_s + 5 + ceil(var.celld_shutdown_total_ms / 1000) + 15

  media_range_start = [
    for i in range(var.celld_node_count) :
    var.celld_media_port_base + i * var.celld_media_port_stride
  ]
  media_range_end = [
    for i in range(var.celld_node_count) :
    var.celld_media_port_base + i * var.celld_media_port_stride + var.celld_media_ports_per_node - 1
  ]
  media_port_ranges = [
    for i in range(var.celld_node_count) :
    "${local.media_range_start[i]}-${local.media_range_end[i]}"
  ]
}

resource "fly_app" "celld" {
  name = var.celld_app_name
  org  = var.fly_org_slug
}

resource "fly_ip" "celld_v4" {
  app  = fly_app.celld.name
  type = var.celld_public_udp ? "public_v4" : "shared_v4"
}

resource "fly_ip" "celld_v6" {
  app  = fly_app.celld.name
  type = "public_v6"
}

resource "fly_secret" "r2_access_key_id" {
  app              = fly_app.celld.name
  name             = "AWS_ACCESS_KEY_ID"
  value_wo         = local.r2_access_key_id
  value_wo_version = local.r2_access_key_id
}

resource "fly_secret" "r2_secret_access_key" {
  app              = fly_app.celld.name
  name             = "AWS_SECRET_ACCESS_KEY"
  value_wo         = local.r2_secret_access_key
  value_wo_version = local.r2_access_key_id
}

resource "fly_volume" "celld_data" {
  count = var.celld_volume_size_gb > 0 ? var.celld_node_count : 0

  app                       = fly_app.celld.name
  name                      = "celld_data_${count.index}"
  region                    = var.fly_region
  size_gb                   = var.celld_volume_size_gb
  unique_zone_app_wide      = true
  readopt_on_host_migration = true

  compute {
    cpu_kind  = var.celld_cpu_kind
    cpus      = var.celld_cpus
    memory_mb = var.celld_memory_mb
  }

  lifecycle {
    ignore_changes = [compute]
  }
}

resource "fly_machine" "celld" {
  count = var.celld_node_count

  app                 = fly_app.celld.name
  name                = "${var.celld_app_name}-${count.index}"
  region              = var.fly_region
  image               = var.celld_image
  min_secrets_version = max(fly_secret.r2_access_key_id.version, fly_secret.r2_secret_access_key.version)

  depends_on = [fly_machine.lgtm]

  lifecycle {
    precondition {
      condition     = local.celld_stop_timeout_s <= 300
      error_message = "Fly kills a machine 300s after the stop signal: lower celld_sip_drain_max_s or celld_shutdown_total_ms."
    }
  }

  guest {
    cpu_kind  = var.celld_cpu_kind
    cpus      = var.celld_cpus
    memory_mb = var.celld_memory_mb
  }

  container {
    name  = "celld"
    image = var.celld_image

    # Expand Fly's per-machine identity, 6PN IPv6 address, and fly-global-services
    # UDP bind IP at boot so each node recovers its own node log, advertises its
    # private 6PN peer address, and binds public SIP/RTP UDP cleanly.
    entrypoint = ["/bin/sh", "-c"]
    cmd = [
      join(" ", [
        "FLY_GLOBAL_IP=\"\";",
        "set -- $(getent ahostsv4 fly-global-services 2>/dev/null | head -n 1);",
        "FLY_GLOBAL_IP=\"$1\";",
        "if [ \"${var.celld_public_udp ? "1" : "0"}\" = \"1\" ] && [ -n \"$FLY_GLOBAL_IP\" ]; then",
        "export CELLD_SIP_UDP_ADDR=\"$FLY_GLOBAL_IP:5060,[$FLY_PRIVATE_IP]:5060\";",
        "export CELLD_MEDIA_LISTEN_ADDR=\"${var.celld_media_6pn ? "$FLY_PRIVATE_IP" : "$FLY_GLOBAL_IP"}\";",
        "else",
        "export CELLD_SIP_UDP_ADDR=\"[$FLY_PRIVATE_IP]:5060\";",
        "export CELLD_MEDIA_LISTEN_ADDR=\"$FLY_PRIVATE_IP\";",
        "fi;",
        "export CELLD_NODE=\"fly-$FLY_MACHINE_ID\";",
        "export CELLD_INTERNAL_ADDR=\"[$FLY_PRIVATE_IP]:8081\";",
        "export CELLD_ADVERTISE=\"[$FLY_PRIVATE_IP]:8081\";",
        "mkdir -p /var/lib/celld/state /var/lib/celld/assets;",
        "exec /usr/local/bin/celld",
      ]),
    ]

    env = merge(
      {
        CELLD_BUCKET                  = "s3://${cloudflare_r2_bucket.fleet.name}${local.bucket_prefix}"
        S3_ENDPOINT                   = local.r2_endpoint
        AWS_REGION                    = "auto"
        CELLD_ADDR                    = "[::]:8080"
        CELLD_SIP_TCP_ADDR            = "[::]:5060"
        CELLD_MEDIA_PORT_RANGE        = var.celld_media_6pn ? "20000-29999" : local.media_port_ranges[count.index]
        CELLD_WATCH                   = "/var/lib/celld/state"
        CELLD_ASSET_CACHE_DIR         = "/var/lib/celld/assets"
        CELLD_DURABILITY              = "fleet"
        CELLD_SHUTDOWN_TOTAL_MS       = tostring(var.celld_shutdown_total_ms)
        CELLD_SIP_DRAIN_MAX_S         = tostring(var.celld_sip_drain_max_s)
        CELLD_TRUST_FORWARDED_HEADERS = "1"
        CELLD_OTEL                    = "http://${fly_app.lgtm.name}.internal:4318"
        CELLD_OTEL_FLUSH_MS           = tostring(var.celld_otel_flush_ms)
        OTEL_SERVICE_NAME             = "celld"
      },
      var.celld_public_udp && !var.celld_media_6pn ? {
        CELLD_MEDIA_ADVERTISE_ADDR = fly_ip.celld_v4.address
      } : {},
      var.celld_media_6pn ? {
        CELLD_MAX_MEDIA_SESSIONS_PER_NODE = "2048"
      } : {},
      var.celld_idle_evict_s > 0 ? {
        CELLD_IDLE_EVICT_S = tostring(var.celld_idle_evict_s)
      } : {},
    )

    secret {
      env_var = "AWS_ACCESS_KEY_ID"
      name    = fly_secret.r2_access_key_id.name
    }

    secret {
      env_var = "AWS_SECRET_ACCESS_KEY"
      name    = fly_secret.r2_secret_access_key.name
    }
  }

  dynamic "mount" {
    for_each = var.celld_volume_size_gb > 0 ? [1] : []
    content {
      volume                    = fly_volume.celld_data[count.index].id
      path                      = "/var/lib/celld"
      readopt_on_host_migration = true
    }
  }

  stop_config {
    signal  = "SIGTERM"
    timeout = "${local.celld_stop_timeout_s}s"
  }

  restart {
    policy = "always"
  }

  # Expose HTTP/HTTPS (:8080) and SIP (:5060 TCP) via Fly Proxy; port 8081 stays private on 6PN.
  service {
    protocol      = "tcp"
    internal_port = 8080
    autostop      = "off"
    autostart     = true

    port {
      port     = 80
      handlers = ["http"]
    }

    port {
      port     = 443
      handlers = ["tls", "http"]
    }

    check {
      type     = var.celld_http_health_check ? "http" : "tcp"
      port     = 8080
      method   = var.celld_http_health_check ? "GET" : null
      path     = var.celld_http_health_check ? "/.well-known/celld/health" : null
      interval = "10s"
      timeout  = "5s"
    }
  }

  service {
    protocol      = "tcp"
    internal_port = 5060
    autostop      = "off"
    autostart     = true

    port {
      port = 5060
    }
  }

  dynamic "service" {
    for_each = var.celld_public_udp ? [1] : []
    content {
      protocol      = "udp"
      internal_port = 5060

      port {
        port = 5060
      }
    }
  }

  dynamic "service" {
    for_each = var.celld_public_udp ? toset([
      for p in range(local.media_range_start[count.index], local.media_range_end[count.index] + 1) : tostring(p)
    ]) : toset([])
    content {
      protocol      = "udp"
      internal_port = tonumber(service.value)

      port {
        port = tonumber(service.value)
      }
    }
  }
}
