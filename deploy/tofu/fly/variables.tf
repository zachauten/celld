variable "fly_org_slug" {
  type        = string
  default     = "personal"
  description = "Fly.io organization slug (e.g. \"personal\" or your org slug)."
}

variable "fly_region" {
  type        = string
  default     = "iad"
  description = "Fly.io region code for all machines and volumes (default: iad, Ashburn VA)."
}

variable "celld_app_name" {
  type        = string
  default     = "celld-node"
  description = "Globally unique Fly.io application name for the celld fleet."

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9-]{0,60}$", var.celld_app_name))
    error_message = "celld_app_name must start with a lowercase letter or digit and contain only lowercase letters, digits, and hyphens."
  }
}

variable "lgtm_app_name" {
  type        = string
  default     = "celld-lgtm"
  description = "Globally unique Fly.io application name for the private Grafana OTel LGTM stack."

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9-]{0,60}$", var.lgtm_app_name))
    error_message = "lgtm_app_name must start with a lowercase letter or digit and contain only lowercase letters, digits, and hyphens."
  }
}

variable "celld_image" {
  type        = string
  default     = "registry.fly.io/celld-node:latest"
  description = "Container image for celld fleet nodes. SIP/media examples require an image built from this repository (e.g. registry.fly.io/celld-node:latest)."
}

variable "celld_node_count" {
  type        = number
  default     = 3
  description = "Number of celld Fly Machines to run. Must be >= 2 for fleet durability."

  validation {
    condition     = var.celld_node_count >= 2 && floor(var.celld_node_count) == var.celld_node_count
    error_message = "celld_node_count must be an integer >= 2 so celld can replicate writes across peers."
  }
}

variable "celld_cpu_kind" {
  type        = string
  default     = "shared"
  description = "Fly Machine CPU kind for celld nodes: \"shared\" or \"performance\"."

  validation {
    condition     = contains(["shared", "performance"], var.celld_cpu_kind)
    error_message = "celld_cpu_kind must be \"shared\" or \"performance\"."
  }
}

variable "celld_cpus" {
  type        = number
  default     = 2
  description = "vCPU count per celld Fly Machine."
}

variable "celld_memory_mb" {
  type        = number
  default     = 512
  description = "RAM in MiB per celld Fly Machine."
}

variable "celld_volume_size_gb" {
  type        = number
  default     = 10
  description = "Local NVMe Fly Volume size in GiB mounted at /var/lib/celld per celld node (0 uses ephemeral rootfs)."

  validation {
    condition     = var.celld_volume_size_gb >= 0 && floor(var.celld_volume_size_gb) == var.celld_volume_size_gb
    error_message = "celld_volume_size_gb must be a non-negative integer."
  }
}

variable "celld_bucket_prefix" {
  type        = string
  default     = ""
  description = "Optional key prefix inside the R2 bucket so multiple fleets can share one bucket."
}

variable "celld_shutdown_total_ms" {
  type        = number
  default     = 40000
  description = "Complete celld graceful shutdown bound in milliseconds after SIP calls have drained."

  validation {
    condition     = var.celld_shutdown_total_ms >= 5000 && var.celld_shutdown_total_ms <= 280000
    error_message = "celld_shutdown_total_ms must be between 5000 and 280000 ms (Fly caps stop_config.timeout at 300s)."
  }
}

variable "celld_sip_drain_max_s" {
  type        = number
  default     = 240
  description = "How long a stopping node waits for its SIP calls. Fly allows 300s for the whole stop: this, 5s for calls to hang up, celld_shutdown_total_ms and a 15s margin."

  validation {
    condition     = var.celld_sip_drain_max_s >= 0 && floor(var.celld_sip_drain_max_s) == var.celld_sip_drain_max_s
    error_message = "celld_sip_drain_max_s must be a whole number of seconds, or 0 for no wait."
  }
}

variable "celld_otel_flush_ms" {
  type        = number
  default     = 5000
  description = "How frequently celld flushes buffered OTLP trace/log batches in milliseconds."
}

variable "celld_http_health_check" {
  type        = bool
  default     = false
  description = "When false (default for initial bootstrap), Fly Proxy uses a TCP :8080 check so apply succeeds before `celld deploy`. Set to true after your first `celld deploy` to gate Fly Proxy routing on GET /.well-known/celld/health."
}

variable "celld_public_udp" {
  type        = bool
  default     = true
  description = "When true, allocates a dedicated public_v4 ($2/mo) and exposes SIP (5060 UDP/TCP) and per-node disjoint RTP UDP ports publicly while keeping :8081 peer traffic private on 6PN."
}

variable "celld_media_port_base" {
  type        = number
  default     = 20000
  description = "Base UDP port for per-node disjoint RTP media ranges."

  validation {
    condition     = var.celld_media_port_base >= 1024 && var.celld_media_port_base <= 60000
    error_message = "celld_media_port_base must be between 1024 and 60000."
  }
}

variable "celld_media_port_stride" {
  type        = number
  default     = 10
  description = "Port offset between nodes so each node receives a disjoint RTP port range."

  validation {
    condition     = var.celld_media_port_stride >= 1 && var.celld_media_port_stride >= var.celld_media_ports_per_node
    error_message = "celld_media_port_stride must be >= celld_media_ports_per_node so per-node ranges do not overlap."
  }
}

variable "celld_media_ports_per_node" {
  type        = number
  default     = 4
  description = "Number of RTP UDP ports exposed per node (1-8 to stay within Fly service-per-machine limits)."

  validation {
    condition     = var.celld_media_ports_per_node >= 1 && var.celld_media_ports_per_node <= 8 && floor(var.celld_media_ports_per_node) == var.celld_media_ports_per_node
    error_message = "celld_media_ports_per_node must be an integer between 1 and 8."
  }
}

variable "celld_media_6pn" {
  type        = bool
  default     = false
  description = "When true, bind RTP media sockets on private 6PN IPv6 with a wide port range (20000-29999) and raised per-node session cap instead of public Fly Proxy UDP ports."
}

variable "celld_idle_evict_s" {
  type        = number
  default     = 30
  description = "Idle Durable Object eviction delay in seconds (CELLD_IDLE_EVICT_S; set to 0 to disable). Active media sessions remain pinned until closed."

  validation {
    condition     = var.celld_idle_evict_s >= 0 && floor(var.celld_idle_evict_s) == var.celld_idle_evict_s
    error_message = "celld_idle_evict_s must be a non-negative integer."
  }
}

variable "lgtm_image" {
  type        = string
  default     = "grafana/otel-lgtm:0.42.0"
  description = "Container image for the private Grafana OTel LGTM stack."
}

variable "lgtm_cpu_kind" {
  type        = string
  default     = "shared"
  description = "Fly Machine CPU kind for the LGTM machine: \"shared\" or \"performance\"."

  validation {
    condition     = contains(["shared", "performance"], var.lgtm_cpu_kind)
    error_message = "lgtm_cpu_kind must be \"shared\" or \"performance\"."
  }
}

variable "lgtm_cpus" {
  type        = number
  default     = 2
  description = "vCPU count for the LGTM Fly Machine."
}

variable "lgtm_memory_mb" {
  type        = number
  default     = 4096
  description = "RAM in MiB for the LGTM Fly Machine (4096 recommended; 2048 works for light test loads)."
}

variable "lgtm_volume_size_gb" {
  type        = number
  default     = 10
  description = "Fly Volume size in GiB mounted at /data on the LGTM machine (0 uses ephemeral rootfs)."

  validation {
    condition     = var.lgtm_volume_size_gb >= 0 && floor(var.lgtm_volume_size_gb) == var.lgtm_volume_size_gb
    error_message = "lgtm_volume_size_gb must be a non-negative integer."
  }
}

variable "cloudflare_account_id" {
  type        = string
  description = "Cloudflare Account ID that owns the R2 bucket."
}

variable "r2_bucket_name" {
  type        = string
  default     = "celld-storage"
  description = "Name of the Cloudflare R2 bucket to create for celld fleet storage."
}

variable "r2_location" {
  type        = string
  default     = "enam"
  description = "Cloudflare R2 location hint (default: enam, Eastern North America)."

  validation {
    condition     = contains(["wnam", "enam", "weur", "eeur", "apac", "oc"], var.r2_location)
    error_message = "r2_location must be one of: wnam, enam, weur, eeur, apac, oc."
  }
}

variable "r2_force_destroy" {
  type        = bool
  default     = false
  description = "Allow OpenTofu to empty and destroy the R2 bucket when destroying the stack. Keep false in production."
}
