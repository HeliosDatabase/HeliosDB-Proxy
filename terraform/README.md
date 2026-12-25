# `terraform-provider-heliosproxy`

Resource schema reference for the Terraform + Pulumi providers
([`HeliosDatabase/terraform-provider-HeliosDB-Proxy`](https://github.com/HeliosDatabase/terraform-provider-HeliosDB-Proxy)
and [`HeliosDatabase/pulumi-HeliosDB-Proxy`](https://github.com/HeliosDatabase/pulumi-HeliosDB-Proxy),
Apache-2.0). This directory captures
the resource schema alongside the Rust repo so Terraform, Pulumi, and the
operator CRDs stay coherent.

Providers thin-wrap the operator CRDs (`HeliosProxy`, `PoolProfile`,
`RoutingRule`, `AuditPolicy`, `TenantQuota`): apply against a Kubernetes
cluster where `heliosdb-proxy-operator` is installed. What the operator does
not do yet applies here too, see its [Status](../operator/README.md#status).

## Provider configuration

```hcl
terraform {
  required_providers {
    heliosproxy = {
      source  = "heliosdatabase/heliosproxy"
      version = "~> 0.3"
    }
  }
}

provider "heliosproxy" {
  # Uses KUBECONFIG by default; override to target a specific context.
  kube_context = "prod"
  namespace    = "data"
}
```

## Resources

### `heliosproxy_instance`

```hcl
resource "heliosproxy_instance" "analytics" {
  name     = "analytics"
  replicas = 2
  image    = "ghcr.io/heliosdatabase/hdb-heliosdb-proxy:3.5.0"

  nodes = [
    { host = "pg-primary.db.svc",   port = 5432, role = "primary", weight = 100 },
    { host = "pg-standby-a.db.svc", port = 5432, role = "standby", weight = 100 },
  ]

  pool = {
    min_connections      = 5
    max_connections      = 100
    idle_timeout_seconds = 300
  }

  features = {
    tr            = true
    pool_modes    = true
    rate_limiting = true
  }

  plugins = {
    enabled    = false
    plugin_dir = "/var/lib/helios/plugins"
    hot_reload = false
    trust_root = "/etc/helios/trust-root"
  }

  replay = {
    enabled          = true
    mode             = "session"
    max_buffer_bytes = 4194304
  }

  cache = {
    enabled          = false
    tier             = "l1_l2"
    l1_max_entries   = 50000
    semantic_cache   = false
    ttl_seconds      = 300
    max_result_bytes = 1048576
  }

  admin = {
    bearer_token_secret_ref = {
      name = "analytics-admin-token"
      key  = "token"
    }
    allow_insecure = false
  }

  sharding = {
    enabled                 = false
    default_function        = "hdb_slot_v1"
    keyless_write           = "refuse"
    two_phase_commit        = false
    max_scatter_wait_ms     = 5000
    max_merge_memory_bytes  = 67108864
    partial_results         = "fail"
    reference_broadcast_guc = true
    shards                  = []
    tables                  = []
  }

  fleet = {
    enabled        = false
    node_id        = "analytics-proxy-1"
    quorum_promote = true
  }

  oads = {
    enabled      = false
    spec_version = "0.1"
    emit_headers = true # accepted by the proxy, not applied
  }

  auth = {
    mode        = "passthrough"
    require_tls = true
  }

  switchover = {
    max_hold_ms       = 5000
    max_held_requests = 10000
  }

  batch = {
    enabled     = false
    tables      = ["public.events"]
    max_rows    = 1000
    max_wait_ms = 2
  }

  schema_routing = {
    enabled      = false
    discover     = true
    route_vector = true
  }

  observability = {
    enabled               = false
    otlp_endpoint         = "http://otel-collector:4318/v1/traces" # the full URL; without it nothing is exported
    service_name          = "heliosdb-proxy"
    sample_ratio          = 1.0
    propagate_traceparent = true
  }

  pool_profile_ref  = heliosproxy_pool_profile.default.name
  audit_policy_ref  = heliosproxy_audit_policy.pci.name
  routing_rule_refs = [heliosproxy_routing_rule.analytics_reads.name]
  tenant_quota_refs = [heliosproxy_tenant_quota.free_tier.name]
}
```

`observability` traces only requests to the HTTP SQL, GraphQL and MCP gateways of the
proxy, see [Tracing](../docs/configuration.md#tracing-observability). There is no
attribute for `[runtime]`: the proxy runs with the default, `work_stealing`.

### `heliosproxy_pool_profile`

```hcl
resource "heliosproxy_pool_profile" "default" {
  name                    = "default-pool"
  mode                    = "transaction"
  max_pool_size           = 200
  min_idle                = 20
  idle_timeout_secs       = 60
  max_lifetime_secs       = 1800
  prepared_statement_mode = "track"
  reset_query             = "DISCARD ALL"
  guc_digest_multiplexing = false
}
```

### `heliosproxy_routing_rule`

```hcl
resource "heliosproxy_routing_rule" "analytics_reads" {
  name                      = "analytics-reads-to-standby"
  application_name_patterns = ["analytics-*"]
  query_pattern             = "^SELECT .*FROM events"
  route                     = "standby"
  consistency               = "eventual"
  max_lag_millis            = 5000
  causal_lsn_required       = false
  priority                  = 100
}
```

### `heliosproxy_audit_policy` (Preview / Pending `audit-chain` plugin GA)

Wraps the `AuditPolicy` CRD. **Note:** `AuditPolicy` is **Preview / Pending `audit-chain` plugin GA** until `audit-chain.wasm` is signed and released in `HeliosDB-Proxy-Plugins`.

```hcl
resource "heliosproxy_audit_policy" "pci" {
  name           = "pci-audit"
  hash_chain     = true
  retention_days = 2555

  backend = {
    type   = "s3"
    bucket = "acme-pci-audit"
    region = "us-east-1"
  }

  included_tables = ["payments", "cards"]
  excluded_users  = ["monitoring"]
}
```

### `heliosproxy_tenant_quota`

```hcl
resource "heliosproxy_tenant_quota" "free_tier" {
  name                        = "free-tier"
  tenant_id                   = "acme-free"
  database                    = "appdb"
  max_concurrent_connections  = 10
  max_active_queries          = 20
  max_queries_per_minute      = 600
  max_bytes_read_per_minute   = 100000000
  max_replay_bytes            = 4194304
  cost_budget_dollars_per_day = 5
}
```

## Data sources

- Computed attributes `phase`, `current_primary`, `healthy_nodes`, and `unhealthy_nodes` on `heliosproxy_instance` expose the read-only status snapshot from `HeliosProxy.status` for use in downstream outputs.

## Reference module

```hcl
module "helios_3node" {
  source  = "heliosdatabase/heliosproxy/heliosproxy"
  version = "~> 0.3"

  name     = "app-db"
  replicas = 2

  nodes = [
    { host = "pg-primary.db.svc",   role = "primary",  weight = 100 },
    { host = "pg-standby-a.db.svc", role = "standby",  weight = 100 },
    { host = "pg-standby-b.db.svc", role = "standby",  weight = 50  },
  ]

  audit_policy = {
    name    = "app-audit"
    backend = "s3"
    bucket  = "acme-app-audit"
    region  = "us-east-1"
  }
}
```

`terraform apply` on this module creates the proxy instance and the
resources it refers to. It does not wait until the operator reports
`status.phase = Ready`.

## Expected behavior

- `terraform init && terraform apply` on the reference module creates the
  proxy instance and the resources it refers to in a cluster where the
  operator is installed.
- `terraform destroy` removes them again.
- `terraform import` works for each resource type, to take over resources
  that exist already.

## Pulumi equivalent

A Pulumi provider ([`HeliosDatabase/pulumi-HeliosDB-Proxy`](https://github.com/HeliosDatabase/pulumi-HeliosDB-Proxy)) exposes the same resources
with identical schemas, generated from the Terraform provider via
`pulumi-terraform-bridge/pf`.

## Status

Apache-2.0 companion repositories: [`HeliosDatabase/terraform-provider-HeliosDB-Proxy`](https://github.com/HeliosDatabase/terraform-provider-HeliosDB-Proxy) and [`HeliosDatabase/pulumi-HeliosDB-Proxy`](https://github.com/HeliosDatabase/pulumi-HeliosDB-Proxy) (kept separate so Go doesn't leak into the Rust build graph). Both implement all 5 CRD resources (`heliosproxy_instance`, `heliosproxy_pool_profile`, `heliosproxy_routing_rule`, `heliosproxy_audit_policy` [Preview / Pending `audit-chain` plugin GA], `heliosproxy_tenant_quota`) with attributes for `sharding`, `fleet`, `oads`, `auth`, `switchover`, `batch`, `schema_routing` and `observability`.
