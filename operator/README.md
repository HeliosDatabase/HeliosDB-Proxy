# `heliosdb-proxy-operator`

Design contract and CRD reference for the Kubernetes operator + Helm chart
([`HeliosDatabase/HeliosDB-Proxy-Operator`](https://github.com/HeliosDatabase/HeliosDB-Proxy-Operator), Apache-2.0). This directory tracks the CRD schemas and expected controller behavior alongside the proxy so both evolve together. The operator has releases of its own: [Status](#status) says what operator 0.2.0 does not do yet.

To run HeliosProxy on Kubernetes without the operator, follow the public
[Kubernetes deployment guide](https://www.heliosdb.com/docs/proxy/deployment/kubernetes/).

## CRDs

### `HeliosProxy` (per-instance config)

```yaml
apiVersion: heliosproxy.dev/v1alpha1
kind: HeliosProxy
metadata:
  name: analytics
spec:
  image: ghcr.io/heliosdatabase/hdb-heliosdb-proxy:3.5.0
  replicas: 2
  listenPort: 5432
  adminPort: 9090

  nodes:
    - host: pg-primary.db.svc
      port: 5432
      role: primary
      weight: 100
    - host: pg-standby.db.svc
      port: 5432
      role: standby
      weight: 100

  pool:
    minConnections: 5
    maxConnections: 100
    idleTimeoutSeconds: 300

  features:
    tr: true
    poolModes: true
    queryCache: false
    rateLimiting: true
    auditChain: false

  plugins:
    enabled: false
    pluginDir: /var/lib/helios/plugins
    hotReload: false
    trustRoot: /etc/helios/trust-root

  replay:
    enabled: true
    mode: transaction        # off | none | session | select | read_only | transaction
    maxBufferBytes: 4194304

  cache:
    enabled: false
    tier: l1_l2              # l1 | l2 | l1_l2
    l1MaxEntries: 50000
    semanticCache: false
    ttlSeconds: 300
    maxResultBytes: 1048576

  admin:
    bearerTokenSecretRef:
      name: helios-proxy-admin
      key: token
    allowInsecure: false

  sharding:
    enabled: false
    defaultFunction: hdb_slot_v1   # hdb_slot_v1 | pg_hash | list | range | schema | tenant
    keylessWrite: refuse           # refuse | fan_out
    twoPhaseCommit: false
    twoPhaseCommitMode: auto       # auto | off | on
    maxScatterWaitMs: 5000
    maxMergeMemoryBytes: 67108864
    partialResults: fail           # fail | warn
    epochPinning: false
    referenceBroadcastGuc: true
    shards: []                     # required when enabled: true
    tables: []

  fleet:
    enabled: false
    nodeId: analytics-proxy-1
    peers: []
    secretRef:
      name: helios-fleet-secret
      key: secret
    quorumPromote: true
    fanoutTimeoutMs: 1500
    sessionMigrateEnabled: false   # experimental, see the note on [fleet] below
    sessionMigrateMaxSessions: 10000
    sessionMigrateTempTables: false # reserved, no effect
    sessionMigrateTokenTtlSecs: 300

  oads:
    enabled: false
    specVersion: "0.1"
    emitHeaders: true              # accepted by the proxy, not applied
    strictHeaders: false           # accepted by the proxy, not applied
    enabledStandards: []           # accepted by the proxy, not applied

  auth:
    mode: passthrough              # passthrough | scram | jwt | oauth | api_key | ldap | cert
    requireTls: true
    allowLoopbackPlaintext: false
    maxCredentialBytes: 16384
    providerTimeoutMs: 5000
    providerMaxResponseBytes: 1048576
    cacheTtlSecs: 60
    cacheMaxEntries: 10000
    roleSelection: mapped          # mapped | requested
    tenantBinding: "off"           # off | verify | from_claim

  switchover:
    maxHoldMs: 5000
    maxHeldRequests: 10000
    holdReads: false
    autoHoldOnLeaderLoss: false
    releaseJitterMs: 100
    reconnectBackoffBaseMs: 100
    reconnectBackoffCapMs: 2000
    standbyRedialMs: 100

  batch:
    enabled: false
    tables: []                     # required schema-qualified tables when enabled: true
    maxRows: 1000
    maxWaitMs: 2
    maxBytes: 1048576

  schemaRouting:
    enabled: false
    analyticsNode: ""
    discover: true
    discoverySchemas: ["public"]
    discoveryMaxTables: 10000
    discoveryTimeoutMs: 10000
    refreshIntervalSecs: 300
    ddlRefreshDelayMs: 1000
    olapMinRows: 1000000
    routeVector: true
    tables: []
    rules: []

  observability:
    enabled: false
    otlpEndpoint: http://otel-collector:4318/v1/traces   # the full URL; without it nothing is exported
    serviceName: heliosdb-proxy
    sampleRatio: 1.0
    maxQueueSize: 4096
    maxBatchSize: 256
    exportIntervalMs: 2000
    exportTimeoutMs: 5000
    headers: {}
    propagateTraceparent: true

  poolProfileRef:
    name: default-pool
  routingRuleRefs: []
  auditPolicyRef: ~
  tenantQuotaRefs: []

status:
  phase: Ready | Pending | Degraded | Failed
  currentPrimary: pg-primary.db.svc:5432
  healthyNodes: 2
  unhealthyNodes: 0
  readyReplicas: 2
  lastFailover: 2026-04-24T12:34:56Z
  conditions:
    - type: Ready
      status: "True"
      reason: AllNodesHealthy
```

Notes on these settings in the proxy:

- **`observability`** — only requests to the HTTP SQL, GraphQL and MCP gateways are
  traced. See [Tracing](../docs/configuration.md#tracing-observability).
- **`[runtime]`** — there is no field for it: the proxy runs with the default,
  `work_stealing`.
- **`fleet.sessionMigrate*`** — experimental bookkeeping. A proxy that is drained with
  SIGUSR2 tells its peers which sessions it had; nothing is restored to a client that
  reconnects. Kubernetes stops a pod with SIGTERM, which sends nothing, so these fields
  have no effect during a rollout.
- **`fleet.nodeId`** — names one proxy of the fleet. The operator renders one
  `proxy.toml` per `HeliosProxy`, so with `replicas` above 1 all pods get the same name.

### `PoolProfile`

Named pool configuration referenceable from multiple `HeliosProxy`s.

```yaml
apiVersion: heliosproxy.dev/v1alpha1
kind: PoolProfile
metadata:
  name: high-tps
spec:
  mode: transaction          # session | transaction | statement
  maxPoolSize: 200
  minIdle: 20
  idleTimeoutSeconds: 60
  maxLifetimeSeconds: 1800
  acquireTimeoutSeconds: 5
  preparedStatementMode: track
  resetQuery: DISCARD ALL
  gucDigestMultiplexing: false
```

### `RoutingRule`

Routing hints in YAML (mirrors `/*helios:route=...*/` comment syntax).

```yaml
apiVersion: heliosproxy.dev/v1alpha1
kind: RoutingRule
metadata:
  name: analytics-reads-to-standby
spec:
  match:
    applicationName: ["analytics-*"]
    queryPattern: "^SELECT .*FROM events"
  route: standby
  consistency: eventual
  maxLagMillis: 5000
  causalLsnRequired: false
  priority: 100
```

### `AuditPolicy` (Preview / Pending `audit-chain` plugin GA)

Ties the `audit-chain` WASM plugin to a deployment. **Note:** `AuditPolicy` is currently **Preview / Pending `audit-chain` plugin GA** until `audit-chain.wasm` is signed and released in `HeliosDB-Proxy-Plugins`.

```yaml
apiVersion: heliosproxy.dev/v1alpha1
kind: AuditPolicy
metadata:
  name: pci-audit
spec:
  backend:
    type: s3
    bucket: acme-pci-audit
    region: us-east-1
  hashChain: true
  retentionDays: 2555                # 7 years
  includedTables: ["payments", "cards"]
  excludedUsers: ["monitoring"]
```

### `TenantQuota`

Per-tenant resource limits consumed by the multi-tenancy subsystem.

```yaml
apiVersion: heliosproxy.dev/v1alpha1
kind: TenantQuota
metadata:
  name: free-tier
spec:
  tenantId: acme-free
  database: appdb
  maxConcurrentConnections: 10
  maxActiveQueries: 20
  maxQueriesPerMinute: 600
  maxBytesReadPerMinute: 100_000_000
  maxReplayBytes: 4194304
  costBudgetDollarsPerDay: 5
```

## Controller reconcile semantics

Every reconcile pass:

1. Fetch the `HeliosProxy` and its referenced `PoolProfile` /
   `RoutingRule` / `AuditPolicy` / `TenantQuota` objects. Missing refs
   surface as `Condition: RefMissing`.
2. Template the proxy config (`proxy.toml` content) from these CRDs.
3. Update a `ConfigMap` named `<helios>-config` with the rendered TOML.
4. Ensure a `Deployment` named `<helios>` exists with
   `spec.replicas = .spec.replicas`, mounted `ConfigMap`, two ports
   exposed (listen + admin), and `readinessProbe: /health/ready`.
5. Ensure a `Service` named `<helios>` of type `ClusterIP` exposing
   port 5432 (listener) and a separate `<helios>-admin` service for
   port 9090.
6. Poll each pod's admin `/nodes` and populate `.status.currentPrimary`
   / `healthyNodes` / `unhealthyNodes`.
7. On a detected primary change, annotate the Deployment with the
   new primary for operator observability.

## Topology auto-discovery

Planned; operator 0.2.0 does not do this, so set `spec.nodes`.

When `.spec.nodes` is empty, the operator discovers backend nodes via
the `postgres-topology` provider baked into the proxy: it reads a
`PostgresCluster` CR (from the CrunchyData or Zalando operators) or
falls back to a manual `Endpoints` resource named `<helios>-backends`.
See the proxy's `src/primary_tracker.rs::PostgresTopologyProvider`
for the underlying mechanics.

## Helm chart

The chart is in [`HeliosDB-Proxy-Operator/charts/heliosdb-proxy-operator`](https://github.com/HeliosDatabase/HeliosDB-Proxy-Operator/tree/main/charts/heliosdb-proxy-operator). It installs the CRDs and the operator:

```sh
git clone https://github.com/HeliosDatabase/HeliosDB-Proxy-Operator.git
cd HeliosDB-Proxy-Operator
helm install heliosdb-proxy-operator ./charts/heliosdb-proxy-operator
```

Its values configure the operator. The proxies are `HeliosProxy` resources.

## Expected behavior

- A `HeliosProxy` resource produces a ConfigMap, a Deployment and a Service.
- `kubectl get heliosproxy analytics -o yaml` shows
  `status.phase = Ready` once all replicas are ready.
- Changing the proxy image tag rolls the pods. A pod that is stopped gets SIGTERM: it
  accepts no new connections, finishes what is in flight and then ends each session with
  FATAL `57P01`. Clients must reconnect; the Service sends them to a pod that is ready.

## Status

Apache-2.0 companion repository: [`HeliosDatabase/HeliosDB-Proxy-Operator`](https://github.com/HeliosDatabase/HeliosDB-Proxy-Operator) (kept separate so the Go toolchain stays out of the Rust build graph). It holds the five CRDs (`HeliosProxy`, `PoolProfile`, `RoutingRule`, `AuditPolicy` [Preview / Pending `audit-chain` plugin GA], `TenantQuota`), the `proxy.toml` renderer, CRD YAML manifests (`config/crd/bases/`), and the Helm chart (`charts/heliosdb-proxy-operator/`). The CRDs have fields for `sharding`, `fleet`, `oads`, `auth`, `switchover`, `batch`, `schemaRouting`, `observability` and `multiplex_session_settings`.

What operator 0.2.0 does not do yet:

- **It does not start the published proxy images.** It runs the command `/proxy` and
  probes `/ready`; the images have `/usr/local/bin/heliosdb-proxy` and `/health/ready`.
  Deploy with plain manifests until this is changed.
- `RoutingRule`, `AuditPolicy` and `TenantQuota` references are only checked: they change
  nothing in `proxy.toml`.
- `cache.tier`, `cache.l1MaxEntries` and `cache.semanticCache` are not applied. Of
  `features`, only `tr` has an effect.
- The node role `read-replica` is written as it is, but the proxy knows it as `replica`
  and refuses the file.
- It creates one Service with both ports, and it does not annotate the Deployment when
  the primary changes.
- It asks the admin API without the token, so `status.currentPrimary` stays empty when
  `admin.bearerTokenSecretRef` is set.
- It sets no `terminationGracePeriodSeconds`, so Kubernetes kills a pod after 30 seconds
  even if a transaction is still open.

See the [Kubernetes deployment guide](https://www.heliosdb.com/docs/proxy/deployment/kubernetes/) for deploying HeliosProxy with plain manifests.
