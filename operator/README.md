# `heliosdb-proxy-operator`

Design contract and CRD reference for the Kubernetes operator + Helm chart
([`HeliosDatabase/HDB-HeliosDB-Proxy-Operator`](https://github.com/HeliosDatabase/HDB-HeliosDB-Proxy-Operator), Apache-2.0), aligned with HeliosProxy `v3.4.0`/`v3.5.0`. This directory tracks the CRD schemas and expected controller behavior alongside the proxy so both evolve together.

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
  image: ghcr.io/heliosdatabase/hdb-heliosdb-proxy:3.4.0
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
    sessionMigrateEnabled: false
    sessionMigrateMaxSessions: 10000
    sessionMigrateTempTables: false
    sessionMigrateTokenTtlSecs: 300

  oads:
    enabled: false
    specVersion: "0.1"
    emitHeaders: true
    strictHeaders: false
    enabledStandards: []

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

When `.spec.nodes` is empty, the operator discovers backend nodes via
the `postgres-topology` provider baked into the proxy: it reads a
`PostgresCluster` CR (from the CrunchyData or Zalando operators) or
falls back to a manual `Endpoints` resource named `<helios>-backends`.
See the proxy's `src/primary_tracker.rs::PostgresTopologyProvider`
for the underlying mechanics.

## Helm chart

Auto-generated from the CRDs in [`HDB-HeliosDB-Proxy-Operator/charts/heliosdb-proxy-operator`](https://github.com/HeliosDatabase/HDB-HeliosDB-Proxy-Operator/tree/main/charts/heliosdb-proxy-operator):

```sh
helm repo add helios https://charts.heliosdb.com/
helm install heliosdb-proxy-operator ./charts/heliosdb-proxy-operator
```

Values YAML maps 1:1 to the `HeliosProxy` spec.

## Acceptance (T1.1 exit)

- `helm install heliosdb-proxy-operator ./charts/heliosdb-proxy-operator` on fresh minikube
  produces a working 3-node routing proxy in < 60 s.
- `kubectl get heliosproxy analytics -o yaml` shows
  `status.phase = Ready` once node health is green.
- Rolling the proxy image tag triggers a controlled rollout with
  zero dropped connections (validated via the T0-IT2 harness inside
  a kind cluster).

## Status

Public Apache-2.0 companion repository: [`HeliosDatabase/HDB-HeliosDB-Proxy-Operator`](https://github.com/HeliosDatabase/HDB-HeliosDB-Proxy-Operator) (kept separate so the Go toolchain stays out of the Rust build graph). Implements the 5-resource CRD control plane (`HeliosProxy`, `PoolProfile`, `RoutingRule`, `AuditPolicy` [Preview / Pending `audit-chain` plugin GA], `TenantQuota`), `proxy.toml` renderer, CRD YAML manifests (`config/crd/bases/`), and Helm chart (`charts/heliosdb-proxy-operator/`) aligned with HeliosProxy `v3.4.0`/`v3.5.0` (`sharding`, `fleet`, `oads`, `auth`, `switchover`, `batch`, `schemaRouting`, `observability`, `multiplex_session_settings`). See the [Kubernetes deployment guide](https://www.heliosdb.com/docs/proxy/deployment/kubernetes/) for deploying HeliosProxy with plain manifests.
